package pdf

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/tetratelabs/wazero"
)

type trackingReaderAt struct {
	data   []byte
	reads  atomic.Int64
	closed atomic.Bool
}

func (r *trackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r.closed.Load() {
		panic("borrowed ReaderAt read after caller closed it")
	}
	r.reads.Add(1)
	return bytes.NewReader(r.data).ReadAt(p, off)
}

var (
	sharedWarmCacheOnce sync.Once
	sharedWarmCache     wazero.CompilationCache
	sharedWarmCacheErr  error
)

func getSharedWarmCache(t *testing.T) wazero.CompilationCache {
	t.Helper()
	sharedWarmCacheOnce.Do(func() {
		var (
			cache wazero.CompilationCache
			err   error
		)
		if dir := strings.TrimSpace(os.Getenv("TOBITEN_TEST_PDF_CACHE_DIR")); dir != "" {
			cache, err = wazero.NewCompilationCacheWithDir(dir)
			if err != nil {
				sharedWarmCacheErr = err
				return
			}
		} else {
			cache = wazero.NewCompilationCache()
		}

		rt, err := NewRuntime(RuntimeOptions{CompilationCache: cache})
		if err != nil {
			_ = cache.Close(context.Background())
			sharedWarmCacheErr = err
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		warmErr := rt.Warm(ctx)
		_ = rt.Close(context.Background())
		if warmErr != nil {
			_ = cache.Close(context.Background())
			sharedWarmCacheErr = warmErr
			return
		}
		sharedWarmCache = cache
	})
	if sharedWarmCacheErr != nil {
		t.Fatalf("warm shared test compilation cache: %v", sharedWarmCacheErr)
	}
	return sharedWarmCache
}

func attachSharedWarmCache(t *testing.T, rt *Runtime) {
	t.Helper()
	shared := getSharedWarmCache(t)
	rt.mu.Lock()
	old := rt.cache
	rt.cache = shared
	rt.sharedCache = true
	rt.mu.Unlock()
	if old != nil {
		_ = old.Close(context.Background())
	}
}

func warmTestRuntime(t *testing.T, svc *Service) {
	t.Helper()
	attachSharedWarmCache(t, svc.Runtime())
}

func TestReaderMetadataOnlyAndBorrowedLifetime(t *testing.T) {
	svc, err := NewService(ServiceOptions{
		Pool: PoolOptions{
			WaitTimeout: DefaultWaitTimeout,
			JobTimeout:  DefaultJobTimeout,
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = svc.Stop() }()
	warmTestRuntime(t, svc)

	src := &trackingReaderAt{data: loadFixture(t, "multipage.pdf")}
	reader, err := NewReader(context.Background(), svc, src, int64(len(src.data)))
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	// Caller closes/invalidates borrowed source immediately after NewReader returns.
	src.closed.Store(true)
	readsAtReturn := src.reads.Load()
	if readsAtReturn == 0 {
		t.Fatalf("expected NewReader to read from borrowed source")
	}

	if reader.Format() != FormatName {
		t.Fatalf("Format = %q, want %q", reader.Format(), FormatName)
	}
	if _, ok := reader.ComicInfo(); ok {
		t.Fatalf("ComicInfo should be false for PDF")
	}
	if _, err := reader.Open(0); !errors.Is(err, ErrInlineRenderUnsupported) || !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("Open(0) err = %v, want ErrInlineRenderUnsupported/ErrUnsupported", err)
	}

	entries := reader.Entries()
	pages := reader.Pages()
	info := reader.DocumentInfo()
	if len(entries) != 3 || len(pages) != 3 || info.PageCount != 3 {
		t.Fatalf("unexpected counts: entries=%d pages=%d info=%d", len(entries), len(pages), info.PageCount)
	}

	// Mutating returned slices must not affect the reader.
	entries[0].Name = "mutated"
	entries[0].NameBytes[0] = 'X'
	info.Pages[0].WidthPoints = 999
	if reader.Entries()[0].Name != "page-0001.png" || reader.DocumentInfo().Pages[0].WidthPoints != 100 {
		t.Fatalf("reader internal state mutated through returned copy")
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if src.reads.Load() != readsAtReturn {
		t.Fatalf("borrowed source read after NewReader returned")
	}
}

type blockingReaderAt struct {
	entered chan struct{}
	release chan struct{}
	exited  atomic.Bool
}

func (b *blockingReaderAt) ReadAt([]byte, int64) (int, error) {
	select {
	case <-b.entered:
	default:
		close(b.entered)
	}
	<-b.release
	time.Sleep(20 * time.Millisecond)
	b.exited.Store(true)
	return 0, context.Canceled
}

func TestInspectBorrowedWaitsForWorkerExitOnCancel(t *testing.T) {
	svc, err := NewService(ServiceOptions{
		Pool: PoolOptions{
			Workers:     1,
			WaitTimeout: 30 * time.Second,
			JobTimeout:  DefaultJobTimeout,
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = svc.Stop() }()
	warmTestRuntime(t, svc)

	bra := &blockingReaderAt{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := svc.InspectBorrowed(ctx, bra, 128)
		done <- err
	}()

	select {
	case <-bra.entered:
	case err := <-done:
		t.Fatalf("InspectBorrowed exited before ReadAt was entered: %v", err)
	}
	cancel()
	// InspectBorrowed must NOT return while ReadAt is still active.
	select {
	case err := <-done:
		t.Fatalf("InspectBorrowed returned prematurely before ReadAt exited: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(bra.release)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("InspectBorrowed err = %v, want context.Canceled", err)
	}
	if !bra.exited.Load() {
		t.Fatalf("InspectBorrowed returned before worker exited borrowed ReadAt")
	}
}

func TestInspectBorrowedWaitsForCleanupOnStopParentCancelAndConcurrentStop(t *testing.T) {
	t.Run("Service.Stop waits for blocked borrowed ReadAt", func(t *testing.T) {
		svc, err := NewService(ServiceOptions{
			Pool: PoolOptions{Workers: 1, WaitTimeout: 30 * time.Second, JobTimeout: DefaultJobTimeout},
		})
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if err := svc.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		warmTestRuntime(t, svc)
		bra := &blockingReaderAt{entered: make(chan struct{}), release: make(chan struct{})}
		inspectDone := make(chan error, 1)
		go func() {
			_, err := svc.InspectBorrowed(context.Background(), bra, 128)
			inspectDone <- err
		}()
		select {
		case <-bra.entered:
		case err := <-inspectDone:
			t.Fatalf("InspectBorrowed exited before ReadAt entered: %v", err)
		}

		stopDone := make(chan error, 1)
		stop2Done := make(chan error, 1)
		go func() { stopDone <- svc.Stop() }()
		// Wait briefly for first Stop to enter draining, then issue concurrent second Stop.
		time.Sleep(15 * time.Millisecond)
		go func() { stop2Done <- svc.Stop() }()

		select {
		case err := <-inspectDone:
			t.Fatalf("InspectBorrowed returned before blocked ReadAt exited: %v", err)
		case err := <-stopDone:
			t.Fatalf("first Stop returned before blocked ReadAt exited: %v", err)
		case err := <-stop2Done:
			t.Fatalf("concurrent second Stop returned before blocked ReadAt exited: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		close(bra.release)
		if err := <-inspectDone; !errors.Is(err, ErrShutdown) {
			t.Fatalf("InspectBorrowed err = %v, want ErrShutdown", err)
		}
		if err := <-stopDone; err != nil {
			t.Fatalf("first Stop err = %v", err)
		}
		if err := <-stop2Done; err != nil {
			t.Fatalf("second Stop err = %v", err)
		}
		if !bra.exited.Load() {
			t.Fatalf("ReadAt did not exit before Stop/InspectBorrowed returned")
		}
		if st := svc.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 || st.RetainedBytes != 0 {
			t.Fatalf("non-zero state after Stop: %+v", st)
		}
	})

	t.Run("parent context cancel waits for blocked borrowed ReadAt", func(t *testing.T) {
		parentCtx, parentCancel := context.WithCancel(context.Background())
		svc, err := NewService(ServiceOptions{
			Pool: PoolOptions{Workers: 1, WaitTimeout: 30 * time.Second, JobTimeout: DefaultJobTimeout},
		})
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if err := svc.Start(parentCtx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = svc.Stop() }()
		warmTestRuntime(t, svc)

		bra := &blockingReaderAt{entered: make(chan struct{}), release: make(chan struct{})}
		inspectDone := make(chan error, 1)
		go func() {
			_, err := svc.InspectBorrowed(context.Background(), bra, 128)
			inspectDone <- err
		}()
		select {
		case <-bra.entered:
		case err := <-inspectDone:
			t.Fatalf("InspectBorrowed exited before ReadAt entered: %v", err)
		}

		parentCancel()
		select {
		case err := <-inspectDone:
			t.Fatalf("InspectBorrowed returned on parent cancel before ReadAt exited: %v", err)
		case <-time.After(30 * time.Millisecond):
		}
		close(bra.release)
		if err := <-inspectDone; !errors.Is(err, ErrShutdown) {
			t.Fatalf("InspectBorrowed err = %v, want ErrShutdown", err)
		}
		if !bra.exited.Load() {
			t.Fatalf("ReadAt did not exit before InspectBorrowed returned")
		}
		deadline := time.Now().Add(time.Second)
		for svc.Stats().Active > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if st := svc.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 {
			t.Fatalf("non-zero state after parent cancel: %+v", st)
		}
	})

	t.Run("queued borrowed cancel releases slot without running", func(t *testing.T) {
		svc, err := NewService(ServiceOptions{
			Pool: PoolOptions{Workers: 1, QueueSize: 1, WaitTimeout: 30 * time.Second, JobTimeout: DefaultJobTimeout},
		})
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if err := svc.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = svc.Stop() }()
		warmTestRuntime(t, svc)

		blocker := &blockingReaderAt{entered: make(chan struct{}), release: make(chan struct{})}
		activeDone := make(chan error, 1)
		go func() {
			_, err := svc.InspectBorrowed(context.Background(), blocker, 128)
			activeDone <- err
		}()
		select {
		case <-blocker.entered:
		case err := <-activeDone:
			t.Fatalf("InspectBorrowed exited before blocker ReadAt entered: %v", err)
		}

		var queuedRead atomic.Bool
		queuedRA := &trackingReaderAt{data: loadFixture(t, "multipage.pdf")}
		qCtx, qCancel := context.WithCancel(context.Background())
		qDone := make(chan error, 1)
		go func() {
			_, err := svc.InspectBorrowed(qCtx, queuedRA, int64(len(queuedRA.data)))
			qDone <- err
		}()
		deadline := time.Now().Add(time.Second)
		for svc.Stats().Queued < 1 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		qCancel()
		if err := <-qDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued borrow cancel err = %v, want context.Canceled", err)
		}
		if queuedRA.reads.Load() != 0 {
			queuedRead.Store(true)
		}
		close(blocker.release)
		if err := <-activeDone; err == nil {
			t.Fatalf("expected error from blockingReaderAt")
		}
		if queuedRead.Load() {
			t.Fatalf("canceled queued borrowed source was read")
		}
	})
}
