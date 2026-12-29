package pdf

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type ownedTestSource struct {
	reader *bytes.Reader
	size   int64
	closes atomic.Int32
}

func newOwnedTestSource(data []byte) *ownedTestSource {
	cp := bytes.Clone(data)
	return &ownedTestSource{
		reader: bytes.NewReader(cp),
		size:   int64(len(cp)),
	}
}

func (s *ownedTestSource) ReadAt(p []byte, off int64) (int, error) {
	if s.closes.Load() > 0 {
		panic("job-owned source read after Close")
	}
	return s.reader.ReadAt(p, off)
}

func (s *ownedTestSource) Size() int64 { return s.size }

func (s *ownedTestSource) Close() error {
	s.closes.Add(1)
	return nil
}

func TestServiceCoalescedRenderSourceOwnershipAndBudget(t *testing.T) {
	var renderStarts atomic.Int32
	var cleanups atomic.Int32
	gate := make(chan struct{})

	svc, err := NewService(ServiceOptions{
		Runtime: RuntimeOptions{
			OnCallStart: func(op string) {
				if op == "render" {
					renderStarts.Add(1)
					<-gate
				}
			},
			OnCleanupDone: func(op string) {
				if op == "render" {
					cleanups.Add(1)
				}
			},
		},
		Pool: PoolOptions{
			Workers:                2,
			WaitTimeout:            45 * time.Second,
			JobTimeout:             60 * time.Second,
			MaxRetainedResultBytes: 64 << 20,
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = svc.Stop() }()

	pdfBytes := loadFixture(t, "multipage.pdf")
	var opens atomic.Int32
	var srcPtr atomic.Pointer[ownedTestSource]
	opener := func(ctx context.Context) (Source, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		opens.Add(1)
		s := newOwnedTestSource(pdfBytes)
		srcPtr.Store(s)
		return s, nil
	}
	req := RenderRequest{PageIndex: 0, MaxWidth: 64, MaxHeight: 64, Format: RenderFormatPNG}

	// Waiter 1 cancels after render starts; waiter 2 stays attached and succeeds.
	ctx1, cancel1 := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	err1Ch := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := svc.RenderPage(ctx1, "rev-shared", req, opener)
		err1Ch <- err
	}()

	deadline := time.Now().Add(2 * time.Second)
	for renderStarts.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	lease2Ch := make(chan *ResultLease, 1)
	err2Ch := make(chan error, 1)
	lease3Ch := make(chan *ResultLease, 1)
	err3Ch := make(chan error, 1)
	for _, pair := range []struct {
		lc chan *ResultLease
		ec chan error
	}{
		{lease2Ch, err2Ch},
		{lease3Ch, err3Ch},
	} {
		wg.Add(1)
		go func(lc chan *ResultLease, ec chan error) {
			defer wg.Done()
			l, err := svc.RenderPage(context.Background(), "rev-shared", req, opener)
			lc <- l
			ec <- err
		}(pair.lc, pair.ec)
	}

	for svc.Stats().Waiting < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if svc.Stats().Waiting != 3 {
		t.Fatalf("expected 3 coalesced waiters, got %d", svc.Stats().Waiting)
	}

	cancel1()
	if err := <-err1Ch; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter 1 err = %v, want context.Canceled", err)
	}
	// Job-owned source must NOT be closed yet because waiters 2 and 3 remain.
	if s := srcPtr.Load(); s == nil || s.closes.Load() != 0 {
		t.Fatalf("job-owned source closed prematurely while shared waiters active")
	}

	close(gate)
	if err := <-err2Ch; err != nil {
		t.Fatalf("waiter 2 render failed: %v", err)
	}
	if err := <-err3Ch; err != nil {
		t.Fatalf("waiter 3 render failed: %v", err)
	}
	l2 := <-lease2Ch
	l3 := <-lease3Ch
	wg.Wait()

	if opens.Load() != 1 || renderStarts.Load() != 1 || cleanups.Load() != 1 {
		t.Fatalf("expected 1 open/render/cleanup, got opens=%d starts=%d cleanups=%d",
			opens.Load(), renderStarts.Load(), cleanups.Load())
	}
	if s := srcPtr.Load(); s.closes.Load() != 1 {
		t.Fatalf("job-owned source closes = %d, want 1", s.closes.Load())
	}

	b2 := l2.CopyBytes()
	b3 := l3.CopyBytes()
	if !bytes.Equal(b2, b3) {
		t.Fatalf("coalesced waiters received different bytes")
	}
	assertPixelNear(t, decodePNG(t, b2), 16, 32, 255, 0, 0, 5)

	if svc.Stats().RetainedBytes != int64(len(b2)) {
		t.Fatalf("retained bytes = %d, want %d", svc.Stats().RetainedBytes, len(b2))
	}
	l2.Release()
	if svc.Stats().RetainedBytes != int64(len(b2)) {
		t.Fatalf("retained bytes dropped before last lease released")
	}
	l3.Release()
	if svc.Stats().RetainedBytes != 0 {
		t.Fatalf("retained bytes after all leases released = %d, want 0", svc.Stats().RetainedBytes)
	}
}

func TestServiceRealCancellationHealthyRetryAndShutdown(t *testing.T) {
	var cleanups atomic.Int32
	svc, err := NewService(ServiceOptions{
		Runtime: RuntimeOptions{
			OnCleanupDone: func(string) { cleanups.Add(1) },
		},
		Pool: PoolOptions{
			Workers:     2,
			WaitTimeout: 45 * time.Second,
			JobTimeout:  60 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	pdfBytes := loadFixture(t, "multipage.pdf")
	opener := func(context.Context) (Source, error) { return NewBytesSource(pdfBytes), nil }

	// Coalesced inspect.
	info, err := svc.Inspect(context.Background(), "rev-inspect-1", opener)
	if err != nil || info.PageCount != 3 {
		t.Fatalf("Inspect = (%+v, %v), want count=3", info, err)
	}

	// Real active WASM cancellation through Service.
	cancelCtx, abort := context.WithCancel(context.Background())
	timer := time.AfterFunc(2*time.Millisecond, abort)
	_, err = svc.RenderPage(cancelCtx, "rev-cancel", RenderRequest{
		PageIndex: 1,
		MaxWidth:  4096,
		MaxHeight: 4096,
	}, opener)
	timer.Stop()
	abort()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled RenderPage err = %v, want context.Canceled", err)
	}

	// Wait briefly for detached worker cleanup to finish before checking stats.
	deadline := time.Now().Add(2 * time.Second)
	for svc.Stats().Active > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Healthy retry render after cancellation.
	lease, err := svc.RenderPage(context.Background(), "rev-retry", RenderRequest{
		PageIndex: 2,
		MaxWidth:  80,
		MaxHeight: 80,
		Format:    RenderFormatPNG,
	}, opener)
	if err != nil {
		t.Fatalf("healthy retry RenderPage: %v", err)
	}
	assertPixelNear(t, decodePNG(t, lease.CopyBytes()), 40, 20, 0, 0, 255, 5)
	lease.Release()

	// Whole-service drain and close.
	if err := svc.Stop(); err != nil {
		t.Fatalf("Service.Stop: %v", err)
	}
	if st := svc.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 || st.RetainedBytes != 0 {
		t.Fatalf("non-zero state after Service.Stop: %+v", st)
	}
	if _, err := svc.Inspect(context.Background(), "rev-after-stop", opener); !errors.Is(err, ErrShutdown) {
		t.Fatalf("Inspect after Stop err = %v, want ErrShutdown", err)
	}
}
