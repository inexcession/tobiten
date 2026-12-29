package pdf

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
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

func TestReaderMetadataOnlyAndBorrowedLifetime(t *testing.T) {
	svc, err := NewService(ServiceOptions{
		Pool: PoolOptions{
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
	defer func() { _ = svc.Stop() }()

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
	defer func() { _ = svc.Stop() }()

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
