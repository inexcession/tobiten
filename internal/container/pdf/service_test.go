package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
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
			WaitTimeout:            30 * time.Second,
			JobTimeout:             DefaultJobTimeout,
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
	warmTestRuntime(t, svc)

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
	warmTestRuntime(t, svc)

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

type delayedCloseSource struct {
	reader     *bytes.Reader
	size       int64
	closeDelay time.Duration
	closes     atomic.Int32
}

func (s *delayedCloseSource) ReadAt(p []byte, off int64) (int, error) {
	return s.reader.ReadAt(p, off)
}

func (s *delayedCloseSource) Size() int64 { return s.size }

func (s *delayedCloseSource) Close() error {
	s.closes.Add(1)
	time.Sleep(s.closeDelay)
	return nil
}

func TestServiceInspectDelayedClosePastDeadlineAndActiveBudget(t *testing.T) {
	pdfBytes := loadFixture(t, "multipage.pdf")

	t.Run("delayed source close past job deadline rejects inspection success", func(t *testing.T) {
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

		// Warm compilation cache on normal deadline.
		warmOpener := func(context.Context) (Source, error) { return NewBytesSource(pdfBytes), nil }
		if _, err := svc.Inspect(context.Background(), "warm", warmOpener); err != nil {
			t.Fatalf("warm inspect: %v", err)
		}

		// Now tighten JobTimeout on a fresh pool sharing the same warmed Runtime.
		// Warmed Inspect completes well under 1.5s even under -race; delayed Close
		// sleeps past the deadline so the post-Close context check rejects success.
		tightPool, err := NewPool(PoolOptions{
			Workers:     1,
			WaitTimeout: 5 * time.Second,
			JobTimeout:  1500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewPool tight: %v", err)
		}
		if err := tightPool.Start(context.Background()); err != nil {
			t.Fatalf("Start tight: %v", err)
		}
		defer tightPool.Stop()

		tightSvc := &Service{runtime: svc.runtime, pool: tightPool, started: true}
		src := &delayedCloseSource{reader: bytes.NewReader(pdfBytes), size: int64(len(pdfBytes)), closeDelay: 2 * time.Second}
		info, err := tightSvc.Inspect(context.Background(), "slow-close", func(context.Context) (Source, error) {
			return src, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("delayed close inspect err = %v, want context.DeadlineExceeded", err)
		}
		if info.PageCount != 0 {
			t.Fatalf("delayed close leaked metadata: %+v", info)
		}
		if src.closes.Load() != 1 {
			t.Fatalf("source closes = %d, want 1", src.closes.Load())
		}
		// Healthy retry succeeds on the same warmed runtime after delayed close finishes.
		okInfo, err := svc.Inspect(context.Background(), "healthy-after-deadline", warmOpener)
		if err != nil || okInfo.PageCount != 3 {
			t.Fatalf("healthy retry inspect = (%+v, %v), want count=3", okInfo, err)
		}
	})

	t.Run("active encoding refuses before unaccounted allocation when budget occupied", func(t *testing.T) {
		// Render once with an ample budget to measure the exact encoded size.
		var renderCalls atomic.Int32
		svc, err := NewService(ServiceOptions{
			Runtime: RuntimeOptions{
				OnCallStart: func(op string) {
					if op == "render" {
						renderCalls.Add(1)
					}
				},
			},
			Pool: PoolOptions{
				Workers:                2,
				WaitTimeout:            30 * time.Second,
				JobTimeout:             DefaultJobTimeout,
				MaxRetainedResultBytes: 64 << 20,
			},
		})
		if err != nil {
			t.Fatalf("NewService measure: %v", err)
		}
		if err := svc.Start(context.Background()); err != nil {
			t.Fatalf("Start measure: %v", err)
		}
		defer func() { _ = svc.Stop() }()
		warmTestRuntime(t, svc)

		req := RenderRequest{PageIndex: 0, MaxWidth: 32, MaxHeight: 32, Format: RenderFormatPNG}
		opener := func(ctx context.Context) (Source, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return NewBytesSource(pdfBytes), nil
		}
		sample, err := svc.RenderPage(context.Background(), "sample", req, opener)
		if err != nil {
			t.Fatalf("sample render: %v", err)
		}
		exactSize := sample.Size()
		sample.Release()

		// Build a tight pool sharing the warmed Runtime whose aggregate budget equals
		// exactly one rendered page (exactSize bytes).
		tightPool, err := NewPool(PoolOptions{
			Workers:                2,
			WaitTimeout:            10 * time.Second,
			JobTimeout:             DefaultJobTimeout,
			MaxRetainedResultBytes: exactSize,
		})
		if err != nil {
			t.Fatalf("NewPool tight: %v", err)
		}
		if err := tightPool.Start(context.Background()); err != nil {
			t.Fatalf("Start tight: %v", err)
		}
		defer tightPool.Stop()

		tightSvc := &Service{runtime: svc.runtime, pool: tightPool, started: true}
		first, err := tightSvc.RenderPage(context.Background(), "held-1", req, opener)
		if err != nil {
			t.Fatalf("first tight render: %v", err)
		}
		if got := tightSvc.Stats().RetainedBytes; got != exactSize {
			t.Fatalf("retained after first = %d, want %d", got, exactSize)
		}

		// A distinct second render must refuse with ErrResultBudgetExceeded BEFORE
		// invoking the WASM renderer or allocating an unaccounted encoded buffer.
		callsBefore := renderCalls.Load()
		_, err = tightSvc.RenderPage(context.Background(), "distinct-2", req, opener)
		if !errors.Is(err, ErrResultBudgetExceeded) {
			t.Fatalf("second distinct render err = %v, want ErrResultBudgetExceeded", err)
		}
		if renderCalls.Load() != callsBefore {
			t.Fatalf("expected second render refused before guest call: before=%d after=%d", callsBefore, renderCalls.Load())
		}
		if tightPool.Budget().Peak() > exactSize {
			t.Fatalf("budget peak %d exceeded limit %d", tightPool.Budget().Peak(), exactSize)
		}

		// Simultaneous two-job test after releasing first lease: peak never exceeds exactSize.
		first.Release()
		if tightSvc.Stats().RetainedBytes != 0 {
			t.Fatalf("retained after release = %d, want 0", tightSvc.Stats().RetainedBytes)
		}
		var wg sync.WaitGroup
		leases := make([]*ResultLease, 2)
		errs := make([]error, 2)
		for i, rev := range []string{"race-1", "race-2"} {
			wg.Add(1)
			go func(idx int, r string) {
				defer wg.Done()
				l, e := tightSvc.RenderPage(context.Background(), r, req, opener)
				leases[idx] = l
				errs[idx] = e
			}(i, rev)
		}
		wg.Wait()
		succeeded := 0
		for i := range 2 {
			if errs[i] == nil && leases[i] != nil {
				succeeded++
				leases[i].Release()
			} else if !errors.Is(errs[i], ErrResultBudgetExceeded) {
				t.Fatalf("concurrent job %d unexpected err = %v", i, errs[i])
			}
		}
		if succeeded != 1 {
			t.Fatalf("expected exactly 1 of 2 simultaneous jobs to fit exactSize budget, got %d", succeeded)
		}
		if tightPool.Budget().Peak() > exactSize {
			t.Fatalf("concurrent peak %d exceeded limit %d", tightPool.Budget().Peak(), exactSize)
		}
		if tightSvc.Stats().RetainedBytes != 0 {
			t.Fatalf("retained after concurrent cleanup = %d, want 0", tightSvc.Stats().RetainedBytes)
		}
	})
}

func buildMultiStripePDF() []byte {
	var content bytes.Buffer
	// Alternating diagonal-ish bars produce >8 KiB of encoded JPEG/PNG bytes so
	// image/jpeg flushes multiple 4 KiB chunks and exercises budgetedBuffer growth.
	for i := range 64 {
		x := float64(i * 4)
		if i%2 == 0 {
			content.WriteString("1 0 0 rg ")
		} else {
			content.WriteString("0 0 1 rg ")
		}
		fmt.Fprintf(&content, "%.0f 0 4 256 re f\n", x)
	}
	c := content.String()
	return buildSyntheticPDF([]string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
		"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 256 256] /Resources << >> /Contents 4 0 R >>",
		fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(c), c),
	})
}

func TestServiceActiveBudgetGrowthOverlap(t *testing.T) {
	pdfBytes := buildMultiStripePDF()
	opener := func(ctx context.Context) (Source, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return NewBytesSource(pdfBytes), nil
	}

	svc, err := NewService(ServiceOptions{
		Pool: PoolOptions{
			Workers:                2,
			WaitTimeout:            30 * time.Second,
			JobTimeout:             DefaultJobTimeout,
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
	warmTestRuntime(t, svc)

	// Measure a render whose JPEG output exceeds Go's 4 KiB internal encoder
	// flush buffer so budgetedBuffer receives multiple writes and must grow.
	req := RenderRequest{PageIndex: 0, MaxWidth: 512, MaxHeight: 512, Format: RenderFormatJPEG, Quality: 95}
	sample, err := svc.RenderPage(context.Background(), "growth-sample", req, opener)
	if err != nil {
		t.Fatalf("sample render: %v", err)
	}
	exactSize := sample.Size()
	sample.Release()
	if exactSize <= 4096 {
		t.Fatalf("expected encoded JPEG > 4096 bytes to force multi-write growth, got %d", exactSize)
	}

	// Cap strictly at exactSize: initial 4096-byte flush succeeds, then the
	// overlapping growth replacement cannot fit inside exactSize -> ErrResultBudgetExceeded.
	refusePool, err := NewPool(PoolOptions{
		Workers:                1,
		WaitTimeout:            10 * time.Second,
		JobTimeout:             DefaultJobTimeout,
		MaxRetainedResultBytes: exactSize,
	})
	if err != nil {
		t.Fatalf("NewPool refuse: %v", err)
	}
	if err := refusePool.Start(context.Background()); err != nil {
		t.Fatalf("Start refuse: %v", err)
	}
	defer refusePool.Stop()

	refuseSvc := &Service{runtime: svc.runtime, pool: refusePool, started: true}
	_, err = refuseSvc.RenderPage(context.Background(), "growth-refuse", req, opener)
	if !errors.Is(err, ErrResultBudgetExceeded) {
		t.Fatalf("growth-overlap render err = %v, want ErrResultBudgetExceeded (exactSize=%d)", err, exactSize)
	}
	if refusePool.Budget().Peak() > exactSize {
		t.Fatalf("refuse peak %d exceeded limit %d", refusePool.Budget().Peak(), exactSize)
	}
	if refuseSvc.Stats().RetainedBytes != 0 {
		t.Fatalf("retained after refused growth = %d, want 0", refuseSvc.Stats().RetainedBytes)
	}

	// With enough headroom for overlapping growth, render succeeds cleanly.
	roomLimit := exactSize * 3
	roomPool, err := NewPool(PoolOptions{
		Workers:                1,
		WaitTimeout:            10 * time.Second,
		JobTimeout:             DefaultJobTimeout,
		MaxRetainedResultBytes: roomLimit,
	})
	if err != nil {
		t.Fatalf("NewPool room: %v", err)
	}
	if err := roomPool.Start(context.Background()); err != nil {
		t.Fatalf("Start room: %v", err)
	}
	defer roomPool.Stop()

	roomSvc := &Service{runtime: svc.runtime, pool: roomPool, started: true}
	lease, err := roomSvc.RenderPage(context.Background(), "growth-ok", req, opener)
	if err != nil {
		t.Fatalf("headroom growth render: %v", err)
	}
	if roomPool.Budget().Peak() > roomLimit {
		t.Fatalf("room peak %d exceeded limit %d", roomPool.Budget().Peak(), roomLimit)
	}
	if lease.Size() != exactSize {
		t.Fatalf("headroom lease size = %d, want %d", lease.Size(), exactSize)
	}
	assertPixelNear(t, decodeJPEG(t, lease.CopyBytes()), 2, 128, 255, 0, 0, 30)
	lease.Release()
	if roomSvc.Stats().RetainedBytes != 0 {
		t.Fatalf("retained after release = %d, want 0", roomSvc.Stats().RetainedBytes)
	}

	// Reuse the already-warmed runtime to verify CountPages and CountPagesBorrowed
	// without triggering another cold WASM compilation.
	t.Run("count_only_and_borrowed_admission", func(t *testing.T) {
		var opsMu sync.Mutex
		var ops []string
		recRT := &Runtime{
			memoryLimitPages: svc.runtime.memoryLimitPages,
			maxPages:         svc.runtime.maxPages,
			maxDimension:     svc.runtime.maxDimension,
			maxPixels:        svc.runtime.maxPixels,
			maxEncodedBytes:  svc.runtime.maxEncodedBytes,
			logSinkBytes:     svc.runtime.logSinkBytes,
			virtualPath:      svc.runtime.virtualPath,
			cache:            svc.runtime.cache,
			onCallStart: func(op string) {
				opsMu.Lock()
				ops = append(ops, op)
				opsMu.Unlock()
			},
		}
		// Interactive pool uses overall caller wait (5s so warmed -race count completes).
		countPool, err := NewPool(PoolOptions{
			Workers:     1,
			QueueSize:   2,
			WaitTimeout: 5 * time.Second,
			JobTimeout:  15 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewPool count: %v", err)
		}
		if err := countPool.Start(context.Background()); err != nil {
			t.Fatalf("Start count: %v", err)
		}
		defer countPool.Stop()

		// Scanner admission pool uses a 100ms queue-only wait timeout while a warmed
		// -race CountPages execution takes ~300ms: proves started work finishes cleanly
		// while blocked unstarted work times out without reading the borrowed source.
		admPool, err := NewPool(PoolOptions{
			Workers:     1,
			QueueSize:   2,
			WaitTimeout: 100 * time.Millisecond,
			JobTimeout:  15 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewPool adm: %v", err)
		}
		if err := admPool.Start(context.Background()); err != nil {
			t.Fatalf("Start adm: %v", err)
		}
		defer admPool.Stop()

		countSvc := &Service{runtime: recRT, pool: countPool, started: true}
		admSvc := &Service{runtime: recRT, pool: admPool, started: true}
		mp := loadFixture(t, "multipage.pdf")
		var opened atomic.Int32
		var lastSrc atomic.Pointer[ownedTestSource]
		srcOpener := func(context.Context) (Source, error) {
			opened.Add(1)
			s := newOwnedTestSource(mp)
			lastSrc.Store(s)
			return s, nil
		}

		// Revision-bound CountPages runs count op and closes worker-owned source.
		n, err := countSvc.CountPages(context.Background(), "rev-count-1", srcOpener)
		if err != nil || n != 3 {
			t.Fatalf("CountPages = (%d, %v), want 3", n, err)
		}
		if s := lastSrc.Load(); s == nil || s.closes.Load() != 1 {
			t.Fatalf("worker-owned source not closed once after CountPages")
		}

		// Borrowed count-only uses count op, completes past 100ms admission wait once started, and does not retain ReaderAt.
		tr := &trackingReaderAt{data: mp}
		n2, err := admSvc.CountPagesBorrowed(context.Background(), tr, int64(len(mp)))
		if err != nil || n2 != 3 {
			t.Fatalf("CountPagesBorrowed = (%d, %v), want 3", n2, err)
		}
		tr.closed.Store(true)
		if tr.reads.Load() == 0 {
			t.Fatal("CountPagesBorrowed did not read borrowed source")
		}

		opsMu.Lock()
		gotOps := append([]string(nil), ops...)
		opsMu.Unlock()
		if len(gotOps) != 2 || gotOps[0] != "count" || gotOps[1] != "count" {
			t.Fatalf("runtime ops = %v, want [count count]", gotOps)
		}

		// Blocked worker past admission WaitTimeout returns ErrWaitTimeout without reading borrowed source.
		started := make(chan struct{})
		release := make(chan struct{})
		holdErr := make(chan error, 1)
		go func() {
			_, e := admPool.Execute(context.Background(), WorkKey{Kind: WorkKindInspect, Revision: "rev-count-1", PageIndex: -1}, 5*time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				close(started)
				select {
				case <-release:
					return PoolResult{}, nil
				case <-jobCtx.Done():
					return PoolResult{}, jobCtx.Err()
				}
			})
			holdErr <- e
		}()
		<-started

		unread := &trackingReaderAt{data: mp}
		_, busyErr := admSvc.CountPagesBorrowed(context.Background(), unread, int64(len(mp)))
		close(release)
		if e := <-holdErr; e != nil {
			t.Fatalf("blocker err: %v", e)
		}
		if !errors.Is(busyErr, ErrWaitTimeout) {
			t.Fatalf("blocked CountPagesBorrowed err = %v, want ErrWaitTimeout", busyErr)
		}
		if unread.reads.Load() != 0 {
			t.Fatalf("expired unstarted CountPagesBorrowed read borrowed source %d times", unread.reads.Load())
		}
	})
}

type panicOwnedSource struct {
	reader       *bytes.Reader
	size         int64
	panicOnSize  bool
	panicOnClose bool
	closes       atomic.Int32
}

func (s *panicOwnedSource) ReadAt(p []byte, off int64) (int, error) {
	return s.reader.ReadAt(p, off)
}

func (s *panicOwnedSource) Size() int64 {
	if s.panicOnSize {
		panic("synthetic source.Size panic")
	}
	return s.size
}

func (s *panicOwnedSource) Close() error {
	s.closes.Add(1)
	if s.panicOnClose {
		panic("synthetic source.Close panic")
	}
	return nil
}

func TestService_OwnedSourceAndBufferPanicCleanup(t *testing.T) {
	data := buildMultiStripePDF()
	svc, err := NewService(ServiceOptions{
		Pool: PoolOptions{Workers: 1, WaitTimeout: 30 * time.Second, JobTimeout: DefaultJobTimeout},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if stopErr := svc.Stop(); stopErr != nil {
			t.Fatalf("Stop: %v", stopErr)
		}
	}()
	warmTestRuntime(t, svc)

	t.Run("CountPages panic in Size closes owned source", func(t *testing.T) {
		src := &panicOwnedSource{reader: bytes.NewReader(data), size: int64(len(data)), panicOnSize: true}
		_, err := svc.CountPages(context.Background(), "rev-size-panic", func(context.Context) (Source, error) {
			return src, nil
		})
		if !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("CountPages err = %v, want container.ErrWorkerPanic", err)
		}
		if src.closes.Load() != 1 {
			t.Fatalf("src closes = %d, want 1", src.closes.Load())
		}
	})

	t.Run("RenderPage panic in Size closes owned source without budget leak", func(t *testing.T) {
		src := &panicOwnedSource{reader: bytes.NewReader(data), size: int64(len(data)), panicOnSize: true}
		lease, err := svc.RenderPage(context.Background(), "rev-render-size-panic", RenderRequest{
			PageIndex: 0,
			MaxWidth:  128,
			MaxHeight: 128,
			Format:    RenderFormatPNG,
		}, func(context.Context) (Source, error) {
			return src, nil
		})
		if lease != nil {
			lease.Release()
			t.Fatal("expected nil lease on panic")
		}
		if !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("RenderPage err = %v, want container.ErrWorkerPanic", err)
		}
		if src.closes.Load() != 1 {
			t.Fatalf("src closes = %d, want 1", src.closes.Load())
		}
		if inUse := svc.Pool().Budget().InUse(); inUse != 0 {
			t.Fatalf("budget leaked %d bytes", inUse)
		}
	})

	t.Run("RenderPage panic in Close after budgeted render releases buffer", func(t *testing.T) {
		src := &panicOwnedSource{reader: bytes.NewReader(data), size: int64(len(data)), panicOnClose: true}
		lease, err := svc.RenderPage(context.Background(), "rev-render-close-panic", RenderRequest{
			PageIndex: 0,
			MaxWidth:  128,
			MaxHeight: 128,
			Format:    RenderFormatPNG,
		}, func(context.Context) (Source, error) {
			return src, nil
		})
		if lease != nil {
			lease.Release()
			t.Fatal("expected nil lease on Close panic")
		}
		if !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("RenderPage err = %v, want container.ErrWorkerPanic", err)
		}
		if src.closes.Load() != 1 {
			t.Fatalf("src closes = %d, want 1 (no double close)", src.closes.Load())
		}
		if inUse := svc.Pool().Budget().InUse(); inUse != 0 {
			t.Fatalf("budget leaked %d bytes after Close panic", inUse)
		}
	})

	t.Run("healthy retry succeeds after panics", func(t *testing.T) {
		lease, err := svc.RenderPage(context.Background(), "rev-render-healthy", RenderRequest{
			PageIndex: 0,
			MaxWidth:  128,
			MaxHeight: 128,
			Format:    RenderFormatPNG,
		}, func(context.Context) (Source, error) {
			return newOwnedTestSource(data), nil
		})
		if err != nil {
			t.Fatalf("healthy RenderPage err = %v", err)
		}
		defer lease.Release()
		if lease.Size() <= 0 {
			t.Fatalf("expected non-empty rendered output, got %d", lease.Size())
		}
	})
}
