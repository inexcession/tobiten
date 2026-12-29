package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolConfigDefaultsAndValidation(t *testing.T) {
	p, err := NewPool(PoolOptions{})
	if err != nil {
		t.Fatalf("NewPool defaults: %v", err)
	}
	if p.Workers() != DefaultWorkers || p.QueueSize() != DefaultWorkers*2 || p.MaxWaiters() != DefaultMaxWaiters || p.WaitTimeout() != DefaultWaitTimeout || p.JobTimeout() != DefaultJobTimeout {
		t.Fatalf("unexpected pool defaults: workers=%d queue=%d waiters=%d wait=%s job=%s",
			p.Workers(), p.QueueSize(), p.MaxWaiters(), p.WaitTimeout(), p.JobTimeout())
	}
	if p.Budget().Limit() != DefaultMaxRetainedResultBytes {
		t.Fatalf("budget limit = %d, want %d", p.Budget().Limit(), DefaultMaxRetainedResultBytes)
	}

	for _, tc := range []struct {
		name string
		opts PoolOptions
	}{
		{name: "workers gt max", opts: PoolOptions{Workers: 3}},
		{name: "negative workers", opts: PoolOptions{Workers: -1}},
		{name: "negative queue", opts: PoolOptions{QueueSize: -1}},
		{name: "negative waiters", opts: PoolOptions{MaxWaiters: -1}},
		{name: "negative wait timeout", opts: PoolOptions{WaitTimeout: -time.Second}},
		{name: "negative job timeout", opts: PoolOptions{JobTimeout: -time.Second}},
		{name: "negative result budget", opts: PoolOptions{MaxRetainedResultBytes: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewPool(tc.opts); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestPoolCoalescingAndDistinctKeys(t *testing.T) {
	p, err := NewPool(PoolOptions{Workers: 2, WaitTimeout: 2 * time.Second, JobTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	keyA := WorkKey{Kind: WorkKindRender, Revision: "rev-1", PageIndex: 0, MaxWidth: 100, MaxHeight: 100, Format: RenderFormatPNG}
	keyB := WorkKey{Kind: WorkKindRender, Revision: "rev-2", PageIndex: 0, MaxWidth: 100, MaxHeight: 100, Format: RenderFormatPNG}
	keyC := WorkKey{Kind: WorkKindRender, Revision: "rev-1", PageIndex: 1, MaxWidth: 100, MaxHeight: 100, Format: RenderFormatPNG}
	keyD := WorkKey{Kind: WorkKindRender, Revision: "rev-1", PageIndex: 0, MaxWidth: 200, MaxHeight: 100, Format: RenderFormatPNG}
	keyE := WorkKey{Kind: WorkKindRender, Revision: "rev-1", PageIndex: 0, MaxWidth: 100, MaxHeight: 100, Format: RenderFormatJPEG, Quality: 80}

	// 1. Coalesce 4 parallel waiters on identical keyA -> 1 execution, shared immutable bytes.
	var runs atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	const payload = "shared-render-bytes"

	var wg sync.WaitGroup
	leases := make([]*ResultLease, 4)
	errs := make([]error, 4)
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := p.Execute(context.Background(), keyA, time.Second, false, func(_ context.Context, budget *ResultBudget) (PoolResult, error) {
				runs.Add(1)
				select {
				case started <- struct{}{}:
				default:
				}
				<-release
				lease, err := newResultLease(budget, RenderedOutput{
					PageIndex: 0, Width: 10, Height: 10, Format: RenderFormatPNG, Data: []byte(payload),
				})
				if err != nil {
					return PoolResult{}, err
				}
				return PoolResult{Lease: lease}, nil
			})
			leases[idx] = res.Lease
			errs[idx] = err
		}(i)
	}
	<-started
	deadline := time.Now().Add(time.Second)
	for p.Stats().Waiting < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if p.Stats().Waiting != 4 {
		t.Fatalf("waiting = %d, want 4 coalesced waiters", p.Stats().Waiting)
	}
	close(release)
	wg.Wait()

	if runs.Load() != 1 {
		t.Fatalf("renderer ran %d times, want 1", runs.Load())
	}
	for i, l := range leases {
		if errs[i] != nil || l == nil {
			t.Fatalf("waiter %d failed: lease=%v err=%v", i, l, errs[i])
		}
		got, err := io.ReadAll(l.Open())
		if err != nil || string(got) != payload {
			t.Fatalf("waiter %d bytes = %q err=%v", i, got, err)
		}
		// CopyBytes protects backing array from caller mutation.
		cp := l.CopyBytes()
		cp[0] = 'X'
		if got2 := l.CopyBytes(); string(got2) != payload {
			t.Fatalf("backing bytes mutated by caller: %q", got2)
		}
	}
	// Retained budget remains occupied until the FINAL lease is released.
	if got := p.Budget().InUse(); got != int64(len(payload)) {
		t.Fatalf("retained bytes before release = %d, want %d", got, len(payload))
	}
	for i := range 3 {
		leases[i].Release()
		if got := p.Budget().InUse(); got != int64(len(payload)) {
			t.Fatalf("retained bytes dropped early after releasing %d/4 leases: %d", i+1, got)
		}
	}
	leases[3].Release()
	leases[3].Release() // idempotent
	if got := p.Budget().InUse(); got != 0 {
		t.Fatalf("retained bytes after final release = %d, want 0", got)
	}

	// 2. Distinct keys do not coalesce.
	var distinctRuns atomic.Int32
	for _, k := range []WorkKey{keyA, keyB, keyC, keyD, keyE, {Kind: WorkKindRender}} {
		res, err := p.Execute(context.Background(), k, time.Second, false, func(_ context.Context, _ *ResultBudget) (PoolResult, error) {
			distinctRuns.Add(1)
			return PoolResult{}, nil
		})
		if err != nil {
			t.Fatalf("distinct key %+v failed: %v", k, err)
		}
		if res.Lease != nil {
			res.Lease.Release()
		}
	}
	if distinctRuns.Load() != 6 {
		t.Fatalf("distinct runs = %d, want 6", distinctRuns.Load())
	}
}

func TestPoolQueueWaiterCapsAndDetach(t *testing.T) {
	p, err := NewPool(PoolOptions{
		Workers:     1,
		QueueSize:   1,
		MaxWaiters:  3,
		WaitTimeout: 2 * time.Second,
		JobTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	activeStarted := make(chan struct{})
	activeRelease := make(chan struct{})
	keyActive := WorkKey{Kind: WorkKindRender, Revision: "active", PageIndex: 0}
	keyQueued := WorkKey{Kind: WorkKindRender, Revision: "queued", PageIndex: 0}
	keyOverflow := WorkKey{Kind: WorkKindRender, Revision: "overflow", PageIndex: 0}

	var wg sync.WaitGroup
	// Waiter 1 (active) - will cancel while waiter 2 stays attached.
	ctx1, cancel1 := context.WithCancel(context.Background())
	err1Ch := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := p.Execute(ctx1, keyActive, 2*time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
			close(activeStarted)
			select {
			case <-activeRelease:
				return PoolResult{Info: DocumentInfo{PageCount: 7}}, nil
			case <-jobCtx.Done():
				return PoolResult{}, jobCtx.Err()
			}
		})
		err1Ch <- err
	}()
	<-activeStarted

	// Waiter 2 (joins active) - must succeed even after waiter 1 cancels.
	deadline := time.Now().Add(time.Second)
	err2Ch := make(chan error, 1)
	res2 := make(chan DocumentInfo, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		r, err := p.Execute(context.Background(), keyActive, 2*time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
			return PoolResult{}, errors.New("should not run twice")
		})
		res2 <- r.Info
		err2Ch <- err
	}()
	for p.Stats().Waiting < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Waiter 3 (fills the queue slot).
	var queuedRan atomic.Bool
	ctx3, cancel3 := context.WithCancel(context.Background())
	err3Ch := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := p.Execute(ctx3, keyQueued, 2*time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
			queuedRan.Store(true)
			return PoolResult{}, nil
		})
		err3Ch <- err
	}()
	for p.Stats().Waiting < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Waiter 4 exceeds MaxWaiters=3.
	if _, err := p.Execute(context.Background(), keyActive, time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
		return PoolResult{}, nil
	}); !errors.Is(err, ErrWaitersFull) {
		t.Fatalf("4th waiter err = %v, want ErrWaitersFull", err)
	}

	// Cancel waiter 3 (sole waiter on queued job) -> abandons queued slot immediately.
	cancel3()
	if err := <-err3Ch; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled queued waiter err = %v, want context.Canceled", err)
	}

	// Enqueue overflow + extra to verify queue capacity is enforced and freed.
	ctx4, cancel4 := context.WithCancel(context.Background())
	err4Ch := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := p.Execute(ctx4, keyOverflow, 2*time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
			return PoolResult{}, nil
		})
		err4Ch <- err
	}()
	for p.Stats().Queued < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Cancel waiter 1 on active job; waiter 2 must keep the active job alive.
	cancel1()
	if err := <-err1Ch; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter 1 err = %v, want context.Canceled", err)
	}
	cancel4()
	if err := <-err4Ch; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter 4 err = %v, want context.Canceled", err)
	}

	close(activeRelease)
	if err := <-err2Ch; err != nil {
		t.Fatalf("waiter 2 should succeed after waiter 1 detached: %v", err)
	}
	if info := <-res2; info.PageCount != 7 {
		t.Fatalf("waiter 2 page count = %d, want 7", info.PageCount)
	}
	wg.Wait()
	if queuedRan.Load() {
		t.Fatalf("abandoned queued job must never execute")
	}
}

func TestPoolQueueFullTimeoutFailureRetryBudgetAndShutdown(t *testing.T) {
	p, err := NewPool(PoolOptions{
		Workers:                1,
		QueueSize:              1,
		MaxWaiters:             32,
		WaitTimeout:            40 * time.Millisecond,
		JobTimeout:             120 * time.Millisecond,
		MaxRetainedResultBytes: 10,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	// 1. Queue full refusal.
	block := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "r1"}, time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
			close(started)
			<-block
			return PoolResult{}, nil
		})
	}()
	<-started
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "r2"}, time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
			return PoolResult{}, nil
		})
	}()
	deadline := time.Now().Add(time.Second)
	for p.Stats().Queued < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if _, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "r3"}, time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
		return PoolResult{}, nil
	}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("queue full err = %v, want ErrQueueFull", err)
	}
	close(block)
	wg.Wait()

	// 2. Caller wait timeout vs hard job deadline.
	_, err = p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "timeout"}, 25*time.Millisecond, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
		<-jobCtx.Done()
		return PoolResult{}, jobCtx.Err()
	})
	if !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("wait timeout err = %v, want ErrWaitTimeout", err)
	}

	// Hard job deadline when caller waits longer than JobTimeout.
	_, err = p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "hard-deadline"}, time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
		<-jobCtx.Done()
		return PoolResult{}, jobCtx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("job deadline err = %v, want context.DeadlineExceeded", err)
	}

	// 3. Renderer failure followed by successful retry on the same key.
	boom := errors.New("boom")
	_, err = p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "flaky"}, time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
		return PoolResult{}, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("failure err = %v, want boom", err)
	}
	retryRes, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "flaky"}, time.Second, false, func(_ context.Context, budget *ResultBudget) (PoolResult, error) {
		l, err := newResultLease(budget, RenderedOutput{Data: []byte("1234567890")})
		if err != nil {
			return PoolResult{}, err
		}
		return PoolResult{Lease: l}, nil
	})
	if err != nil || retryRes.Lease == nil {
		t.Fatalf("retry failed: %v", err)
	}

	// 4. Retained result budget exceeded while retryRes holds all 10 bytes.
	_, err = p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "over-budget"}, time.Second, false, func(_ context.Context, budget *ResultBudget) (PoolResult, error) {
		l, err := newResultLease(budget, RenderedOutput{Data: []byte("X")})
		if err != nil {
			return PoolResult{}, err
		}
		return PoolResult{Lease: l}, nil
	})
	if !errors.Is(err, ErrResultBudgetExceeded) {
		t.Fatalf("budget err = %v, want ErrResultBudgetExceeded", err)
	}
	retryRes.Lease.Release()

	// 5. Shutdown cancels active job and waits for cleanup before returning.
	var cleaned atomic.Bool
	shutStarted := make(chan struct{})
	shutErrCh := make(chan error, 1)
	go func() {
		_, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "shutdown"}, time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
			close(shutStarted)
			<-jobCtx.Done()
			time.Sleep(15 * time.Millisecond)
			cleaned.Store(true)
			return PoolResult{}, jobCtx.Err()
		})
		shutErrCh <- err
	}()
	<-shutStarted
	p.Stop()
	if !cleaned.Load() {
		t.Fatalf("Stop returned before active worker completed cleanup")
	}
	if err := <-shutErrCh; !errors.Is(err, ErrShutdown) {
		t.Fatalf("shutdown waiter err = %v, want ErrShutdown", err)
	}
	if st := p.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 || st.RetainedBytes != 0 {
		t.Fatalf("non-zero state after Stop: %+v", st)
	}
	if _, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "after"}, time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
		return PoolResult{}, nil
	}); !errors.Is(err, ErrShutdown) {
		t.Fatalf("post-Stop Execute err = %v, want ErrShutdown", err)
	}
}

func TestPoolWriteToAndFormatString(t *testing.T) {
	b, err := NewResultBudget(64)
	if err != nil {
		t.Fatalf("NewResultBudget: %v", err)
	}
	l, err := newResultLease(b, RenderedOutput{Data: []byte("abcdef")})
	if err != nil {
		t.Fatalf("newResultLease: %v", err)
	}
	var out bytes.Buffer
	n, err := l.WriteTo(&out)
	if err != nil || n != 6 || out.String() != "abcdef" {
		t.Fatalf("WriteTo = (%d, %q, %v)", n, out.String(), err)
	}
	buf := make([]byte, 3)
	rn, rerr := l.ReadAt(buf, 2)
	if rerr != nil || rn != 3 || string(buf) != "cde" {
		t.Fatalf("ReadAt = (%d, %q, %v)", rn, buf, rerr)
	}
	l.Release()
	if b.InUse() != 0 {
		t.Fatalf("InUse after Release = %d, want 0", b.InUse())
	}
	e := &WaitTimeoutError{Key: WorkKey{Kind: WorkKindRender, PageIndex: 2}, Timeout: time.Second}
	if !errors.Is(e, ErrWaitTimeout) || !bytes.Contains([]byte(e.Error()), []byte(fmt.Sprint(2))) {
		t.Fatalf("unexpected WaitTimeoutError: %v", e)
	}
}
