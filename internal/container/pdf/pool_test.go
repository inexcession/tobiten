package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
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
		{name: "queue gt 2x workers (default 2)", opts: PoolOptions{QueueSize: 5}},
		{name: "queue gt 2x workers (workers 1)", opts: PoolOptions{Workers: 1, QueueSize: 3}},
		{name: "negative waiters", opts: PoolOptions{MaxWaiters: -1}},
		{name: "waiters gt max", opts: PoolOptions{MaxWaiters: DefaultMaxWaiters + 1}},
		{name: "negative wait timeout", opts: PoolOptions{WaitTimeout: -time.Second}},
		{name: "negative job timeout", opts: PoolOptions{JobTimeout: -time.Second}},
		{name: "negative result budget", opts: PoolOptions{MaxRetainedResultBytes: -1}},
		{name: "result budget gt max", opts: PoolOptions{MaxRetainedResultBytes: DefaultMaxRetainedResultBytes + 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewPool(tc.opts); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
		})
	}
	if _, err := NewResultBudget(0); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewResultBudget(0) err = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewResultBudget(DefaultMaxRetainedResultBytes + 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewResultBudget(max+1) err = %v, want ErrInvalidConfig", err)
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

func TestPoolRejectsLateJobSuccessAndReadyExpiredWaiter(t *testing.T) {
	p, err := NewPool(PoolOptions{
		Workers:     1,
		WaitTimeout: 500 * time.Millisecond,
		JobTimeout:  40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	// 1. Task ignores jobCtx expiration and returns success + lease; pool must reject
	// with context.DeadlineExceeded and release the lease.
	res, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindRender, Revision: "late-success"}, time.Second, false, func(jobCtx context.Context, budget *ResultBudget) (PoolResult, error) {
		<-jobCtx.Done()
		l, lerr := newResultLease(budget, RenderedOutput{PageIndex: 0, Data: []byte("late-bytes")})
		if lerr != nil {
			return PoolResult{}, lerr
		}
		return PoolResult{Info: DocumentInfo{PageCount: 1}, Lease: l}, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("late success err = %v, want context.DeadlineExceeded", err)
	}
	if res.Lease != nil || res.Info.PageCount != 0 {
		t.Fatalf("late success leaked result: info=%+v lease=%v", res.Info, res.Lease)
	}
	if st := p.Stats(); st.RetainedBytes != 0 || st.Active != 0 {
		t.Fatalf("late success leaked reservation/admission: %+v", st)
	}

	// 2. Ready outcome delivered to an already-canceled or already-expired waiter
	// must be rejected and any lease released.
	for _, mode := range []string{"canceled", "expired"} {
		t.Run("ready_"+mode, func(t *testing.T) {
			for range 50 {
				task := &poolTask{
					key:    WorkKey{Kind: WorkKindRender, Revision: "ready-" + mode},
					doneCh: make(chan struct{}),
				}
				close(task.doneCh)
				l, lerr := newResultLease(p.Budget(), RenderedOutput{Data: []byte("ready-data")})
				if lerr != nil {
					t.Fatalf("newResultLease: %v", lerr)
				}
				w := &poolWaiter{ch: make(chan poolOutcome, 1), delivered: true}
				w.ch <- poolOutcome{info: DocumentInfo{PageCount: 3}, lease: l}

				ctx := context.Background()
				timeout := time.Second
				if mode == "canceled" {
					var cancel context.CancelFunc
					ctx, cancel = context.WithCancel(ctx)
					cancel()
				} else {
					timeout = 0
				}
				got, err := p.wait(ctx, task.key, task, w, timeout, false)
				if mode == "canceled" && !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled ready err = %v, want context.Canceled (res=%+v)", err, got)
				}
				if mode == "expired" && !errors.Is(err, ErrWaitTimeout) {
					t.Fatalf("expired ready err = %v, want ErrWaitTimeout (res=%+v)", err, got)
				}
				if got.Lease != nil || got.Info.PageCount != 0 {
					t.Fatalf("ready %s leaked result: %+v", mode, got)
				}
				if p.Budget().InUse() != 0 {
					t.Fatalf("ready %s leaked budget: %d", mode, p.Budget().InUse())
				}
			}
		})
	}
}

func TestBudgetedBufferIncrementalAndTransfer(t *testing.T) {
	b, err := NewResultBudget(100)
	if err != nil {
		t.Fatalf("NewResultBudget: %v", err)
	}
	bb := newBudgetedBuffer(b, 100)
	if _, err := bb.Write(bytes.Repeat([]byte("a"), 60)); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if b.InUse() != 100 {
		// Preferred delta grows up to available budget (100), never above limit.
		t.Fatalf("InUse after grow = %d, want <= 100 (exact 100)", b.InUse())
	}
	if _, err := bb.Write(bytes.Repeat([]byte("b"), 41)); !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("over per-result cap err = %v, want ErrOutputLimit", err)
	}
	if _, err := bb.Write(bytes.Repeat([]byte("b"), 40)); err != nil {
		t.Fatalf("exact fit write: %v", err)
	}
	// Transfer without second reservation when budget is 100/100 full.
	lease := newResultLeaseFromBuffer(bb, RenderedOutput{PageIndex: 0, Width: 1, Height: 1, Format: RenderFormatPNG})
	bb.release() // no-op after ownership transfer
	if b.InUse() != 100 {
		t.Fatalf("InUse after transfer = %d, want 100", b.InUse())
	}
	if got := lease.Size(); got != 100 {
		t.Fatalf("lease size = %d, want 100", got)
	}
	// A distinct buffer cannot reserve even 1 byte while lease holds 100/100.
	other := newBudgetedBuffer(b, 100)
	if _, err := other.Write([]byte("x")); !errors.Is(err, ErrResultBudgetExceeded) {
		t.Fatalf("full budget write err = %v, want ErrResultBudgetExceeded", err)
	}
	other.release()
	lease.Release()
	if b.InUse() != 0 {
		t.Fatalf("InUse after Release = %d, want 0", b.InUse())
	}
}

func TestPoolLockedPublicationDeadline(t *testing.T) {
	p, err := NewPool(PoolOptions{
		Workers:     1,
		WaitTimeout: 3 * time.Second,
		JobTimeout:  200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	for i := range 3 {
		key := WorkKey{Kind: WorkKindRender, Revision: fmt.Sprintf("locked-deadline-%d", i), PageIndex: 0}
		before := p.Stats()
		entered := make(chan struct{})
		lockHeld := make(chan struct{})
		resCh := make(chan PoolResult, 1)
		errCh := make(chan error, 1)

		go func() {
			r, e := p.Execute(context.Background(), key, 3*time.Second, false, func(_ context.Context, budget *ResultBudget) (PoolResult, error) {
				l, lerr := newResultLease(budget, RenderedOutput{PageIndex: 0, Data: []byte("late-at-lock")})
				if lerr != nil {
					return PoolResult{}, lerr
				}
				close(entered)
				<-lockHeld
				return PoolResult{Info: DocumentInfo{PageCount: 3}, Lease: l}, nil
			})
			resCh <- r
			errCh <- e
		}()

		// Wait until worker finished creating its result BEFORE the job deadline,
		// acquire p.mu so completeTask deterministically blocks on it, let the job
		// deadline pass while holding p.mu, then release p.mu.
		<-entered
		p.mu.Lock()
		close(lockHeld)
		time.Sleep(250 * time.Millisecond)
		p.mu.Unlock()

		gotErr := <-errCh
		gotRes := <-resCh
		if !errors.Is(gotErr, context.DeadlineExceeded) {
			t.Fatalf("iter %d: err = %v, want context.DeadlineExceeded", i, gotErr)
		}
		if gotRes.Info.PageCount != 0 || gotRes.Lease != nil {
			t.Fatalf("iter %d: leaked late result: info=%+v lease=%v", i, gotRes.Info, gotRes.Lease)
		}
		after := p.Stats()
		if after.RetainedBytes != 0 || after.Active != 0 {
			t.Fatalf("iter %d: leaked reservation/active: %+v", i, after)
		}
		if after.TotalFailed != before.TotalFailed+1 || after.TotalCompleted != before.TotalCompleted {
			t.Fatalf("iter %d: unexpected counters before=%+v after=%+v", i, before, after)
		}

		// Healthy retry on the same key must succeed.
		retryRes, retryErr := p.Execute(context.Background(), key, time.Second, false, func(_ context.Context, budget *ResultBudget) (PoolResult, error) {
			l, lerr := newResultLease(budget, RenderedOutput{PageIndex: 0, Data: []byte("ok")})
			if lerr != nil {
				return PoolResult{}, lerr
			}
			return PoolResult{Info: DocumentInfo{PageCount: 3}, Lease: l}, nil
		})
		if retryErr != nil || retryRes.Info.PageCount != 3 || retryRes.Lease == nil {
			t.Fatalf("iter %d: healthy retry failed: res=%+v err=%v", i, retryRes, retryErr)
		}
		retryRes.Lease.Release()
	}
}

func TestPoolJobDeadlineBeforeTimerNotification(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)

	p, err := NewPool(PoolOptions{
		Workers:     1,
		WaitTimeout: time.Second,
		JobTimeout:  time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	const trials = 100
	before := p.Stats()
	lateSuccess := 0
	pendingNotifications := 0
	for i := range trials {
		timerPending := make(chan bool, 1)
		out, err := p.Execute(
			context.Background(),
			WorkKey{Kind: WorkKindRender, Revision: fmt.Sprintf("timer-lag-%d", i)},
			time.Second,
			false,
			func(ctx context.Context, budget *ResultBudget) (PoolResult, error) {
				lease, lerr := newResultLease(budget, RenderedOutput{Data: []byte("late")})
				if lerr != nil {
					return PoolResult{}, lerr
				}
				deadline, ok := ctx.Deadline()
				if !ok {
					lease.Release()
					return PoolResult{}, errors.New("missing job deadline")
				}
				// Reach the monotonic hard deadline without yielding to the
				// asynchronous timer callback that updates ctx.Err().
				for time.Now().Before(deadline) {
				}
				timerPending <- ctx.Err() == nil
				return PoolResult{Info: DocumentInfo{PageCount: 1}, Lease: lease}, nil
			},
		)
		if <-timerPending {
			pendingNotifications++
		}
		if err == nil {
			lateSuccess++
			if out.Lease != nil {
				out.Lease.Release()
			}
			continue
		}
		if !errors.Is(err, context.DeadlineExceeded) || out.Lease != nil || out.Info.PageCount != 0 {
			t.Fatalf("trial %d: unexpected outcome err=%v out=%+v", i, err, out)
		}
	}
	t.Logf("timer notification pending at absolute deadline: %d/%d; late successes: %d/%d", pendingNotifications, trials, lateSuccess, trials)
	if lateSuccess != 0 {
		t.Fatalf("published %d/%d expired results (pending timer notifications=%d)", lateSuccess, trials, pendingNotifications)
	}
	if pendingNotifications == 0 {
		t.Fatalf("did not exercise pending timer notification path across %d trials", trials)
	}
	after := p.Stats()
	if after.RetainedBytes != 0 || after.Active != 0 || after.Queued != 0 || after.Waiting != 0 {
		t.Fatalf("leaked state after expired trials: %+v", after)
	}
	if after.TotalFailed != before.TotalFailed+trials || after.TotalCompleted != before.TotalCompleted {
		t.Fatalf("unexpected counters before=%+v after=%+v", before, after)
	}

	// Healthy retry on the same pool succeeds after expired rejections.
	retryRes, retryErr := p.Execute(
		context.Background(),
		WorkKey{Kind: WorkKindRender, Revision: "timer-lag-retry"},
		time.Second,
		false,
		func(_ context.Context, budget *ResultBudget) (PoolResult, error) {
			l, lerr := newResultLease(budget, RenderedOutput{PageIndex: 0, Data: []byte("ok")})
			if lerr != nil {
				return PoolResult{}, lerr
			}
			return PoolResult{Info: DocumentInfo{PageCount: 2}, Lease: l}, nil
		},
	)
	if retryErr != nil || retryRes.Info.PageCount != 2 || retryRes.Lease == nil {
		t.Fatalf("healthy retry failed: res=%+v err=%v", retryRes, retryErr)
	}
	retryRes.Lease.Release()
	if st := p.Stats(); st.RetainedBytes != 0 || st.TotalCompleted != before.TotalCompleted+1 {
		t.Fatalf("post-retry stats unexpected: %+v", st)
	}
}

func TestBudgetedBufferGrowthOverlapAccounting(t *testing.T) {
	t.Run("insufficient headroom refuses before allocation", func(t *testing.T) {
		b, err := NewResultBudget(1024)
		if err != nil {
			t.Fatalf("NewResultBudget: %v", err)
		}
		bb := newBudgetedBuffer(b, 1024)
		first := bytes.Repeat([]byte("a"), 512)
		if _, err := bb.Write(first); err != nil {
			t.Fatalf("first write: %v", err)
		}
		if b.InUse() != 512 || b.Peak() != 512 {
			t.Fatalf("after first write inUse=%d peak=%d, want 512/512", b.InUse(), b.Peak())
		}
		oldPtr := &bb.data[0]
		if _, err := bb.Write([]byte("z")); !errors.Is(err, ErrResultBudgetExceeded) {
			t.Fatalf("growth write err = %v, want ErrResultBudgetExceeded", err)
		}
		// Backing slice must remain unchanged and peak must never exceed limit.
		if len(bb.data) != 512 || cap(bb.data) != 512 || &bb.data[0] != oldPtr {
			t.Fatalf("refused growth mutated backing slice: len=%d cap=%d", len(bb.data), cap(bb.data))
		}
		if b.Peak() != 512 || b.InUse() != 512 {
			t.Fatalf("after refused growth inUse=%d peak=%d, want 512/512", b.InUse(), b.Peak())
		}
		bb.release()
		if b.InUse() != 0 {
			t.Fatalf("inUse after release = %d, want 0", b.InUse())
		}

		// Healthy retry fitting within budget succeeds.
		retry := newBudgetedBuffer(b, 1024)
		if _, err := retry.Write(first); err != nil {
			t.Fatalf("healthy retry write: %v", err)
		}
		retry.release()
		if b.InUse() != 0 {
			t.Fatalf("inUse after retry release = %d, want 0", b.InUse())
		}
	})

	t.Run("smaller replacement that fits", func(t *testing.T) {
		b, err := NewResultBudget(1200)
		if err != nil {
			t.Fatalf("NewResultBudget: %v", err)
		}
		bb := newBudgetedBuffer(b, 2048)
		first := bytes.Repeat([]byte("b"), 512)
		if _, err := bb.Write(first); err != nil {
			t.Fatalf("first write: %v", err)
		}
		if _, err := bb.Write([]byte("!")); err != nil {
			t.Fatalf("smaller growth write: %v", err)
		}
		if b.Peak() != 1200 || b.InUse() != 688 {
			t.Fatalf("inUse=%d peak=%d, want 688/1200", b.InUse(), b.Peak())
		}
		if len(bb.data) != 513 || bb.data[512] != '!' || !bytes.Equal(bb.data[:512], first) {
			t.Fatalf("grown bytes corrupted: len=%d", len(bb.data))
		}
		bb.release()
		if b.InUse() != 0 {
			t.Fatalf("inUse after release = %d, want 0", b.InUse())
		}
	})

	t.Run("full doubling with enough headroom", func(t *testing.T) {
		b, err := NewResultBudget(1536)
		if err != nil {
			t.Fatalf("NewResultBudget: %v", err)
		}
		bb := newBudgetedBuffer(b, 2048)
		first := bytes.Repeat([]byte("c"), 512)
		if _, err := bb.Write(first); err != nil {
			t.Fatalf("first write: %v", err)
		}
		if _, err := bb.Write([]byte("?")); err != nil {
			t.Fatalf("doubling write: %v", err)
		}
		if b.Peak() != 1536 || b.InUse() != 1024 {
			t.Fatalf("inUse=%d peak=%d, want 1024/1536", b.InUse(), b.Peak())
		}
		if len(bb.data) != 513 || bb.data[512] != '?' {
			t.Fatalf("grown bytes corrupted: len=%d", len(bb.data))
		}
		bb.release()
		if b.InUse() != 0 {
			t.Fatalf("inUse after release = %d, want 0", b.InUse())
		}
	})

	t.Run("concurrent active growth plus retained lease", func(t *testing.T) {
		b, err := NewResultBudget(1024)
		if err != nil {
			t.Fatalf("NewResultBudget: %v", err)
		}
		held, err := newResultLease(b, RenderedOutput{Data: bytes.Repeat([]byte("h"), 400)})
		if err != nil {
			t.Fatalf("newResultLease: %v", err)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				bb := newBudgetedBuffer(b, 1024)
				defer bb.release()
				if _, err := bb.Write(bytes.Repeat([]byte("x"), 300)); err != nil {
					return
				}
				_, _ = bb.Write(bytes.Repeat([]byte("y"), 200))
			}()
		}
		wg.Wait()
		if b.Peak() > 1024 {
			t.Fatalf("concurrent peak %d exceeded limit 1024", b.Peak())
		}
		if b.InUse() != 400 {
			t.Fatalf("inUse after workers finished = %d, want 400", b.InUse())
		}
		held.Release()
		if b.InUse() != 0 {
			t.Fatalf("inUse after final release = %d, want 0", b.InUse())
		}
	})

	t.Run("per-result maxBytes still enforced on growth", func(t *testing.T) {
		b, err := NewResultBudget(4096)
		if err != nil {
			t.Fatalf("NewResultBudget: %v", err)
		}
		bb := newBudgetedBuffer(b, 600)
		if _, err := bb.Write(bytes.Repeat([]byte("m"), 512)); err != nil {
			t.Fatalf("first write: %v", err)
		}
		if _, err := bb.Write(bytes.Repeat([]byte("n"), 89)); !errors.Is(err, ErrOutputLimit) {
			t.Fatalf("over maxBytes err = %v, want ErrOutputLimit", err)
		}
		bb.release()
		if b.InUse() != 0 {
			t.Fatalf("inUse after release = %d, want 0", b.InUse())
		}
	})
}

func TestPoolWorkKindCountDistinctFromInspectAndRender(t *testing.T) {
	p, err := NewPool(PoolOptions{Workers: 2, QueueSize: 4, WaitTimeout: 2 * time.Second, JobTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	var countCalls, inspectCalls, renderCalls atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, 4)

	run := func(kind WorkKind, counter *atomic.Int32, fn func() PoolResult) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := p.Execute(context.Background(), WorkKey{Kind: kind, Revision: "same-rev", PageIndex: -1}, time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
				counter.Add(1)
				time.Sleep(30 * time.Millisecond)
				return fn(), nil
			})
			errs <- err
		}()
	}

	// Two matching count calls coalesce into 1 execution, while inspect and render remain distinct.
	run(WorkKindCount, &countCalls, func() PoolResult { return PoolResult{PageCount: 7} })
	run(WorkKindCount, &countCalls, func() PoolResult { return PoolResult{PageCount: 7} })
	run(WorkKindInspect, &inspectCalls, func() PoolResult { return PoolResult{Info: DocumentInfo{PageCount: 7}} })
	run(WorkKindRender, &renderCalls, func() PoolResult { return PoolResult{} })
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Execute error: %v", err)
		}
	}
	if countCalls.Load() != 1 || inspectCalls.Load() != 1 || renderCalls.Load() != 1 {
		t.Fatalf("executions count=%d inspect=%d render=%d, want 1/1/1", countCalls.Load(), inspectCalls.Load(), renderCalls.Load())
	}
}

func TestPoolExecuteAdmission_QueueExpiryStartAndDocumentTimeout(t *testing.T) {
	t.Run("unstarted admission expiry never starts task", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 40 * time.Millisecond, JobTimeout: time.Second})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer p.Stop()

		started := make(chan struct{})
		release := make(chan struct{})
		holdErr := make(chan error, 1)
		go func() {
			_, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindInspect, Revision: "hold-1", PageIndex: -1}, 5*time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				close(started)
				select {
				case <-release:
					return PoolResult{}, nil
				case <-jobCtx.Done():
					return PoolResult{}, jobCtx.Err()
				}
			})
			holdErr <- err
		}()
		<-started

		var ran atomic.Bool
		_, err = p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 40*time.Millisecond, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			ran.Store(true)
			return PoolResult{PageCount: 1}, nil
		})
		if !errors.Is(err, ErrWaitTimeout) || errors.Is(err, ErrDocumentTimeout) {
			close(release)
			if hErr := <-holdErr; hErr != nil {
				t.Logf("blocker exit: %v", hErr)
			}
			t.Fatalf("unstarted admission err = %v, want ErrWaitTimeout (not ErrDocumentTimeout)", err)
		}
		close(release)
		if err := <-holdErr; err != nil {
			t.Fatalf("blocker err: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
		if ran.Load() {
			t.Fatal("expired unstarted admission task unexpectedly executed")
		}
		if st := p.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 {
			t.Fatalf("pool not idle: %+v", st)
		}
	})

	t.Run("started before admission expiry waits through execution", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 80 * time.Millisecond, JobTimeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer p.Stop()

		started := make(chan struct{})
		release := make(chan struct{})
		holdErr := make(chan error, 1)
		go func() {
			_, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindInspect, Revision: "hold-2", PageIndex: -1}, 5*time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				close(started)
				select {
				case <-release:
					return PoolResult{}, nil
				case <-jobCtx.Done():
					return PoolResult{}, jobCtx.Err()
				}
			})
			holdErr <- err
		}()
		<-started

		go func() {
			time.Sleep(25 * time.Millisecond)
			close(release)
		}()

		// Execution takes 220ms, well past the 80ms queue admission timeout.
		res, err := p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 80*time.Millisecond, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			time.Sleep(220 * time.Millisecond)
			return PoolResult{PageCount: 42}, nil
		})
		if err != nil || res.PageCount != 42 {
			t.Fatalf("started admission ExecuteAdmission = (%+v, %v), want PageCount=42", res, err)
		}
		if err := <-holdErr; err != nil {
			t.Fatalf("blocker err: %v", err)
		}

		// Interactive Execute still enforces overall wait (queue + execution).
		_, intErr := p.Execute(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 80*time.Millisecond, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			time.Sleep(220 * time.Millisecond)
			return PoolResult{PageCount: 42}, nil
		})
		if !errors.Is(intErr, ErrWaitTimeout) {
			t.Fatalf("interactive Execute err = %v, want ErrWaitTimeout", intErr)
		}
	})

	t.Run("started hard job timeout yields DocumentTimeoutError while interactive yields bare DeadlineExceeded", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 200 * time.Millisecond, JobTimeout: 60 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer p.Stop()

		var cleanupDone atomic.Bool
		_, err = p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 200*time.Millisecond, true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
			<-jobCtx.Done()
			time.Sleep(20 * time.Millisecond)
			cleanupDone.Store(true)
			return PoolResult{}, jobCtx.Err()
		})
		var docErr *DocumentTimeoutError
		if !errors.As(err, &docErr) || !errors.Is(err, ErrDocumentTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("started admission timeout err = %v, want *DocumentTimeoutError", err)
		}
		if !cleanupDone.Load() {
			t.Fatal("ExecuteAdmission returned before borrowed cleanup completed")
		}

		// Interactive Execute returns bare DeadlineExceeded (not DocumentTimeoutError).
		_, intErr := p.Execute(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 200*time.Millisecond, true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
			<-jobCtx.Done()
			return PoolResult{}, jobCtx.Err()
		})
		if !errors.Is(intErr, context.DeadlineExceeded) || errors.Is(intErr, ErrDocumentTimeout) {
			t.Fatalf("interactive job timeout err = %v, want bare DeadlineExceeded (not ErrDocumentTimeout)", intErr)
		}

		// Pool remains healthy after timeout.
		res, err := p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 200*time.Millisecond, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			return PoolResult{PageCount: 9}, nil
		})
		if err != nil || res.PageCount != 9 {
			t.Fatalf("healthy follow-up = (%+v, %v), want PageCount=9", res, err)
		}
	})

	t.Run("lock-held past admission deadline prunes without starting", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 30 * time.Millisecond, JobTimeout: time.Second})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer p.Stop()

		// Occupy worker so enqueue queues cleanly.
		wStarted := make(chan struct{})
		wRelease := make(chan struct{})
		go func() {
			_, _ = p.Execute(context.Background(), WorkKey{Kind: WorkKindInspect, Revision: "lock-race", PageIndex: -1}, 5*time.Second, false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				close(wStarted)
				<-wRelease
				return PoolResult{}, nil
			})
		}()
		<-wStarted

		var ran atomic.Bool
		errCh := make(chan error, 1)
		go func() {
			_, e := p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 35*time.Millisecond, true, func(context.Context, *ResultBudget) (PoolResult, error) {
				ran.Store(true)
				return PoolResult{PageCount: 1}, nil
			})
			errCh <- e
		}()
		// Hold p.mu across admission expiry so neither worker start nor timer handler can run until after deadline.
		time.Sleep(10 * time.Millisecond)
		p.mu.Lock()
		close(wRelease)
		time.Sleep(60 * time.Millisecond)
		p.mu.Unlock()

		gotErr := <-errCh
		if !errors.Is(gotErr, ErrWaitTimeout) || errors.Is(gotErr, ErrDocumentTimeout) {
			t.Fatalf("lock-held expired admission err = %v, want ErrWaitTimeout", gotErr)
		}
		time.Sleep(20 * time.Millisecond)
		if ran.Load() {
			t.Fatal("task expired while pool lock held must never start")
		}
		if st := p.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 {
			t.Fatalf("pool not idle: %+v", st)
		}
	})

	t.Run("shutdown and caller cancellation override DocumentTimeoutError", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 500 * time.Millisecond, JobTimeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}

		// Caller cancel during started admission job waits for cleanup and returns context.Canceled.
		callerCtx, callerCancel := context.WithCancel(context.Background())
		inJob := make(chan struct{})
		var cleanup atomic.Bool
		errCh := make(chan error, 1)
		go func() {
			_, e := p.ExecuteAdmission(callerCtx, WorkKey{Kind: WorkKindCount, PageIndex: -1}, 500*time.Millisecond, true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				close(inJob)
				<-jobCtx.Done()
				time.Sleep(20 * time.Millisecond)
				cleanup.Store(true)
				return PoolResult{}, jobCtx.Err()
			})
			errCh <- e
		}()
		<-inJob
		callerCancel()
		if gotErr := <-errCh; !errors.Is(gotErr, context.Canceled) || errors.Is(gotErr, ErrDocumentTimeout) {
			t.Fatalf("canceled started admission err = %v, want context.Canceled", gotErr)
		}
		if !cleanup.Load() {
			t.Fatal("canceled borrowed admission returned before cleanup")
		}

		// Pool Stop during started admission job waits for cleanup and returns ErrShutdown.
		inJob2 := make(chan struct{})
		var cleanup2 atomic.Bool
		errCh2 := make(chan error, 1)
		go func() {
			_, e := p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, 500*time.Millisecond, true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				close(inJob2)
				<-jobCtx.Done()
				time.Sleep(20 * time.Millisecond)
				cleanup2.Store(true)
				return PoolResult{}, jobCtx.Err()
			})
			errCh2 <- e
		}()
		<-inJob2
		p.Stop()
		if gotErr := <-errCh2; !errors.Is(gotErr, ErrShutdown) || errors.Is(gotErr, ErrDocumentTimeout) {
			t.Fatalf("shutdown started admission err = %v, want ErrShutdown", gotErr)
		}
		if !cleanup2.Load() {
			t.Fatal("shutdown borrowed admission returned before cleanup")
		}
	})

	t.Run("monotonic job deadline before timer notification returns DocumentTimeoutError", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: time.Second, JobTimeout: 20 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer p.Stop()

		// Delay publication via p.mu past jobDeadline so completeTask observes the expired monotonic deadline.
		entered := make(chan struct{})
		lockHeld := make(chan struct{})
		errCh := make(chan error, 1)
		go func() {
			_, e := p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
				close(entered)
				<-lockHeld
				return PoolResult{PageCount: 3}, nil
			})
			errCh <- e
		}()
		<-entered
		p.mu.Lock()
		close(lockHeld)
		time.Sleep(35 * time.Millisecond)
		p.mu.Unlock()

		gotErr := <-errCh
		if !errors.Is(gotErr, ErrDocumentTimeout) || !errors.Is(gotErr, context.DeadlineExceeded) {
			t.Fatalf("late publication err = %v, want ErrDocumentTimeout", gotErr)
		}
	})

	t.Run("queue and waiter pressure returns refusal errors", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 1, MaxWaiters: 2, WaitTimeout: time.Second, JobTimeout: 2 * time.Second})
		if err != nil {
			t.Fatalf("NewPool: %v", err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer p.Stop()

		started := make(chan struct{})
		release := make(chan struct{})
		queued := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
				close(started)
				<-release
				return PoolResult{PageCount: 1}, nil
			})
		}()
		<-started
		go func() {
			defer wg.Done()
			close(queued)
			_, _ = p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
				return PoolResult{PageCount: 2}, nil
			})
		}()
		<-queued
		deadline := time.Now().Add(time.Second)
		for p.Stats().Waiting < 2 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		_, err = p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			return PoolResult{PageCount: 3}, nil
		})
		if !errors.Is(err, ErrWaitersFull) && !errors.Is(err, ErrQueueFull) {
			t.Fatalf("pressure err = %v, want ErrWaitersFull or ErrQueueFull", err)
		}
		close(release)
		wg.Wait()
	})
}

// pendingDeadlineContext models the interval in which a monotonic context
// deadline has elapsed while notification through Done/Err is still pending.
type pendingDeadlineContext struct {
	context.Context
	at time.Time
}

func (c pendingDeadlineContext) Deadline() (time.Time, bool) { return c.at, true }

func TestPoolExecuteAdmission_PendingCallerAbsoluteDeadline(t *testing.T) {
	t.Run("does not publish after caller absolute deadline", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: time.Second, JobTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		ctx := pendingDeadlineContext{Context: context.Background(), at: time.Now().Add(40 * time.Millisecond)}
		var ran atomic.Bool
		res, err := p.ExecuteAdmission(ctx, WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			ran.Store(true)
			time.Sleep(time.Until(ctx.at) + 15*time.Millisecond)
			return PoolResult{PageCount: 7}, nil
		})
		if !ran.Load() {
			t.Fatal("job never ran")
		}
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrDocumentTimeout) || res.PageCount != 0 {
			t.Fatalf("admission published after caller deadline (notification pending): result=%+v err=%v", res, err)
		}
	})

	t.Run("already expired caller never starts", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: time.Second, JobTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		ctx := pendingDeadlineContext{Context: context.Background(), at: time.Now().Add(-time.Millisecond)}
		var ran atomic.Bool
		res, err := p.ExecuteAdmission(ctx, WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
			ran.Store(true)
			return PoolResult{PageCount: 1}, nil
		})
		if ran.Load() || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrDocumentTimeout) {
			t.Fatalf("already expired caller admitted: ran=%v result=%+v err=%v", ran.Load(), res, err)
		}
	})

	t.Run("queued caller expiring before start is pruned without running", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: time.Second, JobTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		started := make(chan struct{})
		release := make(chan struct{})
		holdErr := make(chan error, 1)
		go func() {
			_, e := p.Execute(context.Background(), WorkKey{Kind: WorkKindInspect, Revision: "hold-exp", PageIndex: -1}, 5*time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
				close(started)
				<-release
				return PoolResult{}, nil
			})
			holdErr <- e
		}()
		<-started

		ctx := pendingDeadlineContext{Context: context.Background(), at: time.Now().Add(40 * time.Millisecond)}
		var ran atomic.Bool
		errCh := make(chan error, 1)
		go func() {
			_, e := p.ExecuteAdmission(ctx, WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(context.Context, *ResultBudget) (PoolResult, error) {
				ran.Store(true)
				return PoolResult{PageCount: 1}, nil
			})
			errCh <- e
		}()
		time.Sleep(70 * time.Millisecond)
		close(release)
		if hErr := <-holdErr; hErr != nil {
			t.Fatalf("blocker err: %v", hErr)
		}
		if gotErr := <-errCh; !errors.Is(gotErr, context.DeadlineExceeded) || errors.Is(gotErr, ErrWaitTimeout) || errors.Is(gotErr, ErrDocumentTimeout) {
			t.Fatalf("queued expired caller err = %v, want context.DeadlineExceeded", gotErr)
		}
		if ran.Load() {
			t.Fatal("queued expired caller task unexpectedly ran")
		}
	})

	t.Run("caller deadline wins over document expiry", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: time.Second, JobTimeout: 60 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		ctx := pendingDeadlineContext{Context: context.Background(), at: time.Now().Add(30 * time.Millisecond)}
		_, err = p.ExecuteAdmission(ctx, WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
			<-jobCtx.Done()
			return PoolResult{}, jobCtx.Err()
		})
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrDocumentTimeout) {
			t.Fatalf("expired scanner caller misclassified as per-document timeout: err=%v", err)
		}
	})
}

func TestPool_WorkerPanicContainedCoalescedAndHealthyRetry(t *testing.T) {
	t.Run("coalesced waiters receive panic error and worker stays healthy", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		entered := make(chan struct{})
		release := make(chan struct{})
		key := WorkKey{Kind: WorkKindRender, Revision: "rev-panic", PageIndex: 0}

		const nWaiters = 3
		errCh := make(chan error, nWaiters)
		var wg sync.WaitGroup
		for range nWaiters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, execErr := p.Execute(context.Background(), key, 2*time.Second, false, func(context.Context, *ResultBudget) (PoolResult, error) {
					close(entered)
					<-release
					panic("synthetic pdf worker panic")
				})
				errCh <- execErr
			}()
		}
		<-entered
		waitForPDFWaiters(t, p, nWaiters)
		close(release)
		wg.Wait()
		close(errCh)

		for execErr := range errCh {
			if !errors.Is(execErr, container.ErrWorkerPanic) {
				t.Fatalf("waiter err = %v, want container.ErrWorkerPanic", execErr)
			}
		}

		res, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindCount, Revision: "rev-ok", PageIndex: -1}, 2*time.Second, false,
			func(context.Context, *ResultBudget) (PoolResult, error) {
				return PoolResult{PageCount: 7}, nil
			})
		if err != nil || res.PageCount != 7 {
			t.Fatalf("healthy retry = (%+v, %v), want pageCount=7", res, err)
		}
		st := p.Stats()
		if st.Active != 0 || st.Waiting != 0 || st.RetainedBytes != 0 || st.TotalFailed != 1 || st.TotalCompleted != 1 {
			t.Fatalf("unexpected stats: %+v", st)
		}
	})

	t.Run("borrowed waiter blocks until unwind and deadline takes precedence", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 40 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		var unwound atomic.Bool
		_, err = p.ExecuteAdmission(context.Background(), WorkKey{Kind: WorkKindCount, PageIndex: -1}, time.Second, true,
			func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
				defer unwound.Store(true)
				<-jobCtx.Done()
				panic("panic after deadline")
			})
		if !unwound.Load() {
			t.Fatal("borrowed ExecuteAdmission returned before panic unwind completed")
		}
		if !errors.Is(err, ErrDocumentTimeout) || errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("deadline precedence err = %v, want ErrDocumentTimeout", err)
		}
	})

	t.Run("shutdown takes precedence over panic", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		errCh := make(chan error, 1)
		go func() {
			_, execErr := p.Execute(context.Background(), WorkKey{Kind: WorkKindCount, Revision: "rev-stop", PageIndex: -1}, 2*time.Second, true,
				func(context.Context, *ResultBudget) (PoolResult, error) {
					close(entered)
					<-release
					panic("panic during shutdown")
				})
			errCh <- execErr
		}()
		<-entered
		stopDone := make(chan struct{})
		go func() {
			p.Stop()
			close(stopDone)
		}()
		waitForPDFStats(t, p, func(st PoolStats) bool { return st.Active == 1 }, "wait active")
		close(release)
		<-stopDone
		if err := <-errCh; !errors.Is(err, ErrShutdown) {
			t.Fatalf("shutdown precedence err = %v, want ErrShutdown", err)
		}
	})

	t.Run("panic after all waiters detached keeps worker healthy", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		entered := make(chan struct{})
		release := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, execErr := p.Execute(ctx, WorkKey{Kind: WorkKindCount, Revision: "rev-detach", PageIndex: -1}, 2*time.Second, false,
				func(context.Context, *ResultBudget) (PoolResult, error) {
					close(entered)
					<-release
					panic("detached panic")
				})
			errCh <- execErr
		}()
		<-entered
		cancel()
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("detached err = %v, want context.Canceled", err)
		}
		close(release)

		res, err := p.Execute(context.Background(), WorkKey{Kind: WorkKindCount, Revision: "rev-after-detach", PageIndex: -1}, 2*time.Second, false,
			func(context.Context, *ResultBudget) (PoolResult, error) {
				return PoolResult{PageCount: 3}, nil
			})
		if err != nil || res.PageCount != 3 {
			t.Fatalf("follow-up after detached panic = (%+v, %v), want pageCount=3", res, err)
		}
	})
}

func waitForPDFWaiters(t *testing.T, p *Pool, want int) {
	t.Helper()
	waitForPDFStats(t, p, func(st PoolStats) bool { return st.Waiting == want }, fmt.Sprintf("waiters=%d", want))
}

func waitForPDFStats(t *testing.T, p *Pool, pred func(PoolStats) bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pred(p.Stats()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; stats=%+v", msg, p.Stats())
}
