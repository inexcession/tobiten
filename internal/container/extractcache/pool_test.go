package extractcache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
)

func waitForWaiters(t *testing.T, p *Pool, key Key, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		task := p.inflight[key]
		count := 0
		if task != nil {
			count = len(task.waiters)
		}
		p.mu.Unlock()
		if count == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d waiters on key %s", want, key)
}

func TestPool_CoalescingWaiterExpiryAndRetry(t *testing.T) {
	p, err := NewPool(PoolOptions{Workers: 2, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if p.QueueSize() != 4 {
		t.Fatalf("default QueueSize = %d, want 4", p.QueueSize())
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	k := testKey(t, "shared")
	started := make(chan struct{})
	release := make(chan struct{})
	var runs atomic.Int32

	runShared := func(jobCtx context.Context) (PoolResult, error) {
		if runs.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return PoolResult{Info: GenerationInfo{Key: k}}, nil
		case <-jobCtx.Done():
			return PoolResult{}, jobCtx.Err()
		}
	}

	// Waiter 1 cancels early; waiter 2 and waiter 3 remain and must share the single run.
	ctx1, cancel1 := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	errCh1 := make(chan error, 1)
	errCh2 := make(chan error, 1)
	errCh3 := make(chan error, 1)

	wg.Add(3)
	go func() {
		defer wg.Done()
		_, _, err := p.Acquire(ctx1, k, 2*time.Second, runShared)
		errCh1 <- err
	}()
	<-started

	go func() {
		defer wg.Done()
		_, _, err := p.Acquire(t.Context(), k, 2*time.Second, runShared)
		errCh2 <- err
	}()
	go func() {
		defer wg.Done()
		_, _, err := p.Acquire(t.Context(), k, 2*time.Second, runShared)
		errCh3 <- err
	}()

	waitForWaiters(t, p, k, 3)
	cancel1()
	if err := <-errCh1; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter err = %v, want context.Canceled", err)
	}
	waitForWaiters(t, p, k, 2)
	close(release)
	if err := <-errCh2; err != nil {
		t.Fatalf("waiter 2 err = %v", err)
	}
	if err := <-errCh3; err != nil {
		t.Fatalf("waiter 3 err = %v", err)
	}
	wg.Wait()

	if got := runs.Load(); got != 1 {
		t.Fatalf("shared job runs = %d, want 1", got)
	}

	// Failed job is retryable.
	kFail := testKey(t, "retry")
	var attempts atomic.Int32
	boom := errors.New("boom")
	_, _, err = p.Acquire(t.Context(), kFail, time.Second, func(context.Context) (PoolResult, error) {
		if attempts.Add(1) == 1 {
			return PoolResult{}, boom
		}
		return PoolResult{Info: GenerationInfo{Key: kFail}}, nil
	})
	if !errors.Is(err, boom) {
		t.Fatalf("first attempt err = %v, want boom", err)
	}
	if _, _, err := p.Acquire(t.Context(), kFail, time.Second, func(context.Context) (PoolResult, error) {
		attempts.Add(1)
		return PoolResult{Info: GenerationInfo{Key: kFail}}, nil
	}); err != nil {
		t.Fatalf("retry attempt err = %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}

func TestPool_QueueCapJoinDoesNotConsumeSlotAndShutdown(t *testing.T) {
	p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 1, WaitTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	kActive := testKey(t, "active")
	kQueued := testKey(t, "queued")
	kOverflow := testKey(t, "overflow")

	activeStarted := make(chan struct{})
	releaseActive := make(chan struct{})
	var cleanedUp atomic.Bool

	activeErr := make(chan error, 1)
	go func() {
		_, _, err := p.Acquire(t.Context(), kActive, 5*time.Second, func(jobCtx context.Context) (PoolResult, error) {
			close(activeStarted)
			select {
			case <-releaseActive:
				return PoolResult{}, nil
			case <-jobCtx.Done():
				cleanedUp.Store(true)
				return PoolResult{}, jobCtx.Err()
			}
		})
		activeErr <- err
	}()
	<-activeStarted

	// Fill the single queue slot with kQueued.
	queuedErr := make(chan error, 1)
	go func() {
		_, _, err := p.Acquire(t.Context(), kQueued, 5*time.Second, func(context.Context) (PoolResult, error) {
			return PoolResult{}, nil
		})
		queuedErr <- err
	}()

	// Wait deterministically until kQueued occupies the queue slot.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		qlen := len(p.queue)
		p.mu.Unlock()
		if qlen == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Joining kActive must NOT consume a queue slot.
	joinErr := make(chan error, 1)
	go func() {
		_, _, err := p.Acquire(t.Context(), kActive, 5*time.Second, func(context.Context) (PoolResult, error) {
			return PoolResult{}, nil
		})
		joinErr <- err
	}()
	waitForWaiters(t, p, kActive, 2)

	// Distinct kOverflow must fail with ErrQueueFull.
	if _, _, err := p.Acquire(t.Context(), kOverflow, time.Second, func(context.Context) (PoolResult, error) {
		return PoolResult{}, nil
	}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("overflow err = %v, want ErrQueueFull", err)
	}

	p.Stop()

	if !cleanedUp.Load() {
		t.Fatal("Stop returned before active worker completed cleanup")
	}
	for name, ch := range map[string]chan error{"active": activeErr, "queued": queuedErr, "join": joinErr} {
		if err := <-ch; !errors.Is(err, ErrShutdown) {
			t.Errorf("%s err = %v, want ErrShutdown", name, err)
		}
	}
	if _, _, err := p.Acquire(t.Context(), kOverflow, time.Second, func(context.Context) (PoolResult, error) {
		return PoolResult{}, nil
	}); !errors.Is(err, ErrShutdown) {
		t.Fatalf("post-Stop err = %v, want ErrShutdown", err)
	}
	close(releaseActive)
}

func TestPool_WaitTimeoutLeavesSharedJobRunning(t *testing.T) {
	p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	k := testKey(t, "slow")
	release := make(chan struct{})
	completed := make(chan struct{})

	_, _, err = p.Acquire(t.Context(), k, 15*time.Millisecond, func(jobCtx context.Context) (PoolResult, error) {
		select {
		case <-release:
			close(completed)
			return PoolResult{}, nil
		case <-jobCtx.Done():
			return PoolResult{}, jobCtx.Err()
		}
	})
	var timeoutErr *WaitTimeoutError
	if !errors.As(err, &timeoutErr) || !errors.Is(err, ErrWaitTimeout) || !timeoutErr.IsTimeout() {
		t.Fatalf("expected WaitTimeoutError, got %v", err)
	}
	close(release)
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("shared job did not continue to completion after waiter timeout")
	}
}

func TestReviewShutdownWakesActiveWaiterBeforeWorkerCleanup(t *testing.T) {
	for _, mode := range []string{"stop", "parent_cancel"} {
		t.Run(mode, func(t *testing.T) {
			p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 1, WaitTimeout: 5 * time.Second})
			if err != nil {
				t.Fatalf("NewPool: %v", err)
			}
			poolCtx, cancelPool := context.WithCancel(t.Context())
			defer cancelPool()
			if err := p.Start(poolCtx); err != nil {
				t.Fatalf("Start: %v", err)
			}

			kActive := testKey(t, "active-cleanup-"+mode)
			kQueued := testKey(t, "queued-cleanup-"+mode)
			workerStarted := make(chan struct{})
			cancelObserved := make(chan struct{})
			cleanupBarrier := make(chan struct{})
			cleanupFinished := make(chan struct{})

			activeErrCh := make(chan error, 1)
			go func() {
				_, pin, err := p.Acquire(t.Context(), kActive, 5*time.Second, func(jobCtx context.Context) (PoolResult, error) {
					close(workerStarted)
					<-jobCtx.Done()
					close(cancelObserved)
					<-cleanupBarrier
					close(cleanupFinished)
					return PoolResult{}, jobCtx.Err()
				})
				if pin != nil {
					pin.Release()
				}
				activeErrCh <- err
			}()
			<-workerStarted

			queuedErrCh := make(chan error, 1)
			go func() {
				_, pin, err := p.Acquire(t.Context(), kQueued, 5*time.Second, func(context.Context) (PoolResult, error) {
					return PoolResult{}, nil
				})
				if pin != nil {
					pin.Release()
				}
				queuedErrCh <- err
			}()
			waitForWaiters(t, p, kQueued, 1)

			stopDone := make(chan struct{})
			go func() {
				if mode == "stop" {
					p.Stop()
				} else {
					cancelPool()
					p.Stop()
				}
				close(stopDone)
			}()

			<-cancelObserved

			// Both active and queued waiters must wake with ErrShutdown BEFORE cleanupBarrier opens.
			for name, ch := range map[string]chan error{"active": activeErrCh, "queued": queuedErrCh} {
				select {
				case err := <-ch:
					if !errors.Is(err, ErrShutdown) {
						t.Fatalf("%s waiter err = %v, want ErrShutdown", name, err)
					}
				case <-time.After(time.Second):
					t.Fatalf("%s waiter stayed blocked while worker awaited cleanup barrier", name)
				}
			}

			// Stop must still be waiting on real worker cleanup.
			select {
			case <-stopDone:
				t.Fatal("Stop returned before active worker completed cleanup")
			default:
			}

			close(cleanupBarrier)
			<-cleanupFinished
			<-stopDone
		})
	}
}

func TestPool_WorkerBasePinReleasedBeforeWaiterDelivery(t *testing.T) {
	budget, err := NewBudget(1024, nil)
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer p.Stop()

	// Repeat fan-out delivery with a real budget pin: the single waiter must
	// never observe the worker's base pin (PinnedCount must be 1, not 2, and
	// immediately 0 after closing its own pin).
	for i := range 50 {
		k := testKey(t, "handoff-"+string(rune('a'+i%26))+"-"+time.Now().String())
		resv, err := budget.BeginReservation(k, 100)
		if err != nil {
			t.Fatalf("iter %d BeginReservation: %v", i, err)
		}
		basePin, err := resv.CommitAndPin(100)
		if err != nil {
			t.Fatalf("iter %d CommitAndPin: %v", i, err)
		}
		_, waiterPin, err := p.Acquire(t.Context(), k, 2*time.Second, func(context.Context) (PoolResult, error) {
			return PoolResult{Info: GenerationInfo{Key: k, DiskBytes: 100}, Pin: basePin}, nil
		})
		if err != nil {
			t.Fatalf("iter %d Acquire: %v", i, err)
		}
		if u := budget.Usage(); u.PinnedCount != 1 {
			waiterPin.Release()
			t.Fatalf("iter %d: PinnedCount immediately after Acquire = %d, want 1 (base pin still held)", i, u.PinnedCount)
		}
		waiterPin.Release()
		if u := budget.Usage(); u.PinnedCount != 0 {
			t.Fatalf("iter %d: PinnedCount immediately after waiter release = %d, want 0", i, u.PinnedCount)
		}
		if err := budget.removeIfUnpinned(k); err != nil {
			t.Fatalf("iter %d removeIfUnpinned: %v", i, err)
		}
	}

	// Coalesced waiters: both waiters receive independent pins with no extra base pin.
	kShared := testKey(t, "handoff-coalesced")
	resv, err := budget.BeginReservation(kShared, 100)
	if err != nil {
		t.Fatalf("BeginReservation shared: %v", err)
	}
	sharedBase, err := resv.CommitAndPin(100)
	if err != nil {
		t.Fatalf("CommitAndPin shared: %v", err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	pinsCh := make(chan *Pin, 2)
	errsCh := make(chan error, 2)
	for range 2 {
		go func() {
			_, wp, acqErr := p.Acquire(t.Context(), kShared, 2*time.Second, func(context.Context) (PoolResult, error) {
				close(started)
				<-release
				return PoolResult{Info: GenerationInfo{Key: kShared, DiskBytes: 100}, Pin: sharedBase}, nil
			})
			errsCh <- acqErr
			pinsCh <- wp
		}()
	}
	<-started
	waitForWaiters(t, p, kShared, 2)
	close(release)
	for range 2 {
		if acqErr := <-errsCh; acqErr != nil {
			t.Fatalf("coalesced Acquire: %v", acqErr)
		}
	}
	entryPinCount := func(key Key) int {
		budget.mu.Lock()
		defer budget.mu.Unlock()
		e := budget.entries[key]
		if e == nil {
			return 0
		}
		return e.pinCount
	}
	if got := entryPinCount(kShared); got != 2 {
		t.Fatalf("coalesced pinCount after delivery = %d, want 2 (no base pin leak)", got)
	}
	if u := budget.Usage(); u.PinnedCount != 1 {
		t.Fatalf("coalesced PinnedCount after delivery = %d, want 1", u.PinnedCount)
	}
	(<-pinsCh).Release()
	if got := entryPinCount(kShared); got != 1 {
		t.Fatalf("coalesced pinCount after first release = %d, want 1", got)
	}
	if u := budget.Usage(); u.PinnedCount != 1 {
		t.Fatalf("coalesced PinnedCount after first release = %d, want 1", u.PinnedCount)
	}
	(<-pinsCh).Release()
	if got := entryPinCount(kShared); got != 0 {
		t.Fatalf("coalesced pinCount after second release = %d, want 0", got)
	}
	if u := budget.Usage(); u.PinnedCount != 0 {
		t.Fatalf("coalesced PinnedCount after second release = %d, want 0", u.PinnedCount)
	}
}

func TestPool_ShutdownReleasesLateWorkerBasePin(t *testing.T) {
	budget, err := NewBudget(1024, nil)
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	p, err := NewPool(PoolOptions{Workers: 1, QueueSize: 1, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if err := p.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	k := testKey(t, "handoff-late-shutdown")
	resv, err := budget.BeginReservation(k, 100)
	if err != nil {
		t.Fatalf("BeginReservation: %v", err)
	}
	basePin, err := resv.CommitAndPin(100)
	if err != nil {
		t.Fatalf("CommitAndPin: %v", err)
	}

	started := make(chan struct{})
	cancelSeen := make(chan struct{})
	release := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		_, wp, acqErr := p.Acquire(t.Context(), k, 2*time.Second, func(jobCtx context.Context) (PoolResult, error) {
			close(started)
			<-jobCtx.Done()
			close(cancelSeen)
			<-release
			// Return a pinned result after Stop has already finished the task with ErrShutdown.
			return PoolResult{Info: GenerationInfo{Key: k, DiskBytes: 100}, Pin: basePin}, nil
		})
		if wp != nil {
			wp.Release()
		}
		errCh <- acqErr
	}()
	<-started

	stopDone := make(chan struct{})
	go func() {
		p.Stop()
		close(stopDone)
	}()
	<-cancelSeen
	if acqErr := <-errCh; !errors.Is(acqErr, ErrShutdown) {
		t.Fatalf("waiter err = %v, want ErrShutdown", acqErr)
	}
	close(release)
	<-stopDone

	if u := budget.Usage(); u.PinnedCount != 0 {
		t.Fatalf("PinnedCount after late shutdown completion = %d, want 0", u.PinnedCount)
	}
}

func TestPool_WorkerPanicContainedCoalescedAndHealthyRetry(t *testing.T) {
	t.Run("coalesced waiters receive panic error and worker stays healthy", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer p.Stop()

		entered := make(chan struct{})
		release := make(chan struct{})
		key := testKey(t, "extract-panic")

		const nWaiters = 3
		errCh := make(chan error, nWaiters)
		var wg sync.WaitGroup
		for range nWaiters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, pin, acqErr := p.Acquire(context.Background(), key, 2*time.Second, func(context.Context) (PoolResult, error) {
					close(entered)
					<-release
					panic("synthetic extract pool panic")
				})
				if pin != nil {
					pin.Release()
					t.Error("expected nil pin on panic")
				}
				errCh <- acqErr
			}()
		}
		<-entered
		waitForWaiters(t, p, key, nWaiters)
		close(release)
		wg.Wait()
		close(errCh)

		for acqErr := range errCh {
			if !errors.Is(acqErr, container.ErrWorkerPanic) {
				t.Fatalf("waiter err = %v, want container.ErrWorkerPanic", acqErr)
			}
		}

		// Follow-up job on same worker succeeds.
		okKey := testKey(t, "extract-ok")
		_, pin, err := p.Acquire(context.Background(), okKey, 2*time.Second, func(context.Context) (PoolResult, error) {
			return PoolResult{Info: GenerationInfo{Key: okKey}}, nil
		})
		if err != nil {
			t.Fatalf("healthy follow-up err = %v", err)
		}
		if pin != nil {
			pin.Release()
		}
	})

	t.Run("shutdown takes precedence over panic", func(t *testing.T) {
		p, err := NewPool(PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Start(context.Background()); err != nil {
			t.Fatal(err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		key := testKey(t, "extract-panic-stop")
		errCh := make(chan error, 1)
		go func() {
			_, _, acqErr := p.Acquire(context.Background(), key, 2*time.Second, func(context.Context) (PoolResult, error) {
				close(entered)
				<-release
				panic("panic during stop")
			})
			errCh <- acqErr
		}()
		<-entered
		stopDone := make(chan struct{})
		go func() {
			p.Stop()
			close(stopDone)
		}()
		if acqErr := <-errCh; !errors.Is(acqErr, ErrShutdown) {
			t.Fatalf("shutdown err = %v, want ErrShutdown", acqErr)
		}
		close(release)
		<-stopDone
	})
}
