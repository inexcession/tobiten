package extractcache

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/container"
)

const (
	// DefaultWorkers is the default bounded worker count for solid extraction (ADR-0017 §6).
	DefaultWorkers = 2

	// DefaultWaitTimeout is the default caller wait timeout for shared extraction.
	DefaultWaitTimeout = 5 * time.Second
)

// DefaultQueueCapacity computes twice the worker count with overflow checking.
func DefaultQueueCapacity(workers int) (int, error) {
	if workers <= 0 {
		return 0, fmt.Errorf("%w: worker count must be positive, got %d", ErrInvalidConfig, workers)
	}
	if workers > math.MaxInt/2 {
		return 0, fmt.Errorf("%w: queue capacity overflows int for workers=%d", ErrInvalidConfig, workers)
	}
	return workers * 2, nil
}

// PoolResult is the pinned outcome returned by a shared pool job on success.
// Its Pin is owned by the pool during fan-out and released after every still-
// attached waiter receives an independent Dup() pin.
type PoolResult struct {
	Info GenerationInfo
	Pin  *Pin
}

// PoolOptions configures a bounded coalescing extraction worker pool.
type PoolOptions struct {
	Workers     int
	QueueSize   int
	WaitTimeout time.Duration
}

type poolOutcome struct {
	info GenerationInfo
	pin  *Pin
	err  error
}

type poolWaiter struct {
	ch        chan poolOutcome
	delivered bool
}

type poolTask struct {
	key     Key
	run     func(ctx context.Context) (PoolResult, error)
	waiters []*poolWaiter
	done    bool
}

// Pool runs bounded background extraction jobs coalesced by opaque cache Key.
// Cancelling or expiring a caller detaches only that waiter; admitted shared
// work continues until completion or pool shutdown.
type Pool struct {
	workers     int
	queueSize   int
	waitTimeout time.Duration

	mu        sync.Mutex
	cond      *sync.Cond
	running   bool
	closed    bool
	genCancel context.CancelFunc
	stopAfter func() bool
	inflight  map[Key]*poolTask
	queue     []*poolTask
	wg        sync.WaitGroup
}

// NewPool constructs a Pool with validated worker, queue, and timeout bounds.
func NewPool(opts PoolOptions) (*Pool, error) {
	if opts.Workers < 0 {
		return nil, fmt.Errorf("%w: worker count cannot be negative: %d", ErrInvalidConfig, opts.Workers)
	}
	if opts.QueueSize < 0 {
		return nil, fmt.Errorf("%w: queue size cannot be negative: %d", ErrInvalidConfig, opts.QueueSize)
	}
	if opts.WaitTimeout < 0 {
		return nil, fmt.Errorf("%w: wait timeout cannot be negative: %s", ErrInvalidConfig, opts.WaitTimeout)
	}

	workers := opts.Workers
	if workers == 0 {
		workers = DefaultWorkers
	}
	queueSize := opts.QueueSize
	if queueSize == 0 {
		var err error
		queueSize, err = DefaultQueueCapacity(workers)
		if err != nil {
			return nil, err
		}
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout == 0 {
		waitTimeout = DefaultWaitTimeout
	}

	p := &Pool{
		workers:     workers,
		queueSize:   queueSize,
		waitTimeout: waitTimeout,
		inflight:    make(map[Key]*poolTask),
	}
	p.cond = sync.NewCond(&p.mu)
	return p, nil
}

// Workers returns the configured worker limit.
func (p *Pool) Workers() int { return p.workers }

// QueueSize returns the configured pending distinct-job limit.
func (p *Pool) QueueSize() int { return p.queueSize }

// WaitTimeout returns the default caller wait timeout.
func (p *Pool) WaitTimeout() time.Duration { return p.waitTimeout }

// Start launches the daemon-lifetime worker goroutines bound to ctx.
func (p *Pool) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running {
		return ErrAlreadyRunning
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	genCtx, genCancel := context.WithCancel(ctx)
	p.genCancel = genCancel
	p.closed = false
	p.running = true
	p.inflight = make(map[Key]*poolTask)
	p.queue = nil
	p.stopAfter = context.AfterFunc(genCtx, func() {
		p.mu.Lock()
		p.closeQueueLocked()
		p.mu.Unlock()
	})

	for range p.workers {
		p.wg.Add(1)
		go p.runWorker(genCtx)
	}
	return nil
}

// Stop rejects new submissions, cancels queued and active jobs, wakes all
// waiters with ErrShutdown, and waits for workers to complete cleanup.
func (p *Pool) Stop() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	cancel := p.genCancel
	stopAfter := p.stopAfter
	p.closeQueueLocked()
	p.mu.Unlock()

	if stopAfter != nil {
		stopAfter()
	}
	if cancel != nil {
		cancel()
	}
	p.wg.Wait()

	p.mu.Lock()
	p.running = false
	p.genCancel = nil
	p.stopAfter = nil
	p.mu.Unlock()
}

func (p *Pool) closeQueueLocked() {
	p.closed = true
	for key, task := range p.inflight {
		delete(p.inflight, key)
		p.finishTaskLocked(task, PoolResult{}, ErrShutdown)
	}
	p.queue = nil
	p.cond.Broadcast()
}

func (p *Pool) checkOpen() error {
	if p == nil {
		return ErrNotRunning
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrShutdown
	}
	if !p.running {
		return ErrNotRunning
	}
	return nil
}

// Acquire joins an existing in-flight job for key (without consuming a queue
// slot) or enqueues a new bounded job. It waits up to waitTimeout (or the
// pool's default when zero) and returns a dedicated pinned result on success.
// Caller cancellation/timeout detaches only this caller.
func (p *Pool) Acquire(
	ctx context.Context,
	key Key,
	waitTimeout time.Duration,
	run func(jobCtx context.Context) (PoolResult, error),
) (GenerationInfo, *Pin, error) {
	if p == nil {
		return GenerationInfo{}, nil, ErrNotRunning
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GenerationInfo{}, nil, err
	}
	if waitTimeout < 0 {
		return GenerationInfo{}, nil, fmt.Errorf("%w: negative wait timeout %s", ErrInvalidConfig, waitTimeout)
	}
	if waitTimeout == 0 {
		waitTimeout = p.waitTimeout
	}
	if run == nil {
		return GenerationInfo{}, nil, fmt.Errorf("%w: nil extraction task", ErrInvalidConfig)
	}

	task, w, err := p.joinOrEnqueue(key, run)
	if err != nil {
		return GenerationInfo{}, nil, err
	}
	return p.wait(ctx, key, task, w, waitTimeout)
}

func (p *Pool) joinOrEnqueue(
	key Key,
	run func(jobCtx context.Context) (PoolResult, error),
) (*poolTask, *poolWaiter, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, nil, ErrShutdown
	}
	if !p.running {
		return nil, nil, ErrNotRunning
	}
	w := &poolWaiter{ch: make(chan poolOutcome, 1)}
	if existing, ok := p.inflight[key]; ok {
		existing.waiters = append(existing.waiters, w)
		return existing, w, nil
	}
	if len(p.queue) >= p.queueSize {
		return nil, nil, ErrQueueFull
	}
	task := &poolTask{
		key:     key,
		run:     run,
		waiters: []*poolWaiter{w},
	}
	p.inflight[key] = task
	p.queue = append(p.queue, task)
	p.cond.Signal()
	return task, w, nil
}

func (p *Pool) wait(
	ctx context.Context,
	key Key,
	task *poolTask,
	w *poolWaiter,
	timeout time.Duration,
) (GenerationInfo, *Pin, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case out := <-w.ch:
		return out.info, out.pin, out.err
	case <-ctx.Done():
		return p.detachOrDrain(task, w, ctx.Err())
	case <-timer.C:
		return p.detachOrDrain(task, w, &WaitTimeoutError{Key: key, Timeout: timeout})
	}
}

func (p *Pool) detachOrDrain(task *poolTask, w *poolWaiter, waitErr error) (GenerationInfo, *Pin, error) {
	p.mu.Lock()
	if w.delivered {
		p.mu.Unlock()
		out := <-w.ch
		if out.pin != nil {
			out.pin.Release()
		}
		return GenerationInfo{}, nil, waitErr
	}
	for i, existing := range task.waiters {
		if existing == w {
			last := len(task.waiters) - 1
			task.waiters[i] = task.waiters[last]
			task.waiters[last] = nil
			task.waiters = task.waiters[:last]
			break
		}
	}
	p.mu.Unlock()
	return GenerationInfo{}, nil, waitErr
}

func (p *Pool) runWorker(genCtx context.Context) {
	defer p.wg.Done()
	for {
		task := p.nextTask()
		if task == nil {
			return
		}
		res, err := p.runTaskSafely(genCtx, task)
		if genCtx.Err() != nil && err != nil && !errors.Is(err, ErrShutdown) {
			err = ErrShutdown
		}
		p.completeTask(task, res, err)
	}
}

func (p *Pool) runTaskSafely(genCtx context.Context, task *poolTask) (res PoolResult, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			res = PoolResult{}
			err = container.RecoverWorkerPanic("extractcache", rec)
		}
	}()
	return task.run(genCtx)
}

func (p *Pool) nextTask() *poolTask {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.queue) == 0 && !p.closed {
		p.cond.Wait()
	}
	if len(p.queue) == 0 && p.closed {
		return nil
	}
	task := p.queue[0]
	p.queue[0] = nil
	p.queue = p.queue[1:]
	return task
}

func (p *Pool) completeTask(task *poolTask, res PoolResult, err error) {
	p.mu.Lock()
	if p.inflight[task.key] == task {
		delete(p.inflight, task.key)
	}
	waiters, outcomes := p.prepareTaskOutcomesLocked(task, res, err)
	p.mu.Unlock()

	// Release the worker-owned base pin before signaling waiters so a waiter
	// that closes its own lease immediately never observes a leftover pin.
	if res.Pin != nil {
		res.Pin.Release()
	}

	for i, w := range waiters {
		w.ch <- outcomes[i]
	}
}

func (p *Pool) prepareTaskOutcomesLocked(task *poolTask, res PoolResult, err error) ([]*poolWaiter, []poolOutcome) {
	if task.done {
		return nil, nil
	}
	task.done = true
	waiters := task.waiters
	task.waiters = nil
	outcomes := make([]poolOutcome, len(waiters))
	for i, w := range waiters {
		if err != nil {
			outcomes[i] = poolOutcome{err: err}
		} else {
			var waiterPin *Pin
			if res.Pin != nil {
				waiterPin = res.Pin.Dup()
			}
			outcomes[i] = poolOutcome{
				info: res.Info,
				pin:  waiterPin,
			}
		}
		w.delivered = true
	}
	return waiters, outcomes
}

func (p *Pool) finishTaskLocked(task *poolTask, res PoolResult, err error) {
	waiters, outcomes := p.prepareTaskOutcomesLocked(task, res, err)
	for i, w := range waiters {
		w.ch <- outcomes[i]
	}
}
