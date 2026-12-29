package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultWorkers is the default bounded PDF worker count.
	DefaultWorkers = 2
	// MaxWorkers is the maximum supported PDF worker count.
	MaxWorkers = 2
	// DefaultMaxWaiters caps total attached waiters across queued and active PDF jobs.
	DefaultMaxWaiters = 32
	// DefaultWaitTimeout bounds how long a caller waits on a shared PDF job.
	DefaultWaitTimeout = 5 * time.Second
	// DefaultJobTimeout is the independent hard execution deadline per PDF job.
	DefaultJobTimeout = 30 * time.Second
)

// WorkKind distinguishes bounded inspection jobs from raster rendering jobs.
type WorkKind string

const (
	// WorkKindInspect inspects document page count, dimensions, and rotation.
	WorkKindInspect WorkKind = "inspect"
	// WorkKindRender renders a single PDF page to encoded raster bytes.
	WorkKindRender WorkKind = "render"
)

// WorkKey uniquely identifies a coalesced PDF job. Only jobs with an identical
// non-empty Revision and identical parameters coalesce; UniqueID prevents
// coalescing across distinct unkeyed/borrowed inspections.
type WorkKey struct {
	Kind      WorkKind
	Revision  string
	PageIndex int
	MaxWidth  int
	MaxHeight int
	Format    RenderFormat
	Quality   int
	UniqueID  uint64
}

// WaitTimeoutError reports that a caller's wait expired before a shared PDF job completed.
type WaitTimeoutError struct {
	Key     WorkKey
	Timeout time.Duration
}

func (e *WaitTimeoutError) Error() string {
	return fmt.Sprintf("%s: %s (page %d) after %s", ErrWaitTimeout, e.Key.Kind, e.Key.PageIndex, e.Timeout)
}

func (e *WaitTimeoutError) Unwrap() error { return ErrWaitTimeout }

// ResultBudget accounts aggregate retained encoded bytes across active and
// waiter-held ResultLease objects until their final release.
type ResultBudget struct {
	limit int64

	mu    sync.Mutex
	inUse int64
	peak  int64
}

// NewResultBudget creates a ResultBudget with the given byte limit.
func NewResultBudget(limit int64) (*ResultBudget, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: result budget limit must be positive, got %d", ErrInvalidConfig, limit)
	}
	return &ResultBudget{limit: limit}, nil
}

// Limit returns the maximum aggregate retained result bytes.
func (b *ResultBudget) Limit() int64 { return b.limit }

// InUse returns the currently retained result bytes.
func (b *ResultBudget) InUse() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inUse
}

// Peak returns the high-water mark of retained result bytes.
func (b *ResultBudget) Peak() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.peak
}

func (b *ResultBudget) reserve(size int64) error {
	if size < 0 {
		return fmt.Errorf("%w: negative result byte size %d", ErrInvalidRequest, size)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if size > b.limit-b.inUse {
		return fmt.Errorf("%w: need %d bytes, %d/%d in use", ErrResultBudgetExceeded, size, b.inUse, b.limit)
	}
	b.inUse += size
	if b.inUse > b.peak {
		b.peak = b.inUse
	}
	return nil
}

func (b *ResultBudget) release(size int64) {
	if size <= 0 {
		return
	}
	b.mu.Lock()
	b.inUse -= size
	if b.inUse < 0 {
		b.inUse = 0
	}
	b.mu.Unlock()
}

type sharedResult struct {
	budget *ResultBudget
	size   int64
	meta   RenderedOutputMetadata
	data   []byte

	mu   sync.Mutex
	refs int64
}

// RenderedOutputMetadata describes a rendered page without exposing backing bytes.
type RenderedOutputMetadata struct {
	PageIndex int
	Width     int
	Height    int
	Format    RenderFormat
	Quality   int
	Size      int64
}

// ResultLease grants read-only access to shared immutable encoded page bytes
// while retaining the aggregate ResultBudget reservation until Release is called.
// Callers must always call Release exactly once (Release is idempotent).
type ResultLease struct {
	shared *sharedResult
	once   sync.Once
}

func newResultLease(budget *ResultBudget, out RenderedOutput) (*ResultLease, error) {
	size := int64(len(out.Data))
	if err := budget.reserve(size); err != nil {
		return nil, err
	}
	shared := &sharedResult{
		budget: budget,
		size:   size,
		meta: RenderedOutputMetadata{
			PageIndex: out.PageIndex,
			Width:     out.Width,
			Height:    out.Height,
			Format:    out.Format,
			Quality:   out.Quality,
			Size:      size,
		},
		data: out.Data,
		refs: 1,
	}
	return &ResultLease{shared: shared}, nil
}

// Dup returns an independent lease sharing the same immutable bytes and budget reservation.
func (l *ResultLease) Dup() *ResultLease {
	if l == nil || l.shared == nil {
		return nil
	}
	l.shared.mu.Lock()
	if l.shared.refs <= 0 {
		l.shared.mu.Unlock()
		return nil
	}
	l.shared.refs++
	l.shared.mu.Unlock()
	return &ResultLease{shared: l.shared}
}

// Meta returns the rendered image metadata.
func (l *ResultLease) Meta() RenderedOutputMetadata {
	if l == nil || l.shared == nil {
		return RenderedOutputMetadata{}
	}
	return l.shared.meta
}

// Size returns the encoded byte length of the leased result.
func (l *ResultLease) Size() int64 {
	if l == nil || l.shared == nil {
		return 0
	}
	return l.shared.size
}

// Open returns an io.Reader over the immutable encoded bytes without copying.
func (l *ResultLease) Open() io.Reader {
	if l == nil || l.shared == nil {
		return bytes.NewReader(nil)
	}
	l.shared.mu.Lock()
	data := l.shared.data
	l.shared.mu.Unlock()
	return bytes.NewReader(data)
}

// ReadAt reads from the immutable encoded bytes without copying.
func (l *ResultLease) ReadAt(p []byte, off int64) (int, error) {
	if l == nil || l.shared == nil {
		return 0, io.EOF
	}
	l.shared.mu.Lock()
	data := l.shared.data
	l.shared.mu.Unlock()
	return bytes.NewReader(data).ReadAt(p, off)
}

// WriteTo streams the immutable encoded bytes to w without exposing the slice.
func (l *ResultLease) WriteTo(w io.Writer) (int64, error) {
	if l == nil || l.shared == nil {
		return 0, nil
	}
	l.shared.mu.Lock()
	data := l.shared.data
	l.shared.mu.Unlock()
	return bytes.NewReader(data).WriteTo(w)
}

// CopyBytes returns an independent mutable copy of the encoded bytes.
func (l *ResultLease) CopyBytes() []byte {
	if l == nil || l.shared == nil {
		return nil
	}
	l.shared.mu.Lock()
	defer l.shared.mu.Unlock()
	if l.shared.data == nil {
		return nil
	}
	out := make([]byte, len(l.shared.data))
	copy(out, l.shared.data)
	return out
}

// Release releases this lease. When the final lease for a rendered output is
// released, the backing slice is dropped and bytes return to ResultBudget.
func (l *ResultLease) Release() {
	if l == nil || l.shared == nil {
		return
	}
	l.once.Do(func() {
		s := l.shared
		s.mu.Lock()
		s.refs--
		drop := s.refs == 0
		if drop {
			s.data = nil
		}
		s.mu.Unlock()
		if drop && s.budget != nil {
			s.budget.release(s.size)
		}
	})
}

// PoolOptions configures a bounded coalescing PDF worker pool.
type PoolOptions struct {
	Workers                int
	QueueSize              int
	MaxWaiters             int
	WaitTimeout            time.Duration
	JobTimeout             time.Duration
	MaxRetainedResultBytes int64
}

// PoolStats reports a point-in-time snapshot of pool admission and retention counters.
type PoolStats struct {
	Workers           int
	QueueSize         int
	MaxWaiters        int
	Active            int
	Queued            int
	Waiting           int
	PeakActive        int
	PeakQueued        int
	PeakWaiters       int
	RetainedBytes     int64
	PeakRetainedBytes int64
	TotalCompleted    uint64
	TotalFailed       uint64
	TotalCanceled     uint64
	TotalAbandoned    uint64
	TotalRefused      uint64
	TotalCoalesced    uint64
}

// PoolResult is the outcome produced by a pool task before fan-out.
type PoolResult struct {
	Info  DocumentInfo
	Lease *ResultLease
}

type poolOutcome struct {
	info  DocumentInfo
	lease *ResultLease
	err   error
}

type poolWaiter struct {
	ch        chan poolOutcome
	delivered bool
}

type poolTask struct {
	key       WorkKey
	run       func(ctx context.Context, budget *ResultBudget) (PoolResult, error)
	waiters   []*poolWaiter
	started   bool
	abandoned bool
	done      bool
	doneCh    chan struct{}
	jobCancel context.CancelFunc
}

// Pool executes bounded PDF inspection and rendering jobs with coalescing on
// identical WorkKey values, bounded queue/waiter caps, independent hard job
// deadlines, caller detach/abandonment semantics, and aggregate output budgets.
type Pool struct {
	workers     int
	queueSize   int
	maxWaiters  int
	waitTimeout time.Duration
	jobTimeout  time.Duration
	budget      *ResultBudget
	nextUnique  atomic.Uint64

	mu             sync.Mutex
	cond           *sync.Cond
	running        bool
	closed         bool
	genCancel      context.CancelFunc
	stopAfter      func() bool
	inflight       map[WorkKey]*poolTask
	queue          []*poolTask
	active         int
	totalWaiters   int
	peakActive     int
	peakQueued     int
	peakWaiters    int
	totalCompleted uint64
	totalFailed    uint64
	totalCanceled  uint64
	totalAbandoned uint64
	totalRefused   uint64
	totalCoalesced uint64
	wg             sync.WaitGroup
}

// NewPool validates opts and constructs a stopped Pool.
func NewPool(opts PoolOptions) (*Pool, error) {
	if opts.Workers < 0 || opts.Workers > MaxWorkers {
		return nil, fmt.Errorf("%w: pdf workers must be 1 or 2, got %d", ErrInvalidConfig, opts.Workers)
	}
	if opts.QueueSize < 0 {
		return nil, fmt.Errorf("%w: queue size cannot be negative: %d", ErrInvalidConfig, opts.QueueSize)
	}
	if opts.MaxWaiters < 0 {
		return nil, fmt.Errorf("%w: max waiters cannot be negative: %d", ErrInvalidConfig, opts.MaxWaiters)
	}
	if opts.WaitTimeout < 0 {
		return nil, fmt.Errorf("%w: wait timeout cannot be negative: %s", ErrInvalidConfig, opts.WaitTimeout)
	}
	if opts.JobTimeout < 0 {
		return nil, fmt.Errorf("%w: job timeout cannot be negative: %s", ErrInvalidConfig, opts.JobTimeout)
	}
	if opts.MaxRetainedResultBytes < 0 {
		return nil, fmt.Errorf("%w: max retained result bytes cannot be negative: %d", ErrInvalidConfig, opts.MaxRetainedResultBytes)
	}

	workers := opts.Workers
	if workers == 0 {
		workers = DefaultWorkers
	}
	queueSize := opts.QueueSize
	if queueSize == 0 {
		queueSize = workers * 2
	}
	maxWaiters := opts.MaxWaiters
	if maxWaiters == 0 {
		maxWaiters = DefaultMaxWaiters
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout == 0 {
		waitTimeout = DefaultWaitTimeout
	}
	jobTimeout := opts.JobTimeout
	if jobTimeout == 0 {
		jobTimeout = DefaultJobTimeout
	}
	budgetLimit := opts.MaxRetainedResultBytes
	if budgetLimit == 0 {
		budgetLimit = DefaultMaxRetainedResultBytes
	}
	budget, err := NewResultBudget(budgetLimit)
	if err != nil {
		return nil, err
	}

	p := &Pool{
		workers:     workers,
		queueSize:   queueSize,
		maxWaiters:  maxWaiters,
		waitTimeout: waitTimeout,
		jobTimeout:  jobTimeout,
		budget:      budget,
		inflight:    make(map[WorkKey]*poolTask),
	}
	p.cond = sync.NewCond(&p.mu)
	return p, nil
}

// Workers returns the effective worker count.
func (p *Pool) Workers() int { return p.workers }

// QueueSize returns the pending distinct-job queue limit.
func (p *Pool) QueueSize() int { return p.queueSize }

// MaxWaiters returns the total attached waiter limit.
func (p *Pool) MaxWaiters() int { return p.maxWaiters }

// WaitTimeout returns the default caller wait timeout.
func (p *Pool) WaitTimeout() time.Duration { return p.waitTimeout }

// JobTimeout returns the independent hard job deadline.
func (p *Pool) JobTimeout() time.Duration { return p.jobTimeout }

// Budget returns the pool's retained result byte budget.
func (p *Pool) Budget() *ResultBudget { return p.budget }

// Stats returns a point-in-time snapshot of pool state and counters.
func (p *Pool) Stats() PoolStats {
	if p == nil {
		return PoolStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return PoolStats{
		Workers:           p.workers,
		QueueSize:         p.queueSize,
		MaxWaiters:        p.maxWaiters,
		Active:            p.active,
		Queued:            len(p.queue),
		Waiting:           p.totalWaiters,
		PeakActive:        p.peakActive,
		PeakQueued:        p.peakQueued,
		PeakWaiters:       p.peakWaiters,
		RetainedBytes:     p.budget.InUse(),
		PeakRetainedBytes: p.budget.Peak(),
		TotalCompleted:    p.totalCompleted,
		TotalFailed:       p.totalFailed,
		TotalCanceled:     p.totalCanceled,
		TotalAbandoned:    p.totalAbandoned,
		TotalRefused:      p.totalRefused,
		TotalCoalesced:    p.totalCoalesced,
	}
}

// Start launches the bounded worker goroutines bound to ctx.
func (p *Pool) Start(ctx context.Context) error {
	if p == nil {
		return ErrNotRunning
	}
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
	p.inflight = make(map[WorkKey]*poolTask)
	p.queue = nil
	p.active = 0
	p.totalWaiters = 0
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

// Stop rejects new submissions, cancels queued and active jobs, wakes waiters
// with ErrShutdown, and blocks until every worker completes cleanup.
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
		if task.jobCancel != nil {
			task.jobCancel()
		}
		p.finishTaskLocked(task, PoolResult{}, ErrShutdown)
	}
	p.queue = nil
	p.cond.Broadcast()
}

// Execute joins an existing in-flight job with the same WorkKey (when
// key.Revision is non-empty) or enqueues a new job. waitForCompletion forces
// the caller to wait for an already-started job to finish even after ctx
// cancels (required for borrowed synchronous io.ReaderAt callers).
func (p *Pool) Execute(
	ctx context.Context,
	key WorkKey,
	waitTimeout time.Duration,
	waitForCompletion bool,
	run func(jobCtx context.Context, budget *ResultBudget) (PoolResult, error),
) (PoolResult, error) {
	if p == nil {
		return PoolResult{}, ErrNotRunning
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PoolResult{}, err
	}
	if waitTimeout < 0 {
		return PoolResult{}, fmt.Errorf("%w: negative wait timeout %s", ErrInvalidConfig, waitTimeout)
	}
	if waitTimeout == 0 {
		waitTimeout = p.waitTimeout
	}
	if run == nil {
		return PoolResult{}, fmt.Errorf("%w: nil task function", ErrInvalidConfig)
	}
	if key.Revision == "" && key.UniqueID == 0 {
		key.UniqueID = p.nextUnique.Add(1)
	}

	task, w, err := p.joinOrEnqueue(key, run)
	if err != nil {
		return PoolResult{}, err
	}
	return p.wait(ctx, key, task, w, waitTimeout, waitForCompletion)
}

func (p *Pool) joinOrEnqueue(
	key WorkKey,
	run func(ctx context.Context, budget *ResultBudget) (PoolResult, error),
) (*poolTask, *poolWaiter, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, nil, ErrShutdown
	}
	if !p.running {
		return nil, nil, ErrNotRunning
	}
	if p.totalWaiters >= p.maxWaiters {
		p.totalRefused++
		return nil, nil, fmt.Errorf("%w: max %d attached waiters", ErrWaitersFull, p.maxWaiters)
	}
	w := &poolWaiter{ch: make(chan poolOutcome, 1)}
	if key.Revision != "" {
		if existing, ok := p.inflight[key]; ok {
			existing.waiters = append(existing.waiters, w)
			p.totalWaiters++
			p.totalCoalesced++
			if p.totalWaiters > p.peakWaiters {
				p.peakWaiters = p.totalWaiters
			}
			return existing, w, nil
		}
	}
	if len(p.queue) >= p.queueSize {
		p.totalRefused++
		return nil, nil, fmt.Errorf("%w: max %d queued jobs", ErrQueueFull, p.queueSize)
	}
	task := &poolTask{
		key:     key,
		run:     run,
		waiters: []*poolWaiter{w},
		doneCh:  make(chan struct{}),
	}
	p.inflight[key] = task
	p.queue = append(p.queue, task)
	p.totalWaiters++
	if len(p.queue) > p.peakQueued {
		p.peakQueued = len(p.queue)
	}
	if p.totalWaiters > p.peakWaiters {
		p.peakWaiters = p.totalWaiters
	}
	p.cond.Signal()
	return task, w, nil
}

func (p *Pool) wait(
	ctx context.Context,
	key WorkKey,
	task *poolTask,
	w *poolWaiter,
	timeout time.Duration,
	waitForCompletion bool,
) (PoolResult, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case out := <-w.ch:
		return PoolResult{Info: out.info, Lease: out.lease}, out.err
	case <-ctx.Done():
		return p.detachOrDrain(task, w, ctx.Err(), waitForCompletion)
	case <-timer.C:
		return p.detachOrDrain(task, w, &WaitTimeoutError{Key: key, Timeout: timeout}, waitForCompletion)
	}
}

func (p *Pool) detachOrDrain(task *poolTask, w *poolWaiter, waitErr error, waitForCompletion bool) (PoolResult, error) {
	p.mu.Lock()
	p.totalCanceled++
	if w.delivered {
		p.mu.Unlock()
		out := <-w.ch
		if out.lease != nil {
			out.lease.Release()
		}
		return PoolResult{}, waitErr
	}
	for i, existing := range task.waiters {
		if existing == w {
			last := len(task.waiters) - 1
			task.waiters[i] = task.waiters[last]
			task.waiters[last] = nil
			task.waiters = task.waiters[:last]
			p.totalWaiters--
			break
		}
	}
	var cancelJob context.CancelFunc
	var awaitDone chan struct{}
	if len(task.waiters) == 0 && !task.done {
		task.abandoned = true
		p.totalAbandoned++
		if p.inflight[task.key] == task {
			delete(p.inflight, task.key)
		}
		if !task.started {
			// Remove queued abandoned task immediately so it releases its slot
			// and never starts running.
			for i, qt := range p.queue {
				if qt == task {
					copy(p.queue[i:], p.queue[i+1:])
					p.queue[len(p.queue)-1] = nil
					p.queue = p.queue[:len(p.queue)-1]
					break
				}
			}
			close(task.doneCh)
		} else {
			cancelJob = task.jobCancel
			if waitForCompletion {
				awaitDone = task.doneCh
			}
		}
	}
	p.mu.Unlock()

	if cancelJob != nil {
		cancelJob()
	}
	if awaitDone != nil {
		<-awaitDone
	}
	return PoolResult{}, waitErr
}

func (p *Pool) runWorker(genCtx context.Context) {
	defer p.wg.Done()
	for {
		task, jobCtx, jobCancel := p.nextTask(genCtx)
		if task == nil {
			return
		}
		res, err := task.run(jobCtx, p.budget)
		jobCancel()
		if genCtx.Err() != nil && err != nil && !errors.Is(err, ErrShutdown) {
			err = ErrShutdown
		}
		p.completeTask(task, res, err)
	}
}

func (p *Pool) nextTask(genCtx context.Context) (*poolTask, context.Context, context.CancelFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		if len(p.queue) == 0 {
			if p.closed {
				return nil, nil, nil
			}
			p.cond.Wait()
			continue
		}
		task := p.queue[0]
		p.queue[0] = nil
		p.queue = p.queue[1:]
		if p.closed || task.abandoned || task.done {
			continue
		}
		jobCtx, jobCancel := context.WithTimeout(genCtx, p.jobTimeout)
		task.started = true
		task.jobCancel = jobCancel
		p.active++
		if p.active > p.peakActive {
			p.peakActive = p.active
		}
		return task, jobCtx, jobCancel
	}
}

func (p *Pool) completeTask(task *poolTask, res PoolResult, err error) {
	p.mu.Lock()
	p.active--
	if p.inflight[task.key] == task {
		delete(p.inflight, task.key)
	}
	if err != nil {
		p.totalFailed++
	} else {
		p.totalCompleted++
	}
	waiters, outcomes := p.prepareTaskOutcomesLocked(task, res, err)
	task.jobCancel = nil
	close(task.doneCh)
	p.mu.Unlock()

	// Release worker base lease before signaling waiters so a waiter that
	// releases immediately never observes a leftover budget reservation.
	if res.Lease != nil {
		res.Lease.Release()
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
	p.totalWaiters -= len(waiters)
	if p.totalWaiters < 0 {
		p.totalWaiters = 0
	}
	outcomes := make([]poolOutcome, len(waiters))
	for i, w := range waiters {
		if err != nil {
			outcomes[i] = poolOutcome{err: err}
		} else {
			var lease *ResultLease
			if res.Lease != nil {
				lease = res.Lease.Dup()
			}
			outcomes[i] = poolOutcome{
				info:  res.Info.Clone(),
				lease: lease,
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
