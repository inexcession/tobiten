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

	"github.com/inexcession/tobiten/internal/container"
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

// WorkKind distinguishes bounded count, inspection, and raster rendering jobs.
type WorkKind string

const (
	// WorkKindCount counts document pages without loading per-page metadata.
	WorkKindCount WorkKind = "count"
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

// DocumentTimeoutError reports that an already-started admission-scoped PDF job
// exceeded its hard execution deadline while the caller context and pool
// generation remained live.
type DocumentTimeoutError struct {
	Key     WorkKey
	Timeout time.Duration
	Err     error
}

func (e *DocumentTimeoutError) Error() string {
	return fmt.Sprintf("%s: %s (page %d) after %s", ErrDocumentTimeout, e.Key.Kind, e.Key.PageIndex, e.Timeout)
}

func (e *DocumentTimeoutError) Unwrap() []error {
	if e.Err != nil && !errors.Is(e.Err, ErrDocumentTimeout) {
		return []error{ErrDocumentTimeout, e.Err}
	}
	return []error{ErrDocumentTimeout, context.DeadlineExceeded}
}

// ResultBudget accounts aggregate retained encoded bytes across active and
// waiter-held ResultLease objects until their final release.
type ResultBudget struct {
	limit int64

	mu    sync.Mutex
	inUse int64
	peak  int64
}

// NewResultBudget creates a ResultBudget with the given byte limit.
// limit must be positive and at most DefaultMaxRetainedResultBytes.
func NewResultBudget(limit int64) (*ResultBudget, error) {
	if limit <= 0 || limit > DefaultMaxRetainedResultBytes {
		return nil, fmt.Errorf("%w: result budget limit %d out of range [1, %d]", ErrInvalidConfig, limit, DefaultMaxRetainedResultBytes)
	}
	return &ResultBudget{limit: limit}, nil
}

// Limit returns the maximum aggregate retained result bytes.
func (b *ResultBudget) Limit() int64 { return b.limit }

// Remaining returns the currently available unreserved bytes.
func (b *ResultBudget) Remaining() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.limit - b.inUse
	if rem < 0 {
		return 0
	}
	return rem
}

// InUse returns the currently reserved active and retained result bytes.
func (b *ResultBudget) InUse() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inUse
}

// Peak returns the high-water mark of reserved active and retained result bytes.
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

// tryReserveDelta reserves between minDelta and preferredDelta bytes in a single
// lock acquisition. It returns the amount reserved (0 on failure).
func (b *ResultBudget) tryReserveDelta(minDelta, preferredDelta int64) (int64, error) {
	if minDelta < 0 || preferredDelta < minDelta {
		return 0, fmt.Errorf("%w: invalid reservation delta [%d, %d]", ErrInvalidRequest, minDelta, preferredDelta)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	avail := b.limit - b.inUse
	if avail < minDelta {
		return 0, fmt.Errorf("%w: need %d bytes, %d/%d in use", ErrResultBudgetExceeded, minDelta, b.inUse, b.limit)
	}
	grant := preferredDelta
	if grant > avail {
		grant = avail
	}
	b.inUse += grant
	if b.inUse > b.peak {
		b.peak = b.inUse
	}
	return grant, nil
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

// budgetedBuffer is an io.Writer that reserves its exact backing slice capacity
// from ResultBudget before allocating or growing. Its reservation transfers
// directly into a ResultLease via newResultLeaseFromBuffer without a second
// reservation.
type budgetedBuffer struct {
	budget   *ResultBudget
	maxBytes int64
	data     []byte
	reserved int64
}

func newBudgetedBuffer(budget *ResultBudget, maxBytes int64) *budgetedBuffer {
	return &budgetedBuffer{
		budget:   budget,
		maxBytes: maxBytes,
	}
}

func (b *budgetedBuffer) Write(p []byte) (int, error) {
	curLen := int64(len(b.data))
	addLen := int64(len(p))
	if addLen > b.maxBytes-curLen {
		return 0, fmt.Errorf("%w: output exceeds %d bytes", ErrOutputLimit, b.maxBytes)
	}
	needed := curLen + addLen
	if needed > b.reserved {
		if err := b.growTo(needed); err != nil {
			return 0, err
		}
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

// growTo reserves the entire replacement backing capacity while the old
// backing slice remains reserved and live during copy. The old reservation is
// released only after copying and replacing b.data.
func (b *budgetedBuffer) growTo(needed int64) error {
	var preferred int64
	if b.reserved == 0 {
		preferred = 512
		if preferred > b.maxBytes {
			preferred = b.maxBytes
		}
	} else {
		preferred = b.maxBytes
		if b.reserved <= b.maxBytes/2 {
			preferred = b.reserved * 2
		}
	}
	if preferred < needed {
		preferred = needed
	}
	newCap, err := b.budget.tryReserveDelta(needed, preferred)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			b.budget.release(newCap)
		}
	}()
	grown := make([]byte, len(b.data), int(newCap))
	copy(grown, b.data)
	oldReserved := b.reserved
	b.data = grown
	b.reserved = newCap
	committed = true
	if oldReserved > 0 {
		b.budget.release(oldReserved)
	}
	return nil
}

// shrinkIfFits replaces b.data with an exact-length copy only when the
// temporary exact allocation fits inside the aggregate budget without
// exceeding ResultBudget.Limit(). Otherwise it retains the already-reserved
// backing slice unchanged.
func (b *budgetedBuffer) shrinkIfFits() {
	exact := int64(len(b.data))
	if b.reserved <= exact {
		return
	}
	if err := b.budget.reserve(exact); err != nil {
		return
	}
	committed := false
	defer func() {
		if !committed {
			b.budget.release(exact)
		}
	}()
	trimmed := make([]byte, len(b.data))
	copy(trimmed, b.data)
	oldReserved := b.reserved
	b.data = trimmed
	b.reserved = exact
	committed = true
	b.budget.release(oldReserved)
}

func (b *budgetedBuffer) release() {
	if b == nil {
		return
	}
	if b.reserved > 0 && b.budget != nil {
		b.budget.release(b.reserved)
	}
	b.data = nil
	b.reserved = 0
}

type sharedResult struct {
	budget   *ResultBudget
	size     int64
	reserved int64
	meta     RenderedOutputMetadata
	data     []byte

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
		budget:   budget,
		size:     size,
		reserved: size,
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

// newResultLeaseFromBuffer transfers an already-reserved budgetedBuffer into
// shared ResultLease ownership without taking a second reservation.
func newResultLeaseFromBuffer(buf *budgetedBuffer, out RenderedOutput) *ResultLease {
	size := int64(len(buf.data))
	reserved := buf.reserved
	data := buf.data
	budget := buf.budget
	// Transfer ownership so calling buf.release() afterwards is a no-op.
	buf.data = nil
	buf.reserved = 0
	shared := &sharedResult{
		budget:   budget,
		size:     size,
		reserved: reserved,
		meta: RenderedOutputMetadata{
			PageIndex: out.PageIndex,
			Width:     out.Width,
			Height:    out.Height,
			Format:    out.Format,
			Quality:   out.Quality,
			Size:      size,
		},
		data: data,
		refs: 1,
	}
	return &ResultLease{shared: shared}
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
			s.budget.release(s.reserved)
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
	PageCount int
	Info      DocumentInfo
	Lease     *ResultLease
}

type poolOutcome struct {
	pageCount int
	info      DocumentInfo
	lease     *ResultLease
	err       error
	awaitDone bool
}

type poolWaiter struct {
	ch                chan poolOutcome
	waitForCompletion bool
	admissionOnly     bool
	callerCtx         context.Context
	admissionTimeout  time.Duration
	admissionDeadline time.Time
	delivered         bool
}

type poolTask struct {
	key        WorkKey
	run        func(ctx context.Context, budget *ResultBudget) (PoolResult, error)
	waiters    []*poolWaiter
	started    bool
	startedCh  chan struct{}
	abandoned  bool
	done       bool
	doneClosed bool
	doneCh     chan struct{}
	jobCancel  context.CancelFunc
}

func (t *poolTask) closeDoneLocked() {
	if !t.doneClosed {
		t.doneClosed = true
		close(t.doneCh)
	}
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
	genID          uint64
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
	if opts.MaxWaiters < 0 || opts.MaxWaiters > DefaultMaxWaiters {
		return nil, fmt.Errorf("%w: max waiters %d out of range [0, %d]", ErrInvalidConfig, opts.MaxWaiters, DefaultMaxWaiters)
	}
	if opts.WaitTimeout < 0 {
		return nil, fmt.Errorf("%w: wait timeout cannot be negative: %s", ErrInvalidConfig, opts.WaitTimeout)
	}
	if opts.JobTimeout < 0 {
		return nil, fmt.Errorf("%w: job timeout cannot be negative: %s", ErrInvalidConfig, opts.JobTimeout)
	}
	if opts.MaxRetainedResultBytes < 0 || opts.MaxRetainedResultBytes > DefaultMaxRetainedResultBytes {
		return nil, fmt.Errorf("%w: max retained result bytes %d out of range [0, %d]", ErrInvalidConfig, opts.MaxRetainedResultBytes, DefaultMaxRetainedResultBytes)
	}

	workers := opts.Workers
	if workers == 0 {
		workers = DefaultWorkers
	}
	maxQueue := workers * 2
	if opts.QueueSize < 0 || opts.QueueSize > maxQueue {
		return nil, fmt.Errorf("%w: queue size %d out of range [0, %d]", ErrInvalidConfig, opts.QueueSize, maxQueue)
	}
	queueSize := opts.QueueSize
	if queueSize == 0 {
		queueSize = maxQueue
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

	p.genID++
	myGen := p.genID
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
		if p.running && p.genID == myGen {
			p.closeQueueLocked()
		}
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
		if !task.started {
			// Unstarted queued task: remove immediately, close doneCh, and wake all waiters.
			delete(p.inflight, key)
			task.abandoned = true
			task.closeDoneLocked()
			p.finishTaskLocked(task, PoolResult{}, ErrShutdown)
			continue
		}
		// Started task: cancel immediately. Non-borrowed waiters can wake with
		// ErrShutdown right away; borrowed waiters stay attached until completeTask
		// closes doneCh after actual host/guest cleanup finishes.
		if task.jobCancel != nil {
			task.jobCancel()
		}
		p.finishNonBorrowedWaitersLocked(task, ErrShutdown)
	}
	p.queue = nil
	p.cond.Broadcast()
}

func (p *Pool) finishNonBorrowedWaitersLocked(task *poolTask, err error) {
	if len(task.waiters) == 0 {
		return
	}
	var kept []*poolWaiter
	var woken []*poolWaiter
	for _, w := range task.waiters {
		if w.waitForCompletion {
			kept = append(kept, w)
			continue
		}
		w.delivered = true
		p.totalWaiters--
		if p.totalWaiters < 0 {
			p.totalWaiters = 0
		}
		woken = append(woken, w)
	}
	task.waiters = kept
	for _, w := range woken {
		w.ch <- poolOutcome{err: err, awaitDone: w.waitForCompletion && task.started}
	}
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
	return p.execute(ctx, key, waitTimeout, waitForCompletion, false, run)
}

// ExecuteAdmission enqueues or joins a job whose waitTimeout bounds queue
// admission (time until the worker starts the task under the pool lock) rather
// than execution. Once started, the caller waits through the task's hard
// JobTimeout execution and cleanup. A started job that hits JobTimeout while
// ctx and the pool generation remain live returns *DocumentTimeoutError.
func (p *Pool) ExecuteAdmission(
	ctx context.Context,
	key WorkKey,
	waitTimeout time.Duration,
	waitForCompletion bool,
	run func(jobCtx context.Context, budget *ResultBudget) (PoolResult, error),
) (PoolResult, error) {
	return p.execute(ctx, key, waitTimeout, waitForCompletion, true, run)
}

func (p *Pool) execute(
	ctx context.Context,
	key WorkKey,
	waitTimeout time.Duration,
	waitForCompletion bool,
	admissionOnly bool,
	run func(jobCtx context.Context, budget *ResultBudget) (PoolResult, error),
) (PoolResult, error) {
	if p == nil {
		return PoolResult{}, ErrNotRunning
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := callerContextErr(ctx, time.Now()); err != nil {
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

	var admissionDeadline time.Time
	if admissionOnly {
		admissionDeadline = time.Now().Add(waitTimeout)
	}
	task, w, err := p.joinOrEnqueue(ctx, key, waitForCompletion, admissionOnly, waitTimeout, admissionDeadline, run)
	if err != nil {
		return PoolResult{}, err
	}
	if admissionOnly {
		return p.waitAdmission(ctx, task, w, waitTimeout, admissionDeadline, waitForCompletion)
	}
	return p.wait(ctx, key, task, w, waitTimeout, waitForCompletion)
}

func (p *Pool) joinOrEnqueue(
	ctx context.Context,
	key WorkKey,
	waitForCompletion bool,
	admissionOnly bool,
	admissionTimeout time.Duration,
	admissionDeadline time.Time,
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
	now := time.Now()
	if err := callerContextErr(ctx, now); err != nil {
		return nil, nil, err
	}
	if admissionOnly && !now.Before(admissionDeadline) {
		p.totalCanceled++
		return nil, nil, &WaitTimeoutError{Key: key, Timeout: admissionTimeout}
	}
	if p.totalWaiters >= p.maxWaiters {
		p.totalRefused++
		return nil, nil, fmt.Errorf("%w: max %d attached waiters", ErrWaitersFull, p.maxWaiters)
	}
	w := &poolWaiter{
		ch:                make(chan poolOutcome, 1),
		waitForCompletion: waitForCompletion,
		admissionOnly:     admissionOnly,
		callerCtx:         ctx,
		admissionTimeout:  admissionTimeout,
		admissionDeadline: admissionDeadline,
	}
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
		key:       key,
		run:       run,
		waiters:   []*poolWaiter{w},
		startedCh: make(chan struct{}),
		doneCh:    make(chan struct{}),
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

func callerContextErr(ctx context.Context, now time.Time) error {
	if ctx == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !now.Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func checkCallerWait(ctx context.Context, key WorkKey, timeout time.Duration, deadline time.Time) error {
	if err := callerContextErr(ctx, time.Now()); err != nil {
		return err
	}
	if !time.Now().Before(deadline) {
		return &WaitTimeoutError{Key: key, Timeout: timeout}
	}
	return nil
}

func (p *Pool) wait(
	ctx context.Context,
	key WorkKey,
	task *poolTask,
	w *poolWaiter,
	timeout time.Duration,
	waitForCompletion bool,
) (PoolResult, error) {
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case out := <-w.ch:
		if waitForCompletion {
			<-task.doneCh
		}
		if out.err != nil && errors.Is(out.err, ErrShutdown) {
			if out.lease != nil {
				out.lease.Release()
			}
			return PoolResult{}, out.err
		}
		if waitErr := checkCallerWait(ctx, key, timeout, deadline); waitErr != nil {
			if out.lease != nil {
				out.lease.Release()
			}
			return PoolResult{}, waitErr
		}
		return PoolResult{PageCount: out.pageCount, Info: out.info, Lease: out.lease}, out.err
	case <-ctx.Done():
		return p.detachOrDrain(task, w, ctx.Err(), waitForCompletion)
	case <-timer.C:
		return p.detachOrDrain(task, w, &WaitTimeoutError{Key: key, Timeout: timeout}, waitForCompletion)
	}
}

func (p *Pool) waitAdmission(
	ctx context.Context,
	task *poolTask,
	w *poolWaiter,
	timeout time.Duration,
	admissionDeadline time.Time,
	waitForCompletion bool,
) (PoolResult, error) {
	if err := callerContextErr(ctx, time.Now()); err != nil {
		return p.detachOrDrain(task, w, err, waitForCompletion)
	}
	rem := time.Until(admissionDeadline)
	if rem <= 0 {
		started, done, res, err := p.handleAdmissionTimeout(ctx, task, w, timeout, waitForCompletion)
		if done {
			return res, err
		}
		if started {
			return p.awaitStartedAdmission(ctx, task, w, waitForCompletion)
		}
		return res, err
	}
	timer := time.NewTimer(rem)
	defer timer.Stop()

	select {
	case <-task.startedCh:
		return p.awaitStartedAdmission(ctx, task, w, waitForCompletion)
	case out := <-w.ch:
		return p.finishAdmissionOutcome(ctx, task, out)
	case <-ctx.Done():
		return p.detachOrDrain(task, w, ctx.Err(), waitForCompletion)
	case <-timer.C:
		started, done, res, err := p.handleAdmissionTimeout(ctx, task, w, timeout, waitForCompletion)
		if done {
			return res, err
		}
		if started {
			return p.awaitStartedAdmission(ctx, task, w, waitForCompletion)
		}
		return res, err
	}
}

func (p *Pool) awaitStartedAdmission(
	ctx context.Context,
	task *poolTask,
	w *poolWaiter,
	waitForCompletion bool,
) (PoolResult, error) {
	select {
	case out := <-w.ch:
		return p.finishAdmissionOutcome(ctx, task, out)
	case <-ctx.Done():
		return p.detachOrDrain(task, w, ctx.Err(), waitForCompletion)
	}
}

func (p *Pool) finishAdmissionOutcome(
	ctx context.Context,
	task *poolTask,
	out poolOutcome,
) (PoolResult, error) {
	if out.awaitDone {
		<-task.doneCh
	}
	if out.err != nil && errors.Is(out.err, ErrShutdown) {
		if out.lease != nil {
			out.lease.Release()
		}
		return PoolResult{}, out.err
	}
	if err := callerContextErr(ctx, time.Now()); err != nil {
		if out.lease != nil {
			out.lease.Release()
		}
		return PoolResult{}, err
	}
	if out.err != nil && errors.Is(out.err, ErrWaitTimeout) {
		if out.lease != nil {
			out.lease.Release()
		}
		return PoolResult{}, out.err
	}
	return PoolResult{PageCount: out.pageCount, Info: out.info, Lease: out.lease}, out.err
}

func (p *Pool) handleAdmissionTimeout(
	ctx context.Context,
	task *poolTask,
	w *poolWaiter,
	waitTimeout time.Duration,
	waitForCompletion bool,
) (started bool, done bool, res PoolResult, err error) {
	p.mu.Lock()
	if w.delivered {
		p.mu.Unlock()
		out := <-w.ch
		res, err = p.finishAdmissionOutcome(ctx, task, out)
		return false, true, res, err
	}
	if task.started {
		p.mu.Unlock()
		return true, false, PoolResult{}, nil
	}
	waitErr := error(&WaitTimeoutError{Key: task.key, Timeout: waitTimeout})
	if ctxErr := callerContextErr(ctx, time.Now()); ctxErr != nil {
		waitErr = ctxErr
	}
	p.totalCanceled++
	p.removeWaiterLocked(task, w)
	cancelJob, awaitDone := p.abandonOrAwaitLocked(task, waitForCompletion)
	p.mu.Unlock()

	if cancelJob != nil {
		cancelJob()
	}
	if awaitDone != nil {
		<-awaitDone
	}
	return false, true, PoolResult{}, waitErr
}

func (p *Pool) detachOrDrain(task *poolTask, w *poolWaiter, waitErr error, waitForCompletion bool) (PoolResult, error) {
	p.mu.Lock()
	p.totalCanceled++
	if w.delivered {
		needBarrier := waitForCompletion && task.started
		doneCh := task.doneCh
		p.mu.Unlock()
		out := <-w.ch
		if out.lease != nil {
			out.lease.Release()
		}
		if needBarrier {
			<-doneCh
		}
		if out.err != nil && errors.Is(out.err, ErrShutdown) {
			return PoolResult{}, out.err
		}
		return PoolResult{}, waitErr
	}
	p.removeWaiterLocked(task, w)
	cancelJob, awaitDone := p.abandonOrAwaitLocked(task, waitForCompletion)
	p.mu.Unlock()

	if cancelJob != nil {
		cancelJob()
	}
	if awaitDone != nil {
		<-awaitDone
	}
	return PoolResult{}, waitErr
}

func (p *Pool) removeWaiterLocked(task *poolTask, w *poolWaiter) {
	for i, existing := range task.waiters {
		if existing == w {
			last := len(task.waiters) - 1
			task.waiters[i] = task.waiters[last]
			task.waiters[last] = nil
			task.waiters = task.waiters[:last]
			p.totalWaiters--
			return
		}
	}
}

func (p *Pool) abandonOrAwaitLocked(task *poolTask, waitForCompletion bool) (context.CancelFunc, chan struct{}) {
	if len(task.waiters) > 0 || task.done {
		if waitForCompletion && task.started {
			return nil, task.doneCh
		}
		return nil, nil
	}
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
		task.done = true
		task.closeDoneLocked()
		return nil, nil
	}
	if waitForCompletion {
		return task.jobCancel, task.doneCh
	}
	return task.jobCancel, nil
}

func (p *Pool) runWorker(genCtx context.Context) {
	defer p.wg.Done()
	for {
		task, jobCtx, jobCancel := p.nextTask(genCtx)
		if task == nil {
			return
		}
		res, err := p.runTaskSafely(jobCtx, task)
		p.completeTask(genCtx, jobCtx, task, jobCancel, res, err)
	}
}

func (p *Pool) runTaskSafely(jobCtx context.Context, task *poolTask) (res PoolResult, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			res = PoolResult{}
			err = container.RecoverWorkerPanic("pdf", rec)
		}
	}()
	return task.run(jobCtx, p.budget)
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
		if expired := p.pruneExpiredAdmissionWaitersLocked(task, time.Now()); expired {
			continue
		}
		jobCtx, jobCancel := context.WithTimeout(genCtx, p.jobTimeout)
		task.started = true
		task.jobCancel = jobCancel
		close(task.startedCh)
		p.active++
		if p.active > p.peakActive {
			p.peakActive = p.active
		}
		return task, jobCtx, jobCancel
	}
}

func (p *Pool) pruneExpiredAdmissionWaitersLocked(task *poolTask, now time.Time) bool {
	if len(task.waiters) == 0 {
		return true
	}
	type expiredWaiter struct {
		w   *poolWaiter
		err error
	}
	var kept []*poolWaiter
	var expired []expiredWaiter
	for _, w := range task.waiters {
		if w.admissionOnly {
			if callerErr := callerContextErr(w.callerCtx, now); callerErr != nil {
				w.delivered = true
				p.totalWaiters--
				if p.totalWaiters < 0 {
					p.totalWaiters = 0
				}
				p.totalCanceled++
				expired = append(expired, expiredWaiter{w: w, err: callerErr})
				continue
			}
			if !now.Before(w.admissionDeadline) {
				w.delivered = true
				p.totalWaiters--
				if p.totalWaiters < 0 {
					p.totalWaiters = 0
				}
				p.totalCanceled++
				expired = append(expired, expiredWaiter{w: w, err: &WaitTimeoutError{Key: task.key, Timeout: w.admissionTimeout}})
				continue
			}
		}
		kept = append(kept, w)
	}
	task.waiters = kept
	for _, item := range expired {
		item.w.ch <- poolOutcome{err: item.err}
	}
	if len(task.waiters) > 0 {
		return false
	}
	task.abandoned = true
	task.done = true
	p.totalAbandoned++
	if p.inflight[task.key] == task {
		delete(p.inflight, task.key)
	}
	task.closeDoneLocked()
	return true
}

func (p *Pool) completeTask(
	genCtx context.Context,
	jobCtx context.Context,
	task *poolTask,
	jobCancel context.CancelFunc,
	res PoolResult,
	err error,
) {
	p.mu.Lock()
	p.active--
	if p.inflight[task.key] == task {
		delete(p.inflight, task.key)
	}

	// Keep jobCtx live until the locked publication decision so a deadline
	// expiring while waiting for p.mu or before Go's asynchronous timer callback
	// updates Err rejects any late success deterministically.
	now := time.Now()
	genDeadline, genHasDeadline := genCtx.Deadline()
	jobDeadline, jobHasDeadline := jobCtx.Deadline()
	jobErr := jobCtx.Err()
	if jobErr == nil && jobHasDeadline && !now.Before(jobDeadline) {
		jobErr = context.DeadlineExceeded
	}
	var rejectedLease *ResultLease
	jobDeadlineExpired := false
	switch {
	case genCtx.Err() != nil || p.closed || (genHasDeadline && !now.Before(genDeadline)):
		rejectedLease = res.Lease
		res = PoolResult{}
		err = ErrShutdown
	case jobErr != nil:
		rejectedLease = res.Lease
		res = PoolResult{}
		err = jobErr
		jobDeadlineExpired = errors.Is(jobErr, context.DeadlineExceeded)
	case err != nil:
		rejectedLease = res.Lease
		res = PoolResult{}
	}

	if err != nil {
		p.totalFailed++
	} else {
		p.totalCompleted++
	}
	waiters, outcomes := p.prepareTaskOutcomesLocked(task, res, err, jobDeadlineExpired, now)
	task.jobCancel = nil
	task.closeDoneLocked()
	p.mu.Unlock()

	jobCancel()

	// Release any rejected or worker-owned base lease before signaling waiters
	// so a caller that releases immediately never observes a leftover reservation.
	if rejectedLease != nil {
		rejectedLease.Release()
	}
	if res.Lease != nil {
		res.Lease.Release()
	}

	for i, w := range waiters {
		w.ch <- outcomes[i]
	}
}

func (p *Pool) prepareTaskOutcomesLocked(task *poolTask, res PoolResult, err error, jobDeadlineExpired bool, now time.Time) ([]*poolWaiter, []poolOutcome) {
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
		if w.admissionOnly && !errors.Is(err, ErrShutdown) {
			if callerErr := callerContextErr(w.callerCtx, now); callerErr != nil {
				outcomes[i] = poolOutcome{
					err:       callerErr,
					awaitDone: w.waitForCompletion && task.started,
				}
				w.delivered = true
				continue
			}
		}
		if err != nil {
			outErr := err
			if w.admissionOnly && jobDeadlineExpired && !errors.Is(err, ErrShutdown) {
				outErr = &DocumentTimeoutError{Key: task.key, Timeout: p.jobTimeout, Err: err}
			}
			outcomes[i] = poolOutcome{
				err:       outErr,
				awaitDone: w.waitForCompletion && task.started,
			}
		} else {
			var lease *ResultLease
			if res.Lease != nil {
				lease = res.Lease.Dup()
			}
			outcomes[i] = poolOutcome{
				pageCount: res.PageCount,
				info:      res.Info.Clone(),
				lease:     lease,
				awaitDone: w.waitForCompletion && task.started,
			}
		}
		w.delivered = true
	}
	return waiters, outcomes
}

func (p *Pool) finishTaskLocked(task *poolTask, res PoolResult, err error) {
	waiters, outcomes := p.prepareTaskOutcomesLocked(task, res, err, false, time.Now())
	for i, w := range waiters {
		w.ch <- outcomes[i]
	}
}
