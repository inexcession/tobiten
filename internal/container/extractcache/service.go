package extractcache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

// Options configures a Service combining Store, Budget, Pool, and sequential
// archive visitors. MaxBytes==0 explicitly disables extraction cache admission.
type Options struct {
	RootDir     string
	MaxBytes    int64
	Workers     int
	QueueSize   int
	WaitTimeout time.Duration
	Visitors    map[string]container.SequentialVisitor
	Now         func() time.Time
}

// OptionsFromConfig maps independent extraction cache settings from cfg into
// Service Options with checked MiB-to-byte conversion. Thumbnail cache limits
// and wait timeouts are never consulted.
func OptionsFromConfig(cfg *config.Config) (Options, error) {
	if cfg == nil {
		return Options{}, fmt.Errorf("%w: nil config", ErrInvalidConfig)
	}
	maxBytes, err := MBToBytes(cfg.ExtractCacheMaxMB)
	if err != nil {
		return Options{}, err
	}
	return Options{
		RootDir:     cfg.ExtractCacheDir(),
		MaxBytes:    maxBytes,
		Workers:     cfg.ExtractWorkers,
		WaitTimeout: cfg.ExtractWaitTimeout,
	}, nil
}

// AcquireRequest describes one caller acquisition against an already resolved
// source revision. The service never retains OpenSource or ValidateSource
// beyond the request/job lifetime.
type AcquireRequest struct {
	Revision       Revision
	OpenSource     SourceOpener
	ValidateSource SourceValidator
	Visit          container.SequentialVisitor
	WaitTimeout    time.Duration
}

type orphanEntry struct {
	stage     *StagedGeneration
	key       Key
	res       *Reservation
	ambiguous bool
}

// Service coordinates verified disk storage, LRU byte budgeting, reader
// pinning, and bounded shared extraction work.
type Service struct {
	store    *Store
	budget   *Budget
	pool     *Pool
	visitors map[string]container.SequentialVisitor
	now      func() time.Time

	stateMu             sync.Mutex
	inventoryIncomplete bool
	pendingParentSync   map[Key]bool
	orphans             []orphanEntry
}

// DefaultVisitors returns a copy of the built-in sequential archive visitors
// registered for solid extraction (cbr and cb7).
func DefaultVisitors() map[string]container.SequentialVisitor {
	return map[string]container.SequentialVisitor{
		rar.FormatName:      rar.VisitSolid,
		sevenzip.FormatName: sevenzip.VisitSolid,
	}
}

// NewService opens the cache store, reconciles any prior state, seeds LRU
// accounting, and prepares (without starting) the bounded extraction pool.
// Call Start(ctx) to begin accepting work and Stop() on shutdown.
func NewService(opts Options) (*Service, error) {
	if opts.MaxBytes < 0 {
		return nil, fmt.Errorf("%w: negative max bytes %d", ErrInvalidConfig, opts.MaxBytes)
	}
	store, err := OpenStore(opts.RootDir)
	if err != nil {
		return nil, err
	}
	pool, err := NewPool(PoolOptions{
		Workers:     opts.Workers,
		QueueSize:   opts.QueueSize,
		WaitTimeout: opts.WaitTimeout,
	})
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	visitors := DefaultVisitors()
	if opts.Visitors != nil {
		maps.Copy(visitors, opts.Visitors)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	nonEmpty, err := store.hasEntries()
	svc := &Service{
		store:               store,
		pool:                pool,
		visitors:            visitors,
		now:                 nowFn,
		inventoryIncomplete: err != nil || nonEmpty,
		pendingParentSync:   make(map[Key]bool),
	}
	budget, err := NewBudget(opts.MaxBytes, svc.removeAndClearSync)
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	svc.budget = budget
	return svc, nil
}

// NewServiceFromConfig constructs a Service using cfg's independent extraction
// cache directory, budget, worker count, and wait timeout settings.
func NewServiceFromConfig(cfg *config.Config) (*Service, error) {
	opts, err := OptionsFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	return NewService(opts)
}

// Store returns the underlying Store for inspection and diagnostics.
func (s *Service) Store() *Store { return s.store }

// Budget returns the underlying Budget for accounting inspection.
func (s *Service) Budget() *Budget { return s.budget }

// Pool returns the underlying bounded worker Pool.
func (s *Service) Pool() *Pool { return s.pool }

func (s *Service) removeAndClearSync(key Key) error {
	if err := s.store.Remove(key); err != nil {
		return err
	}
	s.clearParentSyncPending(key)
	return nil
}

func (s *Service) markParentSyncPending(key Key) {
	s.stateMu.Lock()
	s.pendingParentSync[key] = true
	s.stateMu.Unlock()
}

func (s *Service) clearParentSyncPending(key Key) {
	s.stateMu.Lock()
	delete(s.pendingParentSync, key)
	s.stateMu.Unlock()
}

func (s *Service) isParentSyncPending(key Key) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.pendingParentSync[key]
}

func (s *Service) flushParentSync(key Key) error {
	if !s.isParentSyncPending(key) {
		return nil
	}
	if err := s.store.syncParentDir(key); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.clearParentSyncPending(key)
			return ErrCacheMiss
		}
		return err
	}
	s.clearParentSyncPending(key)
	return nil
}

func (s *Service) isInventoryIncomplete() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.inventoryIncomplete
}

func (s *Service) setInventoryIncomplete(incomplete bool) {
	s.stateMu.Lock()
	s.inventoryIncomplete = incomplete
	s.stateMu.Unlock()
}

func (s *Service) checkColdAdmission() error {
	if s.isInventoryIncomplete() {
		return fmt.Errorf("%w: extraction cache inventory is incomplete; reconciliation required", ErrCapacity)
	}
	return nil
}

func (s *Service) hasOrphanForKey(key Key) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	for _, o := range s.orphans {
		if o.stage == nil && o.key == key {
			return true
		}
	}
	return false
}

func (s *Service) releaseOrphanForKey(key Key) {
	s.stateMu.Lock()
	var kept []orphanEntry
	var released []*Reservation
	for _, o := range s.orphans {
		if o.stage == nil && o.key == key {
			released = append(released, o.res)
			continue
		}
		kept = append(kept, o)
	}
	s.orphans = kept
	s.stateMu.Unlock()
	for _, r := range released {
		r.Release()
	}
}

func (s *Service) addOrphan(entry orphanEntry) {
	s.stateMu.Lock()
	s.orphans = append(s.orphans, entry)
	s.stateMu.Unlock()
}

func (s *Service) reclaimOrphans() {
	s.stateMu.Lock()
	if len(s.orphans) == 0 {
		s.stateMu.Unlock()
		return
	}
	pending := s.orphans
	s.orphans = nil
	s.stateMu.Unlock()

	var remaining []orphanEntry
	processed := 0
	defer func() {
		if processed < len(pending) {
			remaining = append(remaining, pending[processed:]...)
		}
		if len(remaining) > 0 {
			s.stateMu.Lock()
			s.orphans = append(remaining, s.orphans...)
			s.stateMu.Unlock()
		}
	}()
	for i, o := range pending {
		processed = i
		if o.ambiguous {
			if keep := s.reclaimAmbiguousOrphan(o); keep != nil {
				remaining = append(remaining, *keep)
			}
			processed = i + 1
			continue
		}
		var err error
		if o.stage != nil {
			err = o.stage.Abort()
		} else {
			err = s.removeAndClearSync(o.key)
		}
		if err != nil {
			remaining = append(remaining, o)
			processed = i + 1
			continue
		}
		processed = i + 1
		o.res.Release()
	}
}

func (s *Service) reclaimAmbiguousOrphan(o orphanEntry) *orphanEntry {
	if o.stage == nil {
		return &o
	}
	status, diskBytes := o.stage.resolveRenameStatus()
	switch status {
	case renameConfirmed:
		s.markParentSyncPending(o.key)
		if pin, cErr := o.res.CommitAndPin(diskBytes); cErr == nil {
			pin.Release()
			return nil
		}
		keep := orphanEntry{key: o.key, res: o.res}
		return &keep
	case renameNotPublished:
		if err := o.stage.Abort(); err != nil {
			return &o
		}
		o.res.Release()
		return nil
	case renameAbsent:
		o.res.Release()
		return nil
	default:
		return &o
	}
}

func (s *Service) abortAndAccount(stage *StagedGeneration, res *Reservation, origErr error) error {
	panicked := true
	defer func() {
		if panicked {
			// stage.Abort panicked: keep staged bytes conservatively accounted.
			s.addOrphan(orphanEntry{stage: stage, res: res})
		}
	}()
	abortErr := stage.Abort()
	panicked = false
	if abortErr == nil {
		res.Release()
		return origErr
	}
	// Keep staged bytes conservatively accounted until cleanup or restart succeeds.
	s.addOrphan(orphanEntry{stage: stage, res: res})
	return errors.Join(origErr, abortErr)
}

func (s *Service) resolveAndAccountRename(key Key, stage *StagedGeneration, res *Reservation, origErr error) error {
	handled := false
	defer func() {
		if !handled {
			// A panic during rename outcome resolution or accounting must keep
			// a retryable conservative orphan owner (and pending sync hint if
			// rename was attempted).
			if stage.wasRenameAttempted() {
				s.markParentSyncPending(key)
			}
			s.addOrphan(orphanEntry{stage: stage, key: key, res: res, ambiguous: true})
		}
	}()
	status, diskBytes := stage.resolveRenameStatus()
	switch status {
	case renameConfirmed:
		s.markParentSyncPending(key)
		pin, cErr := res.CommitAndPin(diskBytes)
		if cErr != nil {
			handled = true
			s.addOrphan(orphanEntry{key: key, res: res})
			if origErr != nil {
				return errors.Join(origErr, cErr)
			}
			return cErr
		}
		handled = true
		pin.Release()
		return origErr
	case renameAbsent:
		handled = true
		res.Release()
		return origErr
	case renameAmbiguous:
		// Keep bytes conservatively reserved without committing or deleting an unverified target.
		handled = true
		s.addOrphan(orphanEntry{stage: stage, key: key, res: res, ambiguous: true})
		return origErr
	default:
		handled = true
		return s.abortAndAccount(stage, res, origErr)
	}
}

func (s *Service) finalizeUnfinishedStage(key Key, stage *StagedGeneration, res *Reservation) {
	_ = s.resolveAndAccountRename(key, stage, res, nil)
}

func (s *Service) handleCommitFailure(key Key, stage *StagedGeneration, res *Reservation, err error) error {
	return s.resolveAndAccountRename(key, stage, res, err)
}

// Reconcile cleans owned incomplete stages on startup, validates existing
// generations, and seeds LRU accounting retaining the most-recently-used entries.
// If store reconciliation fails (incomplete stage cleanup, invalid generation
// cleanup, unsafe entry, or interrupted scan), inventoryIncomplete remains true
// so cold extraction cannot run against unknown occupied bytes. Valid overflow
// generations whose removal fails remain conservatively accounted as reserved
// orphan bytes without blocking admission for the rest of the accounted cache.
// Retrying Reconcile is safe and avoids duplicate accounting.
func (s *Service) Reconcile(ctx context.Context) (ReconcileResult, error) {
	res, storeErr := s.store.Reconcile(ctx)
	if storeErr != nil {
		s.setInventoryIncomplete(true)
		return res, storeErr
	}
	sizeByKey := make(map[Key]int64, len(res.Valid))
	for _, g := range res.Valid {
		sizeByKey[g.Key] = g.DiskBytes
	}
	overflow := s.budget.SeedCommitted(res.Valid)
	var removeErrs []error
	for _, key := range overflow {
		if rerr := s.removeAndClearSync(key); rerr != nil {
			if !s.hasOrphanForKey(key) {
				if sz := sizeByKey[key]; sz > 0 {
					orphanRes := s.budget.recordOrphan(key, sz)
					s.addOrphan(orphanEntry{key: key, res: orphanRes})
				}
			}
			removeErrs = append(removeErrs, rerr)
			continue
		}
		s.releaseOrphanForKey(key)
	}
	s.setInventoryIncomplete(false)
	return res, errors.Join(removeErrs...)
}

// Start launches the bounded worker pool bound to ctx. Call Reconcile before
// Start (or when initializing a fresh daemon) to recover prior disk state.
func (s *Service) Start(ctx context.Context) error {
	return s.pool.Start(ctx)
}

// Stop cancels pending and active extraction jobs, wakes waiters, and waits for
// worker cleanup. It does not close the store until Close is called.
func (s *Service) Stop() {
	s.pool.Stop()
}

// Close stops the pool and closes the underlying store handle.
func (s *Service) Close() error {
	s.pool.Stop()
	return s.store.Close()
}

// Acquire validates warm hits or joins/enqueues a bounded shared cold job for
// req.Revision, returning a pinned Lease safe for concurrent indexed reads.
// Callers must Close the returned Lease exactly once.
func (s *Service) Acquire(ctx context.Context, req AcquireRequest) (*Lease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rev, err := req.Revision.Normalize()
	if err != nil {
		return nil, err
	}
	key, err := rev.Key()
	if err != nil {
		return nil, err
	}
	if err := s.pool.checkOpen(); err != nil {
		return nil, err
	}
	if err := s.checkAdmission(rev.Size); err != nil {
		return nil, err
	}

	if lease, ok, err := s.tryWarmHit(ctx, key, rev, req.ValidateSource); err != nil {
		return nil, err
	} else if ok {
		return lease, nil
	}
	if err := s.checkColdAdmission(); err != nil {
		return nil, err
	}

	if req.OpenSource == nil {
		return nil, fmt.Errorf("%w: missing source opener for cache miss", ErrInvalidConfig)
	}
	visit := req.Visit
	if visit == nil {
		var ok bool
		visit, ok = s.visitors[strings.ToLower(rev.Format)]
		if !ok {
			return nil, fmt.Errorf("%w: no sequential visitor for format %q", container.ErrUnsupported, rev.Format)
		}
	}

	openFn := req.OpenSource
	validateFn := req.ValidateSource
	info, pin, err := s.pool.Acquire(ctx, key, req.WaitTimeout, func(jobCtx context.Context) (PoolResult, error) {
		return s.runColdJob(jobCtx, key, rev, openFn, validateFn, visit)
	})
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			pin.Release()
		}
	}()
	if err := validateCaller(ctx, rev, req.ValidateSource); err != nil {
		return nil, err
	}
	if err := s.pool.checkOpen(); err != nil {
		return nil, err
	}
	s.store.TouchAccess(key, s.now())
	transferred = true
	return newLease(s.store, info, pin), nil
}

func validateCaller(ctx context.Context, rev Revision, validateFn SourceValidator) error {
	if validateFn == nil {
		return nil
	}
	if err := validateFn(ctx, rev, nil, rev.Size); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if errors.Is(err, ErrStaleSource) {
			return err
		}
		return fmt.Errorf("%w: %v", ErrStaleSource, err)
	}
	return nil
}

func (s *Service) checkAdmission(sourceSize int64) error {
	maxBytes := s.budget.MaxBytes()
	if maxBytes == 0 {
		return &LimitError{Reason: "cache_disabled", Limit: 0, Required: sourceSize}
	}
	return nil
}

func (s *Service) tryWarmHit(
	ctx context.Context,
	key Key,
	rev Revision,
	validateFn SourceValidator,
) (*Lease, bool, error) {
	pin, ok := s.budget.TryPin(key)
	if !ok {
		return nil, false, nil
	}
	transferred := false
	defer func() {
		if !transferred {
			pin.Release()
		}
	}()
	if err := validateCaller(ctx, rev, validateFn); err != nil {
		return nil, false, err
	}
	if err := s.flushParentSync(key); err != nil {
		if errors.Is(err, ErrCacheMiss) {
			return nil, false, nil
		}
		return nil, false, err
	}
	info, err := s.store.Open(ctx, key)
	if err != nil {
		if errors.Is(err, ErrCacheMiss) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if info.Revision != rev {
		return nil, false, fmt.Errorf("%w: cached revision mismatch", ErrStaleSource)
	}
	if err := s.pool.checkOpen(); err != nil {
		return nil, false, err
	}
	s.store.TouchAccess(key, s.now())
	transferred = true
	return newLease(s.store, info, pin), true, nil
}

func (s *Service) runColdJob(
	jobCtx context.Context,
	key Key,
	rev Revision,
	openFn SourceOpener,
	validateFn SourceValidator,
	visit container.SequentialVisitor,
) (PoolResult, error) {
	if err := jobCtx.Err(); err != nil {
		return PoolResult{}, err
	}
	if res, handled, err := s.checkOrRepairExisting(jobCtx, key, rev); handled || err != nil {
		return res, err
	}
	if err := s.checkColdAdmission(); err != nil {
		return PoolResult{}, err
	}
	if s.budget.isEvicting(key) {
		return PoolResult{}, fmt.Errorf("%w: generation %s is currently being evicted", ErrCapacity, key)
	}

	maxBytes := s.budget.MaxBytes()
	if maxBytes == 0 {
		return PoolResult{}, &LimitError{Reason: "cache_disabled", Limit: 0, Required: rev.Size}
	}

	var (
		basePin        *Pin
		pinTransferred bool
	)
	defer func() {
		if !pinTransferred && basePin != nil {
			basePin.Release()
		}
	}()

	handle, size, err := openFn(jobCtx)
	if err != nil {
		return PoolResult{}, err
	}
	handleClosed := false
	defer func() {
		if !handleClosed {
			_ = handle.Close()
		}
	}()

	if size != rev.Size {
		return PoolResult{}, fmt.Errorf("%w: source size changed (%d != %d)", ErrStaleSource, size, rev.Size)
	}
	initialInfo, _ := StatFileInfo(handle)

	s.reclaimOrphans()

	res, err := s.budget.BeginReservation(key, 0)
	if err != nil {
		return PoolResult{}, err
	}
	var (
		boundStage   *StagedGeneration
		stageHandled bool
	)
	defer func() {
		if stageHandled {
			return
		}
		if boundStage == nil {
			res.Release()
			return
		}
		s.finalizeUnfinishedStage(key, boundStage, res)
	}()

	stage, err := s.store.beginStageOwned(jobCtx, rev, func(st *StagedGeneration) {
		boundStage = st
	})
	if err != nil {
		stageHandled = true
		if boundStage != nil {
			return PoolResult{}, s.abortAndAccount(boundStage, res, err)
		}
		res.Release()
		return PoolResult{}, err
	}

	visitErr := visit(jobCtx, handle, size, maxBytes, func(entry container.Entry, r io.Reader) error {
		_, werr := stage.WriteMember(jobCtx, entry, r, res.Reserve)
		return werr
	})
	if visitErr != nil {
		if errors.Is(visitErr, container.ErrExtractionLimit) && !errors.Is(visitErr, ErrExtractionLimit) {
			visitErr = &LimitError{Reason: "archive_exceeds_budget", Limit: maxBytes, Err: visitErr}
		}
		stageHandled = true
		return PoolResult{}, s.abortAndAccount(stage, res, visitErr)
	}

	if err := s.validateBeforePublish(jobCtx, rev, handle, size, initialInfo, validateFn); err != nil {
		stageHandled = true
		return PoolResult{}, s.abortAndAccount(stage, res, err)
	}

	genInfo, err := stage.Commit(jobCtx, res.Reserve)
	if err != nil {
		stageHandled = true
		return PoolResult{}, s.handleCommitFailure(key, stage, res, err)
	}
	stageHandled = true
	basePin, err = res.CommitAndPin(genInfo.DiskBytes)
	if err != nil {
		s.markParentSyncPending(key)
		s.addOrphan(orphanEntry{key: key, res: res})
		return PoolResult{}, err
	}
	s.clearParentSyncPending(key)
	handleClosed = true
	_ = handle.Close()
	pinTransferred = true
	return PoolResult{Info: genInfo, Pin: basePin}, nil
}

func (s *Service) checkOrRepairExisting(jobCtx context.Context, key Key, rev Revision) (PoolResult, bool, error) {
	pin, ok := s.budget.TryPin(key)
	if !ok {
		return PoolResult{}, false, nil
	}
	transferred := false
	defer func() {
		if !transferred {
			pin.Release()
		}
	}()
	if err := s.flushParentSync(key); err != nil {
		if errors.Is(err, ErrCacheMiss) {
			transferred = true
			pin.Release()
			return PoolResult{}, false, s.budget.removeIfUnpinned(key)
		}
		return PoolResult{}, false, err
	}
	info, err := s.store.Open(jobCtx, key)
	if err == nil && info.Revision == rev {
		transferred = true
		return PoolResult{Info: info, Pin: pin}, true, nil
	}
	transferred = true
	pin.Release()
	if err != nil && !errors.Is(err, ErrCacheMiss) {
		return PoolResult{}, false, err
	}
	// Invalid or missing tracked generation: remove safely if unpinned before re-staging.
	if remErr := s.budget.removeIfUnpinned(key); remErr != nil {
		return PoolResult{}, false, remErr
	}
	s.clearParentSyncPending(key)
	return PoolResult{}, false, nil
}

func (s *Service) validateBeforePublish(
	ctx context.Context,
	rev Revision,
	handle SourceHandle,
	size int64,
	initialInfo os.FileInfo,
	validateFn SourceValidator,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateSourceIdentity(ctx, rev, handle, size, initialInfo); err != nil {
		return err
	}
	if validateFn != nil {
		if err := validateFn(ctx, rev, handle, size); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			if errors.Is(err, ErrStaleSource) {
				return err
			}
			return fmt.Errorf("%w: %v", ErrStaleSource, err)
		}
	}
	return nil
}

// Lease owns a single pin preventing eviction of a committed generation.
// Entries are returned cloned; open member readers hold independent child pins
// so closing the Lease does not allow eviction before open streams close.
type Lease struct {
	store   *Store
	key     Key
	rev     Revision
	entries []container.Entry
	pin     *Pin

	mu     sync.Mutex
	closed bool
}

func newLease(store *Store, info GenerationInfo, pin *Pin) *Lease {
	return &Lease{
		store:   store,
		key:     info.Key,
		rev:     info.Revision,
		entries: info.CloneEntries(),
		pin:     pin,
	}
}

// Key returns the opaque generation key.
func (l *Lease) Key() Key { return l.key }

// Revision returns the verified source revision.
func (l *Lease) Revision() Revision { return l.rev }

// Entries returns a fresh deep copy of all archive entries in ordinal order
// (including directories and empty entries).
func (l *Lease) Entries() []container.Entry {
	out := make([]container.Entry, len(l.entries))
	for i, e := range l.entries {
		out[i] = e.Clone()
	}
	return out
}

// Open returns a read-only stream for the archive member at ordinal index.
// Directories and out-of-range indices fail with ErrInvalidMemberIndex (and
// container.ErrEntryNotFound). Empty regular entries return an EOF reader.
// Open streams remain pinned until their Close is called.
func (l *Lease) Open(index int) (io.ReadCloser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrLeaseClosed
	}
	if index < 0 || index >= len(l.entries) {
		return nil, &memberIndexError{index: index, reason: "out of range"}
	}
	entry := l.entries[index]
	if entry.IsDir {
		return nil, &memberIndexError{index: index, reason: "entry is a directory"}
	}
	childPin := l.pin.Dup()
	if entry.Size == 0 {
		return &pinnedEmptyReader{pin: childPin}, nil
	}
	f, err := l.store.OpenMember(l.key, entry)
	if err != nil {
		childPin.Release()
		return nil, err
	}
	return &pinnedFileReader{f: f, pin: childPin}, nil
}

// Close releases the lease's own pin idempotently. Any already-opened member
// streams remain pinned until individually closed.
func (l *Lease) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	pin := l.pin
	l.pin = nil
	l.mu.Unlock()
	pin.Release()
	return nil
}

type memberIndexError struct {
	index  int
	reason string
}

func (e *memberIndexError) Error() string {
	return fmt.Sprintf("%s: index %d (%s)", ErrInvalidMemberIndex, e.index, e.reason)
}

func (e *memberIndexError) Unwrap() []error {
	return []error{ErrInvalidMemberIndex, container.ErrEntryNotFound}
}

type pinnedEmptyReader struct {
	pin  *Pin
	once sync.Once
}

func (r *pinnedEmptyReader) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (r *pinnedEmptyReader) Close() error {
	r.once.Do(func() {
		r.pin.Release()
	})
	return nil
}

type pinnedFileReader struct {
	f    io.ReadCloser
	pin  *Pin
	once sync.Once
	err  error
}

func (r *pinnedFileReader) Read(p []byte) (int, error) {
	return r.f.Read(p)
}

func (r *pinnedFileReader) Close() error {
	r.once.Do(func() {
		r.err = r.f.Close()
		r.pin.Release()
	})
	return r.err
}
