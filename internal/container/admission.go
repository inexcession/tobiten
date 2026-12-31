package container

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"
)

// Sentinel errors returned by DecoderLimiter. They intentionally do not match
// archive corruption, unsupported format, encryption, extraction limit, or
// context cancellation errors.
var (
	// ErrInvalidAdmissionConfig means DecoderLimiter was constructed or invoked
	// with invalid admission settings.
	ErrInvalidAdmissionConfig = errors.New("container: invalid decoder admission configuration")
	// ErrDecoderBusy means decoder admission could not grant a permit before
	// reaching queue capacity or wait timeout.
	ErrDecoderBusy = errors.New("container: decoder admission busy")
	// ErrDecoderSaturated means all decoder permits and wait queue slots are occupied.
	ErrDecoderSaturated = fmt.Errorf("%w: saturated", ErrDecoderBusy)
	// ErrDecoderWaitTimeout means a caller waited for a decoder permit until WaitTimeout elapsed.
	ErrDecoderWaitTimeout = fmt.Errorf("%w: wait timed out", ErrDecoderBusy)
)

// DecoderLimiterConfig configures a caller-owned DecoderLimiter.
// Valid modes are immediate refusal (MaxWaiters == 0 && WaitTimeout == 0)
// and bounded FIFO waiting (MaxWaiters > 0 && WaitTimeout > 0).
type DecoderLimiterConfig struct {
	// Capacity is the maximum number of concurrent decoder reservations.
	Capacity int
	// MaxWaiters is the maximum number of callers allowed to wait for a permit.
	MaxWaiters int
	// WaitTimeout bounds how long a queued caller waits for a permit.
	WaitTimeout time.Duration
}

// DecoderLimiterStats reports a snapshot of admission and retention counters.
type DecoderLimiterStats struct {
	Capacity      int
	MaxWaiters    int
	WaitTimeout   time.Duration
	Active        int
	Waiting       int
	PeakActive    int
	PeakWaiters   int
	Retained      int
	PeakRetained  int
	TotalGrants   uint64
	TotalRefused  uint64
	TotalTimedOut uint64
	TotalCanceled uint64
}

// DirectMetadata holds cloned metadata snapshots collected during an admitted
// direct inspection after the underlying reader has been closed.
type DirectMetadata struct {
	Format       string
	Entries      []Entry
	Pages        []Entry
	ComicInfo    Entry
	HasComicInfo bool
	Diagnostics  Diagnostics
}

type decoderWaiter struct {
	ready   chan struct{}
	granted bool
	removed bool
}

// DecoderLimiter bounds concurrent direct and solid decoder reservations across
// formats and consumers using an explicit capacity and optional bounded FIFO
// wait queue. It owns no background goroutines and holds no locks around
// decoder work or callbacks.
type DecoderLimiter struct {
	capacity    int
	maxWaiters  int
	waitTimeout time.Duration

	mu            sync.Mutex
	active        int
	retained      int
	peakActive    int
	peakWaiters   int
	peakRetained  int
	waiters       []*decoderWaiter
	totalGrants   uint64
	totalRefused  uint64
	totalTimedOut uint64
	totalCanceled uint64
}

// NewDecoderLimiter validates cfg and constructs a caller-owned DecoderLimiter.
func NewDecoderLimiter(cfg DecoderLimiterConfig) (*DecoderLimiter, error) {
	if cfg.Capacity <= 0 {
		return nil, fmt.Errorf("%w: capacity must be positive, got %d", ErrInvalidAdmissionConfig, cfg.Capacity)
	}
	if cfg.MaxWaiters < 0 {
		return nil, fmt.Errorf("%w: max waiters cannot be negative, got %d", ErrInvalidAdmissionConfig, cfg.MaxWaiters)
	}
	if cfg.WaitTimeout < 0 {
		return nil, fmt.Errorf("%w: wait timeout cannot be negative, got %s", ErrInvalidAdmissionConfig, cfg.WaitTimeout)
	}
	if cfg.MaxWaiters > 0 && cfg.WaitTimeout == 0 {
		return nil, fmt.Errorf("%w: positive max waiters requires positive wait timeout", ErrInvalidAdmissionConfig)
	}
	if cfg.MaxWaiters == 0 && cfg.WaitTimeout > 0 {
		return nil, fmt.Errorf("%w: positive wait timeout requires positive max waiters", ErrInvalidAdmissionConfig)
	}
	return &DecoderLimiter{
		capacity:    cfg.Capacity,
		maxWaiters:  cfg.MaxWaiters,
		waitTimeout: cfg.WaitTimeout,
	}, nil
}

// Capacity returns the configured concurrency limit, or 0 for a nil limiter.
func (l *DecoderLimiter) Capacity() int {
	if l == nil {
		return 0
	}
	return l.capacity
}

// Stats returns a point-in-time snapshot of limiter counters, or zero values
// for a nil limiter.
func (l *DecoderLimiter) Stats() DecoderLimiterStats {
	if l == nil {
		return DecoderLimiterStats{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return DecoderLimiterStats{
		Capacity:      l.capacity,
		MaxWaiters:    l.maxWaiters,
		WaitTimeout:   l.waitTimeout,
		Active:        l.active,
		Waiting:       len(l.waiters),
		PeakActive:    l.peakActive,
		PeakWaiters:   l.peakWaiters,
		Retained:      l.retained,
		PeakRetained:  l.peakRetained,
		TotalGrants:   l.totalGrants,
		TotalRefused:  l.totalRefused,
		TotalTimedOut: l.totalTimedOut,
		TotalCanceled: l.totalCanceled,
	}
}

type decoderPermit struct {
	limiter  *DecoderLimiter
	retained bool
	once     sync.Once
}

func (p *decoderPermit) markRetained() {
	l := p.limiter
	l.mu.Lock()
	p.retained = true
	l.retained++
	if l.retained > l.peakRetained {
		l.peakRetained = l.retained
	}
	l.mu.Unlock()
}

func (p *decoderPermit) release() {
	p.once.Do(func() {
		l := p.limiter
		l.mu.Lock()
		if p.retained {
			l.retained--
		}
		l.releaseLocked()
		l.mu.Unlock()
	})
}

func (l *DecoderLimiter) acquire(ctx context.Context) (*decoderPermit, error) {
	if l == nil {
		return nil, fmt.Errorf("%w: nil limiter", ErrInvalidAdmissionConfig)
	}
	if ctx == nil {
		return nil, errors.New("container: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	if l.active < l.capacity && len(l.waiters) == 0 {
		l.active++
		if l.active > l.peakActive {
			l.peakActive = l.active
		}
		l.totalGrants++
		l.mu.Unlock()
		return &decoderPermit{limiter: l}, nil
	}
	if len(l.waiters) >= l.maxWaiters {
		l.totalRefused++
		l.mu.Unlock()
		return nil, fmt.Errorf("%w: capacity=%d max_waiters=%d", ErrDecoderSaturated, l.capacity, l.maxWaiters)
	}
	w := &decoderWaiter{ready: make(chan struct{}, 1)}
	l.waiters = append(l.waiters, w)
	if len(l.waiters) > l.peakWaiters {
		l.peakWaiters = len(l.waiters)
	}
	l.mu.Unlock()

	timer := time.NewTimer(l.waitTimeout)
	defer timer.Stop()

	select {
	case <-w.ready:
		l.mu.Lock()
		if err := ctx.Err(); err != nil {
			l.totalCanceled++
			l.releaseLocked()
			l.mu.Unlock()
			return nil, err
		}
		l.totalGrants++
		l.mu.Unlock()
		return &decoderPermit{limiter: l}, nil
	case <-ctx.Done():
		return nil, l.cancelWaiter(w, ctx.Err(), false)
	case <-timer.C:
		return nil, l.cancelWaiter(w, fmt.Errorf("%w: waited %s", ErrDecoderWaitTimeout, l.waitTimeout), true)
	}
}

func (l *DecoderLimiter) cancelWaiter(w *decoderWaiter, waitErr error, isTimeout bool) error {
	l.mu.Lock()
	if isTimeout {
		l.totalTimedOut++
	} else {
		l.totalCanceled++
	}
	if w.granted {
		l.releaseLocked()
		l.mu.Unlock()
		return waitErr
	}
	if !w.removed {
		for i, cur := range l.waiters {
			if cur == w {
				copy(l.waiters[i:], l.waiters[i+1:])
				l.waiters[len(l.waiters)-1] = nil
				l.waiters = l.waiters[:len(l.waiters)-1]
				break
			}
		}
		w.removed = true
	}
	l.mu.Unlock()
	return waitErr
}

func (l *DecoderLimiter) releaseLocked() {
	if len(l.waiters) > 0 {
		w := l.waiters[0]
		copy(l.waiters, l.waiters[1:])
		l.waiters[len(l.waiters)-1] = nil
		l.waiters = l.waiters[:len(l.waiters)-1]
		w.removed = true
		w.granted = true
		w.ready <- struct{}{}
		return
	}
	l.active--
}

// openContextReaderAt checks ctx during Format.Open/ContainerReader.Open calls
// that do not accept context.Context. After detach is called it forwards reads
// straight to ra so stream lifetimes are governed by Close rather than the open ctx.
// It deliberately does not implement io.Closer.
type openContextReaderAt struct {
	ctx        context.Context
	ra         io.ReaderAt
	detached   atomic.Bool
	ctxErrSeen atomic.Bool
}

func (r *openContextReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if !r.detached.Load() {
		if err := r.ctx.Err(); err != nil {
			r.ctxErrSeen.Store(true)
			return 0, err
		}
	}
	return r.ra.ReadAt(p, off)
}

func (r *openContextReaderAt) detach() {
	r.detached.Store(true)
}

func normalizeOpenErr(ctx context.Context, cra *openContextReaderAt, err error) error {
	if err != nil && cra.ctxErrSeen.Load() && ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
		return ctx.Err()
	}
	return err
}

func validateDirectArgs(ctx context.Context, l *DecoderLimiter, format Format, ra io.ReaderAt, size int64) error {
	if l == nil {
		return fmt.Errorf("%w: nil limiter", ErrInvalidAdmissionConfig)
	}
	if ctx == nil {
		return errors.New("container: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if format.Open == nil {
		return fmt.Errorf("%w: format %q does not support direct open", ErrUnsupported, format.Name)
	}
	if ra == nil {
		return fmt.Errorf("%w: nil source", ErrCorrupt)
	}
	if size < 0 {
		return fmt.Errorf("%w: negative size", ErrCorrupt)
	}
	return nil
}

// InspectDirect acquires one permit, opens format over ra to snapshot metadata,
// closes the reader, and releases the permit before returning.
func (l *DecoderLimiter) InspectDirect(ctx context.Context, format Format, ra io.ReaderAt, size int64) (DirectMetadata, error) {
	if err := validateDirectArgs(ctx, l, format, ra, size); err != nil {
		return DirectMetadata{}, err
	}
	permit, err := l.acquire(ctx)
	if err != nil {
		return DirectMetadata{}, err
	}
	defer permit.release()

	cra := &openContextReaderAt{ctx: ctx, ra: ra}
	r, err := format.Open(cra, size)
	if err != nil {
		openErr := normalizeOpenErr(ctx, cra, err)
		if r != nil {
			return DirectMetadata{}, errors.Join(openErr, r.Close())
		}
		return DirectMetadata{}, openErr
	}
	rClosed := false
	defer func() {
		if !rClosed {
			_ = r.Close()
		}
	}()
	comicInfo, hasComicInfo := r.ComicInfo()
	meta := DirectMetadata{
		Format:       r.Format(),
		Entries:      r.Entries(),
		Pages:        r.Pages(),
		ComicInfo:    comicInfo,
		HasComicInfo: hasComicInfo,
		Diagnostics:  r.Diagnostics(),
	}
	rClosed = true
	closeErr := r.Close()
	if err := errors.Join(ctx.Err(), closeErr); err != nil {
		return DirectMetadata{}, err
	}
	return meta, nil
}

// OpenMember acquires one permit, opens a fresh reader for format and one
// member stream at index, and retains the permit until the returned stream's
// Close finishes closing both the member stream and the underlying reader.
func (l *DecoderLimiter) OpenMember(ctx context.Context, format Format, ra io.ReaderAt, size int64, index int) (io.ReadCloser, error) {
	if err := validateDirectArgs(ctx, l, format, ra, size); err != nil {
		return nil, err
	}
	if index < 0 {
		return nil, ErrEntryNotFound
	}
	permit, err := l.acquire(ctx)
	if err != nil {
		return nil, err
	}
	owned := false
	defer func() {
		if !owned {
			permit.release()
		}
	}()

	cra := &openContextReaderAt{ctx: ctx, ra: ra}
	r, err := format.Open(cra, size)
	if err != nil {
		openErr := normalizeOpenErr(ctx, cra, err)
		if r != nil {
			return nil, errors.Join(openErr, r.Close())
		}
		return nil, openErr
	}
	rClosed := false
	defer func() {
		if !owned && !rClosed {
			_ = r.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		rClosed = true
		return nil, errors.Join(err, r.Close())
	}
	rc, err := r.Open(index)
	if err != nil {
		openErr := normalizeOpenErr(ctx, cra, err)
		var rcCloseErr error
		if rc != nil {
			rcCloseErr = rc.Close()
		}
		rClosed = true
		return nil, errors.Join(openErr, rcCloseErr, r.Close())
	}
	rcClosed := false
	defer func() {
		if !owned && !rcClosed {
			_ = rc.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		rcClosed = true
		rcCloseErr := rc.Close()
		rClosed = true
		readerCloseErr := r.Close()
		return nil, errors.Join(err, rcCloseErr, readerCloseErr)
	}
	cra.detach()
	permit.markRetained()
	owned = true
	return newAdmittedMemberStream(rc, r, permit), nil
}

type admittedMemberStream struct {
	rc       io.ReadCloser
	reader   ContainerReader
	permit   *decoderPermit
	mu       sync.Mutex
	closing  bool
	closed   bool
	reads    int
	readDone *sync.Cond
	closeErr error
}

func newAdmittedMemberStream(rc io.ReadCloser, reader ContainerReader, permit *decoderPermit) *admittedMemberStream {
	s := &admittedMemberStream{
		rc:     rc,
		reader: reader,
		permit: permit,
	}
	s.readDone = sync.NewCond(&s.mu)
	return s
}

func (s *admittedMemberStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	if s.closing || s.closed {
		s.mu.Unlock()
		return 0, fs.ErrClosed
	}
	s.reads++
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.reads--
		if s.reads == 0 && s.closing {
			s.readDone.Broadcast()
		}
		s.mu.Unlock()
	}()
	return s.rc.Read(p)
}

func (s *admittedMemberStream) Close() (closeErr error) {
	s.mu.Lock()
	if s.closed {
		err := s.closeErr
		s.mu.Unlock()
		return err
	}
	if s.closing {
		for !s.closed {
			s.readDone.Wait()
		}
		err := s.closeErr
		s.mu.Unlock()
		return err
	}
	s.closing = true
	for s.reads > 0 {
		s.readDone.Wait()
	}
	s.mu.Unlock()

	defer func() {
		s.permit.release()
		s.mu.Lock()
		s.closeErr = closeErr
		s.closed = true
		s.readDone.Broadcast()
		s.mu.Unlock()
	}()
	var rcErr, readerErr error
	defer func() {
		readerErr = s.reader.Close()
		closeErr = errors.Join(rcErr, readerErr)
	}()
	rcErr = s.rc.Close()
	return closeErr
}

// ListSolid acquires one permit and lists archive members via format.ListSolid.
func (l *DecoderLimiter) ListSolid(ctx context.Context, format Format, ra io.ReaderAt, size int64) ([]Entry, error) {
	if l == nil {
		return nil, fmt.Errorf("%w: nil limiter", ErrInvalidAdmissionConfig)
	}
	if ctx == nil {
		return nil, errors.New("container: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if format.ListSolid == nil {
		return nil, fmt.Errorf("%w: format %q does not support solid listing", ErrUnsupported, format.Name)
	}
	if ra == nil {
		return nil, fmt.Errorf("%w: nil source", ErrCorrupt)
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative size", ErrCorrupt)
	}
	permit, err := l.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer permit.release()
	return format.ListSolid(ctx, ra, size)
}

// VisitSolid acquires one permit for the entire sequential traversal and calls
// format.VisitSolid without nested admission.
func (l *DecoderLimiter) VisitSolid(ctx context.Context, format Format, ra io.ReaderAt, size, maxBytes int64, visit MemberVisitor) error {
	if l == nil {
		return fmt.Errorf("%w: nil limiter", ErrInvalidAdmissionConfig)
	}
	if err := CheckVisitArgs(ctx, ra, size, maxBytes, visit); err != nil {
		return err
	}
	if format.VisitSolid == nil {
		return fmt.Errorf("%w: format %q does not support solid traversal", ErrUnsupported, format.Name)
	}
	permit, err := l.acquire(ctx)
	if err != nil {
		return err
	}
	defer permit.release()
	return format.VisitSolid(ctx, ra, size, maxBytes, visit)
}

// SequentialVisitor adapts format.VisitSolid through l for injection into
// callers such as extractcache.Options.Visitors or AcquireRequest.Visit.
func (l *DecoderLimiter) SequentialVisitor(format Format) SequentialVisitor {
	return func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit MemberVisitor) error {
		return l.VisitSolid(ctx, format, ra, size, maxBytes, visit)
	}
}
