package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// Source is a job-owned readable random-access PDF source. Close must be
// idempotent and safe to call after the job finishes or is canceled.
type Source interface {
	io.ReaderAt
	Size() int64
	io.Closer
}

// SourceOpener opens an independent, revision-verified Source owned by one
// shared PDF pool job. It is invoked on the worker goroutine under the job's
// bounded context so waiter timeouts never invalidate an active job's source.
type SourceOpener func(ctx context.Context) (Source, error)

// BytesSource wraps an immutable byte slice copy as a job-owned Source.
type BytesSource struct {
	reader *bytes.Reader
	size   int64
}

// NewBytesSource returns a Source over a private copy of data.
func NewBytesSource(data []byte) *BytesSource {
	cp := make([]byte, len(data))
	copy(cp, data)
	return &BytesSource{
		reader: bytes.NewReader(cp),
		size:   int64(len(cp)),
	}
}

// ReadAt implements io.ReaderAt.
func (s *BytesSource) ReadAt(p []byte, off int64) (int, error) {
	return s.reader.ReadAt(p, off)
}

// Size returns the byte length of the source.
func (s *BytesSource) Size() int64 { return s.size }

// Close implements io.Closer.
func (s *BytesSource) Close() error { return nil }

// ServiceOptions configures a Service joining Runtime and Pool.
type ServiceOptions struct {
	Runtime RuntimeOptions
	Pool    PoolOptions
}

// Service owns one shared Wazero compilation-cache Runtime and one bounded
// coalescing Pool for PDF inspection and page rendering.
type Service struct {
	runtime *Runtime
	pool    *Pool

	mu       sync.Mutex
	started  bool
	stopping bool
	stopped  bool
	stopDone chan struct{}
	stopErr  error
}

// NewService constructs a Service with validated runtime and pool limits.
// Call Start before submitting work, and Stop to cancel active jobs, drain
// workers, and close the shared compilation cache.
func NewService(opts ServiceOptions) (*Service, error) {
	rt, err := NewRuntime(opts.Runtime)
	if err != nil {
		return nil, err
	}
	pool, err := NewPool(opts.Pool)
	if err != nil {
		_ = rt.Close(context.Background())
		return nil, err
	}
	return &Service{
		runtime: rt,
		pool:    pool,
	}, nil
}

// Start launches the bounded PDF worker pool bound to ctx.
func (s *Service) Start(ctx context.Context) error {
	if s == nil {
		return ErrNotRunning
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.stopped {
		return ErrRuntimeClosed
	}
	if s.started {
		return ErrAlreadyRunning
	}
	if err := s.pool.Start(ctx); err != nil {
		return err
	}
	s.started = true
	return nil
}

// Stop cancels queued and active jobs, waits for all workers and guest cleanup
// to finish, and then closes the shared Wazero compilation cache. Concurrent
// callers wait for the same drain and receive the same close error.
func (s *Service) Stop() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.stopped {
		err := s.stopErr
		s.mu.Unlock()
		return err
	}
	if s.stopping {
		done := s.stopDone
		s.mu.Unlock()
		<-done
		s.mu.Lock()
		err := s.stopErr
		s.mu.Unlock()
		return err
	}
	s.stopping = true
	done := make(chan struct{})
	s.stopDone = done
	s.mu.Unlock()

	s.pool.Stop()
	err := s.runtime.Close(context.Background())

	s.mu.Lock()
	s.stopErr = err
	s.stopped = true
	s.stopping = false
	close(done)
	s.mu.Unlock()
	return err
}

// Stats returns a point-in-time snapshot of pool admission and output budget stats.
func (s *Service) Stats() PoolStats {
	if s == nil {
		return PoolStats{}
	}
	return s.pool.Stats()
}

// Runtime returns the underlying Runtime owned by s.
func (s *Service) Runtime() *Runtime {
	if s == nil {
		return nil
	}
	return s.runtime
}

// Pool returns the underlying Pool owned by s.
func (s *Service) Pool() *Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

func (s *Service) executeOwnedSource(
	ctx context.Context,
	key WorkKey,
	openSource SourceOpener,
	work func(jobCtx context.Context, src Source) (PoolResult, error),
) (PoolResult, error) {
	if s == nil {
		return PoolResult{}, ErrNotRunning
	}
	if openSource == nil {
		return PoolResult{}, ErrSourceRequired
	}
	return s.pool.Execute(ctx, key, s.pool.WaitTimeout(), false, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
		src, err := openSource(jobCtx)
		if err != nil {
			return PoolResult{}, err
		}
		if src == nil {
			return PoolResult{}, ErrSourceRequired
		}
		closed := false
		defer func() {
			if !closed {
				_ = src.Close()
			}
		}()
		res, workErr := work(jobCtx, src)
		closed = true
		closeErr := src.Close()
		if err := combineJobErr(workErr, closeErr); err != nil {
			return PoolResult{}, err
		}
		if err := jobCtx.Err(); err != nil {
			return PoolResult{}, err
		}
		return res, nil
	})
}

// CountPages counts PDF pages through the bounded shared worker pool without
// loading per-page metadata, coalescing concurrent callers sharing the same
// non-empty revision. It retains the interactive overall caller wait timeout.
// openSource must return a Source owned exclusively by the job; it is closed
// by the worker after counting and guest cleanup complete.
func (s *Service) CountPages(ctx context.Context, revision string, openSource SourceOpener) (int, error) {
	key := WorkKey{
		Kind:      WorkKindCount,
		Revision:  revision,
		PageIndex: -1,
	}
	res, err := s.executeOwnedSource(ctx, key, openSource, func(jobCtx context.Context, src Source) (PoolResult, error) {
		pageCount, err := s.runtime.CountPages(jobCtx, src, src.Size())
		if err != nil {
			return PoolResult{}, err
		}
		return PoolResult{PageCount: pageCount}, nil
	})
	if err != nil {
		return 0, err
	}
	return res.PageCount, nil
}

// CountPagesBorrowed runs bounded synchronous count-only inspection over a
// caller-borrowed io.ReaderAt through the shared worker pool for scanner use.
// The configured wait timeout bounds queue admission (time until job start)
// separately from the started job's hard execution deadline. It never
// coalesces across callers, never retains ra after returning, and blocks until
// any started guest/host work finishes cleanup even when ctx is canceled.
// A started execution deadline expiry while ctx and the service remain live
// returns *DocumentTimeoutError.
func (s *Service) CountPagesBorrowed(ctx context.Context, ra io.ReaderAt, size int64) (int, error) {
	if s == nil {
		return 0, ErrNotRunning
	}
	if err := validateSource(ra, size); err != nil {
		return 0, err
	}
	key := WorkKey{
		Kind:      WorkKindCount,
		PageIndex: -1,
	}
	res, err := s.pool.ExecuteAdmission(ctx, key, s.waitTimeoutFor(ctx), true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
		pageCount, err := s.runtime.CountPages(jobCtx, ra, size)
		if err != nil {
			return PoolResult{}, err
		}
		return PoolResult{PageCount: pageCount}, nil
	})
	if err != nil {
		return 0, err
	}
	return res.PageCount, nil
}

// Inspect inspects a PDF through the bounded shared worker pool, coalescing
// concurrent callers that share the same non-empty revision. openSource must
// return a Source owned exclusively by the job; it is closed by the worker
// after inspection and guest cleanup complete.
func (s *Service) Inspect(ctx context.Context, revision string, openSource SourceOpener) (DocumentInfo, error) {
	key := WorkKey{
		Kind:      WorkKindInspect,
		Revision:  revision,
		PageIndex: -1,
	}
	res, err := s.executeOwnedSource(ctx, key, openSource, func(jobCtx context.Context, src Source) (PoolResult, error) {
		info, err := s.runtime.Inspect(jobCtx, src, src.Size())
		if err != nil {
			return PoolResult{}, err
		}
		return PoolResult{Info: info}, nil
	})
	if err != nil {
		return DocumentInfo{}, err
	}
	return res.Info, nil
}

// InspectBorrowed runs bounded synchronous inspection over a caller-borrowed
// io.ReaderAt through the shared worker pool. It never coalesces across
// callers, never retains ra after returning, and blocks until any started
// guest/host work finishes cleanup even when ctx is canceled or times out.
func (s *Service) InspectBorrowed(ctx context.Context, ra io.ReaderAt, size int64) (DocumentInfo, error) {
	if s == nil {
		return DocumentInfo{}, ErrNotRunning
	}
	if err := validateSource(ra, size); err != nil {
		return DocumentInfo{}, err
	}
	key := WorkKey{
		Kind:      WorkKindInspect,
		PageIndex: -1,
	}
	res, err := s.pool.Execute(ctx, key, s.waitTimeoutFor(ctx), true, func(jobCtx context.Context, _ *ResultBudget) (PoolResult, error) {
		info, err := s.runtime.Inspect(jobCtx, ra, size)
		if err != nil {
			return PoolResult{}, err
		}
		return PoolResult{Info: info}, nil
	})
	if err != nil {
		return DocumentInfo{}, err
	}
	return res.Info, nil
}

// RenderPage renders one page of a PDF identified by revision through the
// bounded shared worker pool. Concurrent callers requesting the same non-empty
// revision, page index, dimensions, format, and quality share one render job
// and receive independent ResultLease handles over the immutable encoded bytes.
// Callers must always call lease.Release() on success.
func (s *Service) RenderPage(ctx context.Context, revision string, req RenderRequest, openSource SourceOpener) (*ResultLease, error) {
	if s == nil {
		return nil, ErrNotRunning
	}
	if openSource == nil {
		return nil, ErrSourceRequired
	}
	normReq, err := s.runtime.normalizeRenderRequest(req)
	if err != nil {
		return nil, err
	}
	key := WorkKey{
		Kind:      WorkKindRender,
		Revision:  revision,
		PageIndex: normReq.PageIndex,
		MaxWidth:  normReq.MaxWidth,
		MaxHeight: normReq.MaxHeight,
		Format:    normReq.Format,
		Quality:   normReq.Quality,
	}
	res, err := s.pool.Execute(ctx, key, s.pool.WaitTimeout(), false, func(jobCtx context.Context, budget *ResultBudget) (PoolResult, error) {
		if budget.Remaining() <= 0 {
			return PoolResult{}, fmt.Errorf("%w: 0/%d bytes available", ErrResultBudgetExceeded, budget.Limit())
		}
		src, err := openSource(jobCtx)
		if err != nil {
			return PoolResult{}, err
		}
		if src == nil {
			return PoolResult{}, ErrSourceRequired
		}
		closed := false
		defer func() {
			if !closed {
				_ = src.Close()
			}
		}()
		var buf *budgetedBuffer
		defer func() {
			buf.release()
		}()
		var (
			out       RenderedOutput
			renderErr error
		)
		out, buf, renderErr = s.runtime.renderWithBudget(jobCtx, src, src.Size(), normReq, budget)
		closed = true
		closeErr := src.Close()
		if err := combineJobErr(renderErr, closeErr); err != nil {
			buf.release()
			return PoolResult{}, err
		}
		if err := jobCtx.Err(); err != nil {
			buf.release()
			return PoolResult{}, err
		}
		if buf == nil {
			return PoolResult{}, fmt.Errorf("%w: missing budgeted output buffer", ErrResultBudgetExceeded)
		}
		return PoolResult{Lease: newResultLeaseFromBuffer(buf, out)}, nil
	})
	if err != nil {
		return nil, err
	}
	return res.Lease, nil
}

func (s *Service) waitTimeoutFor(ctx context.Context) time.Duration {
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			rem := time.Until(deadline)
			if rem > 0 && rem < s.pool.WaitTimeout() {
				return rem
			}
		}
	}
	return s.pool.WaitTimeout()
}

func combineJobErr(workErr, closeErr error) error {
	if workErr != nil {
		if closeErr != nil && !errors.Is(workErr, closeErr) {
			return fmt.Errorf("%w (source close: %v)", workErr, closeErr)
		}
		return workErr
	}
	return closeErr
}
