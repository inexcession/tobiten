// Package transfer provides a shared adapter-level HTTP transfer boundary that
// enforces rolling idle write deadlines, absolute response-retention budgets for
// acquired media streams, final buffered flushes, and clean connection teardown
// without exposing storage internals (ADR-0009, M2-T21.2).
package transfer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultIdleWriteTimeout bounds each individual network write and final flush
	// for both media streams and raw original downloads.
	DefaultIdleWriteTimeout = 30 * time.Second

	// DefaultMediaMaxDuration bounds total response retention for acquired page,
	// cover, thumbnail, and EPUB resource streams from ready body through final flush.
	DefaultMediaMaxDuration = 120 * time.Second

	copyChunkSize = 32 * 1024
)

var (
	// ErrRetentionExceeded is returned when an acquired media transfer reaches its
	// absolute response-retention deadline.
	ErrRetentionExceeded = errors.New("media transfer retention deadline exceeded")

	// ErrShortWrite is returned when the underlying ResponseWriter writes fewer
	// bytes than requested without returning an error.
	ErrShortWrite = errors.New("media transfer short write")

	// ErrUnexpectedEOF is returned when the source ends before delivering the
	// response's declared Content-Length.
	ErrUnexpectedEOF = errors.New("media transfer unexpected eof")
)

// Reason classifies how a bounded HTTP transfer completed.
type Reason uint8

const (
	// ReasonNone indicates the transfer completed cleanly and was flushed.
	ReasonNone Reason = iota
	// ReasonCanceled indicates the request context was canceled.
	ReasonCanceled
	// ReasonRetentionExceeded indicates the absolute media retention budget elapsed.
	ReasonRetentionExceeded
	// ReasonWriteError indicates a write or write-deadline error from the response writer.
	ReasonWriteError
	// ReasonShortWrite indicates a short write without an error.
	ReasonShortWrite
	// ReasonFlushError indicates a non-ErrNotSupported error during the final flush.
	ReasonFlushError
	// ReasonReadError indicates a non-EOF source read error.
	ReasonReadError
	// ReasonUnexpectedEOF indicates EOF before the declared Content-Length was written.
	ReasonUnexpectedEOF
)

// Result summarizes the final state of a transfer session.
type Result struct {
	StatusCode    int
	ContentLength int64
	BytesWritten  int64
	Reason        Reason
	Err           error
}

// OK reports whether the transfer completed and flushed cleanly.
func (r Result) OK() bool {
	return r.Reason == ReasonNone
}

// IsTimeout reports whether err represents a deadline or network timeout.
func IsTimeout(err error) bool {
	if errors.Is(err, ErrRetentionExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Policy configures rolling idle write deadlines and absolute media retention
// budgets for HTTP transfer sessions derived from a request context.
type Policy struct {
	// IdleWriteTimeout bounds each individual write and final flush.
	// Zero or negative values default to DefaultIdleWriteTimeout (30s).
	IdleWriteTimeout time.Duration
	// MediaMaxDuration bounds total response retention for acquired media streams
	// (pages, covers, thumbnails, EPUB resources).
	// Zero or negative values default to DefaultMediaMaxDuration (120s).
	MediaMaxDuration time.Duration
}

func (p Policy) normalized() Policy {
	if p.IdleWriteTimeout <= 0 {
		p.IdleWriteTimeout = DefaultIdleWriteTimeout
	}
	if p.MediaMaxDuration <= 0 {
		p.MediaMaxDuration = DefaultMediaMaxDuration
	}
	return p
}

type policyContextKey struct{}

// WithPolicy attaches a transfer Policy to ctx for bounded tests and composition roots.
func WithPolicy(ctx context.Context, p Policy) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, policyContextKey{}, p.normalized())
}

// PolicyFromContext returns the transfer Policy attached to ctx, or the default policy.
func PolicyFromContext(ctx context.Context) Policy {
	if ctx != nil {
		if p, ok := ctx.Value(policyContextKey{}).(Policy); ok {
			return p.normalized()
		}
	}
	return Policy{}.normalized()
}

// Options configures a single transfer session.
type Options struct {
	// IdleTimeout bounds each individual write and final flush.
	// Zero or negative values default to DefaultIdleWriteTimeout (30s).
	IdleTimeout time.Duration
	// MaxDuration bounds total response retention from Start through final flush.
	// Zero or negative values disable the absolute cap (rolling idle deadline only).
	MaxDuration time.Duration
	// Now optionally supplies the clock used for monotonic deadline checks.
	// Defaults to time.Now.
	Now func() time.Time
}

// MediaOptions returns transfer options for acquired page, cover, thumbnail, and
// EPUB resource streams using both the rolling idle write deadline and the
// absolute media response-retention budget.
func MediaOptions(ctx context.Context) Options {
	p := PolicyFromContext(ctx)
	return Options{
		IdleTimeout: p.IdleWriteTimeout,
		MaxDuration: p.MediaMaxDuration,
	}
}

// OriginalOptions returns transfer options for raw original file downloads using
// only the rolling idle write deadline with no fixed total duration cap.
func OriginalOptions(ctx context.Context) Options {
	p := PolicyFromContext(ctx)
	return Options{
		IdleTimeout: p.IdleWriteTimeout,
		MaxDuration: 0,
	}
}

// Session wraps an http.ResponseWriter to enforce rolling idle and optional
// absolute write deadlines across WriteHeader, Write, http.ServeContent (including
// multipart/byteranges), and final buffered Flush. It deliberately does not embed
// http.ResponseWriter or implement io.ReaderFrom so io.Copy cannot bypass Write
// deadline enforcement.
type Session struct {
	w           http.ResponseWriter
	rc          *http.ResponseController
	ctx         context.Context
	idleTimeout time.Duration
	hasMaxDur   bool
	absDeadline time.Time
	now         func() time.Time

	mu            sync.Mutex
	statusCode    int
	contentLength int64
	bytesWritten  int64
	wroteHeader   bool
	reason        Reason
	err           error
}

// Start begins a transfer session for r using opts. Call Start immediately once
// the response body or rendition is ready, before writing headers.
func Start(w http.ResponseWriter, r *http.Request, opts Options) *Session {
	ctx := context.Background()
	if r != nil && r.Context() != nil {
		ctx = r.Context()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	idle := opts.IdleTimeout
	if idle <= 0 {
		idle = DefaultIdleWriteTimeout
	}
	var absDeadline time.Time
	hasMaxDur := opts.MaxDuration > 0
	if hasMaxDur {
		absDeadline = nowFn().Add(opts.MaxDuration)
	}
	return &Session{
		w:             w,
		rc:            http.NewResponseController(w),
		ctx:           ctx,
		idleTimeout:   idle,
		hasMaxDur:     hasMaxDur,
		absDeadline:   absDeadline,
		now:           nowFn,
		contentLength: -1,
	}
}

// Header returns the underlying ResponseWriter header map.
func (s *Session) Header() http.Header {
	return s.w.Header()
}

// Unwrap exposes the underlying ResponseWriter so http.ResponseController can
// reach the real connection deadline and flush controls through middleware chains.
func (s *Session) Unwrap() http.ResponseWriter {
	return s.w
}

// WriteHeader records the response status and declared Content-Length (ignoring
// 1xx informational statuses other than 101 Switching Protocols) and applies the
// active write deadline before delegating to the underlying writer. If the
// session is already stopped, canceled, expired, or deadline installation fails,
// WriteHeader returns without calling the underlying writer.
func (s *Session) WriteHeader(code int) {
	s.mu.Lock()
	if s.wroteHeader {
		s.mu.Unlock()
		return
	}
	if s.reason != ReasonNone {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	d, err := s.nextDeadline(s.now())
	if err != nil {
		s.recordDeadlineOrCancel(err)
		return
	}
	if err := s.applyWriteDeadline(d); err != nil {
		s.recordErr(ReasonWriteError, err)
		return
	}

	isInfo := code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols
	if !isInfo {
		s.mu.Lock()
		if s.wroteHeader {
			s.mu.Unlock()
			return
		}
		if s.reason != ReasonNone {
			s.mu.Unlock()
			return
		}
		s.statusCode = code
		s.wroteHeader = true
		if rawCL := strings.TrimSpace(s.w.Header().Get("Content-Length")); rawCL != "" {
			if cl, err := strconv.ParseInt(rawCL, 10, 64); err == nil && cl >= 0 {
				s.contentLength = cl
			}
		}
		s.mu.Unlock()
	}
	s.w.WriteHeader(code)
}

// Write enforces request cancellation, absolute retention deadline, and rolling
// idle write deadline across every chunk written to the underlying writer.
// Slices larger than 32 KiB are chunked so rolling idle deadlines, cancellation,
// and absolute elapsed checks run between writes even for WriterTo sources such
// as bytes.Reader.
func (s *Session) Write(p []byte) (int, error) {
	if err := s.Check(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	wroteHeader := s.wroteHeader
	s.mu.Unlock()
	if !wroteHeader {
		s.WriteHeader(http.StatusOK)
		if err := s.Check(); err != nil {
			return 0, err
		}
	}
	if len(p) == 0 {
		return 0, s.Check()
	}

	var total int
	for len(p) > 0 {
		chunk := p
		if len(chunk) > copyChunkSize {
			chunk = p[:copyChunkSize]
		}
		if err := s.Check(); err != nil {
			return total, err
		}
		deadline, err := s.nextDeadline(s.now())
		if err != nil {
			s.recordDeadlineOrCancel(err)
			return total, err
		}
		if err := s.applyWriteDeadline(deadline); err != nil {
			s.recordErr(ReasonWriteError, err)
			return total, err
		}
		n, werr := s.w.Write(chunk)
		if n > 0 {
			s.mu.Lock()
			s.bytesWritten += int64(n)
			s.mu.Unlock()
			total += n
		}
		if werr != nil {
			s.recordErr(ReasonWriteError, werr)
			return total, werr
		}
		if n != len(chunk) {
			s.recordErr(ReasonShortWrite, ErrShortWrite)
			return total, io.ErrShortWrite
		}
		if err := s.Check(); err != nil {
			return total, err
		}
		p = p[len(chunk):]
	}
	return total, nil
}

// Flush satisfies http.Flusher using FlushError.
func (s *Session) Flush() {
	_ = s.FlushError()
}

// FlushError enforces cancellation and active deadlines before and after
// flushing buffered response output through http.ResponseController.
func (s *Session) FlushError() error {
	if err := s.Check(); err != nil {
		return err
	}
	s.mu.Lock()
	wroteHeader := s.wroteHeader
	s.mu.Unlock()
	if !wroteHeader {
		s.WriteHeader(http.StatusOK)
		if err := s.Check(); err != nil {
			return err
		}
	}
	deadline, err := s.nextDeadline(s.now())
	if err != nil {
		s.recordDeadlineOrCancel(err)
		return err
	}
	if err := s.applyWriteDeadline(deadline); err != nil {
		s.recordErr(ReasonFlushError, err)
		return err
	}
	err = s.rc.Flush()
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.recordErr(ReasonFlushError, err)
		return err
	}
	return s.Check()
}

// Check verifies that the session has not already stopped, that the request
// context has not been canceled, and that any absolute media retention deadline
// has not elapsed.
func (s *Session) Check() error {
	s.mu.Lock()
	reason := s.reason
	err := s.err
	s.mu.Unlock()
	if reason != ReasonNone {
		return err
	}
	_, err = s.nextDeadline(s.now())
	if err != nil {
		s.recordDeadlineOrCancel(err)
	}
	return err
}

// Copy streams src into s using a 32 KiB buffer, checking cancellation and the
// absolute retention deadline around every read and write, verifying declared
// Content-Length on EOF, and flushing buffered output while retaining the
// active write deadline through net/http's final response framing.
func (s *Session) Copy(src io.Reader) Result {
	buf := make([]byte, copyChunkSize)
	for {
		if err := s.Check(); err != nil {
			return s.result()
		}
		nr, rerr := src.Read(buf)
		if nr > 0 {
			if _, werr := s.Write(buf[:nr]); werr != nil {
				return s.result()
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return s.Finish(rerr)
			}
			if s.ctx.Err() != nil || errors.Is(rerr, context.Canceled) || errors.Is(rerr, context.DeadlineExceeded) {
				s.recordErr(ReasonCanceled, rerr)
				return s.result()
			}
			s.recordErr(ReasonReadError, rerr)
			return s.result()
		}
	}
}

// ServeContent serves seekable content (full, HEAD, conditional, single-range,
// and multipart/byteranges) through s while guarding every source Read/Seek
// admission (including multipart producers), tracking source read/seek errors,
// and enforcing write deadlines through final flush and net/http response framing.
func (s *Session) ServeContent(r *http.Request, name string, modtime time.Time, rs io.ReadSeeker) Result {
	if err := s.Check(); err != nil {
		return s.result()
	}
	tr := &trackingReadSeeker{rs: rs, admit: s.Check}
	http.ServeContent(s, r, name, modtime, tr)
	return s.FinishForMethod(r.Method, tr.ReadErr())
}

// Finish validates any source read error and declared Content-Length and flushes
// buffered output under the active deadline on clean completion. The active
// write deadline is intentionally retained so net/http's post-handler
// finishRequest (chunk terminator, trailers, final conn flush) remains bounded;
// net/http resets the connection deadline after finishRequest completes.
func (s *Session) Finish(readErr error) Result {
	return s.FinishForMethod(http.MethodGet, readErr)
}

// FinishForMethod matches Finish while treating HEAD and non-200/206 responses
// (such as 304, 412, 416) as header-only responses for short-read validation.
func (s *Session) FinishForMethod(method string, readErr error) Result {
	s.mu.Lock()
	reason := s.reason
	statusCode := s.statusCode
	contentLength := s.contentLength
	bytesWritten := s.bytesWritten
	wroteHeader := s.wroteHeader
	s.mu.Unlock()

	if reason != ReasonNone {
		return s.result()
	}

	isBodyResponse := method != http.MethodHead && (statusCode == http.StatusOK || statusCode == http.StatusPartialContent)
	if isBodyResponse {
		shortRead := contentLength >= 0 && bytesWritten < contentLength
		if readErr != nil && (!errors.Is(readErr, io.EOF) || shortRead) {
			switch {
			case s.ctx.Err() != nil || errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded):
				s.recordErr(ReasonCanceled, readErr)
			case errors.Is(readErr, io.EOF):
				s.recordErr(ReasonUnexpectedEOF, ErrUnexpectedEOF)
			default:
				s.recordErr(ReasonReadError, readErr)
			}
			return s.result()
		}
		if shortRead {
			s.recordErr(ReasonUnexpectedEOF, ErrUnexpectedEOF)
			return s.result()
		}
	}

	if !wroteHeader {
		return s.result()
	}

	deadline, err := s.nextDeadline(s.now())
	if err != nil {
		s.recordDeadlineOrCancel(err)
		return s.result()
	}
	if err := s.applyWriteDeadline(deadline); err != nil {
		s.recordErr(ReasonFlushError, err)
		return s.result()
	}
	if err := s.rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.recordErr(ReasonFlushError, err)
		return s.result()
	}
	if err := s.Check(); err != nil {
		return s.result()
	}

	return s.result()
}

func (s *Session) nextDeadline(now time.Time) (time.Time, error) {
	if err := s.ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if s.hasMaxDur && !now.Before(s.absDeadline) {
		return time.Time{}, ErrRetentionExceeded
	}
	d := now.Add(s.idleTimeout)
	if s.hasMaxDur && s.absDeadline.Before(d) {
		d = s.absDeadline
	}
	return d, nil
}

func (s *Session) applyWriteDeadline(d time.Time) error {
	err := s.rc.SetWriteDeadline(d)
	if err == nil || errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func (s *Session) recordDeadlineOrCancel(err error) {
	if errors.Is(err, ErrRetentionExceeded) {
		s.recordErr(ReasonRetentionExceeded, err)
		return
	}
	s.recordErr(ReasonCanceled, err)
}

func (s *Session) recordErr(reason Reason, err error) {
	s.mu.Lock()
	if s.reason == ReasonNone {
		s.reason = reason
		s.err = err
	}
	s.mu.Unlock()
}

func (s *Session) result() Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Result{
		StatusCode:    s.statusCode,
		ContentLength: s.contentLength,
		BytesWritten:  s.bytesWritten,
		Reason:        s.reason,
		Err:           s.err,
	}
}

type trackingReadSeeker struct {
	rs      io.ReadSeeker
	admit   func() error
	mu      sync.Mutex
	readErr error
}

func (t *trackingReadSeeker) recordErr(err error) {
	if err == nil {
		return
	}
	t.mu.Lock()
	if t.readErr == nil {
		t.readErr = err
	}
	t.mu.Unlock()
}

func (t *trackingReadSeeker) ReadErr() error {
	t.mu.Lock()
	err := t.readErr
	t.mu.Unlock()
	return err
}

func (t *trackingReadSeeker) Read(p []byte) (int, error) {
	if t.admit != nil {
		if err := t.admit(); err != nil {
			t.recordErr(err)
			return 0, err
		}
	}
	n, err := t.rs.Read(p)
	t.recordErr(err)
	return n, err
}

func (t *trackingReadSeeker) Seek(offset int64, whence int) (int64, error) {
	if t.admit != nil {
		if err := t.admit(); err != nil {
			t.recordErr(err)
			return 0, err
		}
	}
	n, err := t.rs.Seek(offset, whence)
	t.recordErr(err)
	return n, err
}
