package container

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// MemberVisitor receives each archive member in physical order during solid
// traversal. The reader is valid only for the duration of the callback; callers
// must not retain it after returning.
type MemberVisitor func(Entry, io.Reader) error

// SequentialVisitor traverses an archive from ra (bounded by size) in physical
// order while enforcing maxBytes across all uncompressed member payloads.
type SequentialVisitor func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit MemberVisitor) error

// DrainBufferSize is the chunk size used when discarding unread member bytes
// during sequential solid traversal.
const DrainBufferSize = 32 * 1024

// CheckVisitArgs validates arguments shared by SequentialVisitor backends.
func CheckVisitArgs(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit MemberVisitor) error {
	if ctx == nil {
		return errors.New("container: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ra == nil {
		return fmt.Errorf("%w: nil source", ErrCorrupt)
	}
	if size < 0 {
		return fmt.Errorf("%w: negative archive size", ErrCorrupt)
	}
	if maxBytes < 0 {
		return fmt.Errorf("%w: negative extraction limit", ErrExtractionLimit)
	}
	if visit == nil {
		return errors.New("container: nil member visitor")
	}
	return nil
}

// AddSolidBudget validates a member's declared uncompressed size and returns
// the updated cumulative total if it fits within maxBytes without overflow.
func AddSolidBudget(total, memberSize, maxBytes int64) (int64, error) {
	if memberSize < 0 {
		return 0, fmt.Errorf("%w: negative member size", ErrCorrupt)
	}
	if total < 0 || total > maxBytes {
		return 0, fmt.Errorf("%w: cumulative size exceeds %d-byte limit", ErrExtractionLimit, maxBytes)
	}
	if memberSize > maxBytes-total {
		return 0, fmt.Errorf("%w: member size %d exceeds remaining %d-byte limit", ErrExtractionLimit, memberSize, maxBytes-total)
	}
	return total + memberSize, nil
}

// ContextReaderAt wraps ra with context checks and bounds all reads to [0, size).
// Non-EOF errors from ra or ctx are passed through wrapErr when wrapErr is non-nil.
func ContextReaderAt(ctx context.Context, ra io.ReaderAt, size int64, wrapErr func(error) error) io.ReaderAt {
	return &contextReaderAt{
		ctx:     ctx,
		sr:      io.NewSectionReader(ra, 0, size),
		wrapErr: wrapErr,
	}
}

type contextReaderAt struct {
	ctx     context.Context
	sr      *io.SectionReader
	wrapErr func(error) error
}

func (r *contextReaderAt) wrap(err error) error {
	if r.wrapErr != nil {
		return r.wrapErr(err)
	}
	return err
}

func (r *contextReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, r.wrap(err)
	}
	n, err := r.sr.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return n, r.wrap(err)
	}
	return n, err
}

// VisitMember delivers one archive member to visit synchronously. For positive
// payloads it bounds reads to entry.Size, checks ctx on every read, preserves
// callback and cancellation error identities, and drains any unread bytes to EOF
// through the same checks when the callback returns nil.
//
// The passed reader is invalidated before VisitMember returns.
func VisitMember(
	ctx context.Context,
	entry Entry,
	src io.Reader,
	remainingBudget int64,
	classify func(error) error,
	drainBuf []byte,
	visit MemberVisitor,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if entry.IsDir || entry.Size == 0 {
		er := &callbackReader{empty: true}
		err := visit(entry.Clone(), er)
		er.invalidated = true
		if err != nil {
			return 0, err
		}
		return 0, ctx.Err()
	}
	if entry.Size < 0 {
		return 0, fmt.Errorf("%w: negative member size", ErrCorrupt)
	}
	if remainingBudget < 0 || entry.Size > remainingBudget {
		return 0, fmt.Errorf("%w: member %d exceeds remaining %d-byte limit", ErrExtractionLimit, entry.Index, max(remainingBudget, 0))
	}
	if src == nil {
		return 0, fmt.Errorf("%w: nil stream for non-empty member %d", ErrCorrupt, entry.Index)
	}
	cr := &callbackReader{
		ctx:      ctx,
		index:    entry.Index,
		src:      src,
		declared: entry.Size,
		classify: classify,
	}
	err := visit(entry.Clone(), cr)
	cr.invalidated = true
	if err != nil {
		return cr.read, err
	}
	if err := cr.drain(drainBuf); err != nil {
		return cr.read, err
	}
	return cr.read, nil
}

type callbackReader struct {
	ctx         context.Context
	index       int
	src         io.Reader
	declared    int64
	read        int64
	classify    func(error) error
	empty       bool
	hitEOF      bool
	invalidated bool
	err         error
}

var errReaderInvalidated = errors.New("container: member reader used after visitor returned")

func (r *callbackReader) Read(p []byte) (int, error) {
	if r.invalidated {
		return 0, errReaderInvalidated
	}
	if r.empty {
		return 0, io.EOF
	}
	return r.readNext(p)
}

func (r *callbackReader) mapErr(err error) error {
	if r.classify != nil {
		return r.classify(err)
	}
	return err
}

func (r *callbackReader) readNext(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		r.err = err
		return 0, err
	}
	if r.err != nil {
		return 0, r.err
	}
	if r.hitEOF {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	remaining := r.declared - r.read
	if remaining == 0 {
		// Probe past the declared end to detect unexpected trailing payload bytes
		// and trigger downstream EOF checks (checksums/CRCs).
		var probe [1]byte
		n, err := r.src.Read(probe[:])
		if n > 0 {
			r.err = fmt.Errorf("%w: entry %d exceeded declared size %d", ErrCorrupt, r.index, r.declared)
			return 0, r.err
		}
		if errors.Is(err, io.EOF) {
			r.hitEOF = true
			return 0, io.EOF
		}
		if err != nil {
			r.err = r.mapErr(err)
			return 0, r.err
		}
		return 0, nil
	}
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := r.src.Read(p)
	r.read += int64(n)
	if err == nil {
		return n, nil
	}
	if errors.Is(err, io.EOF) {
		if r.read < r.declared {
			r.err = fmt.Errorf("%w: entry %d truncated (%d of %d bytes)", ErrCorrupt, r.index, r.read, r.declared)
			return n, r.err
		}
		r.hitEOF = true
		return n, io.EOF
	}
	r.err = r.mapErr(err)
	return n, r.err
}

func (r *callbackReader) drain(buf []byte) error {
	if len(buf) == 0 {
		buf = make([]byte, DrainBufferSize)
	}
	for !r.hitEOF {
		_, err := r.readNext(buf)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}
