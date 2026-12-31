package library

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"sync"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

// PDFPageFitMaxDimension is the fixed compatibility PNG maximum fit bound
// (aspect ratio and rotation preserved) used for PDF page reads.
const PDFPageFitMaxDimension = 2048

// VerifiedPDFRevision captures the independently verified identity and full
// content revision of one authorized PDF file.
type VerifiedPDFRevision struct {
	Revision   ArchiveRevision
	ExtractKey extractcache.Key

	joinedPath []byte
	fileSnap   *storage.AuthorizedAssetFile
}

// Matches reports whether v and other describe the exact same PDF source
// identity, stat metadata (including os.SameFile when available), and full
// content digest revision.
func (v VerifiedPDFRevision) Matches(other VerifiedPDFRevision) bool {
	return v.ExtractKey != "" &&
		v.ExtractKey == other.ExtractKey &&
		v.Revision.Matches(other.Revision)
}

// PDFPageCount pairs a verified full-source PDF revision with the bounded page
// count returned by pdf.Service.CountPages.
type PDFPageCount struct {
	Verified  VerifiedPDFRevision
	PageCount int
}

// PDFInspection pairs a verified full-source PDF revision with the bounded
// metadata returned by pdf.Service.Inspect.
type PDFInspection struct {
	Verified VerifiedPDFRevision
	Info     pdf.DocumentInfo
}

// PDFRenderResult pairs the immutable rendered ResultLease with the verified
// full-source revision used to authorize and key the work. Callers must call
// Lease.Release() exactly once when finished.
type PDFRenderResult struct {
	Verified VerifiedPDFRevision
	Lease    *pdf.ResultLease
}

// PDFService returns the shared pdf.Service configured on o, if any.
func (o *ArchiveOpener) PDFService() *pdf.Service {
	if o == nil {
		return nil
	}
	return o.pdf
}

// IsTransientPDFError reports whether err represents temporary PDF admission,
// readiness, shutdown, or retained-output pressure rather than a file defect.
func IsTransientPDFError(err error) bool {
	return errors.Is(err, pdf.ErrQueueFull) ||
		errors.Is(err, pdf.ErrWaitersFull) ||
		errors.Is(err, pdf.ErrWaitTimeout) ||
		errors.Is(err, pdf.ErrShutdown) ||
		errors.Is(err, pdf.ErrNotRunning) ||
		errors.Is(err, pdf.ErrRuntimeClosed) ||
		errors.Is(err, pdf.ErrResultBudgetExceeded)
}

// VerifyPDF authorizes and verifies file on disk, computes its bounded
// full-source XXH3-128 revision (reusing a recorded full digest when present),
// rechecks file stat stability, and closes the handle before returning.
// No archive decoder permit, extraction cache entry, or PDF job is used.
func (o *ArchiveOpener) VerifyPDF(ctx context.Context, file *storage.AuthorizedAssetFile) (VerifiedPDFRevision, error) {
	if o == nil {
		return VerifiedPDFRevision{}, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return VerifiedPDFRevision{}, err
	}
	src, verified, err := o.openVerifiedPDFSource(ctx, file)
	if err != nil {
		return VerifiedPDFRevision{}, err
	}
	if err := src.handle.Close(); err != nil {
		return VerifiedPDFRevision{}, err
	}
	return verified, nil
}

// OpenVerifiedPDFFile opens and verifies an authorized PDF file for zero-copy
// original byte streaming, returning the open handle alongside its verified
// full-source revision. Callers own closing the returned handle.
// No archive decoder permit, extraction cache entry, or PDF job is used.
func (o *ArchiveOpener) OpenVerifiedPDFFile(ctx context.Context, file *storage.AuthorizedAssetFile) (PageReadAtCloser, VerifiedPDFRevision, error) {
	if o == nil {
		return nil, VerifiedPDFRevision{}, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, VerifiedPDFRevision{}, err
	}
	src, verified, err := o.openVerifiedPDFSource(ctx, file)
	if err != nil {
		return nil, VerifiedPDFRevision{}, err
	}
	return src.handle, verified, nil
}

// CountPDFPages verifies file independently before deriving the full-revision
// work key, runs bounded count-only inspection on the shared pdf.Service with
// a worker-owned reopening SourceOpener, and revalidates the caller's selected
// source before exposing the page count.
func (o *ArchiveOpener) CountPDFPages(ctx context.Context, file *storage.AuthorizedAssetFile) (*PDFPageCount, error) {
	if o == nil {
		return nil, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.pdf == nil {
		return nil, fmt.Errorf("%w: pdf service is not configured", container.ErrUnsupported)
	}
	verified, err := o.VerifyPDF(ctx, file)
	if err != nil {
		return nil, err
	}
	pageCount, err := o.pdf.CountPages(ctx, string(verified.ExtractKey), o.newPDFSourceOpener(verified))
	if err != nil {
		return nil, err
	}
	if err := o.revalidatePDFCaller(ctx, verified); err != nil {
		return nil, err
	}
	return &PDFPageCount{
		Verified:  verified,
		PageCount: pageCount,
	}, nil
}

// InspectPDF verifies file independently before deriving the full-revision work
// key, runs bounded metadata-only inspection on the shared pdf.Service with a
// worker-owned reopening SourceOpener, and revalidates the caller's selected
// source before exposing the result.
func (o *ArchiveOpener) InspectPDF(ctx context.Context, file *storage.AuthorizedAssetFile) (*PDFInspection, error) {
	if o == nil {
		return nil, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.pdf == nil {
		return nil, fmt.Errorf("%w: pdf service is not configured", container.ErrUnsupported)
	}
	verified, err := o.VerifyPDF(ctx, file)
	if err != nil {
		return nil, err
	}
	info, err := o.pdf.Inspect(ctx, string(verified.ExtractKey), o.newPDFSourceOpener(verified))
	if err != nil {
		return nil, err
	}
	if err := o.revalidatePDFCaller(ctx, verified); err != nil {
		return nil, err
	}
	return &PDFInspection{
		Verified: verified,
		Info:     info.Clone(),
	}, nil
}

// RenderPDFPage independently verifies file (and matches expected when
// non-nil) before submitting a full-revision render job to the shared
// pdf.Service with a worker-owned SourceOpener. On success, the caller's
// selected source is revalidated before exposing the lease; any revalidation
// failure releases the lease immediately.
func (o *ArchiveOpener) RenderPDFPage(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	expected *VerifiedPDFRevision,
	req pdf.RenderRequest,
) (*PDFRenderResult, error) {
	if o == nil {
		return nil, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.pdf == nil {
		return nil, fmt.Errorf("%w: pdf service is not configured", container.ErrUnsupported)
	}
	verified, err := o.VerifyPDF(ctx, file)
	if err != nil {
		return nil, err
	}
	if expected != nil && !verified.Matches(*expected) {
		return nil, staleError("pdf source changed before render")
	}
	lease, err := o.pdf.RenderPage(ctx, string(verified.ExtractKey), req, o.newPDFSourceOpener(verified))
	if err != nil {
		return nil, err
	}
	if err := o.revalidatePDFCaller(ctx, verified); err != nil {
		lease.Release()
		return nil, err
	}
	return &PDFRenderResult{
		Verified: verified,
		Lease:    lease,
	}, nil
}

func (o *ArchiveOpener) openVerifiedPDFSource(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (*verifiedSource, VerifiedPDFRevision, error) {
	joinedPath, err := validateAuthorizedFile(file)
	if err != nil {
		return nil, VerifiedPDFRevision{}, err
	}
	if file.Format != domain.MediaFormatPDF {
		return nil, VerifiedPDFRevision{}, fmt.Errorf("%w: expected PDF, got %s", app.ErrInvalidInput, file.Format)
	}
	src, err := o.openVerifiedSource(ctx, file, joinedPath)
	if err != nil {
		return nil, VerifiedPDFRevision{}, err
	}
	if err := o.ensureExtractRevision(ctx, src); err != nil {
		return nil, VerifiedPDFRevision{}, closeWithError(err, src.handle)
	}
	if err := verifySourceStatUnchanged(src.handle, src.hasStat, src.info); err != nil {
		return nil, VerifiedPDFRevision{}, closeWithError(err, src.handle)
	}
	rev := src.revision(false)
	extractKey, err := rev.ExtractRevision.Key()
	if err != nil {
		return nil, VerifiedPDFRevision{}, closeWithError(staleError("invalid pdf full revision: %v", err), src.handle)
	}
	return src, VerifiedPDFRevision{
		Revision:   rev,
		ExtractKey: extractKey,
		joinedPath: slices.Clone(joinedPath),
		fileSnap:   cloneAuthorizedAssetFile(file),
	}, nil
}

func (o *ArchiveOpener) revalidatePDFCaller(ctx context.Context, expected VerifiedPDFRevision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cur, err := o.VerifyPDF(ctx, expected.fileSnap)
	if err != nil {
		return err
	}
	if !cur.Matches(expected) {
		return staleError("pdf source changed during operation")
	}
	return nil
}

func (o *ArchiveOpener) newPDFSourceOpener(expected VerifiedPDFRevision) pdf.SourceOpener {
	return func(jobCtx context.Context) (pdf.Source, error) {
		if err := jobCtx.Err(); err != nil {
			return nil, err
		}
		src, actual, err := o.openVerifiedPDFSource(jobCtx, expected.fileSnap)
		if err != nil {
			return nil, err
		}
		if !actual.Matches(expected) {
			return nil, closeWithError(staleError("pdf source revision mismatch in worker"), src.handle)
		}
		return &verifiedPDFSource{
			ctx:      jobCtx,
			opener:   o,
			src:      src,
			expected: expected,
		}, nil
	}
}

type verifiedPDFSource struct {
	ctx      context.Context
	opener   *ArchiveOpener
	src      *verifiedSource
	expected VerifiedPDFRevision

	once     sync.Once
	closeErr error
}

func (s *verifiedPDFSource) ReadAt(p []byte, off int64) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := s.src.handle.ReadAt(p, off)
	if postErr := s.ctx.Err(); postErr != nil {
		return n, postErr
	}
	return n, err
}

func (s *verifiedPDFSource) Size() int64 {
	return s.src.size
}

func (s *verifiedPDFSource) Close() error {
	s.once.Do(func() {
		var revalidateErr error
		if s.ctx.Err() == nil {
			revalidateErr = s.revalidateBeforeClose()
		}
		handleErr := s.src.handle.Close()
		s.closeErr = errors.Join(revalidateErr, handleErr)
	})
	return s.closeErr
}

func (s *verifiedPDFSource) revalidateBeforeClose() error {
	if err := verifySourceStatUnchanged(s.src.handle, s.src.hasStat, s.src.info); err != nil {
		return err
	}
	cra := &openerContextReaderAt{ctx: s.ctx, ra: s.src.handle}
	rev, err := extractcache.ComputeRevision(s.ctx, s.src.format.Name, cra, s.src.size)
	if err != nil {
		return normalizeContextReadErr(s.ctx, cra, err)
	}
	if rev != s.expected.Revision.ExtractRevision {
		return staleError("pdf content changed during inspection or render")
	}
	return verifySourceStatUnchanged(s.src.handle, s.src.hasStat, s.src.info)
}

// NewPDFLeaseReadCloser wraps an immutable pdf.ResultLease in a close-safe,
// zero-copy io.ReadCloser. Close waits for active reads to return, releases the
// lease exactly once, and drops both backing reader and lease references.
func NewPDFLeaseReadCloser(lease *pdf.ResultLease) io.ReadCloser {
	if lease == nil {
		return nil
	}
	b := &pdfLeaseReadCloser{
		lease:  lease,
		reader: lease.Open(),
	}
	b.readDone = sync.NewCond(&b.mu)
	return b
}

type pdfLeaseReadCloser struct {
	mu       sync.Mutex
	readMu   sync.Mutex
	lease    *pdf.ResultLease
	reader   io.Reader
	closing  bool
	closed   bool
	reads    int
	readDone *sync.Cond
}

func (b *pdfLeaseReadCloser) Read(p []byte) (int, error) {
	if b == nil {
		return 0, fs.ErrClosed
	}
	b.mu.Lock()
	if b.closing || b.closed || b.reader == nil {
		b.mu.Unlock()
		return 0, fs.ErrClosed
	}
	r := b.reader
	b.reads++
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		b.reads--
		if b.reads == 0 && b.closing {
			b.readDone.Broadcast()
		}
		b.mu.Unlock()
	}()
	b.readMu.Lock()
	defer b.readMu.Unlock()
	return r.Read(p)
}

func (b *pdfLeaseReadCloser) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	if b.closing {
		for !b.closed {
			b.readDone.Wait()
		}
		b.mu.Unlock()
		return nil
	}
	b.closing = true
	for b.reads > 0 {
		b.readDone.Wait()
	}
	lease := b.lease
	b.lease = nil
	b.reader = nil
	b.mu.Unlock()

	if lease != nil {
		lease.Release()
	}

	b.mu.Lock()
	b.closed = true
	b.readDone.Broadcast()
	b.mu.Unlock()
	return nil
}
