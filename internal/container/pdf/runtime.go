// Package pdf implements an isolated pure-Go PDFium/WASM inspection and
// rendering runtime and a bounded shared worker pool (ADR-0004, ADR-0009,
// ADR-0017). Production FormatRegistry registration and daemon wiring belong
// to a later slice (M2-T3.3).
package pdf

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"io/fs"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/klippa-app/go-pdfium"
	pdfiumerrors "github.com/klippa-app/go-pdfium/errors"
	"github.com/klippa-app/go-pdfium/references"
	"github.com/klippa-app/go-pdfium/requests"
	"github.com/klippa-app/go-pdfium/webassembly"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
)

const (
	// PinnedWASMBytes is the exact byte length of the embedded PDFium 8193 WASM
	// artifact shipped in github.com/klippa-app/go-pdfium v1.22.0.
	PinnedWASMBytes = 6000059

	// PinnedWASMSHA256 is the exact SHA-256 hex digest of the embedded PDFium
	// 8193 WASM artifact shipped in github.com/klippa-app/go-pdfium v1.22.0.
	PinnedWASMSHA256 = "f418f31e8d51cbc3619730ceb536ff45edcfd1548c57406c56af3b752d42dada"

	// DefaultMemoryLimitPages caps each WASM instance at 256 MiB (4096 * 64 KiB).
	DefaultMemoryLimitPages uint32 = 4096

	// DefaultMaxPages bounds page counts before allocating page metadata lists.
	DefaultMaxPages = 10000

	// DefaultMaxDimension bounds requested and rendered pixel width or height.
	DefaultMaxDimension = 8192

	// DefaultMaxPixels bounds the rendered pixel count (8192 * 2048 = 64 MiB RGBA).
	DefaultMaxPixels int64 = 16777216

	// DefaultMaxEncodedBytes bounds the encoded output size of one rendered page (64 MiB).
	DefaultMaxEncodedBytes int64 = 64 << 20

	// DefaultMaxRetainedResultBytes bounds aggregate retained output across waiters (128 MiB).
	DefaultMaxRetainedResultBytes int64 = 128 << 20

	// DefaultLogSinkBytes bounds captured guest stdout/stderr per job runtime.
	DefaultLogSinkBytes = 16 << 10

	// DefaultJPEGQuality is the default JPEG encoder quality when rendering JPEG.
	DefaultJPEGQuality = 85

	// VirtualDocumentName is the single virtual filename exposed to the guest.
	VirtualDocumentName = "document.pdf"

	// VirtualDocumentPath is the absolute guest path to the admitted PDF.
	VirtualDocumentPath = "/" + VirtualDocumentName
)

// Sentinel errors returned by package pdf.
var (
	// ErrInvalidConfig indicates invalid runtime, pool, or service configuration.
	ErrInvalidConfig = errors.New("pdf: invalid configuration")
	// ErrInvalidRequest indicates an invalid render request or malformed dimensions.
	ErrInvalidRequest = errors.New("pdf: invalid request")
	// ErrSourceRequired indicates a nil source or opener was supplied.
	ErrSourceRequired = errors.New("pdf: source is required")
	// ErrLimitExceeded indicates a PDF safety ceiling was exceeded.
	ErrLimitExceeded = fmt.Errorf("%w: pdf limit exceeded", container.ErrExtractionLimit)
	// ErrPageCountLimit indicates the document exceeds the configured page count cap.
	ErrPageCountLimit = fmt.Errorf("%w: page count exceeds limit", ErrLimitExceeded)
	// ErrDimensionLimit indicates requested or computed pixel dimensions exceed the cap.
	ErrDimensionLimit = fmt.Errorf("%w: image dimension exceeds limit", ErrLimitExceeded)
	// ErrPixelLimit indicates computed or rendered pixel count exceeds the cap.
	ErrPixelLimit = fmt.Errorf("%w: pixel count exceeds limit", ErrLimitExceeded)
	// ErrOutputLimit indicates encoded output bytes exceed the per-result cap.
	ErrOutputLimit = fmt.Errorf("%w: encoded output exceeds limit", ErrLimitExceeded)
	// ErrResultBudgetExceeded indicates aggregate retained result bytes exceed the budget.
	ErrResultBudgetExceeded = fmt.Errorf("%w: retained result budget exceeded", ErrLimitExceeded)
	// ErrDocumentTimeout indicates an already-started PDF job exceeded its hard execution deadline.
	ErrDocumentTimeout = errors.New("pdf: document execution timed out")
	// ErrMemoryLimit indicates the guest WASM memory cap refused instantiation or growth.
	ErrMemoryLimit = fmt.Errorf("%w: guest memory limit exceeded", ErrLimitExceeded)
	// ErrEncryptedPDF indicates the PDF requires a password or uses unsupported encryption.
	ErrEncryptedPDF = fmt.Errorf("%w: encrypted pdf", container.ErrEncrypted)
	// ErrCorruptPDF indicates a malformed, truncated, or unreadable PDF document.
	ErrCorruptPDF = fmt.Errorf("%w: corrupt pdf", container.ErrCorrupt)
	// ErrInvalidPageIndex indicates a page index outside [0, PageCount).
	ErrInvalidPageIndex = fmt.Errorf("%w: invalid page index", container.ErrEntryNotFound)
	// ErrQueueFull indicates the bounded pending PDF job queue is full.
	ErrQueueFull = errors.New("pdf: job queue is full")
	// ErrWaitersFull indicates the bounded attached waiter count is full.
	ErrWaitersFull = errors.New("pdf: waiter limit reached")
	// ErrWaitTimeout indicates a caller exceeded its wait timeout.
	ErrWaitTimeout = errors.New("pdf: wait timed out")
	// ErrShutdown indicates the PDF pool or service is shutting down.
	ErrShutdown = errors.New("pdf: service shutting down")
	// ErrNotRunning indicates the PDF pool or service has not been started.
	ErrNotRunning = errors.New("pdf: service not running")
	// ErrAlreadyRunning indicates Start was called on an already running pool or service.
	ErrAlreadyRunning = errors.New("pdf: service already running")
	// ErrRuntimeClosed indicates the underlying compilation cache runtime has been closed.
	ErrRuntimeClosed = errors.New("pdf: runtime is closed")
	// ErrInlineRenderUnsupported indicates ContainerReader.Open does not render inline.
	ErrInlineRenderUnsupported = fmt.Errorf("%w: inline PDF rendering is unsupported; use pdf.Service.RenderPage", container.ErrUnsupported)
)

// RenderFormat specifies the encoded output format for a rendered PDF page.
type RenderFormat string

const (
	// RenderFormatPNG encodes rendered pages as lossless PNG (default).
	RenderFormatPNG RenderFormat = "png"
	// RenderFormatJPEG encodes rendered pages as JPEG composited on white.
	RenderFormatJPEG RenderFormat = "jpeg"
)

// Normalize validates and normalizes a RenderFormat value.
func (f RenderFormat) Normalize() (RenderFormat, error) {
	switch RenderFormat(strings.ToLower(strings.TrimSpace(string(f)))) {
	case "", RenderFormatPNG:
		return RenderFormatPNG, nil
	case RenderFormatJPEG:
		return RenderFormatJPEG, nil
	default:
		return "", fmt.Errorf("%w: unsupported render format %q", ErrInvalidRequest, f)
	}
}

// PageInfo describes a single page discovered during bounded PDF inspection.
type PageInfo struct {
	Index        int
	WidthPoints  float64
	HeightPoints float64
	// RotationDegrees is the normalized clockwise page rotation: 0, 90, 180, or 270.
	RotationDegrees int
}

// DocumentInfo describes the metadata returned by bounded PDF inspection.
type DocumentInfo struct {
	PageCount int
	Pages     []PageInfo
}

// Clone returns a deep copy of d whose Pages slice does not alias d.
func (d DocumentInfo) Clone() DocumentInfo {
	if d.Pages != nil {
		cp := make([]PageInfo, len(d.Pages))
		copy(cp, d.Pages)
		d.Pages = cp
	}
	return d
}

// RenderRequest identifies one page rendition within explicit dimension caps.
type RenderRequest struct {
	PageIndex int
	MaxWidth  int
	MaxHeight int
	Format    RenderFormat
	// Quality applies when Format is RenderFormatJPEG (1..100, default 85).
	Quality int
}

// RuntimeOptions configures an isolated PDFium/WASM Runtime.
// Zero values select the conservative production defaults.
type RuntimeOptions struct {
	MemoryLimitPages uint32
	MaxPages         int
	MaxDimension     int
	MaxPixels        int64
	MaxEncodedBytes  int64
	LogSinkBytes     int
	// VirtualPath overrides the guest path passed to OpenDocument (default /document.pdf).
	// Intended for isolation tests proving host paths such as /etc/passwd are unreachable.
	VirtualPath string
	// OnCallStart is an optional test hook invoked just before opening/rendering inside a job.
	OnCallStart func(op string)
	// OnCleanupDone is an optional test hook invoked after guest instance and pool close complete.
	OnCleanupDone func(op string)
	// CompilationCache optionally injects a caller-owned Wazero CompilationCache
	// instead of creating a fresh per-runtime cache. When non-nil, Runtime.Close
	// detaches from the cache without closing it so callers retain ownership of
	// its lifecycle.
	CompilationCache wazero.CompilationCache
}

// Runtime owns a single service-lifetime Wazero CompilationCache and executes
// each admitted PDF operation in a fresh, isolated, single-use WASM runtime
// with no ambient filesystem access and strict memory and context-cancel bounds.
type Runtime struct {
	memoryLimitPages uint32
	maxPages         int
	maxDimension     int
	maxPixels        int64
	maxEncodedBytes  int64
	logSinkBytes     int
	virtualPath      string
	onCallStart      func(op string)
	onCleanupDone    func(op string)

	mu          sync.Mutex
	cache       wazero.CompilationCache
	sharedCache bool
	closed      bool
}

// NewRuntime creates a Runtime with validated limits and a fresh shared
// Wazero CompilationCache. Call Close after all in-flight operations drain.
// Zero option values select defaults; values above the hard production caps
// are rejected with ErrInvalidConfig.
func NewRuntime(opts RuntimeOptions) (*Runtime, error) {
	if opts.MemoryLimitPages > DefaultMemoryLimitPages {
		return nil, fmt.Errorf("%w: memory limit pages %d exceeds max %d", ErrInvalidConfig, opts.MemoryLimitPages, DefaultMemoryLimitPages)
	}
	if opts.MaxPages < 0 || opts.MaxPages > DefaultMaxPages {
		return nil, fmt.Errorf("%w: max pages %d out of range [0, %d]", ErrInvalidConfig, opts.MaxPages, DefaultMaxPages)
	}
	if opts.MaxDimension < 0 || opts.MaxDimension > DefaultMaxDimension {
		return nil, fmt.Errorf("%w: max dimension %d out of range [0, %d]", ErrInvalidConfig, opts.MaxDimension, DefaultMaxDimension)
	}
	if opts.MaxPixels < 0 || opts.MaxPixels > DefaultMaxPixels {
		return nil, fmt.Errorf("%w: max pixels %d out of range [0, %d]", ErrInvalidConfig, opts.MaxPixels, DefaultMaxPixels)
	}
	if opts.MaxEncodedBytes < 0 || opts.MaxEncodedBytes > DefaultMaxEncodedBytes {
		return nil, fmt.Errorf("%w: max encoded bytes %d out of range [0, %d]", ErrInvalidConfig, opts.MaxEncodedBytes, DefaultMaxEncodedBytes)
	}
	if opts.LogSinkBytes < 0 || opts.LogSinkBytes > DefaultLogSinkBytes {
		return nil, fmt.Errorf("%w: log sink bytes %d out of range [0, %d]", ErrInvalidConfig, opts.LogSinkBytes, DefaultLogSinkBytes)
	}

	memPages := opts.MemoryLimitPages
	if memPages == 0 {
		memPages = DefaultMemoryLimitPages
	}
	maxPages := opts.MaxPages
	if maxPages == 0 {
		maxPages = DefaultMaxPages
	}
	maxDim := opts.MaxDimension
	if maxDim == 0 {
		maxDim = DefaultMaxDimension
	}
	maxPixels := opts.MaxPixels
	if maxPixels == 0 {
		maxPixels = DefaultMaxPixels
	}
	maxEncoded := opts.MaxEncodedBytes
	if maxEncoded == 0 {
		maxEncoded = DefaultMaxEncodedBytes
	}
	logSinkBytes := opts.LogSinkBytes
	if logSinkBytes == 0 {
		logSinkBytes = DefaultLogSinkBytes
	}
	virtualPath := opts.VirtualPath
	if virtualPath == "" {
		virtualPath = VirtualDocumentPath
	}

	cache := opts.CompilationCache
	sharedCache := cache != nil
	if cache == nil {
		cache = wazero.NewCompilationCache()
	}

	return &Runtime{
		memoryLimitPages: memPages,
		maxPages:         maxPages,
		maxDimension:     maxDim,
		maxPixels:        maxPixels,
		maxEncodedBytes:  maxEncoded,
		logSinkBytes:     logSinkBytes,
		virtualPath:      virtualPath,
		onCallStart:      opts.OnCallStart,
		onCleanupDone:    opts.OnCleanupDone,
		cache:            cache,
		sharedCache:      sharedCache,
	}, nil
}

// MemoryLimitPages returns the per-instance WASM memory cap in 64 KiB pages.
func (r *Runtime) MemoryLimitPages() uint32 { return r.memoryLimitPages }

func (r *Runtime) newRuntimeConfig(cache wazero.CompilationCache) wazero.RuntimeConfig {
	return wazero.NewRuntimeConfig().
		WithCoreFeatures(api.CoreFeaturesV2 | experimental.CoreFeaturesExceptionHandling).
		WithMemoryLimitPages(r.memoryLimitPages).
		WithCloseOnContextDone(true).
		WithCompilationCache(cache)
}

func (r *Runtime) newBoundedLogSinks() (io.Writer, io.Writer) {
	return &boundedDiscardWriter{remaining: r.logSinkBytes}, &boundedDiscardWriter{remaining: r.logSinkBytes}
}

// Warm precompiles the pinned embedded PDFium WASM module into the runtime's
// shared compilation cache using an explicit empty filesystem, bounded log
// sinks, zero idle instances, and the same runtime configuration used by
// document operations. The temporary pool is closed before Warm returns.
func (r *Runtime) Warm(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cache, err := r.getCache()
	if err != nil {
		return err
	}
	if r.onCallStart != nil {
		r.onCallStart("warm")
	}
	defer func() {
		if r.onCleanupDone != nil {
			r.onCleanupDone("warm")
		}
	}()

	fsConfig := wazero.NewFSConfig().WithFSMount(emptyFS{}, "/")
	stdoutSink, stderrSink := r.newBoundedLogSinks()

	pool, err := webassembly.Init(webassembly.Config{
		Context:       ctx,
		MinIdle:       0,
		MaxIdle:       0,
		MaxTotal:      1,
		RuntimeConfig: r.newRuntimeConfig(cache),
		FSConfig:      fsConfig,
		Stdout:        stdoutSink,
		Stderr:        stderrSink,
		ReuseWorkers:  false,
	})
	if err != nil {
		return classifyRuntimeErr(ctx, nil, err)
	}
	if closeErr := pool.Close(); closeErr != nil {
		return classifyRuntimeErr(ctx, nil, closeErr)
	}
	return ctx.Err()
}

// Close closes the shared Wazero compilation cache. Callers must ensure all
// active Inspect and Render calls have returned before calling Close.
func (r *Runtime) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	cache := r.cache
	shared := r.sharedCache
	r.cache = nil
	r.mu.Unlock()
	if cache != nil && !shared {
		return cache.Close(ctx)
	}
	return nil
}

func (r *Runtime) getCache() (wazero.CompilationCache, error) {
	if r == nil {
		return nil, ErrRuntimeClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.cache == nil {
		return nil, ErrRuntimeClosed
	}
	return r.cache, nil
}

// Inspect opens src in a fresh isolated guest runtime, enforces the page count
// cap before allocating page lists, records dimensions and rotation for each
// page, and closes all guest resources before returning.
func (r *Runtime) Inspect(ctx context.Context, ra io.ReaderAt, size int64) (DocumentInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return DocumentInfo{}, err
	}
	if err := validateSource(ra, size); err != nil {
		return DocumentInfo{}, err
	}

	var info DocumentInfo
	err := r.withDocument(ctx, "inspect", ra, size, func(inst pdfium.Pdfium, _ requests.OpenDocument, docResp *responsesOpenDoc, docFS *documentFS) error {
		var inspectErr error
		info, inspectErr = r.inspectDocument(ctx, inst, docResp.Document, docFS)
		return inspectErr
	})
	if err != nil {
		return DocumentInfo{}, err
	}
	return info, nil
}

func (r *Runtime) inspectDocument(ctx context.Context, inst pdfium.Pdfium, doc references.FPDF_DOCUMENT, docFS *documentFS) (DocumentInfo, error) {
	pageCount, err := r.boundedPageCount(ctx, inst, doc, docFS)
	if err != nil {
		return DocumentInfo{}, err
	}
	pages := make([]PageInfo, 0, pageCount)
	for i := range pageCount {
		p, err := inspectPage(ctx, inst, doc, docFS, i)
		if err != nil {
			return DocumentInfo{}, err
		}
		pages = append(pages, p)
	}
	return DocumentInfo{
		PageCount: pageCount,
		Pages:     pages,
	}, nil
}

// CountPages opens src in a fresh isolated guest runtime, enforces the page
// count cap via FPDF_GetPageCount without loading or parsing individual pages,
// and closes all guest resources before returning.
func (r *Runtime) CountPages(ctx context.Context, ra io.ReaderAt, size int64) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := validateSource(ra, size); err != nil {
		return 0, err
	}

	var pageCount int
	err := r.withDocument(ctx, "count", ra, size, func(inst pdfium.Pdfium, _ requests.OpenDocument, docResp *responsesOpenDoc, docFS *documentFS) error {
		var countErr error
		pageCount, countErr = r.boundedPageCount(ctx, inst, docResp.Document, docFS)
		return countErr
	})
	if err != nil {
		return 0, err
	}
	return pageCount, nil
}

func (r *Runtime) boundedPageCount(ctx context.Context, inst pdfium.Pdfium, doc references.FPDF_DOCUMENT, docFS *documentFS) (int, error) {
	countResp, err := inst.FPDF_GetPageCount(&requests.FPDF_GetPageCount{
		Document: doc,
	})
	if err != nil {
		return 0, classifyRuntimeErr(ctx, docFS, err)
	}
	pageCount := countResp.PageCount
	if pageCount < 0 {
		return 0, fmt.Errorf("%w: negative page count %d", ErrCorruptPDF, pageCount)
	}
	if pageCount > r.maxPages {
		return 0, fmt.Errorf("%w: document has %d pages (max %d)", ErrPageCountLimit, pageCount, r.maxPages)
	}
	return pageCount, nil
}

func inspectPage(ctx context.Context, inst pdfium.Pdfium, doc references.FPDF_DOCUMENT, docFS *documentFS, index int) (PageInfo, error) {
	if err := ctx.Err(); err != nil {
		return PageInfo{}, err
	}
	sizeResp, err := inst.FPDF_GetPageSizeByIndex(&requests.FPDF_GetPageSizeByIndex{
		Document: doc,
		Index:    index,
	})
	if err != nil {
		return PageInfo{}, classifyRuntimeErr(ctx, docFS, err)
	}
	if !isPositiveFinite(sizeResp.Width) || !isPositiveFinite(sizeResp.Height) {
		return PageInfo{}, fmt.Errorf("%w: page %d has invalid dimensions %gx%g", ErrCorruptPDF, index, sizeResp.Width, sizeResp.Height)
	}
	pageResp, err := inst.FPDF_LoadPage(&requests.FPDF_LoadPage{
		Document: doc,
		Index:    index,
	})
	if err != nil {
		return PageInfo{}, classifyRuntimeErr(ctx, docFS, err)
	}
	rotResp, rotErr := inst.FPDFPage_GetRotation(&requests.FPDFPage_GetRotation{
		Page: requests.Page{ByReference: &pageResp.Page},
	})
	_, closeErr := inst.FPDF_ClosePage(&requests.FPDF_ClosePage{Page: pageResp.Page})
	if rotErr != nil {
		return PageInfo{}, classifyRuntimeErr(ctx, docFS, rotErr)
	}
	if closeErr != nil {
		return PageInfo{}, classifyRuntimeErr(ctx, docFS, closeErr)
	}
	return PageInfo{
		Index:           index,
		WidthPoints:     sizeResp.Width,
		HeightPoints:    sizeResp.Height,
		RotationDegrees: normalizeRotationDegrees(int(rotResp.PageRotation)),
	}, nil
}

// RenderedOutput holds an encoded PDF page rendered in an isolated guest.
// Data is a freshly allocated Go byte slice with zero guest-memory references.
type RenderedOutput struct {
	PageIndex int
	Width     int
	Height    int
	Format    RenderFormat
	Quality   int
	Data      []byte
}

// Render validates req, opens src in a fresh isolated guest runtime, renders
// the requested page with aspect-preserving scale-to-fit inside the dimension
// and pixel ceilings, encodes the guest-backed bitmap while valid, cleans up
// the bitmap before closing the document/instance/pool, and returns owned bytes.
func (r *Runtime) Render(ctx context.Context, ra io.ReaderAt, size int64, req RenderRequest) (RenderedOutput, error) {
	out, _, err := r.renderWithBudget(ctx, ra, size, req, nil)
	return out, err
}

// renderWithBudget renders into a ResultBudget-accounted incremental writer
// when budget is non-nil. When budget is non-nil, the caller owns the returned
// *budgetedBuffer reservation on success (nil error) and must transfer it to a
// ResultLease or release it; on error, renderWithBudget releases any reservation.
func (r *Runtime) renderWithBudget(ctx context.Context, ra io.ReaderAt, size int64, req RenderRequest, budget *ResultBudget) (RenderedOutput, *budgetedBuffer, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RenderedOutput{}, nil, err
	}
	if err := validateSource(ra, size); err != nil {
		return RenderedOutput{}, nil, err
	}
	normReq, err := r.normalizeRenderRequest(req)
	if err != nil {
		return RenderedOutput{}, nil, err
	}
	if budget != nil && budget.Remaining() <= 0 {
		return RenderedOutput{}, nil, fmt.Errorf("%w: 0/%d bytes available before render", ErrResultBudgetExceeded, budget.Limit())
	}

	var (
		out         RenderedOutput
		buf         *budgetedBuffer
		transferred bool
	)
	defer func() {
		if !transferred && buf != nil {
			buf.release()
		}
	}()
	err = r.withDocument(ctx, "render", ra, size, func(inst pdfium.Pdfium, _ requests.OpenDocument, docResp *responsesOpenDoc, docFS *documentFS) error {
		var renderErr error
		out, buf, renderErr = r.renderDocument(ctx, inst, docResp.Document, docFS, normReq, budget)
		return renderErr
	})
	if err != nil {
		return RenderedOutput{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return RenderedOutput{}, nil, err
	}
	transferred = true
	return out, buf, nil
}

func (r *Runtime) renderDocument(
	ctx context.Context,
	inst pdfium.Pdfium,
	doc references.FPDF_DOCUMENT,
	docFS *documentFS,
	normReq RenderRequest,
	budget *ResultBudget,
) (out RenderedOutput, buf *budgetedBuffer, retErr error) {
	transferred := false
	defer func() {
		if !transferred && buf != nil {
			buf.release()
			buf = nil
		}
	}()
	pageCount, err := r.boundedPageCount(ctx, inst, doc, docFS)
	if err != nil {
		return RenderedOutput{}, nil, err
	}
	if normReq.PageIndex < 0 || normReq.PageIndex >= pageCount {
		return RenderedOutput{}, nil, fmt.Errorf("%w: index %d out of range [0, %d)", ErrInvalidPageIndex, normReq.PageIndex, pageCount)
	}
	sizeResp, err := inst.FPDF_GetPageSizeByIndex(&requests.FPDF_GetPageSizeByIndex{
		Document: doc,
		Index:    normReq.PageIndex,
	})
	if err != nil {
		return RenderedOutput{}, nil, classifyRuntimeErr(ctx, docFS, err)
	}
	targetW, targetH, err := r.resolveTargetSize(sizeResp.Width, sizeResp.Height, normReq.MaxWidth, normReq.MaxHeight)
	if err != nil {
		return RenderedOutput{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return RenderedOutput{}, nil, err
	}
	raster, err := inst.RenderPageInPixels(&requests.RenderPageInPixels{
		Page: requests.Page{
			ByIndex: &requests.PageByIndex{
				Document: doc,
				Index:    normReq.PageIndex,
			},
		},
		Width:      normReq.MaxWidth,
		Height:     normReq.MaxHeight,
		RenderForm: false,
	})
	if err != nil {
		return RenderedOutput{}, nil, classifyRuntimeErr(ctx, docFS, err)
	}
	cleaned := false
	defer func() {
		if !cleaned {
			raster.Cleanup()
		}
	}()

	if err := ctx.Err(); err != nil {
		return RenderedOutput{}, nil, err
	}
	if raster.Result.RenderedImage == nil {
		return RenderedOutput{}, nil, fmt.Errorf("%w: renderer returned empty image", ErrCorruptPDF)
	}
	bounds := raster.Result.RenderedImage.Bounds()
	if err := r.checkPixelBounds(bounds.Dx(), bounds.Dy()); err != nil {
		return RenderedOutput{}, nil, err
	}
	if bounds.Dx() != targetW || bounds.Dy() != targetH {
		// Guard against any future rounding divergence in upstream sizing.
		if err := r.checkPixelBounds(targetW, targetH); err != nil {
			return RenderedOutput{}, nil, err
		}
	}
	encoded, encBuf, err := encodeRenderedImage(ctx, raster.Result.RenderedImage, normReq.Format, normReq.Quality, r.maxEncodedBytes, budget)
	if err != nil {
		return RenderedOutput{}, nil, err
	}
	buf = encBuf
	// Complete guest bitmap cleanup before transferring buffer ownership so a
	// panic inside raster.Cleanup releases buf without dropping active cleanup.
	cleaned = true
	raster.Cleanup()
	transferred = true
	return RenderedOutput{
		PageIndex: normReq.PageIndex,
		Width:     bounds.Dx(),
		Height:    bounds.Dy(),
		Format:    normReq.Format,
		Quality:   normReq.Quality,
		Data:      encoded,
	}, buf, nil
}

type responsesOpenDoc struct {
	Document references.FPDF_DOCUMENT
}

func (r *Runtime) withDocument(
	ctx context.Context,
	op string,
	ra io.ReaderAt,
	size int64,
	fn func(inst pdfium.Pdfium, openReq requests.OpenDocument, docResp *responsesOpenDoc, docFS *documentFS) error,
) (retErr error) {
	cache, err := r.getCache()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if r.onCallStart != nil {
		r.onCallStart(op)
	}
	defer func() {
		if r.onCleanupDone != nil {
			r.onCleanupDone(op)
		}
	}()

	docFS := newDocumentFS(ctx, ra, size)
	fsConfig := wazero.NewFSConfig().WithFSMount(docFS, "/")
	stdoutSink, stderrSink := r.newBoundedLogSinks()

	pool, err := webassembly.Init(webassembly.Config{
		Context:       ctx,
		MinIdle:       0,
		MaxIdle:       0,
		MaxTotal:      1,
		RuntimeConfig: r.newRuntimeConfig(cache),
		FSConfig:      fsConfig,
		Stdout:        stdoutSink,
		Stderr:        stderrSink,
		ReuseWorkers:  false,
	})
	if err != nil {
		return classifyRuntimeErr(ctx, docFS, err)
	}
	defer func() {
		if closeErr := pool.Close(); closeErr != nil && retErr == nil {
			retErr = classifyRuntimeErr(ctx, docFS, closeErr)
		}
	}()

	inst, err := pool.GetInstanceWithContext(ctx)
	if err != nil {
		return classifyRuntimeErr(ctx, docFS, err)
	}
	defer func() {
		if closeErr := inst.Close(); closeErr != nil && retErr == nil {
			retErr = classifyRuntimeErr(ctx, docFS, closeErr)
		}
	}()

	path := r.virtualPath
	openReq := requests.OpenDocument{FilePath: &path}
	docResp, err := inst.OpenDocument(&openReq)
	if err != nil {
		return classifyRuntimeErr(ctx, docFS, err)
	}
	defer func() {
		if _, closeErr := inst.FPDF_CloseDocument(&requests.FPDF_CloseDocument{
			Document: docResp.Document,
		}); closeErr != nil && retErr == nil {
			retErr = classifyRuntimeErr(ctx, docFS, closeErr)
		}
	}()

	return fn(inst, openReq, &responsesOpenDoc{Document: docResp.Document}, docFS)
}

func (r *Runtime) normalizeRenderRequest(req RenderRequest) (RenderRequest, error) {
	if req.PageIndex < 0 {
		return RenderRequest{}, fmt.Errorf("%w: page index cannot be negative: %d", ErrInvalidPageIndex, req.PageIndex)
	}
	if req.MaxWidth < 0 || req.MaxHeight < 0 {
		return RenderRequest{}, fmt.Errorf("%w: negative dimensions %dx%d", ErrInvalidRequest, req.MaxWidth, req.MaxHeight)
	}
	if req.MaxWidth == 0 && req.MaxHeight == 0 {
		return RenderRequest{}, fmt.Errorf("%w: width or height must be positive", ErrInvalidRequest)
	}
	if req.MaxWidth > r.maxDimension || req.MaxHeight > r.maxDimension {
		return RenderRequest{}, fmt.Errorf("%w: requested %dx%d exceeds max dimension %d", ErrDimensionLimit, req.MaxWidth, req.MaxHeight, r.maxDimension)
	}
	format, err := req.Format.Normalize()
	if err != nil {
		return RenderRequest{}, err
	}
	quality := req.Quality
	if format == RenderFormatPNG {
		quality = 0
	} else {
		if quality == 0 {
			quality = DefaultJPEGQuality
		}
		if quality < 1 || quality > 100 {
			return RenderRequest{}, fmt.Errorf("%w: jpeg quality %d outside [1, 100]", ErrInvalidRequest, quality)
		}
	}
	return RenderRequest{
		PageIndex: req.PageIndex,
		MaxWidth:  req.MaxWidth,
		MaxHeight: req.MaxHeight,
		Format:    format,
		Quality:   quality,
	}, nil
}

func (r *Runtime) resolveTargetSize(widthInPoints, heightInPoints float64, maxWidth, maxHeight int) (int, int, error) {
	if !isPositiveFinite(widthInPoints) || !isPositiveFinite(heightInPoints) {
		return 0, 0, fmt.Errorf("%w: non-finite or non-positive page size %gx%g", ErrCorruptPDF, widthInPoints, heightInPoints)
	}
	targetWidth := float64(maxWidth)
	targetHeight := float64(maxHeight)
	switch {
	case maxHeight == 0:
		ratio := heightInPoints / widthInPoints
		targetHeight = targetWidth * ratio
	case maxWidth == 0:
		ratio := widthInPoints / heightInPoints
		targetWidth = targetHeight * ratio
	default:
		ratio := heightInPoints / widthInPoints
		if (targetWidth * ratio) < float64(maxHeight) {
			targetHeight = targetWidth * ratio
		} else {
			ratio = widthInPoints / heightInPoints
			if (targetHeight * ratio) < float64(maxWidth) {
				targetWidth = targetHeight * ratio
			}
		}
	}
	if !isPositiveFinite(targetWidth) || !isPositiveFinite(targetHeight) {
		return 0, 0, fmt.Errorf("%w: computed non-finite target size %gx%g", ErrInvalidRequest, targetWidth, targetHeight)
	}
	wF := math.Ceil(targetWidth)
	hF := math.Ceil(targetHeight)
	if wF > float64(r.maxDimension) || hF > float64(r.maxDimension) {
		return 0, 0, fmt.Errorf("%w: scaled size %.0fx%.0f exceeds max dimension %d", ErrDimensionLimit, wF, hF, r.maxDimension)
	}
	w := int(wF)
	h := int(hF)
	if err := r.checkPixelBounds(w, h); err != nil {
		return 0, 0, err
	}
	return w, h, nil
}

func (r *Runtime) checkPixelBounds(w, h int) error {
	if w < 1 || h < 1 {
		return fmt.Errorf("%w: rendered size %dx%d must be positive", ErrCorruptPDF, w, h)
	}
	if w > r.maxDimension || h > r.maxDimension {
		return fmt.Errorf("%w: rendered size %dx%d exceeds max dimension %d", ErrDimensionLimit, w, h, r.maxDimension)
	}
	if int64(w) > r.maxPixels/int64(h) {
		return fmt.Errorf("%w: rendered pixel count %d*%d exceeds max %d", ErrPixelLimit, w, h, r.maxPixels)
	}
	return nil
}

func encodeRenderedImage(ctx context.Context, src image.Image, format RenderFormat, quality int, maxBytes int64, budget *ResultBudget) ([]byte, *budgetedBuffer, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// Copy pixels out of guest-backed memory into a fresh Go image before
	// encoding so no guest slice can ever escape or alias during encoding.
	var (
		copied image.Image
		err    error
	)
	switch format {
	case RenderFormatPNG:
		copied, err = copyToNRGBA(ctx, src)
	case RenderFormatJPEG:
		copied, err = copyToRGBAOnWhite(ctx, src)
	default:
		return nil, nil, fmt.Errorf("%w: unsupported render format %q", ErrInvalidRequest, format)
	}
	if err != nil {
		return nil, nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	var (
		w           io.Writer
		capped      *cappedBuffer
		bb          *budgetedBuffer
		transferred bool
	)
	if budget != nil {
		bb = newBudgetedBuffer(budget, maxBytes)
		defer func() {
			if !transferred {
				bb.release()
			}
		}()
		w = bb
	} else {
		capped = &cappedBuffer{maxBytes: maxBytes}
		w = capped
	}
	switch format {
	case RenderFormatPNG:
		err = png.Encode(w, copied)
	case RenderFormatJPEG:
		err = jpeg.Encode(w, copied, &jpeg.Options{Quality: quality})
	}
	if err != nil {
		if errors.Is(err, ErrOutputLimit) || errors.Is(err, ErrResultBudgetExceeded) {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("%w: encode %s: %v", ErrCorruptPDF, format, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if bb != nil {
		bb.shrinkIfFits()
		transferred = true
		return bb.data, bb, nil
	}
	return capped.buf.Bytes(), nil, nil
}

func copyToNRGBA(ctx context.Context, src image.Image) (*image.NRGBA, error) {
	bounds := src.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	dst := image.NewNRGBA(image.Rect(0, 0, w, h))
	if rgba, ok := src.(*image.RGBA); ok {
		copyRowsStraight(dst, rgba)
		return dst, nil
	}
	for y := range h {
		if y&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		for x := range w {
			dst.Set(x, y, src.At(bounds.Min.X+x, bounds.Min.Y+y))
		}
	}
	return dst, nil
}

func copyToRGBAOnWhite(ctx context.Context, src image.Image) (*image.RGBA, error) {
	bounds := src.Bounds()
	w, h := bounds.Dx(), bounds.Dy()
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	if rgba, ok := src.(*image.RGBA); ok {
		compositeOnWhite(dst, rgba)
		return dst, nil
	}
	for y := range h {
		if y&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		for x := range w {
			r, g, b, a := src.At(bounds.Min.X+x, bounds.Min.Y+y).RGBA()
			invA := 0xffff - a
			o := dst.PixOffset(x, y)
			dst.Pix[o] = uint8((r + invA) >> 8)
			dst.Pix[o+1] = uint8((g + invA) >> 8)
			dst.Pix[o+2] = uint8((b + invA) >> 8)
			dst.Pix[o+3] = 0xff
		}
	}
	return dst, nil
}

// copyRowsStraight copies PDFium's straight-alpha RGBA bytes into a fresh NRGBA.
func copyRowsStraight(dst *image.NRGBA, src *image.RGBA) {
	w := dst.Rect.Dx()
	h := dst.Rect.Dy()
	rowBytes := w * 4
	for y := range h {
		so := src.PixOffset(src.Rect.Min.X, src.Rect.Min.Y+y)
		do := dst.PixOffset(0, y)
		copy(dst.Pix[do:do+rowBytes], src.Pix[so:so+rowBytes])
	}
}

// compositeOnWhite flattens PDFium's straight-alpha RGBA pixels onto opaque white.
func compositeOnWhite(dst *image.RGBA, src *image.RGBA) {
	const m = uint32(0xffff)
	w := dst.Rect.Dx()
	h := dst.Rect.Dy()
	rowBytes := w * 4
	for y := range h {
		so := src.PixOffset(src.Rect.Min.X, src.Rect.Min.Y+y)
		do := dst.PixOffset(0, y)
		sRow := src.Pix[so : so+rowBytes]
		dRow := dst.Pix[do : do+rowBytes]
		for i := 0; i < rowBytes; i += 4 {
			a := uint32(sRow[i+3])
			if a == 255 {
				dRow[i] = sRow[i]
				dRow[i+1] = sRow[i+1]
				dRow[i+2] = sRow[i+2]
				dRow[i+3] = 255
				continue
			}
			sa := a * 0x101
			inv := (m - sa) * 0x101
			white := 0xff * inv / m
			dRow[i] = uint8((white + uint32(sRow[i])*sa/0xff) >> 8)
			dRow[i+1] = uint8((white + uint32(sRow[i+1])*sa/0xff) >> 8)
			dRow[i+2] = uint8((white + uint32(sRow[i+2])*sa/0xff) >> 8)
			dRow[i+3] = 255
		}
	}
}

type cappedBuffer struct {
	buf      bytes.Buffer
	maxBytes int64
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if int64(b.buf.Len())+int64(len(p)) > b.maxBytes {
		return 0, fmt.Errorf("%w: output exceeds %d bytes", ErrOutputLimit, b.maxBytes)
	}
	return b.buf.Write(p)
}

type boundedDiscardWriter struct {
	remaining int
}

func (w *boundedDiscardWriter) Write(p []byte) (int, error) {
	if w.remaining > 0 {
		if len(p) <= w.remaining {
			w.remaining -= len(p)
		} else {
			w.remaining = 0
		}
	}
	return len(p), nil
}

func validateSource(ra io.ReaderAt, size int64) error {
	if ra == nil {
		return ErrSourceRequired
	}
	if size < 0 {
		return fmt.Errorf("%w: negative source size %d", ErrCorruptPDF, size)
	}
	return nil
}

func isPositiveFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

func normalizeRotationDegrees(rot int) int {
	switch ((rot % 4) + 4) % 4 {
	case 1:
		return 90
	case 2:
		return 180
	case 3:
		return 270
	default:
		return 0
	}
}

func classifyRuntimeErr(ctx context.Context, docFS *documentFS, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		if docFS != nil && docFS.ctxErrSeen.Load() {
			return ctx.Err()
		}
		if strings.Contains(err.Error(), "context canceled") || strings.Contains(err.Error(), "context deadline exceeded") || errors.Is(err, ctx.Err()) {
			return ctx.Err()
		}
	}
	if errors.Is(err, ErrLimitExceeded) ||
		errors.Is(err, ErrEncryptedPDF) ||
		errors.Is(err, ErrCorruptPDF) ||
		errors.Is(err, ErrInvalidPageIndex) ||
		errors.Is(err, ErrInvalidRequest) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, pdfiumerrors.ErrPassword) || errors.Is(err, pdfiumerrors.ErrSecurity) {
		return fmt.Errorf("%w: %v", ErrEncryptedPDF, err)
	}
	if errors.Is(err, pdfiumerrors.ErrFormat) ||
		errors.Is(err, pdfiumerrors.ErrFile) ||
		errors.Is(err, pdfiumerrors.ErrPage) ||
		errors.Is(err, pdfiumerrors.ErrUnknown) ||
		errors.Is(err, pdfiumerrors.ErrUnexpected) {
		return fmt.Errorf("%w: %v", ErrCorruptPDF, err)
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "memory") && (strings.Contains(msg, "limit") || strings.Contains(msg, "exceed") || strings.Contains(msg, "out of bounds") || strings.Contains(msg, "grow")) {
		return fmt.Errorf("%w: %v", ErrMemoryLimit, err)
	}
	if strings.Contains(msg, "could not create bitmap") || strings.Contains(msg, "image to render is too large") {
		return fmt.Errorf("%w: %v", ErrMemoryLimit, err)
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w: %v", ErrCorruptPDF, err)
}

// documentFS is a job-local, read-only fs.FS exposing exactly one seekable
// virtual file (document.pdf) backed by a bounded section of the caller's
// io.ReaderAt. No ambient host paths are exposed.
type documentFS struct {
	ctx        context.Context
	ra         io.ReaderAt
	size       int64
	ctxErrSeen atomic.Bool
}

var (
	_ fs.FS          = (*documentFS)(nil)
	_ fs.StatFS      = (*documentFS)(nil)
	_ fs.ReadDirFS   = (*documentFS)(nil)
	_ fs.File        = (*documentFile)(nil)
	_ io.ReaderAt    = (*documentFile)(nil)
	_ io.Seeker      = (*documentFile)(nil)
	_ fs.ReadDirFile = (*documentDir)(nil)
)

func newDocumentFS(ctx context.Context, ra io.ReaderAt, size int64) *documentFS {
	if ctx == nil {
		ctx = context.Background()
	}
	return &documentFS{
		ctx:  ctx,
		ra:   ra,
		size: size,
	}
}

func (f *documentFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	switch name {
	case ".":
		return &documentDir{size: f.size}, nil
	case VirtualDocumentName:
		return &documentFile{parent: f}, nil
	default:
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
}

func (f *documentFS) Stat(name string) (fs.FileInfo, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrInvalid}
	}
	switch name {
	case ".":
		return documentDirInfo{}, nil
	case VirtualDocumentName:
		return documentFileInfo{size: f.size}, nil
	default:
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
	}
}

func (f *documentFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrInvalid}
	}
	if name != "." {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrNotExist}
	}
	return []fs.DirEntry{documentDirEntry{size: f.size}}, nil
}

type documentFile struct {
	parent *documentFS
	mu     sync.Mutex
	offset int64
	closed bool
}

func (f *documentFile) Stat() (fs.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, &fs.PathError{Op: "stat", Path: VirtualDocumentName, Err: fs.ErrClosed}
	}
	return documentFileInfo{size: f.parent.size}, nil
}

func (f *documentFile) Read(p []byte) (int, error) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, &fs.PathError{Op: "read", Path: VirtualDocumentName, Err: fs.ErrClosed}
	}
	off := f.offset
	f.mu.Unlock()

	n, err := f.readAtBounded(p, off)
	if n > 0 {
		f.mu.Lock()
		f.offset += int64(n)
		f.mu.Unlock()
	}
	return n, err
}

func (f *documentFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, &fs.PathError{Op: "readat", Path: VirtualDocumentName, Err: fs.ErrClosed}
	}
	f.mu.Unlock()
	return f.readAtBounded(p, off)
}

func (f *documentFile) readAtBounded(p []byte, off int64) (int, error) {
	if err := f.parent.ctx.Err(); err != nil {
		f.parent.ctxErrSeen.Store(true)
		return 0, err
	}
	if off < 0 {
		return 0, &fs.PathError{Op: "read", Path: VirtualDocumentName, Err: fs.ErrInvalid}
	}
	if off >= f.parent.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	rem := f.parent.size - off
	target := p
	hitEOF := false
	if int64(len(target)) > rem {
		target = p[:int(rem)]
		hitEOF = true
	}
	n, err := f.parent.ra.ReadAt(target, off)
	if postErr := f.parent.ctx.Err(); postErr != nil {
		f.parent.ctxErrSeen.Store(true)
		return n, postErr
	}
	if err != nil {
		return n, err
	}
	if hitEOF {
		return n, io.EOF
	}
	return n, nil
}

func (f *documentFile) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, &fs.PathError{Op: "seek", Path: VirtualDocumentName, Err: fs.ErrClosed}
	}
	var base int64
	switch whence {
	case io.SeekStart:
		base = 0
	case io.SeekCurrent:
		base = f.offset
	case io.SeekEnd:
		base = f.parent.size
	default:
		return 0, &fs.PathError{Op: "seek", Path: VirtualDocumentName, Err: fs.ErrInvalid}
	}
	if (offset > 0 && base > math.MaxInt64-offset) || (offset < 0 && base < -offset) {
		return 0, &fs.PathError{Op: "seek", Path: VirtualDocumentName, Err: fs.ErrInvalid}
	}
	next := base + offset
	if next < 0 {
		return 0, &fs.PathError{Op: "seek", Path: VirtualDocumentName, Err: fs.ErrInvalid}
	}
	f.offset = next
	return next, nil
}

func (f *documentFile) Close() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

type documentDir struct {
	mu     sync.Mutex
	size   int64
	read   bool
	closed bool
}

func (d *documentDir) Stat() (fs.FileInfo, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, &fs.PathError{Op: "stat", Path: ".", Err: fs.ErrClosed}
	}
	return documentDirInfo{}, nil
}

func (d *documentDir) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: ".", Err: fs.ErrInvalid}
}

func (d *documentDir) Close() error {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	return nil
}

func (d *documentDir) ReadDir(n int) ([]fs.DirEntry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, &fs.PathError{Op: "readdir", Path: ".", Err: fs.ErrClosed}
	}
	if d.read {
		if n <= 0 {
			return nil, nil
		}
		return nil, io.EOF
	}
	d.read = true
	return []fs.DirEntry{documentDirEntry{size: d.size}}, nil
}

type documentFileInfo struct {
	size int64
}

func (i documentFileInfo) Name() string       { return VirtualDocumentName }
func (i documentFileInfo) Size() int64        { return i.size }
func (i documentFileInfo) Mode() fs.FileMode  { return 0o444 }
func (i documentFileInfo) ModTime() time.Time { return time.Time{} }
func (i documentFileInfo) IsDir() bool        { return false }
func (i documentFileInfo) Sys() any           { return nil }

type documentDirInfo struct{}

func (documentDirInfo) Name() string       { return "." }
func (documentDirInfo) Size() int64        { return 0 }
func (documentDirInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o555 }
func (documentDirInfo) ModTime() time.Time { return time.Time{} }
func (documentDirInfo) IsDir() bool        { return true }
func (documentDirInfo) Sys() any           { return nil }

type documentDirEntry struct {
	size int64
}

func (e documentDirEntry) Name() string               { return VirtualDocumentName }
func (e documentDirEntry) IsDir() bool                { return false }
func (e documentDirEntry) Type() fs.FileMode          { return 0 }
func (e documentDirEntry) Info() (fs.FileInfo, error) { return documentFileInfo(e), nil }

// emptyFS is a read-only fs.FS containing only an empty root directory, used
// for no-document startup precompilation without exposing host paths.
type emptyFS struct{}

var (
	_ fs.FS          = emptyFS{}
	_ fs.StatFS      = emptyFS{}
	_ fs.ReadDirFS   = emptyFS{}
	_ fs.ReadDirFile = (*emptyDir)(nil)
)

func (emptyFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	if name == "." {
		return &emptyDir{}, nil
	}
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

func (emptyFS) Stat(name string) (fs.FileInfo, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrInvalid}
	}
	if name == "." {
		return documentDirInfo{}, nil
	}
	return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
}

func (emptyFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrInvalid}
	}
	if name != "." {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrNotExist}
	}
	return nil, nil
}

type emptyDir struct {
	mu     sync.Mutex
	closed bool
}

func (d *emptyDir) Stat() (fs.FileInfo, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, &fs.PathError{Op: "stat", Path: ".", Err: fs.ErrClosed}
	}
	return documentDirInfo{}, nil
}

func (d *emptyDir) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: ".", Err: fs.ErrInvalid}
}

func (d *emptyDir) Close() error {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	return nil
}

func (d *emptyDir) ReadDir(n int) ([]fs.DirEntry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, &fs.PathError{Op: "readdir", Path: ".", Err: fs.ErrClosed}
	}
	if n <= 0 {
		return nil, nil
	}
	return nil, io.EOF
}
