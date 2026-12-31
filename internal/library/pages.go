package library

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	stdimage "image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"log/slog"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/image/bmp"
	"golang.org/x/image/tiff"
	"golang.org/x/image/webp"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ app.PageService = (*PageService)(nil)

const (
	// DefaultPageConvertWorkers is the default bounded worker count for page PNG conversion (ADR-0009 §3).
	DefaultPageConvertWorkers = 2
	// DefaultPageConvertMaxQueueSize is the default maximum number of queued page conversions.
	DefaultPageConvertMaxQueueSize = 16
	// DefaultPageConvertWaitTimeout is the default maximum caller wait time for a page conversion.
	DefaultPageConvertWaitTimeout = 5 * time.Second
	// DefaultPageConvertCacheMaxBytes bounds the in-memory shared converted-page LRU cache.
	DefaultPageConvertCacheMaxBytes = int64(64 << 20)
)

// PageReadAtCloser is the read-only random-access handle used to open archives for page streaming.
type PageReadAtCloser interface {
	io.ReaderAt
	io.Closer
}

type pageStatReadAtCloser interface {
	Stat() (os.FileInfo, error)
}

// PageServiceOptions configures optional dependencies and bounded conversion limits for PageService.
type PageServiceOptions struct {
	Formats              *container.FormatRegistry
	ArchiveOpener        *ArchiveOpener
	OpenFile             func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
	MaxPixels            int64
	MaxPreflightBytes    int64
	ConvertWorkers       int
	ConvertMaxQueueSize  int
	ConvertWaitTimeout   time.Duration
	ConvertCacheMaxBytes int64
	ConvertFunc          func(ctx context.Context, file *storage.AuthorizedAssetFile, pageNumber int, srcCodec string, preflightLimit int64) ([]byte, int, int, error)
}

type pageConvertKey struct {
	assetID         string
	digestKind      domain.DigestKind
	digest          string
	fileSize        int64
	modTimeUnixNano int64
	containerFormat string
	sourceDigest    string
	pageNumber      int
	ordinal         int
	targetFormat    string
}

type pageConvertResult struct {
	data   []byte
	width  int
	height int
}

type pageConvertCacheEntry struct {
	key    pageConvertKey
	result pageConvertResult
}

type pageConvertTask struct {
	key    pageConvertKey
	done   chan struct{}
	result pageConvertResult
	err    error
	runFn  func(ctx context.Context) (pageConvertResult, error)
}

type pageConvertCache struct {
	maxBytes   int64
	totalBytes int64
	entries    map[pageConvertKey]*list.Element
	order      *list.List
}

func newPageConvertCache(maxBytes int64) *pageConvertCache {
	return &pageConvertCache{
		maxBytes: maxBytes,
		entries:  make(map[pageConvertKey]*list.Element),
		order:    list.New(),
	}
}

func (c *pageConvertCache) clear() {
	clear(c.entries)
	c.order.Init()
	c.totalBytes = 0
}

func (c *pageConvertCache) get(key pageConvertKey) (pageConvertResult, bool) {
	if c == nil || c.maxBytes <= 0 {
		return pageConvertResult{}, false
	}
	elem, ok := c.entries[key]
	if !ok {
		return pageConvertResult{}, false
	}
	c.order.MoveToFront(elem)
	return elem.Value.(*pageConvertCacheEntry).result, true
}

func (c *pageConvertCache) put(key pageConvertKey, res pageConvertResult) {
	if c == nil || c.maxBytes <= 0 {
		return
	}
	sz := int64(len(res.data))
	if sz > c.maxBytes {
		return
	}
	if elem, ok := c.entries[key]; ok {
		old := elem.Value.(*pageConvertCacheEntry)
		c.totalBytes -= int64(len(old.result.data))
		old.result = res
		c.totalBytes += sz
		c.order.MoveToFront(elem)
	} else {
		entry := &pageConvertCacheEntry{key: key, result: res}
		c.entries[key] = c.order.PushFront(entry)
		c.totalBytes += sz
	}
	for c.totalBytes > c.maxBytes {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		oe := oldest.Value.(*pageConvertCacheEntry)
		c.totalBytes -= int64(len(oe.result.data))
		delete(c.entries, oe.key)
		c.order.Remove(oldest)
	}
}

// PageService implements app.PageService with authorized asset selection,
// zero-temp-file raw streaming, and bounded shared PNG conversion (ADR-0006 §5, ADR-0009, ADR-0018 S5).
type PageService struct {
	readTx               storage.ReadTransactor
	formats              *container.FormatRegistry
	archiveOpener        *ArchiveOpener
	openFile             func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
	maxPixels            int64
	maxPreflightBytes    int64
	convertWorkers       int
	convertMaxQueueSize  int
	convertWaitTimeout   time.Duration
	convertCacheMaxBytes int64
	convertFunc          func(ctx context.Context, file *storage.AuthorizedAssetFile, pageNumber int, srcCodec string, preflightLimit int64) ([]byte, int, int, error)

	mu        sync.Mutex
	cond      *sync.Cond
	running   bool
	closed    bool
	genCancel context.CancelFunc
	stopAfter func() bool
	inflight  map[pageConvertKey]*pageConvertTask
	queue     []*pageConvertTask
	cache     *pageConvertCache
	wg        sync.WaitGroup
}

// NewPageService constructs a PageService backed by readTx and opts.
func NewPageService(readTx storage.ReadTransactor, opts PageServiceOptions) (*PageService, error) {
	if readTx == nil {
		return nil, errors.New("page service read transactor cannot be nil")
	}
	if opts.ConvertWorkers < 0 {
		return nil, errors.New("page service convert workers cannot be negative")
	}
	if opts.ConvertMaxQueueSize < 0 {
		return nil, errors.New("page service convert queue size cannot be negative")
	}
	if opts.ConvertWaitTimeout < 0 {
		return nil, errors.New("page service convert wait timeout cannot be negative")
	}
	if opts.ConvertCacheMaxBytes < 0 {
		return nil, errors.New("page service convert cache max bytes cannot be negative")
	}
	formats := opts.Formats
	if formats == nil {
		formats = container.NewFormatRegistry()
		if err := formats.Register(cbz.Format()); err != nil {
			return nil, fmt.Errorf("page service: register cbz format: %w", err)
		}
	}
	openFn := opts.OpenFile
	if openFn == nil {
		openFn = func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return paths.OpenRaw(rawPath)
		}
	}
	maxPixels := opts.MaxPixels
	if maxPixels <= 0 {
		maxPixels = tobitenimage.DefaultMaxPixels
	}
	maxPreflight := opts.MaxPreflightBytes
	if maxPreflight <= 0 {
		maxPreflight = tobitenimage.DefaultMaxPreflightBytes
	}
	workers := opts.ConvertWorkers
	if workers == 0 {
		workers = DefaultPageConvertWorkers
	}
	maxQueue := opts.ConvertMaxQueueSize
	if maxQueue == 0 {
		maxQueue = DefaultPageConvertMaxQueueSize
	}
	waitTimeout := opts.ConvertWaitTimeout
	if waitTimeout == 0 {
		waitTimeout = DefaultPageConvertWaitTimeout
	}
	cacheMaxBytes := opts.ConvertCacheMaxBytes
	if cacheMaxBytes == 0 {
		cacheMaxBytes = DefaultPageConvertCacheMaxBytes
	}
	svc := &PageService{
		readTx:               readTx,
		formats:              formats,
		archiveOpener:        opts.ArchiveOpener,
		openFile:             openFn,
		maxPixels:            maxPixels,
		maxPreflightBytes:    maxPreflight,
		convertWorkers:       workers,
		convertMaxQueueSize:  maxQueue,
		convertWaitTimeout:   waitTimeout,
		convertCacheMaxBytes: cacheMaxBytes,
		convertFunc:          opts.ConvertFunc,
		inflight:             make(map[pageConvertKey]*pageConvertTask),
		cache:                newPageConvertCache(cacheMaxBytes),
	}
	svc.cond = sync.NewCond(&svc.mu)
	return svc, nil
}

// Start launches the bounded worker pool used for explicit page format conversions.
// Raw unconverted page reads do not require the conversion pool.
func (s *PageService) Start(ctx context.Context) error {
	if s == nil {
		return fmt.Errorf("%w: page conversion pool unavailable", app.ErrServiceBusy)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return errors.New("page conversion pool already running")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	genCtx, genCancel := context.WithCancel(ctx)
	s.genCancel = genCancel
	s.closed = false
	s.running = true
	s.inflight = make(map[pageConvertKey]*pageConvertTask)
	s.queue = nil
	s.cache.clear()
	s.stopAfter = context.AfterFunc(genCtx, func() {
		s.mu.Lock()
		s.closeQueueLocked()
		s.mu.Unlock()
	})
	for range s.convertWorkers {
		s.wg.Add(1)
		go s.runConvertWorker(genCtx)
	}
	return nil
}

// Stop cancels pending page conversion work and waits for all active workers to exit.
func (s *PageService) Stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	cancel := s.genCancel
	stopAfter := s.stopAfter
	s.closeQueueLocked()
	s.mu.Unlock()

	if stopAfter != nil {
		stopAfter()
	}
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()

	s.mu.Lock()
	s.running = false
	s.genCancel = nil
	s.stopAfter = nil
	s.mu.Unlock()
}

func (s *PageService) closeQueueLocked() {
	s.closed = true
	for _, task := range s.queue {
		if s.inflight[task.key] == task {
			delete(s.inflight, task.key)
		}
		task.err = fmt.Errorf("%w: page conversion pool closed", app.ErrServiceBusy)
		close(task.done)
	}
	s.queue = nil
	s.cond.Broadcast()
}

func (s *PageService) runConvertWorker(genCtx context.Context) {
	defer s.wg.Done()
	for {
		s.mu.Lock()
		for len(s.queue) == 0 && !s.closed && genCtx.Err() == nil {
			s.cond.Wait()
		}
		if s.closed || genCtx.Err() != nil {
			s.mu.Unlock()
			return
		}
		task := s.queue[0]
		s.queue[0] = nil
		s.queue = s.queue[1:]
		if len(s.queue) == 0 {
			s.queue = nil
		}
		s.mu.Unlock()

		s.executeConvertTask(genCtx, task)
	}
}

func (s *PageService) executeConvertTask(genCtx context.Context, task *pageConvertTask) {
	var res pageConvertResult
	err := fmt.Errorf("%w: page conversion aborted", app.ErrServiceBusy)
	defer func() {
		if rec := recover(); rec != nil {
			slog.Error("page conversion worker panicked",
				slog.String("asset_id", task.key.assetID),
				slog.Int("page_number", task.key.pageNumber),
				slog.Any("panic", rec),
				slog.String("stack", string(debug.Stack())),
			)
			res = pageConvertResult{}
			err = fmt.Errorf("page conversion worker panicked: %v", rec)
		}
		s.mu.Lock()
		if err == nil && genCtx.Err() == nil {
			s.cache.put(task.key, res)
		}
		task.result = res
		task.err = err
		if s.inflight[task.key] == task {
			delete(s.inflight, task.key)
		}
		close(task.done)
		s.mu.Unlock()
	}()

	if err = genCtx.Err(); err != nil {
		return
	}
	res, err = task.runFn(genCtx)
}

func (s *PageService) runBoundedConversion(
	ctx context.Context,
	key pageConvertKey,
	runFn func(ctx context.Context) (pageConvertResult, error),
) (pageConvertResult, error) {
	s.mu.Lock()
	if s.closed || !s.running {
		s.mu.Unlock()
		return pageConvertResult{}, fmt.Errorf("%w: page conversion pool not running", app.ErrServiceBusy)
	}
	if cached, ok := s.cache.get(key); ok {
		s.mu.Unlock()
		return cached, nil
	}
	task, exists := s.inflight[key]
	if !exists {
		if len(s.queue) >= s.convertMaxQueueSize {
			s.mu.Unlock()
			return pageConvertResult{}, fmt.Errorf("%w: page conversion queue is full", app.ErrServiceBusy)
		}
		task = &pageConvertTask{
			key:   key,
			done:  make(chan struct{}),
			runFn: runFn,
		}
		s.inflight[key] = task
		s.queue = append(s.queue, task)
		s.cond.Signal()
	}
	s.mu.Unlock()

	select {
	case <-task.done:
		return task.result, task.err
	default:
	}

	timer := time.NewTimer(s.convertWaitTimeout)
	defer timer.Stop()

	select {
	case <-task.done:
		return task.result, task.err
	case <-timer.C:
		select {
		case <-task.done:
			return task.result, task.err
		default:
		}
		return pageConvertResult{}, fmt.Errorf("%w: page conversion wait timed out", app.ErrServiceBusy)
	case <-ctx.Done():
		select {
		case <-task.done:
			return task.result, task.err
		default:
		}
		return pageConvertResult{}, ctx.Err()
	}
}

type sniffedPage struct {
	codec     string
	mediaType string
	width     *int
	height    *int
	cfgErr    error
	replay    io.Reader
}

// sniffAndProbePage shares bounded magic-byte sniffing and header dimension probing
// between the page manifest and image delivery endpoints so both report the same mediaType.
func sniffAndProbePage(rc io.Reader, entry container.Entry, preflightBudget int64, needReplay bool) (sniffedPage, error) {
	sniffed, replay, sniffErr := tobitenimage.SniffReaderBounded(rc, preflightBudget)
	if sniffErr != nil && !errors.Is(sniffErr, tobitenimage.ErrPreflightLimitExceeded) {
		return sniffedPage{}, sniffErr
	}
	if replay == nil {
		replay = rc
	}
	srcCodec := string(sniffed)
	if srcCodec == "" {
		srcCodec = container.PageCodec(entry.NameBytes)
	}
	sp := sniffedPage{
		codec:     srcCodec,
		mediaType: pageMediaType(srcCodec),
		replay:    replay,
	}
	if canDecodePageCodec(srcCodec) {
		var cfg stdimage.Config
		if needReplay {
			cfg, sp.replay, sp.cfgErr = probePageDimensionsReplay(replay, srcCodec, preflightBudget)
		} else {
			cfg, sp.cfgErr = probePageDimensions(replay, srcCodec, preflightBudget)
		}
		if sp.cfgErr == nil && cfg.Width > 0 && cfg.Height > 0 {
			w, h := cfg.Width, cfg.Height
			sp.width, sp.height = &w, &h
		}
	}
	return sp, nil
}

// ListVolumePages resolves the authorized selected asset for volumeID (ADR-0018 S5)
// and returns its 1-based page manifest in natural reading order using the same
// bounded sniffing and dimension probing as OpenVolumePage.
func (s *PageService) ListVolumePages(ctx context.Context, principal *domain.Principal, volumeID string) ([]app.PageEntry, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if strings.TrimSpace(volumeID) == "" {
		return nil, fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	file, err := s.selectAuthorizedAsset(ctx, principal, volumeID)
	if err != nil {
		return nil, err
	}
	if file.Format == domain.MediaFormatEPUB {
		return []app.PageEntry{}, nil
	}
	if file.Format == domain.MediaFormatPDF {
		return s.listPDFVolumePages(ctx, file)
	}
	if usesArchiveOpener(file.Format) {
		return s.listArchiveVolumePages(ctx, file)
	}

	f, cr, _, err := s.openVerifiedArchive(ctx, file)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cr.Close()
		_ = f.Close()
	}()

	pages := cr.Pages()
	preflightBudget := tobitenimage.EffectivePreflightBytes(s.maxPreflightBytes)
	out := make([]app.PageEntry, len(pages))
	for i, entry := range pages {
		mediaType := pageMediaType(container.PageCodec(entry.NameBytes))
		var w, h *int
		if rc, openErr := cr.Open(entry.Index); openErr == nil {
			if sp, sniffErr := sniffAndProbePage(rc, entry, preflightBudget, false); sniffErr == nil {
				mediaType = sp.mediaType
				w, h = sp.width, sp.height
			}
			_ = rc.Close()
		}
		out[i] = app.PageEntry{
			Number:    i + 1,
			FileName:  entry.Name,
			MediaType: mediaType,
			Width:     w,
			Height:    h,
			SizeBytes: entry.Size,
		}
	}
	return out, nil
}

// OpenVolumePage resolves the authorized selected asset for volumeID (ADR-0018 S5),
// validates the requested page representation (including conversion support before 304),
// and streams bytes as stored unless opts.Convert requests bounded PNG conversion.
// Page reads never mutate reading progress (KOMGA-ADAPTER §6).
func (s *PageService) OpenVolumePage(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
	pageNumber int,
	opts app.PageReadOptions,
) (*app.PageStream, error) {
	convert, err := validateOpenPageRequest(principal, volumeID, pageNumber, opts.Convert)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	file, err := s.selectAuthorizedAsset(ctx, principal, volumeID)
	if err != nil {
		return nil, err
	}
	if file.Format == domain.MediaFormatEPUB {
		return nil, app.ErrNotFound
	}
	if file.Format == domain.MediaFormatPDF {
		return s.openPDFVolumePage(ctx, file, pageNumber, opts.IfNoneMatch)
	}
	if usesArchiveOpener(file.Format) {
		return s.openArchiveVolumePage(ctx, file, pageNumber, convert, opts.IfNoneMatch, opts.HeadOnly)
	}

	f, cr, modTime, err := s.openVerifiedArchive(ctx, file)
	if err != nil {
		return nil, err
	}
	closeAll := func() {
		_ = cr.Close()
		_ = f.Close()
	}

	pages := cr.Pages()
	if pageNumber > len(pages) {
		closeAll()
		return nil, app.ErrNotFound
	}
	entry := pages[pageNumber-1]

	stream, err := s.buildPageStream(ctx, file, entry, pageNumber, convert, opts.IfNoneMatch, opts.HeadOnly, modTime, f, cr)
	if err != nil {
		closeAll()
		return nil, err
	}
	return stream, nil
}

func validateOpenPageRequest(principal *domain.Principal, volumeID string, pageNumber int, rawConvert string) (string, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return "", err
	}
	if strings.TrimSpace(volumeID) == "" {
		return "", fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	convert := strings.ToLower(strings.TrimSpace(rawConvert))
	if convert != "" && convert != string(tobitenimage.CodecPNG) {
		return "", fmt.Errorf("%w: unsupported convert format %q", app.ErrInvalidInput, rawConvert)
	}
	if pageNumber < 1 {
		return "", app.ErrNotFound
	}
	return convert, nil
}

func (s *PageService) buildPageStream(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	entry container.Entry,
	pageNumber int,
	convert string,
	ifNoneMatch string,
	headOnly bool,
	modTime time.Time,
	f PageReadAtCloser,
	cr container.ContainerReader,
) (*app.PageStream, error) {
	rc, err := cr.Open(entry.Index)
	if err != nil {
		return nil, classifyPageArchiveError(err)
	}

	preflightBudget := tobitenimage.EffectivePreflightBytes(s.maxPreflightBytes)
	sp, sniffErr := sniffAndProbePage(rc, entry, preflightBudget, true)
	if sniffErr != nil {
		_ = rc.Close()
		return nil, fmt.Errorf("%w: read page %d: %v", app.ErrNotFound, pageNumber, sniffErr)
	}

	needsConversion := convert == string(tobitenimage.CodecPNG) && !strings.EqualFold(sp.codec, string(tobitenimage.CodecPNG))
	if needsConversion {
		if !canDecodePageCodec(sp.codec) {
			_ = rc.Close()
			return nil, fmt.Errorf("%w: cannot convert %s to png", app.ErrUnsupportedMediaType, sp.codec)
		}
		if err := validateConvertibleHeader(sp, s.maxPixels); err != nil {
			_ = rc.Close()
			return nil, err
		}
	}

	etag := computePageETag(file, pageNumber, convert, modTime)
	if etagMatchesIfNoneMatch(ifNoneMatch, etag) {
		_ = rc.Close()
		_ = cr.Close()
		_ = f.Close()
		return &app.PageStream{
			AssetID:     file.AssetID,
			PageNumber:  pageNumber,
			FileName:    entry.Name,
			ETag:        etag,
			NotModified: true,
		}, nil
	}

	if needsConversion {
		// Release the caller's open archive handle before queuing/awaiting bounded worker execution.
		_ = rc.Close()
		_ = cr.Close()
		_ = f.Close()
		return s.convertPageStream(ctx, file, entry, pageNumber, convert, etag, modTime, sp.codec, preflightBudget)
	}

	if headOnly {
		_ = rc.Close()
		_ = cr.Close()
		_ = f.Close()
		return &app.PageStream{
			AssetID:    file.AssetID,
			PageNumber: pageNumber,
			FileName:   entry.Name,
			MediaType:  sp.mediaType,
			Width:      sp.width,
			Height:     sp.height,
			SizeBytes:  entry.Size,
			ETag:       etag,
			Converted:  false,
		}, nil
	}

	return &app.PageStream{
		AssetID:    file.AssetID,
		PageNumber: pageNumber,
		FileName:   entry.Name,
		MediaType:  sp.mediaType,
		Width:      sp.width,
		Height:     sp.height,
		SizeBytes:  entry.Size,
		ETag:       etag,
		Converted:  false,
		Body: &pageStreamBody{
			r:  sp.replay,
			rc: rc,
			cr: cr,
			f:  f,
		},
	}, nil
}

func (s *PageService) convertPageStream(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	entry container.Entry,
	pageNumber int,
	convert, etag string,
	modTime time.Time,
	codec string,
	preflightBudget int64,
) (*app.PageStream, error) {
	key := pageConvertKey{
		assetID:         file.AssetID,
		digestKind:      file.DigestKind,
		digest:          file.Digest,
		fileSize:        file.FileSize,
		modTimeUnixNano: modTime.UTC().UnixNano(),
		pageNumber:      pageNumber,
		targetFormat:    convert,
	}
	res, convErr := s.runBoundedConversion(ctx, key, func(workerCtx context.Context) (pageConvertResult, error) {
		var (
			pngBytes []byte
			w, h     int
			err      error
		)
		if s.convertFunc != nil {
			pngBytes, w, h, err = s.convertFunc(workerCtx, file, pageNumber, codec, preflightBudget)
		} else {
			pngBytes, w, h, err = s.convertVolumePageFromDisk(workerCtx, file, pageNumber, codec, preflightBudget)
		}
		if err != nil {
			return pageConvertResult{}, err
		}
		return pageConvertResult{data: pngBytes, width: w, height: h}, nil
	})
	if convErr != nil {
		return nil, convErr
	}
	w, h := res.width, res.height
	return &app.PageStream{
		AssetID:    file.AssetID,
		PageNumber: pageNumber,
		FileName:   entry.Name,
		MediaType:  tobitenimage.CodecPNG.ContentType(),
		Width:      &w,
		Height:     &h,
		SizeBytes:  int64(len(res.data)),
		ETag:       etag,
		Converted:  true,
		Body:       io.NopCloser(bytes.NewReader(res.data)),
	}, nil
}

func validateConvertibleHeader(sp sniffedPage, maxPixels int64) error {
	if errors.Is(sp.cfgErr, tobitenimage.ErrPreflightLimitExceeded) {
		return fmt.Errorf("%w: page header exceeds limit", app.ErrUnsupportedMediaType)
	}
	if sp.cfgErr != nil || sp.width == nil || sp.height == nil || *sp.width <= 0 || *sp.height <= 0 {
		return fmt.Errorf("%w: unreadable %s image", app.ErrUnsupportedMediaType, sp.codec)
	}
	if tobitenimage.ExceedsPixelLimit(*sp.width, *sp.height, maxPixels) {
		return fmt.Errorf("%w: page dimensions %dx%d exceed limit", app.ErrUnsupportedMediaType, *sp.width, *sp.height)
	}
	return nil
}

func (s *PageService) listPDFVolumePages(ctx context.Context, file *storage.AuthorizedAssetFile) ([]app.PageEntry, error) {
	if s.archiveOpener == nil || s.archiveOpener.PDFService() == nil {
		return nil, fmt.Errorf("%w: %w: pdf service not configured", app.ErrNotFound, container.ErrUnsupported)
	}
	counted, err := s.archiveOpener.CountPDFPages(ctx, file)
	if err != nil {
		return nil, classifyPDFServiceError(ctx, err)
	}
	visible := visiblePDFOrdinals(counted.PageCount, file.SuppressedPages)
	out := make([]app.PageEntry, len(visible))
	for i, ordinal := range visible {
		out[i] = app.PageEntry{
			Number:    i + 1,
			FileName:  fmt.Sprintf("page-%04d.png", ordinal+1),
			MediaType: tobitenimage.CodecPNG.ContentType(),
			Width:     nil,
			Height:    nil,
			SizeBytes: 0,
		}
	}
	return out, nil
}

func (s *PageService) openPDFVolumePage(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	pageNumber int,
	ifNoneMatch string,
) (*app.PageStream, error) {
	if s.archiveOpener == nil || s.archiveOpener.PDFService() == nil {
		return nil, fmt.Errorf("%w: %w: pdf service not configured", app.ErrNotFound, container.ErrUnsupported)
	}
	counted, err := s.archiveOpener.CountPDFPages(ctx, file)
	if err != nil {
		return nil, classifyPDFServiceError(ctx, err)
	}
	visible := visiblePDFOrdinals(counted.PageCount, file.SuppressedPages)
	if pageNumber > len(visible) {
		return nil, app.ErrNotFound
	}
	ordinal := visible[pageNumber-1]
	req := pdf.RenderRequest{
		PageIndex: ordinal,
		MaxWidth:  PDFPageFitMaxDimension,
		MaxHeight: PDFPageFitMaxDimension,
		Format:    pdf.RenderFormatPNG,
	}
	fileName := fmt.Sprintf("page-%04d.png", ordinal+1)
	etag := computePDFPageETag(file.AssetID, counted.Verified, ordinal, req)
	if etagMatchesIfNoneMatch(ifNoneMatch, etag) {
		return &app.PageStream{
			AssetID:     file.AssetID,
			PageNumber:  pageNumber,
			FileName:    fileName,
			ETag:        etag,
			NotModified: true,
		}, nil
	}
	expected := counted.Verified
	res, err := s.archiveOpener.RenderPDFPage(ctx, file, &expected, req)
	if err != nil {
		return nil, classifyPDFServiceError(ctx, err)
	}
	meta := res.Lease.Meta()
	size := res.Lease.Size()
	w, h := meta.Width, meta.Height
	body := NewPDFLeaseReadCloser(res.Lease)
	if body == nil {
		res.Lease.Release()
		return nil, fmt.Errorf("%w: empty pdf render lease", app.ErrServiceBusy)
	}
	return &app.PageStream{
		AssetID:    file.AssetID,
		PageNumber: pageNumber,
		FileName:   fileName,
		MediaType:  tobitenimage.CodecPNG.ContentType(),
		Width:      &w,
		Height:     &h,
		SizeBytes:  size,
		ETag:       etag,
		Converted:  true,
		Body:       body,
	}, nil
}

func visiblePDFOrdinals(pageCount int, suppressedPages []int) []int {
	if pageCount <= 0 {
		return []int{}
	}
	suppressed := buildSuppressedSet(suppressedPages)
	out := make([]int, 0, pageCount)
	for i := range pageCount {
		if !suppressed[i] {
			out = append(out, i)
		}
	}
	return out
}

func classifyPDFServiceError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	if IsTransientPDFError(err) || ((ctx == nil || ctx.Err() == nil) && errors.Is(err, context.DeadlineExceeded)) {
		return fmt.Errorf("%w: %w", app.ErrServiceBusy, err)
	}
	return classifyArchiveOpenerError(err)
}

func (s *PageService) listArchiveVolumePages(ctx context.Context, file *storage.AuthorizedAssetFile) ([]app.PageEntry, error) {
	if s.archiveOpener == nil {
		return nil, fmt.Errorf("%w: %w: archive opener not configured for %s", app.ErrNotFound, container.ErrUnsupported, file.Format)
	}
	meta, err := s.archiveOpener.Inspect(ctx, file)
	if err != nil {
		return nil, classifyArchiveOpenerError(err)
	}
	visible := visibleArchivePages(meta.Pages)
	out := make([]app.PageEntry, len(visible))
	for i, page := range visible {
		out[i] = app.PageEntry{
			Number:    i + 1,
			FileName:  page.Entry.Name,
			MediaType: pageMediaType(container.PageCodec(page.Entry.NameBytes)),
			SizeBytes: page.Entry.Size,
		}
	}
	return out, nil
}

func (s *PageService) openArchiveVolumePage(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	pageNumber int,
	convert string,
	ifNoneMatch string,
	headOnly bool,
) (*app.PageStream, error) {
	if s.archiveOpener == nil {
		return nil, fmt.Errorf("%w: %w: archive opener not configured for %s", app.ErrNotFound, container.ErrUnsupported, file.Format)
	}
	meta, err := s.archiveOpener.Inspect(ctx, file)
	if err != nil {
		return nil, classifyArchiveOpenerError(err)
	}
	visible := visibleArchivePages(meta.Pages)
	if pageNumber > len(visible) {
		return nil, app.ErrNotFound
	}
	selected := visible[pageNumber-1]
	expectedRev := meta.Provenance.Revision
	extractKey, ok := expectedRev.ExtractKey()
	if !ok {
		return nil, classifyArchiveOpenerError(staleError("archive full revision unavailable"))
	}
	stream, err := s.archiveOpener.OpenMember(ctx, file, OpenMemberRequest{
		Ordinal:          selected.Ordinal,
		ExpectedRevision: &expectedRev,
	})
	if err != nil {
		return nil, classifyArchiveOpenerError(err)
	}
	return s.buildArchivePageStream(ctx, file, selected, pageNumber, expectedRev, extractKey, convert, ifNoneMatch, headOnly, stream)
}

func (s *PageService) buildArchivePageStream(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	selected ArchivePage,
	pageNumber int,
	expectedRev ArchiveRevision,
	extractKey extractcache.Key,
	convert string,
	ifNoneMatch string,
	headOnly bool,
	stream *ArchiveMemberStream,
) (*app.PageStream, error) {
	closeStream := true
	defer func() {
		if closeStream {
			_ = stream.Close()
		}
	}()

	preflightBudget := tobitenimage.EffectivePreflightBytes(s.maxPreflightBytes)
	tracker := &archiveReadErrTracker{r: stream}
	sp, sniffErr := sniffAndProbePage(tracker, selected.Entry, preflightBudget, true)
	if readErr := tracker.Err(); readErr != nil {
		closeErr := stream.Close()
		closeStream = false
		return nil, errors.Join(classifyArchiveReadError(ctx, pageNumber, readErr), closeErr)
	}
	if sniffErr != nil {
		closeErr := stream.Close()
		closeStream = false
		return nil, errors.Join(classifyArchiveReadError(ctx, pageNumber, sniffErr), closeErr)
	}

	needsConversion := convert == string(tobitenimage.CodecPNG) && !strings.EqualFold(sp.codec, string(tobitenimage.CodecPNG))
	if needsConversion {
		if !canDecodePageCodec(sp.codec) {
			closeErr := stream.Close()
			closeStream = false
			return nil, errors.Join(fmt.Errorf("%w: cannot convert %s to png", app.ErrUnsupportedMediaType, sp.codec), closeErr)
		}
		if err := validateConvertibleHeader(sp, s.maxPixels); err != nil {
			closeErr := stream.Close()
			closeStream = false
			return nil, errors.Join(err, closeErr)
		}
	}

	if err := ctx.Err(); err != nil {
		closeErr := stream.Close()
		closeStream = false
		return nil, errors.Join(err, closeErr)
	}

	etag := computeArchivePageETag(file.AssetID, expectedRev, extractKey, selected.Ordinal, convert)
	if etagMatchesIfNoneMatch(ifNoneMatch, etag) {
		closeErr := stream.Close()
		closeStream = false
		if closeErr != nil {
			return nil, classifyArchiveOpenerError(closeErr)
		}
		return &app.PageStream{
			AssetID:     file.AssetID,
			PageNumber:  pageNumber,
			FileName:    selected.Entry.Name,
			ETag:        etag,
			NotModified: true,
		}, nil
	}

	if needsConversion {
		// Release the direct decoder permit or extraction cache pin before awaiting bounded conversion.
		closeErr := stream.Close()
		closeStream = false
		if closeErr != nil {
			return nil, classifyArchiveOpenerError(closeErr)
		}
		return s.buildConvertedArchivePageStream(ctx, file, selected, pageNumber, expectedRev, extractKey, convert, sp.codec, etag, preflightBudget)
	}

	if headOnly && !needsConversion {
		closeErr := stream.Close()
		closeStream = false
		if closeErr != nil {
			return nil, classifyArchiveOpenerError(closeErr)
		}
		return &app.PageStream{
			AssetID:    file.AssetID,
			PageNumber: pageNumber,
			FileName:   selected.Entry.Name,
			MediaType:  sp.mediaType,
			Width:      sp.width,
			Height:     sp.height,
			SizeBytes:  selected.Entry.Size,
			ETag:       etag,
			Converted:  false,
		}, nil
	}

	closeStream = false
	return &app.PageStream{
		AssetID:    file.AssetID,
		PageNumber: pageNumber,
		FileName:   selected.Entry.Name,
		MediaType:  sp.mediaType,
		Width:      sp.width,
		Height:     sp.height,
		SizeBytes:  selected.Entry.Size,
		ETag:       etag,
		Converted:  false,
		Body: &archivePageStreamBody{
			r:      sp.replay,
			stream: stream,
		},
	}, nil
}

func (s *PageService) buildConvertedArchivePageStream(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	selected ArchivePage,
	pageNumber int,
	expectedRev ArchiveRevision,
	extractKey extractcache.Key,
	convert string,
	srcCodec string,
	etag string,
	preflightBudget int64,
) (*app.PageStream, error) {
	// Snapshot caller-owned inputs before enqueueing so worker execution is isolated from caller mutation.
	fileSnap := cloneAuthorizedAssetFile(file)
	revSnap := expectedRev
	ordinal := selected.Ordinal
	key := pageConvertKey{
		assetID:         fileSnap.AssetID,
		digestKind:      domain.DigestKindXXH3128Full,
		digest:          string(extractKey),
		fileSize:        revSnap.Size,
		containerFormat: revSnap.ContainerFormat,
		sourceDigest:    revSnap.ExtractRevision.Digest.String(),
		pageNumber:      pageNumber,
		ordinal:         ordinal,
		targetFormat:    convert,
	}
	res, convErr := s.runBoundedConversion(ctx, key, func(workerCtx context.Context) (pageConvertResult, error) {
		pngBytes, w, h, err := s.convertArchivePage(workerCtx, fileSnap, revSnap, pageNumber, ordinal, srcCodec, preflightBudget)
		if err != nil {
			return pageConvertResult{}, err
		}
		return pageConvertResult{data: pngBytes, width: w, height: h}, nil
	})
	if convErr != nil {
		return nil, convErr
	}
	w, h := res.width, res.height
	return &app.PageStream{
		AssetID:    fileSnap.AssetID,
		PageNumber: pageNumber,
		FileName:   selected.Entry.Name,
		MediaType:  tobitenimage.CodecPNG.ContentType(),
		Width:      &w,
		Height:     &h,
		SizeBytes:  int64(len(res.data)),
		ETag:       etag,
		Converted:  true,
		Body:       io.NopCloser(bytes.NewReader(res.data)),
	}, nil
}

func (s *PageService) convertArchivePage(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	expectedRev ArchiveRevision,
	pageNumber int,
	ordinal int,
	srcCodec string,
	preflightLimit int64,
) ([]byte, int, int, error) {
	revSnap := expectedRev
	stream, err := s.archiveOpener.OpenMember(ctx, file, OpenMemberRequest{
		Ordinal:          ordinal,
		ExpectedRevision: &revSnap,
	})
	if err != nil {
		return nil, 0, 0, classifyArchiveOpenerError(err)
	}
	closeStream := true
	defer func() {
		if closeStream {
			_ = stream.Close()
		}
	}()

	tracker := &archiveReadErrTracker{r: stream}
	pngBytes, w, h, convErr := s.convertPageToPNG(ctx, tracker, srcCodec, preflightLimit)
	closeErr := stream.Close()
	closeStream = false

	if readErr := tracker.Err(); readErr != nil {
		return nil, 0, 0, errors.Join(classifyArchiveReadError(ctx, pageNumber, readErr), closeErr)
	}
	if convErr != nil {
		return nil, 0, 0, errors.Join(convErr, closeErr)
	}
	if closeErr != nil {
		return nil, 0, 0, classifyArchiveOpenerError(closeErr)
	}
	return pngBytes, w, h, nil
}

func usesArchiveOpener(format domain.MediaFormat) bool {
	return format == domain.MediaFormatCBR || format == domain.MediaFormatCB7
}

func visibleArchivePages(pages []ArchivePage) []ArchivePage {
	out := make([]ArchivePage, 0, len(pages))
	for _, p := range pages {
		if !p.Suppressed {
			out = append(out, p)
		}
	}
	return out
}

func cloneAuthorizedAssetFile(file *storage.AuthorizedAssetFile) *storage.AuthorizedAssetFile {
	if file == nil {
		return nil
	}
	out := *file
	out.RootPathBytes = slices.Clone(file.RootPathBytes)
	out.RelPathBytes = slices.Clone(file.RelPathBytes)
	out.SuppressedPages = slices.Clone(file.SuppressedPages)
	if file.MissingSince != nil {
		t := *file.MissingSince
		out.MissingSince = &t
	}
	if file.RetiredAt != nil {
		t := *file.RetiredAt
		out.RetiredAt = &t
	}
	return &out
}

func classifyArchiveOpenerError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, app.ErrUnauthorized),
		errors.Is(err, app.ErrForbidden),
		errors.Is(err, app.ErrInvalidInput),
		errors.Is(err, app.ErrUnsupportedMediaType),
		errors.Is(err, app.ErrConflict),
		errors.Is(err, app.ErrTooManyRequests),
		errors.Is(err, app.ErrNotImplemented),
		errors.Is(err, app.ErrServiceBusy),
		errors.Is(err, app.ErrNotFound):
		return err
	case errors.Is(err, container.ErrDecoderBusy),
		errors.Is(err, extractcache.ErrQueueFull),
		errors.Is(err, extractcache.ErrWaitTimeout),
		errors.Is(err, extractcache.ErrCapacity),
		errors.Is(err, extractcache.ErrShutdown),
		errors.Is(err, extractcache.ErrNotRunning):
		return fmt.Errorf("%w: %w", app.ErrServiceBusy, err)
	case errors.Is(err, ErrArchiveStale),
		errors.Is(err, extractcache.ErrStaleSource),
		errors.Is(err, ErrArchivePageSuppressed),
		errors.Is(err, ErrArchiveFormatMismatch),
		errors.Is(err, container.ErrCorrupt),
		errors.Is(err, container.ErrUnknownFormat),
		errors.Is(err, container.ErrEncrypted),
		errors.Is(err, container.ErrUnsupported),
		errors.Is(err, container.ErrEntryNotFound),
		errors.Is(err, container.ErrExtractionLimit),
		errors.Is(err, extractcache.ErrExtractionLimit),
		errors.Is(err, extractcache.ErrInvalidMemberIndex),
		errors.Is(err, extractcache.ErrInvalidRevision),
		errors.Is(err, extractcache.ErrCacheMiss),
		errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("%w: %w", app.ErrNotFound, err)
	default:
		return err
	}
}

func classifyArchiveReadError(ctx context.Context, pageNumber int, err error) error {
	if ctx != nil && ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	classified := classifyArchiveOpenerError(err)
	if errors.Is(classified, app.ErrServiceBusy) ||
		errors.Is(classified, app.ErrNotFound) ||
		errors.Is(classified, app.ErrInvalidInput) ||
		errors.Is(classified, app.ErrUnsupportedMediaType) ||
		errors.Is(classified, context.Canceled) ||
		errors.Is(classified, context.DeadlineExceeded) {
		return classified
	}
	return fmt.Errorf("%w: read page %d: %w", app.ErrNotFound, pageNumber, err)
}

func (s *PageService) convertVolumePageFromDisk(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	pageNumber int,
	srcCodec string,
	preflightLimit int64,
) ([]byte, int, int, error) {
	f, cr, _, err := s.openVerifiedArchive(ctx, file)
	if err != nil {
		return nil, 0, 0, err
	}
	defer func() {
		_ = cr.Close()
		_ = f.Close()
	}()
	pages := cr.Pages()
	if pageNumber < 1 || pageNumber > len(pages) {
		return nil, 0, 0, app.ErrNotFound
	}
	rc, err := cr.Open(pages[pageNumber-1].Index)
	if err != nil {
		return nil, 0, 0, classifyPageArchiveError(err)
	}
	defer func() { _ = rc.Close() }()
	return s.convertPageToPNG(ctx, rc, srcCodec, preflightLimit)
}

func (s *PageService) selectAuthorizedAsset(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
) (*storage.AuthorizedAssetFile, error) {
	if s == nil || s.readTx == nil {
		return nil, errors.New("page service read transactor is not initialized")
	}
	var file *storage.AuthorizedAssetFile
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo, err := requireCatalogueRepo(tx)
		if err != nil {
			return err
		}
		file, err = catRepo.SelectPreferredAssetFileForVolume(ctx, catalogueReadScope(principal), volumeID)
		return mapServiceError(err)
	})
	if err != nil {
		return nil, err
	}
	if file == nil {
		return nil, app.ErrNotFound
	}
	return file, nil
}

// OpenVolumeFile resolves the authorized selected asset for volumeID (ADR-0018 S5),
// verifies the file is available and unchanged on disk, and returns a seekable
// raw-byte stream for full-file and HTTP Range delivery. File downloads never mutate
// reading progress (KOMGA-ADAPTER §6, §7, ADR-0009).
func (s *PageService) OpenVolumeFile(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
) (*app.FileStream, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if strings.TrimSpace(volumeID) == "" {
		return nil, fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	file, err := s.selectAuthorizedAsset(ctx, principal, volumeID)
	if err != nil {
		return nil, err
	}

	if file.Format == domain.MediaFormatPDF {
		return s.openPDFVolumeFile(ctx, file)
	}

	f, size, modTime, err := s.openVerifiedFile(ctx, file)
	if err != nil {
		return nil, err
	}

	var content io.ReadSeekCloser
	if rsc, ok := f.(io.ReadSeekCloser); ok {
		content = rsc
	} else {
		content = &sectionReadSeekCloser{
			SectionReader: io.NewSectionReader(f, 0, size),
			closer:        f,
		}
	}

	return &app.FileStream{
		AssetID:   file.AssetID,
		FileName:  baseDisplayName(file.RelPathDisplay),
		MediaType: containerFormatMediaType(file.Format),
		SizeBytes: size,
		ModTime:   modTime,
		ETag:      computeFileETag(file, size, modTime),
		Content:   content,
	}, nil
}

func (s *PageService) openPDFVolumeFile(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (*app.FileStream, error) {
	if s.archiveOpener == nil {
		return nil, fmt.Errorf("%w: %w: pdf opener not configured", app.ErrNotFound, container.ErrUnsupported)
	}
	f, verified, err := s.archiveOpener.OpenVerifiedPDFFile(ctx, file)
	if err != nil {
		return nil, classifyPDFServiceError(ctx, err)
	}
	var content io.ReadSeekCloser
	if rsc, ok := f.(io.ReadSeekCloser); ok {
		content = rsc
	} else {
		content = &sectionReadSeekCloser{
			SectionReader: io.NewSectionReader(f, 0, verified.Revision.Size),
			closer:        f,
		}
	}
	return &app.FileStream{
		AssetID:   file.AssetID,
		FileName:  baseDisplayName(file.RelPathDisplay),
		MediaType: containerFormatMediaType(file.Format),
		SizeBytes: verified.Revision.Size,
		ModTime:   verified.Revision.ModTime,
		ETag:      computePDFFileETag(file.AssetID, verified.Revision, verified.ExtractKey),
		Content:   content,
	}, nil
}

func (s *PageService) openVerifiedFile(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (PageReadAtCloser, int64, time.Time, error) {
	if file.RetiredAt != nil || file.MissingSince != nil {
		return nil, 0, time.Time{}, app.ErrNotFound
	}
	if domain.LibraryRootState(file.RootState) != domain.LibraryRootStateOnline {
		return nil, 0, time.Time{}, fmt.Errorf("%w: library root is offline", app.ErrServiceBusy)
	}

	joined, err := paths.JoinRootRelative(file.RootPathBytes, file.RelPathBytes)
	if err != nil {
		return nil, 0, time.Time{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}

	f, err := s.openFile(ctx, joined)
	if err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return nil, 0, time.Time{}, err
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, time.Time{}, app.ErrNotFound
		}
		return nil, 0, time.Time{}, fmt.Errorf("%w: open archive: %v", app.ErrNotFound, err)
	}

	size := file.FileSize
	var modTime time.Time
	if statable, ok := f.(pageStatReadAtCloser); ok {
		info, statErr := statable.Stat()
		if statErr != nil || !info.Mode().IsRegular() {
			_ = f.Close()
			return nil, 0, time.Time{}, app.ErrNotFound
		}
		size = info.Size()
		modTime = info.ModTime()
	}

	if file.DigestKind == domain.DigestKindXXH364Partial && strings.TrimSpace(file.Digest) != "" {
		digest, fpErr := scanner.PartialFingerprint(f, size)
		if fpErr != nil {
			_ = f.Close()
			if ctx.Err() != nil {
				return nil, 0, time.Time{}, ctx.Err()
			}
			return nil, 0, time.Time{}, app.ErrNotFound
		}
		if digest != file.Digest {
			_ = f.Close()
			return nil, 0, time.Time{}, fmt.Errorf("%w: archive digest changed", app.ErrNotFound)
		}
	}

	return f, size, modTime, nil
}

func (s *PageService) openVerifiedArchive(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (PageReadAtCloser, container.ContainerReader, time.Time, error) {
	f, size, modTime, err := s.openVerifiedFile(ctx, file)
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	cr, err := s.formats.Open(f, size)
	if err != nil {
		_ = f.Close()
		return nil, nil, time.Time{}, classifyPageArchiveError(err)
	}
	return f, cr, modTime, nil
}

func (s *PageService) convertPageToPNG(
	ctx context.Context,
	r io.Reader,
	codec string,
	preflightLimit int64,
) ([]byte, int, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}
	pr := &pagePreflightReader{r: r, remaining: preflightLimit}
	cfg, err := decodePageConfig(codec, pr)
	if pr.exceeded || errors.Is(err, tobitenimage.ErrPreflightLimitExceeded) {
		return nil, 0, 0, fmt.Errorf("%w: page header exceeds limit", app.ErrUnsupportedMediaType)
	}
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
		return nil, 0, 0, fmt.Errorf("%w: unreadable %s image", app.ErrUnsupportedMediaType, codec)
	}
	if tobitenimage.ExceedsPixelLimit(cfg.Width, cfg.Height, s.maxPixels) {
		return nil, 0, 0, fmt.Errorf("%w: page dimensions %dx%d exceed limit", app.ErrUnsupportedMediaType, cfg.Width, cfg.Height)
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}

	full := io.MultiReader(bytes.NewReader(pr.buf.Bytes()), r)
	img, err := decodePageImage(codec, full)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("%w: decode %s image: %v", app.ErrUnsupportedMediaType, codec, err)
	}
	bounds := img.Bounds()
	if bounds.Dx() <= 0 || bounds.Dy() <= 0 {
		return nil, 0, 0, fmt.Errorf("%w: empty decoded image bounds", app.ErrUnsupportedMediaType)
	}
	if tobitenimage.ExceedsPixelLimit(bounds.Dx(), bounds.Dy(), s.maxPixels) {
		return nil, 0, 0, fmt.Errorf("%w: decoded dimensions exceed limit", app.ErrUnsupportedMediaType)
	}

	var out bytes.Buffer
	if err := png.Encode(&out, img); err != nil {
		return nil, 0, 0, fmt.Errorf("encode png page: %w", err)
	}
	return out.Bytes(), bounds.Dx(), bounds.Dy(), nil
}

type pageStreamBody struct {
	r  io.Reader
	rc io.Closer
	cr io.Closer
	f  io.Closer
}

func (b *pageStreamBody) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

func (b *pageStreamBody) Close() error {
	var firstErr error
	if b.rc != nil {
		firstErr = b.rc.Close()
		b.rc = nil
	}
	if b.cr != nil {
		if err := b.cr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		b.cr = nil
	}
	if b.f != nil {
		if err := b.f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		b.f = nil
	}
	return firstErr
}

// archivePageStreamBody wraps an immutable replay reader and a concurrency-safe
// ArchiveMemberStream without mutating struct fields during Close.
type archivePageStreamBody struct {
	r      io.Reader
	stream *ArchiveMemberStream
}

func (b *archivePageStreamBody) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

func (b *archivePageStreamBody) Close() error {
	if b == nil || b.stream == nil {
		return nil
	}
	return b.stream.Close()
}

// archiveReadErrTracker records the first non-EOF error returned directly by
// an admitted member reader before image helpers can format or reclassify it.
type archiveReadErrTracker struct {
	r   io.Reader
	mu  sync.Mutex
	err error
}

func (t *archiveReadErrTracker) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		t.mu.Lock()
		if t.err == nil {
			t.err = err
		}
		t.mu.Unlock()
	}
	return n, err
}

func (t *archiveReadErrTracker) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

type pagePreflightReader struct {
	r         io.Reader
	buf       bytes.Buffer
	remaining int64
	exceeded  bool
}

func (pr *pagePreflightReader) Read(dst []byte) (int, error) {
	if pr.remaining <= 0 {
		pr.exceeded = true
		return 0, tobitenimage.ErrPreflightLimitExceeded
	}
	if int64(len(dst)) > pr.remaining {
		dst = dst[:pr.remaining]
	}
	n, err := pr.r.Read(dst)
	if n > 0 {
		pr.buf.Write(dst[:n])
		pr.remaining -= int64(n)
	}
	return n, err
}

func probePageDimensions(r io.Reader, codec string, maxPreflightBytes int64) (stdimage.Config, error) {
	pr := &pagePreflightReader{r: r, remaining: tobitenimage.EffectivePreflightBytes(maxPreflightBytes)}
	return decodePageConfig(codec, pr)
}

func probePageDimensionsReplay(r io.Reader, codec string, maxPreflightBytes int64) (stdimage.Config, io.Reader, error) {
	pr := &pagePreflightReader{r: r, remaining: tobitenimage.EffectivePreflightBytes(maxPreflightBytes)}
	cfg, err := decodePageConfig(codec, pr)
	return cfg, io.MultiReader(bytes.NewReader(pr.buf.Bytes()), r), err
}

func canDecodePageCodec(codec string) bool {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "jpeg", "jpg", "jpe", "png", "webp", "gif", "bmp", "tiff", "tif":
		return true
	default:
		return false
	}
}

func decodePageConfig(codec string, r io.Reader) (stdimage.Config, error) {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "jpeg", "jpg", "jpe":
		return jpeg.DecodeConfig(r)
	case "png":
		return png.DecodeConfig(r)
	case "webp":
		return webp.DecodeConfig(r)
	case "gif":
		return gif.DecodeConfig(r)
	case "bmp":
		return bmp.DecodeConfig(r)
	case "tiff", "tif":
		return tiff.DecodeConfig(r)
	default:
		return stdimage.Config{}, tobitenimage.ErrUnsupportedFormat
	}
}

func decodePageImage(codec string, r io.Reader) (stdimage.Image, error) {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "jpeg", "jpg", "jpe":
		return jpeg.Decode(r)
	case "png":
		return png.Decode(r)
	case "webp":
		return webp.Decode(r)
	case "gif":
		return gif.Decode(r)
	case "bmp":
		return bmp.Decode(r)
	case "tiff", "tif":
		return tiff.Decode(r)
	default:
		return nil, tobitenimage.ErrUnsupportedFormat
	}
}

func pageMediaType(codec string) string {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "jpeg", "jpg", "jpe":
		return "image/jpeg"
	case "png":
		return "image/png"
	case "gif":
		return "image/gif"
	case "webp":
		return "image/webp"
	case "bmp":
		return "image/bmp"
	case "tiff", "tif":
		return "image/tiff"
	case "jxl":
		return "image/jxl"
	case "avif":
		return "image/avif"
	default:
		return "application/octet-stream"
	}
}

func classifyPageArchiveError(err error) error {
	switch {
	case errors.Is(err, container.ErrCorrupt),
		errors.Is(err, container.ErrUnknownFormat),
		errors.Is(err, container.ErrEncrypted),
		errors.Is(err, container.ErrUnsupported),
		errors.Is(err, container.ErrEntryNotFound):
		return fmt.Errorf("%w: %v", app.ErrNotFound, err)
	default:
		return err
	}
}

type sectionReadSeekCloser struct {
	*io.SectionReader
	closer io.Closer
}

func (s *sectionReadSeekCloser) Close() error {
	if s.closer != nil {
		err := s.closer.Close()
		s.closer = nil
		return err
	}
	return nil
}

func baseDisplayName(relPath string) string {
	idx := max(strings.LastIndexByte(relPath, '/'), strings.LastIndexByte(relPath, '\\'))
	if idx >= 0 {
		return relPath[idx+1:]
	}
	return relPath
}

func containerFormatMediaType(format domain.MediaFormat) string {
	switch format {
	case domain.MediaFormatCBZ:
		return "application/zip"
	case domain.MediaFormatCBR:
		return "application/x-rar-compressed"
	case domain.MediaFormatCB7:
		return "application/x-7z-compressed"
	case domain.MediaFormatEPUB:
		return "application/epub+zip"
	case domain.MediaFormatPDF:
		return "application/pdf"
	default:
		return "application/octet-stream"
	}
}

func computeFileETag(file *storage.AuthorizedAssetFile, size int64, modTime time.Time) string {
	h := sha256.New()
	writePageETagField(h, "file")
	writePageETagField(h, file.AssetID)
	writePageETagField(h, string(file.DigestKind))
	writePageETagField(h, file.Digest)
	writePageETagField(h, strconv.FormatInt(size, 10))
	writePageETagField(h, modTime.UTC().Format(time.RFC3339Nano))
	// Emit a weak validator (RFC 9110 §8.8.1) because openVerifiedFile does not verify
	// a full-file content digest on every download request.
	return fmt.Sprintf(`W/"%x"`, h.Sum(nil))
}

func computePDFFileETag(assetID string, rev ArchiveRevision, extractKey extractcache.Key) string {
	h := sha256.New()
	writePageETagField(h, "pdf-file")
	writePageETagField(h, assetID)
	writePageETagField(h, rev.ContainerFormat)
	writePageETagField(h, string(extractKey))
	writePageETagField(h, strconv.FormatInt(rev.ExtractRevision.Size, 10))
	writePageETagField(h, rev.ExtractRevision.Digest.String())
	return fmt.Sprintf(`"%x"`, h.Sum(nil))
}

func computePDFPageETag(assetID string, verified VerifiedPDFRevision, ordinal int, req pdf.RenderRequest) string {
	h := sha256.New()
	writePageETagField(h, "pdf-page")
	writePageETagField(h, assetID)
	writePageETagField(h, verified.Revision.ContainerFormat)
	writePageETagField(h, string(verified.ExtractKey))
	writePageETagField(h, strconv.FormatInt(verified.Revision.ExtractRevision.Size, 10))
	writePageETagField(h, verified.Revision.ExtractRevision.Digest.String())
	writePageETagField(h, strconv.Itoa(ordinal))
	writePageETagField(h, string(req.Format))
	writePageETagField(h, strconv.Itoa(req.MaxWidth))
	writePageETagField(h, strconv.Itoa(req.MaxHeight))
	writePageETagField(h, strconv.Itoa(req.Quality))
	return fmt.Sprintf(`"%x"`, h.Sum(nil))
}

func computeArchivePageETag(assetID string, rev ArchiveRevision, extractKey extractcache.Key, ordinal int, convert string) string {
	h := sha256.New()
	writePageETagField(h, "archive-page")
	writePageETagField(h, assetID)
	writePageETagField(h, rev.ContainerFormat)
	writePageETagField(h, string(extractKey))
	writePageETagField(h, strconv.FormatInt(rev.ExtractRevision.Size, 10))
	writePageETagField(h, rev.ExtractRevision.Digest.String())
	writePageETagField(h, strconv.Itoa(ordinal))
	writePageETagField(h, convert)
	return fmt.Sprintf(`"%x"`, h.Sum(nil))
}

func computePageETag(file *storage.AuthorizedAssetFile, pageNumber int, convert string, modTime time.Time) string {
	h := sha256.New()
	writePageETagField(h, "page")
	writePageETagField(h, file.AssetID)
	writePageETagField(h, string(file.DigestKind))
	writePageETagField(h, file.Digest)
	if strings.TrimSpace(file.Digest) == "" {
		writePageETagField(h, strconv.FormatInt(file.FileSize, 10))
		writePageETagField(h, modTime.UTC().Format(time.RFC3339Nano))
	}
	writePageETagField(h, strconv.Itoa(pageNumber))
	writePageETagField(h, convert)
	return fmt.Sprintf(`"%x"`, h.Sum(nil))
}

func writePageETagField(h io.Writer, val string) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(val)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(val))
}

func etagMatchesIfNoneMatch(headerVal, etag string) bool {
	if strings.TrimSpace(headerVal) == "" || strings.TrimSpace(etag) == "" {
		return false
	}
	target := strings.TrimPrefix(strings.TrimSpace(etag), "W/")
	for part := range strings.SplitSeq(headerVal, ",") {
		cand := strings.TrimSpace(part)
		if cand == "*" {
			return true
		}
		if strings.TrimPrefix(cand, "W/") == target {
			return true
		}
	}
	return false
}
