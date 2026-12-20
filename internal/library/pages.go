package library

import (
	"bytes"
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
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/image/bmp"
	"golang.org/x/image/tiff"
	"golang.org/x/image/webp"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ app.PageService = (*PageService)(nil)

// PageReadAtCloser is the read-only random-access handle used to open archives for page streaming.
type PageReadAtCloser interface {
	io.ReaderAt
	io.Closer
}

type pageStatReadAtCloser interface {
	Stat() (os.FileInfo, error)
}

// PageServiceOptions configures optional dependencies for PageService.
type PageServiceOptions struct {
	Formats           *container.FormatRegistry
	OpenFile          func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
	MaxPixels         int64
	MaxPreflightBytes int64
}

// PageService implements app.PageService with authorized asset selection and
// zero-temp-file streaming (ADR-0006 §5, ADR-0009, ADR-0018 S5).
type PageService struct {
	readTx            storage.ReadTransactor
	formats           *container.FormatRegistry
	openFile          func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
	maxPixels         int64
	maxPreflightBytes int64
}

// NewPageService constructs a PageService backed by readTx and opts.
func NewPageService(readTx storage.ReadTransactor, opts PageServiceOptions) (*PageService, error) {
	if readTx == nil {
		return nil, errors.New("page service read transactor cannot be nil")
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
	return &PageService{
		readTx:            readTx,
		formats:           formats,
		openFile:          openFn,
		maxPixels:         maxPixels,
		maxPreflightBytes: maxPreflight,
	}, nil
}

// ListVolumePages resolves the authorized selected asset for volumeID (ADR-0018 S5)
// and returns its 1-based page manifest in natural reading order.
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

	f, cr, _, err := s.openVerifiedArchive(ctx, file)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = cr.Close()
		_ = f.Close()
	}()

	pages := cr.Pages()
	out := make([]app.PageEntry, len(pages))
	for i, entry := range pages {
		codec := container.PageCodec(entry.NameBytes)
		var w, h *int
		if canDecodePageCodec(codec) {
			if rc, openErr := cr.Open(entry.Index); openErr == nil {
				cfg, cfgErr := probePageDimensions(rc, codec, s.maxPreflightBytes)
				_ = rc.Close()
				if cfgErr == nil && cfg.Width > 0 && cfg.Height > 0 {
					width, height := cfg.Width, cfg.Height
					w, h = &width, &height
				}
			}
		}
		out[i] = app.PageEntry{
			Number:    i + 1,
			FileName:  entry.Name,
			MediaType: pageMediaType(codec),
			Width:     w,
			Height:    h,
			SizeBytes: entry.Size,
		}
	}
	return out, nil
}

// OpenVolumePage resolves the authorized selected asset for volumeID (ADR-0018 S5),
// locates 1-based pageNumber, and streams bytes as stored unless opts.Convert requests PNG conversion.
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

	etag := computePageETag(file, pageNumber, convert, modTime)
	if etagMatchesIfNoneMatch(opts.IfNoneMatch, etag) {
		closeAll()
		return &app.PageStream{
			AssetID:     file.AssetID,
			PageNumber:  pageNumber,
			FileName:    entry.Name,
			ETag:        etag,
			NotModified: true,
		}, nil
	}

	stream, err := s.buildPageStream(ctx, file, entry, pageNumber, convert, etag, f, cr)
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
	etag string,
	f PageReadAtCloser,
	cr container.ContainerReader,
) (*app.PageStream, error) {
	rc, err := cr.Open(entry.Index)
	if err != nil {
		return nil, classifyPageArchiveError(err)
	}

	preflightBudget := tobitenimage.EffectivePreflightBytes(s.maxPreflightBytes)
	sniffed, replay, sniffErr := tobitenimage.SniffReaderBounded(rc, preflightBudget)
	if sniffErr != nil && !errors.Is(sniffErr, tobitenimage.ErrPreflightLimitExceeded) {
		_ = rc.Close()
		return nil, fmt.Errorf("%w: read page %d: %v", app.ErrNotFound, pageNumber, sniffErr)
	}
	if replay == nil {
		replay = rc
	}

	extCodec := container.PageCodec(entry.NameBytes)
	srcCodec := string(sniffed)
	if srcCodec == "" {
		srcCodec = extCodec
	}
	mediaType := pageMediaType(srcCodec)

	// Convert to PNG when explicitly requested and the stored format is not already PNG.
	if convert == string(tobitenimage.CodecPNG) && !strings.EqualFold(srcCodec, string(tobitenimage.CodecPNG)) {
		if !canDecodePageCodec(srcCodec) {
			_ = rc.Close()
			return nil, fmt.Errorf("%w: cannot convert %s to png", app.ErrUnsupportedMediaType, srcCodec)
		}
		pngBytes, w, h, convErr := s.convertPageToPNG(ctx, replay, srcCodec, preflightBudget)
		_ = rc.Close()
		if convErr != nil {
			return nil, convErr
		}
		_ = cr.Close()
		_ = f.Close()
		return &app.PageStream{
			AssetID:    file.AssetID,
			PageNumber: pageNumber,
			FileName:   entry.Name,
			MediaType:  tobitenimage.CodecPNG.ContentType(),
			Width:      &w,
			Height:     &h,
			SizeBytes:  int64(len(pngBytes)),
			ETag:       etag,
			Converted:  true,
			Body:       io.NopCloser(bytes.NewReader(pngBytes)),
		}, nil
	}

	// Stream bytes as stored; probe dimensions using a bounded replay prefix so bytes remain untouched.
	var w, h *int
	streamReader := replay
	if canDecodePageCodec(srcCodec) {
		cfg, peekedReader, cfgErr := probePageDimensionsReplay(replay, srcCodec, preflightBudget)
		streamReader = peekedReader
		if cfgErr == nil && cfg.Width > 0 && cfg.Height > 0 {
			width, height := cfg.Width, cfg.Height
			w, h = &width, &height
		}
	}

	return &app.PageStream{
		AssetID:    file.AssetID,
		PageNumber: pageNumber,
		FileName:   entry.Name,
		MediaType:  mediaType,
		Width:      w,
		Height:     h,
		SizeBytes:  entry.Size,
		ETag:       etag,
		Converted:  false,
		Body: &pageStreamBody{
			r:  streamReader,
			rc: rc,
			cr: cr,
			f:  f,
		},
	}, nil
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

func (s *PageService) openVerifiedArchive(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (PageReadAtCloser, container.ContainerReader, time.Time, error) {
	if file.RetiredAt != nil || file.MissingSince != nil {
		return nil, nil, time.Time{}, app.ErrNotFound
	}
	if domain.LibraryRootState(file.RootState) != domain.LibraryRootStateOnline {
		return nil, nil, time.Time{}, fmt.Errorf("%w: library root is offline", app.ErrServiceBusy)
	}

	joined, err := paths.JoinRootRelative(file.RootPathBytes, file.RelPathBytes)
	if err != nil {
		return nil, nil, time.Time{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}

	f, err := s.openFile(ctx, joined)
	if err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return nil, nil, time.Time{}, err
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, time.Time{}, app.ErrNotFound
		}
		return nil, nil, time.Time{}, fmt.Errorf("%w: open archive: %v", app.ErrNotFound, err)
	}

	size := file.FileSize
	var modTime time.Time
	if statable, ok := f.(pageStatReadAtCloser); ok {
		info, statErr := statable.Stat()
		if statErr != nil || !info.Mode().IsRegular() {
			_ = f.Close()
			return nil, nil, time.Time{}, app.ErrNotFound
		}
		size = info.Size()
		modTime = info.ModTime()
	}

	if file.DigestKind == domain.DigestKindXXH364Partial && strings.TrimSpace(file.Digest) != "" {
		digest, fpErr := scanner.PartialFingerprint(f, size)
		if fpErr != nil {
			_ = f.Close()
			if ctx.Err() != nil {
				return nil, nil, time.Time{}, ctx.Err()
			}
			return nil, nil, time.Time{}, app.ErrNotFound
		}
		if digest != file.Digest {
			_ = f.Close()
			return nil, nil, time.Time{}, fmt.Errorf("%w: archive digest changed", app.ErrNotFound)
		}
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
		if err := b.rc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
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
