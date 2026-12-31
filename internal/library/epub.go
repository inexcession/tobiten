package library

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/metadata/opf"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ app.EPUBService = (*EPUBService)(nil)

// EPUBServiceOptions configures optional dependencies for EPUBService.
type EPUBServiceOptions struct {
	OpenFile func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
}

// EPUBService implements app.EPUBService with repository-layer SERVER-label
// authorization, source-revision verification, manifest-allowlisted resource
// resolution, and zero-temp-file streaming (ADR-0006 §5, ADR-0009).
type EPUBService struct {
	readTx   storage.ReadTransactor
	openFile func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
}

// NewEPUBService constructs an EPUBService backed by readTx and opts.
func NewEPUBService(readTx storage.ReadTransactor, opts EPUBServiceOptions) (*EPUBService, error) {
	if readTx == nil {
		return nil, errors.New("epub service read transactor cannot be nil")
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
	return &EPUBService{
		readTx:   readTx,
		openFile: openFn,
	}, nil
}

func (s *EPUBService) selectAuthorizedEPUB(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
) (*storage.AuthorizedAssetFile, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if strings.TrimSpace(volumeID) == "" {
		return nil, fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	if s == nil || s.readTx == nil {
		return nil, errors.New("epub service read transactor is not initialized")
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
	if file.Format != domain.MediaFormatEPUB {
		return nil, fmt.Errorf("%w: volume %q selected asset is %s, not EPUB", app.ErrUnsupportedMediaType, volumeID, file.Format)
	}
	return file, nil
}

func (s *EPUBService) openVerifiedEPUB(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (PageReadAtCloser, *epub.Reader, int64, time.Time, error) {
	if file.RetiredAt != nil || file.MissingSince != nil {
		return nil, nil, 0, time.Time{}, app.ErrNotFound
	}
	if domain.LibraryRootState(file.RootState) != domain.LibraryRootStateOnline {
		return nil, nil, 0, time.Time{}, fmt.Errorf("%w: library root is offline", app.ErrServiceBusy)
	}
	joined, err := paths.JoinRootRelative(file.RootPathBytes, file.RelPathBytes)
	if err != nil {
		return nil, nil, 0, time.Time{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}
	f, err := s.openFile(ctx, joined)
	if err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return nil, nil, 0, time.Time{}, err
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, 0, time.Time{}, app.ErrNotFound
		}
		return nil, nil, 0, time.Time{}, fmt.Errorf("%w: unable to open epub asset", app.ErrNotFound)
	}

	closeFail := func(retErr error) (PageReadAtCloser, *epub.Reader, int64, time.Time, error) {
		_ = f.Close()
		return nil, nil, 0, time.Time{}, retErr
	}

	size := file.FileSize
	var (
		modTime time.Time
		hasStat bool
	)
	if st, ok := f.(pageStatReadAtCloser); ok {
		info, statErr := st.Stat()
		if statErr != nil || !info.Mode().IsRegular() || info.Size() != file.FileSize {
			return closeFail(app.ErrNotFound)
		}
		size = info.Size()
		modTime = info.ModTime()
		hasStat = true
	}

	if file.DigestKind == domain.DigestKindXXH364Partial && strings.TrimSpace(file.Digest) != "" {
		digest, fpErr := scanner.PartialFingerprint(f, size)
		if fpErr != nil || digest != file.Digest {
			return closeFail(app.ErrNotFound)
		}
	}

	er, err := epub.NewReader(f, size)
	if err != nil {
		return closeFail(classifyEPUBError(err))
	}
	if hasStat {
		if st, ok := f.(pageStatReadAtCloser); ok {
			info, statErr := st.Stat()
			if statErr != nil || info.Size() != size || !info.ModTime().Equal(modTime) {
				_ = er.Close()
				return closeFail(app.ErrNotFound)
			}
		}
	}
	return f, er, size, modTime, nil
}

// EPUBSpineAnchor describes one verified EPUB spine entry path and linearity.
type EPUBSpineAnchor struct {
	Path   string
	Href   string
	Linear bool
}

// EPUBSpineMetadata holds verified spine entries bound to one authorized EPUB revision.
type EPUBSpineMetadata struct {
	AssetID    string
	DigestKind domain.DigestKind
	Digest     string
	Items      []EPUBSpineAnchor
}

// EPUBSpineResolver loads verified spine anchors for an authorized EPUB asset file.
type EPUBSpineResolver interface {
	LoadVerifiedSpine(ctx context.Context, file *storage.AuthorizedAssetFile) (*EPUBSpineMetadata, error)
}

var _ EPUBSpineResolver = (*EPUBService)(nil)

// LoadVerifiedSpine opens and source-verifies file, reads its OPF spine items,
// and closes the archive handle before returning.
func (s *EPUBService) LoadVerifiedSpine(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
) (*EPUBSpineMetadata, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if file == nil {
		return nil, app.ErrNotFound
	}
	if file.Format != domain.MediaFormatEPUB {
		return nil, fmt.Errorf("%w: volume %q selected asset is %s, not EPUB", app.ErrUnsupportedMediaType, file.VolumeID, file.Format)
	}
	f, er, _, _, err := s.openVerifiedEPUB(ctx, file)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = er.Close()
		_ = f.Close()
	}()

	spine := er.Spine()
	if len(spine.Items) == 0 {
		return nil, fmt.Errorf("%w: epub has empty spine", app.ErrNotFound)
	}
	items := make([]EPUBSpineAnchor, len(spine.Items))
	for i, si := range spine.Items {
		items[i] = EPUBSpineAnchor{
			Path:   si.Path,
			Href:   si.Href,
			Linear: si.Linear,
		}
	}
	return &EPUBSpineMetadata{
		AssetID:    file.AssetID,
		DigestKind: file.DigestKind,
		Digest:     file.Digest,
		Items:      items,
	}, nil
}

// GetPublication returns the validated package metadata, manifest, and spine
// for the authorized EPUB volume.
func (s *EPUBService) GetPublication(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
) (*app.EPUBPublication, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := s.selectAuthorizedEPUB(ctx, principal, volumeID)
	if err != nil {
		return nil, err
	}
	f, er, _, _, err := s.openVerifiedEPUB(ctx, file)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = er.Close()
		_ = f.Close()
	}()

	pkg := er.Package()
	return buildEPUBPublication(file, pkg), nil
}

// OpenSpineItem opens the reading-order spine entry at index for the authorized EPUB volume.
func (s *EPUBService) OpenSpineItem(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
	index int,
	opts app.EPUBReadOptions,
) (*app.EPUBResourceStream, error) {
	if index < 0 {
		return nil, fmt.Errorf("%w: spine index must be non-negative", app.ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := s.selectAuthorizedEPUB(ctx, principal, volumeID)
	if err != nil {
		return nil, err
	}
	f, er, size, modTime, err := s.openVerifiedEPUB(ctx, file)
	if err != nil {
		return nil, err
	}

	spine := er.Spine()
	if index >= len(spine.Items) {
		_ = er.Close()
		_ = f.Close()
		return nil, app.ErrNotFound
	}
	item := spine.Items[index]
	entrySize := epubEntrySize(er, item.EntryIndex)
	etag := computeEPUBResourceETag(file, size, modTime, item.Path)
	mediaType := normalizeEPUBMediaType(item.MediaType)

	if etagMatchesIfNoneMatch(opts.IfNoneMatch, etag) {
		_ = er.Close()
		_ = f.Close()
		return &app.EPUBResourceStream{
			AssetID:     file.AssetID,
			Path:        item.Path,
			MediaType:   mediaType,
			SizeBytes:   entrySize,
			ETag:        etag,
			NotModified: true,
		}, nil
	}

	rc, err := er.OpenSpine(index)
	if err != nil {
		_ = er.Close()
		_ = f.Close()
		return nil, classifyEPUBError(err)
	}
	return &app.EPUBResourceStream{
		AssetID:   file.AssetID,
		Path:      item.Path,
		MediaType: mediaType,
		SizeBytes: entrySize,
		ETag:      etag,
		Body:      &epubStreamCloser{rc: rc, reader: er, file: f},
	}, nil
}

// OpenResource resolves ref (relative to basePath when non-empty, or to the OPF
// package / declared manifest path otherwise), verifies the target is listed in
// the OPF manifest, and streams its bytes without reading unlisted archive entries.
func (s *EPUBService) OpenResource(
	ctx context.Context,
	principal *domain.Principal,
	volumeID, basePath, ref string,
	opts app.EPUBReadOptions,
) (*app.EPUBResourceStream, error) {
	if strings.TrimSpace(ref) == "" {
		return nil, fmt.Errorf("%w: resource path is required", app.ErrInvalidInput)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := s.selectAuthorizedEPUB(ctx, principal, volumeID)
	if err != nil {
		return nil, err
	}
	f, er, size, modTime, err := s.openVerifiedEPUB(ctx, file)
	if err != nil {
		return nil, err
	}
	closeFail := func(retErr error) (*app.EPUBResourceStream, error) {
		_ = er.Close()
		_ = f.Close()
		return nil, retErr
	}

	pkg := er.Package()
	manifestByEntry := make(map[int]epub.ManifestItem, len(pkg.Manifest))
	manifestByPath := make(map[string]epub.ManifestItem, len(pkg.Manifest))
	for _, mi := range pkg.Manifest {
		manifestByEntry[mi.EntryIndex] = mi
		manifestByPath[mi.Path] = mi
	}

	var (
		resolved epub.ResolvedResource
		item     epub.ManifestItem
		ok       bool
	)
	if strings.TrimSpace(basePath) == "" {
		// Match an exact declared manifest member path first (including decoded
		// '#' or '?' characters emitted by GET /epub URLs). Unmatched inputs
		// fall through to strict relative URI resolution against the OPF path.
		if direct, found := manifestByPath[ref]; found {
			item = direct
			resolved = epub.ResolvedResource{
				EntryIndex: direct.EntryIndex,
				Path:       direct.Path,
				Size:       epubEntrySize(er, direct.EntryIndex),
			}
			ok = true
		} else {
			resolved, err = er.Resolve(pkg.OPFPath, ref)
			if err != nil {
				return closeFail(classifyEPUBError(err))
			}
			item, ok = manifestByEntry[resolved.EntryIndex]
		}
	} else {
		resolved, err = er.Resolve(basePath, ref)
		if err != nil {
			return closeFail(classifyEPUBError(err))
		}
		item, ok = manifestByEntry[resolved.EntryIndex]
	}
	if !ok {
		return closeFail(app.ErrNotFound)
	}

	etag := computeEPUBResourceETag(file, size, modTime, resolved.Path)
	mediaType := normalizeEPUBMediaType(item.MediaType)
	if etagMatchesIfNoneMatch(opts.IfNoneMatch, etag) {
		_ = er.Close()
		_ = f.Close()
		return &app.EPUBResourceStream{
			AssetID:     file.AssetID,
			Path:        resolved.Path,
			MediaType:   mediaType,
			SizeBytes:   resolved.Size,
			ETag:        etag,
			NotModified: true,
		}, nil
	}

	rc, err := er.Open(resolved.EntryIndex)
	if err != nil {
		return closeFail(classifyEPUBError(err))
	}
	return &app.EPUBResourceStream{
		AssetID:   file.AssetID,
		Path:      resolved.Path,
		MediaType: mediaType,
		SizeBytes: resolved.Size,
		ETag:      etag,
		Body:      &epubStreamCloser{rc: rc, reader: er, file: f},
	}, nil
}

func buildEPUBPublication(file *storage.AuthorizedAssetFile, pkg epub.Package) *app.EPUBPublication {
	titles := make([]string, 0, len(pkg.Metadata.Titles))
	for _, t := range pkg.Metadata.Titles {
		if strings.TrimSpace(t.Value) != "" {
			titles = append(titles, t.Value)
		}
	}
	sc := sidecar.FromOPF(opf.Package{
		Version:          pkg.Version,
		UniqueIdentifier: pkg.UniqueIdentifier,
		Dir:              pkg.Dir,
		Lang:             pkg.Lang,
		Metadata:         pkg.Metadata,
	})
	idents := sc.Volume.ExternalIDs
	if idents == nil {
		idents = map[string]string{}
	}
	langs := slices.Clone(pkg.Metadata.Languages)
	if langs == nil {
		langs = []string{}
	}
	descs := slices.Clone(pkg.Metadata.Descriptions)
	if descs == nil {
		descs = []string{}
	}
	pubs := slices.Clone(pkg.Metadata.Publishers)
	if pubs == nil {
		pubs = []string{}
	}
	subjs := slices.Clone(pkg.Metadata.Subjects)
	if subjs == nil {
		subjs = []string{}
	}

	manifest := make([]app.EPUBManifestItem, len(pkg.Manifest))
	for i, mi := range pkg.Manifest {
		props := slices.Clone(mi.Properties)
		if props == nil {
			props = []string{}
		}
		manifest[i] = app.EPUBManifestItem{
			ID:         mi.ID,
			Href:       mi.Href,
			Path:       mi.Path,
			MediaType:  mi.MediaType,
			Properties: props,
		}
	}

	spine := make([]app.EPUBSpineItem, len(pkg.Spine.Items))
	for i, si := range pkg.Spine.Items {
		props := slices.Clone(si.Properties)
		if props == nil {
			props = []string{}
		}
		spine[i] = app.EPUBSpineItem{
			Index:      i,
			ID:         si.ID,
			IDRef:      si.IDRef,
			Linear:     si.Linear,
			Href:       si.Href,
			Path:       si.Path,
			MediaType:  si.MediaType,
			Properties: props,
		}
	}

	return &app.EPUBPublication{
		AssetID:                  file.AssetID,
		VolumeID:                 file.VolumeID,
		OPFPath:                  pkg.OPFPath,
		Version:                  pkg.Version,
		Language:                 pkg.Lang,
		Dir:                      pkg.Dir,
		PageProgressionDirection: pkg.Spine.PageProgressionDirection,
		Metadata: app.EPUBMetadata{
			Titles:       titles,
			Identifiers:  idents,
			Languages:    langs,
			Descriptions: descs,
			Publishers:   pubs,
			Subjects:     subjs,
		},
		Manifest: manifest,
		Spine:    spine,
	}
}

func epubEntrySize(er *epub.Reader, entryIndex int) int64 {
	for _, e := range er.Entries() {
		if e.Index == entryIndex {
			return e.Size
		}
	}
	return 0
}

func normalizeEPUBMediaType(raw string) string {
	mt := strings.TrimSpace(raw)
	if mt == "" {
		return "application/octet-stream"
	}
	return mt
}

func computeEPUBResourceETag(file *storage.AuthorizedAssetFile, size int64, modTime time.Time, path string) string {
	h := sha256.New()
	writePageETagField(h, "epub")
	writePageETagField(h, file.AssetID)
	writePageETagField(h, string(file.DigestKind))
	writePageETagField(h, file.Digest)
	writePageETagField(h, strconv.FormatInt(size, 10))
	writePageETagField(h, modTime.UTC().Format(time.RFC3339Nano))
	writePageETagField(h, path)
	return fmt.Sprintf(`W/"%x"`, h.Sum(nil))
}

func classifyEPUBError(err error) error {
	switch {
	case errors.Is(err, epub.ErrInvalidResource):
		return fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	case errors.Is(err, epub.ErrResourceNotFound),
		errors.Is(err, container.ErrEntryNotFound),
		errors.Is(err, epub.ErrAmbiguousResource),
		errors.Is(err, epub.ErrUnsupportedEncryption),
		errors.Is(err, epub.ErrUnsupportedRootfile),
		errors.Is(err, epub.ErrLimitExceeded),
		errors.Is(err, epub.ErrInvalidContainer),
		errors.Is(err, epub.ErrInvalidPackage),
		errors.Is(err, container.ErrCorrupt),
		errors.Is(err, container.ErrUnknownFormat),
		errors.Is(err, container.ErrEncrypted),
		errors.Is(err, container.ErrUnsupported):
		return fmt.Errorf("%w: %w", app.ErrNotFound, err)
	default:
		return err
	}
}

type epubStreamCloser struct {
	rc     io.ReadCloser
	reader *epub.Reader
	file   PageReadAtCloser
	once   sync.Once
	err    error
}

func (c *epubStreamCloser) Read(p []byte) (int, error) {
	return c.rc.Read(p)
}

func (c *epubStreamCloser) Close() error {
	c.once.Do(func() {
		var rcErr, rErr, fErr error
		if c.rc != nil {
			rcErr = c.rc.Close()
		}
		if c.reader != nil {
			rErr = c.reader.Close()
		}
		if c.file != nil {
			fErr = c.file.Close()
		}
		c.err = errors.Join(rcErr, rErr, fErr)
	})
	return c.err
}
