package library

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

// Sentinel errors returned by ArchiveOpener. Wrapped sentinels preserve
// upstream error identities from app, container, and extractcache.
var (
	// ErrArchiveOpenerConfig means ArchiveOpener was constructed with missing
	// or invalid required dependencies.
	ErrArchiveOpenerConfig = errors.New("library: invalid archive opener configuration")
	// ErrArchiveUnavailable means the authorized asset is missing or retired.
	ErrArchiveUnavailable = fmt.Errorf("%w: archive unavailable", app.ErrNotFound)
	// ErrArchiveRootOffline means the asset's library root is not online.
	ErrArchiveRootOffline = fmt.Errorf("%w: library root is offline", app.ErrServiceBusy)
	// ErrArchiveStale means the on-disk source no longer matches recorded or
	// previously inspected revision metadata.
	ErrArchiveStale = fmt.Errorf("%w: archive source changed", extractcache.ErrStaleSource)
	// ErrArchiveFormatMismatch means the sniffed container format does not
	// match the authorized asset's recorded format.
	ErrArchiveFormatMismatch = errors.New("library: sniffed archive format does not match asset format")
	// ErrArchivePageSuppressed means the requested member ordinal refers to a
	// suppressed page and must not be decoded or extracted.
	ErrArchivePageSuppressed = errors.New("library: archive page is suppressed")
	// ErrArchiveCacheUnavailable means a solid archive requires an extraction
	// cache service that was not configured on the opener.
	ErrArchiveCacheUnavailable = fmt.Errorf("%w: extraction cache is not configured", container.ErrExtractionRequired)
)

// ArchiveDeliveryMode identifies how an archive member or metadata snapshot
// was served.
type ArchiveDeliveryMode string

const (
	// ArchiveDeliveryDirect reads straight from the source archive under a
	// DecoderLimiter permit.
	ArchiveDeliveryDirect ArchiveDeliveryMode = "direct"
	// ArchiveDeliverySolidCache serves members from the verified extraction
	// cache keyed by the full-source revision.
	ArchiveDeliverySolidCache ArchiveDeliveryMode = "solid_cache"
)

// ArchiveRevision captures the verified identity of one archive source state.
// Direct and solid CBR/CB7 archives always populate ExtractRevision using the
// bounded full-source revision path (reusing a verified XXH3_128_FULL digest
// when recorded). Direct CBZ archives omit extra full-file hashing unless an
// XXH3_128_FULL digest is already recorded.
type ArchiveRevision struct {
	Format             domain.MediaFormat
	ContainerFormat    string
	Size               int64
	PartialDigest      string
	Solid              bool
	HasExtractRevision bool
	ExtractRevision    extractcache.Revision
	HasStat            bool
	ModTime            time.Time

	fileMode os.FileMode
	fileInfo os.FileInfo
}

// IsZero reports whether r has no verified revision fields populated.
func (r ArchiveRevision) IsZero() bool {
	return r.Format == "" && r.ContainerFormat == "" && r.Size == 0 &&
		r.PartialDigest == "" && !r.HasExtractRevision && !r.HasStat
}

// ExtractKey returns the opaque extraction cache key when ExtractRevision is
// populated and valid.
func (r ArchiveRevision) ExtractKey() (extractcache.Key, bool) {
	if !r.HasExtractRevision {
		return "", false
	}
	key, err := r.ExtractRevision.Key()
	if err != nil {
		return "", false
	}
	return key, true
}

// Matches reports whether r and other describe the exact same verified source
// revision, including file stat identity when present on either value.
func (r ArchiveRevision) Matches(other ArchiveRevision) bool {
	if r.Format != other.Format ||
		r.ContainerFormat != other.ContainerFormat ||
		r.Size != other.Size ||
		r.PartialDigest != other.PartialDigest ||
		r.Solid != other.Solid ||
		r.HasExtractRevision != other.HasExtractRevision {
		return false
	}
	if r.HasExtractRevision && r.ExtractRevision != other.ExtractRevision {
		return false
	}
	if r.HasStat || other.HasStat {
		if !r.HasStat || !other.HasStat {
			return false
		}
		if !r.ModTime.Equal(other.ModTime) || r.fileMode != other.fileMode {
			return false
		}
		if r.fileInfo != nil && other.fileInfo != nil && !os.SameFile(r.fileInfo, other.fileInfo) {
			return false
		}
	}
	return true
}

// ArchiveProvenance describes the authorized asset, verified revision, and
// delivery path behind an ArchiveMetadata snapshot or ArchiveMemberStream.
type ArchiveProvenance struct {
	AssetID         string
	VolumeID        string
	LibraryID       string
	LibraryRootID   string
	Format          domain.MediaFormat
	ContainerFormat string
	DeliveryMode    ArchiveDeliveryMode
	SolidArchive    bool
	Revision        ArchiveRevision
	ExtractCacheKey extractcache.Key
}

// ArchivePage maps a natural-order page position to its physical archive
// ordinal and suppression status.
type ArchivePage struct {
	PageIndex  int
	PageNumber int
	Ordinal    int
	Entry      container.Entry
	Suppressed bool
}

// ArchiveMetadata is an independent snapshot of an archive's verified entries,
// page ordering, optional ComicInfo entry, diagnostics, and provenance. It
// retains no open reader, decoder permit, or extraction cache pin.
type ArchiveMetadata struct {
	Provenance   ArchiveProvenance
	Entries      []container.Entry
	Pages        []ArchivePage
	ComicInfo    container.Entry
	HasComicInfo bool
	Diagnostics  container.Diagnostics
}

// Clone returns a deep copy of m whose slices and entry byte buffers do not
// share backing arrays with m.
func (m ArchiveMetadata) Clone() ArchiveMetadata {
	out := ArchiveMetadata{
		Provenance:   m.Provenance,
		Entries:      cloneContainerEntries(m.Entries),
		Pages:        make([]ArchivePage, len(m.Pages)),
		ComicInfo:    m.ComicInfo.Clone(),
		HasComicInfo: m.HasComicInfo,
		Diagnostics: container.Diagnostics{
			ImageCodecs:     slices.Clone(m.Diagnostics.ImageCodecs),
			InvalidUTF8Path: m.Diagnostics.InvalidUTF8Path,
		},
	}
	for i, p := range m.Pages {
		out.Pages[i] = ArchivePage{
			PageIndex:  p.PageIndex,
			PageNumber: p.PageNumber,
			Ordinal:    p.Ordinal,
			Entry:      p.Entry.Clone(),
			Suppressed: p.Suppressed,
		}
	}
	return out
}

// OpenMemberRequest selects one physical archive ordinal to stream, optionally
// pinning the request to a previously inspected ArchiveRevision.
type OpenMemberRequest struct {
	Ordinal          int
	ExpectedRevision *ArchiveRevision
	WaitTimeout      time.Duration
}

// ArchiveMemberStream streams one verified archive member. Close is idempotent
// and concurrency-safe: it waits for in-flight reads to finish, releases the
// underlying decoder permit or cache pin before closing any direct source
// handle, and returns all cleanup errors joined.
type ArchiveMemberStream struct {
	Provenance ArchiveProvenance
	Entry      container.Entry

	rc       io.ReadCloser
	source   io.Closer
	mu       sync.Mutex
	closing  bool
	closed   bool
	reads    int
	readDone *sync.Cond
	closeErr error
}

func newArchiveMemberStream(
	provenance ArchiveProvenance,
	entry container.Entry,
	rc io.ReadCloser,
	source io.Closer,
) *ArchiveMemberStream {
	s := &ArchiveMemberStream{
		Provenance: provenance,
		Entry:      entry.Clone(),
		rc:         rc,
		source:     source,
	}
	s.readDone = sync.NewCond(&s.mu)
	return s
}

// Read reads member bytes while preventing Close from tearing down the member
// stream or source handle until the read returns.
func (s *ArchiveMemberStream) Read(p []byte) (int, error) {
	if s == nil {
		return 0, fs.ErrClosed
	}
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

// Close closes the member stream (releasing its decoder permit or cache pin)
// and then closes the direct source handle if owned. Concurrent callers block
// until teardown finishes and receive the same joined error.
func (s *ArchiveMemberStream) Close() error {
	if s == nil {
		return nil
	}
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

	var rcErr, srcErr error
	if s.rc != nil {
		rcErr = s.rc.Close()
	}
	if s.source != nil {
		srcErr = s.source.Close()
	}
	closeErr := errors.Join(rcErr, srcErr)

	s.mu.Lock()
	s.closeErr = closeErr
	s.closed = true
	s.readDone.Broadcast()
	s.mu.Unlock()
	return closeErr
}

// ArchiveOpenerOptions configures an ArchiveOpener. Formats and Limiter are
// required; ExtractCache is required only to open members of solid archives.
type ArchiveOpenerOptions struct {
	Formats      *container.FormatRegistry
	Limiter      *container.DecoderLimiter
	ExtractCache *extractcache.Service
	PDF          *pdf.Service
	OpenFile     func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
}

// ArchiveOpener verifies authorized archive sources and opens metadata or
// member streams across direct and solid-cached backends using one injected
// FormatRegistry, DecoderLimiter, optional extractcache.Service, and optional
// pdf.Service.
type ArchiveOpener struct {
	formats      *container.FormatRegistry
	limiter      *container.DecoderLimiter
	extractCache *extractcache.Service
	pdf          *pdf.Service
	openFile     func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error)
}

// NewArchiveOpener validates opts and returns an ArchiveOpener.
func NewArchiveOpener(opts ArchiveOpenerOptions) (*ArchiveOpener, error) {
	if opts.Formats == nil {
		return nil, fmt.Errorf("%w: format registry is required", ErrArchiveOpenerConfig)
	}
	if opts.Limiter == nil {
		return nil, fmt.Errorf("%w: decoder limiter is required", ErrArchiveOpenerConfig)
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
	return &ArchiveOpener{
		formats:      opts.Formats,
		limiter:      opts.Limiter,
		extractCache: opts.ExtractCache,
		pdf:          opts.PDF,
		openFile:     openFn,
	}, nil
}

// Inspect verifies file, inspects its direct or solid header metadata under
// the shared DecoderLimiter, closes all handles, and returns an independent
// ArchiveMetadata snapshot with provenance.
func (o *ArchiveOpener) Inspect(ctx context.Context, file *storage.AuthorizedAssetFile) (*ArchiveMetadata, error) {
	if o == nil {
		return nil, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	joinedPath, err := validateAuthorizedFile(file)
	if err != nil {
		return nil, err
	}
	src, err := o.openVerifiedSource(ctx, file, joinedPath)
	if err != nil {
		return nil, err
	}

	dm, err := o.limiter.InspectDirect(ctx, src.format, src.cra(ctx), src.size)
	if err == nil {
		return o.finishDirectInspect(ctx, src, file, dm)
	}
	if errors.Is(err, container.ErrExtractionRequired) {
		return o.finishSolidInspect(ctx, src, file)
	}
	return nil, closeWithError(err, src.handle)
}

func (o *ArchiveOpener) finishDirectInspect(
	ctx context.Context,
	src *verifiedSource,
	file *storage.AuthorizedAssetFile,
	dm container.DirectMetadata,
) (*ArchiveMetadata, error) {
	if requiresFullRevision(src.format.Name) {
		if err := o.ensureExtractRevision(ctx, src); err != nil {
			return nil, closeWithError(err, src.handle)
		}
	}
	if err := verifySourceStatUnchanged(src.handle, src.hasStat, src.info); err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := src.handle.Close(); err != nil {
		return nil, err
	}
	rev := src.revision(false)
	prov := buildProvenance(file, rev, ArchiveDeliveryDirect, "")
	return &ArchiveMetadata{
		Provenance:   prov,
		Entries:      cloneContainerEntries(dm.Entries),
		Pages:        buildArchivePages(dm.Pages, file.SuppressedPages),
		ComicInfo:    dm.ComicInfo.Clone(),
		HasComicInfo: dm.HasComicInfo,
		Diagnostics: container.Diagnostics{
			ImageCodecs:     slices.Clone(dm.Diagnostics.ImageCodecs),
			InvalidUTF8Path: dm.Diagnostics.InvalidUTF8Path,
		},
	}, nil
}

func (o *ArchiveOpener) finishSolidInspect(
	ctx context.Context,
	src *verifiedSource,
	file *storage.AuthorizedAssetFile,
) (*ArchiveMetadata, error) {
	entries, err := o.listAndVerifySolidEntries(ctx, src)
	if err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := o.ensureExtractRevision(ctx, src); err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := verifySourceStatUnchanged(src.handle, src.hasStat, src.info); err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := src.handle.Close(); err != nil {
		return nil, err
	}
	rawPages := container.SelectPages(entries)
	comicInfo, hasCI := findArchiveComicInfo(entries)
	rev := src.revision(true)
	key, _ := rev.ExtractKey()
	prov := buildProvenance(file, rev, ArchiveDeliverySolidCache, key)
	return &ArchiveMetadata{
		Provenance:   prov,
		Entries:      cloneContainerEntries(entries),
		Pages:        buildArchivePages(rawPages, file.SuppressedPages),
		ComicInfo:    comicInfo,
		HasComicInfo: hasCI,
		Diagnostics: container.Diagnostics{
			ImageCodecs:     slices.Clone(container.DiagnoseCodecs(rawPages)),
			InvalidUTF8Path: hasInvalidUTF8EntryBytes(entries),
		},
	}, nil
}

// OpenMember verifies file, enforces revision affinity and suppression rules,
// and opens the requested physical ordinal through either direct admitted
// streaming or the shared solid extraction cache.
func (o *ArchiveOpener) OpenMember(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	req OpenMemberRequest,
) (*ArchiveMemberStream, error) {
	if o == nil {
		return nil, fmt.Errorf("%w: nil opener", ErrArchiveOpenerConfig)
	}
	ctx = normalizeOpenerContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	joinedPath, err := validateAuthorizedFile(file)
	if err != nil {
		return nil, err
	}
	if err := validateOpenMemberRequest(file, req); err != nil {
		return nil, err
	}
	src, err := o.openVerifiedSource(ctx, file, joinedPath)
	if err != nil {
		return nil, err
	}
	if err := precheckExpectedRevision(src, req.ExpectedRevision); err != nil {
		return nil, closeWithError(err, src.handle)
	}

	dm, err := o.limiter.InspectDirect(ctx, src.format, src.cra(ctx), src.size)
	if err == nil {
		return o.openDirectMember(ctx, src, file, req, dm)
	}
	if errors.Is(err, container.ErrExtractionRequired) {
		return o.openSolidMember(ctx, src, file, req)
	}
	return nil, closeWithError(err, src.handle)
}

func (o *ArchiveOpener) openDirectMember(
	ctx context.Context,
	src *verifiedSource,
	file *storage.AuthorizedAssetFile,
	req OpenMemberRequest,
	dm container.DirectMetadata,
) (*ArchiveMemberStream, error) {
	if req.ExpectedRevision != nil && req.ExpectedRevision.Solid {
		return nil, closeWithError(staleError("archive changed from solid to direct"), src.handle)
	}
	entry, err := validateMemberSelection(dm.Entries, dm.Pages, file.SuppressedPages, req.Ordinal)
	if err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if requiresFullRevision(src.format.Name) {
		if err := o.ensureExtractRevision(ctx, src); err != nil {
			return nil, closeWithError(err, src.handle)
		}
	}
	if err := verifySourceStatUnchanged(src.handle, src.hasStat, src.info); err != nil {
		return nil, closeWithError(err, src.handle)
	}
	rev := src.revision(false)
	if req.ExpectedRevision != nil && !rev.Matches(*req.ExpectedRevision) {
		return nil, closeWithError(staleError("archive revision mismatch"), src.handle)
	}
	rc, err := o.limiter.OpenMember(ctx, src.format, src.handle, src.size, req.Ordinal)
	if err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := verifySourceStatUnchanged(src.handle, src.hasStat, src.info); err != nil {
		return nil, errors.Join(err, rc.Close(), src.handle.Close())
	}
	prov := buildProvenance(file, rev, ArchiveDeliveryDirect, "")
	return newArchiveMemberStream(prov, entry, rc, src.handle), nil
}

func (o *ArchiveOpener) openSolidMember(
	ctx context.Context,
	src *verifiedSource,
	file *storage.AuthorizedAssetFile,
	req OpenMemberRequest,
) (*ArchiveMemberStream, error) {
	if req.ExpectedRevision != nil && !req.ExpectedRevision.Solid {
		return nil, closeWithError(staleError("archive changed from direct to solid"), src.handle)
	}
	entries, err := o.listAndVerifySolidEntries(ctx, src)
	if err != nil {
		return nil, closeWithError(err, src.handle)
	}
	rawPages := container.SelectPages(entries)
	entry, err := validateMemberSelection(entries, rawPages, file.SuppressedPages, req.Ordinal)
	if err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if o.extractCache == nil {
		return nil, closeWithError(ErrArchiveCacheUnavailable, src.handle)
	}
	if err := o.ensureExtractRevision(ctx, src); err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := verifySourceStatUnchanged(src.handle, src.hasStat, src.info); err != nil {
		return nil, closeWithError(err, src.handle)
	}
	rev := src.revision(true)
	if req.ExpectedRevision != nil && !rev.Matches(*req.ExpectedRevision) {
		return nil, closeWithError(staleError("archive revision mismatch"), src.handle)
	}
	extractKey, err := rev.ExtractRevision.Key()
	if err != nil {
		return nil, closeWithError(err, src.handle)
	}
	if err := src.handle.Close(); err != nil {
		return nil, err
	}

	expectedInfo := src.info
	if req.ExpectedRevision != nil && req.ExpectedRevision.HasStat {
		expectedInfo = req.ExpectedRevision.fileInfo
	}
	lease, err := o.acquireSolidLease(ctx, file, src.joinedPath, src.format, rev, expectedInfo, req.WaitTimeout)
	if err != nil {
		return nil, err
	}
	rc, err := openVerifiedLeaseMember(lease, req.Ordinal, entry)
	if err != nil {
		return nil, err
	}
	prov := buildProvenance(file, rev, ArchiveDeliverySolidCache, extractKey)
	return newArchiveMemberStream(prov, entry, rc, nil), nil
}

func (o *ArchiveOpener) acquireSolidLease(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	joinedPath []byte,
	containerFmt container.Format,
	rev ArchiveRevision,
	expectedInfo os.FileInfo,
	waitTimeout time.Duration,
) (*extractcache.Lease, error) {
	spec := solidSourceSpec{
		fileSize:      file.FileSize,
		format:        file.Format,
		digestKind:    file.DigestKind,
		digest:        file.Digest,
		joinedPath:    slices.Clone(joinedPath),
		containerFmt:  containerFmt,
		partialDigest: rev.PartialDigest,
		extractRev:    rev.ExtractRevision,
		expectedInfo:  expectedInfo,
	}
	lease, err := o.extractCache.Acquire(ctx, extractcache.AcquireRequest{
		Revision:       rev.ExtractRevision,
		OpenSource:     o.makeSolidSourceOpener(spec),
		ValidateSource: o.makeSolidSourceValidator(spec),
		Visit:          o.limiter.SequentialVisitor(containerFmt),
		WaitTimeout:    waitTimeout,
	})
	if err != nil {
		if errors.Is(err, extractcache.ErrStaleSource) && !errors.Is(err, ErrArchiveStale) {
			return nil, fmt.Errorf("%w: %w", ErrArchiveStale, err)
		}
		return nil, err
	}
	return lease, nil
}

type solidSourceSpec struct {
	fileSize      int64
	format        domain.MediaFormat
	digestKind    domain.DigestKind
	digest        string
	joinedPath    []byte
	containerFmt  container.Format
	partialDigest string
	extractRev    extractcache.Revision
	expectedInfo  os.FileInfo
}

func (s solidSourceSpec) assetSnapshot() *storage.AuthorizedAssetFile {
	return &storage.AuthorizedAssetFile{
		FileSize:   s.fileSize,
		Format:     s.format,
		DigestKind: s.digestKind,
		Digest:     s.digest,
	}
}

func (o *ArchiveOpener) makeSolidSourceOpener(spec solidSourceSpec) extractcache.SourceOpener {
	return func(jobCtx context.Context) (extractcache.SourceHandle, int64, error) {
		if err := jobCtx.Err(); err != nil {
			return nil, 0, err
		}
		src, err := o.openVerifiedSource(jobCtx, spec.assetSnapshot(), spec.joinedPath)
		if err != nil {
			return nil, 0, err
		}
		if err := verifySolidSourceMatch(src, spec); err != nil {
			return nil, 0, closeWithError(err, src.handle)
		}
		return src.handle, src.size, nil
	}
}

func (o *ArchiveOpener) makeSolidSourceValidator(spec solidSourceSpec) extractcache.SourceValidator {
	return func(vCtx context.Context, rev extractcache.Revision, handle extractcache.SourceHandle, size int64) (retErr error) {
		if err := vCtx.Err(); err != nil {
			return err
		}
		if handle != nil {
			return o.validateColdSourceHandle(vCtx, spec, rev, handle, size)
		}
		h, err := o.openFile(vCtx, spec.joinedPath)
		if err != nil {
			return wrapValidationError(vCtx, err)
		}
		defer func() {
			if cerr := h.Close(); cerr != nil {
				retErr = errors.Join(retErr, cerr)
			}
		}()
		openSize, err := checkHandleStat(h, spec.fileSize, spec.expectedInfo)
		if err != nil {
			return wrapValidationError(vCtx, err)
		}
		if err := o.validateColdSourceHandle(vCtx, spec, rev, h, openSize); err != nil {
			return err
		}
		if err := extractcache.ValidateSourceIdentity(vCtx, rev, h, openSize, spec.expectedInfo); err != nil {
			return wrapValidationError(vCtx, err)
		}
		return nil
	}
}

func (o *ArchiveOpener) validateColdSourceHandle(
	ctx context.Context,
	spec solidSourceSpec,
	rev extractcache.Revision,
	handle extractcache.SourceHandle,
	size int64,
) error {
	if size != spec.fileSize || rev != spec.extractRev {
		return staleError("source revision mismatch during validation")
	}
	if _, err := checkHandleStat(handle, spec.fileSize, spec.expectedInfo); err != nil {
		return wrapValidationError(ctx, err)
	}
	cra := &openerContextReaderAt{ctx: ctx, ra: handle}
	partial, err := scanner.PartialFingerprint(cra, size)
	if err != nil {
		return wrapValidationError(ctx, normalizeContextReadErr(ctx, cra, err))
	}
	if partial != spec.partialDigest {
		return staleError("source partial digest changed during validation")
	}
	sniffed, err := o.formats.Sniff(cra, size)
	if err != nil {
		return wrapValidationError(ctx, normalizeContextReadErr(ctx, cra, err))
	}
	if err := verifyContainerFormatMatch(spec.format, sniffed.Name); err != nil {
		return wrapValidationError(ctx, err)
	}
	return nil
}

func verifySolidSourceMatch(src *verifiedSource, spec solidSourceSpec) error {
	if src.size != spec.extractRev.Size {
		return staleError("source size changed before extraction (%d != %d)", src.size, spec.extractRev.Size)
	}
	if src.hasStat && spec.expectedInfo != nil {
		if err := checkFileInfoMatch(spec.expectedInfo, src.info); err != nil {
			return err
		}
	}
	if src.partialDigest != spec.partialDigest {
		return staleError("source partial digest changed before extraction")
	}
	if !strings.EqualFold(src.format.Name, spec.containerFmt.Name) {
		return fmt.Errorf("%w: %w: expected %s, got %s", ErrArchiveStale, ErrArchiveFormatMismatch, spec.containerFmt.Name, src.format.Name)
	}
	if src.hasExtractRev && src.extractRev != spec.extractRev {
		return staleError("source full digest changed before extraction")
	}
	return nil
}

func openVerifiedLeaseMember(lease *extractcache.Lease, ordinal int, want container.Entry) (io.ReadCloser, error) {
	entries := lease.Entries()
	if ordinal < 0 || ordinal >= len(entries) || !entriesEqual(entries[ordinal], want) {
		return nil, closeWithError(staleError("cached archive entry metadata mismatch"), lease)
	}
	rc, err := lease.Open(ordinal)
	if err != nil {
		return nil, closeWithError(err, lease)
	}
	if err := lease.Close(); err != nil {
		return nil, errors.Join(err, rc.Close())
	}
	return rc, nil
}

type verifiedSource struct {
	handle        PageReadAtCloser
	joinedPath    []byte
	format        container.Format
	size          int64
	partialDigest string
	hasExtractRev bool
	extractRev    extractcache.Revision
	hasStat       bool
	info          os.FileInfo
}

func (s *verifiedSource) cra(ctx context.Context) io.ReaderAt {
	return &openerContextReaderAt{ctx: ctx, ra: s.handle}
}

func (s *verifiedSource) revision(solid bool) ArchiveRevision {
	rev := ArchiveRevision{
		Format:             mediaFormatOrEmpty(s.format.Name),
		ContainerFormat:    strings.ToLower(strings.TrimSpace(s.format.Name)),
		Size:               s.size,
		PartialDigest:      s.partialDigest,
		Solid:              solid,
		HasExtractRevision: s.hasExtractRev,
		ExtractRevision:    s.extractRev,
		HasStat:            s.hasStat,
	}
	if s.hasStat && s.info != nil {
		rev.ModTime = s.info.ModTime()
		rev.fileMode = s.info.Mode()
		rev.fileInfo = s.info
	}
	return rev
}

func (o *ArchiveOpener) openVerifiedSource(
	ctx context.Context,
	file *storage.AuthorizedAssetFile,
	joinedPath []byte,
) (*verifiedSource, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := o.openFile(ctx, joinedPath)
	if err != nil {
		return nil, err
	}
	size, info, hasStat, err := statVerifiedHandle(h, file.FileSize)
	if err != nil {
		return nil, closeWithError(err, h)
	}
	cra := &openerContextReaderAt{ctx: ctx, ra: h}
	partialDigest, err := verifyPartialFingerprint(ctx, cra, size, file)
	if err != nil {
		return nil, closeWithError(err, h)
	}
	cf, err := o.sniffAndVerifyFormat(ctx, cra, h, size, hasStat, info, file.Format)
	if err != nil {
		return nil, closeWithError(err, h)
	}
	hasExtractRev, extractRev, err := verifyRecordedFullDigest(ctx, cra, size, cf.Name, file)
	if err != nil {
		return nil, closeWithError(err, h)
	}
	if err := verifySourceStatUnchanged(h, hasStat, info); err != nil {
		return nil, closeWithError(err, h)
	}
	return &verifiedSource{
		handle:        h,
		joinedPath:    joinedPath,
		format:        cf,
		size:          size,
		partialDigest: partialDigest,
		hasExtractRev: hasExtractRev,
		extractRev:    extractRev,
		hasStat:       hasStat,
		info:          info,
	}, nil
}

func verifyPartialFingerprint(
	ctx context.Context,
	cra *openerContextReaderAt,
	size int64,
	file *storage.AuthorizedAssetFile,
) (string, error) {
	partial, err := scanner.PartialFingerprint(cra, size)
	if err != nil {
		return "", normalizeContextReadErr(ctx, cra, err)
	}
	if file.DigestKind == domain.DigestKindXXH364Partial && strings.TrimSpace(file.Digest) != "" && partial != file.Digest {
		return "", staleError("recorded partial digest mismatch")
	}
	return partial, nil
}

func (o *ArchiveOpener) sniffAndVerifyFormat(
	ctx context.Context,
	cra *openerContextReaderAt,
	h PageReadAtCloser,
	size int64,
	hasStat bool,
	info os.FileInfo,
	expected domain.MediaFormat,
) (container.Format, error) {
	cf, err := o.formats.Sniff(cra, size)
	if err != nil {
		if statErr := verifySourceStatUnchanged(h, hasStat, info); statErr != nil {
			return container.Format{}, statErr
		}
		return container.Format{}, normalizeContextReadErr(ctx, cra, err)
	}
	if err := verifyContainerFormatMatch(expected, cf.Name); err != nil {
		return container.Format{}, err
	}
	return cf, nil
}

func verifyRecordedFullDigest(
	ctx context.Context,
	cra *openerContextReaderAt,
	size int64,
	containerName string,
	file *storage.AuthorizedAssetFile,
) (bool, extractcache.Revision, error) {
	if file.DigestKind != domain.DigestKindXXH3128Full || strings.TrimSpace(file.Digest) == "" {
		return false, extractcache.Revision{}, nil
	}
	wantDigest, err := extractcache.ParseSourceDigest(file.Digest)
	if err != nil {
		return false, extractcache.Revision{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}
	rev, err := extractcache.ComputeRevision(ctx, containerName, cra, size)
	if err != nil {
		return false, extractcache.Revision{}, normalizeContextReadErr(ctx, cra, err)
	}
	if rev.Digest != wantDigest {
		return false, extractcache.Revision{}, staleError("recorded full digest mismatch")
	}
	return true, rev, nil
}

func (o *ArchiveOpener) listAndVerifySolidEntries(ctx context.Context, src *verifiedSource) ([]container.Entry, error) {
	if src.format.ListSolid == nil || src.format.VisitSolid == nil {
		return nil, container.ErrExtractionRequired
	}
	entries, err := o.limiter.ListSolid(ctx, src.format, src.cra(ctx), src.size)
	if err != nil {
		return nil, err
	}
	for i, e := range entries {
		if e.Index != i {
			return nil, fmt.Errorf("%w: header entry ordinal %d at position %d", container.ErrCorrupt, e.Index, i)
		}
		if e.Size < 0 {
			return nil, fmt.Errorf("%w: negative uncompressed size for entry %d", container.ErrCorrupt, i)
		}
	}
	return entries, nil
}

func (o *ArchiveOpener) ensureExtractRevision(ctx context.Context, src *verifiedSource) error {
	if src.hasExtractRev {
		return nil
	}
	cra := &openerContextReaderAt{ctx: ctx, ra: src.handle}
	rev, err := extractcache.ComputeRevision(ctx, src.format.Name, cra, src.size)
	if err != nil {
		return normalizeContextReadErr(ctx, cra, err)
	}
	src.extractRev = rev
	src.hasExtractRev = true
	return nil
}

func validateAuthorizedFile(file *storage.AuthorizedAssetFile) ([]byte, error) {
	if file == nil {
		return nil, fmt.Errorf("%w: authorized asset file is required", app.ErrInvalidInput)
	}
	if file.RetiredAt != nil || file.MissingSince != nil {
		return nil, ErrArchiveUnavailable
	}
	if domain.LibraryRootState(file.RootState) != domain.LibraryRootStateOnline {
		return nil, ErrArchiveRootOffline
	}
	if !file.Format.IsValid() {
		return nil, fmt.Errorf("%w: invalid asset format %q", app.ErrInvalidInput, file.Format)
	}
	if file.FileSize < 0 {
		return nil, fmt.Errorf("%w: negative asset file size %d", app.ErrInvalidInput, file.FileSize)
	}
	if err := validateAssetDigest(file.DigestKind, file.Digest); err != nil {
		return nil, err
	}
	joined, err := paths.JoinRootRelative(file.RootPathBytes, file.RelPathBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}
	return joined, nil
}

func validateAssetDigest(kind domain.DigestKind, raw string) error {
	trimmed := strings.TrimSpace(raw)
	if kind == "" {
		if trimmed != "" {
			return fmt.Errorf("%w: digest value provided without digest kind", app.ErrInvalidInput)
		}
		return nil
	}
	if !kind.IsValid() {
		return fmt.Errorf("%w: invalid digest kind %q", app.ErrInvalidInput, kind)
	}
	if kind == domain.DigestKindXXH3128Full && trimmed != "" {
		if _, err := extractcache.ParseSourceDigest(raw); err != nil {
			return fmt.Errorf("%w: invalid full digest: %v", app.ErrInvalidInput, err)
		}
	}
	return nil
}

func validateOpenMemberRequest(file *storage.AuthorizedAssetFile, req OpenMemberRequest) error {
	if req.WaitTimeout < 0 {
		return fmt.Errorf("%w: wait timeout cannot be negative", app.ErrInvalidInput)
	}
	if req.ExpectedRevision != nil && req.ExpectedRevision.IsZero() {
		return fmt.Errorf("%w: expected revision cannot be empty", app.ErrInvalidInput)
	}
	if req.Ordinal < 0 {
		return container.ErrEntryNotFound
	}
	if req.ExpectedRevision != nil {
		if req.ExpectedRevision.Format != file.Format || req.ExpectedRevision.Size != file.FileSize {
			return staleError("expected revision does not match authorized asset metadata")
		}
	}
	return nil
}

func precheckExpectedRevision(src *verifiedSource, expected *ArchiveRevision) error {
	if expected == nil {
		return nil
	}
	if expected.Format != mediaFormatOrEmpty(src.format.Name) ||
		expected.ContainerFormat != strings.ToLower(strings.TrimSpace(src.format.Name)) ||
		expected.Size != src.size ||
		expected.PartialDigest != src.partialDigest {
		return staleError("archive source changed since inspection")
	}
	if expected.HasStat || src.hasStat {
		if !expected.HasStat || !src.hasStat {
			return staleError("archive stat availability changed since inspection")
		}
		if err := checkFileInfoMatch(expected.fileInfo, src.info); err != nil {
			return err
		}
		if !expected.ModTime.Equal(src.info.ModTime()) || expected.fileMode != src.info.Mode() {
			return staleError("archive file metadata changed since inspection")
		}
	}
	return nil
}

func validateMemberSelection(
	entries []container.Entry,
	pages []container.Entry,
	suppressedPages []int,
	ordinal int,
) (container.Entry, error) {
	if ordinal < 0 || ordinal >= len(entries) {
		return container.Entry{}, container.ErrEntryNotFound
	}
	entry := entries[ordinal]
	if entry.IsDir {
		return container.Entry{}, container.ErrEntryNotFound
	}
	if suppressed := buildSuppressedSet(suppressedPages); len(suppressed) > 0 {
		for i, page := range pages {
			if page.Index == ordinal && suppressed[i] {
				return container.Entry{}, ErrArchivePageSuppressed
			}
		}
	}
	return entry.Clone(), nil
}

func statVerifiedHandle(h PageReadAtCloser, expectedSize int64) (int64, os.FileInfo, bool, error) {
	statable, ok := h.(pageStatReadAtCloser)
	if !ok {
		return expectedSize, nil, false, nil
	}
	info, err := statable.Stat()
	if err != nil {
		return 0, nil, false, err
	}
	if !info.Mode().IsRegular() {
		return 0, nil, false, staleError("source is not a regular file")
	}
	if info.Size() != expectedSize {
		return 0, nil, false, staleError("recorded file size mismatch: got %d, want %d", info.Size(), expectedSize)
	}
	return info.Size(), info, true, nil
}

func checkHandleStat(h extractcache.SourceHandle, expectedSize int64, expectedInfo os.FileInfo) (int64, error) {
	statable, ok := h.(pageStatReadAtCloser)
	if !ok {
		if expectedInfo != nil {
			return 0, staleError("source stat unavailable during validation")
		}
		return expectedSize, nil
	}
	info, err := statable.Stat()
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, staleError("source is not a regular file")
	}
	if info.Size() != expectedSize {
		return 0, staleError("source size changed (%d != %d)", info.Size(), expectedSize)
	}
	if expectedInfo != nil {
		if err := checkFileInfoMatch(expectedInfo, info); err != nil {
			return 0, err
		}
	}
	return info.Size(), nil
}

func verifySourceStatUnchanged(h PageReadAtCloser, hasStat bool, baseline os.FileInfo) error {
	if !hasStat {
		return nil
	}
	statable, ok := h.(pageStatReadAtCloser)
	if !ok {
		return staleError("source stat unavailable during verification")
	}
	cur, err := statable.Stat()
	if err != nil {
		return err
	}
	return checkFileInfoMatch(baseline, cur)
}

func checkFileInfoMatch(expected, current os.FileInfo) error {
	if !current.Mode().IsRegular() {
		return staleError("source is not a regular file")
	}
	if current.Size() != expected.Size() {
		return staleError("source size changed (%d != %d)", current.Size(), expected.Size())
	}
	if !os.SameFile(expected, current) {
		return staleError("source file identity changed")
	}
	if current.Mode() != expected.Mode() {
		return staleError("source mode changed")
	}
	if !current.ModTime().Equal(expected.ModTime()) {
		return staleError("source modtime changed")
	}
	return nil
}

func verifyContainerFormatMatch(expected domain.MediaFormat, containerName string) error {
	got, ok := mediaFormatForContainerName(containerName)
	if !ok || got != expected {
		return fmt.Errorf("%w: expected %s, got %s", ErrArchiveFormatMismatch, expected, containerName)
	}
	return nil
}

func mediaFormatForContainerName(name string) (domain.MediaFormat, bool) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "cbz":
		return domain.MediaFormatCBZ, true
	case "cbr":
		return domain.MediaFormatCBR, true
	case "cb7":
		return domain.MediaFormatCB7, true
	case "epub":
		return domain.MediaFormatEPUB, true
	case "pdf":
		return domain.MediaFormatPDF, true
	default:
		return "", false
	}
}

func mediaFormatOrEmpty(name string) domain.MediaFormat {
	mf, _ := mediaFormatForContainerName(name)
	return mf
}

func requiresFullRevision(containerName string) bool {
	switch mediaFormatOrEmpty(containerName) {
	case domain.MediaFormatCBR, domain.MediaFormatCB7:
		return true
	default:
		return false
	}
}

func buildProvenance(
	file *storage.AuthorizedAssetFile,
	rev ArchiveRevision,
	mode ArchiveDeliveryMode,
	extractKey extractcache.Key,
) ArchiveProvenance {
	return ArchiveProvenance{
		AssetID:         file.AssetID,
		VolumeID:        file.VolumeID,
		LibraryID:       file.LibraryID,
		LibraryRootID:   file.LibraryRootID,
		Format:          file.Format,
		ContainerFormat: rev.ContainerFormat,
		DeliveryMode:    mode,
		SolidArchive:    rev.Solid,
		Revision:        rev,
		ExtractCacheKey: extractKey,
	}
}

func buildArchivePages(pages []container.Entry, suppressedPages []int) []ArchivePage {
	suppressed := buildSuppressedSet(suppressedPages)
	out := make([]ArchivePage, len(pages))
	for i, p := range pages {
		out[i] = ArchivePage{
			PageIndex:  i,
			PageNumber: i + 1,
			Ordinal:    p.Index,
			Entry:      p.Clone(),
			Suppressed: suppressed[i],
		}
	}
	return out
}

func buildSuppressedSet(indices []int) map[int]bool {
	if len(indices) == 0 {
		return nil
	}
	set := make(map[int]bool, len(indices))
	for _, idx := range indices {
		if idx >= 0 {
			set[idx] = true
		}
	}
	return set
}

func findArchiveComicInfo(entries []container.Entry) (container.Entry, bool) {
	for _, e := range entries {
		if !e.IsDir && !container.IsHiddenPath(e.NameBytes) && bytes.EqualFold(e.NameBytes, []byte("ComicInfo.xml")) {
			return e.Clone(), true
		}
	}
	return container.Entry{}, false
}

func hasInvalidUTF8EntryBytes(entries []container.Entry) bool {
	for _, e := range entries {
		if !utf8.Valid(e.NameBytes) {
			return true
		}
	}
	return false
}

func cloneContainerEntries(in []container.Entry) []container.Entry {
	if in == nil {
		return nil
	}
	out := make([]container.Entry, len(in))
	for i, e := range in {
		out[i] = e.Clone()
	}
	return out
}

func entriesEqual(a, b container.Entry) bool {
	return a.Index == b.Index &&
		a.Size == b.Size &&
		a.IsDir == b.IsDir &&
		bytes.Equal(a.NameBytes, b.NameBytes)
}

func normalizeOpenerContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func staleError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrArchiveStale, fmt.Sprintf(format, args...))
}

func wrapValidationError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	if errors.Is(err, ErrArchiveStale) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrArchiveStale, err)
}

func closeWithError(primary error, c io.Closer) error {
	if c == nil {
		return primary
	}
	return errors.Join(primary, c.Close())
}

// openerContextReaderAt enforces ctx cancellation during verification reads
// without hiding source errors or implementing io.Closer.
type openerContextReaderAt struct {
	ctx        context.Context
	ra         io.ReaderAt
	ctxErrSeen atomic.Bool
}

func (r *openerContextReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		r.ctxErrSeen.Store(true)
		return 0, err
	}
	return r.ra.ReadAt(p, off)
}

func normalizeContextReadErr(ctx context.Context, cra *openerContextReaderAt, err error) error {
	if err != nil && cra.ctxErrSeen.Load() && ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
		return ctx.Err()
	}
	return err
}
