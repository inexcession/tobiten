// Package curation implements content curation use-cases including bounded
// in-process cover generation, cover selection, page suppression, and trash
// management (ADR-0010, ADR-0015, ADR-0017).
package curation

import (
	"archive/zip"
	"compress/flate"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

const (
	// DefaultCoverWorkers is the default bounded worker count for in-process
	// cover generation (ADR-0017 §6).
	DefaultCoverWorkers = 2

	// DefaultCoverWaitTimeout is the default caller wait timeout for on-demand
	// cover generation (ADR-0015 §4, M1B-D8).
	DefaultCoverWaitTimeout = 5 * time.Second

	// DefaultCoverMaxQueueSize is the default maximum number of queued cover
	// generation tasks waiting for a worker.
	DefaultCoverMaxQueueSize = 64

	// DefaultCoverFailureMemoCapacity is the default bounded capacity of the
	// in-memory memo for deterministic cover unavailability results.
	DefaultCoverFailureMemoCapacity = 256

	// DefaultCoverFailureMemoTTL is the default expiry window for memoised
	// cover unavailability results.
	DefaultCoverFailureMemoTTL = 30 * time.Second

	// defaultMaxCoverPageBytes bounds the compressed-or-uncompressed page stream
	// read from an archive during cover generation.
	defaultMaxCoverPageBytes = int64(64 << 20)
)

var errCoverPageLimitExceeded = errors.New("curation: cover page stream exceeds byte limit")

// Sentinel errors returned by CoverService operations.
var (
	// ErrCoverWaitTimeout means a caller waited past the configured wait timeout
	// while shared cover generation continues in the background.
	ErrCoverWaitTimeout = errors.New("curation: cover generation wait timed out")
	// ErrCoverQueueFull means the cover generation queue has reached capacity.
	ErrCoverQueueFull = errors.New("curation: cover generation queue is full")
	// ErrCoverUnavailable means the target asset or its cover source cannot be served.
	ErrCoverUnavailable = errors.New("curation: cover source unavailable")
	// ErrCoverPoolClosed means the cover generation worker pool has been stopped.
	ErrCoverPoolClosed = errors.New("curation: cover generation pool is closed")
	// ErrCoverPoolNotRunning means the cover generation worker pool has not been started.
	ErrCoverPoolNotRunning = errors.New("curation: cover generation pool is not running")
	// ErrCoverPoolAlreadyRunning means Start was called on an active CoverService.
	ErrCoverPoolAlreadyRunning = errors.New("curation: cover generation pool is already running")
	// ErrInvalidCoverWorkers means CoverServiceOptions.Workers is negative.
	ErrInvalidCoverWorkers = errors.New("curation: cover generation worker count must be positive")
	// ErrInvalidCoverWaitTimeout means the configured wait timeout is negative.
	ErrInvalidCoverWaitTimeout = errors.New("curation: cover generation wait timeout must be positive")
	// ErrInvalidCoverQueueSize means CoverServiceOptions.MaxQueueSize is negative.
	ErrInvalidCoverQueueSize = errors.New("curation: cover generation queue size must be positive")
	// ErrInvalidCoverFailureMemoCapacity means CoverServiceOptions.FailureMemoCapacity is negative.
	ErrInvalidCoverFailureMemoCapacity = errors.New("curation: cover failure memo capacity must be positive")
	// ErrInvalidCoverFailureMemoTTL means CoverServiceOptions.FailureMemoTTL is negative.
	ErrInvalidCoverFailureMemoTTL = errors.New("curation: cover failure memo TTL must be positive")
	// ErrMissingCoverCache means CoverServiceOptions.Cache is nil.
	ErrMissingCoverCache = errors.New("curation: cover cache is required")
	// ErrMissingImageRegistry means CoverServiceOptions.Pipelines is nil.
	ErrMissingImageRegistry = errors.New("curation: image pipeline registry is required")
	// ErrMissingTransactor means CoverServiceOptions.ReadTx is nil when querying covers.
	ErrMissingTransactor = errors.New("curation: storage transactor is required")
)

// CoverWaitTimeoutError reports that a caller waited past WaitTimeout while
// shared in-process cover generation continues in the background (ADR-0015 §4, M1B-D8).
type CoverWaitTimeoutError struct {
	Key     image.CoverKey
	Timeout time.Duration
}

func (e *CoverWaitTimeoutError) Error() string {
	return fmt.Sprintf("%s after %s", ErrCoverWaitTimeout, e.Timeout)
}

// Unwrap returns ErrCoverWaitTimeout for errors.Is matching.
func (e *CoverWaitTimeoutError) Unwrap() error {
	return ErrCoverWaitTimeout
}

// IsTimeout reports that this error represents a wait timeout.
func (e *CoverWaitTimeoutError) IsTimeout() bool {
	return true
}

// CoverUnavailableError reports that an asset or its cover source is
// unavailable (missing, retired, OFFLINE root, absent file, digest mismatch,
// concurrent source modification, or no displayable page).
type CoverUnavailableError struct {
	AssetID string
	Reason  string
	Err     error
}

func (e *CoverUnavailableError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s (asset=%s, reason=%s): %v", ErrCoverUnavailable, e.AssetID, e.Reason, e.Err)
	}
	return fmt.Sprintf("%s (asset=%s, reason=%s)", ErrCoverUnavailable, e.AssetID, e.Reason)
}

// Unwrap exposes ErrCoverUnavailable and any underlying filesystem cause.
func (e *CoverUnavailableError) Unwrap() []error {
	if e.Err != nil {
		return []error{ErrCoverUnavailable, e.Err}
	}
	return []error{ErrCoverUnavailable}
}

// ReadAtCloser is the read-only random-access handle used to open archives.
type ReadAtCloser interface {
	io.ReaderAt
	io.Closer
}

type statReadAtCloser interface {
	Stat() (os.FileInfo, error)
}

// coverAssetSource describes a media asset and its library root needed to look
// up or generate a cover rendition without holding a database transaction open.
type coverAssetSource struct {
	AssetID         string
	VolumeID        string
	LibraryID       string
	LibraryRootID   string
	RootPathBytes   []byte
	RootState       domain.LibraryRootState
	RelPathBytes    []byte
	RelPathDisplay  string
	FileSize        int64
	Format          domain.MediaFormat
	DigestKind      domain.DigestKind
	Digest          string
	PageCount       int
	CoverPageIndex  int
	SuppressedPages []int
	MissingSince    *time.Time
	RetiredAt       *time.Time
}

// CoverServiceOptions configures a CoverService and its daemon-owned bounded
// cover generation worker pool (ADR-0015 §4, ADR-0017 §6, M1B-D8).
type CoverServiceOptions struct {
	ReadTx              storage.ReadTransactor
	Cache               *image.CoverCache
	Pipelines           *image.Registry
	Formats             *container.FormatRegistry
	ArchiveOpener       *library.ArchiveOpener
	Workers             int
	WaitTimeout         time.Duration
	MaxQueueSize        int
	FailureMemoCapacity int
	FailureMemoTTL      time.Duration
	Now                 func() time.Time
	OpenFile            func(ctx context.Context, rawPath []byte) (ReadAtCloser, error)
}

type coverTask struct {
	key        image.CoverKey
	memoKey    coverFailureMemoKey
	shared     bool
	assetID    string
	done       chan struct{}
	entry      image.CoverEntry
	err        error
	generateFn func(ctx context.Context) (image.CoverEntry, error)
}

type coverFailureMemoKey struct {
	assetID  string
	path     string
	coverKey image.CoverKey
}

type coverFailureMemoEntry struct {
	key       coverFailureMemoKey
	reason    string
	err       error
	expiresAt time.Time
}

type coverFailureMemo struct {
	capacity int
	ttl      time.Duration
	entries  map[coverFailureMemoKey]*list.Element
	order    *list.List
}

func newCoverFailureMemo(capacity int, ttl time.Duration) *coverFailureMemo {
	return &coverFailureMemo{
		capacity: capacity,
		ttl:      ttl,
		entries:  make(map[coverFailureMemoKey]*list.Element),
		order:    list.New(),
	}
}

func (m *coverFailureMemo) clear() {
	clear(m.entries)
	m.order.Init()
}

func (m *coverFailureMemo) removeElem(elem *list.Element, key coverFailureMemoKey) {
	delete(m.entries, key)
	m.order.Remove(elem)
}

func (m *coverFailureMemo) evictExpired(now time.Time) {
	for elem := m.order.Back(); elem != nil; {
		prev := elem.Prev()
		entry := elem.Value.(*coverFailureMemoEntry)
		if !now.Before(entry.expiresAt) {
			m.removeElem(elem, entry.key)
		}
		elem = prev
	}
}

func (m *coverFailureMemo) lookup(key coverFailureMemoKey, now time.Time) (coverFailureMemoEntry, bool) {
	elem, ok := m.entries[key]
	if !ok {
		return coverFailureMemoEntry{}, false
	}
	entry := elem.Value.(*coverFailureMemoEntry)
	if !now.Before(entry.expiresAt) {
		m.removeElem(elem, entry.key)
		return coverFailureMemoEntry{}, false
	}
	m.order.MoveToFront(elem)
	return *entry, true
}

func (m *coverFailureMemo) put(key coverFailureMemoKey, reason string, err error, now time.Time) {
	if m.capacity <= 0 || m.ttl <= 0 {
		return
	}
	if elem, ok := m.entries[key]; ok {
		entry := elem.Value.(*coverFailureMemoEntry)
		entry.reason = reason
		entry.err = err
		entry.expiresAt = now.Add(m.ttl)
		m.order.MoveToFront(elem)
		return
	}
	m.evictExpired(now)
	for len(m.entries) >= m.capacity {
		oldest := m.order.Back()
		if oldest == nil {
			break
		}
		entry := oldest.Value.(*coverFailureMemoEntry)
		m.removeElem(oldest, entry.key)
	}
	entry := &coverFailureMemoEntry{
		key:       key,
		reason:    reason,
		err:       err,
		expiresAt: now.Add(m.ttl),
	}
	m.entries[key] = m.order.PushFront(entry)
}

type archiveCoverSpec struct {
	key             image.CoverKey
	assetID         string
	format          domain.MediaFormat
	joinedPath      []byte
	fileSize        int64
	pageIdx         int
	suppressedSet   map[int]bool
	rendition       image.RenderOptions
	fileSnapshot    *storage.AuthorizedAssetFile
	verifiedArchive bool
	expectedRev     *library.ArchiveRevision
	verifiedPDF     *library.VerifiedPDFRevision
	selectedOrdinal int
	sourceCodec     image.Codec
}

var _ app.CurationService = (*CoverService)(nil)

// CoverService serves cached cover renditions and runs cache-miss generation
// on a daemon-owned bounded in-process worker pool deduplicated by full CoverKey
// (ADR-0015 §4, ADR-0017 §6, M1B-D8).
type CoverService struct {
	readTx        storage.ReadTransactor
	cache         *image.CoverCache
	pipelines     *image.Registry
	formats       *container.FormatRegistry
	archiveOpener *library.ArchiveOpener
	workers       int
	waitTimeout   time.Duration
	maxQueueSize  int
	now           func() time.Time
	openFile      func(ctx context.Context, rawPath []byte) (ReadAtCloser, error)

	mu               sync.Mutex
	cond             *sync.Cond
	running          bool
	closed           bool
	genCancel        context.CancelFunc
	stopAfter        func() bool
	inflight         map[image.CoverKey]*coverTask
	isolatedInflight map[coverFailureMemoKey]*coverTask
	queue            []*coverTask
	failureMemo      *coverFailureMemo
	wg               sync.WaitGroup
}

// NewCoverService constructs a CoverService with the provided dependencies and options.
func NewCoverService(opts CoverServiceOptions) (*CoverService, error) {
	if opts.Cache == nil {
		return nil, ErrMissingCoverCache
	}
	if opts.Pipelines == nil {
		return nil, ErrMissingImageRegistry
	}
	if opts.Workers < 0 {
		return nil, ErrInvalidCoverWorkers
	}
	if opts.WaitTimeout < 0 {
		return nil, ErrInvalidCoverWaitTimeout
	}
	if opts.MaxQueueSize < 0 {
		return nil, ErrInvalidCoverQueueSize
	}
	if opts.FailureMemoCapacity < 0 {
		return nil, ErrInvalidCoverFailureMemoCapacity
	}
	if opts.FailureMemoTTL < 0 {
		return nil, ErrInvalidCoverFailureMemoTTL
	}

	workers := opts.Workers
	if workers == 0 {
		workers = DefaultCoverWorkers
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout == 0 {
		waitTimeout = DefaultCoverWaitTimeout
	}
	maxQueueSize := opts.MaxQueueSize
	if maxQueueSize == 0 {
		maxQueueSize = DefaultCoverMaxQueueSize
	}
	memoCapacity := opts.FailureMemoCapacity
	if memoCapacity == 0 {
		memoCapacity = DefaultCoverFailureMemoCapacity
	}
	memoTTL := opts.FailureMemoTTL
	if memoTTL == 0 {
		memoTTL = DefaultCoverFailureMemoTTL
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	formats := opts.Formats
	if formats == nil {
		formats = container.NewFormatRegistry()
		if err := formats.Register(cbz.Format()); err != nil {
			return nil, fmt.Errorf("curation: register cbz format: %w", err)
		}
	}

	openFn := opts.OpenFile
	if openFn == nil {
		openFn = defaultOpenRawArchive
	}

	svc := &CoverService{
		readTx:           opts.ReadTx,
		cache:            opts.Cache,
		pipelines:        opts.Pipelines,
		formats:          formats,
		archiveOpener:    opts.ArchiveOpener,
		workers:          workers,
		waitTimeout:      waitTimeout,
		maxQueueSize:     maxQueueSize,
		now:              nowFn,
		openFile:         openFn,
		inflight:         make(map[image.CoverKey]*coverTask),
		isolatedInflight: make(map[coverFailureMemoKey]*coverTask),
		failureMemo:      newCoverFailureMemo(memoCapacity, memoTTL),
	}
	svc.cond = sync.NewCond(&svc.mu)
	return svc, nil
}

func defaultOpenRawArchive(ctx context.Context, rawPath []byte) (ReadAtCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return paths.OpenRaw(rawPath)
}

// WaitTimeout returns the configured default caller wait timeout.
func (s *CoverService) WaitTimeout() time.Duration {
	return s.waitTimeout
}

// Start launches the bounded cover generation worker pool bound to the daemon
// lifecycle context ctx (ADR-0017 §6).
func (s *CoverService) Start(ctx context.Context) error {
	if s == nil {
		return ErrCoverPoolNotRunning
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.running {
		return ErrCoverPoolAlreadyRunning
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	genCtx, genCancel := context.WithCancel(ctx)
	s.genCancel = genCancel
	s.closed = false
	s.running = true
	s.inflight = make(map[image.CoverKey]*coverTask)
	s.isolatedInflight = make(map[coverFailureMemoKey]*coverTask)
	s.queue = nil
	s.failureMemo.clear()
	s.stopAfter = context.AfterFunc(genCtx, func() {
		s.mu.Lock()
		s.closeQueueLocked()
		s.mu.Unlock()
	})

	for range s.workers {
		s.wg.Add(1)
		go s.runWorker(genCtx)
	}
	return nil
}

// Stop cancels pending cover generation work and waits for all active workers to exit.
func (s *CoverService) Stop() {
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

func (s *CoverService) closeQueueLocked() {
	s.closed = true
	for _, task := range s.queue {
		s.removeInflightLocked(task)
		task.err = ErrCoverPoolClosed
		close(task.done)
	}
	s.queue = nil
	s.cond.Broadcast()
}

func (s *CoverService) removeInflightLocked(task *coverTask) {
	if task.shared {
		if s.inflight[task.key] == task {
			delete(s.inflight, task.key)
		}
		return
	}
	if s.isolatedInflight[task.memoKey] == task {
		delete(s.isolatedInflight, task.memoKey)
	}
}

// getOrGenerateCover validates src availability, checks CoverCache, and on a
// miss awaits shared bounded-pool generation by full CoverKey within waitTimeout.
func (s *CoverService) getOrGenerateCover(
	ctx context.Context,
	src coverAssetSource,
	waitTimeout time.Duration,
) (image.CoverEntry, error) {
	if s == nil {
		return image.CoverEntry{}, ErrCoverPoolNotRunning
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return image.CoverEntry{}, err
	}
	if err := s.ensurePoolOpen(); err != nil {
		return image.CoverEntry{}, err
	}
	if waitTimeout < 0 {
		return image.CoverEntry{}, ErrInvalidCoverWaitTimeout
	}
	if waitTimeout == 0 {
		waitTimeout = s.waitTimeout
	}

	deadline := time.Now().Add(waitTimeout)

	spec, err := s.prepareVerifiedCoverSpec(ctx, src, deadline, waitTimeout)
	if err != nil {
		return image.CoverEntry{}, err
	}

	cached, hit, err := s.lookupWarmCover(ctx, deadline, waitTimeout, spec, spec.verifiedPDF != nil)
	if err != nil || hit {
		return cached, err
	}

	specMemoKey := coverFailureMemoKey{
		assetID:  spec.assetID,
		path:     string(spec.joinedPath),
		coverKey: spec.key,
	}
	for attempt := range 2 {
		allowForeignJoin := attempt == 0
		if attempt > 0 {
			cached, hit, err := s.lookupWarmCover(ctx, deadline, waitTimeout, spec, true)
			if err != nil || hit {
				return cached, err
			}
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return image.CoverEntry{}, &CoverWaitTimeoutError{
				Key:     spec.key,
				Timeout: waitTimeout,
			}
		}
		task, err := s.joinOrEnqueue(spec, allowForeignJoin, func(genCtx context.Context) (image.CoverEntry, error) {
			return s.generateArchiveCover(genCtx, spec)
		})
		if err != nil {
			return image.CoverEntry{}, err
		}

		entry, err := waitForTask(ctx, spec.key, task, remaining)
		if err == nil {
			return s.revalidateCoverResult(ctx, deadline, waitTimeout, spec, entry)
		}
		if !allowForeignJoin || task.memoKey == specMemoKey || !isCandidateUnavailableError(err) {
			return entry, err
		}
	}
	return image.CoverEntry{}, &CoverWaitTimeoutError{
		Key:     spec.key,
		Timeout: waitTimeout,
	}
}

func (s *CoverService) lookupWarmCover(
	ctx context.Context,
	deadline time.Time,
	waitTimeout time.Duration,
	spec archiveCoverSpec,
	revalidate bool,
) (image.CoverEntry, bool, error) {
	cached, err := s.cache.Get(ctx, spec.key)
	if err != nil {
		if errors.Is(err, image.ErrCacheMiss) {
			return image.CoverEntry{}, false, nil
		}
		return image.CoverEntry{}, false, err
	}
	if revalidate {
		entry, err := s.revalidateCoverResult(ctx, deadline, waitTimeout, spec, cached)
		return entry, err == nil, err
	}
	if spec.verifiedArchive || spec.verifiedPDF != nil {
		if err := checkCallerDeadline(ctx, deadline, waitTimeout, spec.key); err != nil {
			return image.CoverEntry{}, false, err
		}
	}
	return cached, true, nil
}

func (s *CoverService) prepareVerifiedCoverSpec(
	ctx context.Context,
	src coverAssetSource,
	deadline time.Time,
	waitTimeout time.Duration,
) (archiveCoverSpec, error) {
	spec, err := prepareArchiveCoverSpec(src, image.DefaultCoverOptions())
	if err != nil {
		return archiveCoverSpec{}, err
	}
	if spec.format == domain.MediaFormatPDF {
		if s.archiveOpener == nil || s.archiveOpener.PDFService() == nil {
			return archiveCoverSpec{}, &CoverUnavailableError{
				AssetID: spec.assetID,
				Reason:  "corrupt_or_unsupported_archive",
				Err:     container.ErrUnsupported,
			}
		}
		return s.prepareVerifiedPDFCoverSpec(ctx, deadline, totalWaitOrDefault(waitTimeout, s.waitTimeout), spec)
	}
	if !usesArchiveOpener(spec.format) {
		return spec, nil
	}
	if s.archiveOpener == nil {
		return archiveCoverSpec{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "corrupt_or_unsupported_archive",
			Err:     container.ErrUnsupported,
		}
	}
	return s.prepareVerifiedArchiveCoverSpec(ctx, deadline, waitTimeout, spec)
}

func totalWaitOrDefault(wait, fallback time.Duration) time.Duration {
	if wait > 0 {
		return wait
	}
	return fallback
}

func (s *CoverService) revalidateCoverResult(
	ctx context.Context,
	deadline time.Time,
	waitTimeout time.Duration,
	spec archiveCoverSpec,
	entry image.CoverEntry,
) (image.CoverEntry, error) {
	if spec.verifiedPDF != nil {
		if err := s.revalidatePDFCoverCaller(ctx, deadline, waitTimeout, spec); err != nil {
			return image.CoverEntry{}, err
		}
		if err := checkCallerDeadline(ctx, deadline, waitTimeout, spec.key); err != nil {
			return image.CoverEntry{}, err
		}
		return entry, nil
	}
	if spec.verifiedArchive {
		if err := s.revalidateArchiveCoverCaller(ctx, deadline, waitTimeout, spec); err != nil {
			return image.CoverEntry{}, err
		}
		if err := checkCallerDeadline(ctx, deadline, waitTimeout, spec.key); err != nil {
			return image.CoverEntry{}, err
		}
	}
	return entry, nil
}

func checkCallerDeadline(ctx context.Context, deadline time.Time, totalWait time.Duration, key image.CoverKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if time.Until(deadline) <= 0 {
		return &CoverWaitTimeoutError{
			Key:     key,
			Timeout: totalWait,
		}
	}
	return nil
}

func (s *CoverService) ensurePoolOpen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrCoverPoolClosed
	}
	if !s.running {
		return ErrCoverPoolNotRunning
	}
	return nil
}

func prepareArchiveCoverSpec(src coverAssetSource, rendition image.RenderOptions) (archiveCoverSpec, error) {
	if src.RetiredAt != nil {
		return archiveCoverSpec{}, &CoverUnavailableError{AssetID: src.AssetID, Reason: "retired"}
	}
	if src.MissingSince != nil {
		return archiveCoverSpec{}, &CoverUnavailableError{AssetID: src.AssetID, Reason: "missing"}
	}
	if src.RootState != domain.LibraryRootStateOnline {
		return archiveCoverSpec{}, &CoverUnavailableError{AssetID: src.AssetID, Reason: "root_offline"}
	}
	if src.DigestKind != domain.DigestKindXXH364Partial || strings.TrimSpace(src.Digest) == "" {
		return archiveCoverSpec{}, &CoverUnavailableError{AssetID: src.AssetID, Reason: "missing_digest"}
	}

	pageIdx, suppressedSet, err := resolveCoverPageIndex(src.PageCount, src.CoverPageIndex, src.SuppressedPages)
	if err != nil {
		return archiveCoverSpec{}, &CoverUnavailableError{
			AssetID: src.AssetID,
			Reason:  "no_displayable_page",
			Err:     err,
		}
	}

	joined, err := paths.JoinRootRelative(src.RootPathBytes, src.RelPathBytes)
	if err != nil {
		return archiveCoverSpec{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}

	normKey, err := image.ArchiveCoverKey(src.Digest, pageIdx, rendition).Normalize()
	if err != nil {
		return archiveCoverSpec{}, err
	}

	return archiveCoverSpec{
		key:           normKey,
		assetID:       src.AssetID,
		format:        src.Format,
		joinedPath:    joined,
		fileSize:      src.FileSize,
		pageIdx:       pageIdx,
		suppressedSet: suppressedSet,
		rendition:     rendition,
		fileSnapshot: &storage.AuthorizedAssetFile{
			AssetID:         src.AssetID,
			VolumeID:        src.VolumeID,
			LibraryID:       src.LibraryID,
			LibraryRootID:   src.LibraryRootID,
			RootPathBytes:   slices.Clone(src.RootPathBytes),
			RootState:       string(src.RootState),
			RelPathBytes:    slices.Clone(src.RelPathBytes),
			RelPathDisplay:  src.RelPathDisplay,
			FileSize:        src.FileSize,
			Format:          src.Format,
			DigestKind:      src.DigestKind,
			Digest:          src.Digest,
			PageCount:       src.PageCount,
			CoverPageIndex:  src.CoverPageIndex,
			SuppressedPages: slices.Clone(src.SuppressedPages),
			MissingSince:    cloneTimePtr(src.MissingSince),
			RetiredAt:       cloneTimePtr(src.RetiredAt),
		},
	}, nil
}

func usesArchiveOpener(format domain.MediaFormat) bool {
	return format == domain.MediaFormatCBR || format == domain.MediaFormatCB7
}

func isArchiveTransientBusyError(err error) bool {
	return errors.Is(err, container.ErrDecoderBusy) ||
		errors.Is(err, extractcache.ErrQueueFull) ||
		errors.Is(err, extractcache.ErrWaitTimeout) ||
		errors.Is(err, extractcache.ErrCapacity) ||
		errors.Is(err, extractcache.ErrShutdown) ||
		errors.Is(err, extractcache.ErrNotRunning) ||
		library.IsTransientPDFError(err)
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func cloneAuthorizedAssetFile(file *storage.AuthorizedAssetFile) *storage.AuthorizedAssetFile {
	if file == nil {
		return nil
	}
	cp := *file
	cp.RootPathBytes = slices.Clone(file.RootPathBytes)
	cp.RelPathBytes = slices.Clone(file.RelPathBytes)
	cp.SuppressedPages = slices.Clone(file.SuppressedPages)
	cp.MissingSince = cloneTimePtr(file.MissingSince)
	cp.RetiredAt = cloneTimePtr(file.RetiredAt)
	return &cp
}

func resolveCoverPageIndex(pageCount, recordedCoverIndex int, suppressedPages []int) (int, map[int]bool, error) {
	if pageCount <= 0 {
		return 0, nil, errors.New("asset has no image pages")
	}

	var suppressedSet map[int]bool
	if len(suppressedPages) > 0 {
		suppressedSet = make(map[int]bool, len(suppressedPages))
		for _, idx := range suppressedPages {
			if idx >= 0 && idx < pageCount {
				suppressedSet[idx] = true
			}
		}
	}

	if recordedCoverIndex >= 0 && recordedCoverIndex < pageCount && !suppressedSet[recordedCoverIndex] {
		return recordedCoverIndex, suppressedSet, nil
	}

	for i := range pageCount {
		if !suppressedSet[i] {
			return i, suppressedSet, nil
		}
	}

	return 0, suppressedSet, errors.New("all pages are suppressed")
}

func (s *CoverService) joinOrEnqueue(
	spec archiveCoverSpec,
	allowForeignJoin bool,
	generateFn func(ctx context.Context) (image.CoverEntry, error),
) (*coverTask, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrCoverPoolClosed
	}
	if !s.running {
		return nil, ErrCoverPoolNotRunning
	}

	memoKey := coverFailureMemoKey{
		assetID:  spec.assetID,
		path:     string(spec.joinedPath),
		coverKey: spec.key,
	}

	if existing, ok := s.isolatedInflight[memoKey]; ok {
		return existing, nil
	}
	if existing, ok := s.inflight[spec.key]; ok {
		if allowForeignJoin || existing.memoKey == memoKey {
			return existing, nil
		}
	}

	if memoEntry, ok := s.failureMemo.lookup(memoKey, s.now()); ok {
		return nil, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  memoEntry.reason,
			Err:     memoEntry.err,
		}
	}

	if len(s.queue) >= s.maxQueueSize {
		return nil, ErrCoverQueueFull
	}

	_, hasShared := s.inflight[spec.key]
	shared := !hasShared
	task := &coverTask{
		key:        spec.key,
		memoKey:    memoKey,
		shared:     shared,
		assetID:    spec.assetID,
		done:       make(chan struct{}),
		generateFn: generateFn,
	}
	if shared {
		s.inflight[spec.key] = task
	} else {
		s.isolatedInflight[memoKey] = task
	}
	s.queue = append(s.queue, task)
	s.cond.Signal()
	return task, nil
}

func waitForTask(
	ctx context.Context,
	key image.CoverKey,
	task *coverTask,
	waitTimeout time.Duration,
) (image.CoverEntry, error) {
	select {
	case <-task.done:
		return task.entry, task.err
	default:
	}

	timer := time.NewTimer(waitTimeout)
	defer timer.Stop()

	select {
	case <-task.done:
		return task.entry, task.err
	case <-timer.C:
		select {
		case <-task.done:
			return task.entry, task.err
		default:
		}
		return image.CoverEntry{}, &CoverWaitTimeoutError{
			Key:     key,
			Timeout: waitTimeout,
		}
	case <-ctx.Done():
		select {
		case <-task.done:
			return task.entry, task.err
		default:
		}
		return image.CoverEntry{}, ctx.Err()
	}
}

func (s *CoverService) runWorker(genCtx context.Context) {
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

		s.runTask(genCtx, task)
	}
}

func (s *CoverService) runTask(genCtx context.Context, task *coverTask) {
	var entry image.CoverEntry
	err := error(&CoverUnavailableError{
		AssetID: task.assetID,
		Reason:  "worker_aborted",
	})
	defer func() {
		if rec := recover(); rec != nil {
			slog.Error("cover worker panicked",
				slog.String("asset_id", task.assetID),
				slog.String("digest", task.key.Digest),
				slog.Int("page_index", task.key.PageIndex),
				slog.Any("panic", rec),
				slog.String("stack", string(debug.Stack())),
			)
			entry = image.CoverEntry{}
			err = &CoverUnavailableError{
				AssetID: task.assetID,
				Reason:  "worker_panic",
				Err:     fmt.Errorf("curation: cover worker panicked: %v", rec),
			}
		}

		s.mu.Lock()
		task.entry = entry
		task.err = err
		if genCtx.Err() == nil && shouldMemoizeCoverFailure(err) {
			var unavail *CoverUnavailableError
			if errors.As(err, &unavail) {
				s.failureMemo.put(task.memoKey, unavail.Reason, unavail.Err, s.now())
			}
		}
		s.removeInflightLocked(task)
		close(task.done)
		s.mu.Unlock()
	}()

	entry, err = s.executeTask(genCtx, task)
}

func shouldMemoizeCoverFailure(err error) bool {
	if err == nil {
		return false
	}
	var unavail *CoverUnavailableError
	if !errors.As(err, &unavail) {
		return false
	}
	switch unavail.Reason {
	case "corrupt_or_unsupported_archive",
		"corrupt_or_unsupported_image",
		"page_too_large",
		"no_displayable_page":
		return true
	default:
		return false
	}
}

func (s *CoverService) executeTask(genCtx context.Context, task *coverTask) (image.CoverEntry, error) {
	if err := genCtx.Err(); err != nil {
		return image.CoverEntry{}, err
	}
	cached, err := s.cache.Get(genCtx, task.key)
	if err == nil {
		return cached, nil
	}
	if !errors.Is(err, image.ErrCacheMiss) {
		return image.CoverEntry{}, err
	}
	return task.generateFn(genCtx)
}

func (s *CoverService) generateArchiveCover(genCtx context.Context, spec archiveCoverSpec) (image.CoverEntry, error) {
	if spec.format == domain.MediaFormatPDF {
		return s.generatePDFCover(genCtx, spec)
	}
	if usesArchiveOpener(spec.format) {
		return s.generateArchiveOpenerCover(genCtx, spec)
	}
	f, err := s.openFile(genCtx, spec.joinedPath)
	if err != nil {
		if genCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return image.CoverEntry{}, err
		}
		if errors.Is(err, os.ErrNotExist) {
			return image.CoverEntry{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "file_missing", Err: err}
		}
		return image.CoverEntry{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "file_unreadable", Err: err}
	}
	defer func() {
		_ = f.Close()
	}()

	obs0, err := verifyOpenedArchive(genCtx, f, spec, nil)
	if err != nil {
		return image.CoverEntry{}, err
	}

	trackedF := &errTrackingReaderAt{ra: f}
	cr, err := s.formats.Open(trackedF, obs0.size)
	if err != nil {
		if chErr := checkOpenedArchiveUnchanged(f, spec, obs0); chErr != nil {
			return image.CoverEntry{}, chErr
		}
		return image.CoverEntry{}, classifyArchiveReadError(genCtx, spec.assetID, "open archive", trackedF.readErr(), err)
	}
	defer func() {
		_ = cr.Close()
	}()

	pages := cr.Pages()
	if spec.pageIdx < 0 || spec.pageIdx >= len(pages) || spec.suppressedSet[spec.pageIdx] {
		if chErr := checkOpenedArchiveUnchanged(f, spec, obs0); chErr != nil {
			return image.CoverEntry{}, chErr
		}
		return image.CoverEntry{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "no_displayable_page"}
	}

	pageEntry := pages[spec.pageIdx]
	rendered, err := s.renderArchiveCoverPage(genCtx, f, trackedF, cr, obs0, spec, pageEntry)
	if err != nil {
		return image.CoverEntry{}, err
	}

	if _, err := verifyOpenedArchive(genCtx, f, spec, &obs0); err != nil {
		return image.CoverEntry{}, err
	}

	entry, err := s.cache.Put(genCtx, spec.key, rendered.Data)
	if err != nil {
		return image.CoverEntry{}, fmt.Errorf("curation: cache cover %s: %w", spec.assetID, err)
	}
	return entry, nil
}

func (s *CoverService) prepareVerifiedPDFCoverSpec(
	ctx context.Context,
	deadline time.Time,
	totalWait time.Duration,
	spec archiveCoverSpec,
) (archiveCoverSpec, error) {
	if err := checkCallerDeadline(ctx, deadline, totalWait, spec.key); err != nil {
		return archiveCoverSpec{}, err
	}
	inspectCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	inspected, err := s.archiveOpener.InspectPDF(inspectCtx, cloneAuthorizedAssetFile(spec.fileSnapshot))
	if deadlineErr := checkCallerDeadline(ctx, deadline, totalWait, spec.key); deadlineErr != nil {
		return archiveCoverSpec{}, deadlineErr
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && inspectCtx.Err() == context.DeadlineExceeded {
			return archiveCoverSpec{}, &CoverWaitTimeoutError{
				Key:     spec.key,
				Timeout: totalWait,
			}
		}
		return archiveCoverSpec{}, classifyPDFCoverError(ctx, spec.assetID, "inspect pdf", err)
	}
	if spec.pageIdx < 0 || spec.pageIdx >= inspected.Info.PageCount || spec.suppressedSet[spec.pageIdx] {
		return archiveCoverSpec{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "no_displayable_page"}
	}
	revKey, err := image.ArchiveRevisionCoverKey(spec.key.Digest, string(inspected.Verified.ExtractKey), spec.pageIdx, spec.rendition).Normalize()
	if err != nil {
		return archiveCoverSpec{}, err
	}
	verified := inspected.Verified
	spec.key = revKey
	spec.verifiedPDF = &verified
	spec.selectedOrdinal = spec.pageIdx
	spec.sourceCodec = image.CodecJPEG
	return spec, nil
}

func (s *CoverService) revalidatePDFCoverCaller(
	ctx context.Context,
	deadline time.Time,
	totalWait time.Duration,
	spec archiveCoverSpec,
) error {
	if err := checkCallerDeadline(ctx, deadline, totalWait, spec.key); err != nil {
		return err
	}
	vCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	cur, err := s.archiveOpener.VerifyPDF(vCtx, cloneAuthorizedAssetFile(spec.fileSnapshot))
	if deadlineErr := checkCallerDeadline(ctx, deadline, totalWait, spec.key); deadlineErr != nil {
		return deadlineErr
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && vCtx.Err() == context.DeadlineExceeded {
			return &CoverWaitTimeoutError{
				Key:     spec.key,
				Timeout: totalWait,
			}
		}
		return classifyPDFCoverError(ctx, spec.assetID, "revalidate pdf", err)
	}
	if spec.verifiedPDF == nil || !cur.Matches(*spec.verifiedPDF) || string(cur.ExtractKey) != spec.key.ArchiveRevisionKey {
		return &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "source_changed",
			Err:     library.ErrArchiveStale,
		}
	}
	return nil
}

func (s *CoverService) generatePDFCover(genCtx context.Context, spec archiveCoverSpec) (image.CoverEntry, error) {
	if s.archiveOpener == nil || s.archiveOpener.PDFService() == nil {
		return image.CoverEntry{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "corrupt_or_unsupported_archive",
			Err:     container.ErrUnsupported,
		}
	}
	if spec.verifiedPDF == nil {
		return image.CoverEntry{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "source_changed",
			Err:     library.ErrArchiveStale,
		}
	}
	expected := *spec.verifiedPDF
	req := pdf.RenderRequest{
		PageIndex: spec.pageIdx,
		MaxWidth:  spec.rendition.MaxWidth,
		MaxHeight: spec.rendition.MaxHeight,
		Format:    pdf.RenderFormatJPEG,
		Quality:   spec.rendition.Quality,
	}
	res, err := s.archiveOpener.RenderPDFPage(genCtx, cloneAuthorizedAssetFile(spec.fileSnapshot), &expected, req)
	if err != nil {
		op := fmt.Sprintf("render cover page %d of", spec.pageIdx)
		return image.CoverEntry{}, classifyPDFCoverError(genCtx, spec.assetID, op, err)
	}
	// Hold the result lease through the cover cache write.
	defer res.Lease.Release()

	data := res.Lease.CopyBytes()
	entry, err := s.cache.Put(genCtx, spec.key, data)
	if err != nil {
		return image.CoverEntry{}, fmt.Errorf("curation: cache cover %s: %w", spec.assetID, err)
	}
	return entry, nil
}

func classifyPDFCoverError(genCtx context.Context, assetID, op string, err error) error {
	if genCtx != nil && genCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	if (genCtx == nil || genCtx.Err() == nil) && errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("curation: %s %s: %w", op, assetID, err)
	}
	return classifyArchiveOpenerCoverError(genCtx, assetID, op, err)
}

func (s *CoverService) prepareVerifiedArchiveCoverSpec(
	ctx context.Context,
	deadline time.Time,
	totalWait time.Duration,
	spec archiveCoverSpec,
) (archiveCoverSpec, error) {
	meta, err := s.inspectArchiveCoverBounded(ctx, deadline, totalWait, spec, "inspect archive")
	if err != nil {
		return archiveCoverSpec{}, err
	}
	if spec.pageIdx < 0 || spec.pageIdx >= len(meta.Pages) || meta.Pages[spec.pageIdx].Suppressed || spec.suppressedSet[spec.pageIdx] {
		return archiveCoverSpec{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "no_displayable_page"}
	}
	expectedRev := meta.Provenance.Revision
	extractKey, ok := expectedRev.ExtractKey()
	if !ok {
		return archiveCoverSpec{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "source_changed",
			Err:     library.ErrArchiveStale,
		}
	}
	revKey, err := image.ArchiveRevisionCoverKey(spec.key.Digest, string(extractKey), spec.pageIdx, spec.rendition).Normalize()
	if err != nil {
		return archiveCoverSpec{}, err
	}
	selected := meta.Pages[spec.pageIdx]
	spec.key = revKey
	spec.verifiedArchive = true
	spec.expectedRev = &expectedRev
	spec.selectedOrdinal = selected.Ordinal
	spec.sourceCodec = image.NormalizeCodec(container.PageCodec(selected.Entry.NameBytes))
	return spec, nil
}

func (s *CoverService) revalidateArchiveCoverCaller(
	ctx context.Context,
	deadline time.Time,
	totalWait time.Duration,
	spec archiveCoverSpec,
) error {
	meta, err := s.inspectArchiveCoverBounded(ctx, deadline, totalWait, spec, "revalidate archive")
	if err != nil {
		return err
	}
	if spec.pageIdx < 0 || spec.pageIdx >= len(meta.Pages) || meta.Pages[spec.pageIdx].Suppressed || spec.suppressedSet[spec.pageIdx] {
		return &CoverUnavailableError{AssetID: spec.assetID, Reason: "no_displayable_page"}
	}
	curRev := meta.Provenance.Revision
	curExtractKey, ok := curRev.ExtractKey()
	if !ok || spec.expectedRev == nil || !curRev.Matches(*spec.expectedRev) || string(curExtractKey) != spec.key.ArchiveRevisionKey || meta.Pages[spec.pageIdx].Ordinal != spec.selectedOrdinal {
		return &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "source_changed",
			Err:     library.ErrArchiveStale,
		}
	}
	return nil
}

func (s *CoverService) inspectArchiveCoverBounded(
	ctx context.Context,
	deadline time.Time,
	totalWait time.Duration,
	spec archiveCoverSpec,
	op string,
) (*library.ArchiveMetadata, error) {
	if err := checkCallerDeadline(ctx, deadline, totalWait, spec.key); err != nil {
		return nil, err
	}
	inspectCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	meta, err := s.archiveOpener.Inspect(inspectCtx, cloneAuthorizedAssetFile(spec.fileSnapshot))
	if deadlineErr := checkCallerDeadline(ctx, deadline, totalWait, spec.key); deadlineErr != nil {
		return nil, deadlineErr
	}
	if err == nil {
		return meta, nil
	}
	if errors.Is(err, context.DeadlineExceeded) && inspectCtx.Err() == context.DeadlineExceeded {
		return nil, &CoverWaitTimeoutError{
			Key:     spec.key,
			Timeout: totalWait,
		}
	}
	return nil, classifyArchiveOpenerCoverError(ctx, spec.assetID, op, err)
}

func (s *CoverService) generateArchiveOpenerCover(genCtx context.Context, spec archiveCoverSpec) (image.CoverEntry, error) {
	if s.archiveOpener == nil {
		return image.CoverEntry{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "corrupt_or_unsupported_archive",
			Err:     container.ErrUnsupported,
		}
	}
	if !spec.verifiedArchive || spec.expectedRev == nil {
		return image.CoverEntry{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "source_changed",
			Err:     library.ErrArchiveStale,
		}
	}
	expectedRev := *spec.expectedRev
	stream, err := s.archiveOpener.OpenMember(genCtx, cloneAuthorizedAssetFile(spec.fileSnapshot), library.OpenMemberRequest{
		Ordinal:          spec.selectedOrdinal,
		ExpectedRevision: &expectedRev,
	})
	if err != nil {
		op := fmt.Sprintf("open cover page %d of", spec.pageIdx)
		return image.CoverEntry{}, classifyArchiveOpenerCoverError(genCtx, spec.assetID, op, err)
	}
	closeStream := true
	defer func() {
		if closeStream {
			_ = stream.Close()
		}
	}()

	renderOpts := spec.rendition
	if spec.sourceCodec != "" {
		renderOpts.SourceCodec = spec.sourceCodec
	}
	tracker := &archiveCoverReadErrTracker{r: stream}
	limitedRC := &limitedCoverPageReader{
		r:         tracker,
		remaining: defaultMaxCoverPageBytes,
	}
	rendered, renderErr := s.pipelines.RenderCover(genCtx, limitedRC, renderOpts)
	// Release the decoder permit or extraction cache pin before publishing to CoverCache.
	closeErr := stream.Close()
	closeStream = false

	if limitedRC.exceeded || errors.Is(renderErr, errCoverPageLimitExceeded) {
		return image.CoverEntry{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "page_too_large",
			Err:     errors.Join(fmt.Errorf("%w (%d bytes)", errCoverPageLimitExceeded, defaultMaxCoverPageBytes), closeErr),
		}
	}
	if readErr := tracker.Err(); readErr != nil {
		op := fmt.Sprintf("render cover page %d of", spec.pageIdx)
		return image.CoverEntry{}, classifyArchiveOpenerCoverError(genCtx, spec.assetID, op, errors.Join(readErr, closeErr))
	}
	if renderErr != nil {
		op := fmt.Sprintf("render cover page %d of", spec.pageIdx)
		return image.CoverEntry{}, classifyArchiveOpenerCoverError(genCtx, spec.assetID, op, errors.Join(renderErr, closeErr))
	}
	if closeErr != nil {
		op := fmt.Sprintf("close cover page %d of", spec.pageIdx)
		return image.CoverEntry{}, classifyArchiveOpenerCoverError(genCtx, spec.assetID, op, closeErr)
	}

	entry, err := s.cache.Put(genCtx, spec.key, rendered.Data)
	if err != nil {
		return image.CoverEntry{}, fmt.Errorf("curation: cache cover %s: %w", spec.assetID, err)
	}
	return entry, nil
}

func classifyArchiveOpenerCoverError(genCtx context.Context, assetID, op string, err error) error {
	if genCtx != nil && genCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	switch {
	case isArchiveTransientBusyError(err):
		return fmt.Errorf("curation: %s %s: %w", op, assetID, err)
	case errors.Is(err, library.ErrArchiveRootOffline):
		return &CoverUnavailableError{AssetID: assetID, Reason: "root_offline", Err: err}
	case errors.Is(err, library.ErrArchiveStale),
		errors.Is(err, extractcache.ErrStaleSource):
		return &CoverUnavailableError{AssetID: assetID, Reason: "source_changed", Err: err}
	case errors.Is(err, os.ErrNotExist),
		errors.Is(err, library.ErrArchiveUnavailable):
		return &CoverUnavailableError{AssetID: assetID, Reason: "file_missing", Err: err}
	case errors.Is(err, library.ErrArchivePageSuppressed),
		errors.Is(err, extractcache.ErrInvalidMemberIndex):
		return &CoverUnavailableError{AssetID: assetID, Reason: "no_displayable_page", Err: err}
	case errors.Is(err, library.ErrArchiveFormatMismatch),
		errors.Is(err, library.ErrArchiveCacheUnavailable),
		errors.Is(err, container.ErrCorrupt),
		errors.Is(err, container.ErrUnknownFormat),
		errors.Is(err, container.ErrEncrypted),
		errors.Is(err, container.ErrUnsupported),
		errors.Is(err, container.ErrEntryNotFound),
		errors.Is(err, container.ErrExtractionLimit),
		errors.Is(err, extractcache.ErrExtractionLimit),
		errors.Is(err, io.ErrUnexpectedEOF):
		return &CoverUnavailableError{AssetID: assetID, Reason: "corrupt_or_unsupported_archive", Err: err}
	case errors.Is(err, image.ErrCorrupt),
		errors.Is(err, image.ErrUnsupportedFormat),
		errors.Is(err, image.ErrPixelLimitExceeded),
		errors.Is(err, image.ErrPreflightLimitExceeded):
		return &CoverUnavailableError{AssetID: assetID, Reason: "corrupt_or_unsupported_image", Err: err}
	default:
		return &CoverUnavailableError{
			AssetID: assetID,
			Reason:  "file_unreadable",
			Err:     fmt.Errorf("curation: %s %s: %w", op, assetID, err),
		}
	}
}

func (s *CoverService) renderArchiveCoverPage(
	genCtx context.Context,
	f ReadAtCloser,
	trackedF *errTrackingReaderAt,
	cr container.ContainerReader,
	obs0 archiveObservation,
	spec archiveCoverSpec,
	pageEntry container.Entry,
) (image.Result, error) {
	rc, err := cr.Open(pageEntry.Index)
	if err != nil {
		if chErr := checkOpenedArchiveUnchanged(f, spec, obs0); chErr != nil {
			return image.Result{}, chErr
		}
		op := fmt.Sprintf("open cover page %d of", spec.pageIdx)
		return image.Result{}, classifyArchiveReadError(genCtx, spec.assetID, op, trackedF.readErr(), err)
	}
	defer func() {
		_ = rc.Close()
	}()

	renderOpts := spec.rendition
	if codec := image.NormalizeCodec(container.PageCodec(pageEntry.NameBytes)); codec != "" {
		renderOpts.SourceCodec = codec
	}

	limitedRC := &limitedCoverPageReader{
		r:         rc,
		remaining: defaultMaxCoverPageBytes,
	}
	rendered, err := s.pipelines.RenderCover(genCtx, limitedRC, renderOpts)
	if err == nil && !limitedRC.exceeded {
		return rendered, nil
	}

	if genCtx.Err() == nil {
		if chErr := checkOpenedArchiveUnchanged(f, spec, obs0); chErr != nil {
			return image.Result{}, chErr
		}
	}
	if limitedRC.exceeded || errors.Is(err, errCoverPageLimitExceeded) {
		return image.Result{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "page_too_large",
			Err:     fmt.Errorf("%w (%d bytes)", errCoverPageLimitExceeded, defaultMaxCoverPageBytes),
		}
	}
	readErr := limitedRC.readErr
	if readErr == nil {
		readErr = trackedF.readErr()
	}
	op := fmt.Sprintf("render cover page %d of", spec.pageIdx)
	return image.Result{}, classifyArchiveReadError(genCtx, spec.assetID, op, readErr, err)
}

type archiveObservation struct {
	hasStat bool
	size    int64
	modTime time.Time
}

func observeOpenedArchive(f ReadAtCloser, spec archiveCoverSpec) (archiveObservation, error) {
	statable, ok := f.(statReadAtCloser)
	if !ok {
		return archiveObservation{size: spec.fileSize}, nil
	}
	info, err := statable.Stat()
	if err != nil {
		return archiveObservation{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "file_unreadable", Err: err}
	}
	if !info.Mode().IsRegular() {
		return archiveObservation{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "non_regular_file"}
	}
	return archiveObservation{
		hasStat: true,
		size:    info.Size(),
		modTime: info.ModTime(),
	}, nil
}

func checkObservationUnchanged(assetID string, before, after archiveObservation) error {
	if !before.hasStat || !after.hasStat {
		return nil
	}
	if after.size != before.size || !after.modTime.Equal(before.modTime) {
		return &CoverUnavailableError{
			AssetID: assetID,
			Reason:  "source_changed",
			Err: fmt.Errorf("opened archive changed during cover generation (size %d->%d, mtime %s->%s)",
				before.size, after.size, before.modTime.UTC().Format(time.RFC3339Nano), after.modTime.UTC().Format(time.RFC3339Nano)),
		}
	}
	return nil
}

func checkOpenedArchiveUnchanged(f ReadAtCloser, spec archiveCoverSpec, baseline archiveObservation) error {
	cur, err := observeOpenedArchive(f, spec)
	if err != nil {
		return err
	}
	return checkObservationUnchanged(spec.assetID, baseline, cur)
}

func verifyOpenedArchive(
	ctx context.Context,
	f ReadAtCloser,
	spec archiveCoverSpec,
	baseline *archiveObservation,
) (archiveObservation, error) {
	obs, err := observeOpenedArchive(f, spec)
	if err != nil {
		return archiveObservation{}, err
	}

	digest, err := scanner.PartialFingerprint(f, obs.size)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return archiveObservation{}, ctxErr
		}
		return archiveObservation{}, &CoverUnavailableError{AssetID: spec.assetID, Reason: "file_unreadable", Err: err}
	}
	if digest != spec.key.Digest {
		return archiveObservation{}, &CoverUnavailableError{
			AssetID: spec.assetID,
			Reason:  "digest_mismatch",
			Err:     fmt.Errorf("archive fingerprint %s differs from expected %s", digest, spec.key.Digest),
		}
	}

	expected := obs
	if baseline != nil {
		if err := checkObservationUnchanged(spec.assetID, *baseline, obs); err != nil {
			return archiveObservation{}, err
		}
		expected = *baseline
	}

	afterFP, err := observeOpenedArchive(f, spec)
	if err != nil {
		return archiveObservation{}, err
	}
	if err := checkObservationUnchanged(spec.assetID, expected, afterFP); err != nil {
		return archiveObservation{}, err
	}
	return expected, nil
}

const seriesCoverBatchSize = 8

type errTrackingReaderAt struct {
	ra io.ReaderAt

	mu  sync.Mutex
	err error
}

func (t *errTrackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := t.ra.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) {
		t.mu.Lock()
		if t.err == nil {
			t.err = err
		}
		t.mu.Unlock()
	}
	return n, err
}

func (t *errTrackingReaderAt) readErr() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// archiveCoverReadErrTracker records the first non-EOF error returned directly
// by an admitted member reader before image helpers can format or reclassify it.
type archiveCoverReadErrTracker struct {
	r   io.Reader
	mu  sync.Mutex
	err error
}

func (t *archiveCoverReadErrTracker) Read(p []byte) (int, error) {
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

func (t *archiveCoverReadErrTracker) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

type limitedCoverPageReader struct {
	r         io.Reader
	remaining int64
	exceeded  bool
	readErr   error
}

func (lr *limitedCoverPageReader) Read(dst []byte) (int, error) {
	if lr.exceeded {
		return 0, errCoverPageLimitExceeded
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if lr.remaining <= 0 {
		var probe [1]byte
		n, err := lr.r.Read(probe[:])
		if n > 0 {
			lr.exceeded = true
			return 0, errCoverPageLimitExceeded
		}
		lr.recordReadErr(err)
		return 0, err
	}
	if int64(len(dst)) > lr.remaining {
		dst = dst[:lr.remaining]
	}
	n, err := lr.r.Read(dst)
	if n > 0 {
		lr.remaining -= int64(n)
	}
	lr.recordReadErr(err)
	return n, err
}

func (lr *limitedCoverPageReader) recordReadErr(err error) {
	if err != nil && !errors.Is(err, io.EOF) && !isStreamCorruptionError(err) && lr.readErr == nil {
		lr.readErr = err
	}
}

func isStreamCorruptionError(err error) bool {
	if errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, zip.ErrFormat) ||
		errors.Is(err, zip.ErrAlgorithm) ||
		errors.Is(err, zip.ErrChecksum) {
		return true
	}
	var corruptFlate flate.CorruptInputError
	var internalFlate flate.InternalError
	return errors.As(err, &corruptFlate) || errors.As(err, &internalFlate)
}

func classifyArchiveReadError(genCtx context.Context, assetID, op string, readErr, opErr error) error {
	if readErr != nil {
		if genCtx.Err() != nil && (errors.Is(readErr, context.Canceled) || errors.Is(readErr, context.DeadlineExceeded)) {
			return readErr
		}
		return &CoverUnavailableError{
			AssetID: assetID,
			Reason:  "file_unreadable",
			Err:     fmt.Errorf("curation: %s %s: %w", op, assetID, readErr),
		}
	}
	return classifySourceCoverError(assetID, fmt.Errorf("curation: %s %s: %w", op, assetID, opErr))
}

func classifySourceCoverError(assetID string, err error) error {
	switch {
	case errors.Is(err, container.ErrCorrupt),
		errors.Is(err, container.ErrUnknownFormat),
		errors.Is(err, container.ErrEncrypted),
		errors.Is(err, container.ErrUnsupported),
		errors.Is(err, container.ErrEntryNotFound):
		return &CoverUnavailableError{AssetID: assetID, Reason: "corrupt_or_unsupported_archive", Err: err}
	case errors.Is(err, image.ErrCorrupt),
		errors.Is(err, image.ErrUnsupportedFormat),
		errors.Is(err, image.ErrPixelLimitExceeded),
		errors.Is(err, image.ErrPreflightLimitExceeded):
		return &CoverUnavailableError{AssetID: assetID, Reason: "corrupt_or_unsupported_image", Err: err}
	default:
		return err
	}
}

func isCandidateUnavailableError(err error) bool {
	return errors.Is(err, ErrCoverUnavailable) ||
		errors.Is(err, container.ErrCorrupt) ||
		errors.Is(err, container.ErrUnknownFormat) ||
		errors.Is(err, container.ErrEncrypted) ||
		errors.Is(err, container.ErrUnsupported) ||
		errors.Is(err, container.ErrEntryNotFound) ||
		errors.Is(err, image.ErrCorrupt) ||
		errors.Is(err, image.ErrUnsupportedFormat) ||
		errors.Is(err, image.ErrPixelLimitExceeded) ||
		errors.Is(err, image.ErrPreflightLimitExceeded)
}

// GetCover resolves targetID of the given target kind (VOLUME or SERIES) under
// principal's SERVER-label policies and serves its rendered JPEG cover and
// strong ETag through the daemon-owned cover pool (ADR-0006 §5, ADR-0010 §2,
// ADR-0015 §4).
func (s *CoverService) GetCover(ctx context.Context, principal *domain.Principal, kind domain.ItemType, targetID string) (*app.CoverRendition, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: %w", app.ErrServiceBusy, ErrCoverPoolNotRunning)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if principal == nil || strings.TrimSpace(principal.User.ID) == "" {
		return nil, app.ErrUnauthorized
	}
	if kind != domain.ItemTypeVolume && kind != domain.ItemTypeSeries {
		return nil, fmt.Errorf("%w: unsupported cover target kind %q", app.ErrInvalidInput, kind)
	}
	if strings.TrimSpace(targetID) == "" {
		return nil, fmt.Errorf("%w: target id is required", app.ErrInvalidInput)
	}
	if s.readTx == nil {
		return nil, ErrMissingTransactor
	}

	scope := storage.CatalogueReadScope{
		Principal:      principal,
		IncludeTrashed: false,
	}
	waitTimeout := s.waitTimeout
	if waitTimeout <= 0 {
		waitTimeout = DefaultCoverWaitTimeout
	}
	deadline := time.Now().Add(waitTimeout)

	if kind == domain.ItemTypeVolume {
		return s.getVolumeCover(ctx, scope, targetID, deadline, waitTimeout)
	}
	return s.getSeriesCover(ctx, scope, targetID, deadline, waitTimeout)
}

func (s *CoverService) getVolumeCover(
	ctx context.Context,
	scope storage.CatalogueReadScope,
	volumeID string,
	deadline time.Time,
	totalWait time.Duration,
) (*app.CoverRendition, error) {
	var files []storage.AuthorizedAssetFile
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo := tx.Catalogue()
		if catRepo == nil {
			return errors.New("curation: read transaction missing catalogue repository")
		}
		var listErr error
		files, listErr = catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, volumeID)
		return listErr
	})
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, app.ErrNotFound
		}
		return nil, err
	}
	if len(files) == 0 {
		return nil, app.ErrNotFound
	}

	rendition, offlineErr, lastUnavail, err := s.tryVolumeAssetCandidates(
		ctx, domain.ItemTypeVolume, volumeID, volumeID, files, deadline, totalWait,
	)
	if err != nil {
		return nil, err
	}
	if rendition != nil {
		return rendition, nil
	}
	if offlineErr != nil {
		return nil, fmt.Errorf("%w: %w", app.ErrServiceBusy, offlineErr)
	}
	if lastUnavail != nil {
		return nil, fmt.Errorf("%w: %w", app.ErrNotFound, lastUnavail)
	}
	return nil, app.ErrNotFound
}

func (s *CoverService) getSeriesCover(
	ctx context.Context,
	scope storage.CatalogueReadScope,
	seriesID string,
	deadline time.Time,
	totalWait time.Duration,
) (*app.CoverRendition, error) {
	var (
		after       *storage.SeriesCoverCursor
		offlineErr  error
		lastUnavail error
	)
	for {
		if after != nil && time.Until(deadline) <= 0 {
			return nil, fmt.Errorf("%w: %w", app.ErrServiceBusy, &CoverWaitTimeoutError{
				Timeout: totalWait,
			})
		}
		batch, err := s.listSeriesCoverBatch(ctx, scope, seriesID, after)
		if err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			break
		}

		rendition, batchOffline, batchUnavail, err := s.trySeriesCoverBatch(ctx, seriesID, batch, deadline, totalWait)
		if err != nil {
			return nil, err
		}
		if rendition != nil {
			return rendition, nil
		}
		if batchOffline != nil && offlineErr == nil {
			offlineErr = batchOffline
		}
		if batchUnavail != nil {
			lastUnavail = batchUnavail
		}

		if len(batch) < seriesCoverBatchSize {
			break
		}
		cursor := batch[len(batch)-1].Cursor
		after = &cursor
	}

	if offlineErr != nil {
		return nil, fmt.Errorf("%w: %w", app.ErrServiceBusy, offlineErr)
	}
	if lastUnavail != nil {
		return nil, fmt.Errorf("%w: %w", app.ErrNotFound, lastUnavail)
	}
	return nil, app.ErrNotFound
}

func (s *CoverService) listSeriesCoverBatch(
	ctx context.Context,
	scope storage.CatalogueReadScope,
	seriesID string,
	after *storage.SeriesCoverCursor,
) ([]storage.SeriesCoverCandidate, error) {
	var batch []storage.SeriesCoverCandidate
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo := tx.Catalogue()
		if catRepo == nil {
			return errors.New("curation: read transaction missing catalogue repository")
		}
		var listErr error
		batch, listErr = catRepo.ListSeriesCoverCandidates(ctx, scope, seriesID, seriesCoverBatchSize, after)
		return listErr
	})
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, app.ErrNotFound
		}
		return nil, err
	}
	return batch, nil
}

func (s *CoverService) trySeriesCoverBatch(
	ctx context.Context,
	seriesID string,
	batch []storage.SeriesCoverCandidate,
	deadline time.Time,
	totalWait time.Duration,
) (rendition *app.CoverRendition, offlineErr error, lastUnavail error, err error) {
	for _, volCand := range batch {
		rendition, volOfflineErr, unavailErr, tryErr := s.tryVolumeAssetCandidates(
			ctx, domain.ItemTypeSeries, seriesID, volCand.VolumeID, volCand.Files, deadline, totalWait,
		)
		if tryErr != nil {
			return nil, nil, nil, tryErr
		}
		if rendition != nil {
			return rendition, nil, nil, nil
		}
		if volOfflineErr != nil && offlineErr == nil {
			offlineErr = volOfflineErr
		}
		if unavailErr != nil {
			lastUnavail = unavailErr
		}
	}
	return nil, offlineErr, lastUnavail, nil
}

func (s *CoverService) tryVolumeAssetCandidates(
	ctx context.Context,
	targetKind domain.ItemType,
	targetID string,
	volumeID string,
	files []storage.AuthorizedAssetFile,
	deadline time.Time,
	totalWait time.Duration,
) (rendition *app.CoverRendition, offlineErr error, lastUnavail error, err error) {
	for i := range files {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, nil, nil, fmt.Errorf("%w: %w", app.ErrServiceBusy, &CoverWaitTimeoutError{
				Timeout: totalWait,
			})
		}
		src := coverAssetSourceFromAuthorizedFile(&files[i])
		entry, genErr := s.getOrGenerateCover(ctx, src, remaining)
		if genErr == nil {
			return &app.CoverRendition{
				TargetID:    targetID,
				ContentType: entry.ContentType,
				Data:        entry.Data,
				ETag:        computeCoverETag(targetKind, targetID, volumeID, src.AssetID, entry),
			}, nil, nil, nil
		}
		if errors.Is(genErr, ErrCoverPoolNotRunning) ||
			errors.Is(genErr, ErrCoverPoolClosed) ||
			errors.Is(genErr, ErrCoverWaitTimeout) ||
			errors.Is(genErr, ErrCoverQueueFull) ||
			((ctx == nil || ctx.Err() == nil) && errors.Is(genErr, context.DeadlineExceeded)) ||
			isArchiveTransientBusyError(genErr) {
			return nil, nil, nil, fmt.Errorf("%w: %w", app.ErrServiceBusy, genErr)
		}
		if isCandidateUnavailableError(genErr) {
			var unavail *CoverUnavailableError
			if errors.As(genErr, &unavail) && unavail.Reason == "root_offline" && offlineErr == nil {
				offlineErr = genErr
			}
			lastUnavail = genErr
			continue
		}
		return nil, nil, nil, genErr
	}
	return nil, offlineErr, lastUnavail, nil
}

func coverAssetSourceFromAuthorizedFile(file *storage.AuthorizedAssetFile) coverAssetSource {
	if file == nil {
		return coverAssetSource{}
	}
	return coverAssetSource{
		AssetID:         file.AssetID,
		VolumeID:        file.VolumeID,
		LibraryID:       file.LibraryID,
		LibraryRootID:   file.LibraryRootID,
		RootPathBytes:   slices.Clone(file.RootPathBytes),
		RootState:       domain.LibraryRootState(file.RootState),
		RelPathBytes:    slices.Clone(file.RelPathBytes),
		RelPathDisplay:  file.RelPathDisplay,
		FileSize:        file.FileSize,
		Format:          file.Format,
		DigestKind:      file.DigestKind,
		Digest:          file.Digest,
		PageCount:       file.PageCount,
		CoverPageIndex:  file.CoverPageIndex,
		SuppressedPages: slices.Clone(file.SuppressedPages),
		MissingSince:    cloneTimePtr(file.MissingSince),
		RetiredAt:       cloneTimePtr(file.RetiredAt),
	}
}

func computeCoverETag(targetKind domain.ItemType, targetID, volumeID, assetID string, entry image.CoverEntry) string {
	h := sha256.New()
	writeETagField(h, string(targetKind))
	writeETagField(h, targetID)
	writeETagField(h, volumeID)
	writeETagField(h, assetID)
	writeETagField(h, string(entry.Key.SourceKind))
	writeETagField(h, entry.Key.Digest)
	if entry.Key.ArchiveRevisionKey != "" {
		writeETagField(h, "archive_rev:"+entry.Key.ArchiveRevisionKey)
	}
	writeETagField(h, strconv.Itoa(entry.Key.PageIndex))
	writeETagField(h, string(entry.Key.Rendition.OutputFormat))
	writeETagField(h, strconv.Itoa(entry.Key.Rendition.MaxWidth))
	writeETagField(h, strconv.Itoa(entry.Key.Rendition.MaxHeight))
	writeETagField(h, strconv.Itoa(entry.Key.Rendition.Quality))
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(entry.Data)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(entry.Data)
	return fmt.Sprintf(`"%x"`, h.Sum(nil))
}

func writeETagField(h hash.Hash, val string) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(val)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(val))
}

// HidePage is scheduled for M2 (ADR-0010 §3).
func (s *CoverService) HidePage(context.Context, *domain.Principal, app.HidePageRequest) error {
	return app.ErrNotImplemented
}

// StageTrash is scheduled for M2 (ADR-0010 §4).
func (s *CoverService) StageTrash(context.Context, *domain.Principal, app.StageTrashRequest) error {
	return app.ErrNotImplemented
}

// ListTrash is scheduled for M2 (ADR-0010 §4).
func (s *CoverService) ListTrash(context.Context, *domain.Principal) ([]app.TrashItem, error) {
	return nil, app.ErrNotImplemented
}

// RestoreTrash is scheduled for M2 (ADR-0010 §4).
func (s *CoverService) RestoreTrash(context.Context, *domain.Principal, string) error {
	return app.ErrNotImplemented
}

// PurgeTrash is scheduled for M2 (ADR-0010 §4).
func (s *CoverService) PurgeTrash(context.Context, *domain.Principal, app.PurgeTrashRequest) (string, error) {
	return "", app.ErrNotImplemented
}
