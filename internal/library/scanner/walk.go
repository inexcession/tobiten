package scanner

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
	"syscall"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/opf"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
)

// DefaultInspectionWorkers is the conservative default cap on concurrent file
// inspections within one root scan when Workers is zero (ADR-0003 §3, M1B-D2).
const DefaultInspectionWorkers = 2

const maxComicInfoBytes = 1 * 1024 * 1024

// MaxRetainedSkippedEntries caps the number of skipped-entry samples retained
// per root in WalkResult and RootScanResult.
const MaxRetainedSkippedEntries = 100

var (
	// ErrInvalidWorkerCount is returned when WalkOptions.Workers is negative.
	ErrInvalidWorkerCount = errors.New("scanner: inspection worker count cannot be negative")
	// ErrRootNotDirectory is returned when the configured root path is not a directory.
	ErrRootNotDirectory = errors.New("scanner: root path is not a directory")
)

// KnownFile records the previously indexed size and modification time for a
// root-relative path, used to skip unchanged files without opening them (ADR-0003 §1).
type KnownFile struct {
	Size  int64
	Mtime *time.Time
}

// SkipReason identifies why an encountered entry was skipped during a root walk.
type SkipReason string

const (
	// SkipReasonHidden indicates a dot-prefixed entry or macOS "__MACOSX" directory.
	SkipReasonHidden SkipReason = "hidden"
	// SkipReasonTemporary indicates a temporary or in-progress download/write file.
	SkipReasonTemporary SkipReason = "temporary"
	// SkipReasonNonCBZ indicates a regular file whose extension is not supported by the active format registry.
	SkipReasonNonCBZ SkipReason = "non_cbz"
	// SkipReasonNonRegular indicates a special filesystem object (FIFO, socket, device).
	SkipReasonNonRegular SkipReason = "non_regular"
	// SkipReasonUnreadable indicates an entry that could not be stat'd, read, or opened.
	SkipReasonUnreadable SkipReason = "unreadable"
	// SkipReasonCorruptArchive indicates an archive that failed sniffing, opening, or CRC/structure checks.
	SkipReasonCorruptArchive SkipReason = "corrupt_archive"
	// SkipReasonBrokenSymlink indicates a symlink whose target does not exist or cannot be resolved.
	SkipReasonBrokenSymlink SkipReason = "broken_symlink"
	// SkipReasonSymlinkCycle indicates a directory symlink pointing to an ancestor in the active walk path.
	SkipReasonSymlinkCycle SkipReason = "symlink_cycle"
	// SkipReasonDepthLimit indicates a directory excluded by the traversal limit.
	SkipReasonDepthLimit SkipReason = "depth_limit"
	// SkipReasonDocumentTimeout indicates a started PDF count exceeded its hard
	// per-document execution deadline while the scan and PDF service remained live.
	SkipReasonDocumentTimeout SkipReason = "document_timeout"
	// SkipReasonIndexFailed indicates a file whose inspection succeeded but whose catalogue indexing failed.
	SkipReasonIndexFailed SkipReason = "index_failed"
	// SkipReasonSidecarIndeterminate indicates an isolated sidecar observation that
	// could not be safely read, parsed, or uniquely assigned; prior provenance is preserved.
	SkipReasonSidecarIndeterminate SkipReason = "sidecar_indeterminate"
)

// EntryKind classifies one result emitted by WalkRoot.
type EntryKind string

const (
	// EntryInspected identifies a new or changed CBZ archive that was opened and inspected.
	EntryInspected EntryKind = "inspected"
	// EntryUnchanged identifies a CBZ file skipped without opening because size and mtime matched Known.
	EntryUnchanged EntryKind = "unchanged"
	// EntrySkipped identifies a skipped file, directory, symlink, or corrupt/unreadable archive.
	EntrySkipped EntryKind = "skipped"
	// EntrySidecarRefresh identifies an unchanged media file whose associated
	// local sidecar metadata or artwork observations changed since last scan.
	EntrySidecarRefresh EntryKind = "sidecar_refresh"
)

// SkippedEntry describes an entry skipped during traversal without aborting the walk.
type SkippedEntry struct {
	RelPath domain.PathIdentity
	IsDir   bool
	Reason  SkipReason
	Err     error
}

// UnchangedFile describes a CBZ file skipped without opening because its size
// and modification time matched the caller's known state.
type UnchangedFile struct {
	RelPath domain.PathIdentity
	Size    int64
	Mtime   time.Time
}

// InspectedFile holds the identity, fingerprint, container layout, and parsed
// ComicInfo metadata for a new or changed CBZ file.
type InspectedFile struct {
	RelPath              domain.PathIdentity
	Size                 int64
	Mtime                time.Time
	Format               domain.MediaFormat
	DigestKind           domain.DigestKind
	Digest               string
	PageCount            int
	CoverPageIndex       int
	SuppressedPages      []int
	ImageCodecs          []string
	SolidArchive         bool
	ArchiveInvalidUTF8   bool
	ComicInfo            *comicinfo.Metadata
	ComicInfoDiagnostics []comicinfo.Diagnostic
	ComicInfoErr         error
	OPFMetadata          *sidecar.Metadata
	Sidecars             *AssetSidecarBundle
}

// SidecarRefreshFile describes an unchanged media file whose sidecar state
// requires reconciliation without treating the change as a media revision.
// Inspected is non-nil only when the media file was opened read-only to capture
// its embedded fallback metadata.
type SidecarRefreshFile struct {
	RelPath   domain.PathIdentity
	Size      int64
	Mtime     time.Time
	Sidecars  AssetSidecarBundle
	Inspected *InspectedFile
}

// WalkEntry carries a single inspected, unchanged, skipped, or sidecar-refresh outcome from WalkRoot.
type WalkEntry struct {
	Kind           EntryKind
	Inspected      *InspectedFile
	Unchanged      *UnchangedFile
	Skipped        *SkippedEntry
	SidecarRefresh *SidecarRefreshFile
}

// IncompletePrefix describes a relative directory or unresolved directory link
// prefix whose subtree could not be walked completely (ADR-0003 §6, R6-D1).
type IncompletePrefix struct {
	RelPath domain.PathIdentity
	Reason  SkipReason
	Err     error
}

// WalkResult summarizes a WalkRoot invocation. Complete is true only if every
// reachable directory in the root was read and all scheduled inspections
// completed without lost subtree coverage, cancellation, or callback errors.
type WalkResult struct {
	Complete            bool
	Files               []InspectedFile
	Unchanged           []UnchangedFile
	Skipped             []SkippedEntry
	SkippedByReason     map[SkipReason]int
	IncompletePrefixes  []IncompletePrefix
	InspectedCount      int
	UnchangedCount      int
	SkippedCount        int
	SidecarRefreshCount int
}

// ReadAtCloser is the read-only random-access file handle used to inspect an archive.
type ReadAtCloser interface {
	io.ReaderAt
	io.Closer
}

// WalkOptions configures WalkRoot.
type WalkOptions struct {
	// Workers caps concurrent file inspections within this scan (ADR-0003 §3, M1B-D2).
	// Zero selects DefaultInspectionWorkers; negative values return ErrInvalidWorkerCount.
	Workers int

	// Known maps raw root-relative path bytes (string(relBytes)) to previously
	// recorded size and mtime values for skipping unchanged CBZ files without opening them.
	Known map[string]KnownFile

	// KnownPaths optionally lists all known root-relative path bytes (string(relBytes)),
	// including missing or retired assets, for detecting incomplete directory prefixes
	// (such as dangling or looping directory symlinks). Keys from Known are always included.
	KnownPaths []string

	// DiscoverSidecars enables read-only discovery and verification of sibling
	// metadata and artwork sidecars within visited directories. Always enabled
	// when KnownSidecars is non-nil.
	DiscoverSidecars bool

	// KnownSidecars maps raw root-relative path bytes to previously persisted
	// sidecar observation summaries for unchanged-media refresh detection.
	KnownSidecars map[string]KnownSidecarState

	// Formats selects the ContainerReader registry used to inspect archives.
	// When nil, a default registry with cbz.Format() is created.
	Formats *container.FormatRegistry

	// DecoderLimiter optionally bounds concurrent CBR and CB7 decoder use
	// during archive inspection without holding permits across unrelated I/O.
	DecoderLimiter *container.DecoderLimiter

	// PDFService runs context-aware metadata-only PDF inspection when PDF is
	// registered in Formats. Scanner never invokes contextless Format.Open for PDFs.
	PDFService *pdf.Service

	// OnEntry, when non-nil, is called sequentially from a single goroutine as each
	// result is produced. Returning a non-nil error cancels the walk, marks the
	// result incomplete, and returns that error. When nil, WalkRoot collects all
	// results into WalkResult.
	OnEntry func(WalkEntry) error

	// ReadDir optionally overrides os.ReadDir for reading one directory at a time.
	ReadDir func(rawDir []byte) ([]os.DirEntry, error)

	// Stat optionally overrides os.Stat for following symlinks and inspecting file metadata.
	Stat func(rawPath []byte) (os.FileInfo, error)

	// Open optionally overrides read-only file opening for archive inspection.
	Open func(ctx context.Context, rawPath []byte) (ReadAtCloser, error)

	// CheckCancel, when non-nil, is called before admitting each new archive
	// inspection task in a worker. Returning a non-nil error aborts the walk
	// and propagates that error. It may be called concurrently when Workers > 1.
	CheckCancel func(context.Context) error
}

type inspectTask struct {
	relPath        domain.PathIdentity
	absPath        []byte
	size           int64
	mtime          time.Time
	sidecars       *AssetSidecarBundle
	sidecarRefresh bool
}

type statReadAtCloser interface {
	Stat() (os.FileInfo, error)
}

type walkRuntime struct {
	opts               WalkOptions
	root               []byte
	workers            int
	formats            *container.FormatRegistry
	limiter            *container.DecoderLimiter
	pdfService         *pdf.Service
	eligibleSuffixes   [][]byte
	readDir            func([]byte) ([]os.DirEntry, error)
	stat               func([]byte) (os.FileInfo, error)
	open               func(context.Context, []byte) (ReadAtCloser, error)
	knownPrefixes      map[string]struct{}
	incompleteMu       sync.Mutex
	incompletePrefixes []IncompletePrefix
	incompleteSeen     map[string]struct{}
}

func (rt *walkRuntime) recordIncompletePrefix(relPath domain.PathIdentity, reason SkipReason, err error) {
	key := string(relPath.Bytes)
	rt.incompleteMu.Lock()
	defer rt.incompleteMu.Unlock()
	if rt.incompleteSeen == nil {
		rt.incompleteSeen = make(map[string]struct{})
	}
	if _, exists := rt.incompleteSeen[key]; exists {
		return
	}
	rt.incompleteSeen[key] = struct{}{}
	rt.incompletePrefixes = append(rt.incompletePrefixes, IncompletePrefix{
		RelPath: relPath,
		Reason:  reason,
		Err:     err,
	})
}

func (rt *walkRuntime) snapshotIncompletePrefixes() []IncompletePrefix {
	rt.incompleteMu.Lock()
	defer rt.incompleteMu.Unlock()
	if len(rt.incompletePrefixes) == 0 {
		return nil
	}
	out := slices.Clone(rt.incompletePrefixes)
	slices.SortFunc(out, func(a, b IncompletePrefix) int {
		return bytes.Compare(a.RelPath.Bytes, b.RelPath.Bytes)
	})
	return out
}

func addKnownPathPrefixes(prefixes map[string]struct{}, relPath string) {
	for i := range len(relPath) {
		if relPath[i] == '/' && i > 0 {
			prefixes[relPath[:i]] = struct{}{}
		}
	}
}

func buildKnownPrefixes(known map[string]KnownFile, knownPaths []string) map[string]struct{} {
	if len(known) == 0 && len(knownPaths) == 0 {
		return nil
	}
	prefixes := make(map[string]struct{})
	for relPath := range known {
		addKnownPathPrefixes(prefixes, relPath)
	}
	for _, relPath := range knownPaths {
		addKnownPathPrefixes(prefixes, relPath)
	}
	return prefixes
}

func (rt *walkRuntime) hasKnownAssetUnderPrefix(relBytes []byte) bool {
	if len(rt.knownPrefixes) == 0 || len(relBytes) == 0 {
		return false
	}
	_, ok := rt.knownPrefixes[string(relBytes)]
	return ok
}

func shouldMarkSubtreeIncomplete(reason SkipReason, hasKnownBeneath bool) bool {
	if reason == SkipReasonUnreadable {
		return true
	}
	return (reason == SkipReasonBrokenSymlink || reason == SkipReasonSymlinkCycle) && hasKnownBeneath
}

// WalkRoot sequentially walks rootBytes (reading one directory at a time in
// deterministic raw-byte order) and inspects new or changed CBZ files on at most
// WalkOptions.Workers concurrent workers (ADR-0003 §§1, 3, 5; M1B-D2, M1B-D6).
//
// Scanner access is strictly read-only. Symlinks to readable files and
// directories (including targets outside rootBytes) are followed while preserving
// the raw link-relative path under rootBytes as asset identity. Directory cycles
// are detected against the active traversal ancestry so separate paths to a
// shared target can still be walked independently.
func WalkRoot(ctx context.Context, rootBytes []byte, opts WalkOptions) (WalkResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := domain.ValidateRootPathBytes(rootBytes); err != nil {
		return WalkResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return WalkResult{}, err
	}

	rt, err := newWalkRuntime(rootBytes, opts)
	if err != nil {
		return WalkResult{}, err
	}

	rootInfo, err := rt.stat(rt.root)
	if err != nil {
		return WalkResult{}, fmt.Errorf("scanner: stat root: %w", err)
	}
	if !rootInfo.IsDir() {
		return WalkResult{}, ErrRootNotDirectory
	}

	return rt.execute(ctx, rootInfo)
}

func newWalkRuntime(rootBytes []byte, opts WalkOptions) (*walkRuntime, error) {
	if opts.Workers < 0 {
		return nil, ErrInvalidWorkerCount
	}
	workers := opts.Workers
	if workers == 0 {
		workers = DefaultInspectionWorkers
	}

	formats := opts.Formats
	if formats == nil {
		formats = container.NewFormatRegistry()
		if err := formats.Register(cbz.Format()); err != nil {
			return nil, fmt.Errorf("scanner: register cbz format: %w", err)
		}
	}

	readDirFn := opts.ReadDir
	if readDirFn == nil {
		readDirFn = func(rawDir []byte) ([]os.DirEntry, error) {
			return os.ReadDir(string(rawDir))
		}
	}
	statFn := opts.Stat
	if statFn == nil {
		statFn = func(rawPath []byte) (os.FileInfo, error) {
			return os.Stat(string(rawPath))
		}
	}
	openFn := opts.Open
	if openFn == nil {
		openFn = func(ctx context.Context, rawPath []byte) (ReadAtCloser, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return paths.OpenRaw(rawPath)
		}
	}

	return &walkRuntime{
		opts:             opts,
		root:             trimTrailingSlashes(rootBytes),
		workers:          workers,
		formats:          formats,
		limiter:          opts.DecoderLimiter,
		pdfService:       opts.PDFService,
		eligibleSuffixes: eligibleSuffixesForRegistry(formats),
		readDir:          readDirFn,
		stat:             statFn,
		open:             openFn,
		knownPrefixes:    buildKnownPrefixes(opts.Known, opts.KnownPaths),
	}, nil
}

func trimTrailingSlashes(raw []byte) []byte {
	out := slices.Clone(raw)
	for len(out) > 1 && out[len(out)-1] == '/' {
		out = out[:len(out)-1]
	}
	return out
}

func (rt *walkRuntime) execute(ctx context.Context, rootInfo os.FileInfo) (WalkResult, error) {
	walkCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	tasksCh := make(chan inspectTask)
	resultsCh := make(chan WalkEntry)

	var workersWG sync.WaitGroup
	workersWG.Add(rt.workers)
	for range rt.workers {
		go func() {
			defer workersWG.Done()
			rt.runWorker(walkCtx, cancel, tasksCh, resultsCh)
		}()
	}

	go func() {
		defer close(resultsCh)
		defer workersWG.Wait()
		defer close(tasksCh)
		if err := rt.walkDir(walkCtx, nil, rt.root, []os.FileInfo{rootInfo}, true, tasksCh, resultsCh); err != nil {
			cancel(err)
		}
	}()

	res := rt.collectResults(walkCtx, cancel, resultsCh)
	res.IncompletePrefixes = rt.snapshotIncompletePrefixes()
	if cause := context.Cause(walkCtx); cause != nil {
		res.Complete = false
		return res, cause
	}
	if callerDeadlineExpired(ctx) {
		res.Complete = false
		if err := ctx.Err(); err != nil {
			return res, err
		}
		return res, context.DeadlineExceeded
	}

	res.Complete = len(res.IncompletePrefixes) == 0
	return res, nil
}

func (rt *walkRuntime) collectResults(
	walkCtx context.Context,
	cancel context.CancelCauseFunc,
	resultsCh <-chan WalkEntry,
) WalkResult {
	var res WalkResult
	var aborted bool
	collectSlices := rt.opts.OnEntry == nil

	for entry := range resultsCh {
		if !aborted && walkCtx.Err() != nil {
			aborted = true
		}
		if !aborted && rt.opts.CheckCancel != nil {
			if err := rt.opts.CheckCancel(walkCtx); err != nil {
				cancel(err)
				aborted = true
				continue
			}
		}

		rt.recordWalkResultEntry(&res, entry, collectSlices)

		if rt.opts.OnEntry != nil && !aborted {
			if err := rt.opts.OnEntry(entry); err != nil {
				cancel(err)
				aborted = true
			}
		}
	}
	return res
}

func (rt *walkRuntime) recordWalkResultEntry(res *WalkResult, entry WalkEntry, collectSlices bool) {
	switch entry.Kind {
	case EntryInspected:
		res.InspectedCount++
		if collectSlices && entry.Inspected != nil {
			res.Files = append(res.Files, *entry.Inspected)
		}
	case EntryUnchanged:
		res.UnchangedCount++
		if collectSlices && entry.Unchanged != nil {
			res.Unchanged = append(res.Unchanged, *entry.Unchanged)
		}
	case EntrySidecarRefresh:
		res.SidecarRefreshCount++
	case EntrySkipped:
		if entry.Skipped != nil {
			res.Skipped, res.SkippedByReason = appendSkippedSample(
				res.Skipped,
				res.SkippedByReason,
				&res.SkippedCount,
				*entry.Skipped,
				collectSlices,
			)
		} else {
			res.SkippedCount++
		}
	}
}

func (rt *walkRuntime) walkDir(
	ctx context.Context,
	relDir []byte,
	absDir []byte,
	ancestry []os.FileInfo,
	isRoot bool,
	tasksCh chan<- inspectTask,
	resultsCh chan<- WalkEntry,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var (
		entries      []os.DirEntry
		dirFI        os.FileInfo
		hasRealDirFI bool
		err          error
	)
	if rt.opts.ReadDir == nil && (rt.opts.DiscoverSidecars || rt.opts.KnownSidecars != nil) {
		entries, dirFI, err = readDirWithIdentity(absDir)
		hasRealDirFI = true
	} else {
		entries, err = rt.readDir(absDir)
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if isRoot {
			return fmt.Errorf("scanner: read root directory: %w", err)
		}
		relID, idErr := domain.NewRelativePathIdentity(relDir)
		if idErr != nil {
			return idErr
		}
		rt.recordIncompletePrefix(relID, SkipReasonUnreadable, err)
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			IsDir:   true,
			Reason:  SkipReasonUnreadable,
			Err:     err,
		})
	}

	// Ensure deterministic raw-byte order even when a custom ReadDir hook returns unsorted entries.
	slices.SortFunc(entries, func(a, b os.DirEntry) int {
		return bytes.Compare([]byte(a.Name()), []byte(b.Name()))
	})

	var dirSidecars *dirSidecarIndex
	if rt.opts.DiscoverSidecars || rt.opts.KnownSidecars != nil {
		if hasRealDirFI {
			dirSidecars = buildDirSidecarIndexWithIdentity(relDir, absDir, entries, rt.eligibleSuffixes, rt.stat, dirFI, true)
		} else {
			dirSidecars = buildDirSidecarIndex(relDir, absDir, entries, rt.eligibleSuffixes, rt.stat)
			if (rt.opts.ReadDir != nil || rt.opts.Stat != nil) && dirSidecars.dirFileInfo == nil {
				dirSidecars.syntheticFS = true
				dirSidecars.complete = true
			}
		}
	}

	for _, de := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := rt.visitEntry(ctx, relDir, absDir, ancestry, de, dirSidecars, tasksCh, resultsCh); err != nil {
			return err
		}
	}
	return nil
}

func (rt *walkRuntime) visitEntry(
	ctx context.Context,
	relDir []byte,
	absDir []byte,
	ancestry []os.FileInfo,
	de os.DirEntry,
	dirSidecars *dirSidecarIndex,
	tasksCh chan<- inspectTask,
	resultsCh chan<- WalkEntry,
) error {
	nameBytes := []byte(de.Name())
	relID, err := domain.NewRelativePathIdentity(joinRelativeBytes(relDir, nameBytes))
	if err != nil {
		return err
	}
	absBytes := paths.JoinDirEntry(absDir, nameBytes)

	entryType := de.Type()
	isDirHint := entryType.IsDir()

	if isReservedTempName(nameBytes) {
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			IsDir:   isDirHint,
			Reason:  SkipReasonTemporary,
		})
	}
	if isHiddenName(nameBytes) {
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			IsDir:   isDirHint,
			Reason:  SkipReasonHidden,
		})
	}

	needsFollow := entryType&os.ModeSymlink != 0 || entryType == 0
	if !needsFollow && !isDirHint {
		if !entryType.IsRegular() {
			return emitSkipped(ctx, resultsCh, SkippedEntry{
				RelPath: relID,
				Reason:  SkipReasonNonRegular,
			})
		}
		if isTemporaryFileName(nameBytes) {
			return emitSkipped(ctx, resultsCh, SkippedEntry{
				RelPath: relID,
				Reason:  SkipReasonTemporary,
			})
		}
		if !hasEligibleArchiveSuffix(nameBytes, rt.eligibleSuffixes) {
			return emitSkipped(ctx, resultsCh, SkippedEntry{
				RelPath: relID,
				Reason:  SkipReasonNonCBZ,
			})
		}
	}

	info, resolveErr := rt.resolveEntryInfo(absBytes, de, needsFollow)
	if resolveErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		reason := SkipReasonUnreadable
		if needsFollow {
			reason = classifyStatError(resolveErr)
		}
		if (isDirHint || needsFollow) && shouldMarkSubtreeIncomplete(reason, rt.hasKnownAssetUnderPrefix(relID.Bytes)) {
			rt.recordIncompletePrefix(relID, reason, resolveErr)
		}
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			IsDir:   isDirHint,
			Reason:  reason,
			Err:     resolveErr,
		})
	}

	return rt.dispatchResolved(ctx, relID, absBytes, ancestry, nameBytes, info, dirSidecars, tasksCh, resultsCh)
}

func (rt *walkRuntime) resolveEntryInfo(absBytes []byte, de os.DirEntry, follow bool) (os.FileInfo, error) {
	if follow || rt.opts.Stat != nil {
		return rt.stat(absBytes)
	}
	return de.Info()
}

func (rt *walkRuntime) dispatchResolved(
	ctx context.Context,
	relID domain.PathIdentity,
	absBytes []byte,
	ancestry []os.FileInfo,
	nameBytes []byte,
	info os.FileInfo,
	dirSidecars *dirSidecarIndex,
	tasksCh chan<- inspectTask,
	resultsCh chan<- WalkEntry,
) error {
	if info.IsDir() {
		if hasSameFile(ancestry, info) {
			if rt.hasKnownAssetUnderPrefix(relID.Bytes) {
				rt.recordIncompletePrefix(relID, SkipReasonSymlinkCycle, nil)
			}
			return emitSkipped(ctx, resultsCh, SkippedEntry{
				RelPath: relID,
				IsDir:   true,
				Reason:  SkipReasonSymlinkCycle,
			})
		}
		if directoryDepth(relID.Bytes) > maxDirectoryDepth {
			rt.recordIncompletePrefix(relID, SkipReasonDepthLimit, ErrDirectoryDepthLimit)
			return emitSkipped(ctx, resultsCh, SkippedEntry{
				RelPath: relID, IsDir: true, Reason: SkipReasonDepthLimit, Err: ErrDirectoryDepthLimit,
			})
		}
		nextAncestry := append(slices.Clone(ancestry), info)
		return rt.walkDir(ctx, relID.Bytes, absBytes, nextAncestry, false, tasksCh, resultsCh)
	}
	if !info.Mode().IsRegular() {
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			Reason:  SkipReasonNonRegular,
		})
	}
	if isTemporaryFileName(nameBytes) {
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			Reason:  SkipReasonTemporary,
		})
	}
	if !hasEligibleArchiveSuffix(nameBytes, rt.eligibleSuffixes) {
		return emitSkipped(ctx, resultsCh, SkippedEntry{
			RelPath: relID,
			Reason:  SkipReasonNonCBZ,
		})
	}
	return rt.handleCBZFile(ctx, relID, absBytes, info, dirSidecars, tasksCh, resultsCh)
}

func (rt *walkRuntime) handleCBZFile(
	ctx context.Context,
	relID domain.PathIdentity,
	absBytes []byte,
	info os.FileInfo,
	dirSidecars *dirSidecarIndex,
	tasksCh chan<- inspectTask,
	resultsCh chan<- WalkEntry,
) error {
	size := info.Size()
	mtime := normalizeMtime(info.ModTime())

	var sidecarBundle *AssetSidecarBundle
	if dirSidecars != nil {
		knownState := rt.opts.KnownSidecars[string(relID.Bytes)]
		if dirSidecars.hasAnyCandidates() || knownState.HasState {
			b := dirSidecars.collectForAsset(relID, knownState)
			sidecarBundle = &b
		}
	}

	if known, ok := rt.opts.Known[string(relID.Bytes)]; ok && isUnchanged(size, mtime, known) {
		knownState := rt.opts.KnownSidecars[string(relID.Bytes)]
		if sidecarBundle == nil || sidecarBundle.matchesKnown(knownState) {
			return emitEntry(ctx, resultsCh, WalkEntry{
				Kind: EntryUnchanged,
				Unchanged: &UnchangedFile{
					RelPath: relID,
					Size:    size,
					Mtime:   mtime,
				},
			})
		}
		if sidecarBundle.needsEmbeddedInspection(knownState) {
			task := inspectTask{
				relPath:        relID,
				absPath:        absBytes,
				size:           size,
				mtime:          mtime,
				sidecars:       sidecarBundle,
				sidecarRefresh: true,
			}
			select {
			case tasksCh <- task:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return emitEntry(ctx, resultsCh, WalkEntry{
			Kind: EntrySidecarRefresh,
			SidecarRefresh: &SidecarRefreshFile{
				RelPath:  relID,
				Size:     size,
				Mtime:    mtime,
				Sidecars: *sidecarBundle,
			},
		})
	}

	task := inspectTask{
		relPath:  relID,
		absPath:  absBytes,
		size:     size,
		mtime:    mtime,
		sidecars: sidecarBundle,
	}
	// Always carry the destination directory's completeness snapshot on inspected
	// files (even when empty) so cross-directory moves and renames know when old
	// directory sidecars are confirmed non-applicable.
	if task.sidecars == nil && dirSidecars != nil {
		b := dirSidecars.collectForAsset(relID, rt.opts.KnownSidecars[string(relID.Bytes)])
		task.sidecars = &b
	}
	select {
	case tasksCh <- task:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (rt *walkRuntime) runWorker(
	walkCtx context.Context,
	cancel context.CancelCauseFunc,
	tasksCh <-chan inspectTask,
	resultsCh chan<- WalkEntry,
) {
	for {
		select {
		case <-walkCtx.Done():
			return
		case task, ok := <-tasksCh:
			if !ok {
				return
			}
			if !rt.processWorkerTask(walkCtx, cancel, task, resultsCh) {
				return
			}
		}
	}
}

func (rt *walkRuntime) processWorkerTask(
	walkCtx context.Context,
	cancel context.CancelCauseFunc,
	task inspectTask,
	resultsCh chan<- WalkEntry,
) bool {
	if walkCtx.Err() != nil {
		return false
	}
	if rt.opts.CheckCancel != nil {
		if err := rt.opts.CheckCancel(walkCtx); err != nil {
			cancel(err)
			return false
		}
	}
	entry, cancelled := rt.inspectOne(walkCtx, task)
	if cancelled {
		if walkCtx.Err() == nil && callerDeadlineExpired(walkCtx) {
			cancel(context.DeadlineExceeded)
		}
		return false
	}
	if entry.Skipped != nil && (errors.Is(entry.Skipped.Err, container.ErrDecoderBusy) || isRetryablePDFError(walkCtx, entry.Skipped.Err)) {
		cancel(fmt.Errorf("scanner: admission for %q: %w", task.relPath.Display, entry.Skipped.Err))
		return false
	}
	if task.sidecars != nil && entry.Kind == EntryInspected && entry.Inspected != nil {
		b := *task.sidecars
		entry.Inspected.Sidecars = &b
		if task.sidecarRefresh {
			entry = WalkEntry{
				Kind: EntrySidecarRefresh,
				SidecarRefresh: &SidecarRefreshFile{
					RelPath:   task.relPath,
					Size:      entry.Inspected.Size,
					Mtime:     entry.Inspected.Mtime,
					Sidecars:  b,
					Inspected: entry.Inspected,
				},
			}
		}
	}
	return emitEntry(walkCtx, resultsCh, entry) == nil
}

func (rt *walkRuntime) inspectOne(ctx context.Context, task inspectTask) (entry WalkEntry, cancelled bool) {
	defer func() {
		if rec := recover(); rec != nil {
			entry = skippedEntry(
				task.relPath,
				SkipReasonCorruptArchive,
				fmt.Errorf("scanner: panic inspecting %s: %v", task.relPath.Display, rec),
			)
			cancelled = false
		}
	}()

	return rt.inspectFile(ctx, task)
}

func (rt *walkRuntime) inspectFile(ctx context.Context, task inspectTask) (WalkEntry, bool) {
	f, err := rt.open(ctx, task.absPath)
	if err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return WalkEntry{}, true
		}
		return skippedEntry(task.relPath, SkipReasonUnreadable, err), false
	}
	defer func() {
		_ = f.Close()
	}()

	size, mtime := task.size, task.mtime
	if statable, ok := f.(statReadAtCloser); ok {
		openedInfo, statErr := statable.Stat()
		if statErr != nil {
			return skippedEntry(task.relPath, SkipReasonUnreadable, statErr), false
		}
		if !openedInfo.Mode().IsRegular() {
			if openedInfo.IsDir() {
				rt.recordIncompletePrefix(task.relPath, SkipReasonNonRegular, nil)
			}
			return WalkEntry{
				Kind: EntrySkipped,
				Skipped: &SkippedEntry{
					RelPath: task.relPath,
					IsDir:   openedInfo.IsDir(),
					Reason:  SkipReasonNonRegular,
				},
			}, false
		}
		size = openedInfo.Size()
		mtime = normalizeMtime(openedInfo.ModTime())
	}

	digest, err := PartialFingerprint(f, size)
	if err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return WalkEntry{}, true
		}
		return skippedEntry(task.relPath, SkipReasonUnreadable, err), false
	}

	return rt.inspectArchiveContent(ctx, task, f, size, mtime, digest)
}

func (rt *walkRuntime) inspectArchiveContent(
	ctx context.Context,
	task inspectTask,
	f ReadAtCloser,
	size int64,
	mtime time.Time,
	digest string,
) (WalkEntry, bool) {
	matched, err := rt.formats.Sniff(f, size)
	if err != nil {
		if isContextAbortErr(ctx, err) {
			return WalkEntry{}, true
		}
		return skippedEntry(task.relPath, classifyOpenArchiveError(err), err), false
	}
	mediaFormat, ok := mediaFormatForContainer(matched.Name)
	if !ok {
		return skippedEntry(task.relPath, SkipReasonCorruptArchive, fmt.Errorf("%w: %q", container.ErrUnknownFormat, matched.Name)), false
	}

	if mediaFormat == domain.MediaFormatPDF {
		return rt.inspectPDFArchive(ctx, task, f, size, mtime, digest)
	}

	if rt.limiter != nil && (mediaFormat == domain.MediaFormatCBR || mediaFormat == domain.MediaFormatCB7) {
		return rt.inspectAdmittedArchive(ctx, task, f, size, mtime, digest, matched, mediaFormat)
	}

	cr, err := matched.Open(f, size)
	if err != nil {
		if isContextAbortErr(ctx, err) {
			return WalkEntry{}, true
		}
		if errors.Is(err, container.ErrExtractionRequired) {
			return rt.inspectSolidEntry(ctx, task, f, size, mtime, digest, matched, mediaFormat)
		}
		return skippedEntry(task.relPath, classifyOpenArchiveError(err), err), false
	}
	defer func() {
		_ = cr.Close()
	}()

	return inspectDirectArchive(task, size, mtime, digest, mediaFormat, cr), false
}

func (rt *walkRuntime) inspectPDFArchive(
	ctx context.Context,
	task inspectTask,
	f ReadAtCloser,
	size int64,
	mtime time.Time,
	digest string,
) (WalkEntry, bool) {
	if rt.pdfService == nil {
		return skippedEntry(task.relPath, SkipReasonUnreadable, pdf.ErrNotRunning), false
	}
	pageCount, err := rt.pdfService.CountPagesBorrowed(ctx, f, size)
	if callerDeadlineExpired(ctx) {
		return WalkEntry{}, true
	}
	if err != nil {
		if isContextAbortErr(ctx, err) {
			return WalkEntry{}, true
		}
		if isDocumentTimeoutPDFError(ctx, err) {
			rt.recordIncompletePrefix(task.relPath, SkipReasonDocumentTimeout, err)
			return skippedEntry(task.relPath, SkipReasonDocumentTimeout, err), false
		}
		if isRetryablePDFError(ctx, err) {
			return skippedEntry(task.relPath, SkipReasonUnreadable, err), false
		}
		return skippedEntry(task.relPath, classifyOpenArchiveError(err), err), false
	}
	return WalkEntry{
		Kind: EntryInspected,
		Inspected: &InspectedFile{
			RelPath:        task.relPath,
			Size:           size,
			Mtime:          mtime,
			Format:         domain.MediaFormatPDF,
			DigestKind:     domain.DigestKindXXH364Partial,
			Digest:         digest,
			PageCount:      pageCount,
			CoverPageIndex: 0,
		},
	}, false
}

func (rt *walkRuntime) inspectAdmittedArchive(
	ctx context.Context,
	task inspectTask,
	f ReadAtCloser,
	size int64,
	mtime time.Time,
	digest string,
	matched container.Format,
	mediaFormat domain.MediaFormat,
) (WalkEntry, bool) {
	dm, err := rt.limiter.InspectDirect(ctx, matched, f, size)
	if err != nil {
		if isContextAbortErr(ctx, err) {
			return WalkEntry{}, true
		}
		if errors.Is(err, container.ErrExtractionRequired) {
			return rt.inspectSolidEntry(ctx, task, f, size, mtime, digest, matched, mediaFormat)
		}
		return skippedEntry(task.relPath, classifyOpenArchiveError(err), err), false
	}

	var (
		metaPtr *comicinfo.Metadata
		ciDiags []comicinfo.Diagnostic
		ciErr   error
	)
	if dm.HasComicInfo {
		meta, diags, cancelled, readErr, parseErr := rt.readAdmittedComicInfo(ctx, matched, f, size, dm.ComicInfo.Index)
		if cancelled {
			return WalkEntry{}, true
		}
		if readErr != nil {
			return skippedEntry(task.relPath, classifyOpenArchiveError(readErr), readErr), false
		}
		if parseErr != nil {
			ciErr = parseErr
		} else {
			metaPtr = &meta
			ciDiags = diags
		}
	}

	coverIdx, suppressed := selectPagesAndCover(dm.Pages, metaPtr)
	if metaPtr != nil {
		metaPtr.Pages = nil
	}
	return WalkEntry{
		Kind: EntryInspected,
		Inspected: &InspectedFile{
			RelPath:              task.relPath,
			Size:                 size,
			Mtime:                mtime,
			Format:               mediaFormat,
			DigestKind:           domain.DigestKindXXH364Partial,
			Digest:               digest,
			PageCount:            len(dm.Pages),
			CoverPageIndex:       coverIdx,
			SuppressedPages:      suppressed,
			ImageCodecs:          slices.Clone(dm.Diagnostics.ImageCodecs),
			ArchiveInvalidUTF8:   dm.Diagnostics.InvalidUTF8Path,
			ComicInfo:            metaPtr,
			ComicInfoDiagnostics: ciDiags,
			ComicInfoErr:         ciErr,
		},
	}, false
}

func (rt *walkRuntime) readAdmittedComicInfo(
	ctx context.Context,
	matched container.Format,
	f ReadAtCloser,
	size int64,
	index int,
) (comicinfo.Metadata, []comicinfo.Diagnostic, bool, error, error) {
	rc, err := rt.limiter.OpenMember(ctx, matched, f, size, index)
	if err != nil {
		if isContextAbortErr(ctx, err) {
			return comicinfo.Metadata{}, nil, true, nil, nil
		}
		return comicinfo.Metadata{}, nil, false, err, nil
	}
	defer func() { _ = rc.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(rc, maxComicInfoBytes+1))
	if readErr != nil {
		if isContextAbortErr(ctx, readErr) {
			return comicinfo.Metadata{}, nil, true, nil, nil
		}
		return comicinfo.Metadata{}, nil, false, readErr, nil
	}
	if len(raw) > maxComicInfoBytes {
		return comicinfo.Metadata{}, nil, false, nil, fmt.Errorf("comicinfo: XML exceeds %d bytes", maxComicInfoBytes)
	}
	meta, diags, parseErr := comicinfo.Parse(bytes.NewReader(raw), comicinfo.Lenient)
	return meta, diags, false, nil, parseErr
}

func (rt *walkRuntime) inspectSolidEntry(
	ctx context.Context,
	task inspectTask,
	f ReadAtCloser,
	size int64,
	mtime time.Time,
	digest string,
	matched container.Format,
	mediaFormat domain.MediaFormat,
) (WalkEntry, bool) {
	solid, cancelled, solidErr := inspectSolidArchiveWithLimiter(ctx, f, size, matched, mediaFormat, maxSolidScanMetadataBytes, rt.limiter)
	if cancelled {
		return WalkEntry{}, true
	}
	if solidErr != nil {
		return skippedEntry(task.relPath, classifyOpenArchiveError(solidErr), solidErr), false
	}
	solid.RelPath = task.relPath
	solid.Size = size
	solid.Mtime = mtime
	solid.DigestKind = domain.DigestKindXXH364Partial
	solid.Digest = digest
	return WalkEntry{
		Kind:      EntryInspected,
		Inspected: solid,
	}, false
}

func inspectDirectArchive(
	task inspectTask,
	size int64,
	mtime time.Time,
	digest string,
	mediaFormat domain.MediaFormat,
	cr container.ContainerReader,
) WalkEntry {
	if mediaFormat == domain.MediaFormatEPUB {
		return inspectEPUBArchive(task, size, mtime, digest, cr)
	}
	pages := cr.Pages()
	diag := cr.Diagnostics()

	var metaPtr *comicinfo.Metadata
	var ciDiags []comicinfo.Diagnostic
	var ciErr error

	if ciEntry, hasCI := cr.ComicInfo(); hasCI {
		meta, diags, readErr, parseErr := readComicInfoEntry(cr, ciEntry.Index)
		if readErr != nil {
			return skippedEntry(task.relPath, classifyOpenArchiveError(readErr), readErr)
		}
		if parseErr != nil {
			ciErr = parseErr
		} else {
			metaPtr = &meta
			ciDiags = diags
		}
	}

	coverIdx, suppressed := selectPagesAndCover(pages, metaPtr)
	if metaPtr != nil {
		metaPtr.Pages = nil
	}

	return WalkEntry{
		Kind: EntryInspected,
		Inspected: &InspectedFile{
			RelPath:              task.relPath,
			Size:                 size,
			Mtime:                mtime,
			Format:               mediaFormat,
			DigestKind:           domain.DigestKindXXH364Partial,
			Digest:               digest,
			PageCount:            len(pages),
			CoverPageIndex:       coverIdx,
			SuppressedPages:      suppressed,
			ImageCodecs:          slices.Clone(diag.ImageCodecs),
			ArchiveInvalidUTF8:   diag.InvalidUTF8Path,
			ComicInfo:            metaPtr,
			ComicInfoDiagnostics: ciDiags,
			ComicInfoErr:         ciErr,
		},
	}
}

func inspectEPUBArchive(
	task inspectTask,
	size int64,
	mtime time.Time,
	digest string,
	cr container.ContainerReader,
) WalkEntry {
	er, ok := cr.(*epub.Reader)
	if !ok {
		return skippedEntry(task.relPath, SkipReasonCorruptArchive, fmt.Errorf("%w: unexpected reader for epub", container.ErrCorrupt))
	}
	pkg := er.Package()
	meta := sidecar.FromOPF(opf.Package{
		Version:          pkg.Version,
		UniqueIdentifier: pkg.UniqueIdentifier,
		Dir:              pkg.Dir,
		Lang:             pkg.Lang,
		Metadata:         pkg.Metadata,
	})
	diag := er.Diagnostics()
	return WalkEntry{
		Kind: EntryInspected,
		Inspected: &InspectedFile{
			RelPath:            task.relPath,
			Size:               size,
			Mtime:              mtime,
			Format:             domain.MediaFormatEPUB,
			DigestKind:         domain.DigestKindXXH364Partial,
			Digest:             digest,
			PageCount:          0,
			ArchiveInvalidUTF8: diag.InvalidUTF8Path,
			OPFMetadata:        &meta,
		},
	}
}

func readComicInfoEntry(cr container.ContainerReader, index int) (comicinfo.Metadata, []comicinfo.Diagnostic, error, error) {
	rc, err := cr.Open(index)
	if err != nil {
		return comicinfo.Metadata{}, nil, err, nil
	}
	defer func() {
		_ = rc.Close()
	}()

	limited := io.LimitReader(rc, maxComicInfoBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return comicinfo.Metadata{}, nil, err, nil
	}
	if len(raw) > maxComicInfoBytes {
		return comicinfo.Metadata{}, nil, nil, fmt.Errorf("comicinfo: XML exceeds %d bytes", maxComicInfoBytes)
	}
	meta, diags, parseErr := comicinfo.Parse(bytes.NewReader(raw), comicinfo.Lenient)
	return meta, diags, nil, parseErr
}

func selectPagesAndCover(pages []container.Entry, meta *comicinfo.Metadata) (int, []int) {
	if len(pages) == 0 {
		return 0, nil
	}

	suppressedSet, suppressed := collectSuppressedPages(len(pages), meta)
	if frontIdx := findFrontCoverIndex(len(pages), suppressedSet, meta); frontIdx >= 0 {
		return frontIdx, suppressed
	}
	if meta != nil && meta.CoverImage != "" {
		if idx := matchCoverImagePage(pages, suppressedSet, meta.CoverImage); idx >= 0 {
			return idx, suppressed
		}
	}
	return firstDisplayablePage(len(pages), suppressedSet), suppressed
}

func collectSuppressedPages(pageCount int, meta *comicinfo.Metadata) (map[int]bool, []int) {
	if meta == nil {
		return nil, nil
	}
	suppressedSet := make(map[int]bool)
	for _, p := range meta.Pages {
		idx := int(p.Image)
		if idx >= 0 && idx < pageCount && isSuppressedPage(p.Type) {
			suppressedSet[idx] = true
		}
	}
	if len(suppressedSet) == 0 {
		return nil, nil
	}
	suppressed := make([]int, 0, len(suppressedSet))
	for idx := range suppressedSet {
		suppressed = append(suppressed, idx)
	}
	slices.Sort(suppressed)
	return suppressedSet, suppressed
}

func findFrontCoverIndex(pageCount int, suppressedSet map[int]bool, meta *comicinfo.Metadata) int {
	if meta == nil {
		return -1
	}
	best := -1
	for _, p := range meta.Pages {
		idx := int(p.Image)
		if idx < 0 || idx >= pageCount || suppressedSet[idx] {
			continue
		}
		if slices.Contains(p.Type, "FrontCover") && (best < 0 || idx < best) {
			best = idx
		}
	}
	return best
}

func firstDisplayablePage(pageCount int, suppressedSet map[int]bool) int {
	for i := range pageCount {
		if !suppressedSet[i] {
			return i
		}
	}
	return 0
}

func isSuppressedPage(types []string) bool {
	return slices.Contains(types, "Deleted") || slices.Contains(types, "Advertisement")
}

func matchCoverImagePage(pages []container.Entry, suppressedSet map[int]bool, target string) int {
	normTarget := strings.TrimPrefix(strings.ReplaceAll(strings.TrimSpace(target), "\\", "/"), "./")
	if normTarget == "" {
		return -1
	}
	for i, p := range pages {
		if suppressedSet[i] {
			continue
		}
		normEntry := strings.TrimPrefix(strings.ReplaceAll(p.Name, "\\", "/"), "./")
		if strings.EqualFold(normEntry, normTarget) {
			return i
		}
		if slash := strings.LastIndexByte(normEntry, '/'); slash >= 0 {
			if strings.EqualFold(normEntry[slash+1:], normTarget) {
				return i
			}
		}
	}
	return -1
}

func isUnchanged(size int64, mtime time.Time, known KnownFile) bool {
	if known.Mtime == nil {
		return false
	}
	if size != known.Size {
		return false
	}
	return mtime.Equal(normalizeMtime(*known.Mtime))
}

func normalizeMtime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

func hasSameFile(ancestry []os.FileInfo, target os.FileInfo) bool {
	for _, a := range ancestry {
		if os.SameFile(a, target) {
			return true
		}
	}
	return false
}

func joinRelativeBytes(relDir, name []byte) []byte {
	if len(relDir) == 0 {
		return slices.Clone(name)
	}
	out := make([]byte, 0, len(relDir)+1+len(name))
	out = append(out, relDir...)
	out = append(out, '/')
	out = append(out, name...)
	return out
}

func isHiddenName(name []byte) bool {
	if len(name) == 0 {
		return false
	}
	return name[0] == '.' || bytes.Equal(name, []byte("__MACOSX"))
}

func isReservedTempName(name []byte) bool {
	return bytes.HasPrefix(name, []byte(".tobiten-tmp-"))
}

func isHiddenOrReservedName(name []byte) bool {
	return isHiddenName(name) || isReservedTempName(name)
}

var tempSuffixes = [][]byte{
	[]byte(".tmp"),
	[]byte(".part"),
	[]byte(".crdownload"),
	[]byte(".partial"),
	[]byte(".download"),
	[]byte(".swp"),
	[]byte(".swx"),
}

func isTemporaryFileName(name []byte) bool {
	if len(name) == 0 {
		return false
	}
	if bytes.HasPrefix(name, []byte("~$")) {
		return true
	}
	if name[len(name)-1] == '~' {
		return true
	}
	for _, suffix := range tempSuffixes {
		if len(name) >= len(suffix) && bytes.EqualFold(name[len(name)-len(suffix):], suffix) {
			return true
		}
	}
	return false
}

func classifyStatError(err error) SkipReason {
	if errors.Is(err, syscall.ELOOP) {
		return SkipReasonSymlinkCycle
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) {
		return SkipReasonBrokenSymlink
	}
	return SkipReasonUnreadable
}

func classifyOpenArchiveError(err error) SkipReason {
	if errors.Is(err, container.ErrUnknownFormat) ||
		errors.Is(err, container.ErrCorrupt) ||
		errors.Is(err, container.ErrUnsupported) ||
		errors.Is(err, container.ErrEncrypted) ||
		errors.Is(err, container.ErrExtractionLimit) ||
		errors.Is(err, pdf.ErrInvalidPageIndex) ||
		errors.Is(err, pdf.ErrInvalidRequest) {
		return SkipReasonCorruptArchive
	}
	return SkipReasonUnreadable
}

func appendSkippedSample(
	sample []SkippedEntry,
	byReason map[SkipReason]int,
	total *int,
	item SkippedEntry,
	retain bool,
) ([]SkippedEntry, map[SkipReason]int) {
	*total++
	if byReason == nil {
		byReason = make(map[SkipReason]int)
	}
	byReason[item.Reason]++
	if retain && len(sample) < MaxRetainedSkippedEntries {
		sample = append(sample, item)
	}
	return sample, byReason
}

func skippedEntry(rel domain.PathIdentity, reason SkipReason, err error) WalkEntry {
	return WalkEntry{
		Kind: EntrySkipped,
		Skipped: &SkippedEntry{
			RelPath: rel,
			Reason:  reason,
			Err:     err,
		},
	}
}

func emitSkipped(ctx context.Context, ch chan<- WalkEntry, item SkippedEntry) error {
	return emitEntry(ctx, ch, WalkEntry{
		Kind:    EntrySkipped,
		Skipped: &item,
	})
}

func emitEntry(ctx context.Context, ch chan<- WalkEntry, entry WalkEntry) error {
	select {
	case ch <- entry:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
