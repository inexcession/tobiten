package scanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/logging"
	"github.com/inexcession/tobiten/internal/storage"
)

const (
	// MissingGraceDaysSettingKey is the PostgreSQL system_settings key configuring
	// how many days a missing asset remains in soft-delete grace before retirement
	// sets retired_at (ADR-0019 §6).
	MissingGraceDaysSettingKey = "scanner.missing_grace_days"

	// DefaultMissingGraceDays is the default missing-file grace period in days (ADR-0019 §6).
	DefaultMissingGraceDays = 7

	// DefaultMissingGracePeriod is the default missing-file grace duration (7 days).
	DefaultMissingGracePeriod = DefaultMissingGraceDays * 24 * time.Hour
)

var (
	// ErrInvalidMissingGracePeriod is returned when the configured missing grace period is
	// negative or cannot be parsed as a non-negative integer number of days.
	ErrInvalidMissingGracePeriod = errors.New("scanner: invalid missing grace period")

	// ErrLibraryNotFound is returned when the requested library does not exist.
	// It wraps storage.ErrNotFound while distinguishing library absence from stale
	// volume or asset lookups during reconciliation.
	ErrLibraryNotFound = errors.New("scanner: library not found")

	// ErrIncompleteWalk is returned by the SCAN job handler when an ONLINE library's
	// scan aborts without applying removals (for example, when a root with pending
	// removals had zero confirmed known assets) so the job retries with backoff.
	ErrIncompleteWalk = errors.New("scanner: incomplete walk of online library")
)

func wrapLibraryNotFound(err error) error {
	if errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("%w: %w", ErrLibraryNotFound, err)
	}
	return err
}

// Options configures a Scanner instance.
type Options struct {
	Outbox *events.Outbox
	Now    func() time.Time
	Logger *slog.Logger
	// Open optionally overrides default read-only file opening for archive
	// inspection when ScanOptions.Open is nil.
	Open func(ctx context.Context, rawPath []byte) (ReadAtCloser, error)
	// ReadDir optionally overrides directory reads during pre-check and root
	// walks when ScanOptions.ReadDir is nil.
	ReadDir func(rawDir []byte) ([]os.DirEntry, error)
	// DecoderLimiter optionally bounds concurrent CBR and CB7 decoder use
	// when ScanOptions.DecoderLimiter is nil.
	DecoderLimiter *container.DecoderLimiter
	// PDFService optionally supplies the shared context-aware PDF inspection
	// service when ScanOptions.PDFService is nil.
	PDFService *pdf.Service
}

// ScanOptions configures a single library scan pass.
type ScanOptions struct {
	// Workers caps concurrent file inspections per root walk (ADR-0003 §3, M1B-D2).
	// Zero selects DefaultInspectionWorkers; negative values return ErrInvalidWorkerCount.
	Workers int

	// Formats selects the ContainerReader registry used to inspect archives.
	// When nil, WalkRoot uses a default CBZ registry.
	Formats *container.FormatRegistry

	// DecoderLimiter optionally bounds concurrent CBR and CB7 decoder use.
	// When nil, Scanner's configured DecoderLimiter is used.
	DecoderLimiter *container.DecoderLimiter

	// PDFService optionally supplies the shared context-aware PDF inspection service.
	// When nil, Scanner's configured PDFService is used.
	PDFService *pdf.Service

	// OpenDir optionally overrides opening a directory for incremental pre-check reads.
	OpenDir func(rawDir []byte) (DirStream, error)

	// ReadDir optionally overrides os.ReadDir during root traversal and pre-checks.
	ReadDir func(rawDir []byte) ([]os.DirEntry, error)

	// Stat optionally overrides os.Stat during root traversal.
	Stat func(rawPath []byte) (os.FileInfo, error)

	// Open optionally overrides read-only file opening for archive inspection.
	Open func(ctx context.Context, rawPath []byte) (ReadAtCloser, error)

	// OnProgress, when non-nil, is called sequentially as scanned files are observed
	// across the library's roots with the cumulative scanned file count and the
	// root-relative display path of the current file.
	OnProgress func(scannedCount int64, currentPath string)

	// CheckCancel, when non-nil, is called at scan and file boundaries during
	// walking and reconciliation. Returning a non-nil error aborts the scan
	// immediately before further files or reconciliation writes run.
	CheckCancel func(context.Context) error
}

type cancelProbeError struct {
	err error
}

func (e cancelProbeError) Error() string { return e.err.Error() }
func (e cancelProbeError) Unwrap() error { return e.err }

func checkScanCancel(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if err := fn(ctx); err != nil {
		return cancelProbeError{err: err}
	}
	return nil
}

func isScanAbortErr(ctx context.Context, err error) bool {
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	var probe cancelProbeError
	return errors.As(err, &probe)
}

// ChangedFile pairs an existing media asset with fresh disk inspection data when
// a known raw path changed size or modification time (or was previously missing),
// supplying M1-T10.6 and M1-T22.2 reconciliation.
type ChangedFile struct {
	Existing  domain.MediaAsset
	Inspected InspectedFile
}

// RootIncompletePrefix pairs an incomplete subtree prefix with its owning library root.
type RootIncompletePrefix struct {
	LibraryRootID string
	RootPath      domain.PathIdentity
	RelPath       domain.PathIdentity
	Reason        SkipReason
	Err           error
}

// RootScanResult summarizes the walk and indexing pass for one library root.
type RootScanResult struct {
	LibraryRootID      string
	RootPath           domain.PathIdentity
	Complete           bool
	Err                error
	UnchangedCount     int
	Changed            []ChangedFile
	Skipped            []SkippedEntry
	SkippedByReason    map[SkipReason]int
	SkippedCount       int
	IncompletePrefixes []IncompletePrefix
}

// ScanResult summarizes a multi-root library scan pass.
type ScanResult struct {
	LibraryID          string
	PreCheck           PreCheckResult
	Offline            bool
	ApplyRemovals      bool
	Complete           bool
	Roots              []RootScanResult
	IncompletePrefixes []RootIncompletePrefix
	GuardedRoots       []RootGuardDiagnostic
	ConfirmedRoots     []RootRemovalConfirmationResult
	IndexedCount       int
	MovedCount         int
	ModifiedCount      int
	RestoredCount      int
	MissingCount       int
	RetiredCount       int
	UnchangedCount     int
	ChangedCount       int
	SkippedByReason    map[SkipReason]int
	SkippedCount       int
}

// Scanner walks every root of a library, skips unchanged known files without
// opening them, collects inspection data for changed existing paths, and indexes
// newly discovered CBZ files sequentially in one transaction per file.
type Scanner struct {
	tx         storage.Transactor
	indexer    *Indexer
	outbox     *events.Outbox
	now        func() time.Time
	logger     *slog.Logger
	open       func(ctx context.Context, rawPath []byte) (ReadAtCloser, error)
	readDir    func(rawDir []byte) ([]os.DirEntry, error)
	limiter    *container.DecoderLimiter
	pdfService *pdf.Service
}

// NewScanner constructs a Scanner backed by tx.
func NewScanner(tx storage.Transactor, opts Options) (*Scanner, error) {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	outbox := opts.Outbox
	if outbox == nil {
		outbox = events.NewOutbox(events.WithClock(nowFn))
	}
	idx, err := NewIndexer(tx, IndexerOptions{
		Outbox: outbox,
		Now:    nowFn,
	})
	if err != nil {
		return nil, err
	}
	return &Scanner{
		tx:         tx,
		indexer:    idx,
		outbox:     outbox,
		now:        nowFn,
		logger:     opts.Logger,
		open:       opts.Open,
		readDir:    opts.ReadDir,
		limiter:    opts.DecoderLimiter,
		pdfService: opts.PDFService,
	}, nil
}

func (s *Scanner) validateScanRequest(ctx context.Context, libraryID string, opts ScanOptions) (context.Context, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.tx == nil || s.indexer == nil || s.outbox == nil || s.now == nil {
		return ctx, errors.New("scanner: scanner is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return ctx, err
	}
	if strings.TrimSpace(libraryID) == "" {
		return ctx, domain.ErrEmptyLibraryID
	}
	if opts.Workers < 0 {
		return ctx, ErrInvalidWorkerCount
	}
	return ctx, checkScanCancel(ctx, opts.CheckCancel)
}

func (s *Scanner) walkOnlineRoots(
	ctx context.Context,
	preCheck PreCheckResult,
	assetsByRoot map[string][]domain.MediaAsset,
	knownSidecarsByRoot map[string]map[string]KnownSidecarState,
	obs *libraryWalkObservations,
	opts ScanOptions,
	res *ScanResult,
) ([]error, error) {
	var scannedCount int64
	res.Complete = true
	res.Roots = make([]RootScanResult, 0, len(preCheck.Roots))
	var rootErrs []error

	for _, checkedRoot := range preCheck.Roots {
		if err := ctx.Err(); err != nil {
			res.Complete = false
			res.ApplyRemovals = false
			return nil, err
		}
		if err := checkScanCancel(ctx, opts.CheckCancel); err != nil {
			res.Complete = false
			res.ApplyRemovals = false
			return nil, err
		}
		root := domain.LibraryRoot{
			ID:        checkedRoot.LibraryRootID,
			LibraryID: preCheck.LibraryID,
			Path:      checkedRoot.RootPath,
			State:     checkedRoot.State,
		}
		rootRes := s.scanOneRoot(ctx, root, assetsByRoot[root.ID], knownSidecarsByRoot[root.ID], obs, &scannedCount, opts)
		res.recordRoot(rootRes)
		if rootRes.Err == nil {
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			res.Complete = false
			res.ApplyRemovals = false
			return nil, ctxErr
		}
		if isScanAbortErr(ctx, rootRes.Err) {
			res.Complete = false
			res.ApplyRemovals = false
			return nil, rootRes.Err
		}
		rootErrs = append(rootErrs, rootRes.Err)
	}
	return rootErrs, nil
}

// ScanLibrary pre-checks every root of libraryID and stops if any failed
// (M1B-D10). When all roots are online, it walks every root, skips files
// matching recorded size and mtime without opening them, records inspection
// data for changed existing paths, and indexes new CBZ files through Indexer
// from a single sequential writer.
func (s *Scanner) ScanLibrary(ctx context.Context, libraryID string, opts ScanOptions) (ScanResult, error) {
	ctx, err := s.validateScanRequest(ctx, libraryID, opts)
	if err != nil {
		return ScanResult{}, err
	}

	readDirFn := opts.ReadDir
	if readDirFn == nil {
		readDirFn = s.readDir
	}
	preCheckOpts := PreCheckOptions{
		Stat:    opts.Stat,
		OpenDir: opts.OpenDir,
		ReadDir: readDirFn,
	}
	preCheck, err := s.PreCheckLibrary(ctx, libraryID, preCheckOpts)
	if err != nil {
		return ScanResult{}, err
	}

	res := ScanResult{
		LibraryID: preCheck.LibraryID,
		PreCheck:  preCheck,
		Offline:   !preCheck.ShouldScan,
	}
	if err := checkScanCancel(ctx, opts.CheckCancel); err != nil {
		return res, err
	}
	if !preCheck.ShouldScan {
		res.Complete = false
		return res, nil
	}

	currentRoots, preWalkAssets, sidecarRecords, gracePeriod, err := s.loadLibraryScanSnapshot(ctx, libraryID)
	if err != nil {
		return ScanResult{}, err
	}
	if !rootSnapshotMatches(preCheck.Roots, currentRoots) || !allRootsOnline(currentRoots) {
		return ScanResult{}, ErrStalePreCheck
	}

	assetsByRoot := indexPreWalkAssetsByRoot(preWalkAssets, len(preCheck.Roots))
	knownSidecarsByRoot := buildKnownSidecarsByRoot(preWalkAssets, sidecarRecords, len(preCheck.Roots))
	obs := newLibraryWalkObservations()
	rootErrs, abortErr := s.walkOnlineRoots(ctx, preCheck, assetsByRoot, knownSidecarsByRoot, obs, opts, &res)
	if abortErr != nil {
		return res, abortErr
	}
	var unconfirmedAbort bool
	if len(rootErrs) == 0 && ctx.Err() == nil {
		var recErr error
		unconfirmedAbort, recErr = s.reconcileLibraryPass(ctx, preCheck.LibraryID, preCheck.Roots, preWalkAssets, obs, gracePeriod, preCheckOpts, opts.CheckCancel, &res)
		if recErr != nil {
			res.Complete = false
			res.ApplyRemovals = false
			return res, recErr
		}
	}
	if err := checkScanCancel(ctx, opts.CheckCancel); err != nil {
		res.Complete = false
		res.ApplyRemovals = false
		return res, err
	}
	res.ApplyRemovals = len(rootErrs) == 0 && !unconfirmedAbort && !hasAnyDocumentTimeout(res.Roots) && ctx.Err() == nil && preCheck.ApplyRemovals
	if len(rootErrs) > 0 {
		return res, errors.Join(rootErrs...)
	}
	s.logIncompletePrefixes(res)
	s.logGuardedRoots(res)
	return res, nil
}

func (s *Scanner) logGuardedRoots(res ScanResult) {
	if len(res.GuardedRoots) == 0 && len(res.ConfirmedRoots) == 0 {
		return
	}
	logger := s.logger
	if logger == nil {
		logger = slog.Default()
	}
	for _, guarded := range res.GuardedRoots {
		attrs := []any{
			slog.String("library_id", res.LibraryID),
			slog.String("library_root_id", guarded.LibraryRootID),
			slog.String("root_path", guarded.RootPath.Display),
			slog.Int("proposed_removals", guarded.ProposedRemovalCount),
			slog.String("marker_file", RootMarkerFilename),
			slog.String("marker_status", guarded.MarkerStatus),
			slog.String("confirmation_token", guarded.ConfirmationToken),
		}
		if guarded.Err != nil {
			attrs = append(attrs, logging.Err(guarded.Err))
		}
		logger.Warn("scanner withheld removals for root with zero confirmed known assets; supply confirmation_token in .tobiten-root to confirm catalogue soft-removals", attrs...)
	}
	for _, confirmed := range res.ConfirmedRoots {
		logger.Info("scanner applied explicitly confirmed catalogue soft-removals",
			slog.String("library_id", res.LibraryID),
			slog.String("library_root_id", confirmed.LibraryRootID),
			slog.String("root_path", confirmed.RootPath.Display),
			slog.Int("marked_missing", confirmed.MarkedMissingCount),
			slog.Int("retired", confirmed.RetiredCount),
		)
	}
}

func (s *Scanner) logIncompletePrefixes(res ScanResult) {
	if len(res.IncompletePrefixes) == 0 {
		return
	}
	logger := s.logger
	if logger == nil {
		logger = slog.Default()
	}
	for _, prefix := range res.IncompletePrefixes {
		attrs := []any{
			slog.String("library_id", res.LibraryID),
			slog.String("library_root_id", prefix.LibraryRootID),
			slog.String("root_path", prefix.RootPath.Display),
			slog.String("prefix", prefix.RelPath.Display),
			slog.String("reason", string(prefix.Reason)),
		}
		if prefix.Err != nil {
			attrs = append(attrs, logging.Err(prefix.Err))
		}
		if prefix.Reason == SkipReasonDocumentTimeout {
			logger.Warn("scanner skipped timed-out document; withholding library-wide removals and unconfirmed moves", attrs...)
			continue
		}
		logger.Warn("scanner skipped unreadable subtree; keeping known assets active", attrs...)
	}
}

func (r *ScanResult) recordRoot(rootRes RootScanResult) {
	r.Roots = append(r.Roots, rootRes)
	for _, prefix := range rootRes.IncompletePrefixes {
		r.IncompletePrefixes = append(r.IncompletePrefixes, RootIncompletePrefix{
			LibraryRootID: rootRes.LibraryRootID,
			RootPath:      rootRes.RootPath,
			RelPath:       prefix.RelPath,
			Reason:        prefix.Reason,
			Err:           prefix.Err,
		})
	}
	r.UnchangedCount += rootRes.UnchangedCount
	r.ChangedCount += len(rootRes.Changed)
	r.SkippedCount += rootRes.SkippedCount
	for reason, count := range rootRes.SkippedByReason {
		if r.SkippedByReason == nil {
			r.SkippedByReason = make(map[SkipReason]int, len(rootRes.SkippedByReason))
		}
		r.SkippedByReason[reason] += count
	}
	if !rootRes.Complete {
		r.Complete = false
	}
}

func (r *ScanResult) findRootIndex(rootID string) int {
	for i := range r.Roots {
		if r.Roots[i].LibraryRootID == rootID {
			return i
		}
	}
	return -1
}

func (r *ScanResult) recordReconcileSkipped(rootID string, skip SkippedEntry) {
	r.SkippedCount++
	if r.SkippedByReason == nil {
		r.SkippedByReason = make(map[SkipReason]int)
	}
	r.SkippedByReason[skip.Reason]++
	if i := r.findRootIndex(rootID); i >= 0 {
		r.Roots[i].Skipped, r.Roots[i].SkippedByReason = appendSkippedSample(
			r.Roots[i].Skipped,
			r.Roots[i].SkippedByReason,
			&r.Roots[i].SkippedCount,
			skip,
			true,
		)
	}
}

func rootSnapshotMatches(checked []RootCheckResult, current []domain.LibraryRoot) bool {
	if len(checked) != len(current) {
		return false
	}
	byID := make(map[string]domain.LibraryRoot, len(current))
	for _, root := range current {
		byID[root.ID] = root
	}
	for _, item := range checked {
		cur, ok := byID[item.LibraryRootID]
		if !ok || !bytes.Equal(item.RootPath.Bytes, cur.Path.Bytes) {
			return false
		}
		if cur.LastCheckedAt == nil || !cur.LastCheckedAt.UTC().Equal(item.CheckedAt.UTC()) {
			return false
		}
	}
	return true
}

func (s *Scanner) loadLibraryAndRoots(ctx context.Context, libraryID string) (*domain.Library, []domain.LibraryRoot, error) {
	var (
		lib   *domain.Library
		roots []domain.LibraryRoot
	)
	err := s.tx.WithTx(ctx, func(tx storage.Tx) error {
		repo := tx.Libraries()
		if repo == nil {
			return errors.New("scanner: library repository is required")
		}
		var err error
		lib, err = repo.GetLibraryByID(ctx, libraryID)
		if err != nil {
			return wrapLibraryNotFound(err)
		}
		roots, err = repo.ListLibraryRoots(ctx, lib.ID)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return lib, roots, nil
}

func (s *Scanner) loadLibraryScanSnapshot(ctx context.Context, libraryID string) ([]domain.LibraryRoot, []domain.MediaAsset, []storage.AssetSidecarStateRecord, time.Duration, error) {
	var (
		roots          []domain.LibraryRoot
		assets         []domain.MediaAsset
		sidecarRecords []storage.AssetSidecarStateRecord
		gracePeriod    time.Duration
	)
	err := s.tx.WithTx(ctx, func(tx storage.Tx) error {
		repo := tx.Libraries()
		if repo == nil {
			return errors.New("scanner: library repository is required")
		}
		cw := tx.CatalogueWrites()
		if cw == nil {
			return errors.New("scanner: catalogue write repository is required")
		}
		lib, err := repo.GetLibraryByID(ctx, libraryID)
		if err != nil {
			return wrapLibraryNotFound(err)
		}
		roots, err = repo.ListLibraryRoots(ctx, lib.ID)
		if err != nil {
			return err
		}
		assets, err = cw.ListAssetsByLibrary(ctx, lib.ID)
		if err != nil {
			return err
		}
		sidecarRecords, err = cw.ListAssetSidecarStatesByLibrary(ctx, lib.ID)
		if err != nil {
			return err
		}
		gracePeriod, err = s.resolveMissingGracePeriod(ctx, tx)
		return err
	})
	if err != nil {
		return nil, nil, nil, 0, err
	}
	return roots, assets, sidecarRecords, gracePeriod, nil
}

func buildKnownSidecarsByRoot(
	assets []domain.MediaAsset,
	records []storage.AssetSidecarStateRecord,
	rootCap int,
) map[string]map[string]KnownSidecarState {
	if len(records) == 0 {
		return nil
	}
	byAsset := make(map[string]storage.AssetSidecarStateRecord, len(records))
	for _, rec := range records {
		byAsset[rec.AssetID] = rec
	}
	out := make(map[string]map[string]KnownSidecarState, rootCap)
	for _, asset := range assets {
		rec, ok := byAsset[asset.ID]
		if !ok {
			continue
		}
		ks, err := knownSidecarStateFromRecord(rec)
		if err != nil {
			continue
		}
		if out[asset.LibraryRootID] == nil {
			out[asset.LibraryRootID] = make(map[string]KnownSidecarState)
		}
		out[asset.LibraryRootID][string(asset.RelPathBytes)] = ks
	}
	return out
}

func (s *Scanner) resolveMissingGracePeriod(ctx context.Context, tx storage.Tx) (time.Duration, error) {
	settings := tx.Settings()
	if settings == nil {
		return 0, errors.New("scanner: settings repository is required")
	}
	setting, err := settings.GetSetting(ctx, MissingGraceDaysSettingKey)
	if errors.Is(err, storage.ErrNotFound) {
		return DefaultMissingGracePeriod, nil
	}
	if err != nil {
		return 0, err
	}
	if setting == nil {
		return DefaultMissingGracePeriod, nil
	}
	raw := strings.TrimSpace(setting.ValueString())
	if raw == "" {
		return DefaultMissingGracePeriod, nil
	}
	days, err := strconv.Atoi(raw)
	if err != nil || days < 0 || days > math.MaxInt64/int(24*time.Hour) {
		return 0, fmt.Errorf("%w: %s=%q", ErrInvalidMissingGracePeriod, MissingGraceDaysSettingKey, raw)
	}
	return time.Duration(days) * 24 * time.Hour, nil
}

func indexPreWalkAssetsByRoot(assets []domain.MediaAsset, rootCap int) map[string][]domain.MediaAsset {
	byRoot := make(map[string][]domain.MediaAsset, rootCap)
	for _, asset := range assets {
		byRoot[asset.LibraryRootID] = append(byRoot[asset.LibraryRootID], asset)
	}
	return byRoot
}

func (s *Scanner) scanOneRoot(
	ctx context.Context,
	root domain.LibraryRoot,
	assets []domain.MediaAsset,
	knownSidecars map[string]KnownSidecarState,
	obs *libraryWalkObservations,
	scannedCount *int64,
	opts ScanOptions,
) RootScanResult {
	if scannedCount == nil {
		var local int64
		scannedCount = &local
	}
	knownByPath, knownForWalk, knownPaths := buildKnownMaps(assets)
	state := &rootScanState{
		ctx:          ctx,
		rootID:       root.ID,
		knownByPath:  knownByPath,
		obs:          obs,
		scannedCount: scannedCount,
		onProgress:   opts.OnProgress,
		result: RootScanResult{
			LibraryRootID: root.ID,
			RootPath:      root.Path,
		},
	}

	openFn := opts.Open
	if openFn == nil {
		openFn = s.open
	}
	readDirFn := opts.ReadDir
	if readDirFn == nil {
		readDirFn = s.readDir
	}
	var walkCheckCancel func(context.Context) error
	if opts.CheckCancel != nil {
		walkCheckCancel = func(checkCtx context.Context) error {
			return checkScanCancel(checkCtx, opts.CheckCancel)
		}
	}
	limiter := opts.DecoderLimiter
	if limiter == nil {
		limiter = s.limiter
	}
	pdfService := opts.PDFService
	if pdfService == nil {
		pdfService = s.pdfService
	}
	walkOpts := WalkOptions{
		Workers:          opts.Workers,
		Known:            knownForWalk,
		KnownPaths:       knownPaths,
		DiscoverSidecars: true,
		KnownSidecars:    knownSidecars,
		Formats:          opts.Formats,
		DecoderLimiter:   limiter,
		PDFService:       pdfService,
		OnEntry:          state.handleEntry,
		CheckCancel:      walkCheckCancel,
		ReadDir:          readDirFn,
		Stat:             opts.Stat,
		Open:             openFn,
	}
	walkRes, walkErr := WalkRoot(ctx, root.Path.Bytes, walkOpts)
	state.result.Err = walkErr
	state.result.IncompletePrefixes = walkRes.IncompletePrefixes
	state.result.Complete = walkErr == nil && walkRes.Complete && ctx.Err() == nil
	return state.result
}

func buildKnownMaps(assets []domain.MediaAsset) (map[string]domain.MediaAsset, map[string]KnownFile, []string) {
	knownByPath := make(map[string]domain.MediaAsset, len(assets))
	knownForWalk := make(map[string]KnownFile, len(assets))
	knownPaths := make([]string, 0, len(assets))
	for _, asset := range assets {
		key := string(asset.RelPathBytes)
		knownByPath[key] = asset
		knownPaths = append(knownPaths, key)
		if asset.MissingSince == nil {
			knownForWalk[key] = KnownFile{
				Size:  asset.FileSize,
				Mtime: asset.FileMtime,
			}
		}
	}
	return knownByPath, knownForWalk, knownPaths
}

type rootScanState struct {
	ctx          context.Context
	rootID       string
	knownByPath  map[string]domain.MediaAsset
	obs          *libraryWalkObservations
	scannedCount *int64
	onProgress   func(scannedCount int64, currentPath string)
	result       RootScanResult
}

func (st *rootScanState) reportFileProgress(displayPath string) {
	if st.scannedCount == nil {
		return
	}
	*st.scannedCount++
	if st.onProgress != nil && displayPath != "" {
		st.onProgress(*st.scannedCount, displayPath)
	}
}

func (st *rootScanState) handleEntry(entry WalkEntry) error {
	if err := st.ctx.Err(); err != nil {
		return err
	}
	switch entry.Kind {
	case EntryUnchanged:
		if entry.Unchanged != nil {
			st.result.UnchangedCount++
			loc := assetLocation{
				rootID:       st.rootID,
				relPathBytes: string(entry.Unchanged.RelPath.Bytes),
			}
			st.obs.seenUnchanged[loc] = struct{}{}
			st.reportFileProgress(entry.Unchanged.RelPath.Display)
		}
		return nil
	case EntrySidecarRefresh:
		if entry.SidecarRefresh != nil {
			ref := entry.SidecarRefresh
			st.recordSidecarDiagnostics(&ref.Sidecars)
			loc := assetLocation{
				rootID:       st.rootID,
				relPathBytes: string(ref.RelPath.Bytes),
			}
			st.obs.seenUnchanged[loc] = struct{}{}
			if existing, ok := st.knownByPath[loc.relPathBytes]; ok {
				st.obs.sidecarRefreshes = append(st.obs.sidecarRefreshes, plannedSidecarRefresh{
					Existing:  existing,
					RootID:    st.rootID,
					Size:      ref.Size,
					Mtime:     ref.Mtime,
					Sidecars:  ref.Sidecars,
					Inspected: ref.Inspected,
				})
			}
			st.result.UnchangedCount++
			st.reportFileProgress(ref.RelPath.Display)
		}
		return nil
	case EntrySkipped:
		if entry.Skipped != nil {
			st.result.Skipped, st.result.SkippedByReason = appendSkippedSample(
				st.result.Skipped,
				st.result.SkippedByReason,
				&st.result.SkippedCount,
				*entry.Skipped,
				true,
			)
			if !entry.Skipped.IsDir {
				relKey := string(entry.Skipped.RelPath.Bytes)
				if _, known := st.knownByPath[relKey]; known {
					loc := assetLocation{
						rootID:       st.rootID,
						relPathBytes: relKey,
					}
					st.obs.seenSkipped[loc] = struct{}{}
				}
			}
		}
		return nil
	case EntryInspected:
		if entry.Inspected == nil {
			return nil
		}
		if err := st.handleInspected(*entry.Inspected); err != nil {
			return err
		}
		st.reportFileProgress(entry.Inspected.RelPath.Display)
		return nil
	default:
		return nil
	}
}

func (st *rootScanState) recordSidecarDiagnostics(bundle *AssetSidecarBundle) {
	if bundle == nil {
		return
	}
	record := func(obs SidecarObservation) {
		if obs.Status != SidecarStatusIndeterminate {
			return
		}
		err := obs.Err
		if err == nil && obs.Reason != "" {
			err = errors.New(obs.Reason)
		}
		st.result.Skipped, st.result.SkippedByReason = appendSkippedSample(
			st.result.Skipped,
			st.result.SkippedByReason,
			&st.result.SkippedCount,
			SkippedEntry{
				RelPath: obs.RelPath,
				Reason:  SkipReasonSidecarIndeterminate,
				Err:     err,
			},
			true,
		)
	}
	for _, obs := range bundle.Metadata {
		record(obs)
	}
	for _, art := range bundle.Artwork {
		record(art)
	}
}

func (st *rootScanState) handleInspected(inspected InspectedFile) error {
	st.recordSidecarDiagnostics(inspected.Sidecars)
	if existing, ok := st.knownByPath[string(inspected.RelPath.Bytes)]; ok {
		st.result.Changed = append(st.result.Changed, ChangedFile{
			Existing:  existing,
			Inspected: inspected,
		})
		return nil
	}
	// Defer all new asset identity assignment until every configured root has
	// completed its walk and move/modify reconciliation runs.
	st.obs.newFiles = append(st.obs.newFiles, observedFile{
		rootID:    st.rootID,
		inspected: inspected,
	})
	return nil
}
