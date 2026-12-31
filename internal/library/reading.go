package library

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ app.ReadingService = (*ReadingService)(nil)

// ReadingServiceOptions configures optional dependencies on ReadingService.
type ReadingServiceOptions struct {
	Now       func() time.Time
	EPUBSpine EPUBSpineResolver
}

// ReadingService implements app.ReadingService over PostgreSQL transactions and the
// transactional domain-event outbox (ADR-0018 S3, S4, KOMGA-ADAPTER §6).
type ReadingService struct {
	tx               storage.Transactor
	readTx           storage.ReadTransactor
	now              func() time.Time
	epubSpine        EPUBSpineResolver
	outbox           *events.Outbox
	onEventsAppended atomic.Pointer[func()]
}

const maxEPUBSpineRetries = 3

var errNeedEPUBSpine = errors.New("epub spine metadata required before progress transaction")

type epubRevisionKey struct {
	assetID    string
	digestKind domain.DigestKind
	digest     string
	fileSize   int64
	rootPath   string
	relPath    string
}

func makeEPUBRevisionKey(f storage.AuthorizedAssetFile) epubRevisionKey {
	return epubRevisionKey{
		assetID:    f.AssetID,
		digestKind: f.DigestKind,
		digest:     f.Digest,
		fileSize:   f.FileSize,
		rootPath:   string(f.RootPathBytes),
		relPath:    string(f.RelPathBytes),
	}
}

func (s *ReadingService) loadEPUBSpine(ctx context.Context, file *storage.AuthorizedAssetFile) (*EPUBSpineMetadata, error) {
	if file == nil {
		return nil, app.ErrNotFound
	}
	if s.epubSpine == nil {
		return nil, fmt.Errorf("%w: epub spine resolver unavailable", app.ErrServiceBusy)
	}
	meta, err := s.epubSpine.LoadVerifiedSpine(ctx, file)
	if err != nil {
		return nil, err
	}
	if meta == nil || len(selectSpinePaths(meta)) == 0 {
		return nil, fmt.Errorf("%w: epub has empty spine", app.ErrNotFound)
	}
	if meta.AssetID != file.AssetID || meta.DigestKind != file.DigestKind || meta.Digest != file.Digest {
		return nil, fmt.Errorf("%w: epub spine metadata revision mismatch", app.ErrConflict)
	}
	return meta, nil
}

func selectSpinePaths(meta *EPUBSpineMetadata) []string {
	if meta == nil || len(meta.Items) == 0 {
		return nil
	}
	var linear []string
	var all []string
	for _, it := range meta.Items {
		anchor := it.Path
		if strings.TrimSpace(anchor) == "" {
			anchor = it.Href
		}
		if strings.TrimSpace(anchor) == "" {
			continue
		}
		all = append(all, anchor)
		if it.Linear {
			linear = append(linear, anchor)
		}
	}
	if len(linear) > 0 {
		return linear
	}
	return all
}

func matchSpineItem(meta *EPUBSpineMetadata, ref string) (idx int, total int, ok bool) {
	if meta == nil || len(meta.Items) == 0 || strings.TrimSpace(ref) == "" {
		return 0, 0, false
	}
	linearCount := 0
	linearIdx := -1
	allIdx := -1
	for i, it := range meta.Items {
		matches := it.Path == ref || it.Href == ref
		if it.Linear {
			if matches && linearIdx < 0 {
				linearIdx = linearCount
			}
			linearCount++
		}
		if matches && allIdx < 0 {
			allIdx = i
		}
	}
	if linearIdx >= 0 {
		return linearIdx, linearCount, true
	}
	if allIdx >= 0 {
		return allIdx, len(meta.Items), true
	}
	return 0, 0, false
}

// NewReadingService constructs a ReadingService backed by tx and readTx.
func NewReadingService(tx storage.Transactor, readTx storage.ReadTransactor, opts ReadingServiceOptions) (*ReadingService, error) {
	if tx == nil {
		return nil, errors.New("reading service transactor cannot be nil")
	}
	if readTx == nil {
		return nil, errors.New("reading service read transactor cannot be nil")
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &ReadingService{
		tx:        tx,
		readTx:    readTx,
		now:       nowFn,
		epubSpine: opts.EPUBSpine,
		outbox:    events.NewOutbox(events.WithClock(nowFn)),
	}, nil
}

// SetOnEventsAppended registers an optional callback invoked after a transaction commits
// one or more new domain events so the event dispatcher wakes promptly.
func (s *ReadingService) SetOnEventsAppended(fn func()) {
	if s == nil {
		return
	}
	if fn == nil {
		s.onEventsAppended.Store(nil)
		return
	}
	s.onEventsAppended.Store(&fn)
}

func (s *ReadingService) notifyEventsAppended() {
	if s == nil {
		return
	}
	if fnPtr := s.onEventsAppended.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)()
	}
}

// GetProgress retrieves the calling principal's reading progress for a visible volume,
// translating the returned locator against the currently served asset without writing state.
// Restricted-only volumes return app.ErrNotFound even when a progress row exists.
func (s *ReadingService) GetProgress(ctx context.Context, principal *domain.Principal, volumeID string) (*app.ReadingProgress, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if err := app.RequirePermission(principal, domain.PermissionLibraryRead); err != nil {
		return nil, err
	}
	trimmedVolID := strings.TrimSpace(volumeID)
	if trimmedVolID == "" {
		return nil, fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	scope := catalogueReadScope(principal)
	var (
		rp    *domain.ReadingProgress
		files []storage.AuthorizedAssetFile
	)
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo, err := requireCatalogueRepo(tx)
		if err != nil {
			return err
		}
		vols, err := catRepo.ListVolumes(ctx, scope, storage.VolumeReadFilter{
			IDs:                   []string{trimmedVolID},
			ExcludeRestrictedOnly: true,
			Limit:                 1,
		})
		if err != nil {
			return mapServiceError(err)
		}
		if len(vols) == 0 {
			return app.ErrNotFound
		}
		rp, err = catRepo.GetReadingProgress(ctx, scope, trimmedVolID)
		if err != nil {
			return mapServiceError(err)
		}
		files, err = catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, trimmedVolID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return mapServiceError(err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var spines map[epubRevisionKey]*EPUBSpineMetadata
	if usable := filterUsableTrackerAssets(files); len(usable) > 0 {
		served := usable[0]
		if served.Format == domain.MediaFormatEPUB && !locatorValidForAsset(&rp.Locator, served) {
			meta, err := s.loadEPUBSpine(ctx, &served)
			if err != nil {
				return nil, err
			}
			spines = map[epubRevisionKey]*EPUBSpineMetadata{makeEPUBRevisionKey(served): meta}
		}
	}
	dto := app.ReadingProgressFromDomain(projectProgressForFilesWithSpines(*rp, files, spines))
	return &dto, nil
}

// UpdateProgress records an explicit per-book page, text, or completion-only progress update
// against the currently served usable asset and emits progress.updated in the same transaction
// (ADR-0018 S3, S4, KOMGA-ADAPTER §6).
func (s *ReadingService) UpdateProgress(ctx context.Context, principal *domain.Principal, req app.UpdateProgressRequest) (*app.ReadingProgress, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if err := app.RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return nil, err
	}
	validated, err := validateUpdateProgressRequest(req)
	if err != nil {
		return nil, err
	}
	now := s.now().UTC()
	scope := catalogueReadScope(principal)
	resolvedSpines := make(map[epubRevisionKey]*EPUBSpineMetadata)

	for range maxEPUBSpineRetries {
		out, changed, needSpine, err := s.updateProgressAttempt(ctx, principal.User.ID, scope, req, validated, now, resolvedSpines)
		if errors.Is(err, errNeedEPUBSpine) && needSpine != nil {
			meta, loadErr := s.loadEPUBSpine(ctx, needSpine)
			if loadErr != nil {
				return nil, loadErr
			}
			resolvedSpines[makeEPUBRevisionKey(*needSpine)] = meta
			continue
		}
		if err != nil {
			return nil, err
		}
		if changed {
			s.notifyEventsAppended()
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: epub revision changed repeatedly during progress update", app.ErrConflict)
}

type validatedProgressUpdate struct {
	volumeID  string
	locType   string
	reqDigest *domain.LocatorDigest
	source    string
	device    string
}

func validateUpdateProgressRequest(req app.UpdateProgressRequest) (validatedProgressUpdate, error) {
	volumeID := strings.TrimSpace(req.VolumeID)
	if volumeID == "" {
		return validatedProgressUpdate{}, fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	if !domain.IsValidProgression(req.TotalProgression) {
		return validatedProgressUpdate{}, fmt.Errorf("%w: total_progression must be between 0 and 1", app.ErrInvalidInput)
	}
	locType := strings.TrimSpace(req.Locator.Type)
	if locType == "" && req.Completed == nil {
		return validatedProgressUpdate{}, fmt.Errorf("%w: locator type or completed flag is required", app.ErrInvalidInput)
	}
	if err := validateProgressLocatorFields(locType, req.Locator); err != nil {
		return validatedProgressUpdate{}, err
	}
	var reqDigest *domain.LocatorDigest
	if strings.TrimSpace(req.Locator.AssetDigest) != "" {
		parsed, err := domain.ParseLocatorDigest(req.Locator.AssetDigest)
		if err != nil {
			return validatedProgressUpdate{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
		}
		reqDigest = parsed
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		source = "REST"
	}
	return validatedProgressUpdate{
		volumeID:  volumeID,
		locType:   locType,
		reqDigest: reqDigest,
		source:    source,
		device:    strings.TrimSpace(req.Device),
	}, nil
}

func validateProgressLocatorFields(locType string, loc app.Locator) error {
	switch locType {
	case "":
		return nil
	case string(domain.LocatorTypePage):
		if loc.Page < 0 {
			return fmt.Errorf("%w: page must be >= 0", app.ErrInvalidInput)
		}
		if loc.Href != "" || loc.Progression != 0 || loc.CFI != nil {
			return fmt.Errorf("%w: unexpected text locator fields on page locator", app.ErrInvalidInput)
		}
		return nil
	case string(domain.LocatorTypeText):
		if strings.TrimSpace(loc.Href) == "" {
			return fmt.Errorf("%w: text locator requires non-empty href", app.ErrInvalidInput)
		}
		if !domain.IsValidProgression(loc.Progression) {
			return fmt.Errorf("%w: text locator progression must be between 0 and 1", app.ErrInvalidInput)
		}
		if loc.CFI != nil && strings.TrimSpace(*loc.CFI) == "" {
			return fmt.Errorf("%w: cfi cannot be blank", app.ErrInvalidInput)
		}
		if loc.Page != 0 || loc.PageCount != 0 {
			return fmt.Errorf("%w: unexpected page locator fields on text locator", app.ErrInvalidInput)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported locator type %q", app.ErrInvalidInput, locType)
	}
}

func neededEPUBSpineForUpdate(locType string, completed *bool, existing *domain.ReadingProgress, usable []storage.AuthorizedAssetFile, resolved map[epubRevisionKey]*EPUBSpineMetadata) (*EPUBSpineMetadata, *storage.AuthorizedAssetFile) {
	if len(usable) == 0 || usable[0].Format != domain.MediaFormatEPUB {
		return nil, nil
	}
	served := usable[0]
	needForCompletion := locType == "" && completed != nil &&
		((*completed && (existing == nil || !locatorValidForAsset(&existing.Locator, served))) ||
			(!*completed && existing != nil && !locatorValidForAsset(&existing.Locator, served)))
	if locType != string(domain.LocatorTypeText) && !needForCompletion {
		return nil, nil
	}
	if meta, ok := resolved[makeEPUBRevisionKey(served)]; ok {
		return meta, nil
	}
	cp := served
	return nil, &cp
}

func (s *ReadingService) updateProgressAttempt(
	ctx context.Context,
	userID string,
	scope storage.CatalogueReadScope,
	req app.UpdateProgressRequest,
	v validatedProgressUpdate,
	now time.Time,
	resolvedSpines map[epubRevisionKey]*EPUBSpineMetadata,
) (*app.ReadingProgress, bool, *storage.AuthorizedAssetFile, error) {
	var (
		out       *app.ReadingProgress
		changed   bool
		needSpine *storage.AuthorizedAssetFile
	)
	err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		catRepo, progRepo, eventRepo, err := requireReadingTxRepos(tx)
		if err != nil {
			return err
		}
		existing, files, err := lockVisibleVolumeForProgress(ctx, catRepo, progRepo, scope, v.volumeID)
		if err != nil {
			return err
		}
		usable := filterUsableTrackerAssets(files)
		if v.locType == string(domain.LocatorTypeText) {
			if err := verifyRequestedLocatorAsset(req.Locator, v.reqDigest, usable, false); err != nil {
				return err
			}
		}
		spineMeta, missing := neededEPUBSpineForUpdate(v.locType, req.Completed, existing, usable, resolvedSpines)
		if missing != nil {
			needSpine = missing
			return errNeedEPUBSpine
		}
		rp, didEdit, err := applyTypedProgressUpdate(userID, v, req, existing, files, usable, spineMeta, now, resolvedSpines)
		if err != nil {
			return err
		}
		if didEdit {
			if err := s.upsertAndEmitProgress(ctx, progRepo, eventRepo, rp); err != nil {
				return err
			}
			changed = true
		}
		if rp != nil {
			dto := app.ReadingProgressFromDomain(projectProgressForFilesWithSpines(*rp, files, resolvedSpines))
			out = &dto
		}
		return nil
	})
	return out, changed, needSpine, err
}

func applyTypedProgressUpdate(
	userID string,
	v validatedProgressUpdate,
	req app.UpdateProgressRequest,
	existing *domain.ReadingProgress,
	files []storage.AuthorizedAssetFile,
	usable []storage.AuthorizedAssetFile,
	spineMeta *EPUBSpineMetadata,
	now time.Time,
	resolvedSpines map[epubRevisionKey]*EPUBSpineMetadata,
) (*domain.ReadingProgress, bool, error) {
	switch v.locType {
	case "":
		return applyCompletionOnlyUpdate(userID, v.volumeID, existing, files, *req.Completed, v.source, v.device, now, resolvedSpines)
	case string(domain.LocatorTypePage):
		if err := verifyRequestedLocatorAsset(req.Locator, v.reqDigest, usable, true); err != nil {
			return nil, false, err
		}
		return applyPageUpdate(userID, v.volumeID, existing, files, req.Locator.Page, req.Completed, v.source, v.device, now)
	case string(domain.LocatorTypeText):
		return applyTextUpdate(userID, v.volumeID, existing, files, req, spineMeta, v.source, v.device, now)
	default:
		return nil, false, fmt.Errorf("%w: unsupported locator type %q", app.ErrInvalidInput, v.locType)
	}
}

// MarkAsRead marks volumeID completed for the calling principal while preserving any
// existing resume position on the same asset and digest (ADR-0018 S3, S4).
func (s *ReadingService) MarkAsRead(ctx context.Context, principal *domain.Principal, volumeID string) (*app.ReadingProgress, error) {
	completed := true
	return s.UpdateProgress(ctx, principal, app.UpdateProgressRequest{
		VolumeID:  volumeID,
		Completed: &completed,
		Source:    "REST",
	})
}

// MarkAsUnread deletes the calling principal's progress row for a visible volume and
// emits progress.updated attributed to REST in the same transaction when a row is removed.
func (s *ReadingService) MarkAsUnread(ctx context.Context, principal *domain.Principal, volumeID string) error {
	return s.MarkAsUnreadWithSource(ctx, principal, volumeID, "REST")
}

// MarkAsUnreadWithSource deletes the calling principal's progress row for a visible volume and
// emits progress.updated attributed to source in the same transaction when a row is removed.
func (s *ReadingService) MarkAsUnreadWithSource(ctx context.Context, principal *domain.Principal, volumeID, source string) error {
	if err := validateReadPrincipal(principal); err != nil {
		return err
	}
	if err := app.RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return err
	}
	trimmedVolID := strings.TrimSpace(volumeID)
	if trimmedVolID == "" {
		return fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	evSource := strings.TrimSpace(source)
	if evSource == "" {
		evSource = "REST"
	}
	scope := catalogueReadScope(principal)
	resolvedSpines := make(map[epubRevisionKey]*EPUBSpineMetadata)

	for range maxEPUBSpineRetries {
		deleted, needSpine, err := s.markAsUnreadAttempt(ctx, principal.User.ID, scope, trimmedVolID, evSource, resolvedSpines)
		if errors.Is(err, errNeedEPUBSpine) && needSpine != nil {
			meta, loadErr := s.loadEPUBSpine(ctx, needSpine)
			if loadErr != nil {
				return loadErr
			}
			resolvedSpines[makeEPUBRevisionKey(*needSpine)] = meta
			continue
		}
		if err != nil {
			return err
		}
		if deleted {
			s.notifyEventsAppended()
		}
		return nil
	}
	return fmt.Errorf("%w: epub revision changed repeatedly during mark-as-unread", app.ErrConflict)
}

func (s *ReadingService) markAsUnreadAttempt(
	ctx context.Context,
	userID string,
	scope storage.CatalogueReadScope,
	volumeID, evSource string,
	resolvedSpines map[epubRevisionKey]*EPUBSpineMetadata,
) (bool, *storage.AuthorizedAssetFile, error) {
	var (
		deleted   bool
		needSpine *storage.AuthorizedAssetFile
	)
	err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		catRepo, progRepo, eventRepo, err := requireReadingTxRepos(tx)
		if err != nil {
			return err
		}
		existing, files, err := lockVisibleVolumeForProgress(ctx, catRepo, progRepo, scope, volumeID)
		if err != nil {
			return err
		}
		if existing == nil {
			return nil
		}
		usable := filterUsableTrackerAssets(files)
		if len(usable) > 0 && usable[0].Format == domain.MediaFormatEPUB {
			key := makeEPUBRevisionKey(usable[0])
			if _, ok := resolvedSpines[key]; !ok {
				cp := usable[0]
				needSpine = &cp
				return errNeedEPUBSpine
			}
		}
		ok, err := progRepo.DeleteReadingProgress(ctx, userID, volumeID)
		if err != nil {
			return mapServiceError(err)
		}
		if !ok {
			return nil
		}
		loc, err := buildUnreadEventLocator(existing, usable, resolvedSpines)
		if err != nil {
			return err
		}
		if err := s.appendProgressUpdatedEvent(ctx, eventRepo, domain.ProgressUpdatedPayloadV1{
			UserID:           userID,
			VolumeID:         volumeID,
			Locator:          loc,
			TotalProgression: 0.0,
			Completed:        false,
			Source:           evSource,
		}); err != nil {
			return err
		}
		deleted = true
		return nil
	})
	return deleted, needSpine, err
}

// GetSeriesProgressSummary computes authorized book counts and the continuous tracker
// watermark for seriesID under the caller's label predicate (KOMGA-ADAPTER §6).
func (s *ReadingService) GetSeriesProgressSummary(ctx context.Context, principal *domain.Principal, seriesID string) (*app.SeriesProgressSummary, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if err := app.RequirePermission(principal, domain.PermissionLibraryRead); err != nil {
		return nil, err
	}
	trimmedSeriesID := strings.TrimSpace(seriesID)
	if trimmedSeriesID == "" {
		return nil, fmt.Errorf("%w: series id is required", app.ErrInvalidInput)
	}
	var out app.SeriesProgressSummary
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo, err := requireCatalogueRepo(tx)
		if err != nil {
			return err
		}
		snap, err := catRepo.ListSeriesTrackerBooks(ctx, catalogueReadScope(principal), trimmedSeriesID)
		if err != nil {
			return mapServiceError(err)
		}
		out = computeSeriesProgressSummary(snap.Books, snap.Numbering)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ApplySeriesWatermark marks every permitted listed book of req.SeriesID whose emitted
// numberSort is <= req.LastBookNumberSortRead as completed within one database transaction,
// emitting progress.updated only for rows whose state changed (KOMGA-ADAPTER §6, ADR-0018 S3/S4).
func (s *ReadingService) ApplySeriesWatermark(ctx context.Context, principal *domain.Principal, req app.ApplySeriesWatermarkRequest) error {
	if err := validateReadPrincipal(principal); err != nil {
		return err
	}
	if err := app.RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return err
	}
	seriesID := strings.TrimSpace(req.SeriesID)
	if seriesID == "" {
		return fmt.Errorf("%w: series id is required", app.ErrInvalidInput)
	}
	if math.IsNaN(req.LastBookNumberSortRead) || math.IsInf(req.LastBookNumberSortRead, 0) {
		return fmt.Errorf("%w: lastBookNumberSortRead must be finite", app.ErrInvalidInput)
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		source = "REST"
	}
	reqDevice := strings.TrimSpace(req.Device)
	now := s.now().UTC()
	scope := catalogueReadScope(principal)
	resolvedSpines := make(map[epubRevisionKey]*EPUBSpineMetadata)

	for range maxEPUBSpineRetries {
		changedCount, neededSpines, err := s.applySeriesWatermarkAttempt(ctx, principal.User.ID, scope, seriesID, req.LastBookNumberSortRead, source, reqDevice, now, resolvedSpines)
		if errors.Is(err, errNeedEPUBSpine) && len(neededSpines) > 0 {
			if err := s.loadMissingEPUBSpines(ctx, neededSpines, resolvedSpines); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if changedCount > 0 {
			s.notifyEventsAppended()
		}
		return nil
	}
	return fmt.Errorf("%w: epub revision changed repeatedly during series watermark", app.ErrConflict)
}

func (s *ReadingService) loadMissingEPUBSpines(ctx context.Context, files []storage.AuthorizedAssetFile, resolved map[epubRevisionKey]*EPUBSpineMetadata) error {
	for i := range files {
		key := makeEPUBRevisionKey(files[i])
		if _, exists := resolved[key]; exists {
			continue
		}
		meta, loadErr := s.loadEPUBSpine(ctx, &files[i])
		if loadErr != nil {
			return loadErr
		}
		resolved[key] = meta
	}
	return nil
}

func (s *ReadingService) applySeriesWatermarkAttempt(
	ctx context.Context,
	userID string,
	scope storage.CatalogueReadScope,
	seriesID string,
	watermark float64,
	source, reqDevice string,
	now time.Time,
	resolvedSpines map[epubRevisionKey]*EPUBSpineMetadata,
) (int, []storage.AuthorizedAssetFile, error) {
	var (
		changedCount int
		neededSpines []storage.AuthorizedAssetFile
	)
	err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		catRepo, progRepo, eventRepo, err := requireReadingTxRepos(tx)
		if err != nil {
			return err
		}
		if err := progRepo.AcquireUserSeriesProgressLock(ctx, userID, seriesID); err != nil {
			return mapServiceError(err)
		}
		snap, err := catRepo.ListSeriesTrackerBooks(ctx, scope, seriesID)
		if err != nil {
			return mapServiceError(err)
		}
		locked, err := lockWatermarkBooks(ctx, progRepo, userID, snap.Books, snap.Numbering, watermark)
		if err != nil || len(locked) == 0 {
			return err
		}
		// Re-read books after acquiring volume locks so each row reflects committed state
		// and any volume moved out of this series concurrently is excluded.
		snap, err = catRepo.ListSeriesTrackerBooks(ctx, scope, seriesID)
		if err != nil {
			return mapServiceError(err)
		}
		n, missing, err := s.applyWatermarkToLockedBooks(ctx, catRepo, progRepo, eventRepo, userID, scope, snap.Books, snap.Numbering, locked, watermark, source, reqDevice, now, resolvedSpines)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			neededSpines = missing
			return errNeedEPUBSpine
		}
		if n > 0 && snap.Numbering.IsMixed && snap.Numbering.HasUnknownRangeVolumes {
			if err := s.appendSeriesRangeAmbiguousEvent(ctx, eventRepo, seriesID, snap.Books, snap.Numbering); err != nil {
				return err
			}
		}
		changedCount = n
		return nil
	})
	return changedCount, neededSpines, err
}

func (s *ReadingService) applyWatermarkToLockedBooks(
	ctx context.Context,
	catRepo storage.CatalogueRepository,
	progRepo storage.ReadingProgressRepository,
	eventRepo storage.EventRepository,
	userID string,
	scope storage.CatalogueReadScope,
	books []storage.SeriesTrackerBook,
	numbering domain.SeriesNumberingContext,
	locked map[string]bool,
	watermark float64,
	source, reqDevice string,
	now time.Time,
	resolvedSpines map[epubRevisionKey]*EPUBSpineMetadata,
) (int, []storage.AuthorizedAssetFile, error) {
	prepared, missing, err := prepareWatermarkBooks(ctx, catRepo, scope, books, numbering, locked, watermark, resolvedSpines)
	if err != nil || len(missing) > 0 {
		return 0, missing, err
	}
	changedCount := 0
	for _, item := range prepared {
		changed, err := s.markTrackerBookCompleted(ctx, progRepo, eventRepo, userID, item.book, item.files, resolvedSpines, source, reqDevice, now)
		if err != nil {
			return 0, nil, err
		}
		if changed {
			changedCount++
		}
	}
	return changedCount, nil, nil
}

type preparedWatermarkBook struct {
	book  storage.SeriesTrackerBook
	files []storage.AuthorizedAssetFile
}

func prepareWatermarkBooks(
	ctx context.Context,
	catRepo storage.CatalogueRepository,
	scope storage.CatalogueReadScope,
	books []storage.SeriesTrackerBook,
	numbering domain.SeriesNumberingContext,
	locked map[string]bool,
	watermark float64,
	resolvedSpines map[epubRevisionKey]*EPUBSpineMetadata,
) ([]preparedWatermarkBook, []storage.AuthorizedAssetFile, error) {
	var (
		prepared []preparedWatermarkBook
		missing  []storage.AuthorizedAssetFile
		seenKey  map[epubRevisionKey]bool
	)
	for _, book := range books {
		if !locked[book.VolumeID] || !needsWatermarkCompletion(book, numbering, watermark) {
			continue
		}
		files, err := catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, book.VolumeID)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			return nil, nil, mapServiceError(err)
		}
		usable := filterUsableTrackerAssets(files)
		if len(usable) == 0 {
			continue
		}
		if need := missingEPUBSpineForWatermarkBook(book, usable[0], resolvedSpines); need != nil {
			key := makeEPUBRevisionKey(*need)
			if seenKey == nil {
				seenKey = make(map[epubRevisionKey]bool)
			}
			if !seenKey[key] {
				seenKey[key] = true
				missing = append(missing, *need)
			}
		}
		prepared = append(prepared, preparedWatermarkBook{book: book, files: files})
	}
	return prepared, missing, nil
}

func missingEPUBSpineForWatermarkBook(book storage.SeriesTrackerBook, served storage.AuthorizedAssetFile, resolved map[epubRevisionKey]*EPUBSpineMetadata) *storage.AuthorizedAssetFile {
	if served.Format != domain.MediaFormatEPUB {
		return nil
	}
	needsSpine := book.Progress == nil || !domain.IsValidProgression(book.Progress.TotalProgression) || !locatorValidForAsset(&book.Progress.Locator, served)
	if !needsSpine {
		return nil
	}
	if _, ok := resolved[makeEPUBRevisionKey(served)]; ok {
		return nil
	}
	cp := served
	return &cp
}

func needsWatermarkCompletion(book storage.SeriesTrackerBook, numbering domain.SeriesNumberingContext, watermark float64) bool {
	// Watermark <= 0 matches Komga/Mihon's initial tracker-binding sentinel ("nothing read yet"),
	// so it never completes unread books (including chapters at 0). Zero-numbered items and
	// unrepresentable unknown-range volumes remain eligible for explicit per-book completion.
	if watermark <= 0 {
		return false
	}
	ns, band := trackerBookNumberSortWithBand(book, numbering)
	// Never auto-complete unknown-range volumes whose band cannot be represented
	// distinctly at Mihon's 3-decimal precision (e.g., chapter at <= 0.001, 0.0014, or > capacity).
	// When a chapter rounds down into the same 3-decimal value (e.g., 0.0014 -> 0.001),
	// PUT 0.001 is ambiguous on the wire and intentionally completes neither book; both
	// remain eligible for explicit per-book PATCH /books/{id}/read-progress, and higher
	// unambiguous watermarks (e.g., PUT 0.002) still complete representable chapters.
	if band == domain.NumberSortBandUnknownRangeUnrepresentable {
		return false
	}
	return ns <= watermark && (book.Progress == nil || !book.Progress.Completed)
}

// lockWatermarkBooks acquires (userID, volumeID) advisory locks in ascending volume ID
// order for every eligible book at or below watermark (including books already complete
// in the first snapshot) so a volume reopened concurrently cannot slip past the watermark.
func lockWatermarkBooks(
	ctx context.Context,
	progRepo storage.ReadingProgressRepository,
	userID string,
	books []storage.SeriesTrackerBook,
	numbering domain.SeriesNumberingContext,
	watermark float64,
) (map[string]bool, error) {
	if watermark <= 0 {
		return nil, nil
	}
	var lockIDs []string
	for _, book := range books {
		ns, band := trackerBookNumberSortWithBand(book, numbering)
		if band == domain.NumberSortBandUnknownRangeUnrepresentable {
			continue
		}
		if ns <= watermark {
			lockIDs = append(lockIDs, book.VolumeID)
		}
	}
	if len(lockIDs) == 0 {
		return nil, nil
	}
	slices.Sort(lockIDs)
	lockIDs = slices.Compact(lockIDs)
	locked := make(map[string]bool, len(lockIDs))
	for _, volID := range lockIDs {
		if err := progRepo.AcquireUserVolumeProgressLock(ctx, userID, volID); err != nil {
			return nil, mapServiceError(err)
		}
		locked[volID] = true
	}
	return locked, nil
}

func (s *ReadingService) markTrackerBookCompleted(
	ctx context.Context,
	progRepo storage.ReadingProgressRepository,
	eventRepo storage.EventRepository,
	userID string,
	book storage.SeriesTrackerBook,
	files []storage.AuthorizedAssetFile,
	spines map[epubRevisionKey]*EPUBSpineMetadata,
	source string,
	reqDevice string,
	now time.Time,
) (bool, error) {
	loc, totalProgression, ok := buildCompletedWatermarkState(book.Progress, files, spines)
	if !ok {
		return false, nil
	}
	var device *string
	if reqDevice != "" {
		d := reqDevice
		device = &d
	} else if book.Progress != nil && book.Progress.Device != nil {
		d := *book.Progress.Device
		device = &d
	}
	rp := &domain.ReadingProgress{
		UserID:           userID,
		VolumeID:         book.VolumeID,
		Locator:          loc,
		TotalProgression: totalProgression,
		Device:           device,
		Source:           source,
		Completed:        true,
		UpdatedAt:        now,
	}
	if err := s.upsertAndEmitProgress(ctx, progRepo, eventRepo, rp); err != nil {
		return false, err
	}
	return true, nil
}

func (s *ReadingService) upsertAndEmitProgress(
	ctx context.Context,
	progRepo storage.ReadingProgressRepository,
	eventRepo storage.EventRepository,
	rp *domain.ReadingProgress,
) error {
	if err := progRepo.UpsertReadingProgress(ctx, rp); err != nil {
		return mapServiceError(err)
	}
	return s.appendProgressUpdatedEvent(ctx, eventRepo, domain.ProgressUpdatedPayloadV1{
		UserID:           rp.UserID,
		VolumeID:         rp.VolumeID,
		Locator:          rp.Locator,
		TotalProgression: rp.TotalProgression,
		Completed:        rp.Completed,
		Source:           rp.Source,
	})
}

func (s *ReadingService) appendSeriesRangeAmbiguousEvent(
	ctx context.Context,
	eventRepo storage.EventRepository,
	seriesID string,
	books []storage.SeriesTrackerBook,
	numbering domain.SeriesNumberingContext,
) error {
	var libraryID string
	for _, b := range books {
		if libraryID == "" && b.LibraryID != "" {
			libraryID = b.LibraryID
			break
		}
	}
	unknownIDs := slices.Clone(numbering.UnknownRangeVolumeIDs)
	if len(unknownIDs) == 0 {
		for _, b := range books {
			if b.Kind != domain.VolumeKindChapter && !trackerBookHasKnownRange(b) {
				unknownIDs = append(unknownIDs, b.VolumeID)
			}
		}
	}
	if len(unknownIDs) == 0 {
		return nil
	}
	slices.Sort(unknownIDs)
	unknownIDs = slices.Compact(unknownIDs)
	band := domain.NumberSortBandUnknownRange
	if numbering.UnknownRangeUnrepresentable {
		band = domain.NumberSortBandUnknownRangeUnrepresentable
	}
	_, err := s.outbox.AppendPayload(
		ctx,
		eventRepo,
		domain.EventSeriesRangeAmbiguous,
		domain.EventVersion1,
		domain.AggregateTypeSeries,
		seriesID,
		domain.SeriesRangeAmbiguousPayloadV1{
			SeriesID:                seriesID,
			LibraryID:               libraryID,
			UnknownRangeVolumeIDs:   unknownIDs,
			UnknownRangeVolumeCount: len(unknownIDs),
			Band:                    band,
			PrecisionExhausted:      numbering.UnknownRangeUnrepresentable,
		},
	)
	return err
}

func (s *ReadingService) appendProgressUpdatedEvent(
	ctx context.Context,
	eventRepo storage.EventRepository,
	payload domain.ProgressUpdatedPayloadV1,
) error {
	_, err := s.outbox.AppendPayload(
		ctx,
		eventRepo,
		domain.EventProgressUpdated,
		domain.EventVersion1,
		domain.AggregateTypeVolume,
		payload.VolumeID,
		payload,
	)
	return err
}

func lockVisibleVolumeForProgress(
	ctx context.Context,
	catRepo storage.CatalogueRepository,
	progRepo storage.ReadingProgressRepository,
	scope storage.CatalogueReadScope,
	volumeID string,
) (*domain.ReadingProgress, []storage.AuthorizedAssetFile, error) {
	vols, err := catRepo.ListVolumes(ctx, scope, storage.VolumeReadFilter{
		IDs:                   []string{volumeID},
		ExcludeRestrictedOnly: true,
		Limit:                 1,
	})
	if err != nil {
		return nil, nil, mapServiceError(err)
	}
	if len(vols) == 0 {
		return nil, nil, app.ErrNotFound
	}
	// Always lock on (userID, volumeID) so serialization with series watermarks
	// holds even when a rescan moves the volume to a different primary series.
	if err := progRepo.AcquireUserVolumeProgressLock(ctx, scope.Principal.User.ID, volumeID); err != nil {
		return nil, nil, mapServiceError(err)
	}
	// Re-read visibility, existing progress, and authorized assets after acquiring the lock
	// so overlapping series watermark and per-book requests see committed state.
	vols, err = catRepo.ListVolumes(ctx, scope, storage.VolumeReadFilter{
		IDs:                   []string{volumeID},
		ExcludeRestrictedOnly: true,
		Limit:                 1,
	})
	if err != nil {
		return nil, nil, mapServiceError(err)
	}
	if len(vols) == 0 {
		return nil, nil, app.ErrNotFound
	}
	existing, err := catRepo.GetReadingProgress(ctx, scope, volumeID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return nil, nil, mapServiceError(err)
	}
	if errors.Is(err, storage.ErrNotFound) {
		existing = nil
	}
	files, err := catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, volumeID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return nil, nil, mapServiceError(err)
	}
	return existing, files, nil
}

func resolveProgressDevice(reqDevice string, existing *domain.ReadingProgress) *string {
	if reqDevice != "" {
		d := reqDevice
		return &d
	}
	if existing != nil && existing.Device != nil {
		d := *existing.Device
		return &d
	}
	return nil
}

func sameOptionalString(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func verifyRequestedLocatorAsset(
	loc app.Locator,
	parsedDigest *domain.LocatorDigest,
	usable []storage.AuthorizedAssetFile,
	wantPage bool,
) error {
	if len(usable) == 0 {
		return fmt.Errorf("%w: no usable media asset available for progress update", app.ErrConflict)
	}
	served := usable[0]
	if wantPage && served.Format == domain.MediaFormatEPUB {
		return fmt.Errorf("%w: page locator is not valid for EPUB selected asset", app.ErrConflict)
	}
	if !wantPage && served.Format != domain.MediaFormatEPUB {
		return fmt.Errorf("%w: text locator is only valid for EPUB selected asset", app.ErrConflict)
	}
	if loc.AssetID != "" && loc.AssetID != served.AssetID {
		return fmt.Errorf("%w: requested asset_id does not match selected asset", app.ErrConflict)
	}
	if parsedDigest != nil && (parsedDigest.Kind != served.DigestKind || parsedDigest.Value != served.Digest) {
		return fmt.Errorf("%w: requested asset_digest does not match selected asset revision", app.ErrConflict)
	}
	if wantPage && loc.PageCount > 0 && loc.PageCount != served.PageCount {
		return fmt.Errorf("%w: requested page_count does not match selected asset", app.ErrConflict)
	}
	return nil
}

func buildUnreadEventLocator(
	existing *domain.ReadingProgress,
	usable []storage.AuthorizedAssetFile,
	spines map[epubRevisionKey]*EPUBSpineMetadata,
) (domain.Locator, error) {
	if len(usable) > 0 {
		served := usable[0]
		digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
		if served.Format == domain.MediaFormatEPUB {
			paths := selectSpinePaths(spines[makeEPUBRevisionKey(served)])
			if len(paths) == 0 {
				return domain.Locator{}, fmt.Errorf("%w: epub spine metadata unavailable", app.ErrConflict)
			}
			return domain.NewTextLocator(paths[0], 0.0, nil, served.AssetID, digest), nil
		}
		return domain.NewPageLocator(0, served.PageCount, served.AssetID, digest), nil
	}
	if existing != nil && existing.Locator.Type == domain.LocatorTypeText {
		zero := 0.0
		return domain.Locator{Type: domain.LocatorTypeText, Progression: &zero}, nil
	}
	zero := 0
	return domain.Locator{Type: domain.LocatorTypePage, Page: &zero}, nil
}

func applyCompletionOnlyUpdate(
	userID, volumeID string,
	existing *domain.ReadingProgress,
	files []storage.AuthorizedAssetFile,
	completed bool,
	source, reqDevice string,
	now time.Time,
	spines map[epubRevisionKey]*EPUBSpineMetadata,
) (*domain.ReadingProgress, bool, error) {
	if completed {
		if existing != nil && existing.Completed {
			return existing, false, nil
		}
		loc, totalProgression, ok := buildCompletedWatermarkState(existing, files, spines)
		if !ok {
			return nil, false, fmt.Errorf("%w: no usable media asset available for progress update", app.ErrConflict)
		}
		return &domain.ReadingProgress{
			UserID:           userID,
			VolumeID:         volumeID,
			Locator:          loc,
			TotalProgression: totalProgression,
			Device:           resolveProgressDevice(reqDevice, existing),
			Source:           source,
			Completed:        true,
			UpdatedAt:        now,
		}, true, nil
	}
	if existing == nil {
		return nil, false, nil
	}
	if !existing.Completed {
		return existing, false, nil
	}
	loc := domain.CloneLocator(existing.Locator)
	totalProgression := existing.TotalProgression
	if usable := filterUsableTrackerAssets(files); len(usable) > 0 {
		served := usable[0]
		if !locatorValidForAsset(&existing.Locator, served) && domain.IsValidProgression(existing.TotalProgression) {
			translated, ok := translateProgressToServedAsset(existing.TotalProgression, served, spines)
			if !ok {
				return nil, false, fmt.Errorf("%w: epub spine metadata unavailable for translation", app.ErrConflict)
			}
			loc = translated
		}
	}
	return &domain.ReadingProgress{
		UserID:           userID,
		VolumeID:         volumeID,
		Locator:          loc,
		TotalProgression: totalProgression,
		Device:           resolveProgressDevice(reqDevice, existing),
		Source:           source,
		Completed:        false,
		UpdatedAt:        now,
	}, true, nil
}

func applyPageUpdate(
	userID, volumeID string,
	existing *domain.ReadingProgress,
	files []storage.AuthorizedAssetFile,
	page int,
	completedReq *bool,
	source, reqDevice string,
	now time.Time,
) (*domain.ReadingProgress, bool, error) {
	usable := filterUsableTrackerAssets(files)
	if len(usable) == 0 {
		return nil, false, fmt.Errorf("%w: no usable media asset available for progress update", app.ErrConflict)
	}
	served := usable[0]
	if served.Format == domain.MediaFormatEPUB {
		return nil, false, fmt.Errorf("%w: page locator is not valid for EPUB selected asset", app.ErrConflict)
	}
	if page >= served.PageCount {
		return nil, false, fmt.Errorf("%w: page %d out of range for %d-page asset", app.ErrInvalidInput, page+1, served.PageCount)
	}
	newProg := domain.FractionForPage(page, served.PageCount)
	newCompleted := page >= served.PageCount-1
	if completedReq != nil {
		newCompleted = *completedReq
	}
	device := resolveProgressDevice(reqDevice, existing)
	if existing != nil &&
		existing.Completed == newCompleted &&
		locatorValidForAsset(&existing.Locator, served) &&
		existing.Locator.Page != nil &&
		*existing.Locator.Page == page &&
		math.Abs(existing.TotalProgression-newProg) <= 1e-6 &&
		sameOptionalString(existing.Device, device) {
		return existing, false, nil
	}
	digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
	return &domain.ReadingProgress{
		UserID:           userID,
		VolumeID:         volumeID,
		Locator:          domain.NewPageLocator(page, served.PageCount, served.AssetID, digest),
		TotalProgression: newProg,
		Device:           device,
		Source:           source,
		Completed:        newCompleted,
		UpdatedAt:        now,
	}, true, nil
}

func applyTextUpdate(
	userID, volumeID string,
	existing *domain.ReadingProgress,
	files []storage.AuthorizedAssetFile,
	req app.UpdateProgressRequest,
	spineMeta *EPUBSpineMetadata,
	source, reqDevice string,
	now time.Time,
) (*domain.ReadingProgress, bool, error) {
	usable := filterUsableTrackerAssets(files)
	if len(usable) == 0 {
		return nil, false, fmt.Errorf("%w: no usable media asset available for progress update", app.ErrConflict)
	}
	served := usable[0]
	if served.Format != domain.MediaFormatEPUB {
		return nil, false, fmt.Errorf("%w: text locator is only valid for EPUB selected asset", app.ErrConflict)
	}
	idx, total, ok := matchSpineItem(spineMeta, req.Locator.Href)
	if !ok {
		return nil, false, fmt.Errorf("%w: href %q is not in the selected EPUB spine", app.ErrInvalidInput, req.Locator.Href)
	}
	itemProg := req.Locator.Progression
	if itemProg == 0 {
		itemProg = 0 // normalize -0.0
	}
	newProg := domain.FractionForTextPosition(idx, total, itemProg)
	if req.TotalProgressionSet {
		newProg = req.TotalProgression
	}
	if newProg == 0 {
		newProg = 0 // normalize -0.0
	}
	newCompleted := newProg >= 1.0
	if req.Completed != nil {
		newCompleted = *req.Completed
	}
	device := resolveProgressDevice(reqDevice, existing)
	// reading_progress.total_progression is stored as PostgreSQL REAL (float32), while
	// locator.progression lives in JSONB with full float64 precision.
	if existing != nil &&
		existing.Completed == newCompleted &&
		locatorValidForAsset(&existing.Locator, served) &&
		existing.Locator.Href == req.Locator.Href &&
		existing.Locator.Progression != nil &&
		*existing.Locator.Progression == itemProg &&
		sameOptionalString(existing.Locator.CFI, req.Locator.CFI) &&
		float32(existing.TotalProgression) == float32(newProg) &&
		sameOptionalString(existing.Device, device) {
		return existing, false, nil
	}
	digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
	return &domain.ReadingProgress{
		UserID:           userID,
		VolumeID:         volumeID,
		Locator:          domain.NewTextLocator(req.Locator.Href, itemProg, req.Locator.CFI, served.AssetID, digest),
		TotalProgression: newProg,
		Device:           device,
		Source:           source,
		Completed:        newCompleted,
		UpdatedAt:        now,
	}, true, nil
}

func translateProgressToServedAsset(
	totalProgression float64,
	served storage.AuthorizedAssetFile,
	spines map[epubRevisionKey]*EPUBSpineMetadata,
) (domain.Locator, bool) {
	prog := totalProgression
	if !domain.IsValidProgression(prog) {
		prog = 0.0
	}
	digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
	if served.Format == domain.MediaFormatEPUB {
		paths := selectSpinePaths(spines[makeEPUBRevisionKey(served)])
		href, itemProg, ok := domain.TextPositionForFraction(paths, prog)
		if !ok {
			return domain.Locator{}, false
		}
		return domain.NewTextLocator(href, itemProg, nil, served.AssetID, digest), true
	}
	return domain.NewPageLocator(domain.PageForFraction(prog, served.PageCount), served.PageCount, served.AssetID, digest), true
}

func projectProgressForFilesWithSpines(
	rp domain.ReadingProgress,
	files []storage.AuthorizedAssetFile,
	spines map[epubRevisionKey]*EPUBSpineMetadata,
) domain.ReadingProgress {
	out := rp
	out.Locator = domain.CloneLocator(rp.Locator)
	if rp.Device != nil {
		d := *rp.Device
		out.Device = &d
	}
	if usable := filterUsableTrackerAssets(files); len(usable) > 0 {
		served := usable[0]
		if !locatorValidForAsset(&rp.Locator, served) {
			if served.Format == domain.MediaFormatEPUB {
				if translated, ok := translateProgressToServedAsset(rp.TotalProgression, served, spines); ok {
					out.Locator = translated
				} else {
					prog := rp.TotalProgression
					if !domain.IsValidProgression(prog) {
						prog = 0.0
					}
					digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
					out.Locator = domain.Locator{
						Type:        domain.LocatorTypeText,
						AssetID:     served.AssetID,
						AssetDigest: digest,
						Progression: &prog,
					}
				}
			} else {
				digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
				page, _ := domain.ResolvePageProgressForAsset(&rp, served.AssetID, digest, served.PageCount)
				out.Locator = domain.NewPageLocator(page, served.PageCount, served.AssetID, digest)
			}
		}
		return out
	}
	if rp.Locator.Type == domain.LocatorTypeText {
		prog := rp.TotalProgression
		if !domain.IsValidProgression(prog) {
			prog = 0.0
		}
		out.Locator = domain.Locator{
			Type:        domain.LocatorTypeText,
			Progression: &prog,
		}
	} else {
		zero := 0
		out.Locator = domain.Locator{
			Type: domain.LocatorTypePage,
			Page: &zero,
		}
	}
	return out
}

func requireReadingTxRepos(tx storage.Tx) (storage.CatalogueRepository, storage.ReadingProgressRepository, storage.EventRepository, error) {
	if tx == nil {
		return nil, nil, nil, errors.New("transaction cannot be nil")
	}
	catRepo := tx.Catalogue()
	if catRepo == nil {
		return nil, nil, nil, errors.New("transaction missing catalogue repository")
	}
	progRepo := tx.ReadingProgress()
	if progRepo == nil {
		return nil, nil, nil, errors.New("transaction missing reading progress repository")
	}
	eventRepo := tx.Events()
	if eventRepo == nil {
		return nil, nil, nil, errors.New("transaction missing event repository")
	}
	return catRepo, progRepo, eventRepo, nil
}

func trackerBookHasKnownRange(b storage.SeriesTrackerBook) bool {
	return b.ChapterStart != nil && b.ChapterEnd != nil && b.ChapterRangeSource != nil &&
		b.ChapterRangeSource.IsValid() && *b.ChapterStart <= *b.ChapterEnd
}

func trackerBookNumberSortWithBand(b storage.SeriesTrackerBook, numbering domain.SeriesNumberingContext) (float64, string) {
	return domain.ComputeBookNumberSort(
		b.VolumeID,
		b.Kind,
		b.PrimaryPosition,
		b.Number,
		b.ChapterEnd,
		trackerBookHasKnownRange(b),
		b.UnknownRangeRank,
		numbering,
	)
}

func trackerBookNumberSort(b storage.SeriesTrackerBook, numbering domain.SeriesNumberingContext) float64 {
	ns, _ := trackerBookNumberSortWithBand(b, numbering)
	return ns
}

func computeSeriesProgressSummary(books []storage.SeriesTrackerBook, numbering domain.SeriesNumberingContext) app.SeriesProgressSummary {
	summary := app.SeriesProgressSummary{
		HasUnknownRangeVolumes:      numbering.IsMixed && numbering.HasUnknownRangeVolumes,
		UnknownRangeUnrepresentable: numbering.IsMixed && numbering.HasUnknownRangeVolumes && numbering.UnknownRangeUnrepresentable,
	}
	if len(books) == 0 {
		return summary
	}
	sorted := slices.Clone(books)
	slices.SortFunc(sorted, func(a, b storage.SeriesTrackerBook) int {
		if c := cmp.Compare(trackerBookNumberSort(a, numbering), trackerBookNumberSort(b, numbering)); c != 0 {
			return c
		}
		aDone := a.Progress != nil && a.Progress.Completed
		bDone := b.Progress != nil && b.Progress.Completed
		if aDone != bDone {
			if !aDone {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.VolumeID, b.VolumeID)
	})

	summary.MaxNumberSort = trackerBookNumberSort(sorted[0], numbering)
	continuous := true
	for _, b := range sorted {
		ns, band := trackerBookNumberSortWithBand(b, numbering)
		if ns > summary.MaxNumberSort {
			summary.MaxNumberSort = ns
		}
		summary.BooksCount++
		if b.Progress != nil && b.Progress.Completed {
			summary.BooksReadCount++
			if continuous && band != domain.NumberSortBandUnknownRangeUnrepresentable {
				summary.LastReadContinuousNumberSort = ns
			}
			continue
		}
		continuous = false
		if b.Progress != nil {
			summary.BooksInProgressCount++
		} else {
			summary.BooksUnreadCount++
		}
	}
	return summary
}

func isUsableTrackerAsset(f storage.AuthorizedAssetFile) bool {
	return f.IsLocatorEligible()
}

func filterUsableTrackerAssets(files []storage.AuthorizedAssetFile) []storage.AuthorizedAssetFile {
	var usable []storage.AuthorizedAssetFile
	for i := range files {
		if isUsableTrackerAsset(files[i]) {
			usable = append(usable, files[i])
		}
	}
	return usable
}

func locatorMatchesAssetFile(loc *domain.Locator, file storage.AuthorizedAssetFile) bool {
	if loc == nil || file.AssetID == "" {
		return false
	}
	return loc.MatchesAsset(file.AssetID, &domain.AssetDigest{
		Kind:  file.DigestKind,
		Value: file.Digest,
	})
}

func locatorValidForAsset(loc *domain.Locator, file storage.AuthorizedAssetFile) bool {
	if loc == nil || loc.ValidateRecorded() != nil {
		return false
	}
	if !locatorMatchesAssetFile(loc, file) {
		return false
	}
	if file.Format == domain.MediaFormatEPUB {
		return loc.Type == domain.LocatorTypeText
	}
	return loc.Type == domain.LocatorTypePage && loc.Page != nil && *loc.Page >= 0 && *loc.Page < file.PageCount
}

func buildCompletedWatermarkState(existing *domain.ReadingProgress, files []storage.AuthorizedAssetFile, spines map[epubRevisionKey]*EPUBSpineMetadata) (domain.Locator, float64, bool) {
	usable := filterUsableTrackerAssets(files)
	if len(usable) == 0 {
		return domain.Locator{}, 0, false
	}
	served := usable[0]
	if existing != nil && domain.IsValidProgression(existing.TotalProgression) {
		if locatorValidForAsset(&existing.Locator, served) {
			return domain.CloneLocator(existing.Locator), existing.TotalProgression, true
		}
		loc, ok := translateProgressToServedAsset(existing.TotalProgression, served, spines)
		if !ok {
			return domain.Locator{}, 0, false
		}
		return loc, existing.TotalProgression, true
	}
	loc, ok := translateProgressToServedAsset(1.0, served, spines)
	if !ok {
		return domain.Locator{}, 0, false
	}
	return loc, 1.0, true
}
