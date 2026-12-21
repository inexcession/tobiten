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
	Now func() time.Time
}

// ReadingService implements app.ReadingService over PostgreSQL transactions and the
// transactional domain-event outbox (ADR-0018 S3, S4, KOMGA-ADAPTER §6).
type ReadingService struct {
	tx               storage.Transactor
	readTx           storage.ReadTransactor
	now              func() time.Time
	outbox           *events.Outbox
	onEventsAppended atomic.Pointer[func()]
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
		tx:     tx,
		readTx: readTx,
		now:    nowFn,
		outbox: events.NewOutbox(events.WithClock(nowFn)),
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
	var out *app.ReadingProgress
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo, err := requireCatalogueRepo(tx)
		if err != nil {
			return err
		}
		rp, err := catRepo.GetReadingProgress(ctx, scope, trimmedVolID)
		if err != nil {
			return mapServiceError(err)
		}
		files, err := catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, trimmedVolID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return mapServiceError(err)
		}
		dto := app.ReadingProgressFromDomain(projectProgressForFiles(*rp, files))
		out = &dto
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateProgress records an explicit per-book page or completion-only progress update
// against the currently served usable asset and emits progress.updated in the same transaction
// (ADR-0018 S3, S4, KOMGA-ADAPTER §6).
func (s *ReadingService) UpdateProgress(ctx context.Context, principal *domain.Principal, req app.UpdateProgressRequest) (*app.ReadingProgress, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if err := app.RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return nil, err
	}
	volumeID := strings.TrimSpace(req.VolumeID)
	if volumeID == "" {
		return nil, fmt.Errorf("%w: volume id is required", app.ErrInvalidInput)
	}
	if !domain.IsValidProgression(req.TotalProgression) {
		return nil, fmt.Errorf("%w: total_progression must be between 0 and 1", app.ErrInvalidInput)
	}
	locType := strings.TrimSpace(req.Locator.Type)
	if locType == "" && req.Completed == nil {
		return nil, fmt.Errorf("%w: locator type or completed flag is required", app.ErrInvalidInput)
	}
	if locType != "" && locType != string(domain.LocatorTypePage) {
		return nil, fmt.Errorf("%w: unsupported locator type %q", app.ErrInvalidInput, locType)
	}
	if locType == string(domain.LocatorTypePage) && req.Locator.Page < 0 {
		return nil, fmt.Errorf("%w: page must be >= 0", app.ErrInvalidInput)
	}

	source := strings.TrimSpace(req.Source)
	if source == "" {
		source = "REST"
	}
	reqDevice := strings.TrimSpace(req.Device)
	now := s.now().UTC()
	scope := catalogueReadScope(principal)

	var (
		out     *app.ReadingProgress
		changed bool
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
		var (
			rp      *domain.ReadingProgress
			didEdit bool
		)
		if locType == "" {
			rp, didEdit, err = applyCompletionOnlyUpdate(principal.User.ID, volumeID, existing, files, *req.Completed, source, reqDevice, now)
		} else {
			rp, didEdit, err = applyPageUpdate(principal.User.ID, volumeID, existing, files, req.Locator.Page, req.Completed, source, reqDevice, now)
		}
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
			dto := app.ReadingProgressFromDomain(projectProgressForFiles(*rp, files))
			out = &dto
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if changed {
		s.notifyEventsAppended()
	}
	return out, nil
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
	deleted := false

	err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		catRepo, progRepo, eventRepo, err := requireReadingTxRepos(tx)
		if err != nil {
			return err
		}
		existing, files, err := lockVisibleVolumeForProgress(ctx, catRepo, progRepo, scope, trimmedVolID)
		if err != nil {
			return err
		}
		if existing == nil {
			return nil
		}
		ok, err := progRepo.DeleteReadingProgress(ctx, principal.User.ID, trimmedVolID)
		if err != nil {
			return mapServiceError(err)
		}
		if !ok {
			return nil
		}
		zero := 0
		loc := domain.Locator{Type: domain.LocatorTypePage, Page: &zero}
		if usable := filterUsableTrackerAssets(files); len(usable) > 0 {
			served := usable[0]
			digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
			loc = domain.NewPageLocator(0, served.PageCount, served.AssetID, digest)
		}
		if err := s.appendProgressUpdatedEvent(ctx, eventRepo, domain.ProgressUpdatedPayloadV1{
			UserID:           principal.User.ID,
			VolumeID:         trimmedVolID,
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
	if err != nil {
		return err
	}
	if deleted {
		s.notifyEventsAppended()
	}
	return nil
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
		books, err := catRepo.ListSeriesTrackerBooks(ctx, catalogueReadScope(principal), trimmedSeriesID)
		if err != nil {
			return mapServiceError(err)
		}
		out = computeSeriesProgressSummary(books)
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
	changedCount := 0

	err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		catRepo, progRepo, eventRepo, err := requireReadingTxRepos(tx)
		if err != nil {
			return err
		}
		if err := progRepo.AcquireUserSeriesProgressLock(ctx, principal.User.ID, seriesID); err != nil {
			return mapServiceError(err)
		}
		books, err := catRepo.ListSeriesTrackerBooks(ctx, scope, seriesID)
		if err != nil {
			return mapServiceError(err)
		}
		initialNumbering := resolveSeriesNumbering(books)
		locked, err := lockWatermarkBooks(ctx, progRepo, principal.User.ID, books, initialNumbering, req.LastBookNumberSortRead)
		if err != nil || len(locked) == 0 {
			return err
		}
		// Re-read books after acquiring volume locks so each row reflects committed state
		// and any volume moved out of this series concurrently is excluded.
		books, err = catRepo.ListSeriesTrackerBooks(ctx, scope, seriesID)
		if err != nil {
			return mapServiceError(err)
		}
		lockedNumbering := resolveSeriesNumbering(books)
		n, err := s.applyWatermarkToLockedBooks(ctx, catRepo, progRepo, eventRepo, principal.User.ID, scope, books, lockedNumbering, locked, req.LastBookNumberSortRead, source, reqDevice, now)
		if err != nil {
			return err
		}
		if n > 0 && lockedNumbering.IsMixed && lockedNumbering.HasUnknownRangeVolumes {
			if err := s.appendSeriesRangeAmbiguousEvent(ctx, eventRepo, seriesID, books, lockedNumbering); err != nil {
				return err
			}
		}
		changedCount = n
		return nil
	})
	if err != nil {
		return err
	}
	if changedCount > 0 {
		s.notifyEventsAppended()
	}
	return nil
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
) (int, error) {
	changedCount := 0
	for _, book := range books {
		if !locked[book.VolumeID] || !needsWatermarkCompletion(book, numbering, watermark) {
			continue
		}
		changed, err := s.markTrackerBookCompleted(ctx, catRepo, progRepo, eventRepo, userID, scope, book, source, reqDevice, now)
		if err != nil {
			return 0, err
		}
		if changed {
			changedCount++
		}
	}
	return changedCount, nil
}

func needsWatermarkCompletion(book storage.SeriesTrackerBook, numbering domain.SeriesNumberingContext, watermark float64) bool {
	ns, band := trackerBookNumberSortWithBand(book, numbering)
	// Never auto-complete unknown-range volumes whose band cannot be represented
	// distinctly at Mihon's 3-decimal precision (e.g., chapter at <= 0.001 or > capacity).
	// Per-book PATCH read-progress remains available for explicit individual completion.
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
	catRepo storage.CatalogueRepository,
	progRepo storage.ReadingProgressRepository,
	eventRepo storage.EventRepository,
	userID string,
	scope storage.CatalogueReadScope,
	book storage.SeriesTrackerBook,
	source string,
	reqDevice string,
	now time.Time,
) (bool, error) {
	files, err := catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, book.VolumeID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return false, nil
		}
		return false, mapServiceError(err)
	}
	if len(files) == 0 {
		return false, nil
	}
	loc, totalProgression, ok := buildCompletedWatermarkState(book.Progress, files)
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

func applyCompletionOnlyUpdate(
	userID, volumeID string,
	existing *domain.ReadingProgress,
	files []storage.AuthorizedAssetFile,
	completed bool,
	source, reqDevice string,
	now time.Time,
) (*domain.ReadingProgress, bool, error) {
	if completed {
		if existing != nil && existing.Completed {
			return existing, false, nil
		}
		loc, totalProgression, ok := buildCompletedWatermarkState(existing, files)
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
			digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
			loc = domain.NewPageLocator(domain.PageForFraction(existing.TotalProgression, served.PageCount), served.PageCount, served.AssetID, digest)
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

func projectProgressForFiles(rp domain.ReadingProgress, files []storage.AuthorizedAssetFile) domain.ReadingProgress {
	out := rp
	out.Locator = domain.CloneLocator(rp.Locator)
	if rp.Device != nil {
		d := *rp.Device
		out.Device = &d
	}
	if usable := filterUsableTrackerAssets(files); len(usable) > 0 {
		served := usable[0]
		if !locatorValidForAsset(&rp.Locator, served) {
			digest := &domain.LocatorDigest{Kind: served.DigestKind, Value: served.Digest}
			page, _ := domain.ResolvePageProgressForAsset(&rp, served.AssetID, digest, served.PageCount)
			out.Locator = domain.NewPageLocator(page, served.PageCount, served.AssetID, digest)
		}
		return out
	}
	authorized := false
	for i := range files {
		if files[i].AssetID != "" && files[i].AssetID == rp.Locator.AssetID {
			authorized = true
			break
		}
	}
	if !authorized {
		out.Locator.AssetID = ""
		out.Locator.AssetDigest = nil
		out.Locator.PageCount = nil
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

// resolveSeriesNumbering uses the repository-supplied full authorized primary-member
// context when present (so missing/unusable authorized chapters affect numbering
// identically across catalogue and tracker paths), falling back to computing from
// books for standalone unit-test callers that construct SeriesTrackerBook slices directly.
func resolveSeriesNumbering(books []storage.SeriesTrackerBook) domain.SeriesNumberingContext {
	for i := range books {
		if books[i].HasNumbering {
			return books[i].Numbering
		}
	}
	return computeSeriesNumbering(books)
}

func computeSeriesNumbering(books []storage.SeriesTrackerBook) domain.SeriesNumberingContext {
	type unknownEntry struct {
		id  string
		pos float64
	}
	var (
		isMixed    bool
		minChPos   *float64
		unknowns   []unknownEntry
		unknownIDs []string
	)
	for _, b := range books {
		pos := 0.0
		if b.PrimaryPosition != nil {
			pos = *b.PrimaryPosition
		} else if b.Number != nil {
			pos = *b.Number
		}
		if b.Kind == domain.VolumeKindChapter {
			isMixed = true
			if minChPos == nil || pos < *minChPos {
				cp := pos
				minChPos = &cp
			}
			continue
		}
		if !trackerBookHasKnownRange(b) {
			unknowns = append(unknowns, unknownEntry{id: b.VolumeID, pos: pos})
			unknownIDs = append(unknownIDs, b.VolumeID)
		}
	}
	if !isMixed {
		return domain.SeriesNumberingContext{}
	}
	slices.SortFunc(unknowns, func(a, b unknownEntry) int {
		if c := cmp.Compare(a.pos, b.pos); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	ranks := make(map[string]int, len(unknowns))
	for i, u := range unknowns {
		ranks[u.id] = i + 1
	}
	slices.Sort(unknownIDs)
	capacity := domain.UnknownRangeBandCapacity(minChPos)
	return domain.SeriesNumberingContext{
		IsMixed:                     true,
		MinChapterPosition:          minChPos,
		HasUnknownRangeVolumes:      len(unknowns) > 0,
		UnknownRangeCount:           len(unknowns),
		BandCapacity:                capacity,
		UnknownRangeUnrepresentable: len(unknowns) > 0 && (capacity <= 0 || len(unknowns) > capacity),
		UnknownRangeRanks:           ranks,
		UnknownRangeVolumeIDs:       unknownIDs,
	}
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

func computeSeriesProgressSummary(books []storage.SeriesTrackerBook) app.SeriesProgressSummary {
	if len(books) == 0 {
		return app.SeriesProgressSummary{}
	}
	numbering := resolveSeriesNumbering(books)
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

	summary := app.SeriesProgressSummary{
		MaxNumberSort:               trackerBookNumberSort(sorted[0], numbering),
		HasUnknownRangeVolumes:      numbering.IsMixed && numbering.HasUnknownRangeVolumes,
		UnknownRangeUnrepresentable: numbering.IsMixed && numbering.HasUnknownRangeVolumes && numbering.UnknownRangeUnrepresentable,
	}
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
	if f.PageCount <= 0 {
		return false
	}
	digest := domain.LocatorDigest{
		Kind:  f.DigestKind,
		Value: f.Digest,
	}
	return digest.Validate() == nil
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
	if loc.Type == domain.LocatorTypePage && loc.Page != nil && *loc.Page >= file.PageCount {
		return false
	}
	return true
}

func buildCompletedWatermarkState(existing *domain.ReadingProgress, files []storage.AuthorizedAssetFile) (domain.Locator, float64, bool) {
	usable := filterUsableTrackerAssets(files)
	if len(usable) == 0 {
		return domain.Locator{}, 0, false
	}
	served := usable[0]
	if existing != nil && domain.IsValidProgression(existing.TotalProgression) {
		if locatorValidForAsset(&existing.Locator, served) {
			return domain.CloneLocator(existing.Locator), existing.TotalProgression, true
		}
		digest := &domain.LocatorDigest{
			Kind:  served.DigestKind,
			Value: served.Digest,
		}
		page := domain.PageForFraction(existing.TotalProgression, served.PageCount)
		return domain.NewPageLocator(page, served.PageCount, served.AssetID, digest), existing.TotalProgression, true
	}
	digest := &domain.LocatorDigest{
		Kind:  served.DigestKind,
		Value: served.Digest,
	}
	return domain.NewPageLocator(served.PageCount-1, served.PageCount, served.AssetID, digest), 1.0, true
}
