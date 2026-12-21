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

// GetProgress retrieves the calling principal's reading progress for a visible volume.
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
	var out *app.ReadingProgress
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		catRepo, err := requireCatalogueRepo(tx)
		if err != nil {
			return err
		}
		rp, err := catRepo.GetReadingProgress(ctx, catalogueReadScope(principal), trimmedVolID)
		if err != nil {
			return mapServiceError(err)
		}
		dto := app.ReadingProgressFromDomain(*rp)
		out = &dto
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateProgress is not implemented in M1-T15 Slice 4 (per-book endpoints remain follow-up work).
func (s *ReadingService) UpdateProgress(_ context.Context, _ *domain.Principal, _ app.UpdateProgressRequest) (*app.ReadingProgress, error) {
	return nil, app.ErrNotImplemented
}

// MarkAsRead is not implemented in M1-T15 Slice 4 (per-book endpoints remain follow-up work).
func (s *ReadingService) MarkAsRead(_ context.Context, _ *domain.Principal, _ string) (*app.ReadingProgress, error) {
	return nil, app.ErrNotImplemented
}

// MarkAsUnread is not implemented in M1-T15 Slice 4 (per-book endpoints remain follow-up work).
func (s *ReadingService) MarkAsUnread(_ context.Context, _ *domain.Principal, _ string) error {
	return app.ErrNotImplemented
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
		for _, book := range books {
			if trackerBookNumberSort(book) > req.LastBookNumberSortRead {
				continue
			}
			if book.Progress != nil && book.Progress.Completed {
				continue
			}
			changed, err := s.markTrackerBookCompleted(ctx, catRepo, progRepo, eventRepo, principal.User.ID, scope, book, source, reqDevice, now)
			if err != nil {
				return err
			}
			if changed {
				changedCount++
			}
		}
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
	if err := progRepo.UpsertReadingProgress(ctx, rp); err != nil {
		return false, mapServiceError(err)
	}
	payload := domain.ProgressUpdatedPayloadV1{
		UserID:           rp.UserID,
		VolumeID:         rp.VolumeID,
		Locator:          rp.Locator,
		TotalProgression: rp.TotalProgression,
		Completed:        rp.Completed,
		Source:           rp.Source,
	}
	if _, err := s.outbox.AppendPayload(
		ctx,
		eventRepo,
		domain.EventProgressUpdated,
		domain.EventVersion1,
		domain.AggregateTypeVolume,
		rp.VolumeID,
		payload,
	); err != nil {
		return false, err
	}
	return true, nil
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

func trackerBookNumberSort(b storage.SeriesTrackerBook) float64 {
	if b.PrimaryPosition != nil {
		return *b.PrimaryPosition
	}
	if b.Number != nil {
		return *b.Number
	}
	return 0
}

func computeSeriesProgressSummary(books []storage.SeriesTrackerBook) app.SeriesProgressSummary {
	if len(books) == 0 {
		return app.SeriesProgressSummary{}
	}
	sorted := slices.Clone(books)
	slices.SortFunc(sorted, func(a, b storage.SeriesTrackerBook) int {
		if c := cmp.Compare(trackerBookNumberSort(a), trackerBookNumberSort(b)); c != 0 {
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
		MaxNumberSort: trackerBookNumberSort(sorted[0]),
	}
	continuous := true
	for _, b := range sorted {
		ns := trackerBookNumberSort(b)
		if ns > summary.MaxNumberSort {
			summary.MaxNumberSort = ns
		}
		summary.BooksCount++
		if b.Progress != nil && b.Progress.Completed {
			summary.BooksReadCount++
			if continuous {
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

func isValidProgression(p float64) bool {
	return !math.IsNaN(p) && !math.IsInf(p, 0) && p >= 0.0 && p <= 1.0
}

func pageForFraction(fraction float64, pageCount int) int {
	if pageCount <= 1 || fraction <= 0 {
		return 0
	}
	if fraction >= 1 {
		return pageCount - 1
	}
	p := int(math.Round(fraction * float64(pageCount-1)))
	return min(max(p, 0), pageCount-1)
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

func cloneLocator(l domain.Locator) domain.Locator {
	out := l
	if l.AssetDigest != nil {
		d := *l.AssetDigest
		out.AssetDigest = &d
	}
	if l.Page != nil {
		p := *l.Page
		out.Page = &p
	}
	if l.PageCount != nil {
		pc := *l.PageCount
		out.PageCount = &pc
	}
	if l.Progression != nil {
		prog := *l.Progression
		out.Progression = &prog
	}
	if l.CFI != nil {
		cfi := *l.CFI
		out.CFI = &cfi
	}
	return out
}

func buildCompletedWatermarkState(existing *domain.ReadingProgress, files []storage.AuthorizedAssetFile) (domain.Locator, float64, bool) {
	usable := filterUsableTrackerAssets(files)
	if len(usable) == 0 {
		return domain.Locator{}, 0, false
	}
	served := usable[0]
	if existing != nil && isValidProgression(existing.TotalProgression) {
		if locatorValidForAsset(&existing.Locator, served) {
			return cloneLocator(existing.Locator), existing.TotalProgression, true
		}
		digest := &domain.LocatorDigest{
			Kind:  served.DigestKind,
			Value: served.Digest,
		}
		page := pageForFraction(existing.TotalProgression, served.PageCount)
		return domain.NewPageLocator(page, served.PageCount, served.AssetID, digest), existing.TotalProgression, true
	}
	digest := &domain.LocatorDigest{
		Kind:  served.DigestKind,
		Value: served.Digest,
	}
	return domain.NewPageLocator(served.PageCount-1, served.PageCount, served.AssetID, digest), 1.0, true
}
