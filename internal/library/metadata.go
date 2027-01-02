package library

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ app.MetadataService = (*MetadataService)(nil)

// MetadataServiceOptions configures optional dependencies on MetadataService.
type MetadataServiceOptions struct {
	Now func() time.Time
}

// MetadataService implements app.MetadataService over transactional PostgreSQL
// repositories, enforcing permissions, repository label visibility, revision
// preconditions, field locks, and atomic domain-event publication (M2-T4.4, T4.5).
type MetadataService struct {
	tx               storage.Transactor
	readTx           storage.ReadTransactor
	now              func() time.Time
	outbox           *events.Outbox
	onEventsAppended atomic.Pointer[func()]
}

// NewMetadataService constructs a MetadataService backed by tx and readTx.
func NewMetadataService(tx storage.Transactor, readTx storage.ReadTransactor, opts MetadataServiceOptions) (*MetadataService, error) {
	if tx == nil {
		return nil, errors.New("metadata service transactor cannot be nil")
	}
	if readTx == nil {
		return nil, errors.New("metadata service read transactor cannot be nil")
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &MetadataService{
		tx:     tx,
		readTx: readTx,
		now:    nowFn,
		outbox: events.NewOutbox(events.WithClock(nowFn)),
	}, nil
}

// SetOnEventsAppended registers an optional callback invoked after a committed metadata
// edit appends an outbox event so the dispatcher wakes promptly.
func (s *MetadataService) SetOnEventsAppended(fn func()) {
	if s == nil {
		return
	}
	if fn == nil {
		s.onEventsAppended.Store(nil)
		return
	}
	s.onEventsAppended.Store(&fn)
}

func (s *MetadataService) notifyEventsAppended() {
	if s == nil {
		return
	}
	if fnPtr := s.onEventsAppended.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)()
	}
}

func getMetadataSnapshot[RecT any, SnapT any](
	ctx context.Context,
	s *MetadataService,
	principal *domain.Principal,
	id, idLabel string,
	fetch func(storage.MetadataRepository, storage.CatalogueReadScope, string) (*RecT, error),
	project func(RecT) (SnapT, error),
) (*SnapT, error) {
	if err := validateReadPrincipal(principal); err != nil {
		return nil, err
	}
	if err := app.RequirePermission(principal, domain.PermissionLibraryRead); err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: %s is required", app.ErrInvalidInput, idLabel)
	}
	var out *SnapT
	err := s.readTx.WithRepeatableReadTx(ctx, func(tx storage.ReadTx) error {
		repo, err := requireMetadataRepo(tx.Metadata())
		if err != nil {
			return err
		}
		rec, err := fetch(repo, catalogueReadScope(principal), trimmed)
		if err != nil {
			return mapServiceError(err)
		}
		snap, err := project(*rec)
		if err != nil {
			return err
		}
		out = &snap
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// GetSeriesMetadata returns the authorized metadata snapshot and opaque revision for seriesID.
func (s *MetadataService) GetSeriesMetadata(ctx context.Context, principal *domain.Principal, seriesID string) (*app.SeriesMetadataSnapshot, error) {
	return getMetadataSnapshot(ctx, s, principal, seriesID, "series id",
		func(repo storage.MetadataRepository, scope storage.CatalogueReadScope, id string) (*storage.SeriesMetadataRecord, error) {
			return repo.GetSeriesMetadata(ctx, scope, id)
		},
		buildSeriesMetadataSnapshot,
	)
}

// GetVolumeMetadata returns the authorized metadata snapshot and opaque revision for volumeID.
func (s *MetadataService) GetVolumeMetadata(ctx context.Context, principal *domain.Principal, volumeID string) (*app.VolumeMetadataSnapshot, error) {
	return getMetadataSnapshot(ctx, s, principal, volumeID, "volume id",
		func(repo storage.MetadataRepository, scope storage.CatalogueReadScope, id string) (*storage.VolumeMetadataRecord, error) {
			return repo.GetVolumeMetadata(ctx, scope, id)
		},
		buildVolumeMetadataSnapshot,
	)
}

func (s *MetadataService) prepareUpdate(principal *domain.Principal, id, idLabel, revision string) (string, error) {
	if err := validateEditPrincipal(principal); err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return "", fmt.Errorf("%w: %s is required", app.ErrInvalidInput, idLabel)
	}
	if strings.TrimSpace(revision) == "" {
		return "", fmt.Errorf("%w: revision is required", app.ErrInvalidInput)
	}
	return trimmed, nil
}

func (s *MetadataService) updateSeriesInTx(
	ctx context.Context,
	tx storage.Tx,
	scope storage.CatalogueReadScope,
	id string,
	req app.UpdateSeriesMetadataRequest,
) (*app.SeriesMetadataSnapshot, bool, error) {
	metaRepo, err := requireMetadataRepo(tx.Metadata())
	if err != nil {
		return nil, false, err
	}
	rec, err := metaRepo.GetSeriesMetadataForUpdate(ctx, scope, id)
	if err != nil {
		return nil, false, mapServiceError(err)
	}
	currentRev, err := computeSeriesMetadataRevision(*rec)
	if err != nil {
		return nil, false, err
	}
	if currentRev != req.Revision {
		return nil, false, app.ErrConflict
	}
	updated, targetCredits, seriesChanged, creditsChanged, err := applySeriesMetadataPatch(ctx, tx, *rec, req)
	if err != nil {
		return nil, false, err
	}
	if !seriesChanged && !creditsChanged {
		snap, err := buildSeriesMetadataSnapshot(*rec)
		return &snap, false, err
	}
	updated.UpdatedAt = s.now().UTC()
	if err := tx.CatalogueWrites().UpdateSeriesMetadata(ctx, &updated); err != nil {
		return nil, false, mapServiceError(err)
	}
	if creditsChanged {
		if err := tx.Credits().SetSeriesCredits(ctx, updated.ID, targetCredits); err != nil {
			return nil, false, mapServiceError(err)
		}
	}
	payload := domain.SeriesEventPayloadV1{SeriesID: updated.ID, LibraryID: updated.LibraryID}
	if _, err := s.outbox.AppendPayload(ctx, tx.Events(), domain.EventSeriesMetadataChanged, domain.EventVersion1, domain.AggregateTypeSeries, updated.ID, payload); err != nil {
		return nil, false, err
	}
	reloaded, err := metaRepo.GetSeriesMetadata(ctx, scope, updated.ID)
	if err != nil {
		return nil, false, mapServiceError(err)
	}
	snap, err := buildSeriesMetadataSnapshot(*reloaded)
	return &snap, true, err
}

func runMetadataUpdate[SnapT any](
	ctx context.Context,
	s *MetadataService,
	principal *domain.Principal,
	id, idLabel, revision string,
	validate func() error,
	exec func(storage.Tx, storage.CatalogueReadScope, string) (*SnapT, bool, error),
) (*SnapT, error) {
	trimmed, err := s.prepareUpdate(principal, id, idLabel, revision)
	if err != nil {
		return nil, err
	}
	if err := validate(); err != nil {
		return nil, err
	}
	var (
		out     *SnapT
		changed bool
	)
	if err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		var txErr error
		out, changed, txErr = exec(tx, catalogueReadScope(principal), trimmed)
		return txErr
	}); err != nil {
		return nil, err
	}
	if changed {
		s.notifyEventsAppended()
	}
	return out, nil
}

// UpdateSeriesMetadata applies a revision-guarded, lock-aware metadata patch to seriesID
// and appends series.metadata_changed V1 in the same transaction when state changes.
func (s *MetadataService) UpdateSeriesMetadata(
	ctx context.Context,
	principal *domain.Principal,
	seriesID string,
	req app.UpdateSeriesMetadataRequest,
) (*app.SeriesMetadataSnapshot, error) {
	return runMetadataUpdate(ctx, s, principal, seriesID, "series id", req.Revision,
		func() error { return validateSeriesMetadataRequest(req) },
		func(tx storage.Tx, scope storage.CatalogueReadScope, id string) (*app.SeriesMetadataSnapshot, bool, error) {
			return s.updateSeriesInTx(ctx, tx, scope, id, req)
		},
	)
}

func (s *MetadataService) updateVolumeInTx(
	ctx context.Context,
	tx storage.Tx,
	scope storage.CatalogueReadScope,
	id string,
	req app.UpdateVolumeMetadataRequest,
) (*app.VolumeMetadataSnapshot, bool, error) {
	metaRepo, err := requireMetadataRepo(tx.Metadata())
	if err != nil {
		return nil, false, err
	}
	rec, err := metaRepo.GetVolumeMetadataForUpdate(ctx, scope, id)
	if err != nil {
		return nil, false, mapServiceError(err)
	}
	currentRev, err := computeVolumeMetadataRevision(*rec)
	if err != nil {
		return nil, false, err
	}
	if currentRev != req.Revision {
		return nil, false, app.ErrConflict
	}
	updated, targetCredits, targetMemberships, volChanged, creditsChanged, membershipsChanged, err := applyVolumeMetadataPatch(ctx, tx, scope, *rec, req)
	if err != nil {
		return nil, false, err
	}
	if !volChanged && !creditsChanged && !membershipsChanged {
		snap, err := buildVolumeMetadataSnapshot(*rec)
		return &snap, false, err
	}
	updated.UpdatedAt = s.now().UTC()
	if err := tx.CatalogueWrites().UpdateVolume(ctx, &updated); err != nil {
		return nil, false, mapServiceError(err)
	}
	if creditsChanged {
		if err := tx.Credits().SetVolumeCredits(ctx, updated.ID, targetCredits); err != nil {
			return nil, false, mapServiceError(err)
		}
	}
	if membershipsChanged {
		if rec.HasHiddenMemberships {
			return nil, false, app.ErrNotFound
		}
		if err := tx.SeriesMemberships().SetVolumeMemberships(ctx, updated.ID, targetMemberships); err != nil {
			return nil, false, mapServiceError(err)
		}
	}
	primarySeriesID := findPrimarySeriesIDPtr(rec.Memberships)
	if membershipsChanged {
		primarySeriesID = findPrimarySeriesIDPtr(targetMemberships)
	}
	payload := domain.VolumeEventPayloadV1{VolumeID: updated.ID, LibraryID: updated.LibraryID, SeriesID: primarySeriesID}
	if _, err := s.outbox.AppendPayload(ctx, tx.Events(), domain.EventVolumeMetadataChanged, domain.EventVersion1, domain.AggregateTypeVolume, updated.ID, payload); err != nil {
		return nil, false, err
	}
	reloaded, err := metaRepo.GetVolumeMetadata(ctx, scope, updated.ID)
	if err != nil {
		return nil, false, mapServiceError(err)
	}
	snap, err := buildVolumeMetadataSnapshot(*reloaded)
	return &snap, true, err
}

// UpdateVolumeMetadata applies a revision-guarded, lock-aware metadata patch to volumeID
// (preserving D9 chapter range columns untouched) and appends volume.metadata_changed V1
// in the same transaction when state changes.
func (s *MetadataService) UpdateVolumeMetadata(
	ctx context.Context,
	principal *domain.Principal,
	volumeID string,
	req app.UpdateVolumeMetadataRequest,
) (*app.VolumeMetadataSnapshot, error) {
	return runMetadataUpdate(ctx, s, principal, volumeID, "volume id", req.Revision,
		func() error { return validateVolumeMetadataRequest(req) },
		func(tx storage.Tx, scope storage.CatalogueReadScope, id string) (*app.VolumeMetadataSnapshot, bool, error) {
			return s.updateVolumeInTx(ctx, tx, scope, id, req)
		},
	)
}

func validateEditPrincipal(principal *domain.Principal) error {
	if err := validateReadPrincipal(principal); err != nil {
		return err
	}
	return app.RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionMetadataEdit)
}

func requireMetadataRepo(repo storage.MetadataRepository) (storage.MetadataRepository, error) {
	if repo == nil {
		return nil, errors.New("transaction missing metadata repository")
	}
	return repo, nil
}

func validateSeriesMetadataRequest(req app.UpdateSeriesMetadataRequest) error {
	if err := validateRequiredTrimmedString(req.Title, "title"); err != nil {
		return err
	}
	if err := validateRequiredTrimmedString(req.TitleSort, "title_sort"); err != nil {
		return err
	}
	for _, field := range []struct {
		name string
		opt  app.Optional[string]
	}{
		{"language", req.Language},
		{"original_title", req.OriginalTitle},
		{"romaji_title", req.RomajiTitle},
		{"franchise", req.Franchise},
		{"edition_name", req.EditionName},
		{"publisher", req.Publisher},
		{"imprint", req.Imprint},
		{"summary", req.Summary},
		{"age_rating", req.AgeRating},
	} {
		if err := validateOptionalNullableString(field.opt, field.name); err != nil {
			return err
		}
	}
	if req.Status.Set {
		if req.Status.Null {
			return fmt.Errorf("%w: status cannot be null", app.ErrInvalidInput)
		}
		if !app.IsValidSeriesStatus(domain.SeriesStatus(req.Status.Value)) {
			return fmt.Errorf("%w: invalid series status %q", app.ErrInvalidInput, req.Status.Value)
		}
	}
	if err := validateOptionalStringSlice(req.Genres, "genres"); err != nil {
		return err
	}
	if err := validateOptionalStringSlice(req.Tags, "tags"); err != nil {
		return err
	}
	if req.TotalVolumes.Set && !req.TotalVolumes.Null && (req.TotalVolumes.Value < 0 || req.TotalVolumes.Value > math.MaxInt32) {
		return fmt.Errorf("%w: total_volumes must be between 0 and %d", app.ErrInvalidInput, math.MaxInt32)
	}
	if req.ReleaseYear.Set && !req.ReleaseYear.Null && (req.ReleaseYear.Value < 1 || req.ReleaseYear.Value > 9999) {
		return fmt.Errorf("%w: release_year must be between 1 and 9999", app.ErrInvalidInput)
	}
	if err := validateOptionalExternalIDs(req.ExternalIDs); err != nil {
		return err
	}
	patchedRoles, err := validateCreditPatches(req.Credits)
	if err != nil {
		return err
	}
	if err := validateLockMap(req.LockedFields, app.IsValidSeriesMetadataLockKey); err != nil {
		return err
	}
	return checkSeriesLockConflicts(req, patchedRoles)
}

func validateVolumeMetadataRequest(req app.UpdateVolumeMetadataRequest) error {
	if err := validateOptionalNullableString(req.Title, "title"); err != nil {
		return err
	}
	if err := validateOptionalNullableString(req.Summary, "summary"); err != nil {
		return err
	}
	if req.Number.Set && !req.Number.Null && (math.IsNaN(req.Number.Value) || math.IsInf(req.Number.Value, 0)) {
		return fmt.Errorf("%w: number must be finite", app.ErrInvalidInput)
	}
	if req.ReleaseDate.Set && !req.ReleaseDate.Null {
		if _, err := parseStrictISODate(req.ReleaseDate.Value); err != nil {
			return err
		}
	}
	if err := validateOptionalExternalIDs(req.ExternalIDs); err != nil {
		return err
	}
	patchedRoles, err := validateCreditPatches(req.Credits)
	if err != nil {
		return err
	}
	if err := validateMembershipPatch(req.Memberships); err != nil {
		return err
	}
	if err := validateLockMap(req.LockedFields, app.IsValidVolumeMetadataLockKey); err != nil {
		return err
	}
	return checkVolumeLockConflicts(req, patchedRoles)
}

func validateOptionalNullableString(opt app.Optional[string], name string) error {
	if !opt.Set || opt.Null {
		return nil
	}
	if strings.TrimSpace(opt.Value) == "" {
		return fmt.Errorf("%w: %s cannot be empty; use null to clear", app.ErrInvalidInput, name)
	}
	return nil
}

func validateOptionalStringSlice(opt app.Optional[[]string], name string) error {
	if !opt.Set {
		return nil
	}
	if opt.Null || opt.Value == nil {
		return fmt.Errorf("%w: %s cannot be null", app.ErrInvalidInput, name)
	}
	for _, elem := range opt.Value {
		if strings.TrimSpace(elem) == "" {
			return fmt.Errorf("%w: %s element cannot be empty", app.ErrInvalidInput, name)
		}
	}
	return nil
}

func validateRequiredTrimmedString(opt app.Optional[string], name string) error {
	if !opt.Set {
		return nil
	}
	if opt.Null || strings.TrimSpace(opt.Value) == "" {
		return fmt.Errorf("%w: %s cannot be null or empty", app.ErrInvalidInput, name)
	}
	return nil
}

func parseStrictISODate(raw string) (time.Time, error) {
	if len(raw) != len(time.DateOnly) {
		return time.Time{}, fmt.Errorf("%w: release_date must use YYYY-MM-DD", app.ErrInvalidInput)
	}
	d, err := time.Parse(time.DateOnly, raw)
	if err != nil || d.Format(time.DateOnly) != raw {
		return time.Time{}, fmt.Errorf("%w: invalid release_date %q", app.ErrInvalidInput, raw)
	}
	return time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC), nil
}

func validateOptionalExternalIDs(opt app.Optional[map[string]any]) error {
	if !opt.Set {
		return nil
	}
	if opt.Null || opt.Value == nil {
		return fmt.Errorf("%w: external_ids cannot be null", app.ErrInvalidInput)
	}
	seenKeys := make(map[string]struct{}, len(opt.Value))
	for k, v := range opt.Value {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			return fmt.Errorf("%w: external_ids key cannot be empty", app.ErrInvalidInput)
		}
		if _, dup := seenKeys[trimmedKey]; dup {
			return fmt.Errorf("%w: duplicate trimmed external_ids key %q", app.ErrInvalidInput, trimmedKey)
		}
		seenKeys[trimmedKey] = struct{}{}
		if !isValidExternalIDValue(v) {
			return fmt.Errorf("%w: external_ids value for %q must be a non-empty string or finite number", app.ErrInvalidInput, k)
		}
	}
	return nil
}

func isValidExternalIDValue(v any) bool {
	switch val := v.(type) {
	case string:
		return strings.TrimSpace(val) != ""
	case json.Number:
		f, err := val.Float64()
		return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case float64:
		return !math.IsNaN(val) && !math.IsInf(val, 0)
	case float32:
		return !math.IsNaN(float64(val)) && !math.IsInf(float64(val), 0)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	default:
		return false
	}
}

func validateCreditPatches(opt app.Optional[[]app.CreditRolePatch]) (map[domain.CreditRole]bool, error) {
	if !opt.Set {
		return nil, nil
	}
	if opt.Null || opt.Value == nil {
		return nil, fmt.Errorf("%w: credits cannot be null", app.ErrInvalidInput)
	}
	seen := make(map[domain.CreditRole]bool, len(opt.Value))
	for _, patch := range opt.Value {
		role := domain.CreditRole(patch.Role)
		if !role.IsValid() {
			return nil, fmt.Errorf("%w: invalid credit role %q", app.ErrInvalidInput, patch.Role)
		}
		if seen[role] {
			return nil, fmt.Errorf("%w: duplicate credit role patch %q", app.ErrInvalidInput, patch.Role)
		}
		seen[role] = true
		if patch.Items == nil {
			return nil, fmt.Errorf("%w: credit role %q items cannot be null", app.ErrInvalidInput, patch.Role)
		}
		for _, item := range patch.Items {
			hasID := item.PersonID != nil
			hasName := item.Name != nil
			if hasID == hasName {
				return nil, fmt.Errorf("%w: credit item must specify exactly one of person_id or name", app.ErrInvalidInput)
			}
			if hasID && strings.TrimSpace(*item.PersonID) == "" {
				return nil, fmt.Errorf("%w: credit person_id cannot be empty", app.ErrInvalidInput)
			}
			if hasName && strings.TrimSpace(*item.Name) == "" {
				return nil, fmt.Errorf("%w: credit name cannot be empty", app.ErrInvalidInput)
			}
		}
	}
	return seen, nil
}

func validateMembershipPatch(opt app.Optional[[]app.VolumeMembershipInput]) error {
	if !opt.Set {
		return nil
	}
	if opt.Null || opt.Value == nil {
		return fmt.Errorf("%w: memberships cannot be null", app.ErrInvalidInput)
	}
	if len(opt.Value) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(opt.Value))
	primaries := 0
	for _, m := range opt.Value {
		sid := strings.TrimSpace(m.SeriesID)
		if sid == "" {
			return fmt.Errorf("%w: membership series_id cannot be empty", app.ErrInvalidInput)
		}
		if _, dup := seen[sid]; dup {
			return fmt.Errorf("%w: duplicate membership series_id %q", app.ErrInvalidInput, sid)
		}
		seen[sid] = struct{}{}
		if !domain.MembershipKind(m.Kind).IsValid() {
			return fmt.Errorf("%w: invalid membership kind %q", app.ErrInvalidInput, m.Kind)
		}
		if m.Position != nil && (math.IsNaN(*m.Position) || math.IsInf(*m.Position, 0)) {
			return fmt.Errorf("%w: membership position must be finite", app.ErrInvalidInput)
		}
		if m.IsPrimary {
			primaries++
		}
	}
	if primaries != 1 {
		return fmt.Errorf("%w: non-empty memberships must contain exactly one primary", app.ErrInvalidInput)
	}
	return nil
}

func validateLockMap(opt app.Optional[map[string]bool], isValidKey func(string) bool) error {
	if !opt.Set {
		return nil
	}
	if opt.Null || opt.Value == nil {
		return fmt.Errorf("%w: locked_fields cannot be null", app.ErrInvalidInput)
	}
	for k := range opt.Value {
		if !isValidKey(k) {
			return fmt.Errorf("%w: invalid lock key %q", app.ErrInvalidInput, k)
		}
	}
	return nil
}

func checkSeriesLockConflicts(req app.UpdateSeriesMetadataRequest, patchedRoles map[domain.CreditRole]bool) error {
	if !req.LockedFields.Set {
		return nil
	}
	locks := req.LockedFields.Value
	editedFields := []struct {
		key string
		set bool
	}{
		{app.LockKeyTitle, req.Title.Set},
		{app.LockKeyTitleSort, req.TitleSort.Set},
		{app.LockKeyLanguage, req.Language.Set},
		{app.LockKeyOriginal, req.OriginalTitle.Set},
		{app.LockKeyRomaji, req.RomajiTitle.Set},
		{app.LockKeyFranchise, req.Franchise.Set},
		{app.LockKeyEditionName, req.EditionName.Set},
		{app.LockKeyPublisher, req.Publisher.Set},
		{app.LockKeyImprint, req.Imprint.Set},
		{app.LockKeyStatus, req.Status.Set},
		{app.LockKeySummary, req.Summary.Set},
		{app.LockKeyAgeRating, req.AgeRating.Set},
		{app.LockKeyGenres, req.Genres.Set},
		{app.LockKeyTags, req.Tags.Set},
		{app.LockKeyTotalVolumes, req.TotalVolumes.Set},
		{app.LockKeyReleaseYear, req.ReleaseYear.Set},
		{app.LockKeyExternalIDs, req.ExternalIDs.Set},
	}
	for _, ef := range editedFields {
		if locked, ok := locks[ef.key]; ok && !locked && ef.set {
			return fmt.Errorf("%w: cannot edit and unlock %q in the same request", app.ErrInvalidInput, ef.key)
		}
	}
	return checkCreditLockConflicts(locks, patchedRoles)
}

func checkVolumeLockConflicts(req app.UpdateVolumeMetadataRequest, patchedRoles map[domain.CreditRole]bool) error {
	if !req.LockedFields.Set {
		return nil
	}
	locks := req.LockedFields.Value
	editedFields := []struct {
		key string
		set bool
	}{
		{app.LockKeyTitle, req.Title.Set},
		{app.LockKeyNumber, req.Number.Set},
		{app.LockKeySummary, req.Summary.Set},
		{app.LockKeyReleaseDate, req.ReleaseDate.Set},
		{app.LockKeyExternalIDs, req.ExternalIDs.Set},
		{app.LockKeyMemberships, req.Memberships.Set},
	}
	for _, ef := range editedFields {
		if locked, ok := locks[ef.key]; ok && !locked && ef.set {
			return fmt.Errorf("%w: cannot edit and unlock %q in the same request", app.ErrInvalidInput, ef.key)
		}
	}
	return checkCreditLockConflicts(locks, patchedRoles)
}

func checkCreditLockConflicts(locks map[string]bool, patchedRoles map[domain.CreditRole]bool) error {
	parentVal, hasParent := locks[app.LockKeyCredits]
	for k, v := range locks {
		if strings.HasPrefix(k, app.LockKeyCredits+".") && hasParent && parentVal != v {
			return fmt.Errorf("%w: conflicting lock states for %q (%t) and %q (%t)", app.ErrInvalidInput, app.LockKeyCredits, parentVal, k, v)
		}
	}
	for role := range patchedRoles {
		roleKey := app.CreditRoleLockKey(role)
		if locked, ok := locks[roleKey]; ok && !locked {
			return fmt.Errorf("%w: cannot edit and unlock %q in the same request", app.ErrInvalidInput, roleKey)
		}
		if hasParent && !parentVal {
			return fmt.Errorf("%w: cannot edit role %q while unlocking %q", app.ErrInvalidInput, role, app.LockKeyCredits)
		}
	}
	return nil
}

func applySeriesMetadataPatch(
	ctx context.Context,
	tx storage.Tx,
	rec storage.SeriesMetadataRecord,
	req app.UpdateSeriesMetadataRequest,
) (domain.Series, []domain.Credit, bool, bool, error) {
	ser := cloneSeries(rec.Series)
	locks := cloneCanonicalLocks(ser.LockedFields)

	applyRequiredString := func(opt app.Optional[string], key string, dst *string) {
		if opt.Set {
			*dst = strings.TrimSpace(opt.Value)
			locks[key] = true
		}
	}
	applyNullableString := func(opt app.Optional[string], key string, dst **string) {
		if !opt.Set {
			return
		}
		if opt.Null {
			*dst = nil
		} else {
			*dst = optTrimmedString(opt.Value)
		}
		locks[key] = true
	}

	if req.Title.Set {
		ser.Title = strings.TrimSpace(req.Title.Value)
		locks[app.LockKeyTitle] = true
	}
	applyRequiredString(req.TitleSort, app.LockKeyTitleSort, &ser.TitleSort)
	applyNullableString(req.Language, app.LockKeyLanguage, &ser.Language)
	applyNullableString(req.OriginalTitle, app.LockKeyOriginal, &ser.OriginalTitle)
	applyNullableString(req.RomajiTitle, app.LockKeyRomaji, &ser.RomajiTitle)
	applyNullableString(req.Franchise, app.LockKeyFranchise, &ser.Franchise)
	applyNullableString(req.EditionName, app.LockKeyEditionName, &ser.EditionName)
	applyNullableString(req.Publisher, app.LockKeyPublisher, &ser.Publisher)
	applyNullableString(req.Imprint, app.LockKeyImprint, &ser.Imprint)
	applyNullableString(req.Summary, app.LockKeySummary, &ser.Summary)
	applyNullableString(req.AgeRating, app.LockKeyAgeRating, &ser.AgeRating)
	if req.Status.Set {
		ser.Status = domain.SeriesStatus(req.Status.Value)
		locks[app.LockKeyStatus] = true
	}
	if req.Genres.Set {
		ser.Genres = trimDedupStringSlice(req.Genres.Value)
		locks[app.LockKeyGenres] = true
	}
	if req.Tags.Set {
		ser.Tags = trimDedupStringSlice(req.Tags.Value)
		locks[app.LockKeyTags] = true
	}
	if req.TotalVolumes.Set {
		if req.TotalVolumes.Null {
			ser.TotalVolumes = nil
		} else {
			tv := req.TotalVolumes.Value
			ser.TotalVolumes = &tv
		}
		locks[app.LockKeyTotalVolumes] = true
	}
	if req.ReleaseYear.Set {
		if req.ReleaseYear.Null {
			ser.ReleaseYear = nil
		} else {
			ry := req.ReleaseYear.Value
			ser.ReleaseYear = &ry
		}
		locks[app.LockKeyReleaseYear] = true
	}
	if req.ExternalIDs.Set {
		ser.ExternalIDs = cloneExternalIDs(req.ExternalIDs.Value)
		locks[app.LockKeyExternalIDs] = true
	}

	existingCredits := extractCredits(rec.Credits)
	targetCredits, err := applyCreditsPatch(ctx, tx, &ser.ID, nil, existingCredits, req.Credits, locks)
	if err != nil {
		return domain.Series{}, nil, false, false, err
	}
	applyExplicitLocks(req.LockedFields, locks, targetCredits)

	// Recompute title_sort from final inputs whenever title_sort was not explicitly
	// supplied and neither title_sort nor the whole row is locked (ADR-0007, T17.1).
	if !req.TitleSort.Set && !sortkey.IsTitleSortLocked(locks) {
		if derived := sortkey.SeriesTitleSort(seriesSortInput(ser)); derived != "" {
			ser.TitleSort = derived
		}
	}

	ser.LockedFields = locks
	seriesEqual, err := seriesMetadataEqual(rec.Series, ser)
	if err != nil {
		return domain.Series{}, nil, false, false, err
	}
	creditsChanged := !creditSlicesEqual(existingCredits, targetCredits)
	return ser, targetCredits, !seriesEqual, creditsChanged, nil
}

func applyVolumeScalars(vol *domain.Volume, req app.UpdateVolumeMetadataRequest, locks domain.FieldLocks) error {
	if req.Title.Set {
		vol.Title = nil
		if !req.Title.Null {
			vol.Title = optTrimmedString(req.Title.Value)
		}
		locks[app.LockKeyTitle] = true
	}
	if req.Number.Set {
		vol.Number = nil
		if !req.Number.Null {
			n := normalizeZero(req.Number.Value)
			vol.Number = &n
		}
		locks[app.LockKeyNumber] = true
	}
	if req.Summary.Set {
		vol.Summary = nil
		if !req.Summary.Null {
			vol.Summary = optTrimmedString(req.Summary.Value)
		}
		locks[app.LockKeySummary] = true
	}
	if req.ReleaseDate.Set {
		if req.ReleaseDate.Null {
			vol.ReleaseDate = nil
		} else {
			d, err := parseStrictISODate(req.ReleaseDate.Value)
			if err != nil {
				return err
			}
			vol.ReleaseDate = &d
		}
		locks[app.LockKeyReleaseDate] = true
	}
	if req.ExternalIDs.Set {
		vol.ExternalIDs = cloneExternalIDs(req.ExternalIDs.Value)
		locks[app.LockKeyExternalIDs] = true
	}
	return nil
}

func applyVolumeMetadataPatch(
	ctx context.Context,
	tx storage.Tx,
	scope storage.CatalogueReadScope,
	rec storage.VolumeMetadataRecord,
	req app.UpdateVolumeMetadataRequest,
) (domain.Volume, []domain.Credit, []domain.SeriesMembership, bool, bool, bool, error) {
	vol := cloneVolume(rec.Volume)
	locks := cloneCanonicalLocks(vol.LockedFields)

	if err := applyVolumeScalars(&vol, req, locks); err != nil {
		return domain.Volume{}, nil, nil, false, false, false, err
	}

	existingCredits := extractCredits(rec.Credits)
	targetCredits, err := applyCreditsPatch(ctx, tx, nil, &vol.ID, existingCredits, req.Credits, locks)
	if err != nil {
		return domain.Volume{}, nil, nil, false, false, false, err
	}

	targetMemberships := cloneMemberships(rec.Memberships)
	if req.Memberships.Set {
		targetMemberships, err = applyMembershipsPatch(ctx, tx, scope, rec, req.Memberships.Value)
		if err != nil {
			return domain.Volume{}, nil, nil, false, false, false, err
		}
		locks[app.LockKeyMemberships] = true
	}

	membershipLockValue, membershipLockRequested := false, false
	if req.LockedFields.Set {
		membershipLockValue, membershipLockRequested = req.LockedFields.Value[app.LockKeyMemberships]
	}
	if membershipLockRequested && !req.Memberships.Set {
		if _, err := verifyFullMembershipVisibility(ctx, tx, scope, rec, nil); err != nil {
			return domain.Volume{}, nil, nil, false, false, false, err
		}
	}

	applyExplicitLocks(req.LockedFields, locks, targetCredits)
	if membershipLockRequested && !membershipLockValue {
		delete(locks, app.LockKeyMemberships)
		for i := range targetMemberships {
			targetMemberships[i].LockedFields = domain.FieldLocks{}
		}
	}

	vol.LockedFields = locks
	volChanged, err := volumeMetadataEqual(rec.Volume, vol)
	if err != nil {
		return domain.Volume{}, nil, nil, false, false, false, err
	}
	creditsChanged := !creditSlicesEqual(existingCredits, targetCredits)
	membershipsChanged := !membershipsEqual(rec.Memberships, targetMemberships)
	return vol, targetCredits, targetMemberships, !volChanged, creditsChanged, membershipsChanged, nil
}

func resolveCreditPeople(ctx context.Context, tx storage.Tx, patches []app.CreditRolePatch) (map[string]string, error) {
	nameToDisplay := make(map[string]string)
	explicitSet := make(map[string]struct{})
	for _, rp := range patches {
		for _, item := range rp.Items {
			if item.PersonID != nil {
				explicitSet[strings.TrimSpace(*item.PersonID)] = struct{}{}
				continue
			}
			display := strings.TrimSpace(*item.Name)
			key := domain.NormalizeImportName(display)
			if key == "" {
				return nil, fmt.Errorf("%w: credit name cannot be empty", app.ErrInvalidInput)
			}
			if _, ok := nameToDisplay[key]; !ok {
				nameToDisplay[key] = display
			}
		}
	}
	sortedKeys := slices.Sorted(maps.Keys(nameToDisplay))
	peopleByKey := make(map[string]string, len(sortedKeys))
	for _, k := range sortedKeys {
		person, err := tx.People().FindOrCreatePersonByName(ctx, nameToDisplay[k])
		if err != nil {
			return nil, mapServiceError(err)
		}
		peopleByKey[k] = person.ID
	}
	for _, pid := range slices.Sorted(maps.Keys(explicitSet)) {
		if _, err := tx.People().GetPersonByID(ctx, pid); err != nil {
			return nil, mapServiceError(err)
		}
	}
	return peopleByKey, nil
}

func applyCreditsPatch(
	ctx context.Context,
	tx storage.Tx,
	seriesID, volumeID *string,
	existing []domain.Credit,
	patch app.Optional[[]app.CreditRolePatch],
	locks domain.FieldLocks,
) ([]domain.Credit, error) {
	out := cloneCredits(existing)
	if !patch.Set {
		return out, nil
	}
	peopleByKey, err := resolveCreditPeople(ctx, tx, patch.Value)
	if err != nil {
		return nil, err
	}
	existingIDByKey := make(map[string]string, len(existing))
	for _, c := range existing {
		existingIDByKey[string(c.Role)+"\x00"+c.PersonID] = c.ID
	}
	patchedRoles := make(map[domain.CreditRole]struct{}, len(patch.Value))
	var next []domain.Credit
	for _, rp := range patch.Value {
		role := domain.CreditRole(rp.Role)
		patchedRoles[role] = struct{}{}
		locks[app.CreditRoleLockKey(role)] = true
		seenPerson := make(map[string]struct{}, len(rp.Items))
		for pos, item := range rp.Items {
			pid := peopleByKey[domain.NormalizeImportName(valueOrEmpty(item.Name))]
			if item.PersonID != nil {
				pid = strings.TrimSpace(*item.PersonID)
			}
			if _, dup := seenPerson[pid]; dup {
				return nil, fmt.Errorf("%w: duplicate person in role %q", app.ErrInvalidInput, role)
			}
			seenPerson[pid] = struct{}{}
			next = append(next, domain.Credit{
				ID:           existingIDByKey[string(role)+"\x00"+pid],
				PersonID:     pid,
				SeriesID:     cloneStringPtr(seriesID),
				VolumeID:     cloneStringPtr(volumeID),
				Role:         role,
				Position:     pos,
				LockedFields: domain.FieldLocks{"role": true},
			})
		}
	}
	for _, c := range existing {
		if _, replaced := patchedRoles[c.Role]; !replaced {
			next = append(next, cloneCredit(c))
		}
	}
	sortCredits(next)
	return next, nil
}

func valueOrEmpty(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func verifyFullMembershipVisibility(
	ctx context.Context,
	tx storage.Tx,
	scope storage.CatalogueReadScope,
	rec storage.VolumeMetadataRecord,
	extraSeriesIDs []string,
) (map[string]storage.VisibleSeriesInfo, error) {
	if rec.HasHiddenMemberships {
		return nil, app.ErrNotFound
	}
	affected := make([]string, 0, len(rec.Memberships)+len(extraSeriesIDs))
	for _, m := range rec.Memberships {
		affected = append(affected, m.SeriesID)
	}
	for _, sid := range extraSeriesIDs {
		affected = append(affected, strings.TrimSpace(sid))
	}
	if len(affected) == 0 {
		return map[string]storage.VisibleSeriesInfo{}, nil
	}
	visible, err := tx.Metadata().VerifyVisibleSeries(ctx, scope, affected)
	if err != nil {
		return nil, mapServiceError(err)
	}
	for _, m := range rec.Memberships {
		if _, ok := visible[m.SeriesID]; !ok {
			return nil, app.ErrNotFound
		}
	}
	return visible, nil
}

func applyMembershipsPatch(
	ctx context.Context,
	tx storage.Tx,
	scope storage.CatalogueReadScope,
	rec storage.VolumeMetadataRecord,
	desired []app.VolumeMembershipInput,
) ([]domain.SeriesMembership, error) {
	extraSeriesIDs := make([]string, 0, len(desired))
	for _, d := range desired {
		extraSeriesIDs = append(extraSeriesIDs, d.SeriesID)
	}
	visible, err := verifyFullMembershipVisibility(ctx, tx, scope, rec, extraSeriesIDs)
	if err != nil {
		return nil, err
	}
	desiredSet := make(map[string]struct{}, len(desired))
	for _, d := range desired {
		sid := strings.TrimSpace(d.SeriesID)
		info, ok := visible[sid]
		if !ok {
			return nil, app.ErrNotFound
		}
		if info.LibraryID != rec.Volume.LibraryID {
			return nil, fmt.Errorf("%w: membership series %q belongs to a different library", app.ErrInvalidInput, sid)
		}
		desiredSet[sid] = struct{}{}
	}
	// Protect series.cover_volume_id when removing a membership that serves as the series' manual cover.
	for _, m := range rec.Memberships {
		if _, kept := desiredSet[m.SeriesID]; kept {
			continue
		}
		if info := visible[m.SeriesID]; info.CoverVolumeID != nil && *info.CoverVolumeID == rec.Volume.ID {
			return nil, app.ErrConflict
		}
	}

	if len(desired) == 0 {
		return nil, nil
	}
	out := make([]domain.SeriesMembership, 0, len(desired))
	for _, d := range desired {
		sid := strings.TrimSpace(d.SeriesID)
		var pos *float64
		if d.Position != nil {
			p := normalizeZero(*d.Position)
			pos = &p
		}
		out = append(out, domain.SeriesMembership{
			VolumeID:     rec.Volume.ID,
			SeriesID:     sid,
			IsPrimary:    d.IsPrimary,
			Kind:         domain.MembershipKind(d.Kind),
			Position:     pos,
			Source:       domain.MembershipSourceManual,
			LockedFields: domain.FieldLocks{"membership": true},
		})
	}
	sortMemberships(out)
	return out, nil
}

func setCreditsLocked(credits []domain.Credit, roleFilter string, locked bool) {
	for i := range credits {
		if roleFilter != "" && string(credits[i].Role) != roleFilter {
			continue
		}
		if locked {
			credits[i].LockedFields = domain.FieldLocks{"role": true}
		} else {
			credits[i].LockedFields = domain.FieldLocks{}
		}
	}
}

func applyExplicitLocks(opt app.Optional[map[string]bool], locks domain.FieldLocks, credits []domain.Credit) {
	if !opt.Set {
		return
	}
	if parentLocked, hasParent := opt.Value[app.LockKeyCredits]; hasParent {
		if parentLocked {
			locks[app.LockKeyCredits] = true
		} else {
			delete(locks, app.LockKeyCredits)
			for _, role := range domain.ValidCreditRoles() {
				delete(locks, app.CreditRoleLockKey(role))
			}
		}
		setCreditsLocked(credits, "", parentLocked)
	}
	for k, v := range opt.Value {
		if k == app.LockKeyCredits {
			continue
		}
		if v {
			locks[k] = true
		} else {
			delete(locks, k)
		}
		if strings.HasPrefix(k, app.LockKeyCredits+".") {
			setCreditsLocked(credits, strings.ToUpper(strings.TrimPrefix(k, app.LockKeyCredits+".")), v)
		}
	}
}

func buildSeriesMetadataSnapshot(rec storage.SeriesMetadataRecord) (app.SeriesMetadataSnapshot, error) {
	rev, err := computeSeriesMetadataRevision(rec)
	if err != nil {
		return app.SeriesMetadataSnapshot{}, err
	}
	s := rec.Series
	return app.SeriesMetadataSnapshot{
		SeriesID:      s.ID,
		LibraryID:     s.LibraryID,
		Revision:      rev,
		Title:         s.Title,
		TitleSort:     s.TitleSort,
		Language:      cloneStringPtr(s.Language),
		OriginalTitle: cloneStringPtr(s.OriginalTitle),
		RomajiTitle:   cloneStringPtr(s.RomajiTitle),
		Franchise:     cloneStringPtr(s.Franchise),
		EditionName:   cloneStringPtr(s.EditionName),
		Publisher:     cloneStringPtr(s.Publisher),
		Imprint:       cloneStringPtr(s.Imprint),
		Status:        string(s.Status),
		Summary:       cloneStringPtr(s.Summary),
		AgeRating:     cloneStringPtr(s.AgeRating),
		Genres:        normalizeMetadataStringSlice(s.Genres),
		Tags:          normalizeMetadataStringSlice(s.Tags),
		TotalVolumes:  cloneIntPtr(s.TotalVolumes),
		ReleaseYear:   cloneIntPtr(s.ReleaseYear),
		ExternalIDs:   cloneExternalIDs(s.ExternalIDs),
		Credits:       toMetadataCredits(rec.Credits, s.LockedFields),
		LockedFields:  cloneCanonicalLocks(s.LockedFields),
		UpdatedAt:     s.UpdatedAt.UTC(),
	}, nil
}

func buildVolumeMetadataSnapshot(rec storage.VolumeMetadataRecord) (app.VolumeMetadataSnapshot, error) {
	rev, err := computeVolumeMetadataRevision(rec)
	if err != nil {
		return app.VolumeMetadataSnapshot{}, err
	}
	v := rec.Volume
	var releaseDate *string
	if v.ReleaseDate != nil {
		d := v.ReleaseDate.UTC().Format(time.DateOnly)
		releaseDate = &d
	}
	memberships := make([]app.MetadataMembership, 0, len(rec.Memberships))
	for _, m := range rec.Memberships {
		memberships = append(memberships, app.MetadataMembership{
			SeriesID:  m.SeriesID,
			IsPrimary: m.IsPrimary,
			Kind:      string(m.Kind),
			Position:  cloneFloat64Ptr(m.Position),
			Source:    string(m.Source),
			Locked:    m.LockedFields.HasAnyLock() || m.Source == domain.MembershipSourceManual || v.LockedFields.IsLocked("*") || v.LockedFields.IsLocked(app.LockKeyMemberships),
		})
	}
	return app.VolumeMetadataSnapshot{
		VolumeID:     v.ID,
		LibraryID:    v.LibraryID,
		Revision:     rev,
		Kind:         string(v.Kind),
		Title:        cloneStringPtr(v.Title),
		Number:       cloneFloat64Ptr(v.Number),
		Summary:      cloneStringPtr(v.Summary),
		ReleaseDate:  releaseDate,
		ExternalIDs:  cloneExternalIDs(v.ExternalIDs),
		Credits:      toMetadataCredits(rec.Credits, v.LockedFields),
		Memberships:  memberships,
		LockedFields: cloneCanonicalLocks(v.LockedFields),
		UpdatedAt:    v.UpdatedAt.UTC(),
	}, nil
}

func toMetadataCredits(in []storage.CreditWithPerson, parentLocks domain.FieldLocks) []app.MetadataCredit {
	out := make([]app.MetadataCredit, 0, len(in))
	allLocked := parentLocks.IsLocked("*") || parentLocks.IsLocked(app.LockKeyCredits)
	for _, item := range in {
		out = append(out, app.MetadataCredit{
			ID:       item.Credit.ID,
			PersonID: item.Credit.PersonID,
			Name:     item.PersonName,
			Role:     string(item.Credit.Role),
			Position: item.Credit.Position,
			Locked:   item.Credit.LockedFields.HasAnyLock() || allLocked || parentLocks.IsLocked(app.CreditRoleLockKey(item.Credit.Role)),
		})
	}
	return out
}

func trimDedupStringSlice(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func computeSeriesMetadataRevision(rec storage.SeriesMetadataRecord) (string, error) {
	s := rec.Series
	credits := slices.Clone(rec.Credits)
	slices.SortFunc(credits, compareCreditWithPerson)
	creditRows := make([]struct {
		ID       string          `json:"id"`
		PersonID string          `json:"person_id"`
		Name     string          `json:"name"`
		Role     string          `json:"role"`
		Position int             `json:"position"`
		Locks    map[string]bool `json:"locks"`
	}, len(credits))
	for i, c := range credits {
		creditRows[i] = struct {
			ID       string          `json:"id"`
			PersonID string          `json:"person_id"`
			Name     string          `json:"name"`
			Role     string          `json:"role"`
			Position int             `json:"position"`
			Locks    map[string]bool `json:"locks"`
		}{
			ID:       c.Credit.ID,
			PersonID: c.Credit.PersonID,
			Name:     c.PersonName,
			Role:     string(c.Credit.Role),
			Position: c.Credit.Position,
			Locks:    cloneCanonicalLocks(c.Credit.LockedFields),
		}
	}
	doc := struct {
		Title         string          `json:"title"`
		TitleSort     string          `json:"title_sort"`
		Language      *string         `json:"language"`
		OriginalTitle *string         `json:"original_title"`
		RomajiTitle   *string         `json:"romaji_title"`
		Franchise     *string         `json:"franchise"`
		EditionName   *string         `json:"edition_name"`
		Publisher     *string         `json:"publisher"`
		Imprint       *string         `json:"imprint"`
		Status        string          `json:"status"`
		Summary       *string         `json:"summary"`
		AgeRating     *string         `json:"age_rating"`
		Genres        []string        `json:"genres"`
		Tags          []string        `json:"tags"`
		TotalVolumes  *int            `json:"total_volumes"`
		ReleaseYear   *int            `json:"release_year"`
		ExternalIDs   map[string]any  `json:"external_ids"`
		LockedFields  map[string]bool `json:"locked_fields"`
		UpdatedAtNS   int64           `json:"updated_at_ns"`
		Credits       any             `json:"credits"`
	}{
		Title:         s.Title,
		TitleSort:     s.TitleSort,
		Language:      s.Language,
		OriginalTitle: s.OriginalTitle,
		RomajiTitle:   s.RomajiTitle,
		Franchise:     s.Franchise,
		EditionName:   s.EditionName,
		Publisher:     s.Publisher,
		Imprint:       s.Imprint,
		Status:        string(s.Status),
		Summary:       s.Summary,
		AgeRating:     s.AgeRating,
		Genres:        normalizeMetadataStringSlice(s.Genres),
		Tags:          normalizeMetadataStringSlice(s.Tags),
		TotalVolumes:  s.TotalVolumes,
		ReleaseYear:   s.ReleaseYear,
		ExternalIDs:   cloneExternalIDs(s.ExternalIDs),
		LockedFields:  cloneCanonicalLocks(s.LockedFields),
		UpdatedAtNS:   s.UpdatedAt.UTC().UnixNano(),
		Credits:       creditRows,
	}
	return hashRevisionDoc(doc)
}

func computeVolumeMetadataRevision(rec storage.VolumeMetadataRecord) (string, error) {
	v := rec.Volume
	var rd *string
	if v.ReleaseDate != nil {
		d := v.ReleaseDate.UTC().Format(time.DateOnly)
		rd = &d
	}
	credits := slices.Clone(rec.Credits)
	slices.SortFunc(credits, compareCreditWithPerson)
	creditRows := make([]struct {
		ID       string          `json:"id"`
		PersonID string          `json:"person_id"`
		Name     string          `json:"name"`
		Role     string          `json:"role"`
		Position int             `json:"position"`
		Locks    map[string]bool `json:"locks"`
	}, len(credits))
	for i, c := range credits {
		creditRows[i] = struct {
			ID       string          `json:"id"`
			PersonID string          `json:"person_id"`
			Name     string          `json:"name"`
			Role     string          `json:"role"`
			Position int             `json:"position"`
			Locks    map[string]bool `json:"locks"`
		}{
			ID:       c.Credit.ID,
			PersonID: c.Credit.PersonID,
			Name:     c.PersonName,
			Role:     string(c.Credit.Role),
			Position: c.Credit.Position,
			Locks:    cloneCanonicalLocks(c.Credit.LockedFields),
		}
	}
	doc := struct {
		Title         *string         `json:"title"`
		Number        *float64        `json:"number"`
		Summary       *string         `json:"summary"`
		ReleaseDate   *string         `json:"release_date"`
		ExternalIDs   map[string]any  `json:"external_ids"`
		LockedFields  map[string]bool `json:"locked_fields"`
		UpdatedAtNS   int64           `json:"updated_at_ns"`
		Credits       any             `json:"credits"`
		HasHidden     bool            `json:"has_hidden"`
		MemberDigest  string          `json:"member_digest"`
		VisibleMemCnt int             `json:"visible_mem_cnt"`
	}{
		Title:         v.Title,
		Number:        v.Number,
		Summary:       v.Summary,
		ReleaseDate:   rd,
		ExternalIDs:   cloneExternalIDs(v.ExternalIDs),
		LockedFields:  cloneCanonicalLocks(v.LockedFields),
		UpdatedAtNS:   v.UpdatedAt.UTC().UnixNano(),
		Credits:       creditRows,
		HasHidden:     rec.HasHiddenMemberships,
		MemberDigest:  rec.MembershipStateDigest,
		VisibleMemCnt: len(rec.Memberships),
	}
	return hashRevisionDoc(doc)
}

func hashRevisionDoc(doc any) (string, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", fmt.Errorf("computing metadata revision: %w", err)
	}
	sum := sha256.Sum256(raw)
	return "v1:" + hex.EncodeToString(sum[:]), nil
}

func seriesMetadataEqual(a, b domain.Series) (bool, error) {
	if a.Title != b.Title ||
		a.TitleSort != b.TitleSort ||
		!metaPtrEqual(a.ReadingKana, b.ReadingKana) ||
		!metaPtrEqual(a.Language, b.Language) ||
		!metaPtrEqual(a.OriginalTitle, b.OriginalTitle) ||
		!metaPtrEqual(a.RomajiTitle, b.RomajiTitle) ||
		!metaPtrEqual(a.Franchise, b.Franchise) ||
		!metaPtrEqual(a.EditionName, b.EditionName) ||
		!metaPtrEqual(a.Publisher, b.Publisher) ||
		!metaPtrEqual(a.Imprint, b.Imprint) ||
		a.Status != b.Status ||
		!metaPtrEqual(a.Summary, b.Summary) ||
		!metaPtrEqual(a.AgeRating, b.AgeRating) ||
		!slices.Equal(normalizeMetadataStringSlice(a.Genres), normalizeMetadataStringSlice(b.Genres)) ||
		!slices.Equal(normalizeMetadataStringSlice(a.Tags), normalizeMetadataStringSlice(b.Tags)) ||
		!metaPtrEqual(a.TotalVolumes, b.TotalVolumes) ||
		!metaPtrEqual(a.ReleaseYear, b.ReleaseYear) ||
		!maps.Equal(cloneCanonicalLocks(a.LockedFields), cloneCanonicalLocks(b.LockedFields)) {
		return false, nil
	}
	return metaJSONMapsEqual(a.ExternalIDs, b.ExternalIDs)
}

func volumeMetadataEqual(a, b domain.Volume) (bool, error) {
	if !metaPtrEqual(a.Title, b.Title) ||
		!metaPtrEqual(a.TitleSort, b.TitleSort) ||
		!metaPtrEqual(a.Number, b.Number) ||
		!metaPtrEqual(a.Summary, b.Summary) ||
		!metaDatePtrEqual(a.ReleaseDate, b.ReleaseDate) ||
		!maps.Equal(cloneCanonicalLocks(a.LockedFields), cloneCanonicalLocks(b.LockedFields)) {
		return false, nil
	}
	return metaJSONMapsEqual(a.ExternalIDs, b.ExternalIDs)
}

func creditSlicesEqual(a, b []domain.Credit) bool {
	if len(a) != len(b) {
		return false
	}
	ca := cloneCredits(a)
	cb := cloneCredits(b)
	sortCredits(ca)
	sortCredits(cb)
	for i := range ca {
		if ca[i].PersonID != cb[i].PersonID ||
			ca[i].Role != cb[i].Role ||
			ca[i].Position != cb[i].Position ||
			!maps.Equal(cloneCanonicalLocks(ca[i].LockedFields), cloneCanonicalLocks(cb[i].LockedFields)) {
			return false
		}
	}
	return true
}

func membershipsEqual(a, b []domain.SeriesMembership) bool {
	if len(a) != len(b) {
		return false
	}
	ma := cloneMemberships(a)
	mb := cloneMemberships(b)
	sortMemberships(ma)
	sortMemberships(mb)
	for i := range ma {
		if ma[i].SeriesID != mb[i].SeriesID ||
			ma[i].IsPrimary != mb[i].IsPrimary ||
			ma[i].Kind != mb[i].Kind ||
			ma[i].Source != mb[i].Source ||
			!metaPtrEqual(ma[i].Position, mb[i].Position) ||
			!maps.Equal(cloneCanonicalLocks(ma[i].LockedFields), cloneCanonicalLocks(mb[i].LockedFields)) {
			return false
		}
	}
	return true
}

func compareCreditWithPerson(a, b storage.CreditWithPerson) int {
	if c := cmp.Compare(a.Credit.Role, b.Credit.Role); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Credit.Position, b.Credit.Position); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Credit.PersonID, b.Credit.PersonID); c != 0 {
		return c
	}
	return cmp.Compare(a.Credit.ID, b.Credit.ID)
}

func sortCredits(in []domain.Credit) {
	slices.SortFunc(in, func(a, b domain.Credit) int {
		if c := cmp.Compare(a.Role, b.Role); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Position, b.Position); c != 0 {
			return c
		}
		return cmp.Compare(a.PersonID, b.PersonID)
	})
}

func sortMemberships(in []domain.SeriesMembership) {
	slices.SortFunc(in, func(a, b domain.SeriesMembership) int {
		if a.IsPrimary != b.IsPrimary {
			if a.IsPrimary {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.SeriesID, b.SeriesID)
	})
}

func extractCredits(in []storage.CreditWithPerson) []domain.Credit {
	out := make([]domain.Credit, len(in))
	for i, c := range in {
		out[i] = cloneCredit(c.Credit)
	}
	return out
}

func cloneSeries(s domain.Series) domain.Series {
	out := s
	out.ResolverKey = cloneStringPtr(s.ResolverKey)
	out.ReadingKana = cloneStringPtr(s.ReadingKana)
	out.Language = cloneStringPtr(s.Language)
	out.OriginalTitle = cloneStringPtr(s.OriginalTitle)
	out.RomajiTitle = cloneStringPtr(s.RomajiTitle)
	out.Franchise = cloneStringPtr(s.Franchise)
	out.EditionName = cloneStringPtr(s.EditionName)
	out.Publisher = cloneStringPtr(s.Publisher)
	out.Imprint = cloneStringPtr(s.Imprint)
	out.Summary = cloneStringPtr(s.Summary)
	out.AgeRating = cloneStringPtr(s.AgeRating)
	out.Genres = normalizeMetadataStringSlice(s.Genres)
	out.Tags = normalizeMetadataStringSlice(s.Tags)
	out.CoverVolumeID = cloneStringPtr(s.CoverVolumeID)
	out.CoverImageDigest = cloneStringPtr(s.CoverImageDigest)
	out.TotalVolumes = cloneIntPtr(s.TotalVolumes)
	out.ReleaseYear = cloneIntPtr(s.ReleaseYear)
	out.ExternalIDs = cloneExternalIDs(s.ExternalIDs)
	out.LockedFields = cloneCanonicalLocks(s.LockedFields)
	return out
}

func cloneVolume(v domain.Volume) domain.Volume {
	out := v
	out.Number = cloneFloat64Ptr(v.Number)
	out.ChapterStart = cloneFloat64Ptr(v.ChapterStart)
	out.ChapterEnd = cloneFloat64Ptr(v.ChapterEnd)
	out.Title = cloneStringPtr(v.Title)
	out.TitleSort = cloneStringPtr(v.TitleSort)
	out.Summary = cloneStringPtr(v.Summary)
	out.ReleaseDate = cloneTimePtr(v.ReleaseDate)
	out.PreferredAssetID = cloneStringPtr(v.PreferredAssetID)
	out.ExternalIDs = cloneExternalIDs(v.ExternalIDs)
	out.LockedFields = cloneCanonicalLocks(v.LockedFields)
	return out
}

func cloneCredit(c domain.Credit) domain.Credit {
	out := c
	out.SeriesID = cloneStringPtr(c.SeriesID)
	out.VolumeID = cloneStringPtr(c.VolumeID)
	out.LockedFields = cloneCanonicalLocks(c.LockedFields)
	return out
}

func cloneCredits(in []domain.Credit) []domain.Credit {
	out := make([]domain.Credit, len(in))
	for i, c := range in {
		out[i] = cloneCredit(c)
	}
	return out
}

func cloneMemberships(in []domain.SeriesMembership) []domain.SeriesMembership {
	out := make([]domain.SeriesMembership, len(in))
	for i, m := range in {
		cp := m
		cp.Position = cloneFloat64Ptr(m.Position)
		cp.LockedFields = cloneCanonicalLocks(m.LockedFields)
		out[i] = cp
	}
	return out
}

func cloneCanonicalLocks(in domain.FieldLocks) domain.FieldLocks {
	out := make(domain.FieldLocks)
	for k, v := range in {
		if v {
			out[k] = true
		}
	}
	return out
}

func cloneExternalIDs(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	maps.Copy(out, in)
	return out
}

func normalizeMetadataStringSlice(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return slices.Clone(in)
}

func optTrimmedString(s string) *string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

func normalizeZero(v float64) float64 {
	if v == 0 {
		return 0
	}
	return v
}

func seriesSortInput(s domain.Series) sortkey.SeriesInput {
	return sortkey.SeriesInput{
		Title:         s.Title,
		Language:      valueOrEmpty(s.Language),
		ReadingKana:   valueOrEmpty(s.ReadingKana),
		RomajiTitle:   valueOrEmpty(s.RomajiTitle),
		OriginalTitle: valueOrEmpty(s.OriginalTitle),
	}
}

func cloneStringPtr(v *string) *string {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func cloneIntPtr(v *int) *int {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func cloneFloat64Ptr(v *float64) *float64 {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func cloneTimePtr(v *time.Time) *time.Time {
	if v == nil {
		return nil
	}
	cp := v.UTC()
	return &cp
}

func findPrimarySeriesIDPtr(mems []domain.SeriesMembership) *string {
	for _, m := range mems {
		if m.IsPrimary {
			id := m.SeriesID
			return &id
		}
	}
	return nil
}

func metaPtrEqual[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func metaDatePtrEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.UTC().Format(time.DateOnly) == b.UTC().Format(time.DateOnly)
}

func metaJSONMapsEqual(a, b map[string]any) (bool, error) {
	ab, err := json.Marshal(cloneExternalIDs(a))
	if err != nil {
		return false, err
	}
	bb, err := json.Marshal(cloneExternalIDs(b))
	if err != nil {
		return false, err
	}
	return bytes.Equal(ab, bb), nil
}
