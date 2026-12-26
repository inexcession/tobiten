package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

// Metadata field-lock key constants compatible with scanner/indexer/importer merge checks.
const (
	LockKeyTitle        = "title"
	LockKeyTitleSort    = "title_sort"
	LockKeyLanguage     = "language"
	LockKeyOriginal     = "original_title"
	LockKeyRomaji       = "romaji_title"
	LockKeyFranchise    = "franchise"
	LockKeyEditionName  = "edition_name"
	LockKeyPublisher    = "publisher"
	LockKeyImprint      = "imprint"
	LockKeyStatus       = "status"
	LockKeySummary      = "summary"
	LockKeyAgeRating    = "age_rating"
	LockKeyGenres       = "genres"
	LockKeyTags         = "tags"
	LockKeyTotalVolumes = "total_volumes"
	LockKeyReleaseYear  = "release_year"
	LockKeyExternalIDs  = "external_ids"

	LockKeyNumber      = "number"
	LockKeyReleaseDate = "release_date"
	LockKeyMemberships = "memberships"

	LockKeyCredits = "credits"
)

// Optional represents a JSON patch field that distinguishes omission, explicit null,
// and a present non-null value.
type Optional[T any] struct {
	Set   bool
	Null  bool
	Value T
}

// OptionalValue constructs a set, non-null Optional holding v.
func OptionalValue[T any](v T) Optional[T] {
	return Optional[T]{Set: true, Value: v}
}

// OptionalNull constructs a set, explicit-null Optional.
func OptionalNull[T any]() Optional[T] {
	return Optional[T]{Set: true, Null: true}
}

// OptionalOmitted constructs an unset Optional.
func OptionalOmitted[T any]() Optional[T] {
	return Optional[T]{}
}

// MarshalJSON emits JSON null when Null is true or Value otherwise.
// Callers embedding Optional fields in structs should inspect Set when omitting unset keys.
func (o Optional[T]) MarshalJSON() ([]byte, error) {
	if o.Null {
		return []byte("null"), nil
	}
	return json.Marshal(o.Value)
}

// UnmarshalJSON marks Set true and records explicit null separately from a decoded value.
func (o *Optional[T]) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return errors.New("empty optional json value")
	}
	o.Set = true
	if bytes.Equal(trimmed, []byte("null")) {
		var zero T
		o.Null = true
		o.Value = zero
		return nil
	}
	o.Null = false
	var v T
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	o.Value = v
	return nil
}

// CreditRoleLockKey returns the canonical field-lock key for credits of role.
func CreditRoleLockKey(role domain.CreditRole) string {
	return LockKeyCredits + "." + strings.ToLower(string(role))
}

// ValidSeriesStatuses returns all defined publication statuses for a series.
func ValidSeriesStatuses() []domain.SeriesStatus {
	return []domain.SeriesStatus{
		domain.SeriesStatusOngoing,
		domain.SeriesStatusEnded,
		domain.SeriesStatusHiatus,
		domain.SeriesStatusAbandoned,
	}
}

// IsValidSeriesStatus reports whether s is a recognized SeriesStatus.
func IsValidSeriesStatus(s domain.SeriesStatus) bool {
	return slices.Contains(ValidSeriesStatuses(), s)
}

var seriesScalarLockKeys = []string{
	LockKeyTitle,
	LockKeyTitleSort,
	LockKeyLanguage,
	LockKeyOriginal,
	LockKeyRomaji,
	LockKeyFranchise,
	LockKeyEditionName,
	LockKeyPublisher,
	LockKeyImprint,
	LockKeyStatus,
	LockKeySummary,
	LockKeyAgeRating,
	LockKeyGenres,
	LockKeyTags,
	LockKeyTotalVolumes,
	LockKeyReleaseYear,
	LockKeyExternalIDs,
}

var volumeScalarLockKeys = []string{
	LockKeyTitle,
	LockKeyNumber,
	LockKeySummary,
	LockKeyReleaseDate,
	LockKeyExternalIDs,
	LockKeyMemberships,
}

func creditLockKeys() []string {
	roles := domain.ValidCreditRoles()
	keys := make([]string, 0, 1+len(roles))
	keys = append(keys, LockKeyCredits)
	for _, r := range roles {
		keys = append(keys, CreditRoleLockKey(r))
	}
	return keys
}

// ValidSeriesMetadataLockKeys returns all editable metadata lock keys allowed for series.
// Wildcard "*", cover policy fields, and non-metadata keys are intentionally excluded.
func ValidSeriesMetadataLockKeys() []string {
	credits := creditLockKeys()
	out := make([]string, 0, len(seriesScalarLockKeys)+len(credits))
	out = append(out, seriesScalarLockKeys...)
	out = append(out, credits...)
	slices.Sort(out)
	return out
}

// ValidVolumeMetadataLockKeys returns all editable metadata lock keys allowed for volumes.
// D9 chapter range fields, kind, page_count, preferred_asset_id, and wildcard "*" are excluded.
func ValidVolumeMetadataLockKeys() []string {
	credits := creditLockKeys()
	out := make([]string, 0, len(volumeScalarLockKeys)+len(credits))
	out = append(out, volumeScalarLockKeys...)
	out = append(out, credits...)
	slices.Sort(out)
	return out
}

// IsValidSeriesMetadataLockKey reports whether key is a permitted series metadata lock key.
func IsValidSeriesMetadataLockKey(key string) bool {
	return slices.Contains(ValidSeriesMetadataLockKeys(), key)
}

// IsValidVolumeMetadataLockKey reports whether key is a permitted volume metadata lock key.
func IsValidVolumeMetadataLockKey(key string) bool {
	return slices.Contains(ValidVolumeMetadataLockKeys(), key)
}

// MetadataCredit represents a single creator credit returned in metadata snapshots.
type MetadataCredit struct {
	ID       string `json:"id"`
	PersonID string `json:"person_id"`
	Name     string `json:"name"`
	Role     string `json:"role"`
	Position int    `json:"position"`
	Locked   bool   `json:"locked"`
}

// MetadataMembership represents a single visible series membership returned in volume metadata snapshots.
type MetadataMembership struct {
	SeriesID  string   `json:"series_id"`
	IsPrimary bool     `json:"is_primary"`
	Kind      string   `json:"kind"`
	Position  *float64 `json:"position"`
	Source    string   `json:"source"`
	Locked    bool     `json:"locked"`
}

// SeriesMetadataSnapshot is the authorized editable metadata view of a series with an opaque revision.
type SeriesMetadataSnapshot struct {
	SeriesID      string           `json:"series_id"`
	LibraryID     string           `json:"library_id"`
	Revision      string           `json:"revision"`
	Title         string           `json:"title"`
	TitleSort     string           `json:"title_sort"`
	Language      *string          `json:"language"`
	OriginalTitle *string          `json:"original_title"`
	RomajiTitle   *string          `json:"romaji_title"`
	Franchise     *string          `json:"franchise"`
	EditionName   *string          `json:"edition_name"`
	Publisher     *string          `json:"publisher"`
	Imprint       *string          `json:"imprint"`
	Status        string           `json:"status"`
	Summary       *string          `json:"summary"`
	AgeRating     *string          `json:"age_rating"`
	Genres        []string         `json:"genres"`
	Tags          []string         `json:"tags"`
	TotalVolumes  *int             `json:"total_volumes"`
	ReleaseYear   *int             `json:"release_year"`
	ExternalIDs   map[string]any   `json:"external_ids"`
	Credits       []MetadataCredit `json:"credits"`
	LockedFields  map[string]bool  `json:"locked_fields"`
	UpdatedAt     time.Time        `json:"updated_at"`
}

// VolumeMetadataSnapshot is the authorized editable metadata view of a volume with an opaque revision.
// Kind is included as read-only bibliographic context; chapter range fields are intentionally omitted (D9).
type VolumeMetadataSnapshot struct {
	VolumeID     string               `json:"volume_id"`
	LibraryID    string               `json:"library_id"`
	Revision     string               `json:"revision"`
	Kind         string               `json:"kind"`
	Title        *string              `json:"title"`
	Number       *float64             `json:"number"`
	Summary      *string              `json:"summary"`
	ReleaseDate  *string              `json:"release_date"`
	ExternalIDs  map[string]any       `json:"external_ids"`
	Credits      []MetadataCredit     `json:"credits"`
	Memberships  []MetadataMembership `json:"memberships"`
	LockedFields map[string]bool      `json:"locked_fields"`
	UpdatedAt    time.Time            `json:"updated_at"`
}

// CreditInput identifies one creator by either existing PersonID or display Name (strictly one).
type CreditInput struct {
	PersonID *string `json:"person_id,omitempty"`
	Name     *string `json:"name,omitempty"`
}

// CreditRolePatch replaces all credits belonging to a single role while leaving untouched roles intact.
// A non-nil empty Items slice clears the role; nil is rejected as invalid input.
type CreditRolePatch struct {
	Role  string        `json:"role"`
	Items []CreditInput `json:"items"`
}

// VolumeMembershipInput defines one desired series membership for a volume.
type VolumeMembershipInput struct {
	SeriesID  string   `json:"series_id"`
	IsPrimary bool     `json:"is_primary"`
	Kind      string   `json:"kind"`
	Position  *float64 `json:"position,omitempty"`
}

// UpdateSeriesMetadataRequest describes a revision-guarded partial metadata patch for a series.
type UpdateSeriesMetadataRequest struct {
	Revision      string
	Title         Optional[string]
	TitleSort     Optional[string]
	Language      Optional[string]
	OriginalTitle Optional[string]
	RomajiTitle   Optional[string]
	Franchise     Optional[string]
	EditionName   Optional[string]
	Publisher     Optional[string]
	Imprint       Optional[string]
	Status        Optional[string]
	Summary       Optional[string]
	AgeRating     Optional[string]
	Genres        Optional[[]string]
	Tags          Optional[[]string]
	TotalVolumes  Optional[int]
	ReleaseYear   Optional[int]
	ExternalIDs   Optional[map[string]any]
	Credits       Optional[[]CreditRolePatch]
	LockedFields  Optional[map[string]bool]
}

// UpdateVolumeMetadataRequest describes a revision-guarded partial metadata patch for a volume.
type UpdateVolumeMetadataRequest struct {
	Revision     string
	Title        Optional[string]
	Number       Optional[float64]
	Summary      Optional[string]
	ReleaseDate  Optional[string]
	ExternalIDs  Optional[map[string]any]
	Credits      Optional[[]CreditRolePatch]
	Memberships  Optional[[]VolumeMembershipInput]
	LockedFields Optional[map[string]bool]
}

// MetadataService defines authorized, lock-aware bibliographic metadata reads and edits (M2-T4.4, T4.5).
type MetadataService interface {
	GetSeriesMetadata(ctx context.Context, principal *domain.Principal, seriesID string) (*SeriesMetadataSnapshot, error)
	UpdateSeriesMetadata(ctx context.Context, principal *domain.Principal, seriesID string, req UpdateSeriesMetadataRequest) (*SeriesMetadataSnapshot, error)
	GetVolumeMetadata(ctx context.Context, principal *domain.Principal, volumeID string) (*VolumeMetadataSnapshot, error)
	UpdateVolumeMetadata(ctx context.Context, principal *domain.Principal, volumeID string, req UpdateVolumeMetadataRequest) (*VolumeMetadataSnapshot, error)
}
