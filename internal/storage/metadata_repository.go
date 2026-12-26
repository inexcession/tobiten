package storage

import (
	"context"

	"github.com/inexcession/tobiten/internal/domain"
)

// CreditWithPerson pairs a persisted Credit row with the linked person's display name.
type CreditWithPerson struct {
	Credit     domain.Credit
	PersonName string
}

// SeriesMetadataRecord holds a series row together with its ordered credits.
type SeriesMetadataRecord struct {
	Series  domain.Series
	Credits []CreditWithPerson
}

// VolumeMetadataRecord holds a volume row together with its ordered credits,
// visible series memberships, a hidden-membership indicator (without disclosing
// hidden series IDs), and an opaque digest of all current membership rows for
// revision conflict detection.
type VolumeMetadataRecord struct {
	Volume                domain.Volume
	Credits               []CreditWithPerson
	Memberships           []domain.SeriesMembership
	HasHiddenMemberships  bool
	MembershipStateDigest string
}

// VisibleSeriesInfo summarizes a visible series row used to validate membership targets
// and cover-volume protection without exposing hidden series.
type VisibleSeriesInfo struct {
	LibraryID     string
	CoverVolumeID *string
}

// MetadataRepository defines label-enforced metadata read, lock, and visibility verification
// operations used by MetadataService (ADR-0006 §5, M2-T4.4).
// Every method accepts CatalogueReadScope and fails closed on missing principals or predicate errors.
type MetadataRepository interface {
	GetSeriesMetadata(ctx context.Context, scope CatalogueReadScope, seriesID string) (*SeriesMetadataRecord, error)
	GetSeriesMetadataForUpdate(ctx context.Context, scope CatalogueReadScope, seriesID string) (*SeriesMetadataRecord, error)

	GetVolumeMetadata(ctx context.Context, scope CatalogueReadScope, volumeID string) (*VolumeMetadataRecord, error)
	GetVolumeMetadataForUpdate(ctx context.Context, scope CatalogueReadScope, volumeID string) (*VolumeMetadataRecord, error)

	VerifyVisibleSeries(ctx context.Context, scope CatalogueReadScope, seriesIDs []string) (map[string]VisibleSeriesInfo, error)
}
