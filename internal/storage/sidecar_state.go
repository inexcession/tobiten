package storage

import (
	"encoding/json"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

// AssetSidecarStateRecord stores scanner-owned internal sidecar observation state
// for one media_assets row (migration 0012). It is never exposed in protocol DTOs.
type AssetSidecarStateRecord struct {
	AssetID         string
	Version         int
	TargetSeriesIDs []string
	State           json.RawMessage
	UpdatedAt       time.Time
}

// AssetSidecarStateEntry pairs a media asset row with its persisted sidecar state
// for deterministic cross-asset field reconciliation.
type AssetSidecarStateEntry struct {
	Asset  domain.MediaAsset
	Record AssetSidecarStateRecord
}

// SeriesMetadataOwnershipRecord stores scanner-owned per-field provenance for one
// series row (migration 0012). It is never exposed in protocol DTOs.
type SeriesMetadataOwnershipRecord struct {
	SeriesID  string
	Version   int
	State     json.RawMessage
	UpdatedAt time.Time
}

// VolumeMetadataOwnershipRecord stores scanner-owned per-field provenance for one
// volume row (migration 0012). It is never exposed in protocol DTOs.
type VolumeMetadataOwnershipRecord struct {
	VolumeID  string
	Version   int
	State     json.RawMessage
	UpdatedAt time.Time
}

// AssetSeriesContext describes a live asset's resolved primary series and
// optional sidecar state for complete immediate-directory Mylar conflict detection.
type AssetSeriesContext struct {
	AssetID            string
	LibraryRootID      string
	RelPathBytes       []byte
	Format             domain.MediaFormat
	PrimarySeriesID    *string
	PrimarySeriesTitle *string
	SidecarState       json.RawMessage
}
