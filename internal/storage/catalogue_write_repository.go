package storage

import (
	"context"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

// CatalogueWriteRepository defines system-level persistence operations for series,
// volumes, media assets, and multi-digest history (ADR-0003, ADR-0008, ADR-0018 S2/S5).
// It is kept separate from CatalogueRepository so every principal-facing read stays
// isolated under repository-layer label enforcement (ADR-0006 §5).
type CatalogueWriteRepository interface {
	// Series
	CreateSeries(ctx context.Context, series *domain.Series) error
	GetSeriesByID(ctx context.Context, id string) (*domain.Series, error)
	GetSeriesByIDForUpdate(ctx context.Context, id string) (*domain.Series, error)
	GetSeriesByResolverKey(ctx context.Context, libraryID, resolverKey string) (*domain.Series, error)
	FindOrCreateSeriesByResolverKey(ctx context.Context, series *domain.Series) (created bool, err error)
	AcquireSeriesVariantLock(ctx context.Context, seriesID string, kind domain.VolumeKind, number float64) error
	AcquireLibrarySidecarLock(ctx context.Context, libraryID string) error
	AcquireLibrarySidecarLockShared(ctx context.Context, libraryID string) error
	UpdateSeries(ctx context.Context, series *domain.Series) error
	UpdateSeriesMetadata(ctx context.Context, series *domain.Series) error

	// Volumes
	CreateVolume(ctx context.Context, volume *domain.Volume) error
	GetVolumeByID(ctx context.Context, id string) (*domain.Volume, error)
	GetVolumeByIDForUpdate(ctx context.Context, id string) (*domain.Volume, error)
	FindVolumesByPrimarySeriesKindNumber(ctx context.Context, libraryID, seriesID string, kind domain.VolumeKind, number float64) ([]domain.Volume, error)
	UpdateVolume(ctx context.Context, volume *domain.Volume) error

	// Media assets
	CreateAsset(ctx context.Context, asset *domain.MediaAsset) error
	GetAssetByID(ctx context.Context, id string) (*domain.MediaAsset, error)
	GetAssetByIDForUpdate(ctx context.Context, id string) (*domain.MediaAsset, error)
	UpdateAsset(ctx context.Context, asset *domain.MediaAsset) error
	UpdateAssetContent(ctx context.Context, asset *domain.MediaAsset) error
	UpdateAssetLocation(ctx context.Context, assetID, libraryRootID string, relPath domain.PathIdentity, updatedAt time.Time) error
	ListAssetsByRoot(ctx context.Context, libraryRootID string) ([]domain.MediaAsset, error)
	ListAssetsByLibrary(ctx context.Context, libraryID string) ([]domain.MediaAsset, error)
	DeferAssetPathUniqueness(ctx context.Context) error
	CheckAssetPathUniqueness(ctx context.Context) error

	// Asset digests
	RecordAssetDigest(ctx context.Context, digest *domain.AssetDigest) error
	FindAssetsByDigest(ctx context.Context, libraryID string, kind domain.DigestKind, value string) ([]domain.MediaAsset, error)

	// Scanner-owned internal sidecar state and per-target field ownership (migration 0012)
	GetAssetSidecarState(ctx context.Context, assetID string) (*AssetSidecarStateRecord, error)
	UpsertAssetSidecarState(ctx context.Context, record *AssetSidecarStateRecord) error
	DeleteAssetSidecarState(ctx context.Context, assetID string) error
	ListAssetSidecarStatesByLibrary(ctx context.Context, libraryID string) ([]AssetSidecarStateRecord, error)
	ListAssetSidecarStatesByVolume(ctx context.Context, volumeID string) ([]AssetSidecarStateEntry, error)
	ListAssetSidecarStatesByTargetSeries(ctx context.Context, seriesID string) ([]AssetSidecarStateEntry, error)
	ListAssetSeriesContextByLibraryRoot(ctx context.Context, libraryRootID string) ([]AssetSeriesContext, error)
	ListAssetSeriesContextByLibraryRootDir(ctx context.Context, libraryRootID string, parentDir []byte) ([]AssetSeriesContext, error)
	GetSeriesMetadataOwnershipForUpdate(ctx context.Context, seriesID string) (*SeriesMetadataOwnershipRecord, error)
	UpsertSeriesMetadataOwnership(ctx context.Context, record *SeriesMetadataOwnershipRecord) error
	DeleteSeriesMetadataOwnership(ctx context.Context, seriesID string) error
	GetVolumeMetadataOwnershipForUpdate(ctx context.Context, volumeID string) (*VolumeMetadataOwnershipRecord, error)
	UpsertVolumeMetadataOwnership(ctx context.Context, record *VolumeMetadataOwnershipRecord) error
	DeleteVolumeMetadataOwnership(ctx context.Context, volumeID string) error
}
