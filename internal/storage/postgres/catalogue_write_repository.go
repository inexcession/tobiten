package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ storage.CatalogueWriteRepository = (*CatalogueWriteRepository)(nil)

// CatalogueWriteRepository implements storage.CatalogueWriteRepository backed by PostgreSQL and sqlc.
// It is kept separate from CatalogueRepository so system-level writes and unfiltered root scans
// remain distinct from label-enforced principal reads.
type CatalogueWriteRepository struct {
	q     *Queries
	tx    TxBeginner
	scope *txScope
}

// NewCatalogueWriteRepository creates a new CatalogueWriteRepository using the provided database handle.
func NewCatalogueWriteRepository(db DBTX) *CatalogueWriteRepository {
	beginner, scope := extractTxSupport(db)
	return &CatalogueWriteRepository{q: New(db), tx: beginner, scope: scope}
}

// CreateSeries persists a new series record.
func (r *CatalogueWriteRepository) CreateSeries(ctx context.Context, series *domain.Series) error {
	params, err := buildCreateSeriesParams(series)
	if err != nil {
		return err
	}

	row, err := r.q.CreateSeries(ctx, params)
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	out, err := seriesModelToDomain(row)
	if err != nil {
		return err
	}
	*series = out
	return nil
}

// GetSeriesByID retrieves a series by ID for system operations.
func (r *CatalogueWriteRepository) GetSeriesByID(ctx context.Context, id string) (*domain.Series, error) {
	return r.fetchSeriesByID(ctx, id, r.q.GetSeriesByIDForWrite)
}

// GetSeriesByIDForUpdate retrieves and locks a series row FOR UPDATE within an
// active transaction.
func (r *CatalogueWriteRepository) GetSeriesByIDForUpdate(ctx context.Context, id string) (*domain.Series, error) {
	return r.fetchSeriesByID(ctx, id, r.q.GetSeriesByIDForWriteForUpdate)
}

func (r *CatalogueWriteRepository) fetchSeriesByID(
	ctx context.Context,
	id string,
	query func(context.Context, string) (Series, error),
) (*domain.Series, error) {
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptySeriesID
	}
	row, err := query(ctx, id)
	if err != nil {
		return nil, mapPgError(err)
	}
	out, err := seriesModelToDomain(row)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// GetSeriesByResolverKey retrieves a series by library ID and canonical resolver key.
func (r *CatalogueWriteRepository) GetSeriesByResolverKey(ctx context.Context, libraryID, resolverKey string) (*domain.Series, error) {
	if err := validateSeriesResolverKeyArgs(libraryID, resolverKey); err != nil {
		return nil, err
	}
	row, err := r.q.GetSeriesByResolverKey(ctx, GetSeriesByResolverKeyParams{
		LibraryID:       libraryID,
		ResolverKeyHash: hashStringSHA256(resolverKey),
	})
	if err != nil {
		return nil, mapPgError(err)
	}
	if row.ResolverKey == nil || *row.ResolverKey != resolverKey {
		return nil, storage.ErrResolverKeyHashCollision
	}
	out, err := seriesModelToDomain(row)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func validateSeriesResolverKeyArgs(libraryID, resolverKey string) error {
	if strings.TrimSpace(libraryID) == "" {
		return domain.ErrEmptyLibraryID
	}
	if strings.TrimSpace(resolverKey) == "" {
		return domain.ErrEmptyResolverKey
	}
	return nil
}

// AcquireLibrarySidecarLock acquires an exclusive transaction-scoped advisory
// lock on libraryID so multi-series sidecar/Mylar reconciliation across
// overlapping directories and roots serializes strictly before series row locks.
func (r *CatalogueWriteRepository) AcquireLibrarySidecarLock(
	ctx context.Context,
	libraryID string,
) error {
	if r.scope == nil {
		return storage.ErrTransactionRequired
	}
	if strings.TrimSpace(libraryID) == "" {
		return domain.ErrEmptyLibraryID
	}
	return mapPgError(r.q.AcquireLibrarySidecarLock(ctx, libraryID))
}

// AcquireLibrarySidecarLockShared acquires a shared transaction-scoped advisory
// lock on libraryID so ordinary non-sidecar, non-Mylar indexes run concurrently
// without deadlocking against first-Mylar exclusive writers.
func (r *CatalogueWriteRepository) AcquireLibrarySidecarLockShared(
	ctx context.Context,
	libraryID string,
) error {
	if r.scope == nil {
		return storage.ErrTransactionRequired
	}
	if strings.TrimSpace(libraryID) == "" {
		return domain.ErrEmptyLibraryID
	}
	return mapPgError(r.q.AcquireLibrarySidecarLockShared(ctx, libraryID))
}

// AcquireSeriesVariantLock acquires a transaction-scoped advisory lock on
// (seriesID, kind, normalized number) so concurrent indexers serialize zero-match
// volume lookup through volume and membership creation without taking a series row
// lock before volume row locks.
func (r *CatalogueWriteRepository) AcquireSeriesVariantLock(
	ctx context.Context,
	seriesID string,
	kind domain.VolumeKind,
	number float64,
) error {
	if r.scope == nil {
		return storage.ErrTransactionRequired
	}
	if strings.TrimSpace(seriesID) == "" {
		return domain.ErrEmptySeriesID
	}
	if !kind.IsValid() {
		return domain.ErrInvalidVolumeKind
	}
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return errors.New("volume number must be finite")
	}
	if number == 0 {
		number = 0
	}
	variantKey := fmt.Sprintf("%s:%s:%016x", seriesID, kind, math.Float64bits(number))
	return mapPgError(r.q.AcquireSeriesVariantLock(ctx, variantKey))
}

// FindOrCreateSeriesByResolverKey resolves or atomically creates a series scoped
// by (series.LibraryID, *series.ResolverKey), returning created=true when newly
// inserted or created=false with the existing row when already present.
func (r *CatalogueWriteRepository) FindOrCreateSeriesByResolverKey(ctx context.Context, series *domain.Series) (bool, error) {
	if series == nil {
		return false, errors.New("series cannot be nil")
	}
	if strings.TrimSpace(series.LibraryID) == "" {
		return false, domain.ErrEmptyLibraryID
	}
	if series.ResolverKey == nil || strings.TrimSpace(*series.ResolverKey) == "" {
		return false, domain.ErrEmptyResolverKey
	}

	var (
		out     domain.Series
		created bool
	)
	err := runWriteTx(ctx, r.tx, r.scope, "find or create series by resolver key", func(q *Queries) error {
		var txErr error
		out, created, txErr = findOrCreateSeriesByResolverKeyInTx(ctx, q, series)
		return txErr
	})
	if err != nil {
		return false, err
	}
	*series = out
	return created, nil
}

func findOrCreateSeriesByResolverKeyInTx(
	ctx context.Context,
	q *Queries,
	series *domain.Series,
) (domain.Series, bool, error) {
	resolverKey := *series.ResolverKey
	keyHash := hashStringSHA256(resolverKey)

	lookupExact := func() (domain.Series, error) {
		row, err := q.GetSeriesByResolverKey(ctx, GetSeriesByResolverKeyParams{
			LibraryID:       series.LibraryID,
			ResolverKeyHash: keyHash,
		})
		if err != nil {
			return domain.Series{}, err
		}
		if row.ResolverKey == nil || *row.ResolverKey != resolverKey {
			return domain.Series{}, storage.ErrResolverKeyHashCollision
		}
		return seriesModelToDomain(row)
	}

	if existing, err := lookupExact(); err == nil {
		return existing, false, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return domain.Series{}, false, mapPgError(err)
	}

	for range maxFindOrCreateAttempts {
		attempt := *series
		params, prepErr := buildCreateSeriesParams(&attempt)
		if prepErr != nil {
			return domain.Series{}, false, prepErr
		}
		inserted, insErr := q.FindOrInsertSeriesByResolverKey(ctx, FindOrInsertSeriesByResolverKeyParams(params))
		if insErr == nil {
			out, convErr := seriesModelToDomain(inserted)
			return out, true, convErr
		}
		if !errors.Is(insErr, pgx.ErrNoRows) {
			return domain.Series{}, false, mapCatalogueWriteError(insErr)
		}

		existing, selErr := lookupExact()
		if selErr == nil {
			return existing, false, nil
		}
		if !errors.Is(selErr, pgx.ErrNoRows) {
			return domain.Series{}, false, mapPgError(selErr)
		}

		if isoErr := ensureReadCommittedIsolation(ctx, q); isoErr != nil {
			return domain.Series{}, false, isoErr
		}
	}
	return domain.Series{}, false, storage.ErrNotFound
}

func hashStringSHA256(s string) []byte {
	sum := sha256.Sum256([]byte(s))
	return sum[:]
}

func seriesResolverKeyHash(key *string) []byte {
	if key == nil {
		return nil
	}
	return hashStringSHA256(*key)
}

func ensureReadCommittedIsolation(ctx context.Context, q *Queries) error {
	iso, isoErr := q.GetTransactionIsolation(ctx)
	if isoErr != nil {
		return mapPgError(isoErr)
	}
	if !strings.EqualFold(strings.TrimSpace(iso), "read committed") {
		return fmt.Errorf("%w: got %q", storage.ErrTransactionIsolation, iso)
	}
	return nil
}

func buildCreateSeriesParams(series *domain.Series) (CreateSeriesParams, error) {
	candidate, lockedBytes, externalBytes, totalVols, releaseYear, err := prepareSeriesWrite(series, true)
	if err != nil {
		return CreateSeriesParams{}, err
	}
	keys := seriesSortKeys(candidate)
	candidate.TitleSort = keys.TitleSort
	return CreateSeriesParams{
		ID:               candidate.ID,
		LibraryID:        candidate.LibraryID,
		ResolverKey:      cloneStringPtr(candidate.ResolverKey),
		ResolverKeyHash:  seriesResolverKeyHash(candidate.ResolverKey),
		Title:            candidate.Title,
		TitleSort:        candidate.TitleSort,
		ReadingKana:      cloneStringPtr(candidate.ReadingKana),
		Language:         cloneStringPtr(candidate.Language),
		OriginalTitle:    cloneStringPtr(candidate.OriginalTitle),
		RomajiTitle:      cloneStringPtr(candidate.RomajiTitle),
		Franchise:        cloneStringPtr(candidate.Franchise),
		EditionName:      cloneStringPtr(candidate.EditionName),
		Publisher:        cloneStringPtr(candidate.Publisher),
		Imprint:          cloneStringPtr(candidate.Imprint),
		Status:           string(candidate.Status),
		Summary:          cloneStringPtr(candidate.Summary),
		AgeRating:        cloneStringPtr(candidate.AgeRating),
		Genres:           candidate.Genres,
		Tags:             candidate.Tags,
		CoverPolicy:      coverPolicyPtrToStringPtr(candidate.CoverPolicy),
		CoverVolumeID:    cloneStringPtr(candidate.CoverVolumeID),
		CoverImageDigest: cloneStringPtr(candidate.CoverImageDigest),
		LockedFields:     lockedBytes,
		ExternalIds:      externalBytes,
		TotalVolumes:     totalVols,
		ReleaseYear:      releaseYear,
		CreatedAt:        candidate.CreatedAt,
		UpdatedAt:        candidate.UpdatedAt,
		TitleKey:         keys.TitleKey,
		TitleSortKey:     keys.TitleSortKey,
	}, nil
}

// UpdateSeries persists changes to an existing series record.
func (r *CatalogueWriteRepository) UpdateSeries(ctx context.Context, series *domain.Series) error {
	return r.mutateSeries(series, func(candidate domain.Series, lockedBytes, externalBytes []byte, totalVols, releaseYear pgtype.Int4) (Series, error) {
		keys := seriesSortKeys(candidate)
		return r.q.UpdateSeries(ctx, UpdateSeriesParams{
			ID:               candidate.ID,
			LibraryID:        candidate.LibraryID,
			ResolverKey:      cloneStringPtr(candidate.ResolverKey),
			ResolverKeyHash:  seriesResolverKeyHash(candidate.ResolverKey),
			Title:            candidate.Title,
			TitleSort:        keys.TitleSort,
			ReadingKana:      cloneStringPtr(candidate.ReadingKana),
			Language:         cloneStringPtr(candidate.Language),
			OriginalTitle:    cloneStringPtr(candidate.OriginalTitle),
			RomajiTitle:      cloneStringPtr(candidate.RomajiTitle),
			Franchise:        cloneStringPtr(candidate.Franchise),
			EditionName:      cloneStringPtr(candidate.EditionName),
			Publisher:        cloneStringPtr(candidate.Publisher),
			Imprint:          cloneStringPtr(candidate.Imprint),
			Status:           string(candidate.Status),
			Summary:          cloneStringPtr(candidate.Summary),
			AgeRating:        cloneStringPtr(candidate.AgeRating),
			Genres:           candidate.Genres,
			Tags:             candidate.Tags,
			CoverPolicy:      coverPolicyPtrToStringPtr(candidate.CoverPolicy),
			CoverVolumeID:    cloneStringPtr(candidate.CoverVolumeID),
			CoverImageDigest: cloneStringPtr(candidate.CoverImageDigest),
			LockedFields:     lockedBytes,
			ExternalIds:      externalBytes,
			TotalVolumes:     totalVols,
			ReleaseYear:      releaseYear,
			UpdatedAt:        candidate.UpdatedAt,
			TitleKey:         keys.TitleKey,
			TitleSortKey:     keys.TitleSortKey,
		})
	})
}

// UpdateSeriesMetadata updates unlocked metadata columns on an existing series
// without modifying library_id or cover_volume_id, avoiding queuing the deferred
// structural trigger that takes shared locks across all member volumes.
func (r *CatalogueWriteRepository) UpdateSeriesMetadata(ctx context.Context, series *domain.Series) error {
	return r.mutateSeries(series, func(candidate domain.Series, lockedBytes, externalBytes []byte, totalVols, releaseYear pgtype.Int4) (Series, error) {
		keys := seriesSortKeys(candidate)
		return r.q.UpdateSeriesMetadata(ctx, UpdateSeriesMetadataParams{
			ID:               candidate.ID,
			ResolverKey:      cloneStringPtr(candidate.ResolverKey),
			ResolverKeyHash:  seriesResolverKeyHash(candidate.ResolverKey),
			Title:            candidate.Title,
			TitleSort:        keys.TitleSort,
			ReadingKana:      cloneStringPtr(candidate.ReadingKana),
			Language:         cloneStringPtr(candidate.Language),
			OriginalTitle:    cloneStringPtr(candidate.OriginalTitle),
			RomajiTitle:      cloneStringPtr(candidate.RomajiTitle),
			Franchise:        cloneStringPtr(candidate.Franchise),
			EditionName:      cloneStringPtr(candidate.EditionName),
			Publisher:        cloneStringPtr(candidate.Publisher),
			Imprint:          cloneStringPtr(candidate.Imprint),
			Status:           string(candidate.Status),
			Summary:          cloneStringPtr(candidate.Summary),
			AgeRating:        cloneStringPtr(candidate.AgeRating),
			Genres:           candidate.Genres,
			Tags:             candidate.Tags,
			CoverPolicy:      coverPolicyPtrToStringPtr(candidate.CoverPolicy),
			CoverImageDigest: cloneStringPtr(candidate.CoverImageDigest),
			LockedFields:     lockedBytes,
			ExternalIds:      externalBytes,
			TotalVolumes:     totalVols,
			ReleaseYear:      releaseYear,
			UpdatedAt:        candidate.UpdatedAt,
			TitleKey:         keys.TitleKey,
			TitleSortKey:     keys.TitleSortKey,
		})
	})
}

func (r *CatalogueWriteRepository) mutateSeries(
	series *domain.Series,
	exec func(candidate domain.Series, lockedBytes, externalBytes []byte, totalVols, releaseYear pgtype.Int4) (Series, error),
) error {
	candidate, lockedBytes, externalBytes, totalVols, releaseYear, err := prepareSeriesWrite(series, false)
	if err != nil {
		return err
	}

	row, err := exec(candidate, lockedBytes, externalBytes, totalVols, releaseYear)
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	out, err := seriesModelToDomain(row)
	if err != nil {
		return err
	}
	*series = out
	return nil
}

// CreateVolume persists a new volume record. Memberships and assets are persisted separately.
func (r *CatalogueWriteRepository) CreateVolume(ctx context.Context, volume *domain.Volume) error {
	candidate, externalBytes, lockedBytes, pageCount, err := prepareVolumeWrite(volume, true)
	if err != nil {
		return err
	}
	keys := volumeSortKeys(candidate)

	row, err := r.q.CreateVolume(ctx, CreateVolumeParams{
		ID:                 candidate.ID,
		LibraryID:          candidate.LibraryID,
		Kind:               string(candidate.Kind),
		Number:             optFloat64ToFloat8(candidate.Number),
		ChapterStart:       optFloat64ToFloat8(candidate.ChapterStart),
		ChapterEnd:         optFloat64ToFloat8(candidate.ChapterEnd),
		ChapterRangeSource: chapterRangeSourcePtrToStringPtr(candidate.ChapterRangeSource),
		Title:              cloneStringPtr(candidate.Title),
		TitleSort:          cloneStringPtr(candidate.TitleSort),
		Summary:            cloneStringPtr(candidate.Summary),
		ReleaseDate:        optTimeToPgDate(candidate.ReleaseDate),
		PageCount:          pageCount,
		PreferredAssetID:   cloneStringPtr(candidate.PreferredAssetID),
		ExternalIds:        externalBytes,
		LockedFields:       lockedBytes,
		CreatedAt:          candidate.CreatedAt,
		UpdatedAt:          candidate.UpdatedAt,
		TitleKey:           keys.TitleKey,
		TitleSortKey:       keys.TitleSortKey,
	})
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	out, err := volumeModelToDomain(row)
	if err != nil {
		return err
	}
	*volume = out
	return nil
}

// GetVolumeByID retrieves a volume by ID for system operations.
func (r *CatalogueWriteRepository) GetVolumeByID(ctx context.Context, id string) (*domain.Volume, error) {
	return r.fetchVolumeByID(ctx, id, r.q.GetVolumeByIDForWrite)
}

// GetVolumeByIDForUpdate retrieves and locks a volume row FOR UPDATE within an
// active transaction so concurrent curator edits and field locks are observed
// before merging or updating.
func (r *CatalogueWriteRepository) GetVolumeByIDForUpdate(ctx context.Context, id string) (*domain.Volume, error) {
	return r.fetchVolumeByID(ctx, id, r.q.GetVolumeByIDForWriteForUpdate)
}

func (r *CatalogueWriteRepository) fetchVolumeByID(
	ctx context.Context,
	id string,
	query func(context.Context, string) (Volume, error),
) (*domain.Volume, error) {
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptyVolumeID
	}
	row, err := query(ctx, id)
	if err != nil {
		return nil, mapPgError(err)
	}
	out, err := volumeModelToDomain(row)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// FindVolumesByPrimarySeriesKindNumber returns volumes in libraryID whose primary
// membership targets seriesID and whose kind and number match, locking them FOR UPDATE
// and rechecking the primary membership and tuple under the acquired lock.
func (r *CatalogueWriteRepository) FindVolumesByPrimarySeriesKindNumber(
	ctx context.Context,
	libraryID, seriesID string,
	kind domain.VolumeKind,
	number float64,
) ([]domain.Volume, error) {
	if strings.TrimSpace(libraryID) == "" {
		return nil, domain.ErrEmptyLibraryID
	}
	if strings.TrimSpace(seriesID) == "" {
		return nil, domain.ErrEmptySeriesID
	}
	if !kind.IsValid() {
		return nil, domain.ErrInvalidVolumeKind
	}
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return nil, errors.New("volume number must be finite")
	}
	if number == 0 {
		number = 0
	}

	numParam := pgtype.Float8{Float64: number, Valid: true}
	candidateIDs, err := r.q.FindVolumesByPrimarySeriesKindNumberForUpdate(ctx, FindVolumesByPrimarySeriesKindNumberForUpdateParams{
		SeriesID:  seriesID,
		LibraryID: libraryID,
		Kind:      string(kind),
		Number:    numParam,
	})
	if err != nil {
		return nil, mapPgError(err)
	}
	if len(candidateIDs) == 0 {
		return nil, nil
	}

	rows, err := r.q.GetVerifiedVolumesByPrimarySeriesKindNumberForUpdate(ctx, GetVerifiedVolumesByPrimarySeriesKindNumberForUpdateParams{
		SeriesID:  seriesID,
		LibraryID: libraryID,
		Kind:      string(kind),
		Number:    numParam,
		VolumeIds: candidateIDs,
	})
	if err != nil {
		return nil, mapPgError(err)
	}
	out := make([]domain.Volume, len(rows))
	for i, row := range rows {
		vol, convErr := volumeModelToDomain(row)
		if convErr != nil {
			return nil, convErr
		}
		out[i] = vol
	}
	return out, nil
}

// UpdateVolume persists changes to an existing volume record.
func (r *CatalogueWriteRepository) UpdateVolume(ctx context.Context, volume *domain.Volume) error {
	candidate, externalBytes, lockedBytes, pageCount, err := prepareVolumeWrite(volume, false)
	if err != nil {
		return err
	}
	keys := volumeSortKeys(candidate)

	row, err := r.q.UpdateVolume(ctx, UpdateVolumeParams{
		ID:                 candidate.ID,
		LibraryID:          candidate.LibraryID,
		Kind:               string(candidate.Kind),
		Number:             optFloat64ToFloat8(candidate.Number),
		ChapterStart:       optFloat64ToFloat8(candidate.ChapterStart),
		ChapterEnd:         optFloat64ToFloat8(candidate.ChapterEnd),
		ChapterRangeSource: chapterRangeSourcePtrToStringPtr(candidate.ChapterRangeSource),
		Title:              cloneStringPtr(candidate.Title),
		TitleSort:          cloneStringPtr(candidate.TitleSort),
		Summary:            cloneStringPtr(candidate.Summary),
		ReleaseDate:        optTimeToPgDate(candidate.ReleaseDate),
		PageCount:          pageCount,
		PreferredAssetID:   cloneStringPtr(candidate.PreferredAssetID),
		ExternalIds:        externalBytes,
		LockedFields:       lockedBytes,
		UpdatedAt:          candidate.UpdatedAt,
		TitleKey:           keys.TitleKey,
		TitleSortKey:       keys.TitleSortKey,
	})
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	out, err := volumeModelToDomain(row)
	if err != nil {
		return err
	}
	out.Memberships = slices.Clone(volume.Memberships)
	out.Assets = slices.Clone(volume.Assets)
	*volume = out
	return nil
}

// CreateAsset persists a new media asset and any initial digests supplied in asset.Digests.
func (r *CatalogueWriteRepository) CreateAsset(ctx context.Context, asset *domain.MediaAsset) error {
	prepared, err := prepareAssetWrite(asset, true)
	if err != nil {
		return err
	}
	digests, err := prepareInitialAssetDigests(prepared.candidate.ID, prepared.candidate.CreatedAt, prepared.candidate.Digests)
	if err != nil {
		return err
	}

	insert := func(q *Queries) error {
		row, err := q.CreateMediaAsset(ctx, CreateMediaAssetParams{
			ID:              prepared.candidate.ID,
			VolumeID:        prepared.candidate.VolumeID,
			LibraryRootID:   prepared.candidate.LibraryRootID,
			RelPathBytes:    slices.Clone(prepared.candidate.RelPathBytes),
			RelPathDisplay:  prepared.candidate.RelPathDisplay,
			RelPathMatch:    prepared.candidate.RelPathMatch,
			FileSize:        prepared.candidate.FileSize,
			FileMtime:       normalizeOptionalTimeUTC(prepared.candidate.FileMtime),
			Format:          string(prepared.candidate.Format),
			PageCount:       prepared.pageCount,
			CoverPageIndex:  prepared.coverPageIndex,
			SuppressedPages: prepared.suppressedPages,
			Diagnostics:     prepared.diagnosticsBytes,
			MissingSince:    normalizeOptionalTimeUTC(prepared.candidate.MissingSince),
			RetiredAt:       normalizeOptionalTimeUTC(prepared.candidate.RetiredAt),
			CreatedAt:       prepared.candidate.CreatedAt,
			UpdatedAt:       prepared.candidate.UpdatedAt,
		})
		if err != nil {
			return mapCatalogueWriteError(err)
		}

		insertedDigests := make([]domain.AssetDigest, 0, len(digests))
		for _, d := range digests {
			dRow, err := q.InsertAssetDigest(ctx, InsertAssetDigestParams{
				AssetID:    d.AssetID,
				Kind:       string(d.Kind),
				Value:      d.Value,
				IsCurrent:  d.IsCurrent,
				Reason:     string(d.Reason),
				RecordedAt: d.RecordedAt,
			})
			if err != nil {
				return mapCatalogueWriteError(err)
			}
			insertedDigests = append(insertedDigests, assetDigestModelToDomain(dRow))
		}

		out, err := mediaAssetModelToDomain(row)
		if err != nil {
			return err
		}
		if len(insertedDigests) > 0 {
			out.Digests = insertedDigests
		}
		*asset = out
		return nil
	}

	if len(digests) == 0 {
		return insert(r.q)
	}
	return runWriteTx(ctx, r.tx, r.scope, "create asset", insert)
}

// GetAssetByID retrieves a media asset by ID along with its current and historical digests.
func (r *CatalogueWriteRepository) GetAssetByID(ctx context.Context, id string) (*domain.MediaAsset, error) {
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptyAssetID
	}
	return r.fetchAssetWithDigestsByID(ctx, id)
}

// GetAssetByIDForUpdate locks the media asset row FOR UPDATE within an active
// transaction and retrieves it along with its current and historical digests.
func (r *CatalogueWriteRepository) GetAssetByIDForUpdate(ctx context.Context, id string) (*domain.MediaAsset, error) {
	if r.scope == nil {
		return nil, storage.ErrTransactionRequired
	}
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptyAssetID
	}
	if _, err := r.q.LockMediaAssetForUpdate(ctx, id); err != nil {
		return nil, mapPgError(err)
	}
	return r.fetchAssetWithDigestsByID(ctx, id)
}

func (r *CatalogueWriteRepository) fetchAssetWithDigestsByID(ctx context.Context, id string) (*domain.MediaAsset, error) {
	rows, err := r.q.GetMediaAssetWithDigestsByIDForWrite(ctx, id)
	if err != nil {
		return nil, mapPgError(err)
	}
	if len(rows) == 0 {
		return nil, storage.ErrNotFound
	}
	assets, err := mapJoinedAssetRows(rows, func(row GetMediaAssetWithDigestsByIDForWriteRow) joinedAssetDigestRow {
		return joinedAssetDigestRow{
			asset:            row.MediaAsset,
			digestKind:       row.DigestKind,
			digestValue:      row.DigestValue,
			digestIsCurrent:  row.DigestIsCurrent,
			digestReason:     row.DigestReason,
			digestRecordedAt: row.DigestRecordedAt,
		}
	})
	if err != nil {
		return nil, err
	}
	return &assets[0], nil
}

// UpdateAsset persists changes to an existing media asset record.
func (r *CatalogueWriteRepository) UpdateAsset(ctx context.Context, asset *domain.MediaAsset) error {
	prepared, err := prepareAssetWrite(asset, false)
	if err != nil {
		return err
	}

	row, err := r.q.UpdateMediaAsset(ctx, UpdateMediaAssetParams{
		ID:              prepared.candidate.ID,
		VolumeID:        prepared.candidate.VolumeID,
		LibraryRootID:   prepared.candidate.LibraryRootID,
		RelPathBytes:    slices.Clone(prepared.candidate.RelPathBytes),
		RelPathDisplay:  prepared.candidate.RelPathDisplay,
		RelPathMatch:    prepared.candidate.RelPathMatch,
		FileSize:        prepared.candidate.FileSize,
		FileMtime:       normalizeOptionalTimeUTC(prepared.candidate.FileMtime),
		Format:          string(prepared.candidate.Format),
		PageCount:       prepared.pageCount,
		CoverPageIndex:  prepared.coverPageIndex,
		SuppressedPages: prepared.suppressedPages,
		Diagnostics:     prepared.diagnosticsBytes,
		MissingSince:    normalizeOptionalTimeUTC(prepared.candidate.MissingSince),
		RetiredAt:       normalizeOptionalTimeUTC(prepared.candidate.RetiredAt),
		UpdatedAt:       prepared.candidate.UpdatedAt,
	})
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	out, err := mediaAssetModelToDomain(row)
	if err != nil {
		return err
	}
	out.Digests = slices.Clone(asset.Digests)
	*asset = out
	return nil
}

// UpdateAssetContent persists content, metadata-derived layout, and diagnostics
// changes to an existing media asset without altering its volume or location.
func (r *CatalogueWriteRepository) UpdateAssetContent(ctx context.Context, asset *domain.MediaAsset) error {
	prepared, err := prepareAssetWrite(asset, false)
	if err != nil {
		return err
	}

	row, err := r.q.UpdateMediaAssetContent(ctx, UpdateMediaAssetContentParams{
		ID:              prepared.candidate.ID,
		FileSize:        prepared.candidate.FileSize,
		FileMtime:       normalizeOptionalTimeUTC(prepared.candidate.FileMtime),
		Format:          string(prepared.candidate.Format),
		PageCount:       prepared.pageCount,
		CoverPageIndex:  prepared.coverPageIndex,
		SuppressedPages: prepared.suppressedPages,
		Diagnostics:     prepared.diagnosticsBytes,
		UpdatedAt:       prepared.candidate.UpdatedAt,
	})
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	out, err := mediaAssetModelToDomain(row)
	if err != nil {
		return err
	}
	out.Digests = slices.Clone(asset.Digests)
	*asset = out
	return nil
}

// UpdateAssetLocation updates an asset's library root and relative path while preserving its ID,
// volume assignment, digests, and reading progress.
func (r *CatalogueWriteRepository) UpdateAssetLocation(
	ctx context.Context,
	assetID string,
	libraryRootID string,
	relPath domain.PathIdentity,
	updatedAt time.Time,
) error {
	if strings.TrimSpace(assetID) == "" {
		return domain.ErrEmptyAssetID
	}
	if strings.TrimSpace(libraryRootID) == "" {
		return domain.ErrEmptyLibraryRootID
	}
	resolved, err := resolveAssetPathIdentity(relPath)
	if err != nil {
		return err
	}
	ts := normalizeTimestampOrNow(updatedAt)

	_, err = r.q.UpdateMediaAssetLocation(ctx, UpdateMediaAssetLocationParams{
		ID:              assetID,
		LibraryRootID:   libraryRootID,
		RelPathBytes:    slices.Clone(resolved.Bytes),
		RelPathDisplay:  resolved.Display,
		RelPathMatch:    resolved.Match,
		UpdatedAt:       ts,
		InvalidUtf8Path: resolved.InvalidUTF8,
	})
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	return nil
}

// ListAssetsByRoot returns all media assets belonging to libraryRootID along with their current digests.
func (r *CatalogueWriteRepository) ListAssetsByRoot(ctx context.Context, libraryRootID string) ([]domain.MediaAsset, error) {
	return listAssetsWithDigests(libraryRootID, domain.ErrEmptyLibraryRootID,
		func(id string) ([]ListMediaAssetsWithCurrentDigestsByRootRow, error) {
			return r.q.ListMediaAssetsWithCurrentDigestsByRoot(ctx, id)
		},
		func(row ListMediaAssetsWithCurrentDigestsByRootRow) joinedAssetDigestRow {
			return joinedAssetDigestRow{
				asset:            row.MediaAsset,
				digestKind:       row.DigestKind,
				digestValue:      row.DigestValue,
				digestIsCurrent:  row.DigestIsCurrent,
				digestReason:     row.DigestReason,
				digestRecordedAt: row.DigestRecordedAt,
			}
		},
	)
}

// ListAssetsByLibrary returns all media assets across all roots of libraryID along
// with both their current and historical digests.
func (r *CatalogueWriteRepository) ListAssetsByLibrary(ctx context.Context, libraryID string) ([]domain.MediaAsset, error) {
	return listAssetsWithDigests(libraryID, domain.ErrEmptyLibraryID,
		func(id string) ([]ListMediaAssetsWithAllDigestsByLibraryRow, error) {
			return r.q.ListMediaAssetsWithAllDigestsByLibrary(ctx, id)
		},
		func(row ListMediaAssetsWithAllDigestsByLibraryRow) joinedAssetDigestRow {
			return joinedAssetDigestRow{
				asset:            row.MediaAsset,
				digestKind:       row.DigestKind,
				digestValue:      row.DigestValue,
				digestIsCurrent:  row.DigestIsCurrent,
				digestReason:     row.DigestReason,
				digestRecordedAt: row.DigestRecordedAt,
			}
		},
	)
}

func listAssetsWithDigests[R any](
	id string,
	emptyErr error,
	fetch func(string) ([]R, error),
	convert func(R) joinedAssetDigestRow,
) ([]domain.MediaAsset, error) {
	if strings.TrimSpace(id) == "" {
		return nil, emptyErr
	}
	rows, err := fetch(id)
	if err != nil {
		return nil, mapPgError(err)
	}
	return mapJoinedAssetRows(rows, convert)
}

// DeferAssetPathUniqueness defers the (library_root_id, rel_path_bytes) unique
// constraint check until CheckAssetPathUniqueness or commit within the active
// transaction.
func (r *CatalogueWriteRepository) DeferAssetPathUniqueness(ctx context.Context) error {
	if r.scope == nil {
		return storage.ErrTransactionRequired
	}
	_, err := r.scope.tx.Exec(ctx, "SET CONSTRAINTS media_assets_library_root_id_rel_path_bytes_key DEFERRED")
	return mapPgError(err)
}

// CheckAssetPathUniqueness immediately checks and restores immediate enforcement
// of the (library_root_id, rel_path_bytes) unique constraint within the active
// transaction.
func (r *CatalogueWriteRepository) CheckAssetPathUniqueness(ctx context.Context) error {
	if r.scope == nil {
		return storage.ErrTransactionRequired
	}
	_, err := r.scope.tx.Exec(ctx, "SET CONSTRAINTS media_assets_library_root_id_rel_path_bytes_key IMMEDIATE")
	return mapCatalogueWriteError(err)
}

// RecordAssetDigest records a new current digest for (digest.AssetID, digest.Kind),
// demoting any prior current digest of that kind to is_current = FALSE.
func (r *CatalogueWriteRepository) RecordAssetDigest(ctx context.Context, digest *domain.AssetDigest) error {
	if digest == nil {
		return errors.New("asset digest cannot be nil")
	}
	candidate := *digest
	if err := candidate.Validate(); err != nil {
		return err
	}
	candidate.RecordedAt = normalizeTimestampOrNow(candidate.RecordedAt)
	candidate.IsCurrent = true

	return runWriteTx(ctx, r.tx, r.scope, "record asset digest", func(q *Queries) error {
		if _, err := q.LockMediaAssetForUpdate(ctx, candidate.AssetID); err != nil {
			return mapPgError(err)
		}
		if err := q.DemoteCurrentAssetDigests(ctx, DemoteCurrentAssetDigestsParams{
			AssetID: candidate.AssetID,
			Kind:    string(candidate.Kind),
		}); err != nil {
			return mapPgError(err)
		}
		row, err := q.UpsertCurrentAssetDigest(ctx, UpsertCurrentAssetDigestParams{
			AssetID:    candidate.AssetID,
			Kind:       string(candidate.Kind),
			Value:      candidate.Value,
			Reason:     string(candidate.Reason),
			RecordedAt: candidate.RecordedAt,
		})
		if err != nil {
			return mapCatalogueWriteError(err)
		}
		*digest = assetDigestModelToDomain(row)
		return nil
	})
}

// FindAssetsByDigest looks up media assets within libraryID matching (kind, value)
// across both current and historical asset_digests rows.
func (r *CatalogueWriteRepository) FindAssetsByDigest(
	ctx context.Context,
	libraryID string,
	kind domain.DigestKind,
	value string,
) ([]domain.MediaAsset, error) {
	if strings.TrimSpace(libraryID) == "" {
		return nil, domain.ErrEmptyLibraryID
	}
	if strings.TrimSpace(string(kind)) == "" {
		return nil, domain.ErrInvalidDigestKind
	}
	if strings.TrimSpace(value) == "" {
		return nil, domain.ErrEmptyDigestValue
	}

	rows, err := r.q.FindMediaAssetsWithDigestsByDigestInLibrary(ctx, FindMediaAssetsWithDigestsByDigestInLibraryParams{
		LibraryID: libraryID,
		Kind:      string(kind),
		Value:     value,
	})
	if err != nil {
		return nil, mapPgError(err)
	}
	return mapJoinedAssetRows(rows, func(row FindMediaAssetsWithDigestsByDigestInLibraryRow) joinedAssetDigestRow {
		return joinedAssetDigestRow{
			asset:            row.MediaAsset,
			digestKind:       row.DigestKind,
			digestValue:      row.DigestValue,
			digestIsCurrent:  row.DigestIsCurrent,
			digestReason:     row.DigestReason,
			digestRecordedAt: row.DigestRecordedAt,
		}
	})
}

type joinedAssetDigestRow struct {
	asset            MediaAsset
	digestKind       *string
	digestValue      *string
	digestIsCurrent  pgtype.Bool
	digestReason     *string
	digestRecordedAt *time.Time
}

func mapJoinedAssetRows[R any](rows []R, convert func(R) joinedAssetDigestRow) ([]domain.MediaAsset, error) {
	joined := make([]joinedAssetDigestRow, len(rows))
	for i, row := range rows {
		joined[i] = convert(row)
	}
	return foldJoinedAssetDigests(joined)
}

func foldJoinedAssetDigests(rows []joinedAssetDigestRow) ([]domain.MediaAsset, error) {
	out := make([]domain.MediaAsset, 0, len(rows))
	for _, r := range rows {
		if len(out) == 0 || out[len(out)-1].ID != r.asset.ID {
			asset, err := mediaAssetModelToDomain(r.asset)
			if err != nil {
				return nil, err
			}
			out = append(out, asset)
		}
		if r.digestKind != nil && r.digestValue != nil && r.digestIsCurrent.Valid && r.digestReason != nil && r.digestRecordedAt != nil {
			out[len(out)-1].Digests = append(out[len(out)-1].Digests, assetDigestModelToDomain(AssetDigest{
				AssetID:    r.asset.ID,
				Kind:       *r.digestKind,
				Value:      *r.digestValue,
				IsCurrent:  r.digestIsCurrent.Bool,
				Reason:     *r.digestReason,
				RecordedAt: *r.digestRecordedAt,
			}))
		}
	}
	return out, nil
}

func prepareSeriesWrite(series *domain.Series, isCreate bool) (domain.Series, []byte, []byte, pgtype.Int4, pgtype.Int4, error) {
	if series == nil {
		return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, errors.New("series cannot be nil")
	}
	candidate := *series
	if isCreate && candidate.ID == "" {
		id, err := domain.NewID()
		if err != nil {
			return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, fmt.Errorf("generating series ID: %w", err)
		}
		candidate.ID = id
	}
	if candidate.TitleSort == "" {
		candidate.TitleSort = candidate.Title
	}
	if candidate.Status == "" {
		candidate.Status = domain.SeriesStatusOngoing
	}
	if candidate.Genres == nil {
		candidate.Genres = []string{}
	} else {
		candidate.Genres = slices.Clone(candidate.Genres)
	}
	if candidate.Tags == nil {
		candidate.Tags = []string{}
	} else {
		candidate.Tags = slices.Clone(candidate.Tags)
	}
	if err := candidate.Validate(); err != nil {
		return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, err
	}
	candidate.CreatedAt, candidate.UpdatedAt = normalizeWriteTimestamps(candidate.CreatedAt, candidate.UpdatedAt, isCreate)

	lockedBytes, err := encodeJSONOrEmptyObject(candidate.LockedFields)
	if err != nil {
		return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, fmt.Errorf("encoding series locked_fields: %w", err)
	}
	externalBytes, err := encodeJSONOrEmptyObject(candidate.ExternalIDs)
	if err != nil {
		return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, fmt.Errorf("encoding series external_ids: %w", err)
	}
	totalVols, err := optIntToInt4("total_volumes", candidate.TotalVolumes)
	if err != nil {
		return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, err
	}
	releaseYear, err := optIntToInt4("release_year", candidate.ReleaseYear)
	if err != nil {
		return domain.Series{}, nil, nil, pgtype.Int4{}, pgtype.Int4{}, err
	}
	return candidate, lockedBytes, externalBytes, totalVols, releaseYear, nil
}

func prepareVolumeWrite(volume *domain.Volume, isCreate bool) (domain.Volume, []byte, []byte, int32, error) {
	if volume == nil {
		return domain.Volume{}, nil, nil, 0, errors.New("volume cannot be nil")
	}
	candidate := *volume
	if isCreate && candidate.ID == "" {
		id, err := domain.NewID()
		if err != nil {
			return domain.Volume{}, nil, nil, 0, fmt.Errorf("generating volume ID: %w", err)
		}
		candidate.ID = id
	}
	if candidate.Kind == "" {
		candidate.Kind = domain.VolumeKindVolume
	}
	if err := candidate.Validate(); err != nil {
		return domain.Volume{}, nil, nil, 0, err
	}
	if err := validateVolumeFloats(candidate); err != nil {
		return domain.Volume{}, nil, nil, 0, err
	}
	if candidate.PageCount > math.MaxInt32 {
		return domain.Volume{}, nil, nil, 0, fmt.Errorf("volume page_count %d exceeds int32 range", candidate.PageCount)
	}
	candidate.CreatedAt, candidate.UpdatedAt = normalizeWriteTimestamps(candidate.CreatedAt, candidate.UpdatedAt, isCreate)

	externalBytes, err := encodeJSONOrEmptyObject(candidate.ExternalIDs)
	if err != nil {
		return domain.Volume{}, nil, nil, 0, fmt.Errorf("encoding volume external_ids: %w", err)
	}
	lockedBytes, err := encodeJSONOrEmptyObject(candidate.LockedFields)
	if err != nil {
		return domain.Volume{}, nil, nil, 0, fmt.Errorf("encoding volume locked_fields: %w", err)
	}
	return candidate, externalBytes, lockedBytes, int32(candidate.PageCount), nil
}

type preparedAssetWrite struct {
	candidate        domain.MediaAsset
	pageCount        int32
	coverPageIndex   int32
	suppressedPages  []int32
	diagnosticsBytes []byte
}

func prepareAssetWrite(asset *domain.MediaAsset, isCreate bool) (preparedAssetWrite, error) {
	if asset == nil {
		return preparedAssetWrite{}, errors.New("media asset cannot be nil")
	}
	candidate := *asset
	if isCreate && candidate.ID == "" {
		id, err := domain.NewID()
		if err != nil {
			return preparedAssetWrite{}, fmt.Errorf("generating media asset ID: %w", err)
		}
		candidate.ID = id
	}
	resolvedPath, err := resolveAssetPathIdentity(domain.PathIdentity{
		Bytes:   candidate.RelPathBytes,
		Display: candidate.RelPathDisplay,
		Match:   candidate.RelPathMatch,
	})
	if err != nil {
		return preparedAssetWrite{}, err
	}
	candidate.RelPathBytes = resolvedPath.Bytes
	candidate.RelPathDisplay = resolvedPath.Display
	candidate.RelPathMatch = resolvedPath.Match
	candidate.Diagnostics.InvalidUTF8Path = resolvedPath.InvalidUTF8

	if err := candidate.Validate(); err != nil {
		return preparedAssetWrite{}, err
	}
	if candidate.PageCount > math.MaxInt32 {
		return preparedAssetWrite{}, fmt.Errorf("asset page_count %d exceeds int32 range", candidate.PageCount)
	}
	if candidate.CoverPageIndex > math.MaxInt32 {
		return preparedAssetWrite{}, fmt.Errorf("asset cover_page_index %d exceeds int32 range", candidate.CoverPageIndex)
	}
	suppressed, err := intSliceToInt32(candidate.SuppressedPages)
	if err != nil {
		return preparedAssetWrite{}, err
	}

	candidate.CreatedAt, candidate.UpdatedAt = normalizeWriteTimestamps(candidate.CreatedAt, candidate.UpdatedAt, isCreate)
	candidate.Diagnostics.ImageCodecs = slices.Clone(candidate.Diagnostics.ImageCodecs)
	diagnosticsBytes, err := json.Marshal(candidate.Diagnostics)
	if err != nil {
		return preparedAssetWrite{}, fmt.Errorf("encoding asset diagnostics: %w", err)
	}

	return preparedAssetWrite{
		candidate:        candidate,
		pageCount:        int32(candidate.PageCount),
		coverPageIndex:   int32(candidate.CoverPageIndex),
		suppressedPages:  suppressed,
		diagnosticsBytes: diagnosticsBytes,
	}, nil
}

func prepareInitialAssetDigests(assetID string, defaultRecordedAt time.Time, digests []domain.AssetDigest) ([]domain.AssetDigest, error) {
	if len(digests) == 0 {
		return nil, nil
	}
	out := make([]domain.AssetDigest, len(digests))
	for i, d := range digests {
		if d.AssetID == "" {
			d.AssetID = assetID
		} else if d.AssetID != assetID {
			return nil, fmt.Errorf("asset digest asset_id %q does not match asset %q", d.AssetID, assetID)
		}
		if d.RecordedAt.IsZero() {
			d.RecordedAt = defaultRecordedAt
		} else {
			d.RecordedAt = d.RecordedAt.UTC()
		}
		if err := d.Validate(); err != nil {
			return nil, err
		}
		out[i] = d
	}
	return out, nil
}

func resolveAssetPathIdentity(p domain.PathIdentity) (domain.PathIdentity, error) {
	if err := domain.ValidateRelativePathBytes(p.Bytes); err != nil {
		return domain.PathIdentity{}, err
	}
	expected := domain.NewPathIdentity(p.Bytes)
	if p.Display == "" && p.Match == "" {
		return expected, nil
	}
	if p.Display != expected.Display || p.Match != expected.Match {
		return domain.PathIdentity{}, domain.ErrInvalidPathIdentity
	}
	return expected, nil
}

func validateVolumeFloats(v domain.Volume) error {
	if v.Number != nil && (math.IsNaN(*v.Number) || math.IsInf(*v.Number, 0)) {
		return errors.New("volume number must be finite")
	}
	if v.ChapterStart != nil && (math.IsNaN(*v.ChapterStart) || math.IsInf(*v.ChapterStart, 0)) {
		return domain.ErrInvalidChapterRange
	}
	if v.ChapterEnd != nil && (math.IsNaN(*v.ChapterEnd) || math.IsInf(*v.ChapterEnd, 0)) {
		return domain.ErrInvalidChapterRange
	}
	return nil
}

func normalizeWriteTimestamps(createdAt, updatedAt time.Time, isCreate bool) (time.Time, time.Time) {
	now := time.Now().UTC()
	if createdAt.IsZero() {
		createdAt = now
	} else {
		createdAt = createdAt.UTC()
	}
	if updatedAt.IsZero() {
		if isCreate {
			updatedAt = createdAt
		} else {
			updatedAt = now
		}
	} else {
		updatedAt = updatedAt.UTC()
	}
	return createdAt, updatedAt
}

func normalizeTimestampOrNow(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now().UTC()
	}
	return t.UTC()
}

func encodeJSONOrEmptyObject[M ~map[string]V, V any](m M) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func optIntToInt4(field string, v *int) (pgtype.Int4, error) {
	if v == nil {
		return pgtype.Int4{}, nil
	}
	if *v < math.MinInt32 || *v > math.MaxInt32 {
		return pgtype.Int4{}, fmt.Errorf("%s %d exceeds int32 range", field, *v)
	}
	return pgtype.Int4{Int32: int32(*v), Valid: true}, nil
}

func optFloat64ToFloat8(v *float64) pgtype.Float8 {
	if v == nil {
		return pgtype.Float8{}
	}
	val := *v
	if val == 0 {
		val = 0
	}
	return pgtype.Float8{Float64: val, Valid: true}
}

func optTimeToPgDate(t *time.Time) pgtype.Date {
	if t == nil {
		return pgtype.Date{}
	}
	utc := t.UTC()
	return pgtype.Date{
		Time:  time.Date(utc.Year(), utc.Month(), utc.Day(), 0, 0, 0, 0, time.UTC),
		Valid: true,
	}
}

func intSliceToInt32(in []int) ([]int32, error) {
	if len(in) == 0 {
		return []int32{}, nil
	}
	out := make([]int32, len(in))
	for i, v := range in {
		if v < math.MinInt32 || v > math.MaxInt32 {
			return nil, fmt.Errorf("suppressed page index %d exceeds int32 range", v)
		}
		out[i] = int32(v)
	}
	return out, nil
}

func coverPolicyPtrToStringPtr(p *domain.CoverPolicy) *string {
	if p == nil {
		return nil
	}
	s := string(*p)
	return &s
}

func chapterRangeSourcePtrToStringPtr(s *domain.ChapterRangeSource) *string {
	if s == nil {
		return nil
	}
	val := string(*s)
	return &val
}

func seriesModelToDomain(row Series) (domain.Series, error) {
	lockedFields, err := decodeFieldLocks(row.LockedFields)
	if err != nil {
		return domain.Series{}, fmt.Errorf("decoding series locked_fields: %w", err)
	}
	externalIDs, err := decodeJSONMap(row.ExternalIds)
	if err != nil {
		return domain.Series{}, fmt.Errorf("decoding series external_ids: %w", err)
	}

	var coverPolicy *domain.CoverPolicy
	if row.CoverPolicy != nil {
		cp := domain.CoverPolicy(*row.CoverPolicy)
		coverPolicy = &cp
	}
	var totalVolumes *int
	if row.TotalVolumes.Valid {
		tv := int(row.TotalVolumes.Int32)
		totalVolumes = &tv
	}
	var releaseYear *int
	if row.ReleaseYear.Valid {
		ry := int(row.ReleaseYear.Int32)
		releaseYear = &ry
	}

	genres := slices.Clone(row.Genres)
	if genres == nil {
		genres = []string{}
	}
	tags := slices.Clone(row.Tags)
	if tags == nil {
		tags = []string{}
	}

	return domain.Series{
		ID:               row.ID,
		LibraryID:        row.LibraryID,
		ResolverKey:      cloneStringPtr(row.ResolverKey),
		Title:            row.Title,
		TitleSort:        row.TitleSort,
		ReadingKana:      cloneStringPtr(row.ReadingKana),
		Language:         cloneStringPtr(row.Language),
		OriginalTitle:    cloneStringPtr(row.OriginalTitle),
		RomajiTitle:      cloneStringPtr(row.RomajiTitle),
		Franchise:        cloneStringPtr(row.Franchise),
		EditionName:      cloneStringPtr(row.EditionName),
		Publisher:        cloneStringPtr(row.Publisher),
		Imprint:          cloneStringPtr(row.Imprint),
		Status:           domain.SeriesStatus(row.Status),
		Summary:          cloneStringPtr(row.Summary),
		AgeRating:        cloneStringPtr(row.AgeRating),
		Genres:           genres,
		Tags:             tags,
		CoverPolicy:      coverPolicy,
		CoverVolumeID:    cloneStringPtr(row.CoverVolumeID),
		CoverImageDigest: cloneStringPtr(row.CoverImageDigest),
		LockedFields:     lockedFields,
		ExternalIDs:      externalIDs,
		TotalVolumes:     totalVolumes,
		ReleaseYear:      releaseYear,
		CreatedAt:        row.CreatedAt.UTC(),
		UpdatedAt:        row.UpdatedAt.UTC(),
	}, nil
}

func volumeModelToDomain(row Volume) (domain.Volume, error) {
	externalIDs, err := decodeJSONMap(row.ExternalIds)
	if err != nil {
		return domain.Volume{}, fmt.Errorf("decoding volume external_ids: %w", err)
	}
	lockedFields, err := decodeFieldLocks(row.LockedFields)
	if err != nil {
		return domain.Volume{}, fmt.Errorf("decoding volume locked_fields: %w", err)
	}

	var number, chapterStart, chapterEnd *float64
	if row.Number.Valid {
		n := row.Number.Float64
		number = &n
	}
	if row.ChapterStart.Valid {
		cs := row.ChapterStart.Float64
		chapterStart = &cs
	}
	if row.ChapterEnd.Valid {
		ce := row.ChapterEnd.Float64
		chapterEnd = &ce
	}
	var chapterRangeSource *domain.ChapterRangeSource
	if row.ChapterRangeSource != nil {
		crs := domain.ChapterRangeSource(*row.ChapterRangeSource)
		chapterRangeSource = &crs
	}
	var releaseDate *time.Time
	if row.ReleaseDate.Valid {
		rd := row.ReleaseDate.Time.UTC()
		releaseDate = &rd
	}

	return domain.Volume{
		ID:                 row.ID,
		LibraryID:          row.LibraryID,
		Kind:               domain.VolumeKind(row.Kind),
		Number:             number,
		ChapterStart:       chapterStart,
		ChapterEnd:         chapterEnd,
		ChapterRangeSource: chapterRangeSource,
		Title:              cloneStringPtr(row.Title),
		TitleSort:          cloneStringPtr(row.TitleSort),
		Summary:            cloneStringPtr(row.Summary),
		ReleaseDate:        releaseDate,
		PageCount:          int(row.PageCount),
		PreferredAssetID:   cloneStringPtr(row.PreferredAssetID),
		ExternalIDs:        externalIDs,
		LockedFields:       lockedFields,
		CreatedAt:          row.CreatedAt.UTC(),
		UpdatedAt:          row.UpdatedAt.UTC(),
	}, nil
}

func mediaAssetModelToDomain(row MediaAsset) (domain.MediaAsset, error) {
	diagnostics, err := decodeAssetDiagnostics(row.Diagnostics)
	if err != nil {
		return domain.MediaAsset{}, fmt.Errorf("decoding asset diagnostics: %w", err)
	}
	return domain.MediaAsset{
		ID:              row.ID,
		VolumeID:        row.VolumeID,
		LibraryRootID:   row.LibraryRootID,
		RelPathBytes:    slices.Clone(row.RelPathBytes),
		RelPathDisplay:  row.RelPathDisplay,
		RelPathMatch:    row.RelPathMatch,
		FileSize:        row.FileSize,
		FileMtime:       normalizeOptionalTimeUTC(row.FileMtime),
		Format:          domain.MediaFormat(row.Format),
		PageCount:       int(row.PageCount),
		CoverPageIndex:  int(row.CoverPageIndex),
		SuppressedPages: int32SliceToInt(row.SuppressedPages),
		Diagnostics:     diagnostics,
		MissingSince:    normalizeOptionalTimeUTC(row.MissingSince),
		RetiredAt:       normalizeOptionalTimeUTC(row.RetiredAt),
		CreatedAt:       row.CreatedAt.UTC(),
		UpdatedAt:       row.UpdatedAt.UTC(),
	}, nil
}

func assetDigestModelToDomain(row AssetDigest) domain.AssetDigest {
	return domain.AssetDigest{
		AssetID:    row.AssetID,
		Kind:       domain.DigestKind(row.Kind),
		Value:      row.Value,
		IsCurrent:  row.IsCurrent,
		Reason:     domain.DigestReason(row.Reason),
		RecordedAt: row.RecordedAt.UTC(),
	}
}

func mapCatalogueWriteError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" {
		return storage.ErrNotFound
	}
	return mapPgError(err)
}

// GetAssetSidecarState retrieves the persisted scanner sidecar observation record for assetID.
func (r *CatalogueWriteRepository) GetAssetSidecarState(ctx context.Context, assetID string) (*storage.AssetSidecarStateRecord, error) {
	if strings.TrimSpace(assetID) == "" {
		return nil, domain.ErrEmptyAssetID
	}
	row, err := r.q.GetAssetSidecarState(ctx, assetID)
	if err != nil {
		return nil, mapPgError(err)
	}
	out := assetSidecarStateModelToStorage(row)
	return &out, nil
}

// UpsertAssetSidecarState persists or replaces the scanner sidecar observation record for record.AssetID.
func (r *CatalogueWriteRepository) UpsertAssetSidecarState(ctx context.Context, record *storage.AssetSidecarStateRecord) error {
	if record == nil {
		return errors.New("asset sidecar state record cannot be nil")
	}
	if strings.TrimSpace(record.AssetID) == "" {
		return domain.ErrEmptyAssetID
	}
	version := record.Version
	if version <= 0 {
		version = 1
	}
	stateBytes, err := normalizeJSONObjectRaw(record.State)
	if err != nil {
		return fmt.Errorf("validating asset sidecar state json: %w", err)
	}
	targets := slices.Clone(record.TargetSeriesIDs)
	if targets == nil {
		targets = []string{}
	}
	updatedAt := normalizeTimestampOrNow(record.UpdatedAt)
	row, err := r.q.UpsertAssetSidecarState(ctx, UpsertAssetSidecarStateParams{
		AssetID:         record.AssetID,
		Version:         int32(version),
		TargetSeriesIds: targets,
		State:           stateBytes,
		UpdatedAt:       updatedAt,
	})
	if err != nil {
		return mapCatalogueWriteError(err)
	}
	*record = assetSidecarStateModelToStorage(row)
	return nil
}

// DeleteAssetSidecarState removes any persisted scanner sidecar observation record for assetID.
func (r *CatalogueWriteRepository) DeleteAssetSidecarState(ctx context.Context, assetID string) error {
	if strings.TrimSpace(assetID) == "" {
		return domain.ErrEmptyAssetID
	}
	return mapPgError(r.q.DeleteAssetSidecarState(ctx, assetID))
}

// ListAssetSidecarStatesByLibrary returns all scanner sidecar observation records in libraryID.
func (r *CatalogueWriteRepository) ListAssetSidecarStatesByLibrary(ctx context.Context, libraryID string) ([]storage.AssetSidecarStateRecord, error) {
	if strings.TrimSpace(libraryID) == "" {
		return nil, domain.ErrEmptyLibraryID
	}
	rows, err := r.q.ListAssetSidecarStatesByLibrary(ctx, libraryID)
	if err != nil {
		return nil, mapPgError(err)
	}
	out := make([]storage.AssetSidecarStateRecord, len(rows))
	for i, row := range rows {
		out[i] = assetSidecarStateModelToStorage(row)
	}
	return out, nil
}

// ListAssetSidecarStatesByVolume returns all assets in volumeID along with any persisted sidecar state,
// ordered deterministically by (library_root_id, rel_path_bytes, asset_id).
func (r *CatalogueWriteRepository) ListAssetSidecarStatesByVolume(ctx context.Context, volumeID string) ([]storage.AssetSidecarStateEntry, error) {
	return listAssetSidecarStateEntries(volumeID, domain.ErrEmptyVolumeID,
		func(id string) ([]ListAssetSidecarStatesByVolumeRow, error) {
			return r.q.ListAssetSidecarStatesByVolume(ctx, id)
		},
		func(row ListAssetSidecarStatesByVolumeRow) (MediaAsset, storage.AssetSidecarStateRecord) {
			return row.MediaAsset, optionalSidecarStateToStorage(row.StateAssetID, row.StateVersion, row.StateTargetSeriesIds, row.StateJson, row.StateUpdatedAt)
		},
	)
}

// ListAssetSidecarStatesByTargetSeries returns all assets whose persisted sidecar state targets seriesID
// or whose volume belongs to seriesID as primary, ordered deterministically by (library_root_id, rel_path_bytes, asset_id).
func (r *CatalogueWriteRepository) ListAssetSidecarStatesByTargetSeries(ctx context.Context, seriesID string) ([]storage.AssetSidecarStateEntry, error) {
	return listAssetSidecarStateEntries(seriesID, domain.ErrEmptySeriesID,
		func(id string) ([]ListAssetSidecarStatesByTargetSeriesRow, error) {
			return r.q.ListAssetSidecarStatesByTargetSeries(ctx, id)
		},
		func(row ListAssetSidecarStatesByTargetSeriesRow) (MediaAsset, storage.AssetSidecarStateRecord) {
			return row.MediaAsset, optionalSidecarStateToStorage(row.StateAssetID, row.StateVersion, row.StateTargetSeriesIds, row.StateJson, row.StateUpdatedAt)
		},
	)
}

// ListAssetSeriesContextByLibraryRoot returns all live assets in libraryRootID with their
// resolved primary series and optional sidecar state for mixed-directory Mylar conflict detection.
func (r *CatalogueWriteRepository) ListAssetSeriesContextByLibraryRoot(ctx context.Context, libraryRootID string) ([]storage.AssetSeriesContext, error) {
	if strings.TrimSpace(libraryRootID) == "" {
		return nil, domain.ErrEmptyLibraryRootID
	}
	rows, err := r.q.ListAssetSeriesContextByLibraryRoot(ctx, libraryRootID)
	if err != nil {
		return nil, mapPgError(err)
	}
	out := make([]storage.AssetSeriesContext, len(rows))
	for i, row := range rows {
		out[i] = storage.AssetSeriesContext{
			AssetID:            row.AssetID,
			LibraryRootID:      row.LibraryRootID,
			RelPathBytes:       slices.Clone(row.RelPathBytes),
			Format:             domain.MediaFormat(row.Format),
			PrimarySeriesID:    cloneStringPtr(row.PrimarySeriesID),
			PrimarySeriesTitle: cloneStringPtr(row.PrimarySeriesTitle),
			SidecarState:       slices.Clone(row.SidecarStateJson),
		}
	}
	return out, nil
}

// ListAssetSeriesContextByLibraryRootDir returns live assets strictly inside the immediate
// parentDir of libraryRootID (empty parentDir means the root directory itself), using raw-byte
// prefix matching so invalid-UTF-8 paths remain exact without loading the full root.
func (r *CatalogueWriteRepository) ListAssetSeriesContextByLibraryRootDir(ctx context.Context, libraryRootID string, parentDir []byte) ([]storage.AssetSeriesContext, error) {
	if strings.TrimSpace(libraryRootID) == "" {
		return nil, domain.ErrEmptyLibraryRootID
	}
	prefix := make([]byte, 0, len(parentDir)+1)
	if len(parentDir) > 0 {
		prefix = append(prefix, parentDir...)
		if prefix[len(prefix)-1] != '/' {
			prefix = append(prefix, '/')
		}
	}
	rows, err := r.q.ListAssetSeriesContextByLibraryRootDir(ctx, ListAssetSeriesContextByLibraryRootDirParams{
		LibraryRootID: libraryRootID,
		DirPrefix:     prefix,
	})
	if err != nil {
		return nil, mapPgError(err)
	}
	out := make([]storage.AssetSeriesContext, len(rows))
	for i, row := range rows {
		out[i] = storage.AssetSeriesContext{
			AssetID:            row.AssetID,
			LibraryRootID:      row.LibraryRootID,
			RelPathBytes:       slices.Clone(row.RelPathBytes),
			Format:             domain.MediaFormat(row.Format),
			PrimarySeriesID:    cloneStringPtr(row.PrimarySeriesID),
			PrimarySeriesTitle: cloneStringPtr(row.PrimarySeriesTitle),
			SidecarState:       slices.Clone(row.SidecarStateJson),
		}
	}
	return out, nil
}

func optionalSidecarStateToStorage(
	assetID *string,
	version pgtype.Int4,
	targetSeriesIDs []string,
	stateJSON []byte,
	updatedAt *time.Time,
) storage.AssetSidecarStateRecord {
	if assetID == nil {
		return storage.AssetSidecarStateRecord{TargetSeriesIDs: []string{}}
	}
	ver := 1
	if version.Valid && version.Int32 > 0 {
		ver = int(version.Int32)
	}
	var upd time.Time
	if updatedAt != nil {
		upd = updatedAt.UTC()
	}
	targets := slices.Clone(targetSeriesIDs)
	if targets == nil {
		targets = []string{}
	}
	return storage.AssetSidecarStateRecord{
		AssetID:         *assetID,
		Version:         ver,
		TargetSeriesIDs: targets,
		State:           slices.Clone(stateJSON),
		UpdatedAt:       upd,
	}
}

func listAssetSidecarStateEntries[R any](
	id string,
	emptyErr error,
	fetch func(string) ([]R, error),
	extract func(R) (MediaAsset, storage.AssetSidecarStateRecord),
) ([]storage.AssetSidecarStateEntry, error) {
	if strings.TrimSpace(id) == "" {
		return nil, emptyErr
	}
	rows, err := fetch(id)
	if err != nil {
		return nil, mapPgError(err)
	}
	out := make([]storage.AssetSidecarStateEntry, len(rows))
	for i, row := range rows {
		rawAsset, rec := extract(row)
		asset, convErr := mediaAssetModelToDomain(rawAsset)
		if convErr != nil {
			return nil, convErr
		}
		out[i] = storage.AssetSidecarStateEntry{
			Asset:  asset,
			Record: rec,
		}
	}
	return out, nil
}

type ownershipOps struct {
	kind     string
	emptyErr error
	get      func(string) (ownershipRow, error)
	upsert   func(ownershipRow) (ownershipRow, error)
}

//nolint:dupl // distinct sqlc generated types for series vs volume ownership tables
func (r *CatalogueWriteRepository) seriesOwnershipOps(ctx context.Context) ownershipOps {
	return ownershipOps{
		kind:     "series",
		emptyErr: domain.ErrEmptySeriesID,
		get: func(id string) (ownershipRow, error) {
			res, err := r.q.GetSeriesMetadataOwnershipForUpdate(ctx, id)
			return ownershipRow{id: res.SeriesID, version: res.Version, state: res.State, updatedAt: res.UpdatedAt}, err
		},
		upsert: func(p ownershipRow) (ownershipRow, error) {
			res, err := r.q.UpsertSeriesMetadataOwnership(ctx, UpsertSeriesMetadataOwnershipParams{
				SeriesID: p.id, Version: p.version, State: p.state, UpdatedAt: p.updatedAt,
			})
			return ownershipRow{id: res.SeriesID, version: res.Version, state: res.State, updatedAt: res.UpdatedAt}, err
		},
	}
}

//nolint:dupl // distinct sqlc generated types for series vs volume ownership tables
func (r *CatalogueWriteRepository) volumeOwnershipOps(ctx context.Context) ownershipOps {
	return ownershipOps{
		kind:     "volume",
		emptyErr: domain.ErrEmptyVolumeID,
		get: func(id string) (ownershipRow, error) {
			res, err := r.q.GetVolumeMetadataOwnershipForUpdate(ctx, id)
			return ownershipRow{id: res.VolumeID, version: res.Version, state: res.State, updatedAt: res.UpdatedAt}, err
		},
		upsert: func(p ownershipRow) (ownershipRow, error) {
			res, err := r.q.UpsertVolumeMetadataOwnership(ctx, UpsertVolumeMetadataOwnershipParams{
				VolumeID: p.id, Version: p.version, State: p.state, UpdatedAt: p.updatedAt,
			})
			return ownershipRow{id: res.VolumeID, version: res.Version, state: res.State, updatedAt: res.UpdatedAt}, err
		},
	}
}

// GetSeriesMetadataOwnershipForUpdate locks and returns the scanner field ownership record for seriesID.
func (r *CatalogueWriteRepository) GetSeriesMetadataOwnershipForUpdate(ctx context.Context, seriesID string) (*storage.SeriesMetadataOwnershipRecord, error) {
	ops := r.seriesOwnershipOps(ctx)
	row, err := getOwnershipRowForUpdate(r.scope, seriesID, ops.emptyErr, ops.get)
	if err != nil {
		return nil, err
	}
	rec := row.seriesRecord()
	return &rec, nil
}

// UpsertSeriesMetadataOwnership persists or replaces the scanner field ownership record for record.SeriesID.
func (r *CatalogueWriteRepository) UpsertSeriesMetadataOwnership(ctx context.Context, record *storage.SeriesMetadataOwnershipRecord) error {
	ops := r.seriesOwnershipOps(ctx)
	row, err := upsertOwnershipRecord(record == nil, ops.kind, func() ownershipRow {
		return ownershipRow{id: record.SeriesID, version: int32(record.Version), state: record.State, updatedAt: record.UpdatedAt}
	}, ops.emptyErr, ops.upsert)
	if err != nil {
		return err
	}
	*record = row.seriesRecord()
	return nil
}

// DeleteSeriesMetadataOwnership removes any persisted scanner field ownership record for seriesID.
func (r *CatalogueWriteRepository) DeleteSeriesMetadataOwnership(ctx context.Context, seriesID string) error {
	if strings.TrimSpace(seriesID) == "" {
		return domain.ErrEmptySeriesID
	}
	return mapPgError(r.q.DeleteSeriesMetadataOwnership(ctx, seriesID))
}

// GetVolumeMetadataOwnershipForUpdate locks and returns the scanner field ownership record for volumeID.
func (r *CatalogueWriteRepository) GetVolumeMetadataOwnershipForUpdate(ctx context.Context, volumeID string) (*storage.VolumeMetadataOwnershipRecord, error) {
	ops := r.volumeOwnershipOps(ctx)
	row, err := getOwnershipRowForUpdate(r.scope, volumeID, ops.emptyErr, ops.get)
	if err != nil {
		return nil, err
	}
	rec := row.volumeRecord()
	return &rec, nil
}

// UpsertVolumeMetadataOwnership persists or replaces the scanner field ownership record for record.VolumeID.
func (r *CatalogueWriteRepository) UpsertVolumeMetadataOwnership(ctx context.Context, record *storage.VolumeMetadataOwnershipRecord) error {
	ops := r.volumeOwnershipOps(ctx)
	row, err := upsertOwnershipRecord(record == nil, ops.kind, func() ownershipRow {
		return ownershipRow{id: record.VolumeID, version: int32(record.Version), state: record.State, updatedAt: record.UpdatedAt}
	}, ops.emptyErr, ops.upsert)
	if err != nil {
		return err
	}
	*record = row.volumeRecord()
	return nil
}

func upsertOwnershipRecord(isNil bool, kind string, read func() ownershipRow, emptyErr error, exec func(ownershipRow) (ownershipRow, error)) (ownershipRow, error) {
	if isNil {
		return ownershipRow{}, fmt.Errorf("%s metadata ownership record cannot be nil", kind)
	}
	in := read()
	return upsertOwnershipRow(kind, in.id, emptyErr, int(in.version), in.state, in.updatedAt, exec)
}

type ownershipRow struct {
	id        string
	version   int32
	state     []byte
	updatedAt time.Time
}

func (row ownershipRow) seriesRecord() storage.SeriesMetadataOwnershipRecord {
	return storage.SeriesMetadataOwnershipRecord{
		SeriesID: row.id, Version: int(row.version), State: slices.Clone(row.state), UpdatedAt: row.updatedAt.UTC(),
	}
}

func (row ownershipRow) volumeRecord() storage.VolumeMetadataOwnershipRecord {
	return storage.VolumeMetadataOwnershipRecord{
		VolumeID: row.id, Version: int(row.version), State: slices.Clone(row.state), UpdatedAt: row.updatedAt.UTC(),
	}
}

func getOwnershipRowForUpdate(scope *txScope, id string, emptyErr error, query func(string) (ownershipRow, error)) (ownershipRow, error) {
	if scope == nil {
		return ownershipRow{}, storage.ErrTransactionRequired
	}
	if strings.TrimSpace(id) == "" {
		return ownershipRow{}, emptyErr
	}
	row, err := query(id)
	if err != nil {
		return ownershipRow{}, mapPgError(err)
	}
	return row, nil
}

func upsertOwnershipRow(kind, id string, emptyErr error, version int, state json.RawMessage, updatedAt time.Time, exec func(ownershipRow) (ownershipRow, error)) (ownershipRow, error) {
	if strings.TrimSpace(id) == "" {
		return ownershipRow{}, emptyErr
	}
	if version <= 0 {
		version = 1
	}
	stateBytes, err := normalizeJSONObjectRaw(state)
	if err != nil {
		return ownershipRow{}, fmt.Errorf("validating %s metadata ownership json: %w", kind, err)
	}
	row, err := exec(ownershipRow{
		id:        id,
		version:   int32(version),
		state:     stateBytes,
		updatedAt: normalizeTimestampOrNow(updatedAt),
	})
	if err != nil {
		return ownershipRow{}, mapCatalogueWriteError(err)
	}
	return row, nil
}

// DeleteVolumeMetadataOwnership removes any persisted scanner field ownership record for volumeID.
func (r *CatalogueWriteRepository) DeleteVolumeMetadataOwnership(ctx context.Context, volumeID string) error {
	if strings.TrimSpace(volumeID) == "" {
		return domain.ErrEmptyVolumeID
	}
	return mapPgError(r.q.DeleteVolumeMetadataOwnership(ctx, volumeID))
}

func assetSidecarStateModelToStorage(row ScannerAssetSidecarState) storage.AssetSidecarStateRecord {
	targets := slices.Clone(row.TargetSeriesIds)
	if targets == nil {
		targets = []string{}
	}
	return storage.AssetSidecarStateRecord{
		AssetID:         row.AssetID,
		Version:         int(row.Version),
		TargetSeriesIDs: targets,
		State:           slices.Clone(row.State),
		UpdatedAt:       row.UpdatedAt.UTC(),
	}
}

func normalizeJSONObjectRaw(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 {
		return []byte("{}"), nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, errors.New("expected JSON object")
	}
	return slices.Clone(raw), nil
}
