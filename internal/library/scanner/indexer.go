package scanner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/library/resolver"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
	"github.com/inexcession/tobiten/internal/storage"
)

// IndexerOptions configures an Indexer instance.
type IndexerOptions struct {
	Outbox *events.Outbox
	Now    func() time.Time
}

// IndexFileInput supplies the inspected file metadata and target library root
// for transactional catalogue indexing (M1-T10.5, M1B-D3, M1B-D5).
type IndexFileInput struct {
	LibraryID     string
	LibraryRootID string
	Inspected     InspectedFile
	// TargetVolumeID optionally supplies independent identity evidence (M1B-D5)
	// identifying a specific existing volume in the same library to attach to,
	// bypassing standalone/unnumbered/ambiguous non-grouping.
	TargetVolumeID string
}

// IndexFileResult describes the committed catalogue records and outbox events
// produced by indexing one inspected file.
type IndexFileResult struct {
	Series               *domain.Series
	SeriesCreated        bool
	Volume               domain.Volume
	VolumeCreated        bool
	Asset                domain.MediaAsset
	InvalidUTF8PathEvent *domain.DomainEvent
}

// Indexer persists inspected files into the library catalogue inside one
// database transaction per file, composing series resolution, volume grouping,
// membership reconciliation, asset/digest creation, ComicInfo credit/entity
// import, and transactional outbox events.
type Indexer struct {
	tx     storage.Transactor
	outbox *events.Outbox
	now    func() time.Time
}

// NewIndexer constructs an Indexer backed by tx.
func NewIndexer(tx storage.Transactor, opts IndexerOptions) (*Indexer, error) {
	if tx == nil {
		return nil, errors.New("scanner: transactor is required")
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	outbox := opts.Outbox
	if outbox == nil {
		outbox = events.NewOutbox(events.WithClock(nowFn))
	}
	return &Indexer{
		tx:     tx,
		outbox: outbox,
		now:    nowFn,
	}, nil
}

// IndexFile resolves and indexes one inspected file in a single transaction.
func (idx *Indexer) IndexFile(ctx context.Context, in IndexFileInput) (*IndexFileResult, error) {
	return idx.indexFile(ctx, in, nil, false)
}

func (idx *Indexer) indexFileWithRootSnapshot(
	ctx context.Context,
	in IndexFileInput,
	checkedRoots []RootCheckResult,
) (*IndexFileResult, error) {
	return idx.indexFile(ctx, in, checkedRoots, true)
}

var errRetryWithExclusiveSidecarLock = errors.New("scanner: retry index with exclusive library sidecar lock")

func (idx *Indexer) indexFile(
	ctx context.Context,
	in IndexFileInput,
	checkedRoots []RootCheckResult,
	verifySnapshot bool,
) (*IndexFileResult, error) {
	if idx == nil || idx.tx == nil {
		return nil, errors.New("scanner: indexer is not initialized")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	relPath, err := validateIndexFileInput(in)
	if err != nil {
		return nil, err
	}

	var result *IndexFileResult
	forceExclusive := false
	for attempt := range 2 {
		err = idx.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			// Canonical global lock order shared by Indexer and Scanner:
			//  1. libraries (FOR UPDATE in scanner/snapshot; FOR KEY SHARE in public IndexFile)
			//  2. library_roots (id ASC, FOR NO KEY UPDATE in scanner/snapshot; FOR KEY SHARE / commit check in public IndexFile)
			//  3. library_sidecar_lock (EXCLUSIVE in scanner and sidecar/Mylar/owned indexer paths;
			//     SHARED in ordinary no-sidecar/no-Mylar public IndexFile; never upgraded in-place —
			//     rollback and retry from Step 1 with EXCLUSIVE if later locked inspection requires it)
			//  4. series resolver-key insertion (FindOrCreateSeriesByResolverKey, sorted for secondaries)
			//     & AcquireSeriesVariantLock
			//  5. volumes (id ASC, FOR UPDATE)
			//  6. media_assets (id ASC, FOR UPDATE)
			//  7. series_memberships (FOR UPDATE / sync)
			//  8. series (id ASC, FOR UPDATE)
			//  9. ownership (FOR UPDATE)
			if verifySnapshot {
				if err := lockAndVerifyRootSnapshot(ctx, tx, in.LibraryID, checkedRoots); err != nil {
					return err
				}
			} else {
				libRepo := tx.Libraries()
				if libRepo == nil {
					return errors.New("scanner: library repository is required")
				}
				if err := libRepo.LockLibraryForKeyShare(ctx, in.LibraryID); err != nil {
					return err
				}
			}
			var txErr error
			result, txErr = idx.indexFileWithValidatedPath(ctx, tx, in, relPath, forceExclusive)
			return txErr
		})
		if errors.Is(err, errRetryWithExclusiveSidecarLock) && attempt == 0 {
			forceExclusive = true
			continue
		}
		break
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}

func validateIndexFileInput(in IndexFileInput) (domain.PathIdentity, error) {
	if strings.TrimSpace(in.LibraryID) == "" {
		return domain.PathIdentity{}, domain.ErrEmptyLibraryID
	}
	if strings.TrimSpace(in.LibraryRootID) == "" {
		return domain.PathIdentity{}, domain.ErrEmptyLibraryRootID
	}
	relPath, err := normalizeInspectedRelPath(in.Inspected.RelPath)
	if err != nil {
		return domain.PathIdentity{}, err
	}
	if !in.Inspected.Format.IsValid() {
		return domain.PathIdentity{}, domain.ErrInvalidMediaFormat
	}
	if strings.TrimSpace(string(in.Inspected.DigestKind)) == "" {
		return domain.PathIdentity{}, domain.ErrInvalidDigestKind
	}
	if strings.TrimSpace(in.Inspected.Digest) == "" {
		return domain.PathIdentity{}, domain.ErrEmptyDigestValue
	}
	if in.Inspected.Size < 0 {
		return domain.PathIdentity{}, errors.New("scanner: asset file_size cannot be negative")
	}
	if in.Inspected.PageCount < 0 {
		return domain.PathIdentity{}, errors.New("scanner: asset page_count cannot be negative")
	}
	if in.Inspected.CoverPageIndex < 0 {
		return domain.PathIdentity{}, errors.New("scanner: asset cover_page_index cannot be negative")
	}
	return relPath, nil
}

func normalizeInspectedRelPath(p domain.PathIdentity) (domain.PathIdentity, error) {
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

func (idx *Indexer) indexFileWithValidatedPath(
	ctx context.Context,
	tx storage.Tx,
	in IndexFileInput,
	relPath domain.PathIdentity,
	forceExclusiveSidecarLock bool,
) (*IndexFileResult, error) {
	now := idx.now().UTC()
	lib, root, err := loadLibraryAndRoot(ctx, tx, in.LibraryID, in.LibraryRootID)
	if err != nil {
		return nil, err
	}

	hasSidecars, res, effectiveInspected, initialState, err := resolveIndexedEvidence(in.Inspected, relPath, lib.ResolverChain)
	if err != nil {
		return nil, err
	}
	cw := tx.CatalogueWrites()
	// Acquire library_sidecar_lock (Step 3) BEFORE any series resolver-key insert,
	// variant advisory lock, volume lock/write, or series row lock so overlapping
	// primary/secondary resolver keys across roots cannot form a unique-key <-> advisory cycle.
	dirHasMylar, needExclusive, err := acquireIndexLibrarySidecarLock(ctx, cw, lib.ID, root.ID, parentDirBytes(relPath.Bytes), hasSidecars, forceExclusiveSidecarLock)
	if err != nil {
		return nil, err
	}

	series, proposedSeries, seriesCreated, err := resolveOrCreateSeriesFromInspected(ctx, cw, lib.ID, res, effectiveInspected, now)
	if err != nil {
		return nil, err
	}

	var seriesID string
	if series != nil {
		seriesID = series.ID
	}
	// Serialize concurrent indexers on the same (series, kind, number) variant from
	// zero-match volume lookup through membership creation so two workers do not create
	// duplicate volumes for a newly seen number.
	if strings.TrimSpace(in.TargetVolumeID) == "" && !res.Standalone && seriesID != "" && res.Number != nil {
		if err := cw.AcquireSeriesVariantLock(ctx, seriesID, res.VolumeKind, *res.Number); err != nil {
			return nil, err
		}
	}
	vol, volCreated, useSidecarVol, err := findOrCreateVolumeOwnershipAware(ctx, cw, lib.ID, seriesID, res, effectiveInspected, in.TargetVolumeID, hasSidecars, !needExclusive, now)
	if err != nil {
		return nil, err
	}

	// Lock and decide ownership for an already-existing series only AFTER Step 3
	// (library_sidecar_lock), Step 4 (series insert/variant lock), and Step 5 (volumes).
	series, useSidecarSer, err := lockOrSyncExistingSeriesOwnershipAware(ctx, cw, series, seriesCreated, hasSidecars || useSidecarVol, !needExclusive, proposedSeries, now)
	if err != nil {
		return nil, err
	}

	useOwnershipPath := hasSidecars || useSidecarVol || useSidecarSer
	if useOwnershipPath && !hasSidecars {
		initialState = buildAssetSidecarStateFromInspected(in.Inspected, newAssetSidecarState())
	}

	if err := syncIndexMembershipsOwnershipAware(ctx, tx, cw, lib.ID, vol.ID, seriesID, res, effectiveInspected, volCreated, useOwnershipPath, now); err != nil {
		return nil, err
	}

	asset, err := createIndexedAsset(ctx, cw, vol.ID, root.ID, relPath, in.Inspected, now)
	if err != nil {
		return nil, err
	}

	if err := idx.persistIndexedSidecarEvidence(ctx, tx, cw, lib.ID, root.ID, relPath, asset, &vol, series, seriesCreated, volCreated, useOwnershipPath, dirHasMylar, in.Inspected, initialState, now); err != nil {
		return nil, err
	}

	invalidEv, err := idx.appendIndexEvents(ctx, tx.Events(), lib.ID, asset)
	if err != nil {
		return nil, err
	}

	return &IndexFileResult{
		Series:               series,
		SeriesCreated:        seriesCreated,
		Volume:               vol,
		VolumeCreated:        volCreated,
		Asset:                asset,
		InvalidUTF8PathEvent: invalidEv,
	}, nil
}

// acquireIndexLibrarySidecarLock acquires the library-scoped sidecar lock at Step 3,
// BEFORE any series resolver-key insert, variant lock, volume lock/write, or series row lock:
//   - multi-series sidecar/Mylar/owned operations across overlapping directories and roots
//     serialize strictly above series inserts and row locks (no unique-key or A<->B cycles),
//   - ordinary no-sidecar/no-Mylar indexes run concurrently under the shared lock,
//   - if a first-Mylar writer commits right as a shared lock is acquired, or if locked
//     volume/series inspection discovers sidecar ownership, we roll back cleanly and retry
//     once from Step 1 with the exclusive lock (never upgrading in-place).
func acquireIndexLibrarySidecarLock(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	libraryID, rootID string,
	parentDir []byte,
	hasSidecars, forceExclusive bool,
) (bool, bool, error) {
	dirHasMylar, err := dirHasMylarState(ctx, cw, rootID, parentDir)
	if err != nil {
		return false, false, err
	}
	needExclusive := forceExclusive || hasSidecars || dirHasMylar
	if needExclusive {
		if err := cw.AcquireLibrarySidecarLock(ctx, libraryID); err != nil {
			return false, false, err
		}
		dirHasMylar, err = dirHasMylarState(ctx, cw, rootID, parentDir)
		return dirHasMylar, true, err
	}
	if err := cw.AcquireLibrarySidecarLockShared(ctx, libraryID); err != nil {
		return false, false, err
	}
	dirHasMylar, err = dirHasMylarState(ctx, cw, rootID, parentDir)
	if err != nil {
		return false, false, err
	}
	if dirHasMylar {
		return false, false, errRetryWithExclusiveSidecarLock
	}
	return false, false, nil
}

func resolveIndexedEvidence(
	inspected InspectedFile,
	relPath domain.PathIdentity,
	chain []domain.ResolverName,
) (bool, resolver.Result, InspectedFile, AssetSidecarState, error) {
	hasSidecars := inspected.Sidecars != nil && inspected.Sidecars.hasActionableChange()
	if !hasSidecars {
		res, err := resolveInspectedFile(inspected, relPath, chain)
		if err != nil {
			return false, resolver.Result{}, inspected, AssetSidecarState{}, err
		}
		res.Number = normalizeZeroFloatPtr(res.Number)
		if !hasEmbeddedBookTitleSort(inspected) {
			return false, res, inspected, AssetSidecarState{}, nil
		}
		initialState := buildAssetSidecarStateFromInspected(inspected, newAssetSidecarState())
		return true, res, inspected, initialState, nil
	}
	initialState := buildAssetSidecarStateFromInspected(inspected, newAssetSidecarState())
	res, _, err := resolveWithMergedEvidence(inspected.Format, initialState, relPath, chain)
	if err != nil {
		return false, resolver.Result{}, inspected, AssetSidecarState{}, err
	}
	res.Number = normalizeZeroFloatPtr(res.Number)
	// Never project sidecar fields onto effective embedded container data:
	// ownership-aware reconciliation is the single authority for applying
	// sidecar fields to matched or newly created targets.
	return true, res, inspected, initialState, nil
}

func findOrCreateVolumeOwnershipAware(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	libraryID, seriesID string,
	res resolver.Result,
	inspected InspectedFile,
	targetVolumeID string,
	hasSidecars, retryIfOwned bool,
	now time.Time,
) (domain.Volume, bool, bool, error) {
	var proposed domain.Volume
	if inspected.OPFMetadata != nil {
		proposed = buildProposedVolumeFromSidecar(libraryID, res, inspected, now)
	} else {
		proposed = buildProposedVolume(libraryID, res, inspected, now)
	}
	matchExisting := func(existing domain.Volume) (domain.Volume, bool, bool, error) {
		if hasSidecars {
			return existing, false, true, nil
		}
		owns := hasEmbeddedBookTitleSort(inspected)
		if !owns {
			var err error
			owns, err = volumeParticipatesInSidecarOwnership(ctx, cw, existing.ID)
			if err != nil {
				return domain.Volume{}, false, false, err
			}
		}
		if owns {
			if retryIfOwned {
				return domain.Volume{}, false, false, errRetryWithExclusiveSidecarLock
			}
			return existing, false, true, nil
		}
		merged, err := updateMatchedVolume(ctx, cw, existing, proposed, now)
		return merged, false, false, err
	}
	if strings.TrimSpace(targetVolumeID) != "" {
		existing, err := cw.GetVolumeByIDForUpdate(ctx, targetVolumeID)
		if err != nil {
			return domain.Volume{}, false, false, err
		}
		if existing.LibraryID != libraryID {
			return domain.Volume{}, false, false, fmt.Errorf("scanner: target volume %q belongs to library %q, expected %q", existing.ID, existing.LibraryID, libraryID)
		}
		return matchExisting(*existing)
	}
	if !res.Standalone && seriesID != "" && res.Number != nil {
		matches, err := cw.FindVolumesByPrimarySeriesKindNumber(ctx, libraryID, seriesID, res.VolumeKind, *res.Number)
		if err != nil {
			return domain.Volume{}, false, false, err
		}
		if len(matches) == 1 {
			locked, err := cw.GetVolumeByIDForUpdate(ctx, matches[0].ID)
			if err != nil {
				return domain.Volume{}, false, false, err
			}
			return matchExisting(*locked)
		}
	}
	vol := proposed
	if err := cw.CreateVolume(ctx, &vol); err != nil {
		return domain.Volume{}, false, false, err
	}
	return vol, true, hasSidecars || hasEmbeddedBookTitleSort(inspected), nil
}

func lockOrSyncExistingSeriesOwnershipAware(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	series *domain.Series,
	seriesCreated bool,
	forceOwnership bool,
	retryIfOwned bool,
	proposedSeries domain.Series,
	now time.Time,
) (*domain.Series, bool, error) {
	if seriesCreated || series == nil {
		return series, forceOwnership, nil
	}
	locked, err := cw.GetSeriesByIDForUpdate(ctx, series.ID)
	if err != nil {
		return nil, false, err
	}
	if forceOwnership {
		return locked, true, nil
	}
	owns, err := seriesParticipatesInSidecarOwnership(ctx, cw, locked.ID)
	if err != nil {
		return nil, false, err
	}
	if owns {
		if retryIfOwned {
			return nil, false, errRetryWithExclusiveSidecarLock
		}
		return locked, true, nil
	}
	synced, err := syncExistingSeries(ctx, cw, locked.ID, proposedSeries, now)
	return synced, false, err
}

func syncIndexMembershipsOwnershipAware(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID, volumeID, seriesID string,
	res resolver.Result,
	effectiveInspected InspectedFile,
	volCreated, useOwnershipPath bool,
	now time.Time,
) error {
	if useOwnershipPath {
		if volCreated {
			// On a new ownership-managed volume, establish only the primary membership here;
			// reconcileVolumeOPFSecondaryMemberships applies winning secondaries from all
			// persisted contributors and records ownership only for unlocked actual rows.
			return syncIndexedVolumeMembershipsWithSecondary(ctx, tx, volumeID, seriesID, res, nil, true)
		}
		return ensureExistingVolumePrimaryIfMissing(ctx, tx, volumeID, seriesID, res)
	}
	var secondaryMemberships []domain.SeriesMembership
	if !res.Standalone && seriesID != "" && effectiveInspected.OPFMetadata != nil {
		var err error
		secondaryMemberships, err = resolveSecondaryMemberships(ctx, cw, libraryID, res.Series.Key, effectiveInspected.OPFMetadata, now)
		if err != nil {
			return err
		}
	}
	return syncIndexedVolumeMembershipsWithSecondary(ctx, tx, volumeID, seriesID, res, secondaryMemberships, volCreated)
}

func ensureExistingVolumePrimaryIfMissing(
	ctx context.Context,
	tx storage.Tx,
	volumeID, seriesID string,
	res resolver.Result,
) error {
	if res.Standalone || seriesID == "" {
		return nil
	}
	membershipRepo := tx.SeriesMemberships()
	if membershipRepo == nil {
		return nil
	}
	existing, err := membershipRepo.ListMembershipsByVolume(ctx, volumeID)
	if err != nil {
		return err
	}
	for _, m := range existing {
		if m.IsPrimary {
			return nil
		}
	}
	var desired []domain.SeriesMembership
	seen := map[string]struct{}{seriesID: {}}
	desired = append(desired, domain.SeriesMembership{
		VolumeID:  volumeID,
		SeriesID:  seriesID,
		IsPrimary: true,
		Kind:      domain.MembershipKindSeries,
		Position:  normalizeZeroFloatPtr(res.Number),
		Source:    domain.MembershipSourceResolver,
	})
	for _, m := range existing {
		if _, dup := seen[m.SeriesID]; dup {
			continue
		}
		seen[m.SeriesID] = struct{}{}
		if m.Source != domain.MembershipSourceManual && !m.LockedFields.HasAnyLock() {
			desired = append(desired, m)
		}
	}
	return membershipRepo.SyncResolverMemberships(ctx, volumeID, desired)
}

func loadLibraryAndRoot(
	ctx context.Context,
	tx storage.Tx,
	libraryID, libraryRootID string,
) (*domain.Library, *domain.LibraryRoot, error) {
	libRepo := tx.Libraries()
	if libRepo == nil {
		return nil, nil, errors.New("scanner: library repository is required")
	}
	lib, err := libRepo.GetLibraryByID(ctx, libraryID)
	if err != nil {
		return nil, nil, err
	}
	root, err := libRepo.GetLibraryRootByID(ctx, libraryRootID)
	if err != nil {
		return nil, nil, err
	}
	if root.LibraryID != lib.ID {
		return nil, nil, fmt.Errorf("scanner: library root %q belongs to library %q, expected %q", root.ID, root.LibraryID, lib.ID)
	}
	return lib, root, nil
}

func resolveOrCreateSeries(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	libraryID string,
	res resolver.Result,
	meta *comicinfo.Metadata,
	now time.Time,
) (*domain.Series, domain.Series, bool, error) {
	if res.Standalone || res.Series == nil {
		return nil, domain.Series{}, false, nil
	}
	proposed := buildProposedSeries(libraryID, *res.Series, meta, now)
	series := proposed
	created, err := cw.FindOrCreateSeriesByResolverKey(ctx, &series)
	if err != nil {
		return nil, domain.Series{}, false, err
	}
	return &series, proposed, created, nil
}

func syncExistingSeries(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	seriesID string,
	proposed domain.Series,
	now time.Time,
) (*domain.Series, error) {
	locked, err := cw.GetSeriesByIDForUpdate(ctx, seriesID)
	if err != nil {
		return nil, err
	}
	merged, changed := mergeSeriesForIndex(*locked, proposed, now)
	if !changed {
		return locked, nil
	}
	if err := cw.UpdateSeriesMetadata(ctx, &merged); err != nil {
		return nil, err
	}
	return &merged, nil
}

func updateMatchedVolume(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	existing domain.Volume,
	proposed domain.Volume,
	now time.Time,
) (domain.Volume, error) {
	merged, changed, err := mergeVolumeForIndex(existing, proposed, now)
	if err != nil {
		return domain.Volume{}, err
	}
	if !changed {
		return existing, nil
	}
	if err := cw.UpdateVolume(ctx, &merged); err != nil {
		return domain.Volume{}, err
	}
	return merged, nil
}

func resolveInspectedFile(inspected InspectedFile, relPath domain.PathIdentity, chain []domain.ResolverName) (resolver.Result, error) {
	if inspected.OPFMetadata != nil {
		return resolver.ResolveSidecar(inspected.OPFMetadata, relPath, chain)
	}
	return resolver.Resolve(inspected.ComicInfo, relPath, chain)
}

func resolveOrCreateSeriesFromInspected(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	libraryID string,
	res resolver.Result,
	inspected InspectedFile,
	now time.Time,
) (*domain.Series, domain.Series, bool, error) {
	if res.Standalone || res.Series == nil {
		return nil, domain.Series{}, false, nil
	}
	var proposed domain.Series
	if inspected.OPFMetadata != nil {
		proposed = buildProposedSeriesFromSidecar(libraryID, *res.Series, inspected.OPFMetadata, now)
	} else {
		proposed = buildProposedSeries(libraryID, *res.Series, inspected.ComicInfo, now)
	}
	series := proposed
	created, err := cw.FindOrCreateSeriesByResolverKey(ctx, &series)
	if err != nil {
		return nil, domain.Series{}, false, err
	}
	return &series, proposed, created, nil
}

func resolveSecondaryMemberships(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	libraryID, primaryKey string,
	meta *sidecar.Metadata,
	now time.Time,
) ([]domain.SeriesMembership, error) {
	cands := resolver.SecondarySeriesResolutions(meta, primaryKey)
	if len(cands) == 0 {
		return nil, nil
	}
	// Resolve/create secondary series in canonical sorted resolver-key order to prevent deadlocks.
	order := make([]int, len(cands))
	for i := range cands {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		return strings.Compare(cands[a].Series.Key, cands[b].Series.Key)
	})
	seriesIDs := make([]string, len(cands))
	for _, i := range order {
		s := buildProposedSeriesFromSidecar(libraryID, cands[i].Series, meta, now)
		if _, err := cw.FindOrCreateSeriesByResolverKey(ctx, &s); err != nil {
			return nil, err
		}
		seriesIDs[i] = s.ID
	}
	out := make([]domain.SeriesMembership, 0, len(cands))
	for i, cand := range cands {
		out = append(out, domain.SeriesMembership{
			SeriesID:  seriesIDs[i],
			IsPrimary: false,
			Kind:      cand.Kind,
			Position:  normalizeZeroFloatPtr(cand.Position),
			Source:    domain.MembershipSourceMetadata,
		})
	}
	return out, nil
}

func syncIndexedVolumeMemberships(
	ctx context.Context,
	tx storage.Tx,
	volumeID, seriesID string,
	res resolver.Result,
	volCreated bool,
) error {
	return syncIndexedVolumeMembershipsWithSecondary(ctx, tx, volumeID, seriesID, res, nil, volCreated)
}

func syncIndexedVolumeMembershipsWithSecondary(
	ctx context.Context,
	tx storage.Tx,
	volumeID, seriesID string,
	res resolver.Result,
	secondary []domain.SeriesMembership,
	volCreated bool,
) error {
	if res.Standalone && volCreated && len(secondary) == 0 {
		return nil
	}
	var desired []domain.SeriesMembership
	seen := make(map[string]struct{}, 1+len(secondary))
	if !res.Standalone && seriesID != "" {
		seen[seriesID] = struct{}{}
		desired = append(desired, domain.SeriesMembership{
			VolumeID:  volumeID,
			SeriesID:  seriesID,
			IsPrimary: true,
			Kind:      domain.MembershipKindSeries,
			Position:  normalizeZeroFloatPtr(res.Number),
			Source:    domain.MembershipSourceResolver,
		})
	}
	for _, m := range secondary {
		if _, dup := seen[m.SeriesID]; dup {
			continue
		}
		seen[m.SeriesID] = struct{}{}
		m.VolumeID = volumeID
		desired = append(desired, m)
	}
	return tx.SeriesMemberships().SyncResolverMemberships(ctx, volumeID, desired)
}

func importInspectedCreditsAndEntities(ctx context.Context, tx storage.Tx, volumeID string, inspected InspectedFile) error {
	if inspected.OPFMetadata != nil {
		return importSidecarVolumeCredits(ctx, tx, volumeID, inspected.OPFMetadata.Volume.Credits)
	}
	if inspected.ComicInfo != nil {
		return comicinfo.ImportVolumeCreditsAndEntities(ctx, tx, volumeID, *inspected.ComicInfo)
	}
	return nil
}

func importSidecarVolumeCredits(ctx context.Context, tx storage.Tx, volumeID string, credits []sidecar.Credit) error {
	peopleRepo := tx.People()
	creditRepo := tx.Credits()
	if peopleRepo == nil || creditRepo == nil {
		return errors.New("scanner: people and credit repositories are required")
	}
	if len(credits) == 0 {
		return creditRepo.SyncVolumeCredits(ctx, volumeID, nil)
	}

	type pendingCredit struct {
		role      domain.CreditRole
		importKey string
	}
	firstDisplayName := make(map[string]string, len(credits))
	pending := make([]pendingCredit, 0, len(credits))
	for _, c := range credits {
		role := c.Role
		if role == "" {
			continue
		}
		name := strings.TrimSpace(c.Name)
		key := domain.NormalizeImportName(name)
		if key == "" {
			continue
		}
		if _, exists := firstDisplayName[key]; !exists {
			firstDisplayName[key] = name
		}
		pending = append(pending, pendingCredit{role: role, importKey: key})
	}
	if len(pending) == 0 {
		return creditRepo.SyncVolumeCredits(ctx, volumeID, nil)
	}

	keys := make([]string, 0, len(firstDisplayName))
	for k := range firstDisplayName {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	personIDs := make(map[string]string, len(keys))
	for _, k := range keys {
		person, err := peopleRepo.FindOrCreatePersonByName(ctx, firstDisplayName[k])
		if err != nil {
			return err
		}
		personIDs[k] = person.ID
	}

	type creditKey struct {
		personID string
		role     domain.CreditRole
	}
	seen := make(map[creditKey]struct{}, len(pending))
	nextPos := make(map[domain.CreditRole]int)
	desired := make([]domain.Credit, 0, len(pending))
	for _, p := range pending {
		pid := personIDs[p.importKey]
		ck := creditKey{personID: pid, role: p.role}
		if _, dup := seen[ck]; dup {
			continue
		}
		seen[ck] = struct{}{}
		pos := nextPos[p.role]
		nextPos[p.role] = pos + 1
		volID := volumeID
		desired = append(desired, domain.Credit{
			PersonID: pid,
			VolumeID: &volID,
			Role:     p.role,
			Position: pos,
		})
	}
	return creditRepo.SyncVolumeCredits(ctx, volumeID, desired)
}

func buildProposedSeriesFromSidecar(
	libraryID string,
	sr resolver.SeriesResolution,
	meta *sidecar.Metadata,
	now time.Time,
) domain.Series {
	key := sr.Key
	s := domain.Series{
		LibraryID:   libraryID,
		ResolverKey: &key,
		Title:       sr.Title,
		TitleSort:   sr.TitleSort,
		Status:      domain.SeriesStatusOngoing,
		Genres:      []string{},
		Tags:        []string{},
		ExternalIDs: map[string]any{},
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if meta == nil {
		return s
	}
	s.Language = optTrimmedStringPtr(firstNonEmptyStr(meta.Series.Language, meta.Volume.Language))
	s.Publisher = optTrimmedStringPtr(firstNonEmptyStr(meta.Series.Publisher, meta.Volume.Publisher))
	s.Imprint = optTrimmedStringPtr(firstNonEmptyStr(meta.Series.Imprint, meta.Volume.Imprint))
	if len(meta.Series.Tags) > 0 {
		s.Tags = cleanStringSlice(meta.Series.Tags)
	} else if len(meta.Volume.Tags) > 0 {
		s.Tags = cleanStringSlice(meta.Volume.Tags)
	}
	if derived := sortkey.SeriesTitleSort(seriesSortInput(s)); derived != "" {
		s.TitleSort = derived
	}
	return s
}

func buildProposedVolumeFromSidecar(
	libraryID string,
	res resolver.Result,
	inspected InspectedFile,
	now time.Time,
) domain.Volume {
	kind := res.VolumeKind
	if kind == "" {
		kind = domain.VolumeKindVolume
	}
	v := domain.Volume{
		LibraryID:   libraryID,
		Kind:        kind,
		Number:      normalizeZeroFloatPtr(res.Number),
		PageCount:   inspected.PageCount,
		ExternalIDs: map[string]any{},
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	meta := inspected.OPFMetadata
	if meta == nil {
		return v
	}
	v.Title = optTrimmedStringPtr(meta.Volume.Title)
	v.TitleSort = optTrimmedStringPtr(meta.Volume.TitleSort)
	v.Summary = optTrimmedStringPtr(meta.Volume.Summary)
	if meta.Volume.Year != nil && *meta.Volume.Year > 0 {
		m := int32(1)
		d := int32(1)
		if meta.Volume.Month != nil && *meta.Volume.Month >= 1 && *meta.Volume.Month <= 12 {
			m = *meta.Volume.Month
		}
		if meta.Volume.Day != nil && *meta.Volume.Day >= 1 && *meta.Volume.Day <= 31 {
			d = *meta.Volume.Day
		}
		rd := time.Date(int(*meta.Volume.Year), time.Month(m), int(d), 0, 0, 0, 0, time.UTC)
		v.ReleaseDate = &rd
	}
	for k, val := range meta.Volume.ExternalIDs {
		if strings.TrimSpace(k) != "" && strings.TrimSpace(val) != "" {
			v.ExternalIDs[k] = val
		}
	}
	return v
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func createIndexedAsset(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	volumeID, rootID string,
	relPath domain.PathIdentity,
	inspected InspectedFile,
	now time.Time,
) (domain.MediaAsset, error) {
	var fileMtime *time.Time
	if !inspected.Mtime.IsZero() {
		mt := inspected.Mtime.UTC()
		fileMtime = &mt
	}
	asset := domain.MediaAsset{
		VolumeID:        volumeID,
		LibraryRootID:   rootID,
		RelPathBytes:    slices.Clone(relPath.Bytes),
		RelPathDisplay:  relPath.Display,
		RelPathMatch:    relPath.Match,
		FileSize:        inspected.Size,
		FileMtime:       fileMtime,
		Format:          inspected.Format,
		PageCount:       inspected.PageCount,
		CoverPageIndex:  inspected.CoverPageIndex,
		SuppressedPages: slices.Clone(inspected.SuppressedPages),
		Diagnostics: domain.AssetDiagnostics{
			ImageCodecs:     slices.Clone(inspected.ImageCodecs),
			SolidArchive:    inspected.SolidArchive,
			InvalidUTF8Path: relPath.InvalidUTF8,
		},
		Digests: []domain.AssetDigest{
			{
				Kind:       inspected.DigestKind,
				Value:      inspected.Digest,
				IsCurrent:  true,
				Reason:     domain.DigestReasonScan,
				RecordedAt: now,
			},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := cw.CreateAsset(ctx, &asset); err != nil {
		return domain.MediaAsset{}, err
	}
	return asset, nil
}

func (idx *Indexer) appendIndexEvents(
	ctx context.Context,
	appender events.Appender,
	libraryID string,
	asset domain.MediaAsset,
) (*domain.DomainEvent, error) {
	diag := asset.Diagnostics.CompatibilityDiagnostics()
	payload := domain.AssetEventPayloadV1{
		AssetID:       asset.ID,
		VolumeID:      asset.VolumeID,
		LibraryID:     libraryID,
		LibraryRootID: asset.LibraryRootID,
		Format:        asset.Format,
		PathDisplay:   asset.RelPathDisplay,
		Diagnostics:   &diag,
	}
	if _, err := idx.outbox.AppendPayload(
		ctx,
		appender,
		domain.EventAssetAdded,
		domain.EventVersion1,
		domain.AggregateTypeAsset,
		asset.ID,
		payload,
	); err != nil {
		return nil, err
	}

	var invalidEv *domain.DomainEvent
	if asset.Diagnostics.InvalidUTF8Path {
		ev, err := idx.outbox.AppendPayload(
			ctx,
			appender,
			domain.EventAssetInvalidUTF8Path,
			domain.EventVersion1,
			domain.AggregateTypeAsset,
			asset.ID,
			payload,
		)
		if err != nil {
			return nil, err
		}
		invalidEv = ev
	}
	return invalidEv, nil
}

func buildProposedSeries(
	libraryID string,
	sr resolver.SeriesResolution,
	meta *comicinfo.Metadata,
	now time.Time,
) domain.Series {
	key := sr.Key
	s := domain.Series{
		LibraryID:   libraryID,
		ResolverKey: &key,
		Title:       sr.Title,
		TitleSort:   sr.TitleSort,
		Status:      domain.SeriesStatusOngoing,
		Genres:      []string{},
		Tags:        []string{},
		ExternalIDs: map[string]any{},
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if meta == nil {
		return s
	}
	s.Language = optTrimmedStringPtr(meta.LanguageISO)
	s.Publisher = optTrimmedStringPtr(meta.Publisher)
	s.Imprint = optTrimmedStringPtr(meta.Imprint)
	s.AgeRating = optTrimmedStringPtr(meta.AgeRating)
	s.Genres = cleanStringSlice(meta.Genre)
	s.Tags = cleanStringSlice(meta.Tags)
	if meta.Count != nil && *meta.Count >= 0 {
		tv := int(*meta.Count)
		s.TotalVolumes = &tv
	}
	if meta.Year != nil && *meta.Year > 0 {
		ry := int(*meta.Year)
		s.ReleaseYear = &ry
	}
	if derived := sortkey.SeriesTitleSort(seriesSortInput(s)); derived != "" {
		s.TitleSort = derived
	}
	return s
}

func seriesSortInput(s domain.Series) sortkey.SeriesInput {
	deref := func(p *string) string {
		if p == nil {
			return ""
		}
		return *p
	}
	return sortkey.SeriesInput{
		Title:         s.Title,
		Language:      deref(s.Language),
		ReadingKana:   deref(s.ReadingKana),
		RomajiTitle:   deref(s.RomajiTitle),
		OriginalTitle: deref(s.OriginalTitle),
	}
}

func mergeSeriesForIndex(existing, proposed domain.Series, now time.Time) (domain.Series, bool) {
	out := existing
	out.Genres = slices.Clone(existing.Genres)
	out.Tags = slices.Clone(existing.Tags)
	out.ExternalIDs = maps.Clone(existing.ExternalIDs)
	out.LockedFields = maps.Clone(existing.LockedFields)

	wholeLocked := existing.LockedFields.IsLocked("*")
	unlocked := func(field string) bool {
		return !wholeLocked && !existing.LockedFields.IsLocked(field)
	}

	if unlocked("title") && proposed.Title != "" {
		out.Title = proposed.Title
	}
	if unlocked("language") && proposed.Language != nil {
		l := *proposed.Language
		out.Language = &l
	}
	if unlocked("publisher") && proposed.Publisher != nil {
		p := *proposed.Publisher
		out.Publisher = &p
	}
	if unlocked("imprint") && proposed.Imprint != nil {
		imp := *proposed.Imprint
		out.Imprint = &imp
	}
	if unlocked("age_rating") && proposed.AgeRating != nil {
		ar := *proposed.AgeRating
		out.AgeRating = &ar
	}
	if unlocked("genres") && len(proposed.Genres) > 0 {
		out.Genres = slices.Clone(proposed.Genres)
	}
	if unlocked("tags") && len(proposed.Tags) > 0 {
		out.Tags = slices.Clone(proposed.Tags)
	}
	if unlocked("total_volumes") && proposed.TotalVolumes != nil {
		tv := *proposed.TotalVolumes
		out.TotalVolumes = &tv
	}
	if unlocked("release_year") && existing.ReleaseYear == nil && proposed.ReleaseYear != nil {
		ry := *proposed.ReleaseYear
		out.ReleaseYear = &ry
	}
	if unlocked("title_sort") {
		if derived := sortkey.SeriesTitleSort(seriesSortInput(out)); derived != "" {
			out.TitleSort = derived
		}
	}

	if indexedSeriesEqual(existing, out) {
		return existing, false
	}
	out.UpdatedAt = now
	return out, true
}

func buildProposedVolume(
	libraryID string,
	res resolver.Result,
	inspected InspectedFile,
	now time.Time,
) domain.Volume {
	kind := res.VolumeKind
	if kind == "" {
		kind = domain.VolumeKindVolume
	}
	v := domain.Volume{
		LibraryID:   libraryID,
		Kind:        kind,
		Number:      normalizeZeroFloatPtr(res.Number),
		PageCount:   inspected.PageCount,
		ExternalIDs: map[string]any{},
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if inspected.ComicInfo == nil {
		return v
	}
	meta := inspected.ComicInfo
	v.Title = optTrimmedStringPtr(meta.Title)
	v.Summary = optTrimmedStringPtr(meta.Summary)
	v.ReleaseDate = comicInfoReleaseDate(meta)
	if gtin := strings.TrimSpace(meta.GTIN); gtin != "" {
		v.ExternalIDs["gtin"] = gtin
	}
	if web := strings.TrimSpace(meta.Web); web != "" {
		v.ExternalIDs["web"] = web
	}
	return v
}

func mergeVolumeForIndex(existing, proposed domain.Volume, now time.Time) (domain.Volume, bool, error) {
	out := existing
	out.ExternalIDs = maps.Clone(existing.ExternalIDs)
	out.LockedFields = maps.Clone(existing.LockedFields)

	wholeLocked := existing.LockedFields.IsLocked("*")
	unlocked := func(field string) bool {
		return !wholeLocked && !existing.LockedFields.IsLocked(field)
	}

	if unlocked("kind") && proposed.Kind != "" {
		out.Kind = proposed.Kind
	}
	if unlocked("number") && proposed.Number != nil {
		n := *proposed.Number
		out.Number = &n
	}
	if unlocked("title") && proposed.Title != nil {
		t := *proposed.Title
		out.Title = &t
	}
	// volumes.title_sort is exclusively ownership-managed; ordinary merge must
	// never overwrite or silently adopt it before target ownership reconciliation.
	if unlocked("summary") && proposed.Summary != nil {
		s := *proposed.Summary
		out.Summary = &s
	}
	if unlocked("release_date") && proposed.ReleaseDate != nil {
		d := *proposed.ReleaseDate
		out.ReleaseDate = &d
	}
	if unlocked("page_count") {
		out.PageCount = proposed.PageCount
	}
	if unlocked("external_ids") && len(proposed.ExternalIDs) > 0 {
		if out.ExternalIDs == nil {
			out.ExternalIDs = make(map[string]any, len(proposed.ExternalIDs))
		}
		maps.Copy(out.ExternalIDs, proposed.ExternalIDs)
	}

	same, err := indexedVolumesEqual(existing, out)
	if err != nil {
		return domain.Volume{}, false, err
	}
	if same {
		return existing, false, nil
	}
	out.UpdatedAt = now
	return out, true, nil
}

func indexedSeriesEqual(a, b domain.Series) bool {
	return a.Title == b.Title &&
		a.TitleSort == b.TitleSort &&
		ptrEqual(a.ReadingKana, b.ReadingKana) &&
		ptrEqual(a.OriginalTitle, b.OriginalTitle) &&
		ptrEqual(a.RomajiTitle, b.RomajiTitle) &&
		ptrEqual(a.Language, b.Language) &&
		ptrEqual(a.Publisher, b.Publisher) &&
		ptrEqual(a.Imprint, b.Imprint) &&
		ptrEqual(a.AgeRating, b.AgeRating) &&
		slices.Equal(a.Genres, b.Genres) &&
		slices.Equal(a.Tags, b.Tags) &&
		ptrEqual(a.TotalVolumes, b.TotalVolumes) &&
		ptrEqual(a.ReleaseYear, b.ReleaseYear)
}

func indexedVolumesEqual(a, b domain.Volume) (bool, error) {
	if a.Kind != b.Kind ||
		!ptrEqual(a.Number, b.Number) ||
		!ptrEqual(a.Title, b.Title) ||
		!ptrEqual(a.TitleSort, b.TitleSort) ||
		!ptrEqual(a.Summary, b.Summary) ||
		!ptrEqualFunc(a.ReleaseDate, b.ReleaseDate, sameUTCDate) ||
		a.PageCount != b.PageCount {
		return false, nil
	}
	return jsonMapsEqual(a.ExternalIDs, b.ExternalIDs)
}

func comicInfoReleaseDate(meta *comicinfo.Metadata) *time.Time {
	if meta == nil || meta.Year == nil {
		return nil
	}
	month := 1
	if meta.Month != nil {
		month = int(*meta.Month)
	}
	day := 1
	if meta.Day != nil {
		day = int(*meta.Day)
	}
	d := time.Date(int(*meta.Year), time.Month(month), day, 0, 0, 0, 0, time.UTC)
	return &d
}

func optTrimmedStringPtr(s string) *string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

func cleanStringSlice(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, item := range in {
		trimmed := strings.TrimSpace(item)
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

func normalizeZeroFloatPtr(v *float64) *float64 {
	if v == nil {
		return nil
	}
	c := *v
	if c == 0 {
		c = 0
	}
	return &c
}

func ptrEqual[T comparable](a, b *T) bool {
	return ptrEqualFunc(a, b, func(x, y T) bool { return x == y })
}

func ptrEqualFunc[T any](a, b *T, eq func(T, T) bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return eq(*a, *b)
}

func sameUTCDate(a, b time.Time) bool {
	return a.UTC().Format(time.DateOnly) == b.UTC().Format(time.DateOnly)
}

func jsonMapsEqual(a, b map[string]any) (bool, error) {
	ab, err := encodeJSONObject(a)
	if err != nil {
		return false, err
	}
	bb, err := encodeJSONObject(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(ab, bb), nil
}

func encodeJSONObject(m map[string]any) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func (idx *Indexer) persistIndexedSidecarEvidence(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID string,
	rootID string,
	relPath domain.PathIdentity,
	asset domain.MediaAsset,
	vol *domain.Volume,
	series *domain.Series,
	seriesCreated, volCreated, useOwnershipPath, dirHasMylar bool,
	inspected InspectedFile,
	initialState AssetSidecarState,
	now time.Time,
) error {
	if useOwnershipPath {
		return reconcileAssetSidecarStateAndTargets(
			ctx, tx, cw, idx.outbox, libraryID, asset, vol,
			series, seriesCreated, volCreated, initialState, nil,
			false, now,
		)
	}
	if err := importInspectedCreditsAndEntities(ctx, tx, vol.ID, inspected); err != nil {
		return err
	}
	if inspected.ComicInfo != nil || inspected.OPFMetadata != nil {
		embState := buildAssetSidecarStateFromInspected(inspected, newAssetSidecarState())
		embState.VolumeID = vol.ID
		if series != nil {
			embState.PrimarySeriesID = series.ID
			if series.ResolverKey != nil {
				embState.PrimarySeriesKey = *series.ResolverKey
			}
			embState.TargetSeriesIDs = []string{series.ID}
		}
		if err := persistAssetSidecarState(ctx, cw, asset.ID, embState, now); err != nil {
			return err
		}
	}
	if !dirHasMylar {
		return nil
	}
	// Every directory peer already exists in DB, so emit metadata_changed on effective peer changes.
	return reconcileDirMylarPeers(ctx, tx, cw, idx.outbox, libraryID, rootID, parentDirBytes(relPath.Bytes), series, false, now)
}
