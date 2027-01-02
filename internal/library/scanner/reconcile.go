package scanner

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/resolver"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/storage"
)

// ErrStaleAssetState is returned when a media asset's database state changes
// concurrently between scan planning and a reconciliation write transaction.
var ErrStaleAssetState = errors.New("scanner: media asset state changed concurrently")

type assetLocation struct {
	rootID       string
	relPathBytes string
}

type digestKey struct {
	kind  domain.DigestKind
	value string
}

type observedFile struct {
	rootID    string
	inspected InspectedFile
}

type libraryWalkObservations struct {
	seenUnchanged    map[assetLocation]struct{}
	seenSkipped      map[assetLocation]struct{}
	newFiles         []observedFile
	sidecarRefreshes []plannedSidecarRefresh
}

func newLibraryWalkObservations() *libraryWalkObservations {
	return &libraryWalkObservations{
		seenUnchanged: make(map[assetLocation]struct{}),
		seenSkipped:   make(map[assetLocation]struct{}),
	}
}

type candidateObservation struct {
	loc       assetLocation
	rootID    string
	inspected InspectedFile
}

type plannedMove struct {
	Asset        domain.MediaAsset
	TargetRootID string
	Inspected    InspectedFile
}

type plannedModify struct {
	Existing  domain.MediaAsset
	RootID    string
	Inspected InspectedFile
}

type plannedSidecarRefresh struct {
	Existing  domain.MediaAsset
	RootID    string
	Size      int64
	Mtime     time.Time
	Sidecars  AssetSidecarBundle
	Inspected *InspectedFile
}

type plannedRestore struct {
	Existing  domain.MediaAsset
	RootID    string
	Inspected InspectedFile
}

type plannedAssetTransition struct {
	Existing domain.MediaAsset
	RootID   string
}

type reconciliationPlan struct {
	MoveComponents               [][]plannedMove
	Modifies                     []plannedModify
	Restores                     []plannedRestore
	MtimeRefreshes               []plannedModify
	SidecarRefreshes             []plannedSidecarRefresh
	ToIndex                      []observedFile
	MarkMissing                  []plannedAssetTransition
	RetireMissing                []plannedAssetTransition
	UnconfirmedRootsWithRemovals map[string]struct{}

	// Retained planner state classified against all proposedMoves so
	// dependent observations stay deferred while their move component is
	// blocked or awaiting confirmation, and execute only after the move
	// succeeds.
	proposedMoves       map[string]plannedMove
	allProposedModifies []plannedModify
	allProposedRestores []plannedRestore
	allProposedToIndex  []observedFile
}

func (p reconciliationPlan) hasWrites() bool {
	return len(p.MoveComponents) > 0 ||
		len(p.Modifies) > 0 ||
		len(p.Restores) > 0 ||
		len(p.MtimeRefreshes) > 0 ||
		len(p.SidecarRefreshes) > 0 ||
		len(p.ToIndex) > 0 ||
		len(p.MarkMissing) > 0 ||
		len(p.RetireMissing) > 0
}

func lockAndVerifyRootSnapshot(
	ctx context.Context,
	tx storage.Tx,
	libraryID string,
	checkedRoots []RootCheckResult,
) error {
	libRepo := tx.Libraries()
	if libRepo == nil {
		return errors.New("scanner: library repository is required")
	}
	if err := libRepo.LockLibrary(ctx, libraryID); errors.Is(err, storage.ErrNotFound) {
		return ErrStalePreCheck
	} else if err != nil {
		return err
	}
	currentRoots, err := libRepo.ListLibraryRootsForNoKeyUpdate(ctx, libraryID)
	if err != nil {
		return err
	}
	if !rootSnapshotMatches(checkedRoots, currentRoots) || !allRootsOnline(currentRoots) {
		return ErrStalePreCheck
	}
	return nil
}

func (s *Scanner) reconcileLibraryPass(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	preWalkAssets []domain.MediaAsset,
	obs *libraryWalkObservations,
	gracePeriod time.Duration,
	probeOpts PreCheckOptions,
	checkCancel func(context.Context) error,
	res *ScanResult,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := checkScanCancel(ctx, checkCancel); err != nil {
		return false, err
	}

	reconcileNow := s.now().UTC().Truncate(time.Microsecond)
	plan := planReconciliation(res.Roots, preWalkAssets, obs, reconcileNow, gracePeriod)
	if !plan.hasWrites() && len(plan.UnconfirmedRootsWithRemovals) == 0 {
		return false, s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			return lockAndVerifyRootSnapshot(ctx, tx, libraryID, checkedRoots)
		})
	}

	guardedRoots, tentativelyConfirmed, diagnostics := evaluateGuardedRoots(res.Roots, checkedRoots, plan)
	plans := buildReconcilePassPlans(plan, guardedRoots, tentativelyConfirmed)

	if err := s.executePreRemovalWrites(ctx, libraryID, checkedRoots, plans.healthyPreRemoval, checkCancel, res); err != nil {
		return false, err
	}
	if err := s.verifyCheckedRootsAvailable(ctx, checkedRoots, probeOpts); err != nil {
		return false, err
	}

	writeErrs, abortErr := s.executeHealthyRemovals(ctx, libraryID, checkedRoots, plans.healthyMarkMissing, plans.healthyRetireMissing, gracePeriod, reconcileNow, checkCancel, res)
	if abortErr != nil {
		return false, abortErr
	}

	confirmedAppliedRoots, confirmErrs, abortErr := s.executeConfirmedRoots(
		ctx,
		libraryID,
		checkedRoots,
		preWalkAssets,
		tentativelyConfirmed,
		gracePeriod,
		reconcileNow,
		probeOpts,
		checkCancel,
		&guardedRoots,
		&diagnostics,
		res,
	)
	writeErrs = append(writeErrs, confirmErrs...)
	if abortErr != nil {
		return false, errors.Join(append(writeErrs, abortErr)...)
	}

	if err := s.executeConfirmedFollowUpWrites(ctx, libraryID, checkedRoots, plans, confirmationRootSet(tentativelyConfirmed), confirmedAppliedRoots, checkCancel, res); err != nil {
		writeErrs = append(writeErrs, err)
		if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
			return false, errors.Join(writeErrs...)
		}
	}

	if len(guardedRoots) > 0 {
		recordGuardedRoots(res, guardedRoots, diagnostics)
	}
	if len(writeErrs) > 0 {
		if err := checkScanCancel(ctx, checkCancel); err != nil {
			return false, errors.Join(append(writeErrs, err)...)
		}
		return false, errors.Join(writeErrs...)
	}
	return len(guardedRoots) > 0, checkScanCancel(ctx, checkCancel)
}

type reconcilePassPlans struct {
	healthyPreRemoval    reconciliationPlan
	healthyMarkMissing   []plannedAssetTransition
	healthyRetireMissing []plannedAssetTransition
	deferredMoveComps    [][]plannedMove
	blockedLocs          map[assetLocation]struct{}
	deferredLocs         map[assetLocation]struct{}
	allProposedModifies  []plannedModify
	allProposedRestores  []plannedRestore
	allProposedToIndex   []observedFile
}

func buildReconcilePassPlans(
	plan reconciliationPlan,
	guardedRoots map[string]struct{},
	tentativelyConfirmed map[string]RootRemovalConfirmation,
) reconcilePassPlans {
	tentativeSet := confirmationRootSet(tentativelyConfirmed)
	allPendingGuardRoots := unionRootSets(guardedRoots, tentativeSet)

	allMoveComponents := partitionPlannedMoves(plan.proposedMoves)
	healthyMoveComps := make([][]plannedMove, 0, len(allMoveComponents))
	var blockedMoveComps [][]plannedMove
	var deferredMoveComps [][]plannedMove
	for _, comp := range allMoveComponents {
		if componentTouchesGuardedRoot(comp, guardedRoots) {
			blockedMoveComps = append(blockedMoveComps, comp)
			continue
		}
		if componentTouchesGuardedRoot(comp, tentativeSet) {
			deferredMoveComps = append(deferredMoveComps, comp)
			continue
		}
		healthyMoveComps = append(healthyMoveComps, comp)
	}

	blockedLocs := moveComponentLocations(blockedMoveComps)
	deferredLocs := moveComponentLocations(deferredMoveComps)
	heldLocs := unionLocationSets(blockedLocs, deferredLocs)

	return reconcilePassPlans{
		healthyPreRemoval: reconciliationPlan{
			MoveComponents:   healthyMoveComps,
			Modifies:         filterExcludingRootsAndLocs(plan.allProposedModifies, tentativeSet, heldLocs, modifyLocation),
			Restores:         filterExcludingRootsAndLocs(plan.allProposedRestores, tentativeSet, heldLocs, restoreLocation),
			MtimeRefreshes:   plan.MtimeRefreshes,
			SidecarRefreshes: filterSidecarRefreshesExcludingRoots(plan.SidecarRefreshes, allPendingGuardRoots),
			ToIndex:          filterExcludingRootsAndLocs(plan.allProposedToIndex, allPendingGuardRoots, heldLocs, observedLocation),
		},
		healthyMarkMissing:   filterTransitionsExcludingRoots(plan.MarkMissing, allPendingGuardRoots),
		healthyRetireMissing: filterTransitionsExcludingRoots(plan.RetireMissing, allPendingGuardRoots),
		deferredMoveComps:    deferredMoveComps,
		blockedLocs:          blockedLocs,
		deferredLocs:         deferredLocs,
		allProposedModifies:  plan.allProposedModifies,
		allProposedRestores:  plan.allProposedRestores,
		allProposedToIndex:   plan.allProposedToIndex,
	}
}

func (s *Scanner) executeHealthyRemovals(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	markMissing []plannedAssetTransition,
	retireMissing []plannedAssetTransition,
	gracePeriod time.Duration,
	reconcileNow time.Time,
	checkCancel func(context.Context) error,
	res *ScanResult,
) ([]error, error) {
	var writeErrs []error
	if err := s.executeMarkMissing(ctx, libraryID, checkedRoots, markMissing, reconcileNow, checkCancel, res); err != nil {
		if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
			return nil, err
		}
		writeErrs = append(writeErrs, err)
	}
	if err := s.executeRetireMissing(ctx, libraryID, checkedRoots, retireMissing, gracePeriod, reconcileNow, checkCancel, res); err != nil {
		if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
			return nil, errors.Join(append(writeErrs, err)...)
		}
		writeErrs = append(writeErrs, err)
	}
	return writeErrs, nil
}

func (s *Scanner) executeConfirmedRoots(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	preWalkAssets []domain.MediaAsset,
	tentativelyConfirmed map[string]RootRemovalConfirmation,
	gracePeriod time.Duration,
	reconcileNow time.Time,
	probeOpts PreCheckOptions,
	checkCancel func(context.Context) error,
	guardedRoots *map[string]struct{},
	diagnostics *[]RootGuardDiagnostic,
	res *ScanResult,
) (map[string]struct{}, []error, error) {
	if len(tentativelyConfirmed) == 0 {
		return nil, nil, nil
	}
	checkedByID := make(map[string]RootCheckResult, len(checkedRoots))
	for _, cr := range checkedRoots {
		checkedByID[cr.LibraryRootID] = cr
	}
	preWalkByRoot := indexPreWalkAssetsByRoot(preWalkAssets, len(checkedRoots))
	confirmedIDs := make([]string, 0, len(tentativelyConfirmed))
	for id := range tentativelyConfirmed {
		confirmedIDs = append(confirmedIDs, id)
	}
	slices.Sort(confirmedIDs)

	confirmedApplied := make(map[string]struct{}, len(confirmedIDs))
	var writeErrs []error
	for _, rootID := range confirmedIDs {
		conf := tentativelyConfirmed[rootID]
		marked, retired, confirmErr := s.applyConfirmedRootRemovals(
			ctx,
			libraryID,
			checkedRoots,
			checkedByID[rootID],
			conf,
			preWalkByRoot[rootID],
			gracePeriod,
			reconcileNow,
			probeOpts,
			checkCancel,
		)
		if confirmErr != nil {
			var rejected confirmationRejectedError
			if errors.As(confirmErr, &rejected) {
				if *guardedRoots == nil {
					*guardedRoots = make(map[string]struct{})
				}
				(*guardedRoots)[rootID] = struct{}{}
				*diagnostics = append(*diagnostics, RootGuardDiagnostic{
					LibraryRootID:        rootID,
					RootPath:             conf.RootPath,
					ProposedRemovalCount: len(conf.transitions),
					ConfirmationToken:    conf.Token,
					ConfirmationDigest:   conf.Digest,
					MarkerStatus:         rejected.status,
					Err:                  rejected.err,
				})
				continue
			}
			if errors.Is(confirmErr, ErrStalePreCheck) || isScanAbortErr(ctx, confirmErr) {
				return confirmedApplied, writeErrs, confirmErr
			}
			writeErrs = append(writeErrs, confirmErr)
			continue
		}
		res.MissingCount += marked
		res.RetiredCount += retired
		confirmedApplied[rootID] = struct{}{}
		res.ConfirmedRoots = append(res.ConfirmedRoots, RootRemovalConfirmationResult{
			LibraryRootID:      rootID,
			RootPath:           conf.RootPath,
			ConfirmationToken:  conf.Token,
			MarkedMissingCount: marked,
			RetiredCount:       retired,
		})
	}
	return confirmedApplied, writeErrs, nil
}

func (s *Scanner) executeConfirmedFollowUpWrites(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	plans reconcilePassPlans,
	tentativeSet map[string]struct{},
	confirmedAppliedRoots map[string]struct{},
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	if len(confirmedAppliedRoots) == 0 {
		return nil
	}

	var writeErrs []error
	vacatedLocs := make(map[assetLocation]struct{})
	for _, comp := range plans.deferredMoveComps {
		if !componentAllTentativeRootsConfirmed(comp, tentativeSet, confirmedAppliedRoots) {
			continue
		}
		if err := s.executeMoves(ctx, libraryID, checkedRoots, [][]plannedMove{comp}, checkCancel, res); err != nil {
			writeErrs = append(writeErrs, err)
			if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
				return errors.Join(writeErrs...)
			}
			continue
		}
		addMoveComponentLocations(vacatedLocs, comp)
	}

	heldLocs := unionLocationSets(plans.blockedLocs, plans.deferredLocs)
	followUpPlan := reconciliationPlan{
		Modifies: filterForConfirmedOrVacated(plans.allProposedModifies, confirmedAppliedRoots, heldLocs, vacatedLocs, modifyLocation),
		Restores: filterForConfirmedOrVacated(plans.allProposedRestores, confirmedAppliedRoots, heldLocs, vacatedLocs, restoreLocation),
		ToIndex:  filterForConfirmedOrVacated(plans.allProposedToIndex, confirmedAppliedRoots, heldLocs, vacatedLocs, observedLocation),
	}
	if err := s.executePreRemovalWrites(ctx, libraryID, checkedRoots, followUpPlan, checkCancel, res); err != nil {
		writeErrs = append(writeErrs, err)
	}
	return errors.Join(writeErrs...)
}

func evaluateGuardedRoots(
	rootResults []RootScanResult,
	checkedRoots []RootCheckResult,
	plan reconciliationPlan,
) (map[string]struct{}, map[string]RootRemovalConfirmation, []RootGuardDiagnostic) {
	if len(plan.UnconfirmedRootsWithRemovals) == 0 {
		return nil, nil, nil
	}
	checkedByID := make(map[string]RootCheckResult, len(checkedRoots))
	for _, cr := range checkedRoots {
		checkedByID[cr.LibraryRootID] = cr
	}
	scanByID := make(map[string]RootScanResult, len(rootResults))
	for _, rr := range rootResults {
		scanByID[rr.LibraryRootID] = rr
	}

	rootIDs := make([]string, 0, len(plan.UnconfirmedRootsWithRemovals))
	for id := range plan.UnconfirmedRootsWithRemovals {
		rootIDs = append(rootIDs, id)
	}
	slices.Sort(rootIDs)

	var (
		guardedRoots         map[string]struct{}
		tentativelyConfirmed map[string]RootRemovalConfirmation
		diagnostics          []RootGuardDiagnostic
	)
	for _, rootID := range rootIDs {
		rootCheck, ok := checkedByID[rootID]
		if !ok {
			if scanRes, hasScan := scanByID[rootID]; hasScan {
				rootCheck = RootCheckResult{
					LibraryRootID: scanRes.LibraryRootID,
					RootPath:      scanRes.RootPath,
				}
			} else {
				rootCheck = RootCheckResult{LibraryRootID: rootID}
			}
		}
		conf := buildRootRemovalConfirmation(rootCheck, plan.MarkMissing, plan.RetireMissing)
		if scanRes, hasScan := scanByID[rootID]; hasScan && len(scanRes.IncompletePrefixes) > 0 {
			if guardedRoots == nil {
				guardedRoots = make(map[string]struct{})
			}
			guardedRoots[rootID] = struct{}{}
			diagnostics = append(diagnostics, RootGuardDiagnostic{
				LibraryRootID:        rootID,
				RootPath:             rootCheck.RootPath,
				ProposedRemovalCount: len(conf.transitions),
				ConfirmationToken:    conf.Token,
				ConfirmationDigest:   conf.Digest,
				MarkerStatus:         MarkerStatusIncompleteRoot,
			})
			continue
		}

		markerStatus, markerErr := verifyRemovalConfirmationMarker(rootCheck.RootPath.Bytes, rootID, conf.Digest)
		if markerStatus == MarkerStatusConfirmed {
			if tentativelyConfirmed == nil {
				tentativelyConfirmed = make(map[string]RootRemovalConfirmation)
			}
			tentativelyConfirmed[rootID] = conf
			continue
		}
		if guardedRoots == nil {
			guardedRoots = make(map[string]struct{})
		}
		guardedRoots[rootID] = struct{}{}
		diagnostics = append(diagnostics, RootGuardDiagnostic{
			LibraryRootID:        rootID,
			RootPath:             rootCheck.RootPath,
			ProposedRemovalCount: len(conf.transitions),
			ConfirmationToken:    conf.Token,
			ConfirmationDigest:   conf.Digest,
			MarkerStatus:         markerStatus,
			Err:                  markerErr,
		})
	}
	return guardedRoots, tentativelyConfirmed, diagnostics
}

func recordGuardedRoots(res *ScanResult, guardedRoots map[string]struct{}, diagnostics []RootGuardDiagnostic) {
	markRootsIncomplete(res, guardedRoots)
	slices.SortFunc(diagnostics, func(a, b RootGuardDiagnostic) int {
		return cmp.Compare(a.LibraryRootID, b.LibraryRootID)
	})
	res.GuardedRoots = diagnostics
}

func confirmationRootSet(confs map[string]RootRemovalConfirmation) map[string]struct{} {
	if len(confs) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(confs))
	for id := range confs {
		out[id] = struct{}{}
	}
	return out
}

func unionRootSets(a, b map[string]struct{}) map[string]struct{} {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make(map[string]struct{}, len(a)+len(b))
	for id := range a {
		out[id] = struct{}{}
	}
	for id := range b {
		out[id] = struct{}{}
	}
	return out
}

func (s *Scanner) executePreRemovalWrites(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	plan reconciliationPlan,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	var writeErrs []error
	for _, step := range []func() error{
		func() error {
			return s.executeMoves(ctx, libraryID, checkedRoots, plan.MoveComponents, checkCancel, res)
		},
		func() error {
			return s.executeModifies(ctx, libraryID, checkedRoots, plan.Modifies, checkCancel, res)
		},
		func() error {
			return s.executeRestores(ctx, libraryID, checkedRoots, plan.Restores, checkCancel, res)
		},
		func() error {
			return s.executeMtimeRefreshes(ctx, libraryID, checkedRoots, plan.MtimeRefreshes, checkCancel, res)
		},
	} {
		if err := step(); err != nil {
			if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
				return errors.Join(append(writeErrs, err)...)
			}
			writeErrs = append(writeErrs, err)
		}
	}
	if err := s.executeDeferredIndexes(ctx, libraryID, checkedRoots, plan.ToIndex, checkCancel, res); err != nil {
		return errors.Join(append(writeErrs, err)...)
	}
	if err := s.executeSidecarRefreshes(ctx, libraryID, checkedRoots, plan.SidecarRefreshes, checkCancel, res); err != nil {
		return errors.Join(append(writeErrs, err)...)
	}
	if len(writeErrs) > 0 {
		if err := checkScanCancel(ctx, checkCancel); err != nil {
			return errors.Join(append(writeErrs, err)...)
		}
		return errors.Join(writeErrs...)
	}
	return nil
}

func planReconciliation(
	roots []RootScanResult,
	preWalkAssets []domain.MediaAsset,
	obs *libraryWalkObservations,
	now time.Time,
	grace time.Duration,
) reconciliationPlan {
	existingByLoc := make(map[assetLocation]domain.MediaAsset, len(preWalkAssets))
	activeAssets := make([]domain.MediaAsset, 0, len(preWalkAssets))
	missingAssets := make([]domain.MediaAsset, 0)
	for _, asset := range preWalkAssets {
		loc := assetLocation{
			rootID:       asset.LibraryRootID,
			relPathBytes: string(asset.RelPathBytes),
		}
		existingByLoc[loc] = asset
		if asset.MissingSince == nil {
			activeAssets = append(activeAssets, asset)
		} else {
			missingAssets = append(missingAssets, asset)
		}
	}

	incompletePrefixesByRoot := indexIncompletePrefixesByRoot(roots)
	documentTimeout := hasAnyDocumentTimeout(roots)
	confirmedInPlace, mtimeRefreshes, samePathRestores, candidates := collectReconciliationObservations(roots, obs)
	unconfirmedActive := collectUnconfirmedAssets(activeAssets, obs, confirmedInPlace, incompletePrefixesByRoot)
	unconfirmedMissing := collectUnconfirmedAssets(missingAssets, obs, confirmedInPlace, incompletePrefixesByRoot)
	unconfirmed := make([]domain.MediaAsset, 0, len(unconfirmedActive)+len(unconfirmedMissing))
	unconfirmed = append(unconfirmed, unconfirmedActive...)
	unconfirmed = append(unconfirmed, unconfirmedMissing...)
	slices.SortFunc(candidates, compareCandidateObservation)

	if documentTimeout {
		// A timed-out PDF could be a moved asset from any root. Withhold
		// library-wide missing/retirement transitions and unconfirmed move
		// matching for this pass, and defer candidates matching any unresolved
		// active or missing identity across all roots (including skipped and
		// incomplete-protected paths) at both unoccupied and ambiguous occupied
		// destinations. Also withhold new candidates inside zero-confirmed roots
		// (including roots whose only known active identities are skipped or
		// incomplete-protected) so they cannot indirectly release the guard on
		// a subsequent scan.
		unresolvedDigests := buildUnresolvedDigestOwners(preWalkAssets, obs, confirmedInPlace)
		modifies, histRestores, toIndex := classifyUnmatchedCandidates(candidates, make([]bool, len(candidates)), existingByLoc, nil, unresolvedDigests)
		restores := mergeSamePathRestores(samePathRestores, histRestores)
		zeroConfirmedForTimeout := findRootsWithZeroConfirmedForTimeout(roots, preWalkAssets, activeAssets, obs, confirmedInPlace, modifies, restores)
		toIndex = filterObservedFilesExcludingRoots(toIndex, zeroConfirmedForTimeout)
		return reconciliationPlan{
			Modifies:            modifies,
			Restores:            restores,
			MtimeRefreshes:      mtimeRefreshes,
			SidecarRefreshes:    obs.sidecarRefreshes,
			ToIndex:             toIndex,
			allProposedModifies: modifies,
			allProposedRestores: restores,
			allProposedToIndex:  toIndex,
		}
	}

	proposedMoves, matchedObs := matchMovesFixedPoint(unconfirmed, candidates, existingByLoc)
	allModifies, histRestores, allToIndex := classifyUnmatchedCandidates(candidates, matchedObs, existingByLoc, proposedMoves, nil)
	allRestores := mergeSamePathRestores(samePathRestores, histRestores)

	markMissing, retireMissing := collectMissingAndRetiredTransitions(
		unconfirmedActive,
		unconfirmedMissing,
		proposedMoves,
		allModifies,
		allRestores,
		now,
		grace,
	)

	unconfirmedRoots := findRootsWithZeroConfirmedKnownAssets(
		roots,
		preWalkAssets,
		obs,
		confirmedInPlace,
		proposedMoves,
		allModifies,
		allRestores,
		markMissing,
	)

	allMoveComponents := partitionPlannedMoves(proposedMoves)
	moveComponents := make([][]plannedMove, 0, len(allMoveComponents))
	var blockedMoveComponents [][]plannedMove
	for _, comp := range allMoveComponents {
		if componentTouchesGuardedRoot(comp, unconfirmedRoots) {
			blockedMoveComponents = append(blockedMoveComponents, comp)
			continue
		}
		moveComponents = append(moveComponents, comp)
	}
	blockedLocs := moveComponentLocations(blockedMoveComponents)

	return reconciliationPlan{
		MoveComponents:               moveComponents,
		Modifies:                     filterExcludingRootsAndLocs(allModifies, nil, blockedLocs, modifyLocation),
		Restores:                     filterExcludingRootsAndLocs(allRestores, nil, blockedLocs, restoreLocation),
		MtimeRefreshes:               mtimeRefreshes,
		SidecarRefreshes:             obs.sidecarRefreshes,
		ToIndex:                      filterExcludingRootsAndLocs(allToIndex, unconfirmedRoots, blockedLocs, observedLocation),
		MarkMissing:                  markMissing,
		RetireMissing:                retireMissing,
		UnconfirmedRootsWithRemovals: unconfirmedRoots,
		proposedMoves:                proposedMoves,
		allProposedModifies:          allModifies,
		allProposedRestores:          allRestores,
		allProposedToIndex:           allToIndex,
	}
}

func mergeSamePathRestores(base, hist []plannedRestore) []plannedRestore {
	merged := make([]plannedRestore, 0, len(base)+len(hist))
	merged = append(merged, base...)
	merged = append(merged, hist...)
	slices.SortFunc(merged, func(a, b plannedRestore) int {
		return cmp.Compare(a.Existing.ID, b.Existing.ID)
	})
	return merged
}

func partitionPlannedMoves(proposedMoves map[string]plannedMove) [][]plannedMove {
	if len(proposedMoves) == 0 {
		return nil
	}
	moves := make([]plannedMove, 0, len(proposedMoves))
	for _, mv := range proposedMoves {
		moves = append(moves, mv)
	}
	slices.SortFunc(moves, func(a, b plannedMove) int {
		return cmp.Compare(a.Asset.ID, b.Asset.ID)
	})
	return partitionMoveComponents(moves)
}

func componentTouchesGuardedRoot(comp []plannedMove, unconfirmedRoots map[string]struct{}) bool {
	if len(unconfirmedRoots) == 0 {
		return false
	}
	for _, mv := range comp {
		if _, guarded := unconfirmedRoots[mv.Asset.LibraryRootID]; guarded {
			return true
		}
		if _, guarded := unconfirmedRoots[mv.TargetRootID]; guarded {
			return true
		}
	}
	return false
}

func componentAllTentativeRootsConfirmed(
	comp []plannedMove,
	tentativeSet map[string]struct{},
	confirmedApplied map[string]struct{},
) bool {
	for _, mv := range comp {
		if _, isTentative := tentativeSet[mv.Asset.LibraryRootID]; isTentative {
			if _, ok := confirmedApplied[mv.Asset.LibraryRootID]; !ok {
				return false
			}
		}
		if _, isTentative := tentativeSet[mv.TargetRootID]; isTentative {
			if _, ok := confirmedApplied[mv.TargetRootID]; !ok {
				return false
			}
		}
	}
	return true
}

func moveComponentLocations(components [][]plannedMove) map[assetLocation]struct{} {
	if len(components) == 0 {
		return nil
	}
	out := make(map[assetLocation]struct{})
	for _, comp := range components {
		addMoveComponentLocations(out, comp)
	}
	return out
}

func addMoveComponentLocations(out map[assetLocation]struct{}, comp []plannedMove) {
	for _, mv := range comp {
		out[assetLocation{rootID: mv.Asset.LibraryRootID, relPathBytes: string(mv.Asset.RelPathBytes)}] = struct{}{}
		out[assetLocation{rootID: mv.TargetRootID, relPathBytes: string(mv.Inspected.RelPath.Bytes)}] = struct{}{}
	}
}

func unionLocationSets(a, b map[assetLocation]struct{}) map[assetLocation]struct{} {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make(map[assetLocation]struct{}, len(a)+len(b))
	for loc := range a {
		out[loc] = struct{}{}
	}
	for loc := range b {
		out[loc] = struct{}{}
	}
	return out
}

func observedLocation(f observedFile) assetLocation {
	return assetLocation{rootID: f.rootID, relPathBytes: string(f.inspected.RelPath.Bytes)}
}

func modifyLocation(m plannedModify) assetLocation {
	return assetLocation{rootID: m.RootID, relPathBytes: string(m.Inspected.RelPath.Bytes)}
}

func restoreLocation(r plannedRestore) assetLocation {
	return assetLocation{rootID: r.RootID, relPathBytes: string(r.Inspected.RelPath.Bytes)}
}

func filterObservedFilesExcludingRoots(files []observedFile, excluded map[string]struct{}) []observedFile {
	return filterExcludingRootsAndLocs(files, excluded, nil, observedLocation)
}

func filterExcludingRootsAndLocs[T any](
	items []T,
	excludedRoots map[string]struct{},
	excludedLocs map[assetLocation]struct{},
	locOf func(T) assetLocation,
) []T {
	if len(items) == 0 || (len(excludedRoots) == 0 && len(excludedLocs) == 0) {
		return items
	}
	out := make([]T, 0, len(items))
	for _, item := range items {
		loc := locOf(item)
		if _, skip := excludedRoots[loc.rootID]; skip {
			continue
		}
		if _, skip := excludedLocs[loc]; skip {
			continue
		}
		out = append(out, item)
	}
	return out
}

func filterForConfirmedOrVacated[T any](
	items []T,
	confirmedRoots map[string]struct{},
	heldLocs map[assetLocation]struct{},
	vacatedLocs map[assetLocation]struct{},
	locOf func(T) assetLocation,
) []T {
	if len(items) == 0 {
		return nil
	}
	out := make([]T, 0, len(items))
	for _, item := range items {
		loc := locOf(item)
		if _, vacated := vacatedLocs[loc]; vacated {
			out = append(out, item)
			continue
		}
		if _, held := heldLocs[loc]; held {
			continue
		}
		if _, keep := confirmedRoots[loc.rootID]; keep {
			out = append(out, item)
		}
	}
	return out
}

func findRootsWithZeroConfirmedForTimeout(
	roots []RootScanResult,
	preWalkAssets []domain.MediaAsset,
	activeAssets []domain.MediaAsset,
	obs *libraryWalkObservations,
	confirmedInPlace map[string]struct{},
	modifies []plannedModify,
	restores []plannedRestore,
) map[string]struct{} {
	if len(activeAssets) == 0 {
		return nil
	}
	confirmedInRoot := make(map[string]int, len(roots))
	resolvedIDs := make(map[string]struct{}, len(confirmedInPlace)+len(modifies)+len(restores))
	for _, asset := range preWalkAssets {
		if _, ok := confirmedInPlace[asset.ID]; ok {
			confirmedInRoot[asset.LibraryRootID]++
			resolvedIDs[asset.ID] = struct{}{}
			continue
		}
		loc := assetLocation{
			rootID:       asset.LibraryRootID,
			relPathBytes: string(asset.RelPathBytes),
		}
		if _, ok := obs.seenUnchanged[loc]; ok {
			confirmedInRoot[asset.LibraryRootID]++
			resolvedIDs[asset.ID] = struct{}{}
		}
	}
	for _, mod := range modifies {
		resolvedIDs[mod.Existing.ID] = struct{}{}
		if mod.RootID == mod.Existing.LibraryRootID {
			confirmedInRoot[mod.RootID]++
		}
	}
	for _, r := range restores {
		resolvedIDs[r.Existing.ID] = struct{}{}
		if r.RootID == r.Existing.LibraryRootID {
			confirmedInRoot[r.RootID]++
		}
	}

	// Include skipped and incomplete-prefix-protected active identities so a
	// root whose sole known asset timed out cannot index ambiguous new files
	// and indirectly bypass the zero-confirmed guard on the next healthy scan.
	pendingByRoot := make(map[string]int, len(roots))
	for _, asset := range activeAssets {
		if _, resolved := resolvedIDs[asset.ID]; resolved {
			continue
		}
		pendingByRoot[asset.LibraryRootID]++
	}
	var out map[string]struct{}
	for _, rootRes := range roots {
		if pendingByRoot[rootRes.LibraryRootID] == 0 || confirmedInRoot[rootRes.LibraryRootID] > 0 {
			continue
		}
		if out == nil {
			out = make(map[string]struct{})
		}
		out[rootRes.LibraryRootID] = struct{}{}
	}
	return out
}

func findRootsWithZeroConfirmedKnownAssets(
	roots []RootScanResult,
	preWalkAssets []domain.MediaAsset,
	obs *libraryWalkObservations,
	confirmedInPlace map[string]struct{},
	proposedMoves map[string]plannedMove,
	modifies []plannedModify,
	samePathRestores []plannedRestore,
	markMissing []plannedAssetTransition,
) map[string]struct{} {
	if len(markMissing) == 0 {
		return nil
	}
	missingByRoot := make(map[string]int, len(roots))
	for _, item := range markMissing {
		missingByRoot[item.RootID]++
	}

	confirmedInRoot := make(map[string]int, len(roots))
	for _, asset := range preWalkAssets {
		if _, ok := confirmedInPlace[asset.ID]; ok {
			confirmedInRoot[asset.LibraryRootID]++
			continue
		}
		loc := assetLocation{
			rootID:       asset.LibraryRootID,
			relPathBytes: string(asset.RelPathBytes),
		}
		if _, ok := obs.seenUnchanged[loc]; ok {
			confirmedInRoot[asset.LibraryRootID]++
		}
	}
	for _, r := range samePathRestores {
		if r.RootID == r.Existing.LibraryRootID {
			confirmedInRoot[r.RootID]++
		}
	}
	for _, mod := range modifies {
		if mod.RootID == mod.Existing.LibraryRootID {
			confirmedInRoot[mod.RootID]++
		}
	}
	for _, mv := range proposedMoves {
		if mv.TargetRootID == mv.Asset.LibraryRootID {
			confirmedInRoot[mv.TargetRootID]++
		}
	}

	var unconfirmedRoots map[string]struct{}
	for _, rootRes := range roots {
		if missingByRoot[rootRes.LibraryRootID] == 0 || confirmedInRoot[rootRes.LibraryRootID] > 0 {
			continue
		}
		if unconfirmedRoots == nil {
			unconfirmedRoots = make(map[string]struct{})
		}
		unconfirmedRoots[rootRes.LibraryRootID] = struct{}{}
	}
	return unconfirmedRoots
}

func hasAnyDocumentTimeout(roots []RootScanResult) bool {
	for _, r := range roots {
		for _, p := range r.IncompletePrefixes {
			if p.Reason == SkipReasonDocumentTimeout {
				return true
			}
		}
	}
	return false
}

type unresolvedDigestInfo struct {
	count   int
	ownerID string
}

func (info unresolvedDigestInfo) hasAny() bool {
	return info.count > 0
}

func (info unresolvedDigestInfo) hasOther(assetID string) bool {
	return info.count > 1 || (info.count == 1 && info.ownerID != assetID)
}

func buildUnresolvedDigestOwners(
	preWalkAssets []domain.MediaAsset,
	obs *libraryWalkObservations,
	confirmedInPlace map[string]struct{},
) map[digestKey]unresolvedDigestInfo {
	if len(preWalkAssets) == 0 {
		return nil
	}
	seenAsset := make(map[digestKey]map[string]struct{})
	out := make(map[digestKey]unresolvedDigestInfo)
	for _, asset := range preWalkAssets {
		if _, ok := confirmedInPlace[asset.ID]; ok {
			continue
		}
		loc := assetLocation{
			rootID:       asset.LibraryRootID,
			relPathBytes: string(asset.RelPathBytes),
		}
		if _, ok := obs.seenUnchanged[loc]; ok {
			continue
		}
		for _, d := range asset.Digests {
			key := digestKey{kind: d.Kind, value: d.Value}
			owners := seenAsset[key]
			if owners == nil {
				owners = make(map[string]struct{}, 1)
				seenAsset[key] = owners
			}
			if _, dup := owners[asset.ID]; dup {
				continue
			}
			owners[asset.ID] = struct{}{}
			info := out[key]
			if info.count == 0 {
				info.ownerID = asset.ID
			}
			info.count++
			out[key] = info
		}
	}
	return out
}

func filterSidecarRefreshesExcludingRoots(items []plannedSidecarRefresh, excluded map[string]struct{}) []plannedSidecarRefresh {
	if len(items) == 0 || len(excluded) == 0 {
		return items
	}
	out := make([]plannedSidecarRefresh, 0, len(items))
	for _, item := range items {
		if _, skip := excluded[item.RootID]; skip {
			continue
		}
		out = append(out, item)
	}
	return out
}

func filterTransitionsExcludingRoots(items []plannedAssetTransition, excludedRoots map[string]struct{}) []plannedAssetTransition {
	if len(items) == 0 || len(excludedRoots) == 0 {
		return items
	}
	out := make([]plannedAssetTransition, 0, len(items))
	for _, item := range items {
		if _, excluded := excludedRoots[item.RootID]; excluded {
			continue
		}
		out = append(out, item)
	}
	return out
}

func markRootsIncomplete(res *ScanResult, unconfirmedRoots map[string]struct{}) {
	for i := range res.Roots {
		if _, ok := unconfirmedRoots[res.Roots[i].LibraryRootID]; ok {
			res.Roots[i].Complete = false
		}
	}
	res.Complete = false
	res.ApplyRemovals = false
}

func collectReconciliationObservations(
	roots []RootScanResult,
	obs *libraryWalkObservations,
) (map[string]struct{}, []plannedModify, []plannedRestore, []candidateObservation) {
	confirmedInPlace := make(map[string]struct{})
	var mtimeRefreshes []plannedModify
	var samePathRestores []plannedRestore
	var candidates []candidateObservation

	for _, rootRes := range roots {
		for _, ch := range rootRes.Changed {
			loc := assetLocation{
				rootID:       rootRes.LibraryRootID,
				relPathBytes: string(ch.Inspected.RelPath.Bytes),
			}
			cur, hasCur := ch.Existing.CurrentDigest(ch.Inspected.DigestKind)
			curMatches := hasCur && cur.Value == ch.Inspected.Digest
			if ch.Existing.MissingSince != nil {
				if curMatches {
					confirmedInPlace[ch.Existing.ID] = struct{}{}
					samePathRestores = append(samePathRestores, plannedRestore{
						Existing:  ch.Existing,
						RootID:    rootRes.LibraryRootID,
						Inspected: ch.Inspected,
					})
					continue
				}
				candidates = append(candidates, candidateObservation{
					loc:       loc,
					rootID:    rootRes.LibraryRootID,
					inspected: ch.Inspected,
				})
				continue
			}
			if curMatches {
				confirmedInPlace[ch.Existing.ID] = struct{}{}
				if ch.Existing.FileSize != ch.Inspected.Size || !equalOptionalNormalizedMtime(ch.Existing.FileMtime, ch.Inspected.Mtime) {
					mtimeRefreshes = append(mtimeRefreshes, plannedModify{
						Existing:  ch.Existing,
						RootID:    rootRes.LibraryRootID,
						Inspected: ch.Inspected,
					})
				}
				continue
			}
			candidates = append(candidates, candidateObservation{
				loc:       loc,
				rootID:    rootRes.LibraryRootID,
				inspected: ch.Inspected,
			})
		}
	}

	for _, f := range obs.newFiles {
		candidates = append(candidates, candidateObservation{
			loc: assetLocation{
				rootID:       f.rootID,
				relPathBytes: string(f.inspected.RelPath.Bytes),
			},
			rootID:    f.rootID,
			inspected: f.inspected,
		})
	}
	return confirmedInPlace, mtimeRefreshes, samePathRestores, candidates
}

func collectMissingAndRetiredTransitions(
	unconfirmedActive []domain.MediaAsset,
	unconfirmedMissing []domain.MediaAsset,
	proposedMoves map[string]plannedMove,
	modifies []plannedModify,
	restores []plannedRestore,
	now time.Time,
	grace time.Duration,
) ([]plannedAssetTransition, []plannedAssetTransition) {
	resolvedIDs := make(map[string]struct{}, len(modifies)+len(restores))
	for _, m := range modifies {
		resolvedIDs[m.Existing.ID] = struct{}{}
	}
	for _, r := range restores {
		resolvedIDs[r.Existing.ID] = struct{}{}
	}

	var markMissing []plannedAssetTransition
	for _, asset := range unconfirmedActive {
		if _, moved := proposedMoves[asset.ID]; moved {
			continue
		}
		if _, resolved := resolvedIDs[asset.ID]; resolved {
			continue
		}
		markMissing = append(markMissing, plannedAssetTransition{
			Existing: asset,
			RootID:   asset.LibraryRootID,
		})
	}

	var retireMissing []plannedAssetTransition
	for _, asset := range unconfirmedMissing {
		if _, moved := proposedMoves[asset.ID]; moved {
			continue
		}
		if _, resolved := resolvedIDs[asset.ID]; resolved {
			continue
		}
		if asset.RetiredAt != nil || asset.MissingSince == nil {
			continue
		}
		if !now.Before(asset.MissingSince.UTC().Add(grace)) {
			retireMissing = append(retireMissing, plannedAssetTransition{
				Existing: asset,
				RootID:   asset.LibraryRootID,
			})
		}
	}
	return markMissing, retireMissing
}

func indexIncompletePrefixesByRoot(roots []RootScanResult) map[string][][]byte {
	var byRoot map[string][][]byte
	for _, r := range roots {
		if len(r.IncompletePrefixes) == 0 {
			continue
		}
		if byRoot == nil {
			byRoot = make(map[string][][]byte, len(roots))
		}
		prefixes := make([][]byte, 0, len(r.IncompletePrefixes))
		for _, p := range r.IncompletePrefixes {
			if len(p.RelPath.Bytes) > 0 {
				prefixes = append(prefixes, p.RelPath.Bytes)
			}
		}
		if len(prefixes) > 0 {
			byRoot[r.LibraryRootID] = prefixes
		}
	}
	return byRoot
}

func isUnderAnyIncompletePrefix(relPathBytes []byte, prefixes [][]byte) bool {
	for _, prefix := range prefixes {
		if bytes.Equal(relPathBytes, prefix) {
			return true
		}
		if len(relPathBytes) > len(prefix)+1 && bytes.HasPrefix(relPathBytes, prefix) && relPathBytes[len(prefix)] == '/' {
			return true
		}
	}
	return false
}

func collectUnconfirmedAssets(
	activeAssets []domain.MediaAsset,
	obs *libraryWalkObservations,
	confirmedInPlace map[string]struct{},
	incompletePrefixesByRoot map[string][][]byte,
) []domain.MediaAsset {
	unconfirmed := make([]domain.MediaAsset, 0)
	for _, asset := range activeAssets {
		if _, ok := confirmedInPlace[asset.ID]; ok {
			continue
		}
		loc := assetLocation{
			rootID:       asset.LibraryRootID,
			relPathBytes: string(asset.RelPathBytes),
		}
		if _, ok := obs.seenUnchanged[loc]; ok {
			continue
		}
		if _, ok := obs.seenSkipped[loc]; ok {
			continue
		}
		if isUnderAnyIncompletePrefix(asset.RelPathBytes, incompletePrefixesByRoot[asset.LibraryRootID]) {
			continue
		}
		unconfirmed = append(unconfirmed, asset)
	}
	slices.SortFunc(unconfirmed, compareAssetOrderForReconcile)
	return unconfirmed
}

type moveDigestIndex struct {
	unconfirmedLocs          []assetLocation
	samePathHistorical       []bool
	activeCurrentBuckets     map[digestKey][]int
	missingCurrentBuckets    map[digestKey][]int
	activeHistoricalBuckets  map[digestKey][]int
	missingHistoricalBuckets map[digestKey][]int
}

func buildMoveDigestIndex(unconfirmed []domain.MediaAsset, candidates []candidateObservation) moveDigestIndex {
	candByLoc := make(map[assetLocation]int, len(candidates))
	for obsIdx, cand := range candidates {
		candByLoc[cand.loc] = obsIdx
	}

	idx := moveDigestIndex{
		unconfirmedLocs:          make([]assetLocation, len(unconfirmed)),
		samePathHistorical:       make([]bool, len(unconfirmed)),
		activeCurrentBuckets:     make(map[digestKey][]int, len(unconfirmed)),
		missingCurrentBuckets:    make(map[digestKey][]int),
		activeHistoricalBuckets:  make(map[digestKey][]int),
		missingHistoricalBuckets: make(map[digestKey][]int),
	}
	for i, asset := range unconfirmed {
		loc := assetLocation{
			rootID:       asset.LibraryRootID,
			relPathBytes: string(asset.RelPathBytes),
		}
		idx.unconfirmedLocs[i] = loc
		if obsIdx, ok := candByLoc[loc]; ok {
			cand := candidates[obsIdx]
			if hasMatchingHistoricalDigest(asset, cand.inspected.DigestKind, cand.inspected.Digest) {
				idx.samePathHistorical[i] = true
			}
		}
		isMissing := asset.MissingSince != nil
		for _, d := range asset.Digests {
			key := digestKey{kind: d.Kind, value: d.Value}
			target := selectDigestBucket(idx, isMissing, d.IsCurrent)
			bucket := target[key]
			if len(bucket) == 0 || bucket[len(bucket)-1] != i {
				target[key] = append(bucket, i)
			}
		}
	}
	return idx
}

func selectDigestBucket(idx moveDigestIndex, isMissing, isCurrent bool) map[digestKey][]int {
	if isMissing {
		if isCurrent {
			return idx.missingCurrentBuckets
		}
		return idx.missingHistoricalBuckets
	}
	if isCurrent {
		return idx.activeCurrentBuckets
	}
	return idx.activeHistoricalBuckets
}

func hasMatchingHistoricalDigest(asset domain.MediaAsset, kind domain.DigestKind, value string) bool {
	for _, d := range asset.Digests {
		if !d.IsCurrent && d.Kind == kind && d.Value == value {
			return true
		}
	}
	return false
}

func matchMovesFixedPoint(
	unconfirmed []domain.MediaAsset,
	candidates []candidateObservation,
	existingByLoc map[assetLocation]domain.MediaAsset,
) (map[string]plannedMove, []bool) {
	index := buildMoveDigestIndex(unconfirmed, candidates)
	blockedDest := make(map[assetLocation]struct{})
	for {
		proposedMoves, matchedObs := matchCandidateMoves(unconfirmed, candidates, index, blockedDest)
		newlyBlocked := findNewlyBlockedDestinations(proposedMoves, existingByLoc, blockedDest)
		if !newlyBlocked {
			return proposedMoves, matchedObs
		}
	}
}

func matchCandidateMoves(
	unconfirmed []domain.MediaAsset,
	candidates []candidateObservation,
	index moveDigestIndex,
	blockedDest map[assetLocation]struct{},
) (map[string]plannedMove, []bool) {
	claimed := make([]bool, len(unconfirmed))
	matchedObs := make([]bool, len(candidates))
	proposed := make(map[string]plannedMove)

	matchPass := func(buckets map[digestKey][]int) {
		cursors := make(map[digestKey]int, len(buckets))
		for obsIdx, cand := range candidates {
			if matchedObs[obsIdx] {
				continue
			}
			if _, blocked := blockedDest[cand.loc]; blocked {
				continue
			}
			key := digestKey{kind: cand.inspected.DigestKind, value: cand.inspected.Digest}
			bucket := buckets[key]
			pos := cursors[key]
			for pos < len(bucket) && claimed[bucket[pos]] {
				pos++
			}
			cursors[key] = pos

			for scan := pos; scan < len(bucket); scan++ {
				assetIdx := bucket[scan]
				if claimed[assetIdx] || index.unconfirmedLocs[assetIdx] == cand.loc {
					continue
				}
				asset := unconfirmed[assetIdx]
				claimed[assetIdx] = true
				matchedObs[obsIdx] = true
				proposed[asset.ID] = plannedMove{
					Asset:        asset,
					TargetRootID: cand.rootID,
					Inspected:    cand.inspected,
				}
				if scan == pos {
					cursors[key] = pos + 1
				}
				break
			}
		}
	}

	matchPass(index.activeCurrentBuckets)
	matchPass(index.missingCurrentBuckets)
	// When no current-digest move explains an unconfirmed asset's departure,
	// keep a same-path historical observation in place as an external modify or
	// same-path historical restore rather than letting a copy steal the asset ID.
	for assetIdx, hasHist := range index.samePathHistorical {
		if hasHist && !claimed[assetIdx] {
			claimed[assetIdx] = true
		}
	}
	matchPass(index.activeHistoricalBuckets)
	matchPass(index.missingHistoricalBuckets)
	return proposed, matchedObs
}

func findNewlyBlockedDestinations(
	proposedMoves map[string]plannedMove,
	existingByLoc map[assetLocation]domain.MediaAsset,
	blockedDest map[assetLocation]struct{},
) bool {
	newlyBlocked := false
	for _, mv := range proposedMoves {
		dst := assetLocation{
			rootID:       mv.TargetRootID,
			relPathBytes: string(mv.Inspected.RelPath.Bytes),
		}
		occupant, occupied := existingByLoc[dst]
		if !occupied {
			continue
		}
		if _, vacated := proposedMoves[occupant.ID]; !vacated {
			if _, already := blockedDest[dst]; !already {
				blockedDest[dst] = struct{}{}
				newlyBlocked = true
			}
		}
	}
	return newlyBlocked
}

func classifyUnmatchedCandidates(
	candidates []candidateObservation,
	matchedObs []bool,
	existingByLoc map[assetLocation]domain.MediaAsset,
	proposedMoves map[string]plannedMove,
	unresolvedDigests map[digestKey]unresolvedDigestInfo,
) ([]plannedModify, []plannedRestore, []observedFile) {
	var modifies []plannedModify
	var restores []plannedRestore
	var toIndex []observedFile

	for obsIdx, cand := range candidates {
		if matchedObs[obsIdx] {
			continue
		}
		key := digestKey{kind: cand.inspected.DigestKind, value: cand.inspected.Digest}
		occupant, occupied := existingByLoc[cand.loc]
		if !occupied {
			if unresolvedDigests != nil && unresolvedDigests[key].hasAny() {
				continue
			}
			toIndex = append(toIndex, observedFile{
				rootID:    cand.rootID,
				inspected: cand.inspected,
			})
			continue
		}
		if _, vacated := proposedMoves[occupant.ID]; vacated {
			if unresolvedDigests != nil && unresolvedDigests[key].hasAny() {
				continue
			}
			toIndex = append(toIndex, observedFile{
				rootID:    cand.rootID,
				inspected: cand.inspected,
			})
			continue
		}
		if unresolvedDigests != nil && unresolvedDigests[key].hasOther(occupant.ID) {
			continue
		}
		if occupant.MissingSince != nil && hasMatchingHistoricalDigest(occupant, cand.inspected.DigestKind, cand.inspected.Digest) {
			restores = append(restores, plannedRestore{
				Existing:  occupant,
				RootID:    cand.rootID,
				Inspected: cand.inspected,
			})
			continue
		}
		modifies = append(modifies, plannedModify{
			Existing:  occupant,
			RootID:    cand.rootID,
			Inspected: cand.inspected,
		})
	}
	return modifies, restores, toIndex
}

func findDSURoot(parent []int, x int) int {
	for parent[x] != x {
		parent[x] = parent[parent[x]]
		x = parent[x]
	}
	return x
}

func partitionMoveComponents(moves []plannedMove) [][]plannedMove {
	if len(moves) == 0 {
		return nil
	}
	parent := make([]int, len(moves))
	for i := range parent {
		parent[i] = i
	}
	union := func(a, b int) {
		ra, rb := findDSURoot(parent, a), findDSURoot(parent, b)
		if ra != rb {
			if ra < rb {
				parent[rb] = ra
			} else {
				parent[ra] = rb
			}
		}
	}

	locOwner := make(map[assetLocation]int, len(moves)*2)
	for i, mv := range moves {
		src := assetLocation{rootID: mv.Asset.LibraryRootID, relPathBytes: string(mv.Asset.RelPathBytes)}
		dst := assetLocation{rootID: mv.TargetRootID, relPathBytes: string(mv.Inspected.RelPath.Bytes)}
		for _, loc := range []assetLocation{src, dst} {
			if prev, seen := locOwner[loc]; seen {
				union(prev, i)
			} else {
				locOwner[loc] = i
			}
		}
	}

	grouped := make(map[int][]plannedMove)
	var roots []int
	for i, mv := range moves {
		r := findDSURoot(parent, i)
		if _, exists := grouped[r]; !exists {
			roots = append(roots, r)
		}
		grouped[r] = append(grouped[r], mv)
	}

	components := make([][]plannedMove, 0, len(roots))
	for _, r := range roots {
		comp := grouped[r]
		slices.SortFunc(comp, func(a, b plannedMove) int {
			return cmp.Compare(a.Asset.ID, b.Asset.ID)
		})
		components = append(components, comp)
	}
	slices.SortFunc(components, func(a, b []plannedMove) int {
		return cmp.Compare(a[0].Asset.ID, b[0].Asset.ID)
	})
	return components
}

func (s *Scanner) executeMoves(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	components [][]plannedMove,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	var writeErrs []error
	for _, comp := range components {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(writeErrs, err)...)
		}
		if err := checkScanCancel(ctx, checkCancel); err != nil {
			return errors.Join(append(writeErrs, err)...)
		}
		if err := s.applyMoveComponent(ctx, libraryID, checkedRoots, comp); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return errors.Join(append(writeErrs, ctxErr)...)
			}
			if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
				return errors.Join(append(writeErrs, err)...)
			}
			for _, mv := range comp {
				res.recordReconcileSkipped(mv.TargetRootID, SkippedEntry{
					RelPath: mv.Inspected.RelPath,
					Reason:  SkipReasonIndexFailed,
					Err:     err,
				})
			}
			writeErrs = append(writeErrs, err)
			continue
		}
		for _, mv := range comp {
			res.MovedCount++
			if mv.Asset.MissingSince != nil {
				res.RestoredCount++
			}
		}
	}
	return errors.Join(writeErrs...)
}

type pendingMoveEvent struct {
	asset               domain.MediaAsset
	prevDisplay         string
	emitInvalidUTF8Path bool
	emitRestored        bool
}

func verifyMoveComponentBundles(checkedRoots []RootCheckResult, comp []plannedMove) ([]plannedMove, error) {
	verifiedComp := slices.Clone(comp)
	for i := range verifiedComp {
		vi, mediaChanged := verifyInspectedBundleChecked(checkedRoots, verifiedComp[i].TargetRootID, verifiedComp[i].Inspected.RelPath.Bytes, verifiedComp[i].Inspected)
		if mediaChanged {
			return nil, fmt.Errorf("%w: asset %q media changed before move", ErrStaleAssetState, verifiedComp[i].Asset.ID)
		}
		verifiedComp[i].Inspected = vi
	}
	return verifiedComp, nil
}

func (s *Scanner) applyMoveComponent(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	comp []plannedMove,
) error {
	verifiedComp, err := verifyMoveComponentBundles(checkedRoots, comp)
	if err != nil {
		return err
	}
	return s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return s.applyMoveComponentTx(ctx, tx, libraryID, checkedRoots, verifiedComp)
	})
}

func (s *Scanner) applyMoveComponentTx(
	ctx context.Context,
	tx storage.Tx,
	libraryID string,
	checkedRoots []RootCheckResult,
	verifiedComp []plannedMove,
) error {
	// Canonical global lock order shared by Indexer and Scanner:
	//  1. libraries (FOR UPDATE)
	//  2. library_roots (id ASC, FOR NO KEY UPDATE)
	//  3. library_sidecar_lock (EXCLUSIVE)
	//  4. series resolver-key insertion & AcquireSeriesVariantLock
	//  5. volumes (id ASC, FOR UPDATE)
	//  6. media_assets (id ASC, FOR UPDATE)
	//  7. series_memberships (FOR UPDATE / sync)
	//  8. series (id ASC, FOR UPDATE)
	//  9. ownership (FOR UPDATE)
	if err := lockAndVerifyRootSnapshot(ctx, tx, libraryID, checkedRoots); err != nil {
		return err
	}

	cw := tx.CatalogueWrites()
	appender := tx.Events()
	if cw == nil || appender == nil {
		return errors.New("scanner: catalogue write and event repositories are required")
	}
	if err := cw.AcquireLibrarySidecarLock(ctx, libraryID); err != nil {
		return err
	}
	if len(verifiedComp) > 1 {
		if err := cw.DeferAssetPathUniqueness(ctx); err != nil {
			return err
		}
	}

	lockedVolumes, err := lockComponentVolumes(ctx, cw, verifiedComp)
	if err != nil {
		return err
	}
	lockedAssets, err := lockComponentAssets(ctx, cw, verifiedComp)
	if err != nil {
		return err
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	eventsToEmit, err := applyComponentAssetUpdates(ctx, cw, verifiedComp, lockedVolumes, lockedAssets, now)
	if err != nil {
		return err
	}

	if len(verifiedComp) > 1 {
		if err := cw.CheckAssetPathUniqueness(ctx); err != nil {
			return err
		}
	}

	if err := s.reconcileComponentSidecars(ctx, tx, cw, libraryID, verifiedComp, lockedVolumes, eventsToEmit, now); err != nil {
		return err
	}

	for _, ev := range eventsToEmit {
		if err := s.appendMoveEvents(ctx, appender, libraryID, ev); err != nil {
			return err
		}
	}
	return nil
}

type componentDirRef struct {
	rootID    string
	parentDir []byte
}

type stagedMoveState struct {
	index       int
	volID       string
	movedAsset  domain.MediaAsset
	inspected   InspectedFile
	prevState   AssetSidecarState
	prevTargets []string
	hasNew      bool
	hasPrev     bool
}

func recordComponentDir(dirs map[string]componentDirRef, rootID string, parentDir []byte) {
	key := rootID + "\x00" + string(parentDir)
	if _, exists := dirs[key]; !exists {
		dirs[key] = componentDirRef{rootID: rootID, parentDir: slices.Clone(parentDir)}
	}
}

func collectComponentDirMylarSeries(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	dirs map[string]componentDirRef,
	includeAllCandidates bool,
) ([]string, error) {
	if len(dirs) == 0 {
		return nil, nil
	}
	var out []string
	for _, key := range sortedMapKeys(dirs) {
		ref := dirs[key]
		ids, err := listDirMylarPeerSeriesIDs(ctx, cw, ref.rootID, ref.parentDir, includeAllCandidates)
		if err != nil {
			return nil, err
		}
		out = append(out, ids...)
	}
	return out, nil
}

func (s *Scanner) reconcileComponentSidecars(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID string,
	comp []plannedMove,
	lockedVolumes map[string]domain.Volume,
	eventsToEmit []pendingMoveEvent,
	now time.Time,
) error {
	staged, err := loadStagedComponentMoves(ctx, cw, comp, eventsToEmit)
	if err != nil {
		return err
	}
	affectedVolIDs, oldChangedDirs, newChangedDirs, err := classifyAffectedComponentTargets(ctx, cw, comp, staged)
	if err != nil {
		return err
	}

	// Phase 1: stage final AssetSidecarState for every moved asset in affected
	// volumes BEFORE reconciling any shared volume or series row.
	primarySeriesByVol := make(map[string]*domain.Series, len(affectedVolIDs))
	for _, volID := range affectedVolIDs {
		ps, err := findPrimarySeriesReadOnly(ctx, tx, cw, volID)
		if err != nil {
			return err
		}
		primarySeriesByVol[volID] = ps
	}
	affectedSet := make(map[string]struct{}, len(affectedVolIDs))
	for _, volID := range affectedVolIDs {
		affectedSet[volID] = struct{}{}
	}
	var affectedSeriesIDs []string
	newDirs := make(map[string]componentDirRef)
	for _, sm := range staged {
		if _, ok := affectedSet[sm.volID]; !ok {
			continue
		}
		nextState := buildMovedAssetSidecarState(sm.movedAsset, sm.inspected, sm.prevState, sm.volID, primarySeriesByVol[sm.volID])
		if err := persistAssetSidecarState(ctx, cw, sm.movedAsset.ID, nextState, now); err != nil {
			return err
		}
		affectedSeriesIDs = append(affectedSeriesIDs, sm.prevTargets...)
		affectedSeriesIDs = append(affectedSeriesIDs, nextState.TargetSeriesIDs...)
		recordComponentDir(newDirs, sm.movedAsset.LibraryRootID, parentDirBytes(sm.movedAsset.RelPathBytes))
	}

	// Phase 2: reconcile each unique affected volume ONCE in canonical volID ASC
	// order and write back the updated row so callers never hold a stale copy.
	for _, volID := range affectedVolIDs {
		vol := lockedVolumes[volID]
		if err := reconcileVolumeSidecarMetadata(ctx, tx, cw, s.outbox, libraryID, &vol, primarySeriesByVol[volID], false, true, true, now); err != nil {
			return err
		}
		lockedVolumes[volID] = vol
	}

	// Phase 3: collect affected Mylar peer series deterministically, lock ALL
	// unique affected series in strict seriesID ASC order, and reconcile each ONCE.
	newPeers, err := collectComponentDirMylarSeries(ctx, cw, mergeComponentDirs(newDirs, newChangedDirs), false)
	if err != nil {
		return err
	}
	oldPeers, err := collectComponentDirMylarSeries(ctx, cw, oldChangedDirs, true)
	if err != nil {
		return err
	}
	allSeriesIDs := uniqueSortedStrings(affectedSeriesIDs, newPeers, oldPeers)
	if len(allSeriesIDs) == 0 {
		return nil
	}
	lockedSeries, err := lockSeriesIDsCanonical(ctx, cw, allSeriesIDs, nil)
	if err != nil {
		return err
	}
	for _, seriesID := range allSeriesIDs {
		if err := reconcileOneSeriesSidecarMetadata(ctx, tx, cw, s.outbox, libraryID, seriesID, lockedSeries[seriesID], nil, false, true, now); err != nil {
			return err
		}
	}
	return nil
}

func loadStagedComponentMoves(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	comp []plannedMove,
	eventsToEmit []pendingMoveEvent,
) ([]stagedMoveState, error) {
	staged := make([]stagedMoveState, len(comp))
	for i, mv := range comp {
		moved := eventsToEmit[i].asset
		prevState, prevTargets, err := loadPrevAssetSidecarState(ctx, cw, moved.ID)
		if err != nil {
			return nil, err
		}
		hasNew := (mv.Inspected.Sidecars != nil && mv.Inspected.Sidecars.hasActionableChange()) || hasEmbeddedBookTitleSort(mv.Inspected)
		hasPrev := prevState.hasPersistedEvidence() || prevState.hasEmbeddedBookTitleSort() || prevState.Embedded != nil || len(prevTargets) > 0
		staged[i] = stagedMoveState{
			index:       i,
			volID:       mv.Asset.VolumeID,
			movedAsset:  moved,
			inspected:   mv.Inspected,
			prevState:   prevState,
			prevTargets: prevTargets,
			hasNew:      hasNew,
			hasPrev:     hasPrev,
		}
	}
	return staged, nil
}

func classifyAffectedComponentTargets(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	comp []plannedMove,
	staged []stagedMoveState,
) ([]string, map[string]componentDirRef, map[string]componentDirRef, error) {
	volNeedsReconcile := make(map[string]bool)
	oldChangedDirs := make(map[string]componentDirRef)
	newChangedDirs := make(map[string]componentDirRef)
	for _, sm := range staged {
		if sm.hasNew || sm.hasPrev {
			volNeedsReconcile[sm.volID] = true
		} else if _, seen := volNeedsReconcile[sm.volID]; !seen {
			volNeedsReconcile[sm.volID] = false
		}
		mv := comp[sm.index]
		oldDir := parentDirBytes(mv.Asset.RelPathBytes)
		newDir := parentDirBytes(sm.movedAsset.RelPathBytes)
		if mv.Asset.LibraryRootID != sm.movedAsset.LibraryRootID || !bytes.Equal(oldDir, newDir) {
			recordComponentDir(oldChangedDirs, mv.Asset.LibraryRootID, oldDir)
			recordComponentDir(newChangedDirs, sm.movedAsset.LibraryRootID, newDir)
		}
	}
	var affectedVolIDs []string
	for _, volID := range sortedMapKeys(volNeedsReconcile) {
		if volNeedsReconcile[volID] {
			affectedVolIDs = append(affectedVolIDs, volID)
			continue
		}
		owns, err := volumeParticipatesInSidecarOwnership(ctx, cw, volID)
		if err != nil {
			return nil, nil, nil, err
		}
		if owns {
			affectedVolIDs = append(affectedVolIDs, volID)
		}
	}
	return affectedVolIDs, oldChangedDirs, newChangedDirs, nil
}

func mergeComponentDirs(a, b map[string]componentDirRef) map[string]componentDirRef {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make(map[string]componentDirRef, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func findPrimarySeriesReadOnly(ctx context.Context, tx storage.Tx, cw storage.CatalogueWriteRepository, volumeID string) (*domain.Series, error) {
	membershipRepo := tx.SeriesMemberships()
	if membershipRepo == nil {
		return nil, nil
	}
	memberships, err := membershipRepo.ListMembershipsByVolume(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	var primaryID string
	for _, m := range memberships {
		if m.IsPrimary {
			primaryID = m.SeriesID
			break
		}
	}
	if primaryID == "" {
		return nil, nil
	}
	primarySeries, err := cw.GetSeriesByID(ctx, primaryID)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return primarySeries, nil
}

func buildMovedAssetSidecarState(
	movedAsset domain.MediaAsset,
	inspected InspectedFile,
	prevState AssetSidecarState,
	volID string,
	primarySeries *domain.Series,
) AssetSidecarState {
	nextState := prevState
	if inspected.Sidecars != nil {
		nextState = applyBundleToState(nextState, inspected.Sidecars)
	}
	nextState.MediaSize = movedAsset.FileSize
	nextState.MediaMtime = movedAsset.FileMtime
	curDigest := strings.TrimSpace(inspected.Digest)
	if curDigest == "" {
		if cur, ok := movedAsset.CurrentDigest(inspected.DigestKind); ok {
			curDigest = cur.Value
		}
	}
	// Refresh embedded snapshot on first observation or historical digest revival.
	if !nextState.HasEmbedded || (curDigest != "" && curDigest != nextState.MediaDigest) {
		nextState.HasEmbedded = true
		nextState.Embedded = snapshotFromInspectedEmbedded(inspected)
	}
	if curDigest != "" {
		nextState.MediaDigest = curDigest
	}
	var primarySeriesID, primarySeriesKey string
	if primarySeries != nil {
		primarySeriesID = primarySeries.ID
		if primarySeries.ResolverKey != nil {
			primarySeriesKey = *primarySeries.ResolverKey
		}
	}
	nextState.VolumeID = volID
	nextState.PrimarySeriesID = primarySeriesID
	nextState.PrimarySeriesKey = primarySeriesKey
	if primarySeriesID != "" && (nextState.hasPersistedEvidence() || nextState.Embedded != nil) {
		nextState.TargetSeriesIDs = []string{primarySeriesID}
	} else {
		nextState.TargetSeriesIDs = nil
	}
	return nextState
}

func findPrimarySeriesForUpdate(ctx context.Context, tx storage.Tx, cw storage.CatalogueWriteRepository, volumeID string) (*domain.SeriesMembership, *domain.Series, error) {
	membershipRepo := tx.SeriesMemberships()
	if membershipRepo == nil {
		return nil, nil, nil
	}
	memberships, err := membershipRepo.ListMembershipsByVolume(ctx, volumeID)
	if err != nil {
		return nil, nil, err
	}
	var existingPrimary *domain.SeriesMembership
	for i := range memberships {
		if memberships[i].IsPrimary {
			m := memberships[i]
			existingPrimary = &m
			break
		}
	}
	if existingPrimary == nil {
		return nil, nil, nil
	}
	primarySeries, err := cw.GetSeriesByIDForUpdate(ctx, existingPrimary.SeriesID)
	if errors.Is(err, storage.ErrNotFound) {
		return existingPrimary, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return existingPrimary, primarySeries, nil
}

func (s *Scanner) reconcileMovedAssetSidecars(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID string,
	vol domain.Volume,
	movedAsset domain.MediaAsset,
	inspected InspectedFile,
	now time.Time,
) error {
	prevState, prevTargets, err := loadPrevAssetSidecarState(ctx, cw, movedAsset.ID)
	if err != nil {
		return err
	}
	hasNew := (inspected.Sidecars != nil && inspected.Sidecars.hasActionableChange()) || hasEmbeddedBookTitleSort(inspected)
	hasPrev := prevState.hasPersistedEvidence() || prevState.hasEmbeddedBookTitleSort() || prevState.Embedded != nil || len(prevTargets) > 0
	if !hasNew && !hasPrev {
		volOwns, err := volumeParticipatesInSidecarOwnership(ctx, cw, vol.ID)
		if err != nil {
			return err
		}
		if !volOwns {
			return nil
		}
	}
	_, primarySeries, err := findPrimarySeriesForUpdate(ctx, tx, cw, vol.ID)
	if err != nil {
		return err
	}
	nextState := buildMovedAssetSidecarState(movedAsset, inspected, prevState, vol.ID, primarySeries)
	return reconcileAssetSidecarStateAndTargets(
		ctx, tx, cw, s.outbox, libraryID, movedAsset, &vol,
		primarySeries, false, false, nextState, prevTargets,
		true, now,
	)
}

func lockComponentVolumes(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	comp []plannedMove,
) (map[string]domain.Volume, error) {
	seen := make(map[string]struct{}, len(comp))
	volIDs := make([]string, 0, len(comp))
	for _, mv := range comp {
		if _, ok := seen[mv.Asset.VolumeID]; ok {
			continue
		}
		seen[mv.Asset.VolumeID] = struct{}{}
		volIDs = append(volIDs, mv.Asset.VolumeID)
	}
	slices.Sort(volIDs)

	volumes := make(map[string]domain.Volume, len(volIDs))
	for _, volID := range volIDs {
		vol, err := cw.GetVolumeByIDForUpdate(ctx, volID)
		if err != nil {
			return nil, err
		}
		volumes[volID] = *vol
	}
	return volumes, nil
}

func lockComponentAssets(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	comp []plannedMove,
) ([]domain.MediaAsset, error) {
	locked := make([]domain.MediaAsset, len(comp))
	for i, mv := range comp {
		fresh, err := cw.GetAssetByIDForUpdate(ctx, mv.Asset.ID)
		if err != nil {
			return nil, err
		}
		if err := verifyLockedAssetSnapshot(*fresh, mv.Asset, "move"); err != nil {
			return nil, err
		}
		locked[i] = *fresh
	}
	return locked, nil
}

func verifyLockedAssetSnapshot(fresh, expected domain.MediaAsset, action string) error {
	if !ptrEqualFunc(fresh.MissingSince, expected.MissingSince, time.Time.Equal) ||
		!ptrEqualFunc(fresh.RetiredAt, expected.RetiredAt, time.Time.Equal) ||
		fresh.VolumeID != expected.VolumeID ||
		fresh.LibraryRootID != expected.LibraryRootID ||
		!bytes.Equal(fresh.RelPathBytes, expected.RelPathBytes) ||
		fresh.FileSize != expected.FileSize ||
		!ptrEqualFunc(fresh.FileMtime, expected.FileMtime, time.Time.Equal) ||
		!fresh.UpdatedAt.Equal(expected.UpdatedAt) {
		return fmt.Errorf("%w: asset %q changed concurrently before %s", ErrStaleAssetState, expected.ID, action)
	}
	return nil
}

func applyComponentAssetUpdates(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	comp []plannedMove,
	lockedVolumes map[string]domain.Volume,
	lockedAssets []domain.MediaAsset,
	now time.Time,
) ([]pendingMoveEvent, error) {
	eventsToEmit := make([]pendingMoveEvent, 0, len(comp))
	for i, mv := range comp {
		ev, err := applyMoveToAsset(ctx, cw, mv, lockedVolumes, lockedAssets[i], now)
		if err != nil {
			return nil, err
		}
		eventsToEmit = append(eventsToEmit, ev)
	}
	return eventsToEmit, nil
}

func applyMoveToAsset(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	mv plannedMove,
	lockedVolumes map[string]domain.Volume,
	fresh domain.MediaAsset,
	now time.Time,
) (pendingMoveEvent, error) {
	relPath, err := normalizeInspectedRelPath(mv.Inspected.RelPath)
	if err != nil {
		return pendingMoveEvent{}, err
	}
	prevDisplay := fresh.RelPathDisplay
	wasInvalidUTF8 := fresh.Diagnostics.InvalidUTF8Path
	wasMissing := fresh.MissingSince != nil

	fresh.LibraryRootID = mv.TargetRootID
	fresh.RelPathBytes = slices.Clone(relPath.Bytes)
	fresh.RelPathDisplay = relPath.Display
	fresh.RelPathMatch = relPath.Match
	fresh.FileSize = mv.Inspected.Size
	fresh.FileMtime = optionalNormalizedMtimePtr(mv.Inspected.Mtime)
	fresh.Diagnostics.InvalidUTF8Path = relPath.InvalidUTF8
	fresh.MissingSince = nil
	fresh.RetiredAt = nil
	fresh.UpdatedAt = now

	cur, hasCur := fresh.CurrentDigest(mv.Inspected.DigestKind)
	if !hasCur || cur.Value != mv.Inspected.Digest {
		if err := promoteHistoricalMoveDigest(ctx, cw, &fresh, lockedVolumes, mv.Inspected, now); err != nil {
			return pendingMoveEvent{}, err
		}
	}

	if err := cw.UpdateAsset(ctx, &fresh); err != nil {
		return pendingMoveEvent{}, err
	}
	return pendingMoveEvent{
		asset:               fresh,
		prevDisplay:         prevDisplay,
		emitInvalidUTF8Path: !wasInvalidUTF8 && fresh.Diagnostics.InvalidUTF8Path,
		emitRestored:        wasMissing,
	}, nil
}

func promoteHistoricalMoveDigest(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	fresh *domain.MediaAsset,
	lockedVolumes map[string]domain.Volume,
	inspected InspectedFile,
	now time.Time,
) error {
	promoted := domain.AssetDigest{
		AssetID:    fresh.ID,
		Kind:       inspected.DigestKind,
		Value:      inspected.Digest,
		IsCurrent:  true,
		Reason:     domain.DigestReasonScan,
		RecordedAt: now,
	}
	if err := cw.RecordAssetDigest(ctx, &promoted); err != nil {
		return err
	}
	matched := false
	for i := range fresh.Digests {
		if fresh.Digests[i].Kind != promoted.Kind {
			continue
		}
		if fresh.Digests[i].Value == promoted.Value {
			fresh.Digests[i].IsCurrent = true
			matched = true
		} else {
			fresh.Digests[i].IsCurrent = false
		}
	}
	if !matched {
		fresh.Digests = append(fresh.Digests, promoted)
	}
	fresh.Format = inspected.Format
	fresh.PageCount = inspected.PageCount
	fresh.CoverPageIndex = inspected.CoverPageIndex
	fresh.SuppressedPages = slices.Clone(inspected.SuppressedPages)
	fresh.Diagnostics.ImageCodecs = slices.Clone(inspected.ImageCodecs)
	fresh.Diagnostics.SolidArchive = inspected.SolidArchive

	vol := lockedVolumes[fresh.VolumeID]
	if shouldSyncMovedVolumePageCount(vol, fresh.ID, inspected.PageCount) {
		vol.PageCount = inspected.PageCount
		vol.UpdatedAt = now
		if err := cw.UpdateVolume(ctx, &vol); err != nil {
			return err
		}
		lockedVolumes[fresh.VolumeID] = vol
	}
	return nil
}

func shouldSyncMovedVolumePageCount(vol domain.Volume, assetID string, pageCount int) bool {
	if vol.PreferredAssetID != nil && *vol.PreferredAssetID != assetID {
		return false
	}
	if vol.LockedFields.IsLocked("*") || vol.LockedFields.IsLocked("page_count") {
		return false
	}
	return vol.PageCount != pageCount
}

func (s *Scanner) appendAssetEvent(
	ctx context.Context,
	appender storage.EventRepository,
	kind domain.EventKind,
	libraryID string,
	asset domain.MediaAsset,
) error {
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
	_, err := s.outbox.AppendPayload(
		ctx,
		appender,
		kind,
		domain.EventVersion1,
		domain.AggregateTypeAsset,
		asset.ID,
		payload,
	)
	return err
}

func (s *Scanner) appendMoveEvents(
	ctx context.Context,
	appender storage.EventRepository,
	libraryID string,
	ev pendingMoveEvent,
) error {
	diag := ev.asset.Diagnostics.CompatibilityDiagnostics()
	movedPayload := domain.AssetEventPayloadV1{
		AssetID:             ev.asset.ID,
		VolumeID:            ev.asset.VolumeID,
		LibraryID:           libraryID,
		LibraryRootID:       ev.asset.LibraryRootID,
		Format:              ev.asset.Format,
		PathDisplay:         ev.asset.RelPathDisplay,
		PreviousPathDisplay: ev.prevDisplay,
		Diagnostics:         &diag,
	}
	if _, err := s.outbox.AppendPayload(
		ctx,
		appender,
		domain.EventAssetMoved,
		domain.EventVersion1,
		domain.AggregateTypeAsset,
		ev.asset.ID,
		movedPayload,
	); err != nil {
		return err
	}
	if ev.emitRestored {
		if err := s.appendAssetEvent(ctx, appender, domain.EventAssetRestored, libraryID, ev.asset); err != nil {
			return err
		}
	}
	if ev.emitInvalidUTF8Path {
		if err := s.appendAssetEvent(ctx, appender, domain.EventAssetInvalidUTF8Path, libraryID, ev.asset); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scanner) executeModifies(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	modifies []plannedModify,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	return runReconcileStep(
		ctx,
		checkCancel,
		modifies,
		func(mod plannedModify) error {
			applied, wasMissing, err := s.applyExternalModify(ctx, libraryID, checkedRoots, mod)
			if err != nil {
				return err
			}
			if applied {
				res.ModifiedCount++
				if wasMissing {
					res.RestoredCount++
				}
			}
			return nil
		},
		func(mod plannedModify, err error) {
			res.recordReconcileSkipped(mod.RootID, SkippedEntry{
				RelPath: mod.Inspected.RelPath,
				Reason:  SkipReasonIndexFailed,
				Err:     err,
			})
		},
	)
}

func verifyInspectedBundleChecked(checkedRoots []RootCheckResult, rootID string, relBytes []byte, inspected InspectedFile) (InspectedFile, bool) {
	if inspected.Sidecars == nil || !inspected.Sidecars.needsPrecommitVerification() {
		return inspected, false
	}
	rootBytes := findCheckedRootBytes(checkedRoots, rootID)
	if len(rootBytes) == 0 {
		return inspected, false
	}
	vb, mediaChanged := verifyBundleBeforeCommit(rootBytes, relBytes, inspected.Size, inspected.Mtime, *inspected.Sidecars)
	if mediaChanged {
		downgraded := downgradeBundleIndeterminate(*inspected.Sidecars, "media_changed", nil)
		inspected.Sidecars = &downgraded
		return inspected, true
	}
	inspected.Sidecars = &vb
	return inspected, false
}

//nolint:unused // Retained for precommit single-bundle verification callers and regression probes.
func verifyInspectedBundleForRoot(checkedRoots []RootCheckResult, rootID string, relBytes []byte, inspected InspectedFile) InspectedFile {
	vi, _ := verifyInspectedBundleChecked(checkedRoots, rootID, relBytes, inspected)
	return vi
}

func (s *Scanner) applyExternalModifyCatalogue(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	lib *domain.Library,
	vol domain.Volume,
	updatedAsset domain.MediaAsset,
	relPath domain.PathIdentity,
	verifiedInspected InspectedFile,
	now time.Time,
) error {
	parentDir := parentDirBytes(relPath.Bytes)
	dirHasMylar, err := dirHasMylarState(ctx, cw, updatedAsset.LibraryRootID, parentDir)
	if err != nil {
		return err
	}
	useSidecarAtomic, prevState, prevTargets, err := shouldUseAtomicSidecarModify(ctx, tx, cw, updatedAsset.ID, vol.ID, verifiedInspected)
	if err != nil {
		return err
	}
	if useSidecarAtomic {
		return s.refreshModifiedCatalogueWithSidecarOwnership(ctx, tx, cw, lib, vol, updatedAsset, relPath, verifiedInspected, prevState, prevTargets, now)
	}
	if err := refreshModifiedCatalogue(ctx, tx, cw, lib, vol, relPath, verifiedInspected, now); err != nil {
		return err
	}
	if err := persistEmbeddedOnlyModifyState(ctx, tx, cw, updatedAsset, verifiedInspected, prevState, now); err != nil {
		return err
	}
	if !dirHasMylar {
		return nil
	}
	return reconcileDirMylarPeers(ctx, tx, cw, s.outbox, lib.ID, updatedAsset.LibraryRootID, parentDir, nil, false, now)
}

func (s *Scanner) applyExternalModify(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	mod plannedModify,
) (bool, bool, error) {
	relPath, err := normalizeInspectedRelPath(mod.Inspected.RelPath)
	if err != nil {
		return false, false, err
	}
	verifiedInspected, mediaChanged := verifyInspectedBundleChecked(checkedRoots, mod.RootID, relPath.Bytes, mod.Inspected)
	if mediaChanged {
		return false, false, fmt.Errorf("%w: asset %q changed concurrently before modify", ErrStaleAssetState, mod.Existing.ID)
	}
	var (
		applied    bool
		wasMissing bool
	)
	err = s.withLockedAssetSnapshot(ctx, libraryID, checkedRoots, mod.Existing, "modify",
		func(tx storage.Tx, cw storage.CatalogueWriteRepository, vol *domain.Volume, asset *domain.MediaAsset) error {
			libRepo := tx.Libraries()
			appender := tx.Events()
			if libRepo == nil || appender == nil {
				return errors.New("scanner: library and event repositories are required")
			}
			lib, err := libRepo.GetLibraryByID(ctx, libraryID)
			if err != nil {
				return err
			}
			if asset.VolumeID != vol.ID || asset.LibraryRootID != mod.RootID || !bytes.Equal(asset.RelPathBytes, relPath.Bytes) {
				return fmt.Errorf("%w: asset %q changed concurrently before modify", ErrStaleAssetState, mod.Existing.ID)
			}
			if cur, ok := asset.CurrentDigest(verifiedInspected.DigestKind); ok && cur.Value == verifiedInspected.Digest {
				return nil
			}

			now := s.now().UTC().Truncate(time.Microsecond)
			wasMissing = asset.MissingSince != nil
			updatedAsset, err := s.persistExternalModifyAsset(ctx, cw, *asset, relPath, verifiedInspected, now)
			if err != nil {
				return err
			}
			if err := s.applyExternalModifyCatalogue(ctx, tx, cw, lib, *vol, updatedAsset, relPath, verifiedInspected, now); err != nil {
				return err
			}
			if err := s.appendExternalModifyEvents(ctx, appender, lib.ID, updatedAsset, wasMissing); err != nil {
				return err
			}
			applied = true
			return nil
		},
	)
	return applied, wasMissing, err
}

func shouldUseAtomicSidecarModify(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	assetID, volumeID string,
	inspected InspectedFile,
) (bool, AssetSidecarState, []string, error) {
	prevState, prevTargets, err := loadPrevAssetSidecarState(ctx, cw, assetID)
	if err != nil {
		return false, AssetSidecarState{}, nil, err
	}
	if (inspected.Sidecars != nil && inspected.Sidecars.hasActionableChange()) ||
		hasEmbeddedBookTitleSort(inspected) ||
		prevState.hasPersistedEvidence() ||
		prevState.hasEmbeddedBookTitleSort() {
		return true, prevState, prevTargets, nil
	}
	volOwns, err := volumeParticipatesInSidecarOwnership(ctx, cw, volumeID)
	if err != nil {
		return false, AssetSidecarState{}, nil, err
	}
	if volOwns {
		return true, prevState, prevTargets, nil
	}
	_, primarySeries, err := findPrimarySeriesForUpdate(ctx, tx, cw, volumeID)
	if err != nil {
		return false, AssetSidecarState{}, nil, err
	}
	if primarySeries != nil {
		serOwns, err := seriesParticipatesInSidecarOwnership(ctx, cw, primarySeries.ID)
		if err != nil {
			return false, AssetSidecarState{}, nil, err
		}
		if serOwns {
			return true, prevState, prevTargets, nil
		}
	}
	return false, prevState, prevTargets, nil
}

func persistEmbeddedOnlyModifyState(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	updatedAsset domain.MediaAsset,
	inspected InspectedFile,
	prevState AssetSidecarState,
	now time.Time,
) error {
	// Always persist the verified revision state — including confirmed embedded absence
	// (Embedded == nil) — so subsequent sidecar additions never reconcile stale cached
	// embedded metadata from a prior revision.
	embState := buildAssetSidecarStateFromInspected(inspected, prevState)
	embState.VolumeID = updatedAsset.VolumeID
	if _, primarySeries, err := findPrimarySeriesForUpdate(ctx, tx, cw, updatedAsset.VolumeID); err == nil && primarySeries != nil {
		embState.PrimarySeriesID = primarySeries.ID
		if primarySeries.ResolverKey != nil {
			embState.PrimarySeriesKey = *primarySeries.ResolverKey
		}
		if embState.Embedded != nil || embState.hasPersistedEvidence() {
			embState.TargetSeriesIDs = []string{primarySeries.ID}
		} else {
			embState.TargetSeriesIDs = nil
		}
	} else if err != nil {
		return err
	} else {
		embState.PrimarySeriesID = ""
		embState.PrimarySeriesKey = ""
		embState.TargetSeriesIDs = nil
	}
	if !embState.HasEmbedded && embState.Embedded == nil && !embState.hasPersistedEvidence() && !prevState.HasEmbedded {
		return nil
	}
	return persistAssetSidecarState(ctx, cw, updatedAsset.ID, embState, now)
}

func (s *Scanner) refreshModifiedCatalogueWithSidecarOwnership(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	lib *domain.Library,
	vol domain.Volume,
	updatedAsset domain.MediaAsset,
	relPath domain.PathIdentity,
	inspected InspectedFile,
	prevState AssetSidecarState,
	prevTargets []string,
	now time.Time,
) error {
	nextState := buildAssetSidecarStateFromInspected(inspected, prevState)
	res, _, err := resolveWithMergedEvidence(updatedAsset.Format, nextState, relPath, lib.ResolverChain)
	if err != nil {
		return err
	}
	res.Number = normalizeZeroFloatPtr(res.Number)

	// Update ONLY structural volume fields first so sidecar reconciliation always
	// observes the actual updated volume row (never a stale pre-modify snapshot).
	updatedVol, structChanged := mergeVolumeStructuralForModify(vol, res, inspected.PageCount, now)
	if structChanged {
		if err := cw.UpdateVolume(ctx, &updatedVol); err != nil {
			return err
		}
	}

	existingPrimary, primarySeries, err := findPrimarySeriesForUpdate(ctx, tx, cw, updatedVol.ID)
	if err != nil {
		return err
	}
	// If the volume has no immutable primary lock and no primary yet, allow resolving a new primary.
	if existingPrimary == nil && !res.Standalone && res.Series != nil {
		created, _, _, sErr := resolveOrCreateSeriesFromInspected(ctx, cw, lib.ID, res, inspected, now)
		if sErr != nil {
			return sErr
		}
		if created != nil {
			primarySeries, err = cw.GetSeriesByIDForUpdate(ctx, created.ID)
			if err != nil {
				return err
			}
			if err := syncIndexedVolumeMembershipsWithSecondary(ctx, tx, updatedVol.ID, primarySeries.ID, res, nil, false); err != nil {
				return err
			}
		}
	}

	return reconcileAssetSidecarStateAndTargets(
		ctx, tx, cw, s.outbox, lib.ID, updatedAsset, &updatedVol,
		primarySeries, false, false, nextState, prevTargets,
		true, now,
	)
}

func mergeVolumeStructuralForModify(existing domain.Volume, res resolver.Result, pageCount int, now time.Time) (domain.Volume, bool) {
	out := existing
	wholeLocked := existing.LockedFields.IsLocked("*")
	unlocked := func(f string) bool { return !wholeLocked && !existing.LockedFields.IsLocked(f) }
	changed := false
	if unlocked("kind") && res.VolumeKind != "" && out.Kind != res.VolumeKind {
		out.Kind = res.VolumeKind
		changed = true
	}
	if unlocked("number") && res.Number != nil && !ptrEqual(out.Number, res.Number) {
		n := *res.Number
		out.Number = &n
		changed = true
	}
	if unlocked("page_count") && out.PageCount != pageCount {
		out.PageCount = pageCount
		changed = true
	}
	if changed {
		out.UpdatedAt = now
	}
	return out, changed
}

func (s *Scanner) appendExternalModifyEvents(
	ctx context.Context,
	appender storage.EventRepository,
	libraryID string,
	asset domain.MediaAsset,
	wasMissing bool,
) error {
	if err := s.appendAssetEvent(ctx, appender, domain.EventAssetModified, libraryID, asset); err != nil {
		return err
	}
	if wasMissing {
		return s.appendAssetEvent(ctx, appender, domain.EventAssetRestored, libraryID, asset)
	}
	return nil
}

func (s *Scanner) persistExternalModifyAsset(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	asset domain.MediaAsset,
	relPath domain.PathIdentity,
	inspected InspectedFile,
	now time.Time,
) (domain.MediaAsset, error) {
	newDigest := domain.AssetDigest{
		AssetID:    asset.ID,
		Kind:       inspected.DigestKind,
		Value:      inspected.Digest,
		IsCurrent:  true,
		Reason:     domain.DigestReasonExternalModify,
		RecordedAt: now,
	}
	if err := cw.RecordAssetDigest(ctx, &newDigest); err != nil {
		return domain.MediaAsset{}, err
	}

	wasMissing := asset.MissingSince != nil
	updated := asset
	updated.FileSize = inspected.Size
	updated.FileMtime = optionalNormalizedMtimePtr(inspected.Mtime)
	updated.Format = inspected.Format
	updated.PageCount = inspected.PageCount
	updated.CoverPageIndex = inspected.CoverPageIndex
	updated.SuppressedPages = slices.Clone(inspected.SuppressedPages)
	updated.Diagnostics.ImageCodecs = slices.Clone(inspected.ImageCodecs)
	updated.Diagnostics.SolidArchive = inspected.SolidArchive
	updated.Diagnostics.InvalidUTF8Path = relPath.InvalidUTF8
	updated.MissingSince = nil
	updated.RetiredAt = nil
	updated.UpdatedAt = now
	if wasMissing {
		if err := cw.UpdateAsset(ctx, &updated); err != nil {
			return domain.MediaAsset{}, err
		}
		return updated, nil
	}
	if err := cw.UpdateAssetContent(ctx, &updated); err != nil {
		return domain.MediaAsset{}, err
	}
	return updated, nil
}

func refreshModifiedCatalogue(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	lib *domain.Library,
	vol domain.Volume,
	relPath domain.PathIdentity,
	inspected InspectedFile,
	now time.Time,
) error {
	res, err := resolveInspectedFile(inspected, relPath, lib.ResolverChain)
	if err != nil {
		return err
	}
	res.Number = normalizeZeroFloatPtr(res.Number)

	var proposedVol domain.Volume
	if inspected.OPFMetadata != nil {
		proposedVol = buildProposedVolumeFromSidecar(lib.ID, res, inspected, now)
	} else {
		proposedVol = buildProposedVolume(lib.ID, res, inspected, now)
	}
	if _, err := updateMatchedVolume(ctx, cw, vol, proposedVol, now); err != nil {
		return err
	}

	if inspected.OPFMetadata != nil {
		if err := reconcileModifiedEPUBSeriesAndMemberships(ctx, tx, cw, lib.ID, vol.ID, vol.LockedFields, res, inspected, now); err != nil {
			return err
		}
		return importSidecarVolumeCredits(ctx, tx, vol.ID, inspected.OPFMetadata.Volume.Credits)
	}

	if err := reconcileModifiedSeriesAndMemberships(ctx, tx, cw, lib.ID, vol.ID, vol.LockedFields, res, inspected.ComicInfo, now); err != nil {
		return err
	}

	if inspected.ComicInfo != nil {
		return comicinfo.ImportVolumeCreditsAndEntities(ctx, tx, vol.ID, *inspected.ComicInfo)
	}
	if inspected.ComicInfoErr == nil {
		return comicinfo.ImportVolumeCreditsAndEntities(ctx, tx, vol.ID, comicinfo.Metadata{})
	}
	return nil
}

func reconcileModifiedEPUBSeriesAndMemberships(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID, volumeID string,
	volLocks domain.FieldLocks,
	res resolver.Result,
	inspected InspectedFile,
	now time.Time,
) error {
	membershipRepo := tx.SeriesMemberships()
	if membershipRepo == nil {
		return errors.New("scanner: series membership repository is required")
	}
	existingMemberships, err := membershipRepo.ListMembershipsByVolume(ctx, volumeID)
	if err != nil {
		return err
	}
	var existingPrimary *domain.SeriesMembership
	for i := range existingMemberships {
		if existingMemberships[i].IsPrimary {
			m := existingMemberships[i]
			existingPrimary = &m
			break
		}
	}

	if volLocks.IsLocked("*") || volLocks.IsLocked("memberships") {
		if existingPrimary == nil {
			return nil
		}
		return reconcileImmutableModifyEPUBPrimary(ctx, tx, cw, libraryID, volumeID, *existingPrimary, res, inspected, true, now)
	}
	if existingPrimary != nil && isImmutableModifyPrimary(*existingPrimary) {
		return reconcileImmutableModifyEPUBPrimary(ctx, tx, cw, libraryID, volumeID, *existingPrimary, res, inspected, false, now)
	}

	series, proposedSeries, seriesCreated, err := resolveOrCreateSeriesFromInspected(ctx, cw, libraryID, res, inspected, now)
	if err != nil {
		return err
	}
	var seriesID string
	var secondary []domain.SeriesMembership
	if series != nil {
		seriesID = series.ID
		secondary, err = resolveSecondaryMemberships(ctx, cw, libraryID, res.Series.Key, inspected.OPFMetadata, now)
		if err != nil {
			return err
		}
	}
	if err := syncIndexedVolumeMembershipsWithSecondary(ctx, tx, volumeID, seriesID, res, secondary, false); err != nil {
		return err
	}
	if !seriesCreated && series != nil {
		if _, err := syncExistingSeries(ctx, cw, series.ID, proposedSeries, now); err != nil {
			return err
		}
	}
	return nil
}

func reconcileImmutableModifyEPUBPrimary(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID, volumeID string,
	primary domain.SeriesMembership,
	res resolver.Result,
	inspected InspectedFile,
	volMembershipsLocked bool,
	now time.Time,
) error {
	existingSeries, err := cw.GetSeriesByID(ctx, primary.SeriesID)
	if err != nil {
		return err
	}
	sameSeries := !res.Standalone && res.Series != nil &&
		existingSeries.ResolverKey != nil &&
		*existingSeries.ResolverKey == res.Series.Key

	if volMembershipsLocked {
		if !sameSeries {
			return nil
		}
		proposedSeries := buildProposedSeriesFromSidecar(libraryID, *res.Series, inspected.OPFMetadata, now)
		_, err = syncExistingSeries(ctx, cw, existingSeries.ID, proposedSeries, now)
		return err
	}

	var excludeKey string
	if !res.Standalone && res.Series != nil {
		excludeKey = res.Series.Key
	}
	secondary, err := resolveSecondaryMemberships(ctx, cw, libraryID, excludeKey, inspected.OPFMetadata, now)
	if err != nil {
		return err
	}
	// Supply the protected primary in desired so ValidateSeriesMemberships sees
	// exactly one primary alongside the declared secondary memberships; the
	// repository preserves MANUAL/locked fields verbatim and never demotes it.
	primaryKind := primary.Kind
	primaryPos := normalizeZeroFloatPtr(primary.Position)
	if sameSeries {
		primaryKind = domain.MembershipKindSeries
		primaryPos = normalizeZeroFloatPtr(res.Number)
	}
	desired := make([]domain.SeriesMembership, 0, 1+len(secondary))
	seen := make(map[string]struct{}, 1+len(secondary))
	seen[existingSeries.ID] = struct{}{}
	desired = append(desired, domain.SeriesMembership{
		VolumeID:  volumeID,
		SeriesID:  existingSeries.ID,
		IsPrimary: true,
		Kind:      primaryKind,
		Position:  primaryPos,
		Source:    domain.MembershipSourceResolver,
	})
	for _, m := range secondary {
		if _, dup := seen[m.SeriesID]; dup {
			continue
		}
		seen[m.SeriesID] = struct{}{}
		m.VolumeID = volumeID
		desired = append(desired, m)
	}
	if err := tx.SeriesMemberships().SyncResolverMemberships(ctx, volumeID, desired); err != nil {
		return err
	}
	if !sameSeries {
		return nil
	}
	proposedSeries := buildProposedSeriesFromSidecar(libraryID, *res.Series, inspected.OPFMetadata, now)
	_, err = syncExistingSeries(ctx, cw, existingSeries.ID, proposedSeries, now)
	return err
}

func reconcileModifiedSeriesAndMemberships(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID, volumeID string,
	volLocks domain.FieldLocks,
	res resolver.Result,
	meta *comicinfo.Metadata,
	now time.Time,
) error {
	membershipRepo := tx.SeriesMemberships()
	if membershipRepo == nil {
		return errors.New("scanner: series membership repository is required")
	}
	existingMemberships, err := membershipRepo.ListMembershipsByVolume(ctx, volumeID)
	if err != nil {
		return err
	}

	var existingPrimary *domain.SeriesMembership
	for i := range existingMemberships {
		if existingMemberships[i].IsPrimary {
			m := existingMemberships[i]
			existingPrimary = &m
			break
		}
	}

	if volLocks.IsLocked("*") || volLocks.IsLocked("memberships") {
		if existingPrimary == nil {
			return nil
		}
		return reconcileImmutableModifyPrimary(ctx, tx, cw, libraryID, volumeID, *existingPrimary, res, meta, now)
	}

	if existingPrimary != nil && isImmutableModifyPrimary(*existingPrimary) {
		return reconcileImmutableModifyPrimary(ctx, tx, cw, libraryID, volumeID, *existingPrimary, res, meta, now)
	}

	series, proposedSeries, seriesCreated, err := resolveOrCreateSeries(ctx, cw, libraryID, res, meta, now)
	if err != nil {
		return err
	}
	var seriesID string
	if series != nil {
		seriesID = series.ID
	}
	if err := syncIndexedVolumeMemberships(ctx, tx, volumeID, seriesID, res, false); err != nil {
		return err
	}
	if !seriesCreated && series != nil {
		if _, err := syncExistingSeries(ctx, cw, series.ID, proposedSeries, now); err != nil {
			return err
		}
	}
	return nil
}

func reconcileImmutableModifyPrimary(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID, volumeID string,
	primary domain.SeriesMembership,
	res resolver.Result,
	meta *comicinfo.Metadata,
	now time.Time,
) error {
	existingSeries, err := cw.GetSeriesByID(ctx, primary.SeriesID)
	if err != nil {
		return err
	}
	sameSeries := !res.Standalone && res.Series != nil &&
		existingSeries.ResolverKey != nil &&
		*existingSeries.ResolverKey == res.Series.Key
	if !sameSeries {
		return tx.SeriesMemberships().SyncResolverMemberships(ctx, volumeID, nil)
	}

	if err := syncIndexedVolumeMemberships(ctx, tx, volumeID, existingSeries.ID, res, false); err != nil {
		return err
	}
	proposedSeries := buildProposedSeries(libraryID, *res.Series, meta, now)
	_, err = syncExistingSeries(ctx, cw, existingSeries.ID, proposedSeries, now)
	return err
}

func isImmutableModifyPrimary(m domain.SeriesMembership) bool {
	if !m.IsPrimary {
		return false
	}
	if m.Source == domain.MembershipSourceManual {
		return true
	}
	return m.LockedFields.IsLocked("*") ||
		m.LockedFields.IsLocked("is_primary") ||
		m.LockedFields.IsLocked("membership") ||
		m.LockedFields.IsLocked("series_id")
}

func runReconcileStep[T any](
	ctx context.Context,
	checkCancel func(context.Context) error,
	items []T,
	apply func(T) error,
	onSkip func(T, error),
) error {
	var writeErrs []error
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(writeErrs, err)...)
		}
		if err := checkScanCancel(ctx, checkCancel); err != nil {
			return errors.Join(append(writeErrs, err)...)
		}
		if err := apply(item); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return errors.Join(append(writeErrs, ctxErr)...)
			}
			if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
				return errors.Join(append(writeErrs, err)...)
			}
			if onSkip != nil {
				onSkip(item, err)
			}
			writeErrs = append(writeErrs, err)
		}
	}
	return errors.Join(writeErrs...)
}

func (s *Scanner) withLockedAssetSnapshot(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	expected domain.MediaAsset,
	action string,
	fn func(tx storage.Tx, cw storage.CatalogueWriteRepository, vol *domain.Volume, asset *domain.MediaAsset) error,
) error {
	return s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		// Canonical global lock order shared by Indexer and Scanner:
		//  1. libraries (FOR UPDATE)
		//  2. library_roots (id ASC, FOR NO KEY UPDATE)
		//  3. library_sidecar_lock (EXCLUSIVE)
		//  4. series resolver-key insertion & AcquireSeriesVariantLock
		//  5. volumes (FOR UPDATE)
		//  6. media_assets (FOR UPDATE)
		//  7. series_memberships (FOR UPDATE / sync)
		//  8. series (FOR UPDATE)
		//  9. ownership (FOR UPDATE)
		if err := lockAndVerifyRootSnapshot(ctx, tx, libraryID, checkedRoots); err != nil {
			return err
		}
		cw := tx.CatalogueWrites()
		if cw == nil {
			return errors.New("scanner: catalogue write repository is required")
		}
		if err := cw.AcquireLibrarySidecarLock(ctx, libraryID); err != nil {
			return err
		}
		vol, err := cw.GetVolumeByIDForUpdate(ctx, expected.VolumeID)
		if err != nil {
			return err
		}
		asset, err := cw.GetAssetByIDForUpdate(ctx, expected.ID)
		if err != nil {
			return err
		}
		if err := verifyLockedAssetSnapshot(*asset, expected, action); err != nil {
			return err
		}
		return fn(tx, cw, vol, asset)
	})
}

func (s *Scanner) executeRestores(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	restores []plannedRestore,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	return runReconcileStep(
		ctx,
		checkCancel,
		restores,
		func(r plannedRestore) error {
			if err := s.applySamePathRestore(ctx, libraryID, checkedRoots, r); err != nil {
				return err
			}
			res.RestoredCount++
			return nil
		},
		func(r plannedRestore, err error) {
			res.recordReconcileSkipped(r.RootID, SkippedEntry{
				RelPath: r.Inspected.RelPath,
				Reason:  SkipReasonIndexFailed,
				Err:     err,
			})
		},
	)
}

func (s *Scanner) applySamePathRestore(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	r plannedRestore,
) error {
	relPath, err := normalizeInspectedRelPath(r.Inspected.RelPath)
	if err != nil {
		return err
	}
	verifiedInspected, mediaChanged := verifyInspectedBundleChecked(checkedRoots, r.RootID, relPath.Bytes, r.Inspected)
	if mediaChanged {
		return fmt.Errorf("%w: asset %q changed concurrently before restore", ErrStaleAssetState, r.Existing.ID)
	}
	return s.withLockedAssetSnapshot(ctx, libraryID, checkedRoots, r.Existing, "restore",
		func(tx storage.Tx, cw storage.CatalogueWriteRepository, vol *domain.Volume, asset *domain.MediaAsset) error {
			appender := tx.Events()
			if appender == nil {
				return errors.New("scanner: event repository is required")
			}
			if asset.MissingSince == nil || asset.LibraryRootID != r.RootID || !bytes.Equal(asset.RelPathBytes, relPath.Bytes) {
				return fmt.Errorf("%w: asset %q changed concurrently before restore", ErrStaleAssetState, r.Existing.ID)
			}
			now := s.now().UTC().Truncate(time.Microsecond)
			cur, hasCur := asset.CurrentDigest(verifiedInspected.DigestKind)
			updatedVol := *vol
			if !hasCur || cur.Value != verifiedInspected.Digest {
				if !hasMatchingHistoricalDigest(*asset, verifiedInspected.DigestKind, verifiedInspected.Digest) {
					return fmt.Errorf("%w: asset %q digest changed concurrently before restore", ErrStaleAssetState, r.Existing.ID)
				}
				vols := map[string]domain.Volume{vol.ID: *vol}
				if err := promoteHistoricalMoveDigest(ctx, cw, asset, vols, verifiedInspected, now); err != nil {
					return err
				}
				updatedVol = vols[vol.ID]
			}
			asset.FileSize = verifiedInspected.Size
			asset.FileMtime = optionalNormalizedMtimePtr(verifiedInspected.Mtime)
			asset.MissingSince = nil
			asset.RetiredAt = nil
			asset.UpdatedAt = now
			if err := cw.UpdateAsset(ctx, asset); err != nil {
				return err
			}
			if err := s.reconcileMovedAssetSidecars(ctx, tx, cw, libraryID, updatedVol, *asset, verifiedInspected, now); err != nil {
				return err
			}
			return s.appendAssetEvent(ctx, appender, domain.EventAssetRestored, libraryID, *asset)
		},
	)
}

func (s *Scanner) executeSidecarRefreshes(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	refreshes []plannedSidecarRefresh,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	return runReconcileStep(
		ctx,
		checkCancel,
		refreshes,
		func(ref plannedSidecarRefresh) error {
			return s.applySidecarRefresh(ctx, libraryID, checkedRoots, ref)
		},
		func(ref plannedSidecarRefresh, err error) {
			res.recordReconcileSkipped(ref.RootID, SkippedEntry{
				RelPath: domain.NewPathIdentity(ref.Existing.RelPathBytes),
				Reason:  SkipReasonIndexFailed,
				Err:     err,
			})
		},
	)
}

func (s *Scanner) applySidecarRefresh(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	ref plannedSidecarRefresh,
) error {
	rootBytes := findCheckedRootBytes(checkedRoots, ref.RootID)
	if len(rootBytes) == 0 {
		return ErrStalePreCheck
	}

	// Re-verify both media stat and every sidecar observation outside DB write locks.
	verifiedBundle, mediaChanged := verifyBundleBeforeCommit(rootBytes, ref.Existing.RelPathBytes, ref.Size, ref.Mtime, ref.Sidecars)
	if mediaChanged {
		return nil
	}

	return s.withLockedAssetSnapshot(ctx, libraryID, checkedRoots, ref.Existing, "sidecar refresh",
		func(tx storage.Tx, cw storage.CatalogueWriteRepository, vol *domain.Volume, asset *domain.MediaAsset) error {
			if asset.LibraryRootID != ref.RootID || !bytes.Equal(asset.RelPathBytes, ref.Existing.RelPathBytes) {
				return fmt.Errorf("%w: asset %q changed concurrently before sidecar refresh", ErrStaleAssetState, ref.Existing.ID)
			}
			prevState, prevTargets, err := loadPrevAssetSidecarState(ctx, cw, asset.ID)
			if err != nil {
				return err
			}
			if !applyEmbeddedFallbackIfVerified(asset, ref.Inspected, &prevState) {
				return nil
			}
			nextState := applyBundleToState(prevState, &verifiedBundle)
			now := s.now().UTC().Truncate(time.Microsecond)

			_, primarySeries, err := findPrimarySeriesForUpdate(ctx, tx, cw, vol.ID)
			if err != nil {
				return err
			}
			return reconcileAssetSidecarStateAndTargets(
				ctx, tx, cw, s.outbox, libraryID, *asset, vol,
				primarySeries, false, false, nextState, prevTargets,
				true, now,
			)
		},
	)
}

func findCheckedRootBytes(checkedRoots []RootCheckResult, rootID string) []byte {
	for _, cr := range checkedRoots {
		if cr.LibraryRootID == rootID {
			return cr.RootPath.Bytes
		}
	}
	return nil
}

func applyEmbeddedFallbackIfVerified(asset *domain.MediaAsset, inspected *InspectedFile, state *AssetSidecarState) bool {
	if inspected == nil {
		return true
	}
	cur, hasCur := asset.CurrentDigest(inspected.DigestKind)
	if !hasCur || cur.Value != inspected.Digest {
		// Media bytes changed with identical size/mtime; do not treat as sidecar-only.
		return false
	}
	state.HasEmbedded = true
	state.MediaSize = inspected.Size
	state.MediaMtime = optionalNormalizedMtimePtr(inspected.Mtime)
	state.MediaDigest = inspected.Digest
	state.Embedded = snapshotFromInspectedEmbedded(*inspected)
	return true
}

func (s *Scanner) executeMtimeRefreshes(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	refreshes []plannedModify,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	return runReconcileStep(
		ctx,
		checkCancel,
		refreshes,
		func(ref plannedModify) error {
			return s.applyMtimeRefresh(ctx, libraryID, checkedRoots, ref)
		},
		func(ref plannedModify, err error) {
			res.recordReconcileSkipped(ref.RootID, SkippedEntry{
				RelPath: ref.Inspected.RelPath,
				Reason:  SkipReasonIndexFailed,
				Err:     err,
			})
		},
	)
}

func (s *Scanner) applyMtimeRefresh(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	ref plannedModify,
) error {
	verifiedInspected, mediaChanged := verifyInspectedBundleChecked(checkedRoots, ref.RootID, ref.Inspected.RelPath.Bytes, ref.Inspected)
	if mediaChanged {
		return fmt.Errorf("%w: asset %q changed concurrently before mtime refresh", ErrStaleAssetState, ref.Existing.ID)
	}
	return s.withLockedAssetSnapshot(ctx, libraryID, checkedRoots, ref.Existing, "mtime refresh",
		func(tx storage.Tx, cw storage.CatalogueWriteRepository, vol *domain.Volume, asset *domain.MediaAsset) error {
			if asset.LibraryRootID != ref.RootID || !bytes.Equal(asset.RelPathBytes, verifiedInspected.RelPath.Bytes) {
				return fmt.Errorf("%w: asset %q changed concurrently before mtime refresh", ErrStaleAssetState, ref.Existing.ID)
			}
			cur, ok := asset.CurrentDigest(verifiedInspected.DigestKind)
			if !ok || cur.Value != verifiedInspected.Digest {
				return fmt.Errorf("%w: asset %q digest changed concurrently before mtime refresh", ErrStaleAssetState, ref.Existing.ID)
			}

			updated := *asset
			updated.FileSize = verifiedInspected.Size
			updated.FileMtime = optionalNormalizedMtimePtr(verifiedInspected.Mtime)
			now := s.now().UTC().Truncate(time.Microsecond)
			updated.UpdatedAt = now
			if err := cw.UpdateAssetContent(ctx, &updated); err != nil {
				return err
			}
			return s.reconcileMovedAssetSidecars(ctx, tx, cw, libraryID, *vol, updated, verifiedInspected, now)
		},
	)
}

func (s *Scanner) executeMarkMissing(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	items []plannedAssetTransition,
	missingAt time.Time,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	return runReconcileStep(
		ctx,
		checkCancel,
		items,
		func(item plannedAssetTransition) error {
			if err := s.applyMarkMissing(ctx, libraryID, checkedRoots, item, missingAt); err != nil {
				return err
			}
			res.MissingCount++
			return nil
		},
		nil,
	)
}

func (s *Scanner) applyMarkMissing(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	item plannedAssetTransition,
	missingAt time.Time,
) error {
	return s.withLockedAssetSnapshot(ctx, libraryID, checkedRoots, item.Existing, "mark missing",
		func(tx storage.Tx, cw storage.CatalogueWriteRepository, _ *domain.Volume, asset *domain.MediaAsset) error {
			appender := tx.Events()
			if appender == nil {
				return errors.New("scanner: event repository is required")
			}
			if asset.MissingSince != nil || asset.RetiredAt != nil {
				return fmt.Errorf("%w: asset %q already missing before mark missing", ErrStaleAssetState, item.Existing.ID)
			}
			ts := missingAt.UTC().Truncate(time.Microsecond)
			asset.MissingSince = &ts
			asset.UpdatedAt = ts
			if err := cw.UpdateAsset(ctx, asset); err != nil {
				return err
			}
			if err := reconcileDirMylarPeers(ctx, tx, cw, s.outbox, libraryID, asset.LibraryRootID, parentDirBytes(asset.RelPathBytes), nil, true, ts); err != nil {
				return err
			}
			return s.appendAssetEvent(ctx, appender, domain.EventAssetMissing, libraryID, *asset)
		},
	)
}

func (s *Scanner) executeRetireMissing(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	items []plannedAssetTransition,
	grace time.Duration,
	retiredAt time.Time,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	return runReconcileStep(
		ctx,
		checkCancel,
		items,
		func(item plannedAssetTransition) error {
			if err := s.applyRetireMissing(ctx, libraryID, checkedRoots, item, grace, retiredAt); err != nil {
				return err
			}
			res.RetiredCount++
			return nil
		},
		nil,
	)
}

func (s *Scanner) applyRetireMissing(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	item plannedAssetTransition,
	grace time.Duration,
	retiredAt time.Time,
) error {
	return s.withLockedAssetSnapshot(ctx, libraryID, checkedRoots, item.Existing, "retire",
		func(_ storage.Tx, cw storage.CatalogueWriteRepository, _ *domain.Volume, asset *domain.MediaAsset) error {
			if asset.MissingSince == nil || asset.RetiredAt != nil {
				return fmt.Errorf("%w: asset %q not eligible for retirement", ErrStaleAssetState, item.Existing.ID)
			}
			ts := retiredAt.UTC().Truncate(time.Microsecond)
			if ts.Before(asset.MissingSince.UTC().Add(grace)) {
				return fmt.Errorf("%w: asset %q grace period no longer elapsed before retire", ErrStaleAssetState, item.Existing.ID)
			}
			asset.RetiredAt = &ts
			asset.UpdatedAt = ts
			// Retirement within the missing state does not produce another missing event (ADR-0018 S3, M1B-D3).
			return cw.UpdateAsset(ctx, asset)
		},
	)
}

func (s *Scanner) executeDeferredIndexes(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	toIndex []observedFile,
	checkCancel func(context.Context) error,
	res *ScanResult,
) error {
	for _, item := range toIndex {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := checkScanCancel(ctx, checkCancel); err != nil {
			return err
		}
		verifiedInspected, mediaChanged := verifyInspectedBundleChecked(checkedRoots, item.rootID, item.inspected.RelPath.Bytes, item.inspected)
		if mediaChanged {
			res.recordReconcileSkipped(item.rootID, SkippedEntry{
				RelPath: item.inspected.RelPath,
				Reason:  SkipReasonIndexFailed,
				Err:     fmt.Errorf("%w: media file changed before index", ErrStaleAssetState),
			})
			continue
		}
		_, err := s.indexer.indexFileWithRootSnapshot(ctx, IndexFileInput{
			LibraryID:     libraryID,
			LibraryRootID: item.rootID,
			Inspected:     verifiedInspected,
		}, checkedRoots)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if errors.Is(err, ErrStalePreCheck) || isScanAbortErr(ctx, err) {
				return err
			}
			res.recordReconcileSkipped(item.rootID, SkippedEntry{
				RelPath: item.inspected.RelPath,
				Reason:  SkipReasonIndexFailed,
				Err:     err,
			})
			continue
		}
		res.IndexedCount++
	}
	return nil
}

func compareCandidateObservation(a, b candidateObservation) int {
	if c := cmp.Compare(a.rootID, b.rootID); c != 0 {
		return c
	}
	return bytes.Compare(a.inspected.RelPath.Bytes, b.inspected.RelPath.Bytes)
}

func compareAssetOrderForReconcile(a, b domain.MediaAsset) int {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		if a.CreatedAt.Before(b.CreatedAt) {
			return -1
		}
		return 1
	}
	return cmp.Compare(a.ID, b.ID)
}

func optionalNormalizedMtimePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	mt := normalizeMtime(t)
	return &mt
}

func equalOptionalNormalizedMtime(stored *time.Time, inspected time.Time) bool {
	if inspected.IsZero() {
		return stored == nil
	}
	if stored == nil {
		return false
	}
	return normalizeMtime(*stored).Equal(normalizeMtime(inspected))
}
