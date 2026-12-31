package scanner

import (
	"fmt"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

const testPlannerRootID = "root-1"

func makeTestAssetForPlanner(
	id, relPath string,
	createdAt time.Time,
	missing bool,
	digests ...domain.AssetDigest,
) domain.MediaAsset {
	pathID := domain.NewPathIdentity([]byte(relPath))
	var missingSince *time.Time
	if missing {
		ts := createdAt.Add(time.Minute)
		missingSince = &ts
	}
	return domain.MediaAsset{
		ID:             id,
		VolumeID:       "vol-" + id,
		LibraryRootID:  testPlannerRootID,
		RelPathBytes:   []byte(relPath),
		RelPathDisplay: pathID.Display,
		RelPathMatch:   pathID.Match,
		FileSize:       100,
		Format:         domain.MediaFormatCBZ,
		PageCount:      1,
		MissingSince:   missingSince,
		Digests:        digests,
		CreatedAt:      createdAt,
		UpdatedAt:      createdAt,
	}
}

func makeTestCandidateForPlanner(relPath, digest string) candidateObservation {
	pathID := domain.NewPathIdentity([]byte(relPath))
	return candidateObservation{
		loc: assetLocation{
			rootID:       testPlannerRootID,
			relPathBytes: relPath,
		},
		rootID: testPlannerRootID,
		inspected: InspectedFile{
			RelPath:    pathID,
			Format:     domain.MediaFormatCBZ,
			Size:       100,
			DigestKind: domain.DigestKindXXH364Partial,
			Digest:     digest,
			PageCount:  1,
		},
	}
}

func TestMatchMovesFixedPoint_LargeUniqueRenameAndSemantics(t *testing.T) {
	t.Parallel()

	t.Run("4000 unique-hash directory rename completes quickly", func(t *testing.T) {
		t.Parallel()
		const count = 4000
		baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

		unconfirmed := make([]domain.MediaAsset, 0, count)
		candidates := make([]candidateObservation, 0, count)
		existingByLoc := make(map[assetLocation]domain.MediaAsset, count)

		for i := range count {
			id := fmt.Sprintf("asset-%05d", i)
			oldPath := fmt.Sprintf("old_dir/book_%05d.cbz", i)
			newPath := fmt.Sprintf("new_dir/book_%05d.cbz", i)
			digest := fmt.Sprintf("hash-%05d", i)
			asset := makeTestAssetForPlanner(id, oldPath, baseTime.Add(time.Duration(i)*time.Second), false,
				domain.AssetDigest{
					AssetID:    id,
					Kind:       domain.DigestKindXXH364Partial,
					Value:      digest,
					IsCurrent:  true,
					Reason:     domain.DigestReasonScan,
					RecordedAt: baseTime,
				},
			)
			unconfirmed = append(unconfirmed, asset)
			existingByLoc[assetLocation{rootID: testPlannerRootID, relPathBytes: oldPath}] = asset
			candidates = append(candidates, makeTestCandidateForPlanner(newPath, digest))
		}

		start := time.Now()
		proposed, matchedObs := matchMovesFixedPoint(unconfirmed, candidates, existingByLoc)
		elapsed := time.Since(start)

		if len(proposed) != count {
			t.Fatalf("expected %d matched moves, got %d", count, len(proposed))
		}
		for i, matched := range matchedObs {
			if !matched {
				t.Fatalf("expected candidate %d matched", i)
			}
		}
		if elapsed > 2*time.Second {
			t.Fatalf("4000-move digest-indexed plan took too long: %v", elapsed)
		}
	})

	t.Run("current priority, tie-breaking, same-loc skip, and blocked destinations", func(t *testing.T) {
		t.Parallel()
		t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)

		// asset-hist is at blocked_hist.cbz and has dupDigest only historically + same-loc skip test:
		// asset-dup-1 (earlier) vs asset-dup-2 (later) share same current digest; candidate at
		// asset-dup-1's own location ("dup_a.cbz") must skip asset-dup-1 without losing asset-dup-1
		// for a second candidate at "dup_c.cbz".
		dupA := makeTestAssetForPlanner("a-dup-1", "dup_a.cbz", t0, false,
			domain.AssetDigest{AssetID: "a-dup-1", Kind: domain.DigestKindXXH364Partial, Value: "dup-hash", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)
		dupB := makeTestAssetForPlanner("a-dup-2", "dup_b.cbz", t0.Add(time.Second), false,
			domain.AssetDigest{AssetID: "a-dup-2", Kind: domain.DigestKindXXH364Partial, Value: "dup-hash", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)

		// Priority test: asset-cur has prio-hash as IsCurrent=true (newer CreatedAt) while
		// asset-hist has prio-hash as IsCurrent=false (older CreatedAt). Current match must win!
		histOwner := makeTestAssetForPlanner("a-hist", "hist_old.cbz", t0, false,
			domain.AssetDigest{AssetID: "a-hist", Kind: domain.DigestKindXXH364Partial, Value: "prio-hash", IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: t0},
			domain.AssetDigest{AssetID: "a-hist", Kind: domain.DigestKindXXH364Partial, Value: "hist-new-cur", IsCurrent: true, Reason: domain.DigestReasonExternalModify, RecordedAt: t0.Add(time.Minute)},
		)
		curOwner := makeTestAssetForPlanner("a-cur", "cur_old.cbz", t0.Add(2*time.Second), false,
			domain.AssetDigest{AssetID: "a-cur", Kind: domain.DigestKindXXH364Partial, Value: "prio-hash", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)

		// Blocked destination test: dest is occupied by a missing asset, so histOwner's historical
		// move target at "missing_occupied.cbz" is blocked during fixed-point convergence.
		missingOccupant := makeTestAssetForPlanner("a-missing", "missing_occupied.cbz", t0, true,
			domain.AssetDigest{AssetID: "a-missing", Kind: domain.DigestKindXXH364Partial, Value: "other", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)
		histFallback := makeTestAssetForPlanner("a-hist-only", "hist_only_old.cbz", t0.Add(3*time.Second), false,
			domain.AssetDigest{AssetID: "a-hist-only", Kind: domain.DigestKindXXH364Partial, Value: "fallback-hash", IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: t0},
			domain.AssetDigest{AssetID: "a-hist-only", Kind: domain.DigestKindXXH364Partial, Value: "fallback-cur", IsCurrent: true, Reason: domain.DigestReasonExternalModify, RecordedAt: t0.Add(time.Minute)},
		)

		unconfirmed := []domain.MediaAsset{dupA, dupB, histOwner, curOwner, histFallback}
		existingByLoc := map[assetLocation]domain.MediaAsset{
			{rootID: testPlannerRootID, relPathBytes: "dup_a.cbz"}:            dupA,
			{rootID: testPlannerRootID, relPathBytes: "dup_b.cbz"}:            dupB,
			{rootID: testPlannerRootID, relPathBytes: "hist_old.cbz"}:         histOwner,
			{rootID: testPlannerRootID, relPathBytes: "cur_old.cbz"}:          curOwner,
			{rootID: testPlannerRootID, relPathBytes: "missing_occupied.cbz"}: missingOccupant,
			{rootID: testPlannerRootID, relPathBytes: "hist_only_old.cbz"}:    histFallback,
		}

		// Candidates sorted by relPath:
		// 1. "dup_a.cbz" (dup-hash): cannot claim dupA (same loc!), claims dupB instead, leaving dupA unclaimed at cursor 0!
		// 2. "dup_c.cbz" (dup-hash): cursor still at 0, so claims dupA!
		// 3. "missing_occupied.cbz" (fallback-hash): blocked by missingOccupant; second candidate at "open_fallback.cbz" wins.
		// 4. "open_fallback.cbz" (fallback-hash): claims histFallback after blocked pass!
		// 5. "prio_moved.cbz" (prio-hash): claims curOwner over histOwner despite histOwner having older CreatedAt.
		candidates := []candidateObservation{
			makeTestCandidateForPlanner("dup_a.cbz", "dup-hash"),
			makeTestCandidateForPlanner("dup_c.cbz", "dup-hash"),
			makeTestCandidateForPlanner("missing_occupied.cbz", "fallback-hash"),
			makeTestCandidateForPlanner("open_fallback.cbz", "fallback-hash"),
			makeTestCandidateForPlanner("prio_moved.cbz", "prio-hash"),
		}

		proposed, matchedObs := matchMovesFixedPoint(unconfirmed, candidates, existingByLoc)

		if mv, ok := proposed[dupB.ID]; !ok || mv.Inspected.RelPath.Display != "dup_a.cbz" {
			t.Fatalf("expected dupB -> dup_a.cbz, got (%+v, %v)", mv, ok)
		}
		if mv, ok := proposed[dupA.ID]; !ok || mv.Inspected.RelPath.Display != "dup_c.cbz" {
			t.Fatalf("expected dupA -> dup_c.cbz (cursor must not skip unclaimed dupA), got (%+v, %v)", mv, ok)
		}
		if mv, ok := proposed[curOwner.ID]; !ok || mv.Inspected.RelPath.Display != "prio_moved.cbz" {
			t.Fatalf("expected current match curOwner -> prio_moved.cbz, got (%+v, %v)", mv, ok)
		}
		if _, ok := proposed[histOwner.ID]; ok {
			t.Fatalf("did not expect histOwner to claim prio_moved.cbz")
		}
		if mv, ok := proposed[histFallback.ID]; !ok || mv.Inspected.RelPath.Display != "open_fallback.cbz" {
			t.Fatalf("expected histFallback -> open_fallback.cbz after missing_occupied blocked, got (%+v, %v)", mv, ok)
		}
		if matchedObs[2] {
			t.Fatalf("expected blocked candidate missing_occupied.cbz unmatched")
		}
	})
}

func BenchmarkMatchMovesFixedPoint_4000(b *testing.B) {
	const count = 4000
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	unconfirmed := make([]domain.MediaAsset, 0, count)
	candidates := make([]candidateObservation, 0, count)
	existingByLoc := make(map[assetLocation]domain.MediaAsset, count)

	for i := range count {
		id := fmt.Sprintf("asset-%05d", i)
		oldPath := fmt.Sprintf("old_dir/book_%05d.cbz", i)
		newPath := fmt.Sprintf("new_dir/book_%05d.cbz", i)
		digest := fmt.Sprintf("hash-%05d", i)
		asset := makeTestAssetForPlanner(id, oldPath, baseTime.Add(time.Duration(i)*time.Second), false,
			domain.AssetDigest{
				AssetID:    id,
				Kind:       domain.DigestKindXXH364Partial,
				Value:      digest,
				IsCurrent:  true,
				Reason:     domain.DigestReasonScan,
				RecordedAt: baseTime,
			},
		)
		unconfirmed = append(unconfirmed, asset)
		existingByLoc[assetLocation{rootID: testPlannerRootID, relPathBytes: oldPath}] = asset
		candidates = append(candidates, makeTestCandidateForPlanner(newPath, digest))
	}

	b.ResetTimer()
	for range b.N {
		proposed, _ := matchMovesFixedPoint(unconfirmed, candidates, existingByLoc)
		if len(proposed) != count {
			b.Fatalf("expected %d matches, got %d", count, len(proposed))
		}
	}
}

func TestPlanReconciliation_SamePathHistoricalPrecedence(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	makeHistoryAsset := func(id, relPath, curDigest, histDigest string, ts time.Time) domain.MediaAsset {
		return makeTestAssetForPlanner(id, relPath, ts, false,
			domain.AssetDigest{AssetID: id, Kind: domain.DigestKindXXH364Partial, Value: curDigest, IsCurrent: true, Reason: domain.DigestReasonExternalModify, RecordedAt: ts.Add(time.Minute)},
			domain.AssetDigest{AssetID: id, Kind: domain.DigestKindXXH364Partial, Value: histDigest, IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: ts},
		)
	}

	runPlan := func(assets []domain.MediaAsset, changed []ChangedFile, newFiles []observedFile) reconciliationPlan {
		obs := newLibraryWalkObservations()
		obs.newFiles = newFiles
		roots := []RootScanResult{{
			LibraryRootID: testPlannerRootID,
			Complete:      true,
			Changed:       changed,
		}}
		return planReconciliation(roots, assets, obs, t0, DefaultMissingGracePeriod)
	}

	t.Run("same-path historical overwrite plus copy yields modify at original and add for copy", func(t *testing.T) {
		t.Parallel()
		orig := makeHistoryAsset("asset-a", "a.cbz", "digest-v2", "digest-v1", t0)
		candA := makeTestCandidateForPlanner("a.cbz", "digest-v1")
		candB := makeTestCandidateForPlanner("b.cbz", "digest-v1")

		plan := runPlan(
			[]domain.MediaAsset{orig},
			[]ChangedFile{{Existing: orig, Inspected: candA.inspected}},
			[]observedFile{{rootID: testPlannerRootID, inspected: candB.inspected}},
		)
		if len(plan.MoveComponents) != 0 {
			t.Fatalf("expected 0 moves, got %+v", plan.MoveComponents)
		}
		if len(plan.Modifies) != 1 || plan.Modifies[0].Existing.ID != orig.ID || plan.Modifies[0].Inspected.RelPath.Display != "a.cbz" {
			t.Fatalf("expected 1 modify for orig at a.cbz, got %+v", plan.Modifies)
		}
		if len(plan.ToIndex) != 1 || plan.ToIndex[0].inspected.RelPath.Display != "b.cbz" {
			t.Fatalf("expected 1 new index at b.cbz, got %+v", plan.ToIndex)
		}
	})

	t.Run("current-digest move explaining departure takes precedence over same-path historical", func(t *testing.T) {
		t.Parallel()
		orig := makeHistoryAsset("asset-a", "a.cbz", "digest-v2", "digest-v1", t0)
		candA := makeTestCandidateForPlanner("a.cbz", "digest-v1")
		candB := makeTestCandidateForPlanner("b.cbz", "digest-v2")

		plan := runPlan(
			[]domain.MediaAsset{orig},
			[]ChangedFile{{Existing: orig, Inspected: candA.inspected}},
			[]observedFile{{rootID: testPlannerRootID, inspected: candB.inspected}},
		)
		if len(plan.MoveComponents) != 1 || len(plan.MoveComponents[0]) != 1 ||
			plan.MoveComponents[0][0].Asset.ID != orig.ID || plan.MoveComponents[0][0].Inspected.RelPath.Display != "b.cbz" {
			t.Fatalf("expected current move orig -> b.cbz, got %+v", plan.MoveComponents)
		}
		if len(plan.Modifies) != 0 {
			t.Fatalf("expected 0 modifies, got %+v", plan.Modifies)
		}
		if len(plan.ToIndex) != 1 || plan.ToIndex[0].inspected.RelPath.Display != "a.cbz" {
			t.Fatalf("expected vacated a.cbz indexed as new, got %+v", plan.ToIndex)
		}
	})

	t.Run("exact-current exchange is preserved even with cross historical digests", func(t *testing.T) {
		t.Parallel()
		assetA := makeHistoryAsset("asset-a", "a.cbz", "digest-v2", "digest-v1", t0)
		assetB := makeHistoryAsset("asset-b", "b.cbz", "digest-v1", "digest-v2", t0.Add(time.Second))
		candA := makeTestCandidateForPlanner("a.cbz", "digest-v1")
		candB := makeTestCandidateForPlanner("b.cbz", "digest-v2")

		plan := runPlan(
			[]domain.MediaAsset{assetA, assetB},
			[]ChangedFile{
				{Existing: assetA, Inspected: candA.inspected},
				{Existing: assetB, Inspected: candB.inspected},
			},
			nil,
		)
		if len(plan.MoveComponents) != 1 || len(plan.MoveComponents[0]) != 2 {
			t.Fatalf("expected 1 exchange component of 2 moves, got %+v", plan.MoveComponents)
		}
		if len(plan.Modifies) != 0 || len(plan.ToIndex) != 0 {
			t.Fatalf("expected 0 modifies and 0 indexes, got modifies=%+v toIndex=%+v", plan.Modifies, plan.ToIndex)
		}
	})

	t.Run("historical move where source is gone is preserved", func(t *testing.T) {
		t.Parallel()
		orig := makeHistoryAsset("asset-a", "a.cbz", "digest-v2", "digest-v1", t0)
		candB := makeTestCandidateForPlanner("b.cbz", "digest-v1")

		plan := runPlan(
			[]domain.MediaAsset{orig},
			nil,
			[]observedFile{{rootID: testPlannerRootID, inspected: candB.inspected}},
		)
		if len(plan.MoveComponents) != 1 || len(plan.MoveComponents[0]) != 1 ||
			plan.MoveComponents[0][0].Asset.ID != orig.ID || plan.MoveComponents[0][0].Inspected.RelPath.Display != "b.cbz" {
			t.Fatalf("expected historical move orig -> b.cbz, got %+v", plan.MoveComponents)
		}
		if len(plan.Modifies) != 0 || len(plan.ToIndex) != 0 {
			t.Fatalf("expected 0 modifies and 0 indexes, got modifies=%+v toIndex=%+v", plan.Modifies, plan.ToIndex)
		}
	})
}

func TestPlanReconciliation_MissingRetirementAndRevivalPrecedence(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)

	runPlanAt := func(now time.Time, grace time.Duration, assets []domain.MediaAsset, changed []ChangedFile, newFiles []observedFile) reconciliationPlan {
		obs := newLibraryWalkObservations()
		obs.newFiles = newFiles
		roots := []RootScanResult{{
			LibraryRootID: testPlannerRootID,
			Complete:      true,
			Changed:       changed,
		}}
		return planReconciliation(roots, assets, obs, now, grace)
	}

	t.Run("unseen active marks missing, within grace does not retire, at grace retires", func(t *testing.T) {
		t.Parallel()
		active := makeTestAssetForPlanner("a-active", "a.cbz", t0, false,
			domain.AssetDigest{AssetID: "a-active", Kind: domain.DigestKindXXH364Partial, Value: "d-active", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)
		plan1 := runPlanAt(t0.Add(time.Hour), DefaultMissingGracePeriod, []domain.MediaAsset{active}, nil, nil)
		if len(plan1.MarkMissing) != 1 || plan1.MarkMissing[0].Existing.ID != active.ID || len(plan1.RetireMissing) != 0 {
			t.Fatalf("expected 1 MarkMissing and 0 RetireMissing, got %+v", plan1)
		}

		missingAt := t0.Add(time.Hour)
		withinGrace := active
		withinGrace.MissingSince = &missingAt
		plan2 := runPlanAt(missingAt.Add(DefaultMissingGracePeriod-time.Second), DefaultMissingGracePeriod, []domain.MediaAsset{withinGrace}, nil, nil)
		if len(plan2.MarkMissing) != 0 || len(plan2.RetireMissing) != 0 {
			t.Fatalf("expected 0 MarkMissing and 0 RetireMissing before grace, got %+v", plan2)
		}

		plan3 := runPlanAt(missingAt.Add(DefaultMissingGracePeriod), DefaultMissingGracePeriod, []domain.MediaAsset{withinGrace}, nil, nil)
		if len(plan3.RetireMissing) != 1 || plan3.RetireMissing[0].Existing.ID != withinGrace.ID {
			t.Fatalf("expected 1 RetireMissing at grace boundary, got %+v", plan3)
		}

		retiredAt := missingAt.Add(DefaultMissingGracePeriod)
		alreadyRetired := withinGrace
		alreadyRetired.RetiredAt = &retiredAt
		plan4 := runPlanAt(retiredAt.Add(24*time.Hour), DefaultMissingGracePeriod, []domain.MediaAsset{alreadyRetired}, nil, nil)
		if plan4.hasWrites() {
			t.Fatalf("expected no writes for already-retired unseen asset, got %+v", plan4)
		}
	})

	t.Run("active asset move takes priority over missing asset with same current digest", func(t *testing.T) {
		t.Parallel()
		missingAt := t0.Add(time.Minute)
		missingAsset := makeTestAssetForPlanner("a-miss", "miss.cbz", t0, true,
			domain.AssetDigest{AssetID: "a-miss", Kind: domain.DigestKindXXH364Partial, Value: "shared-d", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)
		missingAsset.MissingSince = &missingAt
		activeAsset := makeTestAssetForPlanner("a-act", "act.cbz", t0.Add(time.Second), false,
			domain.AssetDigest{AssetID: "a-act", Kind: domain.DigestKindXXH364Partial, Value: "shared-d", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)

		candMoved := makeTestCandidateForPlanner("moved.cbz", "shared-d")
		plan := runPlanAt(t0.Add(time.Hour), DefaultMissingGracePeriod,
			[]domain.MediaAsset{missingAsset, activeAsset},
			nil,
			[]observedFile{{rootID: testPlannerRootID, inspected: candMoved.inspected}},
		)
		if len(plan.MoveComponents) != 1 || len(plan.MoveComponents[0]) != 1 || plan.MoveComponents[0][0].Asset.ID != activeAsset.ID {
			t.Fatalf("expected active asset to claim moved.cbz over missing asset, got %+v", plan.MoveComponents)
		}
	})

	t.Run("missing asset same-path historical restore beats copy and different file yields modify", func(t *testing.T) {
		t.Parallel()
		missingAsset := makeTestAssetForPlanner("a-hist-miss", "m.cbz", t0, true,
			domain.AssetDigest{AssetID: "a-hist-miss", Kind: domain.DigestKindXXH364Partial, Value: "v2", IsCurrent: true, Reason: domain.DigestReasonExternalModify, RecordedAt: t0.Add(time.Minute)},
			domain.AssetDigest{AssetID: "a-hist-miss", Kind: domain.DigestKindXXH364Partial, Value: "v1", IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)
		candM := makeTestCandidateForPlanner("m.cbz", "v1")
		candCopy := makeTestCandidateForPlanner("copy.cbz", "v1")
		planHist := runPlanAt(t0.Add(time.Hour), DefaultMissingGracePeriod,
			[]domain.MediaAsset{missingAsset},
			[]ChangedFile{{Existing: missingAsset, Inspected: candM.inspected}},
			[]observedFile{{rootID: testPlannerRootID, inspected: candCopy.inspected}},
		)
		if len(planHist.MoveComponents) != 0 || len(planHist.Modifies) != 0 ||
			len(planHist.Restores) != 1 || planHist.Restores[0].Existing.ID != missingAsset.ID ||
			len(planHist.ToIndex) != 1 || planHist.ToIndex[0].inspected.RelPath.Display != "copy.cbz" {
			t.Fatalf("unexpected same-path historical restore plan: %+v", planHist)
		}

		candDiff := makeTestCandidateForPlanner("m.cbz", "v3")
		planDiff := runPlanAt(t0.Add(time.Hour), DefaultMissingGracePeriod,
			[]domain.MediaAsset{missingAsset},
			[]ChangedFile{{Existing: missingAsset, Inspected: candDiff.inspected}},
			nil,
		)
		if len(planDiff.Restores) != 0 || len(planDiff.Modifies) != 1 || planDiff.Modifies[0].Existing.ID != missingAsset.ID {
			t.Fatalf("expected different file at missing path to plan modify, got %+v", planDiff)
		}
	})

	t.Run("skipped missing original path stays excluded from revival move matching", func(t *testing.T) {
		t.Parallel()
		missingAsset := makeTestAssetForPlanner("a-skip-miss", "a.cbz", t0, true,
			domain.AssetDigest{AssetID: "a-skip-miss", Kind: domain.DigestKindXXH364Partial, Value: "d-skip", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
		)
		obs := newLibraryWalkObservations()
		obs.seenSkipped[assetLocation{rootID: testPlannerRootID, relPathBytes: "a.cbz"}] = struct{}{}
		candCopy := makeTestCandidateForPlanner("copy.cbz", "d-skip")
		obs.newFiles = []observedFile{{rootID: testPlannerRootID, inspected: candCopy.inspected}}
		roots := []RootScanResult{{
			LibraryRootID: testPlannerRootID,
			Complete:      true,
		}}

		plan := planReconciliation(roots, []domain.MediaAsset{missingAsset}, obs, t0.Add(8*24*time.Hour), DefaultMissingGracePeriod)
		if len(plan.MoveComponents) != 0 || len(plan.Restores) != 0 || len(plan.RetireMissing) != 0 ||
			len(plan.ToIndex) != 1 || plan.ToIndex[0].inspected.RelPath.Display != "copy.cbz" {
			t.Fatalf("expected skipped missing asset excluded from move/retire and copy.cbz indexed as new, got %+v", plan)
		}
	})
}

func TestPlanReconciliation_DocumentTimeoutProtectsLibraryWideAndDefersHistoryMatches(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	missingOld := t0.Add(-10 * 24 * time.Hour)

	movedCur := makeTestAssetForPlanner("a-moved-cur", "moved.pdf", t0, false,
		domain.AssetDigest{AssetID: "a-moved-cur", Kind: domain.DigestKindXXH364Partial, Value: "d-cur", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
	)
	movedCur.LibraryRootID = "root-b"

	movedHist := makeTestAssetForPlanner("a-moved-hist", "old.cbz", t0, false,
		domain.AssetDigest{AssetID: "a-moved-hist", Kind: domain.DigestKindXXH364Partial, Value: "d-latest", IsCurrent: true, Reason: domain.DigestReasonExternalModify, RecordedAt: t0.Add(time.Minute)},
		domain.AssetDigest{AssetID: "a-moved-hist", Kind: domain.DigestKindXXH364Partial, Value: "d-hist", IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: t0},
	)
	movedHist.LibraryRootID = "root-b"

	retireCand := makeTestAssetForPlanner("a-retire", "gone.cbz", missingOld, true,
		domain.AssetDigest{AssetID: "a-retire", Kind: domain.DigestKindXXH364Partial, Value: "d-gone", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: missingOld},
	)
	retireCand.MissingSince = &missingOld
	retireCand.LibraryRootID = "root-b"

	inPlaceMod := makeTestAssetForPlanner("a-inplace", "inplace.cbz", t0, false,
		domain.AssetDigest{AssetID: "a-inplace", Kind: domain.DigestKindXXH364Partial, Value: "d-inplace-old", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: t0},
	)
	inPlaceMod.LibraryRootID = "root-b"

	samePathRestore := makeTestAssetForPlanner("a-restore", "restore.cbz", missingOld, true,
		domain.AssetDigest{AssetID: "a-restore", Kind: domain.DigestKindXXH364Partial, Value: "d-restore", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: missingOld},
	)
	samePathRestore.MissingSince = &missingOld
	samePathRestore.LibraryRootID = "root-b"

	slowID, err := domain.NewRelativePathIdentity([]byte("slow.pdf"))
	if err != nil {
		t.Fatal(err)
	}
	roots := []RootScanResult{
		{
			LibraryRootID: "root-a",
			Complete:      false,
			IncompletePrefixes: []IncompletePrefix{{
				RelPath: slowID,
				Reason:  SkipReasonDocumentTimeout,
			}},
		},
		{
			LibraryRootID: "root-b",
			Complete:      true,
			Changed: []ChangedFile{
				{Existing: inPlaceMod, Inspected: makeTestCandidateForPlanner("inplace.cbz", "d-inplace-new").inspected},
				{Existing: samePathRestore, Inspected: makeTestCandidateForPlanner("restore.cbz", "d-restore").inspected},
			},
		},
	}

	obs := newLibraryWalkObservations()
	obs.newFiles = []observedFile{
		{rootID: "root-a", inspected: makeTestCandidateForPlanner("moved-dest.pdf", "d-cur").inspected},
		{rootID: "root-a", inspected: makeTestCandidateForPlanner("hist-copy.cbz", "d-hist").inspected},
		{rootID: "root-b", inspected: makeTestCandidateForPlanner("brand-new.cbz", "d-brand-new").inspected},
	}

	plan := planReconciliation(roots, []domain.MediaAsset{movedCur, movedHist, retireCand, inPlaceMod, samePathRestore}, obs, t0.Add(time.Hour), DefaultMissingGracePeriod)
	if len(plan.MarkMissing) != 0 || len(plan.RetireMissing) != 0 || len(plan.MoveComponents) != 0 {
		t.Fatalf("document timeout must withhold library-wide missing/retire/moves: %+v", plan)
	}
	if len(plan.UnconfirmedRootsWithRemovals) != 0 {
		t.Fatalf("document timeout must not trigger zero-confirmed root guard: %+v", plan.UnconfirmedRootsWithRemovals)
	}
	if len(plan.ToIndex) != 1 || plan.ToIndex[0].inspected.RelPath.Display != "brand-new.cbz" {
		t.Fatalf("ToIndex = %+v, want only brand-new.cbz (history/current unconfirmed matches deferred)", plan.ToIndex)
	}
	if len(plan.Modifies) != 1 || plan.Modifies[0].Existing.ID != inPlaceMod.ID {
		t.Fatalf("Modifies = %+v, want safe in-place modify of %s", plan.Modifies, inPlaceMod.ID)
	}
	if len(plan.Restores) != 1 || plan.Restores[0].Existing.ID != samePathRestore.ID {
		t.Fatalf("Restores = %+v, want safe same-path restore of %s", plan.Restores, samePathRestore.ID)
	}
}

func TestPlanReconciliation_DocumentTimeoutDefersProtectedAndOccupiedAmbiguity(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)

	t.Run("skipped timed-out identity current and history deferred", func(t *testing.T) {
		t.Parallel()
		slow := makeTestAssetForPlanner("slow", "slow.pdf", now, false,
			domain.AssetDigest{AssetID: "slow", Kind: domain.DigestKindXXH364Partial, Value: "slow-current", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
			domain.AssetDigest{AssetID: "slow", Kind: domain.DigestKindXXH364Partial, Value: "slow-history", IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: now.Add(-time.Hour)},
		)
		slow.LibraryRootID = "root-a"
		slow.Format = domain.MediaFormatPDF
		locked := makeTestAssetForPlanner("locked", "locked_dir/book.cbz", now, false,
			domain.AssetDigest{AssetID: "locked", Kind: domain.DigestKindXXH364Partial, Value: "locked-current", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		locked.LibraryRootID = "root-b"
		anchor := makeTestAssetForPlanner("anchor", "anchor.cbz", now, false,
			domain.AssetDigest{AssetID: "anchor", Kind: domain.DigestKindXXH364Partial, Value: "anchor-current", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		anchor.LibraryRootID = "root-b"

		slowPath, err := domain.NewRelativePathIdentity([]byte("slow.pdf"))
		if err != nil {
			t.Fatal(err)
		}
		lockedPrefix, err := domain.NewRelativePathIdentity([]byte("locked_dir"))
		if err != nil {
			t.Fatal(err)
		}
		roots := []RootScanResult{
			{LibraryRootID: "root-a", Complete: false, IncompletePrefixes: []IncompletePrefix{{RelPath: slowPath, Reason: SkipReasonDocumentTimeout}}},
			{LibraryRootID: "root-b", Complete: false, IncompletePrefixes: []IncompletePrefix{{RelPath: lockedPrefix, Reason: SkipReasonUnreadable}}},
		}
		obs := newLibraryWalkObservations()
		obs.seenSkipped[assetLocation{rootID: "root-a", relPathBytes: "slow.pdf"}] = struct{}{}
		obs.seenUnchanged[assetLocation{rootID: "root-b", relPathBytes: "anchor.cbz"}] = struct{}{}
		for _, c := range []struct{ path, digest string }{
			{"current-dest.pdf", "slow-current"},
			{"history-dest.pdf", "slow-history"},
			{"locked-dest.cbz", "locked-current"},
			{"safe-new.cbz", "independent"},
		} {
			cand := makeTestCandidateForPlanner(c.path, c.digest).inspected
			obs.newFiles = append(obs.newFiles, observedFile{rootID: "root-b", inspected: cand})
		}
		plan := planReconciliation(roots, []domain.MediaAsset{slow, locked, anchor}, obs, now, DefaultMissingGracePeriod)
		var names []string
		for _, file := range plan.ToIndex {
			names = append(names, file.inspected.RelPath.Display)
		}
		if len(names) != 1 || names[0] != "safe-new.cbz" {
			t.Fatalf("protected/incomplete identity was excluded from deferral: toIndex=%v", names)
		}
	})

	t.Run("ambiguous occupied destination deferred while unambiguous same-path restore succeeds", func(t *testing.T) {
		t.Parallel()
		source := makeTestAssetForPlanner("source", "source.cbz", now, false,
			domain.AssetDigest{AssetID: "source", Kind: domain.DigestKindXXH364Partial, Value: "source-digest", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		source.LibraryRootID = "root-a"
		occupant := makeTestAssetForPlanner("occupant", "target.cbz", now, false,
			domain.AssetDigest{AssetID: "occupant", Kind: domain.DigestKindXXH364Partial, Value: "target-old", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		occupant.LibraryRootID = "root-b"
		restored := makeTestAssetForPlanner("restored", "revive.cbz", now.Add(-48*time.Hour), true,
			domain.AssetDigest{AssetID: "restored", Kind: domain.DigestKindXXH364Partial, Value: "revive-v2", IsCurrent: true, Reason: domain.DigestReasonExternalModify, RecordedAt: now.Add(-24 * time.Hour)},
			domain.AssetDigest{AssetID: "restored", Kind: domain.DigestKindXXH364Partial, Value: "revive-v1", IsCurrent: false, Reason: domain.DigestReasonScan, RecordedAt: now.Add(-48 * time.Hour)},
		)
		restored.LibraryRootID = "root-b"
		missingAt := now.Add(-24 * time.Hour)
		restored.MissingSince = &missingAt

		slowID, err := domain.NewRelativePathIdentity([]byte("slow.pdf"))
		if err != nil {
			t.Fatal(err)
		}
		roots := []RootScanResult{
			{LibraryRootID: "root-a", Complete: false, IncompletePrefixes: []IncompletePrefix{{RelPath: slowID, Reason: SkipReasonDocumentTimeout}}},
			{LibraryRootID: "root-b", Complete: true, Changed: []ChangedFile{
				{Existing: occupant, Inspected: makeTestCandidateForPlanner("target.cbz", "source-digest").inspected},
				{Existing: restored, Inspected: makeTestCandidateForPlanner("revive.cbz", "revive-v1").inspected},
			}},
		}
		plan := planReconciliation(roots, []domain.MediaAsset{source, occupant, restored}, newLibraryWalkObservations(), now, DefaultMissingGracePeriod)
		if len(plan.Modifies) != 0 || len(plan.MoveComponents) != 0 || len(plan.ToIndex) != 0 {
			t.Fatalf("ambiguous occupied destination was reclassified: modifies=%d moves=%d new=%d", len(plan.Modifies), len(plan.MoveComponents), len(plan.ToIndex))
		}
		if len(plan.Restores) != 1 || plan.Restores[0].Existing.ID != restored.ID {
			t.Fatalf("unambiguous same-path historical restore was wrongly deferred: restores=%+v", plan.Restores)
		}
	})
}

func TestPlanReconciliation_GuardedRootBlocksDestinationMovesAndNewCandidates(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	t.Run("move from healthy root into guarded root is withheld atomically", func(t *testing.T) {
		t.Parallel()
		guardedOld := makeTestAssetForPlanner("g-old", "gone.cbz", now, false,
			domain.AssetDigest{AssetID: "g-old", Kind: domain.DigestKindXXH364Partial, Value: "d-guarded-old", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		guardedOld.LibraryRootID = "root-guarded"

		healthyKeep := makeTestAssetForPlanner("h-keep", "keep.cbz", now, false,
			domain.AssetDigest{AssetID: "h-keep", Kind: domain.DigestKindXXH364Partial, Value: "d-keep", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyKeep.LibraryRootID = "root-healthy"

		healthyMoveToGuarded := makeTestAssetForPlanner("h-move", "to-guarded.cbz", now, false,
			domain.AssetDigest{AssetID: "h-move", Kind: domain.DigestKindXXH364Partial, Value: "d-move-to-guarded", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyMoveToGuarded.LibraryRootID = "root-healthy"

		healthyChainStart := makeTestAssetForPlanner("h-c1", "c1.cbz", now, false,
			domain.AssetDigest{AssetID: "h-c1", Kind: domain.DigestKindXXH364Partial, Value: "d-c1", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyChainStart.LibraryRootID = "root-healthy"

		healthyChainMid := makeTestAssetForPlanner("h-c2", "c2.cbz", now, false,
			domain.AssetDigest{AssetID: "h-c2", Kind: domain.DigestKindXXH364Partial, Value: "d-c2", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyChainMid.LibraryRootID = "root-healthy"

		healthyMoveInternal := makeTestAssetForPlanner("h-self", "self.cbz", now, false,
			domain.AssetDigest{AssetID: "h-self", Kind: domain.DigestKindXXH364Partial, Value: "d-self", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyMoveInternal.LibraryRootID = "root-healthy"

		healthyDel := makeTestAssetForPlanner("h-del", "del.cbz", now, false,
			domain.AssetDigest{AssetID: "h-del", Kind: domain.DigestKindXXH364Partial, Value: "d-del", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyDel.LibraryRootID = "root-healthy"

		roots := []RootScanResult{
			{LibraryRootID: "root-guarded", Complete: true},
			{LibraryRootID: "root-healthy", Complete: true},
		}
		obs := newLibraryWalkObservations()
		obs.seenUnchanged[assetLocation{rootID: "root-healthy", relPathBytes: "keep.cbz"}] = struct{}{}
		makeCand := func(rootID, rel, digest string) observedFile {
			c := makeTestCandidateForPlanner(rel, digest)
			c.rootID = rootID
			return observedFile{rootID: rootID, inspected: c.inspected}
		}
		obs.newFiles = []observedFile{
			makeCand("root-guarded", "arrived-from-healthy.cbz", "d-move-to-guarded"),
			makeCand("root-guarded", "c2-into-guarded.cbz", "d-c2"),
			makeCand("root-guarded", "ambiguous-new.cbz", "d-brand-new-guarded"),
			makeCand("root-healthy", "c2.cbz", "d-c1"),
			makeCand("root-healthy", "self-renamed.cbz", "d-self"),
			makeCand("root-healthy", "healthy-new.cbz", "d-brand-new-healthy"),
		}

		preWalk := []domain.MediaAsset{guardedOld, healthyKeep, healthyMoveToGuarded, healthyChainStart, healthyChainMid, healthyMoveInternal, healthyDel}
		plan := planReconciliation(roots, preWalk, obs, now.Add(time.Hour), DefaultMissingGracePeriod)

		if _, guarded := plan.UnconfirmedRootsWithRemovals["root-guarded"]; !guarded || len(plan.UnconfirmedRootsWithRemovals) != 1 {
			t.Fatalf("UnconfirmedRootsWithRemovals = %+v, want {root-guarded}", plan.UnconfirmedRootsWithRemovals)
		}
		if len(plan.MoveComponents) != 1 || len(plan.MoveComponents[0]) != 1 || plan.MoveComponents[0][0].Asset.ID != healthyMoveInternal.ID {
			t.Fatalf("expected only healthy internal move h-self, got %+v", plan.MoveComponents)
		}
		if len(plan.ToIndex) != 1 || plan.ToIndex[0].rootID != "root-healthy" || plan.ToIndex[0].inspected.RelPath.Display != "healthy-new.cbz" {
			t.Fatalf("expected only healthy-new.cbz indexed (guarded new & move candidates withheld), got %+v", plan.ToIndex)
		}
		var missingIDs []string
		for _, m := range plan.MarkMissing {
			missingIDs = append(missingIDs, m.Existing.ID)
		}
		if len(missingIDs) != 2 {
			t.Fatalf("MarkMissing = %v, want [g-old, h-del] (h-move/h-c1/h-c2 protected)", missingIDs)
		}
	})

	t.Run("document timeout with zero-confirmed root withholds ambiguous new candidates without triggering guard", func(t *testing.T) {
		t.Parallel()
		guardedOld := makeTestAssetForPlanner("g-old", "gone.cbz", now, false,
			domain.AssetDigest{AssetID: "g-old", Kind: domain.DigestKindXXH364Partial, Value: "d-guarded-old", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		guardedOld.LibraryRootID = "root-guarded"

		healthyKeep := makeTestAssetForPlanner("h-keep", "keep.cbz", now, false,
			domain.AssetDigest{AssetID: "h-keep", Kind: domain.DigestKindXXH364Partial, Value: "d-keep", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		healthyKeep.LibraryRootID = "root-healthy"

		slowID, err := domain.NewRelativePathIdentity([]byte("slow.pdf"))
		if err != nil {
			t.Fatal(err)
		}
		roots := []RootScanResult{
			{LibraryRootID: "root-guarded", Complete: true},
			{LibraryRootID: "root-healthy", Complete: false, IncompletePrefixes: []IncompletePrefix{{RelPath: slowID, Reason: SkipReasonDocumentTimeout}}},
		}
		obs := newLibraryWalkObservations()
		obs.seenUnchanged[assetLocation{rootID: "root-healthy", relPathBytes: "keep.cbz"}] = struct{}{}
		makeCand := func(rootID, rel, digest string) observedFile {
			c := makeTestCandidateForPlanner(rel, digest)
			c.rootID = rootID
			return observedFile{rootID: rootID, inspected: c.inspected}
		}
		obs.newFiles = []observedFile{
			makeCand("root-guarded", "wrong-mount-new.cbz", "d-wrong-mount-brand-new"),
			makeCand("root-healthy", "healthy-new.cbz", "d-healthy-brand-new"),
		}

		plan := planReconciliation(roots, []domain.MediaAsset{guardedOld, healthyKeep}, obs, now.Add(time.Hour), DefaultMissingGracePeriod)
		if len(plan.UnconfirmedRootsWithRemovals) != 0 {
			t.Fatalf("document timeout must not emit zero-confirmed guard: %+v", plan.UnconfirmedRootsWithRemovals)
		}
		if len(plan.MarkMissing) != 0 || len(plan.RetireMissing) != 0 || len(plan.MoveComponents) != 0 {
			t.Fatalf("document timeout must withhold missing/retire/moves: %+v", plan)
		}
		if len(plan.ToIndex) != 1 || plan.ToIndex[0].rootID != "root-healthy" || plan.ToIndex[0].inspected.RelPath.Display != "healthy-new.cbz" {
			t.Fatalf("ToIndex = %+v, want only healthy-new.cbz (wrong-mount-new.cbz withheld)", plan.ToIndex)
		}
	})

	t.Run("unconfirmed and tentative guarded destination defers healthy source replacement", func(t *testing.T) {
		t.Parallel()
		gone := makeTestAssetForPlanner("gone", "gone.cbz", now, false,
			domain.AssetDigest{AssetID: "gone", Kind: domain.DigestKindXXH364Partial, Value: "gone-digest", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		gone.LibraryRootID = "guarded"
		keep := makeTestAssetForPlanner("keep", "keep.cbz", now, false,
			domain.AssetDigest{AssetID: "keep", Kind: domain.DigestKindXXH364Partial, Value: "keep-digest", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		keep.LibraryRootID = "healthy"
		move := makeTestAssetForPlanner("move", "move.cbz", now, false,
			domain.AssetDigest{AssetID: "move", Kind: domain.DigestKindXXH364Partial, Value: "move-digest", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		move.LibraryRootID = "healthy"

		roots := []RootScanResult{
			{LibraryRootID: "guarded", Complete: true},
			{LibraryRootID: "healthy", Complete: true, Changed: []ChangedFile{
				{Existing: move, Inspected: makeTestCandidateForPlanner("move.cbz", "replacement-digest").inspected},
			}},
		}
		obs := newLibraryWalkObservations()
		obs.seenUnchanged[assetLocation{rootID: "healthy", relPathBytes: "keep.cbz"}] = struct{}{}
		makeCand := func(rootID, rel, digest string) observedFile {
			c := makeTestCandidateForPlanner(rel, digest)
			c.rootID = rootID
			return observedFile{rootID: rootID, inspected: c.inspected}
		}
		obs.newFiles = []observedFile{
			makeCand("guarded", "arrived.cbz", "move-digest"),
			makeCand("healthy", "safe.cbz", "safe-digest"),
		}

		plan := planReconciliation(roots, []domain.MediaAsset{gone, keep, move}, obs, now.Add(time.Hour), DefaultMissingGracePeriod)
		unconfirmedPasses := buildReconcilePassPlans(plan, plan.UnconfirmedRootsWithRemovals, nil)
		if len(unconfirmedPasses.healthyPreRemoval.Modifies) != 0 {
			t.Fatalf("unconfirmed guard overwrote deferred move source: %+v", unconfirmedPasses.healthyPreRemoval.Modifies)
		}
		if len(unconfirmedPasses.healthyPreRemoval.ToIndex) != 1 || unconfirmedPasses.healthyPreRemoval.ToIndex[0].inspected.RelPath.Display != "safe.cbz" {
			t.Fatalf("expected only safe.cbz in unconfirmed healthyPreRemoval.ToIndex, got %+v", unconfirmedPasses.healthyPreRemoval.ToIndex)
		}

		conf := buildRootRemovalConfirmation(RootCheckResult{LibraryRootID: "guarded"}, plan.MarkMissing, plan.RetireMissing)
		tentativePasses := buildReconcilePassPlans(plan, nil, map[string]RootRemovalConfirmation{"guarded": conf})
		if len(tentativePasses.deferredMoveComps) != 1 {
			t.Fatalf("expected 1 deferred move component, got %+v", tentativePasses.deferredMoveComps)
		}
		if len(tentativePasses.healthyPreRemoval.ToIndex) != 1 || tentativePasses.healthyPreRemoval.ToIndex[0].inspected.RelPath.Display != "safe.cbz" {
			t.Fatalf("tentative guard indexed occupied healthy source before deferred move: %+v", tentativePasses.healthyPreRemoval.ToIndex)
		}
	})

	t.Run("document timeout guard includes skipped-only known identity", func(t *testing.T) {
		t.Parallel()
		slow := makeTestAssetForPlanner("slow", "slow.pdf", now, false,
			domain.AssetDigest{AssetID: "slow", Kind: domain.DigestKindXXH364Partial, Value: "slow-digest", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		slow.LibraryRootID = "guarded"
		slow.Format = domain.MediaFormatPDF
		keep := makeTestAssetForPlanner("keep", "keep.cbz", now, false,
			domain.AssetDigest{AssetID: "keep", Kind: domain.DigestKindXXH364Partial, Value: "keep-digest", IsCurrent: true, Reason: domain.DigestReasonScan, RecordedAt: now},
		)
		keep.LibraryRootID = "healthy"
		slowID, err := domain.NewRelativePathIdentity([]byte("slow.pdf"))
		if err != nil {
			t.Fatal(err)
		}
		roots := []RootScanResult{
			{LibraryRootID: "guarded", Complete: false, IncompletePrefixes: []IncompletePrefix{{RelPath: slowID, Reason: SkipReasonDocumentTimeout}}},
			{LibraryRootID: "healthy", Complete: true},
		}
		obs := newLibraryWalkObservations()
		obs.seenSkipped[assetLocation{rootID: "guarded", relPathBytes: "slow.pdf"}] = struct{}{}
		obs.seenUnchanged[assetLocation{rootID: "healthy", relPathBytes: "keep.cbz"}] = struct{}{}
		makeCand := func(rootID, rel, digest string) observedFile {
			c := makeTestCandidateForPlanner(rel, digest)
			c.rootID = rootID
			return observedFile{rootID: rootID, inspected: c.inspected}
		}
		obs.newFiles = []observedFile{
			makeCand("guarded", "ambiguous.cbz", "ambiguous-digest"),
			makeCand("healthy", "safe.cbz", "safe-digest"),
		}

		plan := planReconciliation(roots, []domain.MediaAsset{slow, keep}, obs, now.Add(time.Hour), DefaultMissingGracePeriod)
		if len(plan.ToIndex) != 1 || plan.ToIndex[0].rootID != "healthy" || plan.ToIndex[0].inspected.RelPath.Display != "safe.cbz" {
			t.Fatalf("skipped-only known identity must guard root against ambiguous indexing, got %+v", plan.ToIndex)
		}
	})
}
