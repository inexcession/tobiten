package scanner

import (
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
)

func strPtrTest(s string) *string { return &s }

func TestSidecarState_PrecedenceAndDeterministicTieBreak(t *testing.T) {
	embTitle := "Embedded Title"
	baseCITitle := "Base CI Title"
	baseOPFTitle := "Base OPF Title"

	a1 := domain.MediaAsset{ID: "a1", LibraryRootID: "r1", RelPathBytes: []byte("01.cbz"), Format: domain.MediaFormatCBZ}
	st1 := newAssetSidecarState()
	st1.Embedded = &SidecarSnapshot{Source: sidecar.SourceComicInfo, Volume: sidecar.VolumeMetadata{Title: embTitle, Summary: ""}}
	st1.Sources[string(SidecarKindComicInfoBase)] = PersistedSidecarSource{
		Slot: string(SidecarKindComicInfoBase), Kind: SidecarKindComicInfoBase,
		RelPathHex: hex.EncodeToString([]byte("01.ComicInfo.xml")), Status: SidecarStatusPresent,
		LastGood: &SidecarSnapshot{Source: sidecar.SourceComicInfo, Volume: sidecar.VolumeMetadata{Title: baseCITitle, Summary: "CI Summary"}},
	}
	st1.Sources[string(SidecarKindOPFBase)] = PersistedSidecarSource{
		Slot: string(SidecarKindOPFBase), Kind: SidecarKindOPFBase,
		RelPathHex: hex.EncodeToString([]byte("01.opf")), Status: SidecarStatusPresent,
		LastGood: &SidecarSnapshot{Source: sidecar.SourceOPF, Volume: sidecar.VolumeMetadata{Title: baseOPFTitle, Summary: "OPF Summary"}},
	}

	fields, _, _, _, _, _ := collectVolumeFieldCandidates([]assetContributor{{asset: a1, state: st1}})
	var gotTitle, gotSummary string
	_ = json.Unmarshal(fields["title"].valueJSON, &gotTitle)
	_ = json.Unmarshal(fields["summary"].valueJSON, &gotSummary)
	if gotTitle != embTitle {
		t.Fatalf("embedded must beat sidecar: got title=%q want %q", gotTitle, embTitle)
	}
	if gotSummary != "CI Summary" {
		t.Fatalf("native ComicInfo sidecar must beat OPF on CBZ: got summary=%q want %q", gotSummary, "CI Summary")
	}

	// Tie-break across two equal-rank assets must be identical in both orders.
	assetA := domain.MediaAsset{ID: "a", LibraryRootID: "r1", RelPathBytes: []byte("a.cbz"), Format: domain.MediaFormatCBZ}
	assetB := domain.MediaAsset{ID: "b", LibraryRootID: "r1", RelPathBytes: []byte("b.cbz"), Format: domain.MediaFormatCBZ}
	stA := newAssetSidecarState()
	stA.Sources[string(SidecarKindOPFBase)] = PersistedSidecarSource{
		Slot: string(SidecarKindOPFBase), Kind: SidecarKindOPFBase,
		RelPathHex: hex.EncodeToString([]byte("a.opf")), Status: SidecarStatusPresent,
		LastGood: &SidecarSnapshot{Source: sidecar.SourceOPF, Volume: sidecar.VolumeMetadata{Title: "FromA", TitleSort: "A, Sort"}},
	}
	stB := newAssetSidecarState()
	stB.Sources[string(SidecarKindOPFBase)] = PersistedSidecarSource{
		Slot: string(SidecarKindOPFBase), Kind: SidecarKindOPFBase,
		RelPathHex: hex.EncodeToString([]byte("b.opf")), Status: SidecarStatusPresent,
		LastGood: &SidecarSnapshot{Source: sidecar.SourceOPF, Volume: sidecar.VolumeMetadata{Title: "FromB"}},
	}

	fAB, _, _, _, _, _ := collectVolumeFieldCandidates([]assetContributor{{asset: assetA, state: stA}, {asset: assetB, state: stB}})
	fBA, _, _, _, _, _ := collectVolumeFieldCandidates([]assetContributor{{asset: assetB, state: stB}, {asset: assetA, state: stA}})
	var tAB, tBA string
	_ = json.Unmarshal(fAB["title"].valueJSON, &tAB)
	_ = json.Unmarshal(fBA["title"].valueJSON, &tBA)
	if tAB != "FromA" || tBA != "FromA" {
		t.Fatalf("tie-break must pick (r1, a.opf, a) in both orders: AB=%q BA=%q", tAB, tBA)
	}
}

func TestSidecarState_OwnershipConservativeLocksStaleAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	existing := domain.Series{
		ID:          "s1",
		LibraryID:   "l1",
		Title:       "Saga",
		Status:      domain.SeriesStatusOngoing,
		Publisher:   strPtrTest("PreExistingPub"),
		ExternalIDs: map[string]any{"anilist": "111"},
	}
	own := newTargetOwnershipState()

	// Pre-existing unowned publisher MUST NOT be overwritten by sidecar,
	// while missing summary and new external_ids key ARE populated and owned.
	cands := map[string]fieldCandidate{
		"publisher": {sourceID: "sidecar:1", sourceKind: "mylar", valueJSON: json.RawMessage(`"MylarPub"`)},
		"summary":   {sourceID: "sidecar:1", sourceKind: "mylar", valueJSON: json.RawMessage(`"MylarSum"`)},
	}
	extCands := map[string]fieldCandidate{
		"comicvine": {sourceID: "sidecar:1", sourceKind: "mylar", valueJSON: json.RawMessage(`"999"`)},
	}

	merged, changed, ownChanged := applySeriesOwnershipReconcile(existing, &own, cands, extCands, now)
	if !changed || !ownChanged {
		t.Fatalf("expected series & ownership change, got changed=%v ownChanged=%v", changed, ownChanged)
	}
	if *merged.Publisher != "PreExistingPub" {
		t.Fatalf("pre-existing unowned publisher overwritten: %q", *merged.Publisher)
	}
	if merged.Summary == nil || *merged.Summary != "MylarSum" {
		t.Fatalf("expected missing summary filled, got %v", merged.Summary)
	}
	if merged.ExternalIDs["anilist"] != "111" || merged.ExternalIDs["comicvine"] != "999" {
		t.Fatalf("unexpected external_ids: %+v", merged.ExternalIDs)
	}

	// Simulate user editing summary without locking: stale ownership must be dropped, value preserved!
	userEdited := merged
	userEdited.Summary = strPtrTest("UserEdited")
	removed, rChanged, rOwnChanged := applySeriesOwnershipReconcile(userEdited, &own, nil, nil, now.Add(time.Minute))
	if !rChanged || !rOwnChanged {
		t.Fatalf("expected comicvine removal change, got changed=%v ownChanged=%v", rChanged, rOwnChanged)
	}
	if *removed.Summary != "UserEdited" {
		t.Fatalf("stale ownership must not clear user-edited summary: got %q", *removed.Summary)
	}
	if _, hasCV := removed.ExternalIDs["comicvine"]; hasCV {
		t.Fatalf("owned comicvine key should be removed: %+v", removed.ExternalIDs)
	}
	if removed.ExternalIDs["anilist"] != "111" {
		t.Fatalf("unrelated anilist key must be preserved: %+v", removed.ExternalIDs)
	}
	if _, stillOwned := own.Fields["summary"]; stillOwned {
		t.Fatal("stale ownership record for summary must be dropped")
	}
}

func TestSidecarState_IndeterminatePreservesLastGoodAndMylarIsolation(t *testing.T) {
	st := newAssetSidecarState()
	bundle := &AssetSidecarBundle{
		DirComplete: true,
		Metadata: []SidecarObservation{{
			Slot: "mylar", Kind: SidecarKindMylar, Status: SidecarStatusPresent,
			RelPath: domain.NewPathIdentity([]byte("series.json")), ContentSHA256: "h1",
			Metadata: &sidecar.Metadata{
				Source: sidecar.SourceMylar,
				Series: sidecar.SeriesMetadata{Title: "Saga", Summary: "MylarSum"},
			},
		}},
	}
	st = applyBundleToState(st, bundle)
	// Subsequent indeterminate observation MUST keep LastGood intact.
	indet := &AssetSidecarBundle{
		DirComplete: true,
		Metadata: []SidecarObservation{{
			Slot: "mylar", Kind: SidecarKindMylar, Status: SidecarStatusIndeterminate,
			RelPath: domain.NewPathIdentity([]byte("series.json")), Reason: "parse_error",
		}},
	}
	st = applyBundleToState(st, indet)
	src := st.Sources["mylar"]
	if src.Status != SidecarStatusIndeterminate || src.LastGood == nil || src.LastGood.Series.Summary != "MylarSum" {
		t.Fatalf("indeterminate observation lost LastGood: %+v", src)
	}

	// Mixed-title folder: Mylar for "Saga" must NOT enrich unrelated "Other".
	if mylarAppliesToSeries(src.LastGood, "Other", domain.Series{Title: "Other"}, true) {
		t.Fatal("Mylar must not enrich unrelated embedded-series winner in mixed-title folder")
	}
	if !mylarAppliesToSeries(src.LastGood, "Saga", domain.Series{Title: "Saga"}, true) {
		t.Fatal("Mylar must enrich matching series title even in mixed-title folder")
	}

	// Calibre title_sort never writes to series fields.
	calAsset := domain.MediaAsset{ID: "c1", LibraryRootID: "r1", RelPathBytes: []byte("book.epub"), Format: domain.MediaFormatEPUB}
	calSt := newAssetSidecarState()
	calSt.PrimarySeriesID = "s1"
	calSt.Sources[string(SidecarKindOPFGeneric)] = PersistedSidecarSource{
		Slot: string(SidecarKindOPFGeneric), Kind: SidecarKindOPFGeneric,
		RelPathHex: hex.EncodeToString([]byte("metadata.opf")), Status: SidecarStatusPresent,
		LastGood: &SidecarSnapshot{
			Source: sidecar.SourceOPF,
			Volume: sidecar.VolumeMetadata{Title: "Book Two", TitleSort: "Two, Book"},
		},
	}
	serCands, _ := collectSeriesFieldCandidates(domain.Series{ID: "s1", Title: "Saga"}, []assetContributor{{asset: calAsset, state: calSt}}, nil)
	if _, hasSort := serCands["title_sort"]; hasSort {
		t.Fatal("Calibre title_sort must never be applied to series")
	}
	// Book-level OPF/Calibre title_sort IS collected on volumes.
	volCands, _, _, _, _, _ := collectVolumeFieldCandidates([]assetContributor{{asset: calAsset, state: calSt}})
	if _, hasVolSort := volCands["title_sort"]; !hasVolSort {
		t.Fatal("expected Calibre title_sort candidate on volume")
	}
}

func TestSidecarState_BookTitleSortRecoveryEligibility(t *testing.T) {
	v1WithOPF := AssetSidecarState{
		Version: 1,
		Sources: map[string]PersistedSidecarSource{
			string(SidecarKindOPFBase): {
				Kind: SidecarKindOPFBase,
				LastGood: &SidecarSnapshot{
					Source: sidecar.SourceOPF,
					Volume: sidecar.VolumeMetadata{TitleSort: "Recovered, The"},
				},
			},
		},
	}
	if !assetSidecarStateNeedsBookTitleSortRecovery(1, v1WithOPF) {
		t.Fatal("expected v1 OPF sidecar title_sort to trigger recovery")
	}
	if assetSidecarStateNeedsBookTitleSortRecovery(SidecarStateVersion, AssetSidecarState{Version: SidecarStateVersion, Sources: v1WithOPF.Sources}) {
		t.Fatal("v2 state must not re-trigger recovery")
	}
	v1EmbeddedOnly := AssetSidecarState{
		Version: 1,
		Embedded: &SidecarSnapshot{
			Source: sidecar.SourceOPF,
			Volume: sidecar.VolumeMetadata{TitleSort: "Embedded, The"},
		},
	}
	if !assetSidecarStateNeedsBookTitleSortRecovery(1, v1EmbeddedOnly) {
		t.Fatal("expected v1 embedded OPF title_sort to trigger recovery")
	}
	v1NoSort := AssetSidecarState{
		Version: 1,
		Sources: map[string]PersistedSidecarSource{
			string(SidecarKindMylar): {
				Kind: SidecarKindMylar,
				LastGood: &SidecarSnapshot{
					Source: sidecar.SourceMylar,
					Volume: sidecar.VolumeMetadata{TitleSort: "Ignored Mylar"},
				},
			},
		},
	}
	if assetSidecarStateNeedsBookTitleSortRecovery(1, v1NoSort) {
		t.Fatal("Mylar v1 state must never trigger book title_sort recovery")
	}
}

func TestSidecarState_ResolveMergedRunAndNumberEvidence(t *testing.T) {
	run2024 := int32(2024)
	run2020 := int32(2020)
	metaFirst := []domain.ResolverName{domain.ResolverMetadata, domain.ResolverFolder, domain.ResolverFilename}

	t.Run("partial embedded fills missing run and number from compatible basename sidecar", func(t *testing.T) {
		st := newAssetSidecarState()
		st.Embedded = &SidecarSnapshot{
			Source: sidecar.SourceComicInfo,
			Series: sidecar.SeriesMetadata{Title: "Saga"},
		}
		st.Sources[string(SidecarKindComicInfoBase)] = PersistedSidecarSource{
			Slot:       string(SidecarKindComicInfoBase),
			Kind:       SidecarKindComicInfoBase,
			RelPathHex: hex.EncodeToString([]byte("Saga/Book.ComicInfo.xml")),
			Status:     SidecarStatusPresent,
			LastGood: &SidecarSnapshot{
				Source: sidecar.SourceComicInfo,
				Series: sidecar.SeriesMetadata{Title: "Saga"},
				Volume: sidecar.VolumeMetadata{Volume: &run2024, Number: "7"},
			},
		}
		res, _, err := resolveWithMergedEvidence(domain.MediaFormatCBZ, st, domain.NewPathIdentity([]byte("Saga/Book.cbz")), metaFirst)
		if err != nil {
			t.Fatal(err)
		}
		if res.Series == nil || res.Series.Title != "Saga" || res.Series.Key != "title:run=2024:saga" {
			t.Fatalf("unexpected series: %+v", res.Series)
		}
		if res.Number == nil || *res.Number != 7 {
			t.Fatalf("expected number=7, got %v", res.Number)
		}
	})

	t.Run("embedded conflict wins over sidecar run and number", func(t *testing.T) {
		st := newAssetSidecarState()
		st.Embedded = &SidecarSnapshot{
			Source: sidecar.SourceComicInfo,
			Series: sidecar.SeriesMetadata{Title: "Saga"},
			Volume: sidecar.VolumeMetadata{Volume: &run2020, Number: "3"},
		}
		st.Sources[string(SidecarKindComicInfoBase)] = PersistedSidecarSource{
			Slot:       string(SidecarKindComicInfoBase),
			Kind:       SidecarKindComicInfoBase,
			RelPathHex: hex.EncodeToString([]byte("Saga/Book.ComicInfo.xml")),
			Status:     SidecarStatusPresent,
			LastGood: &SidecarSnapshot{
				Source: sidecar.SourceComicInfo,
				Series: sidecar.SeriesMetadata{Title: "Saga"},
				Volume: sidecar.VolumeMetadata{Volume: &run2024, Number: "7"},
			},
		}
		res, _, err := resolveWithMergedEvidence(domain.MediaFormatCBZ, st, domain.NewPathIdentity([]byte("Saga/Book.cbz")), metaFirst)
		if err != nil {
			t.Fatal(err)
		}
		if res.Series == nil || res.Series.Key != "title:run=2020:saga" {
			t.Fatalf("expected embedded run 2020 to win, got %+v", res.Series)
		}
		if res.Number == nil || *res.Number != 3 {
			t.Fatalf("expected embedded number 3 to win, got %v", res.Number)
		}
	})

	t.Run("unrelated-title sidecar never lends run or number", func(t *testing.T) {
		st := newAssetSidecarState()
		st.Embedded = &SidecarSnapshot{
			Source: sidecar.SourceComicInfo,
			Series: sidecar.SeriesMetadata{Title: "Saga"},
		}
		st.Sources[string(SidecarKindComicInfoBase)] = PersistedSidecarSource{
			Slot:       string(SidecarKindComicInfoBase),
			Kind:       SidecarKindComicInfoBase,
			RelPathHex: hex.EncodeToString([]byte("Saga/Book.ComicInfo.xml")),
			Status:     SidecarStatusPresent,
			LastGood: &SidecarSnapshot{
				Source: sidecar.SourceComicInfo,
				Series: sidecar.SeriesMetadata{Title: "Completely Other"},
				Volume: sidecar.VolumeMetadata{Volume: &run2024, Number: "7"},
			},
		}
		res, _, err := resolveWithMergedEvidence(domain.MediaFormatCBZ, st, domain.NewPathIdentity([]byte("Saga/Book.cbz")), metaFirst)
		if err != nil {
			t.Fatal(err)
		}
		if res.Series == nil || res.Series.Key != "title:run=none:saga" {
			t.Fatalf("unrelated sidecar lent run key: %+v", res.Series)
		}
		if res.Number != nil {
			t.Fatalf("unrelated sidecar lent number: %v", *res.Number)
		}
	})
}
