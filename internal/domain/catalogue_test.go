package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"
)

func strPtr(s string) *string     { return &s }
func floatPtr(f float64) *float64 { return &f }

func TestFieldLocks(t *testing.T) {
	var locks FieldLocks
	if locks.IsLocked("title") {
		t.Fatal("nil FieldLocks should not report any field locked")
	}
	if locks.HasAnyLock() {
		t.Fatal("nil FieldLocks should not report HasAnyLock")
	}
	locks = FieldLocks{"title": false}
	if locks.HasAnyLock() {
		t.Fatal("false-only FieldLocks should not report HasAnyLock")
	}
	locks = locks.Lock("title")
	if !locks.IsLocked("title") {
		t.Fatal("expected title to be locked")
	}
	if !locks.HasAnyLock() {
		t.Fatal("expected HasAnyLock to be true")
	}
	if locks.IsLocked("summary") {
		t.Fatal("expected summary to remain unlocked")
	}
	locks.Unlock("title")
	if locks.IsLocked("title") {
		t.Fatal("expected title to be unlocked after Unlock")
	}
	if locks.HasAnyLock() {
		t.Fatal("expected HasAnyLock to be false after Unlock")
	}
}

func TestSeriesValidate(t *testing.T) {
	now := time.Now().UTC()
	policyFirst := CoverPolicyFirst
	invalidPolicy := CoverPolicy("INVALID")

	tests := []struct {
		name    string
		series  Series
		wantErr error
	}{
		{
			name: "valid series with volume cover",
			series: Series{
				ID:            "ser-1",
				LibraryID:     "lib-1",
				Title:         "Dorohedoro",
				TitleSort:     "Dorohedoro",
				Status:        SeriesStatusEnded,
				CoverPolicy:   &policyFirst,
				CoverVolumeID: strPtr("vol-1"),
				CreatedAt:     now,
				UpdatedAt:     now,
			},
		},
		{
			name: "missing ID",
			series: Series{
				LibraryID: "lib-1",
				Title:     "Dorohedoro",
			},
			wantErr: ErrEmptySeriesID,
		},
		{
			name: "missing library ID",
			series: Series{
				ID:    "ser-1",
				Title: "Dorohedoro",
			},
			wantErr: ErrEmptyLibraryID,
		},
		{
			name: "missing title",
			series: Series{
				ID:        "ser-1",
				LibraryID: "lib-1",
			},
			wantErr: ErrEmptySeriesTitle,
		},
		{
			name: "invalid cover policy",
			series: Series{
				ID:          "ser-1",
				LibraryID:   "lib-1",
				Title:       "Dorohedoro",
				CoverPolicy: &invalidPolicy,
			},
			wantErr: ErrInvalidCoverPolicy,
		},
		{
			name: "conflicting manual cover volume and image digest",
			series: Series{
				ID:               "ser-1",
				LibraryID:        "lib-1",
				Title:            "Dorohedoro",
				CoverVolumeID:    strPtr("vol-1"),
				CoverImageDigest: strPtr("deadbeef"),
			},
			wantErr: ErrConflictingManualCover,
		},
		{
			name: "empty resolver key",
			series: Series{
				ID:          "ser-1",
				LibraryID:   "lib-1",
				ResolverKey: strPtr("   "),
				Title:       "Dorohedoro",
			},
			wantErr: ErrEmptyResolverKey,
		},
		{
			name: "valid series with resolver key",
			series: Series{
				ID:          "ser-1",
				LibraryID:   "lib-1",
				ResolverKey: strPtr("title:run=none:dorohedoro"),
				Title:       "Dorohedoro",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.series.Validate()
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Series.Validate() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateSeriesMemberships(t *testing.T) {
	tests := []struct {
		name        string
		volumeID    string
		memberships []SeriesMembership
		wantErr     error
	}{
		{
			name:        "standalone volume with zero memberships",
			volumeID:    "vol-1",
			memberships: nil,
			wantErr:     nil,
		},
		{
			name:     "primary and secondary memberships",
			volumeID: "vol-1",
			memberships: []SeriesMembership{
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-main",
					IsPrimary: true,
					Kind:      MembershipKindSeries,
					Position:  floatPtr(8),
					Source:    MembershipSourceResolver,
				},
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-sub",
					IsPrimary: false,
					Kind:      MembershipKindSubSeries,
					Position:  floatPtr(2),
					Source:    MembershipSourceMetadata,
				},
			},
			wantErr: nil,
		},
		{
			name:     "missing primary membership",
			volumeID: "vol-1",
			memberships: []SeriesMembership{
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-sub",
					IsPrimary: false,
					Kind:      MembershipKindSubSeries,
					Source:    MembershipSourceMetadata,
				},
			},
			wantErr: ErrMissingPrimarySeries,
		},
		{
			name:     "multiple primary memberships",
			volumeID: "vol-1",
			memberships: []SeriesMembership{
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-1",
					IsPrimary: true,
					Kind:      MembershipKindSeries,
					Source:    MembershipSourceManual,
				},
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-2",
					IsPrimary: true,
					Kind:      MembershipKindSubSeries,
					Source:    MembershipSourceManual,
				},
			},
			wantErr: ErrMultiplePrimarySeries,
		},
		{
			name:     "duplicate series membership",
			volumeID: "vol-1",
			memberships: []SeriesMembership{
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-1",
					IsPrimary: true,
					Kind:      MembershipKindSeries,
					Source:    MembershipSourceResolver,
				},
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-1",
					IsPrimary: false,
					Kind:      MembershipKindSubSeries,
					Source:    MembershipSourceMetadata,
				},
			},
			wantErr: ErrDuplicateSeriesMember,
		},
		{
			name:     "non-finite position NaN",
			volumeID: "vol-1",
			memberships: []SeriesMembership{
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-1",
					IsPrimary: true,
					Kind:      MembershipKindSeries,
					Position:  floatPtr(math.NaN()),
					Source:    MembershipSourceResolver,
				},
			},
			wantErr: ErrInvalidMembershipPosition,
		},
		{
			name:     "non-finite position Inf",
			volumeID: "vol-1",
			memberships: []SeriesMembership{
				{
					VolumeID:  "vol-1",
					SeriesID:  "ser-1",
					IsPrimary: true,
					Kind:      MembershipKindSeries,
					Position:  floatPtr(math.Inf(1)),
					Source:    MembershipSourceResolver,
				},
			},
			wantErr: ErrInvalidMembershipPosition,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateSeriesMemberships(tc.volumeID, tc.memberships)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateSeriesMemberships() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestVolumeZeroManifestationsAndDerivedHelpers(t *testing.T) {
	now := time.Now().UTC()
	missingAt := now.Add(-24 * time.Hour)
	retiredAt := now.Add(-1 * time.Hour)

	makeAsset := func(id string, missing, retired *time.Time) MediaAsset {
		return MediaAsset{
			ID:             id,
			VolumeID:       "vol-1",
			LibraryRootID:  "root-1",
			RelPathBytes:   []byte("Series/" + id + ".cbz"),
			RelPathDisplay: "Series/" + id + ".cbz",
			RelPathMatch:   "Series/" + id + ".cbz",
			FileSize:       1024,
			Format:         MediaFormatCBZ,
			PageCount:      20,
			MissingSince:   missing,
			RetiredAt:      retired,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
	}

	t.Run("zero manifestations reports missing and unreadable", func(t *testing.T) {
		v := Volume{
			ID:        "vol-1",
			LibraryID: "lib-1",
			Kind:      VolumeKindVolume,
			Title:     strPtr("Missing Vol 1"),
		}
		if err := v.Validate(); err != nil {
			t.Fatalf("Volume.Validate() unexpected error for zero manifestations: %v", err)
		}
		if v.HasManifestations() {
			t.Error("expected HasManifestations() == false")
		}
		if !v.IsMissing() {
			t.Error("expected IsMissing() == true when Volume has no assets")
		}
		if v.IsReadable() {
			t.Error("expected IsReadable() == false when Volume has no assets")
		}
		if v.IsOwned() {
			t.Error("expected IsOwned() == false when Volume has no assets")
		}
		if got := v.AvailableAssets(); len(got) != 0 {
			t.Errorf("expected 0 AvailableAssets, got %d", len(got))
		}
	})

	t.Run("only missing and retired manifestations still report missing and unreadable", func(t *testing.T) {
		v := Volume{
			ID:        "vol-1",
			LibraryID: "lib-1",
			Kind:      VolumeKindVolume,
			Assets: []MediaAsset{
				makeAsset("asset-missing", &missingAt, nil),
				makeAsset("asset-retired", &missingAt, &retiredAt),
			},
		}
		if err := v.Validate(); err != nil {
			t.Fatalf("Volume.Validate() unexpected error: %v", err)
		}
		if !v.HasManifestations() {
			t.Error("expected HasManifestations() == true")
		}
		if !v.IsMissing() {
			t.Error("expected IsMissing() == true when all assets are missing/retired")
		}
		if v.IsReadable() {
			t.Error("expected IsReadable() == false when all assets are missing/retired")
		}
		if v.IsOwned() {
			t.Error("expected IsOwned() == false when all assets are missing/retired")
		}
		if got := v.AvailableAssets(); len(got) != 0 {
			t.Errorf("expected 0 AvailableAssets, got %d", len(got))
		}
	})

	t.Run("ordinary available asset control reports owned and readable", func(t *testing.T) {
		v := Volume{
			ID:        "vol-1",
			LibraryID: "lib-1",
			Kind:      VolumeKindVolume,
			Assets: []MediaAsset{
				makeAsset("asset-missing", &missingAt, nil),
				makeAsset("asset-live", nil, nil),
			},
		}
		if err := v.Validate(); err != nil {
			t.Fatalf("Volume.Validate() unexpected error: %v", err)
		}
		if v.IsMissing() {
			t.Error("expected IsMissing() == false when an available asset exists")
		}
		if !v.IsReadable() {
			t.Error("expected IsReadable() == true when an available asset exists")
		}
		if !v.IsOwned() {
			t.Error("expected IsOwned() == true when an available asset exists")
		}
		avail := v.AvailableAssets()
		if len(avail) != 1 || avail[0].ID != "asset-live" {
			t.Errorf("expected [asset-live], got %+v", avail)
		}
	})
}

func TestVolumeChapterRangeAndMemberships(t *testing.T) {
	srcManual := ChapterRangeSourceManual

	t.Run("complete chapter range", func(t *testing.T) {
		v := Volume{
			ID:                 "vol-1",
			LibraryID:          "lib-1",
			Kind:               VolumeKindVolume,
			ChapterStart:       floatPtr(291),
			ChapterEnd:         floatPtr(300),
			ChapterRangeSource: &srcManual,
		}
		if err := v.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		cr, ok := v.ChapterRange()
		if !ok || cr.Start != 291 || cr.End != 300 || cr.Source != ChapterRangeSourceManual {
			t.Fatalf("unexpected ChapterRange: (%+v, %v)", cr, ok)
		}
	})

	t.Run("partial or inverted chapter range rejected", func(t *testing.T) {
		partial := Volume{
			ID:           "vol-1",
			LibraryID:    "lib-1",
			Kind:         VolumeKindVolume,
			ChapterStart: floatPtr(1),
		}
		if !errors.Is(partial.Validate(), ErrInvalidChapterRange) {
			t.Fatalf("expected ErrInvalidChapterRange for partial range, got %v", partial.Validate())
		}

		inverted := Volume{
			ID:                 "vol-1",
			LibraryID:          "lib-1",
			Kind:               VolumeKindVolume,
			ChapterStart:       floatPtr(10),
			ChapterEnd:         floatPtr(5),
			ChapterRangeSource: &srcManual,
		}
		if !errors.Is(inverted.Validate(), ErrInvalidChapterRange) {
			t.Fatalf("expected ErrInvalidChapterRange for inverted range, got %v", inverted.Validate())
		}
	})

	t.Run("coverage-derived numberSort and 3-decimal unknown-range band", func(t *testing.T) {
		minCh301 := 301.0
		minCh0 := 0.0
		minChStep := 0.001
		minChTwoSteps := 0.002
		minChHalf := 0.5
		mixed := SeriesNumberingContext{
			IsMixed:                true,
			MinChapterPosition:     &minCh301,
			HasUnknownRangeVolumes: true,
			UnknownRangeCount:      999,
			BandCapacity:           UnknownRangeBandCapacity(&minCh301),
		}
		volOnly := SeriesNumberingContext{IsMixed: false}

		// Volume-only always emits primary position even when chapterEnd is present.
		ns, band := ComputeBookNumberSort("v2", VolumeKindVolume, floatPtr(2), floatPtr(2), floatPtr(20), true, 0, volOnly)
		if ns != 2 || band != "" {
			t.Fatalf("volume-only with known range = (%v, %q), want (2, \"\")", ns, band)
		}
		ns, band = ComputeBookNumberSort("v5", VolumeKindVolume, floatPtr(5), floatPtr(5), nil, false, 0, volOnly)
		if ns != 5 || band != "" {
			t.Fatalf("volume-only unknown range = (%v, %q), want (5, \"\")", ns, band)
		}

		// Mixed series: known volume emits chapterEnd, chapter emits primary position.
		ns, band = ComputeBookNumberSort("v30", VolumeKindVolume, floatPtr(30), floatPtr(30), floatPtr(300), true, 0, mixed)
		if ns != 300 || band != "" {
			t.Fatalf("mixed known volume = (%v, %q), want (300, \"\")", ns, band)
		}
		ns, band = ComputeBookNumberSort("c305", VolumeKindChapter, floatPtr(305), floatPtr(305), nil, false, 0, mixed)
		if ns != 305 || band != "" {
			t.Fatalf("mixed chapter = (%v, %q), want (305, \"\")", ns, band)
		}

		// Every representable slot 1..999 round-trips losslessly through float32 + %.3f
		// (matching Mihon v0.21.3's 3-decimal chapter-number formatting).
		prev := 0.0
		for rank := 1; rank <= UnknownRangeBandMaxUnits; rank++ {
			pos := float64(rank)
			cur, gotBand := ComputeBookNumberSort(fmt.Sprintf("v%d", rank), VolumeKindVolume, &pos, &pos, nil, false, rank, mixed)
			if gotBand != NumberSortBandUnknownRange {
				t.Fatalf("rank=%d band = %q, want %q", rank, gotBand, NumberSortBandUnknownRange)
			}
			formatted := fmt.Sprintf("%.3f", float32(cur))
			roundTripped, err := strconv.ParseFloat(formatted, 64)
			if err != nil {
				t.Fatalf("rank=%d parse %.3f: %v", rank, cur, err)
			}
			if roundTripped != cur {
				t.Fatalf("rank=%d did not round-trip at 3dp: emitted=%v formatted=%q parsed=%v", rank, cur, formatted, roundTripped)
			}
			if !(prev < cur && cur < 1.0 && cur < minCh301) {
				t.Fatalf("rank=%d ordering broken: prev=%v cur=%v", rank, prev, cur)
			}
			prev = cur
		}

		// Review regression: position 4 does not round down, and positions 135 & 136 do not collide.
		pos4, b4 := ComputeBookNumberSort("v4", VolumeKindVolume, floatPtr(4), floatPtr(4), nil, false, 1, SeriesNumberingContext{
			IsMixed: true, MinChapterPosition: &minCh301, HasUnknownRangeVolumes: true, UnknownRangeCount: 1, BandCapacity: 999,
		})
		if b4 != NumberSortBandUnknownRange || pos4 != 0.001 {
			t.Fatalf("single unknown pos=4 = (%v, %q), want (0.001, %q)", pos4, b4, NumberSortBandUnknownRange)
		}
		v135, _ := ComputeBookNumberSort("v135", VolumeKindVolume, floatPtr(135), floatPtr(135), nil, false, 135, mixed)
		v136, _ := ComputeBookNumberSort("v136", VolumeKindVolume, floatPtr(136), floatPtr(136), nil, false, 136, mixed)
		if v135 != 0.135 || v136 != 0.136 || !(v135 < v136) {
			t.Fatalf("positions 135/136 = (%v, %v), want exact (0.135, 0.136)", v135, v136)
		}

		// Band capacity boundaries (including 3dp floor for fractional chapters).
		minCh0014 := 0.0014
		minCh0019 := 0.0019
		minCh0024 := 0.0024
		minCh029 := 0.29
		minCh09999 := 0.9999
		if got := UnknownRangeBandCapacity(&minChHalf); got != 499 {
			t.Fatalf("capacity(0.5) = %d, want 499", got)
		}
		if got := UnknownRangeBandCapacity(&minCh029); got != 289 {
			t.Fatalf("capacity(0.29) = %d, want 289", got)
		}
		if got := UnknownRangeBandCapacity(&minCh09999); got != 998 {
			t.Fatalf("capacity(0.9999) = %d, want 998", got)
		}
		if got := UnknownRangeBandCapacity(&minCh0024); got != 1 {
			t.Fatalf("capacity(0.0024) = %d, want 1", got)
		}
		if got := UnknownRangeBandCapacity(&minChTwoSteps); got != 1 {
			t.Fatalf("capacity(0.002) = %d, want 1", got)
		}
		if got := UnknownRangeBandCapacity(&minCh0019); got != 0 {
			t.Fatalf("capacity(0.0019) = %d, want 0", got)
		}
		if got := UnknownRangeBandCapacity(&minCh0014); got != 0 {
			t.Fatalf("capacity(0.0014) = %d, want 0", got)
		}
		if got := UnknownRangeBandCapacity(&minChStep); got != 0 {
			t.Fatalf("capacity(0.001) = %d, want 0", got)
		}
		if got := UnknownRangeBandCapacity(&minCh0); got != 0 {
			t.Fatalf("capacity(0) = %d, want 0", got)
		}

		// Unrepresentable: chapter at 0.0014 rounds/truncates to 0.001 in Mihon.
		fracCtx := SeriesNumberingContext{
			IsMixed: true, MinChapterPosition: &minCh0014, HasUnknownRangeVolumes: true,
			UnknownRangeCount: 1, BandCapacity: 0, UnknownRangeUnrepresentable: true,
		}
		f1, fb1 := ComputeBookNumberSort("f1", VolumeKindVolume, floatPtr(1), nil, nil, false, 1, fracCtx)
		if fb1 != NumberSortBandUnknownRangeUnrepresentable || !(0 < f1 && f1 < minCh0014) {
			t.Fatalf("minChapter=0.0014 = (%v, %q), want (0 < x < 0.0014, %q)", f1, fb1, NumberSortBandUnknownRangeUnrepresentable)
		}

		// Milli-unit float64 boundary: math.Nextafter(0.117, 0) scales to 117.0 in IEEE 754,
		// so capacity must still decrement to 115 (matching SQL unknownRangeBandCapacitySQL).
		near0117 := math.Nextafter(0.117, 0)
		near0002 := math.Nextafter(0.002, 0)
		near1 := math.Nextafter(1.0, 0)
		if got := UnknownRangeBandCapacity(&near0117); got != 115 {
			t.Fatalf("capacity(Nextafter(0.117, 0)) = %d, want 115", got)
		}
		if got := UnknownRangeBandCapacity(&near0002); got != 0 {
			t.Fatalf("capacity(Nextafter(0.002, 0)) = %d, want 0", got)
		}
		if got := UnknownRangeBandCapacity(&near1); got != 998 {
			t.Fatalf("capacity(Nextafter(1.0, 0)) = %d, want 998", got)
		}
		nearCtx := SeriesNumberingContext{
			IsMixed: true, MinChapterPosition: &near0117, HasUnknownRangeVolumes: true,
			UnknownRangeCount: 116, BandCapacity: UnknownRangeBandCapacity(&near0117), UnknownRangeUnrepresentable: true,
		}
		r3, rb3 := ComputeBookNumberSort("u3", VolumeKindVolume, floatPtr(3), nil, nil, false, 3, nearCtx)
		if rb3 != NumberSortBandUnknownRangeUnrepresentable || !(r3 < 0.003) {
			t.Fatalf("Nextafter(0.117, 0) rank 3 = (%v, %q), want (< 0.003, %q)", r3, rb3, NumberSortBandUnknownRangeUnrepresentable)
		}

		// Unrepresentable: chapter at 0 (initial PUT 0.0 must not match representable band).
		zeroCtx := SeriesNumberingContext{
			IsMixed: true, MinChapterPosition: &minCh0, HasUnknownRangeVolumes: true,
			UnknownRangeCount: 2, BandCapacity: 0, UnknownRangeUnrepresentable: true,
		}
		u1, ub1 := ComputeBookNumberSort("u1", VolumeKindVolume, floatPtr(1), nil, nil, false, 1, zeroCtx)
		u2, ub2 := ComputeBookNumberSort("u2", VolumeKindVolume, floatPtr(2), nil, nil, false, 2, zeroCtx)
		if ub1 != NumberSortBandUnknownRangeUnrepresentable || ub2 != NumberSortBandUnknownRangeUnrepresentable {
			t.Fatalf("minChapter=0 bands = (%q, %q), want %q", ub1, ub2, NumberSortBandUnknownRangeUnrepresentable)
		}
		if !(u1 < u2 && u2 < 0) {
			t.Fatalf("minChapter=0 ordering = (%v, %v), want u1 < u2 < 0", u1, u2)
		}

		// Unrepresentable: 1000 unknown-range volumes exceed 999 3-decimal slots.
		overflowCtx := SeriesNumberingContext{
			IsMixed: true, MinChapterPosition: &minCh301, HasUnknownRangeVolumes: true,
			UnknownRangeCount: 1000, BandCapacity: 999, UnknownRangeUnrepresentable: true,
		}
		o1, ob1 := ComputeBookNumberSort("o1", VolumeKindVolume, floatPtr(1), nil, nil, false, 1, overflowCtx)
		o1000, ob1000 := ComputeBookNumberSort("o1000", VolumeKindVolume, floatPtr(1000), nil, nil, false, 1000, overflowCtx)
		if ob1 != NumberSortBandUnknownRangeUnrepresentable || ob1000 != NumberSortBandUnknownRangeUnrepresentable {
			t.Fatalf("overflow bands = (%q, %q), want %q", ob1, ob1000, NumberSortBandUnknownRangeUnrepresentable)
		}
		if !(0 < o1 && o1 < o1000 && o1000 < 1.0) {
			t.Fatalf("overflow ordering = (%v, %v), want 0 < o1 < o1000 < 1.0", o1, o1000)
		}
	})

	t.Run("membership derivation helpers", func(t *testing.T) {
		standalone := Volume{ID: "vol-s", LibraryID: "lib-1", Kind: VolumeKindVolume}
		if !standalone.IsStandalone() {
			t.Error("expected standalone volume to report IsStandalone() == true")
		}
		if _, ok := standalone.PrimarySeriesID(); ok {
			t.Error("expected standalone volume to have no primary series ID")
		}

		member := Volume{
			ID:        "vol-m",
			LibraryID: "lib-1",
			Kind:      VolumeKindVolume,
			Memberships: []SeriesMembership{
				{VolumeID: "vol-m", SeriesID: "ser-sec", IsPrimary: false, Kind: MembershipKindSubSeries, Source: MembershipSourceMetadata},
				{VolumeID: "vol-m", SeriesID: "ser-pri", IsPrimary: true, Kind: MembershipKindSeries, Source: MembershipSourceResolver},
			},
		}
		if member.IsStandalone() {
			t.Error("expected member volume to report IsStandalone() == false")
		}
		priID, ok := member.PrimarySeriesID()
		if !ok || priID != "ser-pri" {
			t.Errorf("PrimarySeriesID() = (%q, %v), want (ser-pri, true)", priID, ok)
		}
		if sec := member.SecondaryMemberships(); len(sec) != 1 || sec[0].SeriesID != "ser-sec" {
			t.Errorf("SecondaryMemberships() = %+v, want [ser-sec]", sec)
		}
	})
}

func TestVolumeSelectPreferredAsset(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	missingAt := t1.Add(time.Minute)

	assetA := MediaAsset{ID: "a-1", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("a1.cbz"), Format: MediaFormatCBZ, CreatedAt: t1}
	assetB := MediaAsset{ID: "a-2", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("a2.cbz"), Format: MediaFormatCBZ, CreatedAt: t0}
	assetC := MediaAsset{ID: "a-0", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("a0.cbz"), Format: MediaFormatCBZ, CreatedAt: t0}
	assetMissing := MediaAsset{ID: "a-missing", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("am.cbz"), Format: MediaFormatCBZ, CreatedAt: t0.Add(-time.Hour), MissingSince: &missingAt}

	v := Volume{
		ID:               "vol-1",
		LibraryID:        "lib-1",
		Kind:             VolumeKindVolume,
		PreferredAssetID: strPtr("a-1"),
		Assets:           []MediaAsset{assetA, assetB, assetC, assetMissing},
	}

	allowAll := func(MediaAsset) bool { return true }

	// 0. Nil eligibility predicate fails closed even when available assets exist.
	if chosen, ok := v.SelectPreferredAsset("a-2", nil); ok || chosen != nil {
		t.Fatalf("expected nil eligibility predicate to fail closed, got (%+v, %v)", chosen, ok)
	}

	// 1. Explicit manual preferred asset wins when available and eligible.
	chosen, ok := v.SelectPreferredAsset("a-2", allowAll)
	if !ok || chosen.ID != "a-1" {
		t.Fatalf("expected manual preferred a-1, got (%+v, %v)", chosen, ok)
	}

	// 2. If manual preferred is restricted, fall back to eligible locator asset.
	restrictedIDs := map[string]bool{"a-1": true}
	trashedIDs := map[string]bool{}
	eligibility := func(a MediaAsset) bool {
		return !restrictedIDs[a.ID] && !trashedIDs[a.ID]
	}
	chosen, ok = v.SelectPreferredAsset("a-2", eligibility)
	if !ok || chosen.ID != "a-2" {
		t.Fatalf("expected locator asset a-2 when a-1 restricted, got (%+v, %v)", chosen, ok)
	}

	// 3. If manual preferred and locator asset are trashed or restricted, fall back to oldest eligible (CreatedAt, ID).
	trashedIDs["a-2"] = true
	chosen, ok = v.SelectPreferredAsset("a-2", eligibility)
	if !ok || chosen.ID != "a-0" {
		t.Fatalf("expected oldest non-trashed/non-restricted a-0, got (%+v, %v)", chosen, ok)
	}

	// 4. Missing/retired assets remain excluded even if predicate returns true.
	v.PreferredAssetID = strPtr("a-missing")
	chosen, ok = v.SelectPreferredAsset("a-missing", allowAll)
	if !ok || chosen.ID != "a-0" {
		t.Fatalf("expected oldest available a-0 (tie-broken over a-2 at t0), got (%+v, %v)", chosen, ok)
	}

	// 5. Zero eligible assets returns false.
	chosen, ok = v.SelectPreferredAsset("", func(MediaAsset) bool { return false })
	if ok || chosen != nil {
		t.Fatalf("expected no eligible asset, got (%+v, %v)", chosen, ok)
	}
}

func TestMediaAssetValidateAndDigests(t *testing.T) {
	now := time.Now().UTC()

	goodPaths := [][]byte{
		[]byte("Series/v01.cbz"),
		[]byte("a:sample.cbz"),
		[]byte(`\sample.cbz`),
		[]byte(`..\sample.cbz`),
		[]byte(`dir/a:sample.cbz`),
		[]byte(`dir/\sample.cbz`),
		[]byte(".hidden.cbz"),
		[]byte("..dots.cbz"),
		{0xff, 0xfe, '/', 'b', 'o', 'o', 'k', '.', 'c', 'b', 'z'},
	}
	for _, p := range goodPaths {
		a := MediaAsset{
			ID:            "asset-1",
			VolumeID:      "vol-1",
			LibraryRootID: "root-1",
			RelPathBytes:  p,
			Format:        MediaFormatCBZ,
		}
		if err := a.Validate(); err != nil {
			t.Errorf("expected valid Unix relative path %q to pass Validate(), got %v", p, err)
		}
	}

	badPaths := [][]byte{
		nil,
		{},
		[]byte("/abs/path.cbz"),
		[]byte("../escape.cbz"),
		[]byte("sub/../../escape.cbz"),
		[]byte("sub/.."),
		[]byte("."),
		[]byte("./book.cbz"),
		[]byte("sub//book.cbz"),
		[]byte("sub/"),
		[]byte("nul\x00byte.cbz"),
	}
	for _, p := range badPaths {
		a := MediaAsset{
			ID:            "asset-1",
			VolumeID:      "vol-1",
			LibraryRootID: "root-1",
			RelPathBytes:  p,
			Format:        MediaFormatCBZ,
		}
		if !errors.Is(a.Validate(), ErrInvalidAssetPath) {
			t.Errorf("expected ErrInvalidAssetPath for %q, got %v", p, a.Validate())
		}
	}

	retiredWithoutMissing := MediaAsset{
		ID:            "asset-1",
		VolumeID:      "vol-1",
		LibraryRootID: "root-1",
		RelPathBytes:  []byte("Series/v01.cbz"),
		Format:        MediaFormatCBZ,
		RetiredAt:     &now,
	}
	if !errors.Is(retiredWithoutMissing.Validate(), ErrRetiredWithoutMissing) {
		t.Fatalf("expected ErrRetiredWithoutMissing, got %v", retiredWithoutMissing.Validate())
	}

	asset := MediaAsset{
		ID:            "asset-1",
		VolumeID:      "vol-1",
		LibraryRootID: "root-1",
		RelPathBytes:  []byte("Series/v01.cbz"),
		Format:        MediaFormatCBZ,
		Digests: []AssetDigest{
			{AssetID: "asset-1", Kind: DigestKindXXH364Partial, Value: "old1", IsCurrent: false, Reason: DigestReasonScan, RecordedAt: now.Add(-time.Hour)},
			{AssetID: "asset-1", Kind: DigestKindXXH364Partial, Value: "curr1", IsCurrent: true, Reason: DigestReasonWriteBack, RecordedAt: now},
		},
	}
	if err := asset.Validate(); err != nil {
		t.Fatalf("valid MediaAsset failed Validate(): %v", err)
	}
	curr, ok := asset.CurrentDigest(DigestKindXXH364Partial)
	if !ok || curr.Value != "curr1" {
		t.Fatalf("expected current digest curr1, got (%+v, %v)", curr, ok)
	}
	if _, ok := asset.CurrentDigest(DigestKindXXH3128Full); ok {
		t.Fatal("did not expect XXH3_128_FULL digest")
	}
}

func TestAssetCompatibilityDiagnosticsSnapshotAndJSON(t *testing.T) {
	obs := AssetDiagnostics{
		SolidArchive:    true,
		ImageCodecs:     []string{"jxl", "avif"},
		InvalidUTF8Path: true,
	}
	snap := obs.CompatibilityDiagnostics()
	if !snap.SolidArchive || !slices.Equal(snap.ImageCodecs, []string{"jxl", "avif"}) {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal snapshot: %v", err)
	}
	if string(raw) != `{"image_codecs":["jxl","avif"],"solid_archive":true}` {
		t.Fatalf("snapshot JSON = %s", raw)
	}

	// Mutating the snapshot must not mutate the source observation.
	snap.ImageCodecs[0] = "mutated"
	if obs.ImageCodecs[0] != "jxl" {
		t.Fatalf("mutating snapshot altered source observation: %v", obs.ImageCodecs)
	}

	// Empty observation emits non-nil [] and explicit false.
	empty := (AssetDiagnostics{}).CompatibilityDiagnostics()
	if empty.ImageCodecs == nil || len(empty.ImageCodecs) != 0 || empty.SolidArchive {
		t.Fatalf("unexpected empty snapshot: %#v", empty)
	}
	emptyRaw, err := json.Marshal(empty)
	if err != nil {
		t.Fatalf("json.Marshal empty snapshot: %v", err)
	}
	if string(emptyRaw) != `{"image_codecs":[],"solid_archive":false}` {
		t.Fatalf("empty snapshot JSON = %s", emptyRaw)
	}
}

func TestIsLocatorEligibleAssetAndSelectServedAsset(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validDigest := &LocatorDigest{Kind: DigestKindXXH364Partial, Value: "0123456789abcdef"}
	blankDigest := &LocatorDigest{Kind: DigestKindXXH364Partial, Value: "   "}

	eligCases := []struct {
		name      string
		format    MediaFormat
		pageCount int
		digest    *LocatorDigest
		want      bool
	}{
		{"cbz positive pages valid digest", MediaFormatCBZ, 10, validDigest, true},
		{"cbr positive pages valid digest", MediaFormatCBR, 10, validDigest, true},
		{"cb7 positive pages valid digest", MediaFormatCB7, 1, validDigest, true},
		{"pdf positive pages valid digest", MediaFormatPDF, 5, validDigest, true},
		{"cbz zero pages", MediaFormatCBZ, 0, validDigest, false},
		{"pdf zero pages", MediaFormatPDF, 0, validDigest, false},
		{"cbz nil digest", MediaFormatCBZ, 10, nil, false},
		{"cbz blank digest", MediaFormatCBZ, 10, blankDigest, false},
		{"epub zero pages valid digest", MediaFormatEPUB, 0, validDigest, true},
		{"epub positive pages valid digest", MediaFormatEPUB, 5, validDigest, true},
		{"epub nil digest", MediaFormatEPUB, 0, nil, false},
		{"epub blank digest", MediaFormatEPUB, 0, blankDigest, false},
		{"unknown format", MediaFormat("UNKNOWN"), 10, validDigest, false},
	}
	for _, tc := range eligCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsLocatorEligibleAsset(tc.format, tc.pageCount, tc.digest); got != tc.want {
				t.Fatalf("IsLocatorEligibleAsset(%q, %d, %+v) = %v, want %v", tc.format, tc.pageCount, tc.digest, got, tc.want)
			}
		})
	}

	makeAsset := func(id string, format MediaFormat, pages int, digest *LocatorDigest, created time.Time) MediaAsset {
		return MediaAsset{
			ID:             id,
			VolumeID:       "vol-1",
			LibraryRootID:  "root-1",
			RelPathBytes:   []byte(id),
			RelPathDisplay: id,
			RelPathMatch:   id,
			Format:         format,
			PageCount:      pages,
			ResolvedDigest: digest,
			CreatedAt:      created,
		}
	}

	epubOld := makeAsset("a-epub", MediaFormatEPUB, 0, validDigest, t0)
	cbzNew := makeAsset("b-cbz", MediaFormatCBZ, 12, validDigest, t0.Add(time.Minute))
	cbzNoDig := makeAsset("c-nodig", MediaFormatCBZ, 12, nil, t0.Add(-time.Minute))
	epubNoDig := makeAsset("d-epub-nodig", MediaFormatEPUB, 0, nil, t0.Add(-2*time.Minute))
	allowAll := func(MediaAsset) bool { return true }

	// Oldest eligible EPUB with zero pages beats newer CBZ sibling.
	v := Volume{ID: "vol-1", Assets: []MediaAsset{cbzNew, epubOld}}
	if got, ok := v.SelectServedAsset("", allowAll); !ok || got.ID != "a-epub" {
		t.Fatalf("oldest EPUB should win, got (%+v, %v)", got, ok)
	}

	// Explicit manual preference on zero-page valid-digest EPUB beats CBZ sibling.
	prefEPUB := "a-epub"
	v = Volume{ID: "vol-1", PreferredAssetID: &prefEPUB, Assets: []MediaAsset{cbzNew, epubOld}}
	if got, ok := v.SelectServedAsset("", allowAll); !ok || got.ID != "a-epub" {
		t.Fatalf("preferred EPUB should win, got (%+v, %v)", got, ok)
	}

	// Locator on zero-page valid-digest EPUB beats older CBZ sibling.
	cbzOld := makeAsset("0-cbz", MediaFormatCBZ, 20, validDigest, t0.Add(-time.Hour))
	v = Volume{ID: "vol-1", Assets: []MediaAsset{cbzOld, epubOld}}
	if got, ok := v.SelectServedAsset("a-epub", allowAll); !ok || got.ID != "a-epub" {
		t.Fatalf("locator EPUB should win, got (%+v, %v)", got, ok)
	}

	// Restricted/trashed preferred EPUB falls back to permitted CBZ sibling.
	v = Volume{ID: "vol-1", PreferredAssetID: &prefEPUB, Assets: []MediaAsset{epubOld, cbzNew}}
	if got, ok := v.SelectServedAsset("", func(a MediaAsset) bool { return a.ID != "a-epub" }); !ok || got.ID != "b-cbz" {
		t.Fatalf("restricted preferred EPUB should fall back to b-cbz, got (%+v, %v)", got, ok)
	}

	// Tie-break on equal CreatedAt uses ID ascending.
	epubTieA := makeAsset("a-tie", MediaFormatEPUB, 0, validDigest, t0)
	cbzTieB := makeAsset("b-tie", MediaFormatCBZ, 10, validDigest, t0)
	v = Volume{ID: "vol-1", Assets: []MediaAsset{cbzTieB, epubTieA}}
	if got, ok := v.SelectServedAsset("", allowAll); !ok || got.ID != "a-tie" {
		t.Fatalf("equal timestamp tie should pick a-tie, got (%+v, %v)", got, ok)
	}

	// Locator-eligible EPUB beats older digest-less CBZ/EPUB.
	v = Volume{ID: "vol-1", Assets: []MediaAsset{epubNoDig, cbzNoDig, epubOld}}
	if got, ok := v.SelectServedAsset("d-epub-nodig", allowAll); !ok || got.ID != "a-epub" {
		t.Fatalf("locator-eligible EPUB should beat digest-less siblings, got (%+v, %v)", got, ok)
	}

	// Non-eligible fallback retains preferred -> locator -> oldest order for display/file acquisition.
	v = Volume{ID: "vol-1", Assets: []MediaAsset{epubNoDig, cbzNoDig}}
	if got, ok := v.SelectServedAsset("c-nodig", allowAll); !ok || got.ID != "c-nodig" {
		t.Fatalf("fallback should respect locator c-nodig, got (%+v, %v)", got, ok)
	}
	if got, ok := v.SelectServedAsset("", allowAll); !ok || got.ID != "d-epub-nodig" {
		t.Fatalf("fallback should pick oldest d-epub-nodig, got (%+v, %v)", got, ok)
	}
}
