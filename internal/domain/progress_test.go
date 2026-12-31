package domain

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLocatorJSONRoundTrip(t *testing.T) {
	cfi := "epubcfi(/6/4!/2/1:0)"
	digest := &LocatorDigest{
		Kind:  DigestKindXXH364Partial,
		Value: "0123456789abcdef",
	}

	tests := []struct {
		name         string
		locator      Locator
		wantContains []string
		wantAbsent   []string
	}{
		{
			name:    "page locator with zero-valued position and page count",
			locator: NewPageLocator(0, 0, "asset-page-0", digest),
			wantContains: []string{
				`"type":"page"`,
				`"page":0`,
				`"page_count":0`,
				`"asset_id":"asset-page-0"`,
				`"kind":"XXH3_64_PARTIAL"`,
				`"value":"0123456789abcdef"`,
			},
			wantAbsent: []string{`"href"`, `"progression"`, `"cfi"`},
		},
		{
			name:    "page locator with non-zero position",
			locator: NewPageLocator(12, 190, "asset-page-1", digest),
			wantContains: []string{
				`"type":"page"`,
				`"page":12`,
				`"page_count":190`,
			},
			wantAbsent: []string{`"href"`, `"progression"`, `"cfi"`},
		},
		{
			name:    "text locator with zero-valued progression",
			locator: NewTextLocator("OEBPS/ch01.xhtml", 0.0, nil, "asset-text-0", digest),
			wantContains: []string{
				`"type":"text"`,
				`"href":"OEBPS/ch01.xhtml"`,
				`"progression":0`,
				`"asset_id":"asset-text-0"`,
			},
			wantAbsent: []string{`"page"`, `"page_count"`, `"cfi"`},
		},
		{
			name:    "text locator with non-zero progression and CFI",
			locator: NewTextLocator("OEBPS/ch05.xhtml", 0.425, &cfi, "asset-text-1", digest),
			wantContains: []string{
				`"type":"text"`,
				`"href":"OEBPS/ch05.xhtml"`,
				`"progression":0.425`,
				`"cfi":"epubcfi(/6/4!/2/1:0)"`,
			},
			wantAbsent: []string{`"page"`, `"page_count"`},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.locator.Validate(); err != nil {
				t.Fatalf("input Locator.Validate() error: %v", err)
			}

			raw, err := json.Marshal(tc.locator)
			if err != nil {
				t.Fatalf("json.Marshal error: %v", err)
			}
			encoded := string(raw)

			for _, substr := range tc.wantContains {
				if !strings.Contains(encoded, substr) {
					t.Errorf("JSON %s missing expected %s", encoded, substr)
				}
			}
			for _, substr := range tc.wantAbsent {
				if strings.Contains(encoded, substr) {
					t.Errorf("JSON %s unexpectedly contains %s", encoded, substr)
				}
			}

			var decoded Locator
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("json.Unmarshal error: %v", err)
			}
			if err := decoded.Validate(); err != nil {
				t.Fatalf("decoded Locator.Validate() error: %v", err)
			}
			if !reflect.DeepEqual(decoded, tc.locator) {
				t.Fatalf("round-trip mismatch:\n got: %+v\nwant: %+v", decoded, tc.locator)
			}
		})
	}
}

func TestLocatorValidationAndMatchesAsset(t *testing.T) {
	t.Run("missing zero-required fields rejected after JSON unmarshal", func(t *testing.T) {
		var pageMissing Locator
		if err := json.Unmarshal([]byte(`{"type":"page","page_count":10}`), &pageMissing); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(pageMissing.Validate(), ErrMissingPagePosition) {
			t.Fatalf("expected ErrMissingPagePosition, got %v", pageMissing.Validate())
		}

		var textMissingProg Locator
		if err := json.Unmarshal([]byte(`{"type":"text","href":"ch1.xhtml"}`), &textMissingProg); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(textMissingProg.Validate(), ErrMissingTextProgression) {
			t.Fatalf("expected ErrMissingTextProgression, got %v", textMissingProg.Validate())
		}

		var mixed Locator
		if err := json.Unmarshal([]byte(`{"type":"page","page":0,"href":"ch1.xhtml"}`), &mixed); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(mixed.Validate(), ErrUnexpectedLocatorField) {
			t.Fatalf("expected ErrUnexpectedLocatorField, got %v", mixed.Validate())
		}
	})

	t.Run("MatchesAsset detects matching vs replaced digest", func(t *testing.T) {
		loc := NewPageLocator(5, 20, "asset-1", &LocatorDigest{
			Kind:  DigestKindXXH364Partial,
			Value: "abc123",
		})
		same := &AssetDigest{AssetID: "asset-1", Kind: DigestKindXXH364Partial, Value: "abc123", IsCurrent: true}
		replaced := &AssetDigest{AssetID: "asset-1", Kind: DigestKindXXH364Partial, Value: "def456", IsCurrent: true}

		if !loc.MatchesAsset("asset-1", same) {
			t.Error("expected MatchesAsset == true for same asset and digest")
		}
		if loc.MatchesAsset("asset-1", replaced) {
			t.Error("expected MatchesAsset == false when content digest changed")
		}
		if loc.MatchesAsset("asset-2", same) {
			t.Error("expected MatchesAsset == false for different asset ID")
		}
	})
}

func TestReadingProgressValidate(t *testing.T) {
	now := time.Now().UTC()
	digest := &LocatorDigest{Kind: DigestKindXXH364Partial, Value: "0123456789abcdef"}

	t.Run("complete page locator control passes", func(t *testing.T) {
		validPage := ReadingProgress{
			UserID:           "user-1",
			VolumeID:         "vol-1",
			Locator:          NewPageLocator(0, 190, "asset-1", digest),
			TotalProgression: 0.0,
			Source:           "KOMGA",
			UpdatedAt:        now,
		}
		if err := validPage.Validate(); err != nil {
			t.Fatalf("unexpected error for complete page progress: %v", err)
		}
	})

	t.Run("complete text locator control passes", func(t *testing.T) {
		validText := ReadingProgress{
			UserID:           "user-1",
			VolumeID:         "vol-1",
			Locator:          NewTextLocator("OEBPS/ch01.xhtml", 0.0, nil, "asset-2", digest),
			TotalProgression: 0.0,
			Source:           "WEB",
			UpdatedAt:        now,
		}
		if err := validText.Validate(); err != nil {
			t.Fatalf("unexpected error for complete text progress: %v", err)
		}
	})

	t.Run("incomplete decoded locators rejected on recorded progress", func(t *testing.T) {
		cases := []struct {
			name    string
			rawJSON string
			wantErr error
		}{
			{
				name:    "page locator missing asset_id, digest, and page_count",
				rawJSON: `{"type":"page","page":0}`,
				wantErr: ErrMissingLocatorAssetID,
			},
			{
				name:    "page locator missing asset_digest",
				rawJSON: `{"type":"page","page":0,"page_count":190,"asset_id":"asset-1"}`,
				wantErr: ErrMissingLocatorDigest,
			},
			{
				name:    "page locator missing page_count",
				rawJSON: `{"type":"page","page":0,"asset_id":"asset-1","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"abc"}}`,
				wantErr: ErrMissingRecordedPageCount,
			},
			{
				name:    "page locator with zero page_count",
				rawJSON: `{"type":"page","page":0,"page_count":0,"asset_id":"asset-1","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"abc"}}`,
				wantErr: ErrMissingRecordedPageCount,
			},
			{
				name:    "text locator missing asset_id and digest",
				rawJSON: `{"type":"text","href":"chapter.xhtml","progression":0}`,
				wantErr: ErrMissingLocatorAssetID,
			},
			{
				name:    "text locator missing asset_digest",
				rawJSON: `{"type":"text","href":"chapter.xhtml","progression":0,"asset_id":"asset-2"}`,
				wantErr: ErrMissingLocatorDigest,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var loc Locator
				if err := json.Unmarshal([]byte(tc.rawJSON), &loc); err != nil {
					t.Fatalf("json.Unmarshal error: %v", err)
				}
				// Shape validation still allows partial DTO-level locators when numeric positions are valid.
				if err := loc.Validate(); err != nil {
					t.Fatalf("expected Locator.Validate() shape check to pass, got %v", err)
				}
				rp := ReadingProgress{
					UserID:           "user-1",
					VolumeID:         "vol-1",
					Locator:          loc,
					TotalProgression: 0.0,
					Source:           "KOMGA",
					UpdatedAt:        now,
				}
				if err := rp.Validate(); !errors.Is(err, tc.wantErr) {
					t.Fatalf("ReadingProgress.Validate() = %v, want %v", err, tc.wantErr)
				}
			})
		}
	})

	t.Run("total progression and source bounds", func(t *testing.T) {
		valid := ReadingProgress{
			UserID:           "user-1",
			VolumeID:         "vol-1",
			Locator:          NewPageLocator(0, 100, "asset-1", digest),
			TotalProgression: 0.0,
			Source:           "KOMGA",
			UpdatedAt:        now,
		}

		badProg := valid
		badProg.TotalProgression = 1.5
		if !errors.Is(badProg.Validate(), ErrInvalidTotalProgression) {
			t.Fatalf("expected ErrInvalidTotalProgression, got %v", badProg.Validate())
		}

		noSource := valid
		noSource.Source = ""
		if !errors.Is(noSource.Validate(), ErrEmptyProgressSource) {
			t.Fatalf("expected ErrEmptyProgressSource, got %v", noSource.Validate())
		}
	})
}

func TestTextPositionAndFractionMapping(t *testing.T) {
	if href, prog, ok := TextPositionForFraction(nil, 0.5); ok || href != "" || prog != 0 {
		t.Fatalf("empty spine = (%q, %v, %v), want empty false", href, prog, ok)
	}
	if got := FractionForTextPosition(0, 0, 0.5); got != 0 {
		t.Fatalf("zero spineCount fraction = %v, want 0", got)
	}

	single := []string{"OEBPS/only.xhtml"}
	for _, tc := range []struct {
		frac float64
		want float64
	}{
		{-0.5, 0.0},
		{0.0, 0.0},
		{0.35, 0.35},
		{1.0, 1.0},
		{1.5, 1.0},
	} {
		href, prog, ok := TextPositionForFraction(single, tc.frac)
		if !ok || href != "OEBPS/only.xhtml" || math.Abs(prog-tc.want) > 1e-9 {
			t.Fatalf("single spine(%v) = (%q, %v, %v), want %v", tc.frac, href, prog, ok, tc.want)
		}
		if rt := FractionForTextPosition(0, len(single), prog); math.Abs(rt-tc.want) > 1e-9 {
			t.Fatalf("single round-trip(%v) = %v, want %v", prog, rt, tc.want)
		}
	}

	multi := []string{"ch1.xhtml", "ch2.xhtml", "ch3.xhtml", "ch4.xhtml"}
	cases := []struct {
		frac     float64
		wantHref string
		wantProg float64
	}{
		{-1.0, "ch1.xhtml", 0.0},
		{0.0, "ch1.xhtml", 0.0},
		{0.125, "ch1.xhtml", 0.5},
		{0.25, "ch2.xhtml", 0.0},
		{0.5, "ch3.xhtml", 0.0},
		{0.875, "ch4.xhtml", 0.5},
		{1.0, "ch4.xhtml", 1.0},
		{2.0, "ch4.xhtml", 1.0},
		{math.NaN(), "ch1.xhtml", 0.0},
	}
	for _, tc := range cases {
		href, prog, ok := TextPositionForFraction(multi, tc.frac)
		if !ok || href != tc.wantHref || math.Abs(prog-tc.wantProg) > 1e-9 {
			t.Fatalf("multi spine(%v) = (%q, %v, %v), want (%q, %v, true)", tc.frac, href, prog, ok, tc.wantHref, tc.wantProg)
		}
	}

	// Verify approximate round-trip over interior samples.
	for i, href := range multi {
		for _, p := range []float64{0.0, 0.25, 0.5, 0.75} {
			frac := FractionForTextPosition(i, len(multi), p)
			gotHref, gotProg, ok := TextPositionForFraction(multi, frac)
			if !ok || gotHref != href || math.Abs(gotProg-p) > 1e-9 {
				t.Fatalf("round-trip idx=%d p=%v -> frac=%v -> (%q, %v, %v)", i, p, frac, gotHref, gotProg, ok)
			}
		}
	}
	if got := FractionForTextPosition(3, 4, 1.0); got != 1.0 {
		t.Fatalf("last item prog=1.0 -> %v, want 1.0", got)
	}
	if got := FractionForTextPosition(-1, 4, 0.5); got != 0.0 {
		t.Fatalf("negative index -> %v, want 0.0", got)
	}
	if got := FractionForTextPosition(10, 4, 0.5); got != 1.0 {
		t.Fatalf("overflow index -> %v, want 1.0", got)
	}
}
