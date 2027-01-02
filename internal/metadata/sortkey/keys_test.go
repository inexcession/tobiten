package sortkey_test

import (
	"bytes"
	"testing"

	"github.com/inexcession/tobiten/internal/metadata/sortkey"
)

func TestComputeSeriesKeys(t *testing.T) {
	t.Parallel()
	in := sortkey.SeriesInput{
		Title:    "The Witcher Vol 10",
		Language: "en",
	}
	got := sortkey.ComputeSeriesKeys(in, "stale", false)
	if got.TitleSort != "witcher vol 10" {
		t.Fatalf("TitleSort = %q, want %q", got.TitleSort, "witcher vol 10")
	}
	if !bytes.Equal(got.TitleKey, sortkey.NaturalKey("The Witcher Vol 10")) {
		t.Fatalf("TitleKey mismatch")
	}
	if !bytes.Equal(got.TitleSortKey, sortkey.NaturalKey("witcher vol 10")) {
		t.Fatalf("TitleSortKey mismatch")
	}

	// Locked manual title_sort is preserved byte-exact.
	locked := sortkey.ComputeSeriesKeys(in, "  Custom Manual  ", true)
	if locked.TitleSort != "  Custom Manual  " {
		t.Fatalf("locked TitleSort = %q, want byte-exact manual value", locked.TitleSort)
	}
	if !bytes.Equal(locked.TitleSortKey, sortkey.NaturalKey("  Custom Manual  ")) {
		t.Fatalf("locked TitleSortKey mismatch")
	}
	if !bytes.Equal(locked.TitleKey, sortkey.NaturalKey("The Witcher Vol 10")) {
		t.Fatalf("locked TitleKey should still reflect raw title")
	}

	// Locked with blank manual value falls back to generated.
	lockedBlank := sortkey.ComputeSeriesKeys(in, "   ", true)
	if lockedBlank.TitleSort != "witcher vol 10" {
		t.Fatalf("locked blank TitleSort = %q, want generated", lockedBlank.TitleSort)
	}

	if !sortkey.IsTitleSortLocked(map[string]bool{"title_sort": true}) {
		t.Fatal("expected title_sort lock detected")
	}
	if !sortkey.IsTitleSortLocked(map[string]bool{"*": true}) {
		t.Fatal("expected wildcard lock detected")
	}
	if sortkey.IsTitleSortLocked(map[string]bool{"title": true}) {
		t.Fatal("title lock must not lock title_sort")
	}
}

func TestComputeVolumeKeys(t *testing.T) {
	t.Parallel()
	title := "The Watchman's Notes"
	override := "Watchman's Notes, The"
	blank := "   "

	withOverride := sortkey.ComputeVolumeKeys(&title, &override)
	if !bytes.Equal(withOverride.TitleKey, sortkey.NaturalKey(title)) {
		t.Fatal("TitleKey must reflect raw title")
	}
	if !bytes.Equal(withOverride.TitleSortKey, sortkey.NaturalKey(override)) {
		t.Fatal("TitleSortKey must reflect explicit override")
	}

	withoutOverride := sortkey.ComputeVolumeKeys(&title, nil)
	if !bytes.Equal(withoutOverride.TitleSortKey, withoutOverride.TitleKey) {
		t.Fatal("TitleSortKey must fall back to TitleKey when override is nil")
	}

	withBlank := sortkey.ComputeVolumeKeys(&title, &blank)
	if !bytes.Equal(withBlank.TitleSortKey, withBlank.TitleKey) {
		t.Fatal("TitleSortKey must fall back to TitleKey when override is blank")
	}

	nilBoth := sortkey.ComputeVolumeKeys(nil, nil)
	if len(nilBoth.TitleKey) != 0 || len(nilBoth.TitleSortKey) != 0 {
		t.Fatalf("expected empty keys for nil volume title/override, got %+v", nilBoth)
	}
}
