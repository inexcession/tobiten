package sortkey

import (
	"slices"
	"strings"
)

// SeriesKeys holds the persisted readable title_sort and private bytewise
// ordering keys for a series row.
type SeriesKeys struct {
	TitleSort    string
	TitleKey     []byte
	TitleSortKey []byte
}

// VolumeKeys holds the private bytewise ordering keys for a volume row.
type VolumeKeys struct {
	TitleKey     []byte
	TitleSortKey []byte
}

// IsTitleSortLocked reports whether either the title_sort field lock or the
// whole-row "*" lock is active.
func IsTitleSortLocked(locks map[string]bool) bool {
	if len(locks) == 0 {
		return false
	}
	return locks["title_sort"] || locks["*"]
}

// ComputeSeriesKeys computes the readable series title_sort and private keys
// from in, preserving manualTitleSort byte-exact when titleSortLocked is true
// and manualTitleSort is non-blank.
func ComputeSeriesKeys(in SeriesInput, manualTitleSort string, titleSortLocked bool) SeriesKeys {
	titleKey := NaturalKey(in.Title)
	var titleSort string
	if titleSortLocked && strings.TrimSpace(manualTitleSort) != "" {
		titleSort = manualTitleSort
	} else {
		titleSort = SeriesTitleSort(in)
		if titleSort == "" {
			titleSort = in.Title
		}
	}
	return SeriesKeys{
		TitleSort:    titleSort,
		TitleKey:     titleKey,
		TitleSortKey: NaturalKey(titleSort),
	}
}

// ComputeVolumeKeys computes raw and effective private bytewise ordering keys
// for a volume. When titleSort is non-blank after normalization it drives
// TitleSortKey; otherwise TitleSortKey falls back to TitleKey.
func ComputeVolumeKeys(title, titleSort *string) VolumeKeys {
	rawTitle := ""
	if title != nil {
		rawTitle = *title
	}
	titleKey := NaturalKey(rawTitle)
	if titleSort != nil && NormalizeReadableSortText(*titleSort) != "" {
		return VolumeKeys{
			TitleKey:     titleKey,
			TitleSortKey: NaturalKey(*titleSort),
		}
	}
	return VolumeKeys{
		TitleKey:     titleKey,
		TitleSortKey: slices.Clone(titleKey),
	}
}
