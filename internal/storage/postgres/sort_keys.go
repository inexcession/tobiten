package postgres

import (
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
)

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func seriesSortKeys(s domain.Series) sortkey.SeriesKeys {
	return sortkey.ComputeSeriesKeys(
		sortkey.SeriesInput{
			Title:         s.Title,
			Language:      derefString(s.Language),
			ReadingKana:   derefString(s.ReadingKana),
			RomajiTitle:   derefString(s.RomajiTitle),
			OriginalTitle: derefString(s.OriginalTitle),
		},
		s.TitleSort,
		sortkey.IsTitleSortLocked(s.LockedFields),
	)
}

func volumeSortKeys(v domain.Volume) sortkey.VolumeKeys {
	return sortkey.ComputeVolumeKeys(v.Title, v.TitleSort)
}
