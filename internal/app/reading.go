package app

import (
	"context"
	"encoding/json"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

// Locator represents a typed reading position modeled on Readium Locator (ADR-0018 S4).
type Locator struct {
	Type        string  `json:"type"` // "page" or "text"
	Page        int     `json:"page,omitempty"`
	PageCount   int     `json:"page_count,omitempty"`
	AssetID     string  `json:"asset_id,omitempty"`
	AssetDigest string  `json:"asset_digest,omitempty"`
	Href        string  `json:"href,omitempty"`
	Progression float64 `json:"progression,omitempty"`
	CFI         *string `json:"cfi,omitempty"`
}

// MarshalJSON preserves zero-valued numeric positions (page 0, progression 0.0)
// and emits only fields valid for the locator's declared type.
func (l Locator) MarshalJSON() ([]byte, error) {
	switch l.Type {
	case string(domain.LocatorTypePage):
		return json.Marshal(struct {
			Type        string `json:"type"`
			Page        int    `json:"page"`
			PageCount   int    `json:"page_count,omitempty"`
			AssetID     string `json:"asset_id,omitempty"`
			AssetDigest string `json:"asset_digest,omitempty"`
		}{
			Type:        l.Type,
			Page:        l.Page,
			PageCount:   l.PageCount,
			AssetID:     l.AssetID,
			AssetDigest: l.AssetDigest,
		})
	case string(domain.LocatorTypeText):
		return json.Marshal(struct {
			Type        string  `json:"type"`
			AssetID     string  `json:"asset_id,omitempty"`
			AssetDigest string  `json:"asset_digest,omitempty"`
			Href        string  `json:"href,omitempty"`
			Progression float64 `json:"progression"`
			CFI         *string `json:"cfi,omitempty"`
		}{
			Type:        l.Type,
			AssetID:     l.AssetID,
			AssetDigest: l.AssetDigest,
			Href:        l.Href,
			Progression: l.Progression,
			CFI:         l.CFI,
		})
	default:
		type locatorAlias Locator
		return json.Marshal(locatorAlias(l))
	}
}

// ReadingProgress represents the recorded reading state for a (user, volume) pair (ADR-0018 S4).
type ReadingProgress struct {
	UserID           string    `json:"user_id"`
	VolumeID         string    `json:"volume_id"`
	Completed        bool      `json:"completed"`
	TotalProgression float64   `json:"total_progression"`
	Locator          Locator   `json:"locator"`
	Device           string    `json:"device,omitempty"`
	Source           string    `json:"source,omitempty"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// UpdateProgressRequest defines parameters for updating reading progress.
type UpdateProgressRequest struct {
	VolumeID            string  `json:"volume_id"`
	Completed           *bool   `json:"completed,omitempty"`
	TotalProgression    float64 `json:"total_progression"`
	TotalProgressionSet bool    `json:"-"`
	Locator             Locator `json:"locator"`
	Device              string  `json:"device,omitempty"`
	Source              string  `json:"source,omitempty"`
}

// SeriesProgressSummary holds authorized book counts and the continuous tracker watermark
// for a series (KOMGA-ADAPTER §6, ADR-0020 §5).
type SeriesProgressSummary struct {
	BooksCount                   int64   `json:"books_count"`
	BooksReadCount               int64   `json:"books_read_count"`
	BooksUnreadCount             int64   `json:"books_unread_count"`
	BooksInProgressCount         int64   `json:"books_in_progress_count"`
	LastReadContinuousNumberSort float64 `json:"last_read_continuous_number_sort"`
	MaxNumberSort                float64 `json:"max_number_sort"`
	// HasUnknownRangeVolumes indicates a mixed series containing volume-kind members
	// without known chapter coverage (ADR-0020 §5); exposed via adapter headers rather
	// than altering Komga's TachiyomiReadProgressV2Dto JSON body.
	HasUnknownRangeVolumes      bool `json:"-"`
	UnknownRangeUnrepresentable bool `json:"-"`
}

// ApplySeriesWatermarkRequest defines parameters for marking permitted books read through
// LastBookNumberSortRead in one atomic transaction (KOMGA-ADAPTER §6).
type ApplySeriesWatermarkRequest struct {
	SeriesID               string  `json:"series_id"`
	LastBookNumberSortRead float64 `json:"last_book_number_sort_read"`
	Source                 string  `json:"source,omitempty"`
	Device                 string  `json:"device,omitempty"`
}

// ReadingService defines use-cases for locator-based reading progress.
type ReadingService interface {
	GetProgress(ctx context.Context, principal *domain.Principal, volumeID string) (*ReadingProgress, error)
	UpdateProgress(ctx context.Context, principal *domain.Principal, req UpdateProgressRequest) (*ReadingProgress, error)
	MarkAsRead(ctx context.Context, principal *domain.Principal, volumeID string) (*ReadingProgress, error)
	MarkAsUnread(ctx context.Context, principal *domain.Principal, volumeID string) error
	MarkAsUnreadWithSource(ctx context.Context, principal *domain.Principal, volumeID, source string) error
	GetSeriesProgressSummary(ctx context.Context, principal *domain.Principal, seriesID string) (*SeriesProgressSummary, error)
	ApplySeriesWatermark(ctx context.Context, principal *domain.Principal, req ApplySeriesWatermarkRequest) error
}
