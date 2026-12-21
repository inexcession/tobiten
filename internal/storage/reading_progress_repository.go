package storage

import (
	"context"

	"github.com/inexcession/tobiten/internal/domain"
)

// ReadingProgressRepository defines transactional persistence operations for per-user
// reading progress rows (ADR-0018 S4).
type ReadingProgressRepository interface {
	// AcquireUserSeriesProgressLock acquires a transaction-scoped advisory lock on
	// (userID, seriesID) so concurrent progress/watermark updates serialize cleanly.
	AcquireUserSeriesProgressLock(ctx context.Context, userID, seriesID string) error

	// AcquireUserVolumeProgressLock acquires a transaction-scoped advisory lock on
	// (userID, volumeID) so concurrent per-book and series watermark updates serialize
	// cleanly even when a rescan moves the volume between primary series.
	AcquireUserVolumeProgressLock(ctx context.Context, userID, volumeID string) error

	// UpsertReadingProgress validates and inserts or updates progress keyed by
	// (UserID, VolumeID), updating *progress with the persisted row.
	UpsertReadingProgress(ctx context.Context, progress *domain.ReadingProgress) error

	// DeleteReadingProgress deletes the progress row keyed by (userID, volumeID),
	// returning true if a row was deleted.
	DeleteReadingProgress(ctx context.Context, userID, volumeID string) (bool, error)
}
