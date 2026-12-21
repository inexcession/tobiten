package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ storage.ReadingProgressRepository = (*ReadingProgressRepository)(nil)

// ReadingProgressRepository implements storage.ReadingProgressRepository backed by PostgreSQL and sqlc.
type ReadingProgressRepository struct {
	q     *Queries
	tx    TxBeginner
	scope *txScope
}

// NewReadingProgressRepository creates a new ReadingProgressRepository using the provided database handle.
func NewReadingProgressRepository(db DBTX) *ReadingProgressRepository {
	beginner, scope := extractTxSupport(db)
	return &ReadingProgressRepository{q: New(db), tx: beginner, scope: scope}
}

// AcquireUserSeriesProgressLock acquires a transaction-scoped advisory lock on
// (userID, seriesID) so concurrent progress/watermark updates serialize cleanly.
func (r *ReadingProgressRepository) AcquireUserSeriesProgressLock(ctx context.Context, userID, seriesID string) error {
	if r == nil || r.q == nil {
		return errors.New("reading progress repository is not initialized")
	}
	if r.scope == nil {
		return storage.ErrTransactionRequired
	}
	if strings.TrimSpace(userID) == "" {
		return domain.ErrEmptyUserID
	}
	if strings.TrimSpace(seriesID) == "" {
		return domain.ErrEmptySeriesID
	}
	key := userID + ":" + seriesID
	return mapPgError(r.q.AcquireUserSeriesProgressLock(ctx, key))
}

// UpsertReadingProgress validates and inserts or updates progress keyed by
// (UserID, VolumeID), updating *progress with the persisted row.
func (r *ReadingProgressRepository) UpsertReadingProgress(ctx context.Context, progress *domain.ReadingProgress) error {
	if r == nil || r.q == nil {
		return errors.New("reading progress repository is not initialized")
	}
	if progress == nil {
		return errors.New("reading progress cannot be nil")
	}
	if err := progress.Validate(); err != nil {
		return err
	}
	locatorJSON, err := json.Marshal(progress.Locator)
	if err != nil {
		return fmt.Errorf("encoding reading_progress locator: %w", err)
	}
	updatedAt := progress.UpdatedAt.UTC()
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	row, err := r.q.UpsertReadingProgress(ctx, UpsertReadingProgressParams{
		UserID:           progress.UserID,
		VolumeID:         progress.VolumeID,
		Locator:          locatorJSON,
		TotalProgression: float32(progress.TotalProgression),
		Device:           progress.Device,
		Source:           progress.Source,
		Completed:        progress.Completed,
		UpdatedAt:        updatedAt,
	})
	if err != nil {
		return mapPgError(err)
	}
	out := domain.ReadingProgress{
		UserID:           row.UserID,
		VolumeID:         row.VolumeID,
		TotalProgression: float64(row.TotalProgression),
		Device:           row.Device,
		Source:           row.Source,
		Completed:        row.Completed,
		UpdatedAt:        row.UpdatedAt,
	}
	if len(row.Locator) > 0 && string(row.Locator) != "null" {
		if err := json.Unmarshal(row.Locator, &out.Locator); err != nil {
			return fmt.Errorf("decoding reading_progress locator: %w", err)
		}
	}
	*progress = out
	return nil
}
