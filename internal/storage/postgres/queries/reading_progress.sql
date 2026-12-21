-- name: AcquireUserSeriesProgressLock :exec
SELECT pg_advisory_xact_lock(
    1380995154,
    hashtext(sqlc.arg(progress_key)::text)
);

-- name: AcquireUserVolumeProgressLock :exec
SELECT pg_advisory_xact_lock(
    1380995155,
    hashtext(sqlc.arg(volume_key)::text)
);

-- name: UpsertReadingProgress :one
INSERT INTO reading_progress (
    user_id,
    volume_id,
    locator,
    total_progression,
    device,
    source,
    completed,
    updated_at
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8
)
ON CONFLICT (user_id, volume_id) DO UPDATE SET
    locator = EXCLUDED.locator,
    total_progression = EXCLUDED.total_progression,
    device = EXCLUDED.device,
    source = EXCLUDED.source,
    completed = EXCLUDED.completed,
    updated_at = EXCLUDED.updated_at
RETURNING user_id, volume_id, locator, total_progression, device, source, completed, updated_at;

-- name: DeleteReadingProgress :execrows
DELETE FROM reading_progress
WHERE user_id = $1 AND volume_id = $2;
