-- name: CreateSeries :one
INSERT INTO series (
    id,
    library_id,
    title,
    title_sort,
    reading_kana,
    language,
    original_title,
    romaji_title,
    franchise,
    edition_name,
    publisher,
    imprint,
    status,
    summary,
    age_rating,
    genres,
    tags,
    cover_policy,
    cover_volume_id,
    cover_image_digest,
    locked_fields,
    external_ids,
    total_volumes,
    release_year,
    created_at,
    updated_at,
    resolver_key,
    resolver_key_hash,
    title_key,
    title_sort_key
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
    $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30
)
RETURNING id, library_id, title, title_sort, language, original_title, romaji_title,
          franchise, edition_name, publisher, imprint, status, summary, age_rating,
          genres, tags, cover_policy, cover_volume_id, cover_image_digest,
          locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
          resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key;

-- name: FindOrInsertSeriesByResolverKey :one
INSERT INTO series (
    id,
    library_id,
    title,
    title_sort,
    reading_kana,
    language,
    original_title,
    romaji_title,
    franchise,
    edition_name,
    publisher,
    imprint,
    status,
    summary,
    age_rating,
    genres,
    tags,
    cover_policy,
    cover_volume_id,
    cover_image_digest,
    locked_fields,
    external_ids,
    total_volumes,
    release_year,
    created_at,
    updated_at,
    resolver_key,
    resolver_key_hash,
    title_key,
    title_sort_key
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
    $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30
)
ON CONFLICT (library_id, resolver_key_hash) WHERE resolver_key_hash IS NOT NULL DO NOTHING
RETURNING id, library_id, title, title_sort, language, original_title, romaji_title,
          franchise, edition_name, publisher, imprint, status, summary, age_rating,
          genres, tags, cover_policy, cover_volume_id, cover_image_digest,
          locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
          resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key;

-- name: AcquireSeriesVariantLock :exec
SELECT pg_advisory_xact_lock(
    1414747724,
    hashtext(sqlc.arg(variant_key)::text)
);

-- name: AcquireLibrarySidecarLock :exec
SELECT pg_advisory_xact_lock(
    1414747726,
    hashtext(sqlc.arg(library_id)::text)
);

-- name: AcquireLibrarySidecarLockShared :exec
SELECT pg_advisory_xact_lock_shared(
    1414747726,
    hashtext(sqlc.arg(library_id)::text)
);

-- name: GetSeriesByIDForWrite :one
SELECT id, library_id, title, title_sort, language, original_title, romaji_title,
       franchise, edition_name, publisher, imprint, status, summary, age_rating,
       genres, tags, cover_policy, cover_volume_id, cover_image_digest,
       locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
       resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key
FROM series
WHERE id = $1;

-- name: GetSeriesByIDForWriteForUpdate :one
SELECT id, library_id, title, title_sort, language, original_title, romaji_title,
       franchise, edition_name, publisher, imprint, status, summary, age_rating,
       genres, tags, cover_policy, cover_volume_id, cover_image_digest,
       locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
       resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key
FROM series
WHERE id = $1
FOR UPDATE;

-- name: GetSeriesByResolverKey :one
SELECT id, library_id, title, title_sort, language, original_title, romaji_title,
       franchise, edition_name, publisher, imprint, status, summary, age_rating,
       genres, tags, cover_policy, cover_volume_id, cover_image_digest,
       locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
       resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key
FROM series
WHERE library_id = $1
  AND resolver_key_hash = $2;

-- name: UpdateSeries :one
UPDATE series
SET library_id = $2,
    title = $3,
    title_sort = $4,
    reading_kana = $5,
    language = $6,
    original_title = $7,
    romaji_title = $8,
    franchise = $9,
    edition_name = $10,
    publisher = $11,
    imprint = $12,
    status = $13,
    summary = $14,
    age_rating = $15,
    genres = $16,
    tags = $17,
    cover_policy = $18,
    cover_volume_id = $19,
    cover_image_digest = $20,
    locked_fields = $21,
    external_ids = $22,
    total_volumes = $23,
    release_year = $24,
    updated_at = $25,
    resolver_key = $26,
    resolver_key_hash = $27,
    title_key = $28,
    title_sort_key = $29
WHERE id = $1
RETURNING id, library_id, title, title_sort, language, original_title, romaji_title,
          franchise, edition_name, publisher, imprint, status, summary, age_rating,
          genres, tags, cover_policy, cover_volume_id, cover_image_digest,
          locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
          resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key;

-- name: UpdateSeriesMetadata :one
UPDATE series
SET title = $2,
    title_sort = $3,
    reading_kana = $4,
    language = $5,
    original_title = $6,
    romaji_title = $7,
    franchise = $8,
    edition_name = $9,
    publisher = $10,
    imprint = $11,
    status = $12,
    summary = $13,
    age_rating = $14,
    genres = $15,
    tags = $16,
    cover_policy = $17,
    cover_image_digest = $18,
    locked_fields = $19,
    external_ids = $20,
    total_volumes = $21,
    release_year = $22,
    updated_at = $23,
    resolver_key = $24,
    resolver_key_hash = $25,
    title_key = $26,
    title_sort_key = $27
WHERE id = $1
RETURNING id, library_id, title, title_sort, language, original_title, romaji_title,
          franchise, edition_name, publisher, imprint, status, summary, age_rating,
          genres, tags, cover_policy, cover_volume_id, cover_image_digest,
          locked_fields, external_ids, total_volumes, release_year, created_at, updated_at,
          resolver_key, resolver_key_hash, reading_kana, title_key, title_sort_key;

-- name: CreateVolume :one
INSERT INTO volumes (
    id,
    library_id,
    kind,
    number,
    chapter_start,
    chapter_end,
    chapter_range_source,
    title,
    title_sort,
    summary,
    release_date,
    page_count,
    preferred_asset_id,
    external_ids,
    locked_fields,
    created_at,
    updated_at,
    title_key,
    title_sort_key
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19
)
RETURNING id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source,
          title, summary, release_date, page_count, preferred_asset_id, external_ids,
          locked_fields, created_at, updated_at, title_sort, title_key, title_sort_key;

-- name: GetVolumeByIDForWrite :one
SELECT id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source,
       title, summary, release_date, page_count, preferred_asset_id, external_ids,
       locked_fields, created_at, updated_at, title_sort, title_key, title_sort_key
FROM volumes
WHERE id = $1;

-- name: GetVolumeByIDForWriteForUpdate :one
SELECT id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source,
       title, summary, release_date, page_count, preferred_asset_id, external_ids,
       locked_fields, created_at, updated_at, title_sort, title_key, title_sort_key
FROM volumes
WHERE id = $1
FOR UPDATE;

-- name: FindVolumesByPrimarySeriesKindNumberForUpdate :many
SELECT v.id
FROM volumes v
JOIN series_memberships sm ON sm.volume_id = v.id
WHERE sm.series_id = $1
  AND sm.is_primary = TRUE
  AND v.library_id = $2
  AND v.kind = $3
  AND v.number = $4
ORDER BY v.created_at ASC, v.id ASC
FOR UPDATE OF v;

-- name: GetVerifiedVolumesByPrimarySeriesKindNumberForUpdate :many
SELECT v.id, v.library_id, v.kind, v.number, v.chapter_start, v.chapter_end,
       v.chapter_range_source, v.title, v.summary, v.release_date, v.page_count,
       v.preferred_asset_id, v.external_ids, v.locked_fields, v.created_at, v.updated_at,
       v.title_sort, v.title_key, v.title_sort_key
FROM volumes v
JOIN series_memberships sm ON sm.volume_id = v.id
WHERE v.id = ANY(sqlc.arg(volume_ids)::text[])
  AND sm.series_id = $1
  AND sm.is_primary = TRUE
  AND v.library_id = $2
  AND v.kind = $3
  AND v.number = $4
ORDER BY v.created_at ASC, v.id ASC
FOR UPDATE OF v, sm;

-- name: UpdateVolume :one
UPDATE volumes
SET library_id = $2,
    kind = $3,
    number = $4,
    chapter_start = $5,
    chapter_end = $6,
    chapter_range_source = $7,
    title = $8,
    title_sort = $9,
    summary = $10,
    release_date = $11,
    page_count = $12,
    preferred_asset_id = $13,
    external_ids = $14,
    locked_fields = $15,
    updated_at = $16,
    title_key = $17,
    title_sort_key = $18
WHERE id = $1
RETURNING id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source,
          title, summary, release_date, page_count, preferred_asset_id, external_ids,
          locked_fields, created_at, updated_at, title_sort, title_key, title_sort_key;

-- name: CreateMediaAsset :one
INSERT INTO media_assets (
    id,
    volume_id,
    library_root_id,
    rel_path_bytes,
    rel_path_display,
    rel_path_match,
    file_size,
    file_mtime,
    format,
    page_count,
    cover_page_index,
    suppressed_pages,
    diagnostics,
    missing_since,
    retired_at,
    created_at,
    updated_at
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17
)
RETURNING id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match,
          file_size, file_mtime, format, page_count, cover_page_index, suppressed_pages,
          diagnostics, missing_since, retired_at, created_at, updated_at;

-- name: GetMediaAssetWithDigestsByIDForWrite :many
SELECT sqlc.embed(a),
       d.kind AS digest_kind,
       d.value AS digest_value,
       d.is_current AS digest_is_current,
       d.reason AS digest_reason,
       d.recorded_at AS digest_recorded_at
FROM media_assets a
LEFT JOIN asset_digests d ON d.asset_id = a.id
WHERE a.id = $1
ORDER BY d.kind ASC, d.is_current DESC, d.recorded_at DESC, d.value ASC;

-- name: LockMediaAssetForUpdate :one
SELECT id
FROM media_assets
WHERE id = $1
FOR UPDATE;

-- name: UpdateMediaAsset :one
UPDATE media_assets
SET volume_id = $2,
    library_root_id = $3,
    rel_path_bytes = $4,
    rel_path_display = $5,
    rel_path_match = $6,
    file_size = $7,
    file_mtime = $8,
    format = $9,
    page_count = $10,
    cover_page_index = $11,
    suppressed_pages = $12,
    diagnostics = $13,
    missing_since = $14,
    retired_at = $15,
    updated_at = $16
WHERE id = $1
RETURNING id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match,
          file_size, file_mtime, format, page_count, cover_page_index, suppressed_pages,
          diagnostics, missing_since, retired_at, created_at, updated_at;

-- name: UpdateMediaAssetLocation :one
UPDATE media_assets
SET library_root_id = $2,
    rel_path_bytes = $3,
    rel_path_display = $4,
    rel_path_match = $5,
    diagnostics = CASE
        WHEN sqlc.arg(invalid_utf8_path)::boolean THEN jsonb_set(diagnostics, '{invalid_utf8_path}', 'true'::jsonb, true)
        ELSE diagnostics - 'invalid_utf8_path'
    END,
    updated_at = $6
WHERE id = $1
RETURNING id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match,
          file_size, file_mtime, format, page_count, cover_page_index, suppressed_pages,
          diagnostics, missing_since, retired_at, created_at, updated_at;

-- name: UpdateMediaAssetContent :one
UPDATE media_assets
SET file_size = $2,
    file_mtime = $3,
    format = $4,
    page_count = $5,
    cover_page_index = $6,
    suppressed_pages = $7,
    diagnostics = $8,
    updated_at = $9
WHERE id = $1
RETURNING id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match,
          file_size, file_mtime, format, page_count, cover_page_index, suppressed_pages,
          diagnostics, missing_since, retired_at, created_at, updated_at;

-- name: ListMediaAssetsWithCurrentDigestsByRoot :many
SELECT sqlc.embed(a),
       d.kind AS digest_kind,
       d.value AS digest_value,
       d.is_current AS digest_is_current,
       d.reason AS digest_reason,
       d.recorded_at AS digest_recorded_at
FROM media_assets a
LEFT JOIN asset_digests d ON d.asset_id = a.id AND d.is_current = TRUE
WHERE a.library_root_id = $1
ORDER BY a.rel_path_bytes ASC, a.id ASC, d.kind ASC;

-- name: ListMediaAssetsWithAllDigestsByLibrary :many
SELECT sqlc.embed(a),
       d.kind AS digest_kind,
       d.value AS digest_value,
       d.is_current AS digest_is_current,
       d.reason AS digest_reason,
       d.recorded_at AS digest_recorded_at
FROM media_assets a
JOIN library_roots r ON r.id = a.library_root_id
LEFT JOIN asset_digests d ON d.asset_id = a.id
WHERE r.library_id = $1
ORDER BY a.created_at ASC, a.id ASC, d.kind ASC, d.is_current DESC, d.recorded_at DESC, d.value ASC;

-- name: InsertAssetDigest :one
INSERT INTO asset_digests (
    asset_id,
    kind,
    value,
    is_current,
    reason,
    recorded_at
)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING asset_id, kind, value, is_current, reason, recorded_at;

-- name: DemoteCurrentAssetDigests :exec
UPDATE asset_digests
SET is_current = FALSE
WHERE asset_id = $1
  AND kind = $2
  AND is_current = TRUE;

-- name: UpsertCurrentAssetDigest :one
INSERT INTO asset_digests (
    asset_id,
    kind,
    value,
    is_current,
    reason,
    recorded_at
)
VALUES ($1, $2, $3, TRUE, $4, $5)
ON CONFLICT (asset_id, kind, value) DO UPDATE
SET is_current = TRUE,
    reason = EXCLUDED.reason,
    recorded_at = EXCLUDED.recorded_at
RETURNING asset_id, kind, value, is_current, reason, recorded_at;

-- name: FindMediaAssetsWithDigestsByDigestInLibrary :many
SELECT sqlc.embed(a),
       d.kind AS digest_kind,
       d.value AS digest_value,
       d.is_current AS digest_is_current,
       d.reason AS digest_reason,
       d.recorded_at AS digest_recorded_at
FROM media_assets a
JOIN library_roots r ON r.id = a.library_root_id
LEFT JOIN asset_digests d ON d.asset_id = a.id
WHERE r.library_id = $1
  AND EXISTS (
      SELECT 1
      FROM asset_digests match_d
      WHERE match_d.asset_id = a.id
        AND match_d.kind = $2
        AND match_d.value = $3
  )
ORDER BY a.created_at ASC, a.id ASC, d.kind ASC, d.is_current DESC, d.recorded_at DESC, d.value ASC;

-- name: GetAssetSidecarState :one
SELECT asset_id, version, target_series_ids, state, updated_at
FROM scanner_asset_sidecar_state
WHERE asset_id = $1;

-- name: UpsertAssetSidecarState :one
INSERT INTO scanner_asset_sidecar_state (
    asset_id,
    version,
    target_series_ids,
    state,
    updated_at
)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (asset_id) DO UPDATE
SET version = EXCLUDED.version,
    target_series_ids = EXCLUDED.target_series_ids,
    state = EXCLUDED.state,
    updated_at = EXCLUDED.updated_at
RETURNING asset_id, version, target_series_ids, state, updated_at;

-- name: DeleteAssetSidecarState :exec
DELETE FROM scanner_asset_sidecar_state
WHERE asset_id = $1;

-- name: ListAssetSidecarStatesByLibrary :many
SELECT s.asset_id, s.version, s.target_series_ids, s.state, s.updated_at
FROM scanner_asset_sidecar_state s
JOIN media_assets a ON a.id = s.asset_id
JOIN library_roots r ON r.id = a.library_root_id
WHERE r.library_id = $1
ORDER BY s.asset_id ASC;

-- name: ListAssetSidecarStatesByVolume :many
SELECT sqlc.embed(a),
       s.asset_id AS state_asset_id,
       s.version AS state_version,
       s.target_series_ids AS state_target_series_ids,
       s.state AS state_json,
       s.updated_at AS state_updated_at
FROM media_assets a
LEFT JOIN scanner_asset_sidecar_state s ON s.asset_id = a.id
WHERE a.volume_id = $1
ORDER BY a.library_root_id ASC, a.rel_path_bytes ASC, a.id ASC;

-- name: ListAssetSidecarStatesByTargetSeries :many
SELECT sqlc.embed(a),
       s.asset_id AS state_asset_id,
       s.version AS state_version,
       s.target_series_ids AS state_target_series_ids,
       s.state AS state_json,
       s.updated_at AS state_updated_at
FROM media_assets a
LEFT JOIN scanner_asset_sidecar_state s ON s.asset_id = a.id
WHERE s.target_series_ids @> ARRAY[sqlc.arg(series_id)::text]
   OR EXISTS (
       SELECT 1
       FROM series_memberships sm
       WHERE sm.volume_id = a.volume_id
         AND sm.series_id = sqlc.arg(series_id)::text
         AND sm.is_primary = TRUE
   )
ORDER BY a.library_root_id ASC, a.rel_path_bytes ASC, a.id ASC;

-- name: ListAssetSeriesContextByLibraryRoot :many
SELECT a.id AS asset_id,
       a.library_root_id,
       a.rel_path_bytes,
       a.format,
       sm.series_id AS primary_series_id,
       ser.title AS primary_series_title,
       s.state AS sidecar_state_json
FROM media_assets a
LEFT JOIN series_memberships sm ON sm.volume_id = a.volume_id AND sm.is_primary = TRUE
LEFT JOIN series ser ON ser.id = sm.series_id
LEFT JOIN scanner_asset_sidecar_state s ON s.asset_id = a.id
WHERE a.library_root_id = $1
  AND a.missing_since IS NULL
ORDER BY a.rel_path_bytes ASC, a.id ASC;

-- name: ListAssetSeriesContextByLibraryRootDir :many
SELECT a.id AS asset_id,
       a.library_root_id,
       a.rel_path_bytes,
       a.format,
       sm.series_id AS primary_series_id,
       ser.title AS primary_series_title,
       s.state AS sidecar_state_json
FROM media_assets a
LEFT JOIN series_memberships sm ON sm.volume_id = a.volume_id AND sm.is_primary = TRUE
LEFT JOIN series ser ON ser.id = sm.series_id
LEFT JOIN scanner_asset_sidecar_state s ON s.asset_id = a.id
WHERE a.library_root_id = $1
  AND a.missing_since IS NULL
  AND (
      (octet_length(sqlc.arg(dir_prefix)::bytea) = 0 AND position(decode('2f', 'hex') IN a.rel_path_bytes) = 0)
      OR (
          octet_length(sqlc.arg(dir_prefix)::bytea) > 0
          AND position(sqlc.arg(dir_prefix)::bytea IN a.rel_path_bytes) = 1
          AND position(decode('2f', 'hex') IN substr(a.rel_path_bytes, octet_length(sqlc.arg(dir_prefix)::bytea) + 1)) = 0
      )
  )
ORDER BY a.rel_path_bytes ASC, a.id ASC;

-- name: GetSeriesMetadataOwnershipForUpdate :one
SELECT series_id, version, state, updated_at
FROM scanner_series_metadata_ownership
WHERE series_id = $1
FOR UPDATE;

-- name: UpsertSeriesMetadataOwnership :one
INSERT INTO scanner_series_metadata_ownership (
    series_id,
    version,
    state,
    updated_at
)
VALUES ($1, $2, $3, $4)
ON CONFLICT (series_id) DO UPDATE
SET version = EXCLUDED.version,
    state = EXCLUDED.state,
    updated_at = EXCLUDED.updated_at
RETURNING series_id, version, state, updated_at;

-- name: DeleteSeriesMetadataOwnership :exec
DELETE FROM scanner_series_metadata_ownership
WHERE series_id = $1;

-- name: GetVolumeMetadataOwnershipForUpdate :one
SELECT volume_id, version, state, updated_at
FROM scanner_volume_metadata_ownership
WHERE volume_id = $1
FOR UPDATE;

-- name: UpsertVolumeMetadataOwnership :one
INSERT INTO scanner_volume_metadata_ownership (
    volume_id,
    version,
    state,
    updated_at
)
VALUES ($1, $2, $3, $4)
ON CONFLICT (volume_id) DO UPDATE
SET version = EXCLUDED.version,
    state = EXCLUDED.state,
    updated_at = EXCLUDED.updated_at
RETURNING volume_id, version, state, updated_at;

-- name: DeleteVolumeMetadataOwnership :exec
DELETE FROM scanner_volume_metadata_ownership
WHERE volume_id = $1;
