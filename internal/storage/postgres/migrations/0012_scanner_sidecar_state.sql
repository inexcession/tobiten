-- 0012_scanner_sidecar_state.sql: Scanner-owned internal sidecar observation and
-- per-target derived field ownership provenance (M2-T15.2).
-- Forward-only additive migration; never exposed in protocol DTOs.

CREATE TABLE scanner_asset_sidecar_state (
    asset_id          TEXT PRIMARY KEY REFERENCES media_assets(id) ON DELETE CASCADE,
    version           INT NOT NULL DEFAULT 1 CHECK (version >= 1),
    target_series_ids TEXT[] NOT NULL DEFAULT '{}',
    state             JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(state) = 'object'),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_scanner_asset_sidecar_target_series
    ON scanner_asset_sidecar_state USING GIN (target_series_ids);

CREATE TABLE scanner_series_metadata_ownership (
    series_id  TEXT PRIMARY KEY REFERENCES series(id) ON DELETE CASCADE,
    version    INT NOT NULL DEFAULT 1 CHECK (version >= 1),
    state      JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(state) = 'object'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE scanner_volume_metadata_ownership (
    volume_id  TEXT PRIMARY KEY REFERENCES volumes(id) ON DELETE CASCADE,
    version    INT NOT NULL DEFAULT 1 CHECK (version >= 1),
    state      JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(state) = 'object'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
