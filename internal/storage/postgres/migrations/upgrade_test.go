package migrations_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/inexcession/tobiten/internal/testdb"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestUpgradeSeeds_MigrateToHead(t *testing.T) {
	seeds, err := migrations.ListSeeds(migrations.SeedsFS, "testdata/seeds")
	if err != nil {
		t.Fatalf("failed to list seeds: %v", err)
	}
	if len(seeds) == 0 {
		t.Fatal("expected at least one seed fixture in testdata/seeds, found none")
	}

	for _, seedPath := range seeds {
		seedName := filepath.Base(seedPath)
		seedVersion, err := strconv.Atoi(strings.TrimSuffix(seedName, ".sql"))
		if err != nil {
			t.Fatalf("parsing seed version from %q: %v", seedName, err)
		}
		t.Run(seedName, func(t *testing.T) {
			runUpgradeSeedCase(t, seedName, seedVersion, func(ctx context.Context, db *testdb.TestDB) {
				if err := migrations.RestoreSeedFS(ctx, db, migrations.SeedsFS, seedPath); err != nil {
					t.Fatalf("failed to restore seed %q: %v", seedPath, err)
				}
			})
		})
	}

	t.Run("0009_derived", func(t *testing.T) {
		runUpgradeSeedCase(t, "0009_derived", 9, func(ctx context.Context, db *testdb.TestDB) {
			if err := migrations.RestoreSeedFS(ctx, db, migrations.SeedsFS, "testdata/seeds/0007.sql"); err != nil {
				t.Fatalf("failed to restore 0007 baseline seed: %v", err)
			}
			coreMigrations, err := migrations.Collect(migrations.CoreFS)
			if err != nil {
				t.Fatalf("collecting core migrations: %v", err)
			}
			var migsUpTo9 []migrations.Migration
			for _, m := range coreMigrations {
				if m.Version <= 9 {
					migsUpTo9 = append(migsUpTo9, m)
				}
			}
			if len(migsUpTo9) != 9 {
				t.Fatalf("expected 9 migrations up to version 9, got %d", len(migsUpTo9))
			}
			if err := migrations.Run(ctx, db, migsUpTo9); err != nil {
				t.Fatalf("applying migrations 0008..0009: %v", err)
			}
			if _, err := db.Exec(ctx, sampleCatalogue0009DataSQL); err != nil {
				t.Fatalf("inserting sample catalogue 0009 seed rows: %v", err)
			}
		})
	})

	t.Run("0012_derived", func(t *testing.T) {
		runUpgrade0012To0013Case(t)
	})
}

func runUpgrade0012To0013Case(t *testing.T) {
	t.Helper()
	db := testdb.New(t)
	ctx := context.Background()

	if err := migrations.RestoreSeedFS(ctx, db, migrations.SeedsFS, "testdata/seeds/0007.sql"); err != nil {
		t.Fatalf("restore 0007 seed: %v", err)
	}
	coreMigrations, err := migrations.Collect(migrations.CoreFS)
	if err != nil {
		t.Fatalf("collect migrations: %v", err)
	}
	var upTo12 []migrations.Migration
	for _, m := range coreMigrations {
		if m.Version <= 12 {
			upTo12 = append(upTo12, m)
		}
	}
	if len(upTo12) != 12 {
		t.Fatalf("expected 12 migrations up to 0012, got %d", len(upTo12))
	}
	if err := migrations.Run(ctx, db, upTo12); err != nil {
		t.Fatalf("apply migrations 0008..0012: %v", err)
	}

	if _, err := db.Exec(ctx, `
		INSERT INTO series (id, library_id, title, title_sort, language, romaji_title, original_title, status, locked_fields, created_at, updated_at) VALUES
			('s12-en', '019318a0-0000-7000-8000-000000000080', 'The Witcher Vol 10', 'The Witcher Vol 10', 'en', NULL, NULL, 'ONGOING', '{}'::jsonb, '2026-12-01 00:00:00+00', '2026-12-02 00:00:00+00'),
			('s12-ja', '019318a0-0000-7000-8000-000000000080', 'Attack on Titan', 'Attack on Titan', 'ja', 'Shingeki no Kyojin', '進撃の巨人', 'ONGOING', '{}'::jsonb, '2026-12-01 00:00:00+00', '2026-12-03 00:00:00+00'),
			('s12-lock', '019318a0-0000-7000-8000-000000000080', 'The Locked Series', '  Manual Exact  ', 'en', NULL, NULL, 'ONGOING', '{"title_sort": true}'::jsonb, '2026-12-01 00:00:00+00', '2026-12-04 00:00:00+00'),
			('s12-wild', '019318a0-0000-7000-8000-000000000080', 'Der Wild Locked', '  Wild Exact  ', 'de', NULL, NULL, 'ONGOING', '{"*": true}'::jsonb, '2026-12-01 00:00:00+00', '2026-12-05 00:00:00+00');
		INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
			('v12-num', '019318a0-0000-7000-8000-000000000080', 'VOLUME', 1, 'Issue 10.05', 24, '2026-12-01 00:00:00+00', '2026-12-06 00:00:00+00'),
			('v12-null', '019318a0-0000-7000-8000-000000000080', 'VOLUME', 2, NULL, 20, '2026-12-01 00:00:00+00', '2026-12-07 00:00:00+00');
		INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count, created_at, updated_at) VALUES
			('a12-opf', 'v12-num', '019318a0-0000-7000-8000-000000000085', convert_to('book.opf.cbz', 'UTF8'), 'book.opf.cbz', 'book.opf.cbz', 100, 'CBZ', 24, '2026-12-01 00:00:00+00', '2026-12-06 00:00:00+00');
		INSERT INTO scanner_asset_sidecar_state (asset_id, version, target_series_ids, state, updated_at) VALUES
			('a12-opf', 1, ARRAY['s12-en'], '{"version":1,"sources":{"opf_base":{"slot":"opf_base","kind":"opf_base","rel_path_hex":"626f6f6b2e6f7066","status":"present","last_good":{"source":"opf","series":{},"volume":{"title":"Issue 10.05","title_sort":"10.05, Issue"}}}}}', '2026-12-06 00:00:00+00');
		INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at) VALUES
			('019318a0-0000-7000-8000-000000000011', 'v12-num', '{"type":"page","page":5,"page_count":24}'::jsonb, 0.25, 'KOMGA', FALSE, '2026-12-06 00:00:00+00');
	`); err != nil {
		t.Fatalf("seed 0012 rows: %v", err)
	}

	eventsBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events`)

	// Upgrade 0012 -> HEAD (0013).
	if err := migrations.RunFS(ctx, db, migrations.CoreFS); err != nil {
		t.Fatalf("upgrade 0012 -> head failed: %v", err)
	}

	if eventsAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events`); eventsAfter != eventsBefore {
		t.Fatalf("upgrade emitted synthetic events: before=%d after=%d", eventsBefore, eventsAfter)
	}

	// Verify unlocked rows regenerated, locked manual rows preserved byte-exact, timestamps unchanged.
	for _, tc := range []struct {
		id          string
		wantSort    string
		wantTitle   string
		wantUpdated string
	}{
		{"s12-en", "witcher vol 10", "The Witcher Vol 10", "2026-12-02 00:00:00+00"},
		{"s12-ja", "shingeki no kyojin", "Attack on Titan", "2026-12-03 00:00:00+00"},
		{"s12-lock", "  Manual Exact  ", "The Locked Series", "2026-12-04 00:00:00+00"},
		{"s12-wild", "  Wild Exact  ", "Der Wild Locked", "2026-12-05 00:00:00+00"},
	} {
		var gotSort string
		var gotTitleKey, gotSortKey []byte
		var gotUpdated time.Time
		if err := db.QueryRow(ctx, `SELECT title_sort, title_key, title_sort_key, updated_at FROM series WHERE id = $1`, tc.id).Scan(&gotSort, &gotTitleKey, &gotSortKey, &gotUpdated); err != nil {
			t.Fatalf("read %s: %v", tc.id, err)
		}
		if gotSort != tc.wantSort {
			t.Errorf("%s title_sort = %q, want %q", tc.id, gotSort, tc.wantSort)
		}
		if wantTK := sortkey.NaturalKey(tc.wantTitle); string(gotTitleKey) != string(wantTK) {
			t.Errorf("%s title_key mismatch", tc.id)
		}
		if wantSK := sortkey.NaturalKey(tc.wantSort); string(gotSortKey) != string(wantSK) {
			t.Errorf("%s title_sort_key mismatch", tc.id)
		}
		wantUpd, _ := time.Parse("2006-01-02 15:04:05-07", tc.wantUpdated)
		if !gotUpdated.Equal(wantUpd) {
			t.Errorf("%s updated_at mutated: got %s want %s", tc.id, gotUpdated, wantUpd)
		}
	}

	// Volumes backfilled with timestamps preserved; reading_progress and 0012 v1 sidecar state intact.
	var vNumKey, vNumSortKey, vNullKey []byte
	var vNumUpd time.Time
	if err := db.QueryRow(ctx, `SELECT title_key, title_sort_key, updated_at FROM volumes WHERE id = 'v12-num'`).Scan(&vNumKey, &vNumSortKey, &vNumUpd); err != nil {
		t.Fatal(err)
	}
	if want := sortkey.NaturalKey("Issue 10.05"); string(vNumKey) != string(want) || string(vNumSortKey) != string(want) {
		t.Fatalf("v12-num keys mismatch")
	}
	if wantUpd, _ := time.Parse("2006-01-02 15:04:05-07", "2026-12-06 00:00:00+00"); !vNumUpd.Equal(wantUpd) {
		t.Fatalf("v12-num updated_at mutated: %s", vNumUpd)
	}
	if err := db.QueryRow(ctx, `SELECT title_key FROM volumes WHERE id = 'v12-null'`).Scan(&vNullKey); err != nil || len(vNullKey) != 0 {
		t.Fatalf("v12-null title_key = %x err=%v, want empty", vNullKey, err)
	}
	if ver := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = 'a12-opf'`); ver != 1 {
		t.Fatalf("0012 v1 sidecar state version mutated during upgrade: %d", ver)
	}
	if cnt := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM reading_progress WHERE volume_id = 'v12-num'`); cnt != 1 {
		t.Fatalf("reading_progress lost during upgrade: %d", cnt)
	}
}

const sampleCatalogue0009DataSQL = `
-- 16. 0009-seeded keyed series and its references (volumes, memberships, assets, credits, item_labels)
INSERT INTO series (id, library_id, title, title_sort, status, created_at, updated_at, resolver_key) VALUES
    ('019318a0-0000-7000-8000-000000000094', '019318a0-0000-7000-8000-000000000080', 'Dorohedoro', 'Dorohedoro', 'COMPLETED', '2026-11-11 10:00:00+00', '2026-11-11 10:00:00+00', 'title:run=2018:dorohedoro');

INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
    ('019318a0-0000-7000-8000-000000000095', '019318a0-0000-7000-8000-000000000080', 'VOLUME', 1, 'Dorohedoro v01', 192, '2026-11-11 10:00:00+00', '2026-11-11 10:00:00+00');

INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position, source, locked_fields) VALUES
    ('019318a0-0000-7000-8000-000000000095', '019318a0-0000-7000-8000-000000000094', true, 'SERIES', 1, 'RESOLVER', '{}'::jsonb);

INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count, created_at, updated_at) VALUES
    ('019318a0-0000-7000-8000-000000000099', '019318a0-0000-7000-8000-000000000095', '019318a0-0000-7000-8000-000000000085', '\x446f726f6865646f726f207630312e63627a', 'Dorohedoro v01.cbz', 'Dorohedoro v01.cbz', 2097152, 'CBZ', 192, '2026-11-11 10:00:00+00', '2026-11-11 10:00:00+00');

INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
    ('019318a0-0000-7000-8000-000000000099', 'XXH3_64_PARTIAL', 'fedcba9876543210', true, 'SCAN', '2026-11-11 10:00:00+00');

INSERT INTO credits (id, person_id, series_id, volume_id, role, position, locked_fields) VALUES
    ('019318a0-0000-7000-8000-000000000205', '019318a0-0000-7000-8000-000000000101', '019318a0-0000-7000-8000-000000000094', NULL, 'ARTIST', 0, '{}'::jsonb);

INSERT INTO item_labels (label_id, item_type, item_id) VALUES
    ('019318a0-0000-7000-8000-000000000033', 'SERIES', '019318a0-0000-7000-8000-000000000094');
`

func runUpgradeSeedCase(
	t *testing.T,
	seedName string,
	seedVersion int,
	prepare func(ctx context.Context, db *testdb.TestDB),
) {
	t.Helper()
	db := testdb.New(t)
	ctx := context.Background()

	// 1. Restore the seed fixture (or derived baseline) into a fresh database.
	prepare(ctx, db)

	// 2. Verify all seeded tables at the seed's starting version.
	verifySeededData(ctx, t, db, seedVersion, seedVersion >= 9)
	switch {
	case seedVersion >= 9:
		verifySeededCatalogue0009Data(ctx, t, db, false)
	case seedVersion >= 7:
		verifySeededCatalogue0007Data(ctx, t, db, false)
	}

	// 3. Migrate the seeded database up to HEAD schema.
	if err := migrations.RunFS(ctx, db, migrations.CoreFS); err != nil {
		t.Fatalf("migrating seeded database %q to head failed: %v", seedName, err)
	}

	// 4. Verify all core migrations are marked applied and checksums match.
	applied, err := migrations.Applied(ctx, db)
	if err != nil {
		t.Fatalf("querying applied migrations after upgrade: %v", err)
	}
	coreMigrations, err := migrations.Collect(migrations.CoreFS)
	if err != nil {
		t.Fatalf("collecting core migrations: %v", err)
	}
	if len(applied) != len(coreMigrations) {
		t.Fatalf("expected %d applied migrations at head, got %d", len(coreMigrations), len(applied))
	}
	for i, core := range coreMigrations {
		app := applied[i]
		if app.Version != core.Version {
			t.Errorf("migration %d: expected version %d, got %d", i, core.Version, app.Version)
		}
		if app.Checksum != core.Checksum {
			t.Errorf("migration %d (%s): checksum mismatch: recorded %s, expected %s",
				core.Version, core.Name, app.Checksum, core.Checksum)
		}
	}

	// 5. Verify seeded data survived the migration to head intact.
	verifySeededData(ctx, t, db, len(coreMigrations), seedVersion >= 9)
	switch {
	case seedVersion >= 9:
		verifySeededCatalogue0009Data(ctx, t, db, true)
	case seedVersion >= 7:
		verifySeededCatalogue0007Data(ctx, t, db, true)
	}

	// 6. Verify catalogue tables from 0004_catalogue.sql exist after upgrading from 0001.
	for _, table := range []string{
		"libraries",
		"library_roots",
		"series",
		"volumes",
		"series_memberships",
		"people",
		"credits",
		"entities",
		"volume_entities",
		"media_assets",
		"asset_digests",
		"reading_progress",
	} {
		if !testdb.QueryVal[bool](ctx, t, db,
			"SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = $1)",
			table,
		) {
			t.Errorf("expected table %q to exist after migrating %s to head", table, seedName)
		}
	}

	// 7. Verify 0005_labels.sql built-in SERVER label seed and personal built-in backfill.
	var labelScope string
	var builtIn bool
	if err := db.QueryRow(ctx,
		`SELECT scope, built_in FROM labels WHERE id = $1 AND name = $2`,
		domain.LabelMarkedForDeletionID, domain.LabelMarkedForDeletion,
	).Scan(&labelScope, &builtIn); err != nil {
		t.Fatalf("verify marked_for_deletion seed after upgrade: %v", err)
	}
	if labelScope != string(domain.LabelScopeServer) || !builtIn {
		t.Fatalf("unexpected marked_for_deletion state after upgrade: scope=%q built_in=%v", labelScope, builtIn)
	}

	// Verify all seeded users (empty admin/bob and partial alice) have all 3 personal built-ins.
	seededUsers := []string{
		"019318a0-0000-7000-8000-000000000010", // admin
		"019318a0-0000-7000-8000-000000000011", // alice
		"019318a0-0000-7000-8000-000000000012", // bob
	}
	for _, uid := range seededUsers {
		for _, name := range domain.BuiltInUserLabelNames() {
			var (
				id         string
				lblBuiltIn bool
			)
			if err := db.QueryRow(ctx,
				`SELECT id, built_in FROM labels WHERE scope = 'USER' AND owner_id = $1 AND name = $2`,
				uid, name,
			).Scan(&id, &lblBuiltIn); err != nil {
				t.Fatalf("missing backfilled personal label %q for user %s: %v", name, uid, err)
			}
			if id == "" || !lblBuiltIn {
				t.Fatalf("unexpected backfilled personal label %q for user %s: id=%q built_in=%v", name, uid, id, lblBuiltIn)
			}
		}
	}

	// Verify alice's existing personal label IDs and item_labels assignment survived upgrade.
	aliceExisting := []struct {
		id   string
		name string
	}{
		{id: "019318a0-0000-7000-8000-000000000033", name: domain.LabelFavorite},
		{id: "019318a0-0000-7000-8000-000000000034", name: domain.LabelWantToRead},
	}
	for _, want := range aliceExisting {
		if gotName := testdb.QueryVal[string](ctx, t, db,
			`SELECT name FROM labels WHERE id = $1 AND scope = 'USER' AND owner_id = '019318a0-0000-7000-8000-000000000011'`,
			want.id,
		); gotName != want.name {
			t.Fatalf("alice pre-existing label %s (%s) was not preserved: name=%q", want.id, want.name, gotName)
		}
	}
	if assignedCount := testdb.QueryVal[int](ctx, t, db,
		`SELECT COUNT(*) FROM item_labels WHERE label_id = '019318a0-0000-7000-8000-000000000033' AND item_type = 'VOLUME' AND item_id = '019318a0-0000-7000-8000-000000000092'`,
	); assignedCount != 1 {
		t.Fatalf("alice pre-existing item_labels assignment did not survive upgrade: count=%d", assignedCount)
	}

	// Verify 0006_domain_event_sequence.sql initialized last_sequence from seeded domain_events.
	if lastEventSeq := testdb.QueryVal[int64](ctx, t, db,
		`SELECT last_sequence FROM domain_event_sequence WHERE id = TRUE`,
	); lastEventSeq != 1 {
		t.Fatalf("expected domain_event_sequence.last_sequence = 1 after upgrade, got %d", lastEventSeq)
	}

	// Verify 0007_job_cancel_permissions.sql granted jobs:cancel_own to all built-in roles
	// and jobs:cancel_all to Admin only (decision I-10).
	for _, roleID := range []string{
		domain.RoleAdminID,
		domain.RoleCuratorID,
		domain.RoleReaderID,
		domain.RoleRestrictedReaderID,
	} {
		var hasCancelOwn, hasCancelAll bool
		if err := db.QueryRow(ctx,
			`SELECT
						EXISTS(SELECT 1 FROM role_permissions WHERE role_id = $1 AND permission = 'jobs:cancel_own'),
						EXISTS(SELECT 1 FROM role_permissions WHERE role_id = $1 AND permission = 'jobs:cancel_all')`,
			roleID,
		).Scan(&hasCancelOwn, &hasCancelAll); err != nil {
			t.Fatalf("verify job cancel permissions for role %s after upgrade: %v", roleID, err)
		}
		if !hasCancelOwn {
			t.Errorf("role %s missing jobs:cancel_own after upgrade", roleID)
		}
		wantCancelAll := roleID == domain.RoleAdminID
		if hasCancelAll != wantCancelAll {
			t.Errorf("role %s jobs:cancel_all = %v, want %v after upgrade", roleID, hasCancelAll, wantCancelAll)
		}
	}

	// Verify 0011_deferrable_media_asset_path_unique.sql made the path unique
	// constraint DEFERRABLE INITIALLY IMMEDIATE.
	var conDeferrable, conDeferred bool
	if err := db.QueryRow(ctx, `
				SELECT c.condeferrable, c.condeferred
				FROM pg_constraint c
				JOIN pg_class t ON t.oid = c.conrelid
				JOIN pg_namespace n ON n.oid = t.relnamespace
				WHERE n.nspname = 'public'
				  AND t.relname = 'media_assets'
				  AND c.conname = 'media_assets_library_root_id_rel_path_bytes_key'`,
	).Scan(&conDeferrable, &conDeferred); err != nil {
		t.Fatalf("verify media_assets path unique constraint after upgrade: %v", err)
	}
	if !conDeferrable || conDeferred {
		t.Fatalf("media_assets_library_root_id_rel_path_bytes_key = (deferrable=%v, deferred=%v), want (true, false)", conDeferrable, conDeferred)
	}

	// Verify 0012_scanner_sidecar_state.sql created scanner-owned internal provenance tables
	// with no fabricated ownership rows for pre-existing upgraded catalogue rows.
	for _, table := range []string{
		"scanner_asset_sidecar_state",
		"scanner_series_metadata_ownership",
		"scanner_volume_metadata_ownership",
	} {
		if !testdb.QueryVal[bool](ctx, t, db,
			`SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = $1)`,
			table,
		) {
			t.Fatalf("expected migration 0012 table %q to exist after upgrade", table)
		}
		if count := testdb.QueryVal[int](ctx, t, db, "SELECT count(*) FROM "+table); count != 0 {
			t.Fatalf("expected upgraded table %q to start empty (conservative init), got %d rows", table, count)
		}
	}
	if !testdb.QueryVal[bool](ctx, t, db,
		`SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'scanner_asset_sidecar_state' AND indexname = 'idx_scanner_asset_sidecar_target_series')`,
	) {
		t.Fatal("expected GIN index idx_scanner_asset_sidecar_target_series after upgrade")
	}
}

func TestUpgradeSeeds_FailsOnBrokenMigration(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()

	// 1. Restore the 0001 seed fixture.
	if err := migrations.RestoreSeedFS(ctx, db, migrations.SeedsFS, "testdata/seeds/0001.sql"); err != nil {
		t.Fatalf("failed to restore 0001 seed: %v", err)
	}

	// Verify sample rows exist
	initialUsers := testdb.QueryVal[int](ctx, t, db, "SELECT count(*) FROM users")
	if initialUsers != 3 {
		t.Fatalf("expected 3 initial users, got %d", initialUsers)
	}

	// 2. Prepare a migration list that appends a breaking migration above HEAD.
	// Attempting to add a NOT NULL column with no DEFAULT to 'users' MUST fail with
	// PostgreSQL SQLSTATE 23502 (not_null_violation) rather than version ordering rejection.
	coreMigrations, err := migrations.Collect(migrations.CoreFS)
	if err != nil {
		t.Fatalf("failed to collect core migrations: %v", err)
	}
	nextVersion := coreMigrations[len(coreMigrations)-1].Version + 1
	brokenName := fmt.Sprintf("%04d_broken_not_null.sql", nextVersion)

	breakingMigration := migrations.Migration{
		Version:  nextVersion,
		Name:     brokenName,
		SQL:      "ALTER TABLE users ADD COLUMN email TEXT NOT NULL;",
		Checksum: "sha256:breakingnotnull",
	}

	migrationPlan := make([]migrations.Migration, len(coreMigrations), len(coreMigrations)+1)
	copy(migrationPlan, coreMigrations)
	migrationPlan = append(migrationPlan, breakingMigration)

	// 3. Attempt to run the broken migration on the seeded database.
	err = migrations.Run(ctx, db, migrationPlan)
	if err == nil {
		t.Fatal("expected migration to fail on seeded data, but it succeeded")
	}

	errMsg := err.Error()
	if !strings.Contains(errMsg, brokenName) {
		t.Errorf("expected error to mention broken migration name %q, got: %s", brokenName, errMsg)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23502" {
		t.Fatalf("expected PostgreSQL not_null_violation (23502), got: %v", err)
	}

	// 4. Verify transaction rollback:
	// - nextVersion must NOT be recorded in schema_migrations
	applied, err := migrations.Applied(ctx, db)
	if err != nil {
		t.Fatalf("failed to query applied migrations: %v", err)
	}
	if len(applied) != len(coreMigrations) {
		t.Errorf("expected %d applied migrations after rollback, got %d", len(coreMigrations), len(applied))
	}
	for _, app := range applied {
		if app.Version == nextVersion {
			t.Errorf("broken migration version %d was recorded in schema_migrations despite failure", nextVersion)
		}
	}

	// - The column 'email' must NOT exist in users
	colCheckSQL := `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_name = 'users' AND column_name = 'email'
		)`
	if testdb.QueryVal[bool](ctx, t, db, colCheckSQL) {
		t.Errorf("column 'email' was added to users despite migration rollback")
	}

	// - Seeded data remains unharmed
	if postUsers := testdb.QueryVal[int](ctx, t, db, "SELECT count(*) FROM users"); postUsers != initialUsers {
		t.Errorf("expected user count %d preserved after rollback, got %d", initialUsers, postUsers)
	}
}

func TestUpgradeSeeds_FailsOnIncompatibleConstraint(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()

	// 1. Restore the 0001 seed fixture.
	if err := migrations.RestoreSeedFS(ctx, db, migrations.SeedsFS, "testdata/seeds/0001.sql"); err != nil {
		t.Fatalf("failed to restore 0001 seed: %v", err)
	}

	// 2. Prepare a migration above HEAD with an incompatible CHECK constraint.
	// system_settings has keys like 'events.retention_days' (length 21).
	// Adding CHECK (length(key) < 5) must fail with SQLSTATE 23514 (check_violation).
	coreMigrations, err := migrations.Collect(migrations.CoreFS)
	if err != nil {
		t.Fatalf("collecting core migrations: %v", err)
	}
	nextVersion := coreMigrations[len(coreMigrations)-1].Version + 1
	brokenName := fmt.Sprintf("%04d_broken_check_constraint.sql", nextVersion)

	breakingMigration := migrations.Migration{
		Version:  nextVersion,
		Name:     brokenName,
		SQL:      "ALTER TABLE system_settings ADD CONSTRAINT check_short_keys CHECK (length(key) < 5);",
		Checksum: "sha256:breakingcheck",
	}

	err = migrations.Run(ctx, db, append(coreMigrations, breakingMigration))
	if err == nil {
		t.Fatal("expected check constraint migration to fail on seeded rows, but succeeded")
	}
	if !strings.Contains(err.Error(), brokenName) {
		t.Errorf("expected error to mention broken migration name %q, got: %s", brokenName, err.Error())
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("expected PostgreSQL check_violation (23514), got: %v", err)
	}

	// Verify rollback
	applied, err := migrations.Applied(ctx, db)
	if err != nil {
		t.Fatalf("failed to query applied migrations: %v", err)
	}
	if len(applied) != len(coreMigrations) {
		t.Errorf("expected %d applied migrations after rollback, got %d", len(coreMigrations), len(applied))
	}
	for _, app := range applied {
		if app.Version == nextVersion {
			t.Errorf("broken migration version %d was recorded in schema_migrations despite failure", nextVersion)
		}
	}

	conCheckSQL := `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.table_constraints
			WHERE constraint_name = 'check_short_keys'
		)`
	if testdb.QueryVal[bool](ctx, t, db, conCheckSQL) {
		t.Errorf("constraint 'check_short_keys' exists despite migration failure")
	}
}

func TestUpgradeSeeds_ChecksumMatchesHead(t *testing.T) {
	// Verify that every seed fixture records exact checksums matching CoreFS.
	coreMigrations, err := migrations.Collect(migrations.CoreFS)
	if err != nil {
		t.Fatalf("collecting core migrations: %v", err)
	}
	if len(coreMigrations) == 0 {
		t.Fatal("expected core migrations to have at least version 1")
	}
	seeds, err := migrations.ListSeeds(migrations.SeedsFS, "testdata/seeds")
	if err != nil {
		t.Fatalf("listing seeds: %v", err)
	}
	for _, seedPath := range seeds {
		seedName := filepath.Base(seedPath)
		seedVersion, err := strconv.Atoi(strings.TrimSuffix(seedName, ".sql"))
		if err != nil {
			t.Fatalf("parsing seed version from %q: %v", seedName, err)
		}
		seedBytes, err := fs.ReadFile(migrations.SeedsFS, seedPath)
		if err != nil {
			t.Fatalf("reading seed %s: %v", seedName, err)
		}
		seedContent := string(seedBytes)
		for _, mig := range coreMigrations {
			if mig.Version > int64(seedVersion) {
				continue
			}
			expectedSnippet := fmt.Sprintf("(%d, '%s', '%s',", mig.Version, mig.Name, mig.Checksum)
			if !strings.Contains(seedContent, expectedSnippet) {
				t.Errorf("seed fixture %s missing matching migration %d (%s) checksum %s",
					seedName, mig.Version, mig.Name, mig.Checksum)
			}
		}
	}

	pinnedChecksums := map[int64]struct {
		name     string
		checksum string
	}{
		8: {
			name:     "0008_people_entities_import_keys.sql",
			checksum: "sha256:0643af58448a3bf03b568519bf5ad8a4c7b9a8a1258016a8b94c19b391954148",
		},
		9: {
			name:     "0009_series_resolver_key.sql",
			checksum: "sha256:21f0d8aa3f45ff34fc4519856efb9d6405d439f9cac1294733f34ac9795aad6f",
		},
	}
	byVersion := make(map[int64]migrations.Migration, len(coreMigrations))
	for _, mig := range coreMigrations {
		byVersion[mig.Version] = mig
	}
	for version, want := range pinnedChecksums {
		mig, ok := byVersion[version]
		if !ok {
			t.Errorf("missing core migration %d (%s)", version, want.name)
			continue
		}
		if mig.Name != want.name || mig.Checksum != want.checksum {
			t.Errorf("migration %d = (%s, %s), want (%s, %s)",
				version, mig.Name, mig.Checksum, want.name, want.checksum)
		}
	}
}

func TestUpgradeSeeds_PsqlRestore(t *testing.T) {
	// If psql is available, verify that native psql restores the seed fixture cleanly.
	psqlPath := findPsql()
	if psqlPath == "" {
		t.Skip("psql binary not found on PATH or standard locations, skipping psql restore test")
	}

	db := testdb.New(t)
	ctx := context.Background()

	// Locate the on-disk file
	seedDiskPath := filepath.Join("testdata", "seeds", "0001.sql")
	if _, err := os.Stat(seedDiskPath); err != nil {
		t.Fatalf("seed file not found at %s: %v", seedDiskPath, err)
	}

	cmd := exec.Command(psqlPath, "-v", "ON_ERROR_STOP=1", db.URL, "-f", seedDiskPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("psql restore failed: %v\nOutput: %s", err, string(out))
	}

	// Verify sample data
	if userCount := testdb.QueryVal[int](ctx, t, db, "SELECT count(*) FROM users"); userCount != 3 {
		t.Errorf("expected 3 users after psql restore, got %d", userCount)
	}

	// Verify migrate to head works on psql-restored database
	if err := migrations.RunFS(ctx, db, migrations.CoreFS); err != nil {
		t.Fatalf("migrating psql-restored db to head failed: %v", err)
	}
}

func checkTableCount(ctx context.Context, t testing.TB, db testdb.RowQuerier, table string, expected int) {
	t.Helper()
	query := fmt.Sprintf("SELECT count(*) FROM %s", table)
	if count := testdb.QueryVal[int](ctx, t, db, query); count != expected {
		t.Errorf("table %s: expected %d rows, got %d", table, expected, count)
	}
}

func verifySeededData(ctx context.Context, t testing.TB, db migrations.DB, expectedMigrations int, has0009Data bool) {
	t.Helper()

	checkTableCount(ctx, t, db, "users", 3)
	checkTableCount(ctx, t, db, "credentials", 4)
	checkTableCount(ctx, t, db, "user_roles", 3)
	if expectedMigrations == 1 {
		checkTableCount(ctx, t, db, "labels", 5)
	} else {
		// 0005_labels.sql retains the 5 seeded labels (preserving IDs/assignments) and
		// completes the 3 personal built-in USER labels for all 3 existing users (12 total).
		checkTableCount(ctx, t, db, "labels", 12)
	}
	if has0009Data {
		checkTableCount(ctx, t, db, "item_labels", 4)
	} else {
		checkTableCount(ctx, t, db, "item_labels", 3)
	}
	checkTableCount(ctx, t, db, "user_label_policies", 2)
	checkTableCount(ctx, t, db, "domain_events", 2)
	checkTableCount(ctx, t, db, "event_subscribers", 2)
	checkTableCount(ctx, t, db, "jobs", 2)
	checkTableCount(ctx, t, db, "system_settings", 3)
	checkTableCount(ctx, t, db, "schema_migrations", expectedMigrations)

	// Roles: 4 built-in roles + 1 custom Junior Curator = 5
	if roleCount := testdb.QueryVal[int](ctx, t, db, "SELECT count(*) FROM roles"); roleCount < 5 {
		t.Errorf("expected at least 5 roles, got %d", roleCount)
	}
}

func verifySeededCatalogue0007Data(ctx context.Context, t testing.TB, db migrations.DB, postUpgrade bool) {
	t.Helper()

	checkTableCount(ctx, t, db, "libraries", 2)
	checkTableCount(ctx, t, db, "library_roots", 2)
	checkTableCount(ctx, t, db, "series", 2)
	checkTableCount(ctx, t, db, "volumes", 2)
	checkTableCount(ctx, t, db, "series_memberships", 2)
	checkTableCount(ctx, t, db, "media_assets", 1)
	checkTableCount(ctx, t, db, "asset_digests", 1)
	checkTableCount(ctx, t, db, "people", 3)
	checkTableCount(ctx, t, db, "credits", 4)
	checkTableCount(ctx, t, db, "entities", 4)
	checkTableCount(ctx, t, db, "volume_entities", 4)

	// Verify exact pre-existing people IDs, names, and duplicate-name preservation.
	type wantPerson struct {
		id         string
		name       string
		nameNative *string
	}
	odaNative := "尾田栄一郎"
	for _, want := range []wantPerson{
		{id: "019318a0-0000-7000-8000-000000000101", name: "Eiichiro Oda", nameNative: &odaNative},
		{id: "019318a0-0000-7000-8000-000000000102", name: "John Smith"},
		{id: "019318a0-0000-7000-8000-000000000103", name: "John Smith"},
	} {
		var (
			gotName   string
			gotNative *string
		)
		if err := db.QueryRow(ctx, `SELECT name, name_native FROM people WHERE id = $1`, want.id).Scan(&gotName, &gotNative); err != nil {
			t.Fatalf("missing seeded person %s: %v", want.id, err)
		}
		if gotName != want.name {
			t.Errorf("person %s name = %q, want %q", want.id, gotName, want.name)
		}
		if (gotNative == nil) != (want.nameNative == nil) || (gotNative != nil && *gotNative != *want.nameNative) {
			t.Errorf("person %s name_native = %v, want %v", want.id, gotNative, want.nameNative)
		}
	}

	// Verify exact pre-existing credit IDs and references survived.
	for _, want := range []struct {
		id       string
		personID string
		seriesID *string
		volumeID *string
		role     string
	}{
		{id: "019318a0-0000-7000-8000-000000000201", personID: "019318a0-0000-7000-8000-000000000101", seriesID: strPtr("019318a0-0000-7000-8000-000000000090"), role: "AUTHOR"},
		{id: "019318a0-0000-7000-8000-000000000202", personID: "019318a0-0000-7000-8000-000000000101", volumeID: strPtr("019318a0-0000-7000-8000-000000000092"), role: "WRITER"},
		{id: "019318a0-0000-7000-8000-000000000203", personID: "019318a0-0000-7000-8000-000000000102", volumeID: strPtr("019318a0-0000-7000-8000-000000000093"), role: "PENCILLER"},
		{id: "019318a0-0000-7000-8000-000000000204", personID: "019318a0-0000-7000-8000-000000000103", volumeID: strPtr("019318a0-0000-7000-8000-000000000093"), role: "INKER"},
	} {
		var (
			gotPerson string
			gotSeries *string
			gotVolume *string
			gotRole   string
		)
		if err := db.QueryRow(ctx,
			`SELECT person_id, series_id, volume_id, role FROM credits WHERE id = $1`,
			want.id,
		).Scan(&gotPerson, &gotSeries, &gotVolume, &gotRole); err != nil {
			t.Fatalf("missing seeded credit %s: %v", want.id, err)
		}
		if gotPerson != want.personID || gotRole != want.role ||
			!optStrEq(gotSeries, want.seriesID) || !optStrEq(gotVolume, want.volumeID) {
			t.Errorf("credit %s = (%s, %v, %v, %s), want (%s, %v, %v, %s)",
				want.id, gotPerson, gotSeries, gotVolume, gotRole,
				want.personID, want.seriesID, want.volumeID, want.role)
		}
	}

	// Verify exact pre-existing entity IDs and volume_entities links survived.
	for _, want := range []struct {
		id   string
		kind string
		name string
	}{
		{id: "019318a0-0000-7000-8000-000000000301", kind: "CHARACTER", name: "Monkey D. Luffy"},
		{id: "019318a0-0000-7000-8000-000000000302", kind: "TEAM", name: "Straw Hat Pirates"},
		{id: "019318a0-0000-7000-8000-000000000303", kind: "LOCATION", name: "Gotham"},
		{id: "019318a0-0000-7000-8000-000000000304", kind: "CHARACTER", name: "Gotham"},
	} {
		var gotKind, gotName string
		if err := db.QueryRow(ctx, `SELECT kind, name FROM entities WHERE id = $1`, want.id).Scan(&gotKind, &gotName); err != nil {
			t.Fatalf("missing seeded entity %s: %v", want.id, err)
		}
		if gotKind != want.kind || gotName != want.name {
			t.Errorf("entity %s = (%s, %q), want (%s, %q)", want.id, gotKind, gotName, want.kind, want.name)
		}
	}
	for _, want := range []struct {
		volID string
		entID string
	}{
		{volID: "019318a0-0000-7000-8000-000000000092", entID: "019318a0-0000-7000-8000-000000000301"},
		{volID: "019318a0-0000-7000-8000-000000000092", entID: "019318a0-0000-7000-8000-000000000302"},
		{volID: "019318a0-0000-7000-8000-000000000093", entID: "019318a0-0000-7000-8000-000000000303"},
		{volID: "019318a0-0000-7000-8000-000000000093", entID: "019318a0-0000-7000-8000-000000000304"},
	} {
		if !testdb.QueryVal[bool](ctx, t, db,
			`SELECT EXISTS(SELECT 1 FROM volume_entities WHERE volume_id = $1 AND entity_id = $2)`,
			want.volID, want.entID,
		) {
			t.Fatalf("missing volume_entities (%s, %s)", want.volID, want.entID)
		}
	}

	if !postUpgrade {
		return
	}

	// Post-upgrade (0008): pre-existing rows have import_key NULL and coexist with new keyed imports,
	// while duplicate keyed imports are rejected by idx_people_import_key and idx_entities_import_key.
	nonNullPeopleKeys := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM people WHERE import_key IS NOT NULL`)
	nonNullEntityKeys := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM entities WHERE import_key IS NOT NULL`)
	if nonNullPeopleKeys != 0 || nonNullEntityKeys != 0 {
		t.Errorf("expected pre-existing rows to retain NULL import_key, got people=%d entities=%d", nonNullPeopleKeys, nonNullEntityKeys)
	}

	if _, err := db.Exec(ctx, `INSERT INTO people (id, name, import_key) VALUES ('post-p1', 'John Smith', 'john smith')`); err != nil {
		t.Fatalf("inserting keyed person alongside pre-upgrade curated John Smith rows failed: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO people (id, name, import_key) VALUES ('post-p2', 'JOHN SMITH', 'john smith')`); !isUniqueViolation(err) {
		t.Fatalf("expected unique violation on duplicate people.import_key after upgrade, got: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO entities (id, kind, name, import_key) VALUES ('post-e1', 'LOCATION', 'Gotham', 'gotham')`); err != nil {
		t.Fatalf("inserting keyed LOCATION Gotham alongside pre-upgrade row failed: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO entities (id, kind, name, import_key) VALUES ('post-e2', 'CHARACTER', 'Gotham', 'gotham')`); err != nil {
		t.Fatalf("inserting keyed CHARACTER Gotham alongside LOCATION Gotham failed: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO entities (id, kind, name, import_key) VALUES ('post-e3', 'LOCATION', 'GOTHAM', 'gotham')`); !isUniqueViolation(err) {
		t.Fatalf("expected unique violation on duplicate entities(kind, import_key) after upgrade, got: %v", err)
	}

	// Post-upgrade (0009 + 0010): pre-existing series retain resolver_key IS NULL and
	// resolver_key_hash IS NULL; DB-enforced uniqueness over (library_id, resolver_key_hash)
	// accepts arbitrarily long keys and rejects mismatched key/hash pairs.
	nonNullSeriesKeys := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM series WHERE resolver_key IS NOT NULL`)
	nonNullSeriesHashes := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM series WHERE resolver_key_hash IS NOT NULL`)
	if nonNullSeriesKeys != 0 || nonNullSeriesHashes != 0 {
		t.Errorf("expected pre-existing series to retain NULL resolver_key/hash, got keys=%d hashes=%d", nonNullSeriesKeys, nonNullSeriesHashes)
	}

	verifyPostUpgradeSeriesResolverKeyConstraints(ctx, t, db)
}

func verifySeededCatalogue0009Data(ctx context.Context, t testing.TB, db migrations.DB, postUpgrade bool) {
	t.Helper()

	checkTableCount(ctx, t, db, "libraries", 2)
	checkTableCount(ctx, t, db, "library_roots", 2)
	checkTableCount(ctx, t, db, "series", 3)
	checkTableCount(ctx, t, db, "volumes", 3)
	checkTableCount(ctx, t, db, "series_memberships", 3)
	checkTableCount(ctx, t, db, "media_assets", 2)
	checkTableCount(ctx, t, db, "asset_digests", 2)
	checkTableCount(ctx, t, db, "people", 3)
	checkTableCount(ctx, t, db, "credits", 5)
	checkTableCount(ctx, t, db, "entities", 4)
	checkTableCount(ctx, t, db, "volume_entities", 4)

	// Verify the 0009-seeded keyed series and all of its references survived.
	const (
		keyedSeriesID = "019318a0-0000-7000-8000-000000000094"
		keyedVolumeID = "019318a0-0000-7000-8000-000000000095"
		keyedAssetID  = "019318a0-0000-7000-8000-000000000099"
		keyedCreditID = "019318a0-0000-7000-8000-000000000205"
		wantKey       = "title:run=2018:dorohedoro"
	)
	var gotTitle string
	var gotKey *string
	if err := db.QueryRow(ctx,
		`SELECT title, resolver_key FROM series WHERE id = $1`,
		keyedSeriesID,
	).Scan(&gotTitle, &gotKey); err != nil {
		t.Fatalf("missing seeded keyed series %s: %v", keyedSeriesID, err)
	}
	if gotTitle != "Dorohedoro" || !optStrEq(gotKey, strPtr(wantKey)) {
		t.Fatalf("seeded keyed series = (%q, %v), want (%q, %q)", gotTitle, gotKey, "Dorohedoro", wantKey)
	}

	var hasMembership, hasAsset, hasDigest, hasCredit, hasItemLabel bool
	if err := db.QueryRow(ctx, `
		SELECT
			EXISTS(SELECT 1 FROM series_memberships WHERE volume_id = $1 AND series_id = $2 AND is_primary = TRUE),
			EXISTS(SELECT 1 FROM media_assets WHERE id = $3 AND volume_id = $1),
			EXISTS(SELECT 1 FROM asset_digests WHERE asset_id = $3 AND kind = 'XXH3_64_PARTIAL' AND is_current = TRUE),
			EXISTS(SELECT 1 FROM credits WHERE id = $4 AND series_id = $2 AND role = 'ARTIST'),
			EXISTS(SELECT 1 FROM item_labels WHERE label_id = '019318a0-0000-7000-8000-000000000033' AND item_type = 'SERIES' AND item_id = $2)`,
		keyedVolumeID, keyedSeriesID, keyedAssetID, keyedCreditID,
	).Scan(&hasMembership, &hasAsset, &hasDigest, &hasCredit, &hasItemLabel); err != nil {
		t.Fatalf("checking keyed series references: %v", err)
	}
	if !hasMembership || !hasAsset || !hasDigest || !hasCredit || !hasItemLabel {
		t.Fatalf("missing keyed series references: membership=%v asset=%v digest=%v credit=%v item_label=%v",
			hasMembership, hasAsset, hasDigest, hasCredit, hasItemLabel)
	}

	if !postUpgrade {
		return
	}

	// Verify 0010 backfilled resolver_key_hash for pre-existing keyed series while
	// leaving pre-existing unkeyed series (0090, 0091) with NULL resolver_key_hash.
	if !testdb.QueryVal[bool](ctx, t, db,
		`SELECT resolver_key_hash IS NOT NULL
		    AND octet_length(resolver_key_hash) = 32
		    AND resolver_key_hash = sha256(convert_to($2, 'UTF8'))
		 FROM series WHERE id = $1`,
		keyedSeriesID, wantKey,
	) {
		t.Fatalf("expected backfilled 32-byte SHA-256 resolver_key_hash on seeded keyed series %s", keyedSeriesID)
	}

	// Verify 0013 backfilled private keys on the upgraded seeded series without altering updated_at.
	var seededSortKey []byte
	if err := db.QueryRow(ctx, `SELECT title_sort_key FROM series WHERE id = $1`, keyedSeriesID).Scan(&seededSortKey); err != nil {
		t.Fatalf("reading backfilled title_sort_key: %v", err)
	}
	if want := sortkey.NaturalKey("Dorohedoro"); string(seededSortKey) != string(want) {
		t.Fatalf("seeded series title_sort_key = %x, want %x", seededSortKey, want)
	}

	if unkeyedNullCount := testdb.QueryVal[int](ctx, t, db,
		`SELECT count(*) FROM series WHERE id IN ('019318a0-0000-7000-8000-000000000090', '019318a0-0000-7000-8000-000000000091') AND resolver_key IS NULL AND resolver_key_hash IS NULL`,
	); unkeyedNullCount != 2 {
		t.Fatalf("expected 2 unkeyed series to retain NULL key/hash, got %d", unkeyedNullCount)
	}

	// Duplicate of the 0009-seeded keyed series in library 0080 must fail with unique violation.
	if _, err := db.Exec(ctx,
		`INSERT INTO series (id, library_id, title, title_sort, resolver_key, resolver_key_hash)
		 VALUES ('post-s0', '019318a0-0000-7000-8000-000000000080', 'Dorohedoro Dup', 'dorohedoro', $1, sha256(convert_to($1, 'UTF8')))`,
		wantKey,
	); !isUniqueViolation(err) {
		t.Fatalf("expected unique violation duplicating seeded keyed series across 0010 upgrade, got: %v", err)
	}

	verifyPostUpgradeSeriesResolverKeyConstraints(ctx, t, db)
}

func verifyPostUpgradeSeriesResolverKeyConstraints(ctx context.Context, t testing.TB, db migrations.DB) {
	t.Helper()

	if _, err := db.Exec(ctx,
		`INSERT INTO series (id, library_id, title, title_sort, resolver_key, resolver_key_hash)
		 VALUES ('post-s1', '019318a0-0000-7000-8000-000000000080', 'One Piece', 'one piece', 'title:run=none:one piece', sha256(convert_to('title:run=none:one piece', 'UTF8')))`,
	); err != nil {
		t.Fatalf("inserting keyed series alongside pre-upgrade One Piece failed: %v", err)
	}
	if _, err := db.Exec(ctx,
		`INSERT INTO series (id, library_id, title, title_sort, resolver_key, resolver_key_hash)
		 VALUES ('post-s2', '019318a0-0000-7000-8000-000000000081', 'One Piece', 'one piece', 'title:run=none:one piece', sha256(convert_to('title:run=none:one piece', 'UTF8')))`,
	); err != nil {
		t.Fatalf("inserting same resolver_key in another library failed: %v", err)
	}
	if _, err := db.Exec(ctx,
		`INSERT INTO series (id, library_id, title, title_sort, resolver_key, resolver_key_hash)
		 VALUES ('post-s3', '019318a0-0000-7000-8000-000000000080', 'One Piece Dup', 'one piece', 'title:run=none:one piece', sha256(convert_to('title:run=none:one piece', 'UTF8')))`,
	); !isUniqueViolation(err) {
		t.Fatalf("expected unique violation on duplicate series(library_id, resolver_key_hash) after upgrade, got: %v", err)
	}

	longKey := "title:run=2020:" + strings.Repeat("x", 4500)
	if _, err := db.Exec(ctx,
		`INSERT INTO series (id, library_id, title, title_sort, resolver_key, resolver_key_hash)
		 VALUES ('post-s-long', '019318a0-0000-7000-8000-000000000080', 'Long Title', 'long title', $1, sha256(convert_to($1, 'UTF8')))`,
		longKey,
	); err != nil {
		t.Fatalf("inserting >4000-byte resolver_key after 0010 failed: %v", err)
	}

	// CHECK constraint requires resolver_key and resolver_key_hash to stay paired.
	if _, err := db.Exec(ctx,
		`INSERT INTO series (id, library_id, title, title_sort, resolver_key)
		 VALUES ('post-s-bad-pair', '019318a0-0000-7000-8000-000000000080', 'Bad', 'bad', 'title:run=none:bad')`,
	); err == nil {
		t.Fatal("expected CHECK violation when resolver_key is set without resolver_key_hash")
	}
}

func strPtr(s string) *string { return &s }

func optStrEq(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func findPsql() string {
	candidates := []string{
		"/opt/local/lib/postgresql18/bin/psql",
		"/opt/homebrew/opt/postgresql@18/bin/psql",
		"/usr/local/opt/postgresql@18/bin/psql",
		"/usr/lib/postgresql/18/bin/psql",
	}
	if envBin := os.Getenv("TOBITEN_PG_BIN"); envBin != "" {
		candidates = append([]string{filepath.Join(envBin, "psql")}, candidates...)
	}
	for _, c := range candidates {
		if fi, err := os.Stat(c); err == nil && !fi.IsDir() {
			return c
		}
	}
	if p, err := exec.LookPath("psql"); err == nil {
		return p
	}
	return ""
}
