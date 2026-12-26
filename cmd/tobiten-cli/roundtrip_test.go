package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/testdb"
)

type roundTripSnapshot struct {
	catalogueCount    int
	seriesTitle       string
	volumeNumber      float64
	relPathBytes      []byte
	digestKind        string
	digestValue       string
	userName          string
	progress          float32
	progressCompleted bool
	labelName         string
	labelPolicyEffect string
	itemLabelCount    int
	eventSeq          int64
	subscriberPos     int64
	subscriberState   string
	settingValue      string
}

func seedRichState(ctx context.Context, t *testing.T, conn *pgx.Conn) {
	t.Helper()
	stmts := []string{
		`INSERT INTO users (id, username) VALUES ('u-reader', 'reader_one')`,
		`INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ('r-reader', 'ReaderTest', false, false)`,
		`INSERT INTO user_roles (user_id, role_id) VALUES ('u-reader', 'r-reader')`,
		`INSERT INTO credentials (id, user_id, kind, scopes, secret_hash, hash_scheme, label)
		 VALUES ('c-pat', 'u-reader', 'PAT', ARRAY['read','progress:write'], 'hash-placeholder', 'argon2id', 'Test Reader')`,
		`INSERT INTO sessions (id, user_id, credential_id, kind, token_hash, csrf_token_hash, expires_at)
		 VALUES ('s-1', 'u-reader', 'c-pat', 'NATIVE', 'tok-hash-1', 'csrf-hash-1', NOW() + interval '1 day')`,
		`INSERT INTO system_settings (key, value) VALUES ('library.mode', '"virtual"'::jsonb)`,
		`INSERT INTO libraries (id, name, mode) VALUES ('lib-1', 'Manga', 'VIRTUAL')`,
		`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match)
		 VALUES ('root-1', 'lib-1', E'\\x2f6d656469612f6d616e6761', '/media/manga', '/media/manga')`,
		`INSERT INTO series (id, library_id, title, title_sort, status)
		 VALUES ('ser-1', 'lib-1', 'Yotsuba&!', 'Yotsuba&!', 'ONGOING')`,
		`INSERT INTO volumes (id, library_id, kind, number) VALUES ('vol-1', 'lib-1', 'VOLUME', 1)`,
		`INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position)
		 VALUES ('vol-1', 'ser-1', true, 'SERIES', 1)`,
		`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count)
		 VALUES ('asset-1', 'vol-1', 'root-1', E'\\x596f74737562612030312e63627a', 'Yotsuba 01.cbz', 'yotsuba 01.cbz', 123456, 'CBZ', 220)`,
		`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason)
		 VALUES ('asset-1', 'XXH3_128_FULL', '0123456789abcdef0123456789abcdef', true, 'SCAN')`,
		`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, device, source, completed)
		 VALUES ('u-reader', 'vol-1', '{"page":42}'::jsonb, 0.5, 'Tablet', 'REST', true)`,
		`INSERT INTO labels (id, scope, owner_id, name, built_in) VALUES ('lbl-srv', 'SERVER', NULL, 'mature', false)`,
		`INSERT INTO labels (id, scope, owner_id, name, built_in) VALUES ('lbl-usr', 'USER', 'u-reader', 'favorite', false)`,
		`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-srv', 'SERIES', 'ser-1')`,
		`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-usr', 'VOLUME', 'vol-1')`,
		`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ('u-reader', 'lbl-srv', 'ALLOW')`,
		`INSERT INTO domain_events (published_sequence, published_at, kind, version, aggregate_type, aggregate_id, payload)
		 VALUES (7, NOW(), 'asset.indexed', 1, 'asset', 'asset-1', '{"ok":true}'::jsonb)`,
		`UPDATE domain_event_sequence SET last_sequence = 7 WHERE id = TRUE`,
		`INSERT INTO event_subscribers (id, kind, position, state) VALUES ('sub-webhook-1', 'webhook', 7, 'ACTIVE')`,
	}
	for _, stmt := range stmts {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("seed statement failed:\n%s\nerr: %v", stmt, err)
		}
	}
}

func captureSnapshot(ctx context.Context, t *testing.T, conn *pgx.Conn) roundTripSnapshot {
	t.Helper()
	var s roundTripSnapshot
	if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM media_assets`).Scan(&s.catalogueCount); err != nil {
		t.Fatalf("catalogueCount: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT title FROM series WHERE id = 'ser-1'`).Scan(&s.seriesTitle); err != nil {
		t.Fatalf("seriesTitle: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT number FROM volumes WHERE id = 'vol-1'`).Scan(&s.volumeNumber); err != nil {
		t.Fatalf("volumeNumber: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT rel_path_bytes FROM media_assets WHERE id = 'asset-1'`).Scan(&s.relPathBytes); err != nil {
		t.Fatalf("relPathBytes: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT kind, value FROM asset_digests WHERE asset_id = 'asset-1'`).Scan(&s.digestKind, &s.digestValue); err != nil {
		t.Fatalf("asset_digests: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT username FROM users WHERE id = 'u-reader'`).Scan(&s.userName); err != nil {
		t.Fatalf("username: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT total_progression, completed FROM reading_progress WHERE user_id = 'u-reader' AND volume_id = 'vol-1'`).Scan(&s.progress, &s.progressCompleted); err != nil {
		t.Fatalf("reading_progress: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT name FROM labels WHERE id = 'lbl-srv'`).Scan(&s.labelName); err != nil {
		t.Fatalf("labels: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT effect FROM user_label_policies WHERE user_id = 'u-reader' AND label_id = 'lbl-srv'`).Scan(&s.labelPolicyEffect); err != nil {
		t.Fatalf("user_label_policies: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM item_labels`).Scan(&s.itemLabelCount); err != nil {
		t.Fatalf("item_labels: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT last_sequence FROM domain_event_sequence WHERE id = TRUE`).Scan(&s.eventSeq); err != nil {
		t.Fatalf("domain_event_sequence: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT position, state FROM event_subscribers WHERE id = 'sub-webhook-1'`).Scan(&s.subscriberPos, &s.subscriberState); err != nil {
		t.Fatalf("event_subscribers: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT value::text FROM system_settings WHERE key = 'library.mode'`).Scan(&s.settingValue); err != nil {
		t.Fatalf("system_settings: %v", err)
	}
	return s
}

func assertSnapshotsEqual(t *testing.T, want, got roundTripSnapshot) {
	t.Helper()
	if want.catalogueCount != got.catalogueCount ||
		want.seriesTitle != got.seriesTitle ||
		want.volumeNumber != got.volumeNumber ||
		!bytes.Equal(want.relPathBytes, got.relPathBytes) ||
		want.digestKind != got.digestKind ||
		want.digestValue != got.digestValue ||
		want.userName != got.userName ||
		want.progress != got.progress ||
		want.progressCompleted != got.progressCompleted ||
		want.labelName != got.labelName ||
		want.labelPolicyEffect != got.labelPolicyEffect ||
		want.itemLabelCount != got.itemLabelCount ||
		want.eventSeq != got.eventSeq ||
		want.subscriberPos != got.subscriberPos ||
		want.subscriberState != got.subscriberState ||
		want.settingValue != got.settingValue {
		t.Fatalf("snapshot mismatch:\nwant=%+v\ngot =%+v", want, got)
	}
}

func TestCLI_RoundTripLocalToHostedAndHostedToHosted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	// 1. Seed disposable local embedded PG18 cluster.
	dataDir := filepath.Join(t.TempDir(), "local-data")
	var wantSnap roundTripSnapshot
	initAndSeedLocalCluster(t, dataDir, func(seedCtx context.Context, conn *pgx.Conn) {
		seedRichState(seedCtx, t, conn)
		wantSnap = captureSnapshot(seedCtx, t, conn)
	})

	envFile := filepath.Join(t.TempDir(), "operator.env")
	origEnv := "TOBITEN_STORAGE_MODE=local\nTOBITEN_DATA_DIR=" + dataDir + "\n"
	if err := os.WriteFile(envFile, []byte(origEnv), 0600); err != nil {
		t.Fatalf("write env: %v", err)
	}
	t.Setenv("TOBITEN_STORAGE_MODE", "")
	t.Setenv("TOBITEN_DATABASE_URL", "")
	t.Setenv("TOBITEN_DATA_DIR", "")
	t.Setenv("TOBITEN_RESTORE_TARGET_URL", "")

	// 2. Dump local source.
	localDump := filepath.Join(t.TempDir(), "local-to-hosted.dump")
	var out, errBuf bytes.Buffer
	if code := runContext(ctx, []string{"db", "dump", "--env-file", envFile, "--output", localDump}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("local dump failed (exit %d): %s", code, errBuf.String())
	}
	assertArchiveListsZstd(t, localDump)

	// 3. Restore local dump into fresh hosted target using --target.
	hostedA := testdb.New(t)
	hostedA.Close()
	out.Reset()
	errBuf.Reset()
	if code := runContext(ctx, []string{"db", "restore", "--env-file", envFile, "--file", localDump, "--target", hostedA.URL}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("local->hosted restore failed (exit %d): %s", code, errBuf.String())
	}

	connA, err := pgx.Connect(ctx, hostedA.URL)
	if err != nil {
		t.Fatalf("connect hostedA: %v", err)
	}
	gotA := captureSnapshot(ctx, t, connA)
	_ = connA.Close(ctx)
	assertSnapshotsEqual(t, wantSnap, gotA)

	// Verify old local source is still usable and unchanged.
	sup, err := embedded.New(embedded.Options{
		DataDir:                filepath.Join(dataDir, "postgres"),
		RequireExistingCluster: true,
	})
	if err != nil {
		t.Fatalf("reopen local supervisor: %v", err)
	}
	if err := sup.Start(ctx); err != nil {
		t.Fatalf("restart local source: %v", err)
	}
	localConn, err := pgx.Connect(ctx, sup.DatabaseURL())
	if err != nil {
		_ = sup.Stop(context.Background())
		t.Fatalf("reconnect local source: %v", err)
	}
	gotLocalAfter := captureSnapshot(ctx, t, localConn)
	_ = localConn.Close(ctx)
	if err := sup.Stop(ctx); err != nil {
		t.Fatalf("stop local source: %v", err)
	}
	assertSnapshotsEqual(t, wantSnap, gotLocalAfter)

	// 4. Hosted-to-hosted dump and restore using TOBITEN_RESTORE_TARGET_URL env var.
	t.Setenv("TOBITEN_STORAGE_MODE", "postgres")
	t.Setenv("TOBITEN_DATABASE_URL", hostedA.URL)
	hostedDump := filepath.Join(t.TempDir(), "hosted-to-hosted.dump")
	out.Reset()
	errBuf.Reset()
	if code := runContext(ctx, []string{"db", "dump", "--output", hostedDump}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("hosted dump failed (exit %d): %s", code, errBuf.String())
	}
	assertArchiveListsZstd(t, hostedDump)

	hostedB := testdb.New(t)
	hostedB.Close()
	t.Setenv("TOBITEN_RESTORE_TARGET_URL", hostedB.URL)
	out.Reset()
	errBuf.Reset()
	if code := runContext(ctx, []string{"db", "restore", "--file", hostedDump}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("hosted->hosted restore failed (exit %d): %s", code, errBuf.String())
	}

	connB, err := pgx.Connect(ctx, hostedB.URL)
	if err != nil {
		t.Fatalf("connect hostedB: %v", err)
	}
	gotB := captureSnapshot(ctx, t, connB)
	_ = connB.Close(ctx)
	assertSnapshotsEqual(t, wantSnap, gotB)

	// Original hostedA source remains usable and unchanged.
	connAAgain, err := pgx.Connect(ctx, hostedA.URL)
	if err != nil {
		t.Fatalf("reconnect hostedA: %v", err)
	}
	gotAAfter := captureSnapshot(ctx, t, connAAgain)
	_ = connAAgain.Close(ctx)
	assertSnapshotsEqual(t, wantSnap, gotAAfter)

	// Operator .env file must remain untouched.
	afterEnv, err := os.ReadFile(envFile)
	if err != nil || string(afterEnv) != origEnv {
		t.Fatalf("operator .env was modified: %q (err=%v)", string(afterEnv), err)
	}
}
