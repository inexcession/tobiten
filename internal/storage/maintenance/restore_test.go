package maintenance

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestRestore_RejectsWrongTargetsAndActiveWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	srcDB := testdb.NewMigrated(t)
	srcDB.Close()
	srcCfg := hostedConfigForURL(t, srcDB.URL)

	dumpPath := filepath.Join(t.TempDir(), "valid.dump")
	if _, err := Dump(ctx, srcCfg, DumpOptions{OutputPath: dumpPath}); err != nil {
		t.Fatalf("Dump source: %v", err)
	}

	// Empty target.
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: dumpPath, TargetURL: ""}); !errors.Is(err, ErrWrongTarget) {
		t.Fatalf("empty target err = %v, want ErrWrongTarget", err)
	}

	// Template DB.
	tplURL := strings.Replace(srcDB.URL, "/"+srcDB.Name, "/template1", 1)
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: dumpPath, TargetURL: tplURL}); !errors.Is(err, ErrWrongTarget) {
		t.Fatalf("template1 err = %v, want ErrWrongTarget", err)
	}

	// Same as configured source DB.
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: dumpPath, TargetURL: srcDB.URL}); !errors.Is(err, ErrWrongTarget) {
		t.Fatalf("same-source err = %v, want ErrWrongTarget", err)
	}

	// Ambiguous multi-host / target_session_attrs URL.
	if _, err := Restore(ctx, srcCfg, RestoreOptions{
		InputPath: dumpPath,
		TargetURL: "postgres://postgres@127.0.0.1:5432,127.0.0.2:5432/fresh?target_session_attrs=read-write",
	}); !errors.Is(err, ErrWrongTarget) {
		t.Fatalf("multi-host target err = %v, want ErrWrongTarget", err)
	}

	// Database-less URL must be rejected even when ambient PGDATABASE is set.
	t.Setenv("PGDATABASE", "ambient_other_db")
	if _, err := Restore(ctx, srcCfg, RestoreOptions{
		InputPath: dumpPath,
		TargetURL: "postgres://postgres@127.0.0.1:5432",
	}); !errors.Is(err, ErrWrongTarget) {
		t.Fatalf("database-less target err = %v, want ErrWrongTarget", err)
	}

	// Non-empty target DB.
	nonEmpty := testdb.NewMigrated(t)
	nonEmpty.Close()
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: dumpPath, TargetURL: nonEmpty.URL}); !errors.Is(err, ErrTargetNotEmpty) {
		t.Fatalf("non-empty target err = %v, want ErrTargetNotEmpty", err)
	}

	// Active writer on fresh target DB must be refused without terminating writer.
	targetDB := testdb.New(t)
	targetDB.Close()
	writer, err := pgx.Connect(ctx, targetDB.URL)
	if err != nil {
		t.Fatalf("connect writer: %v", err)
	}
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: dumpPath, TargetURL: targetDB.URL}); !errors.Is(err, ErrActiveConnections) {
		t.Fatalf("active writer err = %v, want ErrActiveConnections", err)
	}
	var alive int
	if err := writer.QueryRow(ctx, "SELECT 1").Scan(&alive); err != nil || alive != 1 {
		t.Fatalf("writer session disrupted: (%d, %v)", alive, err)
	}
}

func assertTargetHasNoPublicTables(ctx context.Context, t *testing.T, dbURL string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect check: %v", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var tableCount int
	if err := conn.QueryRow(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'").Scan(&tableCount); err != nil {
		t.Fatalf("count tables: %v", err)
	}
	if tableCount != 0 {
		t.Fatalf("expected target DB to remain empty after failed restore, got %d tables", tableCount)
	}
}

func TestRestore_CorruptTailAndChecksumFailuresRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	srcDB := testdb.NewMigrated(t)
	if _, err := srcDB.Exec(ctx, "CREATE TABLE big_payload (id int primary key, body text not null)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := srcDB.Exec(ctx, "INSERT INTO big_payload SELECT g, repeat('payload-' || g::text || '-', 50) FROM generate_series(1, 200) g"); err != nil {
		t.Fatalf("seed big_payload: %v", err)
	}
	srcDB.Close()

	srcCfg := hostedConfigForURL(t, srcDB.URL)
	goodDump := filepath.Join(t.TempDir(), "good.dump")
	if _, err := Dump(ctx, srcCfg, DumpOptions{OutputPath: goodDump}); err != nil {
		t.Fatalf("Dump: %v", err)
	}
	origDigest, err := os.ReadFile(DigestPath(goodDump))
	if err != nil {
		t.Fatalf("read sidecar: %v", err)
	}

	// 1. Preserve Linux CI regression: flip the last 32 bytes while keeping the original .sha256 sidecar.
	raw, err := os.ReadFile(goodDump)
	if err != nil {
		t.Fatalf("read dump: %v", err)
	}
	corruptTail := bytes.Clone(raw)
	for i := len(corruptTail) - 32; i < len(corruptTail); i++ {
		corruptTail[i] ^= 0xFF
	}
	corruptDir := t.TempDir()
	corruptTailPath := filepath.Join(corruptDir, "good.dump")
	if err := os.WriteFile(corruptTailPath, corruptTail, 0600); err != nil {
		t.Fatalf("write corrupt tail dump: %v", err)
	}
	if err := os.WriteFile(DigestPath(corruptTailPath), origDigest, 0600); err != nil {
		t.Fatalf("write original sidecar: %v", err)
	}

	target := testdb.New(t)
	target.Close()
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: corruptTailPath, TargetURL: target.URL}); !errors.Is(err, ErrArchiveIntegrity) {
		t.Fatalf("modified tail archive err = %v, want ErrArchiveIntegrity", err)
	}
	assertTargetHasNoPublicTables(ctx, t, target.URL)

	// 2. Missing sidecar rejected.
	noSidecar := filepath.Join(t.TempDir(), "no-sidecar.dump")
	if err := os.WriteFile(noSidecar, raw, 0600); err != nil {
		t.Fatalf("write no-sidecar dump: %v", err)
	}
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: noSidecar, TargetURL: target.URL}); !errors.Is(err, ErrArchiveIntegrity) {
		t.Fatalf("missing sidecar err = %v, want ErrArchiveIntegrity", err)
	}
}

func findLargestZstdFrame(raw []byte) (int, int) {
	magic := []byte{0x28, 0xb5, 0x2f, 0xfd}
	var positions []int
	offset := 0
	for {
		idx := bytes.Index(raw[offset:], magic)
		if idx == -1 {
			break
		}
		positions = append(positions, offset+idx)
		offset += idx + len(magic)
	}
	if len(positions) == 0 {
		return -1, 0
	}
	bestStart, bestLen := -1, 0
	for i, start := range positions {
		end := len(raw)
		if i+1 < len(positions) {
			end = positions[i+1]
		}
		if end-start > bestLen {
			bestStart = start
			bestLen = end - start
		}
	}
	return bestStart, bestLen
}

func TestRestore_TruncatedDataPassesListAndRollsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	srcDB := testdb.NewMigrated(t)
	if _, err := srcDB.Exec(ctx, "CREATE TABLE big_payload (id int primary key, body text not null)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	// Insert high-entropy rows so the compressed data frame is unambiguously the largest zstd frame.
	if _, err := srcDB.Exec(ctx, "INSERT INTO big_payload SELECT g, encode(sha256((g::text || ':a')::bytea), 'hex') || encode(sha256((g::text || ':b')::bytea), 'hex') || encode(sha256((g::text || ':c')::bytea), 'hex') FROM generate_series(1, 1500) g"); err != nil {
		t.Fatalf("seed big_payload: %v", err)
	}
	srcDB.Close()

	srcCfg := hostedConfigForURL(t, srcDB.URL)
	goodDump := filepath.Join(t.TempDir(), "good.dump")
	if _, err := Dump(ctx, srcCfg, DumpOptions{OutputPath: goodDump}); err != nil {
		t.Fatalf("Dump: %v", err)
	}

	// Verify healthy payload restores completely and all 1,500 rows are readable.
	healthyTarget := testdb.New(t)
	healthyTarget.Close()
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: goodDump, TargetURL: healthyTarget.URL}); err != nil {
		t.Fatalf("healthy restore failed: %v", err)
	}
	healthyConn, err := pgx.Connect(ctx, healthyTarget.URL)
	if err != nil {
		t.Fatalf("connect healthy target: %v", err)
	}
	var healthyRows int
	if err := healthyConn.QueryRow(ctx, "SELECT COUNT(*) FROM big_payload").Scan(&healthyRows); err != nil || healthyRows != 1500 {
		_ = healthyConn.Close(ctx)
		t.Fatalf("healthy big_payload rows = %d (err=%v), want 1500", healthyRows, err)
	}
	_ = healthyConn.Close(ctx)

	raw, err := os.ReadFile(goodDump)
	if err != nil {
		t.Fatalf("read good dump: %v", err)
	}
	frameStart, frameLen := findLargestZstdFrame(raw)
	if frameStart < 0 || frameLen < 32*1024 {
		t.Fatalf("expected large compressed data frame (>32KiB), got start=%d len=%d total=%d", frameStart, frameLen, len(raw))
	}
	tools, err := ResolveTools(ctx, "", func(major int) bool { return major == 18 }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}

	// Case 1: Truncate directly inside the largest zstd data frame (TOC remains readable).
	truncCut := frameStart + frameLen/2
	truncPath := filepath.Join(t.TempDir(), "truncated.dump")
	if err := os.WriteFile(truncPath, raw[:truncCut], 0600); err != nil {
		t.Fatalf("write truncated dump: %v", err)
	}
	if entries, listErr := ListArchive(ctx, tools, truncPath); listErr != nil || len(entries) == 0 {
		t.Fatalf("expected readable TOC on truncated data block, got entries=%d err=%v", len(entries), listErr)
	}
	truncSum := sha256.Sum256(raw[:truncCut])
	if err := os.WriteFile(DigestPath(truncPath), []byte(FormatDigestLine(hex.EncodeToString(truncSum[:]), truncPath)), 0600); err != nil {
		t.Fatalf("write truncated sidecar: %v", err)
	}
	truncTarget := testdb.New(t)
	truncTarget.Close()
	_, err = Restore(ctx, srcCfg, RestoreOptions{InputPath: truncPath, TargetURL: truncTarget.URL})
	if err == nil {
		t.Fatal("expected truncated data block restore to fail inside pg_restore")
	}
	if !strings.Contains(err.Error(), "pg_restore failed") || !strings.Contains(strings.ToLower(err.Error()), "end of file") {
		t.Fatalf("expected pg_restore end-of-file failure during data phase, got: %v", err)
	}
	assertTargetHasNoPublicTables(ctx, t, truncTarget.URL)

	// Case 2: Flip bytes in the middle of the largest zstd data frame (same length, readable TOC).
	corruptData := bytes.Clone(raw)
	mid := frameStart + frameLen/2
	for i := mid; i < mid+32; i++ {
		corruptData[i] ^= 0xFF
	}
	corruptPath := filepath.Join(t.TempDir(), "corrupt-frame.dump")
	if err := os.WriteFile(corruptPath, corruptData, 0600); err != nil {
		t.Fatalf("write corrupt-frame dump: %v", err)
	}
	if entries, listErr := ListArchive(ctx, tools, corruptPath); listErr != nil || len(entries) == 0 {
		t.Fatalf("expected readable TOC on corrupt zstd frame, got entries=%d err=%v", len(entries), listErr)
	}
	corruptSum := sha256.Sum256(corruptData)
	if err := os.WriteFile(DigestPath(corruptPath), []byte(FormatDigestLine(hex.EncodeToString(corruptSum[:]), corruptPath)), 0600); err != nil {
		t.Fatalf("write corrupt-frame sidecar: %v", err)
	}
	corruptTarget := testdb.New(t)
	corruptTarget.Close()
	_, err = Restore(ctx, srcCfg, RestoreOptions{InputPath: corruptPath, TargetURL: corruptTarget.URL})
	if err == nil {
		t.Fatal("expected corrupt zstd data frame restore to fail inside pg_restore")
	}
	errLower := strings.ToLower(err.Error())
	if !strings.Contains(errLower, "pg_restore failed") ||
		(!strings.Contains(errLower, "decompress") && !strings.Contains(errLower, `copy failed for table "big_payload"`)) {
		t.Fatalf("expected pg_restore data-phase failure for big_payload, got: %v", err)
	}
	assertTargetHasNoPublicTables(ctx, t, corruptTarget.URL)
}

func TestRestore_InterruptedProcessFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	srcDB := testdb.NewMigrated(t)
	srcDB.Close()
	srcCfg := hostedConfigForURL(t, srcDB.URL)
	goodDump := filepath.Join(t.TempDir(), "good.dump")
	if _, err := Dump(ctx, srcCfg, DumpOptions{OutputPath: goodDump}); err != nil {
		t.Fatalf("Dump: %v", err)
	}

	wrapDir := t.TempDir()
	argvLog := filepath.Join(wrapDir, "restore-argv.log")
	readyFile := filepath.Join(wrapDir, "restore-ready")
	realTools, err := ResolveTools(ctx, "", func(major int) bool { return major == 18 }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}
	if err := os.Symlink(realTools.PgDump, filepath.Join(wrapDir, "pg_dump")); err != nil {
		t.Fatalf("symlink pg_dump: %v", err)
	}
	wrapper := `#!/bin/sh
if [ "$1" = "--version" ]; then echo "pg_restore (PostgreSQL) 18.6"; exit 0; fi
if [ "$1" = "--list" ]; then exec "` + realTools.PgRestore + `" "$@"; fi
printf '%s\n' "$@" > "` + argvLog + `"
echo ready > "` + readyFile + `"
exec sleep 30
`
	if err := os.WriteFile(filepath.Join(wrapDir, "pg_restore"), []byte(wrapper), 0755); err != nil {
		t.Fatalf("write pg_restore wrapper: %v", err)
	}

	targetInt := testdb.New(t)
	targetInt.Close()
	wrapCfg := &config.Config{StorageMode: "local", DataDir: t.TempDir(), PgBin: wrapDir}
	cancelCtx, cancelFn := context.WithCancel(ctx)
	stopWatcher := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			if _, statErr := os.Stat(readyFile); statErr == nil {
				cancelFn()
				return
			}
			select {
			case <-stopWatcher:
				return
			case <-ticker.C:
			}
		}
	}()
	_, err = Restore(cancelCtx, wrapCfg, RestoreOptions{
		InputPath: goodDump,
		TargetURL: targetInt.URL,
	})
	close(stopWatcher)
	<-watcherDone
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on interrupted restore, got: %v", err)
	}
	assertTargetHasNoPublicTables(ctx, t, targetInt.URL)

	argvData, err := os.ReadFile(argvLog)
	if err != nil {
		t.Fatalf("read restore argv log: %v", err)
	}
	argvStr := string(argvData)
	for _, forbidden := range []string{"postgres://", "postgresql://", "password=", "127.0.0.1"} {
		if strings.Contains(argvStr, forbidden) {
			t.Fatalf("pg_restore argv leaked %q: %s", forbidden, argvStr)
		}
	}
	if !strings.Contains(argvStr, "--dbname="+targetInt.Name) {
		t.Fatalf("expected --dbname=%s in pg_restore argv, got: %s", targetInt.Name, argvStr)
	}
}
