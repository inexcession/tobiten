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

func TestRestore_TruncatedDataPassesListAndRollsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	srcDB := testdb.NewMigrated(t)
	if _, err := srcDB.Exec(ctx, "CREATE TABLE big_payload (id int primary key, body text not null)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	// Insert high-entropy rows so the compressed data section is much larger than the TOC header.
	if _, err := srcDB.Exec(ctx, "INSERT INTO big_payload SELECT g, encode(sha256((g::text || ':a')::bytea), 'hex') || encode(sha256((g::text || ':b')::bytea), 'hex') || encode(sha256((g::text || ':c')::bytea), 'hex') FROM generate_series(1, 1500) g"); err != nil {
		t.Fatalf("seed big_payload: %v", err)
	}
	srcDB.Close()

	srcCfg := hostedConfigForURL(t, srcDB.URL)
	goodDump := filepath.Join(t.TempDir(), "good.dump")
	if _, err := Dump(ctx, srcCfg, DumpOptions{OutputPath: goodDump}); err != nil {
		t.Fatalf("Dump: %v", err)
	}

	raw, err := os.ReadFile(goodDump)
	if err != nil {
		t.Fatalf("read good dump: %v", err)
	}
	tools, err := ResolveTools(ctx, "", func(major int) bool { return major == 18 }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}

	// Verify truncating inside the data payload leaves pg_restore --list readable
	// while real pg_restore fails mid-stream and rolls back the entire transaction.
	var truncPath string
	var listErrs []error
	for _, frac := range []int{90, 80, 70, 60, 50, 95} {
		cut := len(raw) * frac / 100
		candidate := filepath.Join(t.TempDir(), "truncated.dump")
		if err := os.WriteFile(candidate, raw[:cut], 0600); err != nil {
			t.Fatalf("write truncated candidate: %v", err)
		}
		entries, listErr := ListArchive(ctx, tools, candidate)
		if listErr == nil && len(entries) > 0 {
			truncPath = candidate
			break
		}
		listErrs = append(listErrs, listErr)
	}
	if truncPath == "" {
		t.Fatalf("failed to construct truncated archive with readable TOC header (size=%d, errs=%v)", len(raw), listErrs)
	}
	truncBytes, err := os.ReadFile(truncPath)
	if err != nil {
		t.Fatalf("read truncated archive: %v", err)
	}
	sum := sha256.Sum256(truncBytes)
	if err := os.WriteFile(DigestPath(truncPath), []byte(FormatDigestLine(hex.EncodeToString(sum[:]), truncPath)), 0600); err != nil {
		t.Fatalf("write truncated sidecar: %v", err)
	}

	target := testdb.New(t)
	target.Close()
	_, err = Restore(ctx, srcCfg, RestoreOptions{InputPath: truncPath, TargetURL: target.URL})
	if err == nil {
		t.Fatal("expected truncated archive restore to fail inside pg_restore")
	}
	assertTargetHasNoPublicTables(ctx, t, target.URL)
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
