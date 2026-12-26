package maintenance

import (
	"bytes"
	"context"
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

func TestRestore_CorruptPayloadRollsBackAndInterruptedFails(t *testing.T) {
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

	// Corrupt bytes near the end of the archive (inside compressed data payload) so TOC header may remain intact.
	raw, err := os.ReadFile(goodDump)
	if err != nil {
		t.Fatalf("read dump: %v", err)
	}
	corrupt := bytes.Clone(raw)
	if len(corrupt) > 32 {
		for i := len(corrupt) - 32; i < len(corrupt); i++ {
			corrupt[i] ^= 0xFF
		}
	}
	corruptDump := filepath.Join(t.TempDir(), "corrupt.dump")
	if err := os.WriteFile(corruptDump, corrupt, 0600); err != nil {
		t.Fatalf("write corrupt dump: %v", err)
	}

	targetCorrupt := testdb.New(t)
	targetCorrupt.Close()
	if _, err := Restore(ctx, srcCfg, RestoreOptions{InputPath: corruptDump, TargetURL: targetCorrupt.URL}); err == nil {
		t.Fatal("expected corrupt archive restore to fail")
	}

	// Verify target DB remained empty after rollback.
	checkConn, err := pgx.Connect(ctx, targetCorrupt.URL)
	if err != nil {
		t.Fatalf("connect check: %v", err)
	}
	var tableCount int
	if err := checkConn.QueryRow(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'").Scan(&tableCount); err != nil {
		_ = checkConn.Close(ctx)
		t.Fatalf("count tables: %v", err)
	}
	_ = checkConn.Close(ctx)
	if tableCount != 0 {
		t.Fatalf("expected target DB to remain empty after corrupt restore rollback, got %d tables", tableCount)
	}

	// Interrupted pg_restore wrapper must never report success and must not leak secrets in argv.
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
