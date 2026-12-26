package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/maintenance"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestCLI_MaintenanceRefusesAbsentLocalCluster(t *testing.T) {
	t.Setenv("TOBITEN_STORAGE_MODE", "local")
	t.Setenv("TOBITEN_DATABASE_URL", "")

	dataDir := filepath.Join(t.TempDir(), "missing-data")
	var out, errBuf bytes.Buffer
	code := runContext(t.Context(), []string{"db", "dump", "--data-dir", dataDir}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 1 {
		t.Fatalf("absent local cluster exit = %d, want 1 (stderr=%s)", code, errBuf.String())
	}
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("absent data dir should not be initialized or created: %v", err)
	}
}

func TestCLI_MaintenanceRefusesActiveDaemonAndSecondClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// 1. Local active daemon lock file refusal.
	dataDir := filepath.Join(t.TempDir(), "local-data")
	pgDir := filepath.Join(dataDir, "postgres")
	if err := os.MkdirAll(pgDir, 0700); err != nil {
		t.Fatalf("mkdir pgDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(pgDir, "PG_VERSION"), []byte("18\n"), 0600); err != nil {
		t.Fatalf("write PG_VERSION: %v", err)
	}
	unlock, err := embedded.LockDataDir(pgDir)
	if err != nil {
		t.Fatalf("LockDataDir: %v", err)
	}
	defer func() { _ = unlock() }()

	t.Setenv("TOBITEN_STORAGE_MODE", "local")
	t.Setenv("TOBITEN_DATABASE_URL", "")
	var out, errBuf bytes.Buffer
	code := runContext(ctx, []string{"db", "dump", "--data-dir", dataDir}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 1 {
		t.Fatalf("active local lock exit = %d, want 1 (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(strings.ToLower(errBuf.String()), "locked") {
		t.Fatalf("expected locked error message, got: %s", errBuf.String())
	}

	// 2. Hosted active daemon / second client advisory lock refusal without terminating holder.
	db := testdb.NewMigrated(t)
	db.Close()

	holder, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatalf("connect holder: %v", err)
	}
	t.Cleanup(func() { _ = holder.Close(context.Background()) })

	var locked bool
	if err := holder.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", maintenance.DaemonLockID).Scan(&locked); err != nil || !locked {
		t.Fatalf("acquire daemon lock: (%v, %v)", locked, err)
	}

	t.Setenv("TOBITEN_STORAGE_MODE", "postgres")
	t.Setenv("TOBITEN_DATABASE_URL", db.URL)
	out.Reset()
	errBuf.Reset()
	code = runContext(ctx, []string{"db", "dump", "--output", filepath.Join(t.TempDir(), "blocked.dump")}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 1 {
		t.Fatalf("active hosted lock exit = %d, want 1 (stderr=%s)", code, errBuf.String())
	}

	// Holder must still be alive and hold the lock.
	var one int
	if err := holder.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("lock holder was terminated: (%d, %v)", one, err)
	}
}
