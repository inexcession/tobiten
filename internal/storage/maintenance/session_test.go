package maintenance

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/testdb"
)

func hostedConfigForURL(t *testing.T, dbURL string) *config.Config {
	t.Helper()
	t.Setenv("TOBITEN_STORAGE_MODE", "postgres")
	t.Setenv("TOBITEN_DATABASE_URL", dbURL)
	cfg, err := config.Load(nil, config.WithoutEnvFile())
	if err != nil {
		t.Fatalf("config.Load hosted: %v", err)
	}
	return cfg
}

func localConfigForDir(t *testing.T, dataDir string) *config.Config {
	t.Helper()
	t.Setenv("TOBITEN_STORAGE_MODE", "local")
	t.Setenv("TOBITEN_DATABASE_URL", "")
	cfg, err := config.Load([]string{"--data-dir", dataDir}, config.WithoutEnvFile())
	if err != nil {
		t.Fatalf("config.Load local: %v", err)
	}
	return cfg
}

func TestOpenSession_HostedExclusiveAndContention(t *testing.T) {
	db := testdb.New(t)
	cfg := hostedConfigForURL(t, db.URL)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// 1. Acquire exclusive maintenance session.
	s1, err := OpenSession(ctx, cfg, SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession s1: %v", err)
	}
	t.Cleanup(func() { _ = s1.Close(context.Background()) })

	if s1.ServerMajor() < 18 {
		t.Fatalf("ServerMajor = %d, want >= 18", s1.ServerMajor())
	}
	if s1.IsLocal() {
		t.Fatal("expected hosted session IsLocal() == false")
	}

	// 2. Second maintenance client must be refused without killing s1.
	_, err = OpenSession(ctx, cfg, SessionOptions{})
	if !errors.Is(err, ErrDatabaseLocked) {
		t.Fatalf("second OpenSession err = %v, want ErrDatabaseLocked", err)
	}

	// s1 must still hold DaemonLockID.
	if err := s1.verifyOwnershipOnce(ctx); err != nil {
		t.Fatalf("s1 lost ownership after contention: %v", err)
	}

	// 3. Another client backend without DaemonLockID triggers ErrActiveConnections without termination.
	writer, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatalf("connect writer: %v", err)
	}
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	// Close testdb pool so only s1 + writer remain? Wait: testdb pool holds lazy conns;
	// CheckNoOtherConnections counts any other client backend regardless.
	err = s1.CheckNoOtherConnections(ctx)
	if !errors.Is(err, ErrActiveConnections) {
		t.Fatalf("CheckNoOtherConnections err = %v, want ErrActiveConnections", err)
	}

	// Writer session must still be alive.
	var one int
	if err := writer.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("writer session was terminated or broken: (%d, %v)", one, err)
	}

	// 4. Close s1 and verify a simulated daemon holding DaemonLockID causes refusal.
	if err := s1.Close(ctx); err != nil {
		t.Fatalf("Close s1: %v", err)
	}
	var gotLock bool
	if err := writer.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", DaemonLockID).Scan(&gotLock); err != nil || !gotLock {
		t.Fatalf("simulated daemon lock acquire failed: (%v, %v)", gotLock, err)
	}
	_, err = OpenSession(ctx, cfg, SessionOptions{})
	if !errors.Is(err, ErrDatabaseLocked) {
		t.Fatalf("OpenSession with active daemon err = %v, want ErrDatabaseLocked", err)
	}
	if err := writer.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("daemon session was disrupted: (%d, %v)", one, err)
	}
}

func TestOpenSession_LocalAbsentClusterNotInitialized(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "nonexistent-data")
	cfg := localConfigForDir(t, dataDir)

	_, err := OpenSession(t.Context(), cfg, SessionOptions{
		RequireExistingCluster: true,
	})
	if !errors.Is(err, embedded.ErrClusterNotInitialized) {
		t.Fatalf("expected ErrClusterNotInitialized, got: %v", err)
	}
	if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
		t.Fatalf("absent data dir should not have been created, stat err = %v", statErr)
	}
	if _, statErr := os.Stat(embedded.DataDirLockPath(filepath.Join(dataDir, "postgres"))); !os.IsNotExist(statErr) {
		t.Fatalf("lock file should not have been created for absent cluster, stat err = %v", statErr)
	}
}

func TestOpenSession_OwnershipLossCancelsOperation(t *testing.T) {
	db := testdb.New(t)
	cfg := hostedConfigForURL(t, db.URL)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	s, err := OpenSession(ctx, cfg, SessionOptions{
		MonitorInterval: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ownerPID := s.OwnerPID()
	if ownerPID == 0 {
		t.Fatal("expected non-zero owner PID")
	}

	admin, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })

	termDone := make(chan struct{})
	runErr := s.RunWithOwnership(ctx, func(opCtx context.Context) error {
		go func() {
			defer close(termDone)
			time.Sleep(80 * time.Millisecond)
			_, _ = admin.Exec(context.Background(), "SELECT pg_terminate_backend($1)", ownerPID)
		}()
		select {
		case <-opCtx.Done():
			return context.Cause(opCtx)
		case <-time.After(5 * time.Second):
			return errors.New("timed out waiting for ownership loss cancellation")
		}
	})
	<-termDone
	if !errors.Is(runErr, ErrOwnershipLost) {
		t.Fatalf("expected ErrOwnershipLost, got: %v", runErr)
	}
}

func TestOpenSession_RedactsConnectionErrors(t *testing.T) {
	secret := "ultra-secret-conn-pw"
	badURL := "postgres://user:" + secret + "@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1"
	cfg := &config.Config{StorageMode: "postgres", DatabaseURL: badURL}

	_, err := OpenSession(t.Context(), cfg, SessionOptions{
		OverrideURL:    badURL,
		ConnectTimeout: 3 * time.Second,
	})
	if err == nil {
		t.Fatal("expected connection error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("connection error leaked secret: %v", err)
	}
}

func TestCheckFreshTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Empty DB passes.
	emptyDB := testdb.New(t)
	emptyDB.Close()
	cfg := hostedConfigForURL(t, emptyDB.URL)
	s, err := OpenSession(ctx, cfg, SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession empty: %v", err)
	}
	if err := s.CheckFreshTarget(ctx); err != nil {
		_ = s.Close(ctx)
		t.Fatalf("expected empty DB to pass CheckFreshTarget: %v", err)
	}
	_ = s.Close(ctx)

	// DB with pg_trgm extension only still passes.
	extDB := testdb.New(t)
	if _, err := extDB.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pg_trgm"); err != nil {
		t.Fatalf("create pg_trgm: %v", err)
	}
	extDB.Close()
	cfgExt := hostedConfigForURL(t, extDB.URL)
	sExt, err := OpenSession(ctx, cfgExt, SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession ext: %v", err)
	}
	if err := sExt.CheckFreshTarget(ctx); err != nil {
		_ = sExt.Close(ctx)
		t.Fatalf("expected extension-only DB to pass CheckFreshTarget: %v", err)
	}
	_ = sExt.Close(ctx)

	// Migrated DB fails CheckFreshTarget.
	nonEmptyDB := testdb.NewMigrated(t)
	nonEmptyDB.Close()
	cfgNE := hostedConfigForURL(t, nonEmptyDB.URL)
	sNE, err := OpenSession(ctx, cfgNE, SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession non-empty: %v", err)
	}
	defer func() { _ = sNE.Close(context.Background()) }()
	if err := sNE.CheckFreshTarget(ctx); !errors.Is(err, ErrTargetNotEmpty) {
		t.Fatalf("expected ErrTargetNotEmpty, got: %v", err)
	}
}
