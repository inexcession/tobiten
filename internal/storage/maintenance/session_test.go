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

func TestCheckFreshTarget_RejectsRangeTypeLargeObjectAndExtraExtension(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// 1. User-created public range type only.
	rangeDB := testdb.New(t)
	if _, err := rangeDB.Exec(ctx, "CREATE TYPE custom_int_range AS RANGE (subtype = int4)"); err != nil {
		t.Fatalf("create range type: %v", err)
	}
	rangeDB.Close()
	sRange, err := OpenSession(ctx, hostedConfigForURL(t, rangeDB.URL), SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession rangeDB: %v", err)
	}
	if err := sRange.CheckFreshTarget(ctx); !errors.Is(err, ErrTargetNotEmpty) {
		_ = sRange.Close(ctx)
		t.Fatalf("expected range type DB to fail CheckFreshTarget, got: %v", err)
	}
	_ = sRange.Close(ctx)

	checkRange, err := pgx.Connect(ctx, rangeDB.URL)
	if err != nil {
		t.Fatalf("reconnect rangeDB: %v", err)
	}
	var rangeExists bool
	if err := checkRange.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'custom_int_range')").Scan(&rangeExists); err != nil || !rangeExists {
		_ = checkRange.Close(ctx)
		t.Fatalf("range type was altered or missing: (%v, %v)", rangeExists, err)
	}
	_ = checkRange.Close(ctx)

	// 2. Large object only.
	loDB := testdb.New(t)
	var oid uint32
	if err := loDB.QueryRow(ctx, "SELECT lo_create(0)").Scan(&oid); err != nil {
		t.Fatalf("lo_create: %v", err)
	}
	loDB.Close()
	sLO, err := OpenSession(ctx, hostedConfigForURL(t, loDB.URL), SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession loDB: %v", err)
	}
	if err := sLO.CheckFreshTarget(ctx); !errors.Is(err, ErrTargetNotEmpty) {
		_ = sLO.Close(ctx)
		t.Fatalf("expected large-object DB to fail CheckFreshTarget, got: %v", err)
	}
	_ = sLO.Close(ctx)

	checkLO, err := pgx.Connect(ctx, loDB.URL)
	if err != nil {
		t.Fatalf("reconnect loDB: %v", err)
	}
	var loCount int
	if err := checkLO.QueryRow(ctx, "SELECT COUNT(*) FROM pg_largeobject_metadata WHERE oid = $1", oid).Scan(&loCount); err != nil || loCount != 1 {
		_ = checkLO.Close(ctx)
		t.Fatalf("large object was altered or missing: (%d, %v)", loCount, err)
	}
	_ = checkLO.Close(ctx)

	// 3. Non-baseline extension only.
	extDB := testdb.New(t)
	if _, err := extDB.Exec(ctx, "CREATE EXTENSION hstore"); err != nil {
		t.Fatalf("create hstore: %v", err)
	}
	extDB.Close()
	sExt, err := OpenSession(ctx, hostedConfigForURL(t, extDB.URL), SessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession hstore DB: %v", err)
	}
	if err := sExt.CheckFreshTarget(ctx); !errors.Is(err, ErrTargetNotEmpty) {
		_ = sExt.Close(ctx)
		t.Fatalf("expected non-baseline extension DB to fail CheckFreshTarget, got: %v", err)
	}
	_ = sExt.Close(ctx)
}

func TestRunWithOwnership_AlreadyLostAndShortOperationLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// 1. Closed / already-lost session must fail synchronously without running callback.
	db := testdb.New(t)
	db.Close()
	s, err := OpenSession(ctx, hostedConfigForURL(t, db.URL), SessionOptions{
		MonitorInterval: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	called := false
	err = s.RunWithOwnership(ctx, func(context.Context) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("closed session err = %v, want ErrOwnershipLost", err)
	}
	if called {
		t.Fatal("callback must not execute when ownership is already lost")
	}

	// 2. Lock released during a callback shorter than one monitor interval must fail.
	s2, err := OpenSession(ctx, hostedConfigForURL(t, db.URL), SessionOptions{
		MonitorInterval: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenSession s2: %v", err)
	}
	defer func() { _ = s2.Close(context.Background()) }()

	err = s2.RunWithOwnership(ctx, func(opCtx context.Context) error {
		s2.ownerMu.Lock()
		_, unlockErr := s2.owner.Exec(opCtx, "SELECT pg_advisory_unlock($1)", DaemonLockID)
		s2.ownerMu.Unlock()
		return unlockErr
	})
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("short callback ownership loss err = %v, want ErrOwnershipLost", err)
	}
}

type fakeLocalPostgres struct {
	startErr      error
	running       bool
	stopFailCount int
	stopCalls     int
	stopErr       error
}

func (f *fakeLocalPostgres) Start(context.Context) error {
	f.running = true
	return f.startErr
}

func (f *fakeLocalPostgres) Stop(context.Context) error {
	f.stopCalls++
	if f.stopCalls <= f.stopFailCount {
		return f.stopErr
	}
	f.running = false
	return nil
}

func (f *fakeLocalPostgres) Running() bool { return f.running }
func (f *fakeLocalPostgres) DatabaseURL() string {
	return "postgres://postgres@127.0.0.1:5432/postgres"
}
func (f *fakeLocalPostgres) BinDir() string { return "/fake/bin" }

func TestOpenSession_RetainsCleanupAndRetriesTransientStopFailure(t *testing.T) {
	startErr := errors.New("simulated post-launch start failure")
	stopSecret := "secret-stop-token"
	cfg := localConfigForDir(t, t.TempDir())

	// Transient Stop failure recovers on retry #2.
	transient := &fakeLocalPostgres{
		startErr:      startErr,
		stopFailCount: 1,
		stopErr:       errors.New("transient stop failed password=" + stopSecret),
	}
	_, err := OpenSession(t.Context(), cfg, SessionOptions{
		CleanupMaxAttempts:    3,
		CleanupRetryInterval:  5 * time.Millisecond,
		CleanupAttemptTimeout: time.Second,
		LocalPostgresFactory:  func(embedded.Options) (LocalPostgres, error) { return transient, nil },
	})
	if !errors.Is(err, startErr) {
		t.Fatalf("expected startErr, got: %v", err)
	}
	if errors.Is(err, ErrCleanupFailed) {
		t.Fatalf("did not expect ErrCleanupFailed after transient recovery, got: %v", err)
	}
	if transient.stopCalls != 2 || transient.Running() {
		t.Fatalf("expected 2 stop calls and stopped child, got calls=%d running=%v", transient.stopCalls, transient.Running())
	}

	// Persistent Stop failure beyond initial 2-attempt budget retains the active
	// cleanup handle so the caller finishes shutdown on attempt #3 (never drops owner).
	persistent := &fakeLocalPostgres{
		startErr:      startErr,
		stopFailCount: 2,
		stopErr:       errors.New("stuck stop password=" + stopSecret),
	}
	sess, err := OpenSession(t.Context(), cfg, SessionOptions{
		CleanupMaxAttempts:    2,
		CleanupRetryInterval:  5 * time.Millisecond,
		CleanupAttemptTimeout: time.Second,
		LocalPostgresFactory:  func(embedded.Options) (LocalPostgres, error) { return persistent, nil },
	})
	if !errors.Is(err, startErr) || !errors.Is(err, ErrCleanupFailed) {
		t.Fatalf("expected startErr and ErrCleanupFailed, got: %v", err)
	}
	if sess == nil || !sess.NeedsCleanup() {
		t.Fatalf("expected non-nil retained cleanup owner with NeedsCleanup()==true, got sess=%v", sess)
	}
	if persistent.stopCalls != 2 || !persistent.Running() {
		t.Fatalf("expected 2 stop calls and retained running child, got calls=%d running=%v", persistent.stopCalls, persistent.Running())
	}
	if strings.Contains(err.Error(), stopSecret) {
		t.Fatalf("cleanup error leaked secret: %v", err)
	}

	// Completing cleanup through the retained owner recovers on attempt #3 and releases ownership.
	if err := sess.FinishCleanup(); err != nil {
		t.Fatalf("retained FinishCleanup failed: %v", err)
	}
	if persistent.stopCalls != 3 || persistent.Running() || sess.NeedsCleanup() {
		t.Fatalf("expected attempt #3 shutdown and released ownership, got calls=%d running=%v needsCleanup=%v",
			persistent.stopCalls, persistent.Running(), sess.NeedsCleanup())
	}
}
