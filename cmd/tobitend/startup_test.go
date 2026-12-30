package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/auth"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/roots"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

func hostedConfig(t *testing.T, databaseURL string, extraEnv ...string) *config.Config {
	t.Helper()
	env := append([]string{
		"TOBITEN_STORAGE_MODE=postgres", "TOBITEN_DATABASE_URL=" + databaseURL,
		"TOBITEN_ADMIN_USER=alice", "TOBITEN_ADMIN_PASS=initial-password",
	}, extraEnv...)
	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron(env))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

type daemonTest struct {
	t       *testing.T
	db      *testdb.TestDB
	ctx     context.Context
	deps    daemonDependencies
	ds      **daemonServices
	workers **daemonWorkers
}

func testNoopPDFWarm(ctx context.Context, _ *pdf.Runtime) error {
	return ctx.Err()
}

// testDaemonDependencies returns daemon dependencies for unrelated non-PDF
// tests, substituting a lightweight context-aware PDF warm callback while
// keeping real PDF service creation, Start, registration, and Stop.
func testDaemonDependencies() daemonDependencies {
	deps := defaultDaemonDependencies()
	deps.warmPDFRuntime = testNoopPDFWarm
	return deps
}

func newDaemonTest(t *testing.T, timeout time.Duration) *daemonTest {
	t.Helper()
	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })

	db := testdb.NewMigrated(t)
	dt := &daemonTest{
		t:    t,
		db:   db,
		deps: testDaemonDependencies(),
	}
	dt.ds, dt.workers = captureDaemonAssembly(&dt.deps)

	ctx := t.Context()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		t.Cleanup(cancel)
	}
	dt.ctx = ctx

	return dt
}

func (d *daemonTest) serve(fn func(context.Context, *config.Config, *slog.Logger, *app.Services) error, extraEnv ...string) {
	d.t.Helper()
	if err := d.serveErr(fn, extraEnv...); err != nil {
		d.t.Fatalf("runDaemon err = %v", err)
	}
}

func (d *daemonTest) serveErr(fn func(context.Context, *config.Config, *slog.Logger, *app.Services) error, extraEnv ...string) error {
	d.t.Helper()
	return d.deps.runDaemon(d.ctx, hostedConfig(d.t, d.db.URL, extraEnv...), fn)
}

func (d *daemonTest) stubScanner(fn func(*pgxpool.Pool, *config.Config) (*scanner.Scanner, error)) {
	d.t.Helper()
	d.deps.newDaemonScanner = fn
}

func putSetting(t *testing.T, db *testdb.TestDB, key, value string) {
	t.Helper()
	if _, err := db.Exec(t.Context(), "INSERT INTO system_settings(key,value) VALUES ($1,to_jsonb($2::text)) ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, value); err != nil {
		t.Fatal(err)
	}
}

func seedDaemonRelocateJob(ctx context.Context, jobSvc *jobs.Service, libID, rootID string, targetPathBytes []byte) (string, error) {
	relocateKey, err := domain.RelocateRootJobDedupeKey(libID)
	if err != nil {
		return "", err
	}
	scanKey, err := domain.ScanJobDedupeKey(libID)
	if err != nil {
		return "", err
	}
	lockKey, err := domain.LibraryJobLockKey(libID)
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(roots.RelocateRootPayload{
		LibraryID:       libID,
		RootID:          rootID,
		TargetPathBytes: slices.Clone(targetPathBytes),
	})
	if err != nil {
		return "", err
	}
	return jobSvc.Trigger(ctx, jobs.TriggerRequest{
		Kind:               domain.JobKindRelocateRoot,
		Payload:            payload,
		DedupeKey:          &relocateKey,
		LockKey:            lockKey,
		ConflictDedupeKeys: []string{scanKey, relocateKey},
		MaxAttempts:        roots.DefaultRelocateRootMaxAttempts,
	})
}

func TestDaemonEnvironmentAdminProvisioning(t *testing.T) {
	db := testdb.New(t)
	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })
	t.Setenv("TOBITEN_STORAGE_MODE", "postgres")
	t.Setenv("TOBITEN_DATABASE_URL", db.URL)
	t.Setenv("TOBITEN_ADMIN_USER", "alice")
	t.Setenv("TOBITEN_ADMIN_PASS", "initial-password")
	var firstID, firstHash string
	calls := 0
	deps := testDaemonDependencies()
	deps.startServer = func(ctx context.Context, cfg *config.Config, _ *slog.Logger, _ *app.Services) error {
		calls++
		if cfg.AdminPass != "" {
			t.Error("bootstrap password retained in serving config")
		}
		repo := postgres.NewUserRepository(db.Pool)
		users, err := repo.ListUsers(ctx)
		if err != nil || len(users) != 1 {
			t.Fatalf("users=%v err=%v", users, err)
		}
		user := users[0]
		if user.Username != "alice" {
			t.Fatalf("username=%q", user.Username)
		}
		roles, err := repo.ListUserRoles(ctx, user.ID)
		if err != nil || len(roles) != 1 || roles[0].ID != domain.RoleAdminID {
			t.Fatalf("roles=%v err=%v", roles, err)
		}
		credentials, err := repo.ListCredentialsByUserID(ctx, user.ID)
		if err != nil || len(credentials) != 1 {
			t.Fatalf("credentials count=%d err=%v", len(credentials), err)
		}
		cred := credentials[0]
		if cred.Kind != domain.CredentialKindPassword || cred.SecretHash == nil || cred.HashScheme == nil || *cred.HashScheme != auth.HashSchemeArgon2id {
			t.Fatal("invalid password credential")
		}
		if ok, err := auth.VerifyPassword("initial-password", *cred.SecretHash); err != nil || !ok {
			t.Fatal(err)
		}
		if firstID == "" {
			firstID, firstHash = user.ID, *cred.SecretHash
		} else if user.ID != firstID || *cred.SecretHash != firstHash {
			t.Error("restart replaced account or password")
		}
		return nil
	}
	if code := runContextWithDependencies(t.Context(), nil, deps); code != 0 {
		t.Fatalf("first start=%d", code)
	}
	t.Setenv("TOBITEN_ADMIN_USER", "replacement")
	t.Setenv("TOBITEN_ADMIN_PASS", "replacement-password")
	if code := runContextWithDependencies(t.Context(), nil, deps); code != 0 {
		t.Fatalf("second start=%d", code)
	}
	if calls != 2 {
		t.Fatalf("server calls=%d", calls)
	}
}

func TestStartupSettingsBeforeProvisioningAndServing(t *testing.T) {
	dt := newDaemonTest(t, 0)
	putSetting(t, dt.db, "server.base_url", "https://books.example.test/sub")
	putSetting(t, dt.db, "log.level", "debug")
	putSetting(t, dt.db, "log.format", "text")
	// Secret rows are not applied, including a corrupted value that would fail config validation.
	if _, err := dt.db.Exec(t.Context(), "INSERT INTO system_settings(key,value,is_secret) VALUES ('server.port','\"secret-ciphertext\"',true)"); err != nil {
		t.Fatal(err)
	}
	dt.serve(func(ctx context.Context, cfg *config.Config, logger *slog.Logger, _ *app.Services) error {
		if cfg.BaseURL != "https://books.example.test/sub" || !logger.Enabled(ctx, slog.LevelDebug) || cfg.LogFormat != "text" {
			t.Error("stored settings not resolved before serving/logging")
		}
		if cfg.SourceOf("TOBITEN_BASE_URL") != config.SourceSystemSettings || cfg.IsEnvLocked("TOBITEN_BASE_URL") {
			t.Error("incorrect persisted provenance")
		}
		return nil
	})
}

func TestStartupIdentityConflictNoAdminAndCleanup(t *testing.T) {
	dt := newDaemonTest(t, 0)
	putSetting(t, dt.db, "storage.data_dir", t.TempDir())
	called := false
	err := dt.serveErr(func(context.Context, *config.Config, *slog.Logger, *app.Services) error { called = true; return nil })
	if err == nil || !strings.Contains(err.Error(), "restart") {
		t.Fatalf("expected actionable conflict: %v", err)
	}
	if called {
		t.Fatal("served on conflict")
	}
	count, err := postgres.NewUserRepository(dt.db.Pool).CountUsers(t.Context())
	if err != nil || count != 0 {
		t.Fatalf("users=%d err=%v", count, err)
	}
	// Failed startup must release its lifetime session lock and application connections.
	if _, err := dt.db.Exec(t.Context(), "DELETE FROM system_settings"); err != nil {
		t.Fatal(err)
	}
	d, err := openDaemonStorage(t.Context(), hostedConfig(t, dt.db.URL))
	if err != nil {
		t.Fatalf("restart after conflict: %v", err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
}

func TestDaemonOwnershipConflictAndLoss(t *testing.T) {
	db := testdb.New(t)
	cfg := hostedConfig(t, db.URL)
	d, err := openDaemonStorage(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.close(); err != nil {
			t.Error(err)
		}
	}()
	if other, err := openDaemonStorage(t.Context(), hostedConfig(t, db.URL)); err == nil {
		_ = other.close()
		t.Fatal("second daemon accepted")
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	done := make(chan struct{})
	go func() { defer close(done); monitorOwnership(ctx, d.owner, cancel) }()
	if _, err := db.Exec(t.Context(), "SELECT pg_terminate_backend($1)", d.owner.PgConn().PID()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
		if !strings.Contains(context.Cause(ctx).Error(), "ownership connection lost") {
			t.Fatal(context.Cause(ctx))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ownership loss not detected")
	}
	<-done
}

func TestRunDaemonOwnershipLossStopsServing(t *testing.T) {
	db := testdb.New(t)
	otherPID, verifyOtherHeld := holdSameKeyLockInSeparateDB(t)
	original := slog.Default()
	t.Cleanup(func() { slog.SetDefault(original) })
	err := testDaemonDependencies().runDaemon(t.Context(), hostedConfig(t, db.URL), func(ctx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		// Identify and terminate only this fixture DB's dedicated owner lock session.
		pids := queryDaemonLockPIDs(t, db)
		if len(pids) != 1 || pids[0] == otherPID {
			t.Fatalf("expected 1 owner lock session distinct from other db pid=%d, got %v", otherPID, pids)
		}
		terminateDaemonLockSession(t, db, pids[0])
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("serving was not cancelled")
		}
	})
	if err == nil || !strings.Contains(err.Error(), "ownership connection lost") {
		t.Fatalf("ownership failure=%v", err)
	}
	verifyOtherHeld()
}

func TestMonitorOwnershipDetectsLockUnlock(t *testing.T) {
	db := testdb.New(t)
	d, err := openDaemonStorage(t.Context(), hostedConfig(t, db.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.close(); err != nil {
			t.Error(err)
		}
	}()
	if unlocked := testdb.QueryVal[bool](t.Context(), t, d.owner, "SELECT pg_advisory_unlock($1)", daemonLockID); !unlocked {
		t.Fatal("expected daemon advisory lock to be held and unlockable")
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	done := make(chan struct{})
	go func() { defer close(done); monitorOwnership(ctx, d.owner, cancel) }()
	select {
	case <-ctx.Done():
		if !strings.Contains(context.Cause(ctx).Error(), "advisory lock lost") {
			t.Fatal(context.Cause(ctx))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("advisory lock loss not detected")
	}
	<-done
}

func TestLocalDaemonProvisioningAndRestart(t *testing.T) {
	if _, err := embedded.FindBinDir(""); err != nil {
		t.Skipf("local-supervisor coverage requires host PostgreSQL binaries: %v", err)
	}
	dataDir := t.TempDir()
	original := slog.Default()
	t.Cleanup(func() { slog.SetDefault(original) })
	var firstID string
	for range 2 {
		cfg, err := config.Load([]string{"--data-dir=" + dataDir}, config.WithoutEnvFile(), config.WithEnviron([]string{"TOBITEN_ADMIN_USER=local-user", "TOBITEN_ADMIN_PASS=local-password"}))
		if err != nil {
			t.Fatal(err)
		}
		err = testDaemonDependencies().runDaemon(t.Context(), cfg, func(ctx context.Context, cfg *config.Config, _ *slog.Logger, _ *app.Services) error {
			// postmaster.pid records the actual socket directory, including long-path fallback.
			pid, err := os.ReadFile(filepath.Join(dataDir, "postgres", "postmaster.pid"))
			if err != nil {
				t.Fatal(err)
			}
			socketDir := strings.Split(string(pid), "\n")[4]
			conn, err := pgx.Connect(ctx, "host="+embedded.EscapeConnStringValue(socketDir)+" user=postgres dbname=postgres sslmode=disable")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			id := testdb.QueryVal[string](ctx, t, conn, "SELECT id FROM users WHERE username='local-user'")
			if firstID == "" {
				firstID = id
			} else if firstID != id {
				t.Error("local restart changed user")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(dataDir, "postgres", "postmaster.pid")); !os.IsNotExist(err) {
		t.Fatalf("local postmaster survived shutdown: %v", err)
	}
}

func TestLocalStartupConflictCleansUp(t *testing.T) {
	if _, err := embedded.FindBinDir(""); err != nil {
		t.Skipf("local-supervisor coverage requires host PostgreSQL binaries: %v", err)
	}
	t.Chdir(t.TempDir())
	load := func(args ...string) *config.Config {
		t.Helper()
		cfg, err := config.Load(args, config.WithoutEnvFile(), config.WithEnviron([]string{"TOBITEN_ADMIN_USER=alice", "TOBITEN_ADMIN_PASS=password"}))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	d, err := openDaemonStorage(t.Context(), load())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.pool.Exec(t.Context(), "INSERT INTO system_settings(key,value) VALUES ('storage.mode','\"postgres\"')"); err != nil {
		_ = d.close()
		t.Fatal(err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
	err = testDaemonDependencies().runDaemon(t.Context(), load(), func(context.Context, *config.Config, *slog.Logger, *app.Services) error {
		t.Fatal("served on identity conflict")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "restart") {
		t.Fatalf("conflict=%v", err)
	}
	if _, err := os.Stat("data/postgres/postmaster.pid"); !os.IsNotExist(err) {
		t.Fatalf("failed startup left local PostgreSQL running: %v", err)
	}
	// A pinned bootstrap mode overrides the conflicting row and can reclaim both
	// supervisor ownership and database ownership after the failed startup.
	d, err = openDaemonStorage(t.Context(), load("--storage-mode=local"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.close(); err != nil {
			t.Error(err)
		}
	}()
	count, err := postgres.NewUserRepository(d.pool).CountUsers(t.Context())
	if err != nil || count != 0 {
		t.Fatalf("conflicting startup wrote users: count=%d err=%v", count, err)
	}
}

func TestDaemonReservedCoversPathAndRelocatorWiring(t *testing.T) {
	dt := newDaemonTest(t, 25*time.Second)

	base := t.TempDir()
	canonBase, err := paths.CanonicalPath(base)
	if err != nil {
		t.Fatalf("CanonicalPath: %v", err)
	}

	dataDir := filepath.Join(canonBase, "srv-data", "data")
	cacheDir := filepath.Join(canonBase, "srv-cache", "cache")
	coversParent := filepath.Join(canonBase, "srv-covers")
	disk1 := filepath.Join(canonBase, "disk1")
	disk1Covers := filepath.Join(disk1, "covers ")
	disk1CoversTrimmed := filepath.Join(disk1, "covers")
	disk2Covers := filepath.Join(canonBase, "disk2", "covers")
	// Set up link -> other/nested so rawCovers with surrounding whitespace and "link/../covers"
	// cleans to coversParent/covers, which is a symlink initially pointing to disk1Covers
	// (whose directory name intentionally ends in whitespace).
	if err := os.MkdirAll(filepath.Join(coversParent, "other", "nested"), 0o755); err != nil {
		t.Fatalf("MkdirAll(nested): %v", err)
	}
	if err := os.Symlink("other/nested", filepath.Join(coversParent, "link")); err != nil {
		t.Fatalf("Symlink(link): %v", err)
	}
	uncleanedSymlinkCovers := filepath.Join(coversParent, "other", "covers")
	for _, d := range []string{dataDir, cacheDir, disk1Covers, disk1CoversTrimmed, disk2Covers, uncleanedSymlinkCovers} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	coversAlias := filepath.Join(coversParent, "covers")
	if err := os.Symlink(disk1Covers, coversAlias); err != nil {
		t.Fatalf("Symlink(coversAlias): %v", err)
	}
	rawCovers := "  " + coversParent + "/link/../covers  "

	oldRoot := filepath.Join(canonBase, "media-old")
	cbzBytes := buildTestCBZ(t, "ReservedDaemon", "One", "1")
	writeTestFile(t, filepath.Join(oldRoot, "ReservedDaemon/v01.cbz"), cbzBytes)
	writeTestFile(t, filepath.Join(disk1Covers, "ReservedDaemon/v01.cbz"), cbzBytes)

	lib, root := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Daemon Reserved Lib", oldRoot)
	sc, err := scanner.NewScanner(postgres.NewTransactor(dt.db.Pool), scanner.Options{})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	if res, err := sc.ScanLibrary(dt.ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 1 {
		t.Fatalf("seed ScanLibrary = (%+v, %v)", res, err)
	}

	// Enqueue a RELOCATE_ROOT job directly targeting disk1Covers before daemon startup,
	// simulating a queued job carried across a storage configuration change or upgrade.
	jobRepo := postgres.NewJobRepository(dt.db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	queuedRelocID, err := seedDaemonRelocateJob(dt.ctx, jobSvc, lib.ID, root.ID, []byte(disk1Covers))
	if err != nil {
		t.Fatalf("seedDaemonRelocateJob: %v", err)
	}

	// Redirect the storage alias between service assembly (buildDaemonServices) and job
	// assembly (startDaemonJobs) to verify CoverCache, ConfigService, and Relocator all
	// stay bound to the single resolved startup identity (disk1Covers).
	origStartJobs := dt.deps.startDaemonJobs
	dt.deps.startDaemonJobs = func(jobsCtx context.Context, cancelCause context.CancelCauseFunc, pool *pgxpool.Pool, c *config.Config, appServices *app.Services) (*daemonWorkers, error) {
		if err := os.Remove(coversAlias); err != nil {
			return nil, err
		}
		if err := os.Symlink(disk2Covers, coversAlias); err != nil {
			return nil, err
		}
		return origStartJobs(jobsCtx, cancelCause, pool, c, appServices)
	}

	admin := &domain.Principal{
		User:        domain.User{ID: "", Username: "sys"},
		Permissions: []domain.Permission{domain.PermissionLibraryAdmin},
	}

	dt.serve(func(serveCtx context.Context, liveCfg *config.Config, _ *slog.Logger, appSvcs *app.Services) error {
		ds := *dt.ds
		if ds.coverCache == nil {
			return errors.New("cover cache was not initialized")
		}
		if liveCfg.CoversDir != rawCovers {
			return errors.New("daemon mutated configured CoversDir")
		}

		// Subsequent cover writes continue targeting disk1Covers (not disk1CoversTrimmed or disk2Covers).
		written, err := ds.coverCache.Put(
			serveCtx,
			tobitenimage.ArchiveCoverKey("0123456789abcdef", 0, tobitenimage.DefaultCoverOptions()),
			[]byte("cover-bytes"),
		)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(written.Path, disk1Covers+string(filepath.Separator)) {
			return errors.New("cover write escaped startup directory identity after symlink redirect")
		}
		if entries, err := os.ReadDir(disk1CoversTrimmed); err != nil || len(entries) != 0 {
			return errors.New("trimmed sibling unexpectedly received cover cache writes")
		}
		if entries, err := os.ReadDir(disk2Covers); err != nil || len(entries) != 0 {
			return errors.New("redirected symlink target unexpectedly received cover cache writes")
		}

		// The queued relocation into disk1Covers must fail permanently in the production-wired
		// relocator worker even though coversAlias changed before startDaemonJobs ran.
		gotJob := waitDaemonJobState(serveCtx, t, jobRepo, queuedRelocID, domain.JobStateFailed)
		if gotJob.LastError == nil || !strings.Contains(*gotJob.LastError, roots.ErrPathOverlap.Error()) {
			return errors.New("queued relocation failed without ErrPathOverlap")
		}
		gotRoot, err := postgres.NewLibraryRepository(dt.db.Pool).GetLibraryRootByID(serveCtx, root.ID)
		if err != nil {
			return err
		}
		if !bytes.Equal(gotRoot.Path.Bytes, []byte(oldRoot)) {
			return errors.New("root path mutated after failed relocation")
		}

		// LibraryConfigService must also reject disk1Covers (and its ancestor/descendant)
		// even after the coversAlias symlink was redirected to disk2Covers, while allowing
		// the trimmed sibling, uncleanedSymlinkCovers, and disk2Covers.
		for _, reserved := range []string{disk1, disk1Covers, filepath.Join(disk1Covers, "ab")} {
			if _, err := appSvcs.LibraryConfig.CreateLibrary(serveCtx, admin, app.CreateLibraryRequest{
				Name:  "Conflict-" + filepath.Base(reserved),
				Roots: [][]byte{[]byte(reserved)},
			}); !errors.Is(err, app.ErrConflict) || !errors.Is(err, roots.ErrPathOverlap) {
				return errors.New("CreateLibrary did not reject effective covers directory")
			}
			if _, err := appSvcs.LibraryConfig.AddRoot(serveCtx, admin, app.AddLibraryRootRequest{
				LibraryID: lib.ID,
				Path:      []byte(reserved),
			}); !errors.Is(err, app.ErrConflict) || !errors.Is(err, roots.ErrPathOverlap) {
				return errors.New("AddRoot did not reject effective covers directory")
			}
			if _, err := appSvcs.LibraryConfig.RelocateRoot(serveCtx, admin, app.RelocateRootRequest{
				RootID: root.ID,
				Path:   []byte(reserved),
			}); !errors.Is(err, app.ErrConflict) || !errors.Is(err, roots.ErrPathOverlap) {
				return errors.New("RelocateRoot did not reject effective covers directory")
			}
		}

		if _, err := appSvcs.LibraryConfig.CreateLibrary(serveCtx, admin, app.CreateLibraryRequest{
			Name:  "Trimmed Sibling OK",
			Roots: [][]byte{[]byte(disk1CoversTrimmed)},
		}); err != nil {
			return err
		}
		if _, err := appSvcs.LibraryConfig.CreateLibrary(serveCtx, admin, app.CreateLibraryRequest{
			Name:  "Uncleaned Symlink Sibling OK",
			Roots: [][]byte{[]byte(uncleanedSymlinkCovers)},
		}); err != nil {
			return err
		}
		if _, err := appSvcs.LibraryConfig.CreateLibrary(serveCtx, admin, app.CreateLibraryRequest{
			Name:  "Redirected Alias Target OK",
			Roots: [][]byte{[]byte(disk2Covers)},
		}); err != nil {
			return err
		}
		return nil
	},
		"TOBITEN_DATA_DIR="+dataDir,
		"TOBITEN_COVERS_DIR="+rawCovers,
		"TOBITEN_CACHE_DIR="+cacheDir,
	)
}

func TestDaemonStartupRelocatorSurvivesAliasResolutionFailure(t *testing.T) {
	dt := newDaemonTest(t, 25*time.Second)

	base := t.TempDir()
	canonBase, err := paths.CanonicalPath(base)
	if err != nil {
		t.Fatalf("CanonicalPath: %v", err)
	}

	dataDir := filepath.Join(canonBase, "srv-data", "data")
	cacheDir := filepath.Join(canonBase, "srv-cache", "cache")
	coversParent := filepath.Join(canonBase, "srv-covers")
	disk1Covers := filepath.Join(canonBase, "disk1", "covers ")
	for _, d := range []string{dataDir, cacheDir, coversParent, disk1Covers} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	coversAlias := filepath.Join(coversParent, "covers")
	if err := os.Symlink(disk1Covers, coversAlias); err != nil {
		t.Fatalf("Symlink(coversAlias): %v", err)
	}

	oldRoot := filepath.Join(canonBase, "media-old")
	cbzBytes := buildTestCBZ(t, "LoopDaemon", "One", "1")
	writeTestFile(t, filepath.Join(oldRoot, "LoopDaemon/v01.cbz"), cbzBytes)
	writeTestFile(t, filepath.Join(disk1Covers, "LoopDaemon/v01.cbz"), cbzBytes)

	lib, root := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Daemon Loop Lib", oldRoot)
	sc, err := scanner.NewScanner(postgres.NewTransactor(dt.db.Pool), scanner.Options{})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	if res, err := sc.ScanLibrary(dt.ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 1 {
		t.Fatalf("seed ScanLibrary = (%+v, %v)", res, err)
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	queuedRelocID, err := seedDaemonRelocateJob(dt.ctx, jobSvc, lib.ID, root.ID, []byte(disk1Covers))
	if err != nil {
		t.Fatalf("seedDaemonRelocateJob: %v", err)
	}

	// Replace coversAlias with a symlink loop after service assembly (buildDaemonServices)
	// and before job assembly (startDaemonJobs) so any second lookup of the configured
	// alias during worker construction would fail with ELOOP.
	origStartJobs := dt.deps.startDaemonJobs
	dt.deps.startDaemonJobs = func(jobsCtx context.Context, cancelCause context.CancelCauseFunc, pool *pgxpool.Pool, c *config.Config, appServices *app.Services) (*daemonWorkers, error) {
		if err := os.Remove(coversAlias); err != nil {
			return nil, err
		}
		if err := os.Symlink(filepath.Base(coversAlias), coversAlias); err != nil {
			return nil, err
		}
		return origStartJobs(jobsCtx, cancelCause, pool, c, appServices)
	}

	admin := &domain.Principal{
		User:        domain.User{ID: "", Username: "sys"},
		Permissions: []domain.Permission{domain.PermissionLibraryAdmin},
	}

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, appSvcs *app.Services) error {
		ds := *dt.ds
		if ds.coverCache == nil {
			return errors.New("cover cache was not initialized")
		}
		written, err := ds.coverCache.Put(
			serveCtx,
			tobitenimage.ArchiveCoverKey("0123456789abcdef", 0, tobitenimage.DefaultCoverOptions()),
			[]byte("cover-bytes"),
		)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(written.Path, disk1Covers+string(filepath.Separator)) {
			return errors.New("cover cache did not keep startup directory identity")
		}
		gotJob := waitDaemonJobState(serveCtx, t, jobRepo, queuedRelocID, domain.JobStateFailed)
		if gotJob.LastError == nil || !strings.Contains(*gotJob.LastError, roots.ErrPathOverlap.Error()) {
			return errors.New("queued relocation failed without ErrPathOverlap")
		}
		gotRoot, err := postgres.NewLibraryRepository(dt.db.Pool).GetLibraryRootByID(serveCtx, root.ID)
		if err != nil {
			return err
		}
		if !bytes.Equal(gotRoot.Path.Bytes, []byte(oldRoot)) {
			return errors.New("root path mutated after failed relocation")
		}
		if _, err := appSvcs.LibraryConfig.AddRoot(serveCtx, admin, app.AddLibraryRootRequest{
			LibraryID: lib.ID,
			Path:      []byte(disk1Covers),
		}); !errors.Is(err, app.ErrConflict) || !errors.Is(err, roots.ErrPathOverlap) {
			return errors.New("AddRoot did not reject captured covers directory")
		}
		return nil
	},
		"TOBITEN_DATA_DIR="+dataDir,
		"TOBITEN_COVERS_DIR="+coversAlias,
		"TOBITEN_CACHE_DIR="+cacheDir,
	)
}
