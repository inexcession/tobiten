package main

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/library/curation"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/mount"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
)

// delayedStop preserves the real supervisor and its locks while exit confirmation
// is deliberately delayed. The second attempt performs the real Stop.
type delayedStop struct {
	*embedded.Supervisor
	attempts    int
	failStartup bool
	beforeStop  func()
}

func (s *delayedStop) Start(ctx context.Context) error {
	if err := s.Supervisor.Start(ctx); err != nil {
		return err
	}
	if s.failStartup {
		return errors.New("injected failure after child launch")
	}
	return nil
}

func (s *delayedStop) Stop(ctx context.Context) error {
	s.attempts++
	if s.beforeStop != nil {
		s.beforeStop()
	}
	if s.attempts == 1 {
		return errors.New("injected delayed exit confirmation")
	}
	return s.Supervisor.Stop(ctx)
}

func cleanupFixture(t *testing.T, failStartup bool) (*config.Config, **delayedStop) {
	t.Helper()
	if _, err := embedded.FindBinDir(""); err != nil {
		t.Skipf("host PostgreSQL binaries required: %v", err)
	}
	original := newLocalPostgres
	t.Cleanup(func() { newLocalPostgres = original })
	socketDir, err := os.MkdirTemp("/tmp", "tbt-cleanup-socket-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(socketDir); err != nil {
			t.Error(err)
		}
	})
	var local *delayedStop
	newLocalPostgres = func(opts embedded.Options) (localPostgres, error) {
		opts.SocketDir = socketDir
		supervisor, err := embedded.New(opts)
		if err != nil {
			return nil, err
		}
		local = &delayedStop{Supervisor: supervisor, failStartup: failStartup}
		return local, nil
	}
	cfg, err := config.Load([]string{"--data-dir=" + t.TempDir()}, config.WithEnviron(nil), config.WithoutEnvFile())
	if err != nil {
		t.Fatal(err)
	}
	return cfg, &local
}

func TestCleanupRetainsDatabaseAndLocalOwnershipOnFailedStop(t *testing.T) {
	cfg, local := cleanupFixture(t, false)
	d, err := openDaemonStorage(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.close(); err != nil {
			t.Error(err)
		}
	})
	// Pause the first stop attempt while a hosted successor tries to acquire ownership.
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	// A stop attempt must never release the DB session before confirming exit.
	(*local).beforeStop = func() {
		if d.owner.IsClosed() {
			t.Error("database owner closed before Stop")
		}
		if (*local).attempts == 1 {
			close(entered)
			<-release
		}
	}
	closed := make(chan error, 1)
	go func() { closed <- d.close() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop was not reached")
	}
	during, err := openDaemonStorage(t.Context(), hostedConfig(t, (*local).DatabaseURL()))
	if during != nil {
		_ = during.close()
	}
	close(release)
	closeErr := <-closed
	if err == nil {
		t.Fatal("hosted successor acquired ownership while Stop was delayed")
	}
	if closeErr == nil {
		t.Fatal("expected delayed stop failure")
	}
	if d.owner.IsClosed() || !(*local).Running() || !(*local).DataDirLocked() {
		t.Fatal("cleanup discarded active ownership")
	}
	// A hosted-mode successor must still be excluded from this live engine.
	successor, err := openDaemonStorage(t.Context(), hostedConfig(t, (*local).DatabaseURL()))
	if successor != nil {
		_ = successor.close()
	}
	if err == nil {
		t.Fatal("successor acquired database during failed Stop")
	}
	contender, err := embedded.New(embedded.Options{DataDir: cfg.PostgresDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := contender.Start(t.Context()); !errors.Is(err, embedded.ErrDataDirLocked) {
		t.Fatalf("local successor not excluded: %v", err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
	if !d.owner.IsClosed() || (*local).Running() || (*local).DataDirLocked() || (*local).SocketDirLocked() {
		t.Fatal("successful cleanup retained ownership")
	}
	// close remains safe to retry after successful cleanup too.
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
}

func TestStartupFailureReturnsRetryableCleanupHandle(t *testing.T) {
	cfg, local := cleanupFixture(t, true)
	d, err := openDaemonStorage(t.Context(), cfg)
	if err == nil || d == nil {
		t.Fatalf("failed startup lost its cleanup handle: d=%v err=%v", d, err)
	}
	t.Cleanup(func() {
		if err := d.close(); err != nil {
			t.Error(err)
		}
	})
	if !(*local).Running() || !(*local).DataDirLocked() || !(*local).SocketDirLocked() {
		t.Fatal("failed startup released data/socket ownership")
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
	if (*local).Running() || (*local).DataDirLocked() || (*local).SocketDirLocked() {
		t.Fatal("retry did not complete cleanup")
	}
}

func TestRunDaemonRetriesFailedCleanupBeforeReturning(t *testing.T) {
	cfg, local := cleanupFixture(t, true)
	original := slog.Default()
	t.Cleanup(func() { slog.SetDefault(original) })
	slog.SetDefault(bootstrapLogger())
	called := false
	err := runDaemon(t.Context(), cfg, func(context.Context, *config.Config, *slog.Logger, *app.Services) error { called = true; return nil })
	if err == nil || called {
		t.Fatalf("startup result err=%v served=%t", err, called)
	}
	if (*local).attempts != 2 || (*local).Running() || (*local).DataDirLocked() {
		t.Fatal("daemon returned before retry completed")
	}
}

func TestRunDaemonRetriesShutdownUntilExitConfirmed(t *testing.T) {
	cfg, local := cleanupFixture(t, false)
	original := slog.Default()
	t.Cleanup(func() { slog.SetDefault(original) })
	err := runDaemon(t.Context(), cfg, func(context.Context, *config.Config, *slog.Logger, *app.Services) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if (*local).attempts != 2 || (*local).Running() || (*local).DataDirLocked() || (*local).SocketDirLocked() {
		t.Fatal("shutdown returned before cleanup completed")
	}
}

func TestStopWithGrace_BoundsWaitAndLogsComponent(t *testing.T) {
	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })

	var logBuf syncBuffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))

	fastCompleted := false
	stopWithGrace("fast component", 200*time.Millisecond, func() {
		fastCompleted = true
	})
	if !fastCompleted {
		t.Fatal("fast component stop did not execute")
	}
	if strings.Contains(logBuf.String(), "fast component") {
		t.Fatalf("unexpected grace warning for fast component: %s", logBuf.String())
	}

	release := make(chan struct{})
	exited := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() {
		releaseOnce.Do(func() { close(release) })
	}
	t.Cleanup(func() {
		releaseFn()
		<-exited
	})

	start := time.Now()
	stopWithGrace("hung component", 40*time.Millisecond, func() {
		defer close(exited)
		<-release
	})
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("stopWithGrace took %s for hung component, expected bounded wait", elapsed)
	}
	logged := logBuf.String()
	if !strings.Contains(logged, "hung component") || !strings.Contains(logged, "shutdown grace period") {
		t.Fatalf("expected warning naming hung component, got %q", logged)
	}
}

func TestRunDaemon_ShutdownGraceExpiryLogsComponentAndLeavesJobRecoverable(t *testing.T) {
	db := testdb.New(t)
	migrateStartupDB(t, db)

	originalGrace := daemonShutdownGrace
	originalRegistryBuilder := buildDaemonRegistry
	originalLogger := slog.Default()
	t.Cleanup(func() {
		daemonShutdownGrace = originalGrace
		buildDaemonRegistry = originalRegistryBuilder
		slog.SetDefault(originalLogger)
	})
	daemonShutdownGrace = 50 * time.Millisecond

	var blockHandler atomic.Bool
	blockHandler.Store(true)
	var handlerStarted atomic.Bool
	enteredHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	handlerExited := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	releaseFn := func() {
		releaseOnce.Do(func() { close(releaseHandler) })
	}
	t.Cleanup(func() {
		releaseFn()
		if !handlerStarted.Load() {
			return
		}
		select {
		case <-handlerExited:
		case <-time.After(5 * time.Second):
			t.Error("blocked handler goroutine did not exit after release")
		}
	})

	buildDaemonRegistry = func(cfg *config.Config, services *app.Services, _ RegistryDeps) module.Registry {
		reg := BuildRegistryWithServices(cfg, services)
		_ = reg.Register(&testJobRegistrarModule{
			SimpleModule: &module.SimpleModule{
				ModuleName: "test-shutdown-grace",
				Jobs: []module.JobKind{
					module.JobKindSpec{Kind: domain.JobKindScan, Policy: domain.JobResumeRestart},
				},
			},
			register: func(r *jobs.Runner) error {
				return r.RegisterKind(jobs.KindConfig{
					Kind:         domain.JobKindScan,
					ResumePolicy: domain.JobResumeRestart,
					Handler: jobs.HandlerFunc(func(runCtx context.Context, _ *jobs.Execution) error {
						if blockHandler.Load() {
							handlerStarted.Store(true)
							defer close(handlerExited)
							enterOnce.Do(func() { close(enteredHandler) })
							<-releaseHandler
							return runCtx.Err()
						}
						return nil
					}),
				})
			},
		})
		return reg
	}

	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	jobID, err := jobService.Trigger(ctx, jobs.TriggerRequest{
		Kind:        domain.JobKindScan,
		Payload:     []byte(`{"library_id":"lib-grace"}`),
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Trigger: %v", err)
	}

	var logBuf syncBuffer
	shutdownStart := time.Time{}
	err = runDaemon(ctx, hostedConfig(t, db.URL), func(_ context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		select {
		case <-enteredHandler:
		case <-time.After(10 * time.Second):
			return errors.New("timed out waiting for job handler to enter")
		}
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))
		shutdownStart = time.Now()
		return nil
	})
	if err != nil {
		t.Fatalf("daemon 1 runDaemon err = %v", err)
	}
	if elapsed := time.Since(shutdownStart); elapsed > 5*time.Second {
		t.Fatalf("daemon 1 shutdown took %s while handler was blocked", elapsed)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "job runner") || !strings.Contains(logged, "shutdown grace period") {
		t.Fatalf("expected warning log naming job runner, got %q", logged)
	}

	releaseDeadline := time.Now().Add(5 * time.Second)
	var lockPIDs []int32
	for time.Now().Before(releaseDeadline) {
		lockPIDs = queryDaemonLockPIDs(t, db)
		if len(lockPIDs) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(lockPIDs) != 0 {
		t.Fatalf("daemon advisory lock remained held after storage cleanup: pids=%v", lockPIDs)
	}

	midJob, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJobByID mid-restart: %v", err)
	}
	if midJob.State != domain.JobStateRunning || midJob.Attempts != 1 {
		t.Fatalf("interrupted job = (state=%s, attempts=%d), want (RUNNING, 1)", midJob.State, midJob.Attempts)
	}

	// Daemon 2 recovers the interrupted RUNNING job and finishes it.
	blockHandler.Store(false)
	err = runDaemon(ctx, hostedConfig(t, db.URL), func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		recovered := waitDaemonJobState(serveCtx, t, jobRepo, jobID, domain.JobStateSucceeded)
		if recovered.Attempts != 2 {
			return errors.New("expected recovered job attempts = 2")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("daemon 2 runDaemon err = %v", err)
	}
}

func TestRunDaemon_WatcherAndCoverShutdownGraceExpiryLogsComponent(t *testing.T) {
	t.Run("mount watcher", func(t *testing.T) {
		db := testdb.New(t)
		migrateStartupDB(t, db)

		originalGrace := daemonShutdownGrace
		originalNewWatcher := newDaemonWatcher
		originalLogger := slog.Default()
		t.Cleanup(func() {
			daemonShutdownGrace = originalGrace
			newDaemonWatcher = originalNewWatcher
			slog.SetDefault(originalLogger)
		})
		daemonShutdownGrace = 50 * time.Millisecond

		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "blocked-mount")
		if err := os.MkdirAll(rootDir, 0o755); err != nil {
			t.Fatalf("mkdir root: %v", err)
		}
		seedTestLibrary(ctx, t, db.Pool, "Blocked Watcher Lib", rootDir)

		var probeStarted atomic.Bool
		enteredProbe := make(chan struct{})
		releaseProbe := make(chan struct{})
		probeExited := make(chan struct{})
		var enterOnce, releaseOnce, exitOnce sync.Once
		releaseFn := func() {
			releaseOnce.Do(func() { close(releaseProbe) })
		}
		t.Cleanup(func() {
			releaseFn()
			if !probeStarted.Load() {
				return
			}
			select {
			case <-probeExited:
			case <-time.After(5 * time.Second):
				t.Error("blocked mount detector goroutine did not exit after release")
			}
		})

		newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
			return scanner.NewWatcher(scanner.WatcherOptions{
				Roots:        postgres.NewLibraryRepository(pool),
				Trigger:      ds.jobs,
				Jobs:         postgres.NewJobRepository(pool),
				PollInterval: time.Second,
				MountDetector: scanner.MountDetectorFunc(func([]byte) (mount.FilesystemInfo, error) {
					probeStarted.Store(true)
					defer exitOnce.Do(func() { close(probeExited) })
					enterOnce.Do(func() { close(enteredProbe) })
					<-releaseProbe
					return mount.FilesystemInfo{Type: "nfs", IsNetwork: true}, nil
				}),
			})
		}

		var logBuf syncBuffer
		shutdownStart := time.Time{}
		err := runDaemon(ctx, hostedConfig(t, db.URL), func(_ context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
			select {
			case <-enteredProbe:
			case <-time.After(5 * time.Second):
				return errors.New("mount detector did not run")
			}
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))
			shutdownStart = time.Now()
			return nil
		})
		if err != nil {
			t.Fatalf("runDaemon err = %v", err)
		}
		if elapsed := time.Since(shutdownStart); elapsed > 5*time.Second {
			t.Fatalf("daemon shutdown took %s while watcher was blocked", elapsed)
		}
		logged := logBuf.String()
		if !strings.Contains(logged, "mount watcher") || !strings.Contains(logged, "shutdown grace period") {
			t.Fatalf("expected warning log naming mount watcher, got %q", logged)
		}
	})

	t.Run("cover service", func(t *testing.T) {
		db := testdb.New(t)
		migrateStartupDB(t, db)

		originalGrace := daemonShutdownGrace
		originalBuild := buildDaemonServices
		originalLogger := slog.Default()
		t.Cleanup(func() {
			daemonShutdownGrace = originalGrace
			buildDaemonServices = originalBuild
			slog.SetDefault(originalLogger)
		})
		daemonShutdownGrace = 50 * time.Millisecond

		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		coversDir := filepath.Join(t.TempDir(), "covers")
		dataDir := filepath.Join(t.TempDir(), "data")
		rootDir := filepath.Join(t.TempDir(), "cover-root")
		var pngBuf bytes.Buffer
		img := image.NewRGBA(image.Rect(0, 0, 16, 16))
		for y := range 16 {
			for x := range 16 {
				img.SetRGBA(x, y, color.RGBA{R: 10, G: 20, B: 30, A: 255})
			}
		}
		if err := png.Encode(&pngBuf, img); err != nil {
			t.Fatalf("encode png: %v", err)
		}
		var zipBuf bytes.Buffer
		zw := zip.NewWriter(&zipBuf)
		w, err := zw.Create("001.png")
		if err != nil {
			t.Fatalf("zip create: %v", err)
		}
		if _, err := w.Write(pngBuf.Bytes()); err != nil {
			t.Fatalf("zip write: %v", err)
		}
		if err := zw.Close(); err != nil {
			t.Fatalf("zip close: %v", err)
		}
		writeTestFile(t, filepath.Join(rootDir, "cover-hang.cbz"), zipBuf.Bytes())

		var openStarted atomic.Bool
		enteredOpen := make(chan struct{})
		releaseOpen := make(chan struct{})
		openExited := make(chan struct{})
		var blockOpen atomic.Bool
		var enterOnce, releaseOnce, exitOnce sync.Once
		releaseFn := func() {
			releaseOnce.Do(func() { close(releaseOpen) })
		}
		t.Cleanup(func() {
			releaseFn()
			if !openStarted.Load() {
				return
			}
			select {
			case <-openExited:
			case <-time.After(5 * time.Second):
				t.Error("blocked cover worker goroutine did not exit after release")
			}
		})

		buildDaemonServices = func(pool *pgxpool.Pool, c *config.Config, setup *bootstrap.Setup, userRepo *postgres.UserRepository) (*daemonServices, error) {
			ds, bErr := originalBuild(pool, c, setup, userRepo)
			if bErr != nil {
				return nil, bErr
			}
			coverCache, cErr := tobitenimage.NewCoverCache(coversDir)
			if cErr != nil {
				return nil, cErr
			}
			imgReg := tobitenimage.NewRegistry()
			for _, p := range buildDaemonRegistry(c, nil, RegistryDeps{}).ImagePipelines() {
				if rErr := imgReg.Register(p); rErr != nil {
					return nil, rErr
				}
			}
			formats := container.NewFormatRegistry()
			if rErr := formats.Register(cbz.Format()); rErr != nil {
				return nil, rErr
			}
			coverSvc, cErr := curation.NewCoverService(curation.CoverServiceOptions{
				ReadTx:    postgres.NewTransactor(pool),
				Cache:     coverCache,
				Pipelines: imgReg,
				Formats:   formats,
				Workers:   1,
				OpenFile: func(_ context.Context, rawPath []byte) (curation.ReadAtCloser, error) {
					if blockOpen.Load() {
						openStarted.Store(true)
						defer exitOnce.Do(func() { close(openExited) })
						enterOnce.Do(func() { close(enteredOpen) })
						<-releaseOpen
						return nil, errors.New("cover worker released after shutdown grace test")
					}
					return os.Open(string(rawPath))
				},
			})
			if cErr != nil {
				return nil, cErr
			}
			ds.cover = coverSvc
			ds.coverCache = coverCache
			return ds, nil
		}

		lib, root := seedTestLibrary(ctx, t, db.Pool, "Blocked Cover Lib", rootDir)
		tx := postgres.NewTransactor(db.Pool)
		sc, err := scanner.NewScanner(tx, scanner.Options{})
		if err != nil {
			t.Fatalf("NewScanner: %v", err)
		}
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil {
			t.Fatalf("ScanLibrary: %v", err)
		}
		var assets []domain.MediaAsset
		if err := tx.WithTx(ctx, func(st storage.Tx) error {
			var listErr error
			assets, listErr = st.CatalogueWrites().ListAssetsByRoot(ctx, root.ID)
			return listErr
		}); err != nil {
			t.Fatalf("ListAssetsByRoot: %v", err)
		}
		if len(assets) != 1 {
			t.Fatalf("assets = %d, want 1", len(assets))
		}

		var dsRef atomic.Pointer[daemonServices]
		origBuilder2 := buildDaemonServices
		buildDaemonServices = func(pool *pgxpool.Pool, c *config.Config, setup *bootstrap.Setup, userRepo *postgres.UserRepository) (*daemonServices, error) {
			ds, bErr := origBuilder2(pool, c, setup, userRepo)
			if bErr == nil {
				dsRef.Store(ds)
			}
			return ds, bErr
		}

		var logBuf syncBuffer
		shutdownStart := time.Time{}
		coverCfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
			"TOBITEN_STORAGE_MODE=postgres",
			"TOBITEN_DATABASE_URL=" + db.URL,
			"TOBITEN_ADMIN_USER=alice",
			"TOBITEN_ADMIN_PASS=initial-password",
			"TOBITEN_DATA_DIR=" + dataDir,
			"TOBITEN_COVERS_DIR=" + coversDir,
		}))
		if err != nil {
			t.Fatalf("config.Load: %v", err)
		}
		err = runDaemon(ctx, coverCfg, func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
			ds := dsRef.Load()
			if ds == nil || ds.cover == nil {
				return errors.New("expected daemonServices.cover")
			}
			var adminUser domain.User
			if err := tx.WithTx(serveCtx, func(st storage.Tx) error {
				u, gErr := st.Users().GetUserByUsername(serveCtx, "alice")
				if gErr != nil {
					return gErr
				}
				adminUser = *u
				return nil
			}); err != nil {
				return err
			}
			adminRole, _ := domain.BuiltInRoleByName(domain.RoleAdminName)
			principal := domain.NewPrincipal(adminUser, []domain.Role{adminRole}, domain.CredentialKindPassword, "c-grace", nil)

			blockOpen.Store(true)
			reqCtx, cancelReq := context.WithCancel(serveCtx)
			defer cancelReq()
			reqDone := make(chan error, 1)
			go func() {
				_, gErr := ds.cover.GetCover(reqCtx, principal, domain.ItemTypeVolume, assets[0].VolumeID)
				reqDone <- gErr
			}()
			select {
			case <-enteredOpen:
			case gErr := <-reqDone:
				return fmt.Errorf("GetCover exited before entering OpenFile: %w", gErr)
			case <-time.After(5 * time.Second):
				return errors.New("cover worker did not enter OpenFile")
			}
			cancelReq()
			if gErr := <-reqDone; !errors.Is(gErr, context.Canceled) {
				return fmt.Errorf("expected context.Canceled after cancelling cover wait, got %v", gErr)
			}
			select {
			case <-openExited:
				return errors.New("cover worker exited before shutdown started")
			default:
			}
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})))
			shutdownStart = time.Now()
			return nil
		})
		if err != nil {
			t.Fatalf("runDaemon err = %v", err)
		}
		if elapsed := time.Since(shutdownStart); elapsed > 5*time.Second {
			t.Fatalf("daemon shutdown took %s while cover worker was blocked", elapsed)
		}
		logged := logBuf.String()
		if !strings.Contains(logged, "cover service") || !strings.Contains(logged, "shutdown grace period") {
			t.Fatalf("expected warning log naming cover service, got %q", logged)
		}
		releaseDeadline := time.Now().Add(5 * time.Second)
		var lockPIDs []int32
		for time.Now().Before(releaseDeadline) {
			lockPIDs = queryDaemonLockPIDs(t, db)
			if len(lockPIDs) == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(lockPIDs) != 0 {
			t.Fatalf("daemon advisory lock remained held after cover shutdown grace expiry: pids=%v", lockPIDs)
		}
		select {
		case <-openExited:
			t.Fatal("cover worker exited without release during shutdown")
		default:
		}
	})
}
