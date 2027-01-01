package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/roots"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/mount"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRunDaemon_WatchersStartAfterRecoveryAndStopBeforeStorageCleanup(t *testing.T) {
	dt := newDaemonTest(t, 20*time.Second)

	rootDir1 := filepath.Join(t.TempDir(), "slow-nas-1")
	rootDir2 := filepath.Join(t.TempDir(), "slow-nas-2")
	writeTestFile(t, filepath.Join(rootDir1, "Vol01.cbz"), buildTestCBZ(t, "Slow", "One", "1"))
	writeTestFile(t, filepath.Join(rootDir2, "Vol02.cbz"), buildTestCBZ(t, "Slow", "Two", "2"))
	seedTestLibrary(dt.ctx, t, dt.db.Pool, "Slow NAS Library 1", rootDir1)
	seedTestLibrary(dt.ctx, t, dt.db.Pool, "Slow NAS Library 2", rootDir2)

	// Seed an interrupted RUNNING SCAN job so runner.Recover must reconcile it before watchers start.
	jobRepo := postgres.NewJobRepository(dt.db.Pool)
	t0 := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	seeded := &domain.Job{
		Kind:        domain.JobKindScan,
		Payload:     []byte(`{"library_id":"lib-lifecycle"}`),
		MaxAttempts: 3,
		CreatedAt:   t0,
		RunAfter:    t0,
	}
	if _, err := jobRepo.Enqueue(dt.ctx, seeded); err != nil {
		t.Fatalf("Enqueue seeded job: %v", err)
	}
	if _, err := jobRepo.ClaimNext(dt.ctx, domain.JobKindScan, t0.Add(time.Second)); err != nil {
		t.Fatalf("ClaimNext seeded job: %v", err)
	}

	var mu sync.Mutex
	var order []string
	record := func(step string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, step)
	}

	var dbPool *pgxpool.Pool

	dt.deps.buildDaemonRegistry = func(cfg *config.Config, services *app.Services, _ RegistryDeps) module.Registry {
		reg := BuildRegistryWithServices(cfg, services)
		_ = reg.Register(&module.SimpleModule{
			ModuleName: "test-lifecycle-probe",
			Jobs: []module.JobKind{
				module.JobKindSpec{
					Kind:             domain.JobKindScan,
					Policy:           domain.JobResumeRestart,
					RequireReconcile: true,
					ReconcileHook: domain.JobReconcileFunc(func(hookCtx context.Context, job domain.Job) (domain.JobReconcileOutcome, error) {
						record("recover")
						return domain.JobReconcileOutcome{Action: domain.JobReconcileFailed, Error: "test-reconciled"}, nil
					}),
				},
			},
		})
		return reg
	}

	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	var releaseProbeOnce sync.Once
	releaseProbeFn := func() {
		releaseProbeOnce.Do(func() { close(releaseProbe) })
	}
	t.Cleanup(releaseProbeFn)

	var probeOnce sync.Once
	var probeCalls atomic.Int32
	var watcherRunCtx atomic.Pointer[context.Context]

	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, cfg *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		repo := postgres.NewLibraryRepository(pool)
		return scanner.NewWatcher(scanner.WatcherOptions{
			Roots: contextCapturingRootLister{
				inner: repo,
				onList: func(listCtx context.Context) {
					watcherRunCtx.CompareAndSwap(nil, &listCtx)
				},
			},
			Trigger:      ds.jobs,
			PollInterval: 50 * time.Millisecond,
			MountDetector: scanner.MountDetectorFunc(func([]byte) (mount.FilesystemInfo, error) {
				probeCalls.Add(1)
				probeOnce.Do(func() {
					close(probeEntered)
					select {
					case <-releaseProbe:
					case <-dt.ctx.Done():
					}
				})
				return mount.FilesystemInfo{Type: "nfs", IsNetwork: true}, nil
			}),
		})
	}

	dt.deps.startDaemonWatchers = func(wCtx context.Context, pool *pgxpool.Pool, cfg *config.Config, ds *daemonServices) (*daemonWatchers, error) {
		mu.Lock()
		recovered := slices.Contains(order, "recover")
		mu.Unlock()
		if !recovered {
			return nil, errors.New("startDaemonWatchers ran before job recovery completed")
		}
		dbPool = pool
		w, err := dt.deps.runDaemonWatchers(wCtx, pool, cfg, ds)
		if err != nil {
			return nil, err
		}
		record("watcher_start")
		return w, nil
	}

	dt.deps.stopDaemonWatchers = func(w *daemonWatchers) {
		if dbPool == nil {
			t.Error("expected live pool before watcher stop")
		} else if err := dbPool.Ping(context.Background()); err != nil {
			t.Errorf("storage pool already closed before watcher stop: %v", err)
		}
		if pids := queryDaemonLockPIDs(t, dt.db); len(pids) != 1 {
			t.Errorf("expected daemon advisory lock held during watcher stop, got pids=%v", pids)
		}
		// Start watcher shutdown while the first mount probe is still blocked, verify Stop
		// cancels the watcher context immediately and waits to join the in-flight probe,
		// then release the first probe so any second root is skipped.
		stopDone := make(chan struct{})
		go func() {
			w.stopAndWait()
			close(stopDone)
		}()
		if runCtxPtr := watcherRunCtx.Load(); runCtxPtr == nil {
			t.Error("expected watcher run context captured before mount probe")
		} else {
			select {
			case <-(*runCtxPtr).Done():
			case <-time.After(2 * time.Second):
				t.Error("watcher Stop did not cancel watcher context while first mount probe was blocked")
			}
		}
		select {
		case <-stopDone:
			t.Error("watcher Stop returned before blocked first mount probe finished")
		default:
		}
		releaseProbeFn()
		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Error("watcher Stop timed out during shutdown")
		}
		if dbPool != nil {
			if err := dbPool.Ping(context.Background()); err != nil {
				t.Errorf("storage pool closed before watcher join finished: %v", err)
			}
		}
		if pids := queryDaemonLockPIDs(t, dt.db); len(pids) != 1 {
			t.Errorf("expected daemon advisory lock still held right after watcher stop, got pids=%v", pids)
		}
		record("watcher_stop")
	}

	dt.serve(func(_ context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		record("serve")
		// HTTP serving must begin before the held initial mount probe returns.
		select {
		case <-probeEntered:
		case <-time.After(2 * time.Second):
			return errors.New("background watcher did not reach initial mount probe")
		}
		return nil
	})

	if gotProbes := probeCalls.Load(); gotProbes != 1 {
		t.Fatalf("mount probe calls = %d, want 1 (second root must not be probed after shutdown begins)", gotProbes)
	}

	// pgx Close sends Terminate and closes the client socket without waiting for PostgreSQL
	// to finish backend teardown; wait boundedly for server-side lock release.
	var pids []int32
	releaseDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(releaseDeadline) {
		pids = queryDaemonLockPIDs(t, dt.db)
		if len(pids) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(pids) != 0 {
		t.Fatalf("daemon advisory lock remained held after shutdown: pids=%v", pids)
	}

	wantOrder := []string{"recover", "watcher_start", "serve", "watcher_stop"}
	mu.Lock()
	gotOrder := slices.Clone(order)
	mu.Unlock()
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("lifecycle order = %v, want %v", gotOrder, wantOrder)
	}
}

type contextCapturingRootLister struct {
	inner  scanner.RootLister
	onList func(context.Context)
}

func (c contextCapturingRootLister) ListAllLibraryRoots(ctx context.Context) ([]domain.LibraryRoot, error) {
	if c.onList != nil {
		c.onList(ctx)
	}
	return c.inner.ListAllLibraryRoots(ctx)
}

func TestRunDaemon_PollingWatcherTriggersDurableAutomaticScan(t *testing.T) {
	dt := newDaemonTest(t, 20*time.Second)

	rootDir := filepath.Join(t.TempDir(), "nas-manga")
	writeTestFile(t, filepath.Join(rootDir, "Horizon/Vol01.cbz"), buildTestCBZ(t, "Horizon", "One", "1"))
	lib, _ := seedTestLibrary(dt.ctx, t, dt.db.Pool, "NAS Polling Library", rootDir)

	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		return scanner.NewWatcher(scanner.WatcherOptions{
			Roots:   postgres.NewLibraryRepository(pool),
			Trigger: ds.jobs,
			MountDetector: scanner.MountDetectorFunc(func([]byte) (mount.FilesystemInfo, error) {
				return mount.FilesystemInfo{Type: "nfs", IsNetwork: true}, nil
			}),
			PollInterval:   15 * time.Millisecond,
			DebounceWindow: 45 * time.Millisecond,
			Logger:         slog.Default(),
		})
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		kindScan := domain.JobKindScan
		// Unchanged baseline must not enqueue any SCAN across multiple ticks.
		time.Sleep(75 * time.Millisecond)
		existing, err := jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
		if err != nil {
			return err
		}
		if len(existing) != 0 {
			return fmt.Errorf("expected 0 baseline SCAN jobs, got %d", len(existing))
		}

		// Create multiple files within one debounce window -> single automatic SCAN.
		writeTestFile(t, filepath.Join(rootDir, "Horizon/Vol02.cbz"), buildTestCBZ(t, "Horizon", "Two", "2"))
		writeTestFile(t, filepath.Join(rootDir, "Horizon/Vol03.cbz"), buildTestCBZ(t, "Horizon", "Three", "3"))

		var scanJobs []domain.Job
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			scanJobs, err = jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return err
			}
			if len(scanJobs) > 0 && scanJobs[0].State == domain.JobStateSucceeded {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(scanJobs) != 1 {
			return fmt.Errorf("got %d SCAN jobs after burst, want 1", len(scanJobs))
		}
		job := scanJobs[0]
		if job.State != domain.JobStateSucceeded {
			return fmt.Errorf("SCAN job state = %s, want SUCCEEDED", job.State)
		}
		if job.CreatedBy != nil {
			return fmt.Errorf("SCAN job CreatedBy = %v, want nil", *job.CreatedBy)
		}
		wantDedupe := "SCAN:" + lib.ID
		if job.DedupeKey == nil || *job.DedupeKey != wantDedupe {
			return fmt.Errorf("SCAN job DedupeKey = %v, want %q", job.DedupeKey, wantDedupe)
		}

		// Verify newly added files were indexed into the catalogue.
		if volumeCount := testdb.QueryVal[int](serveCtx, t, dt.db, `SELECT COUNT(*) FROM volumes WHERE library_id = $1`, lib.ID); volumeCount != 3 {
			return fmt.Errorf("indexed volumes = %d, want 3", volumeCount)
		}
		return nil
	})
}

func TestRunDaemon_PollingWatcherRetriesAfterRelocationAndRunningScan(t *testing.T) {
	dt := newDaemonTest(t, 20*time.Second)

	rootDir := filepath.Join(t.TempDir(), "nas-retry")
	relocTarget := filepath.Join(t.TempDir(), "nas-retry-reloc")
	writeTestFile(t, filepath.Join(rootDir, "Horizon/Vol01.cbz"), buildTestCBZ(t, "Horizon", "One", "1"))
	writeTestFile(t, filepath.Join(relocTarget, "Horizon/Vol01.cbz"), buildTestCBZ(t, "Horizon", "One", "1"))
	lib, root := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Retry Polling Library", rootDir)

	relocStarted := make(chan struct{})
	releaseReloc := make(chan struct{})
	var releaseRelocOnce sync.Once
	releaseRelocFn := func() {
		releaseRelocOnce.Do(func() { close(releaseReloc) })
	}
	t.Cleanup(releaseRelocFn)

	var relocOnce sync.Once
	dt.deps.newDaemonRelocator = func(pool *pgxpool.Pool, _ *config.Config) (*roots.Relocator, error) {
		return roots.NewRelocator(postgres.NewTransactor(pool), roots.RelocatorOptions{
			OnBeforeVerify: func(hookCtx context.Context, _ domain.Job) error {
				relocOnce.Do(func() {
					close(relocStarted)
					select {
					case <-releaseReloc:
					case <-hookCtx.Done():
					case <-dt.ctx.Done():
					}
				})
				return nil
			},
		})
	}

	scanHoldEntered := make(chan struct{})
	releaseHeldScan := make(chan struct{})
	var releaseHeldScanOnce sync.Once
	releaseHeldScanFn := func() {
		releaseHeldScanOnce.Do(func() { close(releaseHeldScan) })
	}
	t.Cleanup(releaseHeldScanFn)

	var holdScanOnce sync.Once
	var holdFirstRead atomic.Bool
	dt.stubScanner(func(pool *pgxpool.Pool, _ *config.Config) (*scanner.Scanner, error) {
		return scanner.NewScanner(postgres.NewTransactor(pool), scanner.Options{
			ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
				if holdFirstRead.Load() {
					holdScanOnce.Do(func() {
						close(scanHoldEntered)
						select {
						case <-releaseHeldScan:
						case <-dt.ctx.Done():
						}
					})
				}
				return os.ReadDir(string(rawDir))
			},
		})
	})

	var (
		trigMu        sync.Mutex
		triggerTrials int
	)
	getTriggerTrials := func() int {
		trigMu.Lock()
		defer trigMu.Unlock()
		return triggerTrials
	}

	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		return scanner.NewWatcher(scanner.WatcherOptions{
			Roots:          postgres.NewLibraryRepository(pool),
			Trigger:        ds.jobs,
			PollInterval:   15 * time.Millisecond,
			DebounceWindow: 30 * time.Millisecond,
			RetryInterval:  30 * time.Millisecond,
			MountDetector: scanner.MountDetectorFunc(func([]byte) (mount.FilesystemInfo, error) {
				return mount.FilesystemInfo{Type: "nfs", IsNetwork: true}, nil
			}),
			OnTrigger: func(libraryID, _ string, _ error) {
				if libraryID == lib.ID {
					trigMu.Lock()
					triggerTrials++
					trigMu.Unlock()
				}
			},
		})
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, appSvcs *app.Services) error {
		defer releaseRelocFn()
		defer releaseHeldScanFn()

		ds := *dt.ds
		kindScan := domain.JobKindScan
		admin := &domain.Principal{
			User:        domain.User{Username: "sys"},
			Permissions: []domain.Permission{domain.PermissionLibraryAdmin},
		}

		// Let the background watcher establish its initial baseline.
		time.Sleep(50 * time.Millisecond)

		// Phase 1: Active RELOCATE_ROOT rejects SCAN; watcher retains pending change and retries once relocation ends.
		relocJobID, err := appSvcs.LibraryConfig.RelocateRoot(serveCtx, admin, app.RelocateRootRequest{
			RootID: root.ID,
			Path:   []byte(relocTarget),
		})
		if err != nil {
			return fmt.Errorf("RelocateRoot: %w", err)
		}
		select {
		case <-relocStarted:
		case <-time.After(3 * time.Second):
			return errors.New("relocation job did not enter OnBeforeVerify")
		}

		writeTestFile(t, filepath.Join(rootDir, "Horizon/Vol02.cbz"), buildTestCBZ(t, "Horizon", "Two", "2"))
		writeTestFile(t, filepath.Join(relocTarget, "Horizon/Vol02.cbz"), buildTestCBZ(t, "Horizon", "Two", "2"))

		deadline := time.Now().Add(3 * time.Second)
		for getTriggerTrials() < 2 && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if getTriggerTrials() < 2 {
			return fmt.Errorf("expected at least 2 deferred trigger retries during relocation, got %d", getTriggerTrials())
		}
		scansDuringReloc, err := jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
		if err != nil {
			return err
		}
		if len(scansDuringReloc) != 0 {
			return fmt.Errorf("expected 0 SCAN jobs during active relocation, got %d", len(scansDuringReloc))
		}

		releaseRelocFn()
		waitDaemonJobState(serveCtx, t, jobRepo, relocJobID, domain.JobStateSucceeded)

		var scanJobs []domain.Job
		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			scanJobs, err = jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return err
			}
			if len(scanJobs) == 1 && scanJobs[0].State == domain.JobStateSucceeded {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(scanJobs) != 1 || scanJobs[0].State != domain.JobStateSucceeded {
			return fmt.Errorf("after relocation: scanJobs = %+v, want 1 SUCCEEDED", scanJobs)
		}
		if scanJobs[0].CreatedBy != nil {
			return fmt.Errorf("after relocation: CreatedBy = %v, want nil", *scanJobs[0].CreatedBy)
		}

		if volumeCount := testdb.QueryVal[int](serveCtx, t, dt.db, `SELECT COUNT(*) FROM volumes WHERE library_id = $1`, lib.ID); volumeCount != 2 {
			return fmt.Errorf("volumes after post-relocation scan = %d, want 2", volumeCount)
		}

		// Phase 2: Change observed while an older SCAN is already RUNNING retries and triggers one follow-up SCAN.
		holdFirstRead.Store(true)
		manualScanID, err := ds.triggerScan(serveCtx, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			return fmt.Errorf("manual TriggerScan: %w", err)
		}
		select {
		case <-scanHoldEntered:
		case <-time.After(3 * time.Second):
			return errors.New("held running scan did not enter ReadDir")
		}

		trialsBefore := getTriggerTrials()
		writeTestFile(t, filepath.Join(relocTarget, "Horizon/Vol03.cbz"), buildTestCBZ(t, "Horizon", "Three", "3"))

		deadline = time.Now().Add(3 * time.Second)
		for getTriggerTrials() < trialsBefore+2 && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if getTriggerTrials() < trialsBefore+2 {
			return fmt.Errorf("expected at least 2 deferred trigger retries while SCAN running, got %d", getTriggerTrials()-trialsBefore)
		}

		holdFirstRead.Store(false)
		releaseHeldScanFn()
		waitDaemonJobState(serveCtx, t, jobRepo, manualScanID, domain.JobStateSucceeded)

		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			scanJobs, err = jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return err
			}
			if len(scanJobs) >= 3 && scanJobs[0].State == domain.JobStateSucceeded && scanJobs[1].State == domain.JobStateSucceeded && scanJobs[2].State == domain.JobStateSucceeded {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(scanJobs) != 3 {
			return fmt.Errorf("after running scan finished: got %d SCAN jobs, want 3", len(scanJobs))
		}
		// ListJobs orders newest-first, so scanJobs[0] is the automatic follow-up.
		followUp := scanJobs[0]
		if followUp.ID == manualScanID || followUp.State != domain.JobStateSucceeded || followUp.CreatedBy != nil {
			return fmt.Errorf("unexpected follow-up SCAN job: %+v (manual=%s)", followUp, manualScanID)
		}

		if volumeCount := testdb.QueryVal[int](serveCtx, t, dt.db, `SELECT COUNT(*) FROM volumes WHERE library_id = $1`, lib.ID); volumeCount != 3 {
			return fmt.Errorf("volumes after follow-up scan = %d, want 3", volumeCount)
		}
		return nil
	})
}

func TestRunDaemon_ConfiguredPollIntervalReachesProductionWatcher(t *testing.T) {
	t.Run("valid system_settings override reaches production watcher", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			raw  string
			want time.Duration
		}{
			{name: "duration string", raw: "25ms", want: 25 * time.Millisecond},
			{name: "integer seconds", raw: "30", want: 30 * time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dt := newDaemonTest(t, 0)
				putSetting(t, dt.db, scanner.PollIntervalSettingKey, tc.raw)

				var observedInterval time.Duration
				dt.deps.startDaemonWatchers = func(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config, ds *daemonServices) (*daemonWatchers, error) {
					w, err := dt.deps.runDaemonWatchers(ctx, pool, cfg, ds)
					if err == nil && w != nil && w.mount != nil {
						observedInterval = w.mount.PollInterval()
					}
					return w, err
				}

				dt.serve(func(context.Context, *config.Config, *slog.Logger, *app.Services) error {
					return nil
				})
				if observedInterval != tc.want {
					t.Fatalf("production watcher PollInterval = %v, want %v", observedInterval, tc.want)
				}
			})
		}
	})

	t.Run("invalid and overflowing system_settings poll intervals fail startup", func(t *testing.T) {
		for _, raw := range []string{"0s", "-5s", "0", "-1", "18446744074", "99999999999999999999", "not-a-duration"} {
			t.Run("raw_"+raw, func(t *testing.T) {
				dt := newDaemonTest(t, 0)
				putSetting(t, dt.db, scanner.PollIntervalSettingKey, raw)

				err := dt.serveErr(func(context.Context, *config.Config, *slog.Logger, *app.Services) error {
					return nil
				})
				if !errors.Is(err, scanner.ErrInvalidPollInterval) {
					t.Fatalf("runDaemon(%q) err = %v, want ErrInvalidPollInterval", raw, err)
				}
			})
		}
	})
}

func TestRunDaemon_LocalFSNotifyWatcherTriggersScanReleasesWatchesAndStopsCleanly(t *testing.T) {
	dt := newDaemonTest(t, 20*time.Second)

	rootDirA := filepath.Join(t.TempDir(), "local-manga-a")
	rootDirB := filepath.Join(t.TempDir(), "local-manga-b")
	subB := filepath.Join(rootDirB, "EmptySub")
	writeTestFile(t, filepath.Join(rootDirA, "SeriesA/Vol01.cbz"), buildTestCBZ(t, "SeriesA", "One", "1"))
	if err := os.MkdirAll(subB, 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", subB, err)
	}
	writeTestFile(t, filepath.Join(rootDirB, scanner.RootMarkerFilename), nil)

	lib, rootA := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Local FSNotify Library", rootDirA)
	libRepo := postgres.NewLibraryRepository(dt.db.Pool)
	rootBPath, err := domain.NewRootPathIdentity([]byte(rootDirB))
	if err != nil {
		t.Fatalf("NewRootPathIdentity(%s): %v", rootDirB, err)
	}
	rootB := domain.LibraryRoot{
		LibraryID: lib.ID,
		Path:      rootBPath,
		State:     domain.LibraryRootStateOnline,
	}
	if err := libRepo.CreateLibraryRoot(dt.ctx, &rootB); err != nil {
		t.Fatalf("CreateLibraryRoot(rootB): %v", err)
	}

	var pollTicks atomic.Int32
	var activeWatcher atomic.Pointer[scanner.Watcher]

	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		w, err := scanner.NewWatcher(scanner.WatcherOptions{
			Roots:          postgres.NewLibraryRepository(pool),
			Trigger:        ds.jobs,
			PollInterval:   time.Hour,
			DebounceWindow: 35 * time.Millisecond,
			Logger:         slog.Default(),
			OnPoll: func() {
				pollTicks.Add(1)
			},
		})
		if err == nil {
			activeWatcher.Store(w)
		}
		return w, err
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, services *app.Services) error {
		w := activeWatcher.Load()
		if w == nil {
			return errors.New("expected active daemon watcher")
		}

		// Wait for both local roots to register with fsnotify (WatchModeOS).
		waitDeadline := time.Now().Add(3 * time.Second)
		for {
			stA, okA := w.RootStatus(rootA.ID)
			stB, okB := w.RootStatus(rootB.ID)
			if okA && okB && stA.Mode == scanner.WatchModeOS && stB.Mode == scanner.WatchModeOS {
				if stA.IsNetwork || stB.IsNetwork {
					return fmt.Errorf("expected local roots (IsNetwork=false), got A=%+v B=%+v", stA, stB)
				}
				break
			}
			if time.Now().After(waitDeadline) {
				return fmt.Errorf("timed out waiting for WatchModeOS on roots (A=%+v/%v B=%+v/%v)", stA, okA, stB, okB)
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Verify initial directories are watched.
		watched := w.WatchedPaths()
		for _, wantDir := range []string{rootDirA, filepath.Join(rootDirA, "SeriesA"), rootDirB, subB} {
			if !slices.Contains(watched, wantDir) {
				return fmt.Errorf("initial WatchedPaths %v missing %q", watched, wantDir)
			}
		}

		// Create a file in a newly created subdirectory under rootDirA -> automatic SCAN runs without waiting for a poll tick.
		newSeriesDir := filepath.Join(rootDirA, "SeriesB")
		writeTestFile(t, filepath.Join(newSeriesDir, "Vol02.cbz"), buildTestCBZ(t, "SeriesB", "Two", "2"))

		kindScan := domain.JobKindScan
		var scanJobs []domain.Job
		scanDeadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(scanDeadline) {
			scanJobs, err = jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return err
			}
			if len(scanJobs) > 0 && scanJobs[0].State == domain.JobStateSucceeded {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(scanJobs) != 1 || scanJobs[0].State != domain.JobStateSucceeded {
			return fmt.Errorf("got scanJobs=%+v, want 1 SUCCEEDED", scanJobs)
		}
		if scanJobs[0].CreatedBy != nil {
			return fmt.Errorf("SCAN CreatedBy = %v, want nil", *scanJobs[0].CreatedBy)
		}
		wantDedupe := "SCAN:" + lib.ID
		if scanJobs[0].DedupeKey == nil || *scanJobs[0].DedupeKey != wantDedupe {
			return fmt.Errorf("SCAN DedupeKey = %v, want %q", scanJobs[0].DedupeKey, wantDedupe)
		}
		if !slices.Contains(w.WatchedPaths(), newSeriesDir) {
			return fmt.Errorf("WatchedPaths %v missing newly created subdir %q", w.WatchedPaths(), newSeriesDir)
		}

		if volumeCount := testdb.QueryVal[int](serveCtx, t, dt.db, `SELECT COUNT(*) FROM volumes WHERE library_id = $1`, lib.ID); volumeCount != 2 {
			return fmt.Errorf("indexed volumes = %d, want 2", volumeCount)
		}

		// Remove rootB via LibraryConfigService.RemoveRoot -> NotifySync releases rootB's watches immediately.
		adminPrincipal := &domain.Principal{
			User:        domain.User{ID: "admin-user"},
			Permissions: []domain.Permission{domain.PermissionLibraryAdmin},
		}
		if err := services.LibraryConfig.RemoveRoot(serveCtx, adminPrincipal, app.RemoveLibraryRootRequest{
			LibraryID: lib.ID,
			RootID:    rootB.ID,
		}); err != nil {
			return fmt.Errorf("RemoveRoot(rootB): %w", err)
		}

		removeDeadline := time.Now().Add(3 * time.Second)
		for {
			curWatched := w.WatchedPaths()
			_, stillTracked := w.RootStatus(rootB.ID)
			if !stillTracked && !slices.Contains(curWatched, rootDirB) && !slices.Contains(curWatched, subB) {
				break
			}
			if time.Now().After(removeDeadline) {
				return fmt.Errorf("rootB watches remained after RemoveRoot: tracked=%v watched=%v", stillTracked, curWatched)
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Mutating removed rootDirB must not enqueue another SCAN.
		writeTestFile(t, filepath.Join(subB, "Ignored.cbz"), buildTestCBZ(t, "Ignored", "One", "1"))
		time.Sleep(80 * time.Millisecond)
		scanJobsAfterRemove, err := jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
		if err != nil {
			return err
		}
		if len(scanJobsAfterRemove) != 1 {
			return fmt.Errorf("got %d SCAN jobs after mutating removed rootB, want 1", len(scanJobsAfterRemove))
		}
		if gotPolls := pollTicks.Load(); gotPolls != 0 {
			return fmt.Errorf("pollTicks = %d, want 0", gotPolls)
		}
		return nil
	})

	w := activeWatcher.Load()
	if w == nil {
		t.Fatal("expected captured watcher")
	}
	if got := w.WatchedPaths(); len(got) != 0 {
		t.Fatalf("WatchedPaths after daemon shutdown = %v, want empty", got)
	}

	// Verify no watcher or fsnotify goroutine remains running after daemon shutdown.
	stopDeadline := time.Now().Add(2 * time.Second)
	for {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		stacks := string(buf[:n])
		hasLeak := strings.Contains(stacks, "(*Watcher).runLoop") ||
			strings.Contains(stacks, "(*fsnotifyOSWatcher).readLoop") ||
			strings.Contains(stacks, "fsnotify.(*inotify).readEvents") ||
			strings.Contains(stacks, "fsnotify.(*kqueue).readEvents")
		if !hasLeak {
			break
		}
		if time.Now().After(stopDeadline) {
			t.Fatalf("watcher or fsnotify goroutine remained after daemon shutdown:\n%s", stacks)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRunDaemon_LocalFSNotifyWatcherIndexesAndRenamesTemporaryNamedFolder(t *testing.T) {
	dt := newDaemonTest(t, 20*time.Second)

	rootDir := filepath.Join(t.TempDir(), "local-tempdirs")
	tildeDir := filepath.Join(rootDir, "Higurashi ~Onikakushi-hen~")
	partDir := filepath.Join(rootDir, "Series.part")
	dollarDir := filepath.Join(rootDir, "~$Drafts")
	reservedDir := filepath.Join(rootDir, ".tobiten-tmp-1")

	writeTestFile(t, filepath.Join(tildeDir, "Vol01.cbz"), buildTestCBZ(t, "Higurashi", "One", "1"))
	writeTestFile(t, filepath.Join(partDir, "Vol02.cbz"), buildTestCBZ(t, "PartSeries", "Two", "2"))
	writeTestFile(t, filepath.Join(dollarDir, "Vol03.cbz"), buildTestCBZ(t, "DollarSeries", "Three", "3"))
	writeTestFile(t, filepath.Join(partDir, "partial.cbz.part"), buildTestCBZ(t, "Ignored", "Part", "9"))
	writeTestFile(t, filepath.Join(reservedDir, "ignored.cbz"), buildTestCBZ(t, "Ignored", "Reserved", "8"))

	lib, root := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Temp-Named Folder Library", rootDir)

	var activeWatcher atomic.Pointer[scanner.Watcher]
	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		w, err := scanner.NewWatcher(scanner.WatcherOptions{
			Roots:          postgres.NewLibraryRepository(pool),
			Trigger:        ds.jobs,
			PollInterval:   time.Hour,
			DebounceWindow: 35 * time.Millisecond,
			Logger:         slog.Default(),
		})
		if err == nil {
			activeWatcher.Store(w)
		}
		return w, err
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)
	kindScan := domain.JobKindScan
	waitForScanCount := func(ctx context.Context, want int) ([]domain.Job, error) {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			jobs, err := jobRepo.ListJobs(ctx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return nil, err
			}
			if len(jobs) == want && jobs[0].State == domain.JobStateSucceeded {
				return jobs, nil
			}
			time.Sleep(15 * time.Millisecond)
		}
		jobs, _ := jobRepo.ListJobs(ctx, storage.JobFilter{Kind: &kindScan})
		return jobs, fmt.Errorf("timed out waiting for %d SUCCEEDED SCAN jobs, got %+v", want, jobs)
	}

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		w := activeWatcher.Load()
		if w == nil {
			return errors.New("expected active daemon watcher")
		}

		waitDeadline := time.Now().Add(3 * time.Second)
		for {
			st, ok := w.RootStatus(root.ID)
			if ok && st.Mode == scanner.WatchModeOS {
				break
			}
			if time.Now().After(waitDeadline) {
				return fmt.Errorf("timed out waiting for WatchModeOS (st=%+v ok=%v)", st, ok)
			}
			time.Sleep(10 * time.Millisecond)
		}

		watched := w.WatchedPaths()
		for _, wantDir := range []string{rootDir, tildeDir, partDir, dollarDir} {
			if !slices.Contains(watched, wantDir) {
				return fmt.Errorf("WatchedPaths %v missing %q", watched, wantDir)
			}
		}
		if slices.Contains(watched, reservedDir) {
			return fmt.Errorf("WatchedPaths %v unexpectedly includes reserved %q", watched, reservedDir)
		}

		// Trigger durable SCAN via real FSNotify event inside trailing-tilde folder.
		writeTestFile(t, filepath.Join(tildeDir, "Vol04.cbz"), buildTestCBZ(t, "Higurashi", "Four", "4"))
		if _, err := waitForScanCount(serveCtx, 1); err != nil {
			return err
		}

		if count := testdb.QueryVal[int](serveCtx, t, dt.db, `SELECT COUNT(*) FROM media_assets WHERE library_root_id = $1`, root.ID); count != 4 {
			return fmt.Errorf("indexed media_assets = %d, want 4", count)
		}
		origAssetID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = $2`,
			root.ID, "Series.part/Vol02.cbz")
		origVolumeID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT volume_id FROM media_assets WHERE id = $1`, origAssetID)

		// Temporary regular file must not trigger a new SCAN job.
		writeTestFile(t, filepath.Join(partDir, "temp.cbz.tmp"), buildTestCBZ(t, "Temp", "Skip", "0"))
		time.Sleep(100 * time.Millisecond)
		jobsAfterTemp, err := jobRepo.ListJobs(serveCtx, storage.JobFilter{Kind: &kindScan})
		if err != nil {
			return err
		}
		if len(jobsAfterTemp) != 1 {
			return fmt.Errorf("temp regular file triggered SCAN: got %d jobs, want 1", len(jobsAfterTemp))
		}

		// Rename Series.part -> Series ~Renamed~ and verify real watch-triggered SCAN preserves IDs.
		renamedDir := filepath.Join(rootDir, "Series ~Renamed~")
		if err := os.Rename(partDir, renamedDir); err != nil {
			return fmt.Errorf("Rename Series.part -> Series ~Renamed~: %w", err)
		}
		if _, err := waitForScanCount(serveCtx, 2); err != nil {
			return err
		}
		gotAssetID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = $2`,
			root.ID, "Series ~Renamed~/Vol02.cbz")
		gotVolumeID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT volume_id FROM media_assets WHERE id = $1`, gotAssetID)
		if gotAssetID != origAssetID || gotVolumeID != origVolumeID {
			return fmt.Errorf("rename lost identity: got (asset=%s vol=%s), want (asset=%s vol=%s)",
				gotAssetID, gotVolumeID, origAssetID, origVolumeID)
		}
		if missingCount := testdb.QueryVal[int](serveCtx, t, dt.db,
			`SELECT COUNT(*) FROM media_assets WHERE library_root_id = $1 AND (missing_since IS NOT NULL OR retired_at IS NOT NULL)`,
			root.ID); missingCount != 0 {
			return fmt.Errorf("unexpected missing/retired assets after rename: %d", missingCount)
		}
		if volCount := testdb.QueryVal[int](serveCtx, t, dt.db, `SELECT COUNT(*) FROM volumes WHERE library_id = $1`, lib.ID); volCount != 4 {
			return fmt.Errorf("volumes after rename = %d, want 4", volCount)
		}

		// Rename back out of temp suffix -> SeriesClean.
		cleanDir := filepath.Join(rootDir, "SeriesClean")
		if err := os.Rename(renamedDir, cleanDir); err != nil {
			return fmt.Errorf("Rename Series ~Renamed~ -> SeriesClean: %w", err)
		}
		if _, err := waitForScanCount(serveCtx, 3); err != nil {
			return err
		}
		finalAssetID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = $2`,
			root.ID, "SeriesClean/Vol02.cbz")
		finalVolumeID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT volume_id FROM media_assets WHERE id = $1`, finalAssetID)
		if finalAssetID != origAssetID || finalVolumeID != origVolumeID {
			return fmt.Errorf("rename to clean lost identity: got (asset=%s vol=%s), want (asset=%s vol=%s)",
				finalAssetID, finalVolumeID, origAssetID, origVolumeID)
		}
		return nil
	})
}

func TestRunDaemon_LocalFSNotifyWatcherRefreshesAndRemovesSidecarsOnUnchangedMedia(t *testing.T) {
	dt := newDaemonTest(t, 25*time.Second)

	rootDir := filepath.Join(t.TempDir(), "sidecar-watch")
	seriesDir := filepath.Join(rootDir, "Saga")
	mediaPath := filepath.Join(seriesDir, "Saga v01.cbz")
	mediaBytes := buildTestCBZ(t, "Saga", "One", "1")
	writeTestFile(t, mediaPath, mediaBytes)
	origInfo, err := os.Stat(mediaPath)
	if err != nil {
		t.Fatal(err)
	}

	lib, root := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Sidecar Watcher Library", rootDir)

	var activeWatcher atomic.Pointer[scanner.Watcher]
	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		w, err := scanner.NewWatcher(scanner.WatcherOptions{
			Roots:          postgres.NewLibraryRepository(pool),
			Trigger:        ds.jobs,
			PollInterval:   time.Hour,
			DebounceWindow: 35 * time.Millisecond,
			Logger:         slog.Default(),
		})
		if err == nil {
			activeWatcher.Store(w)
		}
		return w, err
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)
	kindScan := domain.JobKindScan
	waitForScanCount := func(ctx context.Context, want int) error {
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			jobs, err := jobRepo.ListJobs(ctx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return err
			}
			if len(jobs) == want && jobs[0].State == domain.JobStateSucceeded {
				return nil
			}
			time.Sleep(15 * time.Millisecond)
		}
		jobs, _ := jobRepo.ListJobs(ctx, storage.JobFilter{Kind: &kindScan})
		return fmt.Errorf("timed out waiting for %d SUCCEEDED SCAN jobs, got %+v", want, jobs)
	}

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		w := activeWatcher.Load()
		if w == nil {
			return errors.New("expected active daemon watcher")
		}
		waitDeadline := time.Now().Add(3 * time.Second)
		for {
			st, ok := w.RootStatus(root.ID)
			if ok && st.Mode == scanner.WatchModeOS {
				break
			}
			if time.Now().After(waitDeadline) {
				return fmt.Errorf("timed out waiting for WatchModeOS (st=%+v ok=%v)", st, ok)
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Trigger initial scan via real file event (Wait: initial file was created before watch, trigger once via sidecar add).
		mylarPath := filepath.Join(seriesDir, "series.json")
		fixedTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		mylar1 := []byte(`{"metadata":{"name":"Saga","publisher":"PubA","description_text":"Desc Alpha","status":"Continuing","comicid":111}}`)
		mylar2 := []byte(`{"metadata":{"name":"Saga","publisher":"PubB","description_text":"Desc Bravo","status":"Completed ","comicid":222}}`)
		if len(mylar1) != len(mylar2) {
			return fmt.Errorf("fixture size mismatch: %d vs %d", len(mylar1), len(mylar2))
		}
		writeTestFile(t, mylarPath, mylar1)
		_ = os.Chtimes(mylarPath, fixedTime, fixedTime)
		if err := waitForScanCount(serveCtx, 1); err != nil {
			return err
		}

		seriesID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM series WHERE library_id = $1 AND title = 'Saga'`, lib.ID)
		assetID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM media_assets WHERE library_root_id = $1`, root.ID)
		origDigest := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, assetID)

		gotPub := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(publisher,'') FROM series WHERE id = $1`, seriesID)
		gotSum := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(summary,'') FROM series WHERE id = $1`, seriesID)
		if gotPub != "PubA" || gotSum != "Desc Alpha" {
			return fmt.Errorf("after add: got pub=%q sum=%q, want PubA / Desc Alpha", gotPub, gotSum)
		}

		// Same-size / same-mtime replace of series.json while media stays untouched.
		writeTestFile(t, mylarPath, mylar2)
		_ = os.Chtimes(mylarPath, fixedTime, fixedTime)
		if err := waitForScanCount(serveCtx, 2); err != nil {
			return err
		}
		gotPub2 := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(publisher,'') FROM series WHERE id = $1`, seriesID)
		gotSum2 := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(summary,'') FROM series WHERE id = $1`, seriesID)
		gotStatus2 := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT status FROM series WHERE id = $1`, seriesID)
		if gotPub2 != "PubB" || gotSum2 != "Desc Bravo" || gotStatus2 != "ENDED" {
			return fmt.Errorf("after replace: got pub=%q sum=%q status=%q", gotPub2, gotSum2, gotStatus2)
		}

		// Remove series.json and verify only owned fields are released.
		if err := os.Remove(mylarPath); err != nil {
			return err
		}
		if err := waitForScanCount(serveCtx, 3); err != nil {
			return err
		}
		gotPub3 := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(publisher,'') FROM series WHERE id = $1`, seriesID)
		gotSum3 := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(summary,'') FROM series WHERE id = $1`, seriesID)
		gotStatus3 := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT status FROM series WHERE id = $1`, seriesID)
		if gotPub3 != "" || gotSum3 != "" || gotStatus3 != "ONGOING" {
			return fmt.Errorf("after remove: got pub=%q sum=%q status=%q, want empty/empty/ONGOING", gotPub3, gotSum3, gotStatus3)
		}

		// Media bytes, digest, ID, and zero asset.modified events must hold!
		curBytes, err := os.ReadFile(mediaPath)
		if err != nil || !bytes.Equal(curBytes, mediaBytes) {
			return fmt.Errorf("media file bytes changed")
		}
		curInfo, err := os.Stat(mediaPath)
		if err != nil || curInfo.Size() != origInfo.Size() || !curInfo.ModTime().Equal(origInfo.ModTime()) {
			return fmt.Errorf("media file stat changed")
		}
		curDigest := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, assetID)
		if curDigest != origDigest {
			return fmt.Errorf("asset digest changed: got %s want %s", curDigest, origDigest)
		}
		modEvents := testdb.QueryVal[int](serveCtx, t, dt.db,
			`SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.modified' AND aggregate_id = $1`, assetID)
		if modEvents != 0 {
			return fmt.Errorf("expected 0 asset.modified events, got %d", modEvents)
		}
		return nil
	})
}

func TestRunDaemon_PollingWatcherRefreshesAndRemovesSidecarsOnUnchangedMedia(t *testing.T) {
	dt := newDaemonTest(t, 25*time.Second)

	rootDir := filepath.Join(t.TempDir(), "sidecar-poll")
	seriesDir := filepath.Join(rootDir, "Saga")
	mediaPath := filepath.Join(seriesDir, "Saga v01.cbz")
	mediaBytes := buildTestCBZ(t, "Saga", "One", "1")
	writeTestFile(t, mediaPath, mediaBytes)
	origInfo, err := os.Stat(mediaPath)
	if err != nil {
		t.Fatal(err)
	}

	lib, root := seedTestLibrary(dt.ctx, t, dt.db.Pool, "Sidecar Poll Watcher Library", rootDir)

	var activeWatcher atomic.Pointer[scanner.Watcher]
	dt.deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		w, err := scanner.NewWatcher(scanner.WatcherOptions{
			Roots:   postgres.NewLibraryRepository(pool),
			Trigger: ds.jobs,
			MountDetector: scanner.MountDetectorFunc(func([]byte) (mount.FilesystemInfo, error) {
				return mount.FilesystemInfo{Type: "nfs", IsNetwork: true}, nil
			}),
			PollInterval:   40 * time.Millisecond,
			DebounceWindow: 20 * time.Millisecond,
			Logger:         slog.Default(),
		})
		if err == nil {
			activeWatcher.Store(w)
		}
		return w, err
	}

	jobRepo := postgres.NewJobRepository(dt.db.Pool)
	kindScan := domain.JobKindScan
	waitForScanCount := func(ctx context.Context, want int) error {
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			jobs, err := jobRepo.ListJobs(ctx, storage.JobFilter{Kind: &kindScan})
			if err != nil {
				return err
			}
			if len(jobs) == want && jobs[0].State == domain.JobStateSucceeded {
				return nil
			}
			time.Sleep(15 * time.Millisecond)
		}
		jobs, _ := jobRepo.ListJobs(ctx, storage.JobFilter{Kind: &kindScan})
		return fmt.Errorf("timed out waiting for %d SUCCEEDED SCAN jobs, got %+v", want, jobs)
	}

	dt.serve(func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		w := activeWatcher.Load()
		if w == nil {
			return errors.New("expected active daemon watcher")
		}
		waitDeadline := time.Now().Add(3 * time.Second)
		for {
			st, ok := w.RootStatus(root.ID)
			if ok && st.Mode == scanner.WatchModePoll {
				break
			}
			if time.Now().After(waitDeadline) {
				return fmt.Errorf("timed out waiting for WatchModePoll (st=%+v ok=%v)", st, ok)
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Allow initial poll baseline to settle cleanly.
		time.Sleep(120 * time.Millisecond)

		mylarPath := filepath.Join(seriesDir, "series.json")
		fixedTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		mylar1 := []byte(`{"metadata":{"name":"Saga","publisher":"PollA","description_text":"Poll Alpha","status":"Continuing","comicid":111}}`)
		mylar2 := []byte(`{"metadata":{"name":"Saga","publisher":"PollB","description_text":"Poll Bravo","status":"Completed ","comicid":222}}`)
		if len(mylar1) != len(mylar2) {
			return fmt.Errorf("fixture size mismatch: %d vs %d", len(mylar1), len(mylar2))
		}

		// 1. Add sidecar triggers durable SCAN job.
		writeTestFile(t, mylarPath, mylar1)
		_ = os.Chtimes(mylarPath, fixedTime, fixedTime)
		if err := waitForScanCount(serveCtx, 1); err != nil {
			return err
		}
		seriesID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM series WHERE library_id = $1 AND title = 'Saga'`, lib.ID)
		assetID := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT id FROM media_assets WHERE library_root_id = $1`, root.ID)
		origDigest := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, assetID)
		if got := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(publisher,'') FROM series WHERE id = $1`, seriesID); got != "PollA" {
			return fmt.Errorf("after poll add: got publisher=%q, want PollA", got)
		}

		// 2. Same-size/same-mtime replace triggers durable SCAN job via content hash.
		writeTestFile(t, mylarPath, mylar2)
		_ = os.Chtimes(mylarPath, fixedTime, fixedTime)
		if err := waitForScanCount(serveCtx, 2); err != nil {
			return err
		}
		if got := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(publisher,'') FROM series WHERE id = $1`, seriesID); got != "PollB" {
			return fmt.Errorf("after poll replace: got publisher=%q, want PollB", got)
		}

		// 3. Remove sidecar triggers durable SCAN job and releases owned field.
		if err := os.Remove(mylarPath); err != nil {
			return err
		}
		if err := waitForScanCount(serveCtx, 3); err != nil {
			return err
		}
		if got := testdb.QueryVal[string](serveCtx, t, dt.db, `SELECT COALESCE(publisher,'') FROM series WHERE id = $1`, seriesID); got != "" {
			return fmt.Errorf("after poll remove: got publisher=%q, want empty", got)
		}

		// Media stays completely untouched.
		curBytes, err := os.ReadFile(mediaPath)
		if err != nil || !bytes.Equal(curBytes, mediaBytes) {
			return fmt.Errorf("media file bytes changed")
		}
		curInfo, err := os.Stat(mediaPath)
		if err != nil || curInfo.Size() != origInfo.Size() || !curInfo.ModTime().Equal(origInfo.ModTime()) {
			return fmt.Errorf("media file stat changed")
		}
		curDigest := testdb.QueryVal[string](serveCtx, t, dt.db,
			`SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, assetID)
		if curDigest != origDigest {
			return fmt.Errorf("asset digest changed: got %s want %s", curDigest, origDigest)
		}
		if modEvents := testdb.QueryVal[int](serveCtx, t, dt.db,
			`SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.modified' AND aggregate_id = $1`, assetID); modEvents != 0 {
			return fmt.Errorf("expected 0 asset.modified events, got %d", modEvents)
		}
		return nil
	})
}
