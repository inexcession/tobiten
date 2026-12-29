package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"image/jpeg"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/image/purego"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/library/curation"
	"github.com/inexcession/tobiten/internal/library/roots"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestDaemonArchiveLifecycle_ExtractCacheReconcileRestartAndZeroBudget(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	dataDir := filepath.Join(baseDir, "data")
	coversDir := filepath.Join(baseDir, "covers")
	cacheDir := filepath.Join(baseDir, "cache")
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatalf("mkdir library: %v", err)
	}

	// Copy solid CB7 fixture into the library root.
	solidBytes, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "solid-images.cb7"))
	if err != nil {
		t.Fatalf("read solid-images.cb7: %v", err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "solid.cb7"), solidBytes, 0o600); err != nil {
		t.Fatalf("write solid.cb7: %v", err)
	}

	// Seed an interrupted staging directory inside the extraction cache before startup.
	extractDir := filepath.Join(cacheDir, "extract")
	seedStore, err := extractcache.OpenStore(extractDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	seedRev, err := extractcache.ComputeRevision(ctx, "cb7", bytes.NewReader(solidBytes), int64(len(solidBytes)))
	if err != nil {
		_ = seedStore.Close()
		t.Fatalf("ComputeRevision: %v", err)
	}
	seedStage, err := seedStore.BeginStage(ctx, seedRev)
	if err != nil {
		_ = seedStore.Close()
		t.Fatalf("BeginStage: %v", err)
	}
	_ = seedStage
	var staleStageDir string
	if walkErr := filepath.WalkDir(extractDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && len(d.Name()) > 7 && d.Name()[:7] == ".stage-" {
			staleStageDir = path
			return filepath.SkipAll
		}
		return nil
	}); walkErr != nil {
		_ = seedStore.Close()
		t.Fatalf("WalkDir(extractDir): %v", walkErr)
	}
	if staleStageDir == "" {
		_ = seedStore.Close()
		t.Fatal("expected BeginStage to create a staging directory")
	}
	if err := os.WriteFile(filepath.Join(staleStageDir, "partial"), []byte("incomplete"), 0o600); err != nil {
		_ = seedStore.Close()
		t.Fatalf("write stale partial: %v", err)
	}
	if err := seedStore.Close(); err != nil {
		t.Fatalf("close seedStore: %v", err)
	}

	loadCfg := func(extractMaxMB string) *config.Config {
		cfg, loadErr := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
			"TOBITEN_STORAGE_MODE=postgres",
			"TOBITEN_DATABASE_URL=" + db.URL,
			"TOBITEN_DATA_DIR=" + dataDir,
			"TOBITEN_COVERS_DIR=" + coversDir,
			"TOBITEN_CACHE_DIR=" + cacheDir,
			"TOBITEN_EXTRACT_CACHE_MAX_MB=" + extractMaxMB,
			"TOBITEN_EXTRACT_WORKERS=2",
			"TOBITEN_EXTRACT_WAIT_TIMEOUT=5s",
			"TOBITEN_LOG_FORMAT=json",
		}))
		if loadErr != nil {
			t.Fatalf("config.Load: %v", loadErr)
		}
		return cfg
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	t.Cleanup(setup.Close)

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "archive-life-admin", "admin-pass-123", domain.RoleAdminID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "cred-life-admin", nil)

	// Start daemon run #1: must reconcile and remove interrupted stage dir,
	// share one ArchiveOpener/DecoderLimiter/ExtractCache, and serve solid CB7.
	cfg1 := loadCfg("64")
	deps := defaultDaemonDependencies()
	ds1, err := deps.newDaemonServices(db.Pool, cfg1, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices #1: %v", err)
	}
	if ds1.extractCache == nil || ds1.decoderLimiter == nil || ds1.archiveOpener == nil || ds1.archiveFormats == nil {
		t.Fatal("expected daemon archive runtime components to be initialized")
	}
	if err := ds1.startBackground(ctx); err != nil {
		t.Fatalf("startBackground #1: %v", err)
	}
	if _, statErr := os.Stat(staleStageDir); !os.IsNotExist(statErr) {
		ds1.stopBackground()
		t.Fatalf("expected stale stage dir to be cleaned on startup, stat err=%v", statErr)
	}

	// Create library and scan through the default daemon scanner runtime.
	lib, err := ds1.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Lifecycle Lib",
		Mode:  domain.LibraryModeVirtual,
		Roots: [][]byte{[]byte(libDir)},
	})
	if err != nil {
		ds1.stopBackground()
		t.Fatalf("CreateLibrary: %v", err)
	}
	sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{DecoderLimiter: ds1.decoderLimiter})
	if err != nil {
		ds1.stopBackground()
		t.Fatalf("NewScanner: %v", err)
	}
	scanRes, err := sc.ScanLibrary(ctx, lib.Library.ID, scanner.ScanOptions{
		Workers:        2,
		Formats:        ds1.archiveFormats,
		DecoderLimiter: ds1.decoderLimiter,
	})
	if err != nil || scanRes.IndexedCount != 1 {
		ds1.stopBackground()
		t.Fatalf("ScanLibrary = (%+v, %v), want 1 indexed", scanRes, err)
	}

	vols, err := ds1.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}})
	if err != nil || len(vols.Items) != 1 {
		ds1.stopBackground()
		t.Fatalf("ListVolumes = (%+v, %v), want 1 volume", vols, err)
	}
	volID := vols.Items[0].ID

	// Cold read populates extraction cache and cover cache cleanly.
	stream1, err := ds1.app.Pages.OpenVolumePage(ctx, admin, volID, 1, app.PageReadOptions{})
	if err != nil {
		ds1.stopBackground()
		t.Fatalf("OpenVolumePage #1: %v", err)
	}
	page1, readErr := io.ReadAll(stream1.Body)
	closeErr := stream1.Body.Close()
	if readErr != nil || closeErr != nil || len(page1) == 0 {
		ds1.stopBackground()
		t.Fatalf("read/close page1: len=%d read=%v close=%v", len(page1), readErr, closeErr)
	}
	if _, err := ds1.app.Curation.GetCover(ctx, admin, domain.ItemTypeVolume, volID); err != nil {
		ds1.stopBackground()
		t.Fatalf("GetCover #1: %v", err)
	}
	usedAfterCold := ds1.extractCache.Budget().Usage().CommittedBytes
	if usedAfterCold <= 0 {
		ds1.stopBackground()
		t.Fatalf("expected committed extraction bytes > 0 after cold read, got %d", usedAfterCold)
	}
	if st := ds1.decoderLimiter.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		ds1.stopBackground()
		t.Fatalf("limiter not idle after run #1: %+v", st)
	}
	ds1.stopBackground()

	// Start daemon run #2 on same cache dir: Reconcile must seed the persisted generation.
	ds2, err := deps.newDaemonServices(db.Pool, loadCfg("64"), setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices #2: %v", err)
	}
	if err := ds2.startBackground(ctx); err != nil {
		t.Fatalf("startBackground #2: %v", err)
	}
	if usedAfterRestart := ds2.extractCache.Budget().Usage().CommittedBytes; usedAfterRestart != usedAfterCold {
		ds2.stopBackground()
		t.Fatalf("reconciled cache bytes = %d, want %d from run #1", usedAfterRestart, usedAfterCold)
	}
	stream2, err := ds2.app.Pages.OpenVolumePage(ctx, admin, volID, 1, app.PageReadOptions{})
	if err != nil {
		ds2.stopBackground()
		t.Fatalf("OpenVolumePage #2: %v", err)
	}
	page2, readErr := io.ReadAll(stream2.Body)
	closeErr = stream2.Body.Close()
	if readErr != nil || closeErr != nil || string(page1) != string(page2) {
		ds2.stopBackground()
		t.Fatalf("warm restart page mismatch: read=%v close=%v", readErr, closeErr)
	}
	ds2.stopBackground()

	// Start daemon run #3 with TOBITEN_EXTRACT_CACHE_MAX_MB=0 on a fresh cache dir:
	// solid cold extraction must fail closed with ErrServiceBusy while direct/file downloads stay available.
	freshCacheDir := filepath.Join(baseDir, "cache-zero")
	cfgZero, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_DATA_DIR=" + dataDir,
		"TOBITEN_COVERS_DIR=" + coversDir,
		"TOBITEN_CACHE_DIR=" + freshCacheDir,
		"TOBITEN_EXTRACT_CACHE_MAX_MB=0",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load(zero): %v", err)
	}
	ds3, err := deps.newDaemonServices(db.Pool, cfgZero, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices #3: %v", err)
	}
	if err := ds3.startBackground(ctx); err != nil {
		t.Fatalf("startBackground #3: %v", err)
	}
	defer ds3.stopBackground()

	if _, err := ds3.app.Pages.OpenVolumePage(ctx, admin, volID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, extractcache.ErrExtractionLimit) {
		t.Fatalf("zero-budget solid OpenVolumePage = %v, want ErrNotFound+ErrExtractionLimit", err)
	}
	dl, err := ds3.app.Pages.OpenVolumeFile(ctx, admin, volID)
	if err != nil {
		t.Fatalf("zero-budget OpenVolumeFile failed: %v", err)
	}
	dlBytes, readErr := io.ReadAll(dl.Content)
	closeErr = dl.Content.Close()
	if readErr != nil || closeErr != nil || len(dlBytes) != len(solidBytes) {
		t.Fatalf("zero-budget download: len=%d want=%d read=%v close=%v", len(dlBytes), len(solidBytes), readErr, closeErr)
	}
	if st := ds3.decoderLimiter.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("limiter not idle after zero-budget run: %+v", st)
	}
	if st := ds3.decoderLimiter.Capacity(); st != defaultDaemonDecoderCapacity {
		t.Fatalf("decoder limiter capacity = %d, want %d", st, defaultDaemonDecoderCapacity)
	}
}

func TestDaemonArchiveRuntime_FixedCapacityWorkerClampAndSaturation(t *testing.T) {
	cases := []struct {
		name              string
		configuredWorkers int
		wantWorkers       int
		wantQueueSize     int
	}{
		{name: "default_zero", configuredWorkers: 0, wantWorkers: 2, wantQueueSize: 4},
		{name: "configured_one", configuredWorkers: 1, wantWorkers: 1, wantQueueSize: 2},
		{name: "configured_two", configuredWorkers: 2, wantWorkers: 2, wantQueueSize: 4},
		{name: "clamped_eight", configuredWorkers: 8, wantWorkers: 2, wantQueueSize: 4},
		{name: "clamped_max_int", configuredWorkers: math.MaxInt, wantWorkers: 2, wantQueueSize: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{
				ExtractCacheMaxMB:  64,
				ExtractWorkers:     tc.configuredWorkers,
				ExtractWaitTimeout: 100 * time.Millisecond,
			}
			rt, err := newDaemonArchiveRuntime(cfg, filepath.Join(t.TempDir(), "extract"))
			if err != nil {
				t.Fatalf("newDaemonArchiveRuntime(%d): %v", tc.configuredWorkers, err)
			}
			defer func() { _ = rt.extractCache.Close() }()

			if got := rt.limiter.Capacity(); got != 3 {
				t.Fatalf("limiter.Capacity() = %d, want fixed 3", got)
			}
			if st := rt.limiter.Stats(); st.MaxWaiters != 32 {
				t.Fatalf("limiter MaxWaiters = %d, want 32", st.MaxWaiters)
			}
			pool := rt.extractCache.Pool()
			if pool.Workers() != tc.wantWorkers || pool.QueueSize() != tc.wantQueueSize {
				t.Fatalf("pool = (workers=%d, queue=%d), want (%d, %d)",
					pool.Workers(), pool.QueueSize(), tc.wantWorkers, tc.wantQueueSize)
			}
		})
	}

	// Verify saturation, bounded wait queue, cancellation, and retained release at fixed Capacity=3.
	cfg := &config.Config{
		ExtractCacheMaxMB:  64,
		ExtractWorkers:     16,
		ExtractWaitTimeout: 500 * time.Millisecond,
	}
	rt, err := newDaemonArchiveRuntime(cfg, filepath.Join(t.TempDir(), "extract-sat"))
	if err != nil {
		t.Fatalf("newDaemonArchiveRuntime: %v", err)
	}
	defer func() { _ = rt.extractCache.Close() }()

	directRAR, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "rar4-direct-images.cbr"))
	if err != nil {
		t.Fatalf("read rar4-direct-images.cbr: %v", err)
	}
	cbrFormat, err := rt.formats.Sniff(bytes.NewReader(directRAR), int64(len(directRAR)))
	if err != nil {
		t.Fatalf("sniff rar4-direct-images.cbr: %v", err)
	}
	held := make([]io.ReadCloser, 0, 3)
	for i := range 3 {
		rc, err := rt.limiter.OpenMember(context.Background(), cbrFormat, bytes.NewReader(directRAR), int64(len(directRAR)), i%2)
		if err != nil {
			t.Fatalf("OpenMember(%d): %v", i, err)
		}
		held = append(held, rc)
	}
	if st := rt.limiter.Stats(); st.Active != 3 || st.Retained != 3 {
		t.Fatalf("expected active=3 retained=3, got %+v", st)
	}

	// Queue 32 waiters (MaxWaiters), verify 33rd is immediately refused with ErrDecoderSaturated.
	waitCtx, waitCancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	waitErrs := make(chan error, 32)
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := rt.limiter.InspectDirect(waitCtx, cbrFormat, bytes.NewReader(directRAR), int64(len(directRAR)))
			waitErrs <- e
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for rt.limiter.Stats().Waiting < 32 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if st := rt.limiter.Stats(); st.Waiting != 32 {
		waitCancel()
		wg.Wait()
		for _, rc := range held {
			_ = rc.Close()
		}
		t.Fatalf("expected 32 waiting callers, got %+v", st)
	}
	if _, err := rt.limiter.InspectDirect(context.Background(), cbrFormat, bytes.NewReader(directRAR), int64(len(directRAR))); !errors.Is(err, container.ErrDecoderSaturated) {
		waitCancel()
		wg.Wait()
		for _, rc := range held {
			_ = rc.Close()
		}
		t.Fatalf("33rd caller err = %v, want ErrDecoderSaturated", err)
	}

	// Cancel all 32 waiters and release the 3 retained streams; limiter must return idle.
	waitCancel()
	wg.Wait()
	close(waitErrs)
	for e := range waitErrs {
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("waiter err = %v, want context.Canceled", e)
		}
	}
	for _, rc := range held {
		if err := rc.Close(); err != nil {
			t.Fatalf("close held stream: %v", err)
		}
	}
	if st := rt.limiter.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("limiter not idle after release: %+v", st)
	}
}

func TestDaemonArchiveStartupFailure_ClosesExtractStoreAndReaper(t *testing.T) {
	t.Run("canceled_before_extract_startup", func(t *testing.T) {
		root := t.TempDir()
		rt, err := newDaemonArchiveRuntime(&config.Config{ExtractCacheMaxMB: 64}, filepath.Join(root, "extract"))
		if err != nil {
			t.Fatalf("newDaemonArchiveRuntime: %v", err)
		}
		defer func() { _ = rt.extractCache.Close() }()

		coverCache, err := tobitenimage.NewCoverCache(filepath.Join(root, "covers"))
		if err != nil {
			t.Fatalf("NewCoverCache: %v", err)
		}
		ds := daemonServices{
			extractCache: rt.extractCache,
			coverCache:   coverCache,
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := ds.startBackground(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("startBackground err = %v, want context.Canceled", err)
		}
		if _, err := rt.extractCache.Store().Reconcile(context.Background()); err == nil {
			t.Fatal("startup failure left owned extraction store open")
		}
	})

	t.Run("extract_start_failure_closes_store_and_stops_reaper", func(t *testing.T) {
		root := t.TempDir()
		rt, err := newDaemonArchiveRuntime(&config.Config{ExtractCacheMaxMB: 64}, filepath.Join(root, "extract"))
		if err != nil {
			t.Fatalf("newDaemonArchiveRuntime: %v", err)
		}
		defer func() { _ = rt.extractCache.Close() }()

		// Pre-start extract cache so startExtractCache fails with ErrAlreadyRunning
		// after coverCache.CleanupTemp succeeds and the reaper has been spawned.
		if err := rt.extractCache.Start(context.Background()); err != nil {
			t.Fatalf("pre-start extractCache: %v", err)
		}
		coverCache, err := tobitenimage.NewCoverCache(filepath.Join(root, "covers"))
		if err != nil {
			t.Fatalf("NewCoverCache: %v", err)
		}
		reaperCtx, reaperCancel := context.WithCancel(context.Background())
		reaperDone := make(chan struct{})
		go func() {
			<-reaperCtx.Done()
			close(reaperDone)
		}()
		ds := daemonServices{
			extractCache: rt.extractCache,
			coverCache:   coverCache,
			reaperStop:   reaperCancel,
			reaperDone:   reaperDone,
		}
		if err := ds.startBackground(context.Background()); err == nil {
			t.Fatal("expected startBackground error when extractCache is closed")
		}
		select {
		case <-reaperDone:
		case <-time.After(2 * time.Second):
			t.Fatal("reaper goroutine was not stopped on startup failure")
		}
		if _, err := rt.extractCache.Store().Reconcile(context.Background()); err == nil {
			t.Fatal("expected extraction store to remain closed after startup failure")
		}
	})
}

// poolWaitSignalContext closes joined the first time Done is called strictly
// from extractcache.(*Pool).wait after arm() is invoked.
type poolWaitSignalContext struct {
	context.Context
	armed  atomic.Bool
	once   sync.Once
	joined chan struct{}
}

func newPoolWaitSignalContext(parent context.Context) *poolWaitSignalContext {
	return &poolWaitSignalContext{
		Context: parent,
		joined:  make(chan struct{}),
	}
}

func (c *poolWaitSignalContext) Done() <-chan struct{} {
	if c.armed.Load() {
		pc, _, _, ok := runtime.Caller(1)
		if ok && runtime.FuncForPC(pc).Name() == "github.com/inexcession/tobiten/internal/container/extractcache.(*Pool).wait" {
			c.once.Do(func() { close(c.joined) })
		}
	}
	return c.Context.Done()
}

func TestDaemonArchiveJoined_SharedColdPageAndCoverWithPoolWait(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatalf("mkdir library: %v", err)
	}
	solidData, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "rar4-solid-images.cbr"))
	if err != nil {
		t.Fatalf("read rar4-solid-images.cbr: %v", err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "shared-solid.cbr"), solidData, 0o600); err != nil {
		t.Fatalf("write shared-solid.cbr: %v", err)
	}

	var visits atomic.Int64
	visitEntered := make(chan struct{})
	var enteredOnce sync.Once
	releaseVisit := make(chan struct{})
	var releaseOnce sync.Once
	unblockVisit := func() { releaseOnce.Do(func() { close(releaseVisit) }) }
	defer unblockVisit()

	gatedVisitor := func(vCtx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
		visits.Add(1)
		enteredOnce.Do(func() { close(visitEntered) })
		select {
		case <-releaseVisit:
		case <-vCtx.Done():
			return vCtx.Err()
		}
		return rar.VisitSolid(vCtx, ra, size, maxBytes, visit)
	}

	gatedRAR := rar.Format()
	gatedRAR.VisitSolid = gatedVisitor
	formats := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), gatedRAR, sevenzip.Format()} {
		if err := formats.Register(f); err != nil {
			t.Fatalf("register %s: %v", f.Name, err)
		}
	}
	limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    defaultDaemonDecoderCapacity,
		MaxWaiters:  defaultDaemonDecoderMaxWaiters,
		WaitTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}

	extractCache, err := extractcache.NewService(extractcache.Options{
		RootDir:     filepath.Join(baseDir, "cache", "extract"),
		MaxBytes:    64 << 20,
		Workers:     2,
		QueueSize:   4,
		WaitTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("extractcache.NewService: %v", err)
	}
	if _, err := extractCache.Reconcile(ctx); err != nil {
		_ = extractCache.Close()
		t.Fatalf("Reconcile: %v", err)
	}
	if err := extractCache.Start(ctx); err != nil {
		_ = extractCache.Close()
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = extractCache.Close() }()

	opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats:      formats,
		Limiter:      limiter,
		ExtractCache: extractCache,
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	tx := postgres.NewTransactor(db.Pool)
	pageSvc, err := library.NewPageService(tx, library.PageServiceOptions{
		Formats:       formats,
		ArchiveOpener: opener,
	})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}
	coverCache, err := tobitenimage.NewCoverCache(filepath.Join(baseDir, "covers"))
	if err != nil {
		t.Fatalf("NewCoverCache: %v", err)
	}
	imgReg := tobitenimage.NewRegistry()
	pipe, err := purego.New(purego.Options{})
	if err != nil {
		t.Fatalf("purego.New: %v", err)
	}
	if err := imgReg.Register(pipe); err != nil {
		t.Fatalf("register purego image pipeline: %v", err)
	}
	coverSvc, err := curation.NewCoverService(curation.CoverServiceOptions{
		ReadTx:        tx,
		Cache:         coverCache,
		Pipelines:     imgReg,
		Formats:       formats,
		ArchiveOpener: opener,
		WaitTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewCoverService: %v", err)
	}
	if err := coverSvc.Start(ctx); err != nil {
		t.Fatalf("coverSvc.Start: %v", err)
	}
	defer coverSvc.Stop()

	userRepo := postgres.NewUserRepository(db.Pool)
	adminUser := createTestUserWithPassword(ctx, t, userRepo, "shared-cold-admin", "admin-pass-123", domain.RoleAdminID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "cred-shared-cold", nil)
	libCfg, err := roots.NewConfigService(tx, roots.ConfigServiceOptions{})
	if err != nil {
		t.Fatalf("NewConfigService: %v", err)
	}
	lib, err := libCfg.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Shared Cold Lib",
		Mode:  domain.LibraryModeVirtual,
		Roots: [][]byte{[]byte(libDir)},
	})
	if err != nil {
		t.Fatalf("CreateLibrary: %v", err)
	}
	sc, err := scanner.NewScanner(tx, scanner.Options{DecoderLimiter: limiter})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.Library.ID, scanner.ScanOptions{Workers: 1, Formats: formats, DecoderLimiter: limiter}); err != nil || res.IndexedCount != 1 {
		t.Fatalf("ScanLibrary = (%+v, %v), want 1 indexed", res, err)
	}
	libSvc, err := library.NewService(tx, library.ServiceOptions{})
	if err != nil {
		t.Fatalf("library.NewService: %v", err)
	}
	vols, err := libSvc.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}})
	if err != nil || len(vols.Items) != 1 {
		t.Fatalf("ListVolumes = (%+v, %v), want 1 volume", vols, err)
	}
	volID := vols.Items[0].ID

	// Caller 1: CoverService triggers cold extraction and blocks inside gatedVisitor.
	coverDone := make(chan struct {
		res *app.CoverRendition
		err error
	}, 1)
	go func() {
		r, e := coverSvc.GetCover(ctx, admin, domain.ItemTypeVolume, volID)
		coverDone <- struct {
			res *app.CoverRendition
			err error
		}{res: r, err: e}
	}()
	select {
	case <-visitEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cold solid visitor to enter")
	}

	// Caller 2: PageService joins the same in-flight cold extraction strictly inside Pool.wait.
	sigCtx := newPoolWaitSignalContext(ctx)
	sigCtx.armed.Store(true)
	pageDone := make(chan struct {
		data []byte
		err  error
	}, 1)
	go func() {
		s, e := pageSvc.OpenVolumePage(sigCtx, admin, volID, 1, app.PageReadOptions{})
		if e != nil {
			pageDone <- struct {
				data []byte
				err  error
			}{err: e}
			return
		}
		b, re := io.ReadAll(s.Body)
		ce := s.Body.Close()
		pageDone <- struct {
			data []byte
			err  error
		}{data: b, err: errors.Join(re, ce)}
	}()

	select {
	case <-sigCtx.joined:
	case <-time.After(5 * time.Second):
		unblockVisit()
		t.Fatal("timed out waiting for page caller to enter extractcache.(*Pool).wait")
	}

	// Release the single gated extraction while both callers are attached.
	unblockVisit()

	coverOut := <-coverDone
	if coverOut.err != nil {
		t.Fatalf("cover GetCover failed: %v", coverOut.err)
	}
	if _, decErr := jpeg.Decode(bytes.NewReader(coverOut.res.Data)); decErr != nil {
		t.Fatalf("cover JPEG decode failed: %v", decErr)
	}
	pageOut := <-pageDone
	if pageOut.err != nil {
		t.Fatalf("page OpenVolumePage failed: %v", pageOut.err)
	}
	sum := sha256.Sum256(pageOut.data)
	const wantJPG = "e514232511df1a4f4221a75c27523518c3c62a2fe6470fa56e430364428eecd1"
	if hex.EncodeToString(sum[:]) != wantJPG {
		t.Fatalf("page 1 sha256 = %s, want %s", hex.EncodeToString(sum[:]), wantJPG)
	}
	if gotVisits := visits.Load(); gotVisits != 1 {
		t.Fatalf("expected exactly 1 cold solid traversal shared by cover+page, got %d", gotVisits)
	}
	if usage := extractCache.Budget().Usage(); usage.EntryCount != 1 || usage.CommittedBytes <= 0 || usage.ReservedBytes != 0 {
		t.Fatalf("unexpected extraction cache usage after shared cold miss: %+v", usage)
	}

	// Warm reuse must perform zero additional traversals.
	warmStream, err := pageSvc.OpenVolumePage(ctx, admin, volID, 1, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("warm OpenVolumePage: %v", err)
	}
	warmBytes, rerr := io.ReadAll(warmStream.Body)
	cerr := warmStream.Body.Close()
	if rerr != nil || cerr != nil || !bytes.Equal(warmBytes, pageOut.data) {
		t.Fatalf("warm page mismatch: rerr=%v cerr=%v", rerr, cerr)
	}
	if gotVisits := visits.Load(); gotVisits != 1 {
		t.Fatalf("warm read triggered extra traversal: %d", gotVisits)
	}
	if st := limiter.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("limiter not idle after shared cold/warm test: %+v", st)
	}
}
