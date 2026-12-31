package scanner_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func newScanRunnerForRepo(
	t *testing.T,
	repo storage.JobRepository,
	sc *scanner.Scanner,
	modOpts scanner.ModuleOptions,
	runnerOpts jobs.RunnerOptions,
) *jobs.Runner {
	t.Helper()
	mod, err := scanner.NewModule(sc, modOpts)
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	reg := module.NewRegistry()
	if err := reg.Register(mod); err != nil {
		t.Fatalf("reg.Register: %v", err)
	}
	runner := jobs.NewRunner(repo, runnerOpts)
	if err := runner.RegisterModuleKinds(reg); err != nil {
		t.Fatalf("RegisterModuleKinds: %v", err)
	}
	if err := runner.RegisterModuleHandlers(reg); err != nil {
		t.Fatalf("RegisterModuleHandlers: %v", err)
	}
	return runner
}

func newScanRunner(
	t *testing.T,
	db *testdb.TestDB,
	sc *scanner.Scanner,
	modOpts scanner.ModuleOptions,
	runnerOpts jobs.RunnerOptions,
) (*jobs.Runner, *postgres.JobRepository, *jobs.Service) {
	t.Helper()
	jobRepo := postgres.NewJobRepository(db.Pool)
	runner := newScanRunnerForRepo(t, jobRepo, sc, modOpts, runnerOpts)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if _, err := runner.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	return runner, jobRepo, jobService
}

func TestScanModuleMetadataAndTriggerDedupe(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx := t.Context()

	if _, err := scanner.NewModule(nil, scanner.ModuleOptions{}); err == nil {
		t.Fatal("NewModule(nil) expected error")
	}
	sc := mustScanner(t, transactor, scanner.Options{})
	if _, err := scanner.NewModule(sc, scanner.ModuleOptions{Workers: -1}); !errors.Is(err, scanner.ErrInvalidWorkerCount) {
		t.Fatalf("NewModule(Workers=-1) err = %v, want ErrInvalidWorkerCount", err)
	}

	mod, err := scanner.NewModule(sc, scanner.ModuleOptions{})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	if mod.Name() != scanner.ModuleName {
		t.Fatalf("Name() = %q, want %q", mod.Name(), scanner.ModuleName)
	}
	if kinds := mod.JobKinds(); len(kinds) != 1 || kinds[0].Name() != string(domain.JobKindScan) || kinds[0].ResumePolicy() != domain.JobResumeRestart {
		t.Fatalf("JobKinds() = %+v, want [SCAN/RESTART]", kinds)
	}
	if fmts := mod.ContainerFormats(); len(fmts) != 4 {
		t.Fatalf("ContainerFormats() = %+v, want [cb7, cbr, cbz, epub]", fmts)
	} else {
		gotNames := []string{fmts[0].Name, fmts[1].Name, fmts[2].Name, fmts[3].Name}
		slices.Sort(gotNames)
		if !slices.Equal(gotNames, []string{"cb7", "cbr", cbz.FormatName, "epub"}) {
			t.Fatalf("ContainerFormats() = %v, want [cb7 cbr cbz epub]", gotNames)
		}
	}

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})

	if _, err := scanner.TriggerScan(ctx, nil, "lib-1", scanner.TriggerScanOptions{}); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("TriggerScan(nil) err = %v, want ErrServiceBusy", err)
	}
	if _, err := scanner.TriggerScan(ctx, jobService, "   ", scanner.TriggerScanOptions{}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("TriggerScan(blank) err = %v, want ErrInvalidInput", err)
	}
	if _, err := scanner.TriggerScan(ctx, jobService, " lib-1 ", scanner.TriggerScanOptions{}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("TriggerScan(whitespace-padded) err = %v, want ErrInvalidInput", err)
	}

	id1, err := scanner.TriggerScan(ctx, jobService, "lib-a", scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan(lib-a) #1: %v", err)
	}
	id2, err := scanner.TriggerScan(ctx, jobService, "lib-a", scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan(lib-a) #2: %v", err)
	}
	if id2 != id1 {
		t.Fatalf("duplicate TriggerScan(lib-a) returned %q, want %q", id2, id1)
	}
	idB, err := scanner.TriggerScan(ctx, jobService, "lib-b", scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan(lib-b): %v", err)
	}
	if idB == id1 {
		t.Fatalf("TriggerScan(lib-b) collided with lib-a job ID %q", idB)
	}

	jA, err := jobRepo.GetJobByID(ctx, id1)
	if err != nil {
		t.Fatalf("GetJobByID(%s): %v", id1, err)
	}
	if jA.DedupeKey == nil || *jA.DedupeKey != "SCAN:lib-a" {
		t.Fatalf("lib-a DedupeKey = %v, want SCAN:lib-a", jA.DedupeKey)
	}
	var payload scanner.ScanJobPayload
	if err := json.Unmarshal(jA.Payload, &payload); err != nil || payload.LibraryID != "lib-a" {
		t.Fatalf("lib-a Payload = %s (err=%v), want library_id=lib-a", jA.Payload, err)
	}
}

func TestScanModuleRunner_CatalogueProgressMissingAndPermanentFailures(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	cbz1 := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Job Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("page-1"), method: zip.Store},
	)
	cbz2 := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Job Saga</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("page-2"), method: zip.Store},
	)
	file1 := filepath.Join(rootDir, "Job Saga/v01.cbz")
	file2 := filepath.Join(rootDir, "Job Saga/v02.cbz")
	writeDiskFile(t, file1, cbz1)
	writeDiskFile(t, file2, cbz2)

	lib, roots := seedLibrary(t, transactor, "Runner Scan Lib", nil, []byte(rootDir))
	root := roots[0]

	sc := mustScanner(t, transactor, scanner.Options{})
	hub, err := events.NewProgressHub(events.ProgressHubOptions{MinInterval: time.Nanosecond})
	if err != nil {
		t.Fatalf("NewProgressHub: %v", err)
	}
	adminPrincipal := &domain.Principal{
		User:        domain.User{ID: "admin-1", Username: "admin"},
		Permissions: []domain.Permission{domain.PermissionJobsReadAll},
	}
	tickCh, unsubTicks, err := hub.Subscribe(ctx, events.ProgressSubscribeOptions{
		Principal:  adminPrincipal,
		BufferSize: 16,
	})
	if err != nil {
		t.Fatalf("hub.Subscribe: %v", err)
	}
	defer unsubTicks()

	runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 2}, jobs.RunnerOptions{ProgressHub: hub})

	// 1. Trigger and run scan -> SUCCEEDED, catalogue populated, progress ticks emitted.
	scanJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan #1: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext #1 = (%v, %v)", claimed, err)
	}
	got1, err := jobRepo.GetJobByID(ctx, scanJobID)
	if err != nil || got1.State != domain.JobStateSucceeded {
		t.Fatalf("job #1 = (%+v, %v), want SUCCEEDED", got1, err)
	}

	var ticks []domain.JobProgressTick
	for len(tickCh) > 0 {
		ticks = append(ticks, <-tickCh)
	}
	if len(ticks) < 2 {
		t.Fatalf("expected at least 2 progress ticks, got %d (%+v)", len(ticks), ticks)
	}
	if ticks[0].JobID != scanJobID || ticks[0].Kind != domain.JobKindScan || ticks[0].ScannedCount != 1 || ticks[0].CurrentPath == "" {
		t.Fatalf("unexpected first tick: %+v", ticks[0])
	}
	if ticks[len(ticks)-1].ScannedCount != 2 {
		t.Fatalf("last tick ScannedCount = %d, want 2", ticks[len(ticks)-1].ScannedCount)
	}

	assets := listAssetsForRoot(ctx, t, transactor, root.ID)
	if len(assets) != 2 {
		t.Fatalf("indexed assets = %d, want 2", len(assets))
	}

	// 2. Delete one file and run a second SCAN job -> missing-file reconciliation marks it missing.
	if err := os.Remove(file2); err != nil {
		t.Fatalf("Remove(%s): %v", file2, err)
	}
	scanJobID2, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan #2: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext #2 = (%v, %v)", claimed, err)
	}
	got2, err := jobRepo.GetJobByID(ctx, scanJobID2)
	if err != nil || got2.State != domain.JobStateSucceeded {
		t.Fatalf("job #2 = (%+v, %v), want SUCCEEDED", got2, err)
	}
	assetsAfter := listAssetsForRoot(ctx, t, transactor, root.ID)
	var missingCount int
	for _, a := range assetsAfter {
		if a.MissingSince != nil {
			missingCount++
		}
	}
	if missingCount != 1 {
		t.Fatalf("missingCount after delete scan = %d, want 1", missingCount)
	}

	// 3. Unknown library fails permanently on attempt 1 without retry and releases dedupe key.
	missingLibJobID, err := scanner.TriggerScan(ctx, jobService, "unknown-library-id", scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan(unknown): %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext(unknown) = (%v, %v)", claimed, err)
	}
	gotMissing, err := jobRepo.GetJobByID(ctx, missingLibJobID)
	if err != nil {
		t.Fatalf("GetJobByID(unknown): %v", err)
	}
	if gotMissing.State != domain.JobStateFailed || gotMissing.Attempts != 1 {
		t.Fatalf("unknown library job = (%s, attempts=%d), want (FAILED, 1)", gotMissing.State, gotMissing.Attempts)
	}
	if failedEventCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = 'job.failed'`, missingLibJobID); failedEventCount != 1 {
		t.Fatalf("job.failed count = %d, want 1", failedEventCount)
	}
	if nextID, err := scanner.TriggerScan(ctx, jobService, "unknown-library-id", scanner.TriggerScanOptions{}); err != nil || nextID == missingLibJobID {
		t.Fatalf("post-failure re-trigger = (%q, %v), want fresh job ID", nextID, err)
	}
	// Drain queued re-trigger or cancel it, and also verify empty payload fails permanently without retry.
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext(re-trigger) = (%v, %v)", claimed, err)
	}

	badPayloadJob := &domain.Job{
		Kind:        domain.JobKindScan,
		Payload:     json.RawMessage(`{}`),
		MaxAttempts: 3,
	}
	if _, err := jobRepo.Enqueue(ctx, badPayloadJob); err != nil {
		t.Fatalf("Enqueue badPayloadJob: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext(badPayloadJob) = (%v, %v)", claimed, err)
	}
	gotBad, err := jobRepo.GetJobByID(ctx, badPayloadJob.ID)
	if err != nil || gotBad.State != domain.JobStateFailed || gotBad.Attempts != 1 {
		t.Fatalf("badPayloadJob = (%+v, %v), want FAILED attempts=1", gotBad, err)
	}
}

func TestScanModuleRunner_IncompleteWalkRetriesAndOfflineStops(t *testing.T) {
	t.Parallel()

	t.Run("unreadable root after pre-check retries and succeeds after recovery", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		writeDiskFile(t, filepath.Join(rootDir, "Blocked/v01.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Blocked Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("page-1"), method: zip.Store},
		))
		writeDiskFile(t, filepath.Join(rootDir, "Healthy/v02.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Healthy Saga</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("page-2"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Incomplete Walk Lib", nil, []byte(rootDir))
		root := roots[0]

		var blockRoot atomic.Bool
		blockRoot.Store(true)
		var rootReads atomic.Int32
		sc := mustScanner(t, transactor, scanner.Options{
			ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
				if blockRoot.Load() && string(rawDir) == rootDir && rootReads.Add(1) >= 2 {
					return nil, os.ErrPermission
				}
				return os.ReadDir(string(rawDir))
			},
		})
		runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 2}, jobs.RunnerOptions{})

		jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 2})
		if err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext #1 = (%v, %v)", claimed, err)
		}

		afterAttempt1, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID after attempt 1: %v", err)
		}
		if afterAttempt1.State != domain.JobStateQueued || afterAttempt1.Attempts != 1 {
			t.Fatalf("job after unreadable root = (state=%s, attempts=%d), want (QUEUED, 1)", afterAttempt1.State, afterAttempt1.Attempts)
		}
		if !afterAttempt1.RunAfter.After(afterAttempt1.UpdatedAt) {
			t.Fatalf("expected backoff RunAfter > UpdatedAt, got run_after=%v updated_at=%v", afterAttempt1.RunAfter, afterAttempt1.UpdatedAt)
		}
		if gotAssets := listAssetsForRoot(ctx, t, transactor, root.ID); len(gotAssets) != 0 {
			t.Fatalf("assets after unreadable root = %d, want 0", len(gotAssets))
		}
		if failedEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = 'job.failed'`, jobID); failedEvents != 0 {
			t.Fatalf("job.failed count after retryable unreadable root = %d, want 0", failedEvents)
		}

		// Recover root readability and make the retry immediately claimable.
		blockRoot.Store(false)
		if _, err := db.Exec(ctx, `UPDATE jobs SET run_after = now() - interval '1 second' WHERE id = $1`, jobID); err != nil {
			t.Fatalf("backdate run_after: %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext #2 = (%v, %v)", claimed, err)
		}
		afterAttempt2, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID after attempt 2: %v", err)
		}
		if afterAttempt2.State != domain.JobStateSucceeded || afterAttempt2.Attempts != 2 {
			t.Fatalf("job after recovery = (state=%s, attempts=%d), want (SUCCEEDED, 2)", afterAttempt2.State, afterAttempt2.Attempts)
		}
		if gotAssets := listAssetsForRoot(ctx, t, transactor, root.ID); len(gotAssets) != 2 {
			t.Fatalf("assets after recovered walk = %d, want 2", len(gotAssets))
		}
	})

	t.Run("cancelled walk aborts without committing and retries on recovery", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		writeDiskFile(t, filepath.Join(rootDir, "Healthy/v01.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>CancelRetry</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("page-1"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Cancelled Walk Retry Lib", nil, []byte(rootDir))
		root := roots[0]

		attemptCtx, cancelAttempt := context.WithCancel(ctx)
		var cancelOnce atomic.Bool
		cancelOnce.Store(true)
		sc := mustScanner(t, transactor, scanner.Options{
			Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				if cancelOnce.CompareAndSwap(true, false) {
					cancelAttempt()
					return nil, openCtx.Err()
				}
				return os.Open(string(rawPath))
			},
		})
		runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

		jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 2})
		if err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(attemptCtx, domain.JobKindScan); !claimed || !errors.Is(err, context.Canceled) {
			t.Fatalf("ClaimAndRunNext #1 = (%v, %v), want (true, context.Canceled)", claimed, err)
		}
		if gotAssets := listAssetsForRoot(ctx, t, transactor, root.ID); len(gotAssets) != 0 {
			t.Fatalf("assets after cancelled walk = %d, want 0", len(gotAssets))
		}
		report, err := runner.Recover(ctx)
		if err != nil {
			t.Fatalf("Recover after cancel: %v", err)
		}
		if report.RequeuedRestart != 1 {
			t.Fatalf("Recover report = %+v, want RequeuedRestart=1", report)
		}
		afterAttempt1, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID after attempt 1: %v", err)
		}
		if afterAttempt1.State != domain.JobStateQueued || afterAttempt1.Attempts != 1 {
			t.Fatalf("job after cancelled walk = (state=%s, attempts=%d), want (QUEUED, 1)", afterAttempt1.State, afterAttempt1.Attempts)
		}

		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext #2 = (%v, %v)", claimed, err)
		}
		afterAttempt2, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID after attempt 2: %v", err)
		}
		if afterAttempt2.State != domain.JobStateSucceeded || afterAttempt2.Attempts != 2 {
			t.Fatalf("job after retry = (state=%s, attempts=%d), want (SUCCEEDED, 2)", afterAttempt2.State, afterAttempt2.Attempts)
		}
		if gotAssets := listAssetsForRoot(ctx, t, transactor, root.ID); len(gotAssets) != 1 {
			t.Fatalf("assets after recovered walk = %d, want 1", len(gotAssets))
		}
	})

	t.Run("offline library stops cleanly without retrying (M1B-D10)", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		missingRoot := filepath.Join(t.TempDir(), "unmounted-share")
		lib, _ := seedLibrary(t, transactor, "Offline Stop Lib", nil, []byte(missingRoot))

		sc := mustScanner(t, transactor, scanner.Options{})
		runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

		jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 3})
		if err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID: %v", err)
		}
		if got.State != domain.JobStateSucceeded || got.Attempts != 1 {
			t.Fatalf("offline library job = (state=%s, attempts=%d), want (SUCCEEDED, 1)", got.State, got.Attempts)
		}
	})
}

func TestScanModuleRunner_UnreadableSubtreeIndexesSiblingsProtectsAssetsAndSucceeds(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	blockedDir := filepath.Join(rootDir, "Blocked")
	blockedCBZ := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Blocked Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("blocked-page-1"), method: zip.Store},
	)
	healthy1CBZ := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Healthy Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("healthy-page-1"), method: zip.Store},
	)
	healthy2CBZ := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Healthy Saga</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("healthy-page-2"), method: zip.Store},
	)
	writeDiskFile(t, filepath.Join(blockedDir, "v01.cbz"), blockedCBZ)
	writeDiskFile(t, filepath.Join(rootDir, "Healthy/v02.cbz"), healthy1CBZ)

	lib, roots := seedLibrary(t, transactor, "Scoped Subdir Job Lib", nil, []byte(rootDir))
	root := roots[0]

	var blockSubdir atomic.Bool
	logHandler := &scanLogHandler{}
	sc := mustScanner(t, transactor, scanner.Options{
		Logger: slog.New(logHandler),
		ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
			if blockSubdir.Load() && string(rawDir) == blockedDir {
				return nil, syscall.EACCES
			}
			return os.ReadDir(string(rawDir))
		},
	})
	runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 2}, jobs.RunnerOptions{})

	// Baseline scan indexes Blocked/v01.cbz and Healthy/v02.cbz.
	baseJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan baseline: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext baseline = (%v, %v)", claimed, err)
	}
	if baseJob, err := jobRepo.GetJobByID(ctx, baseJobID); err != nil || baseJob.State != domain.JobStateSucceeded {
		t.Fatalf("baseline job = (%+v, %v), want SUCCEEDED", baseJob, err)
	}

	var origBlockedID string
	for _, a := range listAssetsForRoot(ctx, t, transactor, root.ID) {
		if a.RelPathDisplay == "Blocked/v01.cbz" {
			origBlockedID = a.ID
		}
	}
	if origBlockedID == "" {
		t.Fatal("missing baseline Blocked/v01.cbz asset")
	}

	// Make Blocked unreadable, add Healthy/v03.cbz, and add a copy of Blocked/v01.cbz elsewhere.
	blockSubdir.Store(true)
	writeDiskFile(t, filepath.Join(rootDir, "Healthy/v03.cbz"), healthy2CBZ)
	writeDiskFile(t, filepath.Join(rootDir, "Copies/v01_copy.cbz"), blockedCBZ)

	jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("TriggerScan: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
	}

	gotJob, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if gotJob.State != domain.JobStateSucceeded || gotJob.Attempts != 1 {
		t.Fatalf("job = (state=%s, attempts=%d), want (SUCCEEDED, 1)", gotJob.State, gotJob.Attempts)
	}

	byPath := make(map[string]domain.MediaAsset)
	for _, a := range listAssetsForRoot(ctx, t, transactor, root.ID) {
		byPath[a.RelPathDisplay] = a
	}
	if len(byPath) != 4 {
		t.Fatalf("assets = %d, want 4", len(byPath))
	}
	if gotBlocked, ok := byPath["Blocked/v01.cbz"]; !ok || gotBlocked.ID != origBlockedID || gotBlocked.MissingSince != nil {
		t.Fatalf("Blocked/v01.cbz = (%+v, %v), want active with ID %s", gotBlocked, ok, origBlockedID)
	}
	if gotCopy, ok := byPath["Copies/v01_copy.cbz"]; !ok || gotCopy.ID == origBlockedID {
		t.Fatalf("Copies/v01_copy.cbz = (%+v, %v), want new asset distinct from %s", gotCopy, ok, origBlockedID)
	}
	if _, ok := byPath["Healthy/v03.cbz"]; !ok {
		t.Fatal("expected Healthy/v03.cbz indexed")
	}

	if unexpectedEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('asset.missing', 'asset.moved')`); unexpectedEvents != 0 {
		t.Fatalf("unexpected asset.missing/asset.moved events = %d, want 0", unexpectedEvents)
	}

	logHandler.mu.Lock()
	defer logHandler.mu.Unlock()
	if len(logHandler.records) != 1 || logHandler.records[0].Level != slog.LevelWarn ||
		logHandler.records[0].Attrs["prefix"] != "Blocked" ||
		logHandler.records[0].Attrs["library_root_id"] != root.ID {
		t.Fatalf("expected 1 Warn diagnostic for Blocked, got %+v", logHandler.records)
	}
}

func TestScanModuleRunner_UnreadableSubtreeWithZeroConfirmedAssetsInRootIndexesSafeFilesAndSucceeds(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	root1Dir := filepath.Join(base, "r1")
	root2Dir := filepath.Join(base, "r2")
	blockedDir := filepath.Join(root1Dir, "Blocked")
	unobservedPath := filepath.Join(root1Dir, "Outside/unobserved.cbz")
	deletedR2Path := filepath.Join(root2Dir, "Healthy/deleted_r2.cbz")

	makeBook := func(series, num, payload string) []byte {
		return buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>` + series + `</Series><Number>` + num + `</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte(payload), method: zip.Store},
		)
	}
	writeDiskFile(t, filepath.Join(blockedDir, "v01.cbz"), makeBook("R1Blocked", "1", "r1-blocked"))
	writeDiskFile(t, unobservedPath, makeBook("R1Outside", "1", "r1-outside"))
	writeDiskFile(t, filepath.Join(root2Dir, "Healthy/stay.cbz"), makeBook("R2Stay", "1", "r2-stay"))
	writeDiskFile(t, deletedR2Path, makeBook("R2Deleted", "1", "r2-deleted"))

	lib, roots := seedLibrary(t, transactor, "Combined ZeroConfirm Subtree Lib", nil, []byte(root1Dir), []byte(root2Dir))
	r1, r2 := roots[0], roots[1]

	var blockSubdir atomic.Bool
	var staleReCheck atomic.Bool
	var r2Reads atomic.Int32
	logHandler := &scanLogHandler{}
	sc := mustScanner(t, transactor, scanner.Options{
		Logger: slog.New(logHandler),
		ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
			if blockSubdir.Load() && string(rawDir) == blockedDir {
				return nil, syscall.EACCES
			}
			if staleReCheck.Load() && string(rawDir) == root2Dir && r2Reads.Add(1) >= 3 {
				return nil, nil
			}
			return os.ReadDir(string(rawDir))
		},
	})
	runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 2}, jobs.RunnerOptions{})

	// Baseline scan indexes all 4 assets across both roots.
	if _, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{}); err != nil {
		t.Fatalf("TriggerScan baseline: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext baseline = (%v, %v)", claimed, err)
	}

	r1Before := make(map[string]domain.MediaAsset)
	for _, a := range listAssetsForRoot(ctx, t, transactor, r1.ID) {
		r1Before[a.RelPathDisplay] = a
	}
	r2Before := make(map[string]domain.MediaAsset)
	for _, a := range listAssetsForRoot(ctx, t, transactor, r2.ID) {
		r2Before[a.RelPathDisplay] = a
	}

	// Mutate disk:
	// - r1/Blocked returns EACCES
	// - r1/Outside/unobserved.cbz vanishes (0 confirmed known assets in r1!)
	// - r1/NewInR1/added_r1.cbz is added
	// - r2/Healthy/deleted_r2.cbz vanishes (r2 has confirmed stay.cbz)
	// - r2/NewInR2/added_r2.cbz is added
	blockSubdir.Store(true)
	if err := os.Remove(unobservedPath); err != nil {
		t.Fatalf("Remove(unobserved): %v", err)
	}
	if err := os.Remove(deletedR2Path); err != nil {
		t.Fatalf("Remove(deletedR2): %v", err)
	}
	writeDiskFile(t, filepath.Join(root1Dir, "NewInR1/added_r1.cbz"), makeBook("R1New", "1", "r1-new"))
	writeDiskFile(t, filepath.Join(root2Dir, "NewInR2/added_r2.cbz"), makeBook("R2New", "1", "r2-new"))

	// Run the durable SCAN job: r1 has zero confirmed known assets + 1 unreadable subtree + 1 unobserved removal + 1 new file.
	jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("TriggerScan combined: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext combined = (%v, %v)", claimed, err)
	}
	gotJob, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if gotJob.State != domain.JobStateSucceeded || gotJob.Attempts != 1 {
		t.Fatalf("combined job = (state=%s, attempts=%d), want (SUCCEEDED, 1)", gotJob.State, gotJob.Attempts)
	}

	r1After := make(map[string]domain.MediaAsset)
	for _, a := range listAssetsForRoot(ctx, t, transactor, r1.ID) {
		r1After[a.RelPathDisplay] = a
	}
	if len(r1After) != 2 {
		t.Fatalf("r1 assets = %d, want 2 (Blocked/v01 + Outside/unobserved; NewInR1/added_r1 withheld while zero-confirmed)", len(r1After))
	}
	for _, protectedRel := range []string{"Blocked/v01.cbz", "Outside/unobserved.cbz"} {
		got, ok := r1After[protectedRel]
		if !ok || got.ID != r1Before[protectedRel].ID || got.MissingSince != nil {
			t.Fatalf("r1 protected asset %q = (%+v, %v), want active original %s", protectedRel, got, ok, r1Before[protectedRel].ID)
		}
	}
	if got, ok := r1After["NewInR1/added_r1.cbz"]; ok {
		t.Fatalf("expected NewInR1/added_r1.cbz withheld while r1 has zero confirmed known assets, got %+v", got)
	}

	r2After := make(map[string]domain.MediaAsset)
	for _, a := range listAssetsForRoot(ctx, t, transactor, r2.ID) {
		r2After[a.RelPathDisplay] = a
	}
	if len(r2After) != 3 {
		t.Fatalf("r2 assets = %d, want 3 (stay + deleted_r2 + added_r2)", len(r2After))
	}
	if gotDel := r2After["Healthy/deleted_r2.cbz"]; gotDel.MissingSince == nil {
		t.Fatalf("expected r2 Healthy/deleted_r2.cbz marked missing, got %+v", gotDel)
	}
	if gotNewR2, ok := r2After["NewInR2/added_r2.cbz"]; !ok || !gotNewR2.IsAvailable() {
		t.Fatalf("expected r2 NewInR2/added_r2.cbz indexed, got (%+v, %v)", gotNewR2, ok)
	}

	missingR1 := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.missing' AND aggregate_id IN ($1, $2)`,
		r1Before["Blocked/v01.cbz"].ID, r1Before["Outside/unobserved.cbz"].ID)
	missingR2 := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.missing' AND aggregate_id = $1`,
		r2Before["Healthy/deleted_r2.cbz"].ID)
	if missingR1 != 0 || missingR2 != 1 {
		t.Fatalf("asset.missing counts = (r1=%d, r2=%d), want (0, 1)", missingR1, missingR2)
	}

	// Repeated pass must keep Outside/unobserved.cbz protected because NewInR1/added_r1.cbz was withheld.
	jobID2, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("TriggerScan combined #2: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext combined #2 = (%v, %v)", claimed, err)
	}
	gotJob2, err := jobRepo.GetJobByID(ctx, jobID2)
	if err != nil || gotJob2.State != domain.JobStateSucceeded || gotJob2.Attempts != 1 {
		t.Fatalf("combined job #2 = (%+v, %v), want (SUCCEEDED, 1)", gotJob2, err)
	}
	for _, a := range listAssetsForRoot(ctx, t, transactor, r1.ID) {
		if a.MissingSince != nil {
			t.Fatalf("repeated pass must keep r1 asset %q protected, got %+v", a.RelPathDisplay, a)
		}
	}

	// Verify stale-root re-check is still enforced before removals in a combined scoped-failure pass.
	if err := os.Remove(filepath.Join(root2Dir, "NewInR2/added_r2.cbz")); err != nil {
		t.Fatalf("Remove(added_r2): %v", err)
	}
	staleReCheck.Store(true)
	resStale, errStale := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if !errors.Is(errStale, scanner.ErrStalePreCheck) {
		t.Fatalf("expected ErrStalePreCheck on stale re-check in combined case, got (%+v, %v)", resStale, errStale)
	}
	staleReCheck.Store(false)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	if gotNewR2, err := cw.GetAssetByID(ctx, r2After["NewInR2/added_r2.cbz"].ID); err != nil || gotNewR2.MissingSince != nil {
		t.Fatalf("expected added_r2.cbz not marked missing when re-check failed, got (%+v, %v)", gotNewR2, err)
	}

	logHandler.mu.Lock()
	defer logHandler.mu.Unlock()
	if len(logHandler.records) < 1 || logHandler.records[0].Level != slog.LevelWarn ||
		logHandler.records[0].Attrs["prefix"] != "Blocked" ||
		logHandler.records[0].Attrs["library_root_id"] != r1.ID {
		t.Fatalf("expected Warn diagnostic for r1 Blocked, got %+v", logHandler.records)
	}
}

func TestScanModuleRunner_NonLibraryNotFoundRetries(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	keepFile := filepath.Join(rootDir, "Keep/v01.cbz")
	vanishFile := filepath.Join(rootDir, "Vanish/v02.cbz")
	writeDiskFile(t, keepFile, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Keep Series</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep-1"), method: zip.Store},
	))
	writeDiskFile(t, vanishFile, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Vanish Series</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("vanish-2"), method: zip.Store},
	))

	lib, roots := seedLibrary(t, transactor, "Non-Library ErrNotFound Retry Lib", nil, []byte(rootDir))
	root := roots[0]

	var vanishAssetID atomic.Value
	var simulateConcurrentDelete atomic.Bool
	sc := mustScanner(t, transactor, scanner.Options{
		Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
			if string(rawPath) == keepFile && simulateConcurrentDelete.CompareAndSwap(true, false) {
				id, _ := vanishAssetID.Load().(string)
				if _, delErr := db.Exec(openCtx, `DELETE FROM media_assets WHERE id = $1`, id); delErr != nil {
					return nil, delErr
				}
			}
			return os.Open(string(rawPath))
		},
	})
	runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

	// Baseline scan populates both assets.
	job1, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan #1: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext #1 = (%v, %v)", claimed, err)
	}
	got1, err := jobRepo.GetJobByID(ctx, job1)
	if err != nil || got1.State != domain.JobStateSucceeded {
		t.Fatalf("baseline job = (%+v, %v), want SUCCEEDED", got1, err)
	}

	assets := listAssetsForRoot(ctx, t, transactor, root.ID)
	var foundVanish string
	for _, a := range assets {
		if a.RelPathDisplay == "Vanish/v02.cbz" {
			foundVanish = a.ID
			break
		}
	}
	if foundVanish == "" {
		t.Fatalf("failed to find baseline Vanish/v02.cbz asset among %+v", assets)
	}
	vanishAssetID.Store(foundVanish)

	// Remove Vanish/v02.cbz so reconciliation plans applyMarkMissing on it, and rewrite
	// Keep/v01.cbz so Open is invoked mid-walk, deleting the vanish asset in PostgreSQL
	// before withLockedAssetSnapshot locks it (producing a non-library storage.ErrNotFound).
	if err := os.Remove(vanishFile); err != nil {
		t.Fatalf("Remove(%s): %v", vanishFile, err)
	}
	writeDiskFile(t, keepFile, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Keep Series</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep-1-modified"), method: zip.Store},
	))
	simulateConcurrentDelete.Store(true)

	job2, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 2})
	if err != nil {
		t.Fatalf("TriggerScan #2: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext #2 attempt 1 = (%v, %v)", claimed, err)
	}
	afterAttempt1, err := jobRepo.GetJobByID(ctx, job2)
	if err != nil {
		t.Fatalf("GetJobByID #2 attempt 1: %v", err)
	}
	if afterAttempt1.State != domain.JobStateQueued || afterAttempt1.Attempts != 1 {
		t.Fatalf("job after non-library storage.ErrNotFound = (state=%s, attempts=%d), want (QUEUED, 1)", afterAttempt1.State, afterAttempt1.Attempts)
	}
	if failedEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = 'job.failed'`, job2); failedEvents != 0 {
		t.Fatalf("job.failed count after non-library ErrNotFound = %d, want 0", failedEvents)
	}

	if _, err := db.Exec(ctx, `UPDATE jobs SET run_after = now() - interval '1 second' WHERE id = $1`, job2); err != nil {
		t.Fatalf("backdate run_after: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext #2 attempt 2 = (%v, %v)", claimed, err)
	}
	afterAttempt2, err := jobRepo.GetJobByID(ctx, job2)
	if err != nil {
		t.Fatalf("GetJobByID #2 attempt 2: %v", err)
	}
	if afterAttempt2.State != domain.JobStateSucceeded || afterAttempt2.Attempts != 2 {
		t.Fatalf("job after retry = (state=%s, attempts=%d), want (SUCCEEDED, 2)", afterAttempt2.State, afterAttempt2.Attempts)
	}
}

type hookAfterAssetCommitTransactor struct {
	inner         storage.Transactor
	createdAssets atomic.Int32
	onAfterCommit func(createCount int32)
}

func (h *hookAfterAssetCommitTransactor) WithTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return h.inner.WithTx(ctx, fn)
}

func (h *hookAfterAssetCommitTransactor) WithReadCommittedTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	var created bool
	err := h.inner.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&hookAfterAssetCommitTx{Tx: tx, created: &created})
	})
	if err == nil && created && h.onAfterCommit != nil {
		n := h.createdAssets.Add(1)
		h.onAfterCommit(n)
	}
	return err
}

type hookAfterAssetCommitTx struct {
	storage.Tx
	created *bool
}

func (h *hookAfterAssetCommitTx) CatalogueWrites() storage.CatalogueWriteRepository {
	return &hookAfterAssetCommitRepo{
		CatalogueWriteRepository: h.Tx.CatalogueWrites(),
		created:                  h.created,
	}
}

type hookAfterAssetCommitRepo struct {
	storage.CatalogueWriteRepository
	created *bool
}

func (r *hookAfterAssetCommitRepo) CreateAsset(ctx context.Context, asset *domain.MediaAsset) error {
	if err := r.CatalogueWriteRepository.CreateAsset(ctx, asset); err != nil {
		return err
	}
	*r.created = true
	return nil
}

func TestScanModuleRunner_DefaultMaxAttempts(t *testing.T) {
	t.Parallel()
	db, _ := setupIndexerTestDB(t)
	ctx := t.Context()

	if scanner.DefaultScanMaxAttempts != 3 {
		t.Fatalf("DefaultScanMaxAttempts = %d, want 3", scanner.DefaultScanMaxAttempts)
	}

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	jobID, err := scanner.TriggerScan(ctx, jobService, "lib-default-attempts", scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan: %v", err)
	}
	job, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.MaxAttempts != scanner.DefaultScanMaxAttempts {
		t.Fatalf("job.MaxAttempts = %d, want %d", job.MaxAttempts, scanner.DefaultScanMaxAttempts)
	}
}

func TestScanModuleRunner_CancelAtFileBoundary(t *testing.T) {
	t.Parallel()

	adminPrincipal := &domain.Principal{
		User:        domain.User{ID: "admin-1", Username: "admin"},
		Permissions: []domain.Permission{domain.PermissionJobsReadAll, domain.PermissionJobsCancelAll},
	}

	t.Run("cancel mid-walk stops at next file boundary without missing marks or partial move/modify", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		existingPath := filepath.Join(rootDir, "Existing/v01.cbz")
		modifyPath := filepath.Join(rootDir, "Modify/m01.cbz")
		oldMovePath := filepath.Join(rootDir, "Move/old.cbz")
		renamedMovePath := filepath.Join(rootDir, "Move/renamed.cbz")
		gonePath := filepath.Join(rootDir, "Vanish/gone.cbz")
		blockNewPath := filepath.Join(rootDir, "Zebra/01_block.cbz")
		pipelineNewPath := filepath.Join(rootDir, "Zebra/02_pipeline.cbz")
		unopenedNewPath := filepath.Join(rootDir, "Zebra/03_unopened.cbz")

		writeDiskFile(t, existingPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Existing</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("existing-1"), method: zip.Store},
		))
		writeDiskFile(t, modifyPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Modify</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("modify-v1"), method: zip.Store},
		))
		writeDiskFile(t, oldMovePath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Move</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("move-1"), method: zip.Store},
		))
		writeDiskFile(t, gonePath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Vanish</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("vanish-1"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Cancel Walk Lib", nil, []byte(rootDir))
		root := roots[0]

		var blockActive atomic.Bool
		enteredBlock := make(chan struct{}, 1)
		releaseBlock := make(chan struct{})
		var openMu sync.Mutex
		openedOnCancelScan := make(map[string]int)

		sc := mustScanner(t, transactor, scanner.Options{
			Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				p := string(rawPath)
				if blockActive.Load() {
					openMu.Lock()
					openedOnCancelScan[p]++
					openMu.Unlock()
					if p == blockNewPath {
						select {
						case enteredBlock <- struct{}{}:
						default:
						}
						select {
						case <-releaseBlock:
						case <-openCtx.Done():
							return nil, openCtx.Err()
						}
					}
				}
				return os.Open(p)
			},
		})
		runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

		// Baseline scan commits the 4 initial files.
		baseJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan baseline: %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext baseline = (%v, %v)", claimed, err)
		}
		baseJob, err := jobRepo.GetJobByID(ctx, baseJobID)
		if err != nil || baseJob.State != domain.JobStateSucceeded {
			t.Fatalf("baseline job = (%+v, %v), want SUCCEEDED", baseJob, err)
		}

		var origModifyDigest string
		for _, a := range listAssetsForRoot(ctx, t, transactor, root.ID) {
			if a.RelPathDisplay == "Modify/m01.cbz" {
				if cur, ok := a.CurrentDigest(domain.DigestKindXXH364Partial); ok {
					origModifyDigest = cur.Value
				}
			}
		}
		if origModifyDigest == "" {
			t.Fatal("failed to record baseline Modify/m01.cbz digest")
		}

		// Mutate disk: move old.cbz, modify m01.cbz, delete gone.cbz, and add two new files.
		if err := os.Rename(oldMovePath, renamedMovePath); err != nil {
			t.Fatalf("Rename move file: %v", err)
		}
		writeDiskFile(t, modifyPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Modify</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("modify-v2-changed-content"), method: zip.Store},
		))
		if err := os.Remove(gonePath); err != nil {
			t.Fatalf("Remove gone file: %v", err)
		}
		writeDiskFile(t, blockNewPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Zebra</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("zebra-1"), method: zip.Store},
		))
		writeDiskFile(t, pipelineNewPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Zebra</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("zebra-2"), method: zip.Store},
		))
		writeDiskFile(t, unopenedNewPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Zebra</Series><Number>3</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("zebra-3"), method: zip.Store},
		))

		blockActive.Store(true)
		cancelJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan #2: %v", err)
		}

		runErrCh := make(chan error, 1)
		go func() {
			claimed, runErr := runner.ClaimAndRunNext(ctx, domain.JobKindScan)
			if runErr == nil && !claimed {
				runErr = errors.New("expected SCAN job to be claimed")
			}
			runErrCh <- runErr
		}()

		select {
		case <-enteredBlock:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Open(Zebra/01_block.cbz)")
		}

		cancelInfo, err := jobService.CancelJob(ctx, adminPrincipal, cancelJobID)
		if err != nil {
			t.Fatalf("CancelJob: %v", err)
		}
		if cancelInfo.State != string(domain.JobStateRunning) || !cancelInfo.CancelRequested {
			t.Fatalf("CancelJob snapshot = %+v, want RUNNING with cancel_requested=true", cancelInfo)
		}
		time.Sleep(scanner.DefaultCancelCheckInterval + 20*time.Millisecond)
		close(releaseBlock)

		if runErr := <-runErrCh; runErr != nil {
			t.Fatalf("ClaimAndRunNext returned unexpected error: %v", runErr)
		}

		gotJob, err := jobRepo.GetJobByID(ctx, cancelJobID)
		if err != nil {
			t.Fatalf("GetJobByID: %v", err)
		}
		if gotJob.State != domain.JobStateCancelled || gotJob.FinishedAt == nil || gotJob.Attempts != 1 {
			t.Fatalf("cancelled job = %+v, want CANCELLED attempts=1 finished_at!=nil", gotJob)
		}

		if cancelEventCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = 'job.cancelled'`, cancelJobID); cancelEventCount != 1 {
			t.Fatalf("job.cancelled count = %d, want 1", cancelEventCount)
		}

		openMu.Lock()
		pipelineCalls := openedOnCancelScan[pipelineNewPath]
		unopenedCalls := openedOnCancelScan[unopenedNewPath]
		existingCalls := openedOnCancelScan[existingPath]
		openMu.Unlock()
		if pipelineCalls != 0 {
			t.Fatalf("Zebra/02_pipeline.cbz was opened %d times after cancel with Workers=1, want 0", pipelineCalls)
		}
		if unopenedCalls != 0 {
			t.Fatalf("Zebra/03_unopened.cbz was opened %d times after cancel, want 0", unopenedCalls)
		}
		if existingCalls != 0 {
			t.Fatalf("Existing/v01.cbz unchanged file was re-opened %d times, want 0", existingCalls)
		}

		assetsAfter := listAssetsForRoot(ctx, t, transactor, root.ID)
		if len(assetsAfter) != 4 {
			t.Fatalf("assetsAfter = %d, want 4 baseline assets", len(assetsAfter))
		}
		byPath := make(map[string]domain.MediaAsset, len(assetsAfter))
		for _, a := range assetsAfter {
			byPath[a.RelPathDisplay] = a
		}
		if _, ok := byPath["Move/old.cbz"]; !ok {
			t.Fatalf("expected Move/old.cbz to remain unmoved after partial-walk cancel, got %+v", byPath)
		}
		modAsset := byPath["Modify/m01.cbz"]
		if cur, ok := modAsset.CurrentDigest(domain.DigestKindXXH364Partial); !ok || cur.Value != origModifyDigest {
			t.Fatalf("expected Modify/m01.cbz digest %q untouched, got %+v", origModifyDigest, cur)
		}
		if gone := byPath["Vanish/gone.cbz"]; gone.MissingSince != nil {
			t.Fatalf("expected Vanish/gone.cbz not marked missing on cancel, got %v", gone.MissingSince)
		}

		if badEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('asset.moved', 'asset.modified', 'asset.missing')`); badEvents != 0 {
			t.Fatalf("reconcile event count = %d, want 0 after partial-walk cancel", badEvents)
		}

		// Dedupe key must be released after CANCELLED.
		blockActive.Store(false)
		followUpID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("post-cancel TriggerScan: %v", err)
		}
		if followUpID == cancelJobID {
			t.Fatalf("post-cancel TriggerScan reused job ID %q", cancelJobID)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext followUp = (%v, %v)", claimed, err)
		}
		gotFollowUp, err := jobRepo.GetJobByID(ctx, followUpID)
		if err != nil || gotFollowUp.State != domain.JobStateSucceeded {
			t.Fatalf("followUp job = (%+v, %v), want SUCCEEDED", gotFollowUp, err)
		}
	})

	t.Run("cancel during write phase preserves committed files and skips missing marks", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		writeDiskFile(t, filepath.Join(rootDir, "Existing/v01.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Existing</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("existing-1"), method: zip.Store},
		))
		gonePath := filepath.Join(rootDir, "Vanish/gone.cbz")
		writeDiskFile(t, gonePath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Vanish</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("vanish-1"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Cancel Write Lib", nil, []byte(rootDir))
		root := roots[0]

		var jobService *jobs.Service
		var cancelTargetJobID atomic.Value
		var cancelOnNthCommit atomic.Int32
		hookTx := &hookAfterAssetCommitTransactor{
			inner: transactor,
			onAfterCommit: func(createCount int32) {
				if createCount == cancelOnNthCommit.Load() {
					if jid, ok := cancelTargetJobID.Load().(string); ok && jid != "" {
						if _, cErr := jobService.CancelJob(ctx, adminPrincipal, jid); cErr != nil {
							t.Errorf("CancelJob after commit %d: %v", createCount, cErr)
						} else {
							time.Sleep(scanner.DefaultCancelCheckInterval + 20*time.Millisecond)
						}
					}
				}
			},
		}

		sc := mustScanner(t, hookTx, scanner.Options{})
		var runner *jobs.Runner
		var jobRepo *postgres.JobRepository
		runner, jobRepo, jobService = newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

		// Baseline scan commits Existing + Vanish (2 CreateAsset commits).
		if _, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{}); err != nil {
			t.Fatalf("TriggerScan baseline: %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext baseline = (%v, %v)", claimed, err)
		}

		if err := os.Remove(gonePath); err != nil {
			t.Fatalf("Remove gonePath: %v", err)
		}
		for _, name := range []string{"New/a.cbz", "New/b.cbz", "New/c.cbz"} {
			writeDiskFile(t, filepath.Join(rootDir, name), buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>NewSaga</Series><Title>` + name + `</Title></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("bytes-" + name), method: zip.Store},
			))
		}

		cancelJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan #2: %v", err)
		}
		cancelTargetJobID.Store(cancelJobID)
		cancelOnNthCommit.Store(3) // 2 baseline + 1st new file (New/a.cbz)

		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext #2 = (%v, %v)", claimed, err)
		}
		gotJob, err := jobRepo.GetJobByID(ctx, cancelJobID)
		if err != nil {
			t.Fatalf("GetJobByID: %v", err)
		}
		if gotJob.State != domain.JobStateCancelled {
			t.Fatalf("job state = %s, want CANCELLED", gotJob.State)
		}

		assets := listAssetsForRoot(ctx, t, transactor, root.ID)
		if len(assets) != 3 {
			t.Fatalf("assets after write-phase cancel = %d, want 3 (2 baseline + New/a.cbz)", len(assets))
		}
		byPath := make(map[string]domain.MediaAsset, len(assets))
		for _, a := range assets {
			byPath[a.RelPathDisplay] = a
		}
		if _, ok := byPath["New/a.cbz"]; !ok {
			t.Fatalf("expected committed New/a.cbz intact, got %+v", byPath)
		}
		if gone := byPath["Vanish/gone.cbz"]; gone.MissingSince != nil {
			t.Fatalf("expected Vanish/gone.cbz not marked missing, got %v", gone.MissingSince)
		}
	})

	t.Run("cancel accepted during final write transaction ends CANCELLED with committed asset and released dedupe key", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		soloPath := filepath.Join(rootDir, "Solo/v01.cbz")
		writeDiskFile(t, soloPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Solo</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("solo-1"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Final Write Cancel Lib", nil, []byte(rootDir))
		root := roots[0]

		var jobService *jobs.Service
		var targetJobID atomic.Value
		var cancelIssued atomic.Bool
		hookTx := &hookAfterAssetCommitTransactor{
			inner: transactor,
			onAfterCommit: func(createCount int32) {
				if createCount == 1 && cancelIssued.CompareAndSwap(false, true) {
					jid, _ := targetJobID.Load().(string)
					snap, cErr := jobService.CancelJob(ctx, adminPrincipal, jid)
					if cErr != nil {
						t.Errorf("CancelJob during final write: %v", cErr)
					} else if snap.State != string(domain.JobStateRunning) || !snap.CancelRequested {
						t.Errorf("CancelJob snapshot = %+v, want RUNNING with cancel_requested=true", snap)
					}
				}
			},
		}

		var openMu sync.Mutex
		openedOnFollowUp := make(map[string]int)
		var trackOpens atomic.Bool
		sc := mustScanner(t, hookTx, scanner.Options{
			Open: func(_ context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				p := string(rawPath)
				if trackOpens.Load() {
					openMu.Lock()
					openedOnFollowUp[p]++
					openMu.Unlock()
				}
				return os.Open(p)
			},
		})
		var runner *jobs.Runner
		var jobRepo *postgres.JobRepository
		runner, jobRepo, jobService = newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

		cancelJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		targetJobID.Store(cancelJobID)

		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, cancelJobID)
		if err != nil {
			t.Fatalf("GetJobByID: %v", err)
		}
		if got.State != domain.JobStateCancelled || got.FinishedAt == nil || got.Attempts != 1 {
			t.Fatalf("final-write cancelled job = %+v, want CANCELLED attempts=1 finished_at!=nil", got)
		}

		if cancelEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = 'job.cancelled'`, cancelJobID); cancelEvents != 1 {
			t.Fatalf("job.cancelled count = %d, want 1", cancelEvents)
		}

		assets := listAssetsForRoot(ctx, t, transactor, root.ID)
		if len(assets) != 1 || assets[0].RelPathDisplay != "Solo/v01.cbz" {
			t.Fatalf("committed assets after final-write cancel = %+v, want [Solo/v01.cbz]", assets)
		}

		// Dedupe key released; clean rescan succeeds without re-opening Solo/v01.cbz.
		trackOpens.Store(true)
		followID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("follow-up TriggerScan: %v", err)
		}
		if followID == cancelJobID {
			t.Fatalf("dedupe key not released after final-write cancel: reused %q", cancelJobID)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext follow-up = (%v, %v)", claimed, err)
		}
		gotFollow, err := jobRepo.GetJobByID(ctx, followID)
		if err != nil || gotFollow.State != domain.JobStateSucceeded {
			t.Fatalf("follow-up job = (%+v, %v), want SUCCEEDED", gotFollow, err)
		}
		openMu.Lock()
		soloOpens := openedOnFollowUp[soloPath]
		openMu.Unlock()
		if soloOpens != 0 {
			t.Fatalf("Solo/v01.cbz re-opened %d times on follow-up scan, want 0", soloOpens)
		}
	})
}

func TestScanModuleRunner_RestartRecoveryAndMaxAttemptsExhaustion(t *testing.T) {
	t.Parallel()

	t.Run("interrupted scan requeues on Recover and skips committed unchanged files", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		existingPath := filepath.Join(rootDir, "Existing/v01.cbz")
		newAPath := filepath.Join(rootDir, "New/a.cbz")
		newBPath := filepath.Join(rootDir, "New/b.cbz")
		writeDiskFile(t, existingPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Existing</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("existing-1"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Restart Recover Lib", nil, []byte(rootDir))
		root := roots[0]

		jobRepo := postgres.NewJobRepository(db.Pool)
		jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})

		setupRunner := func(sc *scanner.Scanner) *jobs.Runner {
			return newScanRunnerForRepo(t, jobRepo, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})
		}

		// Baseline scan commits Existing/v01.cbz.
		scBase := mustScanner(t, transactor, scanner.Options{})
		runnerBase := setupRunner(scBase)
		if _, err := runnerBase.Recover(ctx); err != nil {
			t.Fatalf("Recover baseline: %v", err)
		}
		if _, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{}); err != nil {
			t.Fatalf("TriggerScan baseline: %v", err)
		}
		if claimed, err := runnerBase.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext baseline = (%v, %v)", claimed, err)
		}

		writeDiskFile(t, newAPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>New</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("new-a"), method: zip.Store},
		))
		writeDiskFile(t, newBPath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>New</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("new-b"), method: zip.Store},
		))

		run1Ctx, cancelRun1 := context.WithCancel(ctx)
		hookTx := &hookAfterAssetCommitTransactor{
			inner: transactor,
			onAfterCommit: func(createCount int32) {
				if createCount == 1 {
					cancelRun1()
				}
			},
		}
		sc1 := mustScanner(t, hookTx, scanner.Options{})
		runner1 := setupRunner(sc1)
		if _, err := runner1.Recover(ctx); err != nil {
			t.Fatalf("Recover #1: %v", err)
		}

		scanID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan #2: %v", err)
		}
		if claimed, err := runner1.ClaimAndRunNext(run1Ctx, domain.JobKindScan); !claimed || !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted ClaimAndRunNext = (%v, %v), want (true, context.Canceled)", claimed, err)
		}

		midJob, err := jobRepo.GetJobByID(ctx, scanID)
		if err != nil {
			t.Fatalf("GetJobByID mid-interruption: %v", err)
		}
		if midJob.State != domain.JobStateRunning || midJob.Attempts != 1 {
			t.Fatalf("mid-interruption job = (state=%s, attempts=%d), want (RUNNING, 1)", midJob.State, midJob.Attempts)
		}

		// Recovery boot: track every file opened during the rerun.
		var openMu sync.Mutex
		openedOnRerun := make(map[string]int)
		sc2 := mustScanner(t, transactor, scanner.Options{
			Open: func(_ context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				p := string(rawPath)
				openMu.Lock()
				openedOnRerun[p]++
				openMu.Unlock()
				return os.Open(p)
			},
		})
		runner2 := setupRunner(sc2)
		report, err := runner2.Recover(ctx)
		if err != nil {
			t.Fatalf("Recover #2: %v", err)
		}
		if report.TotalRunning != 1 || report.RequeuedRestart != 1 {
			t.Fatalf("Recover report = %+v, want TotalRunning=1 RequeuedRestart=1", report)
		}

		if claimed, err := runner2.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext rerun = (%v, %v)", claimed, err)
		}
		doneJob, err := jobRepo.GetJobByID(ctx, scanID)
		if err != nil {
			t.Fatalf("GetJobByID done: %v", err)
		}
		if doneJob.State != domain.JobStateSucceeded || doneJob.Attempts != 2 {
			t.Fatalf("doneJob = (state=%s, attempts=%d), want (SUCCEEDED, 2)", doneJob.State, doneJob.Attempts)
		}

		openMu.Lock()
		existingOpens := openedOnRerun[existingPath]
		newAOpens := openedOnRerun[newAPath]
		newBOpens := openedOnRerun[newBPath]
		openMu.Unlock()
		if existingOpens != 0 || newAOpens != 0 || newBOpens != 1 {
			t.Fatalf("rerun opens = (existing=%d, newA=%d, newB=%d), want (0, 0, 1)", existingOpens, newAOpens, newBOpens)
		}

		assets := listAssetsForRoot(ctx, t, transactor, root.ID)
		if len(assets) != 3 {
			t.Fatalf("assets = %d, want 3 (no duplicates)", len(assets))
		}
		for _, a := range assets {
			if a.MissingSince != nil {
				t.Fatalf("asset %s marked missing unexpectedly: %v", a.RelPathDisplay, a.MissingSince)
			}
		}
		if missingEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.missing'`); missingEvents != 0 {
			t.Fatalf("asset.missing count = %d, want 0", missingEvents)
		}
	})

	t.Run("exhausting max_attempts by interruptions fails job cleanly and fresh trigger completes", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		writeDiskFile(t, filepath.Join(rootDir, "Saga/v01.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("saga-1"), method: zip.Store},
		))
		writeDiskFile(t, filepath.Join(rootDir, "Saga/v02.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Saga</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("saga-2"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Exhaust Interruption Lib", nil, []byte(rootDir))
		root := roots[0]

		jobRepo := postgres.NewJobRepository(db.Pool)
		jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})

		setupRunner := func(sc *scanner.Scanner) *jobs.Runner {
			return newScanRunnerForRepo(t, jobRepo, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})
		}

		jobID1, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 2})
		if err != nil {
			t.Fatalf("TriggerScan #1: %v", err)
		}

		// Two interrupted attempts: attempt 1 commits v01.cbz and cancels before v02.cbz;
		// attempt 2 is interrupted mid-walk on v02.cbz.
		for attempt := 1; attempt <= 2; attempt++ {
			attemptCtx, cancelAttempt := context.WithCancel(ctx)
			scInterrupt := mustScanner(t, transactor, scanner.Options{
				Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
					if filepath.Base(string(rawPath)) == "v02.cbz" {
						cancelAttempt()
						return nil, openCtx.Err()
					}
					return os.Open(string(rawPath))
				},
			})
			r := setupRunner(scInterrupt)
			if _, err := r.Recover(ctx); err != nil {
				t.Fatalf("Recover attempt %d: %v", attempt, err)
			}
			if claimed, err := r.ClaimAndRunNext(attemptCtx, domain.JobKindScan); !claimed || !errors.Is(err, context.Canceled) {
				t.Fatalf("attempt %d ClaimAndRunNext = (%v, %v), want (true, context.Canceled)", attempt, claimed, err)
			}
		}

		// Recovery #3 sees attempts == max_attempts (2) and fails the job cleanly.
		scClean := mustScanner(t, transactor, scanner.Options{})
		runnerFinal := setupRunner(scClean)
		report, err := runnerFinal.Recover(ctx)
		if err != nil {
			t.Fatalf("Recover #3: %v", err)
		}
		if report.TotalRunning != 1 || report.Failed != 1 {
			t.Fatalf("Recover #3 report = %+v, want TotalRunning=1 Failed=1", report)
		}
		failedJob, err := jobRepo.GetJobByID(ctx, jobID1)
		if err != nil {
			t.Fatalf("GetJobByID failed: %v", err)
		}
		if failedJob.State != domain.JobStateFailed || failedJob.Attempts != 2 || failedJob.FinishedAt == nil {
			t.Fatalf("failedJob = %+v, want FAILED attempts=2 finished_at!=nil", failedJob)
		}
		if failedEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = 'job.failed'`, jobID1); failedEvents != 1 {
			t.Fatalf("job.failed count = %d, want 1", failedEvents)
		}

		// Dedupe key is released; fresh trigger completes the scan.
		jobID2, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("fresh TriggerScan: %v", err)
		}
		if jobID2 == jobID1 {
			t.Fatalf("fresh TriggerScan reused exhausted job ID %q", jobID1)
		}
		if claimed, err := runnerFinal.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext fresh = (%v, %v)", claimed, err)
		}
		succJob, err := jobRepo.GetJobByID(ctx, jobID2)
		if err != nil || succJob.State != domain.JobStateSucceeded {
			t.Fatalf("fresh job = (%+v, %v), want SUCCEEDED", succJob, err)
		}
		if assets := listAssetsForRoot(ctx, t, transactor, root.ID); len(assets) != 2 {
			t.Fatalf("final assets = %d, want 2", len(assets))
		}
	})
}

type countingCancelJobRepo struct {
	storage.JobRepository
	cancelChecks atomic.Int64
}

func (r *countingCancelJobRepo) IsCancelRequested(ctx context.Context, id string) (bool, error) {
	r.cancelChecks.Add(1)
	return r.JobRepository.IsCancelRequested(ctx, id)
}

type syntheticWalkFileInfo struct {
	name    string
	size    int64
	modTime time.Time
}

func (f syntheticWalkFileInfo) Name() string       { return f.name }
func (f syntheticWalkFileInfo) Size() int64        { return f.size }
func (f syntheticWalkFileInfo) Mode() fs.FileMode  { return 0o644 }
func (f syntheticWalkFileInfo) ModTime() time.Time { return f.modTime }
func (f syntheticWalkFileInfo) IsDir() bool        { return false }
func (f syntheticWalkFileInfo) Sys() any           { return nil }

type syntheticWalkDirEntry struct {
	info os.FileInfo
}

func (d syntheticWalkDirEntry) Name() string               { return d.info.Name() }
func (d syntheticWalkDirEntry) IsDir() bool                { return d.info.IsDir() }
func (d syntheticWalkDirEntry) Type() fs.FileMode          { return d.info.Mode().Type() }
func (d syntheticWalkDirEntry) Info() (fs.FileInfo, error) { return d.info, nil }

type statBytesReadAtCloser struct {
	*bytes.Reader
	info os.FileInfo
}

func (b statBytesReadAtCloser) Close() error               { return nil }
func (b statBytesReadAtCloser) Stat() (os.FileInfo, error) { return b.info, nil }

func TestNewThrottledCancelProbe(t *testing.T) {
	t.Parallel()

	sc := mustScanner(t, &hookAfterAssetCommitTransactor{}, scanner.Options{})
	if _, err := scanner.NewModule(sc, scanner.ModuleOptions{CancelCheckInterval: -time.Millisecond}); !errors.Is(err, scanner.ErrInvalidCancelCheckInterval) {
		t.Fatalf("NewModule(negative CancelCheckInterval) err = %v, want ErrInvalidCancelCheckInterval", err)
	}

	var queries atomic.Int64
	var returnCancelled atomic.Bool
	probe := scanner.NewThrottledCancelProbe(60*time.Millisecond, func(checkCtx context.Context) (bool, error) {
		if err := checkCtx.Err(); err != nil {
			return false, err
		}
		queries.Add(1)
		return returnCancelled.Load(), nil
	})

	ctx := t.Context()
	for range 500 {
		if err := probe(ctx); err != nil {
			t.Fatalf("probe within initial interval failed: %v", err)
		}
	}
	if got := queries.Load(); got != 1 {
		t.Fatalf("queries within one interval = %d, want 1", got)
	}

	// Context cancellation must still be observed immediately on every call within the interval.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := probe(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("probe with cancelled ctx err = %v, want context.Canceled", err)
	}
	if got := queries.Load(); got != 1 {
		t.Fatalf("queries after ctx cancellation = %d, want 1", got)
	}

	// After one interval elapses, the next probe queries again and latches cancellation.
	time.Sleep(70 * time.Millisecond)
	returnCancelled.Store(true)
	if err := probe(ctx); !errors.Is(err, jobs.ErrJobCancelled) {
		t.Fatalf("probe after interval err = %v, want ErrJobCancelled", err)
	}
	if got := queries.Load(); got != 2 {
		t.Fatalf("queries after second interval = %d, want 2", got)
	}

	// Subsequent calls return cached ErrJobCancelled without additional queries,
	// while still checking ctx.Err() first.
	if err := probe(ctx); !errors.Is(err, jobs.ErrJobCancelled) {
		t.Fatalf("cached cancelled probe err = %v, want ErrJobCancelled", err)
	}
	if err := probe(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled ctx after job cancel err = %v, want context.Canceled", err)
	}
	if got := queries.Load(); got != 2 {
		t.Fatalf("queries after cached cancel = %d, want 2", got)
	}

	// Concurrent calls share the same interval budget under -race.
	var concurrentQueries atomic.Int64
	concurrentProbe := scanner.NewThrottledCancelProbe(100*time.Millisecond, func(context.Context) (bool, error) {
		concurrentQueries.Add(1)
		return false, nil
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if err := concurrentProbe(ctx); err != nil {
					t.Errorf("concurrentProbe err = %v", err)
				}
			}
		}()
	}
	wg.Wait()
	if got := concurrentQueries.Load(); got != 1 {
		t.Fatalf("concurrent queries within one interval = %d, want 1", got)
	}
}

func TestScanModuleRunner_ThrottledCancelProbeBoundedQueriesAndStopWithinInterval(t *testing.T) {
	t.Parallel()

	adminPrincipal := &domain.Principal{
		User:        domain.User{ID: "admin-1", Username: "admin"},
		Permissions: []domain.Permission{domain.PermissionJobsReadAll, domain.PermissionJobsCancelAll},
	}

	t.Run("1,000-entry walk issues bounded cancel queries", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		cbzData := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Thousand</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("page-1"), method: zip.Store},
		)
		bookPath := filepath.Join(rootDir, "book.cbz")
		writeDiskFile(t, bookPath, cbzData)
		bookStat, err := os.Stat(bookPath)
		if err != nil {
			t.Fatalf("Stat book.cbz: %v", err)
		}

		const totalEntries = 1000
		skipModTime := time.Unix(1700000000, 0).UTC()
		entries := make([]os.DirEntry, 0, totalEntries)
		entries = append(entries, syntheticWalkDirEntry{info: bookStat})
		for i := range totalEntries - 1 {
			entries = append(entries, syntheticWalkDirEntry{
				info: syntheticWalkFileInfo{
					name:    fmt.Sprintf("extra-%04d.txt", i),
					size:    12,
					modTime: skipModTime,
				},
			})
		}

		lib, _ := seedLibrary(t, transactor, "Thousand Walk Lib", nil, []byte(rootDir))

		sc := mustScanner(t, transactor, scanner.Options{
			ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
				if string(rawDir) == rootDir {
					return entries, nil
				}
				return os.ReadDir(string(rawDir))
			},
		})
		rawRepo := postgres.NewJobRepository(db.Pool)
		countingRepo := &countingCancelJobRepo{JobRepository: rawRepo}
		runner := newScanRunnerForRepo(t, countingRepo, sc, scanner.ModuleOptions{Workers: 2}, jobs.RunnerOptions{})
		if _, err := runner.Recover(ctx); err != nil {
			t.Fatalf("Recover: %v", err)
		}
		jobService := jobs.NewService(rawRepo, jobs.ServiceOptions{})

		jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}

		start := time.Now()
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		elapsed := time.Since(start)

		gotJob, err := rawRepo.GetJobByID(ctx, jobID)
		if err != nil || gotJob.State != domain.JobStateSucceeded {
			t.Fatalf("job = (%+v, %v), want SUCCEEDED", gotJob, err)
		}
		queries := countingRepo.cancelChecks.Load()
		maxAllowed := int64(2+int(elapsed/scanner.DefaultCancelCheckInterval)) + 1
		if queries == 0 || queries > maxAllowed || queries >= 50 {
			t.Fatalf("cancel queries for 1,000-entry walk = %d (elapsed=%s, maxAllowed=%d), want bounded << 1,000",
				queries, elapsed, maxAllowed)
		}
	})

	t.Run("1,000-entry walk stops within one interval of cancel request", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		if err := os.MkdirAll(rootDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		cbzData := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>CancelThousand</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("page-1"), method: zip.Store},
		)
		const totalEntries = 1000
		book0 := filepath.Join(rootDir, "book-0000.cbz")
		writeDiskFile(t, book0, cbzData)
		bookStat, err := os.Stat(book0)
		if err != nil {
			t.Fatalf("Stat book-0000.cbz: %v", err)
		}
		for i := 1; i < totalEntries; i++ {
			dst := filepath.Join(rootDir, fmt.Sprintf("book-%04d.cbz", i))
			if err := os.Link(book0, dst); err != nil {
				writeDiskFile(t, dst, cbzData)
			}
		}

		lib, _ := seedLibrary(t, transactor, "Thousand Cancel Lib", nil, []byte(rootDir))

		var openCalls atomic.Int32
		enteredMidWalk := make(chan struct{})
		releaseMidWalk := make(chan struct{})
		var midOnce, releaseOnce sync.Once
		releaseFn := func() {
			releaseOnce.Do(func() { close(releaseMidWalk) })
		}
		t.Cleanup(releaseFn)

		sc := mustScanner(t, transactor, scanner.Options{
			Open: func(openCtx context.Context, _ []byte) (scanner.ReadAtCloser, error) {
				n := openCalls.Add(1)
				if n == 25 {
					midOnce.Do(func() { close(enteredMidWalk) })
					select {
					case <-releaseMidWalk:
					case <-openCtx.Done():
						return nil, openCtx.Err()
					}
				} else if n > 25 {
					select {
					case <-time.After(2 * time.Millisecond):
					case <-openCtx.Done():
						return nil, openCtx.Err()
					}
				}
				return statBytesReadAtCloser{
					Reader: bytes.NewReader(cbzData),
					info:   bookStat,
				}, nil
			},
		})
		rawRepo := postgres.NewJobRepository(db.Pool)
		countingRepo := &countingCancelJobRepo{JobRepository: rawRepo}
		runner := newScanRunnerForRepo(t, countingRepo, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})
		if _, err := runner.Recover(ctx); err != nil {
			t.Fatalf("Recover: %v", err)
		}
		jobService := jobs.NewService(rawRepo, jobs.ServiceOptions{})

		jobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}

		runDone := make(chan error, 1)
		runStart := time.Now()
		go func() {
			claimed, rErr := runner.ClaimAndRunNext(ctx, domain.JobKindScan)
			if rErr == nil && !claimed {
				rErr = errors.New("expected SCAN job to be claimed")
			}
			runDone <- rErr
		}()

		select {
		case <-enteredMidWalk:
		case rErr := <-runDone:
			t.Fatalf("ClaimAndRunNext exited before mid-walk entry 25: err=%v openCalls=%d", rErr, openCalls.Load())
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for mid-walk entry 25 (openCalls=%d)", openCalls.Load())
		}

		cancelAt := time.Now()
		if _, err := jobService.CancelJob(ctx, adminPrincipal, jobID); err != nil {
			t.Fatalf("CancelJob: %v", err)
		}
		releaseFn()

		if err := <-runDone; err != nil {
			t.Fatalf("ClaimAndRunNext err = %v", err)
		}
		stopLatency := time.Since(cancelAt)
		runElapsed := time.Since(runStart)

		gotJob, err := rawRepo.GetJobByID(ctx, jobID)
		if err != nil || gotJob.State != domain.JobStateCancelled {
			t.Fatalf("job = (%+v, %v), want CANCELLED", gotJob, err)
		}
		opened := openCalls.Load()
		if opened >= totalEntries {
			t.Fatalf("opened %d of %d entries after mid-walk cancel; expected early stop", opened, totalEntries)
		}
		if stopLatency > scanner.DefaultCancelCheckInterval+300*time.Millisecond {
			t.Fatalf("stop latency after cancel = %s, want within one interval (%s)", stopLatency, scanner.DefaultCancelCheckInterval)
		}
		queries := countingRepo.cancelChecks.Load()
		maxAllowed := int64(1+int(runElapsed/scanner.DefaultCancelCheckInterval)) + 1
		if queries == 0 || queries > maxAllowed || queries >= 50 {
			t.Fatalf("cancel queries during cancelled 1,000-entry walk = %d (elapsed=%s, maxAllowed=%d)",
				queries, runElapsed, maxAllowed)
		}
	})
}

func TestScanModuleRunner_GuardedRootDiagnosticCheckpointAndCancellation(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
	makeBook := func(series, num, payload string) []byte {
		return buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>` + series + `</Series><Number>` + num + `</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte(payload), method: zip.Store},
		)
	}
	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), makeBook("G", "1", "job-g-old1"))
	writeDiskFile(t, filepath.Join(r2Dir, "keep2.cbz"), makeBook("H", "1", "job-h-keep2"))

	lib, roots := seedLibrary(t, transactor, "Guarded Job Diag Lib", nil, []byte(r1Dir), []byte(r2Dir))
	r1, r2 := roots[0], roots[1]

	logHandler := &scanLogHandler{}
	var cancelOnce atomic.Bool
	var jobIDToCancel atomic.Value
	adminPrincipal := &domain.Principal{
		User:        domain.User{ID: "admin-1", Username: "admin"},
		Permissions: []domain.Permission{domain.PermissionJobsReadAll, domain.PermissionJobsCancelAll},
	}

	var jobService *jobs.Service
	sc := mustScanner(t, transactor, scanner.Options{
		Logger: slog.New(logHandler),
		ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
			if string(rawDir) == r1Dir && cancelOnce.CompareAndSwap(true, false) {
				if id, ok := jobIDToCancel.Load().(string); ok && id != "" {
					_, _ = jobService.CancelJob(ctx, adminPrincipal, id)
				}
			}
			return os.ReadDir(string(rawDir))
		},
	})
	var runner *jobs.Runner
	var jobRepo *postgres.JobRepository
	runner, jobRepo, jobService = newScanRunner(t, db, sc, scanner.ModuleOptions{
		Workers:             1,
		CancelCheckInterval: time.Nanosecond,
	}, jobs.RunnerOptions{})

	// Baseline scan.
	baseJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan baseline: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext baseline = (%v, %v)", claimed, err)
	}
	if got, err := jobRepo.GetJobByID(ctx, baseJobID); err != nil || got.State != domain.JobStateSucceeded {
		t.Fatalf("baseline job = (%+v, %v)", got, err)
	}

	// Replace r1 and add a new file to healthy r2.
	if err := os.Remove(filepath.Join(r1Dir, "old1.cbz")); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(r1Dir, "new1.cbz"), makeBook("GNew", "1", "job-g-new1"))
	writeDiskFile(t, filepath.Join(r2Dir, "new2.cbz"), makeBook("H", "2", "job-h-new2"))

	// Guarded job completes SUCCEEDED on attempt 1 with actionable checkpoint and warn log.
	guardedJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan guarded: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext guarded = (%v, %v)", claimed, err)
	}
	gotGuarded, err := jobRepo.GetJobByID(ctx, guardedJobID)
	if err != nil || gotGuarded.State != domain.JobStateSucceeded || gotGuarded.Attempts != 1 {
		t.Fatalf("guarded job = (%+v, %v), want (SUCCEEDED, 1)", gotGuarded, err)
	}
	var cp struct {
		Status       string `json:"status"`
		GuardedRoots []struct {
			LibraryRootID     string `json:"library_root_id"`
			ConfirmationToken string `json:"confirmation_token"`
			MarkerStatus      string `json:"marker_status"`
		} `json:"guarded_roots"`
	}
	if err := json.Unmarshal(gotGuarded.Checkpoint, &cp); err != nil {
		t.Fatalf("unmarshal checkpoint %s: %v", gotGuarded.Checkpoint, err)
	}
	if cp.Status != "guarded_roots_withheld" || len(cp.GuardedRoots) != 1 || cp.GuardedRoots[0].LibraryRootID != r1.ID || cp.GuardedRoots[0].MarkerStatus != scanner.MarkerStatusBlank {
		t.Fatalf("unexpected guarded checkpoint: %+v", cp)
	}
	token := cp.GuardedRoots[0].ConfirmationToken

	logHandler.mu.Lock()
	var sawWarn bool
	for _, rec := range logHandler.records {
		if rec.Level == slog.LevelWarn && rec.Attrs["library_root_id"] == r1.ID && rec.Attrs["confirmation_token"] == token {
			sawWarn = true
		}
	}
	logHandler.mu.Unlock()
	if !sawWarn {
		t.Fatalf("expected Warn diagnostic carrying exact confirmation_token %q", token)
	}
	if got := listAssetsForRoot(ctx, t, transactor, r2.ID); len(got) != 2 {
		t.Fatalf("healthy r2 should have indexed new2.cbz, got %d", len(got))
	}
	if got := listAssetsForRoot(ctx, t, transactor, r1.ID); len(got) != 1 || !got[0].IsAvailable() {
		t.Fatalf("guarded r1 should keep old1 active and withhold new1, got %+v", got)
	}

	// Valid marker placed, but job cancelled during run -> CANCELLED and zero confirmed removals.
	writeDiskFile(t, marker1, []byte(token+"\n"))
	cancelJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan cancelled: %v", err)
	}
	jobIDToCancel.Store(cancelJobID)
	cancelOnce.Store(true)
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext cancelled = (%v, %v)", claimed, err)
	}
	gotCanc, err := jobRepo.GetJobByID(ctx, cancelJobID)
	if err != nil || gotCanc.State != domain.JobStateCancelled {
		t.Fatalf("cancelled job = (%+v, %v), want CANCELLED", gotCanc, err)
	}
	if got := listAssetsForRoot(ctx, t, transactor, r1.ID); len(got) != 1 || !got[0].IsAvailable() {
		t.Fatalf("cancelled confirmed scan must not mutate r1, got %+v", got)
	}
	if string(gotCanc.Checkpoint) != "{}" && len(gotCanc.Checkpoint) != 0 {
		t.Fatalf("cancelled scan must not save diagnostic checkpoint, got %s", gotCanc.Checkpoint)
	}

	// Subsequent uncancelled scan with the exact token reconciles r1 cleanly.
	confJobID, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan confirmed: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext confirmed = (%v, %v)", claimed, err)
	}
	gotConf, err := jobRepo.GetJobByID(ctx, confJobID)
	if err != nil || gotConf.State != domain.JobStateSucceeded {
		t.Fatalf("confirmed job = (%+v, %v), want SUCCEEDED", gotConf, err)
	}
	r1After := listAssetsForRoot(ctx, t, transactor, r1.ID)
	if len(r1After) != 2 {
		t.Fatalf("r1 after confirmed job = %d, want 2 (old1 missing + new1 active)", len(r1After))
	}
}

type faultConfirmationTransactor struct {
	inner     storage.Transactor
	volumeErr atomic.Pointer[error]
	assetErr  atomic.Pointer[error]
}

func (t *faultConfirmationTransactor) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	return t.inner.WithTx(ctx, func(tx storage.Tx) error {
		return fn(&faultConfirmationTx{Tx: tx, parent: t})
	})
}

func (t *faultConfirmationTransactor) WithReadCommittedTx(ctx context.Context, fn func(storage.Tx) error) error {
	return t.inner.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&faultConfirmationTx{Tx: tx, parent: t})
	})
}

type faultConfirmationTx struct {
	storage.Tx
	parent *faultConfirmationTransactor
}

func (tx *faultConfirmationTx) CatalogueWrites() storage.CatalogueWriteRepository {
	cw := tx.Tx.CatalogueWrites()
	if cw == nil {
		return nil
	}
	return &faultConfirmationCW{CatalogueWriteRepository: cw, parent: tx.parent}
}

type faultConfirmationCW struct {
	storage.CatalogueWriteRepository
	parent *faultConfirmationTransactor
}

func (cw *faultConfirmationCW) GetVolumeByIDForUpdate(ctx context.Context, id string) (*domain.Volume, error) {
	if ep := cw.parent.volumeErr.Swap(nil); ep != nil {
		return nil, *ep
	}
	return cw.CatalogueWriteRepository.GetVolumeByIDForUpdate(ctx, id)
}

func (cw *faultConfirmationCW) GetAssetByIDForUpdate(ctx context.Context, id string) (*domain.MediaAsset, error) {
	if ep := cw.parent.assetErr.Swap(nil); ep != nil {
		return nil, *ep
	}
	return cw.CatalogueWriteRepository.GetAssetByIDForUpdate(ctx, id)
}

func TestScanModuleRunner_ConfirmedRootLockFailurePropagatesAndStaleSucceeds(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
	makeBook := func(series, num, payload string) []byte {
		return buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>` + series + `</Series><Number>` + num + `</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte(payload), method: zip.Store},
		)
	}
	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), makeBook("LockFault", "1", "lf-old1"))
	writeDiskFile(t, filepath.Join(r2Dir, "keep2.cbz"), makeBook("LockFaultH", "1", "lf-keep2"))

	lib, roots := seedLibrary(t, transactor, "Confirmed Lock Fault Lib", nil, []byte(r1Dir), []byte(r2Dir))
	r1, r2 := roots[0], roots[1]

	faultTx := &faultConfirmationTransactor{inner: transactor}
	sc := mustScanner(t, faultTx, scanner.Options{})
	runner, jobRepo, jobService := newScanRunner(t, db, sc, scanner.ModuleOptions{Workers: 1}, jobs.RunnerOptions{})

	// Baseline.
	baseJob, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan baseline: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("baseline ClaimAndRunNext = (%v, %v)", claimed, err)
	}
	if got, _ := jobRepo.GetJobByID(ctx, baseJob); got.State != domain.JobStateSucceeded {
		t.Fatalf("baseline job = %+v", got)
	}

	// Replace r1 to obtain exact token.
	if err := os.Remove(filepath.Join(r1Dir, "old1.cbz")); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(r1Dir, "new1.cbz"), makeBook("LockFaultNew", "1", "lf-new1"))
	writeDiskFile(t, filepath.Join(r2Dir, "new2.cbz"), makeBook("LockFaultH", "2", "lf-new2"))

	guardJob, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan guard: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("guard ClaimAndRunNext = (%v, %v)", claimed, err)
	}
	gotGuard, _ := jobRepo.GetJobByID(ctx, guardJob)
	var cp struct {
		GuardedRoots []struct {
			ConfirmationToken string `json:"confirmation_token"`
		} `json:"guarded_roots"`
	}
	if err := json.Unmarshal(gotGuard.Checkpoint, &cp); err != nil || len(cp.GuardedRoots) != 1 {
		t.Fatalf("guard checkpoint = (%s, %v)", gotGuard.Checkpoint, err)
	}
	writeDiskFile(t, marker1, []byte(cp.GuardedRoots[0].ConfirmationToken+"\n"))

	// (1) Genuine DB error on volume lock propagates -> job requeues with error text, r1 rolled back with no new1 indexed.
	volFailure := errors.New("injected volume lock failure")
	faultTx.volumeErr.Store(&volFailure)
	faultJob1, err := scanner.TriggerScan(ctx, jobService, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("TriggerScan vol fault: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("vol fault ClaimAndRunNext = (%v, %v)", claimed, err)
	}
	gotFault1, _ := jobRepo.GetJobByID(ctx, faultJob1)
	if gotFault1.State != domain.JobStateQueued || gotFault1.LastError == nil || !bytes.Contains([]byte(*gotFault1.LastError), []byte("injected volume lock failure")) {
		t.Fatalf("volume lock failure must retry with original error, got %+v", gotFault1)
	}
	if r1Assets := listAssetsForRoot(ctx, t, transactor, r1.ID); len(r1Assets) != 1 || !r1Assets[0].IsAvailable() {
		t.Fatalf("r1 must remain untouched after volume lock rollback, got %+v", r1Assets)
	}
	if r2Assets := listAssetsForRoot(ctx, t, transactor, r2.ID); len(r2Assets) != 2 {
		t.Fatalf("healthy r2 should still have keep2+new2, got %+v", r2Assets)
	}

	// (2) Genuine DB error on asset lock propagates -> job requeues with original error, r1 rolled back.
	assetFailure := errors.New("injected asset lock failure")
	faultTx.assetErr.Store(&assetFailure)
	if _, err := db.Exec(ctx, `UPDATE jobs SET run_after = now() - interval '1 second' WHERE id = $1`, faultJob1); err != nil {
		t.Fatal(err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("asset fault ClaimAndRunNext = (%v, %v)", claimed, err)
	}
	gotFault2, _ := jobRepo.GetJobByID(ctx, faultJob1)
	if gotFault2.State != domain.JobStateQueued || gotFault2.LastError == nil || !bytes.Contains([]byte(*gotFault2.LastError), []byte("injected asset lock failure")) {
		t.Fatalf("asset lock failure must retry with original error, got %+v", gotFault2)
	}
	if r1Assets := listAssetsForRoot(ctx, t, transactor, r1.ID); len(r1Assets) != 1 || !r1Assets[0].IsAvailable() {
		t.Fatalf("r1 must remain untouched after asset lock rollback, got %+v", r1Assets)
	}

	// (3) Genuine storage.ErrNotFound (missing row during lock) is treated as stale_snapshot -> SUCCEEDED with checkpoint.
	notFoundErr := storage.ErrNotFound
	faultTx.assetErr.Store(&notFoundErr)
	if _, err := db.Exec(ctx, `UPDATE jobs SET run_after = now() - interval '1 second' WHERE id = $1`, faultJob1); err != nil {
		t.Fatal(err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("stale not-found ClaimAndRunNext = (%v, %v)", claimed, err)
	}
	gotStale, _ := jobRepo.GetJobByID(ctx, faultJob1)
	if gotStale.State != domain.JobStateSucceeded || !bytes.Contains(gotStale.Checkpoint, []byte(`"stale_snapshot"`)) {
		t.Fatalf("missing row stale_snapshot should succeed with diagnostic checkpoint, got %+v", gotStale)
	}
	if r1Assets := listAssetsForRoot(ctx, t, transactor, r1.ID); len(r1Assets) != 1 || !r1Assets[0].IsAvailable() {
		t.Fatalf("r1 must remain untouched on stale_snapshot rejection, got %+v", r1Assets)
	}
}
