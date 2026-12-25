package roots_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container/cbz/cbztest"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/roots"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

func writeRelocateTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
}

func newRootsRunner(t *testing.T, jobRepo storage.JobRepository, rel *roots.Relocator) *jobs.Runner {
	t.Helper()
	mod, err := roots.NewModule(rel)
	if err != nil {
		t.Fatalf("roots.NewModule: %v", err)
	}
	reg := module.NewRegistry()
	if err := reg.Register(mod); err != nil {
		t.Fatalf("reg.Register: %v", err)
	}
	runner := jobs.NewRunner(jobRepo, jobs.RunnerOptions{})
	if err := runner.RegisterModuleKinds(reg); err != nil {
		t.Fatalf("RegisterModuleKinds: %v", err)
	}
	if err := runner.RegisterModuleHandlers(reg); err != nil {
		t.Fatalf("RegisterModuleHandlers: %v", err)
	}
	if _, err := runner.Recover(t.Context()); err != nil {
		t.Fatalf("runner.Recover: %v", err)
	}
	return runner
}

func seedRelocateJob(
	ctx context.Context,
	t *testing.T,
	jobSvc *jobs.Service,
	libraryID string,
	rootID string,
	targetPathBytes []byte,
	maxAttempts int,
) string {
	t.Helper()
	relocateKey, err := domain.RelocateRootJobDedupeKey(libraryID)
	if err != nil {
		t.Fatalf("RelocateRootJobDedupeKey: %v", err)
	}
	scanKey, err := domain.ScanJobDedupeKey(libraryID)
	if err != nil {
		t.Fatalf("ScanJobDedupeKey: %v", err)
	}
	lockKey, err := domain.LibraryJobLockKey(libraryID)
	if err != nil {
		t.Fatalf("LibraryJobLockKey: %v", err)
	}
	payload, err := json.Marshal(roots.RelocateRootPayload{
		LibraryID:       libraryID,
		RootID:          rootID,
		TargetPathBytes: slices.Clone(targetPathBytes),
	})
	if err != nil {
		t.Fatalf("Marshal(RelocateRootPayload): %v", err)
	}
	if maxAttempts == 0 {
		maxAttempts = roots.DefaultRelocateRootMaxAttempts
	}
	jobID, err := jobSvc.Trigger(ctx, jobs.TriggerRequest{
		Kind:               domain.JobKindRelocateRoot,
		Payload:            payload,
		DedupeKey:          &relocateKey,
		LockKey:            lockKey,
		ConflictDedupeKeys: []string{scanKey, relocateKey},
		MaxAttempts:        maxAttempts,
	})
	if err != nil {
		t.Fatalf("jobSvc.Trigger(RELOCATE_ROOT): %v", err)
	}
	return jobID
}

type seededRelocateFixture struct {
	lib       domain.Library
	root      domain.LibraryRoot
	avail     domain.MediaAsset
	missing   domain.MediaAsset
	retired   domain.MediaAsset
	userID    string
	availData []byte
	missData  []byte
	retData   []byte
}

func seedRelocateFixture(
	ctx context.Context,
	t *testing.T,
	db *testdb.TestDB,
	transactor *postgres.Transactor,
	svc *roots.ConfigService,
	admin *domain.Principal,
	mode domain.LibraryMode,
	oldRoot string,
	intakeDir string,
) seededRelocateFixture {
	t.Helper()
	if admin != nil && admin.User.ID != "" {
		if _, err := db.Exec(ctx, `
			INSERT INTO users (id, username, created_at, updated_at)
			VALUES ($1, $2, NOW(), NOW())
			ON CONFLICT (id) DO NOTHING
		`, admin.User.ID, admin.User.Username); err != nil {
			t.Fatalf("ensure admin user: %v", err)
		}
	}

	availData := cbztest.ComicCBZ(t, "Reloc", "One", "1", "page-avail-001")
	missData := cbztest.ComicCBZ(t, "Reloc", "Two", "2", "page-miss-002")
	retData := cbztest.ComicCBZ(t, "Reloc", "Three", "3", "page-ret-003")

	availPath := filepath.Join(oldRoot, "Reloc/v01.cbz")
	missPath := filepath.Join(oldRoot, "Reloc/v02-missing.cbz")
	retPath := filepath.Join(oldRoot, "Reloc/v03-retired.cbz")
	writeRelocateTestFile(t, availPath, availData)
	writeRelocateTestFile(t, missPath, missData)
	writeRelocateTestFile(t, retPath, retData)

	req := app.CreateLibraryRequest{
		Name:  "Reloc Lib " + domain.MustNewID(),
		Mode:  mode,
		Roots: [][]byte{[]byte(oldRoot)},
	}
	if mode == domain.LibraryModeManaged {
		req.IntakePath = []byte(intakeDir)
	}
	created, err := svc.CreateLibrary(ctx, admin, req)
	if err != nil {
		t.Fatalf("CreateLibrary: %v", err)
	}
	lib := created.Library
	root := created.Roots[0]

	sc, err := scanner.NewScanner(transactor, scanner.Options{})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 3 {
		t.Fatalf("initial ScanLibrary = (%+v, %v), want Complete IndexedCount=3", res, err)
	}

	// Remove missing/retired files from oldRoot so they reflect prior missing/retired state,
	// and seed historical digest + missing/retired timestamps + reading_progress.
	if err := os.Remove(missPath); err != nil {
		t.Fatalf("remove missPath: %v", err)
	}
	if err := os.Remove(retPath); err != nil {
		t.Fatalf("remove retPath: %v", err)
	}

	assets, err := postgres.NewCatalogueWriteRepository(db.Pool).ListAssetsByRoot(ctx, root.ID)
	if err != nil {
		t.Fatalf("ListAssetsByRoot: %v", err)
	}
	if len(assets) != 3 {
		t.Fatalf("expected 3 assets, got %d", len(assets))
	}
	byRel := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		byRel[string(a.RelPathBytes)] = a
	}
	avail := byRel["Reloc/v01.cbz"]
	miss := byRel["Reloc/v02-missing.cbz"]
	ret := byRel["Reloc/v03-retired.cbz"]

	missAt := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	retAt := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	userID := domain.MustNewID()
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Users().CreateUser(ctx, &domain.User{ID: userID, Username: "reader-" + userID}); err != nil {
			return err
		}
		cw := tx.CatalogueWrites()
		miss.MissingSince = &missAt
		if err := cw.UpdateAsset(ctx, &miss); err != nil {
			return err
		}
		ret.MissingSince = &missAt
		ret.RetiredAt = &retAt
		return cw.UpdateAsset(ctx, &ret)
	}); err != nil {
		t.Fatalf("update missing/retired state: %v", err)
	}

	if _, err := db.Exec(ctx, `
		INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
		VALUES ($1, $2, $3, FALSE, $4, $5)
	`, avail.ID, string(domain.DigestKindXXH364Partial), "0000000000000001", string(domain.DigestReasonWriteBack), missAt); err != nil {
		t.Fatalf("insert historical digest: %v", err)
	}

	if _, err := db.Exec(ctx, `
		INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, device, source, completed, updated_at)
		VALUES ($1, $2, '{"type":"page","page":4}'::jsonb, 0.4, 'kobo', 'KOMGA', false, $3)
	`, userID, avail.VolumeID, retAt); err != nil {
		t.Fatalf("insert reading_progress: %v", err)
	}

	return seededRelocateFixture{
		lib:       lib,
		root:      root,
		avail:     avail,
		missing:   miss,
		retired:   ret,
		userID:    userID,
		availData: availData,
		missData:  missData,
		retData:   retData,
	}
}

func assertRelocateFixturePreserved(ctx context.Context, t *testing.T, db *testdb.TestDB, f seededRelocateFixture, wantPath []byte) {
	t.Helper()
	rootsList, err := postgres.NewLibraryRepository(db.Pool).ListLibraryRoots(ctx, f.lib.ID)
	if err != nil {
		t.Fatalf("ListLibraryRoots: %v", err)
	}
	if len(rootsList) != 1 || rootsList[0].ID != f.root.ID {
		t.Fatalf("roots = %+v, want single root %q", rootsList, f.root.ID)
	}
	if !bytes.Equal(rootsList[0].Path.Bytes, wantPath) {
		t.Fatalf("root.Path.Bytes = %q, want %q", rootsList[0].Path.Bytes, wantPath)
	}

	assets, err := postgres.NewCatalogueWriteRepository(db.Pool).ListAssetsByRoot(ctx, f.root.ID)
	if err != nil {
		t.Fatalf("ListAssetsByRoot: %v", err)
	}
	if len(assets) != 3 {
		t.Fatalf("expected 3 assets preserved, got %d", len(assets))
	}
	byID := make(map[string]domain.MediaAsset, 3)
	for _, a := range assets {
		byID[a.ID] = a
	}

	gotAvail, ok := byID[f.avail.ID]
	if !ok || !bytes.Equal(gotAvail.RelPathBytes, f.avail.RelPathBytes) || gotAvail.MissingSince != nil || gotAvail.RetiredAt != nil {
		t.Fatalf("available asset altered: %+v", gotAvail)
	}
	if len(gotAvail.Digests) != 1 || !gotAvail.Digests[0].IsCurrent {
		t.Fatalf("expected current digest preserved on avail asset, got %+v", gotAvail.Digests)
	}
	if digestCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM asset_digests WHERE asset_id = $1`, f.avail.ID); digestCount != 2 {
		t.Fatalf("expected 2 asset_digests rows (current+historical) preserved, got %d", digestCount)
	}
	gotMiss, ok := byID[f.missing.ID]
	if !ok || gotMiss.MissingSince == nil || gotMiss.RetiredAt != nil {
		t.Fatalf("missing asset state altered: %+v", gotMiss)
	}
	gotRet, ok := byID[f.retired.ID]
	if !ok || gotRet.MissingSince == nil || gotRet.RetiredAt == nil {
		t.Fatalf("retired asset state altered: %+v", gotRet)
	}

	prog := testdb.QueryVal[float64](ctx, t, db, `SELECT total_progression FROM reading_progress WHERE user_id = $1 AND volume_id = $2`,
		f.userID, f.avail.VolumeID)
	if prog < 0.39 || prog > 0.41 {
		t.Fatalf("reading_progress = %v, want 0.4", prog)
	}
}

func TestRelocateRoot_VirtualAndManagedSuccessAndPreservation(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, tc := range []struct {
		name              string
		mode              domain.LibraryMode
		includeMissTarget bool
	}{
		{name: "VIRTUAL absent missing/retired allowed", mode: domain.LibraryModeVirtual, includeMissTarget: false},
		{name: "MANAGED present matching missing/retired verified", mode: domain.LibraryModeManaged, includeMissTarget: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			canonBase := roots.CanonTempDir(t)
			oldRoot := filepath.Join(canonBase, "old")
			newRoot := filepath.Join(canonBase, "new")
			aliasNew := filepath.Join(canonBase, "alias-new")
			intakeDir := filepath.Join(canonBase, "intake")
			if err := os.MkdirAll(intakeDir, 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}

			fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, tc.mode, oldRoot, intakeDir)
			availDst := filepath.Join(newRoot, "Reloc/v01.cbz")
			writeRelocateTestFile(t, availDst, fix.availData)
			if fix.avail.FileMtime != nil {
				if err := os.Chtimes(availDst, *fix.avail.FileMtime, *fix.avail.FileMtime); err != nil {
					t.Fatalf("Chtimes(v01): %v", err)
				}
			}
			if tc.includeMissTarget {
				writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v02-missing.cbz"), fix.missData)
				writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v03-retired.cbz"), fix.retData)
			}
			if err := os.Symlink(newRoot, aliasNew); err != nil {
				t.Fatalf("Symlink: %v", err)
			}

			jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
				RootID: fix.root.ID,
				Path:   []byte(aliasNew),
			})
			if err != nil {
				t.Fatalf("RelocateRoot: %v", err)
			}

			rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{})
			if err != nil {
				t.Fatalf("NewRelocator: %v", err)
			}
			jobRepo := postgres.NewJobRepository(db.Pool)
			runner := newRootsRunner(t, jobRepo, rel)
			if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
				t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
			}

			gotJob, err := jobRepo.GetJobByID(ctx, jobID)
			if err != nil || gotJob.State != domain.JobStateSucceeded {
				t.Fatalf("relocate job = (%+v, %v), want SUCCEEDED", gotJob, err)
			}
			assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))

			// Verify ordinary scan works cleanly on the relocated root.
			sc, err := scanner.NewScanner(transactor, scanner.Options{})
			if err != nil {
				t.Fatalf("NewScanner: %v", err)
			}
			scanRes, err := sc.ScanLibrary(ctx, fix.lib.ID, scanner.ScanOptions{})
			if err != nil || !scanRes.Complete {
				t.Fatalf("post-relocate ScanLibrary = (%+v, %v), want Complete", scanRes, err)
			}
			if tc.includeMissTarget && scanRes.RestoredCount != 2 {
				t.Fatalf("expected 2 missing/retired files revived by post-relocate scan, got %+v", scanRes)
			}
			if !tc.includeMissTarget && scanRes.UnchangedCount != 1 {
				t.Fatalf("expected 1 unchanged file on post-relocate scan, got %+v", scanRes)
			}
		})
	}
}

func TestRelocateRoot_VerificationAndOverlapFailures(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)

	// Setup an unrelated library root + managed intake to test overlap rejection.
	otherRoot := filepath.Join(canonBase, "other-root")
	otherIntake := filepath.Join(canonBase, "other-intake")
	writeRelocateTestFile(t, filepath.Join(otherRoot, "x.cbz"), cbztest.ComicCBZ(t, "Other", "1", "1", "x"))
	if err := os.MkdirAll(otherIntake, 0o755); err != nil {
		t.Fatalf("MkdirAll(otherIntake): %v", err)
	}
	otherCreated, err := svc.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:       "Other Managed Lib",
		Mode:       domain.LibraryModeManaged,
		IntakePath: []byte(otherIntake),
		Roots:      [][]byte{[]byte(otherRoot)},
	})
	if err != nil {
		t.Fatalf("CreateLibrary(Other): %v", err)
	}

	setupCase := func(t *testing.T) (seededRelocateFixture, string, string) {
		t.Helper()
		caseDir := filepath.Join(canonBase, "case-"+domain.MustNewID())
		oldRoot := filepath.Join(caseDir, "old")
		newRoot := filepath.Join(caseDir, "new")
		ownIntake := filepath.Join(caseDir, "intake")
		if err := os.MkdirAll(ownIntake, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeManaged, oldRoot, ownIntake)
		return fix, newRoot, ownIntake
	}

	t.Run("enqueue rejects overlapping target paths", func(t *testing.T) {
		fix, _, ownIntake := setupCase(t)
		for _, target := range [][]byte{
			[]byte(otherRoot),
			[]byte(filepath.Join(otherRoot, "sub")),
			[]byte(filepath.Dir(otherRoot)),
			[]byte(otherIntake),
			[]byte(ownIntake),
		} {
			if _, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
				RootID: fix.root.ID,
				Path:   target,
			}); !errors.Is(err, app.ErrConflict) || !errors.Is(err, roots.ErrPathOverlap) {
				t.Fatalf("RelocateRoot(%q) = %v, want ErrConflict + ErrPathOverlap", target, err)
			}
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, fix.root.Path.Bytes)
	})

	runAndExpectFail := func(t *testing.T, fix seededRelocateFixture, newRoot string, relOpts roots.RelocatorOptions, wantErr error) {
		t.Helper()
		jobRepo := postgres.NewJobRepository(db.Pool)
		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}
		rel, err := roots.NewRelocator(transactor, relOpts)
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateFailed {
			t.Fatalf("job = (%+v, %v), want FAILED", got, err)
		}
		if wantErr != nil && (got.LastError == nil || !bytes.Contains([]byte(*got.LastError), []byte(wantErr.Error()))) {
			t.Fatalf("job LastError = %v, want substring %q", got.LastError, wantErr.Error())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, fix.root.Path.Bytes)
	}

	t.Run("missing required file fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		if err := os.MkdirAll(newRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{}, roots.ErrMissingAssetFile)
	})

	t.Run("matching size and mtime with altered content fails fingerprint check", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		// Same length as availData, different bytes at the start of the ZIP header/comment.
		altered := append([]byte(nil), fix.availData...)
		altered[0] ^= 0xff
		if len(altered) != len(fix.availData) {
			t.Fatalf("size mismatch in test setup")
		}
		dst := filepath.Join(newRoot, "Reloc/v01.cbz")
		writeRelocateTestFile(t, dst, altered)
		if fix.avail.FileMtime != nil {
			if err := os.Chtimes(dst, *fix.avail.FileMtime, *fix.avail.FileMtime); err != nil {
				t.Fatalf("Chtimes: %v", err)
			}
		}
		if _, err := db.Exec(ctx, `UPDATE media_assets SET file_size = $1 WHERE id = $2`, int64(len(altered)), fix.avail.ID); err != nil {
			t.Fatalf("update file_size: %v", err)
		}
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{}, roots.ErrDigestMismatch)
	})

	t.Run("unreadable required file fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		dst := filepath.Join(newRoot, "Reloc/v01.cbz")
		writeRelocateTestFile(t, dst, fix.availData)
		if runtime.GOOS != "windows" {
			if err := os.Chmod(dst, 0o000); err != nil {
				t.Fatalf("Chmod: %v", err)
			}
			defer func() { _ = os.Chmod(dst, 0o600) }()
		}
		opts := roots.RelocatorOptions{}
		if os.Geteuid() == 0 {
			opts.Open = func(_ context.Context, _ []byte) (scanner.ReadAtCloser, error) {
				return nil, os.ErrPermission
			}
		}
		runAndExpectFail(t, fix, newRoot, opts, roots.ErrUnreadableAssetFile)
	})

	t.Run("present missing or retired asset with wrong digest fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v03-retired.cbz"), []byte("wrong-retired-bytes"))
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{}, roots.ErrDigestMismatch)
	})

	t.Run("present asset without verifiable XXH3_64_PARTIAL digest fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v02-missing.cbz"), fix.missData)
		if _, err := db.Exec(ctx, `DELETE FROM asset_digests WHERE asset_id = $1 AND kind = 'XXH3_64_PARTIAL'`, fix.missing.ID); err != nil {
			t.Fatalf("delete partial digest: %v", err)
		}
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{}, roots.ErrMissingVerificationDigest)
	})

	t.Run("overlap introduced during verification fails before activation", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)
		nested := filepath.Join(newRoot, "Reloc")
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{
			OnAfterVerify: func(hookCtx context.Context, _ domain.Job) error {
				_, addErr := svc.AddRoot(hookCtx, admin, app.AddLibraryRootRequest{
					LibraryID: otherCreated.Library.ID,
					Path:      []byte(nested),
				})
				return addErr
			},
		}, roots.ErrPathOverlap)
	})

	t.Run("verified file replaced in place with matching size and mtime after verification fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		dst := filepath.Join(newRoot, "Reloc/v01.cbz")
		writeRelocateTestFile(t, dst, fix.availData)
		if fix.avail.FileMtime != nil {
			if err := os.Chtimes(dst, *fix.avail.FileMtime, *fix.avail.FileMtime); err != nil {
				t.Fatalf("Chtimes: %v", err)
			}
		}
		altered := append([]byte(nil), fix.availData...)
		altered[0] ^= 0xff
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				if err := os.WriteFile(dst, altered, 0o600); err != nil {
					return err
				}
				if fix.avail.FileMtime != nil {
					return os.Chtimes(dst, *fix.avail.FileMtime, *fix.avail.FileMtime)
				}
				return nil
			},
		}, roots.ErrDigestMismatch)
	})

	t.Run("verified file replaced by atomic rename after verification fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		dst := filepath.Join(newRoot, "Reloc/v01.cbz")
		writeRelocateTestFile(t, dst, fix.availData)
		altered := cbztest.ComicCBZ(t, "Reloc", "Tampered", "1", "tampered-body-diff")
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				tmp := dst + ".tmp"
				if err := os.WriteFile(tmp, altered, 0o600); err != nil {
					return err
				}
				return os.Rename(tmp, dst)
			},
		}, roots.ErrDigestMismatch)
	})

	t.Run("verified required file removed after verification fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		dst := filepath.Join(newRoot, "Reloc/v01.cbz")
		writeRelocateTestFile(t, dst, fix.availData)
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				return os.Remove(dst)
			},
		}, roots.ErrMissingAssetFile)
	})

	t.Run("verified file replaced while waiting on contended global configuration lock fails verification", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		dst := filepath.Join(newRoot, "Reloc/v01.cbz")
		writeRelocateTestFile(t, dst, fix.availData)
		altered := append([]byte(nil), fix.availData...)
		altered[0] ^= 0xff

		lockAcquired := make(chan struct{})
		holderDone := make(chan error, 1)
		holderCtx, holderCancel := context.WithCancel(ctx)
		defer holderCancel()

		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				go func() {
					holderDone <- transactor.WithReadCommittedTx(holderCtx, func(tx storage.Tx) error {
						if err := tx.Libraries().LockConfiguration(holderCtx); err != nil {
							return err
						}
						close(lockAcquired)

						// Wait until Relocator's TryLockConfiguration observed contention and entered
						// waitForConfigLockRelease (blocked on AcquireLibraryConfigLock).
						waitCtx, cancelWait := context.WithTimeout(holderCtx, 8*time.Second)
						waitErr := testdb.WaitForLockWaiter(waitCtx, db, "query ILIKE '%pg_advisory_xact_lock%'", 1, nil)
						cancelWait()
						if waitErr != nil {
							return waitErr
						}

						if err := os.WriteFile(dst, altered, 0o600); err != nil {
							return err
						}
						if fix.avail.FileMtime != nil {
							return os.Chtimes(dst, *fix.avail.FileMtime, *fix.avail.FileMtime)
						}
						return nil
					})
				}()
				select {
				case <-lockAcquired:
					return nil
				case err := <-holderDone:
					return fmt.Errorf("config lock holder exited early: %w", err)
				case <-holderCtx.Done():
					return holderCtx.Err()
				}
			},
		}, roots.ErrDigestMismatch)

		if err := <-holderDone; err != nil {
			t.Fatalf("config lock holder err = %v", err)
		}
	})

	t.Run("previously absent optional file appearing after verification with wrong digest fails", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)
		missDst := filepath.Join(newRoot, "Reloc/v02-missing.cbz")
		runAndExpectFail(t, fix, newRoot, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				return os.WriteFile(missDst, []byte("appeared-with-bad-bytes"), 0o600)
			},
		}, roots.ErrDigestMismatch)
	})

	t.Run("previously absent optional file appearing after verification with valid digest re-verifies and activates", func(t *testing.T) {
		fix, newRoot, _ := setupCase(t)
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)
		missDst := filepath.Join(newRoot, "Reloc/v02-missing.cbz")

		jobRepo := postgres.NewJobRepository(db.Pool)
		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}
		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				return os.WriteFile(missDst, fix.missData, 0o600)
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateSucceeded {
			t.Fatalf("job = (%+v, %v), want SUCCEEDED", got, err)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})
}

func TestRelocateRoot_CancellationAndCrashRecoveryBothSides(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)
	jobRepo := postgres.NewJobRepository(db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})

	// 1. Cancellation before activation (during OnAfterVerify) leaves old path intact.
	t.Run("cancel before activation aborts without changing root", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "cancel-old")
		newRoot := filepath.Join(canonBase, "cancel-new")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			OnAfterVerify: func(hookCtx context.Context, _ domain.Job) error {
				_, cErr := jobSvc.CancelJob(hookCtx, admin, jobID)
				return cErr
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateCancelled {
			t.Fatalf("job = (%+v, %v), want CANCELLED", got, err)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(oldRoot))
	})

	// 2. Crash BEFORE activation: Recover requeues, second attempt verifies and succeeds.
	t.Run("crash before activation recovers via requeue and succeeds on retry", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "precrash-old")
		newRoot := filepath.Join(canonBase, "precrash-new")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		crashCtx, crashCancel := context.WithCancel(ctx)
		relCrash, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				crashCancel()
				return context.Canceled
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator(crash): %v", err)
		}
		runner1 := newRootsRunner(t, jobRepo, relCrash)
		if claimed, err := runner1.ClaimAndRunNext(crashCtx, domain.JobKindRelocateRoot); !claimed || !errors.Is(err, context.Canceled) {
			t.Fatalf("ClaimAndRunNext(crash) = (%v, %v), want (true, context.Canceled)", claimed, err)
		}

		// Old root must still be authoritative and job still RUNNING.
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(oldRoot))
		mid, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || mid.State != domain.JobStateRunning || mid.Attempts != 1 {
			t.Fatalf("interrupted pre-activation job = (%+v, %v)", mid, err)
		}

		// Startup recovery requeues; attempt 2 runs cleanly and activates newRoot.
		relRecover, err := roots.NewRelocator(transactor, roots.RelocatorOptions{})
		if err != nil {
			t.Fatalf("NewRelocator(recover): %v", err)
		}
		runner2 := newRootsRunner(t, jobRepo, relRecover)
		afterRec, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || afterRec.State != domain.JobStateQueued || string(afterRec.Checkpoint) != "{}" {
			t.Fatalf("recovered pre-activation job = (%+v, %v), want QUEUED checkpoint={}", afterRec, err)
		}
		if claimed, err := runner2.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext(attempt 2) = (%v, %v)", claimed, err)
		}
		final, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || final.State != domain.JobStateSucceeded || final.Attempts != 2 {
			t.Fatalf("final job = (%+v, %v), want SUCCEEDED attempts=2", final, err)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})

	// 3. Crash AFTER activation: Recover reconciles committed activation to SUCCEEDED.
	t.Run("crash after activation recovers directly as SUCCEEDED", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "postcrash-old")
		newRoot := filepath.Join(canonBase, "postcrash-new")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		crashCtx, crashCancel := context.WithCancel(ctx)
		relCrash, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			OnAfterActivate: func(hookCtx context.Context, _ domain.Job) error {
				// Even if cancel is requested right after activation committed, recovery must treat
				// the committed activation as SUCCEEDED.
				_, _ = jobSvc.CancelJob(hookCtx, admin, jobID)
				crashCancel()
				return context.Canceled
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator(post-crash): %v", err)
		}
		runner1 := newRootsRunner(t, jobRepo, relCrash)
		if claimed, err := runner1.ClaimAndRunNext(crashCtx, domain.JobKindRelocateRoot); !claimed || !errors.Is(err, context.Canceled) {
			t.Fatalf("ClaimAndRunNext(post-crash) = (%v, %v)", claimed, err)
		}

		// Activation already committed new path while job remained RUNNING.
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))

		relRecover, err := roots.NewRelocator(transactor, roots.RelocatorOptions{})
		if err != nil {
			t.Fatalf("NewRelocator(recover): %v", err)
		}
		_ = newRootsRunner(t, jobRepo, relRecover)

		final, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || final.State != domain.JobStateSucceeded || final.Attempts != 1 {
			t.Fatalf("post-activation recovered job = (%+v, %v), want SUCCEEDED attempts=1", final, err)
		}
		// Dedupe key must be released.
		if _, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(filepath.Join(canonBase, "postcrash-next")),
		}); err != nil {
			t.Fatalf("expected RELOCATE_ROOT reservation released after recovery, got %v", err)
		}
	})
}

func TestRelocateRoot_SameLibraryExclusionAndIndependentLibraries(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)

	oldA := filepath.Join(canonBase, "libA-old")
	newA := filepath.Join(canonBase, "libA-new")
	oldB := filepath.Join(canonBase, "libB-old")
	newB := filepath.Join(canonBase, "libB-new")
	fixA := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldA, "")
	fixB := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldB, "")
	writeRelocateTestFile(t, filepath.Join(newA, "Reloc/v01.cbz"), fixA.availData)
	writeRelocateTestFile(t, filepath.Join(newB, "Reloc/v01.cbz"), fixB.availData)

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})

	// 1. Concurrent SCAN vs RelocateRoot race on libA: exactly one succeeds, one gets ErrConflict.
	start := make(chan struct{})
	var wg sync.WaitGroup
	var scanErr, relocErr error
	var scanID, relocID string
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		scanID, scanErr = scanner.TriggerScan(ctx, jobSvc, fixA.lib.ID, scanner.TriggerScanOptions{})
	}()
	go func() {
		defer wg.Done()
		<-start
		relocID, relocErr = svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fixA.root.ID,
			Path:   []byte(newA),
		})
	}()
	close(start)
	wg.Wait()

	if (scanErr == nil) == (relocErr == nil) {
		t.Fatalf("expected exactly one winner in SCAN vs RelocateRoot race: scan=(%q,%v) reloc=(%q,%v)",
			scanID, scanErr, relocID, relocErr)
	}
	if scanErr != nil && !errors.Is(scanErr, app.ErrConflict) {
		t.Fatalf("scanErr = %v, want ErrConflict", scanErr)
	}
	if relocErr != nil && !errors.Is(relocErr, app.ErrConflict) {
		t.Fatalf("relocErr = %v, want ErrConflict", relocErr)
	}

	// Independent library B proceeds without interference while libA is reserved!
	scanBID, err := scanner.TriggerScan(ctx, jobSvc, fixB.lib.ID, scanner.TriggerScanOptions{})
	if err != nil || scanBID == "" {
		t.Fatalf("independent libB TriggerScan while libA active = (%q, %v)", scanBID, err)
	}
	if _, err := jobRepo.RequestCancel(ctx, scanBID, time.Now().UTC()); err != nil {
		t.Fatalf("cancel libB scan: %v", err)
	}

	// Cancel whichever won on libA to reset, then test retry backoff exclusion.
	winnerID := scanID
	if relocID != "" {
		winnerID = relocID
	}
	if _, err := jobRepo.RequestCancel(ctx, winnerID, time.Now().UTC()); err != nil {
		t.Fatalf("cancel winner %q: %v", winnerID, err)
	}

	// 2. Retry backoff exclusion for RELOCATE_ROOT -> blocks SCAN & RelocateRoot on libA, allows libB.
	relocID2, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
		RootID: fixA.root.ID,
		Path:   []byte(newA),
	})
	if err != nil {
		t.Fatalf("RelocateRoot(libA): %v", err)
	}
	claimed, err := jobRepo.ClaimNext(ctx, domain.JobKindRelocateRoot, time.Now().UTC())
	if err != nil || claimed.ID != relocID2 {
		t.Fatalf("ClaimNext = (%+v, %v), want %q", claimed, err, relocID2)
	}
	if _, err := jobRepo.FailOrRetry(ctx, claimed.ID, claimed.Attempts, "backoff", time.Now().UTC().Add(time.Hour), time.Now().UTC()); err != nil {
		t.Fatalf("FailOrRetry: %v", err)
	}
	if _, err := scanner.TriggerScan(ctx, jobSvc, fixA.lib.ID, scanner.TriggerScanOptions{}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("TriggerScan(libA during RELOCATE_ROOT backoff) = %v, want ErrConflict", err)
	}
	if _, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
		RootID: fixA.root.ID,
		Path:   []byte(newA),
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("RelocateRoot(libA during RELOCATE_ROOT backoff) = %v, want ErrConflict", err)
	}
	if relocBID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
		RootID: fixB.root.ID,
		Path:   []byte(newB),
	}); err != nil || relocBID == "" {
		t.Fatalf("RelocateRoot(libB while libA in backoff) = (%q, %v)", relocBID, err)
	}

	// Concurrent RelocateRoot vs RelocateRoot on libB (while libB already has QUEUED RELOCATE_ROOT) -> ErrConflict.
	var secondConflict atomic.Int32
	if _, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
		RootID: fixB.root.ID,
		Path:   []byte(newB),
	}); errors.Is(err, app.ErrConflict) {
		secondConflict.Add(1)
	}
	if secondConflict.Load() != 1 {
		t.Fatalf("expected second RelocateRoot on libB to return ErrConflict")
	}

	// Clean up backoff job and verify repeat SCAN deduplication still works.
	if _, err := jobRepo.RequestCancel(ctx, relocID2, time.Now().UTC()); err != nil {
		t.Fatalf("cancel backoff job: %v", err)
	}
	s1, err := scanner.TriggerScan(ctx, jobSvc, fixA.lib.ID, scanner.TriggerScanOptions{})
	if err != nil {
		t.Fatalf("TriggerScan #1 after cancel: %v", err)
	}
	s2, err := scanner.TriggerScan(ctx, jobSvc, fixA.lib.ID, scanner.TriggerScanOptions{})
	if err != nil || s2 != s1 {
		t.Fatalf("repeat TriggerScan = (%q, %v), want %q", s2, err, s1)
	}
}

type lostCommitAckTransactor struct {
	inner             storage.Transactor
	activationCommits atomic.Int32
	injectOnce        atomic.Bool
	afterCommit       func(ctx context.Context) error
}

func (l *lostCommitAckTransactor) WithTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return l.inner.WithTx(ctx, fn)
}

func (l *lostCommitAckTransactor) WithReadCommittedTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	var sawActivation bool
	err := l.inner.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&lostCommitAckTx{
			Tx:            tx,
			parent:        l,
			sawActivation: &sawActivation,
		})
	})
	if err != nil {
		return err
	}
	if sawActivation {
		l.activationCommits.Add(1)
		if l.afterCommit != nil {
			if hookErr := l.afterCommit(ctx); hookErr != nil {
				return hookErr
			}
		}
		if l.injectOnce.CompareAndSwap(true, false) {
			return errors.New("simulated lost commit acknowledgment")
		}
	}
	return nil
}

type lostCommitAckTx struct {
	storage.Tx
	parent        *lostCommitAckTransactor
	sawActivation *bool
}

func (t *lostCommitAckTx) Libraries() storage.LibraryRepository {
	return &lostCommitAckLibRepo{
		LibraryRepository: t.Tx.Libraries(),
		sawActivation:     t.sawActivation,
	}
}

type lostCommitAckLibRepo struct {
	storage.LibraryRepository
	sawActivation *bool
}

func (r *lostCommitAckLibRepo) UpdateLibraryRootPath(ctx context.Context, id string, path domain.PathIdentity) (*domain.LibraryRoot, error) {
	*r.sawActivation = true
	return r.LibraryRepository.UpdateLibraryRootPath(ctx, id, path)
}

func TestRelocateRoot_CommitAckAndInFlightOutcomeSettlement(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)
	jobRepo := postgres.NewJobRepository(db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})

	t.Run("lost commit ACK with single attempt and concurrent cancel_requested settles SUCCEEDED", func(t *testing.T) {
		caseDir := filepath.Join(canonBase, "lost-ack-"+domain.MustNewID())
		oldRoot := filepath.Join(caseDir, "old")
		newRoot := filepath.Join(caseDir, "new")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID := seedRelocateJob(ctx, t, jobSvc, fix.lib.ID, fix.root.ID, []byte(newRoot), 1)

		faultTx := &lostCommitAckTransactor{inner: transactor}
		faultTx.injectOnce.Store(true)
		faultTx.afterCommit = func(hookCtx context.Context) error {
			_, cErr := jobSvc.CancelJob(hookCtx, admin, jobID)
			return cErr
		}

		rel, err := roots.NewRelocator(faultTx, roots.RelocatorOptions{})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v), want (true, nil)", claimed, err)
		}
		if claimedAgain, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || claimedAgain {
			t.Fatalf("unexpected retry ClaimAndRunNext = (%v, %v)", claimedAgain, err)
		}
		if commits := faultTx.activationCommits.Load(); commits != 1 {
			t.Fatalf("activationCommits = %d, want 1", commits)
		}

		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID: %v", err)
		}
		if got.State != domain.JobStateSucceeded || got.Attempts != 1 || got.LastError != nil {
			t.Fatalf("job = %+v, want SUCCEEDED attempts=1 last_error=nil", got)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})

	runInFlightCase := func(t *testing.T, shouldCommit bool, maxAttempts int) (seededRelocateFixture, string, string, string, *jobs.Runner, *inFlightActivationTransactor) {
		t.Helper()
		caseDir := filepath.Join(canonBase, "inflight-"+domain.MustNewID())
		oldRoot := filepath.Join(caseDir, "old")
		newRoot := filepath.Join(caseDir, "new")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID := seedRelocateJob(ctx, t, jobSvc, fix.lib.ID, fix.root.ID, []byte(newRoot), maxAttempts)

		faultTx := &inFlightActivationTransactor{
			inner:           transactor,
			testCtx:         ctx,
			shouldCommit:    shouldCommit,
			inFlightReady:   make(chan struct{}),
			releaseInFlight: make(chan struct{}),
			bgDone:          make(chan error, 1),
		}
		faultTx.injectInFlight.Store(true)
		defer faultTx.release()

		rel, err := roots.NewRelocator(faultTx, roots.RelocatorOptions{})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)

		runDone := make(chan struct{})
		var claimed bool
		var runErr error
		go func() {
			defer close(runDone)
			claimed, runErr = runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot)
		}()

		select {
		case <-faultTx.inFlightReady:
		case <-runDone:
			t.Fatalf("ClaimAndRunNext exited before activation entered in-flight state: (%v, %v)", claimed, runErr)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for in-flight activation: %v", ctx.Err())
		}

		if err := waitForJobOutcomeLockWaiter(ctx, db, runDone); err != nil {
			gotNow, _ := jobRepo.GetJobByID(ctx, jobID)
			t.Fatalf("waitForJobOutcomeLockWaiter: %v (claimed=%v runErr=%v state=%+v)", err, claimed, runErr, gotNow)
		}
		faultTx.release()
		bgErr := <-faultTx.bgDone
		if shouldCommit && bgErr != nil {
			t.Fatalf("background activation commit err = %v", bgErr)
		}
		if !shouldCommit && bgErr == nil {
			t.Fatalf("expected rolled-back background activation error, got nil")
		}
		<-runDone

		if runErr != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v), want (true, nil)", claimed, runErr)
		}
		return fix, jobID, oldRoot, newRoot, runner, faultTx
	}

	t.Run("in-flight activation commits while outcome handler waits on lock and settles SUCCEEDED", func(t *testing.T) {
		fix, jobID, _, newRoot, _, faultTx := runInFlightCase(t, true, 3)
		if faultTx.attemptsStarted.Load() != 1 {
			t.Fatalf("activation attemptsStarted = %d, want 1", faultTx.attemptsStarted.Load())
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID: %v", err)
		}
		if got.State != domain.JobStateSucceeded || got.Attempts != 1 || got.LastError != nil {
			t.Fatalf("job = %+v, want SUCCEEDED attempts=1 last_error=nil", got)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})

	t.Run("in-flight activation rolls back while outcome handler waits on lock then retries and succeeds", func(t *testing.T) {
		fix, jobID, oldRoot, newRoot, runner, faultTx := runInFlightCase(t, false, 2)
		mid, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID(after rollback): %v", err)
		}
		if mid.State != domain.JobStateQueued || mid.Attempts != 1 || mid.LastError == nil {
			t.Fatalf("after rollback job = %+v, want QUEUED attempts=1 with error", mid)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(oldRoot))

		if _, err := db.Exec(ctx, `UPDATE jobs SET run_after = NOW() WHERE id = $1`, jobID); err != nil {
			t.Fatalf("reset run_after: %v", err)
		}
		if claimed2, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed2 {
			t.Fatalf("ClaimAndRunNext(attempt 2) = (%v, %v)", claimed2, err)
		}
		final, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobByID(attempt 2): %v", err)
		}
		if final.State != domain.JobStateSucceeded || final.Attempts != 2 || final.LastError != nil {
			t.Fatalf("final job = %+v, want SUCCEEDED attempts=2 last_error=nil", final)
		}
		if faultTx.attemptsStarted.Load() != 2 {
			t.Fatalf("attemptsStarted = %d, want 2", faultTx.attemptsStarted.Load())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})
}

type inFlightActivationTransactor struct {
	inner             storage.Transactor
	testCtx           context.Context
	injectInFlight    atomic.Bool
	shouldCommit      bool
	attemptsStarted   atomic.Int32
	inFlightReady     chan struct{}
	inFlightReadyOnce sync.Once
	releaseInFlight   chan struct{}
	releaseOnce       sync.Once
	bgDone            chan error
}

func (f *inFlightActivationTransactor) release() {
	f.releaseOnce.Do(func() {
		close(f.releaseInFlight)
	})
}

func (f *inFlightActivationTransactor) WithTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return f.inner.WithTx(ctx, fn)
}

func (f *inFlightActivationTransactor) WithReadCommittedTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	var sawActivation bool
	var holdActivation bool
	err := f.inner.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&inFlightDetectTx{
			Tx:            tx,
			sawActivation: &sawActivation,
			onCheckpoint: func() error {
				if !sawActivation || !f.injectInFlight.CompareAndSwap(true, false) {
					return nil
				}
				holdActivation = true
				return errors.New("yielding local tx to run held in-flight tx")
			},
		})
	})
	if !holdActivation {
		if sawActivation {
			f.attemptsStarted.Add(1)
		}
		return err
	}

	// Run the real activation inside an independent background transaction that holds
	// the jobs FOR UPDATE lock after UpdateLibraryRootPath + SaveCheckpoint until releaseInFlight.
	f.attemptsStarted.Add(1)
	go func() {
		bgCtx := f.testCtx
		if bgCtx == nil {
			bgCtx = context.WithoutCancel(ctx)
		}
		bgErr := f.inner.WithReadCommittedTx(bgCtx, func(bgTx storage.Tx) error {
			return fn(&inFlightBgTx{
				Tx: bgTx,
				afterSaveCheckpoint: func() error {
					f.inFlightReadyOnce.Do(func() { close(f.inFlightReady) })
					select {
					case <-f.releaseInFlight:
					case <-bgCtx.Done():
						return bgCtx.Err()
					}
					if !f.shouldCommit {
						return errors.New("simulated in-flight activation rollback")
					}
					return nil
				},
			})
		})
		f.bgDone <- bgErr
	}()

	select {
	case <-f.inFlightReady:
	case bgErr := <-f.bgDone:
		return fmt.Errorf("in-flight background tx ended early: %w", bgErr)
	case <-ctx.Done():
		return ctx.Err()
	}
	return errors.New("simulated connection drop while activation commit in flight")
}

type inFlightDetectTx struct {
	storage.Tx
	sawActivation *bool
	onCheckpoint  func() error
}

func (t *inFlightDetectTx) Libraries() storage.LibraryRepository {
	return &lostCommitAckLibRepo{
		LibraryRepository: t.Tx.Libraries(),
		sawActivation:     t.sawActivation,
	}
}

func (t *inFlightDetectTx) Jobs() storage.JobRepository {
	return &inFlightDetectJobRepo{
		JobRepository: t.Tx.Jobs(),
		onCheckpoint:  t.onCheckpoint,
	}
}

type inFlightDetectJobRepo struct {
	storage.JobRepository
	onCheckpoint func() error
}

func (r *inFlightDetectJobRepo) SaveCheckpoint(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, now time.Time) (*domain.Job, error) {
	if err := r.onCheckpoint(); err != nil {
		return nil, err
	}
	return r.JobRepository.SaveCheckpoint(ctx, id, attempt, checkpoint, now)
}

type inFlightBgTx struct {
	storage.Tx
	afterSaveCheckpoint func() error
}

func (t *inFlightBgTx) Jobs() storage.JobRepository {
	return &inFlightBgJobRepo{
		JobRepository:       t.Tx.Jobs(),
		afterSaveCheckpoint: t.afterSaveCheckpoint,
	}
}

type inFlightBgJobRepo struct {
	storage.JobRepository
	afterSaveCheckpoint func() error
}

func (r *inFlightBgJobRepo) SaveCheckpoint(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, now time.Time) (*domain.Job, error) {
	res, err := r.JobRepository.SaveCheckpoint(ctx, id, attempt, checkpoint, now)
	if err != nil {
		return nil, err
	}
	if err := r.afterSaveCheckpoint(); err != nil {
		return nil, err
	}
	return res, nil
}

func waitForJobOutcomeLockWaiter(ctx context.Context, db *testdb.TestDB, done <-chan struct{}) error {
	waitCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return testdb.WaitForLockWaiter(waitCtx, db, "query ILIKE '%FROM jobs%FOR UPDATE%'", 1, done)
}

func TestRelocateRoot_VerificationAndRecheckDoNotBlockOtherLibraryConfig(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)
	oldA := filepath.Join(canonBase, "libA-old")
	newA := filepath.Join(canonBase, "libA-new")
	oldB := filepath.Join(canonBase, "libB-old")
	extraB1 := filepath.Join(canonBase, "libB-extra-1")
	extraB2 := filepath.Join(canonBase, "libB-extra-2")
	for _, dir := range []string{extraB1, extraB2} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", dir, err)
		}
	}

	fixA := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldA, "")
	fixB := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldB, "")
	availNewA := filepath.Join(newA, "Reloc/v01.cbz")
	writeRelocateTestFile(t, availNewA, fixA.availData)

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
		RootID: fixA.root.ID,
		Path:   []byte(newA),
	})
	if err != nil {
		t.Fatalf("RelocateRoot: %v", err)
	}

	inOpenVerify := make(chan struct{})
	releaseOpenVerify := make(chan struct{})
	var openOnce sync.Once

	inAssetRecheck := make(chan struct{})
	releaseAssetRecheck := make(chan struct{})
	var recheckOnce sync.Once
	var openCompleted atomic.Bool

	rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
		Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
			if string(rawPath) == availNewA {
				openOnce.Do(func() {
					close(inOpenVerify)
					select {
					case <-releaseOpenVerify:
					case <-openCtx.Done():
					}
					openCompleted.Store(true)
				})
			}
			return os.Open(string(rawPath))
		},
		Stat: func(rawPath []byte) (os.FileInfo, error) {
			// Pause only on per-asset recheck after Open verification has completed.
			if openCompleted.Load() && string(rawPath) == availNewA {
				recheckOnce.Do(func() {
					close(inAssetRecheck)
					select {
					case <-releaseAssetRecheck:
					case <-ctx.Done():
					}
				})
			}
			return os.Stat(string(rawPath))
		},
	})
	if err != nil {
		t.Fatalf("NewRelocator: %v", err)
	}
	runner := newRootsRunner(t, jobRepo, rel)

	runDone := make(chan struct{})
	var claimed bool
	var runErr error
	go func() {
		defer close(runDone)
		claimed, runErr = runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot)
	}()

	// 1. Pause inside Open (fingerprint verification): unrelated libB config change must not block.
	select {
	case <-inOpenVerify:
	case <-runDone:
		t.Fatalf("relocator exited before Open pause: (%v, %v)", claimed, runErr)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for Open pause: %v", ctx.Err())
	}
	if _, err := svc.AddRoot(ctx, admin, app.AddLibraryRootRequest{
		LibraryID: fixB.lib.ID,
		Path:      []byte(extraB1),
	}); err != nil {
		t.Fatalf("unrelated libB AddRoot blocked/failed during verification: %v", err)
	}
	close(releaseOpenVerify)

	// 2. Pause inside per-asset Stat recheck: unrelated libB config change must still not block.
	select {
	case <-inAssetRecheck:
	case <-runDone:
		t.Fatalf("relocator exited before per-asset Stat recheck pause: (%v, %v)", claimed, runErr)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for per-asset Stat recheck pause: %v", ctx.Err())
	}
	if _, err := svc.AddRoot(ctx, admin, app.AddLibraryRootRequest{
		LibraryID: fixB.lib.ID,
		Path:      []byte(extraB2),
	}); err != nil {
		t.Fatalf("unrelated libB AddRoot blocked/failed during per-asset recheck: %v", err)
	}
	close(releaseAssetRecheck)

	<-runDone
	if runErr != nil || !claimed {
		t.Fatalf("ClaimAndRunNext = (%v, %v), want (true, nil)", claimed, runErr)
	}
	got, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil || got.State != domain.JobStateSucceeded {
		t.Fatalf("relocate job = (%+v, %v), want SUCCEEDED", got, err)
	}
	assertRelocateFixturePreserved(ctx, t, db, fixA, []byte(newA))
}

func TestRelocateRoot_ReservedPathsRejectedDuringVerificationAndActivation(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)

	dataParent := filepath.Join(canonBase, "srv-data")
	dataDir := filepath.Join(dataParent, "data")
	coversParent := filepath.Join(canonBase, "srv-covers")
	coversDir := filepath.Join(coversParent, "covers")
	cacheParent := filepath.Join(canonBase, "srv-cache")
	cacheDir := filepath.Join(cacheParent, "cache")
	for _, d := range []string{dataDir, coversDir, cacheDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}

	reserved := [][]byte{[]byte(dataDir), []byte(coversDir), []byte(cacheDir)}

	// NewRelocator rejects relative reserved paths.
	if _, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
		ReservedPaths: [][]byte{[]byte("relative/covers")},
	}); !errors.Is(err, domain.ErrInvalidRootPath) {
		t.Fatalf("NewRelocator(relative reserved path) = %v, want ErrInvalidRootPath", err)
	}

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})

	// 1. Pre-queued RELOCATE_ROOT jobs targeting an ancestor, exact match, or descendant
	//    of any reserved directory fail permanently during verification and preserve the original root.
	for _, tc := range []struct {
		name   string
		target string
	}{
		{name: "data exact", target: dataDir},
		{name: "data ancestor", target: dataParent},
		{name: "covers descendant", target: filepath.Join(coversDir, "sub")},
		{name: "cache exact", target: cacheDir},
		{name: "cache ancestor", target: cacheParent},
	} {
		t.Run("verification_"+tc.name, func(t *testing.T) {
			oldRoot := filepath.Join(canonBase, "old-"+domain.MustNewID())
			fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
			writeRelocateTestFile(t, filepath.Join(tc.target, "Reloc/v01.cbz"), fix.availData)

			jobID := seedRelocateJob(ctx, t, jobSvc, fix.lib.ID, fix.root.ID, []byte(tc.target), 0)
			rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
				ReservedPaths: reserved,
			})
			if err != nil {
				t.Fatalf("NewRelocator: %v", err)
			}
			runner := newRootsRunner(t, jobRepo, rel)
			if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
				t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
			}
			got, err := jobRepo.GetJobByID(ctx, jobID)
			if err != nil || got.State != domain.JobStateFailed {
				t.Fatalf("job = (%+v, %v), want FAILED", got, err)
			}
			if got.LastError == nil || !bytes.Contains([]byte(*got.LastError), []byte(roots.ErrPathOverlap.Error())) {
				t.Fatalf("job LastError = %v, want substring %q", got.LastError, roots.ErrPathOverlap.Error())
			}
			assertRelocateFixturePreserved(ctx, t, db, fix, fix.root.Path.Bytes)
		})
	}

	// 2. If the target symlink resolves to a reserved directory after verification (before activation),
	//    activation recheck under the configuration lock rejects it and preserves the original root.
	t.Run("activation_recheck_rejects_reserved_target", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "old-act-"+domain.MustNewID())
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		okTarget := filepath.Join(canonBase, "ok-target-"+domain.MustNewID())
		writeRelocateTestFile(t, filepath.Join(okTarget, "Reloc/v01.cbz"), fix.availData)
		reservedSub := filepath.Join(coversDir, "swapped")
		writeRelocateTestFile(t, filepath.Join(reservedSub, "Reloc/v01.cbz"), fix.availData)

		targetLink := filepath.Join(canonBase, "target-link-"+domain.MustNewID())
		if err := os.Symlink(okTarget, targetLink); err != nil {
			t.Fatalf("Symlink(okTarget): %v", err)
		}

		jobID := seedRelocateJob(ctx, t, jobSvc, fix.lib.ID, fix.root.ID, []byte(targetLink), 0)
		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			ReservedPaths: reserved,
			OnAfterVerify: func(_ context.Context, _ domain.Job) error {
				if err := os.Remove(targetLink); err != nil {
					return err
				}
				return os.Symlink(reservedSub, targetLink)
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateFailed {
			t.Fatalf("job = (%+v, %v), want FAILED", got, err)
		}
		if got.LastError == nil || !bytes.Contains([]byte(*got.LastError), []byte(roots.ErrPathOverlap.Error())) {
			t.Fatalf("job LastError = %v, want substring %q", got.LastError, roots.ErrPathOverlap.Error())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, fix.root.Path.Bytes)
	})

	// 3. A disjoint prefix-sibling directory succeeds with reserved paths configured.
	t.Run("disjoint_sibling_succeeds", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "old-sib-"+domain.MustNewID())
		newSibling := filepath.Join(cacheParent, "cache-media")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		availDst := filepath.Join(newSibling, "Reloc/v01.cbz")
		writeRelocateTestFile(t, availDst, fix.availData)
		if fix.avail.FileMtime != nil {
			if err := os.Chtimes(availDst, *fix.avail.FileMtime, *fix.avail.FileMtime); err != nil {
				t.Fatalf("Chtimes: %v", err)
			}
		}

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newSibling),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}
		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			ReservedPaths: reserved,
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateSucceeded {
			t.Fatalf("job = (%+v, %v), want SUCCEEDED", got, err)
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newSibling))
	})
}

func TestRelocateRoot_RejectsEscapingRelativeAssetPathWithoutCallingOpen(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if admin != nil && admin.User.ID != "" {
		if _, err := db.Exec(ctx, `
			INSERT INTO users (id, username, created_at, updated_at)
			VALUES ($1, $2, NOW(), NOW())
			ON CONFLICT (id) DO NOTHING
		`, admin.User.ID, admin.User.Username); err != nil {
			t.Fatalf("ensure admin user: %v", err)
		}
	}

	canonBase := roots.CanonTempDir(t)

	jobRepo := postgres.NewJobRepository(db.Pool)
	sc, err := scanner.NewScanner(transactor, scanner.Options{})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}

	for _, tc := range []struct {
		name       string
		badRelPath []byte
	}{
		{name: "leading_parent_segment", badRelPath: []byte("../escape.cbz")},
		{name: "nested_parent_segment", badRelPath: []byte("sub/../escape.cbz")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caseBase := filepath.Join(canonBase, tc.name+"-"+domain.MustNewID())
			oldRoot := filepath.Join(caseBase, "old-root")
			newRoot := filepath.Join(caseBase, "new-root")
			cbzData := cbztest.ComicCBZ(t, "Reloc", "Escape", "1", "page-escape-001")
			writeRelocateTestFile(t, filepath.Join(oldRoot, "Reloc/v01.cbz"), cbzData)
			// Place a matching file at the escaped target outside newRoot and create sub/
			// so unvalidated joining would resolve and read an external file.
			writeRelocateTestFile(t, filepath.Join(caseBase, "escape.cbz"), cbzData)
			if err := os.MkdirAll(filepath.Join(newRoot, "sub"), 0o755); err != nil {
				t.Fatalf("MkdirAll(newRoot/sub): %v", err)
			}

			created, err := svc.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
				Name:  "Reloc Escape " + domain.MustNewID(),
				Mode:  domain.LibraryModeVirtual,
				Roots: [][]byte{[]byte(oldRoot)},
			})
			if err != nil {
				t.Fatalf("CreateLibrary: %v", err)
			}
			lib := created.Library
			root := created.Roots[0]

			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 1 {
				t.Fatalf("ScanLibrary = (%+v, %v), want Complete IndexedCount=1", res, err)
			}

			assets, err := postgres.NewCatalogueWriteRepository(db.Pool).ListAssetsByRoot(ctx, root.ID)
			if err != nil || len(assets) != 1 {
				t.Fatalf("ListAssetsByRoot = (%d, %v), want 1 asset", len(assets), err)
			}
			if _, err := db.Exec(ctx, `UPDATE media_assets SET rel_path_bytes = $1 WHERE id = $2`, tc.badRelPath, assets[0].ID); err != nil {
				t.Fatalf("corrupt media_assets.rel_path_bytes: %v", err)
			}

			jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
				RootID: root.ID,
				Path:   []byte(newRoot),
			})
			if err != nil {
				t.Fatalf("RelocateRoot: %v", err)
			}

			var openCalls atomic.Int32
			rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
				Open: func(_ context.Context, _ []byte) (scanner.ReadAtCloser, error) {
					openCalls.Add(1)
					return nil, errors.New("unexpected Open call")
				},
			})
			if err != nil {
				t.Fatalf("NewRelocator: %v", err)
			}

			runner := newRootsRunner(t, jobRepo, rel)
			if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
				t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
			}

			if gotCalls := openCalls.Load(); gotCalls != 0 {
				t.Fatalf("Open called %d times, want 0", gotCalls)
			}
			got, err := jobRepo.GetJobByID(ctx, jobID)
			if err != nil || got.State != domain.JobStateFailed {
				t.Fatalf("job = (%+v, %v), want FAILED", got, err)
			}
			if got.LastError == nil || !bytes.Contains([]byte(*got.LastError), []byte(domain.ErrInvalidAssetPath.Error())) {
				t.Fatalf("job LastError = %v, want substring %q", got.LastError, domain.ErrInvalidAssetPath.Error())
			}

			rootsList, err := postgres.NewLibraryRepository(db.Pool).ListLibraryRoots(ctx, lib.ID)
			if err != nil || len(rootsList) != 1 || !bytes.Equal(rootsList[0].Path.Bytes, []byte(oldRoot)) {
				t.Fatalf("roots = (%+v, %v), want preserved oldRoot %q", rootsList, err, oldRoot)
			}
		})
	}
}

func TestRelocator_FailingLstatOnOtherLibraryAndNoFSHooksInsideConfigTx(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)

	otherRoot := filepath.Join(canonBase, "other-root")
	if err := os.MkdirAll(otherRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll(otherRoot): %v", err)
	}
	if _, err := svc.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Unreadable Other Reloc Lib",
		Roots: [][]byte{[]byte(otherRoot)},
	}); err != nil {
		t.Fatalf("CreateLibrary(other): %v", err)
	}

	jobRepo := postgres.NewJobRepository(db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})

	t.Run("non-overlapping relocate succeeds and lexically overlapping conflicts when Lstat fails for other library", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "old-good")
		goodTarget := filepath.Join(canonBase, "new-good")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(goodTarget, "Reloc/v01.cbz"), fix.availData)

		var failedOther atomic.Int32
		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			Lstat: func(rawPath []byte) (os.FileInfo, error) {
				if string(rawPath) == otherRoot {
					failedOther.Add(1)
					return nil, syscall.EIO
				}
				return os.Lstat(string(rawPath))
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)

		// Pre-queued lexically overlapping target fails permanently with ErrPathOverlap.
		overlapTarget := filepath.Join(otherRoot, "sub")
		writeRelocateTestFile(t, filepath.Join(overlapTarget, "Reloc/v01.cbz"), fix.availData)
		badJobID := seedRelocateJob(ctx, t, jobSvc, fix.lib.ID, fix.root.ID, []byte(overlapTarget), 0)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext(overlap) = (%v, %v)", claimed, err)
		}
		badJob, err := jobRepo.GetJobByID(ctx, badJobID)
		if err != nil || badJob.State != domain.JobStateFailed {
			t.Fatalf("badJob = (%+v, %v), want FAILED", badJob, err)
		}
		if badJob.LastError == nil || !bytes.Contains([]byte(*badJob.LastError), []byte(roots.ErrPathOverlap.Error())) {
			t.Fatalf("badJob LastError = %v, want substring %q", badJob.LastError, roots.ErrPathOverlap.Error())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(oldRoot))

		// Non-overlapping target succeeds even while Lstat fails for otherRoot.
		goodJobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(goodTarget),
		})
		if err != nil {
			t.Fatalf("RelocateRoot(good): %v", err)
		}
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext(good) = (%v, %v)", claimed, err)
		}
		goodJob, err := jobRepo.GetJobByID(ctx, goodJobID)
		if err != nil || goodJob.State != domain.JobStateSucceeded {
			t.Fatalf("goodJob = (%+v, %v), want SUCCEEDED", goodJob, err)
		}
		if failedOther.Load() == 0 {
			t.Fatal("expected Lstat hook to fail on otherRoot during relocation")
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(goodTarget))
	})

	t.Run("no filesystem hook is called while configuration transaction is open", func(t *testing.T) {
		oldRoot := filepath.Join(canonBase, "old-obs")
		newRoot := filepath.Join(canonBase, "new-obs")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		obsTx := &observedTransactor{inner: transactor}
		var lstatCalls, statCalls, openDirCalls, openCalls atomic.Int32
		var inTxViolations, inLockViolations atomic.Int32
		recordTxViolation := func() {
			if obsTx.inAnyTx.Load() > 0 {
				inTxViolations.Add(1)
			}
			if obsTx.inConfigLock.Load() > 0 {
				inLockViolations.Add(1)
			}
		}

		rel, err := roots.NewRelocator(obsTx, roots.RelocatorOptions{
			Lstat: func(rawPath []byte) (os.FileInfo, error) {
				lstatCalls.Add(1)
				recordTxViolation()
				return os.Lstat(string(rawPath))
			},
			Stat: func(rawPath []byte) (os.FileInfo, error) {
				statCalls.Add(1)
				recordTxViolation()
				return os.Stat(string(rawPath))
			},
			OpenDir: func(rawDir []byte) error {
				openDirCalls.Add(1)
				recordTxViolation()
				f, err := paths.OpenRaw(rawDir)
				if err != nil {
					return err
				}
				return f.Close()
			},
			Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				openCalls.Add(1)
				recordTxViolation()
				if err := openCtx.Err(); err != nil {
					return nil, err
				}
				return paths.OpenRaw(rawPath)
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateSucceeded {
			t.Fatalf("job = (%+v, %v), want SUCCEEDED", got, err)
		}
		if lstatCalls.Load() == 0 || statCalls.Load() == 0 || openDirCalls.Load() == 0 || openCalls.Load() == 0 {
			t.Fatalf("expected all filesystem hooks to run: lstat=%d stat=%d openDir=%d open=%d",
				lstatCalls.Load(), statCalls.Load(), openDirCalls.Load(), openCalls.Load())
		}
		if inTxViolations.Load() != 0 || inLockViolations.Load() != 0 {
			t.Fatalf("filesystem hooks called inside transaction/lock: inTx=%d inLock=%d",
				inTxViolations.Load(), inLockViolations.Load())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})
}

func TestRelocator_ConcurrentReadableAliasBeforeActivationLock(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)
	jobRepo := postgres.NewJobRepository(db.Pool)

	t.Run("readable alias inserted after pre-lock recheck fails activation permanently", func(t *testing.T) {
		caseDir := filepath.Join(canonBase, "act-alias-"+domain.MustNewID())
		oldRoot := filepath.Join(caseDir, "old")
		newRoot := filepath.Join(caseDir, "new")
		aliasSlot := filepath.Join(caseDir, "alias-slot")
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)
		if err := os.Symlink(newRoot, aliasSlot); err != nil {
			t.Fatalf("Symlink(aliasSlot): %v", err)
		}

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		raceTx := &afterPreReadTransactor{
			observedTransactor: observedTransactor{inner: transactor},
			afterPreRead: func() error {
				return seedStoredLibraryRoot(ctx, transactor, "Concurrent Reloc Alias "+domain.MustNewID(), []byte(aliasSlot))
			},
		}
		var inTxViolations, inLockViolations atomic.Int32
		checkNoTx := func() {
			if raceTx.inAnyTx.Load() > 0 {
				inTxViolations.Add(1)
			}
			if raceTx.inConfigLock.Load() > 0 {
				inLockViolations.Add(1)
			}
		}

		rel, err := roots.NewRelocator(raceTx, roots.RelocatorOptions{
			Lstat: func(rawPath []byte) (os.FileInfo, error) {
				checkNoTx()
				return os.Lstat(string(rawPath))
			},
			Stat: func(rawPath []byte) (os.FileInfo, error) {
				checkNoTx()
				return os.Stat(string(rawPath))
			},
			OpenDir: func(rawDir []byte) error {
				checkNoTx()
				f, openErr := paths.OpenRaw(rawDir)
				if openErr != nil {
					return openErr
				}
				return f.Close()
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}

		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateFailed {
			t.Fatalf("job = (%+v, %v), want FAILED", got, err)
		}
		if got.LastError == nil || !bytes.Contains([]byte(*got.LastError), []byte(roots.ErrPathOverlap.Error())) {
			t.Fatalf("job LastError = %v, want substring %q", got.LastError, roots.ErrPathOverlap.Error())
		}
		if inTxViolations.Load() != 0 || inLockViolations.Load() != 0 {
			t.Fatalf("filesystem hooks called inside transaction/lock: inTx=%d inLock=%d",
				inTxViolations.Load(), inLockViolations.Load())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(oldRoot))
	})

	t.Run("non-overlapping root inserted after pre-lock recheck retries outside lock and succeeds", func(t *testing.T) {
		caseDir := filepath.Join(canonBase, "act-safe-"+domain.MustNewID())
		oldRoot := filepath.Join(caseDir, "old")
		newRoot := filepath.Join(caseDir, "new")
		otherRoot := filepath.Join(caseDir, "other")
		if err := os.MkdirAll(otherRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll(otherRoot): %v", err)
		}
		fix := seedRelocateFixture(ctx, t, db, transactor, svc, admin, domain.LibraryModeVirtual, oldRoot, "")
		writeRelocateTestFile(t, filepath.Join(newRoot, "Reloc/v01.cbz"), fix.availData)

		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: fix.root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		raceTx := &afterPreReadTransactor{
			observedTransactor: observedTransactor{inner: transactor},
			afterPreRead: func() error {
				return seedStoredLibraryRoot(ctx, transactor, "Concurrent Reloc Safe "+domain.MustNewID(), []byte(otherRoot))
			},
		}
		var inTxViolations, inLockViolations atomic.Int32
		rel, err := roots.NewRelocator(raceTx, roots.RelocatorOptions{
			Lstat: func(rawPath []byte) (os.FileInfo, error) {
				if raceTx.inAnyTx.Load() > 0 {
					inTxViolations.Add(1)
				}
				if raceTx.inConfigLock.Load() > 0 {
					inLockViolations.Add(1)
				}
				return os.Lstat(string(rawPath))
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}
		runner := newRootsRunner(t, jobRepo, rel)
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}

		got, err := jobRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateSucceeded {
			t.Fatalf("job = (%+v, %v), want SUCCEEDED", got, err)
		}
		if inTxViolations.Load() != 0 || inLockViolations.Load() != 0 {
			t.Fatalf("filesystem hooks called inside transaction/lock: inTx=%d inLock=%d",
				inTxViolations.Load(), inLockViolations.Load())
		}
		assertRelocateFixturePreserved(ctx, t, db, fix, []byte(newRoot))
	})
}

type rollbackFailCatalogueWriteRepo struct {
	storage.CatalogueWriteRepository
}

func (r *rollbackFailCatalogueWriteRepo) ListAssetsByRoot(context.Context, string) ([]domain.MediaAsset, error) {
	return nil, nil
}

func TestRelocator_RollbackFailureStopsActivationRetryWithoutFilesystemProbes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	canonBase := roots.CanonTempDir(t)
	oldDir := filepath.Join(canonBase, "old-dir")
	newDir := filepath.Join(canonBase, "new-dir")
	otherDir := filepath.Join(canonBase, "other-dir")
	for _, d := range []string{oldDir, newDir, otherDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	oldPathID, err := domain.NewRootPathIdentity([]byte(oldDir))
	if err != nil {
		t.Fatalf("NewRootPathIdentity(oldDir): %v", err)
	}
	otherPathID, err := domain.NewRootPathIdentity([]byte(otherDir))
	if err != nil {
		t.Fatalf("NewRootPathIdentity(otherDir): %v", err)
	}

	errRollback := errors.New("simulated activation rollback failure")
	var enteredActivationTx atomic.Bool
	var probesAfterActivationTx atomic.Int32
	var activationListRootsCalls atomic.Int32
	var ft *rollbackFailTransactor
	ft = &rollbackFailTransactor{
		rollbackErr: errRollback,
		cwRepo:      &rollbackFailCatalogueWriteRepo{},
		onEnterTx: func() {
			if ft.txCalls.Load() >= 2 {
				enteredActivationTx.Store(true)
			}
		},
		newLibRepo: func(inWriteTx bool) *rollbackFailLibRepo {
			var calls *atomic.Int32
			if inWriteTx && ft.txCalls.Load() >= 2 {
				calls = &activationListRootsCalls
			}
			return &rollbackFailLibRepo{
				libID:          "lib-1",
				rootID:         "root-1",
				mode:           domain.LibraryModeVirtual,
				oldRootPath:    oldPathID,
				listRootsCalls: calls,
				existing: func() []domain.LibraryRoot {
					// First WithReadCommittedTx is prepareVerificationSnapshot; second is activateRelocation.
					if !inWriteTx || ft.txCalls.Load() < 2 {
						return nil
					}
					return []domain.LibraryRoot{{
						ID:        "other-root",
						LibraryID: "lib-other",
						Path:      otherPathID,
					}}
				},
			}
		},
	}

	rel, err := roots.NewRelocator(ft, roots.RelocatorOptions{
		Lstat: func(rawPath []byte) (os.FileInfo, error) {
			if enteredActivationTx.Load() {
				probesAfterActivationTx.Add(1)
			}
			return os.Lstat(string(rawPath))
		},
		Stat: func(rawPath []byte) (os.FileInfo, error) {
			if enteredActivationTx.Load() {
				probesAfterActivationTx.Add(1)
			}
			return os.Stat(string(rawPath))
		},
		OpenDir: func(rawDir []byte) error {
			if enteredActivationTx.Load() {
				probesAfterActivationTx.Add(1)
			}
			f, openErr := paths.OpenRaw(rawDir)
			if openErr != nil {
				return openErr
			}
			return f.Close()
		},
	})
	if err != nil {
		t.Fatalf("NewRelocator: %v", err)
	}

	payload, err := json.Marshal(roots.RelocateRootPayload{
		LibraryID:       "lib-1",
		RootID:          "root-1",
		TargetPathBytes: []byte(newDir),
	})
	if err != nil {
		t.Fatalf("Marshal payload: %v", err)
	}

	execErr := rel.Execute(ctx, domain.Job{
		ID:       "job-1",
		Kind:     domain.JobKindRelocateRoot,
		State:    domain.JobStateRunning,
		Attempts: 1,
		Payload:  payload,
	}, nil)
	if !errors.Is(execErr, errRollback) {
		t.Fatalf("Execute err = %v, want errors.Is(errRollback)", execErr)
	}
	if activationListRootsCalls.Load() != 1 {
		t.Fatalf("activationListRootsCalls = %d, want 1", activationListRootsCalls.Load())
	}
	if ft.lastCallbackErr == nil || ft.lastCallbackErr.Error() != "roots: overlap targets changed before configuration lock" {
		t.Fatalf("callback err = %v, want changed-target sentinel error", ft.lastCallbackErr)
	}
	if got := ft.txCalls.Load(); got != 2 {
		t.Fatalf("txCalls = %d, want 2 (1 snapshot tx + 1 activation tx, no retry after failed rollback)", got)
	}
	if got := probesAfterActivationTx.Load(); got != 0 {
		t.Fatalf("filesystem probes after failed activation rollback = %d, want 0", got)
	}
}

type countingCancelRelocateJobRepo struct {
	storage.JobRepository
	cancelChecks atomic.Int64
}

func (r *countingCancelRelocateJobRepo) IsCancelRequested(ctx context.Context, id string) (bool, error) {
	r.cancelChecks.Add(1)
	return r.JobRepository.IsCancelRequested(ctx, id)
}

type syntheticRelocateFileInfo struct {
	name    string
	size    int64
	modTime time.Time
	isDir   bool
}

func (f syntheticRelocateFileInfo) Name() string { return f.name }
func (f syntheticRelocateFileInfo) Size() int64  { return f.size }
func (f syntheticRelocateFileInfo) Mode() fs.FileMode {
	if f.isDir {
		return fs.ModeDir | 0o755
	}
	return 0o644
}
func (f syntheticRelocateFileInfo) ModTime() time.Time { return f.modTime }
func (f syntheticRelocateFileInfo) IsDir() bool        { return f.isDir }
func (f syntheticRelocateFileInfo) Sys() any           { return nil }

type relocateBytesReadAtCloser struct {
	*bytes.Reader
	info os.FileInfo
}

func (b relocateBytesReadAtCloser) Close() error               { return nil }
func (b relocateBytesReadAtCloser) Stat() (os.FileInfo, error) { return b.info, nil }

func TestRelocateRoot_ThrottledCancelProbeBoundedQueriesAndStopWithinInterval(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	canonBase := roots.CanonTempDir(t)
	cbzData := cbztest.ComicCBZ(t, "ThrottleReloc", "Volume", "1", "page-reloc-throttle")
	fp, err := scanner.PartialFingerprint(bytes.NewReader(cbzData), int64(len(cbzData)))
	if err != nil {
		t.Fatalf("PartialFingerprint: %v", err)
	}
	modTime := time.Unix(1700000200, 0).UTC()

	seedManyAssets := func(t *testing.T, name string, count int) (domain.Library, domain.LibraryRoot, string) {
		t.Helper()
		caseDir := filepath.Join(canonBase, name)
		oldRoot := filepath.Join(caseDir, "old")
		newRoot := filepath.Join(caseDir, "new")
		if err := os.MkdirAll(oldRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll oldRoot: %v", err)
		}
		if err := os.MkdirAll(newRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll newRoot: %v", err)
		}
		created, err := svc.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
			Name:  "Throttle Reloc " + name + "-" + domain.MustNewID(),
			Mode:  domain.LibraryModeVirtual,
			Roots: [][]byte{[]byte(oldRoot)},
		})
		if err != nil {
			t.Fatalf("CreateLibrary: %v", err)
		}
		lib := created.Library
		root := created.Roots[0]

		if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
			cw := tx.CatalogueWrites()
			volTitle := "Throttle Volume"
			vol := domain.Volume{
				LibraryID: lib.ID,
				Kind:      domain.VolumeKindVolume,
				Title:     &volTitle,
				PageCount: 1,
				CreatedAt: modTime,
				UpdatedAt: modTime,
			}
			if err := cw.CreateVolume(ctx, &vol); err != nil {
				return err
			}
			for i := range count {
				relBytes := []byte(fmt.Sprintf("Reloc/book-%04d.cbz", i))
				relID := domain.NewPathIdentity(relBytes)
				asset := domain.MediaAsset{
					VolumeID:       vol.ID,
					LibraryRootID:  root.ID,
					RelPathBytes:   relBytes,
					RelPathDisplay: relID.Display,
					RelPathMatch:   relID.Match,
					FileSize:       int64(len(cbzData)),
					FileMtime:      &modTime,
					Format:         domain.MediaFormatCBZ,
					PageCount:      1,
					Digests: []domain.AssetDigest{
						{
							Kind:       domain.DigestKindXXH364Partial,
							Value:      fp,
							IsCurrent:  true,
							Reason:     domain.DigestReasonScan,
							RecordedAt: modTime,
						},
					},
					CreatedAt: modTime,
					UpdatedAt: modTime,
				}
				if err := cw.CreateAsset(ctx, &asset); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seed %d assets: %v", count, err)
		}
		return lib, root, newRoot
	}

	if admin != nil && admin.User.ID != "" {
		if _, err := db.Exec(ctx, `
			INSERT INTO users (id, username, created_at, updated_at)
			VALUES ($1, $2, NOW(), NOW())
			ON CONFLICT (id) DO NOTHING
		`, admin.User.ID, admin.User.Username); err != nil {
			t.Fatalf("ensure admin user: %v", err)
		}
	}

	const totalAssets = 300
	t.Run("bounded cancel queries across 300-asset relocation", func(t *testing.T) {
		_, root, newRoot := seedManyAssets(t, "bounded", totalAssets)
		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		targetInfo := syntheticRelocateFileInfo{name: filepath.Base(newRoot), modTime: modTime, isDir: true}
		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			Stat: func(rawPath []byte) (os.FileInfo, error) {
				if string(rawPath) == newRoot {
					return targetInfo, nil
				}
				return syntheticRelocateFileInfo{
					name:    filepath.Base(string(rawPath)),
					size:    int64(len(cbzData)),
					modTime: modTime,
				}, nil
			},
			OpenDir: func([]byte) error { return nil },
			Open: func(_ context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				return relocateBytesReadAtCloser{
					Reader: bytes.NewReader(cbzData),
					info: syntheticRelocateFileInfo{
						name:    filepath.Base(string(rawPath)),
						size:    int64(len(cbzData)),
						modTime: modTime,
					},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}

		rawRepo := postgres.NewJobRepository(db.Pool)
		countingRepo := &countingCancelRelocateJobRepo{JobRepository: rawRepo}
		runner := newRootsRunner(t, countingRepo, rel)

		start := time.Now()
		if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil || !claimed {
			t.Fatalf("ClaimAndRunNext = (%v, %v)", claimed, err)
		}
		elapsed := time.Since(start)

		got, err := rawRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateSucceeded {
			t.Fatalf("job = (%+v, %v), want SUCCEEDED", got, err)
		}
		queries := countingRepo.cancelChecks.Load()
		maxAllowed := int64(1+int(elapsed/scanner.DefaultCancelCheckInterval)) + 1
		if queries == 0 || queries > maxAllowed || queries >= 50 {
			t.Fatalf("cancel queries for %d-asset relocation = %d (elapsed=%s, maxAllowed=%d)",
				totalAssets, queries, elapsed, maxAllowed)
		}
	})

	t.Run("mid-verification cancel stops within one interval", func(t *testing.T) {
		_, root, newRoot := seedManyAssets(t, "cancel", totalAssets)
		jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
			RootID: root.ID,
			Path:   []byte(newRoot),
		})
		if err != nil {
			t.Fatalf("RelocateRoot: %v", err)
		}

		var openCalls atomic.Int32
		enteredMid := make(chan struct{})
		releaseMid := make(chan struct{})
		var midOnce, releaseOnce sync.Once
		releaseFn := func() {
			releaseOnce.Do(func() { close(releaseMid) })
		}
		t.Cleanup(releaseFn)

		targetInfo := syntheticRelocateFileInfo{name: filepath.Base(newRoot), modTime: modTime, isDir: true}
		rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{
			Stat: func(rawPath []byte) (os.FileInfo, error) {
				if string(rawPath) == newRoot {
					return targetInfo, nil
				}
				return syntheticRelocateFileInfo{
					name:    filepath.Base(string(rawPath)),
					size:    int64(len(cbzData)),
					modTime: modTime,
				}, nil
			},
			OpenDir: func([]byte) error { return nil },
			Open: func(openCtx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
				n := openCalls.Add(1)
				if n == 20 {
					midOnce.Do(func() { close(enteredMid) })
					select {
					case <-releaseMid:
					case <-openCtx.Done():
						return nil, openCtx.Err()
					}
				} else if n > 20 {
					select {
					case <-time.After(3 * time.Millisecond):
					case <-openCtx.Done():
						return nil, openCtx.Err()
					}
				}
				return relocateBytesReadAtCloser{
					Reader: bytes.NewReader(cbzData),
					info: syntheticRelocateFileInfo{
						name:    filepath.Base(string(rawPath)),
						size:    int64(len(cbzData)),
						modTime: modTime,
					},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewRelocator: %v", err)
		}

		rawRepo := postgres.NewJobRepository(db.Pool)
		countingRepo := &countingCancelRelocateJobRepo{JobRepository: rawRepo}
		runner := newRootsRunner(t, countingRepo, rel)
		jobSvc := jobs.NewService(rawRepo, jobs.ServiceOptions{})

		runDone := make(chan error, 1)
		runStart := time.Now()
		go func() {
			claimed, rErr := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot)
			if rErr == nil && !claimed {
				rErr = errors.New("expected RELOCATE_ROOT job to be claimed")
			}
			runDone <- rErr
		}()

		select {
		case <-enteredMid:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for relocation verify asset 20")
		}

		cancelAt := time.Now()
		if _, err := jobSvc.CancelJob(ctx, admin, jobID); err != nil {
			t.Fatalf("CancelJob: %v", err)
		}
		releaseFn()

		if err := <-runDone; err != nil {
			t.Fatalf("ClaimAndRunNext err = %v", err)
		}
		stopLatency := time.Since(cancelAt)
		runElapsed := time.Since(runStart)

		got, err := rawRepo.GetJobByID(ctx, jobID)
		if err != nil || got.State != domain.JobStateCancelled {
			t.Fatalf("job = (%+v, %v), want CANCELLED", got, err)
		}
		if opened := openCalls.Load(); opened >= totalAssets {
			t.Fatalf("opened %d of %d assets after mid-verify cancel; expected early stop", opened, totalAssets)
		}
		if stopLatency > scanner.DefaultCancelCheckInterval+300*time.Millisecond {
			t.Fatalf("stop latency after cancel = %s, want within one interval (%s)", stopLatency, scanner.DefaultCancelCheckInterval)
		}
		queries := countingRepo.cancelChecks.Load()
		maxAllowed := int64(1+int(runElapsed/scanner.DefaultCancelCheckInterval)) + 1
		if queries == 0 || queries > maxAllowed || queries >= 50 {
			t.Fatalf("cancel queries during cancelled relocation = %d (elapsed=%s, maxAllowed=%d)",
				queries, runElapsed, maxAllowed)
		}
	})
}

func TestRelocateRoot_PreservesCBRAndCB7FormatAndDiagnostics(t *testing.T) {
	t.Parallel()
	db, transactor, svc, admin := setupConfigServiceTestDB(t, roots.ConfigServiceOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if admin != nil && admin.User.ID != "" {
		if _, err := db.Exec(ctx, `
			INSERT INTO users (id, username, created_at, updated_at)
			VALUES ($1, $2, NOW(), NOW())
			ON CONFLICT (id) DO NOTHING
		`, admin.User.ID, admin.User.Username); err != nil {
			t.Fatalf("ensure admin user: %v", err)
		}
	}

	canonBase := roots.CanonTempDir(t)
	oldDir := filepath.Join(canonBase, "old-root")
	newDir := filepath.Join(canonBase, "new-root")

	cbrBytes, err := os.ReadFile(filepath.Join("..", "scanner", "testdata", "solid-comic.cbr"))
	if err != nil {
		t.Fatal(err)
	}
	cb7Bytes, err := os.ReadFile(filepath.Join("..", "scanner", "testdata", "non-solid-comic.cb7"))
	if err != nil {
		t.Fatal(err)
	}

	writeRelocateTestFile(t, filepath.Join(oldDir, "solid.cbr"), cbrBytes)
	writeRelocateTestFile(t, filepath.Join(oldDir, "direct.cb7"), cb7Bytes)

	cbrDigest, err := scanner.PartialFingerprint(bytes.NewReader(cbrBytes), int64(len(cbrBytes)))
	if err != nil {
		t.Fatal(err)
	}
	cb7Digest, err := scanner.PartialFingerprint(bytes.NewReader(cb7Bytes), int64(len(cb7Bytes)))
	if err != nil {
		t.Fatal(err)
	}

	created, err := svc.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Relocate Archives " + domain.MustNewID(),
		Mode:  domain.LibraryModeVirtual,
		Roots: [][]byte{[]byte(oldDir)},
	})
	if err != nil {
		t.Fatalf("CreateLibrary: %v", err)
	}
	libID := created.Library.ID
	rootID := created.Roots[0].ID

	var cbrID, cb7ID string
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		now := time.Now().UTC().Truncate(time.Microsecond)
		cw := tx.CatalogueWrites()
		for _, spec := range []struct {
			rel    string
			format domain.MediaFormat
			size   int64
			digest string
			solid  bool
			target *string
		}{
			{"solid.cbr", domain.MediaFormatCBR, int64(len(cbrBytes)), cbrDigest, true, &cbrID},
			{"direct.cb7", domain.MediaFormatCB7, int64(len(cb7Bytes)), cb7Digest, false, &cb7ID},
		} {
			vol := domain.Volume{
				ID:          domain.MustNewID(),
				LibraryID:   libID,
				Kind:        domain.VolumeKindVolume,
				PageCount:   3,
				ExternalIDs: map[string]any{},
				CreatedAt:   now,
				UpdatedAt:   now,
			}
			if err := cw.CreateVolume(ctx, &vol); err != nil {
				return err
			}
			rp := domain.NewPathIdentity([]byte(spec.rel))
			asset := domain.MediaAsset{
				ID:             domain.MustNewID(),
				VolumeID:       vol.ID,
				LibraryRootID:  rootID,
				RelPathBytes:   rp.Bytes,
				RelPathDisplay: rp.Display,
				RelPathMatch:   rp.Match,
				FileSize:       spec.size,
				Format:         spec.format,
				PageCount:      3,
				Diagnostics: domain.AssetDiagnostics{
					SolidArchive: spec.solid,
					ImageCodecs:  []string{"jxl", "avif"},
				},
				Digests: []domain.AssetDigest{{
					Kind:       domain.DigestKindXXH364Partial,
					Value:      spec.digest,
					IsCurrent:  true,
					Reason:     domain.DigestReasonScan,
					RecordedAt: now,
				}},
				CreatedAt: now,
				UpdatedAt: now,
			}
			if err := cw.CreateAsset(ctx, &asset); err != nil {
				return err
			}
			*spec.target = asset.ID
		}
		return nil
	}); err != nil {
		t.Fatalf("seed relocate archives: %v", err)
	}

	if err := os.Rename(oldDir, newDir); err != nil {
		t.Fatal(err)
	}

	jobID, err := svc.RelocateRoot(ctx, admin, app.RelocateRootRequest{
		RootID: rootID,
		Path:   []byte(newDir),
	})
	if err != nil {
		t.Fatalf("RelocateRoot: %v", err)
	}

	rel, err := roots.NewRelocator(transactor, roots.RelocatorOptions{})
	if err != nil {
		t.Fatalf("NewRelocator: %v", err)
	}
	jobRepo := postgres.NewJobRepository(db.Pool)
	runner := newRootsRunner(t, jobRepo, rel)
	if _, err := runner.ClaimAndRunNext(ctx, domain.JobKindRelocateRoot); err != nil {
		t.Fatalf("ClaimAndRunNext: %v", err)
	}
	job, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil || job.State != domain.JobStateSucceeded {
		t.Fatalf("relocate job = (%+v, %v), want SUCCEEDED", job, err)
	}

	for _, tc := range []struct {
		id     string
		format domain.MediaFormat
		solid  bool
	}{
		{cbrID, domain.MediaFormatCBR, true},
		{cb7ID, domain.MediaFormatCB7, false},
	} {
		var got *domain.MediaAsset
		if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
			var getErr error
			got, getErr = tx.CatalogueWrites().GetAssetByID(ctx, tc.id)
			return getErr
		}); err != nil {
			t.Fatal(err)
		}
		if got.Format != tc.format || got.Diagnostics.SolidArchive != tc.solid || !slices.Equal(got.Diagnostics.ImageCodecs, []string{"jxl", "avif"}) {
			t.Fatalf("relocated asset %s = %+v, want format=%s solid=%v codecs=[jxl avif]", tc.id, got, tc.format, tc.solid)
		}
	}
}
