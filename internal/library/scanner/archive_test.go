package scanner_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

func TestArchiveScan_PersistSolidAndDirectFormats(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	reg := newArchiveTestRegistry(t)

	allSpecs := make([]archiveFixtureSpec, 0, 7)
	allSpecs = append(allSpecs, nonSolidComicSpecs()...)
	allSpecs = append(allSpecs, solidComicSpecs()...)
	allSpecs = append(allSpecs, solidNoMetaSpecs()...)
	allSpecs = append(allSpecs, rar4StoredComicSpec())

	wantByPath := make(map[string]archiveFixtureSpec, len(allSpecs))
	wantDigests := make(map[string]string, len(allSpecs))
	for _, spec := range allSpecs {
		data := readScannerFixture(t, spec.file)
		rel := "collection/" + spec.file
		writeDiskFile(t, filepath.Join(rootDir, rel), data)
		wantByPath[rel] = spec
		digest, err := scanner.PartialFingerprint(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("PartialFingerprint(%s): %v", spec.file, err)
		}
		wantDigests[rel] = digest
	}
	// Also place a corrupt sibling so it must be skipped without blocking indexing.
	writeDiskFile(t, filepath.Join(rootDir, "collection/broken.cbr"), []byte("corrupt-rar-bytes"))

	lib, libRoots := seedLibrary(t, transactor, "Archive Matrix", domain.DefaultResolverChain(), []byte(rootDir))
	rootID := libRoots[0].ID

	// Scanner module reports the formats registered on its FormatRegistry.
	sc := mustScanner(t, transactor, scanner.Options{})
	mod, err := scanner.NewModule(sc, scanner.ModuleOptions{Formats: reg})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	if fmts := mod.ContainerFormats(); len(fmts) != 3 {
		t.Fatalf("Module.ContainerFormats() = %+v, want 3 formats", fmts)
	}

	snap := snapshotTree(t, rootDir)
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 2, Formats: reg})
	if err != nil {
		t.Fatalf("ScanLibrary: %v", err)
	}
	if !res.Complete || res.Offline || res.IndexedCount != len(allSpecs) {
		t.Fatalf("scan result = %+v, want complete with %d indexed", res, len(allSpecs))
	}
	if res.SkippedByReason[scanner.SkipReasonCorruptArchive] != 1 {
		t.Fatalf("corrupt_archive skips = %d, want 1", res.SkippedByReason[scanner.SkipReasonCorruptArchive])
	}
	assertTreeUnchanged(t, "root", rootDir, snap)

	assets := listAssetsForRoot(ctx, t, transactor, rootID)
	if len(assets) != len(allSpecs) {
		t.Fatalf("persisted assets = %d, want %d", len(assets), len(allSpecs))
	}

	byPath := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		rel := string(a.RelPathBytes)
		byPath[rel] = a
		spec := wantByPath[rel]
		if a.Format != spec.format {
			t.Errorf("%s format = %s, want %s", rel, a.Format, spec.format)
		}
		if a.Diagnostics.SolidArchive != spec.solid {
			t.Errorf("%s SolidArchive = %v, want %v", rel, a.Diagnostics.SolidArchive, spec.solid)
		}
		if a.Diagnostics.InvalidUTF8Path {
			t.Errorf("%s InvalidUTF8Path = true on valid UTF-8 asset path", rel)
		}
		if !reflect.DeepEqual(a.Diagnostics.ImageCodecs, spec.imageCodecs) {
			t.Errorf("%s ImageCodecs = %v, want %v", rel, a.Diagnostics.ImageCodecs, spec.imageCodecs)
		}
		if a.PageCount != spec.pageCount || a.CoverPageIndex != spec.coverPageIndex || !slices.Equal(a.SuppressedPages, spec.suppressedPages) {
			t.Errorf("%s layout = (pages=%d cover=%d sup=%v), want (%d %d %v)",
				rel, a.PageCount, a.CoverPageIndex, a.SuppressedPages, spec.pageCount, spec.coverPageIndex, spec.suppressedPages)
		}
		cur, ok := a.CurrentDigest(domain.DigestKindXXH364Partial)
		if !ok || cur.Value != wantDigests[rel] {
			t.Errorf("%s digest = (%+v, %v), want %s", rel, cur, ok, wantDigests[rel])
		}
		if a.MissingSince != nil || a.RetiredAt != nil {
			t.Errorf("%s unexpectedly missing/retired", rel)
		}
	}

	// Unchanged rescan must skip all persisted archives without opening them
	// (only the unindexed corrupt sibling broken.cbr may be opened).
	var openCalls atomic.Int32
	zeroOpenSC := mustScanner(t, transactor, scanner.Options{
		Open: func(ctx context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
			if filepath.Base(string(rawPath)) == "broken.cbr" {
				return nil, os.ErrPermission
			}
			openCalls.Add(1)
			return nil, context.Canceled
		},
	})
	res2, err := zeroOpenSC.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil {
		t.Fatalf("unchanged rescan: %v", err)
	}
	if res2.UnchangedCount != len(allSpecs) || openCalls.Load() != 0 {
		t.Fatalf("unchanged rescan = (unchanged=%d openCalls=%d), want (%d, 0)", res2.UnchangedCount, openCalls.Load(), len(allSpecs))
	}

	// Check offline root causes no false retirement.
	var missingCount int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM media_assets WHERE library_root_id = $1 AND missing_since IS NOT NULL`, rootID).Scan(&missingCount); err != nil {
		t.Fatal(err)
	}
	if missingCount != 0 {
		t.Fatalf("missingCount = %d, want 0", missingCount)
	}
	_ = byPath
}

func TestArchiveScan_ModifyRenameReviveAndOfflineSafety(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	reg := newArchiveTestRegistry(t)
	nonSolidCBR := readScannerFixture(t, "non-solid-comic.cbr")
	solidCBR := readScannerFixture(t, "solid-comic.cbr")
	nonSolidCB7 := readScannerFixture(t, "non-solid-comic.cb7")

	cbrPath := filepath.Join(rootDir, "Series/vol01.cbr")
	cb7Path := filepath.Join(rootDir, "Series/vol02.cb7")
	writeDiskFile(t, cbrPath, nonSolidCBR)
	writeDiskFile(t, cb7Path, nonSolidCB7)

	lib, libRoots := seedLibrary(t, transactor, "Archive Lifecycle", domain.DefaultResolverChain(), []byte(rootDir))
	rootID := libRoots[0].ID

	sc := mustScanner(t, transactor, scanner.Options{})
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v), want 2 indexed", res, err)
	}
	assets := listAssetsForRoot(ctx, t, transactor, rootID)
	byPath := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		byPath[string(a.RelPathBytes)] = a
	}
	origCBR := byPath["Series/vol01.cbr"]
	origCB7 := byPath["Series/vol02.cb7"]

	// Seed reading progress and volume curation lock before modifying and renaming.
	userID := seedUserAndReadingProgress(ctx, t, db, transactor, "archive-reader", origCBR, 2)
	if _, err := db.Exec(ctx, `UPDATE volumes SET locked_fields = '{"title": true}'::jsonb WHERE id = $1`, origCBR.VolumeID); err != nil {
		t.Fatal(err)
	}

	// 1. External modify: replace non-solid CBR with solid CBR in place.
	//    Must preserve asset/volume IDs, reading progress, and update format/SolidArchive/digest history.
	writeDiskFile(t, cbrPath, solidCBR)
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(cbrPath, future, future); err != nil {
		t.Fatal(err)
	}
	modRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || modRes.ModifiedCount != 1 {
		t.Fatalf("modify scan = (%+v, %v), want 1 modified", modRes, err)
	}
	reloadedCBR := mustGetAsset(ctx, t, transactor, origCBR.ID)
	if reloadedCBR.VolumeID != origCBR.VolumeID || reloadedCBR.Format != domain.MediaFormatCBR || !reloadedCBR.Diagnostics.SolidArchive {
		t.Fatalf("modified CBR = %+v, want same volume ID, format CBR, SolidArchive=true", reloadedCBR)
	}
	if reloadedCBR.PageCount != 6 || reloadedCBR.CoverPageIndex != 2 || !reflect.DeepEqual(reloadedCBR.SuppressedPages, []int{0}) {
		t.Fatalf("modified CBR layout = (pages=%d cover=%d sup=%v), want (6 2 [0])",
			reloadedCBR.PageCount, reloadedCBR.CoverPageIndex, reloadedCBR.SuppressedPages)
	}
	if len(reloadedCBR.Digests) != 2 {
		t.Fatalf("expected digest history length 2 after external modify, got %d", len(reloadedCBR.Digests))
	}
	assertReadingProgressPreserved(ctx, t, db, userID, origCBR.VolumeID, origCBR.ID, 2)

	// 2. Rename CB7 (same digest, uppercase extension): must preserve IDs, format, diagnostics.
	movedCB7Path := filepath.Join(rootDir, "Renamed/VOL02.CB7")
	mustRenameDiskFile(t, cb7Path, movedCB7Path)
	mvRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || mvRes.MovedCount != 1 {
		t.Fatalf("rename scan = (%+v, %v), want 1 moved", mvRes, err)
	}
	reloadedCB7 := mustGetAsset(ctx, t, transactor, origCB7.ID)
	if string(reloadedCB7.RelPathBytes) != "Renamed/VOL02.CB7" || reloadedCB7.Format != domain.MediaFormatCB7 || reloadedCB7.Diagnostics.SolidArchive {
		t.Fatalf("renamed CB7 = %+v", reloadedCB7)
	}

	// 3. Remove CB7 -> marked missing; corrupt sibling does not retire or corrupt CB7.
	if err := os.Remove(movedCB7Path); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(rootDir, "Renamed/corrupt-sibling.cb7"), []byte("bad-cb7"))
	missRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || missRes.MissingCount != 1 {
		t.Fatalf("missing scan = (%+v, %v), want 1 missing", missRes, err)
	}
	missingCB7 := mustGetAsset(ctx, t, transactor, origCB7.ID)
	if missingCB7.MissingSince == nil || missingCB7.RetiredAt != nil {
		t.Fatalf("expected CB7 missing but not retired: %+v", missingCB7)
	}

	// 4. Restore CB7 -> revived with same ID, format, diagnostics.
	writeDiskFile(t, movedCB7Path, nonSolidCB7)
	revRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || revRes.RestoredCount != 1 {
		t.Fatalf("revival scan = (%+v, %v), want 1 restored", revRes, err)
	}
	revivedCB7 := mustGetAsset(ctx, t, transactor, origCB7.ID)
	if revivedCB7.MissingSince != nil || revivedCB7.RetiredAt != nil || revivedCB7.Format != domain.MediaFormatCB7 {
		t.Fatalf("revived CB7 = %+v", revivedCB7)
	}

	// 5. Offline root (rename root dir away) -> offline scan causes zero missing/retirements.
	offlineDir := filepath.Join(t.TempDir(), "offline-moved")
	mustRenameDiskFile(t, rootDir, offlineDir)
	offRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || !offRes.Offline || offRes.ApplyRemovals {
		t.Fatalf("offline scan = (%+v, %v), want Offline=true ApplyRemovals=false", offRes, err)
	}
	if a := mustGetAsset(ctx, t, transactor, origCBR.ID); a.MissingSince != nil || a.RetiredAt != nil {
		t.Fatalf("offline scan falsely marked CBR missing/retired: %+v", a)
	}
	if a := mustGetAsset(ctx, t, transactor, origCB7.ID); a.MissingSince != nil || a.RetiredAt != nil {
		t.Fatalf("offline scan falsely marked CB7 missing/retired: %+v", a)
	}
}

func TestArchiveScan_DecoderLimiterAdmission(t *testing.T) {
	t.Parallel()
	rootDir := t.TempDir()
	reg := newArchiveTestRegistry(t)
	for _, spec := range append(nonSolidComicSpecs(), solidComicSpecs()...) {
		writeDiskFile(t, filepath.Join(rootDir, spec.file), readScannerFixture(t, spec.file))
	}

	limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    1,
		MaxWaiters:  8,
		WaitTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}

	res, err := scanner.WalkRoot(context.Background(), []byte(rootDir), scanner.WalkOptions{
		Workers:        4,
		Formats:        reg,
		DecoderLimiter: limiter,
	})
	if err != nil {
		t.Fatalf("WalkRoot: %v", err)
	}
	if !res.Complete || res.InspectedCount != 4 || res.SkippedCount != 0 {
		t.Fatalf("WalkRoot = (complete=%v inspected=%d skipped=%d), want complete with 4 inspected",
			res.Complete, res.InspectedCount, res.SkippedCount)
	}
	st := limiter.Stats()
	if st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("limiter not idle after scan: %+v", st)
	}
	if st.PeakActive > 1 {
		t.Fatalf("PeakActive = %d, want <= 1", st.PeakActive)
	}
	if st.TotalGrants == 0 {
		t.Fatalf("expected admitted CBR/CB7 operations, got TotalGrants=0")
	}
}

func mustGetAsset(ctx context.Context, t *testing.T, txRunner storage.Transactor, id string) domain.MediaAsset {
	t.Helper()
	var out *domain.MediaAsset
	if err := txRunner.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		out, err = tx.CatalogueWrites().GetAssetByID(ctx, id)
		return err
	}); err != nil {
		t.Fatalf("GetAssetByID(%s): %v", id, err)
	}
	return *out
}
