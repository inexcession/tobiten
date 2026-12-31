package scanner_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/container/pdf/pdftest"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

type fakeScannerClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(initial time.Time) *fakeScannerClock {
	return &fakeScannerClock{now: initial.UTC()}
}

func (c *fakeScannerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeScannerClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func (c *fakeScannerClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

func setMissingGraceDaysSetting(ctx context.Context, t *testing.T, transactor *postgres.Transactor, jsonLiteral string) {
	t.Helper()
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		return tx.Settings().SetSetting(ctx, &domain.SystemSetting{
			Key:   scanner.MissingGraceDaysSettingKey,
			Value: []byte(jsonLiteral),
		})
	}); err != nil {
		t.Fatalf("SetSetting(%s=%s): %v", scanner.MissingGraceDaysSettingKey, jsonLiteral, err)
	}
}

func assertAvailableReadsExcludeAsset(
	ctx context.Context,
	t *testing.T,
	catRepo *postgres.CatalogueRepository,
	scope storage.CatalogueReadScope,
	assetID, volumeID, libraryID string,
) {
	t.Helper()
	if _, err := catRepo.GetAssetByID(ctx, scope, assetID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("GetAssetByID(%s) = %v, want ErrNotFound", assetID, err)
	}
	if _, err := catRepo.GetAuthorizedAssetFile(ctx, scope, assetID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("GetAuthorizedAssetFile(%s) = %v, want ErrNotFound", assetID, err)
	}
	if _, err := catRepo.SelectPreferredAssetFileForVolume(ctx, scope, volumeID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("SelectPreferredAssetFileForVolume(%s) = %v, want ErrNotFound", volumeID, err)
	}
	if _, err := catRepo.ListAuthorizedVolumeAssetFiles(ctx, scope, volumeID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("ListAuthorizedVolumeAssetFiles(%s) = %v, want ErrNotFound", volumeID, err)
	}
	vol, err := catRepo.GetVolumeByID(ctx, scope, volumeID)
	if err != nil {
		t.Fatalf("GetVolumeByID(%s): %v", volumeID, err)
	}
	if !vol.IsMissing() || vol.IsOwned() || len(vol.Assets) != 0 || vol.PreferredAssetID != nil {
		t.Fatalf("expected retained missing volume with zero available assets, got %+v", vol)
	}
	vols, err := catRepo.ListVolumes(ctx, scope, storage.VolumeReadFilter{LibraryID: libraryID})
	if err != nil {
		t.Fatalf("ListVolumes(%s): %v", libraryID, err)
	}
	var foundVol bool
	for _, v := range vols {
		if v.ID == volumeID {
			foundVol = true
			if !v.IsMissing() || len(v.Assets) != 0 || v.PreferredAssetID != nil {
				t.Fatalf("ListVolumes volume unexpected state: %+v", v)
			}
		}
	}
	if !foundVol {
		t.Fatalf("volume %s absent from ListVolumes", volumeID)
	}
}

func assertAvailableReadsIncludeAsset(
	ctx context.Context,
	t *testing.T,
	catRepo *postgres.CatalogueRepository,
	scope storage.CatalogueReadScope,
	assetID, volumeID string,
) {
	t.Helper()
	gotAsset, err := catRepo.GetAssetByID(ctx, scope, assetID)
	if err != nil || gotAsset.ID != assetID || !gotAsset.IsAvailable() {
		t.Fatalf("GetAssetByID(%s) = (%+v, %v)", assetID, gotAsset, err)
	}
	gotFile, err := catRepo.GetAuthorizedAssetFile(ctx, scope, assetID)
	if err != nil || gotFile.AssetID != assetID {
		t.Fatalf("GetAuthorizedAssetFile(%s) = (%+v, %v)", assetID, gotFile, err)
	}
	pref, err := catRepo.SelectPreferredAssetFileForVolume(ctx, scope, volumeID)
	if err != nil || pref.AssetID != assetID {
		t.Fatalf("SelectPreferredAssetFileForVolume(%s) = (%+v, %v)", volumeID, pref, err)
	}
	vol, err := catRepo.GetVolumeByID(ctx, scope, volumeID)
	if err != nil || vol.IsMissing() || !vol.IsOwned() || len(vol.Assets) != 1 || vol.Assets[0].ID != assetID {
		t.Fatalf("GetVolumeByID(%s) = (%+v, %v)", volumeID, vol, err)
	}
}

func findAssetByRelPath(t *testing.T, assets []domain.MediaAsset, relPath string) domain.MediaAsset {
	t.Helper()
	for _, a := range assets {
		if a.RelPathDisplay == relPath {
			return a
		}
	}
	t.Fatalf("asset %q not found in %+v", relPath, assets)
	return domain.MediaAsset{}
}

func TestMissing_SoftDeleteRetainsCatalogueAndExcludesAvailableReads(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	filePath := filepath.Join(rootDir, "Chronicle/v01.cbz")
	cbzBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Missing Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("page-1"), method: zip.Store},
	)
	writeDiskFile(t, filePath, cbzBytes)

	lib, roots := seedLibrary(t, transactor, "SoftDelete Lib", nil, []byte(rootDir))
	root := roots[0]

	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})

	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 1 {
		t.Fatalf("initial scan: res=%+v err=%v", res, err)
	}
	assets := listAssetsForRoot(ctx, t, transactor, root.ID)
	if len(assets) != 1 {
		t.Fatalf("expected 1 asset, got %d", len(assets))
	}
	orig := assets[0]

	userID := seedUserAndReadingProgress(ctx, t, db, transactor, "missing-reader", orig, 1)
	if _, err := db.Exec(ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, orig.ID, orig.VolumeID); err != nil {
		t.Fatalf("set preferred_asset_id: %v", err)
	}
	// Seed a SERVER label on the asset and a USER label on the volume to verify label retention.
	var serverLblID string
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lbl := domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "custom-tag"}
		if err := tx.Labels().CreateLabel(ctx, &lbl); err != nil {
			return err
		}
		serverLblID = lbl.ID
		if err := tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lbl.ID,
			ItemType: domain.ItemTypeAsset,
			ItemID:   orig.ID,
		}); err != nil {
			return err
		}
		fav, err := tx.Labels().GetUserLabelByName(ctx, userID, domain.LabelFavorite)
		if err != nil {
			return err
		}
		return tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  fav.ID,
			ItemType: domain.ItemTypeVolume,
			ItemID:   orig.VolumeID,
		})
	}); err != nil {
		t.Fatalf("seed labels: %v", err)
	}

	// Keep a sibling file so the root stays non-empty and ONLINE.
	keepBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Missing Saga</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("page-keep"), method: zip.Store},
	)
	writeDiskFile(t, filepath.Join(rootDir, "Chronicle/v02.cbz"), keepBytes)
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 1 {
		t.Fatalf("second scan: res=%+v err=%v", res, err)
	}

	// Unlink v01.cbz and scan at tMissing.
	if err := os.Remove(filePath); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	tMissing := clock.Advance(2 * time.Hour)
	resMiss, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("missing scan: %v", err)
	}
	if !resMiss.Complete || !resMiss.ApplyRemovals || resMiss.MissingCount != 1 || resMiss.RetiredCount != 0 {
		t.Fatalf("unexpected missing scan result: %+v", resMiss)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotMissing, err := cw.GetAssetByID(ctx, orig.ID)
	if err != nil {
		t.Fatalf("CatalogueWrites.GetAssetByID: %v", err)
	}
	if !gotMissing.IsMissing() || gotMissing.IsRetired() || !gotMissing.MissingSince.Equal(tMissing) {
		t.Fatalf("unexpected MissingSince/RetiredAt: %+v (want MissingSince=%v)", gotMissing, tMissing)
	}
	if cur, ok := gotMissing.CurrentDigest(domain.DigestKindXXH364Partial); !ok || cur.Value == "" {
		t.Fatalf("expected digests retained on missing asset, got %+v", gotMissing.Digests)
	}

	// Available-asset reads exclude orig while retaining volume, series, labels, and reading_progress.
	catRepo := postgres.NewCatalogueRepository(db.Pool)
	adminScope := storage.CatalogueReadScope{Principal: adminPrincipalForReconcileTest(), IncludeTrashed: true}
	assertAvailableReadsExcludeAsset(ctx, t, catRepo, adminScope, orig.ID, orig.VolumeID, lib.ID)
	assertReadingProgressPreserved(ctx, t, db, userID, orig.VolumeID, orig.ID, 1)

	if labelCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM item_labels WHERE (item_type = 'ASSET' AND item_id = $1 AND label_id = $2) OR (item_type = 'VOLUME' AND item_id = $3)`,
		orig.ID, serverLblID, orig.VolumeID); labelCount != 2 {
		t.Fatalf("expected 2 retained item_labels, got %d", labelCount)
	}

	// Verify asset.missing outbox event payload.
	events := loadOutboxEventsDetailed(ctx, t, db)
	var missingEvents []domain.DomainEvent
	for _, ev := range events {
		if ev.Kind == domain.EventAssetMissing && ev.AggregateID == orig.ID {
			missingEvents = append(missingEvents, ev)
		}
	}
	if len(missingEvents) != 1 || missingEvents[0].AggregateType != domain.AggregateTypeAsset {
		t.Fatalf("expected 1 asset.missing event for %s, got %+v", orig.ID, missingEvents)
	}
	payload, err := domain.DecodeEventPayload[domain.AssetEventPayloadV1](missingEvents[0])
	if err != nil || payload.AssetID != orig.ID || payload.VolumeID != orig.VolumeID || payload.LibraryID != lib.ID || payload.PathDisplay != "Chronicle/v01.cbz" {
		t.Fatalf("unexpected asset.missing payload: %+v (err=%v)", payload, err)
	}

	// Rescan within grace: MissingSince must stay tMissing and no duplicate asset.missing event.
	clock.Advance(24 * time.Hour)
	resStillMissing, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || !resStillMissing.Complete || resStillMissing.MissingCount != 0 || resStillMissing.RetiredCount != 0 {
		t.Fatalf("unexpected within-grace rescan: res=%+v err=%v", resStillMissing, err)
	}
	afterWait, err := cw.GetAssetByID(ctx, orig.ID)
	if err != nil || afterWait.MissingSince == nil || !afterWait.MissingSince.Equal(tMissing) {
		t.Fatalf("MissingSince altered on within-grace rescan: %+v (err=%v)", afterWait, err)
	}
	events2 := loadOutboxEventsDetailed(ctx, t, db)
	var missingCount2 int
	for _, ev := range events2 {
		if ev.Kind == domain.EventAssetMissing && ev.AggregateID == orig.ID {
			missingCount2++
		}
	}
	if missingCount2 != 1 {
		t.Fatalf("expected still 1 asset.missing event within grace, got %d", missingCount2)
	}
}

func TestMissing_OfflineOrIncompleteWalkMarksNothingMissing(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	root1Dir := filepath.Join(base, "root-1")
	root2Dir := filepath.Join(base, "root-2")
	file1 := filepath.Join(root1Dir, "book1.cbz")
	keep1 := filepath.Join(root1Dir, "keep1.cbz")
	file2 := filepath.Join(root2Dir, "sub/book2.cbz")

	writeDiskFile(t, file1, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Safe</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("p1"), method: zip.Store},
	))
	writeDiskFile(t, keep1, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Safe</Series><Number>3</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep-1"), method: zip.Store},
	))
	writeDiskFile(t, file2, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Safe</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("p2"), method: zip.Store},
	))

	lib, roots := seedLibrary(t, transactor, "Safety Lib", nil, []byte(root1Dir), []byte(root2Dir))
	r1, r2 := roots[0], roots[1]

	t0 := time.Date(2026, 5, 2, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 3 {
		t.Fatalf("initial scan: res=%+v err=%v", res, err)
	}
	a1 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "book1.cbz")
	a2 := listAssetsForRoot(ctx, t, transactor, r2.ID)[0]

	// 1. Delete file1 on root1, but make root2 empty (OFFLINE) -> pre-check stops; a1 stays available.
	if err := os.Remove(file1); err != nil {
		t.Fatalf("remove file1: %v", err)
	}
	if err := os.Remove(file2); err != nil {
		t.Fatalf("remove file2: %v", err)
	}
	resOff, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("offline scan returned err: %v", err)
	}
	if !resOff.Offline || resOff.Complete || resOff.ApplyRemovals {
		t.Fatalf("expected OFFLINE scan without removals, got %+v", resOff)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	if got1, _ := cw.GetAssetByID(ctx, a1.ID); got1.MissingSince != nil {
		t.Fatalf("expected a1 not marked missing when library OFFLINE, got %+v", got1)
	}

	// 2. Restore file2, add other.cbz in root1, but fail root2 ReadDir after pre-check
	//    -> incomplete root walk marks nothing missing and defers all additions.
	writeDiskFile(t, filepath.Join(root2Dir, scanner.RootMarkerFilename), []byte{})
	writeDiskFile(t, file2, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Safe</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("p2"), method: zip.Store},
	))
	if a2.FileMtime != nil {
		if err := os.Chtimes(file2, *a2.FileMtime, *a2.FileMtime); err != nil {
			t.Fatalf("Chtimes(file2): %v", err)
		}
	}

	// Also add a qualifying file in root1 so root1 stays ONLINE even though file1 is missing.
	otherFile := filepath.Join(root1Dir, "other.cbz")
	writeDiskFile(t, otherFile, buildDeterministicZip(t, "",
		zipEntry{name: "001.jpg", data: []byte("other"), method: zip.Store},
	))

	var root2Reads atomic.Int32
	resInc, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
		ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
			if string(rawDir) == root2Dir && root2Reads.Add(1) >= 2 {
				return nil, os.ErrPermission
			}
			return os.ReadDir(string(rawDir))
		},
	})
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected root ReadDir error on incomplete root walk, got res=%+v err=%v", resInc, err)
	}
	if resInc.Complete || resInc.ApplyRemovals {
		t.Fatalf("expected incomplete walk with ApplyRemovals=false, got %+v", resInc)
	}
	if got1, _ := cw.GetAssetByID(ctx, a1.ID); got1.MissingSince != nil {
		t.Fatalf("expected a1 not marked missing on incomplete walk, got %+v", got1)
	}
	// Verify other.cbz was NOT indexed either because the root walk failed.
	if len(listAssetsForRoot(ctx, t, transactor, r1.ID)) != 2 {
		t.Fatalf("expected no new asset indexed on incomplete walk")
	}

	// 3. Stale root snapshot before executeMarkMissing -> ErrStalePreCheck rolls back cleanly.
	if err := os.Remove(otherFile); err != nil {
		t.Fatalf("remove otherFile: %v", err)
	}
	var staleOnce sync.Once
	hookTx := &reconcileHookTransactor{
		inner: transactor,
		beforeSecondReadCommitted: func() error {
			var hookErr error
			staleOnce.Do(func() {
				hookErr = transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
					return tx.Libraries().UpdateLibraryRootStatus(ctx, r2, domain.LibraryRootStateOffline, clock.Now().Add(time.Second), nil)
				})
			})
			return hookErr
		},
	}
	scHook := mustScanner(t, hookTx, scanner.Options{Now: clock.Now})
	resStale, err := scHook.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if !errors.Is(err, scanner.ErrStalePreCheck) {
		t.Fatalf("expected ErrStalePreCheck, got res=%+v err=%v", resStale, err)
	}
	if resStale.Complete || resStale.ApplyRemovals {
		t.Fatalf("expected Complete=false ApplyRemovals=false on ErrStalePreCheck, got %+v", resStale)
	}
	if got1, _ := cw.GetAssetByID(ctx, a1.ID); got1.MissingSince != nil {
		t.Fatalf("expected a1 MissingSince rolled back on ErrStalePreCheck, got %+v", got1)
	}
	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMissing {
			t.Fatalf("unexpected asset.missing event after aborted/incomplete scans: %+v", ev)
		}
	}
}

func TestMissing_RevivalWithinGraceCurrentAndHistoricalBothPaths(t *testing.T) {
	t.Parallel()

	type revivalCase struct {
		name       string
		historical bool
		otherPath  bool
		crossRoot  bool
	}
	cases := []revivalCase{
		{name: "same path current digest within grace", historical: false, otherPath: false},
		{name: "another path across roots current digest within grace", historical: false, otherPath: true, crossRoot: true},
		{name: "same path historical digest within grace", historical: true, otherPath: false},
		{name: "another path historical digest within grace", historical: true, otherPath: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			base := t.TempDir()
			root1Dir := filepath.Join(base, "r1")
			root2Dir := filepath.Join(base, "r2")
			writeDiskFile(t, filepath.Join(root2Dir, scanner.RootMarkerFilename), []byte{})

			origRel := "Series/v01.cbz"
			origPath := filepath.Join(root1Dir, origRel)
			keepPath := filepath.Join(root1Dir, "Series/keep.cbz")
			v1Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Revive Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("v1-p1"), method: zip.Store},
			)
			v2Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Revive Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("v2-p1"), method: zip.Store},
				zipEntry{name: "002.jpg", data: []byte("v2-p2"), method: zip.Store},
			)
			writeDiskFile(t, origPath, v1Bytes)
			writeDiskFile(t, keepPath, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Revive Saga</Series><Number>99</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("keep-sibling"), method: zip.Store},
			))

			lib, roots := seedLibrary(t, transactor, "Revive Lib", nil, []byte(root1Dir), []byte(root2Dir))
			r1, r2 := roots[0], roots[1]

			t0 := time.Date(2026, 5, 10, 9, 0, 0, 0, time.UTC)
			clock := newFakeClock(t0)
			sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})

			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
				t.Fatalf("initial scan: res=%+v err=%v", res, err)
			}
			orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), origRel)

			if tc.historical {
				clock.Advance(time.Minute)
				writeDiskFile(t, origPath, v2Bytes)
				if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.ModifiedCount != 1 {
					t.Fatalf("modify scan: res=%+v err=%v", res, err)
				}
				cw := postgres.NewCatalogueWriteRepository(db.Pool)
				origPtr, err := cw.GetAssetByID(ctx, orig.ID)
				if err != nil {
					t.Fatalf("GetAssetByID after modify: %v", err)
				}
				orig = *origPtr
			}

			userID := seedUserAndReadingProgress(ctx, t, db, transactor, "revive-reader", orig, 1)

			// Remove file -> mark missing.
			clock.Advance(time.Hour)
			if err := os.Remove(origPath); err != nil {
				t.Fatalf("remove: %v", err)
			}
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
				t.Fatalf("missing scan: res=%+v err=%v", res, err)
			}

			// Reappear within grace (3 days < 7 days).
			clock.Advance(3 * 24 * time.Hour)
			reappearBytes := v1Bytes
			targetRoot := r1.ID
			targetPath := origPath
			targetRel := origRel
			if tc.otherPath {
				targetRel = "Moved/v01-restored.cbz"
				if tc.crossRoot {
					targetRoot = r2.ID
					targetPath = filepath.Join(root2Dir, targetRel)
				} else {
					targetPath = filepath.Join(root1Dir, targetRel)
				}
			}
			writeDiskFile(t, targetPath, reappearBytes)

			resRev, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			if err != nil {
				t.Fatalf("revival scan: %v", err)
			}
			if !resRev.Complete || resRev.RestoredCount != 1 || resRev.IndexedCount != 0 {
				t.Fatalf("unexpected revival scan result: %+v", resRev)
			}
			if tc.otherPath && resRev.MovedCount != 1 {
				t.Fatalf("expected MovedCount=1 on other-path revival, got %+v", resRev)
			}
			if !tc.otherPath && resRev.MovedCount != 0 {
				t.Fatalf("expected MovedCount=0 on same-path revival, got %+v", resRev)
			}

			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			restored, err := cw.GetAssetByID(ctx, orig.ID)
			if err != nil {
				t.Fatalf("GetAssetByID(restored): %v", err)
			}
			if !restored.IsAvailable() || restored.MissingSince != nil || restored.RetiredAt != nil {
				t.Fatalf("expected cleared MissingSince/RetiredAt, got %+v", restored)
			}
			if restored.LibraryRootID != targetRoot || restored.RelPathDisplay != targetRel {
				t.Fatalf("unexpected location after revival: root=%s path=%s", restored.LibraryRootID, restored.RelPathDisplay)
			}
			if tc.historical {
				if restored.PageCount != 1 {
					t.Fatalf("expected PageCount=1 from restored v1 bytes, got %d", restored.PageCount)
				}
				if len(restored.Digests) != 2 {
					t.Fatalf("expected 2 digests retained (v1 current + v2 history), got %+v", restored.Digests)
				}
				vol, err := cw.GetVolumeByID(ctx, orig.VolumeID)
				if err != nil || vol.PageCount != 1 {
					t.Fatalf("expected unlocked volume PageCount=1 synced, got (%+v, %v)", vol, err)
				}
			}

			catRepo := postgres.NewCatalogueRepository(db.Pool)
			adminScope := storage.CatalogueReadScope{Principal: adminPrincipalForReconcileTest(), IncludeTrashed: true}
			assertAvailableReadsIncludeAsset(ctx, t, catRepo, adminScope, orig.ID, orig.VolumeID)
			assertReadingProgressPreserved(ctx, t, db, userID, orig.VolumeID, orig.ID, 1)

			var kinds []domain.EventKind
			for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
				if ev.AggregateID == orig.ID {
					kinds = append(kinds, ev.Kind)
				}
			}
			if !slices.Contains(kinds, domain.EventAssetRestored) {
				t.Fatalf("expected asset.restored event, got %v", kinds)
			}
			if tc.otherPath && !slices.Contains(kinds, domain.EventAssetMoved) {
				t.Fatalf("expected asset.moved event on other-path revival, got %v", kinds)
			}
			if !tc.otherPath && slices.Contains(kinds, domain.EventAssetMoved) {
				t.Fatalf("did not expect asset.moved event on same-path revival, got %v", kinds)
			}

			assertUnchangedRescanZeroOpens(ctx, t, sc, lib.ID, 2)
		})
	}
}

func TestMissing_ConfigurableGracePeriodAndRetirement(t *testing.T) {
	t.Parallel()

	t.Run("default 7-day grace period retires after 7 days and keeps volume", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		filePath := filepath.Join(rootDir, "Vol1.cbz")
		writeDiskFile(t, filePath, buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Retire Saga</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("p1"), method: zip.Store},
		))
		writeDiskFile(t, filepath.Join(rootDir, "Keep.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Retire Saga</Series><Number>99</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("keep"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Default Grace Lib", nil, []byte(rootDir))
		root := roots[0]

		t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
		clock := newFakeClock(t0)
		sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
			t.Fatalf("initial scan: res=%+v err=%v", res, err)
		}
		orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "Vol1.cbz")

		// Remove file at tMissing. Note: no user reading_progress seeded — volume still survives grace!
		tMissing := clock.Advance(time.Hour)
		if err := os.Remove(filePath); err != nil {
			t.Fatalf("remove: %v", err)
		}
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
			t.Fatalf("missing scan: res=%+v err=%v", res, err)
		}

		// Just before 7 days: NOT retired.
		clock.Set(tMissing.Add(7*24*time.Hour - time.Second))
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 0 {
			t.Fatalf("before-grace scan: res=%+v err=%v", res, err)
		}
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		if got, _ := cw.GetAssetByID(ctx, orig.ID); got.RetiredAt != nil {
			t.Fatalf("expected RetiredAt nil before 7 days, got %+v", got)
		}

		// At exact 7 days: next scan sets retired_at!
		tRetired := clock.SetAndGet(tMissing.Add(7 * 24 * time.Hour))
		resRet, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil || !resRet.Complete || resRet.RetiredCount != 1 || resRet.MissingCount != 0 {
			t.Fatalf("retire scan: res=%+v err=%v", resRet, err)
		}
		gotRet, err := cw.GetAssetByID(ctx, orig.ID)
		if err != nil {
			t.Fatalf("GetAssetByID(retired): %v", err)
		}
		if !gotRet.IsMissing() || !gotRet.IsRetired() || !gotRet.MissingSince.Equal(tMissing) || !gotRet.RetiredAt.Equal(tRetired) {
			t.Fatalf("unexpected retired state: %+v (want MissingSince=%v RetiredAt=%v)", gotRet, tMissing, tRetired)
		}
		if len(gotRet.Digests) == 0 {
			t.Fatal("expected digests retained after retirement")
		}

		catRepo := postgres.NewCatalogueRepository(db.Pool)
		adminScope := storage.CatalogueReadScope{Principal: adminPrincipalForReconcileTest(), IncludeTrashed: true}
		assertAvailableReadsExcludeAsset(ctx, t, catRepo, adminScope, orig.ID, orig.VolumeID, lib.ID)

		// Retirement must NOT emit another asset.missing event.
		var missingEventCount int
		for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
			if ev.Kind == domain.EventAssetMissing && ev.AggregateID == orig.ID {
				missingEventCount++
			}
		}
		if missingEventCount != 1 {
			t.Fatalf("expected exactly 1 asset.missing event after retirement, got %d", missingEventCount)
		}

		// Subsequent scan while retired is a no-op.
		clock.Advance(24 * time.Hour)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 0 || res.MissingCount != 0 {
			t.Fatalf("repeat retired scan: res=%+v err=%v", res, err)
		}
	})

	t.Run("system_settings scanner.missing_grace_days", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		filePath := filepath.Join(rootDir, "Vol1.cbz")
		writeDiskFile(t, filePath, buildDeterministicZip(t, "",
			zipEntry{name: "001.jpg", data: []byte("p1"), method: zip.Store},
		))
		writeDiskFile(t, filepath.Join(rootDir, "Keep.cbz"), buildDeterministicZip(t, "",
			zipEntry{name: "001.jpg", data: []byte("keep-grace"), method: zip.Store},
		))

		lib, roots := seedLibrary(t, transactor, "Configured Grace Lib", nil, []byte(rootDir))
		root := roots[0]

		setMissingGraceDaysSetting(ctx, t, transactor, `3`)
		t0 := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
		clock := newFakeClock(t0)
		sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})

		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
			t.Fatalf("initial scan: res=%+v err=%v", res, err)
		}
		orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "Vol1.cbz")

		tMissing := clock.Advance(time.Hour)
		if err := os.Remove(filePath); err != nil {
			t.Fatalf("remove: %v", err)
		}
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
			t.Fatalf("missing scan: res=%+v err=%v", res, err)
		}

		// At +2d23h (< 3 days), still in grace.
		clock.Set(tMissing.Add(3*24*time.Hour - time.Hour))
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 0 {
			t.Fatalf("before 3-day grace scan: res=%+v err=%v", res, err)
		}

		// At +3d, retires!
		clock.Set(tMissing.Add(3 * 24 * time.Hour))
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 1 {
			t.Fatalf("at 3-day grace scan: res=%+v err=%v", res, err)
		}

		// Restore and test dynamic update to "0" days + invalid setting rejection + Options override.
		writeDiskFile(t, filePath, buildDeterministicZip(t, "",
			zipEntry{name: "001.jpg", data: []byte("p1"), method: zip.Store},
		))
		clock.Advance(time.Hour)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RestoredCount != 1 {
			t.Fatalf("restore scan: res=%+v err=%v", res, err)
		}

		setMissingGraceDaysSetting(ctx, t, transactor, `"0"`)
		if err := os.Remove(filePath); err != nil {
			t.Fatalf("remove 2: %v", err)
		}
		clock.Advance(time.Hour)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 || res.RetiredCount != 0 {
			t.Fatalf("zero-grace first scan must set missing only: res=%+v err=%v", res, err)
		}
		clock.Advance(time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 1 {
			t.Fatalf("zero-grace next scan must retire: res=%+v err=%v", res, err)
		}

		// Invalid setting returns ErrInvalidMissingGracePeriod.
		setMissingGraceDaysSetting(ctx, t, transactor, `-5`)
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); !errors.Is(err, scanner.ErrInvalidMissingGracePeriod) {
			t.Fatalf("expected ErrInvalidMissingGracePeriod for -5, got %v", err)
		}

		// Restoring a valid setting allows revival again.
		setMissingGraceDaysSetting(ctx, t, transactor, `1`)
		writeDiskFile(t, filePath, buildDeterministicZip(t, "",
			zipEntry{name: "001.jpg", data: []byte("p1"), method: zip.Store},
		))
		clock.Advance(time.Minute)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RestoredCount != 1 {
			t.Fatalf("restore scan after valid setting: res=%+v err=%v", res, err)
		}
		_ = db
		_ = orig
	})
}

func (c *fakeScannerClock) SetAndGet(t time.Time) time.Time {
	c.Set(t)
	return c.Now()
}

func TestMissing_RevivalAfterGraceClearsMissingAndRetired(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		historical bool
		otherPath  bool
	}{
		{name: "same path current digest after grace", historical: false, otherPath: false},
		{name: "another path current digest after grace", historical: false, otherPath: true},
		{name: "same path historical digest after grace", historical: true, otherPath: false},
		{name: "another path historical digest after grace", historical: true, otherPath: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			rootDir := filepath.Join(t.TempDir(), "root")
			origRel := "Old/vol1.cbz"
			origPath := filepath.Join(rootDir, origRel)
			keepPath := filepath.Join(rootDir, "Old/keep.cbz")

			v1Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PostGrace</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("v1"), method: zip.Store},
			)
			v2Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PostGrace</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("v2"), method: zip.Store},
				zipEntry{name: "002.jpg", data: []byte("v2-2"), method: zip.Store},
			)
			writeDiskFile(t, origPath, v1Bytes)
			writeDiskFile(t, keepPath, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PostGrace</Series><Number>99</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("keep-postgrace"), method: zip.Store},
			))

			lib, roots := seedLibrary(t, transactor, "PostGrace Lib", nil, []byte(rootDir))
			root := roots[0]

			t0 := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
			clock := newFakeClock(t0)
			sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
				t.Fatalf("initial scan: res=%+v err=%v", res, err)
			}
			orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), origRel)

			if tc.historical {
				clock.Advance(time.Minute)
				writeDiskFile(t, origPath, v2Bytes)
				if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.ModifiedCount != 1 {
					t.Fatalf("modify scan: res=%+v err=%v", res, err)
				}
				cw := postgres.NewCatalogueWriteRepository(db.Pool)
				origPtr, _ := cw.GetAssetByID(ctx, orig.ID)
				orig = *origPtr
			}

			userID := seedUserAndReadingProgress(ctx, t, db, transactor, "postgrace-reader", orig, 1)

			// Missing -> advance 8 days -> retire.
			clock.Advance(time.Hour)
			if err := os.Remove(origPath); err != nil {
				t.Fatalf("remove: %v", err)
			}
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
				t.Fatalf("missing scan: res=%+v err=%v", res, err)
			}
			clock.Advance(8 * 24 * time.Hour)
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 1 {
				t.Fatalf("retire scan: res=%+v err=%v", res, err)
			}

			// Reappear after retirement.
			clock.Advance(24 * time.Hour)
			targetRel := origRel
			targetPath := origPath
			if tc.otherPath {
				targetRel = "Revived/vol1.cbz"
				targetPath = filepath.Join(rootDir, targetRel)
			}
			writeDiskFile(t, targetPath, v1Bytes)

			resRev, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			if err != nil || !resRev.Complete || resRev.RestoredCount != 1 || resRev.IndexedCount != 0 {
				t.Fatalf("post-grace revival scan: res=%+v err=%v", resRev, err)
			}

			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			got, err := cw.GetAssetByID(ctx, orig.ID)
			if err != nil {
				t.Fatalf("GetAssetByID: %v", err)
			}
			if !got.IsAvailable() || got.MissingSince != nil || got.RetiredAt != nil || got.VolumeID != orig.VolumeID || got.RelPathDisplay != targetRel {
				t.Fatalf("expected fully revived asset at %s, got %+v", targetRel, got)
			}
			assertReadingProgressPreserved(ctx, t, db, userID, orig.VolumeID, orig.ID, 1)

			catRepo := postgres.NewCatalogueRepository(db.Pool)
			adminScope := storage.CatalogueReadScope{Principal: adminPrincipalForReconcileTest(), IncludeTrashed: true}
			assertAvailableReadsIncludeAsset(ctx, t, catRepo, adminScope, orig.ID, orig.VolumeID)
			assertUnchangedRescanZeroOpens(ctx, t, sc, lib.ID, 2)
		})
	}
}

func TestMissing_DifferentFileAtMissingOrRetiredPathRecordsModification(t *testing.T) {
	t.Parallel()

	for _, afterGrace := range []bool{false, true} {
		name := "within grace"
		if afterGrace {
			name = "after grace (retired)"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			rootDir := filepath.Join(t.TempDir(), "root")
			relPath := "Series/vol1.cbz"
			filePath := filepath.Join(rootDir, relPath)
			keepPath := filepath.Join(rootDir, "Series/keep.cbz")

			v1Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Replace Saga</Series><Number>1</Number><Title>Old Title</Title><Summary>Old Summary</Summary></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("v1"), method: zip.Store},
			)
			v2Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Replace Saga</Series><Number>1</Number><Title>New Title</Title><Summary>New Summary</Summary></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("v2-1"), method: zip.Store},
				zipEntry{name: "002.jpg", data: []byte("v2-2"), method: zip.Store},
			)
			writeDiskFile(t, filePath, v1Bytes)
			writeDiskFile(t, keepPath, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Replace Saga</Series><Number>99</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("keep-replace"), method: zip.Store},
			))

			lib, roots := seedLibrary(t, transactor, "ReplaceAtMissing Lib", nil, []byte(rootDir))
			root := roots[0]

			t0 := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
			clock := newFakeClock(t0)
			sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
				t.Fatalf("initial scan: res=%+v err=%v", res, err)
			}
			orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), relPath)
			origDigest, _ := orig.CurrentDigest(domain.DigestKindXXH364Partial)
			userID := seedUserAndReadingProgress(ctx, t, db, transactor, "replace-reader", orig, 1)

			// Lock volume title to verify external modification preserves locked fields.
			lockedJSON, err := json.Marshal(domain.FieldLocks{"title": true})
			if err != nil {
				t.Fatalf("marshal locks: %v", err)
			}
			if _, err := db.Exec(ctx, `UPDATE volumes SET title = 'Curator Locked Title', locked_fields = $1 WHERE id = $2`, lockedJSON, orig.VolumeID); err != nil {
				t.Fatalf("lock volume title: %v", err)
			}

			// Remove file -> missing (and retire if afterGrace).
			clock.Advance(time.Hour)
			if err := os.Remove(filePath); err != nil {
				t.Fatalf("remove: %v", err)
			}
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
				t.Fatalf("missing scan: res=%+v err=%v", res, err)
			}
			if afterGrace {
				clock.Advance(8 * 24 * time.Hour)
				if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 1 {
					t.Fatalf("retire scan: res=%+v err=%v", res, err)
				}
			}

			// Write a completely different file at the missing/retired asset's path.
			clock.Advance(time.Hour)
			writeDiskFile(t, filePath, v2Bytes)
			resMod, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			if err != nil || !resMod.Complete || resMod.ModifiedCount != 1 || resMod.RestoredCount != 1 || resMod.IndexedCount != 0 {
				t.Fatalf("modify-at-missing scan: res=%+v err=%v", resMod, err)
			}

			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			got, err := cw.GetAssetByID(ctx, orig.ID)
			if err != nil {
				t.Fatalf("GetAssetByID: %v", err)
			}
			if !got.IsAvailable() || got.MissingSince != nil || got.RetiredAt != nil || got.PageCount != 2 {
				t.Fatalf("expected available modified asset with 2 pages, got %+v", got)
			}
			newDigest, ok := got.CurrentDigest(domain.DigestKindXXH364Partial)
			if !ok || newDigest.Value == origDigest.Value || newDigest.Reason != domain.DigestReasonExternalModify || len(got.Digests) != 2 {
				t.Fatalf("unexpected digest history after modification: %+v", got.Digests)
			}

			vol, err := cw.GetVolumeByID(ctx, orig.VolumeID)
			if err != nil {
				t.Fatalf("GetVolumeByID: %v", err)
			}
			if vol.Title == nil || *vol.Title != "Curator Locked Title" || vol.Summary == nil || *vol.Summary != "New Summary" {
				t.Fatalf("unexpected volume metadata after modification: %+v", vol)
			}
			assertReadingProgressPreserved(ctx, t, db, userID, orig.VolumeID, orig.ID, 1)

			var kinds []domain.EventKind
			for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
				if ev.AggregateID == orig.ID {
					kinds = append(kinds, ev.Kind)
				}
			}
			if !slices.Contains(kinds, domain.EventAssetModified) || !slices.Contains(kinds, domain.EventAssetRestored) {
				t.Fatalf("expected asset.modified and asset.restored events, got %v", kinds)
			}

			catRepo := postgres.NewCatalogueRepository(db.Pool)
			adminScope := storage.CatalogueReadScope{Principal: adminPrincipalForReconcileTest(), IncludeTrashed: true}
			assertAvailableReadsIncludeAsset(ctx, t, catRepo, adminScope, orig.ID, orig.VolumeID)
			assertUnchangedRescanZeroOpens(ctx, t, sc, lib.ID, 2)
		})
	}
}

func TestMissing_SwapActiveOntoRevivedMissingPath(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	writeDiskFile(t, filepath.Join(rootDir, scanner.RootMarkerFilename), []byte{})
	pathA := filepath.Join(rootDir, "a.cbz")
	pathM := filepath.Join(rootDir, "m.cbz")
	bytesA := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Swap</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("bytes-a"), method: zip.Store},
	)
	bytesM := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Swap</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("bytes-m"), method: zip.Store},
	)
	writeDiskFile(t, pathA, bytesA)
	writeDiskFile(t, pathM, bytesM)

	lib, roots := seedLibrary(t, transactor, "MissingSwap Lib", nil, []byte(rootDir))
	root := roots[0]

	t0 := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
		t.Fatalf("initial scan: res=%+v err=%v", res, err)
	}
	byPath := make(map[string]domain.MediaAsset)
	for _, a := range listAssetsForRoot(ctx, t, transactor, root.ID) {
		byPath[a.RelPathDisplay] = a
	}
	origA := byPath["a.cbz"]
	origM := byPath["m.cbz"]

	// Remove m.cbz -> M goes missing and retires.
	clock.Advance(time.Hour)
	if err := os.Remove(pathM); err != nil {
		t.Fatalf("remove m.cbz: %v", err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
		t.Fatalf("missing scan: res=%+v err=%v", res, err)
	}
	clock.Advance(8 * 24 * time.Hour)
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.RetiredCount != 1 {
		t.Fatalf("retire scan: res=%+v err=%v", res, err)
	}

	// Swap: active A moves onto m.cbz while retired M revives at a.cbz.
	clock.Advance(time.Hour)
	if err := os.Remove(pathA); err != nil {
		t.Fatalf("remove a.cbz: %v", err)
	}
	writeDiskFile(t, pathM, bytesA)
	writeDiskFile(t, pathA, bytesM)

	resSwap, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || !resSwap.Complete || resSwap.MovedCount != 2 || resSwap.RestoredCount != 1 || resSwap.IndexedCount != 0 {
		t.Fatalf("swap scan: res=%+v err=%v", resSwap, err)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotA, _ := cw.GetAssetByID(ctx, origA.ID)
	gotM, _ := cw.GetAssetByID(ctx, origM.ID)
	if gotA.RelPathDisplay != "m.cbz" || !gotA.IsAvailable() {
		t.Fatalf("expected origA moved to m.cbz and available, got %+v", gotA)
	}
	if gotM.RelPathDisplay != "a.cbz" || !gotM.IsAvailable() {
		t.Fatalf("expected origM revived at a.cbz and available, got %+v", gotM)
	}
}

func TestMissing_SkippedOriginalPathDoesNotReviveOntoCopyThenRestoresAtOwnPath(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	origPath := filepath.Join(rootDir, "a.cbz")
	keepPath := filepath.Join(rootDir, "keep.cbz")
	copyPath := filepath.Join(rootDir, "copy.cbz")
	bookBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Permission</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("same-bytes-skip-revival"), method: zip.Store},
	)
	writeDiskFile(t, origPath, bookBytes)
	writeDiskFile(t, keepPath, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Permission</Series><Number>99</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep-skip"), method: zip.Store},
	))

	lib, roots := seedLibrary(t, transactor, "Skipped Revival Lib", nil, []byte(rootDir))
	root := roots[0]

	t0 := time.Date(2026, 9, 10, 0, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
		t.Fatalf("initial scan: res=%+v err=%v", res, err)
	}
	orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "a.cbz")
	userID := seedUserAndReadingProgress(ctx, t, db, transactor, "skip-reader", orig, 4)

	// Mark a.cbz missing cleanly.
	clock.Advance(time.Hour)
	if err := os.Remove(origPath); err != nil {
		t.Fatalf("remove orig: %v", err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
		t.Fatalf("missing scan: res=%+v err=%v", res, err)
	}

	// Both a.cbz (unreadable/skipped) and matching copy.cbz (readable) appear on disk.
	clock.Advance(2 * time.Hour)
	writeDiskFile(t, origPath, bookBytes)
	writeDiskFile(t, copyPath, bookBytes)
	resSkip, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
		Open: func(_ context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
			if string(rawPath) == origPath {
				return nil, os.ErrPermission
			}
			return os.Open(string(rawPath))
		},
	})
	if err != nil || !resSkip.Complete || resSkip.IndexedCount != 1 || resSkip.MovedCount != 0 || resSkip.RestoredCount != 0 {
		t.Fatalf("expected copy.cbz indexed as new and 0 moves/restores while a.cbz skipped, got res=%+v err=%v", resSkip, err)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotOrigStillMissing, err := cw.GetAssetByID(ctx, orig.ID)
	if err != nil || gotOrigStillMissing.MissingSince == nil || gotOrigStillMissing.RelPathDisplay != "a.cbz" || gotOrigStillMissing.VolumeID != orig.VolumeID {
		t.Fatalf("expected orig asset to remain at a.cbz in missing state on same volume, got %+v (err=%v)", gotOrigStillMissing, err)
	}
	assertReadingProgressPreserved(ctx, t, db, userID, orig.VolumeID, orig.ID, 4)

	assetsAfterCopy := listAssetsForRoot(ctx, t, transactor, root.ID)
	if len(assetsAfterCopy) != 3 {
		t.Fatalf("expected 3 assets (missing orig + keep.cbz + new copy.cbz), got %+v", assetsAfterCopy)
	}
	copyAsset := findAssetByRelPath(t, assetsAfterCopy, "copy.cbz")
	if copyAsset.ID == orig.ID || copyAsset.RelPathDisplay != "copy.cbz" || !copyAsset.IsAvailable() || copyAsset.VolumeID != orig.VolumeID {
		t.Fatalf("expected copy.cbz indexed as separate asset on volume %s, got %+v (orig=%+v)", orig.VolumeID, copyAsset, orig)
	}

	// Next readable scan restores orig at a.cbz on its original ID, volume, and progress.
	clock.Advance(time.Hour)
	resRestore, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || !resRestore.Complete || resRestore.RestoredCount != 1 || resRestore.MovedCount != 0 || resRestore.IndexedCount != 0 {
		t.Fatalf("restore scan: res=%+v err=%v", resRestore, err)
	}
	gotRestored, err := cw.GetAssetByID(ctx, orig.ID)
	if err != nil || !gotRestored.IsAvailable() || gotRestored.RelPathDisplay != "a.cbz" || gotRestored.VolumeID != orig.VolumeID {
		t.Fatalf("expected orig restored cleanly at a.cbz, got %+v (err=%v)", gotRestored, err)
	}
	assertReadingProgressPreserved(ctx, t, db, userID, orig.VolumeID, orig.ID, 4)

	var origEvents []domain.EventKind
	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.AggregateID == orig.ID {
			origEvents = append(origEvents, ev.Kind)
		}
	}
	if !slices.Contains(origEvents, domain.EventAssetRestored) || slices.Contains(origEvents, domain.EventAssetMoved) {
		t.Fatalf("expected asset.restored without asset.moved for orig, got %v", origEvents)
	}
}

func TestMissing_StaleAbsenceRejectedAfterNewerOnlinePreCheck(t *testing.T) {
	t.Parallel()

	for _, advancingClock := range []bool{true, false} {
		name := "same_clock_timestamp"
		if advancingClock {
			name = "advancing_clock_timestamp"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			rootDir := filepath.Join(t.TempDir(), "root")
			bookPath := filepath.Join(rootDir, "a.cbz")
			keepPath := filepath.Join(rootDir, "keep.cbz")
			bookBytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Race</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("race-bytes"), method: zip.Store},
			)
			writeDiskFile(t, bookPath, bookBytes)
			writeDiskFile(t, keepPath, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Race</Series><Number>99</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("keep-race"), method: zip.Store},
			))

			lib, roots := seedLibrary(t, transactor, "Stale Absence Race Lib", nil, []byte(rootDir))
			root := roots[0]

			t0 := time.Date(2026, 9, 15, 0, 0, 0, 0, time.UTC)
			clock := newFakeClock(t0)
			scB := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
			if res, err := scB.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
				t.Fatalf("initial scan: res=%+v err=%v", res, err)
			}
			orig := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "a.cbz")

			// Delete a.cbz so Scan A walks and sees it absent, then pause right before executeMarkMissing.
			if err := os.Remove(bookPath); err != nil {
				t.Fatalf("remove a.cbz: %v", err)
			}
			if advancingClock {
				clock.Advance(time.Minute)
			}

			scanAPaused := make(chan struct{})
			releaseScanA := make(chan struct{})
			var pauseOnce sync.Once
			hookTx := &reconcileHookTransactor{
				inner: transactor,
				beforeSecondReadCommitted: func() error {
					pauseOnce.Do(func() {
						close(scanAPaused)
						select {
						case <-releaseScanA:
						case <-ctx.Done():
						}
					})
					return ctx.Err()
				},
			}
			scA := mustScanner(t, hookTx, scanner.Options{Now: clock.Now})

			var (
				resA scanner.ScanResult
				errA error
			)
			doneA := make(chan struct{})
			go func() {
				defer close(doneA)
				resA, errA = scA.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			}()

			select {
			case <-scanAPaused:
			case <-doneA:
				t.Fatalf("Scan A exited before pausing at executeMarkMissing: res=%+v err=%v", resA, errA)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for Scan A pause: %v", ctx.Err())
			}

			// File returns with its original size and mtime; Scan B completes ONLINE seeing it unchanged.
			writeDiskFile(t, bookPath, bookBytes)
			if orig.FileMtime != nil {
				if err := os.Chtimes(bookPath, *orig.FileMtime, *orig.FileMtime); err != nil {
					t.Fatalf("Chtimes(a.cbz): %v", err)
				}
			}
			if advancingClock {
				clock.Advance(time.Minute)
			}
			resB, errB := scB.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			if errB != nil || !resB.Complete || resB.UnchangedCount != 2 || resB.MissingCount != 0 || resB.IndexedCount != 0 {
				t.Fatalf("expected Scan B to complete cleanly seeing a.cbz unchanged, got res=%+v err=%v", resB, errB)
			}

			// Release Scan A's missing write; it must reject as stale and preserve availability.
			close(releaseScanA)
			<-doneA
			if !errors.Is(errA, scanner.ErrStalePreCheck) {
				t.Fatalf("expected stale Scan A to fail with ErrStalePreCheck, got res=%+v err=%v", resA, errA)
			}
			if resA.Complete || resA.ApplyRemovals {
				t.Fatalf("expected Scan A Complete=false ApplyRemovals=false, got %+v", resA)
			}

			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			got, err := cw.GetAssetByID(ctx, orig.ID)
			if err != nil || !got.IsAvailable() || got.MissingSince != nil || got.RetiredAt != nil {
				t.Fatalf("expected a.cbz to remain available after stale Scan A rejection, got %+v (err=%v)", got, err)
			}
			catRepo := postgres.NewCatalogueRepository(db.Pool)
			adminScope := storage.CatalogueReadScope{Principal: adminPrincipalForReconcileTest(), IncludeTrashed: true}
			assertAvailableReadsIncludeAsset(ctx, t, catRepo, adminScope, orig.ID, orig.VolumeID)

			for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
				if ev.Kind == domain.EventAssetMissing {
					t.Fatalf("expected no asset.missing outbox event from superseded Scan A, got %+v", ev)
				}
			}
		})
	}
}

func TestMissing_EmptyRootAfterPreCheckReturnsStalePreCheckAndMarksNothingMissing(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name               string
		emptyStartingAtHit int32
		deleteOneOnDisk    bool
	}{
		{
			name:               "empty immediately after pre-check (walk and re-check)",
			emptyStartingAtHit: 2,
		},
		{
			name:               "empty right before executeMarkMissing",
			emptyStartingAtHit: 3,
			deleteOneOnDisk:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			rootDir := filepath.Join(t.TempDir(), "root")
			book1Path := filepath.Join(rootDir, "book1.cbz")
			book2Path := filepath.Join(rootDir, "book2.cbz")
			writeDiskFile(t, book1Path, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>EmptyAfterPreCheck</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("b1"), method: zip.Store},
			))
			writeDiskFile(t, book2Path, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>EmptyAfterPreCheck</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("b2"), method: zip.Store},
			))

			lib, roots := seedLibrary(t, transactor, "EmptyAfterPreCheck Lib", nil, []byte(rootDir))
			root := roots[0]

			sc := mustScanner(t, transactor, scanner.Options{})
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
				t.Fatalf("initial scan = (%+v, %v)", res, err)
			}

			if tc.deleteOneOnDisk {
				if err := os.Remove(book1Path); err != nil {
					t.Fatalf("Remove(book1.cbz): %v", err)
				}
			}

			var rootReads atomic.Int32
			res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
				ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
					if string(rawDir) == rootDir && rootReads.Add(1) >= tc.emptyStartingAtHit {
						return nil, nil
					}
					return os.ReadDir(string(rawDir))
				},
			})
			if !errors.Is(err, scanner.ErrStalePreCheck) {
				t.Fatalf("expected ErrStalePreCheck, got res=%+v err=%v", res, err)
			}
			if res.Complete || res.ApplyRemovals || res.MissingCount != 0 {
				t.Fatalf("expected Complete=false ApplyRemovals=false MissingCount=0, got %+v", res)
			}

			for _, asset := range listAssetsForRoot(ctx, t, transactor, root.ID) {
				if !asset.IsAvailable() || asset.MissingSince != nil {
					t.Fatalf("expected asset %s to remain available, got %+v", asset.RelPathDisplay, asset)
				}
			}
			for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
				if ev.Kind == domain.EventAssetMissing {
					t.Fatalf("expected no asset.missing event, got %+v", ev)
				}
			}
		})
	}
}

func TestMissing_BrokenDirectorySymlinkWithKnownAssetsMarksNothingMissing(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	rootDir := filepath.Join(base, "root")
	extDir := filepath.Join(base, "external-series")
	keepPath := filepath.Join(rootDir, "keep.cbz")
	targetBookPath := filepath.Join(extDir, "vol01.cbz")

	writeDiskFile(t, keepPath, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Keep</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep"), method: zip.Store},
	))
	writeDiskFile(t, targetBookPath, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Linked</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("linked"), method: zip.Store},
	))
	mustSymlink(t, extDir, filepath.Join(rootDir, "series_link"))

	lib, roots := seedLibrary(t, transactor, "BrokenDirLink Lib", nil, []byte(rootDir))
	root := roots[0]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}

	if err := os.RemoveAll(extDir); err != nil {
		t.Fatalf("RemoveAll(extDir): %v", err)
	}

	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("ScanLibrary after broken symlink: %v", err)
	}
	if res.Complete || !res.ApplyRemovals || res.MissingCount != 0 {
		t.Fatalf("expected Complete=false ApplyRemovals=true MissingCount=0, got %+v", res)
	}
	if len(res.IncompletePrefixes) != 1 ||
		res.IncompletePrefixes[0].RelPath.Display != "series_link" ||
		res.IncompletePrefixes[0].Reason != scanner.SkipReasonBrokenSymlink {
		t.Fatalf("IncompletePrefixes = %+v, want [series_link broken_symlink]", res.IncompletePrefixes)
	}

	for _, asset := range listAssetsForRoot(ctx, t, transactor, root.ID) {
		if !asset.IsAvailable() || asset.MissingSince != nil {
			t.Fatalf("expected asset %s to remain available, got %+v", asset.RelPathDisplay, asset)
		}
	}
	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMissing {
			t.Fatalf("expected no asset.missing event, got %+v", ev)
		}
	}
}

func TestMissing_RootWithZeroConfirmedKnownAssetsMarksIncompleteAndNothingMissing(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "root")
	writeDiskFile(t, filepath.Join(rootDir, "readme.txt"), []byte("keeps root online"))
	bookPath := filepath.Join(rootDir, "nested/vol01.cbz")
	writeDiskFile(t, bookPath, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>NestedMount</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("nested-book"), method: zip.Store},
	))

	lib, roots := seedLibrary(t, transactor, "ZeroConfirmed Lib", nil, []byte(rootDir))
	root := roots[0]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 1 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}

	if err := os.Remove(bookPath); err != nil {
		t.Fatalf("Remove(bookPath): %v", err)
	}

	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("ScanLibrary with zero confirmed known assets: %v", err)
	}
	if res.Complete || res.ApplyRemovals || res.MissingCount != 0 || res.Roots[0].Complete {
		t.Fatalf("expected incomplete scan with ApplyRemovals=false MissingCount=0, got %+v", res)
	}

	assets := listAssetsForRoot(ctx, t, transactor, root.ID)
	if len(assets) != 1 || !assets[0].IsAvailable() || assets[0].MissingSince != nil {
		t.Fatalf("expected asset to remain available, got %+v", assets)
	}
	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMissing {
			t.Fatalf("expected no asset.missing event, got %+v", ev)
		}
	}
}

func TestMissing_MarkerPresentWithZeroConfirmedKnownAssetsMarksIncompleteAndNothingMissing(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		brokenMarker bool
	}{
		{name: "valid marker remains while indexed books are unseen"},
		{name: "broken symlink marker with unrelated file while indexed books are unseen", brokenMarker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			base := t.TempDir()
			rootDir := filepath.Join(base, "root")
			if tc.brokenMarker {
				writeDiskFile(t, filepath.Join(rootDir, "readme.txt"), []byte("keeps root online"))
				mustSymlink(t, filepath.Join(base, "missing-marker-target"), filepath.Join(rootDir, scanner.RootMarkerFilename))
			} else {
				writeDiskFile(t, filepath.Join(rootDir, scanner.RootMarkerFilename), []byte{})
			}

			book1Path := filepath.Join(rootDir, "nested/vol01.cbz")
			book2Path := filepath.Join(rootDir, "nested/vol02.cbz")
			writeDiskFile(t, book1Path, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>MarkerGuard</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("m1"), method: zip.Store},
			))
			writeDiskFile(t, book2Path, buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>MarkerGuard</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("m2"), method: zip.Store},
			))

			lib, roots := seedLibrary(t, transactor, "MarkerZeroConfirm Lib", nil, []byte(rootDir))
			root := roots[0]

			sc := mustScanner(t, transactor, scanner.Options{})
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
				t.Fatalf("initial scan = (%+v, %v)", res, err)
			}

			if err := os.RemoveAll(filepath.Join(rootDir, "nested")); err != nil {
				t.Fatalf("RemoveAll(nested): %v", err)
			}

			res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			if err != nil {
				t.Fatalf("ScanLibrary: %v", err)
			}
			if res.Complete || res.ApplyRemovals || res.MissingCount != 0 || res.Roots[0].Complete {
				t.Fatalf("expected incomplete scan with ApplyRemovals=false MissingCount=0, got %+v", res)
			}

			assets := listAssetsForRoot(ctx, t, transactor, root.ID)
			if len(assets) != 2 {
				t.Fatalf("expected 2 assets retained, got %d", len(assets))
			}
			for _, asset := range assets {
				if !asset.IsAvailable() || asset.MissingSince != nil {
					t.Fatalf("expected asset %s to remain available, got %+v", asset.RelPathDisplay, asset)
				}
			}
			for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
				if ev.Kind == domain.EventAssetMissing {
					t.Fatalf("expected no asset.missing event, got %+v", ev)
				}
			}
		})
	}
}

func TestMissing_CrossRootMatchDoesNotAuthorizeUnobservedSourceRootRemovals(t *testing.T) {
	t.Parallel()

	t.Run("cross-root match leaves unobserved source root incomplete and emits no missing or move events", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		base := t.TempDir()
		root1Dir := filepath.Join(base, "r1")
		root2Dir := filepath.Join(base, "r2")
		writeDiskFile(t, filepath.Join(root1Dir, scanner.RootMarkerFilename), []byte{})

		bytesA := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>CrossRoot</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("cross-root-a"), method: zip.Store},
		)
		bytesB := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>CrossRoot</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("cross-root-b"), method: zip.Store},
		)
		bytesKeep2 := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>CrossRoot</Series><Number>3</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("cross-root-keep2"), method: zip.Store},
		)

		pathA := filepath.Join(root1Dir, "a.cbz")
		pathB := filepath.Join(root1Dir, "b.cbz")
		writeDiskFile(t, pathA, bytesA)
		writeDiskFile(t, pathB, bytesB)
		writeDiskFile(t, filepath.Join(root2Dir, "keep2.cbz"), bytesKeep2)

		lib, roots := seedLibrary(t, transactor, "CrossRootUnobserved Lib", nil, []byte(root1Dir), []byte(root2Dir))
		r1, r2 := roots[0], roots[1]

		sc := mustScanner(t, transactor, scanner.Options{})
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 3 {
			t.Fatalf("initial scan = (%+v, %v)", res, err)
		}
		origA := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "a.cbz")
		origB := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "b.cbz")

		// Source root loses visibility of both known assets while keeping its marker,
		// and a matching copy of a.cbz appears in root2.
		if err := os.Remove(pathA); err != nil {
			t.Fatalf("Remove(a.cbz): %v", err)
		}
		if err := os.Remove(pathB); err != nil {
			t.Fatalf("Remove(b.cbz): %v", err)
		}
		writeDiskFile(t, filepath.Join(root2Dir, "a_copy.cbz"), bytesA)

		res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil {
			t.Fatalf("ScanLibrary: %v", err)
		}
		if res.Complete || res.ApplyRemovals || res.MissingCount != 0 || res.MovedCount != 0 || res.Roots[0].Complete {
			t.Fatalf("expected incomplete source root with no moves or removals, got %+v", res)
		}

		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		gotA, err := cw.GetAssetByID(ctx, origA.ID)
		if err != nil || gotA.LibraryRootID != r1.ID || gotA.RelPathDisplay != "a.cbz" || !gotA.IsAvailable() || gotA.MissingSince != nil {
			t.Fatalf("expected a.cbz protected at r1, got (%+v, %v)", gotA, err)
		}
		gotB, err := cw.GetAssetByID(ctx, origB.ID)
		if err != nil || gotB.LibraryRootID != r1.ID || gotB.RelPathDisplay != "b.cbz" || !gotB.IsAvailable() || gotB.MissingSince != nil {
			t.Fatalf("expected b.cbz protected at r1, got (%+v, %v)", gotB, err)
		}
		if r2Assets := listAssetsForRoot(ctx, t, transactor, r2.ID); len(r2Assets) != 1 || r2Assets[0].RelPathDisplay != "keep2.cbz" {
			t.Fatalf("expected no assets committed in r2 during incomplete pass, got %+v", r2Assets)
		}
		for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
			if ev.Kind == domain.EventAssetMissing || ev.Kind == domain.EventAssetMoved {
				t.Fatalf("expected no asset.missing or asset.moved event, got %+v", ev)
			}
		}
	})

	t.Run("partial walk with unrelated unreadable subtree still blocks cross-root move and preserves independent writes", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		base := t.TempDir()
		root1Dir := filepath.Join(base, "r1")
		root2Dir := filepath.Join(base, "r2")
		writeDiskFile(t, filepath.Join(root1Dir, scanner.RootMarkerFilename), []byte{})

		bytesA := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PartialCrossRoot</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("partial-cross-root-a"), method: zip.Store},
		)
		bytesB := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PartialCrossRoot</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("partial-cross-root-b"), method: zip.Store},
		)
		bytesKeep2 := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PartialCrossRoot</Series><Number>3</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("partial-cross-root-keep2"), method: zip.Store},
		)
		bytesDeleted2 := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PartialCrossRoot</Series><Number>4</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("partial-cross-root-del2"), method: zip.Store},
		)
		bytesLocked2 := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PartialCrossRoot</Series><Number>5</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("partial-cross-root-locked2"), method: zip.Store},
		)
		bytesNew2 := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>PartialCrossRoot</Series><Number>6</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("partial-cross-root-new2"), method: zip.Store},
		)

		pathA := filepath.Join(root1Dir, "a.cbz")
		pathB := filepath.Join(root1Dir, "b.cbz")
		deleted2Path := filepath.Join(root2Dir, "deleted2.cbz")
		lockedDir := filepath.Join(root2Dir, "locked_dir")
		writeDiskFile(t, pathA, bytesA)
		writeDiskFile(t, pathB, bytesB)
		writeDiskFile(t, filepath.Join(root2Dir, "keep2.cbz"), bytesKeep2)
		writeDiskFile(t, deleted2Path, bytesDeleted2)
		writeDiskFile(t, filepath.Join(lockedDir, "hidden.cbz"), bytesLocked2)

		lib, roots := seedLibrary(t, transactor, "PartialCrossRootUnobserved Lib", nil, []byte(root1Dir), []byte(root2Dir))
		r1, r2 := roots[0], roots[1]

		sc := mustScanner(t, transactor, scanner.Options{})
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 5 {
			t.Fatalf("initial scan = (%+v, %v)", res, err)
		}
		origA := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "a.cbz")
		origB := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "b.cbz")
		origDel2 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "deleted2.cbz")
		origLocked2 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "locked_dir/hidden.cbz")

		// Source root r1 loses visibility of both known assets while keeping its marker;
		// r2 gains a matching copy of a.cbz, an independent new book, a genuine deletion,
		// and an unrelated unreadable subdirectory.
		if err := os.Remove(pathA); err != nil {
			t.Fatalf("Remove(a.cbz): %v", err)
		}
		if err := os.Remove(pathB); err != nil {
			t.Fatalf("Remove(b.cbz): %v", err)
		}
		if err := os.Remove(deleted2Path); err != nil {
			t.Fatalf("Remove(deleted2.cbz): %v", err)
		}
		writeDiskFile(t, filepath.Join(root2Dir, "a_copy.cbz"), bytesA)
		writeDiskFile(t, filepath.Join(root2Dir, "independent_new.cbz"), bytesNew2)

		res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
			ReadDir: func(rawDir []byte) ([]os.DirEntry, error) {
				if string(rawDir) == lockedDir {
					return nil, syscall.EACCES
				}
				return os.ReadDir(string(rawDir))
			},
		})
		if err != nil {
			t.Fatalf("ScanLibrary: %v", err)
		}
		if res.Complete || res.ApplyRemovals || res.MovedCount != 0 || res.IndexedCount != 1 || res.MissingCount != 1 {
			t.Fatalf("unexpected partial cross-root result: %+v", res)
		}
		if res.Roots[0].Complete || res.Roots[1].Complete {
			t.Fatalf("expected both roots Complete=false, got (%v, %v)", res.Roots[0].Complete, res.Roots[1].Complete)
		}
		if len(res.IncompletePrefixes) != 1 ||
			res.IncompletePrefixes[0].LibraryRootID != r2.ID ||
			res.IncompletePrefixes[0].RelPath.Display != "locked_dir" {
			t.Fatalf("IncompletePrefixes = %+v, want [(%s, locked_dir)]", res.IncompletePrefixes, r2.ID)
		}

		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		gotA, err := cw.GetAssetByID(ctx, origA.ID)
		if err != nil || gotA.LibraryRootID != r1.ID || gotA.RelPathDisplay != "a.cbz" || !gotA.IsAvailable() || gotA.MissingSince != nil {
			t.Fatalf("expected a.cbz protected at r1, got (%+v, %v)", gotA, err)
		}
		gotB, err := cw.GetAssetByID(ctx, origB.ID)
		if err != nil || gotB.LibraryRootID != r1.ID || gotB.RelPathDisplay != "b.cbz" || !gotB.IsAvailable() || gotB.MissingSince != nil {
			t.Fatalf("expected b.cbz protected at r1, got (%+v, %v)", gotB, err)
		}
		gotLocked2, err := cw.GetAssetByID(ctx, origLocked2.ID)
		if err != nil || !gotLocked2.IsAvailable() || gotLocked2.MissingSince != nil {
			t.Fatalf("expected r2 locked_dir/hidden.cbz protected, got (%+v, %v)", gotLocked2, err)
		}
		gotDel2, err := cw.GetAssetByID(ctx, origDel2.ID)
		if err != nil || !gotDel2.IsMissing() {
			t.Fatalf("expected r2 deleted2.cbz marked missing, got (%+v, %v)", gotDel2, err)
		}

		r2ByPath := make(map[string]domain.MediaAsset)
		for _, a := range listAssetsForRoot(ctx, t, transactor, r2.ID) {
			r2ByPath[a.RelPathDisplay] = a
		}
		if len(r2ByPath) != 4 {
			t.Fatalf("r2 assets = %d, want 4 (keep2 + locked_dir/hidden + deleted2 + independent_new)", len(r2ByPath))
		}
		if _, leakedCopy := r2ByPath["a_copy.cbz"]; leakedCopy {
			t.Fatalf("unexpected a_copy.cbz committed in r2 while source root guarded: %+v", r2ByPath)
		}
		if newAsset, ok := r2ByPath["independent_new.cbz"]; !ok || !newAsset.IsAvailable() {
			t.Fatalf("expected independent_new.cbz persisted in r2, got (%+v, %v)", newAsset, ok)
		}

		var r2DelMissingCount int
		for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
			if ev.Kind == domain.EventAssetMoved {
				t.Fatalf("unexpected asset.moved event: %+v", ev)
			}
			if ev.Kind == domain.EventAssetMissing {
				if ev.AggregateID == origA.ID || ev.AggregateID == origB.ID {
					t.Fatalf("unexpected asset.missing event for guarded r1 asset: %+v", ev)
				}
				if ev.AggregateID == origDel2.ID {
					r2DelMissingCount++
				}
			}
		}
		if r2DelMissingCount != 1 {
			t.Fatalf("expected 1 asset.missing event for deleted2.cbz, got %d", r2DelMissingCount)
		}
	})

	t.Run("same-root rename with sibling deletion authorizes removal", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rootDir := filepath.Join(t.TempDir(), "root")
		bytesA := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>SameRootRename</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("same-root-a"), method: zip.Store},
		)
		bytesB := buildDeterministicZip(t, "",
			zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>SameRootRename</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
			zipEntry{name: "001.jpg", data: []byte("same-root-b"), method: zip.Store},
		)

		pathA := filepath.Join(rootDir, "a.cbz")
		pathB := filepath.Join(rootDir, "b.cbz")
		writeDiskFile(t, pathA, bytesA)
		writeDiskFile(t, pathB, bytesB)

		lib, roots := seedLibrary(t, transactor, "SameRootRenameDelete Lib", nil, []byte(rootDir))
		root := roots[0]

		sc := mustScanner(t, transactor, scanner.Options{})
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
			t.Fatalf("initial scan = (%+v, %v)", res, err)
		}
		origA := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "a.cbz")
		origB := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "b.cbz")

		mustRenameDiskFile(t, pathA, filepath.Join(rootDir, "a_renamed.cbz"))
		if err := os.Remove(pathB); err != nil {
			t.Fatalf("Remove(b.cbz): %v", err)
		}

		res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil {
			t.Fatalf("ScanLibrary: %v", err)
		}
		if !res.Complete || !res.ApplyRemovals || res.MovedCount != 1 || res.MissingCount != 1 {
			t.Fatalf("expected Complete=true ApplyRemovals=true MovedCount=1 MissingCount=1, got %+v", res)
		}

		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		gotA, err := cw.GetAssetByID(ctx, origA.ID)
		if err != nil || gotA.RelPathDisplay != "a_renamed.cbz" || !gotA.IsAvailable() {
			t.Fatalf("expected a.cbz moved to a_renamed.cbz, got (%+v, %v)", gotA, err)
		}
		gotB, err := cw.GetAssetByID(ctx, origB.ID)
		if err != nil || !gotB.IsMissing() {
			t.Fatalf("expected b.cbz marked missing, got (%+v, %v)", gotB, err)
		}
	})
}

func TestMissing_SkippedBrokenFileLinkDoesNotAuthorizeUnseenSiblingRemoval(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	rootDir := filepath.Join(base, "root")
	extDir := filepath.Join(base, "ext")
	writeDiskFile(t, filepath.Join(rootDir, "readme.txt"), []byte("keeps root online"))

	targetPath := filepath.Join(extDir, "target.cbz")
	linkPath := filepath.Join(rootDir, "dangling.cbz")
	siblingPath := filepath.Join(rootDir, "sibling.cbz")
	writeDiskFile(t, targetPath, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>DanglingFile</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("linked-file"), method: zip.Store},
	))
	mustSymlink(t, targetPath, linkPath)
	writeDiskFile(t, siblingPath, buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>DanglingFile</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("sibling-file"), method: zip.Store},
	))

	lib, roots := seedLibrary(t, transactor, "SkippedBrokenFileLink Lib", nil, []byte(rootDir))
	root := roots[0]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}
	origLink := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "dangling.cbz")
	origSibling := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "sibling.cbz")

	// Break the file symlink (skipped without failing walk) and hide/remove the sibling.
	if err := os.Remove(targetPath); err != nil {
		t.Fatalf("Remove(target.cbz): %v", err)
	}
	if err := os.Remove(siblingPath); err != nil {
		t.Fatalf("Remove(sibling.cbz): %v", err)
	}

	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("ScanLibrary: %v", err)
	}
	if res.Complete || res.ApplyRemovals || res.MissingCount != 0 || res.Roots[0].Complete {
		t.Fatalf("expected incomplete scan with ApplyRemovals=false MissingCount=0, got %+v", res)
	}
	if !slices.ContainsFunc(res.Roots[0].Skipped, func(s scanner.SkippedEntry) bool {
		return s.RelPath.Display == "dangling.cbz" && s.Reason == scanner.SkipReasonBrokenSymlink
	}) {
		t.Fatalf("expected dangling.cbz recorded as broken_symlink skip, got %+v", res.Roots[0].Skipped)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	for _, orig := range []domain.MediaAsset{origLink, origSibling} {
		got, err := cw.GetAssetByID(ctx, orig.ID)
		if err != nil || !got.IsAvailable() || got.MissingSince != nil {
			t.Fatalf("expected asset %s to remain available, got (%+v, %v)", orig.RelPathDisplay, got, err)
		}
	}
	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMissing {
			t.Fatalf("expected no asset.missing event, got %+v", ev)
		}
	}
}

func TestMissing_SameRootRestoreAuthorizesSiblingRemoval(t *testing.T) {
	t.Parallel()

	for _, historical := range []bool{false, true} {
		name := "current digest reappearance"
		if historical {
			name = "historical digest reappearance"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, transactor := setupIndexerTestDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			rootDir := filepath.Join(t.TempDir(), "root")
			v1Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>RestoreAuthorizes</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("restore-v1"), method: zip.Store},
			)
			v2Bytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>RestoreAuthorizes</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("restore-v2"), method: zip.Store},
				zipEntry{name: "002.jpg", data: []byte("restore-v2-p2"), method: zip.Store},
			)
			siblingBytes := buildDeterministicZip(t, "",
				zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>RestoreAuthorizes</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
				zipEntry{name: "001.jpg", data: []byte("restore-sibling"), method: zip.Store},
			)

			pathA := filepath.Join(rootDir, "a.cbz")
			pathB := filepath.Join(rootDir, "b.cbz")
			writeDiskFile(t, pathA, v1Bytes)
			writeDiskFile(t, pathB, siblingBytes)

			lib, roots := seedLibrary(t, transactor, "RestoreAuthorizes Lib", nil, []byte(rootDir))
			root := roots[0]

			t0 := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
			clock := newFakeClock(t0)
			sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
				t.Fatalf("initial scan = (%+v, %v)", res, err)
			}
			origA := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "a.cbz")
			origB := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "b.cbz")

			if historical {
				clock.Advance(time.Minute)
				writeDiskFile(t, pathA, v2Bytes)
				if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.ModifiedCount != 1 {
					t.Fatalf("modify scan = (%+v, %v)", res, err)
				}
			}

			// Mark a.cbz missing while b.cbz keeps the root confirmed.
			clock.Advance(time.Hour)
			if err := os.Remove(pathA); err != nil {
				t.Fatalf("Remove(a.cbz): %v", err)
			}
			if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.MissingCount != 1 {
				t.Fatalf("mark a missing scan = (%+v, %v)", res, err)
			}

			// Now a.cbz reappears at its own path (only observed known asset in root) while b.cbz is deleted.
			clock.Advance(time.Hour)
			writeDiskFile(t, pathA, v1Bytes)
			if err := os.Remove(pathB); err != nil {
				t.Fatalf("Remove(b.cbz): %v", err)
			}

			res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
			if err != nil {
				t.Fatalf("restore+delete scan: %v", err)
			}
			if !res.Complete || !res.ApplyRemovals || res.RestoredCount != 1 || res.MissingCount != 1 {
				t.Fatalf("expected Complete=true ApplyRemovals=true RestoredCount=1 MissingCount=1, got %+v", res)
			}

			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			gotA, err := cw.GetAssetByID(ctx, origA.ID)
			if err != nil || !gotA.IsAvailable() || gotA.MissingSince != nil || gotA.RetiredAt != nil {
				t.Fatalf("expected a.cbz restored and available, got (%+v, %v)", gotA, err)
			}
			gotB, err := cw.GetAssetByID(ctx, origB.ID)
			if err != nil || !gotB.IsMissing() || gotB.IsAvailable() {
				t.Fatalf("expected b.cbz marked missing, got (%+v, %v)", gotB, err)
			}

			events := loadOutboxEventsDetailed(ctx, t, db)
			var restoredA, missingB int
			for _, ev := range events {
				if ev.Kind == domain.EventAssetRestored && ev.AggregateID == origA.ID {
					restoredA++
				}
				if ev.Kind == domain.EventAssetMissing && ev.AggregateID == origB.ID {
					missingB++
				}
			}
			if restoredA != 1 || missingB != 1 {
				t.Fatalf("expected 1 asset.restored for a.cbz and 1 asset.missing for b.cbz, got restored=%d missing=%d (events=%+v)",
					restoredA, missingB, events)
			}
		})
	}
}

func TestMissing_BrokenDirectorySymlinkScopesSubtreeAndReconcilesSiblings(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	rootDir := filepath.Join(base, "root")
	extDir := filepath.Join(base, "external-series")

	keepBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Keep</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep-book"), method: zip.Store},
	)
	linkedBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Linked</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("linked-book"), method: zip.Store},
	)
	deletedBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Keep</Series><Number>2</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("deleted-outside"), method: zip.Store},
	)
	newBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>Keep</Series><Number>3</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("new-outside"), method: zip.Store},
	)

	writeDiskFile(t, filepath.Join(rootDir, "keep.cbz"), keepBytes)
	deletedPath := filepath.Join(rootDir, "deleted.cbz")
	writeDiskFile(t, deletedPath, deletedBytes)
	writeDiskFile(t, filepath.Join(extDir, "vol01.cbz"), linkedBytes)
	mustSymlink(t, extDir, filepath.Join(rootDir, "series_link"))

	lib, roots := seedLibrary(t, transactor, "ScopedBrokenDirLink Lib", nil, []byte(rootDir))
	root := roots[0]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 3 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}
	origLinked := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "series_link/vol01.cbz")
	origDeleted := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "deleted.cbz")

	// Break the directory symlink target, delete deleted.cbz, add new.cbz, and add a copy of linkedBytes.
	if err := os.RemoveAll(extDir); err != nil {
		t.Fatalf("RemoveAll(extDir): %v", err)
	}
	if err := os.Remove(deletedPath); err != nil {
		t.Fatalf("Remove(deleted.cbz): %v", err)
	}
	writeDiskFile(t, filepath.Join(rootDir, "new.cbz"), newBytes)
	writeDiskFile(t, filepath.Join(rootDir, "copy_of_linked.cbz"), linkedBytes)

	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("ScanLibrary: %v", err)
	}
	if res.Complete || !res.ApplyRemovals || res.IndexedCount != 2 || res.MovedCount != 0 || res.MissingCount != 1 {
		t.Fatalf("unexpected scoped broken-link scan result: %+v", res)
	}
	if len(res.IncompletePrefixes) != 1 || res.IncompletePrefixes[0].RelPath.Display != "series_link" {
		t.Fatalf("IncompletePrefixes = %+v, want [series_link]", res.IncompletePrefixes)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotLinked, err := cw.GetAssetByID(ctx, origLinked.ID)
	if err != nil || !gotLinked.IsAvailable() || gotLinked.MissingSince != nil {
		t.Fatalf("expected series_link/vol01.cbz active, got (%+v, %v)", gotLinked, err)
	}
	gotDeleted, err := cw.GetAssetByID(ctx, origDeleted.ID)
	if err != nil || !gotDeleted.IsMissing() {
		t.Fatalf("expected deleted.cbz marked missing, got (%+v, %v)", gotDeleted, err)
	}

	copyAsset := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "copy_of_linked.cbz")
	if copyAsset.ID == origLinked.ID {
		t.Fatalf("expected copy_of_linked.cbz indexed as distinct asset from %s", origLinked.ID)
	}
	_ = findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "new.cbz")

	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMoved {
			t.Fatalf("unexpected asset.moved event: %+v", ev)
		}
		if ev.Kind == domain.EventAssetMissing && ev.AggregateID == origLinked.ID {
			t.Fatalf("unexpected asset.missing event for protected linked asset: %+v", ev)
		}
	}
}

func TestMissing_BrokenDirectorySymlinkProtectsMissingAndExpiredAssets(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	rootDir := filepath.Join(base, "root")
	extDir := filepath.Join(base, "external-series")

	keepBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>KeepMissingTest</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("keep-book"), method: zip.Store},
	)
	linkedBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>LinkedMissingTest</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("linked-missing-book"), method: zip.Store},
	)

	writeDiskFile(t, filepath.Join(rootDir, "keep.cbz"), keepBytes)
	linkedTargetFile := filepath.Join(extDir, "vol01.cbz")
	writeDiskFile(t, linkedTargetFile, linkedBytes)
	mustSymlink(t, extDir, filepath.Join(rootDir, "series_link"))

	lib, roots := seedLibrary(t, transactor, "BrokenLinkMissing Lib", nil, []byte(rootDir))
	root := roots[0]

	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}
	origLinked := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "series_link/vol01.cbz")

	// Mark series_link/vol01.cbz missing while extDir still exists.
	clock.Advance(time.Hour)
	if err := os.Remove(linkedTargetFile); err != nil {
		t.Fatalf("Remove(linkedTargetFile): %v", err)
	}
	if resMiss, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !resMiss.Complete || resMiss.MissingCount != 1 {
		t.Fatalf("missing scan = (%+v, %v)", resMiss, err)
	}

	// Advance past the 7-day grace period, break series_link, and add an identical copy elsewhere.
	clock.Advance(8 * 24 * time.Hour)
	if err := os.RemoveAll(extDir); err != nil {
		t.Fatalf("RemoveAll(extDir): %v", err)
	}
	writeDiskFile(t, filepath.Join(rootDir, "copy_of_vol01.cbz"), linkedBytes)

	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("ScanLibrary after grace + broken link: %v", err)
	}
	if res.Complete || !res.ApplyRemovals || res.RetiredCount != 0 || res.MovedCount != 0 || res.IndexedCount != 1 {
		t.Fatalf("unexpected broken-link missing-protection result: %+v", res)
	}
	if len(res.IncompletePrefixes) != 1 ||
		res.IncompletePrefixes[0].RelPath.Display != "series_link" ||
		res.IncompletePrefixes[0].Reason != scanner.SkipReasonBrokenSymlink {
		t.Fatalf("IncompletePrefixes = %+v, want [series_link broken_symlink]", res.IncompletePrefixes)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotLinked, err := cw.GetAssetByID(ctx, origLinked.ID)
	if err != nil || gotLinked.MissingSince == nil || gotLinked.RetiredAt != nil || gotLinked.RelPathDisplay != "series_link/vol01.cbz" {
		t.Fatalf("expected series_link/vol01.cbz to stay missing (unretired, unmoved), got (%+v, %v)", gotLinked, err)
	}
	copyAsset := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "copy_of_vol01.cbz")
	if copyAsset.ID == origLinked.ID || !copyAsset.IsAvailable() {
		t.Fatalf("expected copy_of_vol01.cbz indexed as distinct active asset, got %+v (orig=%s)", copyAsset, origLinked.ID)
	}

	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMoved || ev.Kind == domain.EventAssetRestored {
			t.Fatalf("unexpected move/restore event for protected missing asset: %+v", ev)
		}
	}
}

func TestMissing_LoopingDirectorySymlinkProtectsActiveAssetAndKeepsCopySeparate(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	base := t.TempDir()
	rootDir := filepath.Join(base, "root")
	extDir := filepath.Join(base, "external-series")

	keepBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>LoopKeep</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("loop-keep"), method: zip.Store},
	)
	linkedBytes := buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>LoopLinked</Series><Number>1</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte("loop-linked"), method: zip.Store},
	)

	writeDiskFile(t, filepath.Join(rootDir, "keep.cbz"), keepBytes)
	writeDiskFile(t, filepath.Join(extDir, "vol01.cbz"), linkedBytes)
	seriesLink := filepath.Join(rootDir, "series_link")
	mustSymlink(t, extDir, seriesLink)

	lib, roots := seedLibrary(t, transactor, "LoopDirLink Lib", nil, []byte(rootDir))
	root := roots[0]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}
	origLinked := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "series_link/vol01.cbz")

	// Replace series_link with an ELOOP cycle and place a matching copy outside it.
	if err := os.Remove(seriesLink); err != nil {
		t.Fatalf("Remove(seriesLink): %v", err)
	}
	loopB := filepath.Join(extDir, "loop_b")
	mustSymlink(t, loopB, seriesLink)
	mustSymlink(t, seriesLink, loopB)
	writeDiskFile(t, filepath.Join(rootDir, "copy_of_vol01.cbz"), linkedBytes)

	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("ScanLibrary with ELOOP dir link: %v", err)
	}
	if res.Complete || !res.ApplyRemovals || res.IndexedCount != 1 || res.MovedCount != 0 || res.MissingCount != 0 {
		t.Fatalf("unexpected ELOOP scan result: %+v", res)
	}
	if len(res.IncompletePrefixes) != 1 ||
		res.IncompletePrefixes[0].RelPath.Display != "series_link" ||
		res.IncompletePrefixes[0].Reason != scanner.SkipReasonSymlinkCycle {
		t.Fatalf("IncompletePrefixes = %+v, want [series_link symlink_cycle]", res.IncompletePrefixes)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotLinked, err := cw.GetAssetByID(ctx, origLinked.ID)
	if err != nil || !gotLinked.IsAvailable() || gotLinked.MissingSince != nil || gotLinked.RelPathDisplay != "series_link/vol01.cbz" {
		t.Fatalf("expected series_link/vol01.cbz active at original path, got (%+v, %v)", gotLinked, err)
	}
	copyAsset := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, root.ID), "copy_of_vol01.cbz")
	if copyAsset.ID == origLinked.ID {
		t.Fatalf("expected copy_of_vol01.cbz indexed as distinct asset from %s", origLinked.ID)
	}

	for _, ev := range loadOutboxEventsDetailed(ctx, t, db) {
		if ev.Kind == domain.EventAssetMoved || ev.Kind == domain.EventAssetMissing {
			t.Fatalf("unexpected move/missing event for ELOOP-protected asset: %+v", ev)
		}
	}
}

func TestMissing_DirectoryDepthProtectsAssetsAndRecovers(t *testing.T) {
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	rootDir := t.TempDir()
	activeBytes := buildDeterministicZip(t, "", zipEntry{name: "001.jpg", data: []byte("active depth"), method: zip.Store})
	missingBytes := buildDeterministicZip(t, "", zipEntry{name: "001.jpg", data: []byte("missing depth"), method: zip.Store})
	keepBytes := buildDeterministicZip(t, "", zipEntry{name: "001.jpg", data: []byte("healthy depth"), method: zip.Store})
	deletedBytes := buildDeterministicZip(t, "", zipEntry{name: "001.jpg", data: []byte("deleted depth"), method: zip.Store})
	writeDiskFile(t, filepath.Join(rootDir, "active.cbz"), activeBytes)
	writeDiskFile(t, filepath.Join(rootDir, "missing.cbz"), missingBytes)
	writeDiskFile(t, filepath.Join(rootDir, "keep.cbz"), keepBytes)
	writeDiskFile(t, filepath.Join(rootDir, "deleted.cbz"), deletedBytes)
	lib, roots := seedLibrary(t, transactor, "Directory depth protection", nil, []byte(rootDir))
	clock := newFakeClock(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 4 {
		t.Fatalf("initial scan: %+v, %v", res, err)
	}
	assets := listAssetsForRoot(ctx, t, transactor, roots[0].ID)
	active := findAssetByRelPath(t, assets, "active.cbz")
	missing := findAssetByRelPath(t, assets, "missing.cbz")
	deleted := findAssetByRelPath(t, assets, "deleted.cbz")
	if err := os.Remove(filepath.Join(rootDir, "missing.cbz")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.MissingCount != 1 {
		t.Fatalf("mark missing: %+v, %v", res, err)
	}

	// Seed paths that an older version could have indexed beyond the new limit.
	excluded := depthFixture(t, rootDir, 129)
	for _, item := range []struct{ assetID, name string }{{active.ID, "active.cbz"}, {missing.ID, "missing.cbz"}} {
		rel, err := filepath.Rel(rootDir, filepath.Join(excluded, item.name))
		if err != nil {
			t.Fatal(err)
		}
		rel = filepath.ToSlash(rel)
		if _, err := db.Exec(ctx, `UPDATE media_assets SET rel_path_bytes=$1, rel_path_display=$2, rel_path_match=$2 WHERE id=$3`, []byte(rel), rel, item.assetID); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Rename(filepath.Join(rootDir, "active.cbz"), filepath.Join(excluded, "active.cbz")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(rootDir, "deleted.cbz")); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(rootDir, "copy.cbz"), missingBytes)
	writeDiskFile(t, filepath.Join(rootDir, "copy-active.cbz"), activeBytes)
	clock.Advance(8 * 24 * time.Hour)
	before := snapshotTree(t, rootDir)
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || res.Complete || !res.ApplyRemovals || res.MissingCount != 1 || res.RetiredCount != 0 || res.MovedCount != 0 || len(res.IncompletePrefixes) != 1 || res.IncompletePrefixes[0].Reason != scanner.SkipReasonDepthLimit {
		t.Fatalf("protected scan: %+v, %v", res, err)
	}
	assertTreeUnchanged(t, "depth tree", rootDir, before)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotActive, err := cw.GetAssetByID(ctx, active.ID)
	if err != nil || !gotActive.IsAvailable() {
		t.Fatalf("active protection: %+v, %v", gotActive, err)
	}
	gotMissing, err := cw.GetAssetByID(ctx, missing.ID)
	if err != nil || gotMissing.MissingSince == nil || gotMissing.RetiredAt != nil {
		t.Fatalf("missing protection: %+v, %v", gotMissing, err)
	}
	gotDeleted, err := cw.GetAssetByID(ctx, deleted.ID)
	if err != nil || !gotDeleted.IsMissing() {
		t.Fatalf("healthy sibling: %+v, %v", gotDeleted, err)
	}
	copyAsset := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, roots[0].ID), "copy.cbz")
	if copyAsset.ID == missing.ID {
		t.Fatal("protected missing asset reassigned to copy")
	}
	activeCopy := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, roots[0].ID), "copy-active.cbz")
	if activeCopy.ID == active.ID {
		t.Fatal("protected active asset reassigned to copy")
	}

	// Bring content back into range; the scanner can reconcile it again.
	if err := os.Rename(filepath.Join(excluded, "active.cbz"), filepath.Join(rootDir, "returned.cbz")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(excluded); err != nil {
		t.Fatal(err)
	}
	res, err = sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || !res.Complete || res.MovedCount != 1 {
		t.Fatalf("recovery scan: %+v, %v", res, err)
	}
	gotActive, err = cw.GetAssetByID(ctx, active.ID)
	if err != nil || !gotActive.IsAvailable() || gotActive.RelPathDisplay != "returned.cbz" {
		t.Fatalf("recovered asset: %+v, %v", gotActive, err)
	}
}

func makeMissingTestCBZ(t *testing.T, series, num, payload string) []byte {
	t.Helper()
	return buildDeterministicZip(t, "",
		zipEntry{name: "ComicInfo.xml", data: []byte(`<ComicInfo><Series>` + series + `</Series><Number>` + num + `</Number></ComicInfo>`), method: zip.Deflate},
		zipEntry{name: "001.jpg", data: []byte(payload), method: zip.Store},
	)
}

func makeMissingTestMinimalPDF() []byte {
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	objs := []string{
		"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
		"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
		"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] >>\nendobj\n",
	}
	offsets := make([]int, len(objs))
	for i, o := range objs {
		offsets[i] = b.Len()
		b.WriteString(o)
	}
	xref := b.Len()
	b.WriteString("xref\n0 4\n0000000000 65535 f \n")
	for _, off := range offsets {
		line := []byte("0000000000 00000 n \n")
		for j := 9; j >= 0 && off > 0; j-- {
			line[j] = byte('0' + off%10)
			off /= 10
		}
		b.Write(line)
	}
	b.WriteString("trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n")
	b.WriteString(strings.TrimSpace(string(intToBytes(xref))))
	b.WriteString("\n%%EOF\n")
	return b.Bytes()
}

func intToBytes(n int) []byte {
	if n == 0 {
		return []byte{'0'}
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return buf[i:]
}

type stalledReadAtFile struct {
	*os.File
	stall *atomic.Bool
	delay time.Duration
}

func (f *stalledReadAtFile) ReadAt(p []byte, off int64) (int, error) {
	if f.stall.Load() {
		time.Sleep(f.delay)
	}
	return f.File.ReadAt(p, off)
}

func TestMissing_GuardedRootIsolationConfirmationAndStaleRejection(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)

	old1Bytes := makeMissingTestCBZ(t, "Guarded", "1", "old1-payload")
	old2Bytes := makeMissingTestCBZ(t, "Guarded", "2", "old2-payload-longer")
	moveFromR1Bytes := makeMissingTestCBZ(t, "GuardedMove", "1", "from-r1-to-r2")
	keep2Bytes := makeMissingTestCBZ(t, "Healthy", "1", "keep2-payload")
	moveToR1Bytes := makeMissingTestCBZ(t, "HealthyMove", "1", "from-r2-to-r1")
	del2Bytes := makeMissingTestCBZ(t, "Healthy", "2", "del2-payload")
	newR1Bytes := makeMissingTestCBZ(t, "WrongMount", "1", "unverified-new-in-r1")
	newR2aBytes := makeMissingTestCBZ(t, "Healthy", "3", "healthy-new-a")
	newR2bBytes := makeMissingTestCBZ(t, "Healthy", "4", "healthy-new-b")

	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), old1Bytes)
	writeDiskFile(t, filepath.Join(r1Dir, "old2.cbz"), old2Bytes)
	writeDiskFile(t, filepath.Join(r1Dir, "move_out.cbz"), moveFromR1Bytes)
	writeDiskFile(t, filepath.Join(r2Dir, "keep2.cbz"), keep2Bytes)
	writeDiskFile(t, filepath.Join(r2Dir, "move_in.cbz"), moveToR1Bytes)
	writeDiskFile(t, filepath.Join(r2Dir, "del2.cbz"), del2Bytes)

	lib, roots := seedLibrary(t, transactor, "Guarded Isolation Lib", nil, []byte(r1Dir), []byte(r2Dir))
	r1, r2 := roots[0], roots[1]

	t0 := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	sc := mustScanner(t, transactor, scanner.Options{Now: clock.Now})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 6 {
		t.Fatalf("baseline scan = (%+v, %v)", res, err)
	}
	r1Before := listAssetsForRoot(ctx, t, transactor, r1.ID)
	r2Before := listAssetsForRoot(ctx, t, transactor, r2.ID)
	origOld1 := findAssetByRelPath(t, r1Before, "old1.cbz")
	origOld2 := findAssetByRelPath(t, r1Before, "old2.cbz")
	origMoveOut := findAssetByRelPath(t, r1Before, "move_out.cbz")
	origMoveIn := findAssetByRelPath(t, r2Before, "move_in.cbz")
	origDel2 := findAssetByRelPath(t, r2Before, "del2.cbz")

	// Mark old2 missing and let grace elapse so the later guarded snapshot includes both mark_missing and retire_missing.
	clock.Advance(time.Hour)
	if err := os.Remove(filepath.Join(r1Dir, "old2.cbz")); err != nil {
		t.Fatal(err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.MissingCount != 1 {
		t.Fatalf("mark old2 missing = (%+v, %v)", res, err)
	}

	// Replace remaining active files in r1, cross-root move in BOTH directions, add ambiguous new file in r1, mutate healthy r2.
	clock.Advance(8 * 24 * time.Hour)
	if err := os.Remove(filepath.Join(r1Dir, "old1.cbz")); err != nil {
		t.Fatal(err)
	}
	mustRenameDiskFile(t, filepath.Join(r1Dir, "move_out.cbz"), filepath.Join(r2Dir, "moved_from_r1.cbz"))
	mustRenameDiskFile(t, filepath.Join(r2Dir, "move_in.cbz"), filepath.Join(r1Dir, "moved_from_r2.cbz"))
	writeDiskFile(t, filepath.Join(r1Dir, "wrong_mount_new.cbz"), newR1Bytes)
	if err := os.Remove(filepath.Join(r2Dir, "del2.cbz")); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(r2Dir, "healthy_new_a.cbz"), newR2aBytes)

	// Repeated guarded passes with blank marker: r2 progresses every pass; r1 stays fully isolated.
	res1, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("guarded pass 1: %v", err)
	}
	if res1.Complete || res1.ApplyRemovals || res1.MovedCount != 0 || res1.IndexedCount != 1 || res1.MissingCount != 1 || res1.RetiredCount != 0 {
		t.Fatalf("guarded pass 1 unexpected result: %+v", res1)
	}
	if len(res1.GuardedRoots) != 1 || res1.GuardedRoots[0].LibraryRootID != r1.ID ||
		res1.GuardedRoots[0].MarkerStatus != scanner.MarkerStatusBlank ||
		res1.GuardedRoots[0].ProposedRemovalCount != 2 {
		t.Fatalf("guarded pass 1 diagnostics = %+v", res1.GuardedRoots)
	}
	token := res1.GuardedRoots[0].ConfirmationToken
	digest := res1.GuardedRoots[0].ConfirmationDigest

	writeDiskFile(t, filepath.Join(r2Dir, "healthy_new_b.cbz"), newR2bBytes)
	res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("guarded pass 2: %v", err)
	}
	if res2.Complete || res2.ApplyRemovals || res2.MovedCount != 0 || res2.IndexedCount != 1 || res2.MissingCount != 0 {
		t.Fatalf("guarded pass 2 unexpected result: %+v", res2)
	}
	if len(res2.GuardedRoots) != 1 || res2.GuardedRoots[0].ConfirmationToken != token {
		t.Fatalf("guarded pass 2 token drifted: got %+v want %q", res2.GuardedRoots, token)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	for _, tc := range []struct {
		id   string
		root string
		rel  string
		miss bool
	}{
		{origOld1.ID, r1.ID, "old1.cbz", false},
		{origOld2.ID, r1.ID, "old2.cbz", true},
		{origMoveOut.ID, r1.ID, "move_out.cbz", false},
		{origMoveIn.ID, r2.ID, "move_in.cbz", false},
		{origDel2.ID, r2.ID, "del2.cbz", true},
	} {
		got, err := cw.GetAssetByID(ctx, tc.id)
		if err != nil || got.LibraryRootID != tc.root || got.RelPathDisplay != tc.rel || got.IsMissing() != tc.miss || got.RetiredAt != nil {
			t.Fatalf("asset %s state = (%+v, %v), want root=%s rel=%s missing=%v unretired", tc.id, got, err, tc.root, tc.rel, tc.miss)
		}
	}
	if gotR1 := listAssetsForRoot(ctx, t, transactor, r1.ID); len(gotR1) != 3 {
		t.Fatalf("r1 must not index new candidates while guarded: got %d (%+v)", len(gotR1), gotR1)
	}
	if gotR2 := listAssetsForRoot(ctx, t, transactor, r2.ID); len(gotR2) != 5 {
		t.Fatalf("r2 must have keep2+move_in+del2+healthy_new_a+healthy_new_b: got %d", len(gotR2))
	}

	// Refuse wrong root ID, stale digest, ordinary text, oversized, and symlink markers.
	refusals := []struct {
		name       string
		write      func()
		wantStatus string
	}{
		{name: "ordinary text", write: func() { writeDiskFile(t, marker1, []byte("empty root")) }, wantStatus: scanner.MarkerStatusOrdinary},
		{name: "wrong root copied marker", write: func() {
			writeDiskFile(t, marker1, []byte(scanner.RemovalConfirmationVersion+" "+r2.ID+" "+digest+"\n"))
		}, wantStatus: scanner.MarkerStatusWrongRoot},
		{name: "stale digest", write: func() {
			writeDiskFile(t, marker1, []byte(scanner.RemovalConfirmationVersion+" "+r1.ID+" "+strings.Repeat("0", 64)+"\n"))
		}, wantStatus: scanner.MarkerStatusStaleDigest},
		{name: "oversized", write: func() {
			writeDiskFile(t, marker1, append([]byte(token+" "), bytes.Repeat([]byte("z"), 4096)...))
		}, wantStatus: scanner.MarkerStatusOversized},
		{name: "symlink to exact token", write: func() {
			target := filepath.Join(base, "real-token")
			writeDiskFile(t, target, []byte(token+"\n"))
			if err := os.Remove(marker1); err != nil {
				t.Fatal(err)
			}
			mustSymlink(t, target, marker1)
		}, wantStatus: scanner.MarkerStatusSymlink},
	}
	for _, tc := range refusals {
		tc.write()
		resRef, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil {
			t.Fatalf("%s scan error: %v", tc.name, err)
		}
		if resRef.ApplyRemovals || resRef.MissingCount != 0 || resRef.RetiredCount != 0 || resRef.MovedCount != 0 || resRef.IndexedCount != 0 {
			t.Fatalf("%s unexpectedly applied writes: %+v", tc.name, resRef)
		}
		if len(resRef.GuardedRoots) != 1 || resRef.GuardedRoots[0].MarkerStatus != tc.wantStatus {
			t.Fatalf("%s marker_status = %+v, want %q", tc.name, resRef.GuardedRoots, tc.wantStatus)
		}
	}

	// Exact valid regular marker authorizes soft-missing + retirement, moves touching r1, and new indexing in r1 without mutating marker.
	if err := os.Remove(marker1); err != nil {
		t.Fatal(err)
	}
	markerPayload := []byte(token + "\n")
	writeDiskFile(t, marker1, markerPayload)
	beforeMarkerStat, err := os.Stat(marker1)
	if err != nil {
		t.Fatal(err)
	}

	resConf, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("confirmed scan: %v", err)
	}
	if !resConf.Complete || !resConf.ApplyRemovals || len(resConf.GuardedRoots) != 0 ||
		resConf.MissingCount != 1 || resConf.RetiredCount != 1 || resConf.MovedCount != 2 || resConf.IndexedCount != 1 {
		t.Fatalf("unexpected confirmed scan result: %+v", resConf)
	}
	if len(resConf.ConfirmedRoots) != 1 || resConf.ConfirmedRoots[0].LibraryRootID != r1.ID ||
		resConf.ConfirmedRoots[0].MarkedMissingCount != 1 || resConf.ConfirmedRoots[0].RetiredCount != 1 {
		t.Fatalf("unexpected ConfirmedRoots: %+v", resConf.ConfirmedRoots)
	}
	afterMarkerBytes, err := os.ReadFile(marker1)
	if err != nil {
		t.Fatal(err)
	}
	afterMarkerStat, err := os.Stat(marker1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterMarkerBytes, markerPayload) || !afterMarkerStat.ModTime().Equal(beforeMarkerStat.ModTime()) || afterMarkerStat.Mode() != beforeMarkerStat.Mode() {
		t.Fatal("confirmation marker was modified on disk")
	}

	gotOld1, _ := cw.GetAssetByID(ctx, origOld1.ID)
	gotOld2, _ := cw.GetAssetByID(ctx, origOld2.ID)
	gotMoveOut, _ := cw.GetAssetByID(ctx, origMoveOut.ID)
	gotMoveIn, _ := cw.GetAssetByID(ctx, origMoveIn.ID)
	if !gotOld1.IsMissing() || gotOld1.RetiredAt != nil {
		t.Fatalf("old1 should be soft-missing (unretired): %+v", gotOld1)
	}
	if gotOld2.MissingSince == nil || gotOld2.RetiredAt == nil {
		t.Fatalf("old2 should be retired: %+v", gotOld2)
	}
	if gotMoveOut.LibraryRootID != r2.ID || gotMoveOut.RelPathDisplay != "moved_from_r1.cbz" {
		t.Fatalf("move_out should preserve identity in r2: %+v", gotMoveOut)
	}
	if gotMoveIn.LibraryRootID != r1.ID || gotMoveIn.RelPathDisplay != "moved_from_r2.cbz" {
		t.Fatalf("move_in should preserve identity in r1: %+v", gotMoveIn)
	}

	// Subsequent loss with the old marker still on disk must fail closed (stale_digest) and issue a new token.
	clock.Advance(time.Hour)
	if err := os.Remove(filepath.Join(r1Dir, "moved_from_r2.cbz")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(r1Dir, "wrong_mount_new.cbz")); err != nil {
		t.Fatal(err)
	}
	resStale, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("stale-token scan: %v", err)
	}
	if resStale.ApplyRemovals || resStale.MissingCount != 0 || len(resStale.GuardedRoots) != 1 ||
		resStale.GuardedRoots[0].MarkerStatus != scanner.MarkerStatusStaleDigest ||
		resStale.GuardedRoots[0].ConfirmationToken == token {
		t.Fatalf("expected stale token rejection with fresh token, got %+v", resStale)
	}

	// Reappearance of soft-missing old1 restores its original asset and volume identity.
	clock.Advance(time.Hour)
	writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), old1Bytes)
	resRestore, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("restore scan: %v", err)
	}
	if resRestore.RestoredCount != 1 {
		t.Fatalf("expected old1 restored, got %+v", resRestore)
	}
	restoredOld1, _ := cw.GetAssetByID(ctx, origOld1.ID)
	if !restoredOld1.IsAvailable() || restoredOld1.VolumeID != origOld1.VolumeID {
		t.Fatalf("restored old1 lost identity: got %+v want id=%s vol=%s", restoredOld1, origOld1.ID, origOld1.VolumeID)
	}
}

func TestMissing_GuardedRootIdentityReturnClearsWithoutMarker(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "r1")
	marker := filepath.Join(rootDir, scanner.RootMarkerFilename)
	old1Bytes := makeMissingTestCBZ(t, "Return", "1", "return-old1")
	old2Bytes := makeMissingTestCBZ(t, "Return", "2", "return-old2")
	newBytes := makeMissingTestCBZ(t, "Return", "3", "return-new")
	writeDiskFile(t, marker, nil)
	writeDiskFile(t, filepath.Join(rootDir, "old1.cbz"), old1Bytes)
	writeDiskFile(t, filepath.Join(rootDir, "old2.cbz"), old2Bytes)

	lib, roots := seedLibrary(t, transactor, "Identity Return Lib", nil, []byte(rootDir))
	r1 := roots[0]
	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 2 {
		t.Fatalf("baseline = (%+v, %v)", res, err)
	}
	origOld1 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "old1.cbz")
	origOld2 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "old2.cbz")

	// Hide both originals and add an unrelated file: pass 1 stays guarded and withholds new.cbz.
	if err := os.Remove(filepath.Join(rootDir, "old1.cbz")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(rootDir, "old2.cbz")); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(rootDir, "new.cbz"), newBytes)
	res1, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || res1.ApplyRemovals || res1.IndexedCount != 0 || len(res1.GuardedRoots) != 1 {
		t.Fatalf("guarded pass = (%+v, %v)", res1, err)
	}

	// Restore one original known asset without modifying the blank marker -> guard clears.
	writeDiskFile(t, filepath.Join(rootDir, "old1.cbz"), old1Bytes)
	res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || !res2.Complete || !res2.ApplyRemovals || res2.IndexedCount != 1 || res2.MissingCount != 1 || len(res2.GuardedRoots) != 0 {
		t.Fatalf("identity-return pass = (%+v, %v)", res2, err)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	got1, _ := cw.GetAssetByID(ctx, origOld1.ID)
	got2, _ := cw.GetAssetByID(ctx, origOld2.ID)
	if !got1.IsAvailable() || !got2.IsMissing() {
		t.Fatalf("expected old1 active and old2 missing, got (%+v, %+v)", got1, got2)
	}
}

func TestMissing_GuardedRootConcurrentMarkerSwapAndSnapshotChangeRollback(t *testing.T) {
	t.Parallel()

	t.Run("marker swapped to symlink before locked recheck fails closed without guarded root writes", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		base := t.TempDir()
		r1Dir := filepath.Join(base, "r1")
		r2Dir := filepath.Join(base, "r2")
		marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
		writeDiskFile(t, marker1, nil)
		writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), makeMissingTestCBZ(t, "Swap", "1", "swap-old1"))
		writeDiskFile(t, filepath.Join(r2Dir, "keep2.cbz"), makeMissingTestCBZ(t, "SwapH", "1", "swap-keep2"))
		writeDiskFile(t, filepath.Join(r2Dir, "del2.cbz"), makeMissingTestCBZ(t, "SwapH", "2", "swap-del2"))

		lib, roots := seedLibrary(t, transactor, "Concurrent Marker Swap Lib", nil, []byte(r1Dir), []byte(r2Dir))
		r1, r2 := roots[0], roots[1]

		sc := mustScanner(t, transactor, scanner.Options{})
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 3 {
			t.Fatalf("baseline = (%+v, %v)", res, err)
		}
		origOld1 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "old1.cbz")
		origDel2 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "del2.cbz")

		if err := os.Remove(filepath.Join(r1Dir, "old1.cbz")); err != nil {
			t.Fatal(err)
		}
		writeDiskFile(t, filepath.Join(r1Dir, "new1.cbz"), makeMissingTestCBZ(t, "SwapNew", "1", "swap-new1"))
		if err := os.Remove(filepath.Join(r2Dir, "del2.cbz")); err != nil {
			t.Fatal(err)
		}
		writeDiskFile(t, filepath.Join(r2Dir, "new2.cbz"), makeMissingTestCBZ(t, "SwapH", "3", "swap-new2"))

		resGuard, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil || len(resGuard.GuardedRoots) != 1 {
			t.Fatalf("discover token = (%+v, %v)", resGuard, err)
		}
		token := resGuard.GuardedRoots[0].ConfirmationToken
		tokenFile := filepath.Join(base, "ext-token")
		writeDiskFile(t, tokenFile, []byte(token+"\n"))
		writeDiskFile(t, marker1, []byte(token+"\n"))

		// Swap marker1 to a symlink on the re-check inside the locked confirmation transaction.
		var swapped atomic.Bool
		var r1Stats atomic.Int32
		res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
			Stat: func(rawPath []byte) (os.FileInfo, error) {
				if string(rawPath) == r1Dir && r1Stats.Add(1) == 3 && swapped.CompareAndSwap(false, true) {
					_ = os.Remove(marker1)
					_ = os.Symlink(tokenFile, marker1)
				}
				return os.Stat(string(rawPath))
			},
		})
		if err != nil {
			t.Fatalf("concurrent swap scan error: %v", err)
		}
		if !swapped.Load() {
			t.Fatal("test hook did not trigger marker swap during confirmation recheck")
		}
		if res.ApplyRemovals || len(res.GuardedRoots) != 1 || res.GuardedRoots[0].MarkerStatus != scanner.MarkerStatusSymlink {
			t.Fatalf("expected symlink rejection on recheck, got %+v", res)
		}
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		gotOld1, _ := cw.GetAssetByID(ctx, origOld1.ID)
		if !gotOld1.IsAvailable() {
			t.Fatalf("old1 must remain active on rollback: %+v", gotOld1)
		}
		if len(listAssetsForRoot(ctx, t, transactor, r1.ID)) != 1 {
			t.Fatalf("new1 must not be indexed when confirmation rolled back")
		}
		gotDel2, _ := cw.GetAssetByID(ctx, origDel2.ID)
		if !gotDel2.IsMissing() {
			t.Fatalf("healthy sibling del2 should still be marked missing: %+v", gotDel2)
		}
	})

	t.Run("concurrent DB asset change before locked recheck fails closed as stale_snapshot", func(t *testing.T) {
		t.Parallel()
		db, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		r1Dir := filepath.Join(t.TempDir(), "r1")
		marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
		writeDiskFile(t, marker1, nil)
		writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), makeMissingTestCBZ(t, "Snap", "1", "snap-old1"))

		lib, roots := seedLibrary(t, transactor, "Concurrent Snapshot Lib", nil, []byte(r1Dir))
		r1 := roots[0]
		sc := mustScanner(t, transactor, scanner.Options{})
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 1 {
			t.Fatalf("baseline = (%+v, %v)", res, err)
		}
		origOld1 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "old1.cbz")

		if err := os.Remove(filepath.Join(r1Dir, "old1.cbz")); err != nil {
			t.Fatal(err)
		}
		writeDiskFile(t, filepath.Join(r1Dir, "new1.cbz"), makeMissingTestCBZ(t, "SnapNew", "1", "snap-new1"))

		resGuard, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil || len(resGuard.GuardedRoots) != 1 {
			t.Fatalf("discover token = (%+v, %v)", resGuard, err)
		}
		writeDiskFile(t, marker1, []byte(resGuard.GuardedRoots[0].ConfirmationToken+"\n"))

		var mutated atomic.Bool
		var r1Stats atomic.Int32
		res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
			Stat: func(rawPath []byte) (os.FileInfo, error) {
				if string(rawPath) == r1Dir && r1Stats.Add(1) == 3 && mutated.CompareAndSwap(false, true) {
					_, _ = db.Exec(ctx, `UPDATE media_assets SET updated_at = updated_at + interval '1 second' WHERE id = $1`, origOld1.ID)
				}
				return os.Stat(string(rawPath))
			},
		})
		if err != nil {
			t.Fatalf("concurrent snapshot scan error: %v", err)
		}
		if !mutated.Load() {
			t.Fatal("test hook did not mutate DB row before confirmation recheck")
		}
		if res.ApplyRemovals || len(res.GuardedRoots) != 1 || res.GuardedRoots[0].MarkerStatus != scanner.MarkerStatusStaleSnapshot {
			t.Fatalf("expected stale_snapshot rejection, got %+v", res)
		}
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		gotOld1, _ := cw.GetAssetByID(ctx, origOld1.ID)
		if !gotOld1.IsAvailable() {
			t.Fatalf("old1 must remain active on stale_snapshot rollback: %+v", gotOld1)
		}
		if len(listAssetsForRoot(ctx, t, transactor, r1.ID)) != 1 {
			t.Fatalf("new1 must not be indexed when confirmation rolled back")
		}
	})
}

func TestMissing_GuardedRootCoexistsWithDocumentTimeout(t *testing.T) {
	t.Parallel()
	_, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	healthySvc := pdftest.StartService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	var countStarted atomic.Bool
	timeoutSvc := pdftest.StartService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				if op == "count" {
					countStarted.Store(true)
				}
			},
		},
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 400 * time.Millisecond},
	})
	formats := container.NewFormatRegistry()
	if err := formats.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if err := formats.Register(pdf.Format(healthySvc)); err != nil {
		t.Fatal(err)
	}
	timeoutFormats := container.NewFormatRegistry()
	if err := timeoutFormats.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if err := timeoutFormats.Register(pdf.Format(timeoutSvc)); err != nil {
		t.Fatal(err)
	}

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, filepath.Join(r1Dir, "old1.cbz"), makeMissingTestCBZ(t, "Coexist", "1", "coexist-old1"))
	writeDiskFile(t, filepath.Join(r2Dir, "keep2.cbz"), makeMissingTestCBZ(t, "CoexistH", "1", "coexist-keep2"))

	lib, roots := seedLibrary(t, transactor, "Guard DocumentTimeout Lib", nil, []byte(r1Dir), []byte(r2Dir))
	r1, r2 := roots[0], roots[1]

	sc := mustScanner(t, transactor, scanner.Options{PDFService: healthySvc})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil || res.IndexedCount != 2 {
		t.Fatalf("baseline = (%+v, %v)", res, err)
	}

	// Replace r1 and capture a valid token for r1 on a healthy scan first.
	if err := os.Remove(filepath.Join(r1Dir, "old1.cbz")); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(r1Dir, "wrong_mount.cbz"), makeMissingTestCBZ(t, "WrongMount", "1", "coexist-wrong-mount"))
	resToken, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
	if err != nil || len(resToken.GuardedRoots) != 1 {
		t.Fatalf("token discovery = (%+v, %v)", resToken, err)
	}
	writeDiskFile(t, marker1, []byte(resToken.GuardedRoots[0].ConfirmationToken+"\n"))

	// Now introduce a timed-out PDF in r2 and a healthy new CBZ in r2.
	slowPDFPath := filepath.Join(r2Dir, "slow.pdf")
	writeDiskFile(t, slowPDFPath, makeMissingTestMinimalPDF())
	writeDiskFile(t, filepath.Join(r2Dir, "healthy_new.cbz"), makeMissingTestCBZ(t, "CoexistH", "2", "coexist-healthy-new"))

	timeoutSc := mustScanner(t, transactor, scanner.Options{
		PDFService: timeoutSvc,
		Open: func(_ context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
			f, openErr := os.Open(string(rawPath))
			if openErr != nil {
				return nil, openErr
			}
			if string(rawPath) == slowPDFPath {
				return &stalledReadAtFile{File: f, stall: &countStarted, delay: 700 * time.Millisecond}, nil
			}
			return f, nil
		},
	})
	resTimeout, err := timeoutSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: timeoutFormats})
	if err != nil {
		t.Fatalf("document-timeout coexistence scan: %v", err)
	}
	if !countStarted.Load() || len(resTimeout.IncompletePrefixes) != 1 || resTimeout.IncompletePrefixes[0].Reason != scanner.SkipReasonDocumentTimeout {
		t.Fatalf("expected document_timeout observation, got countStarted=%v prefixes=%+v", countStarted.Load(), resTimeout.IncompletePrefixes)
	}
	if resTimeout.ApplyRemovals || resTimeout.MissingCount != 0 || resTimeout.IndexedCount != 1 {
		t.Fatalf("expected only healthy_new.cbz indexed during document timeout despite marker, got %+v", resTimeout)
	}
	if len(resTimeout.GuardedRoots) != 0 {
		t.Fatalf("document-timeout pass must not emit zero-confirmed guard: %+v", resTimeout.GuardedRoots)
	}
	if gotR1 := listAssetsForRoot(ctx, t, transactor, r1.ID); len(gotR1) != 1 || !gotR1[0].IsAvailable() {
		t.Fatalf("r1 must remain untouched (no confirmation removal, no wrong_mount.cbz indexed): %+v", gotR1)
	}
	if gotR2 := listAssetsForRoot(ctx, t, transactor, r2.ID); len(gotR2) != 2 {
		t.Fatalf("r2 should have keep2 + healthy_new, got %+v", gotR2)
	}

	// Remove the timed-out PDF and remove the marker: r1 must STILL be guarded because wrong_mount.cbz was withheld.
	if err := os.Remove(slowPDFPath); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, marker1, nil)
	resAfter, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
	if err != nil {
		t.Fatalf("post-timeout healthy scan: %v", err)
	}
	if resAfter.ApplyRemovals || resAfter.MissingCount != 0 || len(resAfter.GuardedRoots) != 1 || resAfter.GuardedRoots[0].LibraryRootID != r1.ID {
		t.Fatalf("r1 must remain guarded after document-timeout pass: %+v", resAfter)
	}
}

func TestMissing_GuardedDestinationMoveWithOverwrittenHealthySource(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)

	goneBytes := makeMissingTestCBZ(t, "GuardedDst", "1", "guarded-gone-payload")
	keepBytes := makeMissingTestCBZ(t, "HealthyDst", "1", "healthy-keep-payload")
	moveBytes := makeMissingTestCBZ(t, "HealthyMove", "1", "moving-digest-A")
	replaceBytes := makeMissingTestCBZ(t, "HealthyRepl", "1", "replacement-digest-B-longer")
	safeNewBytes := makeMissingTestCBZ(t, "HealthyNew", "1", "safe-new-payload")

	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, filepath.Join(r1Dir, "gone.cbz"), goneBytes)
	writeDiskFile(t, filepath.Join(r2Dir, "keep.cbz"), keepBytes)
	writeDiskFile(t, filepath.Join(r2Dir, "move.cbz"), moveBytes)

	lib, roots := seedLibrary(t, transactor, "Guarded Dst Overwrite Lib", nil, []byte(r1Dir), []byte(r2Dir))
	r1, r2 := roots[0], roots[1]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 3 {
		t.Fatalf("baseline scan = (%+v, %v)", res, err)
	}
	origGone := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "gone.cbz")
	origMove := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "move.cbz")
	origMoveDigest, ok := origMove.CurrentDigest(domain.DigestKindXXH364Partial)
	if !ok {
		t.Fatalf("missing current digest on origMove: %+v", origMove)
	}

	// Remove r1/gone.cbz (r1 becomes guarded), move r2/move.cbz -> r1/arrived.cbz,
	// overwrite old healthy source r2/move.cbz with replacement content B, and add r2/safe.cbz.
	if err := os.Remove(filepath.Join(r1Dir, "gone.cbz")); err != nil {
		t.Fatal(err)
	}
	mustRenameDiskFile(t, filepath.Join(r2Dir, "move.cbz"), filepath.Join(r1Dir, "arrived.cbz"))
	writeDiskFile(t, filepath.Join(r2Dir, "move.cbz"), replaceBytes)
	writeDiskFile(t, filepath.Join(r2Dir, "safe.cbz"), safeNewBytes)

	// Pass 1 (absent/blank confirmation marker on r1):
	// r2/safe.cbz is indexed, r2/move.cbz retains identity and original digest A (not overwritten by B),
	// and zero spurious index_failed skips occur.
	res1, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("pass 1 error: %v", err)
	}
	if res1.ApplyRemovals || res1.MovedCount != 0 || res1.ModifiedCount != 0 || res1.IndexedCount != 1 || res1.MissingCount != 0 || res1.SkippedByReason[scanner.SkipReasonIndexFailed] != 0 {
		t.Fatalf("pass 1 unexpected result: %+v", res1)
	}
	if len(res1.GuardedRoots) != 1 || res1.GuardedRoots[0].LibraryRootID != r1.ID {
		t.Fatalf("pass 1 expected r1 guarded, got %+v", res1.GuardedRoots)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	gotMove1, err := cw.GetAssetByID(ctx, origMove.ID)
	if err != nil || gotMove1.LibraryRootID != r2.ID || gotMove1.RelPathDisplay != "move.cbz" || !gotMove1.IsAvailable() {
		t.Fatalf("pass 1 origMove changed unexpectedly: (%+v, %v)", gotMove1, err)
	}
	curDigest1, _ := gotMove1.CurrentDigest(domain.DigestKindXXH364Partial)
	if curDigest1.Value != origMoveDigest.Value {
		t.Fatalf("pass 1 origMove digest overwritten: got %q want %q", curDigest1.Value, origMoveDigest.Value)
	}
	_ = findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "safe.cbz")

	// Pass 2 (valid exact regular marker on r1):
	// r1/gone.cbz is marked missing, move executes r2/move.cbz -> r1/arrived.cbz preserving ID/volume/digest A,
	// and replacement B is cleanly indexed at the now-vacated healthy path r2/move.cbz with zero skipped writes.
	writeDiskFile(t, marker1, []byte(res1.GuardedRoots[0].ConfirmationToken+"\n"))
	res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil {
		t.Fatalf("pass 2 confirmed error: %v", err)
	}
	if !res2.Complete || !res2.ApplyRemovals || res2.MissingCount != 1 || res2.MovedCount != 1 || res2.ModifiedCount != 0 || res2.IndexedCount != 1 || res2.SkippedByReason[scanner.SkipReasonIndexFailed] != 0 {
		t.Fatalf("pass 2 unexpected result: %+v", res2)
	}
	gotGone2, _ := cw.GetAssetByID(ctx, origGone.ID)
	if !gotGone2.IsMissing() {
		t.Fatalf("pass 2 gone.cbz should be missing: %+v", gotGone2)
	}
	gotMove2, _ := cw.GetAssetByID(ctx, origMove.ID)
	if gotMove2.LibraryRootID != r1.ID || gotMove2.RelPathDisplay != "arrived.cbz" || gotMove2.VolumeID != origMove.VolumeID {
		t.Fatalf("pass 2 moved asset lost identity: got %+v want root=%s path=arrived.cbz vol=%s", gotMove2, r1.ID, origMove.VolumeID)
	}
	curDigest2, _ := gotMove2.CurrentDigest(domain.DigestKindXXH364Partial)
	if curDigest2.Value != origMoveDigest.Value {
		t.Fatalf("pass 2 moved asset digest drifted: got %q want %q", curDigest2.Value, origMoveDigest.Value)
	}
	replAsset := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "move.cbz")
	if replAsset.ID == origMove.ID || !replAsset.IsAvailable() {
		t.Fatalf("pass 2 replacement should be indexed as distinct active asset: %+v (orig=%s)", replAsset, origMove.ID)
	}
	replDigest, _ := replAsset.CurrentDigest(domain.DigestKindXXH364Partial)
	if replDigest.Value == origMoveDigest.Value {
		t.Fatalf("pass 2 replacement digest unexpectedly matched moved asset: %+v", replDigest)
	}
}

func TestMissing_TwoTentativeRootsOneRejectedWithholdsSharedMoveAndHealthyReplacement(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	r3Dir := filepath.Join(base, "r3")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
	marker2 := filepath.Join(r2Dir, scanner.RootMarkerFilename)

	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, marker2, nil)
	writeDiskFile(t, filepath.Join(r1Dir, "gone1.cbz"), makeMissingTestCBZ(t, "TwoT1", "1", "gone1"))
	writeDiskFile(t, filepath.Join(r1Dir, "shared.cbz"), makeMissingTestCBZ(t, "Shared", "1", "shared-move-A"))
	writeDiskFile(t, filepath.Join(r2Dir, "gone2.cbz"), makeMissingTestCBZ(t, "TwoT2", "1", "gone2"))
	writeDiskFile(t, filepath.Join(r3Dir, "keep3.cbz"), makeMissingTestCBZ(t, "Healthy3", "1", "keep3"))
	writeDiskFile(t, filepath.Join(r3Dir, "move_to_r2.cbz"), makeMissingTestCBZ(t, "HMove", "1", "hmove-to-r2-A"))

	lib, roots := seedLibrary(t, transactor, "Two Tentative Roots Lib", nil, []byte(r1Dir), []byte(r2Dir), []byte(r3Dir))
	r1, r2, r3 := roots[0], roots[1], roots[2]

	sc := mustScanner(t, transactor, scanner.Options{})
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || !res.Complete || res.IndexedCount != 5 {
		t.Fatalf("baseline = (%+v, %v)", res, err)
	}
	origGone1 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "gone1.cbz")
	origShared := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "shared.cbz")
	origGone2 := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r2.ID), "gone2.cbz")
	origHMove := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r3.ID), "move_to_r2.cbz")

	// r1 and r2 both become zero-confirmed.
	// r1/shared.cbz moves to r2/shared_dest.cbz (touches BOTH tentative roots!) and r1/shared.cbz is replaced.
	// r3/move_to_r2.cbz moves to r2/hmove_dest.cbz and r3/move_to_r2.cbz is replaced.
	// r1/indep1.cbz and r3/safe3.cbz are independent new files.
	if err := os.Remove(filepath.Join(r1Dir, "gone1.cbz")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(r2Dir, "gone2.cbz")); err != nil {
		t.Fatal(err)
	}
	mustRenameDiskFile(t, filepath.Join(r1Dir, "shared.cbz"), filepath.Join(r2Dir, "shared_dest.cbz"))
	writeDiskFile(t, filepath.Join(r1Dir, "shared.cbz"), makeMissingTestCBZ(t, "SharedRepl", "1", "shared-repl-B"))
	writeDiskFile(t, filepath.Join(r1Dir, "indep1.cbz"), makeMissingTestCBZ(t, "Indep1", "1", "indep1-new"))
	mustRenameDiskFile(t, filepath.Join(r3Dir, "move_to_r2.cbz"), filepath.Join(r2Dir, "hmove_dest.cbz"))
	writeDiskFile(t, filepath.Join(r3Dir, "move_to_r2.cbz"), makeMissingTestCBZ(t, "HMoveRepl", "1", "hmove-repl-B"))
	writeDiskFile(t, filepath.Join(r3Dir, "safe3.cbz"), makeMissingTestCBZ(t, "Healthy3", "2", "safe3-new"))

	resDiscover, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || len(resDiscover.GuardedRoots) != 2 {
		t.Fatalf("discover tokens = (%+v, %v)", resDiscover, err)
	}
	var token1, token2 string
	for _, g := range resDiscover.GuardedRoots {
		if g.LibraryRootID == r1.ID {
			token1 = g.ConfirmationToken
		}
		if g.LibraryRootID == r2.ID {
			token2 = g.ConfirmationToken
		}
	}
	if token1 == "" || token2 == "" {
		t.Fatalf("missing tokens: %+v", resDiscover.GuardedRoots)
	}

	// Supply valid token for r1, valid token for r2 initially, then swap r2's marker to a symlink
	// on its locked confirmation recheck so r1 commits while r2 rejects!
	token2Target := filepath.Join(base, "r2-token")
	writeDiskFile(t, token2Target, []byte(token2+"\n"))
	writeDiskFile(t, marker1, []byte(token1+"\n"))
	writeDiskFile(t, marker2, []byte(token2+"\n"))

	var r2Swapped atomic.Bool
	var r2Stats atomic.Int32
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{
		Stat: func(rawPath []byte) (os.FileInfo, error) {
			if string(rawPath) == r2Dir && r2Stats.Add(1) == 3 && r2Swapped.CompareAndSwap(false, true) {
				_ = os.Remove(marker2)
				_ = os.Symlink(token2Target, marker2)
			}
			return os.Stat(string(rawPath))
		},
	})
	if err != nil {
		t.Fatalf("partial confirm scan error: %v", err)
	}
	if !r2Swapped.Load() {
		t.Fatal("test hook did not swap r2 marker")
	}
	if res.ApplyRemovals || res.MovedCount != 0 || res.ModifiedCount != 0 || res.MissingCount != 1 || res.IndexedCount != 1 || res.SkippedByReason[scanner.SkipReasonIndexFailed] != 0 {
		t.Fatalf("unexpected partial confirm result: %+v", res)
	}
	if len(res.GuardedRoots) != 1 || res.GuardedRoots[0].LibraryRootID != r2.ID || res.GuardedRoots[0].MarkerStatus != scanner.MarkerStatusSymlink {
		t.Fatalf("expected only r2 guarded with symlink status, got %+v", res.GuardedRoots)
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	if got, _ := cw.GetAssetByID(ctx, origGone1.ID); !got.IsMissing() {
		t.Fatalf("r1/gone1 should be marked missing: %+v", got)
	}
	if got, _ := cw.GetAssetByID(ctx, origGone2.ID); !got.IsAvailable() {
		t.Fatalf("r2/gone2 must remain active: %+v", got)
	}
	if got, _ := cw.GetAssetByID(ctx, origShared.ID); got.LibraryRootID != r1.ID || got.RelPathDisplay != "shared.cbz" || !got.IsAvailable() {
		t.Fatalf("shared move touching rejected r2 must remain withheld: %+v", got)
	}
	if got, _ := cw.GetAssetByID(ctx, origHMove.ID); got.LibraryRootID != r3.ID || got.RelPathDisplay != "move_to_r2.cbz" || !got.IsAvailable() {
		t.Fatalf("healthy->r2 move touching rejected r2 must remain withheld: %+v", got)
	}
	_ = findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "indep1.cbz")
	if len(listAssetsForRoot(ctx, t, transactor, r2.ID)) != 1 {
		t.Fatalf("r2 must not gain any indexed assets on rejection: %+v", listAssetsForRoot(ctx, t, transactor, r2.ID))
	}
	// r3/safe3.cbz was already indexed in resDiscover; r3/move_to_r2.cbz must still be only the original asset.
	if len(listAssetsForRoot(ctx, t, transactor, r3.ID)) != 3 {
		t.Fatalf("r3 assets unexpected (replacement must not be indexed while move withheld): %+v", listAssetsForRoot(ctx, t, transactor, r3.ID))
	}
}

func TestMissing_DocumentTimeoutSkippedOnlyKnownPDFHoldsAmbiguousNewAsset(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	healthySvc := pdftest.StartService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	var countStarted atomic.Bool
	timeoutSvc := pdftest.StartService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				if op == "count" {
					countStarted.Store(true)
				}
			},
		},
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 400 * time.Millisecond},
	})
	formats := container.NewFormatRegistry()
	if err := formats.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if err := formats.Register(pdf.Format(healthySvc)); err != nil {
		t.Fatal(err)
	}
	timeoutFormats := container.NewFormatRegistry()
	if err := timeoutFormats.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if err := timeoutFormats.Register(pdf.Format(timeoutSvc)); err != nil {
		t.Fatal(err)
	}

	base := t.TempDir()
	r1Dir := filepath.Join(base, "r1")
	r2Dir := filepath.Join(base, "r2")
	marker1 := filepath.Join(r1Dir, scanner.RootMarkerFilename)
	slowPDFPath := filepath.Join(r1Dir, "slow.pdf")

	writeDiskFile(t, marker1, nil)
	writeDiskFile(t, slowPDFPath, makeMissingTestMinimalPDF())
	writeDiskFile(t, filepath.Join(r2Dir, "keep2.cbz"), makeMissingTestCBZ(t, "SkippedOnlyH", "1", "so-keep2"))

	lib, roots := seedLibrary(t, transactor, "Skipped Only Timeout Guard Lib", nil, []byte(r1Dir), []byte(r2Dir))
	r1, r2 := roots[0], roots[1]

	baseSc := mustScanner(t, transactor, scanner.Options{PDFService: healthySvc})
	if res, err := baseSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil || res.IndexedCount != 2 {
		t.Fatalf("baseline = (%+v, %v)", res, err)
	}
	origSlow := findAssetByRelPath(t, listAssetsForRoot(ctx, t, transactor, r1.ID), "slow.pdf")

	// Touch slow.pdf so the scanner re-inspects it and stalls past JobTimeout;
	// add an ambiguous new CBZ in r1 and a healthy new CBZ in r2.
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(slowPDFPath, future, future); err != nil {
		t.Fatal(err)
	}
	writeDiskFile(t, filepath.Join(r1Dir, "ambiguous.cbz"), makeMissingTestCBZ(t, "Ambiguous", "1", "so-ambiguous-new"))
	writeDiskFile(t, filepath.Join(r2Dir, "healthy_new.cbz"), makeMissingTestCBZ(t, "SkippedOnlyH", "2", "so-healthy-new"))

	timeoutSc := mustScanner(t, transactor, scanner.Options{
		PDFService: timeoutSvc,
		Open: func(_ context.Context, rawPath []byte) (scanner.ReadAtCloser, error) {
			f, openErr := os.Open(string(rawPath))
			if openErr != nil {
				return nil, openErr
			}
			if string(rawPath) == slowPDFPath {
				return &stalledReadAtFile{File: f, stall: &countStarted, delay: 700 * time.Millisecond}, nil
			}
			return f, nil
		},
	})
	resTimeout, err := timeoutSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: timeoutFormats})
	if err != nil {
		t.Fatalf("timeout pass error: %v", err)
	}
	if !countStarted.Load() || len(resTimeout.IncompletePrefixes) != 1 || resTimeout.IncompletePrefixes[0].Reason != scanner.SkipReasonDocumentTimeout {
		t.Fatalf("expected document_timeout prefix, got countStarted=%v prefixes=%+v", countStarted.Load(), resTimeout.IncompletePrefixes)
	}
	if resTimeout.ApplyRemovals || resTimeout.MissingCount != 0 || resTimeout.IndexedCount != 1 {
		t.Fatalf("expected only healthy_new.cbz indexed during skipped-only timeout, got %+v", resTimeout)
	}
	if gotR1 := listAssetsForRoot(ctx, t, transactor, r1.ID); len(gotR1) != 1 || gotR1[0].ID != origSlow.ID || !gotR1[0].IsAvailable() {
		t.Fatalf("ambiguous.cbz must be withheld in skipped-only timed-out root: %+v", gotR1)
	}
	if gotR2 := listAssetsForRoot(ctx, t, transactor, r2.ID); len(gotR2) != 2 {
		t.Fatalf("healthy r2 should have keep2 + healthy_new, got %+v", gotR2)
	}

	// Subsequent healthy scan with slow.pdf deleted and ambiguous.cbz still present:
	// r1 must still be guarded (zero confirmed known assets) and protect slow.pdf!
	if err := os.Remove(slowPDFPath); err != nil {
		t.Fatal(err)
	}
	resAfter, err := baseSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
	if err != nil {
		t.Fatalf("post-timeout healthy scan error: %v", err)
	}
	if resAfter.ApplyRemovals || resAfter.MissingCount != 0 || resAfter.IndexedCount != 0 ||
		len(resAfter.GuardedRoots) != 1 || resAfter.GuardedRoots[0].LibraryRootID != r1.ID {
		t.Fatalf("r1 must remain guarded on healthy scan after skipped-only timeout: %+v", resAfter)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	if gotSlow, _ := cw.GetAssetByID(ctx, origSlow.ID); !gotSlow.IsAvailable() {
		t.Fatalf("slow.pdf must stay protected by zero-confirmed guard: %+v", gotSlow)
	}
}

func TestMissing_RenameDirectoryIntoAndOutOfTemporarySuffixPreservesIdentity(t *testing.T) {
	_, transactor := setupIndexerTestDB(t)
	ctx := context.Background()

	rootDir := filepath.Join(t.TempDir(), "root")
	cbz := buildDeterministicZip(t, "", zipEntry{name: "001.jpg", data: []byte("unique-temp-folder-move"), method: zip.Store})
	plainDir := filepath.Join(rootDir, "SeriesPlain")
	writeDiskFile(t, filepath.Join(plainDir, "v01.cbz"), cbz)
	writeDiskFile(t, filepath.Join(plainDir, "downloading.part"), cbz)

	lib, roots := seedLibrary(t, transactor, "Temp Folder Rename Lib", nil, []byte(rootDir))
	root := roots[0]
	sc := mustScanner(t, transactor, scanner.Options{})

	res1, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || !res1.Complete || res1.IndexedCount != 1 || res1.MissingCount != 0 {
		t.Fatalf("initial scan = (%+v, %v), want 1 indexed", res1, err)
	}
	assets1 := listAssetsForRoot(ctx, t, transactor, root.ID)
	if len(assets1) != 1 {
		t.Fatalf("initial assets = %+v, want 1", assets1)
	}
	origID := assets1[0].ID
	origVolID := assets1[0].VolumeID

	steps := []struct {
		dirName string
		wantRel string
	}{
		{dirName: "SeriesPlain ~Subtitle~", wantRel: "SeriesPlain ~Subtitle~/v01.cbz"},
		{dirName: "SeriesPlain.part", wantRel: "SeriesPlain.part/v01.cbz"},
		{dirName: "~$SeriesPlain", wantRel: "~$SeriesPlain/v01.cbz"},
		{dirName: "SeriesPlain", wantRel: "SeriesPlain/v01.cbz"},
	}

	curDir := plainDir
	for _, st := range steps {
		nextDir := filepath.Join(rootDir, st.dirName)
		if err := os.Rename(curDir, nextDir); err != nil {
			t.Fatalf("Rename(%s -> %s): %v", curDir, nextDir, err)
		}
		curDir = nextDir

		res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
		if err != nil || !res.Complete || res.MovedCount != 1 || res.IndexedCount != 0 || res.MissingCount != 0 || res.RetiredCount != 0 {
			t.Fatalf("scan after rename to %q = (%+v, %v), want moved=1 indexed=0 missing=0 retired=0", st.dirName, res, err)
		}
		assets := listAssetsForRoot(ctx, t, transactor, root.ID)
		if len(assets) != 1 {
			t.Fatalf("assets after rename to %q = %+v, want 1", st.dirName, assets)
		}
		got := assets[0]
		if got.ID != origID || got.VolumeID != origVolID || string(got.RelPathBytes) != st.wantRel || !got.IsAvailable() {
			t.Fatalf("asset after rename to %q = %+v, want ID=%s Vol=%s Rel=%q available", st.dirName, got, origID, origVolID, st.wantRel)
		}
	}
}
