package scanner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestPrecommitMediaChangedRejectedAcrossPaths(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	bookDir := filepath.Join(rootDir, "Shelf")
	bookPath := filepath.Join(bookDir, "Book.cbz")
	xmlPath := filepath.Join(bookDir, "Book.ComicInfo.xml")
	writeTestFile(t, bookPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, xmlPath, []byte(`<ComicInfo><Series>Shelf</Series><Title>Initial Sidecar</Title></ComicInfo>`))

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var root domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{
			Name:          "Precommit Stale Media",
			Mode:          domain.LibraryModeVirtual,
			ResolverChain: domain.DefaultResolverChain(),
		}
		if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		root = domain.LibraryRoot{
			LibraryID: lib.ID,
			Path:      domain.NewPathIdentity([]byte(rootDir)),
			State:     domain.LibraryRootStateOnline,
		}
		return stx.Libraries().CreateLibraryRoot(ctx, &root)
	}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	sc, err := NewScanner(tx, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}

	pre, err := sc.PreCheckLibrary(ctx, lib.ID, PreCheckOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	assets, err := cw.ListAssetsByRoot(ctx, root.ID)
	if err != nil || len(assets) != 1 {
		t.Fatalf("expected 1 asset, got %d (err=%v)", len(assets), err)
	}
	asset := assets[0]
	origVol, err := cw.GetVolumeByID(ctx, asset.VolumeID)
	if err != nil {
		t.Fatal(err)
	}
	origDigest := testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, asset.ID)

	// Build a valid sidecar bundle for Book.cbz, then replace Book.cbz and remove Book.ComicInfo.xml
	// before calling each precommit application path.
	entries, err := os.ReadDir(bookDir)
	if err != nil {
		t.Fatal(err)
	}
	relMedia := domain.NewPathIdentity([]byte("Shelf/Book.cbz"))
	idx := buildDirSidecarIndex([]byte("Shelf"), []byte(bookDir), entries, eligibleSuffixesForRegistry(reg), nil)
	bundle := idx.collectForAsset(relMedia, KnownSidecarState{})
	if len(bundle.Metadata) != 1 || bundle.Metadata[0].Status != SidecarStatusPresent {
		t.Fatalf("expected initial present bundle, got %+v", bundle.Metadata)
	}
	origInfo, err := os.Stat(bookPath)
	if err != nil {
		t.Fatal(err)
	}
	staleInspected := InspectedFile{
		RelPath:    relMedia,
		Format:     domain.MediaFormatCBZ,
		Size:       origInfo.Size(),
		Mtime:      normalizeMtime(origInfo.ModTime()),
		DigestKind: domain.DigestKindXXH364Partial,
		Digest:     "fake-new-digest",
		PageCount:  9,
		Sidecars:   &bundle,
	}

	// Mutate media file on disk and remove sidecar BEFORE commit.
	writeTestFile(t, bookPath, append(makeMinimalCBZBytes(t, ""), []byte("extra-size-bytes")...))
	if err := os.Remove(xmlPath); err != nil {
		t.Fatal(err)
	}

	// 1. applyExternalModify rejects stale media with ErrStaleAssetState.
	if applied, _, mErr := sc.applyExternalModify(ctx, lib.ID, pre.Roots, plannedModify{
		Existing: asset, RootID: root.ID, Inspected: staleInspected,
	}); applied || !errors.Is(mErr, ErrStaleAssetState) {
		t.Fatalf("applyExternalModify: got applied=%v err=%v, want false / ErrStaleAssetState", applied, mErr)
	}

	// 2. applyMoveComponent rejects stale media with ErrStaleAssetState.
	if mvErr := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: asset, TargetRootID: root.ID, Inspected: staleInspected,
	}}); !errors.Is(mvErr, ErrStaleAssetState) {
		t.Fatalf("applyMoveComponent: got err=%v, want ErrStaleAssetState", mvErr)
	}

	// 3. applySamePathRestore rejects stale media with ErrStaleAssetState.
	if rErr := sc.applySamePathRestore(ctx, lib.ID, pre.Roots, plannedRestore{
		Existing: asset, RootID: root.ID, Inspected: staleInspected,
	}); !errors.Is(rErr, ErrStaleAssetState) {
		t.Fatalf("applySamePathRestore: got err=%v, want ErrStaleAssetState", rErr)
	}

	// 4. applyMtimeRefresh rejects stale media with ErrStaleAssetState.
	if mtErr := sc.applyMtimeRefresh(ctx, lib.ID, pre.Roots, plannedModify{
		Existing: asset, RootID: root.ID, Inspected: staleInspected,
	}); !errors.Is(mtErr, ErrStaleAssetState) {
		t.Fatalf("applyMtimeRefresh: got err=%v, want ErrStaleAssetState", mtErr)
	}

	// 5. executeDeferredIndexes skips stale media without creating a new asset.
	var scanRes ScanResult
	if dErr := sc.executeDeferredIndexes(ctx, lib.ID, pre.Roots, []observedFile{{
		rootID: root.ID, inspected: staleInspected,
	}}, nil, &scanRes); dErr != nil {
		t.Fatalf("executeDeferredIndexes returned unexpected error: %v", dErr)
	}
	if scanRes.IndexedCount != 0 || scanRes.SkippedCount != 1 {
		t.Fatalf("executeDeferredIndexes: got indexed=%d skipped=%d, want 0 / 1", scanRes.IndexedCount, scanRes.SkippedCount)
	}

	// Persisted DB state MUST remain completely untouched (no stale title/digest/page_count).
	afterVol, _ := cw.GetVolumeByID(ctx, asset.VolumeID)
	if afterVol.PageCount != origVol.PageCount || afterVol.Title == nil || *afterVol.Title != "Initial Sidecar" {
		t.Fatalf("stale precommit paths mutated volume: before=%+v after=%+v", origVol, afterVol)
	}
	if curDig := testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, asset.ID); curDig != origDigest {
		t.Fatalf("stale precommit paths mutated digest: %s -> %s", origDigest, curDig)
	}
}

func TestEmptyDestinationMovePrecommitRejectsChangedMediaAndDirIdentity(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	oldDir := filepath.Join(rootDir, "Old")
	destDir := filepath.Join(rootDir, "New")
	oldPath := filepath.Join(oldDir, "Book.cbz")
	oldXML := filepath.Join(oldDir, "Book.xml")
	writeTestFile(t, oldPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>Saga</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, oldXML, []byte(`<ComicInfo><Series>Saga</Series><Title>Old Owned Title</Title></ComicInfo>`))

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var root domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{
			Name:          "Empty Dest Move Precommit",
			Mode:          domain.LibraryModeVirtual,
			ResolverChain: domain.DefaultResolverChain(),
		}
		if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		root = domain.LibraryRoot{
			LibraryID: lib.ID,
			Path:      domain.NewPathIdentity([]byte(rootDir)),
			State:     domain.LibraryRootStateOnline,
		}
		return stx.Libraries().CreateLibraryRoot(ctx, &root)
	}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	sc, err := NewScanner(tx, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}
	pre, err := sc.PreCheckLibrary(ctx, lib.ID, PreCheckOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	assets, err := cw.ListAssetsByRoot(ctx, root.ID)
	if err != nil || len(assets) != 1 {
		t.Fatalf("expected 1 asset, got %d (err=%v)", len(assets), err)
	}
	asset := assets[0]
	origDigest := testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, asset.ID)

	// Move file into empty destination New/Book.cbz and capture a complete empty bundle.
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		t.Fatal(err)
	}
	destPath := filepath.Join(destDir, "Book.cbz")
	if err := os.Rename(oldPath, destPath); err != nil {
		t.Fatal(err)
	}
	captureEmpty := func() InspectedFile {
		t.Helper()
		entries, err := os.ReadDir(destDir)
		if err != nil {
			t.Fatal(err)
		}
		rel := domain.NewPathIdentity([]byte("New/Book.cbz"))
		b := buildDirSidecarIndex([]byte("New"), []byte(destDir), entries, eligibleSuffixesForRegistry(reg), nil).collectForAsset(rel, KnownSidecarState{})
		if !b.DirComplete || b.hasActionableChange() {
			t.Fatalf("expected complete empty destination bundle, got %+v", b)
		}
		fi, err := os.Stat(destPath)
		if err != nil {
			t.Fatal(err)
		}
		return InspectedFile{
			RelPath:    rel,
			Format:     domain.MediaFormatCBZ,
			Size:       fi.Size(),
			Mtime:      normalizeMtime(fi.ModTime()),
			DigestKind: domain.DigestKindXXH364Partial,
			Digest:     origDigest,
			PageCount:  1,
			Sidecars:   &b,
		}
	}

	// (a) Replaced media before commit MUST fail with ErrStaleAssetState without mutating DB.
	staleMedia := captureEmpty()
	origBytes, err := os.ReadFile(destPath)
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, destPath, append(append([]byte{}, origBytes...), []byte("replaced-larger")...))
	if err := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: asset, TargetRootID: root.ID, Inspected: staleMedia,
	}}); !errors.Is(err, ErrStaleAssetState) {
		t.Fatalf("changed media in empty destination: got err=%v, want ErrStaleAssetState", err)
	}
	writeTestFile(t, destPath, origBytes)
	if vol, _ := cw.GetVolumeByID(ctx, asset.VolumeID); vol.Title == nil || *vol.Title != "Old Owned Title" {
		t.Fatalf("failed move mutated volume title: %+v", vol)
	}

	// (b) Replaced destination directory inode with SAME media inode MUST downgrade DirComplete=false
	// and MUST NOT prune Old/Book.xml's owned title.
	staleDir := captureEmpty()
	tmpDir := filepath.Join(rootDir, "ReplacedNew")
	if err := os.Rename(destDir, tmpDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(destDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(tmpDir, "Book.cbz"), destPath); err != nil {
		t.Fatal(err)
	}
	if err := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: asset, TargetRootID: root.ID, Inspected: staleDir,
	}}); err != nil {
		t.Fatalf("unexpected error on dir-identity-changed move: %v", err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, asset.VolumeID); vol.Title == nil || *vol.Title != "Old Owned Title" {
		t.Fatalf("dir-identity-changed empty destination wrongly pruned old owned title: %+v", vol)
	}

	// (c) Stable empty destination control (next clean scan) releases Old/Book.xml owned title!
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, asset.VolumeID); vol.Title != nil {
		t.Fatalf("stable empty destination control should release old owned title, got %q", *vol.Title)
	}
}

func TestFailedDirectoryIdentityCapturePreservesOwnedFieldsAndRetries(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	oldDir := filepath.Join(rootDir, "Old")
	destDir := filepath.Join(rootDir, "New")
	healthyDir := filepath.Join(rootDir, "Healthy")
	oldPath := filepath.Join(oldDir, "Book.cbz")
	oldXML := filepath.Join(oldDir, "Book.xml")
	healthyPath := filepath.Join(healthyDir, "Neighbor.cbz")
	healthyXML := filepath.Join(healthyDir, "Neighbor.ComicInfo.xml")
	writeTestFile(t, oldPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>Saga</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, oldXML, []byte(`<ComicInfo><Series>Saga</Series><Title>Keep On Missing DirID</Title></ComicInfo>`))
	writeTestFile(t, healthyPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>Healthy</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, healthyXML, []byte(`<ComicInfo><Series>Healthy</Series><Title>Healthy V1</Title></ComicInfo>`))

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var root domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{
			Name:          "Missing DirID Move",
			Mode:          domain.LibraryModeVirtual,
			ResolverChain: domain.DefaultResolverChain(),
		}
		if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		root = domain.LibraryRoot{
			LibraryID: lib.ID,
			Path:      domain.NewPathIdentity([]byte(rootDir)),
			State:     domain.LibraryRootStateOnline,
		}
		return stx.Libraries().CreateLibraryRoot(ctx, &root)
	}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	sc, err := NewScanner(tx, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}
	pre, err := sc.PreCheckLibrary(ctx, lib.ID, PreCheckOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	assets, err := cw.ListAssetsByRoot(ctx, root.ID)
	if err != nil || len(assets) != 2 {
		t.Fatalf("expected 2 assets, got %d (err=%v)", len(assets), err)
	}
	var bookAsset domain.MediaAsset
	var healthyVolID string
	for _, a := range assets {
		if a.RelPathDisplay == "Old/Book.cbz" {
			bookAsset = a
		} else {
			healthyVolID = a.VolumeID
		}
	}
	bookDigest := testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, bookAsset.ID)

	// Move Old/Book.cbz -> New/Book.cbz, read entries, REMOVE New before buildDirSidecarIndex
	// so identity capture fails, then recreate New with same media inode before applyMoveComponent.
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		t.Fatal(err)
	}
	destPath := filepath.Join(destDir, "Book.cbz")
	if err := os.Rename(oldPath, destPath); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(destDir)
	if err != nil {
		t.Fatal(err)
	}
	displaced := filepath.Join(rootDir, "Displaced")
	if err := os.Rename(destDir, displaced); err != nil {
		t.Fatal(err)
	}
	rel := domain.NewPathIdentity([]byte("New/Book.cbz"))
	idx := buildDirSidecarIndex([]byte("New"), []byte(destDir), entries, eligibleSuffixesForRegistry(reg), nil)
	if err := os.Mkdir(destDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(displaced, "Book.cbz"), destPath); err != nil {
		t.Fatal(err)
	}
	bundle := idx.collectForAsset(rel, KnownSidecarState{})
	if bundle.DirComplete || bundle.DirFileInfo != nil {
		t.Fatalf("expected incomplete bundle with nil DirFileInfo on failed identity capture, got %+v", bundle)
	}
	fi, err := os.Stat(destPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: bookAsset, TargetRootID: root.ID,
		Inspected: InspectedFile{
			RelPath:    rel,
			Format:     domain.MediaFormatCBZ,
			Size:       fi.Size(),
			Mtime:      normalizeMtime(fi.ModTime()),
			DigestKind: domain.DigestKindXXH364Partial,
			Digest:     bookDigest,
			PageCount:  1,
			Sidecars:   &bundle,
		},
	}}); err != nil {
		t.Fatalf("applyMoveComponent failed: %v", err)
	}
	// Owned title from Old/Book.xml MUST NOT have been pruned when directory identity capture failed!
	if vol, _ := cw.GetVolumeByID(ctx, bookAsset.VolumeID); vol.Title == nil || *vol.Title != "Keep On Missing DirID" {
		t.Fatalf("failed directory identity capture wrongly pruned owned title: %+v", vol)
	}

	// Healthy neighbor updates cleanly while clean retry scan releases Old/Book.xml owned title.
	writeTestFile(t, healthyXML, []byte(`<ComicInfo><Series>Healthy</Series><Title>Healthy V2</Title></ComicInfo>`))
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}
	if hv, _ := cw.GetVolumeByID(ctx, healthyVolID); hv.Title == nil || *hv.Title != "Healthy V2" {
		t.Fatalf("healthy neighbor failed to refresh: %+v", hv)
	}
	if vol, _ := cw.GetVolumeByID(ctx, bookAsset.VolumeID); vol.Title != nil {
		t.Fatalf("clean retry scan should release old owned title, got %q", *vol.Title)
	}
}
