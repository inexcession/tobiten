package scanner

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

func TestListedDirectoryReplacedWithSidecarBeforeIdentityCaptureAndRetry(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	suffixes := eligibleSuffixesForRegistry(reg)

	// 1. Replaced destination directory with NEW owned Book.ComicInfo.xml between
	// directory listing and identity capture; healthy neighbor in same root.
	oldDir := filepath.Join(rootDir, "Old")
	destDir := filepath.Join(rootDir, "New")
	healthyDir := filepath.Join(rootDir, "Healthy")
	oldPath := filepath.Join(oldDir, "Book.cbz")
	oldXML := filepath.Join(oldDir, "Book.xml")
	healthyPath := filepath.Join(healthyDir, "H.cbz")
	healthyXML := filepath.Join(healthyDir, "H.xml")
	writeTestFile(t, oldPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>KeepSeries</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, oldXML, []byte(`<ComicInfo><Series>KeepSeries</Series><Title>Keep On Stale Listing</Title></ComicInfo>`))
	writeTestFile(t, healthyPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>Healthy</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, healthyXML, []byte(`<ComicInfo><Series>Healthy</Series><Title>Healthy V1</Title></ComicInfo>`))

	// 2. Directory alias setup (RealA and RealB with identical Book.cbz size/mtime).
	realADir := filepath.Join(rootDir, "RealA")
	realBDir := filepath.Join(rootDir, "RealB")
	aliasDir := filepath.Join(rootDir, "Alias")
	aliasCBZBytes := makeMinimalCBZBytes(t, `<ComicInfo><Series>AliasSeries</Series><Number>1</Number></ComicInfo>`)
	fixedMT := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	for _, pair := range []struct {
		dir, title string
	}{
		{realADir, "AliasA"},
		{realBDir, "AliasB"},
	} {
		p := filepath.Join(pair.dir, "Book.cbz")
		writeTestFile(t, p, aliasCBZBytes)
		if err := os.Chtimes(p, fixedMT, fixedMT); err != nil {
			t.Fatal(err)
		}
		writeTestFile(t, filepath.Join(pair.dir, "Book.ComicInfo.xml"), []byte(`<ComicInfo><Series>AliasSeries</Series><Title>`+pair.title+`</Title></ComicInfo>`))
	}
	if err := os.Symlink(realADir, aliasDir); err != nil {
		t.Fatal(err)
	}

	// 3. Move source for new metadata & artwork slots appearing during precommit verification.
	old2Dir := filepath.Join(rootDir, "Old2")
	dest2Dir := filepath.Join(rootDir, "Dest2")
	old2Path := filepath.Join(old2Dir, "Book2.cbz")
	writeTestFile(t, old2Path, makeMinimalCBZBytes(t, `<ComicInfo><Series>SlotSeries</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, filepath.Join(old2Dir, "Book2.xml"), []byte(`<ComicInfo><Series>SlotSeries</Series><Title>Keep Until Slot Retry</Title></ComicInfo>`))

	// 4. Move source for stable empty destination control.
	old3Dir := filepath.Join(rootDir, "Old3")
	emptyDestDir := filepath.Join(rootDir, "EmptyDest")
	old3Path := filepath.Join(old3Dir, "Book3.cbz")
	writeTestFile(t, old3Path, makeMinimalCBZBytes(t, `<ComicInfo><Series>EmptyCtrlSeries</Series><Number>1</Number></ComicInfo>`))
	writeTestFile(t, filepath.Join(old3Dir, "Book3.xml"), []byte(`<ComicInfo><Series>EmptyCtrlSeries</Series><Title>Prune Stable Empty</Title></ComicInfo>`))

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var root domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{
			Name:          "Listed Dir Replacement",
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
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}
	pre, err := sc.PreCheckLibrary(ctx, lib.ID, PreCheckOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	assets, err := cw.ListAssetsByRoot(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	byRel := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		byRel[a.RelPathDisplay] = a
	}
	digestOf := func(assetID string) string {
		return testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, assetID)
	}

	// --- Subcase 1: Replaced destination before identity capture (stale listing + new Book.ComicInfo.xml) ---
	bookAsset := byRel["Old/Book.cbz"]
	healthyVolID := byRel["Healthy/H.cbz"].VolumeID
	bookDigest := digestOf(bookAsset.ID)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		t.Fatal(err)
	}
	destPath := filepath.Join(destDir, "Book.cbz")
	if err := os.Rename(oldPath, destPath); err != nil {
		t.Fatal(err)
	}
	staleEntries, err := os.ReadDir(destDir)
	if err != nil {
		t.Fatal(err)
	}
	displaced := filepath.Join(rootDir, "Displaced")
	if err := os.Rename(destDir, displaced); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(destDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(displaced, "Book.cbz"), destPath); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(destDir, "Book.ComicInfo.xml"), []byte(`<ComicInfo><Series>KeepSeries</Series><Title>Replacement Dest Title</Title></ComicInfo>`))
	staleRel := domain.NewPathIdentity([]byte("New/Book.cbz"))
	staleBundle := buildDirSidecarIndex([]byte("New"), []byte(destDir), staleEntries, suffixes, nil).collectForAsset(staleRel, KnownSidecarState{})
	destFI, err := os.Stat(destPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: bookAsset, TargetRootID: root.ID,
		Inspected: InspectedFile{
			RelPath: staleRel, Format: domain.MediaFormatCBZ, Size: destFI.Size(),
			Mtime: normalizeMtime(destFI.ModTime()), DigestKind: domain.DigestKindXXH364Partial,
			Digest: bookDigest, PageCount: 1, Sidecars: &staleBundle,
		},
	}}); err != nil {
		t.Fatalf("subcase 1 applyMoveComponent: %v", err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, bookAsset.VolumeID); vol.Title == nil || *vol.Title != "Keep On Stale Listing" {
		t.Fatalf("subcase 1: stale listing wrongly pruned old owned title: %+v", vol)
	}

	// --- Subcase 2: Directory alias replacement at collection & precommit verification boundaries ---
	aliasAsset := byRel["Alias/Book.cbz"]
	aliasRel := domain.NewPathIdentity([]byte("Alias/Book.cbz"))
	aliasKnown := KnownSidecarState{
		HasState: true,
		Slots: map[string]KnownSidecarSlot{
			string(SidecarKindComicInfoBase): {
				Kind:         SidecarKindComicInfoBase,
				RelPathBytes: []byte("Alias/Book.ComicInfo.xml"),
				Status:       SidecarStatusPresent,
			},
		},
	}
	aliasEntries, aliasDirFI, err := readDirWithIdentity([]byte(aliasDir))
	if err != nil || aliasDirFI == nil {
		t.Fatalf("subcase 2a readDirWithIdentity: err=%v dirFI=%v", err, aliasDirFI)
	}
	aliasIdx := buildDirSidecarIndexWithIdentity([]byte("Alias"), []byte(aliasDir), aliasEntries, suffixes, nil, aliasDirFI, true)
	if err := os.Remove(aliasDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realBDir, aliasDir); err != nil {
		t.Fatal(err)
	}
	replacedAtCollect := aliasIdx.collectForAsset(aliasRel, aliasKnown)
	if replacedAtCollect.DirComplete || len(replacedAtCollect.Metadata) != 1 ||
		replacedAtCollect.Metadata[0].Status != SidecarStatusIndeterminate ||
		replacedAtCollect.Metadata[0].Reason != "dir_identity_changed" {
		t.Fatalf("subcase 2a: expected dir_identity_changed at collectForAsset boundary, got %+v", replacedAtCollect)
	}

	// Subcase 2b: Retarget Alias between collectForAsset and applySidecarRefresh -> preserves AliasA.
	if err := os.Remove(aliasDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realADir, aliasDir); err != nil {
		t.Fatal(err)
	}
	aliasEntries, aliasDirFI, err = readDirWithIdentity([]byte(aliasDir))
	if err != nil || aliasDirFI == nil {
		t.Fatalf("subcase 2b readDirWithIdentity: err=%v dirFI=%v", err, aliasDirFI)
	}
	aliasBundle := buildDirSidecarIndexWithIdentity([]byte("Alias"), []byte(aliasDir), aliasEntries, suffixes, nil, aliasDirFI, true).collectForAsset(aliasRel, aliasKnown)
	aliasInfo, err := os.Stat(filepath.Join(aliasDir, "Book.cbz"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(aliasDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realBDir, aliasDir); err != nil {
		t.Fatal(err)
	}
	if err := sc.applySidecarRefresh(ctx, lib.ID, pre.Roots, plannedSidecarRefresh{
		RootID: root.ID, Existing: aliasAsset, Size: aliasInfo.Size(), Mtime: normalizeMtime(aliasInfo.ModTime()), Sidecars: aliasBundle,
	}); err != nil {
		t.Fatalf("subcase 2b applySidecarRefresh: %v", err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, aliasAsset.VolumeID); vol.Title == nil || *vol.Title != "AliasA" {
		t.Fatalf("subcase 2b: alias retarget before verify must preserve AliasA, got %+v", vol)
	}

	// --- Subcase 3: New metadata & artwork slots appearing during precommit verification (same dir inode) ---
	book2Asset := byRel["Old2/Book2.cbz"]
	book2Digest := digestOf(book2Asset.ID)
	if err := os.MkdirAll(dest2Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	dest2Path := filepath.Join(dest2Dir, "Book2.cbz")
	if err := os.Rename(old2Path, dest2Path); err != nil {
		t.Fatal(err)
	}
	dest2Entries, dest2DirFI, err := readDirWithIdentity([]byte(dest2Dir))
	if err != nil || dest2DirFI == nil {
		t.Fatalf("subcase 3 readDirWithIdentity: err=%v dirFI=%v", err, dest2DirFI)
	}
	rel2 := domain.NewPathIdentity([]byte("Dest2/Book2.cbz"))
	bundle2 := buildDirSidecarIndexWithIdentity([]byte("Dest2"), []byte(dest2Dir), dest2Entries, suffixes, nil, dest2DirFI, true).collectForAsset(rel2, KnownSidecarState{})
	if !bundle2.DirComplete || bundle2.hasActionableChange() {
		t.Fatalf("subcase 3: expected empty complete bundle before new slots, got %+v", bundle2)
	}
	// Write new metadata + artwork slots into the SAME directory inode before verification.
	writeTestFile(t, filepath.Join(dest2Dir, "Book2.ComicInfo.xml"), []byte(`<ComicInfo><Series>SlotSeries</Series><Title>Appeared During Verify</Title></ComicInfo>`))
	writeTestFile(t, filepath.Join(dest2Dir, "Book2.jpg"), []byte("\xff\xd8\xff\xd9"))
	fi2, err := os.Stat(dest2Path)
	if err != nil {
		t.Fatal(err)
	}
	inspected2 := InspectedFile{
		RelPath: rel2, Format: domain.MediaFormatCBZ, Size: fi2.Size(),
		Mtime: normalizeMtime(fi2.ModTime()), DigestKind: domain.DigestKindXXH364Partial,
		Digest: book2Digest, PageCount: 1, Sidecars: &bundle2,
	}
	verified2, mediaChanged2 := verifyInspectedBundleChecked(pre.Roots, root.ID, rel2.Bytes, inspected2)
	if mediaChanged2 || verified2.Sidecars == nil || verified2.Sidecars.DirComplete {
		t.Fatalf("subcase 3: expected DirComplete=false after new slots appeared, got mediaChanged=%v sidecars=%+v", mediaChanged2, verified2.Sidecars)
	}
	if len(verified2.Sidecars.Metadata) != 1 || verified2.Sidecars.Metadata[0].Status != SidecarStatusIndeterminate || verified2.Sidecars.Metadata[0].Reason != "source_changed" {
		t.Fatalf("subcase 3: expected new metadata slot flagged source_changed, got %+v", verified2.Sidecars.Metadata)
	}
	if len(verified2.Sidecars.Artwork) != 1 || verified2.Sidecars.Artwork[0].Status != SidecarStatusIndeterminate || verified2.Sidecars.Artwork[0].Reason != "source_changed" {
		t.Fatalf("subcase 3: expected new artwork slot flagged source_changed, got %+v", verified2.Sidecars.Artwork)
	}
	if err := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: book2Asset, TargetRootID: root.ID, Inspected: inspected2,
	}}); err != nil {
		t.Fatalf("subcase 3 applyMoveComponent: %v", err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, book2Asset.VolumeID); vol.Title == nil || *vol.Title != "Keep Until Slot Retry" {
		t.Fatalf("subcase 3: new slots during verify wrongly pruned old owned title: %+v", vol)
	}

	// --- Subcase 4: Stable empty destination control releases old owned title ---
	book3Asset := byRel["Old3/Book3.cbz"]
	book3Digest := digestOf(book3Asset.ID)
	if err := os.MkdirAll(emptyDestDir, 0o755); err != nil {
		t.Fatal(err)
	}
	emptyDestPath := filepath.Join(emptyDestDir, "Book3.cbz")
	if err := os.Rename(old3Path, emptyDestPath); err != nil {
		t.Fatal(err)
	}
	emptyEntries, emptyDirFI, err := readDirWithIdentity([]byte(emptyDestDir))
	if err != nil || emptyDirFI == nil {
		t.Fatalf("subcase 4 readDirWithIdentity: err=%v dirFI=%v", err, emptyDirFI)
	}
	rel3 := domain.NewPathIdentity([]byte("EmptyDest/Book3.cbz"))
	bundle3 := buildDirSidecarIndexWithIdentity([]byte("EmptyDest"), []byte(emptyDestDir), emptyEntries, suffixes, nil, emptyDirFI, true).collectForAsset(rel3, KnownSidecarState{})
	fi3, err := os.Stat(emptyDestPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := sc.applyMoveComponent(ctx, lib.ID, pre.Roots, []plannedMove{{
		Asset: book3Asset, TargetRootID: root.ID,
		Inspected: InspectedFile{
			RelPath: rel3, Format: domain.MediaFormatCBZ, Size: fi3.Size(),
			Mtime: normalizeMtime(fi3.ModTime()), DigestKind: domain.DigestKindXXH364Partial,
			Digest: book3Digest, PageCount: 1, Sidecars: &bundle3,
		},
	}}); err != nil {
		t.Fatalf("subcase 4 applyMoveComponent: %v", err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, book3Asset.VolumeID); vol.Title != nil {
		t.Fatalf("subcase 4: stable empty destination should release old owned title, got %q", *vol.Title)
	}

	// Clean retry scan applies Replacement Dest Title, AliasB, Appeared During Verify + Book2.jpg, and Healthy V2.
	writeTestFile(t, healthyXML, []byte(`<ComicInfo><Series>Healthy</Series><Title>Healthy V2</Title></ComicInfo>`))
	if _, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Formats: reg}); err != nil {
		t.Fatal(err)
	}
	if vol, _ := cw.GetVolumeByID(ctx, bookAsset.VolumeID); vol.Title == nil || *vol.Title != "Replacement Dest Title" {
		t.Fatalf("retry subcase 1: want Replacement Dest Title, got %+v", vol)
	}
	if vol, _ := cw.GetVolumeByID(ctx, aliasAsset.VolumeID); vol.Title == nil || *vol.Title != "AliasB" {
		t.Fatalf("retry subcase 2: want AliasB, got %+v", vol)
	}
	if vol, _ := cw.GetVolumeByID(ctx, book2Asset.VolumeID); vol.Title == nil || *vol.Title != "Appeared During Verify" {
		t.Fatalf("retry subcase 3: want Appeared During Verify, got %+v", vol)
	}
	book2State := testdb.QueryVal[string](ctx, t, db, `SELECT state::text FROM scanner_asset_sidecar_state WHERE asset_id = $1`, book2Asset.ID)
	wantArtHex := hex.EncodeToString([]byte("Dest2/Book2.jpg"))
	if !strings.Contains(book2State, wantArtHex) || !strings.Contains(book2State, `"artwork_book"`) {
		t.Fatalf("retry subcase 3: expected Dest2/Book2.jpg (%s) persisted in sidecar state, got %s", wantArtHex, book2State)
	}
	if hv, _ := cw.GetVolumeByID(ctx, healthyVolID); hv.Title == nil || *hv.Title != "Healthy V2" {
		t.Fatalf("retry healthy neighbor: want Healthy V2, got %+v", hv)
	}
}
