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
