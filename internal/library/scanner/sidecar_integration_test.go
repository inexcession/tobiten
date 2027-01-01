package scanner_test

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func sidecarHashFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func makeSidecarCBZ(t *testing.T, path, comicInfoXML string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if w, err := zw.Create("001.png"); err != nil {
		t.Fatal(err)
	} else if _, err := w.Write([]byte("\x89PNG\r\n\x1a\npage1")); err != nil {
		t.Fatal(err)
	}
	if comicInfoXML != "" {
		if w, err := zw.Create("ComicInfo.xml"); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte(comicInfoXML)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func writeSidecarText(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func newSidecarTestFormats(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(epub.Format()); err != nil {
		t.Fatal(err)
	}
	return reg
}

func seedSidecarLibrary(ctx context.Context, t *testing.T, db *testdb.TestDB, name, rootDir string, chain []domain.ResolverName) (domain.Library, domain.LibraryRoot) {
	t.Helper()
	tx := postgres.NewTransactor(db.Pool)
	if len(chain) == 0 {
		chain = domain.DefaultResolverChain()
	}
	var lib domain.Library
	var root domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{
			Name:          name,
			Mode:          domain.LibraryModeVirtual,
			ResolverChain: chain,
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
		t.Fatalf("seedSidecarLibrary: %v", err)
	}
	return lib, root
}

func TestSidecarIntegration_MylarLifecycleRestartLocksAndIsolation(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	seriesDir := filepath.Join(rootDir, "Saga")
	mixedPath := filepath.Join(seriesDir, "Other.cbz")
	sagaPath := filepath.Join(seriesDir, "Saga v01.cbz")

	makeSidecarCBZ(t, sagaPath, `<ComicInfo><Series>Saga</Series><Number>1</Number><Title>Ch1</Title></ComicInfo>`)
	makeSidecarCBZ(t, mixedPath, `<ComicInfo><Series>Other</Series><Number>1</Number><Title>Other1</Title></ComicInfo>`)
	sagaOrigHash := sidecarHashFile(t, sagaPath)
	mixedOrigHash := sidecarHashFile(t, mixedPath)
	sagaOrigInfo, _ := os.Stat(sagaPath)

	lib, root := seedSidecarLibrary(ctx, t, db, "Mylar Life", rootDir, nil)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	newSc := func(ts time.Time) *scanner.Scanner {
		sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{
			Now: func() time.Time { return ts },
		})
		if err != nil {
			t.Fatal(err)
		}
		return sc
	}
	formats := newSidecarTestFormats(t)

	// 1. Initial scan without sidecars.
	if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 1: %v", err)
	}
	sagaSeriesID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'Saga'`, lib.ID)
	otherSeriesID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'Other'`, lib.ID)
	sagaAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'Saga/Saga v01.cbz'`, root.ID)
	sagaVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, sagaAssetID)
	origDigest := testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, sagaAssetID)

	// Seed a manual unrelated external_id and lock age_rating on Saga.
	if _, err := db.Exec(ctx, `UPDATE series SET external_ids = '{"anilist":"keep-me"}'::jsonb, age_rating = 'ManualRating', locked_fields = '{"age_rating":true}'::jsonb WHERE id = $1`, sagaSeriesID); err != nil {
		t.Fatal(err)
	}

	// 2. Add Mylar series.json matching Saga + cover artwork.
	mylarPath := filepath.Join(seriesDir, "series.json")
	fixedMT := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	mylar1 := `{"metadata":{"name":"Saga","publisher":"ImageA","imprint":"ImpA","description_text":"Series desc one","age_rating":"18+","status":"Ended","year":2012,"total_issues":54,"comicid":12345}}`
	mylar2 := `{"metadata":{"name":"Saga","publisher":"ImageB","imprint":"ImpB","description_text":"Series desc two","age_rating":"16+","status":"Ended","year":2013,"total_issues":60,"comicid":67890}}`
	if len(mylar1) != len(mylar2) {
		t.Fatalf("expected equal length fixtures: %d vs %d", len(mylar1), len(mylar2))
	}
	writeSidecarText(t, mylarPath, mylar1)
	_ = os.Chtimes(mylarPath, fixedMT, fixedMT)
	writeSidecarText(t, filepath.Join(seriesDir, "Saga v01.jpg"), "book-art")
	writeSidecarText(t, filepath.Join(seriesDir, "folder.png"), "folder-art")

	if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 2 (add mylar): %v", err)
	}

	// Saga receives series-only Mylar fields, preserving manual anilist key and locked age_rating.
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	sagaSer, err := cw.GetSeriesByID(ctx, sagaSeriesID)
	if err != nil {
		t.Fatal(err)
	}
	if sagaSer.Publisher == nil || *sagaSer.Publisher != "ImageA" ||
		sagaSer.Imprint == nil || *sagaSer.Imprint != "ImpA" ||
		sagaSer.Summary == nil || *sagaSer.Summary != "Series desc one" ||
		sagaSer.Status != domain.SeriesStatusEnded ||
		sagaSer.ReleaseYear == nil || *sagaSer.ReleaseYear != 2012 ||
		sagaSer.TotalVolumes == nil || *sagaSer.TotalVolumes != 54 ||
		sagaSer.ExternalIDs["comicvine"] != "12345" ||
		sagaSer.ExternalIDs["anilist"] != "keep-me" ||
		sagaSer.AgeRating == nil || *sagaSer.AgeRating != "ManualRating" {
		t.Fatalf("unexpected Saga series after mylar add: %+v", sagaSer)
	}

	// Volume must NEVER receive Mylar series summary or comicvine ID.
	sagaVol, err := cw.GetVolumeByID(ctx, sagaVolID)
	if err != nil {
		t.Fatal(err)
	}
	if sagaVol.Summary != nil || len(sagaVol.ExternalIDs) != 0 {
		t.Fatalf("mylar leaked into volume: %+v", sagaVol)
	}

	// Mixed-title neighbor series "Other" must NOT be enriched by Saga's series.json.
	otherSer, err := cw.GetSeriesByID(ctx, otherSeriesID)
	if err != nil {
		t.Fatal(err)
	}
	if otherSer.Publisher != nil || otherSer.Summary != nil || len(otherSer.ExternalIDs) != 0 {
		t.Fatalf("mixed-title neighbor polluted by mylar: %+v", otherSer)
	}

	// 3. Idempotent replay produces ZERO new metadata_changed or asset.modified events.
	beforeEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('series.metadata_changed','volume.metadata_changed','asset.modified')`)
	if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 3 (idempotent): %v", err)
	}
	afterEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('series.metadata_changed','volume.metadata_changed','asset.modified')`)
	if afterEvents != beforeEvents {
		t.Fatalf("idempotent scan emitted events: before=%d after=%d", beforeEvents, afterEvents)
	}

	// 4. Same-size/same-mtime replace with fresh Scanner instance (restart simulation).
	writeSidecarText(t, mylarPath, mylar2)
	_ = os.Chtimes(mylarPath, fixedMT, fixedMT)
	if _, err := newSc(now.Add(3*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 4 (same-size replace): %v", err)
	}
	sagaSer, _ = cw.GetSeriesByID(ctx, sagaSeriesID)
	if *sagaSer.Publisher != "ImageB" || *sagaSer.Summary != "Series desc two" || sagaSer.ExternalIDs["comicvine"] != "67890" || sagaSer.ExternalIDs["anilist"] != "keep-me" {
		t.Fatalf("same-size replace failed: %+v", sagaSer)
	}

	// 5. Indeterminate Mylar (escaped NUL) preserves prior values without poisoning scan.
	writeSidecarText(t, mylarPath, `{"metadata":{"name":"Saga","publisher":"Bad\u0000"}}`)
	if _, err := newSc(now.Add(4*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 5 (NUL mylar): %v", err)
	}
	sagaSer, _ = cw.GetSeriesByID(ctx, sagaSeriesID)
	if *sagaSer.Publisher != "ImageB" || sagaSer.ExternalIDs["comicvine"] != "67890" {
		t.Fatalf("indeterminate NUL mylar cleared prior values: %+v", sagaSer)
	}

	// 6. Confirmed removal releases only owned Mylar fields, preserving manual anilist key and locked age_rating.
	if err := os.Remove(mylarPath); err != nil {
		t.Fatal(err)
	}
	if _, err := newSc(now.Add(5*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 6 (remove mylar): %v", err)
	}
	sagaSer, _ = cw.GetSeriesByID(ctx, sagaSeriesID)
	if sagaSer.Publisher != nil || sagaSer.Imprint != nil || sagaSer.Summary != nil ||
		sagaSer.Status != domain.SeriesStatusOngoing || sagaSer.ReleaseYear != nil || sagaSer.TotalVolumes != nil ||
		sagaSer.ExternalIDs["comicvine"] != nil || sagaSer.ExternalIDs["anilist"] != "keep-me" ||
		sagaSer.AgeRating == nil || *sagaSer.AgeRating != "ManualRating" {
		t.Fatalf("after confirmed removal, unexpected series state: %+v", sagaSer)
	}

	// Verify media bytes, stat, digest, and zero asset.modified events.
	if sidecarHashFile(t, sagaPath) != sagaOrigHash || sidecarHashFile(t, mixedPath) != mixedOrigHash {
		t.Fatal("media bytes changed")
	}
	curInfo, _ := os.Stat(sagaPath)
	if curInfo.Size() != sagaOrigInfo.Size() || !curInfo.ModTime().Equal(sagaOrigInfo.ModTime()) {
		t.Fatal("media stat changed")
	}
	if curDig := testdb.QueryVal[string](ctx, t, db, `SELECT value FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE`, sagaAssetID); curDig != origDigest {
		t.Fatalf("asset digest changed: %s vs %s", curDig, origDigest)
	}
	if modCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.modified'`); modCount != 0 {
		t.Fatalf("expected 0 asset.modified events, got %d", modCount)
	}
}

func TestSidecarIntegration_BookComicInfoOPFCreditsEntitiesAndRollback(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	bookDir := filepath.Join(rootDir, "Shelf")
	bookPath := filepath.Join(bookDir, "Book.cbz")
	makeSidecarCBZ(t, bookPath, "")

	// Use folder-first so OPF collections become secondary memberships.
	lib, root := seedSidecarLibrary(ctx, t, db, "Book Sidecars", rootDir, []domain.ResolverName{
		domain.ResolverFolder, domain.ResolverMetadata, domain.ResolverFilename,
	})
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Basename ComicInfo sidecar with run, credits, entities.
	ciPath := filepath.Join(bookDir, "Book.ComicInfo.xml")
	writeSidecarText(t, ciPath, `<ComicInfo>
  <Series>SideSeries</Series>
  <Volume>2022</Volume>
  <Number>1</Number>
  <Title>Sidecar Book Title</Title>
  <Summary>Sidecar summary</Summary>
  <Year>2022</Year><Month>5</Month><Day>20</Day>
  <GTIN>9780000000011</GTIN>
  <Writer>Alice Writer</Writer>
  <Characters>Hero One</Characters>
</ComicInfo>`)
	// Basename OPF sidecar with secondary collection and Calibre title_sort.
	opfPath := filepath.Join(bookDir, "Book.opf")
	writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>OPF Title Should Lose</dc:title>
    <meta property="title-sort">Sort Stay On Book</meta>
    <meta name="calibre:title_sort" content="Sort Stay On Book"/>
    <meta property="belongs-to-collection" id="c1">Anthology Set</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">3</meta>
  </metadata>
</package>`)

	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 1: %v", err)
	}

	assetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1`, root.ID)
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetID)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	vol, err := cw.GetVolumeByID(ctx, volID)
	if err != nil {
		t.Fatal(err)
	}
	// ComicInfo native wins title conflict over OPF on CBZ.
	if vol.Title == nil || *vol.Title != "Sidecar Book Title" || vol.Summary == nil || *vol.Summary != "Sidecar summary" || vol.ExternalIDs["gtin"] != "9780000000011" {
		t.Fatalf("unexpected volume metadata: %+v", vol)
	}
	if credCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM credits WHERE volume_id = $1`, volID); credCount != 1 {
		t.Fatalf("expected 1 credit, got %d", credCount)
	}
	if entCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM volume_entities WHERE volume_id = $1`, volID); entCount != 1 {
		t.Fatalf("expected 1 entity link, got %d", entCount)
	}
	if secCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM series_memberships WHERE volume_id = $1 AND is_primary = FALSE`, volID); secCount != 1 {
		t.Fatalf("expected 1 OPF secondary membership under folder-first, got %d", secCount)
	}

	// Series title_sort must NOT receive Calibre title_sort.
	primarySeriesID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, volID)
	ser, _ := cw.GetSeriesByID(ctx, primarySeriesID)
	if ser.TitleSort == "Sort Stay On Book" {
		t.Fatalf("Calibre title_sort leaked onto series: %q", ser.TitleSort)
	}

	// Failure atomicity: inject a DB error during UpdateVolume on sidecar removal and verify rollback.
	if err := os.Remove(ciPath); err != nil {
		t.Fatal(err)
	}
	failingTx := &sidecarFailUpdateVolumeTx{Transactor: postgres.NewTransactor(db.Pool), failOnce: true}
	failSc, _ := scanner.NewScanner(failingTx, scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
	if _, err := failSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err == nil {
		t.Fatal("expected injected failure on UpdateVolume")
	}
	// Rollback must preserve original ComicInfo volume title and state.
	volAfterFail, _ := cw.GetVolumeByID(ctx, volID)
	if volAfterFail.Title == nil || *volAfterFail.Title != "Sidecar Book Title" {
		t.Fatalf("rollback failed: volume title changed to %v", volAfterFail.Title)
	}

	// Retry succeeds: ComicInfo removed, OPF survives and takes over title, ComicInfo credits/entities released!
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("retry scan failed: %v", err)
	}
	volAfterRetry, _ := cw.GetVolumeByID(ctx, volID)
	if volAfterRetry.Title == nil || *volAfterRetry.Title != "OPF Title Should Lose" {
		t.Fatalf("expected OPF fallback title after ComicInfo removal, got %v", volAfterRetry.Title)
	}
	if volAfterRetry.Summary != nil || volAfterRetry.ExternalIDs["gtin"] != nil {
		t.Fatalf("expected ComicInfo summary/gtin cleared, got %+v", volAfterRetry)
	}
	if credCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM credits WHERE volume_id = $1`, volID); credCount != 0 {
		t.Fatalf("expected owned ComicInfo credits cleared, got %d", credCount)
	}
	if entCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM volume_entities WHERE volume_id = $1`, volID); entCount != 0 {
		t.Fatalf("expected owned ComicInfo entities cleared, got %d", entCount)
	}
}

type sidecarFailUpdateVolumeTx struct {
	storage.Transactor
	failOnce bool
}

func (f *sidecarFailUpdateVolumeTx) WithReadCommittedTx(ctx context.Context, fn func(storage.Tx) error) error {
	return f.Transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&sidecarFailTxWrapper{Tx: tx, parent: f})
	})
}

type sidecarFailTxWrapper struct {
	storage.Tx
	parent *sidecarFailUpdateVolumeTx
}

func (w *sidecarFailTxWrapper) CatalogueWrites() storage.CatalogueWriteRepository {
	return &sidecarFailCW{CatalogueWriteRepository: w.Tx.CatalogueWrites(), parent: w.parent}
}

type sidecarFailCW struct {
	storage.CatalogueWriteRepository
	parent *sidecarFailUpdateVolumeTx
}

func (c *sidecarFailCW) UpdateVolume(ctx context.Context, v *domain.Volume) error {
	if c.parent.failOnce {
		c.parent.failOnce = false
		return errors.New("injected UpdateVolume failure")
	}
	return c.CatalogueWriteRepository.UpdateVolume(ctx, v)
}

func TestSidecarIntegration_SharedSeriesTransferOnPartialAbsence(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	seriesDir := filepath.Join(rootDir, "Shared")
	aPath := filepath.Join(seriesDir, "A v01.cbz")
	bPath := filepath.Join(seriesDir, "B v02.cbz")
	makeSidecarCBZ(t, aPath, `<ComicInfo><Series>Shared</Series><Number>1</Number></ComicInfo>`)
	makeSidecarCBZ(t, bPath, `<ComicInfo><Series>Shared</Series><Number>2</Number></ComicInfo>`)

	lib, _ := seedSidecarLibrary(ctx, t, db, "Shared Ownership", rootDir, nil)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})

	mylarPath := filepath.Join(seriesDir, "series.json")
	writeSidecarText(t, mylarPath, `{"metadata":{"name":"Shared","publisher":"SharedPub","description_text":"Shared desc"}}`)
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	seriesID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'Shared'`, lib.ID)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	ser, _ := cw.GetSeriesByID(ctx, seriesID)
	if ser.Publisher == nil || *ser.Publisher != "SharedPub" {
		t.Fatalf("expected SharedPub, got %+v", ser)
	}

	// Remove series.json: both A and B lose it, so shared series releases SharedPub cleanly.
	if err := os.Remove(mylarPath); err != nil {
		t.Fatal(err)
	}
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	ser, _ = cw.GetSeriesByID(ctx, seriesID)
	if ser.Publisher != nil || ser.Summary != nil {
		t.Fatalf("expected shared series fields released after confirmed removal, got %+v", ser)
	}
}
