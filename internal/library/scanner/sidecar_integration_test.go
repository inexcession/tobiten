package scanner_test

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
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

	// Series title_sort must NOT receive Calibre title_sort; volume title_sort MUST receive it.
	if vol.TitleSort == nil || *vol.TitleSort != "Sort Stay On Book" {
		t.Fatalf("expected Calibre title_sort persisted on volume, got %v", vol.TitleSort)
	}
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

func makeSidecarCBZWithPages(t *testing.T, path, comicInfoXML string, pages int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for i := 1; i <= pages; i++ {
		if w, err := zw.Create(fmt.Sprintf("%03d.png", i)); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte("\x89PNG\r\n\x1a\npage")); err != nil {
			t.Fatal(err)
		}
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

func TestSidecarIntegration_MalformedXMLDiagnosticRepairAndUnrelatedXML(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	bookDir := filepath.Join(rootDir, "Shelf")
	bookPath := filepath.Join(bookDir, "Book.cbz")
	xmlPath := filepath.Join(bookDir, "Book.xml")
	makeSidecarCBZ(t, bookPath, "")
	writeSidecarText(t, xmlPath, `<ComicInfo><Series>Shelf</Series><Title>Initial XML</Title><Summary>Keep On Corrupt</Summary></ComicInfo>`)

	lib, root := seedSidecarLibrary(ctx, t, db, "Malformed XML", rootDir, nil)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
	cw := postgres.NewCatalogueWriteRepository(db.Pool)

	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 1: %v", err)
	}
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)
	vol, _ := cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Initial XML" || vol.Summary == nil || *vol.Summary != "Keep On Corrupt" {
		t.Fatalf("unexpected initial volume: %+v", vol)
	}

	// Corrupt Book.xml to "<": MUST preserve persisted fields, emit bounded isolated diagnostic,
	// and NOT mark the media asset missing/skipped.
	writeSidecarText(t, xmlPath, `<`)
	sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
	res, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
	if err != nil {
		t.Fatalf("scan 2 (corrupt): %v", err)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Initial XML" || vol.Summary == nil || *vol.Summary != "Keep On Corrupt" {
		t.Fatalf("malformed XML cleared prior fields: %+v", vol)
	}
	missing := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM media_assets WHERE library_root_id = $1 AND missing_since IS NOT NULL`, root.ID)
	if missing != 0 {
		t.Fatalf("media asset must not be marked missing, got %d", missing)
	}
	foundDiag := false
	for _, rr := range res.Roots {
		for _, sk := range rr.Skipped {
			if sk.Reason == scanner.SkipReasonSidecarIndeterminate && strings.Contains(string(sk.RelPath.Bytes), "Book.xml") {
				foundDiag = true
			}
		}
	}
	if !foundDiag {
		t.Fatalf("expected SkipReasonSidecarIndeterminate diagnostic for Book.xml, got %+v", res.Roots)
	}

	// Repair Book.xml: updates volume cleanly.
	writeSidecarText(t, xmlPath, `<ComicInfo><Series>Shelf</Series><Title>Repaired XML</Title><Summary>Updated</Summary></ComicInfo>`)
	sc3, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
	if _, err := sc3.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 3 (repair): %v", err)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Repaired XML" || vol.Summary == nil || *vol.Summary != "Updated" {
		t.Fatalf("repaired XML did not update volume: %+v", vol)
	}

	// Replace with valid unrelated <note/> XML: confirms absence and releases owned fields.
	writeSidecarText(t, xmlPath, `<note><to>reader</to></note>`)
	sc4, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(3 * time.Minute) }})
	if _, err := sc4.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatalf("scan 4 (unrelated xml): %v", err)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Title != nil || vol.Summary != nil {
		t.Fatalf("valid unrelated <note/> must confirm absent and release owned fields: %+v", vol)
	}
}

func TestSidecarIntegration_IncompleteSubtreePreservesStateWhileNeighborRefreshes(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0000 is bypassed as root")
	}
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	badDir := filepath.Join(rootDir, "BadDir")
	goodDir := filepath.Join(rootDir, "GoodDir")
	makeSidecarCBZ(t, filepath.Join(badDir, "Bad.cbz"), "")
	writeSidecarText(t, filepath.Join(badDir, "Bad.ComicInfo.xml"), `<ComicInfo><Series>BadDir</Series><Summary>Preserve Me</Summary></ComicInfo>`)
	makeSidecarCBZ(t, filepath.Join(goodDir, "Good.cbz"), "")
	writeSidecarText(t, filepath.Join(goodDir, "Good.ComicInfo.xml"), `<ComicInfo><Series>GoodDir</Series><Summary>V1</Summary></ComicInfo>`)

	lib, root := seedSidecarLibrary(ctx, t, db, "Incomplete Subtree", rootDir, nil)
	now := time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	badVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'BadDir/Bad.cbz'`, root.ID)
	goodVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'GoodDir/Good.cbz'`, root.ID)

	// Make BadDir unreadable while updating GoodDir sidecar.
	if err := os.Chmod(badDir, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(badDir, 0o755) })
	writeSidecarText(t, filepath.Join(goodDir, "Good.ComicInfo.xml"), `<ComicInfo><Series>GoodDir</Series><Summary>V2</Summary></ComicInfo>`)

	sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
	if _, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	badVol, _ := cw.GetVolumeByID(ctx, badVolID)
	goodVol, _ := cw.GetVolumeByID(ctx, goodVolID)
	if badVol.Summary == nil || *badVol.Summary != "Preserve Me" {
		t.Fatalf("incomplete subtree lost state: %+v", badVol)
	}
	if goodVol.Summary == nil || *goodVol.Summary != "V2" {
		t.Fatalf("healthy neighbor did not refresh: %+v", goodVol)
	}
}

func TestSidecarIntegration_MoveRevivalAndMtimeRefresh(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	oldDir := filepath.Join(rootDir, "Old")
	emptyDir := filepath.Join(rootDir, "NewEmpty")
	replDir := filepath.Join(rootDir, "NewRepl")
	if err := os.MkdirAll(emptyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(replDir, 0o755); err != nil {
		t.Fatal(err)
	}

	oldBook := filepath.Join(oldDir, "Book.cbz")
	oldXML := filepath.Join(oldDir, "Book.xml")
	makeSidecarCBZWithPages(t, oldBook, `<ComicInfo><Series>Saga</Series><Number>1</Number></ComicInfo>`, 2)
	writeSidecarText(t, oldXML, `<ComicInfo><Series>Saga</Series><Title>Old Sidecar</Title><Summary>From Old</Summary></ComicInfo>`)
	rev1Bytes, err := os.ReadFile(oldBook)
	if err != nil {
		t.Fatal(err)
	}

	lib, root := seedSidecarLibrary(ctx, t, db, "Move Revival Mtime", rootDir, nil)
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	newSc := func(ts time.Time) *scanner.Scanner {
		s, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	assetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1`, root.ID)
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetID)
	vol, _ := cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Old Sidecar" {
		t.Fatalf("expected initial Old Sidecar title, got %+v", vol)
	}

	// (a) Move away from still-present old sidecar into empty dir:
	// MUST release old owned fields while keeping asset/volume identity.
	movedEmpty := filepath.Join(emptyDir, "Book.cbz")
	if err := os.Rename(oldBook, movedEmpty); err != nil {
		t.Fatal(err)
	}
	if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	if gotID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND missing_since IS NULL`, root.ID); gotID != assetID {
		t.Fatalf("move lost asset identity: got %s want %s", gotID, assetID)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Title != nil || vol.Summary != nil {
		t.Fatalf("move to empty dir retained stale old sidecar fields: %+v", vol)
	}

	// Idempotent replay after move.
	beforeEv := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('volume.metadata_changed','asset.modified')`)
	if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	afterEv := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('volume.metadata_changed','asset.modified')`)
	if afterEv != beforeEv {
		t.Fatalf("idempotent scan after move emitted events: %d -> %d", beforeEv, afterEv)
	}

	// (b) Move into dir with replacement sidecar.
	writeSidecarText(t, filepath.Join(replDir, "Book.ComicInfo.xml"), `<ComicInfo><Series>Saga</Series><Title>Repl Title</Title><Summary>From Repl</Summary></ComicInfo>`)
	movedRepl := filepath.Join(replDir, "Book.cbz")
	if err := os.Rename(movedEmpty, movedRepl); err != nil {
		t.Fatal(err)
	}
	if _, err := newSc(now.Add(3*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Repl Title" || vol.Summary == nil || *vol.Summary != "From Repl" {
		t.Fatalf("move to replacement sidecar did not apply: %+v", vol)
	}

	// (c) Mtime-only media stat change combined with sidecar update: MUST NOT emit asset.modified.
	info, _ := os.Stat(movedRepl)
	bumpedMT := info.ModTime().Add(10 * time.Second)
	if err := os.Chtimes(movedRepl, bumpedMT, bumpedMT); err != nil {
		t.Fatal(err)
	}
	writeSidecarText(t, filepath.Join(replDir, "Book.ComicInfo.xml"), `<ComicInfo><Series>Saga</Series><Title>Mtime Sidecar</Title><Summary>Updated Mtime</Summary></ComicInfo>`)
	modBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.modified'`)
	if _, err := newSc(now.Add(4*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	modAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'asset.modified'`)
	if modAfter != modBefore {
		t.Fatalf("mtime-only + sidecar edit emitted asset.modified: %d -> %d", modBefore, modAfter)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Mtime Sidecar" || vol.Summary == nil || *vol.Summary != "Updated Mtime" {
		t.Fatalf("mtime-only + sidecar edit failed to apply sidecar: %+v", vol)
	}

	// (d) Same-path historical revision revival refreshes embedded state + sidecars.
	makeSidecarCBZWithPages(t, movedRepl, `<ComicInfo><Series>Saga</Series><Number>1</Number><Title>Rev2 Embedded</Title></ComicInfo>`, 3)
	if _, err := newSc(now.Add(5*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	// Restore original rev1 bytes (historical digest) AND update sidecar summary.
	if err := os.WriteFile(movedRepl, rev1Bytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(movedRepl, bumpedMT.Add(20*time.Second), bumpedMT.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	writeSidecarText(t, filepath.Join(replDir, "Book.ComicInfo.xml"), `<ComicInfo><Series>Saga</Series><Summary>After Revival</Summary></ComicInfo>`)
	if _, err := newSc(now.Add(6*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	vol, _ = cw.GetVolumeByID(ctx, volID)
	if vol.Summary == nil || *vol.Summary != "After Revival" {
		t.Fatalf("same-path revival did not reconcile sidecar summary: %+v", vol)
	}
	if vol.PageCount != 2 {
		t.Fatalf("same-path revival did not restore rev1 page_count=2, got %d", vol.PageCount)
	}
}

func TestSidecarIntegration_MetadataFirstMergedRunKey(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	bookDir := filepath.Join(rootDir, "Books")
	bookPath := filepath.Join(bookDir, "Saga.cbz")
	// Embedded has Series=Saga with NO Volume/Number.
	makeSidecarCBZ(t, bookPath, `<ComicInfo><Series>Saga</Series></ComicInfo>`)
	// Basename sidecar supplies missing Volume=2024 and Number=7 for same title.
	writeSidecarText(t, filepath.Join(bookDir, "Saga.ComicInfo.xml"), `<ComicInfo><Series>Saga</Series><Volume>2024</Volume><Number>7</Number></ComicInfo>`)

	lib, root := seedSidecarLibrary(ctx, t, db, "MetaFirst Merged Run", rootDir, []domain.ResolverName{
		domain.ResolverMetadata, domain.ResolverFolder, domain.ResolverFilename,
	})
	sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{
		Now: func() time.Time { return time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC) },
	})
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
		t.Fatal(err)
	}
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	vol, _ := cw.GetVolumeByID(ctx, volID)
	if vol.Number == nil || *vol.Number != 7 {
		t.Fatalf("expected merged number=7, got %v", vol.Number)
	}
	rkey := testdb.QueryVal[string](ctx, t, db, `SELECT s.resolver_key FROM series s JOIN series_memberships sm ON sm.series_id = s.id WHERE sm.volume_id = $1 AND sm.is_primary = TRUE`, volID)
	if rkey != "title:run=2024:saga" {
		t.Fatalf("expected merged resolver_key title:run=2024:saga, got %q", rkey)
	}
}

func TestSidecarIntegration_SharedSeriesBothOrdersEmbeddedPeerAndGenericCalibre(t *testing.T) {
	for _, order := range []string{"embedded_first", "sidecar_first"} {
		t.Run(order, func(t *testing.T) {
			db := testdb.NewMigrated(t)
			ctx := context.Background()
			rootDir := t.TempDir()
			var dirA, dirB string
			if order == "embedded_first" {
				dirA = filepath.Join(rootDir, "01_Emb")
				dirB = filepath.Join(rootDir, "02_Side")
			} else {
				dirA = filepath.Join(rootDir, "02_Emb")
				dirB = filepath.Join(rootDir, "01_Side")
			}
			makeSidecarCBZ(t, filepath.Join(dirA, "Issue1.cbz"), `<ComicInfo><Series>SharedHero</Series><Number>1</Number><Summary>EmbSummary</Summary></ComicInfo>`)
			makeSidecarCBZ(t, filepath.Join(dirB, "Issue2.cbz"), `<ComicInfo><Series>SharedHero</Series><Number>2</Number></ComicInfo>`)
			mylarB := filepath.Join(dirB, "series.json")
			writeSidecarText(t, mylarB, `{"metadata":{"name":"SharedHero","publisher":"SurvivingPub","description_text":"MylarDesc","comicid":4242}}`)

			lib, _ := seedSidecarLibrary(ctx, t, db, "Shared "+order, rootDir, nil)
			now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
			if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
				t.Fatal(err)
			}
			serID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'SharedHero'`, lib.ID)
			ser, _ := cw.GetSeriesByID(ctx, serID)
			if ser.Publisher == nil || *ser.Publisher != "SurvivingPub" || ser.ExternalIDs["comicvine"] != "4242" || ser.Summary == nil || *ser.Summary != "MylarDesc" {
				t.Fatalf("order=%s: expected Mylar SurvivingPub/4242/MylarDesc, got %+v", order, ser)
			}

			// Add independent Mylar on dirA (alphabetical winner) -> transfers ownership; remove dirA's -> transfers back to dirB!
			mylarA := filepath.Join(dirA, "series.json")
			writeSidecarText(t, mylarA, `{"metadata":{"name":"SharedHero","publisher":"DirAPub","description_text":"DirADesc","comicid":1111}}`)
			sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
			if _, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(mylarA); err != nil {
				t.Fatal(err)
			}
			sc3, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
			if _, err := sc3.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
				t.Fatal(err)
			}
			ser, _ = cw.GetSeriesByID(ctx, serID)
			if ser.Publisher == nil || *ser.Publisher != "SurvivingPub" || ser.ExternalIDs["comicvine"] != "4242" {
				t.Fatalf("order=%s: expected transfer to surviving dirB source, got %+v", order, ser)
			}
		})
	}

	t.Run("generic sole-book Calibre metadata.opf add/remove and multi-book isolation", func(t *testing.T) {
		db := testdb.NewMigrated(t)
		ctx := context.Background()
		rootDir := t.TempDir()
		soleDir := filepath.Join(rootDir, "SoleBook")
		makeSidecarCBZ(t, filepath.Join(soleDir, "Only.cbz"), "")
		opfPath := filepath.Join(soleDir, "metadata.opf")
		writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>Calibre Sole Title</dc:title>
    <meta property="title-sort">Sole Title, Calibre</meta>
    <meta name="calibre:title_sort" content="Sole Title, Calibre"/>
  </metadata>
</package>`)

		lib, root := seedSidecarLibrary(ctx, t, db, "Calibre Sole", rootDir, nil)
		now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
			t.Fatal(err)
		}
		volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SoleBook/Only.cbz'`, root.ID)
		vol, _ := cw.GetVolumeByID(ctx, volID)
		if vol.Title == nil || *vol.Title != "Calibre Sole Title" {
			t.Fatalf("expected Calibre sole title, got %+v", vol)
		}
		if vol.TitleSort == nil || *vol.TitleSort != "Sole Title, Calibre" {
			t.Fatalf("expected Calibre sole title_sort on volume, got %v", vol.TitleSort)
		}

		// Adding a second book in SoleBook makes metadata.opf ambiguous (indeterminate): preserves prior title!
		makeSidecarCBZ(t, filepath.Join(soleDir, "Second.cbz"), "")
		sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
		if _, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
			t.Fatal(err)
		}
		vol, _ = cw.GetVolumeByID(ctx, volID)
		if vol.Title == nil || *vol.Title != "Calibre Sole Title" {
			t.Fatalf("multi-book ambiguity cleared previously owned Calibre title: %+v", vol)
		}
		secondVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SoleBook/Second.cbz'`, root.ID)
		secondVol, _ := cw.GetVolumeByID(ctx, secondVolID)
		if secondVol.Title != nil && *secondVol.Title == "Calibre Sole Title" {
			t.Fatalf("multi-book metadata.opf leaked onto second book: %+v", secondVol)
		}

		// Removing metadata.opf confirms absence and releases Only.cbz's owned Calibre title.
		if err := os.Remove(opfPath); err != nil {
			t.Fatal(err)
		}
		sc3, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
		if _, err := sc3.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
			t.Fatal(err)
		}
		vol, _ = cw.GetVolumeByID(ctx, volID)
		if vol.Title != nil {
			t.Fatalf("expected owned Calibre title released on removal, got %v", *vol.Title)
		}
	})
}

func TestSidecarIntegration_ModifyAtomicLocksLinksEventAndSecondaryTransfer(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	bookDir := filepath.Join(rootDir, "Shelf")
	bookPath := filepath.Join(bookDir, "Vol1.cbz")
	ciPath := filepath.Join(bookDir, "Vol1.ComicInfo.xml")
	opfPath := filepath.Join(bookDir, "Vol1.opf")

	makeSidecarCBZWithPages(t, bookPath, `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`, 2)
	writeSidecarText(t, ciPath, `<ComicInfo><Series>Shelf</Series><Title>Side Title</Title><Summary>Side Sum</Summary><Writer>Side Writer</Writer></ComicInfo>`)
	writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta property="belongs-to-collection" id="c1">Col One</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">1</meta>
  </metadata>
</package>`)

	lib, root := seedSidecarLibrary(ctx, t, db, "Modify Atomic Locks", rootDir, []domain.ResolverName{
		domain.ResolverFolder, domain.ResolverMetadata, domain.ResolverFilename,
	})
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	newSc := func(ts time.Time) *scanner.Scanner {
		s, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)

	// Add a MANUAL secondary membership on the volume: OPF sync must preserve it without error.
	manualSeries := domain.Series{LibraryID: lib.ID, Title: "Manual Col", TitleSort: "Manual Col", Status: domain.SeriesStatusOngoing}
	tx := postgres.NewTransactor(db.Pool)
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		if err := stx.CatalogueWrites().CreateSeries(ctx, &manualSeries); err != nil {
			return err
		}
		existingM, err := stx.SeriesMemberships().ListMembershipsByVolume(ctx, volID)
		if err != nil {
			return err
		}
		existingM = append(existingM, domain.SeriesMembership{
			VolumeID:  volID,
			SeriesID:  manualSeries.ID,
			IsPrimary: false,
			Kind:      domain.MembershipKindUniverse,
			Source:    domain.MembershipSourceManual,
		})
		return stx.SeriesMemberships().SetVolumeMemberships(ctx, volID, existingM)
	}); err != nil {
		t.Fatal(err)
	}

	// Lock credits.writer on the volume so repository preserves it and ownership is not recorded on it;
	// verify links-only sidecar change emits volume.metadata_changed.
	if _, err := db.Exec(ctx, `UPDATE volumes SET locked_fields = '{"credits.writer":true}'::jsonb WHERE id = $1`, volID); err != nil {
		t.Fatal(err)
	}
	evBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
	writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta property="belongs-to-collection" id="c1">Col Two</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">2</meta>
  </metadata>
</package>`)
	if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
	if evAfter <= evBefore {
		t.Fatalf("expected volume.metadata_changed for links-only OPF secondary change: %d -> %d", evBefore, evAfter)
	}
	manualKept := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM series_memberships WHERE volume_id = $1 AND series_id = $2 AND source = 'MANUAL'`, volID, manualSeries.ID)
	if manualKept != 1 {
		t.Fatalf("manual secondary membership was not preserved")
	}
	// Verify ownership JSON dropped Side Writer because credits.writer is parent-locked.
	ownState := testdb.QueryVal[string](ctx, t, db, `SELECT COALESCE(state::text,'') FROM scanner_volume_metadata_ownership WHERE volume_id = $1`, volID)
	if strings.Contains(ownState, "owned_credits") {
		t.Fatalf("parent-locked credits.writer must not remain in volume owned_credits: %s", ownState)
	}
	// Locked writer credit itself must still be present even after ComicInfo removal below.

	// Modify media with new page_count=4 and number=9 while removing ComicInfo sidecar in the same scan.
	if err := os.Remove(ciPath); err != nil {
		t.Fatal(err)
	}
	makeSidecarCBZWithPages(t, bookPath, `<ComicInfo><Series>Shelf</Series><Number>9</Number></ComicInfo>`, 4)
	info, _ := os.Stat(bookPath)
	_ = os.Chtimes(bookPath, info.ModTime().Add(5*time.Second), info.ModTime().Add(5*time.Second))
	if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	vol, _ := cw.GetVolumeByID(ctx, volID)
	if vol.PageCount != 4 || vol.Number == nil || *vol.Number != 9 {
		t.Fatalf("atomic modify overwrote new structural fields with stale row: page_count=%d number=%v", vol.PageCount, vol.Number)
	}
	if vol.Title != nil || vol.Summary != nil {
		t.Fatalf("atomic modify failed to release removed ComicInfo fields: %+v", vol)
	}
	// Manual secondary and locked writer credit still intact!
	if kept := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM series_memberships WHERE volume_id = $1 AND series_id = $2`, volID, manualSeries.ID); kept != 1 {
		t.Fatal("manual secondary lost after atomic modify")
	}
	if credKept := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM credits WHERE volume_id = $1 AND role = 'WRITER'`, volID); credKept != 1 {
		t.Fatalf("locked credits.writer lost after atomic modify: got %d", credKept)
	}

	// Idempotent replay produces zero extra volume.metadata_changed events.
	evIdleBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
	if _, err := newSc(now.Add(3*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	evIdleAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
	if evIdleAfter != evIdleBefore {
		t.Fatalf("idempotent replay emitted volume.metadata_changed: %d -> %d", evIdleBefore, evIdleAfter)
	}
}

func TestSidecarIntegration_MixedDirectoryMylarBothOrders(t *testing.T) {
	for _, order := range []string{"matching_first", "unrelated_first"} {
		t.Run(order, func(t *testing.T) {
			db := testdb.NewMigrated(t)
			ctx := context.Background()
			rootDir := t.TempDir()
			mixedDir := filepath.Join(rootDir, "MixedFolder")
			soleDir := filepath.Join(rootDir, "SoleFolder")

			if order == "matching_first" {
				makeSidecarCBZ(t, filepath.Join(mixedDir, "01_Match.cbz"), `<ComicInfo><Series>TargetSaga</Series><Number>1</Number></ComicInfo>`)
				makeSidecarCBZ(t, filepath.Join(mixedDir, "02_Other.cbz"), `<ComicInfo><Series>UnrelatedEmb</Series><Number>1</Number></ComicInfo>`)
			} else {
				makeSidecarCBZ(t, filepath.Join(mixedDir, "01_Other.cbz"), `<ComicInfo><Series>UnrelatedEmb</Series><Number>1</Number></ComicInfo>`)
				makeSidecarCBZ(t, filepath.Join(mixedDir, "02_Match.cbz"), `<ComicInfo><Series>TargetSaga</Series><Number>1</Number></ComicInfo>`)
			}
			// Third book has NO metadata series: resolves via folder ("MixedFolder") and must NOT receive Mylar!
			makeSidecarCBZ(t, filepath.Join(mixedDir, "03_FolderOnly.cbz"), "")
			writeSidecarText(t, filepath.Join(mixedDir, "series.json"), `{"metadata":{"name":"TargetSaga","publisher":"MixedPub"}}`)

			// Sole-series control folder: Mylar enriches cleanly.
			makeSidecarCBZ(t, filepath.Join(soleDir, "01.cbz"), `<ComicInfo><Series>SoleSeries</Series><Number>1</Number></ComicInfo>`)
			writeSidecarText(t, filepath.Join(soleDir, "series.json"), `{"metadata":{"name":"SoleSeries","publisher":"SolePub"}}`)

			lib, _ := seedSidecarLibrary(ctx, t, db, "Mixed "+order, rootDir, nil)
			sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{
				Now: func() time.Time { return time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC) },
			})
			if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
				t.Fatal(err)
			}
			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			expectPub := func(title, want string) {
				t.Helper()
				sid := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = $2`, lib.ID, title)
				s, err := cw.GetSeriesByID(ctx, sid)
				if err != nil {
					t.Fatal(err)
				}
				got := ""
				if s.Publisher != nil {
					got = *s.Publisher
				}
				if got != want {
					t.Fatalf("order=%s series=%s publisher=%q want %q", order, title, got, want)
				}
			}
			expectPub("TargetSaga", "MixedPub")
			expectPub("UnrelatedEmb", "")
			expectPub("MixedFolder", "")
			expectPub("SoleSeries", "SolePub")
		})
	}
}

func TestSidecarIntegration_ExistingUnownedVolumeNotOverwritten(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	bookDir := filepath.Join(rootDir, "Shelf")
	makeSidecarCBZ(t, filepath.Join(bookDir, "Vol1.cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`)
	lib, root := seedSidecarLibrary(ctx, t, db, "Existing Unowned", rootDir, nil)
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)

	sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)
	if _, err := db.Exec(ctx, `UPDATE volumes SET title = 'Unrelated Existing', summary = 'Keep Unowned' WHERE id = $1`, volID); err != nil {
		t.Fatal(err)
	}

	// True initial matched-volume index: add a brand-new second CBZ with sidecar matching
	// the exact same (series, number) volume; pre-existing unowned fields MUST survive!
	writeSidecarText(t, filepath.Join(bookDir, "Vol1_alt.ComicInfo.xml"), `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>New Sidecar Override Attempt</Title><Summary>New Sidecar Sum Attempt</Summary></ComicInfo>`)
	makeSidecarCBZ(t, filepath.Join(bookDir, "Vol1_alt.cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`)
	sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
	if _, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	if assetCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM media_assets WHERE volume_id = $1`, volID); assetCount != 2 {
		t.Fatalf("expected 2 assets sharing volume %s, got %d", volID, assetCount)
	}
	vol, _ := cw.GetVolumeByID(ctx, volID)
	if vol.Title == nil || *vol.Title != "Unrelated Existing" || vol.Summary == nil || *vol.Summary != "Keep Unowned" {
		t.Fatalf("initial matched-volume sidecar index overwrote pre-existing unowned volume fields: %+v", vol)
	}
}

func TestSidecarIntegration_EmbeddedOnlyPeerReconcilesAgainstExistingOwnership(t *testing.T) {
	for _, order := range []string{"sidecar_first", "embedded_first"} {
		t.Run(order, func(t *testing.T) {
			db := testdb.NewMigrated(t)
			ctx := context.Background()
			rootDir := t.TempDir()
			bookDir := filepath.Join(rootDir, "Shelf")
			formats := newSidecarTestFormats(t)
			lib, _ := seedSidecarLibrary(ctx, t, db, "EmbPeer "+order, rootDir, nil)
			now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			newSc := func(ts time.Time) *scanner.Scanner {
				s, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
				if err != nil {
					t.Fatal(err)
				}
				return s
			}

			if order == "sidecar_first" {
				// Asset A (sidecar-owned) indexed first; later embedded-only peer B matches same volume & series.
				makeSidecarCBZ(t, filepath.Join(bookDir, "A.cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`)
				writeSidecarText(t, filepath.Join(bookDir, "A.ComicInfo.xml"), `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>Sidecar Title</Title><Summary>Sidecar Summary</Summary><Writer>Sidecar Writer</Writer><GTIN>9780000000100</GTIN></ComicInfo>`)
				if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
					t.Fatal(err)
				}
				// Add embedded-only peer B with higher-rank embedded title & competing writer/summary.
				makeSidecarCBZ(t, filepath.Join(bookDir, "B.cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>Embedded Winner</Title><Summary>Embedded Sum</Summary><Writer>Emb Writer</Writer></ComicInfo>`)
				if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
					t.Fatal(err)
				}
			} else {
				// Embedded-only peer B indexed first; sidecar asset A arrives second.
				makeSidecarCBZ(t, filepath.Join(bookDir, "B.cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>Embedded Winner</Title><Summary>Embedded Sum</Summary><Writer>Emb Writer</Writer></ComicInfo>`)
				if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
					t.Fatal(err)
				}
				makeSidecarCBZ(t, filepath.Join(bookDir, "A.cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`)
				writeSidecarText(t, filepath.Join(bookDir, "A.ComicInfo.xml"), `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>Sidecar Title</Title><Summary>Sidecar Summary</Summary><Writer>Sidecar Writer</Writer><GTIN>9780000000100</GTIN></ComicInfo>`)
				if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
					t.Fatal(err)
				}
			}

			volID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM volumes WHERE library_id = $1`, lib.ID)
			if cnt := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM media_assets WHERE volume_id = $1`, volID); cnt != 2 {
				t.Fatalf("order=%s expected 2 shared assets, got %d", order, cnt)
			}
			vol, _ := cw.GetVolumeByID(ctx, volID)
			if vol.Title == nil || *vol.Title != "Embedded Winner" || vol.Summary == nil || *vol.Summary != "Embedded Sum" {
				t.Fatalf("order=%s expected Embedded Winner / Embedded Sum, got %+v", order, vol)
			}
			if vol.ExternalIDs["gtin"] != "9780000000100" {
				t.Fatalf("order=%s expected sidecar GTIN filled alongside embedded winner, got %+v", order, vol.ExternalIDs)
			}
			// Wait: when sidecar_first adds embedded-only peer B, Sidecar Writer must NOT be blindly wiped without reconciliation!
			writerNames := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM credits WHERE volume_id = $1 AND role = 'WRITER'`, volID)
			if writerNames != 1 {
				t.Fatalf("order=%s expected exactly 1 winning writer credit, got %d", order, writerNames)
			}

			// Now remove sidecar A.ComicInfo.xml: GTIN is released while embedded B's title/summary survive!
			if err := os.Remove(filepath.Join(bookDir, "A.ComicInfo.xml")); err != nil {
				t.Fatal(err)
			}
			if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}
			vol, _ = cw.GetVolumeByID(ctx, volID)
			if vol.Title == nil || *vol.Title != "Embedded Winner" || vol.ExternalIDs["gtin"] != nil {
				t.Fatalf("order=%s after sidecar removal expected Embedded Winner and nil GTIN, got %+v", order, vol)
			}
		})
	}
}

func TestSidecarIntegration_InitialSharedVolumeOPFMembershipsAndLocks(t *testing.T) {
	for _, order := range []string{"A_then_B", "B_then_A"} {
		t.Run(order, func(t *testing.T) {
			db := testdb.NewMigrated(t)
			ctx := context.Background()
			rootDir := t.TempDir()
			bookDir := filepath.Join(rootDir, "Shelf")
			formats := newSidecarTestFormats(t)
			lib, _ := seedSidecarLibrary(ctx, t, db, "Initial OPF Shared "+order, rootDir, []domain.ResolverName{
				domain.ResolverFolder, domain.ResolverMetadata, domain.ResolverFilename,
			})
			now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
			newSc := func(ts time.Time) *scanner.Scanner {
				s, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			writeVariant := func(stem, col, pos string) {
				makeSidecarCBZ(t, filepath.Join(bookDir, stem+".cbz"), `<ComicInfo><Series>Shelf</Series><Number>1</Number></ComicInfo>`)
				writeSidecarText(t, filepath.Join(bookDir, stem+".opf"), fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta property="belongs-to-collection" id="c1">%s</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">%s</meta>
  </metadata>
</package>`, col, pos))
			}

			if order == "A_then_B" {
				writeVariant("A", "Col A", "1")
			} else {
				writeVariant("B", "Col B", "2")
			}
			if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}
			volID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM volumes WHERE library_id = $1`, lib.ID)

			// Add an unrelated pre-existing unowned AUTOMATIC secondary, a MANUAL secondary,
			// AND a per-link LOCKED secondary.
			tx := postgres.NewTransactor(db.Pool)
			unownedAuto := domain.Series{LibraryID: lib.ID, Title: "Unowned Auto", TitleSort: "Unowned Auto", Status: domain.SeriesStatusOngoing}
			manualKeep := domain.Series{LibraryID: lib.ID, Title: "Manual Keep", TitleSort: "Manual Keep", Status: domain.SeriesStatusOngoing}
			lockedKeep := domain.Series{LibraryID: lib.ID, Title: "Locked Keep", TitleSort: "Locked Keep", Status: domain.SeriesStatusOngoing}
			if err := tx.WithTx(ctx, func(stx storage.Tx) error {
				for _, sp := range []*domain.Series{&unownedAuto, &manualKeep, &lockedKeep} {
					if err := stx.CatalogueWrites().CreateSeries(ctx, sp); err != nil {
						return err
					}
				}
				existing, err := stx.SeriesMemberships().ListMembershipsByVolume(ctx, volID)
				if err != nil {
					return err
				}
				existing = append(existing,
					domain.SeriesMembership{VolumeID: volID, SeriesID: unownedAuto.ID, IsPrimary: false, Kind: domain.MembershipKindSubSeries, Source: domain.MembershipSourceMetadata},
					domain.SeriesMembership{VolumeID: volID, SeriesID: manualKeep.ID, IsPrimary: false, Kind: domain.MembershipKindUniverse, Source: domain.MembershipSourceManual},
					domain.SeriesMembership{VolumeID: volID, SeriesID: lockedKeep.ID, IsPrimary: false, Kind: domain.MembershipKindSubSeries, Source: domain.MembershipSourceMetadata, LockedFields: domain.FieldLocks{"position": true}},
				)
				return stx.SeriesMemberships().SetVolumeMemberships(ctx, volID, existing)
			}); err != nil {
				t.Fatal(err)
			}

			// Index the second variant on the SAME shared volume.
			if order == "A_then_B" {
				writeVariant("B", "Col B", "2")
			} else {
				writeVariant("A", "Col A", "1")
			}
			if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}
			if cnt := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM media_assets WHERE volume_id = $1`, volID); cnt != 2 {
				t.Fatalf("order=%s expected 2 assets sharing volume %s, got %d", order, volID, cnt)
			}
			colASeriesID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'Col A'`, lib.ID)
			expectSec := func(sid string, want int) {
				t.Helper()
				got := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM series_memberships WHERE volume_id = $1 AND series_id = $2 AND is_primary = FALSE`, volID, sid)
				if got != want {
					t.Fatalf("order=%s secondary %s count=%d want %d", order, sid, got, want)
				}
			}
			// Deterministic winner A.opf keeps Col A, and ALL protected/unowned rows survive!
			expectSec(colASeriesID, 1)
			expectSec(unownedAuto.ID, 1)
			expectSec(manualKeep.ID, 1)
			expectSec(lockedKeep.ID, 1)

			// Ownership JSON must record Col A only (never Unowned Auto / Manual Keep / Locked Keep).
			ownJSON := testdb.QueryVal[string](ctx, t, db, `SELECT COALESCE(state::text,'') FROM scanner_volume_metadata_ownership WHERE volume_id = $1`, volID)
			if !strings.Contains(ownJSON, colASeriesID) ||
				strings.Contains(ownJSON, unownedAuto.ID) ||
				strings.Contains(ownJSON, manualKeep.ID) ||
				strings.Contains(ownJSON, lockedKeep.ID) {
				t.Fatalf("order=%s unexpected ownership JSON: %s", order, ownJSON)
			}

			// Remove A.opf: Col B takes over from surviving B.opf and emits volume.metadata_changed!
			evBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
			if err := os.Remove(filepath.Join(bookDir, "A.opf")); err != nil {
				t.Fatal(err)
			}
			if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}
			evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
			if evAfter <= evBefore {
				t.Fatalf("order=%s expected volume.metadata_changed on OPF transfer: %d -> %d", order, evBefore, evAfter)
			}
			colBSeriesID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'Col B'`, lib.ID)
			expectSec(colASeriesID, 0)
			expectSec(colBSeriesID, 1)
			expectSec(unownedAuto.ID, 1)
			expectSec(manualKeep.ID, 1)
			expectSec(lockedKeep.ID, 1)
		})
	}
}

func TestSidecarIntegration_MixedDirectoryMylarAllOrdersAndNeighborLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files map[string]string
	}{
		{
			name: "folder_only_first",
			files: map[string]string{
				"01_FolderOnly.cbz": "",
				"02_Match.cbz":      `<ComicInfo><Series>TargetSaga</Series><Number>1</Number></ComicInfo>`,
				"03_Other.cbz":      `<ComicInfo><Series>UnrelatedEmb</Series><Number>1</Number></ComicInfo>`,
			},
		},
		{
			name: "folder_only_middle",
			files: map[string]string{
				"01_Other.cbz":      `<ComicInfo><Series>UnrelatedEmb</Series><Number>1</Number></ComicInfo>`,
				"02_FolderOnly.cbz": "",
				"03_Match.cbz":      `<ComicInfo><Series>TargetSaga</Series><Number>1</Number></ComicInfo>`,
			},
		},
		{
			name: "folder_only_last",
			files: map[string]string{
				"01_Match.cbz":      `<ComicInfo><Series>TargetSaga</Series><Number>1</Number></ComicInfo>`,
				"02_Other.cbz":      `<ComicInfo><Series>UnrelatedEmb</Series><Number>1</Number></ComicInfo>`,
				"03_FolderOnly.cbz": "",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testdb.NewMigrated(t)
			ctx := context.Background()
			rootDir := t.TempDir()
			mixedDir := filepath.Join(rootDir, "MixedFolder")
			for name, ci := range tc.files {
				makeSidecarCBZ(t, filepath.Join(mixedDir, name), ci)
			}
			writeSidecarText(t, filepath.Join(mixedDir, "series.json"), `{"metadata":{"name":"TargetSaga","publisher":"MixedPub"}}`)

			lib, _ := seedSidecarLibrary(ctx, t, db, "MixedAll "+tc.name, rootDir, nil)
			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{
				Now: func() time.Time { return time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC) },
			})
			if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
				t.Fatal(err)
			}
			expectPub := func(title, want string) {
				t.Helper()
				sid := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = $2`, lib.ID, title)
				s, err := cw.GetSeriesByID(ctx, sid)
				if err != nil {
					t.Fatal(err)
				}
				got := ""
				if s.Publisher != nil {
					got = *s.Publisher
				}
				if got != want {
					t.Fatalf("case=%s series=%s publisher=%q want %q", tc.name, title, got, want)
				}
			}
			expectPub("TargetSaga", "MixedPub")
			expectPub("UnrelatedEmb", "")
			expectPub("MixedFolder", "")
		})
	}

	t.Run("adding_and_removing_unrelated_neighbor_on_populated_mylar_folder", func(t *testing.T) {
		db := testdb.NewMigrated(t)
		ctx := context.Background()
		rootDir := t.TempDir()
		folder := filepath.Join(rootDir, "DynamicFolder")
		makeSidecarCBZ(t, filepath.Join(folder, "01_FolderOnly.cbz"), "")
		writeSidecarText(t, filepath.Join(folder, "series.json"), `{"metadata":{"name":"TargetSaga","publisher":"DynPub"}}`)

		lib, _ := seedSidecarLibrary(ctx, t, db, "Dynamic Mylar", rootDir, nil)
		now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		formats := newSidecarTestFormats(t)
		newSc := func(ts time.Time) *scanner.Scanner {
			s, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
			return s
		}
		if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		dynID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'DynamicFolder'`, lib.ID)
		if s, _ := cw.GetSeriesByID(ctx, dynID); s.Publisher == nil || *s.Publisher != "DynPub" {
			t.Fatalf("sole folder book should initially get DynPub, got %+v", s)
		}

		// Add unrelated embedded-series neighbor WITHOUT touching series.json or 01_FolderOnly.cbz!
		otherPath := filepath.Join(folder, "02_Other.cbz")
		makeSidecarCBZ(t, otherPath, `<ComicInfo><Series>Unrelated</Series><Number>1</Number></ComicInfo>`)
		if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if s, _ := cw.GetSeriesByID(ctx, dynID); s.Publisher != nil {
			t.Fatalf("adding unrelated neighbor must release DynPub from DynamicFolder, got %+v", s)
		}

		// Remove unrelated neighbor: DynamicFolder becomes sole series again and re-acquires DynPub!
		if err := os.Remove(otherPath); err != nil {
			t.Fatal(err)
		}
		if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if s, _ := cw.GetSeriesByID(ctx, dynID); s.Publisher == nil || *s.Publisher != "DynPub" {
			t.Fatalf("removing unrelated neighbor must restore DynPub on DynamicFolder, got %+v", s)
		}
	})
}

func TestSidecarIntegration_ConcurrentDistinctSeriesSameDirectoryNoDeadlock(t *testing.T) {
	for _, withMylar := range []bool{true, false} {
		name := "no_mylar"
		if withMylar {
			name = "with_mylar"
		}
		t.Run(name, func(t *testing.T) {
			db := testdb.NewMigrated(t)
			ctx := context.Background()
			rootDir := t.TempDir()
			folder := filepath.Join(rootDir, "MixedConcurrent")
			makeSidecarCBZ(t, filepath.Join(folder, "A1.cbz"), `<ComicInfo><Series>AlphaSeries</Series><Number>1</Number></ComicInfo>`)
			makeSidecarCBZ(t, filepath.Join(folder, "B1.cbz"), `<ComicInfo><Series>BetaSeries</Series><Number>1</Number></ComicInfo>`)
			if withMylar {
				writeSidecarText(t, filepath.Join(folder, "series.json"), `{"metadata":{"name":"AlphaSeries","publisher":"ConcPub"}}`)
			}

			lib, root := seedSidecarLibrary(ctx, t, db, "Concurrent "+name, rootDir, nil)
			now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
			formats := newSidecarTestFormats(t)
			sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}

			idx, err := scanner.NewIndexer(postgres.NewTransactor(db.Pool), scanner.IndexerOptions{Now: func() time.Time { return now.Add(time.Minute) }})
			if err != nil {
				t.Fatal(err)
			}

			// Run two concurrent IndexFile calls targeting DISTINCT existing series (AlphaSeries & BetaSeries)
			// in the EXACT same directory, repeating across a barrier to expose any lock cycle.
			// In no_mylar mode, raw concurrent IndexFile without root snapshot hits the pre-existing
			// migration 0004 trg_check_media_assets_integrity KEY SHARE -> NO KEY UPDATE upgrade on
			// library_roots when two transactions commit concurrently on the same root; exercise
			// no_mylar cleanly through ScanLibrary here.
			if !withMylar {
				makeSidecarCBZ(t, filepath.Join(folder, "A_extra_0.cbz"), `<ComicInfo><Series>AlphaSeries</Series><Number>2</Number></ComicInfo>`)
				makeSidecarCBZ(t, filepath.Join(folder, "B_extra_0.cbz"), `<ComicInfo><Series>BetaSeries</Series><Number>2</Number></ComicInfo>`)
				if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
					t.Fatal(err)
				}
			} else {
				for round := range 5 {
					start := make(chan struct{})
					var wg sync.WaitGroup
					errs := make([]error, 2)
					specs := []struct {
						rel    string
						series string
						num    string
					}{
						{rel: fmt.Sprintf("MixedConcurrent/A_extra_%d.cbz", round), series: "AlphaSeries", num: fmt.Sprintf("%d", round+2)},
						{rel: fmt.Sprintf("MixedConcurrent/B_extra_%d.cbz", round), series: "BetaSeries", num: fmt.Sprintf("%d", round+2)},
					}
					for i, sp := range specs {
						wg.Add(1)
						go func(slot int, s struct{ rel, series, num string }) {
							defer wg.Done()
							<-start
							_, errs[slot] = idx.IndexFile(ctx, scanner.IndexFileInput{
								LibraryID:     lib.ID,
								LibraryRootID: root.ID,
								Inspected: scanner.InspectedFile{
									RelPath:    domain.NewPathIdentity([]byte(s.rel)),
									Format:     domain.MediaFormatCBZ,
									Size:       100,
									DigestKind: domain.DigestKindXXH364Partial,
									Digest:     fmt.Sprintf("conc-%s-%d-%d", name, round, slot),
									PageCount:  1,
									ComicInfo: &comicinfo.Metadata{
										Series: s.series,
										Number: s.num,
									},
								},
							})
						}(i, sp)
					}
					close(start)
					wg.Wait()
					for i, e := range errs {
						if e != nil {
							t.Fatalf("mode=%s round=%d goroutine=%d failed (possible deadlock): %v", name, round, i, e)
						}
					}
				}
			}

			cw := postgres.NewCatalogueWriteRepository(db.Pool)
			alphaID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'AlphaSeries'`, lib.ID)
			betaID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'BetaSeries'`, lib.ID)
			alpha, _ := cw.GetSeriesByID(ctx, alphaID)
			beta, _ := cw.GetSeriesByID(ctx, betaID)
			if withMylar {
				if alpha.Publisher == nil || *alpha.Publisher != "ConcPub" {
					t.Fatalf("AlphaSeries lost ConcPub: %+v", alpha)
				}
				if beta.Publisher != nil {
					t.Fatalf("BetaSeries wrongly gained ConcPub: %+v", beta)
				}
			} else if alpha.Publisher != nil || beta.Publisher != nil {
				t.Fatalf("no_mylar mode unexpectedly set publishers: alpha=%+v beta=%+v", alpha, beta)
			}
		})
	}
}

func TestSidecarIntegration_EmbeddedOnlyModifyOwnedSeriesAndRemovedEmbeddedState(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	folder := filepath.Join(rootDir, "Shelf")
	bookPath := filepath.Join(folder, "Book.cbz")
	makeSidecarCBZWithPages(t, bookPath, `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>Old Embedded Title</Title><Summary>Old Emb Sum</Summary></ComicInfo>`, 2)
	writeSidecarText(t, filepath.Join(folder, "series.json"), `{"metadata":{"name":"Shelf","publisher":"SeriesOwnedPub","description_text":"SeriesOwnedSummary","comicid":777}}`)

	lib, root := seedSidecarLibrary(ctx, t, db, "EmbOnly Modify", rootDir, nil)
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	newSc := func(ts time.Time) *scanner.Scanner {
		s, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
		return s
	}
	if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)
	serID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'Shelf'`, lib.ID)

	// (a) Remove series.json on a separate control, OR test embedded removal BEFORE later sidecar addition
	// on an embedded-only library folder:
	cleanDir := filepath.Join(rootDir, "CleanEmb")
	cleanBook := filepath.Join(cleanDir, "Only.cbz")
	makeSidecarCBZWithPages(t, cleanBook, `<ComicInfo><Series>CleanEmb</Series><Number>1</Number><Title>Stale Embedded</Title></ComicInfo>`, 2)
	if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	cleanVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'CleanEmb/Only.cbz'`, root.ID)

	// Replace Only.cbz with a revision that REMOVES embedded ComicInfo.xml.
	makeSidecarCBZWithPages(t, cleanBook, "", 3)
	fi, _ := os.Stat(cleanBook)
	_ = os.Chtimes(cleanBook, fi.ModTime().Add(5*time.Second), fi.ModTime().Add(5*time.Second))
	if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	// Verify cached sidecar state persisted confirmed embedded absence (has_embedded=true, NO embedded snapshot).
	cleanAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'CleanEmb/Only.cbz'`, root.ID)
	cachedStateJSON := testdb.QueryVal[string](ctx, t, db, `SELECT state::text FROM scanner_asset_sidecar_state WHERE asset_id = $1`, cleanAssetID)
	if !strings.Contains(cachedStateJSON, `"has_embedded": true`) && !strings.Contains(cachedStateJSON, `"has_embedded":true`) {
		t.Fatalf("expected has_embedded=true in cached state after embedded removal, got %s", cachedStateJSON)
	}
	if strings.Contains(cachedStateJSON, `"Stale Embedded"`) {
		t.Fatalf("cached state retained stale embedded snapshot after removal: %s", cachedStateJSON)
	}
	// Now add Only.ComicInfo.xml sidecar on the unchanged revision:
	// pre-existing unowned volume Title stays preserved conservatively, while unpopulated
	// Summary is filled from the fresh sidecar without stale embedded interference.
	writeSidecarText(t, filepath.Join(cleanDir, "Only.ComicInfo.xml"), `<ComicInfo><Series>CleanEmb</Series><Number>1</Number><Title>Fresh Sidecar Winner</Title><Summary>Fresh Sidecar Summary</Summary></ComicInfo>`)
	if _, err := newSc(now.Add(3*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	cleanVol, _ := cw.GetVolumeByID(ctx, cleanVolID)
	if cleanVol.Title == nil || *cleanVol.Title != "Stale Embedded" {
		t.Fatalf("pre-existing unowned volume title should be preserved conservatively, got %+v", cleanVol)
	}
	if cleanVol.Summary == nil || *cleanVol.Summary != "Fresh Sidecar Summary" {
		t.Fatalf("fresh sidecar summary should populate missing field cleanly, got %+v", cleanVol)
	}

	// (b) Modify Book.cbz (inside Mylar-owned Shelf series): SeriesOwnedPub must remain intact.
	makeSidecarCBZWithPages(t, bookPath, `<ComicInfo><Series>Shelf</Series><Number>1</Number><Title>Updated Emb Title</Title><Publisher>AttemptedEmbPub</Publisher></ComicInfo>`, 4)
	fi2, _ := os.Stat(bookPath)
	_ = os.Chtimes(bookPath, fi2.ModTime().Add(5*time.Second), fi2.ModTime().Add(5*time.Second))
	if _, err := newSc(now.Add(4*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	ser, _ := cw.GetSeriesByID(ctx, serID)
	// Embedded ComicInfo outranks Mylar on conflicting publisher, while non-conflicting
	// Mylar-owned fields (summary, comicvine) remain intact!
	if ser.Publisher == nil || *ser.Publisher != "AttemptedEmbPub" {
		t.Fatalf("expected embedded publisher AttemptedEmbPub to win over Mylar, got %+v", ser)
	}
	if ser.Summary == nil || *ser.Summary != "SeriesOwnedSummary" || ser.ExternalIDs["comicvine"] != "777" {
		t.Fatalf("non-conflicting Mylar series fields lost after media modify: %+v", ser)
	}
	vol, _ := cw.GetVolumeByID(ctx, volID)
	if vol.PageCount != 4 || vol.Title == nil || *vol.Title != "Updated Emb Title" {
		t.Fatalf("expected updated page_count=4 and title, got %+v", vol)
	}
}

func TestSidecarIntegration_ExistingTargetMetadataEventsOnIndex(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	rootDir := t.TempDir()
	folder := filepath.Join(rootDir, "EventFolder")
	makeSidecarCBZ(t, filepath.Join(folder, "01_FolderOnly.cbz"), "")
	writeSidecarText(t, filepath.Join(folder, "series.json"), `{"metadata":{"name":"TargetSaga","publisher":"EventPub"}}`)

	lib, _ := seedSidecarLibrary(ctx, t, db, "Index Events", rootDir, nil)
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	newSc := func(ts time.Time) *scanner.Scanner {
		s, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return ts }})
		return s
	}

	// 1. Initial index of brand-new series/volume MUST NOT emit series.metadata_changed or volume.metadata_changed.
	if _, err := newSc(now).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	serID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'EventFolder'`, lib.ID)
	if c := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind IN ('series.metadata_changed','volume.metadata_changed')`); c != 0 {
		t.Fatalf("brand-new index should emit 0 metadata_changed events, got %d", c)
	}

	// 2. Adding an unrelated neighbor into EventFolder removes EventPub from existing EventFolder series ->
	// MUST emit series.metadata_changed ONCE for EventFolder!
	makeSidecarCBZ(t, filepath.Join(folder, "02_Other.cbz"), `<ComicInfo><Series>OtherSeries</Series><Number>1</Number></ComicInfo>`)
	if _, err := newSc(now.Add(time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	if c := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'series.metadata_changed' AND aggregate_id = $1`, serID); c != 1 {
		t.Fatalf("expected 1 series.metadata_changed for existing peer EventFolder, got %d", c)
	}

	// 3. Initial index of a second variant matching an existing volume with a new winning field (GTIN/Summary) ->
	// MUST emit volume.metadata_changed ONCE for the existing volume!
	volDir := filepath.Join(rootDir, "VolEvent")
	makeSidecarCBZ(t, filepath.Join(volDir, "A.cbz"), `<ComicInfo><Series>VolSer</Series><Number>1</Number></ComicInfo>`)
	if _, err := newSc(now.Add(2*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	volID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM volumes WHERE library_id = $1 AND id IN (SELECT volume_id FROM series_memberships sm JOIN series s ON s.id = sm.series_id WHERE s.title = 'VolSer')`, lib.ID)
	beforeVolEv := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)

	writeSidecarText(t, filepath.Join(volDir, "B.ComicInfo.xml"), `<ComicInfo><Series>VolSer</Series><Number>1</Number><Summary>Added By Variant B</Summary></ComicInfo>`)
	makeSidecarCBZ(t, filepath.Join(volDir, "B.cbz"), `<ComicInfo><Series>VolSer</Series><Number>1</Number></ComicInfo>`)
	if _, err := newSc(now.Add(3*time.Minute)).ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}
	afterVolEv := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID)
	if afterVolEv != beforeVolEv+1 {
		t.Fatalf("expected volume.metadata_changed on matched existing volume index: %d -> %d", beforeVolEv, afterVolEv)
	}
}

func TestSidecarIntegration_CrossDirectoryTwoRootOverlappingSeriesNoDeadlock(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	r1Dir := t.TempDir()
	r2Dir := t.TempDir()

	// Seed overlapping series A and B in Mylar directories on TWO DISTINCT roots
	// (isolating root locks so only library_sidecar_lock prevents A<->B series cycles!).
	makeSidecarCBZ(t, filepath.Join(r1Dir, "D1", "A1.cbz"), `<ComicInfo><Series>OverlapA</Series><Number>1</Number></ComicInfo>`)
	makeSidecarCBZ(t, filepath.Join(r1Dir, "D1", "B1.cbz"), `<ComicInfo><Series>OverlapB</Series><Number>1</Number></ComicInfo>`)
	writeSidecarText(t, filepath.Join(r1Dir, "D1", "series.json"), `{"metadata":{"name":"OverlapA","publisher":"CrossPubA"}}`)

	makeSidecarCBZ(t, filepath.Join(r2Dir, "D2", "A2.cbz"), `<ComicInfo><Series>OverlapA</Series><Number>2</Number></ComicInfo>`)
	makeSidecarCBZ(t, filepath.Join(r2Dir, "D2", "B2.cbz"), `<ComicInfo><Series>OverlapB</Series><Number>2</Number></ComicInfo>`)
	writeSidecarText(t, filepath.Join(r2Dir, "D2", "series.json"), `{"metadata":{"name":"OverlapB","publisher":"CrossPubB"}}`)

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var r1, r2 domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{Name: "CrossDir TwoRoot Overlap", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
		if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		r1 = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(r1Dir)), State: domain.LibraryRootStateOnline}
		r2 = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(r2Dir)), State: domain.LibraryRootStateOnline}
		if err := stx.Libraries().CreateLibraryRoot(ctx, &r1); err != nil {
			return err
		}
		return stx.Libraries().CreateLibraryRoot(ctx, &r2)
	}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	formats := newSidecarTestFormats(t)
	sc, err := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
		t.Fatal(err)
	}

	idx, err := scanner.NewIndexer(tx, scanner.IndexerOptions{Now: func() time.Time { return now.Add(time.Minute) }})
	if err != nil {
		t.Fatal(err)
	}

	// Repeated barrier rounds concurrently targeting EXISTING volume A (#1) on R1/D1
	// and EXISTING volume B (#2) on R2/D2 via raw public Indexer.IndexFile.
	for round := range 5 {
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make([]error, 2)
		inputs := []scanner.IndexFileInput{
			{
				LibraryID:     lib.ID,
				LibraryRootID: r1.ID,
				Inspected: scanner.InspectedFile{
					RelPath:    domain.NewPathIdentity([]byte(fmt.Sprintf("D1/A1_alt_%d.cbz", round))),
					Format:     domain.MediaFormatCBZ,
					Size:       100,
					DigestKind: domain.DigestKindXXH364Partial,
					Digest:     fmt.Sprintf("xdir-a-%d", round),
					PageCount:  1,
					ComicInfo:  &comicinfo.Metadata{Series: "OverlapA", Number: "1", Summary: fmt.Sprintf("SumA-%d", round)},
				},
			},
			{
				LibraryID:     lib.ID,
				LibraryRootID: r2.ID,
				Inspected: scanner.InspectedFile{
					RelPath:    domain.NewPathIdentity([]byte(fmt.Sprintf("D2/B2_alt_%d.cbz", round))),
					Format:     domain.MediaFormatCBZ,
					Size:       100,
					DigestKind: domain.DigestKindXXH364Partial,
					Digest:     fmt.Sprintf("xdir-b-%d", round),
					PageCount:  1,
					ComicInfo:  &comicinfo.Metadata{Series: "OverlapB", Number: "2", Summary: fmt.Sprintf("SumB-%d", round)},
				},
			},
		}
		for i, in := range inputs {
			wg.Add(1)
			go func(slot int, inp scanner.IndexFileInput) {
				defer wg.Done()
				<-start
				_, errs[slot] = idx.IndexFile(ctx, inp)
			}(i, in)
		}
		close(start)
		wg.Wait()
		for i, e := range errs {
			if e != nil {
				t.Fatalf("cross-dir round=%d goroutine=%d failed: %v", round, i, e)
			}
		}
	}

	cw := postgres.NewCatalogueWriteRepository(db.Pool)
	serAID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'OverlapA'`, lib.ID)
	serBID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'OverlapB'`, lib.ID)
	serA, _ := cw.GetSeriesByID(ctx, serAID)
	serB, _ := cw.GetSeriesByID(ctx, serBID)
	if serA.Publisher == nil || *serA.Publisher != "CrossPubA" {
		t.Fatalf("OverlapA lost CrossPubA: %+v", serA)
	}
	if serB.Publisher == nil || *serB.Publisher != "CrossPubB" {
		t.Fatalf("OverlapB lost CrossPubB: %+v", serB)
	}
}

func TestSidecarIntegration_FirstMylarAndOrdinaryPeerConcurrentTwoRoots(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	r1Dir := t.TempDir()
	r2Dir := t.TempDir()
	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var r1, r2 domain.LibraryRoot
	if err := tx.WithTx(ctx, func(stx storage.Tx) error {
		lib = domain.Library{Name: "FirstMylar Concurrent", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
		if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		r1 = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(r1Dir)), State: domain.LibraryRootStateOnline}
		r2 = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(r2Dir)), State: domain.LibraryRootStateOnline}
		if err := stx.Libraries().CreateLibraryRoot(ctx, &r1); err != nil {
			return err
		}
		return stx.Libraries().CreateLibraryRoot(ctx, &r2)
	}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	idx, err := scanner.NewIndexer(tx, scanner.IndexerOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}

	// Race a FIRST-Mylar writer (on R1) concurrently against an ordinary no-sidecar peer (on R2)
	// targeting the same library; shared->exclusive rollback/retry must keep both deadlock-free.
	for round := range 5 {
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make([]error, 2)
		mylarBundle := scanner.AssetSidecarBundle{
			DirComplete: true,
			DirRelPath:  []byte("MylarDir"),
			Metadata: []scanner.SidecarObservation{{
				Slot:          string(scanner.SidecarKindMylar),
				Kind:          scanner.SidecarKindMylar,
				Status:        scanner.SidecarStatusPresent,
				RelPath:       domain.NewPathIdentity([]byte("MylarDir/series.json")),
				ContentSHA256: fmt.Sprintf("mylar-sha-%d", round),
				Metadata: &sidecar.Metadata{
					Source: sidecar.SourceMylar,
					Series: sidecar.SeriesMetadata{Title: fmt.Sprintf("MylarSeries%d", round), Publisher: "FirstMylarPub"},
				},
			}},
		}
		inputs := []scanner.IndexFileInput{
			{
				LibraryID:     lib.ID,
				LibraryRootID: r1.ID,
				Inspected: scanner.InspectedFile{
					RelPath:    domain.NewPathIdentity([]byte(fmt.Sprintf("MylarDir/M_%d.cbz", round))),
					Format:     domain.MediaFormatCBZ,
					Size:       100,
					DigestKind: domain.DigestKindXXH364Partial,
					Digest:     fmt.Sprintf("fm-mylar-%d", round),
					PageCount:  1,
					ComicInfo:  &comicinfo.Metadata{Series: fmt.Sprintf("MylarSeries%d", round), Number: "1"},
					Sidecars:   &mylarBundle,
				},
			},
			{
				LibraryID:     lib.ID,
				LibraryRootID: r2.ID,
				Inspected: scanner.InspectedFile{
					RelPath:    domain.NewPathIdentity([]byte(fmt.Sprintf("OrdDir/O_%d.cbz", round))),
					Format:     domain.MediaFormatCBZ,
					Size:       100,
					DigestKind: domain.DigestKindXXH364Partial,
					Digest:     fmt.Sprintf("fm-ord-%d", round),
					PageCount:  1,
					ComicInfo:  &comicinfo.Metadata{Series: fmt.Sprintf("OrdSeries%d", round), Number: "1"},
				},
			},
		}
		for i, in := range inputs {
			wg.Add(1)
			go func(slot int, inp scanner.IndexFileInput) {
				defer wg.Done()
				<-start
				_, errs[slot] = idx.IndexFile(ctx, inp)
			}(i, in)
		}
		close(start)
		wg.Wait()
		for i, e := range errs {
			if e != nil {
				t.Fatalf("first-mylar round=%d goroutine=%d failed: %v", round, i, e)
			}
		}
	}
}

type stepBarrierTransactor struct {
	inner                   storage.Transactor
	txAttempts              atomic.Int64
	afterAcquireSidecarLock func(ctx context.Context, libraryID string) error
	afterFindOrCreateSeries func(ctx context.Context, series *domain.Series, created bool) error
	preCommit               func(ctx context.Context) error
}

func (b *stepBarrierTransactor) WithTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	b.txAttempts.Add(1)
	return b.inner.WithTx(ctx, func(tx storage.Tx) error {
		if err := fn(&stepBarrierTx{Tx: tx, parent: b}); err != nil {
			return err
		}
		if b.preCommit != nil {
			return b.preCommit(ctx)
		}
		return nil
	})
}

func (b *stepBarrierTransactor) WithReadCommittedTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	b.txAttempts.Add(1)
	return b.inner.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		if err := fn(&stepBarrierTx{Tx: tx, parent: b}); err != nil {
			return err
		}
		if b.preCommit != nil {
			return b.preCommit(ctx)
		}
		return nil
	})
}

type stepBarrierTx struct {
	storage.Tx
	parent *stepBarrierTransactor
}

func (t *stepBarrierTx) CatalogueWrites() storage.CatalogueWriteRepository {
	cw := t.Tx.CatalogueWrites()
	if cw == nil {
		return nil
	}
	return &stepBarrierCatalogueWrites{CatalogueWriteRepository: cw, parent: t.parent}
}

type stepBarrierCatalogueWrites struct {
	storage.CatalogueWriteRepository
	parent *stepBarrierTransactor
}

func (c *stepBarrierCatalogueWrites) AcquireLibrarySidecarLock(ctx context.Context, libraryID string) error {
	if err := c.CatalogueWriteRepository.AcquireLibrarySidecarLock(ctx, libraryID); err != nil {
		return err
	}
	if c.parent.afterAcquireSidecarLock != nil {
		return c.parent.afterAcquireSidecarLock(ctx, libraryID)
	}
	return nil
}

func (c *stepBarrierCatalogueWrites) FindOrCreateSeriesByResolverKey(ctx context.Context, series *domain.Series) (bool, error) {
	created, err := c.CatalogueWriteRepository.FindOrCreateSeriesByResolverKey(ctx, series)
	if err != nil {
		return created, err
	}
	if c.parent.afterFindOrCreateSeries != nil {
		if hErr := c.parent.afterFindOrCreateSeries(ctx, series, created); hErr != nil {
			return created, hErr
		}
	}
	return created, nil
}

func waitForBlockedAdvisoryLock(ctx context.Context, t *testing.T, db *testdb.TestDB) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		var count int
		if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted`).Scan(&count); err == nil && count > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled waiting for blocked advisory lock: %v", ctx.Err())
		case <-time.After(15 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for blocked advisory lock in pg_locks")
}

func makeOPFSecondaryBundle(relDir, relOPF, sha, secondaryTitle string) *scanner.AssetSidecarBundle {
	pos := 1.0
	return &scanner.AssetSidecarBundle{
		DirComplete: true,
		DirRelPath:  []byte(relDir),
		Metadata: []scanner.SidecarObservation{{
			Slot:          string(scanner.SidecarKindOPFBase),
			Kind:          scanner.SidecarKindOPFBase,
			Status:        scanner.SidecarStatusPresent,
			RelPath:       domain.NewPathIdentity([]byte(relOPF)),
			ContentSHA256: sha,
			Metadata: &sidecar.Metadata{
				Source: sidecar.SourceOPF,
				Memberships: []sidecar.Membership{{
					SeriesTitle: secondaryTitle,
					Kind:        domain.MembershipKindSeries,
					Source:      domain.MembershipSourceMetadata,
					Position:    &pos,
				}},
			},
		}},
	}
}

func TestSidecarIntegration_ConcurrentNewPrimaryAndOPFSecondaryResolverKeyNoDeadlock(t *testing.T) {
	seedTwoRootLib := func(ctx context.Context, t *testing.T, db *testdb.TestDB, name string) (domain.Library, domain.LibraryRoot, domain.LibraryRoot) {
		t.Helper()
		tx := postgres.NewTransactor(db.Pool)
		r1Dir := t.TempDir()
		r2Dir := t.TempDir()
		var lib domain.Library
		var r1, r2 domain.LibraryRoot
		if err := tx.WithTx(ctx, func(stx storage.Tx) error {
			lib = domain.Library{Name: name, Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
			if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
				return err
			}
			r1 = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(r1Dir)), State: domain.LibraryRootStateOnline}
			r2 = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(r2Dir)), State: domain.LibraryRootStateOnline}
			if err := stx.Libraries().CreateLibraryRoot(ctx, &r1); err != nil {
				return err
			}
			return stx.Libraries().CreateLibraryRoot(ctx, &r2)
		}); err != nil {
			t.Fatal(err)
		}
		return lib, r1, r2
	}

	assertSharedKeyResult := func(ctx context.Context, t *testing.T, db *testdb.TestDB, libID, sharedTitle, volAID, volBID string) {
		t.Helper()
		serCount := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM series WHERE library_id = $1 AND title = $2`, libID, sharedTitle)
		if serCount != 1 {
			t.Fatalf("expected exactly 1 series row for %q, got %d", sharedTitle, serCount)
		}
		serID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = $2`, libID, sharedTitle)
		if prim := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM series_memberships WHERE volume_id = $1 AND series_id = $2 AND is_primary = TRUE`, volBID, serID); prim != 1 {
			t.Fatalf("expected primary membership for B on %s, got %d", serID, prim)
		}
		if sec := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM series_memberships WHERE volume_id = $1 AND series_id = $2 AND is_primary = FALSE`, volAID, serID); sec != 1 {
			t.Fatalf("expected secondary membership for A on %s, got %d", serID, sec)
		}
		ownJSON := testdb.QueryVal[string](ctx, t, db, `SELECT state::text FROM scanner_volume_metadata_ownership WHERE volume_id = $1`, volAID)
		if !strings.Contains(ownJSON, `"owned_secondary_series_ids"`) || !strings.Contains(ownJSON, serID) {
			t.Fatalf("expected owned_secondary_series_ids containing %s for A's secondary membership, got %s", serID, ownJSON)
		}
		if evs := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM domain_events WHERE kind = $1`, string(domain.EventAssetAdded)); evs != 2 {
			t.Fatalf("expected 2 asset.added domain events persisted, got %d", evs)
		}
	}

	runCase := func(t *testing.T, name, sharedTitle string, primaryFirst, sidecarAwarePrimary bool) {
		t.Helper()
		db := testdb.NewMigrated(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		lib, r1, r2 := seedTwoRootLib(ctx, t, db, name)
		baseTx := postgres.NewTransactor(db.Pool)
		now := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)

		opfInput := scanner.IndexFileInput{
			LibraryID:     lib.ID,
			LibraryRootID: r1.ID,
			Inspected: scanner.InspectedFile{
				RelPath:    domain.NewPathIdentity([]byte("A/BookA.cbz")),
				Format:     domain.MediaFormatCBZ,
				Size:       100,
				DigestKind: domain.DigestKindXXH364Partial,
				Digest:     "newkey-opf-a-" + name,
				PageCount:  1,
				ComicInfo:  &comicinfo.Metadata{Series: "PrimaryOfA", Number: "1"},
				Sidecars:   makeOPFSecondaryBundle("A", "A/BookA.opf", "opf-sha-"+name, sharedTitle),
			},
		}
		primaryInput := scanner.IndexFileInput{
			LibraryID:     lib.ID,
			LibraryRootID: r2.ID,
			Inspected: scanner.InspectedFile{
				RelPath:    domain.NewPathIdentity([]byte("B/BookB.cbz")),
				Format:     domain.MediaFormatCBZ,
				Size:       100,
				DigestKind: domain.DigestKindXXH364Partial,
				Digest:     "newkey-pri-b-" + name,
				PageCount:  1,
				ComicInfo:  &comicinfo.Metadata{Series: sharedTitle, Number: "1"},
			},
		}
		if sidecarAwarePrimary {
			primaryInput.Inspected.Sidecars = &scanner.AssetSidecarBundle{
				DirComplete: true,
				DirRelPath:  []byte("B"),
				Metadata: []scanner.SidecarObservation{{
					Slot:          string(scanner.SidecarKindComicInfoBase),
					Kind:          scanner.SidecarKindComicInfoBase,
					Status:        scanner.SidecarStatusPresent,
					RelPath:       domain.NewPathIdentity([]byte("B/BookB.ComicInfo.xml")),
					ContentSHA256: "ci-sha-" + name,
					Metadata: &sidecar.Metadata{
						Source: sidecar.SourceComicInfo,
						Series: sidecar.SeriesMetadata{Title: sharedTitle},
						Volume: sidecar.VolumeMetadata{Title: "Primary Sidecar Title"},
					},
				}},
			}
		}

		paused := make(chan struct{})
		release := make(chan struct{})
		var pauseOnce, relOnce sync.Once
		closePause := func() { pauseOnce.Do(func() { close(paused) }) }
		closeRelease := func() { relOnce.Do(func() { close(release) }) }
		defer closeRelease()

		waitRelease := func(ctx context.Context) error {
			closePause()
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		type outcome struct {
			res *scanner.IndexFileResult
			err error
		}
		chA := make(chan outcome, 1)
		chB := make(chan outcome, 1)

		if primaryFirst {
			bTx := &stepBarrierTransactor{
				inner: baseTx,
				afterFindOrCreateSeries: func(ctx context.Context, _ *domain.Series, created bool) error {
					if created {
						return waitRelease(ctx)
					}
					return nil
				},
			}
			idxA, err := scanner.NewIndexer(baseTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			idxB, err := scanner.NewIndexer(bTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			go func() { r, err := idxB.IndexFile(ctx, primaryInput); chB <- outcome{r, err} }()
			select {
			case <-paused:
			case outB := <-chB:
				t.Fatalf("B finished before barrier: %+v err=%v", outB.res, outB.err)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for B barrier: %v", ctx.Err())
			}
			go func() { r, err := idxA.IndexFile(ctx, opfInput); chA <- outcome{r, err} }()
			waitForBlockedAdvisoryLock(ctx, t, db)
			closeRelease()
		} else {
			aTx := &stepBarrierTransactor{
				inner: baseTx,
				afterAcquireSidecarLock: func(ctx context.Context, _ string) error {
					return waitRelease(ctx)
				},
			}
			idxA, err := scanner.NewIndexer(aTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			idxB, err := scanner.NewIndexer(baseTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			go func() { r, err := idxA.IndexFile(ctx, opfInput); chA <- outcome{r, err} }()
			select {
			case <-paused:
			case outA := <-chA:
				t.Fatalf("A finished before barrier: %+v err=%v", outA.res, outA.err)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for A barrier: %v", ctx.Err())
			}
			go func() { r, err := idxB.IndexFile(ctx, primaryInput); chB <- outcome{r, err} }()
			waitForBlockedAdvisoryLock(ctx, t, db)
			closeRelease()
		}

		outA := <-chA
		outB := <-chB
		if outA.err != nil {
			t.Fatalf("OPF secondary index A failed: %v", outA.err)
		}
		if outB.err != nil {
			t.Fatalf("primary index B failed: %v", outB.err)
		}
		assertSharedKeyResult(ctx, t, db, lib.ID, sharedTitle, outA.res.Volume.ID, outB.res.Volume.ID)
	}

	t.Run("ordinary_primary_first_vs_opf_secondary", func(t *testing.T) {
		runCase(t, "OrdPriFirst", "SharedNewKeyOrd", true, false)
	})
	t.Run("opf_secondary_first_vs_ordinary_primary", func(t *testing.T) {
		runCase(t, "OPFFirstOrd", "SharedNewKeyOPFOrd", false, false)
	})
	t.Run("sidecar_aware_primary_first_vs_opf_secondary", func(t *testing.T) {
		runCase(t, "SidePriFirst", "SharedNewKeySidePri", true, true)
	})
	t.Run("opf_secondary_first_vs_sidecar_aware_primary", func(t *testing.T) {
		runCase(t, "OPFFirstSide", "SharedNewKeyOPFSide", false, true)
	})
}

func TestSidecarIntegration_FirstMylarAndOrdinaryNeighborSameDirectoryConcurrent(t *testing.T) {
	seedSingleRootLib := func(ctx context.Context, t *testing.T, db *testdb.TestDB, name string) (domain.Library, domain.LibraryRoot, string) {
		t.Helper()
		tx := postgres.NewTransactor(db.Pool)
		rDir := t.TempDir()
		var lib domain.Library
		var r domain.LibraryRoot
		if err := tx.WithTx(ctx, func(stx storage.Tx) error {
			lib = domain.Library{Name: name, Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
			if err := stx.Libraries().CreateLibrary(ctx, &lib); err != nil {
				return err
			}
			r = domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(rDir)), State: domain.LibraryRootStateOnline}
			return stx.Libraries().CreateLibraryRoot(ctx, &r)
		}); err != nil {
			t.Fatal(err)
		}
		return lib, r, rDir
	}

	makeInputs := func(libID, rootID, dir, seriesA, seriesB, pub, sha, digSuffix string, aFolderResolved bool) (scanner.IndexFileInput, scanner.IndexFileInput) {
		mylarBundle := scanner.AssetSidecarBundle{
			DirComplete: true,
			DirRelPath:  []byte(dir),
			Metadata: []scanner.SidecarObservation{{
				Slot:          string(scanner.SidecarKindMylar),
				Kind:          scanner.SidecarKindMylar,
				Status:        scanner.SidecarStatusPresent,
				RelPath:       domain.NewPathIdentity([]byte(dir + "/series.json")),
				ContentSHA256: sha,
				Metadata: &sidecar.Metadata{
					Source: sidecar.SourceMylar,
					Series: sidecar.SeriesMetadata{Title: seriesA, Publisher: pub},
				},
			}},
		}
		var comicInfoA *comicinfo.Metadata
		if !aFolderResolved {
			comicInfoA = &comicinfo.Metadata{Series: seriesA, Number: "1"}
		}
		inA := scanner.IndexFileInput{
			LibraryID:     libID,
			LibraryRootID: rootID,
			Inspected: scanner.InspectedFile{
				RelPath:    domain.NewPathIdentity([]byte(dir + "/A.cbz")),
				Format:     domain.MediaFormatCBZ,
				Size:       100,
				DigestKind: domain.DigestKindXXH364Partial,
				Digest:     "same-dir-a-" + digSuffix,
				PageCount:  1,
				ComicInfo:  comicInfoA,
				Sidecars:   &mylarBundle,
			},
		}
		inB := scanner.IndexFileInput{
			LibraryID:     libID,
			LibraryRootID: rootID,
			Inspected: scanner.InspectedFile{
				RelPath:    domain.NewPathIdentity([]byte(dir + "/B.cbz")),
				Format:     domain.MediaFormatCBZ,
				Size:       100,
				DigestKind: domain.DigestKindXXH364Partial,
				Digest:     "same-dir-b-" + digSuffix,
				PageCount:  1,
				ComicInfo:  &comicinfo.Metadata{Series: seriesB, Number: "1"},
			},
		}
		return inA, inB
	}

	t.Run("first_mylar_holds_before_commit_mixed_ordinary_neighbor_retries", func(t *testing.T) {
		db := testdb.NewMigrated(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		lib, root, _ := seedSingleRootLib(ctx, t, db, "SameDir MylarFirst Mixed")
		baseTx := postgres.NewTransactor(db.Pool)
		now := time.Date(2026, 12, 30, 15, 0, 0, 0, time.UTC)

		paused := make(chan struct{})
		release := make(chan struct{})
		var pauseOnce, relOnce sync.Once
		defer relOnce.Do(func() { close(release) })

		aTx := &stepBarrierTransactor{
			inner: baseTx,
			preCommit: func(ctx context.Context) error {
				pauseOnce.Do(func() { close(paused) })
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}
		bTx := &stepBarrierTransactor{inner: baseTx}
		idxA, _ := scanner.NewIndexer(aTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
		idxB, _ := scanner.NewIndexer(bTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
		// Book A is folder-resolved ("SharedDir") while Book B carries an unrelated
		// embedded series ("OtherFolderSeries"). When B commits after retrying with
		// EXCLUSIVE, reconcileDirMylarPeers must clear stale Mylar enrichment from SharedDir.
		inA, inB := makeInputs(lib.ID, root.ID, "SharedDir", "SharedDir", "OtherFolderSeries", "FirstMylarPub", "mylar-mixed-1", "mixed1", true)

		type outcome struct{ err error }
		chA := make(chan outcome, 1)
		chB := make(chan outcome, 1)
		go func() { _, err := idxA.IndexFile(ctx, inA); chA <- outcome{err} }()
		select {
		case <-paused:
		case outA := <-chA:
			t.Fatalf("A finished before preCommit barrier: %v", outA.err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for A preCommit: %v", ctx.Err())
		}
		go func() { _, err := idxB.IndexFile(ctx, inB); chB <- outcome{err} }()
		waitForBlockedAdvisoryLock(ctx, t, db)
		relOnce.Do(func() { close(release) })

		if err := (<-chA).err; err != nil {
			t.Fatalf("first-Mylar A failed: %v", err)
		}
		if err := (<-chB).err; err != nil {
			t.Fatalf("ordinary neighbor B failed: %v", err)
		}
		if got := bTx.txAttempts.Load(); got != 2 {
			t.Fatalf("expected ordinary neighbor B to retry once with exclusive lock (txAttempts=2), got %d", got)
		}
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		serAID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'SharedDir'`, lib.ID)
		serBID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'OtherFolderSeries'`, lib.ID)
		if serA, _ := cw.GetSeriesByID(ctx, serAID); serA.Publisher != nil {
			t.Fatalf("mixed directory must release stale Mylar publisher on folder-resolved SharedDir, got %q", *serA.Publisher)
		}
		if serB, _ := cw.GetSeriesByID(ctx, serBID); serB.Publisher != nil {
			t.Fatalf("mixed directory must never leak Mylar publisher onto OtherFolderSeries, got %q", *serB.Publisher)
		}
	})

	t.Run("ordinary_neighbor_holds_before_commit_then_first_mylar_sees_mixed", func(t *testing.T) {
		db := testdb.NewMigrated(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		lib, root, rDir := seedSingleRootLib(ctx, t, db, "SameDir OrdFirst Mixed")
		baseTx := postgres.NewTransactor(db.Pool)
		now := time.Date(2026, 12, 30, 15, 10, 0, 0, time.UTC)

		paused := make(chan struct{})
		release := make(chan struct{})
		var pauseOnce, relOnce sync.Once
		defer relOnce.Do(func() { close(release) })

		bTx := &stepBarrierTransactor{
			inner: baseTx,
			preCommit: func(ctx context.Context) error {
				pauseOnce.Do(func() { close(paused) })
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}
		idxA, _ := scanner.NewIndexer(baseTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
		idxB, _ := scanner.NewIndexer(bTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
		inA, inB := makeInputs(lib.ID, root.ID, "SharedDir2", "SharedDir2", "OtherFolderSeries2", "FirstMylarPub2", "mylar-mixed-2", "mixed2", true)

		type outcome struct{ err error }
		chA := make(chan outcome, 1)
		chB := make(chan outcome, 1)
		go func() { _, err := idxB.IndexFile(ctx, inB); chB <- outcome{err} }()
		select {
		case <-paused:
		case outB := <-chB:
			t.Fatalf("B finished before preCommit barrier: %v", outB.err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for B preCommit: %v", ctx.Err())
		}
		go func() { _, err := idxA.IndexFile(ctx, inA); chA <- outcome{err} }()
		waitForBlockedAdvisoryLock(ctx, t, db)
		relOnce.Do(func() { close(release) })

		if err := (<-chB).err; err != nil {
			t.Fatalf("ordinary neighbor B failed: %v", err)
		}
		if err := (<-chA).err; err != nil {
			t.Fatalf("first-Mylar A failed: %v", err)
		}
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		for _, title := range []string{"SharedDir2", "OtherFolderSeries2"} {
			sid := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = $2`, lib.ID, title)
			if ser, _ := cw.GetSeriesByID(ctx, sid); ser.Publisher != nil {
				t.Fatalf("mixed directory must not apply FirstMylarPub2 to %s, got %q", title, *ser.Publisher)
			}
		}

		// Repeat scan against matching on-disk mixed fixture is idempotent.
		makeSidecarCBZ(t, filepath.Join(rDir, "SharedDir2", "A.cbz"), "")
		makeSidecarCBZ(t, filepath.Join(rDir, "SharedDir2", "B.cbz"), `<ComicInfo><Series>OtherFolderSeries2</Series><Number>1</Number></ComicInfo>`)
		writeSidecarText(t, filepath.Join(rDir, "SharedDir2", "series.json"), `{"metadata":{"name":"SharedDir2","publisher":"FirstMylarPub2"}}`)
		sc, _ := scanner.NewScanner(baseTx, scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
			t.Fatal(err)
		}
		for _, title := range []string{"SharedDir2", "OtherFolderSeries2"} {
			sid := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = $2`, lib.ID, title)
			if ser, _ := cw.GetSeriesByID(ctx, sid); ser.Publisher != nil {
				t.Fatalf("idempotent rescan must keep %s publisher nil, got %q", title, *ser.Publisher)
			}
		}
	})

	t.Run("same_series_first_mylar_and_ordinary_neighbor_both_orders", func(t *testing.T) {
		for _, mylarFirst := range []bool{true, false} {
			subName := "ordinary_first"
			if mylarFirst {
				subName = "mylar_first"
			}
			t.Run(subName, func(t *testing.T) {
				db := testdb.NewMigrated(t)
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				lib, root, rDir := seedSingleRootLib(ctx, t, db, "SameDir SameSeries "+subName)
				baseTx := postgres.NewTransactor(db.Pool)
				now := time.Date(2026, 12, 30, 15, 20, 0, 0, time.UTC)

				paused := make(chan struct{})
				release := make(chan struct{})
				var pauseOnce, relOnce sync.Once
				defer relOnce.Do(func() { close(release) })
				holdTx := &stepBarrierTransactor{
					inner: baseTx,
					preCommit: func(ctx context.Context) error {
						pauseOnce.Do(func() { close(paused) })
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					},
				}
				inA, inB := makeInputs(lib.ID, root.ID, "SharedDirSame", "SameHero", "SameHero", "SameHeroPub", "mylar-same-"+subName, subName, false)
				type outcome struct{ err error }
				chA := make(chan outcome, 1)
				chB := make(chan outcome, 1)
				if mylarFirst {
					idxA, _ := scanner.NewIndexer(holdTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
					bTx := &stepBarrierTransactor{inner: baseTx}
					idxB, _ := scanner.NewIndexer(bTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
					go func() { _, err := idxA.IndexFile(ctx, inA); chA <- outcome{err} }()
					<-paused
					go func() { _, err := idxB.IndexFile(ctx, inB); chB <- outcome{err} }()
					waitForBlockedAdvisoryLock(ctx, t, db)
					relOnce.Do(func() { close(release) })
					if err := (<-chA).err; err != nil {
						t.Fatalf("A failed: %v", err)
					}
					if err := (<-chB).err; err != nil {
						t.Fatalf("B failed: %v", err)
					}
					if got := bTx.txAttempts.Load(); got != 2 {
						t.Fatalf("expected B retry txAttempts=2, got %d", got)
					}
				} else {
					idxB, _ := scanner.NewIndexer(holdTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
					idxA, _ := scanner.NewIndexer(baseTx, scanner.IndexerOptions{Now: func() time.Time { return now }})
					go func() { _, err := idxB.IndexFile(ctx, inB); chB <- outcome{err} }()
					<-paused
					go func() { _, err := idxA.IndexFile(ctx, inA); chA <- outcome{err} }()
					waitForBlockedAdvisoryLock(ctx, t, db)
					relOnce.Do(func() { close(release) })
					if err := (<-chB).err; err != nil {
						t.Fatalf("B failed: %v", err)
					}
					if err := (<-chA).err; err != nil {
						t.Fatalf("A failed: %v", err)
					}
				}

				cw := postgres.NewCatalogueWriteRepository(db.Pool)
				sid := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM series WHERE library_id = $1 AND title = 'SameHero'`, lib.ID)
				if ser, _ := cw.GetSeriesByID(ctx, sid); ser.Publisher == nil || *ser.Publisher != "SameHeroPub" {
					t.Fatalf("expected SameHeroPub preserved on SameHero, got %+v", ser)
				}
				makeSidecarCBZ(t, filepath.Join(rDir, "SharedDirSame", "A.cbz"), `<ComicInfo><Series>SameHero</Series><Number>1</Number></ComicInfo>`)
				makeSidecarCBZ(t, filepath.Join(rDir, "SharedDirSame", "B.cbz"), `<ComicInfo><Series>SameHero</Series><Number>1</Number></ComicInfo>`)
				writeSidecarText(t, filepath.Join(rDir, "SharedDirSame", "series.json"), `{"metadata":{"name":"SameHero","publisher":"SameHeroPub"}}`)
				sc, _ := scanner.NewScanner(baseTx, scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
				if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: newSidecarTestFormats(t)}); err != nil {
					t.Fatal(err)
				}
				if ser, _ := cw.GetSeriesByID(ctx, sid); ser.Publisher == nil || *ser.Publisher != "SameHeroPub" {
					t.Fatalf("idempotent rescan must keep SameHeroPub, got %+v", ser)
				}
			})
		}
	})
}

func TestSidecarIntegration_BookTitleSortOwnershipAndV1Recovery(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	formats := newSidecarTestFormats(t)
	now := time.Date(2027, 1, 2, 2, 0, 0, 0, time.UTC)

	t.Run("opf book title_sort add/edit/indeterminate/lock/remove never contaminates series", func(t *testing.T) {
		rootDir := t.TempDir()
		dir := filepath.Join(rootDir, "TheBookSeries")
		mediaPath := filepath.Join(dir, "Book.cbz")
		makeSidecarCBZ(t, mediaPath, `<ComicInfo><Series>The Book Series</Series><LanguageISO>en</LanguageISO><Number>1</Number></ComicInfo>`)
		opfPath := filepath.Join(dir, "Book.opf")
		writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>The Book One</dc:title>
    <meta name="calibre:title_sort" content="Book One, The"/>
  </metadata>
</package>`)

		lib, root := seedSidecarLibrary(ctx, t, db, "BookSortLife", rootDir, nil)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)
		serID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, volID)

		vol, _ := cw.GetVolumeByID(ctx, volID)
		ser, _ := cw.GetSeriesByID(ctx, serID)
		if vol.TitleSort == nil || *vol.TitleSort != "Book One, The" {
			t.Fatalf("expected initial book title_sort, got %v", vol.TitleSort)
		}
		if ser.TitleSort != "book series" {
			t.Fatalf("expected series title_sort 'book series' (no book contamination), got %q", ser.TitleSort)
		}

		// Malformed OPF is indeterminate: preserves prior owned book title_sort.
		writeSidecarText(t, opfPath, `<package><broken`)
		sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
		if _, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != "Book One, The" {
			t.Fatalf("indeterminate OPF dropped book title_sort: %v", vol.TitleSort)
		}

		// Confirmed removal clears owned book title_sort.
		if err := os.Remove(opfPath); err != nil {
			t.Fatal(err)
		}
		sc3, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
		if _, err := sc3.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort != nil {
			t.Fatalf("confirmed OPF removal did not clear owned book title_sort: %v", *vol.TitleSort)
		}

		// Re-add then lock title_sort: subsequent removal preserves locked manual override.
		writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>The Book One</dc:title>
    <meta name="calibre:title_sort" content="Re-added, The"/>
  </metadata>
</package>`)
		sc4, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(3 * time.Minute) }})
		if _, err := sc4.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		vol, _ = cw.GetVolumeByID(ctx, volID)
		manual := "Locked Manual, Book"
		vol.TitleSort = &manual
		vol.LockedFields = domain.FieldLocks{"title_sort": true}
		if err := cw.UpdateVolume(ctx, vol); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(opfPath); err != nil {
			t.Fatal(err)
		}
		sc5, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(4 * time.Minute) }})
		if _, err := sc5.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != manual {
			t.Fatalf("locked manual book title_sort overwritten: %v", vol.TitleSort)
		}
	})

	t.Run("recovers 0012 v1 stored OPF book title_sort without modifying media and retries on rollback", func(t *testing.T) {
		rootDir := t.TempDir()
		dir := filepath.Join(rootDir, "RecoverDir")
		mediaPath := filepath.Join(dir, "Only.cbz")
		makeSidecarCBZ(t, mediaPath, `<ComicInfo><Series>Recover Series</Series><Number>1</Number></ComicInfo>`)
		opfPath := filepath.Join(dir, "Only.opf")
		writeSidecarText(t, opfPath, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>The Recovered Book</dc:title>
    <meta name="calibre:title_sort" content="Recovered Book, The"/>
  </metadata>
</package>`)
		mediaBefore, err := os.Stat(mediaPath)
		if err != nil {
			t.Fatal(err)
		}

		lib, root := seedSidecarLibrary(ctx, t, db, "RecoverLib", rootDir, nil)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		assetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1`, root.ID)
		volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetID)

		// Simulate pre-0013 state: volumes.title_sort NULL, no ownership entry for title_sort, sidecar state at version=1.
		if _, err := db.Exec(ctx, `UPDATE volumes SET title_sort = NULL WHERE id = $1`, volID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `
			UPDATE scanner_volume_metadata_ownership
			SET state = jsonb_set(state, '{fields}', (state->'fields') - 'title_sort')
			WHERE volume_id = $1`, volID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `
			UPDATE scanner_asset_sidecar_state
			SET version = 1, state = jsonb_set(state, '{version}', '1'::jsonb)
			WHERE asset_id = $1`, assetID); err != nil {
			t.Fatal(err)
		}

		// Injected failure keeps version=1 so next scan retries.
		failTx := &sidecarFailUpdateVolumeTx{Transactor: postgres.NewTransactor(db.Pool), failOnce: true}
		failSc, _ := scanner.NewScanner(failTx, scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
		if _, err := failSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err == nil {
			t.Fatal("expected injected rollback error")
		}
		if ver := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = $1`, assetID); ver != 1 {
			t.Fatalf("rollback bumped state version to %d", ver)
		}

		// Normal read-only retry recovers volumes.title_sort and bumps version to 2.
		scRetry, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
		if _, err := scRetry.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		vol, _ := cw.GetVolumeByID(ctx, volID)
		if vol.TitleSort == nil || *vol.TitleSort != "Recovered Book, The" {
			t.Fatalf("v1 recovery did not restore volumes.title_sort: %v", vol.TitleSort)
		}
		if ver := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = $1`, assetID); ver != scanner.SidecarStateVersion {
			t.Fatalf("expected version %d after recovery, got %d", scanner.SidecarStateVersion, ver)
		}

		// Media file untouched.
		mediaAfter, err := os.Stat(mediaPath)
		if err != nil {
			t.Fatal(err)
		}
		if mediaAfter.Size() != mediaBefore.Size() || !mediaAfter.ModTime().Equal(mediaBefore.ModTime()) {
			t.Fatalf("media file mutated during v1 recovery")
		}

		// Subsequent rescan is a complete idempotent no-op (no events, no updated_at bump).
		eventsBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, volID)
		updBefore := vol.UpdatedAt
		scNoop, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(3 * time.Minute) }})
		if _, err := scNoop.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		volAfter, _ := cw.GetVolumeByID(ctx, volID)
		if !volAfter.UpdatedAt.Equal(updBefore) {
			t.Fatalf("idempotent rescan bumped updated_at: %s -> %s", updBefore, volAfter.UpdatedAt)
		}
		if eventsAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, volID); eventsAfter != eventsBefore {
			t.Fatalf("idempotent rescan emitted events: %d -> %d", eventsBefore, eventsAfter)
		}
	})

	t.Run("alternate variants transfer book title_sort, respect wildcard lock and unowned value", func(t *testing.T) {
		rootDir := t.TempDir()
		dir := filepath.Join(rootDir, "VarSeries")
		mediaA := filepath.Join(dir, "A_Var.cbz")
		mediaB := filepath.Join(dir, "B_Var.cbz")
		opfA := filepath.Join(dir, "A_Var.opf")
		opfB := filepath.Join(dir, "B_Var.opf")
		makeSidecarCBZ(t, mediaA, `<ComicInfo><Series>Var Series</Series><Number>1</Number></ComicInfo>`)
		makeSidecarCBZ(t, mediaB, `<ComicInfo><Series>Var Series</Series><Number>1</Number></ComicInfo>`)
		writeSidecarText(t, opfA, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta name="calibre:title_sort" content="Alpha, Variant"/>
  </metadata>
</package>`)
		writeSidecarText(t, opfB, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta name="calibre:title_sort" content="Beta, Variant"/>
  </metadata>
</package>`)

		lib, root := seedSidecarLibrary(ctx, t, db, "VarBookSort", rootDir, nil)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'VarSeries/A_Var.cbz'`, root.ID)
		serID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, volID)
		vol, _ := cw.GetVolumeByID(ctx, volID)
		if vol.TitleSort == nil || *vol.TitleSort != "Alpha, Variant" {
			t.Fatalf("expected variant A to win deterministically, got %v", vol.TitleSort)
		}
		if ser, _ := cw.GetSeriesByID(ctx, serID); ser.TitleSort != "var series" {
			t.Fatalf("variant book title_sort leaked onto series: %q", ser.TitleSort)
		}

		// Removing A_Var.opf transfers ownership to surviving variant B.
		if err := os.Remove(opfA); err != nil {
			t.Fatal(err)
		}
		sc2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
		if _, err := sc2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != "Beta, Variant" {
			t.Fatalf("expected ownership transfer to variant B, got %v", vol.TitleSort)
		}

		// Removing B_Var.opf clears owned book title_sort.
		if err := os.Remove(opfB); err != nil {
			t.Fatal(err)
		}
		sc3, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
		if _, err := sc3.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort != nil {
			t.Fatalf("expected cleared volume title_sort after both variant OPFs removed, got %v", *vol.TitleSort)
		}

		// Whole-row "*" lock and unowned pre-existing value are never overwritten by added OPF.
		unowned := "Pre-existing Unowned"
		vol, _ = cw.GetVolumeByID(ctx, volID)
		vol.TitleSort = &unowned
		if err := cw.UpdateVolume(ctx, vol); err != nil {
			t.Fatal(err)
		}
		writeSidecarText(t, opfA, `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta name="calibre:title_sort" content="Should Not Adopt"/>
  </metadata>
</package>`)
		sc4, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(3 * time.Minute) }})
		if _, err := sc4.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != unowned {
			t.Fatalf("unowned pre-existing title_sort overwritten: %v", vol.TitleSort)
		}
		vol.LockedFields = domain.FieldLocks{"*": true}
		if err := cw.UpdateVolume(ctx, vol); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(opfA); err != nil {
			t.Fatal(err)
		}
		sc5, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(4 * time.Minute) }})
		if _, err := sc5.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != unowned {
			t.Fatalf("wildcard locked title_sort mutated: %v", vol.TitleSort)
		}
	})

	t.Run("recovers embedded-only EPUB v1 snapshot and skips ineligible Mylar-only v1 asset on restart", func(t *testing.T) {
		rootDir := t.TempDir()
		epubDir := filepath.Join(rootDir, "EpubRec")
		epubPath := filepath.Join(epubDir, "Book.epub")
		if err := os.MkdirAll(epubDir, 0o755); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		if w, err := zw.CreateHeader(&zip.FileHeader{Name: "mimetype", Method: zip.Store}); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte("application/epub+zip")); err != nil {
			t.Fatal(err)
		}
		if w, err := zw.Create("META-INF/container.xml"); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte(`<?xml version="1.0"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`)); err != nil {
			t.Fatal(err)
		}
		if w, err := zw.Create("OEBPS/content.opf"); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:identifier id="uid">urn:isbn:9780000000099</dc:identifier><dc:title>The Embedded Book</dc:title><meta name="calibre:title_sort" content="Embedded Book, The"/><meta property="belongs-to-collection" id="c1">The Embedded Series</meta><meta refines="#c1" property="collection-type">series</meta><meta refines="#c1" property="group-position">1</meta></metadata><manifest><item id="c" href="c.xhtml" media-type="application/xhtml+xml"/></manifest><spine><itemref idref="c"/></spine></package>`)); err != nil {
			t.Fatal(err)
		}
		if w, err := zw.Create("OEBPS/c.xhtml"); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte(`<html><body>hi</body></html>`)); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(epubPath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		epubBefore, err := os.Stat(epubPath)
		if err != nil {
			t.Fatal(err)
		}

		// Also create an ineligible Mylar-only CBZ in a separate folder.
		mylarDir := filepath.Join(rootDir, "MylarOnly")
		makeSidecarCBZ(t, filepath.Join(mylarDir, "Issue.cbz"), `<ComicInfo><Series>Mylar Series</Series><Number>1</Number></ComicInfo>`)
		writeSidecarText(t, filepath.Join(mylarDir, "series.json"), `{"metadata":{"name":"Mylar Series","publisher":"MylarPub"}}`)

		lib, root := seedSidecarLibrary(ctx, t, db, "EpubV1Rec", rootDir, nil)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		sc, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now }})
		if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}

		epubAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'EpubRec/Book.epub'`, root.ID)
		epubVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, epubAssetID)
		mylarAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'MylarOnly/Issue.cbz'`, root.ID)
		mylarVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, mylarAssetID)

		// Revert both to v1; clear EPUB volumes.title_sort and its ownership entry.
		if _, err := db.Exec(ctx, `UPDATE volumes SET title_sort = NULL WHERE id = $1`, epubVolID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE scanner_volume_metadata_ownership SET state = jsonb_set(state, '{fields}', (state->'fields') - 'title_sort') WHERE volume_id = $1`, epubVolID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE scanner_asset_sidecar_state SET version = 1, state = jsonb_set(state, '{version}', '1'::jsonb) WHERE asset_id IN ($1, $2)`, epubAssetID, mylarAssetID); err != nil {
			t.Fatal(err)
		}
		mylarVolBefore, _ := cw.GetVolumeByID(ctx, mylarVolID)
		mylarEventsBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, mylarVolID)

		// Fresh scanner ("restart") recovers embedded-only EPUB while leaving Mylar-only v1 asset on fast path.
		scRestart, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(time.Minute) }})
		if _, err := scRestart.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}

		epubVol, _ := cw.GetVolumeByID(ctx, epubVolID)
		if epubVol.TitleSort == nil || *epubVol.TitleSort != "Embedded Book, The" {
			stRaw := testdb.QueryVal[string](ctx, t, db, `SELECT state::text FROM scanner_asset_sidecar_state WHERE asset_id = $1`, epubAssetID)
			stVer := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = $1`, epubAssetID)
			t.Fatalf("embedded-only EPUB v1 recovery failed: %v (ver=%d state=%s)", epubVol.TitleSort, stVer, stRaw)
		}
		if ver := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = $1`, epubAssetID); ver != scanner.SidecarStateVersion {
			t.Fatalf("expected EPUB state version %d, got %d", scanner.SidecarStateVersion, ver)
		}
		if ver := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = $1`, mylarAssetID); ver != 1 {
			t.Fatalf("ineligible Mylar-only v1 asset should stay on fast path at version 1, got %d", ver)
		}
		mylarVolAfter, _ := cw.GetVolumeByID(ctx, mylarVolID)
		if !mylarVolAfter.UpdatedAt.Equal(mylarVolBefore.UpdatedAt) {
			t.Fatalf("ineligible Mylar volume updated_at bumped: %s -> %s", mylarVolBefore.UpdatedAt, mylarVolAfter.UpdatedAt)
		}
		if ev := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, mylarVolID); ev != mylarEventsBefore {
			t.Fatalf("ineligible Mylar volume emitted events: %d -> %d", mylarEventsBefore, ev)
		}
		epubAfter, err := os.Stat(epubPath)
		if err != nil {
			t.Fatal(err)
		}
		if epubAfter.Size() != epubBefore.Size() || !epubAfter.ModTime().Equal(epubBefore.ModTime()) {
			t.Fatal("EPUB file modified during recovery")
		}

		// Second restart scan is an idempotent no-op.
		epubEventsBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, epubVolID)
		scRestart2, _ := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{Now: func() time.Time { return now.Add(2 * time.Minute) }})
		if _, err := scRestart2.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
			t.Fatal(err)
		}
		if epubAfter2, _ := cw.GetVolumeByID(ctx, epubVolID); !epubAfter2.UpdatedAt.Equal(epubVol.UpdatedAt) {
			t.Fatalf("post-recovery restart bumped updated_at: %s -> %s", epubVol.UpdatedAt, epubAfter2.UpdatedAt)
		}
		if ev := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, epubVolID); ev != epubEventsBefore {
			t.Fatalf("post-recovery restart emitted events: %d -> %d", epubEventsBefore, ev)
		}
	})
}

func buildSidecarEPUBBytes(t *testing.T, seriesTitle, bookTitle, bookSort string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if w, err := zw.CreateHeader(&zip.FileHeader{Name: "mimetype", Method: zip.Store}); err != nil {
		t.Fatal(err)
	} else if _, err := w.Write([]byte("application/epub+zip")); err != nil {
		t.Fatal(err)
	}
	if w, err := zw.Create("META-INF/container.xml"); err != nil {
		t.Fatal(err)
	} else if _, err := w.Write([]byte(`<?xml version="1.0"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`)); err != nil {
		t.Fatal(err)
	}
	sortMeta := ""
	if bookSort != "" {
		sortMeta = fmt.Sprintf(`<meta name="calibre:title_sort" content="%s"/>`, bookSort)
	}
	opf := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?><package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:identifier id="uid">urn:isbn:9780000001</dc:identifier><dc:title>%s</dc:title><dc:language>en</dc:language>%s<meta property="belongs-to-collection" id="c1">%s</meta><meta refines="#c1" property="collection-type">series</meta><meta refines="#c1" property="group-position">1</meta></metadata><manifest><item id="c" href="c.xhtml" media-type="application/xhtml+xml"/></manifest><spine><itemref idref="c"/></spine></package>`, bookTitle, sortMeta, seriesTitle)
	if w, err := zw.Create("OEBPS/content.opf"); err != nil {
		t.Fatal(err)
	} else if _, err := w.Write([]byte(opf)); err != nil {
		t.Fatal(err)
	}
	if w, err := zw.Create("OEBPS/c.xhtml"); err != nil {
		t.Fatal(err)
	} else if _, err := w.Write([]byte(`<html><body>hi</body></html>`)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func writeSidecarEPUBFile(t *testing.T, path string, data []byte, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func queryVolumeIDsBySortKey(ctx context.Context, t *testing.T, db *testdb.TestDB, seriesID string) []string {
	t.Helper()
	rows, err := db.Query(ctx, `
		SELECT v.id
		FROM volumes v
		JOIN series_memberships sm ON sm.volume_id = v.id AND sm.is_primary = TRUE
		WHERE sm.series_id = $1
		ORDER BY v.title_sort_key ASC, v.id ASC`, seriesID)
	if err != nil {
		t.Fatalf("queryVolumeIDsBySortKey: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func queryVolumeTitleSortOwner(ctx context.Context, t *testing.T, db *testdb.TestDB, volID string) (sourceID, sourceKind string, ok bool) {
	t.Helper()
	var raw []byte
	err := db.QueryRow(ctx, `SELECT state FROM scanner_volume_metadata_ownership WHERE volume_id = $1`, volID).Scan(&raw)
	if err != nil {
		return "", "", false
	}
	var st struct {
		Fields map[string]struct {
			SourceID   string `json:"source_id"`
			SourceKind string `json:"source_kind"`
		} `json:"fields"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatalf("unmarshal volume ownership: %v", err)
	}
	entry, exists := st.Fields["title_sort"]
	if !exists {
		return "", "", false
	}
	return entry.SourceID, entry.SourceKind, true
}

func TestSidecarIntegration_EmbeddedBookTitleSortLifecycle(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	formats := newSidecarTestFormats(t)
	baseTime := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)

	t.Run("fresh v2 lifecycle replace remove same-path revival fallback order and progress", func(t *testing.T) {
		rootDir := t.TempDir()
		dir := filepath.Join(rootDir, "EmbeddedLife")
		epubPath := filepath.Join(dir, "Book1.epub")
		cbzPath := filepath.Join(dir, "Book2.cbz")

		rev1Alpha := buildSidecarEPUBBytes(t, "The Life Saga", "The Zeta Book", "Alpha, Book")
		rev2Omega := buildSidecarEPUBBytes(t, "The Life Saga", "The Zeta Book", "Omega, Book")
		rev3None := buildSidecarEPUBBytes(t, "The Life Saga", "The Zeta Book", "")

		writeSidecarEPUBFile(t, epubPath, rev1Alpha, baseTime)
		makeSidecarCBZ(t, cbzPath, `<ComicInfo><Series>The Life Saga</Series><Title>Middle Book</Title><Number>2</Number></ComicInfo>`)

		lib, root := seedSidecarLibrary(ctx, t, db, "EmbLife", rootDir, nil)
		tx := postgres.NewTransactor(db.Pool)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		scanAt := func(ts time.Time) {
			t.Helper()
			sc, err := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return ts }})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}
		}

		// Initial fresh v2 index.
		scanAt(baseTime)
		assetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'EmbeddedLife/Book1.epub'`, root.ID)
		vol1ID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetID)
		vol2ID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'EmbeddedLife/Book2.cbz'`, root.ID)
		serID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, vol1ID)

		vol1, _ := cw.GetVolumeByID(ctx, vol1ID)
		if vol1.TitleSort == nil || *vol1.TitleSort != "Alpha, Book" {
			t.Fatalf("expected initial embedded title_sort 'Alpha, Book', got %v", vol1.TitleSort)
		}
		if srcID, srcKind, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); !ok || srcKind != "embedded" || srcID != "embedded:"+assetID {
			t.Fatalf("expected embedded ownership for initial title_sort, got ok=%v kind=%q id=%q", ok, srcKind, srcID)
		}
		if ver := testdb.QueryVal[int](ctx, t, db, `SELECT version FROM scanner_asset_sidecar_state WHERE asset_id = $1`, assetID); ver != scanner.SidecarStateVersion {
			t.Fatalf("expected state version %d, got %d", scanner.SidecarStateVersion, ver)
		}
		if ser, _ := cw.GetSeriesByID(ctx, serID); ser.TitleSort != "life saga" {
			t.Fatalf("series title_sort contaminated: %q", ser.TitleSort)
		}
		if ev := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, vol1ID, string(domain.EventVolumeMetadataChanged)); ev != 0 {
			t.Fatalf("expected 0 initial volume.metadata_changed events, got %d", ev)
		}
		if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol1ID, vol2ID}) {
			t.Fatalf("expected Alpha before Middle, got %v (want [%s %s])", got, vol1ID, vol2ID)
		}

		// Attach reading progress to verify identity and progress survive modifications/revivals.
		asset1, err := cw.GetAssetByID(ctx, assetID)
		if err != nil {
			t.Fatal(err)
		}
		userID := seedUserAndReadingProgress(ctx, t, db, tx, "emb-reader", *asset1, 1)

		// Restart scan is an idempotent no-op.
		updBefore := vol1.UpdatedAt
		evBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, vol1ID)
		scanAt(baseTime.Add(time.Minute))
		if volAfter, _ := cw.GetVolumeByID(ctx, vol1ID); !volAfter.UpdatedAt.Equal(updBefore) {
			t.Fatalf("restart scan bumped updated_at: %s -> %s", updBefore, volAfter.UpdatedAt)
		}
		if evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, vol1ID); evAfter != evBefore {
			t.Fatalf("restart scan emitted events: %d -> %d", evBefore, evAfter)
		}

		// Replace embedded calibre:title_sort -> Omega, Book (flips order after Middle Book).
		writeSidecarEPUBFile(t, epubPath, rev2Omega, baseTime.Add(2*time.Minute))
		scanAt(baseTime.Add(2 * time.Minute))
		vol1, _ = cw.GetVolumeByID(ctx, vol1ID)
		if vol1.TitleSort == nil || *vol1.TitleSort != "Omega, Book" {
			t.Fatalf("expected replaced title_sort 'Omega, Book', got %v", vol1.TitleSort)
		}
		if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol2ID, vol1ID}) {
			t.Fatalf("expected Middle before Omega, got %v", got)
		}
		if ev := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, vol1ID, string(domain.EventVolumeMetadataChanged)); ev != 1 {
			t.Fatalf("expected 1 volume.metadata_changed after replace, got %d", ev)
		}

		// Remove embedded calibre:title_sort -> clears column & ownership, falls back to "the zeta book".
		writeSidecarEPUBFile(t, epubPath, rev3None, baseTime.Add(3*time.Minute))
		scanAt(baseTime.Add(3 * time.Minute))
		vol1, _ = cw.GetVolumeByID(ctx, vol1ID)
		if vol1.TitleSort != nil {
			t.Fatalf("expected cleared title_sort after embedded removal, got %v", *vol1.TitleSort)
		}
		if _, _, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); ok {
			t.Fatalf("expected title_sort ownership removed after embedded removal")
		}
		gotKey := testdb.QueryVal[[]byte](ctx, t, db, `SELECT title_sort_key FROM volumes WHERE id = $1`, vol1ID)
		if !bytes.Equal(gotKey, sortkey.NaturalKey("The Zeta Book")) {
			t.Fatalf("expected fallback title_sort_key for 'The Zeta Book', got %x", gotKey)
		}
		if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol2ID, vol1ID}) {
			t.Fatalf("expected Middle before The Zeta Book fallback, got %v", got)
		}
		if vol1.Title == nil || *vol1.Title != "The Zeta Book" {
			t.Fatalf("unrelated volume title mutated: %v", vol1.Title)
		}

		// Same-path revival (in-place): write rev1 bytes back with bumped mtime.
		writeSidecarEPUBFile(t, epubPath, rev1Alpha, baseTime.Add(4*time.Minute))
		scanAt(baseTime.Add(4 * time.Minute))
		vol1, _ = cw.GetVolumeByID(ctx, vol1ID)
		if vol1.TitleSort == nil || *vol1.TitleSort != "Alpha, Book" {
			t.Fatalf("in-place same-path revival failed to restore 'Alpha, Book', got %v", vol1.TitleSort)
		}
		if srcID, srcKind, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); !ok || srcKind != "embedded" || srcID != "embedded:"+assetID {
			t.Fatalf("in-place revival missing ownership: ok=%v kind=%q id=%q", ok, srcKind, srcID)
		}
		if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol1ID, vol2ID}) {
			t.Fatalf("expected Alpha before Middle after in-place revival, got %v", got)
		}

		// Same-path revival (missing -> historical restore): modify to rev3None, remove (Book2 stays online),
		// then restore rev1Alpha bytes at same path.
		writeSidecarEPUBFile(t, epubPath, rev3None, baseTime.Add(5*time.Minute))
		scanAt(baseTime.Add(5 * time.Minute))
		if vol1, _ = cw.GetVolumeByID(ctx, vol1ID); vol1.TitleSort != nil {
			t.Fatalf("expected nil title_sort before missing, got %v", *vol1.TitleSort)
		}
		if err := os.Remove(epubPath); err != nil {
			t.Fatal(err)
		}
		scanAt(baseTime.Add(6 * time.Minute))
		writeSidecarEPUBFile(t, epubPath, rev1Alpha, baseTime.Add(7*time.Minute))
		scanAt(baseTime.Add(7 * time.Minute))
		vol1, _ = cw.GetVolumeByID(ctx, vol1ID)
		if vol1.TitleSort == nil || *vol1.TitleSort != "Alpha, Book" {
			t.Fatalf("missing->historical restore failed to revive 'Alpha, Book', got %v", vol1.TitleSort)
		}
		if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol1ID, vol2ID}) {
			t.Fatalf("expected Alpha before Middle after missing restore, got %v", got)
		}

		// Remove again, then restore rev3None (no title_sort) -> clears owned value back to NULL.
		if err := os.Remove(epubPath); err != nil {
			t.Fatal(err)
		}
		scanAt(baseTime.Add(8 * time.Minute))
		writeSidecarEPUBFile(t, epubPath, rev3None, baseTime.Add(9*time.Minute))
		scanAt(baseTime.Add(9 * time.Minute))
		if vol1, _ = cw.GetVolumeByID(ctx, vol1ID); vol1.TitleSort != nil {
			t.Fatalf("missing->rev3None restore failed to clear owned title_sort, got %v", *vol1.TitleSort)
		}

		// Asset, volume, series identity and reading progress intact throughout.
		if gotAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'EmbeddedLife/Book1.epub'`, root.ID); gotAssetID != assetID {
			t.Fatalf("asset ID changed: %s -> %s", assetID, gotAssetID)
		}
		if gotSerID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, vol1ID); gotSerID != serID {
			t.Fatalf("series ID changed: %s -> %s", serID, gotSerID)
		}
		assertReadingProgressPreserved(ctx, t, db, userID, vol1ID, assetID, 1)
	})

	t.Run("competing embedded-only EPUB and sidecar OPF variants in both indexing orders", func(t *testing.T) {
		for _, embeddedFirst := range []bool{true, false} {
			name := "sidecar_first"
			if embeddedFirst {
				name = "embedded_first"
			}
			t.Run(name, func(t *testing.T) {
				rootDir := t.TempDir()
				dir := filepath.Join(rootDir, "Compete")
				epubPath := filepath.Join(dir, "Z_Book.epub")
				cbzPath := filepath.Join(dir, "A_Book.cbz")
				opfPath := filepath.Join(dir, "A_Book.opf")

				embWithSort := buildSidecarEPUBBytes(t, "Compete Saga", "Compete Book", "Embedded Sort")
				embNoSort := buildSidecarEPUBBytes(t, "Compete Saga", "Compete Book", "")
				sidecarOPF := `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <meta name="calibre:title_sort" content="Sidecar Sort"/>
  </metadata>
</package>`
				lib, root := seedSidecarLibrary(ctx, t, db, "Compete-"+name, rootDir, nil)
				tx := postgres.NewTransactor(db.Pool)
				cw := postgres.NewCatalogueWriteRepository(db.Pool)
				scanAt := func(ts time.Time) {
					t.Helper()
					sc, _ := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return ts }})
					if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
						t.Fatal(err)
					}
				}

				if embeddedFirst {
					writeSidecarEPUBFile(t, epubPath, embWithSort, baseTime)
					scanAt(baseTime)
					makeSidecarCBZ(t, cbzPath, `<ComicInfo><Series>Compete Saga</Series><Number>1</Number></ComicInfo>`)
					writeSidecarText(t, opfPath, sidecarOPF)
					scanAt(baseTime.Add(time.Minute))
				} else {
					makeSidecarCBZ(t, cbzPath, `<ComicInfo><Series>Compete Saga</Series><Number>1</Number></ComicInfo>`)
					writeSidecarText(t, opfPath, sidecarOPF)
					scanAt(baseTime)
					writeSidecarEPUBFile(t, epubPath, embWithSort, baseTime.Add(time.Minute))
					scanAt(baseTime.Add(time.Minute))
				}

				epubAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'Compete/Z_Book.epub'`, root.ID)
				volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, epubAssetID)

				// Embedded (rank=0) always wins over sidecar OPF regardless of indexing order.
				vol, _ := cw.GetVolumeByID(ctx, volID)
				if vol.TitleSort == nil || *vol.TitleSort != "Embedded Sort" {
					t.Fatalf("expected embedded sort to win (%s), got %v", name, vol.TitleSort)
				}
				if srcID, srcKind, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); !ok || srcKind != "embedded" || srcID != "embedded:"+epubAssetID {
					t.Fatalf("expected embedded owner (%s), got ok=%v kind=%q id=%q", name, ok, srcKind, srcID)
				}

				// Removing embedded sort transfers ownership to surviving sidecar OPF.
				writeSidecarEPUBFile(t, epubPath, embNoSort, baseTime.Add(2*time.Minute))
				scanAt(baseTime.Add(2 * time.Minute))
				vol, _ = cw.GetVolumeByID(ctx, volID)
				if vol.TitleSort == nil || *vol.TitleSort != "Sidecar Sort" {
					t.Fatalf("expected transfer to 'Sidecar Sort' (%s), got %v", name, vol.TitleSort)
				}

				// Corrupt sidecar (indeterminate) preserves owned sidecar sort.
				writeSidecarText(t, opfPath, `<package><broken`)
				scanAt(baseTime.Add(3 * time.Minute))
				if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != "Sidecar Sort" {
					t.Fatalf("indeterminate sidecar dropped sort (%s): %v", name, vol.TitleSort)
				}

				// Removing sidecar clears owned sort to NULL and restores fallback key.
				if err := os.Remove(opfPath); err != nil {
					t.Fatal(err)
				}
				scanAt(baseTime.Add(4 * time.Minute))
				if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort != nil {
					t.Fatalf("expected nil title_sort after removing last source (%s), got %v", name, *vol.TitleSort)
				}
			})
		}
	})

	t.Run("unowned sort, field/wildcard locks, and rollback retry on embedded modify", func(t *testing.T) {
		rootDir := t.TempDir()
		dir := filepath.Join(rootDir, "Guard")
		cbzPath := filepath.Join(dir, "Base.cbz")
		epubPath := filepath.Join(dir, "Peer.epub")
		makeSidecarCBZ(t, cbzPath, `<ComicInfo><Series>Guard Saga</Series><Title>Guard Book</Title><Number>1</Number></ComicInfo>`)

		lib, root := seedSidecarLibrary(ctx, t, db, "EmbGuard", rootDir, nil)
		tx := postgres.NewTransactor(db.Pool)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		scanAt := func(ts time.Time) {
			t.Helper()
			sc, _ := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return ts }})
			if _, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err != nil {
				t.Fatal(err)
			}
		}

		// Seed unmanaged volume with pre-existing unlocked unowned title_sort and matching isbn
		// so the incoming EPUB has no empty adoptable fields to trigger an unrelated metadata event.
		scanAt(baseTime)
		volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1`, root.ID)
		unowned := "Unowned Historical Sort"
		vol, _ := cw.GetVolumeByID(ctx, volID)
		vol.TitleSort = &unowned
		vol.ExternalIDs = map[string]any{"isbn": "9780000001"}
		if err := cw.UpdateVolume(ctx, vol); err != nil {
			t.Fatal(err)
		}
		wantKey := testdb.QueryVal[[]byte](ctx, t, db, `SELECT title_sort_key FROM volumes WHERE id = $1`, volID)
		evBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged))

		// Adding embedded-only EPUB with title_sort preserves unowned value/key and emits no metadata_changed.
		embSort := buildSidecarEPUBBytes(t, "Guard Saga", "Guard Book", "Incoming Embedded")
		writeSidecarEPUBFile(t, epubPath, embSort, baseTime.Add(time.Minute))
		scanAt(baseTime.Add(time.Minute))
		if vol, _ = cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != unowned {
			t.Fatalf("unowned title_sort overwritten by embedded EPUB: %v", vol.TitleSort)
		}
		if gotKey := testdb.QueryVal[[]byte](ctx, t, db, `SELECT title_sort_key FROM volumes WHERE id = $1`, volID); !bytes.Equal(gotKey, wantKey) {
			t.Fatalf("unowned title_sort_key mutated: got=%x want=%x", gotKey, wantKey)
		}
		if _, _, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); ok {
			t.Fatal("unowned title_sort must not gain ownership record")
		}
		if evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged)); evAfter != evBefore {
			t.Fatalf("expected no volume.metadata_changed when unowned sort preserved: %d -> %d", evBefore, evAfter)
		}

		// Rollback/retry on embedded modify removing owned sort in a second clean volume.
		rbDir := filepath.Join(rootDir, "Rollback")
		rbPath := filepath.Join(rbDir, "Book.epub")
		rbRev1 := buildSidecarEPUBBytes(t, "RB Saga", "RB Book", "RB Sort")
		rbRev2 := buildSidecarEPUBBytes(t, "RB Saga", "RB Book", "")
		writeSidecarEPUBFile(t, rbPath, rbRev1, baseTime.Add(2*time.Minute))
		scanAt(baseTime.Add(2 * time.Minute))
		rbAssetID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'Rollback/Book.epub'`, root.ID)
		rbVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, rbAssetID)

		writeSidecarEPUBFile(t, rbPath, rbRev2, baseTime.Add(3*time.Minute))
		failTx := &sidecarFailUpdateVolumeTx{Transactor: tx, failOnce: true}
		failSc, _ := scanner.NewScanner(failTx, scanner.Options{Now: func() time.Time { return baseTime.Add(3 * time.Minute) }})
		if _, err := failSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err == nil {
			t.Fatal("expected injected rollback error on embedded modify")
		}
		if rbVol, _ := cw.GetVolumeByID(ctx, rbVolID); rbVol.TitleSort == nil || *rbVol.TitleSort != "RB Sort" {
			t.Fatalf("rollback lost prior title_sort: %v", rbVol.TitleSort)
		}
		if _, _, ok := queryVolumeTitleSortOwner(ctx, t, db, rbVolID); !ok {
			t.Fatal("rollback dropped title_sort ownership")
		}
		scanAt(baseTime.Add(4 * time.Minute))
		if rbVol, _ := cw.GetVolumeByID(ctx, rbVolID); rbVol.TitleSort != nil {
			t.Fatalf("retry after rollback did not clear owned title_sort: %v", *rbVol.TitleSort)
		}

		// Field lock {"title_sort": true} and whole-row lock {"*": true} prevent embedded replace/remove.
		for _, lock := range []domain.FieldLocks{{"title_sort": true}, {"*": true}} {
			lockName := "field"
			if lock["*"] {
				lockName = "wildcard"
			}
			lDir := filepath.Join(rootDir, "Lock_"+lockName)
			lPath := filepath.Join(lDir, "Book.epub")
			lRev1 := buildSidecarEPUBBytes(t, "Lock "+lockName, "Locked Book", "Initial Owned")
			lRev2 := buildSidecarEPUBBytes(t, "Lock "+lockName, "Locked Book", "")
			writeSidecarEPUBFile(t, lPath, lRev1, baseTime.Add(5*time.Minute))
			scanAt(baseTime.Add(5 * time.Minute))
			lVolID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = $2`, root.ID, "Lock_"+lockName+"/Book.epub")
			lVol, _ := cw.GetVolumeByID(ctx, lVolID)
			manual := "Manual Locked Sort"
			lVol.TitleSort = &manual
			lVol.LockedFields = lock
			if err := cw.UpdateVolume(ctx, lVol); err != nil {
				t.Fatal(err)
			}
			writeSidecarEPUBFile(t, lPath, lRev2, baseTime.Add(6*time.Minute))
			scanAt(baseTime.Add(6 * time.Minute))
			if after, _ := cw.GetVolumeByID(ctx, lVolID); after.TitleSort == nil || *after.TitleSort != manual {
				t.Fatalf("%s lock broken on embedded removal: %v", lockName, after.TitleSort)
			}
			writeSidecarEPUBFile(t, lPath, lRev1, baseTime.Add(7*time.Minute))
			scanAt(baseTime.Add(7 * time.Minute))
			if after, _ := cw.GetVolumeByID(ctx, lVolID); after.TitleSort == nil || *after.TitleSort != manual {
				t.Fatalf("%s lock broken on embedded replace: %v", lockName, after.TitleSort)
			}
		}
	})
}

func swapFilesOnDisk(t *testing.T, pathA, pathB string, mtime time.Time) {
	t.Helper()
	tmp := pathA + ".swap-tmp"
	if err := os.Rename(pathA, tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(pathB, pathA); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, pathB); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{pathA, pathB} {
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
}

func rotateThreeFilesOnDisk(t *testing.T, pathA, pathB, pathC string, mtime time.Time) {
	t.Helper()
	// Rotates contents: A->B, B->C, C->A.
	tmp := pathA + ".rot-tmp"
	if err := os.Rename(pathC, tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(pathB, pathC); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(pathA, pathB); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, pathA); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{pathA, pathB, pathC} {
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSidecarIntegration_SharedVolumeMoveComponentBookSort(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx := context.Background()
	formats := newSidecarTestFormats(t)
	baseTime := time.Date(2027, 1, 2, 4, 0, 0, 0, time.UTC)

	t.Run("embedded two-variant swap both orders removal fallback rollback and restart", func(t *testing.T) {
		for _, aFirst := range []bool{true, false} {
			orderName := "b_first"
			if aFirst {
				orderName = "a_first"
			}
			t.Run(orderName, func(t *testing.T) {
				rootDir := t.TempDir()
				dir := filepath.Join(rootDir, "SwapEmb")
				pathA := filepath.Join(dir, "A.epub")
				pathB := filepath.Join(dir, "B.epub")
				pathV2 := filepath.Join(dir, "V2.cbz")

				bytesAlpha := buildSidecarEPUBBytes(t, "The Swap Saga", "The Swap Book", "Alpha Sort")
				bytesZeta := buildSidecarEPUBBytes(t, "The Swap Saga", "The Swap Book", "Zeta Sort")
				bytesNoneAlpha := buildSidecarEPUBBytes(t, "The Swap Saga", "The Swap Book", "")
				// Ensure distinct digest from bytesNoneAlpha when both have title_sort removed.
				bytesNoneZeta := buildSidecarEPUBBytes(t, "The Swap Saga", "The Swap Book", " ")

				lib, root := seedSidecarLibrary(ctx, t, db, "SwapEmb-"+orderName, rootDir, nil)
				tx := postgres.NewTransactor(db.Pool)
				cw := postgres.NewCatalogueWriteRepository(db.Pool)
				scanAt := func(ts time.Time) scanner.ScanResult {
					t.Helper()
					sc, err := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return ts }})
					if err != nil {
						t.Fatal(err)
					}
					res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
					if err != nil {
						t.Fatal(err)
					}
					return res
				}

				// Index first variant, then second variant so Asset.ID ordering exercises both directions.
				if aFirst {
					writeSidecarEPUBFile(t, pathA, bytesAlpha, baseTime)
					scanAt(baseTime)
					writeSidecarEPUBFile(t, pathB, bytesZeta, baseTime)
					scanAt(baseTime.Add(time.Second))
				} else {
					writeSidecarEPUBFile(t, pathB, bytesZeta, baseTime)
					scanAt(baseTime)
					writeSidecarEPUBFile(t, pathA, bytesAlpha, baseTime)
					scanAt(baseTime.Add(time.Second))
				}
				makeSidecarCBZ(t, pathV2, `<ComicInfo><Series>The Swap Saga</Series><Title>Middle Book</Title><Number>2</Number></ComicInfo>`)
				scanAt(baseTime.Add(2 * time.Second))

				assetAID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SwapEmb/A.epub'`, root.ID)
				assetBID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SwapEmb/B.epub'`, root.ID)
				vol1ID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetAID)
				vol2ID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SwapEmb/V2.cbz'`, root.ID)
				serID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, vol1ID)

				assetA, err := cw.GetAssetByID(ctx, assetAID)
				if err != nil {
					t.Fatal(err)
				}
				userID := seedUserAndReadingProgress(ctx, t, db, tx, "swap-reader-"+orderName, *assetA, 1)

				if vol1, _ := cw.GetVolumeByID(ctx, vol1ID); vol1.TitleSort == nil || *vol1.TitleSort != "Alpha Sort" {
					t.Fatalf("expected initial Alpha Sort, got %v", vol1.TitleSort)
				}
				if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol1ID, vol2ID}) {
					t.Fatalf("expected Alpha before Middle, got %v", got)
				}

				// Injected rollback on swap leaves paths, title_sort, and ownership intact.
				evBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, vol1ID, string(domain.EventVolumeMetadataChanged))
				swapFilesOnDisk(t, pathA, pathB, baseTime.Add(time.Minute))
				failTx := &sidecarFailUpdateVolumeTx{Transactor: tx, failOnce: true}
				failSc, _ := scanner.NewScanner(failTx, scanner.Options{Now: func() time.Time { return baseTime.Add(time.Minute) }})
				if _, err := failSc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats}); err == nil {
					t.Fatal("expected injected rollback error on shared-volume swap")
				}
				if gotPath := testdb.QueryVal[string](ctx, t, db, `SELECT rel_path_display FROM media_assets WHERE id = $1`, assetAID); gotPath != "SwapEmb/A.epub" {
					t.Fatalf("rollback moved asset A to %q", gotPath)
				}
				if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); !ok || srcID != "embedded:"+assetAID {
					t.Fatalf("rollback altered ownership: ok=%v src=%q", ok, srcID)
				}

				// Retry swap succeeds atomically with final winner Zeta Sort and embedded:assetB ownership.
				res := scanAt(baseTime.Add(2 * time.Minute))
				if res.MovedCount != 2 {
					t.Fatalf("expected MovedCount=2 for swap, got %d", res.MovedCount)
				}
				vol1, _ := cw.GetVolumeByID(ctx, vol1ID)
				if vol1.TitleSort == nil || *vol1.TitleSort != "Zeta Sort" {
					t.Fatalf("expected final winner 'Zeta Sort', got %v", vol1.TitleSort)
				}
				if srcID, srcKind, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); !ok || srcKind != "embedded" || srcID != "embedded:"+assetBID {
					t.Fatalf("expected ownership embedded:%s, got ok=%v kind=%q id=%q", assetBID, ok, srcKind, srcID)
				}
				if gotKey := testdb.QueryVal[[]byte](ctx, t, db, `SELECT title_sort_key FROM volumes WHERE id = $1`, vol1ID); !bytes.Equal(gotKey, sortkey.NaturalKey("Zeta Sort")) {
					t.Fatalf("title_sort_key mismatch after swap: %x", gotKey)
				}
				if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol2ID, vol1ID}) {
					t.Fatalf("expected Middle before Zeta after swap, got %v", got)
				}
				if evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, vol1ID, string(domain.EventVolumeMetadataChanged)); evAfter != evBefore+1 {
					t.Fatalf("expected exactly 1 volume.metadata_changed event for swap: %d -> %d", evBefore, evAfter)
				}

				// Fresh scanner restart is an idempotent no-op.
				updBefore := vol1.UpdatedAt
				evTotalBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, vol1ID)
				scanAt(baseTime.Add(3 * time.Minute))
				if after, _ := cw.GetVolumeByID(ctx, vol1ID); !after.UpdatedAt.Equal(updBefore) {
					t.Fatalf("restart bumped updated_at: %s -> %s", updBefore, after.UpdatedAt)
				}
				if evTotalAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, vol1ID); evTotalAfter != evTotalBefore {
					t.Fatalf("restart emitted events: %d -> %d", evTotalBefore, evTotalAfter)
				}

				// Remove winning embedded sort from A.epub (now assetB) -> transfers to surviving B.epub (assetA, Alpha Sort).
				writeSidecarEPUBFile(t, pathA, bytesNoneZeta, baseTime.Add(4*time.Minute))
				scanAt(baseTime.Add(4 * time.Minute))
				if vol1, _ = cw.GetVolumeByID(ctx, vol1ID); vol1.TitleSort == nil || *vol1.TitleSort != "Alpha Sort" {
					t.Fatalf("expected transfer to surviving 'Alpha Sort', got %v", vol1.TitleSort)
				}
				if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); !ok || srcID != "embedded:"+assetAID {
					t.Fatalf("expected surviving owner embedded:%s, got ok=%v src=%q", assetAID, ok, srcID)
				}
				if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol1ID, vol2ID}) {
					t.Fatalf("expected Alpha before Middle after transfer, got %v", got)
				}

				// Remove remaining embedded sort from B.epub (assetA) -> clears to NULL and restores fallback key.
				writeSidecarEPUBFile(t, pathB, bytesNoneAlpha, baseTime.Add(5*time.Minute))
				scanAt(baseTime.Add(5 * time.Minute))
				if vol1, _ = cw.GetVolumeByID(ctx, vol1ID); vol1.TitleSort != nil {
					t.Fatalf("expected nil title_sort after removing last embedded source, got %v", *vol1.TitleSort)
				}
				if _, _, ok := queryVolumeTitleSortOwner(ctx, t, db, vol1ID); ok {
					t.Fatal("expected title_sort ownership removed after clearing")
				}
				if gotKey := testdb.QueryVal[[]byte](ctx, t, db, `SELECT title_sort_key FROM volumes WHERE id = $1`, vol1ID); !bytes.Equal(gotKey, sortkey.NaturalKey("The Swap Book")) {
					t.Fatalf("expected fallback key for 'The Swap Book', got %x", gotKey)
				}
				if got := queryVolumeIDsBySortKey(ctx, t, db, serID); !slices.Equal(got, []string{vol2ID, vol1ID}) {
					t.Fatalf("expected Middle before 'The Swap Book' fallback, got %v", got)
				}

				// Verify identities and reading progress preserved.
				if gotSerID := testdb.QueryVal[string](ctx, t, db, `SELECT series_id FROM series_memberships WHERE volume_id = $1 AND is_primary = TRUE`, vol1ID); gotSerID != serID {
					t.Fatalf("series ID changed: %s -> %s", serID, gotSerID)
				}
				assertReadingProgressPreserved(ctx, t, db, userID, vol1ID, assetAID, 1)
			})
		}
	})

	t.Run("embedded three-variant cycle in both rotation directions", func(t *testing.T) {
		rootDir := t.TempDir()
		dir := filepath.Join(rootDir, "CycleEmb")
		pathA := filepath.Join(dir, "A.epub")
		pathB := filepath.Join(dir, "B.epub")
		pathC := filepath.Join(dir, "C.epub")

		writeSidecarEPUBFile(t, pathA, buildSidecarEPUBBytes(t, "Cycle Saga", "Cycle Book", "Alpha Sort"), baseTime)
		writeSidecarEPUBFile(t, pathB, buildSidecarEPUBBytes(t, "Cycle Saga", "Cycle Book", "Midway Sort"), baseTime)
		writeSidecarEPUBFile(t, pathC, buildSidecarEPUBBytes(t, "Cycle Saga", "Cycle Book", "Omega Sort"), baseTime)

		lib, root := seedSidecarLibrary(ctx, t, db, "CycleEmb", rootDir, nil)
		tx := postgres.NewTransactor(db.Pool)
		cw := postgres.NewCatalogueWriteRepository(db.Pool)
		scanAt := func(ts time.Time) scanner.ScanResult {
			t.Helper()
			sc, _ := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return ts }})
			res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
			if err != nil {
				t.Fatal(err)
			}
			return res
		}

		scanAt(baseTime)
		assetBID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'CycleEmb/B.epub'`, root.ID)
		assetCID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'CycleEmb/C.epub'`, root.ID)
		volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetBID)

		// Rotate 1 (A->B, B->C, C->A): assetC lands at A.epub -> Omega Sort.
		ev0 := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged))
		rotateThreeFilesOnDisk(t, pathA, pathB, pathC, baseTime.Add(time.Minute))
		if res := scanAt(baseTime.Add(time.Minute)); res.MovedCount != 3 {
			t.Fatalf("expected MovedCount=3 on rotate 1, got %d", res.MovedCount)
		}
		if vol, _ := cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != "Omega Sort" {
			t.Fatalf("expected Omega Sort after rotate 1, got %v", vol.TitleSort)
		}
		if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); !ok || srcID != "embedded:"+assetCID {
			t.Fatalf("expected embedded:%s after rotate 1, got ok=%v src=%q", assetCID, ok, srcID)
		}
		if ev1 := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged)); ev1 != ev0+1 {
			t.Fatalf("expected 1 volume.metadata_changed on rotate 1: %d -> %d", ev0, ev1)
		}

		// Rotate 2 (reverse order: A->C, C->B, B->A puts assetB at A.epub -> Midway Sort).
		rotateThreeFilesOnDisk(t, pathA, pathB, pathC, baseTime.Add(2*time.Minute))
		if res := scanAt(baseTime.Add(2 * time.Minute)); res.MovedCount != 3 {
			t.Fatalf("expected MovedCount=3 on rotate 2, got %d", res.MovedCount)
		}
		vol, _ := cw.GetVolumeByID(ctx, volID)
		if vol.TitleSort == nil || *vol.TitleSort != "Midway Sort" {
			t.Fatalf("expected Midway Sort after rotate 2, got %v", vol.TitleSort)
		}
		if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); !ok || srcID != "embedded:"+assetBID {
			t.Fatalf("expected embedded:%s after rotate 2, got ok=%v src=%q", assetBID, ok, srcID)
		}
		if ev2 := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged)); ev2 != ev0+2 {
			t.Fatalf("expected 1 volume.metadata_changed on rotate 2: %d -> %d", ev0+1, ev2)
		}

		// Restart no-op.
		upd := vol.UpdatedAt
		scanAt(baseTime.Add(3 * time.Minute))
		if after, _ := cw.GetVolumeByID(ctx, volID); !after.UpdatedAt.Equal(upd) {
			t.Fatalf("cycle restart bumped updated_at: %s -> %s", upd, after.UpdatedAt)
		}
	})

	t.Run("sidecar two-variant swap both orders zero transient event and simultaneous change", func(t *testing.T) {
		for _, aFirst := range []bool{true, false} {
			orderName := "b_first"
			if aFirst {
				orderName = "a_first"
			}
			t.Run(orderName, func(t *testing.T) {
				rootDir := t.TempDir()
				dir := filepath.Join(rootDir, "SidecarSwap")
				cbzA := filepath.Join(dir, "A.cbz")
				cbzB := filepath.Join(dir, "B.cbz")
				opfA := filepath.Join(dir, "A.opf")
				opfB := filepath.Join(dir, "B.opf")
				makeOPF := func(sort string) string {
					return fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?><package xmlns="http://www.idpf.org/2007/opf" version="3.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><meta name="calibre:title_sort" content="%s"/></metadata></package>`, sort)
				}

				lib, root := seedSidecarLibrary(ctx, t, db, "SidecarSwap-"+orderName, rootDir, nil)
				tx := postgres.NewTransactor(db.Pool)
				cw := postgres.NewCatalogueWriteRepository(db.Pool)
				scanAt := func(ts time.Time) scanner.ScanResult {
					t.Helper()
					sc, _ := scanner.NewScanner(tx, scanner.Options{Now: func() time.Time { return ts }})
					res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: formats})
					if err != nil {
						t.Fatal(err)
					}
					return res
				}

				if aFirst {
					makeSidecarCBZ(t, cbzA, `<ComicInfo><Series>Sidecar Swap Saga</Series><Title>Swap CBZ</Title><Number>1</Number><Notes>varA</Notes></ComicInfo>`)
					writeSidecarText(t, opfA, makeOPF("Alpha Sidecar"))
					scanAt(baseTime)
					makeSidecarCBZ(t, cbzB, `<ComicInfo><Series>Sidecar Swap Saga</Series><Title>Swap CBZ</Title><Number>1</Number><Notes>varB</Notes></ComicInfo>`)
					writeSidecarText(t, opfB, makeOPF("Zeta Sidecar"))
					scanAt(baseTime.Add(time.Second))
				} else {
					makeSidecarCBZ(t, cbzB, `<ComicInfo><Series>Sidecar Swap Saga</Series><Title>Swap CBZ</Title><Number>1</Number><Notes>varB</Notes></ComicInfo>`)
					writeSidecarText(t, opfB, makeOPF("Zeta Sidecar"))
					scanAt(baseTime)
					makeSidecarCBZ(t, cbzA, `<ComicInfo><Series>Sidecar Swap Saga</Series><Title>Swap CBZ</Title><Number>1</Number><Notes>varA</Notes></ComicInfo>`)
					writeSidecarText(t, opfA, makeOPF("Alpha Sidecar"))
					scanAt(baseTime.Add(time.Second))
				}

				assetAID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SidecarSwap/A.cbz'`, root.ID)
				assetBID := testdb.QueryVal[string](ctx, t, db, `SELECT id FROM media_assets WHERE library_root_id = $1 AND rel_path_display = 'SidecarSwap/B.cbz'`, root.ID)
				volID := testdb.QueryVal[string](ctx, t, db, `SELECT volume_id FROM media_assets WHERE id = $1`, assetAID)
				volBefore, _ := cw.GetVolumeByID(ctx, volID)
				evBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged))

				// Swap CBZs leaving sidecars in place: final value stays Alpha Sidecar with ZERO transient flip/event.
				swapFilesOnDisk(t, cbzA, cbzB, baseTime.Add(time.Minute))
				if res := scanAt(baseTime.Add(time.Minute)); res.MovedCount != 2 {
					t.Fatalf("expected MovedCount=2, got %d", res.MovedCount)
				}
				volAfter, _ := cw.GetVolumeByID(ctx, volID)
				if volAfter.TitleSort == nil || *volAfter.TitleSort != "Alpha Sidecar" {
					t.Fatalf("expected Alpha Sidecar after sidecar swap, got %v", volAfter.TitleSort)
				}
				if !volAfter.UpdatedAt.Equal(volBefore.UpdatedAt) {
					t.Fatalf("transient updated_at bump during unchanged-winner sidecar swap: %s -> %s", volBefore.UpdatedAt, volAfter.UpdatedAt)
				}
				if evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged)); evAfter != evBefore {
					t.Fatalf("expected 0 volume.metadata_changed on unchanged-winner sidecar swap: %d -> %d", evBefore, evAfter)
				}
				wantOwnerA := "sidecar:" + root.ID + ":" + hex.EncodeToString([]byte("SidecarSwap/A.opf")) + ":" + assetBID
				if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); !ok || srcID != wantOwnerA {
					t.Fatalf("expected owner %q, got ok=%v src=%q", wantOwnerA, ok, srcID)
				}

				// Restart no-op.
				scanAt(baseTime.Add(2 * time.Minute))
				if after, _ := cw.GetVolumeByID(ctx, volID); !after.UpdatedAt.Equal(volBefore.UpdatedAt) {
					t.Fatalf("restart bumped updated_at: %s -> %s", volBefore.UpdatedAt, after.UpdatedAt)
				}

				// Swap back while changing A.opf simultaneously -> exactly 1 volume.metadata_changed and accurate provenance.
				swapFilesOnDisk(t, cbzA, cbzB, baseTime.Add(3*time.Minute))
				writeSidecarText(t, opfA, makeOPF("New Winner"))
				if res := scanAt(baseTime.Add(3 * time.Minute)); res.MovedCount != 2 {
					t.Fatalf("expected MovedCount=2 on simultaneous swap+edit, got %d", res.MovedCount)
				}
				if vol, _ := cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != "New Winner" {
					t.Fatalf("expected 'New Winner', got %v", vol.TitleSort)
				}
				wantOwnerA2 := "sidecar:" + root.ID + ":" + hex.EncodeToString([]byte("SidecarSwap/A.opf")) + ":" + assetAID
				if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); !ok || srcID != wantOwnerA2 {
					t.Fatalf("expected owner %q, got ok=%v src=%q", wantOwnerA2, ok, srcID)
				}
				if evAfter := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND kind = $2`, volID, string(domain.EventVolumeMetadataChanged)); evAfter != evBefore+1 {
					t.Fatalf("expected 1 volume.metadata_changed on simultaneous swap+edit: %d -> %d", evBefore, evAfter)
				}

				// Remove A.opf -> transfers to B.opf (Zeta Sidecar, assetB).
				if err := os.Remove(opfA); err != nil {
					t.Fatal(err)
				}
				scanAt(baseTime.Add(4 * time.Minute))
				if vol, _ := cw.GetVolumeByID(ctx, volID); vol.TitleSort == nil || *vol.TitleSort != "Zeta Sidecar" {
					t.Fatalf("expected transfer to 'Zeta Sidecar', got %v", vol.TitleSort)
				}
				wantOwnerB := "sidecar:" + root.ID + ":" + hex.EncodeToString([]byte("SidecarSwap/B.opf")) + ":" + assetBID
				if srcID, _, ok := queryVolumeTitleSortOwner(ctx, t, db, volID); !ok || srcID != wantOwnerB {
					t.Fatalf("expected owner %q, got ok=%v src=%q", wantOwnerB, ok, srcID)
				}

				// Remove B.opf -> clears to NULL and restores fallback key.
				if err := os.Remove(opfB); err != nil {
					t.Fatal(err)
				}
				scanAt(baseTime.Add(5 * time.Minute))
				if vol, _ := cw.GetVolumeByID(ctx, volID); vol.TitleSort != nil {
					t.Fatalf("expected nil title_sort after removing B.opf, got %v", *vol.TitleSort)
				}
				if gotKey := testdb.QueryVal[[]byte](ctx, t, db, `SELECT title_sort_key FROM volumes WHERE id = $1`, volID); !bytes.Equal(gotKey, sortkey.NaturalKey("Swap CBZ")) {
					t.Fatalf("expected fallback key for 'Swap CBZ', got %x", gotKey)
				}
			})
		}
	})
}
