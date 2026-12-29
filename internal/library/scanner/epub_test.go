package scanner_test

import (
	"archive/zip"
	"bytes"
	"context"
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
)

func buildTestMultiCollectionEPUB(t *testing.T, title, isbn, primaryCol, secondaryCol, author string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	mw, err := zw.CreateHeader(&zip.FileHeader{Name: "mimetype", Method: zip.Store})
	if err != nil {
		t.Fatalf("create mimetype: %v", err)
	}
	if _, err := mw.Write([]byte("application/epub+zip")); err != nil {
		t.Fatalf("write mimetype: %v", err)
	}

	writeEntry := func(name, content string) {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	writeEntry("META-INF/container.xml", `<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="OEBPS/package.opf" media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>`)

	writeEntry("OEBPS/package.opf", `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="uid">urn:isbn:`+isbn+`</dc:identifier>
    <dc:title>`+title+`</dc:title>
    <dc:language>en</dc:language>
    <dc:description>A synthetic reflowable EPUB test book.</dc:description>
    <dc:publisher>Tobiten Press</dc:publisher>
    <dc:creator id="c1">`+author+`</dc:creator>
    <meta refines="#c1" property="role" scheme="marc:relators">aut</meta>
    <meta property="belongs-to-collection" id="col1">`+primaryCol+`</meta>
    <meta refines="#col1" property="collection-type">series</meta>
    <meta refines="#col1" property="group-position">2</meta>
    <meta property="belongs-to-collection" id="col2">`+secondaryCol+`</meta>
    <meta refines="#col2" property="collection-type">set</meta>
    <meta refines="#col2" property="group-position">5</meta>
  </metadata>
  <manifest>
    <item id="ch1" href="text/ch%201.xhtml" media-type="application/xhtml+xml"/>
    <item id="css1" href="styles/book.css" media-type="text/css"/>
  </manifest>
  <spine>
    <itemref idref="ch1" linear="yes"/>
  </spine>
</package>`)

	writeEntry("OEBPS/text/ch 1.xhtml", `<?xml version="1.0" encoding="UTF-8"?>
<html xmlns="http://www.w3.org/1999/xhtml"><head><link rel="stylesheet" href="../styles/book.css"/></head><body><p>Hello EPUB</p></body></html>`)
	writeEntry("OEBPS/styles/book.css", `body { margin: 0; }`)

	if err := zw.Close(); err != nil {
		t.Fatalf("close epub zip: %v", err)
	}
	return buf.Bytes()
}

func TestEPUBScan_MetadataCreditsPrimarySecondaryMembershipsAndCBZIsolation(t *testing.T) {
	t.Parallel()
	_, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	epubBytes := buildTestMultiCollectionEPUB(t, "Starlight Volume 2", "9780000000002", "Starlight Saga", "Best Of 2026", "Akira Test")
	writeDiskFile(t, filepath.Join(rootDir, "novels/starlight-2.epub"), epubBytes)

	// Incidental-OPF CBZ must stay CBZ rather than being claimed as EPUB.
	cbzRaw, err := os.ReadFile(filepath.Join("..", "..", "container", "epub", "testdata", "incidental-opf.cbz"))
	if err != nil {
		t.Fatalf("read incidental-opf.cbz: %v", err)
	}
	writeDiskFile(t, filepath.Join(rootDir, "comics/incidental.cbz"), cbzRaw)

	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), epub.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register %s: %v", f.Name, err)
		}
	}

	lib, libRoots := seedLibrary(t, transactor, "Mixed EPUB Lib", domain.DefaultResolverChain(), []byte(rootDir))
	rootID := libRoots[0].ID
	sc := mustScanner(t, transactor, scanner.Options{})

	before := snapshotTree(t, rootDir)
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 2, Formats: reg})
	if err != nil || !res.Complete || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v), want 2 indexed", res, err)
	}
	assertTreeUnchanged(t, "root", rootDir, before)

	assets := listAssetsForRoot(ctx, t, transactor, rootID)
	byPath := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		byPath[string(a.RelPathBytes)] = a
	}

	epubAsset, ok := byPath["novels/starlight-2.epub"]
	if !ok || epubAsset.Format != domain.MediaFormatEPUB || epubAsset.PageCount != 0 {
		t.Fatalf("epub asset = %+v, want EPUB with PageCount=0", epubAsset)
	}
	cbzAsset, ok := byPath["comics/incidental.cbz"]
	if !ok || cbzAsset.Format != domain.MediaFormatCBZ {
		t.Fatalf("incidental-opf asset = %+v, want CBZ", cbzAsset)
	}

	// Verify persisted volume metadata, primary+secondary memberships, and author credit.
	var (
		vol         *domain.Volume
		memberships []domain.SeriesMembership
		credits     []domain.Credit
	)
	if err := transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		var txErr error
		vol, txErr = tx.CatalogueWrites().GetVolumeByIDForUpdate(ctx, epubAsset.VolumeID)
		if txErr != nil {
			return txErr
		}
		memberships, txErr = tx.SeriesMemberships().ListMembershipsByVolume(ctx, vol.ID)
		if txErr != nil {
			return txErr
		}
		credits, txErr = tx.Credits().ListCreditsByVolume(ctx, vol.ID)
		return txErr
	}); err != nil {
		t.Fatalf("load indexed EPUB catalogue rows: %v", err)
	}

	if vol.Title == nil || *vol.Title != "Starlight Volume 2" || vol.PageCount != 0 {
		t.Fatalf("volume = %+v", vol)
	}
	if vol.ExternalIDs["isbn"] != "9780000000002" {
		t.Fatalf("external_ids = %+v, want isbn=9780000000002", vol.ExternalIDs)
	}
	if len(memberships) != 2 {
		t.Fatalf("memberships len = %d (%+v), want 2 (1 primary + 1 secondary)", len(memberships), memberships)
	}
	var primaryCount, secondaryCount int
	for _, m := range memberships {
		if m.IsPrimary {
			primaryCount++
		} else {
			secondaryCount++
		}
	}
	if primaryCount != 1 || secondaryCount != 1 {
		t.Fatalf("memberships = %+v, want 1 primary and 1 secondary", memberships)
	}
	if len(credits) != 1 || credits[0].Role != domain.CreditRoleAuthor {
		t.Fatalf("credits = %+v, want 1 author credit", credits)
	}

	// Rescan unchanged root -> zero new indexes, identity retained.
	res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 2, Formats: reg})
	if err != nil || res2.IndexedCount != 0 || res2.UnchangedCount != 2 {
		t.Fatalf("rescan = (%+v, %v), want 0 indexed and 2 unchanged", res2, err)
	}
}
