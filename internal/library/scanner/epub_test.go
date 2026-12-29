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

type epubCollectionSpec struct {
	id       string
	title    string
	colType  string
	position string
}

func buildCustomEPUB(t *testing.T, title, isbn, publisher string, cols []epubCollectionSpec) []byte {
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
	var colXML bytes.Buffer
	for _, c := range cols {
		colXML.WriteString(`    <meta property="belongs-to-collection" id="` + c.id + `">` + c.title + "</meta>\n")
		if c.colType != "" {
			colXML.WriteString(`    <meta refines="#` + c.id + `" property="collection-type">` + c.colType + "</meta>\n")
		}
		if c.position != "" {
			colXML.WriteString(`    <meta refines="#` + c.id + `" property="group-position">` + c.position + "</meta>\n")
		}
	}
	writeEntry("META-INF/container.xml", `<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles><rootfile full-path="OEBPS/package.opf" media-type="application/oebps-package+xml"/></rootfiles>
</container>`)
	writeEntry("OEBPS/package.opf", `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="uid">urn:isbn:`+isbn+`</dc:identifier>
    <dc:title>`+title+`</dc:title>
    <dc:language>en</dc:language>
    <dc:publisher>`+publisher+`</dc:publisher>
`+colXML.String()+`  </metadata>
  <manifest><item id="ch1" href="ch1.xhtml" media-type="application/xhtml+xml"/></manifest>
  <spine><itemref idref="ch1" linear="yes"/></spine>
</package>`)
	writeEntry("OEBPS/ch1.xhtml", `<?xml version="1.0" encoding="UTF-8"?><html xmlns="http://www.w3.org/1999/xhtml"><body><p>`+title+`</p></body></html>`)
	if err := zw.Close(); err != nil {
		t.Fatalf("close epub zip: %v", err)
	}
	return buf.Bytes()
}

func newEPUBTestRegistry(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), epub.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register %s: %v", f.Name, err)
		}
	}
	return reg
}

func bumpMtime(t *testing.T, path string, delta time.Duration) {
	t.Helper()
	future := time.Now().UTC().Add(delta).Truncate(time.Second)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatalf("chtimes %s: %v", path, err)
	}
}

func loadEPUBMembershipsBySeries(
	ctx context.Context,
	t *testing.T,
	transactor storage.Transactor,
	volumeID string,
) (map[string]domain.SeriesMembership, map[string]domain.Series) {
	t.Helper()
	bySeries := make(map[string]domain.SeriesMembership)
	seriesMap := make(map[string]domain.Series)
	if err := transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		ms, err := tx.SeriesMemberships().ListMembershipsByVolume(ctx, volumeID)
		if err != nil {
			return err
		}
		for _, m := range ms {
			bySeries[m.SeriesID] = m
			s, err := tx.CatalogueWrites().GetSeriesByID(ctx, m.SeriesID)
			if err != nil {
				return err
			}
			seriesMap[m.SeriesID] = *s
		}
		return nil
	}); err != nil {
		t.Fatalf("load memberships for %s: %v", volumeID, err)
	}
	return bySeries, seriesMap
}

func membershipByTitle(
	t *testing.T,
	bySeries map[string]domain.SeriesMembership,
	seriesMap map[string]domain.Series,
	title string,
) (domain.SeriesMembership, domain.Series) {
	t.Helper()
	for sid, s := range seriesMap {
		if s.Title == title {
			return bySeries[sid], s
		}
	}
	t.Fatalf("missing membership for series %q in %+v", title, seriesMap)
	return domain.SeriesMembership{}, domain.Series{}
}

func TestEPUBScan_ModifiedRescanProtectedPrimaryAndSecondaries(t *testing.T) {
	t.Parallel()

	t.Run("same_resolver_manual_primary", func(t *testing.T) {
		t.Parallel()
		_, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rootDir := t.TempDir()
		rel := "novels/book.epub"
		diskPath := filepath.Join(rootDir, rel)
		cols := []epubCollectionSpec{
			{id: "c1", title: "Main Saga", colType: "series", position: "2"},
			{id: "c2", title: "Anthology Box", colType: "set", position: "5"},
		}
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Book v1", "9780000000101", "Old Press", cols))

		lib, libRoots := seedLibrary(t, transactor, "EPUB Same Primary", domain.DefaultResolverChain(), []byte(rootDir))
		sc := mustScanner(t, transactor, scanner.Options{})
		reg := newEPUBTestRegistry(t)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.IndexedCount != 1 {
			t.Fatalf("initial scan = (%+v, %v)", res, err)
		}
		asset0 := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)[0]
		bySeries0, series0 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset0.VolumeID)
		prim0, primSeries0 := membershipByTitle(t, bySeries0, series0, "Main Saga")
		sec0, secSeries0 := membershipByTitle(t, bySeries0, series0, "Anthology Box")

		// Override primary to MANUAL with custom position 99; keep unlocked METADATA secondary.
		pos99 := 99.0
		if err := transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			return tx.SeriesMemberships().SetVolumeMemberships(ctx, asset0.VolumeID, []domain.SeriesMembership{
				{VolumeID: asset0.VolumeID, SeriesID: prim0.SeriesID, IsPrimary: true, Kind: domain.MembershipKindSeries, Position: &pos99, Source: domain.MembershipSourceManual},
				sec0,
			})
		}); err != nil {
			t.Fatalf("set manual primary: %v", err)
		}

		// Modified rescan 1: title and publisher change; collections unchanged.
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Book v2", "9780000000101", "New Press", cols))
		bumpMtime(t, diskPath, 2*time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
			t.Fatalf("modified rescan 1 = (%+v, %v)", res, err)
		}
		asset1 := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)[0]
		if asset1.ID != asset0.ID || asset1.VolumeID != asset0.VolumeID {
			t.Fatalf("identity changed: before=(%s,%s) after=(%s,%s)", asset0.ID, asset0.VolumeID, asset1.ID, asset1.VolumeID)
		}
		bySeries1, series1 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset1.VolumeID)
		if len(bySeries1) != 2 {
			t.Fatalf("memberships len = %d (%+v), want 2", len(bySeries1), bySeries1)
		}
		prim1, primSeries1 := membershipByTitle(t, bySeries1, series1, "Main Saga")
		sec1, secSeries1 := membershipByTitle(t, bySeries1, series1, "Anthology Box")
		if !prim1.IsPrimary || prim1.Source != domain.MembershipSourceManual || prim1.Position == nil || *prim1.Position != 99 {
			t.Fatalf("manual primary altered: %+v", prim1)
		}
		if primSeries1.ID != primSeries0.ID || primSeries1.Publisher == nil || *primSeries1.Publisher != "New Press" {
			t.Fatalf("expected sidecar publisher refresh on same series, got %+v", primSeries1)
		}
		if sec1.IsPrimary || secSeries1.ID != secSeries0.ID || sec1.Kind != sec0.Kind || sec1.Position == nil || *sec1.Position != 5 {
			t.Fatalf("secondary altered unexpectedly: %+v", sec1)
		}

		// Modified rescan 2: update unlocked secondary pos 5 -> 6 and add Winter Shelf pos 1.
		cols2 := []epubCollectionSpec{
			{id: "c1", title: "Main Saga", colType: "series", position: "2"},
			{id: "c2", title: "Anthology Box", colType: "set", position: "6"},
			{id: "c3", title: "Winter Shelf", colType: "set", position: "1"},
		}
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Book v3", "9780000000101", "New Press", cols2))
		bumpMtime(t, diskPath, 4*time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
			t.Fatalf("modified rescan 2 = (%+v, %v)", res, err)
		}
		bySeries2, series2 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset0.VolumeID)
		if len(bySeries2) != 3 {
			t.Fatalf("memberships len = %d (%+v), want 3", len(bySeries2), bySeries2)
		}
		prim2, _ := membershipByTitle(t, bySeries2, series2, "Main Saga")
		sec2, secSeries2 := membershipByTitle(t, bySeries2, series2, "Anthology Box")
		win2, _ := membershipByTitle(t, bySeries2, series2, "Winter Shelf")
		if !prim2.IsPrimary || prim2.Source != domain.MembershipSourceManual || prim2.Position == nil || *prim2.Position != 99 {
			t.Fatalf("manual primary altered on rescan 2: %+v", prim2)
		}
		if secSeries2.ID != secSeries0.ID || sec2.Kind != sec0.Kind || sec2.Position == nil || *sec2.Position != 6 {
			t.Fatalf("unlocked secondary not updated to 6: %+v", sec2)
		}
		if win2.IsPrimary || win2.Source != domain.MembershipSourceMetadata || win2.Position == nil || *win2.Position != 1 {
			t.Fatalf("new secondary unexpected: %+v", win2)
		}

		// Lock Anthology Box position and verify modified rescan 3 leaves it at 6.
		if err := transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			locked := sec2
			locked.LockedFields = domain.FieldLocks{"position": true}
			return tx.SeriesMemberships().SetVolumeMemberships(ctx, asset0.VolumeID, []domain.SeriesMembership{prim2, locked, win2})
		}); err != nil {
			t.Fatalf("lock secondary position: %v", err)
		}
		cols3 := []epubCollectionSpec{
			{id: "c1", title: "Main Saga", colType: "series", position: "2"},
			{id: "c2", title: "Anthology Box", colType: "set", position: "8"},
			{id: "c3", title: "Winter Shelf", colType: "set", position: "3"},
		}
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Book v4", "9780000000101", "New Press", cols3))
		bumpMtime(t, diskPath, 6*time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
			t.Fatalf("modified rescan 3 = (%+v, %v)", res, err)
		}
		bySeries3, series3 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset0.VolumeID)
		sec3, _ := membershipByTitle(t, bySeries3, series3, "Anthology Box")
		win3, _ := membershipByTitle(t, bySeries3, series3, "Winter Shelf")
		if sec3.Position == nil || *sec3.Position != 6 {
			t.Fatalf("locked secondary position changed: %+v, want 6", sec3)
		}
		if win3.Position == nil || *win3.Position != 3 {
			t.Fatalf("unlocked secondary position = %+v, want 3", win3)
		}
	})

	t.Run("different_resolver_manual_primary", func(t *testing.T) {
		t.Parallel()
		_, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rootDir := t.TempDir()
		rel := "novels/diff.epub"
		diskPath := filepath.Join(rootDir, rel)
		cols := []epubCollectionSpec{
			{id: "c1", title: "Main Saga", colType: "series", position: "2"},
			{id: "c2", title: "Anthology Box", colType: "set", position: "5"},
		}
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Diff v1", "9780000000102", "Press A", cols))

		lib, libRoots := seedLibrary(t, transactor, "EPUB Diff Primary", domain.DefaultResolverChain(), []byte(rootDir))
		sc := mustScanner(t, transactor, scanner.Options{})
		reg := newEPUBTestRegistry(t)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.IndexedCount != 1 {
			t.Fatalf("initial scan = (%+v, %v)", res, err)
		}
		asset0 := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)[0]
		bySeries0, series0 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset0.VolumeID)
		sec0, secSeries0 := membershipByTitle(t, bySeries0, series0, "Anthology Box")

		// Assign a distinct MANUAL primary series and keep Anthology Box secondary.
		manualKey := "manual:custom-shelf"
		manualPub := "Keep Me"
		now := time.Now().UTC()
		manualSeries := domain.Series{
			LibraryID:   lib.ID,
			ResolverKey: &manualKey,
			Title:       "Manual Shelf",
			TitleSort:   "Manual Shelf",
			Publisher:   &manualPub,
			Status:      domain.SeriesStatusOngoing,
			Genres:      []string{},
			Tags:        []string{},
			ExternalIDs: map[string]any{},
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		pos42 := 42.0
		if err := transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			if _, err := tx.CatalogueWrites().FindOrCreateSeriesByResolverKey(ctx, &manualSeries); err != nil {
				return err
			}
			return tx.SeriesMemberships().SetVolumeMemberships(ctx, asset0.VolumeID, []domain.SeriesMembership{
				{VolumeID: asset0.VolumeID, SeriesID: manualSeries.ID, IsPrimary: true, Kind: domain.MembershipKindSeries, Position: &pos42, Source: domain.MembershipSourceManual},
				sec0,
			})
		}); err != nil {
			t.Fatalf("assign manual different primary: %v", err)
		}

		// Modified rescan 1: preserves manual primary and Anthology Box; does not demote Main Saga.
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Diff v2", "9780000000102", "Press B", cols))
		bumpMtime(t, diskPath, 2*time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
			t.Fatalf("modified rescan 1 = (%+v, %v)", res, err)
		}
		asset1 := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)[0]
		if asset1.ID != asset0.ID || asset1.VolumeID != asset0.VolumeID {
			t.Fatalf("identity changed: before=(%s,%s) after=(%s,%s)", asset0.ID, asset0.VolumeID, asset1.ID, asset1.VolumeID)
		}
		bySeries1, series1 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset1.VolumeID)
		if len(bySeries1) != 2 {
			t.Fatalf("memberships len = %d (%+v), want 2 (manual primary + secondary only)", len(bySeries1), series1)
		}
		prim1, primSeries1 := membershipByTitle(t, bySeries1, series1, "Manual Shelf")
		sec1, secSeries1 := membershipByTitle(t, bySeries1, series1, "Anthology Box")
		if !prim1.IsPrimary || prim1.Source != domain.MembershipSourceManual || prim1.Position == nil || *prim1.Position != 42 {
			t.Fatalf("manual primary altered: %+v", prim1)
		}
		if primSeries1.Publisher == nil || *primSeries1.Publisher != "Keep Me" {
			t.Fatalf("unrelated manual primary series metadata overwritten: %+v", primSeries1)
		}
		if sec1.IsPrimary || secSeries1.ID != secSeries0.ID || sec1.Kind != sec0.Kind || sec1.Position == nil || *sec1.Position != 5 {
			t.Fatalf("secondary altered: %+v", sec1)
		}

		// Modified rescan 2: secondary position updates 5 -> 7 while manual primary stays untouched.
		cols2 := []epubCollectionSpec{
			{id: "c1", title: "Main Saga", colType: "series", position: "2"},
			{id: "c2", title: "Anthology Box", colType: "set", position: "7"},
		}
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Diff v3", "9780000000102", "Press C", cols2))
		bumpMtime(t, diskPath, 4*time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
			t.Fatalf("modified rescan 2 = (%+v, %v)", res, err)
		}
		bySeries2, series2 := loadEPUBMembershipsBySeries(ctx, t, transactor, asset0.VolumeID)
		if len(bySeries2) != 2 {
			t.Fatalf("memberships len = %d (%+v), want 2", len(bySeries2), series2)
		}
		prim2, _ := membershipByTitle(t, bySeries2, series2, "Manual Shelf")
		sec2, secSeries2 := membershipByTitle(t, bySeries2, series2, "Anthology Box")
		if !prim2.IsPrimary || prim2.Position == nil || *prim2.Position != 42 {
			t.Fatalf("manual primary altered on rescan 2: %+v", prim2)
		}
		if secSeries2.ID != secSeries0.ID || sec2.Kind != sec0.Kind || sec2.Position == nil || *sec2.Position != 7 {
			t.Fatalf("secondary did not update to 7: %+v", sec2)
		}
	})

	t.Run("volume_memberships_lock", func(t *testing.T) {
		t.Parallel()
		_, transactor := setupIndexerTestDB(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rootDir := t.TempDir()
		rel := "novels/locked.epub"
		diskPath := filepath.Join(rootDir, rel)
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Lock v1", "9780000000103", "P1", []epubCollectionSpec{
			{id: "c1", title: "Locked Primary", colType: "series", position: "1"},
			{id: "c2", title: "Locked Secondary", colType: "set", position: "4"},
		}))
		lib, libRoots := seedLibrary(t, transactor, "EPUB Vol Lock", domain.DefaultResolverChain(), []byte(rootDir))
		sc := mustScanner(t, transactor, scanner.Options{})
		reg := newEPUBTestRegistry(t)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.IndexedCount != 1 {
			t.Fatalf("initial scan = (%+v, %v)", res, err)
		}
		asset0 := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)[0]
		if err := transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			vol, err := tx.CatalogueWrites().GetVolumeByIDForUpdate(ctx, asset0.VolumeID)
			if err != nil {
				return err
			}
			vol.LockedFields = domain.FieldLocks{"memberships": true}
			return tx.CatalogueWrites().UpdateVolume(ctx, vol)
		}); err != nil {
			t.Fatalf("lock volume memberships: %v", err)
		}
		writeDiskFile(t, diskPath, buildCustomEPUB(t, "Lock v2", "9780000000103", "P2", []epubCollectionSpec{
			{id: "c1", title: "Other Series", colType: "series", position: "9"},
			{id: "c2", title: "New Shelf", colType: "set", position: "2"},
		}))
		bumpMtime(t, diskPath, 2*time.Second)
		if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
			t.Fatalf("modified rescan = (%+v, %v)", res, err)
		}
		bySeries, series := loadEPUBMembershipsBySeries(ctx, t, transactor, asset0.VolumeID)
		if len(bySeries) != 2 {
			t.Fatalf("memberships len = %d (%+v), want 2", len(bySeries), series)
		}
		membershipByTitle(t, bySeries, series, "Locked Primary")
		membershipByTitle(t, bySeries, series, "Locked Secondary")
	})
}

func TestEPUBScan_FolderFirstRetainsAllCollectionsAcrossRescan(t *testing.T) {
	t.Parallel()
	_, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	singlePath := filepath.Join(rootDir, "Organized Folder/single.epub")
	multiPath := filepath.Join(rootDir, "Organized Folder/multi.epub")
	writeDiskFile(t, singlePath, buildCustomEPUB(t, "Single v1", "9780000000201", "Press", []epubCollectionSpec{
		{id: "c1", title: "Solo Collection", colType: "series", position: "3"},
	}))
	writeDiskFile(t, multiPath, buildCustomEPUB(t, "Multi v1", "9780000000202", "Press", []epubCollectionSpec{
		{id: "c1", title: "Main Saga", colType: "series", position: "2"},
		{id: "c2", title: "Anthology Box", colType: "set", position: "5"},
	}))

	folderFirst := []domain.ResolverName{domain.ResolverFolder, domain.ResolverMetadata, domain.ResolverFilename}
	lib, libRoots := seedLibrary(t, transactor, "Folder First EPUB", folderFirst, []byte(rootDir))
	sc := mustScanner(t, transactor, scanner.Options{})
	reg := newEPUBTestRegistry(t)
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 2, Formats: reg}); err != nil || res.IndexedCount != 2 {
		t.Fatalf("initial scan = (%+v, %v)", res, err)
	}

	assets := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)
	byPath := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		byPath[string(a.RelPathBytes)] = a
	}

	singleAsset := byPath["Organized Folder/single.epub"]
	sMembers, sSeries := loadEPUBMembershipsBySeries(ctx, t, transactor, singleAsset.VolumeID)
	if len(sMembers) != 2 {
		t.Fatalf("single memberships len = %d (%+v), want 2", len(sMembers), sSeries)
	}
	sPrim, _ := membershipByTitle(t, sMembers, sSeries, "Organized Folder")
	sSec, _ := membershipByTitle(t, sMembers, sSeries, "Solo Collection")
	if !sPrim.IsPrimary || sSec.IsPrimary || sSec.Source != domain.MembershipSourceMetadata || sSec.Position == nil || *sSec.Position != 3 {
		t.Fatalf("single memberships = prim:%+v sec:%+v", sPrim, sSec)
	}

	multiAsset := byPath["Organized Folder/multi.epub"]
	mMembers0, mSeries0 := loadEPUBMembershipsBySeries(ctx, t, transactor, multiAsset.VolumeID)
	if len(mMembers0) != 3 {
		t.Fatalf("multi memberships len = %d (%+v), want 3", len(mMembers0), mSeries0)
	}
	mPrim0, mPrimSeries0 := membershipByTitle(t, mMembers0, mSeries0, "Organized Folder")
	mSec1, mSec1Series := membershipByTitle(t, mMembers0, mSeries0, "Main Saga")
	mSec2, mSec2Series := membershipByTitle(t, mMembers0, mSeries0, "Anthology Box")
	if !mPrim0.IsPrimary || mSec1.IsPrimary || mSec2.IsPrimary {
		t.Fatalf("multi primary flags wrong: prim=%+v sec1=%+v sec2=%+v", mPrim0, mSec1, mSec2)
	}
	if mSec1.Position == nil || *mSec1.Position != 2 || mSec2.Position == nil || *mSec2.Position != 5 {
		t.Fatalf("multi initial positions wrong: sec1=%+v sec2=%+v", mSec1, mSec2)
	}

	// Modified rescan updates both OPF secondary positions while keeping folder primary and identities.
	writeDiskFile(t, multiPath, buildCustomEPUB(t, "Multi v2", "9780000000202", "Press", []epubCollectionSpec{
		{id: "c1", title: "Main Saga", colType: "series", position: "9"},
		{id: "c2", title: "Anthology Box", colType: "set", position: "6"},
	}))
	bumpMtime(t, multiPath, 2*time.Second)
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 1, Formats: reg}); err != nil || res.ModifiedCount != 1 {
		t.Fatalf("modified rescan = (%+v, %v)", res, err)
	}
	mMembers1, mSeries1 := loadEPUBMembershipsBySeries(ctx, t, transactor, multiAsset.VolumeID)
	if len(mMembers1) != 3 {
		t.Fatalf("multi memberships after rescan = %d (%+v), want 3", len(mMembers1), mSeries1)
	}
	mPrim1, mPrimSeries1 := membershipByTitle(t, mMembers1, mSeries1, "Organized Folder")
	mSec1After, mSec1SeriesAfter := membershipByTitle(t, mMembers1, mSeries1, "Main Saga")
	mSec2After, mSec2SeriesAfter := membershipByTitle(t, mMembers1, mSeries1, "Anthology Box")
	if !mPrim1.IsPrimary || mPrimSeries1.ID != mPrimSeries0.ID {
		t.Fatalf("folder primary changed: %+v", mPrim1)
	}
	if mSec1SeriesAfter.ID != mSec1Series.ID || mSec1After.Kind != mSec1.Kind || mSec1After.Position == nil || *mSec1After.Position != 9 {
		t.Fatalf("Main Saga secondary after rescan = %+v", mSec1After)
	}
	if mSec2SeriesAfter.ID != mSec2Series.ID || mSec2After.Kind != mSec2.Kind || mSec2After.Position == nil || *mSec2After.Position != 6 {
		t.Fatalf("Anthology Box secondary after rescan = %+v", mSec2After)
	}
}
