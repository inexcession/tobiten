package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func buildDaemonTestEPUB(t *testing.T) ([]byte, []byte, []byte) {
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
	ch1 := `<?xml version="1.0" encoding="UTF-8"?><html xmlns="http://www.w3.org/1999/xhtml"><head><link rel="stylesheet" href="../styles/book.css"/><script>alert(1)</script></head><body><p>Chapter One</p></body></html>`
	css := `body { font-family: serif; }`
	writeEntry("META-INF/container.xml", `<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles>
</container>`)
	writeEntry("OEBPS/content.opf", `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="uid">urn:isbn:9780000000042</dc:identifier>
    <dc:title>Reflowable Demo</dc:title>
    <dc:language>en</dc:language>
    <dc:creator>Demo Author</dc:creator>
    <meta property="belongs-to-collection" id="c1">Demo Series</meta>
    <meta refines="#c1" property="group-position">1</meta>
    <meta property="belongs-to-collection" id="c2">Demo Shelf</meta>
  </metadata>
  <manifest>
    <item id="ch1" href="text/ch%201.xhtml" media-type="application/xhtml+xml"/>
    <item id="css1" href="styles/book.css" media-type="text/css"/>
  </manifest>
  <spine><itemref idref="ch1" linear="yes"/></spine>
</package>`)
	writeEntry("OEBPS/text/ch 1.xhtml", ch1)
	writeEntry("OEBPS/styles/book.css", css)
	if err := zw.Close(); err != nil {
		t.Fatalf("close epub: %v", err)
	}
	return buf.Bytes(), []byte(ch1), []byte(css)
}

func TestDaemonEPUB_ScanSubpathKomgaNativeIsolationAndAuth(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatalf("mkdir library: %v", err)
	}
	epubRaw, ch1Raw, cssRaw := buildDaemonTestEPUB(t)
	epubPath := filepath.Join(libDir, "Reflowable.epub")
	if err := os.WriteFile(epubPath, epubRaw, 0o600); err != nil {
		t.Fatalf("write epub: %v", err)
	}

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_DATA_DIR=" + filepath.Join(baseDir, "data"),
		"TOBITEN_COVERS_DIR=" + filepath.Join(baseDir, "covers"),
		"TOBITEN_CACHE_DIR=" + filepath.Join(baseDir, "cache"),
		"TOBITEN_BASE_URL=http://localhost:8080/tobiten",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/tobiten/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	t.Cleanup(setup.Close)

	deps := defaultDaemonDependencies()
	ds, err := deps.newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	if err := ds.startBackground(ctx); err != nil {
		t.Fatalf("startBackground: %v", err)
	}
	defer ds.stopBackground()

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "epub-admin", "admin-pass-123", domain.RoleAdminID)
	restrictedUser := createTestUserWithPassword(ctx, t, userRepo, "epub-restricted", "reader-pass-123", domain.RoleRestrictedReaderID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "cred-epub-admin", nil)

	lib, err := ds.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "EPUB Lib",
		Mode:  domain.LibraryModeVirtual,
		Roots: [][]byte{[]byte(libDir)},
	})
	if err != nil {
		t.Fatalf("CreateLibrary: %v", err)
	}
	sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{DecoderLimiter: ds.decoderLimiter})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	scanRes, err := sc.ScanLibrary(ctx, lib.Library.ID, scanner.ScanOptions{
		Workers:        2,
		Formats:        ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
	})
	if err != nil || scanRes.IndexedCount != 1 {
		t.Fatalf("ScanLibrary = (%+v, %v), want 1 indexed", scanRes, err)
	}

	vols, err := ds.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}})
	if err != nil || len(vols.Items) != 1 {
		t.Fatalf("ListVolumes = (%+v, %v)", vols, err)
	}
	volID := vols.Items[0].ID

	reg := BuildRegistryWithDeps(cfg, ds.app, RegistryDeps{
		Scanner:        sc,
		ArchiveFormats: ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
	})
	srv, err := api.NewServerContext(ctx, api.ServerOptions{
		Config:   cfg,
		Logger:   discardLogger,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServerContext: %v", err)
	}
	defer func() { _ = srv.Close() }()
	handler := srv.Handler()

	doMethod := func(method, user, pass, path string, hdrs map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		if user != "" {
			req.SetBasicAuth(user, pass)
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	doReq := func(user, pass, path string, hdrs map[string]string) *httptest.ResponseRecorder {
		return doMethod(http.MethodGet, user, pass, path, hdrs)
	}

	// 1. Komga metadata, empty pages, byte-exact download, MIME/filename, HEAD, zero progress mutation.
	bookRec := doReq(adminUser.Username, "admin-pass-123", "/tobiten/komga/api/v1/books/"+volID, nil)
	if bookRec.Code != http.StatusOK {
		t.Fatalf("GET komga book = %d body=%s", bookRec.Code, bookRec.Body.String())
	}
	var book komga.BookDto
	if err := json.Unmarshal(bookRec.Body.Bytes(), &book); err != nil {
		t.Fatalf("unmarshal book: %v", err)
	}
	if book.Media.MediaProfile != "EPUB" || book.Media.MediaType != "application/epub+zip" || book.Media.PagesCount != 0 {
		t.Fatalf("unexpected komga media: %+v", book.Media)
	}
	if pagesRec := doReq(adminUser.Username, "admin-pass-123", "/tobiten/komga/api/v1/books/"+volID+"/pages", nil); pagesRec.Code != http.StatusOK || pagesRec.Body.String() != "[]\n" {
		t.Fatalf("GET komga pages = (%d, %q)", pagesRec.Code, pagesRec.Body.String())
	}
	dlRec := doReq(adminUser.Username, "admin-pass-123", "/tobiten/komga/api/v1/books/"+volID+"/file", nil)
	if dlRec.Code != http.StatusOK || !bytes.Equal(dlRec.Body.Bytes(), epubRaw) {
		t.Fatalf("GET komga file = %d len=%d want=%d", dlRec.Code, dlRec.Body.Len(), len(epubRaw))
	}
	if ct := dlRec.Header().Get("Content-Type"); ct != "application/epub+zip" {
		t.Fatalf("komga file Content-Type = %q, want application/epub+zip", ct)
	}
	if disp := dlRec.Header().Get("Content-Disposition"); !strings.Contains(disp, "Reflowable.epub") {
		t.Fatalf("komga file Content-Disposition = %q, want Reflowable.epub", disp)
	}

	// 2. Native publication emits configured subpath URLs (ignoring spoofed forwarded host).
	pubRec := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub", map[string]string{"X-Forwarded-Host": "evil.example"})
	if pubRec.Code != http.StatusOK {
		t.Fatalf("GET native epub = %d body=%s", pubRec.Code, pubRec.Body.String())
	}
	var pub app.EPUBPublication
	if err := json.Unmarshal(pubRec.Body.Bytes(), &pub); err != nil {
		t.Fatalf("unmarshal pub: %v", err)
	}
	if !strings.HasPrefix(pub.Spine[0].URL, "http://localhost:8080/tobiten/api/v1/volumes/"+volID+"/epub/spine/0") {
		t.Fatalf("unexpected spine URL: %q", pub.Spine[0].URL)
	}

	// 3. Stream spine 0 (with untrusted <script>) and relative escaped linked resource with strict sandbox CSP + HEAD + conditional 304.
	spRec := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub/spine/0", nil)
	if spRec.Code != http.StatusOK || !bytes.Equal(spRec.Body.Bytes(), ch1Raw) {
		t.Fatalf("GET spine/0 = %d body=%q", spRec.Code, spRec.Body.String())
	}
	spCSP := spRec.Header().Get("Content-Security-Policy")
	if !strings.HasPrefix(spCSP, "sandbox;") || strings.Contains(spCSP, "allow-same-origin") || strings.Contains(spCSP, "allow-scripts") {
		t.Fatalf("unsafe CSP on spine: %q", spCSP)
	}
	spETag := spRec.Header().Get("ETag")
	if spHead := doMethod(http.MethodHead, adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub/spine/0", nil); spHead.Code != http.StatusOK || spHead.Body.Len() != 0 || spHead.Header().Get("Content-Security-Policy") != spCSP {
		t.Fatalf("HEAD spine/0 = (%d, len=%d, csp=%q)", spHead.Code, spHead.Body.Len(), spHead.Header().Get("Content-Security-Policy"))
	}
	if sp304 := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub/spine/0", map[string]string{"If-None-Match": spETag}); sp304.Code != http.StatusNotModified {
		t.Fatalf("conditional spine/0 = %d, want 304", sp304.Code)
	}
	cssPath := "/tobiten/api/v1/volumes/" + volID + "/epub/resource?base=OEBPS%2Ftext%2Fch+1.xhtml&path=..%2Fstyles%2Fbook.css"
	cssRec := doReq(adminUser.Username, "admin-pass-123", cssPath, nil)
	if cssRec.Code != http.StatusOK || !bytes.Equal(cssRec.Body.Bytes(), cssRaw) {
		t.Fatalf("GET linked css = %d body=%q", cssRec.Code, cssRec.Body.String())
	}
	cssETag := cssRec.Header().Get("ETag")
	if cssHead := doMethod(http.MethodHead, adminUser.Username, "admin-pass-123", cssPath, nil); cssHead.Code != http.StatusOK || cssHead.Body.Len() != 0 {
		t.Fatalf("HEAD linked css = (%d, len=%d)", cssHead.Code, cssHead.Body.Len())
	}
	if css304 := doReq(adminUser.Username, "admin-pass-123", cssPath, map[string]string{"If-None-Match": cssETag}); css304.Code != http.StatusNotModified {
		t.Fatalf("conditional linked css = %d, want 304", css304.Code)
	}

	// 4. Reject unlisted container.xml, traversal, unauth (401), and restricted principal (404) across all endpoints.
	if r := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub/resource?path=META-INF%2Fcontainer.xml", nil); r.Code != http.StatusNotFound {
		t.Fatalf("unlisted container.xml = %d, want 404", r.Code)
	}
	if r := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub/resource?base=OEBPS%2Ftext%2Fch+1.xhtml&path=..%2F..%2F..%2Fsecret", nil); r.Code != http.StatusBadRequest {
		t.Fatalf("traversal = %d, want 400", r.Code)
	}
	for _, ep := range []string{
		"/tobiten/komga/api/v1/books/" + volID + "/file",
		"/tobiten/api/v1/volumes/" + volID + "/epub",
		"/tobiten/api/v1/volumes/" + volID + "/epub/spine/0",
		cssPath,
	} {
		if r := doReq("", "", ep, nil); r.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s = %d, want 401", ep, r.Code)
		}
		if r := doReq(restrictedUser.Username, "reader-pass-123", ep, nil); r.Code != http.StatusNotFound {
			t.Fatalf("restricted %s = %d, want 404", ep, r.Code)
		}
	}

	// 5. Passive EPUB browsing, downloads, spine and resource reads must persist zero reading progress rows.
	var progressRows int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM reading_progress WHERE volume_id = $1`, volID).Scan(&progressRows); err != nil {
		t.Fatalf("query reading_progress: %v", err)
	}
	if progressRows != 0 {
		t.Fatalf("reading_progress rows for EPUB = %d, want 0", progressRows)
	}

	// 6. Mutating source file on disk causes subsequent EPUB reads (including stale If-None-Match) to fail closed with 404.
	if err := os.WriteFile(epubPath, append(epubRaw, '!'), 0o600); err != nil {
		t.Fatalf("mutate epub: %v", err)
	}
	if r := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub", nil); r.Code != http.StatusNotFound {
		t.Fatalf("stale EPUB = %d, want 404", r.Code)
	}
	if r := doReq(adminUser.Username, "admin-pass-123", "/tobiten/api/v1/volumes/"+volID+"/epub/spine/0", map[string]string{"If-None-Match": spETag}); r.Code != http.StatusNotFound {
		t.Fatalf("stale spine If-None-Match = %d, want 404", r.Code)
	}
	if r := doReq(adminUser.Username, "admin-pass-123", cssPath, map[string]string{"If-None-Match": cssETag}); r.Code != http.StatusNotFound {
		t.Fatalf("stale css If-None-Match = %d, want 404", r.Code)
	}
}
