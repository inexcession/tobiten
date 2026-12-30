package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image/jpeg"
	"image/png"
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
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestDaemonPDF_OptInRegistryConfigAndStartupCleanup(t *testing.T) {
	// Default/fallback format registry must NOT include PDF.
	fallback, err := newDaemonArchiveFormats()
	if err != nil {
		t.Fatalf("newDaemonArchiveFormats: %v", err)
	}
	for _, f := range fallback.Formats() {
		if strings.EqualFold(f.Name, pdf.FormatName) {
			t.Fatal("default/fallback archive format registry unexpectedly registered pdf")
		}
	}

	// Owned daemon archive runtime registers PDF using validated config settings.
	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_PDF_WORKERS=1",
		"TOBITEN_PDF_WAIT_TIMEOUT=7s",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	rt, err := newDaemonArchiveRuntime(cfg, filepath.Join(t.TempDir(), "extract"))
	if err != nil {
		t.Fatalf("newDaemonArchiveRuntime: %v", err)
	}
	defer func() {
		_ = rt.pdfService.Stop()
		_ = rt.extractCache.Close()
	}()
	if rt.pdfService == nil || rt.pdfService.Pool().Workers() != 1 || rt.pdfService.Pool().WaitTimeout() != 7*time.Second {
		t.Fatalf("unexpected pdfService config: workers=%d wait=%s", rt.pdfService.Pool().Workers(), rt.pdfService.Pool().WaitTimeout())
	}
	if rt.opener == nil || rt.opener.PDFService() != rt.pdfService {
		t.Fatal("archive opener does not share daemon pdfService")
	}
	var foundPDF bool
	for _, f := range rt.formats.Formats() {
		if strings.EqualFold(f.Name, pdf.FormatName) {
			foundPDF = true
		}
	}
	if !foundPDF {
		t.Fatal("owned daemon archive runtime did not register pdf format")
	}

	// Startup cancellation before warm fails closed and cleans up pdfService + extractCache.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	ds := daemonServices{
		pdfService:   rt.pdfService,
		extractCache: rt.extractCache,
	}
	if err := ds.startBackground(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("startBackground(canceled) = %v, want context.Canceled", err)
	}
	if err := rt.pdfService.Runtime().Warm(context.Background()); !errors.Is(err, pdf.ErrRuntimeClosed) {
		t.Fatalf("pdf runtime not closed after startup failure: %v", err)
	}
	if _, err := rt.extractCache.Store().Reconcile(context.Background()); err == nil {
		t.Fatal("extract store not closed after startup failure")
	}
}

func TestDaemonPDF_EndToEndScanRenderCoverDownloadAndAuth(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}
	multiPDF, err := os.ReadFile(filepath.Join("..", "..", "internal", "container", "pdf", "testdata", "multipage.pdf"))
	if err != nil {
		t.Fatalf("read multipage.pdf: %v", err)
	}
	rotPDF, err := os.ReadFile(filepath.Join("..", "..", "internal", "container", "pdf", "testdata", "rotated.pdf"))
	if err != nil {
		t.Fatalf("read rotated.pdf: %v", err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Multi.pdf"), multiPDF, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Rotated.pdf"), rotPDF, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_DATA_DIR=" + filepath.Join(baseDir, "data"),
		"TOBITEN_COVERS_DIR=" + filepath.Join(baseDir, "covers"),
		"TOBITEN_CACHE_DIR=" + filepath.Join(baseDir, "cache"),
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/api/v1/auth/setup")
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
	t.Cleanup(ds.stopBackground)

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "pdf-admin", "admin-pass-123", domain.RoleAdminID)
	restrictedUser := createTestUserWithPassword(ctx, t, userRepo, "pdf-restricted", "reader-pass-123", domain.RoleRestrictedReaderID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "c-admin", nil)
	_ = restrictedUser

	lib, err := ds.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "PDF Library",
		Mode:  domain.LibraryModeVirtual,
		Roots: [][]byte{[]byte(libDir)},
	})
	if err != nil {
		t.Fatalf("CreateLibrary: %v", err)
	}
	sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{PDFService: ds.pdfService})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	scanRes, err := sc.ScanLibrary(ctx, lib.Library.ID, scanner.ScanOptions{
		Workers:        1,
		Formats:        ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
		PDFService:     ds.pdfService,
	})
	if err != nil {
		t.Fatalf("ScanLibrary: %v", err)
	}
	if !scanRes.Complete || scanRes.IndexedCount != 2 {
		t.Fatalf("scanRes = %+v, want complete + 2 indexed", scanRes)
	}

	vols, err := ds.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}})
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	byName := make(map[string]app.Volume, len(vols.Items))
	for _, v := range vols.Items {
		byName[v.SelectedAssetName] = v
	}
	multiVol := byName["Multi.pdf"]
	rotVol := byName["Rotated.pdf"]
	if multiVol.PageCount != 3 || rotVol.PageCount != 1 {
		t.Fatalf("unexpected page counts: multi=%d rot=%d", multiVol.PageCount, rotVol.PageCount)
	}

	reg := BuildRegistryWithDeps(cfg, ds.app, RegistryDeps{
		Scanner:        sc,
		ArchiveFormats: ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
		PDFService:     ds.pdfService,
	})
	srv, err := api.NewServerContext(ctx, api.ServerOptions{
		Config:   cfg,
		Logger:   discardLogger,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServerContext: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	handler := srv.Handler()
	doReq := func(user, pass, method, path string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		if user != "" {
			req.SetBasicAuth(user, pass)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// Denied access submits no PDF work.
	beforeWork := ds.pdfService.Stats().TotalCompleted
	if denied := doReq("pdf-restricted", "reader-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID+"/pages/1", nil); denied.Code != http.StatusForbidden && denied.Code != http.StatusNotFound && denied.Code != http.StatusUnauthorized {
		t.Fatalf("restricted GET page = %d, want denied", denied.Code)
	}
	if ds.pdfService.Stats().TotalCompleted != beforeWork {
		t.Fatal("denied request submitted PDF work")
	}

	// Book DTO exposes PDF profile & real count.
	bookRec := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID, nil)
	if bookRec.Code != http.StatusOK {
		t.Fatalf("GET book = %d body=%s", bookRec.Code, bookRec.Body.String())
	}
	var book komga.BookDto
	if err := json.Unmarshal(bookRec.Body.Bytes(), &book); err != nil {
		t.Fatal(err)
	}
	if book.Media.MediaProfile != "PDF" || book.Media.MediaType != "application/pdf" || book.Media.PagesCount != 3 || book.Name != "Multi" {
		t.Fatalf("unexpected book DTO: %+v", book)
	}

	// First and last rendered pages decode as valid PNGs with expected distinct pixels.
	p1 := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID+"/pages/1", nil)
	p3 := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID+"/pages/3", nil)
	if p1.Code != http.StatusOK || p3.Code != http.StatusOK {
		t.Fatalf("page renders failed: p1=%d p3=%d", p1.Code, p3.Code)
	}
	img1, err := png.Decode(bytes.NewReader(p1.Body.Bytes()))
	if err != nil {
		t.Fatalf("decode p1: %v", err)
	}
	img3, err := png.Decode(bytes.NewReader(p3.Body.Bytes()))
	if err != nil {
		t.Fatalf("decode p3: %v", err)
	}
	if img1.At(img1.Bounds().Dx()/2, img1.Bounds().Dy()/2) == img3.At(img3.Bounds().Dx()/2, img3.Bounds().Dy()/2) {
		t.Fatal("expected distinct pixels between first and last multipage PDF pages")
	}

	// Rotated PDF preserves rotated aspect ratio.
	pr := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+rotVol.ID+"/pages/1", nil)
	if pr.Code != http.StatusOK {
		t.Fatalf("rotated page GET = %d", pr.Code)
	}
	imgR, err := png.Decode(bytes.NewReader(pr.Body.Bytes()))
	if err != nil {
		t.Fatalf("decode rotated: %v", err)
	}
	if imgR.Bounds().Dx() <= imgR.Bounds().Dy() {
		t.Fatalf("expected rotated landscape bounds (w>h), got %v", imgR.Bounds())
	}

	// Cover returns valid JPEG.
	thumb := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID+"/thumbnail", nil)
	if thumb.Code != http.StatusOK || thumb.Header().Get("Content-Type") != "image/jpeg" {
		t.Fatalf("thumbnail GET = (%d, ct=%q)", thumb.Code, thumb.Header().Get("Content-Type"))
	}
	if _, err := jpeg.Decode(bytes.NewReader(thumb.Body.Bytes())); err != nil {
		t.Fatalf("decode JPEG cover: %v", err)
	}

	// Untouched original download with Range and strong ETag.
	dl := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID+"/file", nil)
	if dl.Code != http.StatusOK || dl.Header().Get("Content-Type") != "application/pdf" || !bytes.Equal(dl.Body.Bytes(), multiPDF) {
		t.Fatalf("original PDF download mismatch: code=%d ct=%q len=%d", dl.Code, dl.Header().Get("Content-Type"), dl.Body.Len())
	}
	etag := dl.Header().Get("ETag")
	rng := doReq("pdf-admin", "admin-pass-123", http.MethodGet, "/komga/api/v1/books/"+multiVol.ID+"/file", map[string]string{
		"Range":    "bytes=0-15",
		"If-Range": etag,
	})
	if rng.Code != http.StatusPartialContent || !bytes.Equal(rng.Body.Bytes(), multiPDF[:16]) {
		t.Fatalf("PDF range GET = (%d, %q)", rng.Code, rng.Body.Bytes())
	}

	// Zero retained leases, zero decoder permits, zero passive progress.
	if st := ds.pdfService.Stats(); st.RetainedBytes != 0 || st.Active != 0 || st.Queued != 0 || st.Waiting != 0 {
		t.Fatalf("pdf service not idle: %+v", st)
	}
	if st := ds.decoderLimiter.Stats(); st.PeakActive != 0 || st.Active != 0 || st.Retained != 0 {
		t.Fatalf("decoder limiter touched by PDF operations: %+v", st)
	}
	prog, err := ds.app.Reading.GetProgress(ctx, admin, multiVol.ID)
	if !errors.Is(err, app.ErrNotFound) || prog != nil {
		t.Fatalf("passive PDF reads mutated progress: prog=%+v err=%v, want (nil, ErrNotFound)", prog, err)
	}
}
