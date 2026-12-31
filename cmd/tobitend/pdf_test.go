package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image/jpeg"
	"image/png"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/container/pdf/pdftest"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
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
	deps.pdfCompilationCache = pdftest.SharedCompilationCache(t)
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

func buildDaemonTestPDF(pageCount int, marker string) []byte {
	objs := make([]string, 0, 2+pageCount+1)
	kids := make([]string, pageCount)
	for i := range pageCount {
		kids[i] = fmt.Sprintf("%d 0 R", i+3)
	}
	objs = append(objs,
		"<< /Type /Catalog /Pages 2 0 R >>",
		fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), pageCount),
	)
	for range pageCount {
		objs = append(objs, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 120 160] /Resources << >> >>")
	}
	if marker != "" {
		objs = append(objs, fmt.Sprintf("<< /Title (%s) >>", marker))
	}
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, 1, len(objs)+1)
	for i, obj := range objs {
		offsets = append(offsets, b.Len())
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, obj)
	}
	startXref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, off := range offsets[1:] {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), startXref)
	return b.Bytes()
}

func TestDaemonPDF_WarmFailureAndCancellationCleanupAfterEarlierComponentsStart(t *testing.T) {
	sentinel := errors.New("synthetic warm failure")
	for _, tc := range []struct {
		name    string
		warmErr error
	}{
		{name: "warm_error", warmErr: sentinel},
		{name: "warm_canceled", warmErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			rt, err := newDaemonArchiveRuntime(&config.Config{ExtractCacheMaxMB: 64}, filepath.Join(root, "extract"))
			if err != nil {
				t.Fatalf("newDaemonArchiveRuntime: %v", err)
			}
			defer func() {
				_ = rt.pdfService.Stop()
				_ = rt.extractCache.Close()
			}()

			coverCache, err := tobitenimage.NewCoverCache(filepath.Join(root, "covers"))
			if err != nil {
				t.Fatalf("NewCoverCache: %v", err)
			}
			reaperCtx, reaperCancel := context.WithCancel(context.Background())
			reaperDone := make(chan struct{})
			go func() {
				<-reaperCtx.Done()
				close(reaperDone)
			}()

			var warmCalled atomic.Bool
			ds := daemonServices{
				pdfService:   rt.pdfService,
				extractCache: rt.extractCache,
				coverCache:   coverCache,
				reaperStop:   reaperCancel,
				reaperDone:   reaperDone,
				warmPDF: func(context.Context, *pdf.Runtime) error {
					warmCalled.Store(true)
					return tc.warmErr
				},
			}

			// Start fails at warm after coverCache.CleanupTemp, reaper spawn, and extractCache start.
			if err := ds.startBackground(context.Background()); !errors.Is(err, tc.warmErr) {
				t.Fatalf("startBackground err = %v, want %v", err, tc.warmErr)
			}
			if !warmCalled.Load() {
				t.Fatal("expected injected warmPDF to be called")
			}
			select {
			case <-reaperDone:
			case <-time.After(2 * time.Second):
				t.Fatal("reaper goroutine was not stopped on warm failure")
			}
			if err := rt.pdfService.Runtime().Warm(context.Background()); !errors.Is(err, pdf.ErrRuntimeClosed) {
				t.Fatalf("pdf runtime not closed on warm failure: %v", err)
			}
			if _, err := rt.pdfService.Inspect(context.Background(), "after-fail", func(context.Context) (pdf.Source, error) {
				return nil, errors.New("must not run")
			}); !errors.Is(err, pdf.ErrNotRunning) {
				t.Fatalf("pdf service still accepting work after warm failure: %v", err)
			}
			if _, err := rt.extractCache.Store().Reconcile(context.Background()); err == nil {
				t.Fatal("extract store remained open after warm failure")
			}
		})
	}
}

func TestDaemonPDF_DurableScanRetryAndWatcherIntegration(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	rootDir := filepath.Join(t.TempDir(), "pdf-root")
	bookPath := filepath.Join(rootDir, "Book.pdf")
	pdfV1 := buildDaemonTestPDF(2, "v1")
	pdfV2 := buildDaemonTestPDF(4, "v2-edited")
	writeTestFile(t, bookPath, pdfV1)
	lib, root := seedTestLibrary(ctx, t, db.Pool, "Durable PDF Library", rootDir)

	var activeWatcher atomic.Pointer[scanner.Watcher]
	deps := defaultDaemonDependencies() // real 120s production Runtime.Warm
	deps.pdfCompilationCache = pdftest.SharedCompilationCache(t)
	dsPtr, _ := captureDaemonAssembly(&deps)
	deps.newDaemonWatcher = func(pool *pgxpool.Pool, _ *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
		w, err := scanner.NewWatcher(scanner.WatcherOptions{
			Roots:          postgres.NewLibraryRepository(pool),
			Trigger:        ds.jobs,
			PollInterval:   time.Hour,
			DebounceWindow: 35 * time.Millisecond,
			Logger:         slog.Default(),
		})
		if err == nil {
			activeWatcher.Store(w)
		}
		return w, err
	}

	jobRepo := postgres.NewJobRepository(db.Pool)
	tx := postgres.NewTransactor(db.Pool)
	listAssets := func(c context.Context) []domain.MediaAsset {
		t.Helper()
		var out []domain.MediaAsset
		if err := tx.WithTx(c, func(tCtx storage.Tx) error {
			var err error
			out, err = tCtx.CatalogueWrites().ListAssetsByLibrary(c, lib.ID)
			return err
		}); err != nil {
			t.Fatalf("ListAssetsByLibrary: %v", err)
		}
		return out
	}

	cfg := hostedConfig(t, db.URL, "TOBITEN_PDF_WORKERS=1", "TOBITEN_PDF_WAIT_TIMEOUT=3s")
	err := deps.runDaemon(ctx, cfg, func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		ds := *dsPtr
		w := activeWatcher.Load()
		if w == nil {
			return errors.New("expected active daemon watcher")
		}
		// Wait for OS watcher to attach to the PDF root before testing watcher-triggered scans.
		attachDeadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(attachDeadline) {
			if st, ok := w.RootStatus(root.ID); ok && st.Mode == scanner.WatchModeOS {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}

		// 1. Durable SCAN job persists Book.pdf with real page count & non-ZIP fingerprint.
		scan1ID, err := ds.triggerScan(serveCtx, lib.ID, scanner.TriggerScanOptions{})
		if err != nil {
			return fmt.Errorf("trigger scan1: %w", err)
		}
		waitDaemonJobState(serveCtx, t, jobRepo, scan1ID, domain.JobStateSucceeded)
		assets := listAssets(serveCtx)
		if len(assets) != 1 || assets[0].Format != domain.MediaFormatPDF || assets[0].PageCount != 2 || assets[0].MissingSince != nil {
			return fmt.Errorf("after scan1 assets = %+v", assets)
		}
		wantFP1, err := scanner.PartialFingerprint(bytes.NewReader(pdfV1), int64(len(pdfV1)))
		if err != nil {
			return err
		}
		if gotFP := currentDaemonAssetDigest(assets[0]); gotFP != wantFP1 {
			return fmt.Errorf("scan1 digest = %q, want %q", gotFP, wantFP1)
		}

		// 2. Edit Book.pdf and deterministically hold the sole PDF worker -> durable SCAN retries
		// without marking the existing asset missing or corrupt, then succeeds after release.
		newTime := time.Now().Add(2 * time.Second)
		writeTestFile(t, bookPath, pdfV2)
		if err := os.Chtimes(bookPath, newTime, newTime); err != nil {
			return err
		}
		blockerStarted := make(chan struct{})
		releaseBlocker := make(chan struct{})
		var once sync.Once
		holdErrCh := make(chan error, 1)
		go func() {
			_, holdErr := ds.pdfService.Pool().Execute(
				serveCtx,
				pdf.WorkKey{Kind: pdf.WorkKindInspect, Revision: "hold-durable-pdf-worker", PageIndex: -1},
				15*time.Second,
				false,
				func(jobCtx context.Context, _ *pdf.ResultBudget) (pdf.PoolResult, error) {
					once.Do(func() { close(blockerStarted) })
					select {
					case <-releaseBlocker:
						return pdf.PoolResult{}, nil
					case <-jobCtx.Done():
						return pdf.PoolResult{}, jobCtx.Err()
					}
				},
			)
			holdErrCh <- holdErr
		}()
		select {
		case <-blockerStarted:
		case <-time.After(5 * time.Second):
			close(releaseBlocker)
			return errors.New("pdf worker blocker did not start")
		}

		scan2ID, err := ds.triggerScan(serveCtx, lib.ID, scanner.TriggerScanOptions{MaxAttempts: 4})
		if err != nil {
			close(releaseBlocker)
			return fmt.Errorf("trigger scan2: %w", err)
		}
		// Wait until scan2 records a retryable failure attempt while worker is held.
		retryDeadline := time.Now().Add(15 * time.Second)
		var sawRetry bool
		for time.Now().Before(retryDeadline) {
			j, getErr := jobRepo.GetJobByID(serveCtx, scan2ID)
			if getErr != nil {
				close(releaseBlocker)
				return getErr
			}
			if j.Attempts >= 1 && j.State == domain.JobStateQueued && j.LastError != nil && strings.Contains(*j.LastError, "wait timed out") {
				sawRetry = true
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		assetsMid := listAssets(serveCtx)
		close(releaseBlocker)
		if holdErr := <-holdErrCh; holdErr != nil {
			return fmt.Errorf("blocker failed while held: %w", holdErr)
		}
		if !sawRetry {
			return errors.New("expected durable PDF scan2 to requeue with wait timeout while worker held")
		}
		if len(assetsMid) != 1 || assetsMid[0].MissingSince != nil || assetsMid[0].PageCount != 2 {
			return fmt.Errorf("held admission mutated existing PDF asset: %+v", assetsMid)
		}

		waitDaemonJobState(serveCtx, t, jobRepo, scan2ID, domain.JobStateSucceeded)
		assets = listAssets(serveCtx)
		wantFP2, err := scanner.PartialFingerprint(bytes.NewReader(pdfV2), int64(len(pdfV2)))
		if err != nil {
			return err
		}
		if len(assets) != 1 || assets[0].PageCount != 4 || assets[0].MissingSince != nil || currentDaemonAssetDigest(assets[0]) != wantFP2 {
			return fmt.Errorf("after retry assets = %+v, want PageCount=4 digest=%s", assets, wantFP2)
		}

		// 3. Watcher-triggered PDF add and edit persist real updated page counts.
		watchedPath := filepath.Join(rootDir, "Watched.pdf")
		writeTestFile(t, watchedPath, buildDaemonTestPDF(3, "watch-v1"))
		if !waitForAssetPageCount(serveCtx, listAssets, "Watched.pdf", 3, 15*time.Second) {
			return fmt.Errorf("watcher did not index Watched.pdf (3 pages): %+v", listAssets(serveCtx))
		}
		editTime := time.Now().Add(4 * time.Second)
		writeTestFile(t, watchedPath, buildDaemonTestPDF(5, "watch-v2"))
		if err := os.Chtimes(watchedPath, editTime, editTime); err != nil {
			return err
		}
		if !waitForAssetPageCount(serveCtx, listAssets, "Watched.pdf", 5, 15*time.Second) {
			return fmt.Errorf("watcher did not rescan edited Watched.pdf (5 pages): %+v", listAssets(serveCtx))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("durable PDF daemon test failed: %v", err)
	}
}

func currentDaemonAssetDigest(a domain.MediaAsset) string {
	for _, d := range a.Digests {
		if d.IsCurrent && d.Kind == domain.DigestKindXXH364Partial {
			return d.Value
		}
	}
	return ""
}

func waitForAssetPageCount(ctx context.Context, list func(context.Context) []domain.MediaAsset, display string, wantPages int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, a := range list(ctx) {
			if a.RelPathDisplay == display && a.Format == domain.MediaFormatPDF && a.PageCount == wantPages && a.MissingSince == nil {
				return true
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}
