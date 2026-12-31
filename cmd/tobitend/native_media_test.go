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
	"github.com/inexcession/tobiten/internal/container/pdf/pdftest"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestDaemonNativeMedia_AllFormatsConditionalRangeAndPassiveReads(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}

	cbzRaw := buildDiagnosticPlainCBZ(t)
	cbrRaw, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "rar4-direct-images.cbr"))
	if err != nil {
		t.Fatalf("read rar4-direct-images.cbr: %v", err)
	}
	cb7Raw, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "direct-images.cb7"))
	if err != nil {
		t.Fatalf("read direct-images.cb7: %v", err)
	}
	epubRaw, ch1Raw, _ := buildDaemonTestEPUB(t)
	pdfRaw, err := os.ReadFile(filepath.Join("..", "..", "internal", "container", "pdf", "testdata", "multipage.pdf"))
	if err != nil {
		t.Fatalf("read multipage.pdf: %v", err)
	}

	files := map[string][]byte{
		"Book.cbz":        cbzRaw,
		"DirectRAR4.cbr":  cbrRaw,
		"Direct.cb7":      cb7Raw,
		"Reflowable.epub": epubRaw,
		"Multi.pdf":       pdfRaw,
	}
	for name, raw := range files {
		if err := os.WriteFile(filepath.Join(libDir, name), raw, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_DATA_DIR=" + filepath.Join(baseDir, "data"),
		"TOBITEN_COVERS_DIR=" + filepath.Join(baseDir, "covers"),
		"TOBITEN_CACHE_DIR=" + filepath.Join(baseDir, "cache"),
		"TOBITEN_BASE_URL=http://localhost:8080",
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

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "nm-admin", "admin-pass-123", domain.RoleAdminID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "c-nm-admin", nil)
	readPAT := createTestPAT(ctx, t, userRepo, adminUser.ID, []domain.PATScope{domain.ScopeRead})

	lib, err := ds.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Native Media Lib",
		Mode:  domain.LibraryModeVirtual,
		Roots: [][]byte{[]byte(libDir)},
	})
	if err != nil {
		t.Fatalf("CreateLibrary: %v", err)
	}
	sc, err := scanner.NewScanner(postgres.NewTransactor(db.Pool), scanner.Options{
		DecoderLimiter: ds.decoderLimiter,
		PDFService:     ds.pdfService,
	})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.Library.ID, scanner.ScanOptions{
		Workers:        2,
		Formats:        ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
	}); err != nil || res.IndexedCount != len(files) {
		t.Fatalf("ScanLibrary = (%+v, %v), want %d indexed", res, err, len(files))
	}

	vols, err := ds.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}, Limit: 20})
	if err != nil || len(vols.Items) != len(files) {
		t.Fatalf("ListVolumes = (%+v, %v), want %d", vols, err, len(files))
	}
	volByName := make(map[string]app.Volume, len(vols.Items))
	for _, v := range vols.Items {
		volByName[v.SelectedAssetName] = v
	}

	reg := BuildRegistryWithDeps(cfg, ds.app, RegistryDeps{
		Scanner:        sc,
		ArchiveFormats: ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
		PDFService:     ds.pdfService,
	})
	srv, err := api.NewServerContext(ctx, api.ServerOptions{Config: cfg, Logger: discardLogger, Registry: reg})
	if err != nil {
		t.Fatalf("api.NewServerContext: %v", err)
	}
	defer func() { _ = srv.Close() }()
	h := srv.Handler()

	doReq := func(method, target string, hdrs map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, target, nil)
		req.Header.Set("X-API-Key", readPAT)
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	wantSpecs := []struct {
		name      string
		mediaType string
		weakETag  bool
		isEPUB    bool
	}{
		{"Book.cbz", "application/zip", true, false},
		{"DirectRAR4.cbr", "application/x-rar-compressed", true, false},
		{"Direct.cb7", "application/x-7z-compressed", true, false},
		{"Reflowable.epub", "application/epub+zip", true, true},
		{"Multi.pdf", "application/pdf", false, false},
	}

	for _, spec := range wantSpecs {
		t.Run(spec.name, func(t *testing.T) {
			vol := volByName[spec.name]
			if vol.ID == "" {
				t.Fatalf("missing volume for %s", spec.name)
			}
			raw := files[spec.name]

			// 1. Page manifest
			manRec := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/pages", nil)
			if manRec.Code != http.StatusOK {
				t.Fatalf("GET pages = %d (%s)", manRec.Code, manRec.Body.String())
			}
			var man struct {
				VolumeID string `json:"volume_id"`
				Pages    []struct {
					Number    int    `json:"number"`
					MediaType string `json:"media_type"`
					URL       string `json:"url"`
				} `json:"pages"`
			}
			if err := json.Unmarshal(manRec.Body.Bytes(), &man); err != nil {
				t.Fatalf("unmarshal manifest: %v", err)
			}
			if spec.isEPUB {
				if len(man.Pages) != 0 {
					t.Fatalf("EPUB page manifest len = %d, want 0", len(man.Pages))
				}
				if pRec := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/pages/1", nil); pRec.Code != http.StatusNotFound {
					t.Fatalf("EPUB GET page 1 = %d, want 404", pRec.Code)
				}
				spRec := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/epub/spine/0", nil)
				if spRec.Code != http.StatusOK || !bytes.Equal(spRec.Body.Bytes(), ch1Raw) {
					t.Fatalf("EPUB GET spine 0 = (%d, len=%d), want exact chapter bytes", spRec.Code, spRec.Body.Len())
				}
			} else {
				if len(man.Pages) == 0 || man.Pages[0].Number != 1 {
					t.Fatalf("unexpected manifest for %s: %+v", spec.name, man)
				}
				pRec := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/pages/1", nil)
				if pRec.Code != http.StatusOK || pRec.Body.Len() == 0 || pRec.Header().Get("ETag") == "" {
					t.Fatalf("GET page 1 = (%d, len=%d, ETag=%q)", pRec.Code, pRec.Body.Len(), pRec.Header().Get("ETag"))
				}
				pHead := doReq(http.MethodHead, "/api/v1/volumes/"+vol.ID+"/pages/1", nil)
				if pHead.Code != http.StatusOK || pHead.Body.Len() != 0 || pHead.Header().Get("ETag") != pRec.Header().Get("ETag") {
					t.Fatalf("HEAD page 1 = (%d, len=%d, ETag=%q)", pHead.Code, pHead.Body.Len(), pHead.Header().Get("ETag"))
				}
				p304 := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/pages/1", map[string]string{"If-None-Match": pRec.Header().Get("ETag")})
				if p304.Code != http.StatusNotModified || p304.Body.Len() != 0 {
					t.Fatalf("GET page 1 304 = (%d, len=%d)", p304.Code, p304.Body.Len())
				}
			}

			// 2. Original file download + HEAD + conditional + range + If-Range semantics
			fRec := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", nil)
			if fRec.Code != http.StatusOK || fRec.Header().Get("Content-Type") != spec.mediaType ||
				!strings.Contains(fRec.Header().Get("Content-Disposition"), "attachment") ||
				!bytes.Equal(fRec.Body.Bytes(), raw) {
				t.Fatalf("GET file = (%d, CT=%q, CD=%q, len=%d want %d)",
					fRec.Code, fRec.Header().Get("Content-Type"), fRec.Header().Get("Content-Disposition"), fRec.Body.Len(), len(raw))
			}
			etag := fRec.Header().Get("ETag")
			isWeak := strings.HasPrefix(etag, `W/"`)
			if isWeak != spec.weakETag {
				t.Fatalf("file ETag %q weak=%v, want %v", etag, isWeak, spec.weakETag)
			}

			fHead := doReq(http.MethodHead, "/api/v1/volumes/"+vol.ID+"/file", nil)
			if fHead.Code != http.StatusOK || fHead.Body.Len() != 0 || fHead.Header().Get("ETag") != etag {
				t.Fatalf("HEAD file = (%d, len=%d, ETag=%q)", fHead.Code, fHead.Body.Len(), fHead.Header().Get("ETag"))
			}

			f206 := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"Range": "bytes=0-15"})
			if f206.Code != http.StatusPartialContent || !bytes.Equal(f206.Body.Bytes(), raw[:16]) {
				t.Fatalf("Range 206 = (%d, len=%d)", f206.Code, f206.Body.Len())
			}

			fIR := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"Range": "bytes=0-15", "If-Range": etag})
			if spec.weakETag {
				if fIR.Code != http.StatusOK || !bytes.Equal(fIR.Body.Bytes(), raw) {
					t.Fatalf("weak If-Range = (%d, len=%d), want 200 full body", fIR.Code, fIR.Body.Len())
				}
			} else {
				if fIR.Code != http.StatusPartialContent || !bytes.Equal(fIR.Body.Bytes(), raw[:16]) {
					t.Fatalf("strong If-Range = (%d, len=%d), want 206 partial", fIR.Code, fIR.Body.Len())
				}
			}

			f304 := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"If-None-Match": etag})
			if f304.Code != http.StatusNotModified || f304.Body.Len() != 0 {
				t.Fatalf("file 304 = (%d, len=%d)", f304.Code, f304.Body.Len())
			}
			if lastMod := fRec.Header().Get("Last-Modified"); lastMod != "" {
				fIMS := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"If-Modified-Since": lastMod})
				if fIMS.Code != http.StatusNotModified {
					t.Fatalf("If-Modified-Since = %d, want 304", fIMS.Code)
				}
				lmTime, perr := http.ParseTime(lastMod)
				if perr != nil {
					t.Fatalf("parse Last-Modified %q: %v", lastMod, perr)
				}
				fIUS := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"If-Unmodified-Since": lmTime.Add(-time.Hour).Format(http.TimeFormat)})
				if fIUS.Code != http.StatusPreconditionFailed || fIUS.Header().Get("Last-Modified") != lastMod {
					t.Fatalf("If-Unmodified-Since = (%d, LM=%q)", fIUS.Code, fIUS.Header().Get("Last-Modified"))
				}
			}
			f416 := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"Range": "bytes=99999999-99999999"})
			if f416.Code != http.StatusRequestedRangeNotSatisfiable {
				t.Fatalf("file 416 = %d, want 416", f416.Code)
			}
			if !spec.weakETag {
				f412 := doReq(http.MethodGet, "/api/v1/volumes/"+vol.ID+"/file", map[string]string{"If-Match": `"wrong"`})
				if f412.Code != http.StatusPreconditionFailed {
					t.Fatalf("PDF file 412 = %d, want 412", f412.Code)
				}
			}
		})
	}

	// Verify passive GET/HEAD/download produced ZERO reading_progress rows and ZERO progress.updated events.
	var progCount, evCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress`).Scan(&progCount); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evCount); err != nil {
		t.Fatal(err)
	}
	if progCount != 0 || evCount != 0 {
		t.Fatalf("passive media reads mutated state: progress=%d events=%d, want 0/0", progCount, evCount)
	}
}

func TestDaemonNativeProgress_TypedZeroVariantsVisibilityAndMixedWatermark(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Vol1.cbz"), buildUniqueDaemonTestCBZ(t, "Vol1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Vol2.epub"), buildUniqueDaemonTestEPUB(t, "urn:isbn:9780000000102", "NP Vol 2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Vol3.epub"), buildUniqueDaemonTestEPUB(t, "urn:isbn:9780000000103", "NP Vol 3"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Vol4.epub"), buildUniqueDaemonTestEPUB(t, "urn:isbn:9780000000104", "NP Vol 4"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "MultiVar.cbz"), buildUniqueDaemonTestCBZ(t, "MultiVar"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "MultiVar.epub"), buildUniqueDaemonTestEPUB(t, "urn:isbn:9780000000105", "NP MultiVar EPUB"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "Hidden.cbz"), buildUniqueDaemonTestCBZ(t, "Hidden"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_DATA_DIR=" + filepath.Join(baseDir, "data"),
		"TOBITEN_COVERS_DIR=" + filepath.Join(baseDir, "covers"),
		"TOBITEN_CACHE_DIR=" + filepath.Join(baseDir, "cache"),
		"TOBITEN_BASE_URL=http://localhost:8080",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	labelRepo := postgres.NewLabelRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	t.Cleanup(setup.Close)

	deps := testDaemonDependencies()
	ds, err := deps.newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	if err := ds.startBackground(ctx); err != nil {
		t.Fatalf("startBackground: %v", err)
	}
	t.Cleanup(ds.stopBackground)

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "np-admin", "admin-pass-123", domain.RoleAdminID)
	readerUser := createTestUserWithPassword(ctx, t, userRepo, "np-reader", "reader-pass-123", domain.RoleReaderID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "c-np-admin", nil)
	readPAT := createTestPAT(ctx, t, userRepo, readerUser.ID, []domain.PATScope{domain.ScopeRead})

	lib, err := ds.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Native Progress Lib",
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
	if res, err := sc.ScanLibrary(ctx, lib.Library.ID, scanner.ScanOptions{
		Workers:        2,
		Formats:        ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
	}); err != nil || res.IndexedCount != 7 {
		t.Fatalf("ScanLibrary = (%+v, %v), want 7 indexed", res, err)
	}

	// Put CBZ + EPUBs into one mixed primary series; merge MultiVar siblings onto one volume;
	// restrict Hidden.cbz for readerUser; add one truly missing volume.
	now := time.Now().UTC()
	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	vols, err := ds.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(vols.Items) != 7 {
		t.Fatalf("ListVolumes len = %d, want 7 (items=%+v)", len(vols.Items), vols.Items)
	}
	volByName := make(map[string]app.Volume, len(vols.Items))
	for _, v := range vols.Items {
		volByName[v.SelectedAssetName] = v
	}
	requireVol := func(name string) app.Volume {
		t.Helper()
		v, ok := volByName[name]
		if !ok || v.ID == "" || v.Diagnostics == nil || v.Diagnostics.AssetID == "" {
			t.Fatalf("missing or incomplete volume %q in %+v", name, volByName)
		}
		return v
	}
	cbzVol := requireVol("Vol1.cbz")
	epubVol := requireVol("Vol2.epub")
	epubUnreadWMVol := requireVol("Vol3.epub")
	epubCompleteOnlyVol := requireVol("Vol4.epub")
	mvCBZVol := requireVol("MultiVar.cbz")
	mvEPUBVol := requireVol("MultiVar.epub")
	hiddenVol := requireVol("Hidden.cbz")

	mustExec(`UPDATE media_assets SET volume_id = $1 WHERE id = $2`, mvCBZVol.ID, mvEPUBVol.Diagnostics.AssetID)
	mustExec(`DELETE FROM series_memberships WHERE volume_id = $1`, mvEPUBVol.ID)
	mustExec(`DELETE FROM volumes WHERE id = $1`, mvEPUBVol.ID)
	mustExec(`UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, mvCBZVol.Diagnostics.AssetID, mvCBZVol.ID)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at)
		VALUES ('ser-np-mix', $1, 'Mixed Native', 'mixed native', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $2, $2)`, lib.Library.ID, now)
	mustExec(`DELETE FROM series_memberships WHERE volume_id IN ($1, $2, $3)`, cbzVol.ID, epubVol.ID, epubUnreadWMVol.ID)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-np-mix', $1, TRUE, 'VOLUME', 1, 'MANUAL'),
		('ser-np-mix', $2, TRUE, 'VOLUME', 2, 'MANUAL'),
		('ser-np-mix', $3, TRUE, 'VOLUME', 3, 'MANUAL')`, cbzVol.ID, epubVol.ID, epubUnreadWMVol.ID)

	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, created_at, updated_at)
		VALUES ('vol-np-missing', $1, 'VOLUME', 9, 'Truly Missing', $2, $2)`, lib.Library.ID, now)

	if err := labelRepo.CreateLabel(ctx, &domain.Label{ID: "lbl-np-r", Scope: domain.LabelScopeServer, Name: "np-restrict"}); err != nil {
		t.Fatal(err)
	}
	if err := labelRepo.SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{UserID: readerUser.ID, LabelID: "lbl-np-r", Effect: domain.PolicyEffectRestrict}); err != nil {
		t.Fatal(err)
	}
	if err := labelRepo.AssignItemLabel(ctx, &domain.ItemLabel{LabelID: "lbl-np-r", ItemType: domain.ItemTypeAsset, ItemID: hiddenVol.Diagnostics.AssetID}); err != nil {
		t.Fatal(err)
	}
	// Seed existing progress row on restricted-only volume: must still be hidden on GET /progress.
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at)
		VALUES ($1, $2, $3, 0.2, 'REST', FALSE, $4)`,
		readerUser.ID, hiddenVol.ID, `{"type":"page","page":0,"page_count":1,"asset_id":"`+hiddenVol.Diagnostics.AssetID+`","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"0000000000000001"}}`, now)

	reg := BuildRegistryWithDeps(cfg, ds.app, RegistryDeps{
		Scanner:        sc,
		ArchiveFormats: ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
	})
	srv, err := api.NewServerContext(ctx, api.ServerOptions{Config: cfg, Logger: discardLogger, Registry: reg})
	if err != nil {
		t.Fatalf("api.NewServerContext: %v", err)
	}
	defer func() { _ = srv.Close() }()
	h := srv.Handler()

	// Login reader via native cookie session to obtain session cookie + X-CSRF-Token.
	loginRec := httptest.NewRecorder()
	loginReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"username":"np-reader","password":"reader-pass-123"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login = %d (%s)", loginRec.Code, loginRec.Body.String())
	}
	csrf := loginRec.Header().Get("X-CSRF-Token")
	cookies := loginRec.Result().Cookies()
	if csrf == "" || len(cookies) == 0 {
		t.Fatalf("expected CSRF token and session cookie, got csrf=%q cookies=%d", csrf, len(cookies))
	}

	doCookie := func(method, target, body string, withCSRF bool) *httptest.ResponseRecorder {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, target, rdr)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		for _, c := range cookies {
			req.AddCookie(c)
		}
		if withCSRF {
			req.Header.Set("X-CSRF-Token", csrf)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Read-only PAT cannot mutate progress; missing CSRF fails cookie mutation.
	patPut := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/"+cbzVol.ID+"/progress", strings.NewReader(`{"completed":true}`))
	patPut.Header.Set("X-API-Key", readPAT)
	patPut.Header.Set("Content-Type", "application/json")
	patPutRec := httptest.NewRecorder()
	h.ServeHTTP(patPutRec, patPut)
	if patPutRec.Code != http.StatusForbidden {
		t.Fatalf("read-only PAT PUT = %d, want 403", patPutRec.Code)
	}
	if rec := doCookie(http.MethodPut, "/api/v1/volumes/"+cbzVol.ID+"/progress", `{"completed":true}`, false); rec.Code != http.StatusForbidden {
		t.Fatalf("missing CSRF PUT = %d, want 403", rec.Code)
	}

	// 2. Restricted-only volume returns 404 across native list/detail/media/epub/progress even with progress row.
	//    Truly missing volume stays visible on native detail with is_missing=true and 404 on content.
	listRec := doCookie(http.MethodGet, "/api/v1/volumes", "", false)
	if listRec.Code != http.StatusOK || strings.Contains(listRec.Body.String(), hiddenVol.ID) {
		t.Fatalf("native volume list leaked restricted-only volume: %d %s", listRec.Code, listRec.Body.String())
	}
	for _, target := range []string{
		"/api/v1/volumes/" + hiddenVol.ID,
		"/api/v1/volumes/" + hiddenVol.ID + "/pages",
		"/api/v1/volumes/" + hiddenVol.ID + "/pages/1",
		"/api/v1/volumes/" + hiddenVol.ID + "/file",
		"/api/v1/volumes/" + hiddenVol.ID + "/epub",
		"/api/v1/volumes/" + hiddenVol.ID + "/progress",
	} {
		if rec := doCookie(http.MethodGet, target, "", false); rec.Code != http.StatusNotFound {
			t.Fatalf("restricted-only GET %s = %d, want 404", target, rec.Code)
		}
	}
	missRec := doCookie(http.MethodGet, "/api/v1/volumes/vol-np-missing", "", false)
	if missRec.Code != http.StatusOK || !strings.Contains(missRec.Body.String(), `"is_missing":true`) {
		t.Fatalf("missing volume detail = (%d, %s), want 200 with is_missing:true", missRec.Code, missRec.Body.String())
	}
	if rec := doCookie(http.MethodGet, "/api/v1/volumes/vol-np-missing/file", "", false); rec.Code != http.StatusNotFound {
		t.Fatalf("missing volume file = %d, want 404", rec.Code)
	}

	// 3. No-op PUT completed:false on unread volume -> 204.
	if rec := doCookie(http.MethodPut, "/api/v1/volumes/"+cbzVol.ID+"/progress", `{"completed":false}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("no-op PUT = %d, want 204", rec.Code)
	}

	// 4. Exact zero round-trip for CBZ page 0 and EPUB text progression 0.0 with CFI.
	cbzPut := doCookie(http.MethodPut, "/api/v1/volumes/"+cbzVol.ID+"/progress", `{"locator":{"type":"page","page":0},"completed":false}`, true)
	if cbzPut.Code != http.StatusOK || !strings.Contains(cbzPut.Body.String(), `"page":0`) || !strings.Contains(cbzPut.Body.String(), `"total_progression":0`) {
		t.Fatalf("CBZ PUT page 0 = (%d, %s)", cbzPut.Code, cbzPut.Body.String())
	}
	var cbzSaved app.ReadingProgress
	if err := json.Unmarshal(cbzPut.Body.Bytes(), &cbzSaved); err != nil {
		t.Fatal(err)
	}
	// Matching asset_id + asset_digest succeeds; wrong/restricted asset_id or stale digest returns 409 without mutating DB.
	matchBody := `{"locator":{"type":"page","page":0,"asset_id":"` + cbzSaved.Locator.AssetID + `","asset_digest":"` + cbzSaved.Locator.AssetDigest + `"},"completed":false}`
	if rec := doCookie(http.MethodPut, "/api/v1/volumes/"+cbzVol.ID+"/progress", matchBody, true); rec.Code != http.StatusOK {
		t.Fatalf("matching asset_id/digest PUT = (%d, %s), want 200", rec.Code, rec.Body.String())
	}
	for _, tc := range []struct {
		name string
		body string
	}{
		{"wrong asset_id", `{"locator":{"type":"page","page":1,"asset_id":"ast-does-not-exist"},"completed":true}`},
		{"restricted asset_id", `{"locator":{"type":"page","page":1,"asset_id":"` + hiddenVol.Diagnostics.AssetID + `"},"completed":true}`},
		{"stale asset_digest", `{"locator":{"type":"page","page":1,"asset_digest":"XXH3_64_PARTIAL:deadbeefdeadbeef"},"completed":true}`},
	} {
		rec := doCookie(http.MethodPut, "/api/v1/volumes/"+cbzVol.ID+"/progress", tc.body, true)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s PUT = (%d, %s), want 409", tc.name, rec.Code, rec.Body.String())
		}
	}
	cbzUnchanged := doCookie(http.MethodGet, "/api/v1/volumes/"+cbzVol.ID+"/progress", "", false)
	if cbzUnchanged.Code != http.StatusOK || !strings.Contains(cbzUnchanged.Body.String(), `"page":0`) || !strings.Contains(cbzUnchanged.Body.String(), `"completed":false`) {
		t.Fatalf("409 verification mutated DB: %d %s", cbzUnchanged.Code, cbzUnchanged.Body.String())
	}

	epubPut := doCookie(http.MethodPut, "/api/v1/volumes/"+epubVol.ID+"/progress",
		`{"locator":{"type":"text","href":"OEBPS/text/ch 1.xhtml","progression":0,"cfi":"epubcfi(/6/4!/2/1:0)"},"total_progression":0,"completed":false}`, true)
	if epubPut.Code != http.StatusOK || !strings.Contains(epubPut.Body.String(), `"progression":0`) || !strings.Contains(epubPut.Body.String(), `"total_progression":0`) ||
		!strings.Contains(epubPut.Body.String(), `"cfi":"epubcfi(/6/4!/2/1:0)"`) {
		t.Fatalf("EPUB PUT text 0 = (%d, %s)", epubPut.Code, epubPut.Body.String())
	}

	// Exact tiny text progression change (0 -> 0.0000005 -> 0) and identical repeat idempotence.
	tinyBody := `{"locator":{"type":"text","href":"OEBPS/text/ch 1.xhtml","progression":0.0000005,"cfi":"epubcfi(/6/4!/2/1:0)"},"total_progression":0.0000005,"completed":false}`
	tinyPut := doCookie(http.MethodPut, "/api/v1/volumes/"+epubVol.ID+"/progress", tinyBody, true)
	if tinyPut.Code != http.StatusOK {
		t.Fatalf("EPUB PUT tiny = (%d, %s)", tinyPut.Code, tinyPut.Body.String())
	}
	var gotTiny app.ReadingProgress
	if err := json.Unmarshal(tinyPut.Body.Bytes(), &gotTiny); err != nil {
		t.Fatal(err)
	}
	if gotTiny.Locator.Progression != 0.0000005 || gotTiny.TotalProgression != float64(float32(0.0000005)) {
		t.Fatalf("EPUB PUT tiny mismatch: loc=%+v total=%v", gotTiny.Locator, gotTiny.TotalProgression)
	}
	if repeatRec := doCookie(http.MethodPut, "/api/v1/volumes/"+epubVol.ID+"/progress", tinyBody, true); repeatRec.Code != http.StatusOK {
		t.Fatalf("EPUB PUT tiny repeat = (%d, %s)", repeatRec.Code, repeatRec.Body.String())
	}
	backZero := doCookie(http.MethodPut, "/api/v1/volumes/"+epubVol.ID+"/progress",
		`{"locator":{"type":"text","href":"OEBPS/text/ch 1.xhtml","progression":0,"cfi":"epubcfi(/6/4!/2/1:0)"},"total_progression":0,"completed":false}`, true)
	if backZero.Code != http.StatusOK || !strings.Contains(backZero.Body.String(), `"progression":0`) || !strings.Contains(backZero.Body.String(), `"total_progression":0`) {
		t.Fatalf("EPUB PUT back-to-zero = (%d, %s)", backZero.Code, backZero.Body.String())
	}

	// Unread EPUB completion-only resolves real linear spine anchor with progression 1.0.
	epubDoneRec := doCookie(http.MethodPut, "/api/v1/volumes/"+epubCompleteOnlyVol.ID+"/progress", `{"completed":true}`, true)
	if epubDoneRec.Code != http.StatusOK {
		t.Fatalf("unread EPUB completion-only = (%d, %s), want 200", epubDoneRec.Code, epubDoneRec.Body.String())
	}
	var epubDone app.ReadingProgress
	if err := json.Unmarshal(epubDoneRec.Body.Bytes(), &epubDone); err != nil {
		t.Fatal(err)
	}
	if !epubDone.Completed || epubDone.TotalProgression != 1 || epubDone.Locator.Type != "text" ||
		epubDone.Locator.Href != "OEBPS/text/ch 1.xhtml" || epubDone.Locator.Progression != 1 {
		t.Fatalf("unexpected unread EPUB completion-only result: %+v (loc=%+v)", epubDone, epubDone.Locator)
	}

	// Wrong-kind and unknown-href rejected.
	if rec := doCookie(http.MethodPut, "/api/v1/volumes/"+epubVol.ID+"/progress", `{"locator":{"type":"page","page":0}}`, true); rec.Code != http.StatusConflict {
		t.Fatalf("page on EPUB = %d, want 409", rec.Code)
	}
	if rec := doCookie(http.MethodPut, "/api/v1/volumes/"+epubVol.ID+"/progress", `{"locator":{"type":"text","href":"OEBPS/missing.xhtml","progression":0.5}}`, true); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown href on EPUB = %d, want 400", rec.Code)
	}

	// 5. Mixed CBZ + EPUB Komga series counts match tracker counts (both == 3);
	//    high watermark PUT completes in-progress CBZ, in-progress EPUB (preserving resume position),
	//    AND unread EPUB (resolving real linear spine anchor at 1.0).
	doKomga := func(method, target, body string) *httptest.ResponseRecorder {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, target, rdr)
		req.SetBasicAuth("np-reader", "reader-pass-123")
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	serRec := doKomga(http.MethodGet, "/komga/api/v1/series/ser-np-mix", "")
	trkRec := doKomga(http.MethodGet, "/komga/api/v2/series/ser-np-mix/read-progress/tachiyomi", "")
	if serRec.Code != http.StatusOK || trkRec.Code != http.StatusOK {
		t.Fatalf("komga series/tracker = (%d, %d)", serRec.Code, trkRec.Code)
	}
	var serDTO komga.SeriesDto
	var trkDTO komga.TachiyomiReadProgressV2Dto
	if err := json.Unmarshal(serRec.Body.Bytes(), &serDTO); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(trkRec.Body.Bytes(), &trkDTO); err != nil {
		t.Fatal(err)
	}
	if serDTO.BooksCount != 3 || trkDTO.BooksCount != 3 || serDTO.BooksCount != trkDTO.BooksCount {
		t.Fatalf("series.booksCount=%d tracker.booksCount=%d, want 3==3", serDTO.BooksCount, trkDTO.BooksCount)
	}

	wmRec := doKomga(http.MethodPut, "/komga/api/v2/series/ser-np-mix/read-progress/tachiyomi", `{"lastBookNumberSortRead":3}`)
	if wmRec.Code != http.StatusNoContent {
		t.Fatalf("watermark PUT = %d (%s), want 204", wmRec.Code, wmRec.Body.String())
	}

	epubAfter := doCookie(http.MethodGet, "/api/v1/volumes/"+epubVol.ID+"/progress", "", false)
	if epubAfter.Code != http.StatusOK || !strings.Contains(epubAfter.Body.String(), `"completed":true`) ||
		!strings.Contains(epubAfter.Body.String(), `"href":"OEBPS/text/ch 1.xhtml"`) ||
		!strings.Contains(epubAfter.Body.String(), `"cfi":"epubcfi(/6/4!/2/1:0)"`) {
		t.Fatalf("EPUB progress after watermark = (%d, %s)", epubAfter.Code, epubAfter.Body.String())
	}
	epubWMAfter := doCookie(http.MethodGet, "/api/v1/volumes/"+epubUnreadWMVol.ID+"/progress", "", false)
	if epubWMAfter.Code != http.StatusOK || !strings.Contains(epubWMAfter.Body.String(), `"completed":true`) ||
		!strings.Contains(epubWMAfter.Body.String(), `"type":"text"`) ||
		!strings.Contains(epubWMAfter.Body.String(), `"href":"OEBPS/text/ch 1.xhtml"`) ||
		!strings.Contains(epubWMAfter.Body.String(), `"progression":1`) {
		t.Fatalf("unread EPUB progress after watermark = (%d, %s)", epubWMAfter.Code, epubWMAfter.Body.String())
	}
	cbzAfter := doCookie(http.MethodGet, "/api/v1/volumes/"+cbzVol.ID+"/progress", "", false)
	if cbzAfter.Code != http.StatusOK || !strings.Contains(cbzAfter.Body.String(), `"completed":true`) ||
		!strings.Contains(cbzAfter.Body.String(), `"page":0`) {
		t.Fatalf("CBZ progress after watermark = (%d, %s)", cbzAfter.Code, cbzAfter.Body.String())
	}

	// 6. Multi-variant cross-format GET translation via preferred_asset_id (CBZ <-> EPUB)
	//    with zero DB writes and zero progress.updated outbox events.
	mvCBZPut := doCookie(http.MethodPut, "/api/v1/volumes/"+mvCBZVol.ID+"/progress", `{"locator":{"type":"page","page":0},"completed":false}`, true)
	if mvCBZPut.Code != http.StatusOK {
		t.Fatalf("MultiVar CBZ PUT = (%d, %s)", mvCBZPut.Code, mvCBZPut.Body.String())
	}
	var mvProgBefore, mvEvBefore int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id = $1`, mvCBZVol.ID).Scan(&mvProgBefore); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, mvCBZVol.ID).Scan(&mvEvBefore); err != nil {
		t.Fatal(err)
	}
	// Switch preferred variant to EPUB (0 pages) -> EPUB wins served asset, GET translates page -> text.
	mustExec(`UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, mvEPUBVol.Diagnostics.AssetID, mvCBZVol.ID)
	mvAsEPUB := doCookie(http.MethodGet, "/api/v1/volumes/"+mvCBZVol.ID+"/progress", "", false)
	if mvAsEPUB.Code != http.StatusOK {
		t.Fatalf("MultiVar GET as EPUB = (%d, %s)", mvAsEPUB.Code, mvAsEPUB.Body.String())
	}
	var mvEPUBProg app.ReadingProgress
	if err := json.Unmarshal(mvAsEPUB.Body.Bytes(), &mvEPUBProg); err != nil {
		t.Fatal(err)
	}
	if mvEPUBProg.Locator.Type != "text" || mvEPUBProg.Locator.Href != "OEBPS/text/ch 1.xhtml" ||
		mvEPUBProg.Locator.CFI != nil || mvEPUBProg.Locator.AssetID != mvEPUBVol.Diagnostics.AssetID {
		t.Fatalf("expected CBZ->EPUB translated text locator, got %+v", mvEPUBProg.Locator)
	}
	// No-op completion PUT after cross-format switch returns translated real EPUB linear anchor
	// with zero DB writes and zero progress.updated events.
	noopAfterSwitch := doCookie(http.MethodPut, "/api/v1/volumes/"+mvCBZVol.ID+"/progress", `{"completed":false}`, true)
	if noopAfterSwitch.Code != http.StatusOK {
		t.Fatalf("MultiVar no-op PUT completed=false = (%d, %s)", noopAfterSwitch.Code, noopAfterSwitch.Body.String())
	}
	var noopEPUBProg app.ReadingProgress
	if err := json.Unmarshal(noopAfterSwitch.Body.Bytes(), &noopEPUBProg); err != nil {
		t.Fatal(err)
	}
	if noopEPUBProg.Locator.Type != "text" || noopEPUBProg.Locator.Href != "OEBPS/text/ch 1.xhtml" ||
		noopEPUBProg.Locator.CFI != nil || noopEPUBProg.Locator.AssetID != mvEPUBVol.Diagnostics.AssetID {
		t.Fatalf("no-op PUT after cross-format switch returned stale/incomplete locator: %+v", noopEPUBProg.Locator)
	}
	// Now write a text locator with CFI against EPUB, switch back to CBZ -> GET translates text -> page with no CFI.
	mvTextPut := doCookie(http.MethodPut, "/api/v1/volumes/"+mvCBZVol.ID+"/progress",
		`{"locator":{"type":"text","href":"OEBPS/text/ch 1.xhtml","progression":0.5,"cfi":"epubcfi(/6/4!/2/1:2)"},"completed":false}`, true)
	if mvTextPut.Code != http.StatusOK {
		t.Fatalf("MultiVar EPUB PUT = (%d, %s)", mvTextPut.Code, mvTextPut.Body.String())
	}
	var mvEvMid int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, mvCBZVol.ID).Scan(&mvEvMid); err != nil {
		t.Fatal(err)
	}
	mustExec(`UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, mvCBZVol.Diagnostics.AssetID, mvCBZVol.ID)
	mvAsCBZ := doCookie(http.MethodGet, "/api/v1/volumes/"+mvCBZVol.ID+"/progress", "", false)
	if mvAsCBZ.Code != http.StatusOK {
		t.Fatalf("MultiVar GET as CBZ = (%d, %s)", mvAsCBZ.Code, mvAsCBZ.Body.String())
	}
	var mvCBZProg app.ReadingProgress
	if err := json.Unmarshal(mvAsCBZ.Body.Bytes(), &mvCBZProg); err != nil {
		t.Fatal(err)
	}
	if mvCBZProg.Locator.Type != "page" || mvCBZProg.Locator.CFI != nil || mvCBZProg.Locator.AssetID != mvCBZVol.Diagnostics.AssetID {
		t.Fatalf("expected EPUB->CBZ translated page locator with cleared CFI, got %+v", mvCBZProg.Locator)
	}
	// Verify the cross-format GET and no-op PUT emitted zero extra progress.updated outbox events and did not overwrite stored locator.
	var mvEvAfter, mvProgAfter int
	var storedLocatorType string
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id = $1`, mvCBZVol.ID).Scan(&mvProgAfter); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, mvCBZVol.ID).Scan(&mvEvAfter); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT locator->>'type' FROM reading_progress WHERE user_id = $1 AND volume_id = $2`, readerUser.ID, mvCBZVol.ID).Scan(&storedLocatorType); err != nil {
		t.Fatal(err)
	}
	if mvProgBefore != 1 || mvProgAfter != 1 || mvEvAfter != mvEvMid || mvEvMid != mvEvBefore+1 || storedLocatorType != "text" {
		t.Fatalf("cross-format GET mutated DB/events: prog=(%d->%d) ev=(%d->%d->%d) storedType=%q",
			mvProgBefore, mvProgAfter, mvEvBefore, mvEvMid, mvEvAfter, storedLocatorType)
	}

	// 7. Idempotent DELETE emits event on first delete only.
	if rec := doCookie(http.MethodDelete, "/api/v1/volumes/"+epubVol.ID+"/progress", "", true); rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE progress = %d, want 204", rec.Code)
	}
	if rec := doCookie(http.MethodGet, "/api/v1/volumes/"+epubVol.ID+"/progress", "", false); rec.Code != http.StatusNotFound {
		t.Fatalf("GET after DELETE = %d, want 404", rec.Code)
	}
	if rec := doCookie(http.MethodDelete, "/api/v1/volumes/"+epubVol.ID+"/progress", "", true); rec.Code != http.StatusNoContent {
		t.Fatalf("second DELETE progress = %d, want 204", rec.Code)
	}
	var delEvents int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, epubVol.ID).Scan(&delEvents); err != nil {
		t.Fatal(err)
	}
	if delEvents != 5 {
		t.Fatalf("EPUB progress.updated events = %d, want 5 (set, tiny, back-to-zero, watermark, delete)", delEvents)
	}
}

func buildUniqueDaemonTestCBZ(t *testing.T, tag string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	files := map[string]string{
		"ComicInfo.xml": `<ComicInfo><Series>NP Series ` + tag + `</Series><Number>1</Number><Title>` + tag + `</Title></ComicInfo>`,
		"001.jpg":       "plain-jpeg-" + tag,
		"002.png":       "plain-png-" + tag,
	}
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", name, err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatalf("write zip entry %s: %v", name, err)
		}
	}
	if err := zw.SetComment(tag); err != nil {
		t.Fatalf("set zip comment: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

func buildUniqueDaemonTestEPUB(t *testing.T, uid, title string) []byte {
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
	ch1 := `<?xml version="1.0" encoding="UTF-8"?><html xmlns="http://www.w3.org/1999/xhtml"><head></head><body><p>` + title + `</p></body></html>`
	writeEntry("META-INF/container.xml", `<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles>
</container>`)
	writeEntry("OEBPS/content.opf", `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="uid">`+uid+`</dc:identifier>
    <dc:title>`+title+`</dc:title>
    <dc:language>en</dc:language>
  </metadata>
  <manifest>
    <item id="ch1" href="text/ch%201.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine><itemref idref="ch1" linear="yes"/></spine>
</package>`)
	writeEntry("OEBPS/text/ch 1.xhtml", ch1)
	if err := zw.Close(); err != nil {
		t.Fatalf("close epub: %v", err)
	}
	return buf.Bytes()
}
