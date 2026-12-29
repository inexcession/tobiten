package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"image/jpeg"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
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

func TestDaemonArchiveDelivery_EndToEndFormatsKomgaCoversDownloadAndAuth(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatalf("mkdir library: %v", err)
	}

	fixtures := []struct {
		src        string
		name       string
		wantFmt    domain.MediaFormat
		wantMime   string
		wantSolid  bool
		wantPages  int
		wantCodecs []string
		wantThumb  bool
		wantP1SHA  string
		wantP2SHA  string
	}{
		{
			src:        filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "direct-images.cbr"),
			name:       "DirectCBR.cbr",
			wantFmt:    domain.MediaFormatCBR,
			wantMime:   "application/x-rar-compressed",
			wantSolid:  false,
			wantPages:  5,
			wantCodecs: []string{"jxl", "avif"},
			wantThumb:  true,
		},
		{
			src:        filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "solid-images.cbr"),
			name:       "SolidCBR.cbr",
			wantFmt:    domain.MediaFormatCBR,
			wantMime:   "application/x-rar-compressed",
			wantSolid:  true,
			wantPages:  5,
			wantCodecs: []string{"jxl", "avif"},
			wantThumb:  true,
		},
		{
			src:        filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "direct-images.cb7"),
			name:       "DirectCB7.cb7",
			wantFmt:    domain.MediaFormatCB7,
			wantMime:   "application/x-7z-compressed",
			wantSolid:  false,
			wantPages:  5,
			wantCodecs: []string{"jxl", "avif"},
			wantThumb:  true,
		},
		{
			src:        filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "solid-images.cb7"),
			name:       "SolidCB7.cb7",
			wantFmt:    domain.MediaFormatCB7,
			wantMime:   "application/x-7z-compressed",
			wantSolid:  true,
			wantPages:  5,
			wantCodecs: []string{"jxl", "avif"},
			wantThumb:  true,
		},
		{
			src:       filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "rar4-direct-images.cbr"),
			name:      "DirectRAR4.cbr",
			wantFmt:   domain.MediaFormatCBR,
			wantMime:  "application/x-rar-compressed",
			wantSolid: false,
			wantPages: 2,
			wantThumb: true,
			wantP1SHA: "e514232511df1a4f4221a75c27523518c3c62a2fe6470fa56e430364428eecd1",
			wantP2SHA: "fdda20984cc1591419ec4583e24e72e4dba39d0b96608253f853a2dfb238ad1a",
		},
		{
			src:       filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "rar4-solid-images.cbr"),
			name:      "SolidRAR4.cbr",
			wantFmt:   domain.MediaFormatCBR,
			wantMime:  "application/x-rar-compressed",
			wantSolid: true,
			wantPages: 2,
			wantThumb: true,
			wantP1SHA: "e514232511df1a4f4221a75c27523518c3c62a2fe6470fa56e430364428eecd1",
			wantP2SHA: "fdda20984cc1591419ec4583e24e72e4dba39d0b96608253f853a2dfb238ad1a",
		},
		{
			src:       filepath.Join("..", "..", "internal", "library", "scanner", "testdata", "rar4-stored-comic.cbr"),
			name:      "StoredRAR4.cbr",
			wantFmt:   domain.MediaFormatCBR,
			wantMime:  "application/x-rar-compressed",
			wantSolid: false,
			wantPages: 2,
			wantThumb: false,
		},
	}

	rawByName := make(map[string][]byte, len(fixtures)+1)
	for _, fx := range fixtures {
		raw, err := os.ReadFile(fx.src)
		if err != nil {
			t.Fatalf("read %s: %v", fx.src, err)
		}
		if err := os.WriteFile(filepath.Join(libDir, fx.name), raw, 0o600); err != nil {
			t.Fatalf("write %s: %v", fx.name, err)
		}
		rawByName[fx.name] = raw
	}
	cbzBytes := buildDiagnosticPlainCBZ(t)
	if err := os.WriteFile(filepath.Join(libDir, "PlainCBZ.cbz"), cbzBytes, 0o600); err != nil {
		t.Fatalf("write PlainCBZ.cbz: %v", err)
	}
	rawByName["PlainCBZ.cbz"] = cbzBytes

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
	ds, err := deps.newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	if err := ds.startBackground(ctx); err != nil {
		t.Fatalf("startBackground: %v", err)
	}
	defer ds.stopBackground()

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "archive-deliv-admin", "admin-pass-123", domain.RoleAdminID)
	restrictedUser := createTestUserWithPassword(ctx, t, userRepo, "archive-deliv-restricted", "reader-pass-123", domain.RoleRestrictedReaderID)
	adminPass := "admin-pass-123"
	restrictedPass := "reader-pass-123"
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "cred-deliv-admin", nil)

	lib, err := ds.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "Mixed Archive Lib",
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
	if err != nil || scanRes.IndexedCount != len(fixtures)+1 {
		t.Fatalf("ScanLibrary = (%+v, %v), want %d indexed", scanRes, err, len(fixtures)+1)
	}

	// Build authenticated HTTP handler through the real composition root registry.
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
		t.Fatalf("api.NewServerContext: %v", err)
	}
	defer func() { _ = srv.Close() }()
	handler := srv.Handler()

	// Locate volumes by selected asset filename.
	volPage, err := ds.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}, Limit: 50})
	if err != nil {
		t.Fatalf("ListVolumes: %v", err)
	}
	volByFile := make(map[string]app.Volume, len(volPage.Items))
	for _, v := range volPage.Items {
		volByFile[v.SelectedAssetName] = v
	}

	doReq := func(user, pass, method, path string, hdrs map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		req.SetBasicAuth(user, pass)
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	for _, fx := range fixtures {
		vol, ok := volByFile[fx.name]
		if !ok {
			t.Fatalf("missing scanned volume for %s", fx.name)
		}
		t.Run(fx.name, func(t *testing.T) {
			// 1. Komga book metadata + media type + page count.
			bookRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID, nil)
			if bookRec.Code != http.StatusOK {
				t.Fatalf("GET book = %d body=%s", bookRec.Code, bookRec.Body.String())
			}
			var book komga.BookDto
			if err := json.Unmarshal(bookRec.Body.Bytes(), &book); err != nil {
				t.Fatalf("unmarshal book: %v", err)
			}
			if book.Media.MediaType != fx.wantMime || book.Media.PagesCount != fx.wantPages {
				t.Fatalf("book media = (%s, %d), want (%s, %d)", book.Media.MediaType, book.Media.PagesCount, fx.wantMime, fx.wantPages)
			}

			// 2. Native API volume diagnostics for solid flag and codecs.
			natRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/api/v1/volumes/"+vol.ID, nil)
			if natRec.Code != http.StatusOK {
				t.Fatalf("GET native volume = %d body=%s", natRec.Code, natRec.Body.String())
			}
			var nv app.Volume
			if err := json.Unmarshal(natRec.Body.Bytes(), &nv); err != nil {
				t.Fatalf("unmarshal native volume: %v", err)
			}
			if nv.Diagnostics == nil || nv.Diagnostics.SolidArchive != fx.wantSolid {
				t.Fatalf("diagnostics = %#v, want solid=%v", nv.Diagnostics, fx.wantSolid)
			}
			if fx.wantCodecs != nil && !reflect.DeepEqual(nv.Diagnostics.ImageCodecs, fx.wantCodecs) {
				t.Fatalf("diagnostics codecs = %v, want %v", nv.Diagnostics.ImageCodecs, fx.wantCodecs)
			}

			// 3. Komga pages manifest + first/last page + conditional 304.
			pagesRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/pages", nil)
			if pagesRec.Code != http.StatusOK {
				t.Fatalf("GET pages = %d body=%s", pagesRec.Code, pagesRec.Body.String())
			}
			var pages []komga.PageDto
			if err := json.Unmarshal(pagesRec.Body.Bytes(), &pages); err != nil {
				t.Fatalf("unmarshal pages: %v", err)
			}
			if len(pages) != fx.wantPages {
				t.Fatalf("pages len = %d, want %d", len(pages), fx.wantPages)
			}

			p1Rec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/pages/1", nil)
			if p1Rec.Code != http.StatusOK || p1Rec.Body.Len() == 0 {
				t.Fatalf("GET page 1 = %d len=%d", p1Rec.Code, p1Rec.Body.Len())
			}
			if fx.wantP1SHA != "" {
				sum := sha256.Sum256(p1Rec.Body.Bytes())
				if got := hex.EncodeToString(sum[:]); got != fx.wantP1SHA {
					t.Fatalf("page 1 sha256 = %s, want %s", got, fx.wantP1SHA)
				}
			}
			if fx.wantP2SHA != "" {
				p2Rec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/pages/2", nil)
				if p2Rec.Code != http.StatusOK || p2Rec.Body.Len() == 0 {
					t.Fatalf("GET page 2 = %d len=%d", p2Rec.Code, p2Rec.Body.Len())
				}
				sum := sha256.Sum256(p2Rec.Body.Bytes())
				if got := hex.EncodeToString(sum[:]); got != fx.wantP2SHA {
					t.Fatalf("page 2 sha256 = %s, want %s", got, fx.wantP2SHA)
				}
			}
			if etag := p1Rec.Header().Get("ETag"); etag != "" {
				recheck := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/pages/1", map[string]string{"If-None-Match": etag})
				if recheck.Code != http.StatusNotModified {
					t.Fatalf("conditional page 1 = %d, want 304", recheck.Code)
				}
			}

			if fx.wantPages == 5 {
				// Page 3 is bare JXL stub -> served as stored in Tier 1.
				p3Rec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/pages/3", nil)
				if p3Rec.Code != http.StatusOK || p3Rec.Body.Len() != 14 {
					t.Fatalf("GET JXL page 3 = %d len=%d, want 200 len=14", p3Rec.Code, p3Rec.Body.Len())
				}
				// Last page (5, misnamed PNG) -> served as image/png.
				p5Rec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/pages/5", nil)
				if p5Rec.Code != http.StatusOK || p5Rec.Header().Get("Content-Type") != "image/png" {
					t.Fatalf("GET page 5 = %d Content-Type=%q, want 200 image/png", p5Rec.Code, p5Rec.Header().Get("Content-Type"))
				}
			}

			// 4. Komga thumbnail (book cover) renders valid JPEG via shared ArchiveOpener
			// for fixtures containing real image bytes. (rar4-stored-comic.cbr uses tiny
			// synthetic non-image placeholder bytes, so thumbnail returns 404.)
			if fx.wantThumb {
				thumbRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/thumbnail", nil)
				if thumbRec.Code != http.StatusOK || thumbRec.Header().Get("Content-Type") != "image/jpeg" {
					t.Fatalf("GET thumbnail = %d ct=%q body=%s", thumbRec.Code, thumbRec.Header().Get("Content-Type"), thumbRec.Body.String())
				}
				if _, decErr := jpeg.Decode(bytes.NewReader(thumbRec.Body.Bytes())); decErr != nil {
					t.Fatalf("decode JPEG thumbnail: %v", decErr)
				}
			} else {
				thumbRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/thumbnail", nil)
				if thumbRec.Code != http.StatusNotFound {
					t.Fatalf("GET synthetic non-image thumbnail = %d, want 404", thumbRec.Code)
				}
			}

			// 5. Original file download returns exact bytes without mutating read progress.
			dlRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID+"/file", nil)
			if dlRec.Code != http.StatusOK || !bytes.Equal(dlRec.Body.Bytes(), rawByName[fx.name]) {
				t.Fatalf("GET file = %d len=%d want=%d", dlRec.Code, dlRec.Body.Len(), len(rawByName[fx.name]))
			}
			afterBookRec := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+vol.ID, nil)
			var afterBook komga.BookDto
			if err := json.Unmarshal(afterBookRec.Body.Bytes(), &afterBook); err != nil {
				t.Fatalf("unmarshal book after download: %v", err)
			}
			if afterBook.ReadProgress != nil {
				t.Fatalf("passive browse/download mutated progress: %+v", afterBook.ReadProgress)
			}

			// 6. Restricted principal without ALLOW grant receives 404 and zero bytes.
			for _, denyPath := range []string{
				"/komga/api/v1/books/" + vol.ID,
				"/komga/api/v1/books/" + vol.ID + "/pages",
				"/komga/api/v1/books/" + vol.ID + "/pages/1",
				"/komga/api/v1/books/" + vol.ID + "/thumbnail",
				"/komga/api/v1/books/" + vol.ID + "/file",
			} {
				denyRec := doReq(restrictedUser.Username, restrictedPass, http.MethodGet, denyPath, nil)
				if denyRec.Code != http.StatusNotFound {
					t.Fatalf("restricted GET %s = %d, want 404 (body=%q)", denyPath, denyRec.Code, denyRec.Body.String())
				}
			}
		})
	}

	// Verify CBZ regression control remains healthy.
	cbzVol, ok := volByFile["PlainCBZ.cbz"]
	if !ok {
		t.Fatal("missing scanned CBZ control volume")
	}
	cbzDL := doReq(adminUser.Username, adminPass, http.MethodGet, "/komga/api/v1/books/"+cbzVol.ID+"/file", nil)
	if cbzDL.Code != http.StatusOK || !bytes.Equal(cbzDL.Body.Bytes(), rawByName["PlainCBZ.cbz"]) {
		t.Fatalf("CBZ download mismatch: status=%d len=%d", cbzDL.Code, cbzDL.Body.Len())
	}

	// Verify on-disk source files remain untouched.
	for name, want := range rawByName {
		got, err := os.ReadFile(filepath.Join(libDir, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("source file %s mutated or unreadable: err=%v", name, err)
		}
	}

	if st := ds.decoderLimiter.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("decoder limiter not idle after delivery suite: %+v", st)
	}
	if got := ds.decoderLimiter.Capacity(); got != defaultDaemonDecoderCapacity {
		t.Fatalf("decoder limiter capacity = %d, want %d", got, defaultDaemonDecoderCapacity)
	}
	fmts := reg.ContainerFormats()
	names := make([]string, len(fmts))
	for i, f := range fmts {
		names[i] = f.Name
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"cb7", "cbr", "cbz"}) {
		t.Fatalf("registered container formats = %v, want [cb7 cbr cbz]", names)
	}
}

func patchRAR4PPMPayload(t *testing.T, data []byte, mb int) []byte {
	t.Helper()
	b := bytes.Clone(data)
	for pos := 7; pos+7 <= len(b); {
		hdr := b[pos:]
		hs := int(binary.LittleEndian.Uint16(hdr[5:7]))
		if hs < 7 || pos+hs > len(b) {
			t.Fatal("invalid RAR4 header size")
		}
		if hdr[2] == 0x74 {
			if len(hdr) < hs+2 {
				t.Fatal("RAR4 file header missing payload")
			}
			hdr[hs] = 0xa1
			hdr[hs+1] = byte(mb - 1)
			return b
		}
		pos += hs
	}
	t.Fatal("RAR4 file header not found")
	return nil
}

func TestDaemonArchiveDelivery_OverLimitRAR4PPMdNoPublishNoLeak(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	libDir := filepath.Join(baseDir, "library")
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatalf("mkdir library: %v", err)
	}
	solidBase, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "testdata", "archive-pages", "rar4-solid-images.cbr"))
	if err != nil {
		t.Fatalf("read rar4-solid-images.cbr: %v", err)
	}
	overSolid := patchRAR4PPMPayload(t, solidBase, 129)
	if err := os.WriteFile(filepath.Join(libDir, "OverPPM.cbr"), overSolid, 0o600); err != nil {
		t.Fatalf("write OverPPM.cbr: %v", err)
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
	ds, err := deps.newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	if err := ds.startBackground(ctx); err != nil {
		t.Fatalf("startBackground: %v", err)
	}
	defer ds.stopBackground()

	adminUser := createTestUserWithPassword(ctx, t, userRepo, "overppm-admin", "admin-pass-123", domain.RoleAdminID)
	admin := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "cred-overppm", nil)
	lib, err := ds.app.LibraryConfig.CreateLibrary(ctx, admin, app.CreateLibraryRequest{
		Name:  "OverPPM Lib",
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
		Workers:        1,
		Formats:        ds.archiveFormats,
		DecoderLimiter: ds.decoderLimiter,
	}); err != nil || res.IndexedCount != 1 {
		t.Fatalf("ScanLibrary = (%+v, %v), want 1 indexed", res, err)
	}
	vols, err := ds.app.Library.ListVolumes(ctx, admin, app.VolumeFilter{LibraryIDs: []string{lib.Library.ID}})
	if err != nil || len(vols.Items) != 1 {
		t.Fatalf("ListVolumes = (%+v, %v), want 1 volume", vols, err)
	}
	volID := vols.Items[0].ID

	if _, err := ds.app.Pages.OpenVolumePage(ctx, admin, volID, 1, app.PageReadOptions{}); err == nil {
		t.Fatal("expected over-limit RAR4 PPMd page read to fail")
	}
	if _, err := ds.app.Curation.GetCover(ctx, admin, domain.ItemTypeVolume, volID); err == nil {
		t.Fatal("expected over-limit RAR4 PPMd cover render to fail")
	}
	if usage := ds.extractCache.Budget().Usage(); usage.CommittedBytes != 0 || usage.ReservedBytes != 0 {
		t.Fatalf("expected zero published/reserved extraction cache bytes, got %+v", usage)
	}
	if st := ds.decoderLimiter.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("decoder limiter not idle after over-limit PPMd refusal: %+v", st)
	}
}
