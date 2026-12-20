package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/auth"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func komgaBasicHeader(user, pass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func TestDaemonKomgaBrowseAuthAndVisibility(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_BASE_URL=http://localhost:8080/comics",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/comics/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	defer setup.Close()

	daemonSvcs, err := newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	reg := BuildRegistryWithServices(cfg, daemonSvcs.app)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:   cfg,
		Logger:   discardLogger,
		Listener: ln,
		Registry: reg,
	})
	if err != nil {
		_ = ln.Close()
		t.Fatalf("api.NewServer: %v", err)
	}
	defer func() { _ = srv.Close() }()

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	reader := createTestUserWithPassword(ctx, t, userRepo, "komgareader", "reader-pass-123", domain.RoleReaderID)
	restricted := createTestUserWithPassword(ctx, t, userRepo, "komgakid", "kid-pass-123", domain.RoleRestrictedReaderID)
	readerPAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeRead})

	// Seed a library, visible series (with 2 volumes, empty titles so series-title search is exercised),
	// a restricted series, a standalone volume, a volume whose only asset is restricted, and a truly missing volume.
	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-k1', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-k1', 'lib-k1', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-all', 'all-ages', 'SERVER'), ('lbl-18', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-all', 'ALLOW'), ($1, 'lbl-18', 'RESTRICT')`, restricted.ID)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-18', 'RESTRICT')`, reader.ID)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-opm', 'lib-k1', 'One-Punch Man', 'One-Punch Man', 'ONGOING', ARRAY['Action'], ARRAY[]::text[], $1, $1),
		('ser-sec', 'lib-k1', 'Secret Title', 'Secret Title', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-all', 'SERIES', 'ser-opm'),
		('lbl-18', 'SERIES', 'ser-sec')`)

	// Volumes: two visible in One-Punch Man, one restricted-asset-only in One-Punch Man, one truly missing in One-Punch Man, one in secret series, one standalone.
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-opm-1', 'lib-k1', 'VOLUME', 1, '', 191, $1, $1),
		('vol-opm-2', 'lib-k1', 'VOLUME', 2, '', 186, $1, $1),
		('vol-opm-ra', 'lib-k1', 'VOLUME', 3, 'Asset Restricted', 120, $1, $1),
		('vol-opm-miss', 'lib-k1', 'VOLUME', 4, 'Truly Missing', 0, $1, $1),
		('vol-sec-1', 'lib-k1', 'VOLUME', 1, 'Secret Vol', 100, $1, $1),
		('vol-oneshot', 'lib-k1', 'VOLUME', 1, 'Standalone OneShot', 44, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-opm', 'vol-opm-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-opm', 'vol-opm-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-opm', 'vol-opm-ra', true, 'VOLUME', 3, 'RESOLVER'),
		('ser-opm', 'vol-opm-miss', true, 'VOLUME', 4, 'RESOLVER'),
		('ser-sec', 'vol-sec-1', true, 'VOLUME', 1, 'RESOLVER')`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-all', 'VOLUME', 'vol-oneshot'),
		('lbl-18', 'VOLUME', 'vol-sec-1')`)

	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-opm-1', 'vol-opm-1', 'root-k1', convert_to('One-Punch Man v01.cbz', 'UTF8'), 'One-Punch Man v01.cbz', 'one-punch man v01.cbz', 1000, $1, 'CBZ', 191, $1, $1),
		('ast-opm-2', 'vol-opm-2', 'root-k1', convert_to('One-Punch Man v02.cbz', 'UTF8'), 'One-Punch Man v02.cbz', 'one-punch man v02.cbz', 2000, $1, 'CBZ', 186, $1, $1),
		('ast-opm-ra', 'vol-opm-ra', 'root-k1', convert_to('One-Punch Man v03.cbz', 'UTF8'), 'One-Punch Man v03.cbz', 'one-punch man v03.cbz', 3000, $1, 'CBZ', 120, $1, $1),
		('ast-sec-1', 'vol-sec-1', 'root-k1', convert_to('Secret v01.cbz', 'UTF8'), 'Secret v01.cbz', 'secret v01.cbz', 4000, $1, 'CBZ', 100, $1, $1),
		('ast-oneshot', 'vol-oneshot', 'root-k1', convert_to('OneShot.cbz', 'UTF8'), 'OneShot.cbz', 'oneshot.cbz', 5000, $1, 'CBZ', 44, $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-18', 'ASSET', 'ast-opm-ra')`)

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Unauthenticated /komga/api/v1/libraries -> 401 + Basic challenge.
	resp, err := client.Get(ts.URL + "/comics/komga/api/v1/libraries")
	if err != nil {
		t.Fatalf("GET unauth libraries: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("unauth /komga/api/v1/libraries = (%d, %q), want 401 Basic", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}

	// 2. Ordinary reader connects via Basic, gets KOMGA-SESSION cookie scoped to /comics/komga.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/libraries", nil)
	req.Header.Set("Authorization", komgaBasicHeader("komgareader", "reader-pass-123"))
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("Basic GET libraries: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Basic GET libraries = %d, want 200", resp.StatusCode)
	}
	var sessCookie *http.Cookie
	for _, c := range resp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil || sessCookie.Path != "/comics/komga" {
		t.Fatalf("expected KOMGA-SESSION cookie with Path=/comics/komga, got %+v", sessCookie)
	}

	// 3. KOMGA-SESSION cookie is rejected on native /api/v1/libraries.
	natReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/api/v1/libraries", nil)
	natReq.AddCookie(sessCookie)
	natResp, err := client.Do(natReq)
	if err != nil {
		t.Fatalf("native with komga cookie: %v", err)
	}
	_ = natResp.Body.Close()
	if natResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("native API accepted KOMGA-SESSION cookie: status %d", natResp.StatusCode)
	}

	// 4. Invalid Basic credentials alongside a valid KOMGA-SESSION cookie return 401 (no fallback).
	badReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/libraries", nil)
	badReq.Header.Set("Authorization", komgaBasicHeader("komgareader", "wrong-pass"))
	badReq.AddCookie(sessCookie)
	badResp, err := client.Do(badReq)
	if err != nil {
		t.Fatalf("bad Basic with valid cookie: %v", err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid Basic fell back to cookie: status %d", badResp.StatusCode)
	}

	// 5. Cookie-only POST /komga/api/v1/series/list hides restricted series and counts only available non-restricted books (2, not 4!).
	serReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/comics/komga/api/v1/series/list?page=0&size=20&sort=metadata.titleSort,asc", strings.NewReader(`{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`))
	serReq.AddCookie(sessCookie)
	serResp, err := client.Do(serReq)
	if err != nil {
		t.Fatalf("cookie POST series/list: %v", err)
	}
	var serPage komga.SpringPage[komga.SeriesDto]
	if err := json.NewDecoder(serResp.Body).Decode(&serPage); err != nil {
		_ = serResp.Body.Close()
		t.Fatalf("decode series page: %v", err)
	}
	_ = serResp.Body.Close()
	if serPage.TotalElements != 1 || len(serPage.Content) != 1 || serPage.Content[0].ID != "ser-opm" {
		t.Fatalf("unexpected visible series: %+v", serPage)
	}
	if serPage.Content[0].BooksCount != 2 || serPage.Content[0].BooksUnreadCount != 2 {
		t.Fatalf("expected BooksCount=2 (excluding missing and restricted-asset volumes), got %+v", serPage.Content[0])
	}

	// 6. Books list with deleted=false excludes restricted-asset-only AND missing volume; paging works.
	booksReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/comics/komga/api/v1/books/list?page=0&size=2&sort=metadata.title,asc", strings.NewReader(`{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`))
	booksReq.AddCookie(sessCookie)
	booksResp, err := client.Do(booksReq)
	if err != nil {
		t.Fatalf("cookie POST books/list p0: %v", err)
	}
	var bPage0 komga.SpringPage[komga.BookDto]
	_ = json.NewDecoder(booksResp.Body).Decode(&bPage0)
	_ = booksResp.Body.Close()
	if bPage0.TotalElements != 3 || bPage0.TotalPages != 2 || !bPage0.First || bPage0.Last || len(bPage0.Content) != 2 {
		t.Fatalf("unexpected books page 0: total=%d pages=%d first=%v last=%v len=%d", bPage0.TotalElements, bPage0.TotalPages, bPage0.First, bPage0.Last, len(bPage0.Content))
	}

	// 7. Books search matches visible series title via Lucene-escaped fullTextSearch even though v.title is "".
	srchReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/comics/komga/api/v1/books/list", strings.NewReader(`{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]},"fullTextSearch":"One\\-Punch"}`))
	srchReq.AddCookie(sessCookie)
	srchResp, err := client.Do(srchReq)
	if err != nil {
		t.Fatalf("books search: %v", err)
	}
	var srchPage komga.SpringPage[komga.BookDto]
	_ = json.NewDecoder(srchResp.Body).Decode(&srchPage)
	_ = srchResp.Body.Close()
	if srchPage.TotalElements != 2 {
		t.Fatalf("expected 2 One-Punch Man books from series-title search, got %d", srchPage.TotalElements)
	}

	// 8. Searching for restricted series title returns 0.
	secReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/comics/komga/api/v1/books/list", strings.NewReader(`{"fullTextSearch":"Secret"}`))
	secReq.AddCookie(sessCookie)
	secResp, err := client.Do(secReq)
	if err != nil {
		t.Fatalf("secret search: %v", err)
	}
	var secPage komga.SpringPage[komga.BookDto]
	_ = json.NewDecoder(secResp.Body).Decode(&secPage)
	_ = secResp.Body.Close()
	if secPage.TotalElements != 0 {
		t.Fatalf("restricted series title leaked into books search: %d", secPage.TotalElements)
	}

	// 9. deleted=true returns ONLY truly missing volume (vol-opm-miss), NOT restricted-asset-only vol-opm-ra!
	delReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/comics/komga/api/v1/books/list", strings.NewReader(`{"condition":{"allOf":[{"deleted":{"operator":"isTrue"}}]}}`))
	delReq.AddCookie(sessCookie)
	delResp, err := client.Do(delReq)
	if err != nil {
		t.Fatalf("deleted books: %v", err)
	}
	var delPage komga.SpringPage[komga.BookDto]
	_ = json.NewDecoder(delResp.Body).Decode(&delPage)
	_ = delResp.Body.Close()
	if delPage.TotalElements != 1 || len(delPage.Content) != 1 || delPage.Content[0].ID != "vol-opm-miss" || !delPage.Content[0].Deleted || delPage.Content[0].Media.Status != "UNKNOWN" {
		t.Fatalf("expected only truly missing volume vol-opm-miss, got: %+v", delPage.Content)
	}

	// 10. PAT-in-Basic sets KOMGA-SESSION, and revoking the PAT immediately invalidates the cookie.
	patReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/libraries", nil)
	patReq.Header.Set("Authorization", komgaBasicHeader("komgareader", readerPAT))
	patResp, err := client.Do(patReq)
	if err != nil {
		t.Fatalf("PAT-in-Basic libraries: %v", err)
	}
	_ = patResp.Body.Close()
	if patResp.StatusCode != http.StatusOK {
		t.Fatalf("PAT-in-Basic libraries = %d, want 200", patResp.StatusCode)
	}
	var patCookie *http.Cookie
	for _, c := range patResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			patCookie = c
		}
	}
	if patCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie from PAT-in-Basic")
	}
	patID, _, ok := auth.ParsePAT(readerPAT)
	if !ok {
		t.Fatalf("failed to parse test PAT %q", readerPAT)
	}
	if err := userRepo.RevokeCredential(ctx, patID, time.Now().UTC()); err != nil {
		t.Fatalf("RevokeCredential: %v", err)
	}
	revReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/libraries", nil)
	revReq.AddCookie(patCookie)
	revResp, err := client.Do(revReq)
	if err != nil {
		t.Fatalf("revoked PAT cookie request: %v", err)
	}
	_ = revResp.Body.Close()
	if revResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked PAT cookie status = %d, want 401", revResp.StatusCode)
	}
}
