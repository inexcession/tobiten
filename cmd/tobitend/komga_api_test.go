package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	stdimage "image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"log/slog"
	"net"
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
	"github.com/inexcession/tobiten/internal/auth"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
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
	if err := daemonSvcs.pages.Start(ctx); err != nil {
		t.Fatalf("pages.Start: %v", err)
	}
	defer daemonSvcs.pages.Stop()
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
		('ser-sec-vis', 'lib-k1', 'Secondary Anthology', 'Secondary Anthology', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-sec', 'lib-k1', 'Secret Title', 'Secret Title', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-all', 'SERIES', 'ser-opm'),
		('lbl-all', 'SERIES', 'ser-sec-vis'),
		('lbl-18', 'SERIES', 'ser-sec')`)

	// Volumes: two visible in One-Punch Man (vol-opm-2 also has a secondary membership in ser-sec-vis),
	// one restricted-asset-only in One-Punch Man, one truly missing in One-Punch Man, one in secret series, one standalone.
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
		('ser-sec-vis', 'vol-opm-2', false, 'VOLUME', 1, 'MANUAL'),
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
	if serPage.TotalElements != 2 || len(serPage.Content) != 2 || serPage.Content[0].ID != "ser-opm" || serPage.Content[1].ID != "ser-sec-vis" {
		t.Fatalf("unexpected visible series: %+v", serPage)
	}
	if serPage.Content[0].BooksCount != 2 || serPage.Content[0].BooksUnreadCount != 2 {
		t.Fatalf("expected ser-opm BooksCount=2 (excluding missing and restricted-asset volumes), got %+v", serPage.Content[0])
	}
	if serPage.Content[1].BooksCount != 0 || serPage.Content[1].BooksUnreadCount != 0 {
		t.Fatalf("expected ser-sec-vis BooksCount=0 (secondary membership excluded), got %+v", serPage.Content[1])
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

	// 11. Direct book detail hides restricted-asset-only book (404), while truly missing returns missing DTO.
	raDetReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/books/vol-opm-ra", nil)
	raDetReq.AddCookie(sessCookie)
	raDetResp, err := client.Do(raDetReq)
	if err != nil {
		t.Fatalf("GET restricted-only book detail: %v", err)
	}
	_ = raDetResp.Body.Close()
	if raDetResp.StatusCode != http.StatusNotFound {
		t.Fatalf("restricted-only book detail = %d, want 404", raDetResp.StatusCode)
	}

	missDetReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/books/vol-opm-miss", nil)
	missDetReq.AddCookie(sessCookie)
	missDetResp, err := client.Do(missDetReq)
	if err != nil {
		t.Fatalf("GET truly missing book detail: %v", err)
	}
	var missDTO komga.BookDto
	_ = json.NewDecoder(missDetResp.Body).Decode(&missDTO)
	_ = missDetResp.Body.Close()
	if missDetResp.StatusCode != http.StatusOK || !missDTO.Deleted || missDTO.Media.Status != "UNKNOWN" || missDTO.Media.PagesCount != 0 {
		t.Fatalf("truly missing book detail = (%d, %+v), want 200 missing UNKNOWN DTO", missDetResp.StatusCode, missDTO)
	}

	// 12. Thumbnails return 404 for restricted-only, truly missing, and restricted-series books.
	for _, hiddenThumbID := range []string{"vol-opm-ra", "vol-opm-miss", "vol-sec-1"} {
		thReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/books/"+hiddenThumbID+"/thumbnail", nil)
		thReq.AddCookie(sessCookie)
		thResp, err := client.Do(thReq)
		if err != nil {
			t.Fatalf("GET thumbnail %s: %v", hiddenThumbID, err)
		}
		_ = thResp.Body.Close()
		if thResp.StatusCode != http.StatusNotFound {
			t.Fatalf("thumbnail %s = %d, want 404", hiddenThumbID, thResp.StatusCode)
		}
	}

	// 13. Native /api/v1/volumes?search=One-Punch does NOT match empty-titled volumes via series title.
	natSearchReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/api/v1/volumes?search=One-Punch", nil)
	natSearchReq.Header.Set("Authorization", komgaBasicHeader("komgareader", "reader-pass-123"))
	natSearchResp, err := client.Do(natSearchReq)
	if err != nil {
		t.Fatalf("native volumes search: %v", err)
	}
	var natSearchPage app.VolumePage
	_ = json.NewDecoder(natSearchResp.Body).Decode(&natSearchPage)
	_ = natSearchResp.Body.Close()
	if natSearchResp.StatusCode != http.StatusOK || natSearchPage.TotalCount != 0 {
		t.Fatalf("native volumes search = (%d, total=%d), want (200, 0)", natSearchResp.StatusCode, natSearchPage.TotalCount)
	}

	// 14. Repeated Basic requests (with or without cookie) do not multiply session rows.
	var beforeCount int64
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM sessions WHERE user_id = $1 AND kind = 'KOMGA'`, reader.ID).Scan(&beforeCount); err != nil {
		t.Fatalf("count sessions before: %v", err)
	}
	for i := 0; i < 3; i++ {
		r, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/libraries", nil)
		r.Header.Set("Authorization", komgaBasicHeader("komgareader", "reader-pass-123"))
		if i == 0 {
			r.AddCookie(sessCookie)
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Fatalf("repeat Basic request %d: %v", i, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("repeat Basic request %d = %d, want 200", i, resp.StatusCode)
		}
	}
	var afterCount int64
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM sessions WHERE user_id = $1 AND kind = 'KOMGA'`, reader.ID).Scan(&afterCount); err != nil {
		t.Fatalf("count sessions after: %v", err)
	}
	if afterCount != beforeCount {
		t.Fatalf("repeated Basic requests grew KOMGA sessions from %d to %d", beforeCount, afterCount)
	}

	// 15. DeleteExpiredSessions removes expired rows while retaining active ones.
	sessRepo := postgres.NewSessionRepository(db.Pool)
	mustExec(`UPDATE sessions SET expires_at = $1 WHERE user_id = $2 AND kind = 'KOMGA' AND token_hash = $3`, now.Add(-time.Hour), reader.ID, auth.HashOpaqueToken(sessCookie.Value))
	reaped, err := sessRepo.DeleteExpiredSessions(ctx, now)
	if err != nil || reaped != 1 {
		t.Fatalf("DeleteExpiredSessions = (%d, %v), want (1, nil)", reaped, err)
	}
}

func TestDaemonKomgaSeriesBooksEndpoint(t *testing.T) {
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
	if err := daemonSvcs.pages.Start(ctx); err != nil {
		t.Fatalf("pages.Start: %v", err)
	}
	defer daemonSvcs.pages.Stop()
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
	client := &http.Client{Timeout: 5 * time.Second}

	reader := createTestUserWithPassword(ctx, t, userRepo, "chapreader", "chap-pass-123", domain.RoleReaderID)
	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-c1', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-c1', 'lib-c1', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-c-all', 'all-ages', 'SERVER'), ('lbl-c-18', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-c-18', 'RESTRICT')`, reader.ID)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-c-opm', 'lib-c1', 'One-Punch Man', 'One-Punch Man', 'ONGOING', ARRAY['Action'], ARRAY[]::text[], $1, $1),
		('ser-c-sec', 'lib-c1', 'Secondary Series', 'Secondary Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-c-restr', 'lib-c1', 'Restricted Series', 'Restricted Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-c-big', 'lib-c1', 'Big Series', 'Big Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-c-18', 'SERIES', 'ser-c-restr')`)

	// One-Punch Man:
	// - vol-1: number=1, primary pos=1, single permitted asset
	// - vol-2: number=2, primary pos=2, multi-variant (older asset restricted, newer asset permitted -> selects permitted!)
	//   also has secondary membership in ser-c-sec with pos=99 (must NOT affect ser-c-opm numberSort or appear in ser-c-sec Komga list)
	// - vol-4: number=4, primary pos=3 (deliberately different from volume number to prove numberSort uses primary position while metadata.number keeps "4")
	// - vol-ra: only asset is restricted (must be hidden in BOTH READY and deleted=true)
	// - vol-miss: zero assets (excluded in READY/deleted=false, included in deleted=true)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-c-1', 'lib-c1', 'VOLUME', 1, '', 191, $1, $1),
		('vol-c-2', 'lib-c1', 'VOLUME', 2, '', 186, $1, $1),
		('vol-c-4', 'lib-c1', 'VOLUME', 4, '', 199, $1, $1),
		('vol-c-ra', 'lib-c1', 'VOLUME', 5, 'Restricted Only', 100, $1, $1),
		('vol-c-miss', 'lib-c1', 'VOLUME', 6, 'Missing Vol', 0, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-c-opm', 'vol-c-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-c-opm', 'vol-c-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-c-sec', 'vol-c-2', false, 'VOLUME', 99, 'MANUAL'),
		('ser-c-opm', 'vol-c-4', true, 'VOLUME', 3, 'MANUAL'),
		('ser-c-opm', 'vol-c-ra', true, 'VOLUME', 5, 'RESOLVER'),
		('ser-c-opm', 'vol-c-miss', true, 'VOLUME', 6, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-c-1', 'vol-c-1', 'root-c1', convert_to('One-Punch Man v01.cbz', 'UTF8'), 'One-Punch Man v01.cbz', 'one-punch man v01.cbz', 1111, $1, 'CBZ', 191, $1, $1),
		('ast-c-2-restr', 'vol-c-2', 'root-c1', convert_to('One-Punch Man v02-alt.cbz', 'UTF8'), 'One-Punch Man v02-alt.cbz', 'one-punch man v02-alt.cbz', 2222, $1, 'CBZ', 190, $2, $2),
		('ast-c-2-ok', 'vol-c-2', 'root-c1', convert_to('One-Punch Man v02.cbz', 'UTF8'), 'One-Punch Man v02.cbz', 'one-punch man v02.cbz', 2333, $1, 'CBZ', 186, $1, $1),
		('ast-c-4', 'vol-c-4', 'root-c1', convert_to('One-Punch Man v04.cbz', 'UTF8'), 'One-Punch Man v04.cbz', 'one-punch man v04.cbz', 4444, $1, 'CBZ', 199, $1, $1),
		('ast-c-ra', 'vol-c-ra', 'root-c1', convert_to('One-Punch Man v05.cbz', 'UTF8'), 'One-Punch Man v05.cbz', 'one-punch man v05.cbz', 5555, $1, 'CBZ', 100, $1, $1)`, now, now.Add(-time.Hour))
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-c-18', 'ASSET', 'ast-c-2-restr'),
		('lbl-c-18', 'ASSET', 'ast-c-ra')`)

	// Seed 205 books in ser-c-big to exercise the unpaged listing cap (MaxLibraryPageLimit = 200).
	const bigTotal = app.MaxLibraryPageLimit + 5
	for i := 1; i <= bigTotal; i++ {
		vid := fmt.Sprintf("vol-big-%03d", i)
		aid := fmt.Sprintf("ast-big-%03d", i)
		rel := fmt.Sprintf("Big v%03d.cbz", i)
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, 'lib-c1', 'VOLUME', $2, '', 10, $3, $3)`, vid, float64(i), now)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-c-big', $1, true, 'VOLUME', $2, 'RESOLVER')`, vid, float64(i))
		mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-c1', convert_to($3, 'UTF8'), $3, lower($3), 100, $4, 'CBZ', 10, $4, $4)`, aid, vid, rel, now)
	}

	authHdr := komgaBasicHeader("chapreader", "chap-pass-123")
	doGet := func(path string) (*http.Response, []byte) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		req.Header.Set("Authorization", authHdr)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, body
	}

	// 1. Series detail count matches chapter-list totalElements for One-Punch Man.
	serResp, serBody := doGet("/comics/komga/api/v1/series/ser-c-opm")
	if serResp.StatusCode != http.StatusOK {
		t.Fatalf("GET series detail = %d, body=%s", serResp.StatusCode, serBody)
	}
	var serDTO komga.SeriesDto
	if err := json.Unmarshal(serBody, &serDTO); err != nil {
		t.Fatalf("unmarshal series dto: %v", err)
	}
	if serDTO.BooksCount != 3 {
		t.Fatalf("ser-c-opm BooksCount = %d, want 3", serDTO.BooksCount)
	}

	// 2. Mihon chapter list request: unpaged=true&media_status=READY&deleted=false.
	booksResp, booksBody := doGet("/comics/komga/api/v1/series/ser-c-opm/books?unpaged=true&media_status=READY&deleted=false")
	if booksResp.StatusCode != http.StatusOK {
		t.Fatalf("GET series books = %d, body=%s", booksResp.StatusCode, booksBody)
	}
	var booksPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(booksBody, &booksPage); err != nil {
		t.Fatalf("unmarshal books page: %v", err)
	}
	if booksPage.TotalElements != serDTO.BooksCount || len(booksPage.Content) != 3 || !booksPage.Pageable.Unpaged || !booksPage.Last {
		t.Fatalf("unexpected chapter list page: %+v", booksPage)
	}
	// vol-c-1: num="1" sort=1; vol-c-2: num="2" sort=2 (permitted asset selected: size 2333, pages 186); vol-c-4: num="4" sort=3.
	if booksPage.Content[0].ID != "vol-c-1" || booksPage.Content[0].Metadata.Number != "1" || booksPage.Content[0].Metadata.NumberSort != 1 {
		t.Errorf("unexpected book[0]: %+v", booksPage.Content[0])
	}
	if booksPage.Content[1].ID != "vol-c-2" || booksPage.Content[1].Metadata.Number != "2" || booksPage.Content[1].Metadata.NumberSort != 2 || booksPage.Content[1].SizeBytes != 2333 || booksPage.Content[1].Media.PagesCount != 186 {
		t.Errorf("unexpected book[1] (should pick permitted variant and ignore secondary pos=99): %+v", booksPage.Content[1])
	}
	if booksPage.Content[2].ID != "vol-c-4" || booksPage.Content[2].Metadata.Number != "4" || booksPage.Content[2].Metadata.NumberSort != 3 {
		t.Errorf("unexpected book[2] (numberSort from primary pos=3, metadata.number='4'): %+v", booksPage.Content[2])
	}

	// 3. deleted=true includes ONLY truly missing vol-c-miss (NOT restricted-asset-only vol-c-ra).
	delResp, delBody := doGet("/comics/komga/api/v1/series/ser-c-opm/books?deleted=true")
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("GET deleted series books = %d, body=%s", delResp.StatusCode, delBody)
	}
	var delPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(delBody, &delPage); err != nil {
		t.Fatalf("unmarshal deleted page: %v", err)
	}
	if delPage.TotalElements != 1 || len(delPage.Content) != 1 || delPage.Content[0].ID != "vol-c-miss" || !delPage.Content[0].Deleted || delPage.Content[0].Media.Status != "UNKNOWN" || delPage.Content[0].Media.PagesCount != 0 {
		t.Fatalf("unexpected deleted series books: %+v", delPage.Content)
	}

	// 4. Secondary membership series: Komga returns empty list (consistent with BooksCount=0), while native /api/v1/volumes?series_id=... preserves secondary membership!
	secResp, secBody := doGet("/comics/komga/api/v1/series/ser-c-sec/books?unpaged=true&media_status=READY&deleted=false")
	if secResp.StatusCode != http.StatusOK {
		t.Fatalf("GET secondary series books = %d, body=%s", secResp.StatusCode, secBody)
	}
	var secPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(secBody, &secPage); err != nil {
		t.Fatalf("unmarshal secondary page: %v", err)
	}
	if secPage.TotalElements != 0 || len(secPage.Content) != 0 {
		t.Fatalf("Komga secondary series books leaked %d items: %+v", secPage.TotalElements, secPage.Content)
	}

	natResp, natBody := doGet("/comics/api/v1/volumes?series_id=ser-c-sec")
	if natResp.StatusCode != http.StatusOK {
		t.Fatalf("GET native volumes?series_id=ser-c-sec = %d, body=%s", natResp.StatusCode, natBody)
	}
	var natPage app.VolumePage
	if err := json.Unmarshal(natBody, &natPage); err != nil {
		t.Fatalf("unmarshal native volume page: %v", err)
	}
	if natPage.TotalCount != 1 || len(natPage.Items) != 1 || natPage.Items[0].ID != "vol-c-2" {
		t.Fatalf("native series_id filter lost secondary membership: %+v", natPage)
	}

	// 5. Restricted series returns JSON 404.
	restrResp, _ := doGet("/comics/komga/api/v1/series/ser-c-restr/books?unpaged=true&media_status=READY&deleted=false")
	if restrResp.StatusCode != http.StatusNotFound {
		t.Fatalf("restricted series books = %d, want 404", restrResp.StatusCode)
	}

	// 6. Listing cap: unpaged=true on 205 books returns 200 items, totalElements=205, last=false.
	bigResp, bigBody := doGet("/comics/komga/api/v1/series/ser-c-big/books?unpaged=true&media_status=READY&deleted=false")
	if bigResp.StatusCode != http.StatusOK {
		t.Fatalf("GET big series books = %d, body=%s", bigResp.StatusCode, bigBody)
	}
	var bigPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(bigBody, &bigPage); err != nil {
		t.Fatalf("unmarshal big page: %v", err)
	}
	if len(bigPage.Content) != app.MaxLibraryPageLimit || bigPage.Size != app.MaxLibraryPageLimit || bigPage.TotalElements != bigTotal || bigPage.Last || !bigPage.Pageable.Unpaged {
		t.Fatalf("big series cap mismatch: len=%d size=%d total=%d last=%v unpaged=%v", len(bigPage.Content), bigPage.Size, bigPage.TotalElements, bigPage.Last, bigPage.Pageable.Unpaged)
	}
}

func TestDaemonKomgaOverlappingBasePathCredentialScoping(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Overlapping base path: /komga/api/v1/* resolves to native "openapi", while /komga/komga/api/v1/* resolves to "komga".
	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_BASE_URL=http://localhost:8080/komga",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/komga/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	defer setup.Close()

	daemonSvcs, err := newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	if err := daemonSvcs.pages.Start(ctx); err != nil {
		t.Fatalf("pages.Start: %v", err)
	}
	defer daemonSvcs.pages.Stop()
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
	client := &http.Client{Timeout: 5 * time.Second}

	createTestUserWithPassword(ctx, t, userRepo, "overlapreader", "overlap-pass-123", domain.RoleReaderID)

	// Mint a Komga session via the subpath-mounted Komga route /komga/komga/api/v1/libraries.
	kReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/komga/komga/api/v1/libraries", nil)
	kReq.Header.Set("Authorization", komgaBasicHeader("overlapreader", "overlap-pass-123"))
	kResp, err := client.Do(kReq)
	if err != nil {
		t.Fatalf("komga subpath Basic GET: %v", err)
	}
	_ = kResp.Body.Close()
	if kResp.StatusCode != http.StatusOK {
		t.Fatalf("komga subpath Basic GET = %d, want 200", kResp.StatusCode)
	}
	var komgaCookie *http.Cookie
	for _, c := range kResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			komgaCookie = c
		}
	}
	if komgaCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie on /komga/komga/api/v1/libraries")
	}

	// /komga/api/v1/libraries resolves to native "openapi" — must REJECT both KOMGA-SESSION cookie and X-Auth-Token!
	natCookieReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/komga/api/v1/libraries", nil)
	natCookieReq.AddCookie(komgaCookie)
	natCookieResp, err := client.Do(natCookieReq)
	if err != nil {
		t.Fatalf("overlapping native with komga cookie: %v", err)
	}
	_ = natCookieResp.Body.Close()
	if natCookieResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("overlapping native route accepted KOMGA-SESSION cookie: status %d", natCookieResp.StatusCode)
	}

	natTokReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/komga/api/v1/libraries", nil)
	natTokReq.Header.Set("X-Auth-Token", komgaCookie.Value)
	natTokResp, err := client.Do(natTokReq)
	if err != nil {
		t.Fatalf("overlapping native with X-Auth-Token: %v", err)
	}
	_ = natTokResp.Body.Close()
	if natTokResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("overlapping native route accepted Komga X-Auth-Token: status %d", natTokResp.StatusCode)
	}

	// Meanwhile /komga/komga/api/v1/libraries resolves to "komga" and accepts both cookie and X-Auth-Token.
	kCookieReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/komga/komga/api/v1/libraries", nil)
	kCookieReq.AddCookie(komgaCookie)
	kCookieResp, err := client.Do(kCookieReq)
	if err != nil {
		t.Fatalf("komga subpath with cookie: %v", err)
	}
	_ = kCookieResp.Body.Close()
	if kCookieResp.StatusCode != http.StatusOK {
		t.Fatalf("komga subpath with cookie = %d, want 200", kCookieResp.StatusCode)
	}

	// Native login works on /komga/api/v1/auth/login and native CSRF remains enforced on native mutations.
	loginReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/komga/api/v1/auth/login", strings.NewReader(`{"username":"overlapreader","password":"overlap-pass-123"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	loginResp, err := client.Do(loginReq)
	if err != nil {
		t.Fatalf("overlapping native login: %v", err)
	}
	_ = loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("overlapping native login = %d, want 200", loginResp.StatusCode)
	}
	var nativeCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == app.NativeSessionCookieName {
			nativeCookie = c
		}
	}
	if nativeCookie == nil {
		t.Fatal("expected native session cookie from /komga/api/v1/auth/login")
	}
	mutReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/komga/api/v1/libraries", strings.NewReader(`{}`))
	mutReq.Header.Set("Content-Type", "application/json")
	mutReq.AddCookie(nativeCookie)
	mutResp, err := client.Do(mutReq)
	if err != nil {
		t.Fatalf("overlapping native mutation without CSRF: %v", err)
	}
	_ = mutResp.Body.Close()
	if mutResp.StatusCode != http.StatusForbidden {
		t.Fatalf("overlapping native mutation without CSRF = %d, want 403", mutResp.StatusCode)
	}
}

func makeSolidJPEG(t *testing.T, w, h int, c color.RGBA) []byte {
	t.Helper()
	img := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func makeSolidPNG(t *testing.T, w, h int, c color.RGBA) []byte {
	t.Helper()
	img := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buf.Bytes()
}

func writeCustomCBZ(t *testing.T, path string, entries []struct {
	name string
	data []byte
}) (int64, string) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		w, err := zw.Create(e.name)
		if err != nil {
			t.Fatalf("zip create %s: %v", e.name, err)
		}
		if _, err := w.Write(e.data); err != nil {
			t.Fatalf("zip write %s: %v", e.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write cbz %s: %v", path, err)
	}
	digest, err := scanner.PartialFingerprint(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("PartialFingerprint: %v", err)
	}
	return int64(buf.Len()), digest
}

func TestDaemonKomgaBookPagesAndDelivery(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	allowedP1 := makeSolidJPEG(t, 12, 18, color.RGBA{R: 220, G: 20, B: 20, A: 255})
	allowedP2 := makeSolidPNG(t, 16, 24, color.RGBA{R: 20, G: 200, B: 40, A: 255})
	// JXL codestream signature stub (cannot be decoded by pure-Go Tier 1).
	allowedP3JXL := []byte{0xFF, 0x0A, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C}
	// Misnamed PNG stored with .jpg extension to verify sniffing keeps Content-Type truthful while streaming exact bytes.
	allowedP10Misnamed := makeSolidPNG(t, 10, 14, color.RGBA{R: 20, G: 40, B: 220, A: 255})

	allowedCBZPath := filepath.Join(rootDir, "allowed.cbz")
	allowedSize, allowedDigest := writeCustomCBZ(t, allowedCBZPath, []struct {
		name string
		data []byte
	}{
		{"ComicInfo.xml", []byte("<ComicInfo><Series>Page Test</Series></ComicInfo>")},
		{"__MACOSX/._junk.jpg", []byte("junk")},
		{".hidden.png", []byte("hidden")},
		{"page10.jpg", allowedP10Misnamed},
		{"page2.png", allowedP2},
		{"page3.jxl", allowedP3JXL},
		{"page1.jpg", allowedP1},
	})

	restrCBZPath := filepath.Join(rootDir, "restricted.cbz")
	restrP1 := makeSolidJPEG(t, 8, 8, color.RGBA{R: 0, G: 0, B: 0, A: 255})
	restrSize, restrDigest := writeCustomCBZ(t, restrCBZPath, []struct {
		name string
		data []byte
	}{
		{"001.jpg", restrP1},
	})
	raCBZPath := filepath.Join(rootDir, "restricted-only.cbz")
	raSize, raDigest := writeCustomCBZ(t, raCBZPath, []struct {
		name string
		data []byte
	}{
		{"001.jpg", restrP1},
	})
	secCBZPath := filepath.Join(rootDir, "secret-series.cbz")
	secSize, secDigest := writeCustomCBZ(t, secCBZPath, []struct {
		name string
		data []byte
	}{
		{"001.jpg", restrP1},
	})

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
	if err := daemonSvcs.pages.Start(ctx); err != nil {
		t.Fatalf("pages.Start: %v", err)
	}
	defer daemonSvcs.pages.Stop()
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
	client := &http.Client{Timeout: 5 * time.Second}

	reader := createTestUserWithPassword(ctx, t, userRepo, "pagereader", "page-pass-123", domain.RoleReaderID)
	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-p1', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-p1', 'lib-p1', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, rootDir)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-p-18', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-p-18', 'RESTRICT')`, reader.ID)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-p-ok', 'lib-p1', 'Page Series', 'Page Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-p-restr', 'lib-p1', 'Secret Page Series', 'Secret Page Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-p-18', 'SERIES', 'ser-p-restr')`)

	// vol-p-multi has preferred_asset_id pointing to the older RESTRICTED asset -> detail, manifest, and page bytes must ALL select allowed.cbz!
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-p-multi', 'lib-p1', 'VOLUME', 1, 'Multi Variant', 4, $1, $1),
		('vol-p-ra', 'lib-p1', 'VOLUME', 2, 'Restricted Only', 1, $1, $1),
		('vol-p-miss', 'lib-p1', 'VOLUME', 3, 'Missing', 0, $1, $1),
		('vol-p-sec', 'lib-p1', 'VOLUME', 1, 'Secret Vol', 1, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-p-ok', 'vol-p-multi', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-p-ok', 'vol-p-ra', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-p-ok', 'vol-p-miss', true, 'VOLUME', 3, 'RESOLVER'),
		('ser-p-restr', 'vol-p-sec', true, 'VOLUME', 1, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-p-restr', 'vol-p-multi', 'root-p1', convert_to('restricted.cbz', 'UTF8'), 'restricted.cbz', 'restricted.cbz', $1, $2, 'CBZ', 1, $3, $3),
		('ast-p-ok', 'vol-p-multi', 'root-p1', convert_to('allowed.cbz', 'UTF8'), 'allowed.cbz', 'allowed.cbz', $4, $2, 'CBZ', 4, $2, $2),
		('ast-p-ra', 'vol-p-ra', 'root-p1', convert_to('restricted-only.cbz', 'UTF8'), 'restricted-only.cbz', 'restricted-only.cbz', $5, $2, 'CBZ', 1, $2, $2),
		('ast-p-sec', 'vol-p-sec', 'root-p1', convert_to('secret-series.cbz', 'UTF8'), 'secret-series.cbz', 'secret-series.cbz', $6, $2, 'CBZ', 1, $2, $2)`,
		restrSize, now, now.Add(-time.Hour), allowedSize, raSize, secSize)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-p-restr' WHERE id = 'vol-p-multi'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-p-restr', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $5),
		('ast-p-ok', 'XXH3_64_PARTIAL', $2, true, 'SCAN', $5),
		('ast-p-ra', 'XXH3_64_PARTIAL', $3, true, 'SCAN', $5),
		('ast-p-sec', 'XXH3_64_PARTIAL', $4, true, 'SCAN', $5)`,
		restrDigest, allowedDigest, raDigest, secDigest, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-p-18', 'ASSET', 'ast-p-restr'),
		('lbl-p-18', 'ASSET', 'ast-p-ra')`)

	// Seed an existing progress row to verify page reads never alter progress or emit events.
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, completed, total_progression, locator, source, updated_at) VALUES ($1, 'vol-p-multi', false, 0.25, '{"type":"page","asset_id":"ast-p-ok","page":1,"page_count":4}'::jsonb, 'komga', $2)`, reader.ID, now)

	authHdr := komgaBasicHeader("pagereader", "page-pass-123")
	doReq := func(method, path string, headers map[string]string) (*http.Response, []byte) {
		t.Helper()
		req, _ := http.NewRequest(method, ts.URL+path, nil)
		req.Header.Set("Authorization", authHdr)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, body
	}

	// 1. Book detail selects allowed.cbz (4 pages, allowedSize, name "allowed").
	detailResp, detailBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi", nil)
	if detailResp.StatusCode != http.StatusOK {
		t.Fatalf("GET book detail = %d, body=%s", detailResp.StatusCode, detailBody)
	}
	var book komga.BookDto
	if err := json.Unmarshal(detailBody, &book); err != nil {
		t.Fatalf("unmarshal book detail: %v", err)
	}
	if book.Media.PagesCount != 4 || book.SizeBytes != allowedSize || book.Name != "allowed" {
		t.Fatalf("book detail selected wrong asset: pages=%d size=%d name=%q (want 4, %d, allowed)", book.Media.PagesCount, book.SizeBytes, book.Name, allowedSize)
	}

	// 2. Accept: image/* on manifest returns 406.
	accResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages", map[string]string{"Accept": "image/*"})
	if accResp.StatusCode != http.StatusNotAcceptable {
		t.Fatalf("manifest Accept: image/* = %d, want 406", accResp.StatusCode)
	}

	// 3. Manifest selects allowed.cbz, excludes ComicInfo/hidden/__MACOSX, and keeps natural order (page1, page2, page3, page10).
	manResp, manBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages", nil)
	if manResp.StatusCode != http.StatusOK {
		t.Fatalf("GET pages manifest = %d, body=%s", manResp.StatusCode, manBody)
	}
	var manifest []komga.PageDto
	if err := json.Unmarshal(manBody, &manifest); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if len(manifest) != 4 {
		t.Fatalf("manifest len = %d, want 4 (%+v)", len(manifest), manifest)
	}
	wantNames := []string{"page1.jpg", "page2.png", "page3.jxl", "page10.jpg"}
	// page10.jpg holds PNG bytes; shared sniffing guarantees manifest and image response both advertise image/png.
	wantTypes := []string{"image/jpeg", "image/png", "image/jxl", "image/png"}
	for i := range wantNames {
		if manifest[i].Number != i+1 || manifest[i].FileName != wantNames[i] || manifest[i].MediaType != wantTypes[i] {
			t.Errorf("manifest[%d] = %+v, want number=%d fileName=%q mediaType=%q", i, manifest[i], i+1, wantNames[i], wantTypes[i])
		}
	}
	if manifest[3].Width == nil || *manifest[3].Width != 10 || manifest[3].Height == nil || *manifest[3].Height != 14 {
		t.Errorf("page 4 (misnamed PNG) dims = (%v, %v), want (10, 14)", manifest[3].Width, manifest[3].Height)
	}
	if manifest[0].Width == nil || *manifest[0].Width != 12 || manifest[0].Height == nil || *manifest[0].Height != 18 {
		t.Errorf("page 1 dims = (%v, %v), want (12, 18)", manifest[0].Width, manifest[0].Height)
	}
	if manifest[2].Width != nil || manifest[2].Height != nil {
		t.Errorf("page 3 (jxl) dims = (%v, %v), want (nil, nil)", manifest[2].Width, manifest[2].Height)
	}

	// 4. First page (JPEG) streamed bit-for-bit identically, and If-None-Match returns 304.
	p1Resp, p1Body := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/1", nil)
	if p1Resp.StatusCode != http.StatusOK || p1Resp.Header.Get("Content-Type") != "image/jpeg" ||
		p1Resp.Header.Get("X-Page-Width") != "12" || p1Resp.Header.Get("X-Page-Height") != "18" ||
		sha256.Sum256(p1Body) != sha256.Sum256(allowedP1) {
		t.Fatalf("page 1 mismatch: code=%d ct=%q hdr=%v len=%d", p1Resp.StatusCode, p1Resp.Header.Get("Content-Type"), p1Resp.Header, len(p1Body))
	}
	p1ETag := p1Resp.Header.Get("ETag")
	p1NotMod, p1NotModBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/1", map[string]string{"If-None-Match": p1ETag})
	if p1NotMod.StatusCode != http.StatusNotModified || len(p1NotModBody) != 0 {
		t.Fatalf("page 1 If-None-Match = (%d, %d bytes), want (304, 0)", p1NotMod.StatusCode, len(p1NotModBody))
	}

	// 5. Last page (misnamed PNG stored as page10.jpg) streamed bit-for-bit identically with sniffed Content-Type: image/png.
	pLastResp, pLastBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/4", nil)
	if pLastResp.StatusCode != http.StatusOK || pLastResp.Header.Get("Content-Type") != "image/png" ||
		sha256.Sum256(pLastBody) != sha256.Sum256(allowedP10Misnamed) {
		t.Fatalf("page 4 (last) mismatch: code=%d ct=%q len=%d", pLastResp.StatusCode, pLastResp.Header.Get("Content-Type"), len(pLastBody))
	}

	// 6. ?convert=png on JPEG returns decodable PNG; on PNG streams original bytes verbatim; on JXL returns 415; JXL without convert streams raw bytes.
	convResp, convBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/1?convert=png", nil)
	if convResp.StatusCode != http.StatusOK || convResp.Header.Get("Content-Type") != "image/png" {
		t.Fatalf("convert=png JPEG = (%d, %q)", convResp.StatusCode, convResp.Header.Get("Content-Type"))
	}
	if _, err := png.Decode(bytes.NewReader(convBody)); err != nil {
		t.Fatalf("converted PNG failed to decode: %v", err)
	}

	p2ConvResp, p2ConvBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/2?convert=png", nil)
	if p2ConvResp.StatusCode != http.StatusOK || p2ConvResp.Header.Get("Content-Type") != "image/png" ||
		sha256.Sum256(p2ConvBody) != sha256.Sum256(allowedP2) {
		t.Fatalf("convert=png on PNG should stream verbatim: code=%d ct=%q", p2ConvResp.StatusCode, p2ConvResp.Header.Get("Content-Type"))
	}

	p3RawResp, p3RawBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/3", nil)
	if p3RawResp.StatusCode != http.StatusOK || p3RawResp.Header.Get("Content-Type") != "image/jxl" || !bytes.Equal(p3RawBody, allowedP3JXL) {
		t.Fatalf("page 3 raw JXL mismatch: code=%d ct=%q", p3RawResp.StatusCode, p3RawResp.Header.Get("Content-Type"))
	}

	p3ConvResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/3?convert=png", nil)
	if p3ConvResp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("page 3 JXL convert=png = %d, want 415", p3ConvResp.StatusCode)
	}
	p3ConvCondResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/3?convert=png", map[string]string{"If-None-Match": "*"})
	if p3ConvCondResp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("page 3 JXL convert=png with If-None-Match:* = %d, want 415", p3ConvCondResp.StatusCode)
	}

	// 7. Out-of-range and bad page numbers.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/comics/komga/api/v1/books/vol-p-multi/pages/0", http.StatusNotFound},
		{"/comics/komga/api/v1/books/vol-p-multi/pages/5", http.StatusNotFound},
		{"/comics/komga/api/v1/books/vol-p-multi/pages/abc", http.StatusBadRequest},
	} {
		r, _ := doReq(http.MethodGet, tc.path, nil)
		if r.StatusCode != tc.want {
			t.Errorf("GET %s = %d, want %d", tc.path, r.StatusCode, tc.want)
		}
	}

	// 8. Restricted-only, restricted-series, and truly missing books return 404 without creating jobs.
	for _, bid := range []string{"vol-p-ra", "vol-p-sec", "vol-p-miss", "vol-does-not-exist"} {
		rm, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/"+bid+"/pages", nil)
		if rm.StatusCode != http.StatusNotFound {
			t.Errorf("manifest %s = %d, want 404", bid, rm.StatusCode)
		}
		rp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/"+bid+"/pages/1", nil)
		if rp.StatusCode != http.StatusNotFound {
			t.Errorf("page 1 %s = %d, want 404", bid, rp.StatusCode)
		}
	}
	var jobCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM jobs`).Scan(&jobCount); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if jobCount != 0 {
		t.Fatalf("expected 0 jobs created by page reads, got %d", jobCount)
	}

	// 9. Progress and outbox events remain untouched by all page reads.
	var progCompleted bool
	var progVal float64
	var progPage int
	if err := db.QueryRow(ctx, `SELECT completed, total_progression, (locator->>'page')::int FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-p-multi'`, reader.ID).Scan(&progCompleted, &progVal, &progPage); err != nil {
		t.Fatalf("check reading_progress: %v", err)
	}
	if progCompleted || progVal != 0.25 || progPage != 1 {
		t.Fatalf("page reads mutated reading_progress: completed=%v prog=%v page=%d", progCompleted, progVal, progPage)
	}
	var eventCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events`).Scan(&eventCount); err != nil {
		t.Fatalf("count domain_events: %v", err)
	}
	if eventCount != 0 {
		t.Fatalf("expected 0 domain_events from page reads, got %d", eventCount)
	}

	// 10. Offline root returns 503 Service Unavailable.
	mustExec(`UPDATE library_roots SET state = 'OFFLINE' WHERE id = 'root-p1'`)
	offResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-p-multi/pages/1", nil)
	if offResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("offline root page 1 = %d, want 503", offResp.StatusCode)
	}
}
