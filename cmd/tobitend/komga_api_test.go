package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"fmt"
	stdimage "image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-opm-1', 'XXH3_64_PARTIAL', '0000000000001001', true, 'SCAN', $1),
		('ast-opm-2', 'XXH3_64_PARTIAL', '0000000000001002', true, 'SCAN', $1),
		('ast-opm-ra', 'XXH3_64_PARTIAL', '0000000000001003', true, 'SCAN', $1),
		('ast-sec-1', 'XXH3_64_PARTIAL', '0000000000001004', true, 'SCAN', $1),
		('ast-oneshot', 'XXH3_64_PARTIAL', '0000000000001005', true, 'SCAN', $1)`, now)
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
	if serPage.TotalElements != 3 || len(serPage.Content) != 3 || serPage.Content[0].ID != "ser-opm" || serPage.Content[1].ID != "ser-sec-vis" || serPage.Content[2].ID != "vol-oneshot" {
		t.Fatalf("unexpected visible series: %+v", serPage)
	}
	if serPage.Content[0].BooksCount != 2 || serPage.Content[0].BooksUnreadCount != 2 {
		t.Fatalf("expected ser-opm BooksCount=2 (excluding missing and restricted-asset volumes), got %+v", serPage.Content[0])
	}
	if serPage.Content[1].BooksCount != 0 || serPage.Content[1].BooksUnreadCount != 0 {
		t.Fatalf("expected ser-sec-vis BooksCount=0 (secondary membership excluded), got %+v", serPage.Content[1])
	}
	if !serPage.Content[2].Oneshot || serPage.Content[2].BooksCount != 1 || serPage.Content[2].BooksUnreadCount != 1 {
		t.Fatalf("expected vol-oneshot oneshot projection with BooksCount=1 Unread=1, got %+v", serPage.Content[2])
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
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-c-1', 'XXH3_64_PARTIAL', '0000000000002001', true, 'SCAN', $1),
		('ast-c-2-restr', 'XXH3_64_PARTIAL', '0000000000002002', true, 'SCAN', $2),
		('ast-c-2-ok', 'XXH3_64_PARTIAL', '0000000000002003', true, 'SCAN', $1),
		('ast-c-4', 'XXH3_64_PARTIAL', '0000000000002004', true, 'SCAN', $1),
		('ast-c-ra', 'XXH3_64_PARTIAL', '0000000000002005', true, 'SCAN', $1)`, now, now.Add(-time.Hour))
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
		mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`, aid, fmt.Sprintf("%016x", i), now)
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

func TestDaemonKomgaTachiyomiWatermarkProgress(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	sampleImg := makeSolidJPEG(t, 8, 12, color.RGBA{R: 180, G: 30, B: 30, A: 255})
	type cbzMeta struct {
		size   int64
		digest string
	}
	assets := make(map[string]cbzMeta)
	makeCBZ := func(name string) {
		t.Helper()
		sz, dig := writeCustomCBZ(t, filepath.Join(rootDir, name), []struct {
			name string
			data []byte
		}{
			{"001.jpg", sampleImg},
			{"002.jpg", sampleImg},
			{"003.jpg", sampleImg},
		})
		assets[name] = cbzMeta{size: sz, digest: dig}
	}
	for i := 1; i <= 8; i++ {
		makeCBZ(fmt.Sprintf("v%02d.cbz", i))
	}
	makeCBZ("vol-restr.cbz")
	makeCBZ("asset-restr.cbz")
	makeCBZ("sec-series.cbz")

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

	reader := createTestUserWithPassword(ctx, t, userRepo, "wmreader", "wm-pass-123", domain.RoleReaderID)
	other := createTestUserWithPassword(ctx, t, userRepo, "wmother", "other-pass-123", domain.RoleReaderID)
	restricted := createTestUserWithPassword(ctx, t, userRepo, "wmkid", "kid-pass-123", domain.RoleRestrictedReaderID)
	readOnlyPAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeRead})
	progWritePAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeProgressWrite})

	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-wm', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-wm', 'lib-wm', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, rootDir)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-wm-all', 'all-ages', 'SERVER'), ('lbl-wm-18', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-wm-18', 'RESTRICT')`, reader.ID)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-wm-all', 'ALLOW'), ($1, 'lbl-wm-18', 'RESTRICT')`, restricted.ID)

	// Custom role lacking progress:write.
	mustExec(`INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ('role-wm-ro', 'WMReadOnly', false, false)`)
	mustExec(`INSERT INTO role_permissions (role_id, permission) VALUES ('role-wm-ro', 'library:read')`)
	noWriteUser := createTestUserWithPassword(ctx, t, userRepo, "wmnowrite", "nowrite-pass-123", "role-wm-ro")
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-wm-18', 'RESTRICT')`, noWriteUser.ID)

	// Series: volume-only 8 volumes + restricted vol (pos 2.5) + asset-restricted-only (pos 3.5) + missing (pos 99).
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-wm', 'lib-wm', 'Watermark Manga', 'Watermark Manga', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-wm-sec', 'lib-wm', 'Secret WM', 'Secret WM', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-wm-all', 'SERIES', 'ser-wm'),
		('lbl-wm-18', 'SERIES', 'ser-wm-sec')`)

	for i := 1; i <= 8; i++ {
		vid := fmt.Sprintf("vol-wm-%02d", i)
		aid := fmt.Sprintf("ast-wm-%02d", i)
		fname := fmt.Sprintf("v%02d.cbz", i)
		m := assets[fname]
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, 'lib-wm', 'VOLUME', $2, $3, 3, $4, $4)`, vid, i, fmt.Sprintf("Volume %d", i), now)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-wm', $1, true, 'VOLUME', $2, 'RESOLVER')`, vid, i)
		mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-wm', convert_to($3, 'UTF8'), $3, lower($3), $4, $5, 'CBZ', 3, $5, $5)`, aid, vid, fname, m.size, now)
		mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`, aid, m.digest, now)
	}
	// Secondary membership from ser-wm-sec pointing into ser-wm at pos 0.5 must be ignored.
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-wm-vr', 'lib-wm', 'VOLUME', 2.5, 'Vol Restricted', 3, $1, $1),
		('vol-wm-ar', 'lib-wm', 'VOLUME', 3.5, 'Asset Restricted', 3, $1, $1),
		('vol-wm-miss', 'lib-wm', 'VOLUME', 99, 'Missing', 0, $1, $1),
		('vol-wm-sec', 'lib-wm', 'VOLUME', 1, 'Secret Vol', 3, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-wm', 'vol-wm-vr', true, 'VOLUME', 2.5, 'RESOLVER'),
		('ser-wm', 'vol-wm-ar', true, 'VOLUME', 3.5, 'RESOLVER'),
		('ser-wm', 'vol-wm-miss', true, 'VOLUME', 99, 'RESOLVER'),
		('ser-wm-sec', 'vol-wm-sec', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-wm', 'vol-wm-sec', false, 'VOLUME', 0.5, 'MANUAL')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-wm-vr', 'vol-wm-vr', 'root-wm', convert_to('vol-restr.cbz', 'UTF8'), 'vol-restr.cbz', 'vol-restr.cbz', $1, $4, 'CBZ', 3, $4, $4),
		('ast-wm-ar', 'vol-wm-ar', 'root-wm', convert_to('asset-restr.cbz', 'UTF8'), 'asset-restr.cbz', 'asset-restr.cbz', $2, $4, 'CBZ', 3, $4, $4),
		('ast-wm-sec', 'vol-wm-sec', 'root-wm', convert_to('sec-series.cbz', 'UTF8'), 'sec-series.cbz', 'sec-series.cbz', $3, $4, 'CBZ', 3, $4, $4)`,
		assets["vol-restr.cbz"].size, assets["asset-restr.cbz"].size, assets["sec-series.cbz"].size, now)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-wm-vr', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $4),
		('ast-wm-ar', 'XXH3_64_PARTIAL', $2, true, 'SCAN', $4),
		('ast-wm-sec', 'XXH3_64_PARTIAL', $3, true, 'SCAN', $4)`,
		assets["vol-restr.cbz"].digest, assets["asset-restr.cbz"].digest, assets["sec-series.cbz"].digest, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-wm-18', 'VOLUME', 'vol-wm-vr'),
		('lbl-wm-18', 'ASSET', 'ast-wm-ar')`)

	// Seed pre-existing in-progress locator for reader on vol-wm-02 (page 1) and vol-wm-06 (page 2),
	// plus another reader's progress on vol-wm-01.
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at) VALUES
		($1, 'vol-wm-02', $3::jsonb, 0.33, 'KOMGA', false, $2),
		($1, 'vol-wm-06', $4::jsonb, 0.67, 'KOMGA', false, $2),
		($5, 'vol-wm-01', $6::jsonb, 0.33, 'KOMGA', false, $2)`,
		reader.ID, now,
		fmt.Sprintf(`{"type":"page","page":1,"page_count":3,"asset_id":"ast-wm-02","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"%s"}}`, assets["v02.cbz"].digest),
		fmt.Sprintf(`{"type":"page","page":2,"page_count":3,"asset_id":"ast-wm-06","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"%s"}}`, assets["v06.cbz"].digest),
		other.ID,
		fmt.Sprintf(`{"type":"page","page":1,"page_count":3,"asset_id":"ast-wm-01","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"%s"}}`, assets["v01.cbz"].digest),
	)

	// 1. Unauthenticated GET & PUT -> 401 Basic.
	for _, m := range []string{http.MethodGet, http.MethodPut} {
		req, _ := http.NewRequest(m, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("unauth %s: %v", m, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Basic") {
			t.Fatalf("unauth %s = (%d, %q), want 401 Basic", m, resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
		}
	}

	// 2. Basic login mints KOMGA-SESSION cookie; fetch-only reads leave server progress unchanged.
	loginReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/series/ser-wm/books?unpaged=true&media_status=READY&deleted=false", nil)
	loginReq.Header.Set("Authorization", komgaBasicHeader("wmreader", "wm-pass-123"))
	loginResp, err := client.Do(loginReq)
	if err != nil {
		t.Fatalf("Basic GET books: %v", err)
	}
	_ = loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("Basic GET books = %d, want 200", loginResp.StatusCode)
	}
	var sessCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie")
	}

	// Fetch-only reader reads manifest and page 1 using cookie; no progress write.
	for _, p := range []string{"/comics/komga/api/v1/books/vol-wm-01/pages", "/comics/komga/api/v1/books/vol-wm-01/pages/1"} {
		r, _ := http.NewRequest(http.MethodGet, ts.URL+p, nil)
		r.AddCookie(sessCookie)
		resp, err := client.Do(r)
		if err != nil {
			t.Fatalf("fetch-only %s: %v", p, err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("fetch-only %s = %d, want 200", p, resp.StatusCode)
		}
	}

	getSummary := func(cookie *http.Cookie, headers map[string]string, seriesID string) (*http.Response, komga.TachiyomiReadProgressV2Dto) {
		t.Helper()
		r, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v2/series/"+seriesID+"/read-progress/tachiyomi", nil)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Fatalf("GET tachiyomi %s: %v", seriesID, err)
		}
		defer func() { _ = resp.Body.Close() }()
		var dto komga.TachiyomiReadProgressV2Dto
		if resp.StatusCode == http.StatusOK {
			if err := json.NewDecoder(resp.Body).Decode(&dto); err != nil {
				t.Fatalf("decode tachiyomi dto: %v", err)
			}
		}
		return resp, dto
	}

	resp0, sum0 := getSummary(sessCookie, nil, "ser-wm")
	if resp0.StatusCode != http.StatusOK {
		t.Fatalf("GET initial summary = %d", resp0.StatusCode)
	}
	if sum0.BooksCount != 8 || sum0.BooksReadCount != 0 || sum0.BooksInProgressCount != 2 || sum0.BooksUnreadCount != 6 || sum0.LastReadContinuousNumberSort != 0 || sum0.MaxNumberSort != 8 {
		t.Fatalf("unexpected initial summary: %+v", sum0)
	}

	// 3. Unauthorized writers: invalid Basic + valid cookie -> 401; read-only PAT (X-API-Key & Basic cookie) -> 403; no-write role -> 403.
	badBasic, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	badBasic.Header.Set("Authorization", komgaBasicHeader("wmreader", "wrong"))
	badBasic.AddCookie(sessCookie)
	badResp, _ := client.Do(badBasic)
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid Basic with cookie PUT = %d, want 401", badResp.StatusCode)
	}

	roKeyReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	roKeyReq.Header.Set("X-API-Key", readOnlyPAT)
	roKeyResp, _ := client.Do(roKeyReq)
	_ = roKeyResp.Body.Close()
	if roKeyResp.StatusCode != http.StatusForbidden {
		t.Fatalf("read-only PAT X-API-Key PUT = %d, want 403", roKeyResp.StatusCode)
	}

	roBasicLogin, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", nil)
	roBasicLogin.Header.Set("Authorization", komgaBasicHeader("wmreader", readOnlyPAT))
	roBasicResp, _ := client.Do(roBasicLogin)
	_ = roBasicResp.Body.Close()
	if roBasicResp.StatusCode != http.StatusOK {
		t.Fatalf("read-only PAT Basic GET = %d, want 200", roBasicResp.StatusCode)
	}
	var roCookie *http.Cookie
	for _, c := range roBasicResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			roCookie = c
		}
	}
	if roCookie == nil {
		t.Fatal("expected read-only PAT KOMGA-SESSION cookie")
	}
	roCookiePut, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	roCookiePut.AddCookie(roCookie)
	roCookieResp, _ := client.Do(roCookiePut)
	_ = roCookieResp.Body.Close()
	if roCookieResp.StatusCode != http.StatusForbidden {
		t.Fatalf("read-only PAT session PUT = %d, want 403", roCookieResp.StatusCode)
	}

	nwReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	nwReq.Header.Set("Authorization", komgaBasicHeader("wmnowrite", "nowrite-pass-123"))
	nwResp, _ := client.Do(nwReq)
	_ = nwResp.Body.Close()
	if nwResp.StatusCode != http.StatusForbidden {
		t.Fatalf("no-write role PUT = %d, want 403", nwResp.StatusCode)
	}

	// Restricted series returns 404 on GET and PUT.
	secGet, _ := getSummary(sessCookie, nil, "ser-wm-sec")
	if secGet.StatusCode != http.StatusNotFound {
		t.Fatalf("GET restricted series = %d, want 404", secGet.StatusCode)
	}
	secPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm-sec/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":1}`))
	secPut.AddCookie(sessCookie)
	secPutResp, _ := client.Do(secPut)
	_ = secPutResp.Body.Close()
	if secPutResp.StatusCode != http.StatusNotFound {
		t.Fatalf("PUT restricted series = %d, want 404", secPutResp.StatusCode)
	}

	// Cross-site PUT rejected with 403.
	csPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	csPut.AddCookie(sessCookie)
	csPut.Header.Set("Origin", "https://attacker.example")
	csPut.Header.Set("Sec-Fetch-Site", "cross-site")
	csResp, _ := client.Do(csPut)
	_ = csResp.Body.Close()
	if csResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-site PUT = %d, want 403", csResp.StatusCode)
	}

	// 4. Cookie-only watermark 5 completes volumes 1..5 in one tx (matching Mihon), emits 5 events.
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	putReq.AddCookie(sessCookie)
	putReq.Header.Set("Content-Type", "application/json")
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("PUT watermark 5: %v", err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT watermark 5 = %d, want 204", putResp.StatusCode)
	}

	resp5, sum5 := getSummary(sessCookie, nil, "ser-wm")
	if resp5.StatusCode != http.StatusOK {
		t.Fatalf("GET summary after watermark 5 = %d", resp5.StatusCode)
	}
	if sum5.BooksCount != 8 || sum5.BooksReadCount != 5 || sum5.BooksInProgressCount != 1 || sum5.BooksUnreadCount != 2 || sum5.LastReadContinuousNumberSort != 5 || sum5.MaxNumberSort != 8 {
		t.Fatalf("unexpected summary after watermark 5: %+v", sum5)
	}

	// Verify GET /komga/api/v1/series/{id} agrees on counts.
	serDetailReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/comics/komga/api/v1/series/ser-wm", nil)
	serDetailReq.AddCookie(sessCookie)
	serDetailResp, _ := client.Do(serDetailReq)
	var serDTO komga.SeriesDto
	_ = json.NewDecoder(serDetailResp.Body).Decode(&serDTO)
	_ = serDetailResp.Body.Close()
	if serDTO.BooksCount != 8 || serDTO.BooksReadCount != 5 || serDTO.BooksInProgressCount != 1 || serDTO.BooksUnreadCount != 2 {
		t.Fatalf("GET /series counts disagree: %+v", serDTO)
	}

	// Verify DB rows: 1..5 completed, vol-wm-02 preserved page 1 & fraction 0.33 with matching event payload,
	// vol-wm-01 completed at last page 2 & fraction 1.0 with matching event payload,
	// vol-wm-06 untouched (incomplete page 2), other user untouched, restricted/missing untouched.
	var v2Page, v2PageCount int
	var v2Asset, v2Digest string
	var v2Prog float64
	var v2Done bool
	var v2UpdatedAt time.Time
	if err := db.QueryRow(ctx, `SELECT completed, total_progression, locator->>'asset_id', locator->'asset_digest'->>'value', (locator->>'page')::int, (locator->>'page_count')::int, updated_at FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-wm-02'`, reader.ID).Scan(&v2Done, &v2Prog, &v2Asset, &v2Digest, &v2Page, &v2PageCount, &v2UpdatedAt); err != nil {
		t.Fatalf("query vol-wm-02: %v", err)
	}
	if !v2Done || v2Page != 1 || v2PageCount != 3 || v2Asset != "ast-wm-02" || v2Digest != assets["v02.cbz"].digest || v2Prog < 0.329 || v2Prog > 0.331 {
		t.Fatalf("vol-wm-02 = (done=%v prog=%f asset=%s digest=%s page=%d/%d), want (true ~0.33 ast-wm-02 %s 1/3)", v2Done, v2Prog, v2Asset, v2Digest, v2Page, v2PageCount, assets["v02.cbz"].digest)
	}
	var v2EventRaw []byte
	if err := db.QueryRow(ctx, `SELECT payload FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-wm-02'`).Scan(&v2EventRaw); err != nil {
		t.Fatalf("query vol-wm-02 event: %v", err)
	}
	var v2Event domain.ProgressUpdatedPayloadV1
	if err := json.Unmarshal(v2EventRaw, &v2Event); err != nil {
		t.Fatalf("unmarshal vol-wm-02 event: %v", err)
	}
	if !v2Event.Completed || v2Event.UserID != reader.ID || v2Event.VolumeID != "vol-wm-02" || v2Event.TotalProgression < 0.329 || v2Event.TotalProgression > 0.331 || v2Event.Locator.Page == nil || *v2Event.Locator.Page != 1 || v2Event.Locator.AssetID != "ast-wm-02" {
		t.Fatalf("vol-wm-02 event payload mismatch: %+v", v2Event)
	}
	var v1EventRaw []byte
	if err := db.QueryRow(ctx, `SELECT payload FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-wm-01'`).Scan(&v1EventRaw); err != nil {
		t.Fatalf("query vol-wm-01 event: %v", err)
	}
	var v1Event domain.ProgressUpdatedPayloadV1
	if err := json.Unmarshal(v1EventRaw, &v1Event); err != nil {
		t.Fatalf("unmarshal vol-wm-01 event: %v", err)
	}
	if !v1Event.Completed || v1Event.TotalProgression != 1.0 || v1Event.Locator.Page == nil || *v1Event.Locator.Page != 2 || v1Event.Locator.AssetID != "ast-wm-01" {
		t.Fatalf("vol-wm-01 event payload mismatch: %+v", v1Event)
	}
	var v6Done bool
	var v6Page int
	if err := db.QueryRow(ctx, `SELECT completed, (locator->>'page')::int FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-wm-06'`, reader.ID).Scan(&v6Done, &v6Page); err != nil {
		t.Fatalf("query vol-wm-06: %v", err)
	}
	if v6Done || v6Page != 2 {
		t.Fatalf("vol-wm-06 mutated: (done=%v, page=%d), want (false, 2)", v6Done, v6Page)
	}
	var otherDone bool
	var otherPage int
	if err := db.QueryRow(ctx, `SELECT completed, (locator->>'page')::int FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-wm-01'`, other.ID).Scan(&otherDone, &otherPage); err != nil {
		t.Fatalf("query other user: %v", err)
	}
	if otherDone || otherPage != 1 {
		t.Fatalf("other reader mutated: (done=%v, page=%d), want (false, 1)", otherDone, otherPage)
	}
	var exclCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id IN ('vol-wm-vr', 'vol-wm-ar', 'vol-wm-miss', 'vol-wm-sec', 'vol-wm-07', 'vol-wm-08')`).Scan(&exclCount); err != nil {
		t.Fatalf("count excluded rows: %v", err)
	}
	if exclCount != 0 {
		t.Fatalf("excluded/later volumes received progress rows: %d", exclCount)
	}
	var evCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evCount); err != nil {
		t.Fatalf("count progress.updated: %v", err)
	}
	if evCount != 5 {
		t.Fatalf("progress.updated events = %d, want 5", evCount)
	}

	// 5. Idempotent retry of watermark 5 emits 0 new events and leaves updated_at unchanged.
	retryReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	retryReq.AddCookie(sessCookie)
	retryResp, _ := client.Do(retryReq)
	_ = retryResp.Body.Close()
	if retryResp.StatusCode != http.StatusNoContent {
		t.Fatalf("retry PUT = %d, want 204", retryResp.StatusCode)
	}
	var v2UpdatedAfter time.Time
	_ = db.QueryRow(ctx, `SELECT updated_at FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-wm-02'`, reader.ID).Scan(&v2UpdatedAfter)
	if !v2UpdatedAfter.Equal(v2UpdatedAt) {
		t.Fatalf("retry changed vol-wm-02 updated_at from %v to %v", v2UpdatedAt, v2UpdatedAfter)
	}
	var evCountAfter int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evCountAfter)
	if evCountAfter != 5 {
		t.Fatalf("retry emitted duplicate progress.updated events: got %d, want 5", evCountAfter)
	}

	// 6. progress:write PAT can read and advance watermark (to 6 -> 1 new event); Restricted reader honors ALLOW/RESTRICT.
	pwReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/comics/komga/api/v2/series/ser-wm/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":6}`))
	pwReq.Header.Set("X-API-Key", progWritePAT)
	pwResp, _ := client.Do(pwReq)
	_ = pwResp.Body.Close()
	if pwResp.StatusCode != http.StatusNoContent {
		t.Fatalf("progress:write PAT PUT 6 = %d, want 204", pwResp.StatusCode)
	}
	var evCountAfter6 int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evCountAfter6)
	if evCountAfter6 != 6 {
		t.Fatalf("after watermark 6 events = %d, want 6", evCountAfter6)
	}

	kidResp, kidSum := getSummary(nil, map[string]string{"Authorization": komgaBasicHeader("wmkid", "kid-pass-123")}, "ser-wm")
	if kidResp.StatusCode != http.StatusOK || kidSum.BooksCount != 8 || kidSum.BooksReadCount != 0 {
		t.Fatalf("restricted reader ser-wm = (%d, %+v), want (200, 8 unread)", kidResp.StatusCode, kidSum)
	}
	kidSec, _ := getSummary(nil, map[string]string{"Authorization": komgaBasicHeader("wmkid", "kid-pass-123")}, "ser-wm-sec")
	if kidSec.StatusCode != http.StatusNotFound {
		t.Fatalf("restricted reader ser-wm-sec = %d, want 404", kidSec.StatusCode)
	}
}

func TestDaemonKomgaBookReadProgress(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	sampleImg := makeSolidJPEG(t, 8, 12, color.RGBA{R: 40, G: 120, B: 200, A: 255})
	type cbzMeta struct {
		size   int64
		digest string
	}
	assets := make(map[string]cbzMeta)
	makeCBZ := func(name string, pages int) {
		t.Helper()
		entries := make([]struct {
			name string
			data []byte
		}, pages)
		for i := range pages {
			entries[i] = struct {
				name string
				data []byte
			}{name: fmt.Sprintf("%03d.jpg", i+1), data: sampleImg}
		}
		sz, dig := writeCustomCBZ(t, filepath.Join(rootDir, name), entries)
		assets[name] = cbzMeta{size: sz, digest: dig}
	}
	makeCBZ("b1-old.cbz", 10)
	makeCBZ("b1-new.cbz", 20)
	makeCBZ("b2.cbz", 5)
	makeCBZ("b-restr.cbz", 4)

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

	reader := createTestUserWithPassword(ctx, t, userRepo, "pbreader", "pb-pass-123", domain.RoleReaderID)
	_ = createTestUserWithPassword(ctx, t, userRepo, "pbother", "other-pass-123", domain.RoleReaderID)
	readOnlyPAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeRead})
	progWritePAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeProgressWrite})

	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-pb', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-pb', 'lib-pb', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, rootDir)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-pb-18', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-pb-18', 'RESTRICT')`, reader.ID)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-pb', 'lib-pb', 'Per-Book Manga', 'Per-Book Manga', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-pb-1', 'lib-pb', 'VOLUME', 1, 'Volume 1', 10, $1, $1),
		('vol-pb-2', 'lib-pb', 'VOLUME', 2, 'Volume 2', 5, $1, $1),
		('vol-pb-r', 'lib-pb', 'VOLUME', 3, 'Restricted Vol', 4, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-pb', 'vol-pb-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-pb', 'vol-pb-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-pb', 'vol-pb-r', true, 'VOLUME', 3, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-pb1-old', 'vol-pb-1', 'root-pb', convert_to('b1-old.cbz', 'UTF8'), 'b1-old.cbz', 'b1-old.cbz', $1, $5, 'CBZ', 10, $6, $6),
		('ast-pb1-new', 'vol-pb-1', 'root-pb', convert_to('b1-new.cbz', 'UTF8'), 'b1-new.cbz', 'b1-new.cbz', $2, $5, 'CBZ', 20, $5, $5),
		('ast-pb2', 'vol-pb-2', 'root-pb', convert_to('b2.cbz', 'UTF8'), 'b2.cbz', 'b2.cbz', $3, $5, 'CBZ', 5, $5, $5),
		('ast-pbr', 'vol-pb-r', 'root-pb', convert_to('b-restr.cbz', 'UTF8'), 'b-restr.cbz', 'b-restr.cbz', $4, $5, 'CBZ', 4, $5, $5)`,
		assets["b1-old.cbz"].size, assets["b1-new.cbz"].size, assets["b2.cbz"].size, assets["b-restr.cbz"].size, now, now.Add(-time.Hour))
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-pb1-old', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $5),
		('ast-pb1-new', 'XXH3_64_PARTIAL', $2, true, 'SCAN', $5),
		('ast-pb2', 'XXH3_64_PARTIAL', $3, true, 'SCAN', $5),
		('ast-pbr', 'XXH3_64_PARTIAL', $4, true, 'SCAN', $5)`,
		assets["b1-old.cbz"].digest, assets["b1-new.cbz"].digest, assets["b2.cbz"].digest, assets["b-restr.cbz"].digest, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-pb-18', 'ASSET', 'ast-pbr')`)

	doReq := func(method, path, body string, cookie *http.Cookie, headers map[string]string) (*http.Response, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+"/comics"+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if cookie != nil {
			req.AddCookie(cookie)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		data, _ := io.ReadAll(resp.Body)
		return resp, data
	}

	// 1. Unauthenticated PATCH & DELETE -> 401 Basic.
	for _, m := range []string{http.MethodPatch, http.MethodDelete} {
		resp, _ := doReq(m, "/komga/api/v1/books/vol-pb-1/read-progress", `{"completed":true}`, nil, nil)
		if resp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Basic") {
			t.Fatalf("unauth %s = (%d, %q), want 401 Basic", m, resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
		}
	}

	// 2. Basic login gets KOMGA-SESSION; browsing and page fetches leave progress null & emit 0 events.
	loginResp, loginBody := doReq(http.MethodGet, "/komga/api/v1/books/vol-pb-1", "", nil, map[string]string{"Authorization": komgaBasicHeader("pbreader", "pb-pass-123")})
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("GET book = %d, body=%s", loginResp.StatusCode, string(loginBody))
	}
	var sessCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie")
	}
	var rawInitial map[string]any
	if err := json.Unmarshal(loginBody, &rawInitial); err != nil {
		t.Fatalf("unmarshal initial book: %v", err)
	}
	if v, ok := rawInitial["readProgress"]; !ok || v != nil {
		t.Fatalf("expected explicit readProgress: null, got ok=%v v=%#v", ok, v)
	}
	for _, p := range []string{"/komga/api/v1/books/vol-pb-1/pages", "/komga/api/v1/books/vol-pb-1/pages/1"} {
		resp, _ := doReq(http.MethodGet, p, "", sessCookie, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("fetch-only %s = %d, want 200", p, resp.StatusCode)
		}
	}
	var evCount int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evCount)
	if evCount != 0 {
		t.Fatalf("browse/page fetch emitted %d progress.updated events", evCount)
	}

	// 3. Read-only PAT rejected with 403; restricted-only asset book returns 404.
	roPatch, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", `{"page":3}`, nil, map[string]string{"X-API-Key": readOnlyPAT})
	if roPatch.StatusCode != http.StatusForbidden {
		t.Fatalf("read-only PAT PATCH = %d, want 403", roPatch.StatusCode)
	}
	roDel, _ := doReq(http.MethodDelete, "/komga/api/v1/books/vol-pb-1/read-progress", "", nil, map[string]string{"X-API-Key": readOnlyPAT})
	if roDel.StatusCode != http.StatusForbidden {
		t.Fatalf("read-only PAT DELETE = %d, want 403", roDel.StatusCode)
	}
	restrPatch, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-r/read-progress", `{"completed":true}`, sessCookie, nil)
	if restrPatch.StatusCode != http.StatusNotFound {
		t.Fatalf("restricted-only PATCH = %d, want 404", restrPatch.StatusCode)
	}

	// 4. Exact 1-based PATCH round-trip on oldest asset (ast-pb1-old, 10p):
	//    - page-only final page (10) on unread book marks completed=true
	//    - page-only earlier page (4) on completed book clears completed=false
	//    - completion-only completed=false is rejected with 400
	//    - explicit page+completed still honored
	badCompOnly, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", `{"completed":false}`, sessCookie, nil)
	if badCompOnly.StatusCode != http.StatusBadRequest {
		t.Fatalf("PATCH completion-only false = %d, want 400", badCompOnly.StatusCode)
	}
	for _, tc := range []struct {
		body     string
		wantPage int
		wantDone bool
	}{
		{`{"page":1,"completed":false}`, 1, false},
		{`{"page":10}`, 10, true},
		{`{"page":4}`, 4, false},
		{`{"page":10,"completed":true}`, 10, true},
	} {
		resp, body := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", tc.body, sessCookie, nil)
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("PATCH %s = %d, body=%s", tc.body, resp.StatusCode, string(body))
		}
		bResp, bBody := doReq(http.MethodGet, "/komga/api/v1/books/vol-pb-1", "", sessCookie, nil)
		if bResp.StatusCode != http.StatusOK {
			t.Fatalf("GET book after %s = %d", tc.body, bResp.StatusCode)
		}
		var dto komga.BookDto
		if err := json.Unmarshal(bBody, &dto); err != nil {
			t.Fatalf("unmarshal book dto: %v", err)
		}
		if dto.Media.PagesCount != 10 || dto.ReadProgress == nil || dto.ReadProgress.Page != tc.wantPage || dto.ReadProgress.Completed != tc.wantDone {
			t.Fatalf("book dto after %s = pages:%d rp:%+v, want page:%d done:%v", tc.body, dto.Media.PagesCount, dto.ReadProgress, tc.wantPage, tc.wantDone)
		}
	}

	// Retry same page 10 emits no duplicate event.
	respRetry, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", `{"page":10,"completed":true}`, sessCookie, nil)
	if respRetry.StatusCode != http.StatusNoContent {
		t.Fatalf("retry PATCH = %d, want 204", respRetry.StatusCode)
	}
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evCount)
	if evCount != 4 {
		t.Fatalf("events after 4 writes + retry = %d, want 4", evCount)
	}

	// Other reader still sees readProgress: null.
	otherResp, otherBody := doReq(http.MethodGet, "/komga/api/v1/books/vol-pb-1", "", nil, map[string]string{"Authorization": komgaBasicHeader("pbother", "other-pass-123")})
	if otherResp.StatusCode != http.StatusOK {
		t.Fatalf("other reader GET book = %d", otherResp.StatusCode)
	}
	var otherDTO komga.BookDto
	_ = json.Unmarshal(otherBody, &otherDTO)
	if otherDTO.ReadProgress != nil {
		t.Fatalf("other reader saw leaked readProgress: %+v", otherDTO.ReadProgress)
	}

	// v2 tracker summary reflects vol-pb-1 completed and vol-pb-2 unread.
	trkResp, trkBody := doReq(http.MethodGet, "/komga/api/v2/series/ser-pb/read-progress/tachiyomi", "", sessCookie, nil)
	if trkResp.StatusCode != http.StatusOK {
		t.Fatalf("GET tachiyomi = %d", trkResp.StatusCode)
	}
	var trk komga.TachiyomiReadProgressV2Dto
	_ = json.Unmarshal(trkBody, &trk)
	if trk.BooksCount != 2 || trk.BooksReadCount != 1 || trk.BooksUnreadCount != 1 || trk.LastReadContinuousNumberSort != 1 {
		t.Fatalf("unexpected tracker after vol-pb-1 complete: %+v", trk)
	}

	// 5. Partial page 4 (0-based 3 -> 3/9 = 1/3) + completion-only keeps page 4;
	// manual preference switch to ast-pb1-new (20p) gives approximate readback without writing DB/events.
	respP4, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", `{"page":4,"completed":false}`, sessCookie, nil)
	if respP4.StatusCode != http.StatusNoContent {
		t.Fatalf("PATCH page 4 = %d", respP4.StatusCode)
	}
	respComp, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", `{"completed":true}`, nil, map[string]string{"X-API-Key": progWritePAT})
	if respComp.StatusCode != http.StatusNoContent {
		t.Fatalf("completion-only PATCH = %d", respComp.StatusCode)
	}
	var evBeforeBrowse int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evBeforeBrowse)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-pb1-new' WHERE id = 'vol-pb-1'`)
	prefResp, prefBody := doReq(http.MethodGet, "/komga/api/v1/books/vol-pb-1", "", sessCookie, nil)
	if prefResp.StatusCode != http.StatusOK {
		t.Fatalf("GET book after preferred switch = %d", prefResp.StatusCode)
	}
	var prefDTO komga.BookDto
	_ = json.Unmarshal(prefBody, &prefDTO)
	wantPrefPage := domain.PageForFraction(3.0/9.0, 20) + 1
	if prefDTO.Media.PagesCount != 20 || prefDTO.ReadProgress == nil || prefDTO.ReadProgress.Page != wantPrefPage || !prefDTO.ReadProgress.Completed {
		t.Fatalf("preferred switch book dto = pages:%d rp:%+v, want pages:20 page:%d completed:true", prefDTO.Media.PagesCount, prefDTO.ReadProgress, wantPrefPage)
	}
	var evAfterBrowse int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evAfterBrowse)
	if evAfterBrowse != evBeforeBrowse {
		t.Fatalf("readback emitted events: before=%d after=%d", evBeforeBrowse, evAfterBrowse)
	}

	// Restricting ast-pb1-old while clearing preferred_asset_id keeps ast-pb1-new with approximate readback.
	mustExec(`UPDATE volumes SET preferred_asset_id = NULL WHERE id = 'vol-pb-1'`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-pb-18', 'ASSET', 'ast-pb1-old')`)
	restrResp, restrBody := doReq(http.MethodGet, "/komga/api/v1/books/vol-pb-1", "", sessCookie, nil)
	if restrResp.StatusCode != http.StatusOK {
		t.Fatalf("GET book after restrict old = %d", restrResp.StatusCode)
	}
	var restrDTO komga.BookDto
	_ = json.Unmarshal(restrBody, &restrDTO)
	if restrDTO.Media.PagesCount != 20 || restrDTO.ReadProgress == nil || restrDTO.ReadProgress.Page != wantPrefPage || !restrDTO.ReadProgress.Completed {
		t.Fatalf("restricted old asset book dto = pages:%d rp:%+v, want pages:20 page:%d completed:true", restrDTO.Media.PagesCount, restrDTO.ReadProgress, wantPrefPage)
	}
	// Replacing digest on ast-pb1-new after explicit write keeps approximate readback and emits 0 browse events.
	newWriteResp, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-pb-1/read-progress", `{"page":10,"completed":true}`, sessCookie, nil)
	if newWriteResp.StatusCode != http.StatusNoContent {
		t.Fatalf("PATCH page 10 on ast-pb1-new = %d", newWriteResp.StatusCode)
	}
	evBeforeBrowse++
	mustExec(`UPDATE asset_digests SET is_current = FALSE WHERE asset_id = 'ast-pb1-new'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ('ast-pb1-new', 'XXH3_64_PARTIAL', 'deadbeefcafebabe', true, 'REPACK', $1)`, now.Add(time.Minute))
	digResp, digBody := doReq(http.MethodGet, "/komga/api/v1/books/vol-pb-1", "", sessCookie, nil)
	if digResp.StatusCode != http.StatusOK {
		t.Fatalf("GET book after digest change = %d", digResp.StatusCode)
	}
	var digDTO komga.BookDto
	_ = json.Unmarshal(digBody, &digDTO)
	if digDTO.Media.PagesCount != 20 || digDTO.ReadProgress == nil || digDTO.ReadProgress.Page != 10 || !digDTO.ReadProgress.Completed {
		t.Fatalf("digest change book dto = pages:%d rp:%+v, want pages:20 page:10 completed:true", digDTO.Media.PagesCount, digDTO.ReadProgress)
	}
	var evAfterDigest int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evAfterDigest)
	if evAfterDigest != evBeforeBrowse {
		t.Fatalf("digest-change readback emitted events: got %d want %d", evAfterDigest, evBeforeBrowse)
	}

	// Verify GET /series/{id}/books and DELETE mark unread + explicit null readback.
	delResp, _ := doReq(http.MethodDelete, "/komga/api/v1/books/vol-pb-1/read-progress", "", sessCookie, nil)
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE read-progress = %d, want 204", delResp.StatusCode)
	}
	var evAfterDel int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evAfterDel)
	if evAfterDel != evBeforeBrowse+1 {
		t.Fatalf("DELETE events = %d, want %d", evAfterDel, evBeforeBrowse+1)
	}
	// Verify DELETE event carries KOMGA source.
	var delSource string
	if err := db.QueryRow(ctx, `SELECT payload->>'source' FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-pb-1' ORDER BY id DESC LIMIT 1`).Scan(&delSource); err != nil {
		t.Fatalf("query DELETE event source: %v", err)
	}
	if delSource != "KOMGA" {
		t.Fatalf("DELETE progress.updated source = %q, want KOMGA", delSource)
	}
	// Retry DELETE emits 0 new events.
	delRetry, _ := doReq(http.MethodDelete, "/komga/api/v1/books/vol-pb-1/read-progress", "", sessCookie, nil)
	if delRetry.StatusCode != http.StatusNoContent {
		t.Fatalf("retry DELETE = %d, want 204", delRetry.StatusCode)
	}
	var evAfterDelRetry int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated'`).Scan(&evAfterDelRetry)
	if evAfterDelRetry != evAfterDel {
		t.Fatalf("retry DELETE emitted duplicate events: %d vs %d", evAfterDelRetry, evAfterDel)
	}
	listResp, listBody := doReq(http.MethodGet, "/komga/api/v1/series/ser-pb/books?unpaged=true&media_status=READY&deleted=false", "", sessCookie, nil)
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("GET series books = %d", listResp.StatusCode)
	}
	var rawPage map[string]any
	_ = json.Unmarshal(listBody, &rawPage)
	firstBook := rawPage["content"].([]any)[0].(map[string]any)
	if v, ok := firstBook["readProgress"]; !ok || v != nil {
		t.Fatalf("expected explicit readProgress: null after DELETE, got ok=%v v=%#v", ok, v)
	}
	// v2 tracker reflects vol-pb-1 back to unread.
	trkAfterResp, trkAfterBody := doReq(http.MethodGet, "/komga/api/v2/series/ser-pb/read-progress/tachiyomi", "", sessCookie, nil)
	if trkAfterResp.StatusCode != http.StatusOK {
		t.Fatalf("GET tachiyomi after DELETE = %d", trkAfterResp.StatusCode)
	}
	var trkAfter komga.TachiyomiReadProgressV2Dto
	_ = json.Unmarshal(trkAfterBody, &trkAfter)
	if trkAfter.BooksReadCount != 0 || trkAfter.BooksUnreadCount != 2 || trkAfter.LastReadContinuousNumberSort != 0 {
		t.Fatalf("unexpected tracker after DELETE: %+v", trkAfter)
	}

	// 6. Preferred asset alignment across DTO, manifest, page delivery, PATCH, and tracker:
	//    (a) preferred 10-page CBZ with NO current digest + usable 5-page alternate -> all serve/bind 5-page alternate
	//    (b) preferred 0-page CBZ + usable 5-page alternate -> all serve/bind 5-page alternate
	//    (c) volume with ONLY a digest-less CBZ -> PATCH returns explicit 409 Conflict
	makeCBZ("nodig-10.cbz", 10)
	makeCBZ("an-alt.cbz", 5)
	makeCBZ("zero-0.cbz", 0)
	makeCBZ("az-alt.cbz", 5)
	makeCBZ("on-only.cbz", 10)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-align-nodig', 'lib-pb', 'VOLUME', 4, 'NoDig Preferred', 10, $1, $1),
		('vol-align-zero', 'lib-pb', 'VOLUME', 5, 'Zero Preferred', 0, $1, $1),
		('vol-only-nodig', 'lib-pb', 'VOLUME', 6, 'Only NoDig', 10, $1, $1)`, now)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-an-pref', 'vol-align-nodig', 'root-pb', convert_to('nodig-10.cbz', 'UTF8'), 'nodig-10.cbz', 'nodig-10.cbz', $1, $6, 'CBZ', 10, $7, $7),
		('ast-an-alt', 'vol-align-nodig', 'root-pb', convert_to('an-alt.cbz', 'UTF8'), 'an-alt.cbz', 'an-alt.cbz', $2, $6, 'CBZ', 5, $6, $6),
		('ast-az-pref', 'vol-align-zero', 'root-pb', convert_to('zero-0.cbz', 'UTF8'), 'zero-0.cbz', 'zero-0.cbz', $3, $6, 'CBZ', 0, $7, $7),
		('ast-az-alt', 'vol-align-zero', 'root-pb', convert_to('az-alt.cbz', 'UTF8'), 'az-alt.cbz', 'az-alt.cbz', $4, $6, 'CBZ', 5, $6, $6),
		('ast-on-only', 'vol-only-nodig', 'root-pb', convert_to('on-only.cbz', 'UTF8'), 'on-only.cbz', 'on-only.cbz', $5, $6, 'CBZ', 10, $6, $6)`,
		assets["nodig-10.cbz"].size, assets["an-alt.cbz"].size, assets["zero-0.cbz"].size, assets["az-alt.cbz"].size, assets["on-only.cbz"].size, now, now.Add(-time.Hour))
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-an-pref' WHERE id = 'vol-align-nodig'`)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-az-pref' WHERE id = 'vol-align-zero'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-an-alt', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $3),
		('ast-az-alt', 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`,
		assets["an-alt.cbz"].digest, assets["az-alt.cbz"].digest, now)

	for _, tc := range []struct {
		volID     string
		wantAsset string
	}{
		{"vol-align-nodig", "ast-an-alt"},
		{"vol-align-zero", "ast-az-alt"},
	} {
		bResp, bBody := doReq(http.MethodGet, "/komga/api/v1/books/"+tc.volID, "", sessCookie, nil)
		if bResp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d", tc.volID, bResp.StatusCode)
		}
		var bDTO komga.BookDto
		_ = json.Unmarshal(bBody, &bDTO)
		if bDTO.Media.PagesCount != 5 {
			t.Fatalf("%s BookDto pagesCount = %d, want 5", tc.volID, bDTO.Media.PagesCount)
		}
		pResp, pBody := doReq(http.MethodGet, "/komga/api/v1/books/"+tc.volID+"/pages", "", sessCookie, nil)
		if pResp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s/pages = %d", tc.volID, pResp.StatusCode)
		}
		var pages []komga.PageDto
		_ = json.Unmarshal(pBody, &pages)
		if len(pages) != 5 {
			t.Fatalf("%s manifest pages = %d, want 5", tc.volID, len(pages))
		}
		pgResp, _ := doReq(http.MethodGet, "/komga/api/v1/books/"+tc.volID+"/pages/1", "", sessCookie, nil)
		if pgResp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s/pages/1 = %d, want 200", tc.volID, pgResp.StatusCode)
		}
		// Out-of-bounds against served 5-page alternate fails with 400.
		oobResp, _ := doReq(http.MethodPatch, "/komga/api/v1/books/"+tc.volID+"/read-progress", `{"page":6}`, sessCookie, nil)
		if oobResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("PATCH %s page 6 = %d, want 400", tc.volID, oobResp.StatusCode)
		}
		// Page-only final page (5) binds to the served 5-page alternate with completed=true.
		okResp, _ := doReq(http.MethodPatch, "/komga/api/v1/books/"+tc.volID+"/read-progress", `{"page":5}`, sessCookie, nil)
		if okResp.StatusCode != http.StatusNoContent {
			t.Fatalf("PATCH %s page 5 = %d, want 204", tc.volID, okResp.StatusCode)
		}
		var gotAsset string
		var gotPage, gotPC int
		var gotDone bool
		if err := db.QueryRow(ctx, `SELECT locator->>'asset_id', (locator->>'page')::int, (locator->>'page_count')::int, completed FROM reading_progress WHERE user_id = $1 AND volume_id = $2`, reader.ID, tc.volID).Scan(&gotAsset, &gotPage, &gotPC, &gotDone); err != nil {
			t.Fatalf("query %s row: %v", tc.volID, err)
		}
		if gotAsset != tc.wantAsset || gotPage != 4 || gotPC != 5 || !gotDone {
			t.Fatalf("%s row = (asset=%s page=%d/%d done=%v), want (%s 4/5 true)", tc.volID, gotAsset, gotPage, gotPC, gotDone, tc.wantAsset)
		}
	}

	// Only digest-less CBZ -> explicit 409 Conflict on both page write and completion-only write.
	for _, body := range []string{`{"page":1}`, `{"completed":true}`} {
		cResp, _ := doReq(http.MethodPatch, "/komga/api/v1/books/vol-only-nodig/read-progress", body, sessCookie, nil)
		if cResp.StatusCode != http.StatusConflict {
			t.Fatalf("PATCH vol-only-nodig %s = %d, want 409", body, cResp.StatusCode)
		}
	}
}

func TestDaemonKomgaBookFile(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	imgBlue := makeSolidJPEG(t, 8, 12, color.RGBA{R: 30, G: 100, B: 220, A: 255})
	imgRed := makeSolidJPEG(t, 10, 14, color.RGBA{R: 220, G: 40, B: 40, A: 255})
	imgGreen := makeSolidJPEG(t, 12, 16, color.RGBA{R: 40, G: 180, B: 60, A: 255})

	type cbzInfo struct {
		size   int64
		digest string
		data   []byte
	}
	assets := make(map[string]cbzInfo)
	makeCBZ := func(name string, pages int, img []byte) {
		t.Helper()
		entries := make([]struct {
			name string
			data []byte
		}, pages)
		for i := range pages {
			entries[i] = struct {
				name string
				data []byte
			}{name: fmt.Sprintf("%03d.jpg", i+1), data: img}
		}
		fullPath := filepath.Join(rootDir, name)
		sz, dig := writeCustomCBZ(t, fullPath, entries)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			t.Fatalf("ReadFile %s: %v", fullPath, err)
		}
		assets[name] = cbzInfo{size: sz, digest: dig, data: raw}
	}
	makeCBZ("vol1.cbz", 4, imgBlue)
	makeCBZ("var-pref-restr.cbz", 6, imgRed)
	makeCBZ("var-alt-ok.cbz", 3, imgGreen)
	makeCBZ("nodig-pref.cbz", 7, imgRed)
	makeCBZ("nodig-alt.cbz", 2, imgBlue)
	makeCBZ("secret-book.cbz", 2, imgRed)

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

	reader := createTestUserWithPassword(ctx, t, userRepo, "dlreader", "dl-pass-123", domain.RoleReaderID)
	restricted := createTestUserWithPassword(ctx, t, userRepo, "dlkid", "kid-pass-123", domain.RoleRestrictedReaderID)
	readPAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeRead})

	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-dl', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-dl', 'lib-dl', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, rootDir)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-dl', 'lib-dl', 'File Series', 'File Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-dl-sec', 'lib-dl', 'Restricted Series', 'Restricted Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-dl-1', 'lib-dl', 'VOLUME', 1, 'Book 1', 4, $1, $1),
		('vol-dl-var', 'lib-dl', 'VOLUME', 2, 'Variant Book', 6, $1, $1),
		('vol-dl-nodig', 'lib-dl', 'VOLUME', 3, 'NoDig Book', 7, $1, $1),
		('vol-dl-miss', 'lib-dl', 'VOLUME', 4, 'Missing Book', 0, $1, $1),
		('vol-dl-sec', 'lib-dl', 'VOLUME', 1, 'Secret Book', 2, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position, source) VALUES
		('vol-dl-1', 'ser-dl', true, 'SERIES', 1, 'RESOLVER'),
		('vol-dl-var', 'ser-dl', true, 'SERIES', 2, 'RESOLVER'),
		('vol-dl-nodig', 'ser-dl', true, 'SERIES', 3, 'RESOLVER'),
		('vol-dl-miss', 'ser-dl', true, 'SERIES', 4, 'RESOLVER'),
		('vol-dl-sec', 'ser-dl-sec', true, 'SERIES', 1, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-dl-1', 'vol-dl-1', 'root-dl', convert_to('vol1.cbz', 'UTF8'), 'vol1.cbz', 'vol1.cbz', $1, $7, 'CBZ', 4, $7, $7),
		('ast-dl-vpref', 'vol-dl-var', 'root-dl', convert_to('var-pref-restr.cbz', 'UTF8'), 'var-pref-restr.cbz', 'var-pref-restr.cbz', $2, $7, 'CBZ', 6, $8, $8),
		('ast-dl-valt', 'vol-dl-var', 'root-dl', convert_to('var-alt-ok.cbz', 'UTF8'), 'var-alt-ok.cbz', 'var-alt-ok.cbz', $3, $7, 'CBZ', 3, $7, $7),
		('ast-dl-npref', 'vol-dl-nodig', 'root-dl', convert_to('nodig-pref.cbz', 'UTF8'), 'nodig-pref.cbz', 'nodig-pref.cbz', $4, $7, 'CBZ', 7, $8, $8),
		('ast-dl-nalt', 'vol-dl-nodig', 'root-dl', convert_to('nodig-alt.cbz', 'UTF8'), 'nodig-alt.cbz', 'nodig-alt.cbz', $5, $7, 'CBZ', 2, $7, $7),
		('ast-dl-sec', 'vol-dl-sec', 'root-dl', convert_to('secret-book.cbz', 'UTF8'), 'secret-book.cbz', 'secret-book.cbz', $6, $7, 'CBZ', 2, $7, $7)`,
		assets["vol1.cbz"].size, assets["var-pref-restr.cbz"].size, assets["var-alt-ok.cbz"].size,
		assets["nodig-pref.cbz"].size, assets["nodig-alt.cbz"].size, assets["secret-book.cbz"].size,
		now, now.Add(-time.Hour))
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-dl-vpref' WHERE id = 'vol-dl-var'`)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-dl-npref' WHERE id = 'vol-dl-nodig'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-dl-1', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $6),
		('ast-dl-vpref', 'XXH3_64_PARTIAL', $2, true, 'SCAN', $6),
		('ast-dl-valt', 'XXH3_64_PARTIAL', $3, true, 'SCAN', $6),
		('ast-dl-nalt', 'XXH3_64_PARTIAL', $4, true, 'SCAN', $6),
		('ast-dl-sec', 'XXH3_64_PARTIAL', $5, true, 'SCAN', $6)`,
		assets["vol1.cbz"].digest, assets["var-pref-restr.cbz"].digest, assets["var-alt-ok.cbz"].digest,
		assets["nodig-alt.cbz"].digest, assets["secret-book.cbz"].digest, now)

	// Labels: allow 'safe' on ser-dl for restricted reader; restrict 'adult' asset & series for both readers.
	mustExec(`INSERT INTO labels (id, name, scope) VALUES
		('lbl-dl-safe', 'safe', 'SERVER'),
		('lbl-dl-adult', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-dl-safe', 'SERIES', 'ser-dl'),
		('lbl-dl-adult', 'SERIES', 'ser-dl-sec'),
		('lbl-dl-adult', 'ASSET', 'ast-dl-vpref')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES
		($1, 'lbl-dl-adult', 'RESTRICT'),
		($2, 'lbl-dl-safe', 'ALLOW'),
		($2, 'lbl-dl-adult', 'RESTRICT')`, reader.ID, restricted.ID)

	doReq := func(method, path string, headers map[string]string, cookies ...*http.Cookie) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, ts.URL+path, nil)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		for _, c := range cookies {
			req.AddCookie(c)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("ReadAll %s %s: %v", method, path, err)
		}
		return resp, body
	}

	assertJSON404 := func(resp *http.Response, body []byte, label string) {
		t.Helper()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404 (body=%s)", label, resp.StatusCode, string(body))
		}
		if !strings.Contains(resp.Header.Get("Content-Type"), "application/json") {
			t.Fatalf("%s Content-Type = %q, want JSON", label, resp.Header.Get("Content-Type"))
		}
		var errObj map[string]string
		if err := json.Unmarshal(body, &errObj); err != nil || errObj["error"] != "not found" {
			t.Fatalf("%s JSON body = %q, want not found", label, string(body))
		}
	}

	// 1. Auth rules: unauthenticated 401, Basic login sets KOMGA-SESSION, invalid Basic overrides cookie with 401, read PAT works.
	unauthResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", nil)
	if unauthResp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(unauthResp.Header.Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("unauth /file = (%d, %q)", unauthResp.StatusCode, unauthResp.Header.Get("WWW-Authenticate"))
	}

	basicResp, basicBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"Authorization": komgaBasicHeader("dlreader", "dl-pass-123"),
	})
	if basicResp.StatusCode != http.StatusOK || !bytes.Equal(basicBody, assets["vol1.cbz"].data) {
		t.Fatalf("Basic whole-file GET = (%d, len=%d), want (200, len=%d)", basicResp.StatusCode, len(basicBody), len(assets["vol1.cbz"].data))
	}
	if basicResp.Header.Get("Content-Type") != "application/zip" || basicResp.Header.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("unexpected headers: ct=%q accept-ranges=%q", basicResp.Header.Get("Content-Type"), basicResp.Header.Get("Accept-Ranges"))
	}
	var sessCookie *http.Cookie
	for _, c := range basicResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie on Basic download")
	}

	invalidBasicResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"Authorization": komgaBasicHeader("dlreader", "wrong-pass"),
	}, sessCookie)
	if invalidBasicResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid Basic with valid cookie = %d, want 401", invalidBasicResp.StatusCode)
	}

	// Seed partial reading progress on vol-dl-1 via PATCH before exercising downloads.
	patchReq, _ := http.NewRequest(http.MethodPatch, ts.URL+"/comics/komga/api/v1/books/vol-dl-1/read-progress", strings.NewReader(`{"page":2,"completed":false}`))
	patchReq.AddCookie(sessCookie)
	patchResp, err := client.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH progress: %v", err)
	}
	_ = patchResp.Body.Close()
	if patchResp.StatusCode != http.StatusNoContent {
		t.Fatalf("PATCH progress = %d, want 204", patchResp.StatusCode)
	}

	snapshotState := func() (int, string, float64, bool, komga.TachiyomiReadProgressV2Dto) {
		t.Helper()
		var evCount int
		if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events`).Scan(&evCount); err != nil {
			t.Fatalf("count events: %v", err)
		}
		var assetID string
		var prog float64
		var done bool
		if err := db.QueryRow(ctx, `SELECT locator->>'asset_id', total_progression, completed FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-dl-1'`, reader.ID).Scan(&assetID, &prog, &done); err != nil {
			t.Fatalf("query progress: %v", err)
		}
		wmResp, wmBody := doReq(http.MethodGet, "/comics/komga/api/v2/series/ser-dl/read-progress/tachiyomi", nil, sessCookie)
		if wmResp.StatusCode != http.StatusOK {
			t.Fatalf("GET watermark = %d, body=%s", wmResp.StatusCode, string(wmBody))
		}
		var wm komga.TachiyomiReadProgressV2Dto
		if err := json.Unmarshal(wmBody, &wm); err != nil {
			t.Fatalf("unmarshal watermark: %v", err)
		}
		return evCount, assetID, prog, done, wm
	}
	evBefore, assetBefore, progBefore, doneBefore, wmBefore := snapshotState()

	// 2. Whole-file via KOMGA-SESSION and X-API-Key read PAT.
	cookieResp, cookieBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", nil, sessCookie)
	if cookieResp.StatusCode != http.StatusOK || !bytes.Equal(cookieBody, assets["vol1.cbz"].data) {
		t.Fatalf("cookie GET /file = (%d, len=%d)", cookieResp.StatusCode, len(cookieBody))
	}
	patResp, patBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"X-API-Key": readPAT,
	})
	if patResp.StatusCode != http.StatusOK || !bytes.Equal(patBody, assets["vol1.cbz"].data) {
		t.Fatalf("PAT GET /file = (%d, len=%d)", patResp.StatusCode, len(patBody))
	}

	// 3. Satisfiable Range (explicit and suffix) returns 206; unsatisfiable returns 416.
	vol1Data := assets["vol1.cbz"].data
	rResp, rBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"Range": "bytes=12-43",
	}, sessCookie)
	if rResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("Range GET = %d, want 206", rResp.StatusCode)
	}
	if gotCR, wantCR := rResp.Header.Get("Content-Range"), fmt.Sprintf("bytes 12-43/%d", len(vol1Data)); gotCR != wantCR {
		t.Fatalf("Content-Range = %q, want %q", gotCR, wantCR)
	}
	if !bytes.Equal(rBody, vol1Data[12:44]) {
		t.Fatalf("Range body mismatch: got %d bytes", len(rBody))
	}

	sufResp, sufBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"Range": "bytes=-20",
	}, sessCookie)
	if sufResp.StatusCode != http.StatusPartialContent || !bytes.Equal(sufBody, vol1Data[len(vol1Data)-20:]) {
		t.Fatalf("suffix Range GET = (%d, len=%d), want (206, 20)", sufResp.StatusCode, len(sufBody))
	}

	unsatResp, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"Range": fmt.Sprintf("bytes=%d-", len(vol1Data)),
	}, sessCookie)
	if unsatResp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("unsatisfiable Range GET = %d, want 416", unsatResp.StatusCode)
	}
	if gotCR, wantCR := unsatResp.Header.Get("Content-Range"), fmt.Sprintf("bytes */%d", len(vol1Data)); gotCR != wantCR {
		t.Fatalf("416 Content-Range = %q, want %q", gotCR, wantCR)
	}

	// 4. Named OPDS-style URL under configured base subpath uses name only for presentation.
	namedResp, namedBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file/..%2F%E6%BC%AB%E7%94%BB%2001.cbz", nil, sessCookie)
	if namedResp.StatusCode != http.StatusOK || !bytes.Equal(namedBody, vol1Data) {
		t.Fatalf("named GET = (%d, len=%d), want (200, len=%d)", namedResp.StatusCode, len(namedBody), len(vol1Data))
	}
	if gotDisp := namedResp.Header.Get("Content-Disposition"); gotDisp != `attachment; filename*=utf-8''%E6%BC%AB%E7%94%BB%2001.cbz` {
		t.Fatalf("named Content-Disposition = %q", gotDisp)
	}
	headResp, headBody := doReq(http.MethodHead, "/comics/komga/api/v1/books/vol-dl-1/file/display.cbz", nil, sessCookie)
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 || headResp.Header.Get("Content-Length") != fmt.Sprintf("%d", len(vol1Data)) {
		t.Fatalf("HEAD named /file = (%d, body=%d, cl=%q)", headResp.StatusCode, len(headBody), headResp.Header.Get("Content-Length"))
	}

	// 5. Variant alignment: restricted preferred variant & digest-less preferred variant both serve the same permitted alternate as book DTO.
	for _, tc := range []struct {
		volID    string
		wantName string
		wantPgs  int
	}{
		{"vol-dl-var", "var-alt-ok.cbz", 3},
		{"vol-dl-nodig", "nodig-alt.cbz", 2},
	} {
		bResp, bBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/"+tc.volID, nil, sessCookie)
		if bResp.StatusCode != http.StatusOK {
			t.Fatalf("GET book %s = %d", tc.volID, bResp.StatusCode)
		}
		var bDTO komga.BookDto
		if err := json.Unmarshal(bBody, &bDTO); err != nil {
			t.Fatalf("unmarshal book %s: %v", tc.volID, err)
		}
		if bDTO.Media.PagesCount != tc.wantPgs {
			t.Fatalf("book %s pagesCount = %d, want %d", tc.volID, bDTO.Media.PagesCount, tc.wantPgs)
		}
		fResp, fBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/"+tc.volID+"/file", nil, sessCookie)
		if fResp.StatusCode != http.StatusOK || !bytes.Equal(fBody, assets[tc.wantName].data) {
			t.Fatalf("GET %s/file = (%d, len=%d), want %s (%d bytes)", tc.volID, fResp.StatusCode, len(fBody), tc.wantName, len(assets[tc.wantName].data))
		}
	}

	// 6. Missing, nonexistent, and restricted books return JSON 404; restricted reader obeys ALLOW/RESTRICT.
	for _, path := range []string{
		"/comics/komga/api/v1/books/vol-dl-miss/file",
		"/comics/komga/api/v1/books/vol-does-not-exist/file",
		"/comics/komga/api/v1/books/vol-dl-sec/file",
		"/comics/komga/api/v1/books/vol-dl-sec/file/any.cbz",
	} {
		r, b := doReq(http.MethodGet, path, nil, sessCookie)
		assertJSON404(r, b, "reader "+path)
	}
	kidOK, kidOKBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-1/file", map[string]string{
		"Authorization": komgaBasicHeader("dlkid", "kid-pass-123"),
	})
	if kidOK.StatusCode != http.StatusOK || !bytes.Equal(kidOKBody, vol1Data) {
		t.Fatalf("restricted reader allowed book = (%d, len=%d)", kidOK.StatusCode, len(kidOKBody))
	}
	kidSec, kidSecBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-sec/file", map[string]string{
		"Authorization": komgaBasicHeader("dlkid", "kid-pass-123"),
	})
	assertJSON404(kidSec, kidSecBody, "restricted reader secret book")

	// 7. Downloads leave reading_progress, tracker watermark, and domain_events unchanged.
	evAfter, assetAfter, progAfter, doneAfter, wmAfter := snapshotState()
	if evAfter != evBefore || assetAfter != assetBefore || progAfter != progBefore || doneAfter != doneBefore || wmAfter != wmBefore {
		t.Fatalf("downloads mutated state: events %d->%d, asset %q->%q, prog %f->%f, done %v->%v, wm %+v->%+v",
			evBefore, evAfter, assetBefore, assetAfter, progBefore, progAfter, doneBefore, doneAfter, wmBefore, wmAfter)
	}

	// 8. Conditional validation with a production-shaped >4KB CBZ:
	//    weak ETag, If-Range fallback (weak ETag, stripped strong form, HTTP-date),
	//    and cache invalidation when ZIP comment + mtime change with unchanged partial fingerprint.
	commentPath := filepath.Join(rootDir, "commented.cbz")
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	if err := zw.SetComment("comment-v1"); err != nil {
		t.Fatalf("SetComment: %v", err)
	}
	ze, err := zw.CreateHeader(&zip.FileHeader{Name: "001.jpg", Method: zip.Store})
	if err != nil {
		t.Fatalf("CreateHeader: %v", err)
	}
	padded := append(append([]byte{}, imgBlue...), bytes.Repeat([]byte{0x55}, 6*1024)...)
	if _, err := ze.Write(padded); err != nil {
		t.Fatalf("Write padded entry: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zw.Close: %v", err)
	}
	commentV1 := zipBuf.Bytes()
	if err := os.WriteFile(commentPath, commentV1, 0o600); err != nil {
		t.Fatalf("WriteFile commented.cbz: %v", err)
	}
	t1 := time.Date(2026, 12, 21, 12, 0, 0, 100_000_000, time.UTC)
	if err := os.Chtimes(commentPath, t1, t1); err != nil {
		t.Fatalf("Chtimes t1: %v", err)
	}
	fpV1, err := scanner.PartialFingerprint(bytes.NewReader(commentV1), int64(len(commentV1)))
	if err != nil {
		t.Fatalf("PartialFingerprint commented v1: %v", err)
	}
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ('vol-dl-comment', 'lib-dl', 'VOLUME', 5, 'Commented', 1, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position, source) VALUES ('vol-dl-comment', 'ser-dl', true, 'SERIES', 5, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ('ast-dl-comment', 'vol-dl-comment', 'root-dl', convert_to('commented.cbz', 'UTF8'), 'commented.cbz', 'commented.cbz', $1, $2, 'CBZ', 1, $2, $2)`, int64(len(commentV1)), now)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ('ast-dl-comment', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $2)`, fpV1, now)

	cResp1, cBody1 := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-comment/file", nil, sessCookie)
	if cResp1.StatusCode != http.StatusOK || !bytes.Equal(cBody1, commentV1) {
		t.Fatalf("commented v1 GET = (%d, len=%d)", cResp1.StatusCode, len(cBody1))
	}
	etag1 := cResp1.Header.Get("ETag")
	lastMod1 := cResp1.Header.Get("Last-Modified")
	if !strings.HasPrefix(etag1, `W/"`) {
		t.Fatalf("expected weak ETag for commented.cbz, got %q", etag1)
	}
	inmSame, _ := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-comment/file", map[string]string{
		"If-None-Match": etag1,
	}, sessCookie)
	if inmSame.StatusCode != http.StatusNotModified {
		t.Fatalf("unchanged If-None-Match = %d, want 304", inmSame.StatusCode)
	}
	for _, ifRange := range []string{etag1, strings.TrimPrefix(etag1, "W/"), lastMod1} {
		irResp, irBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-comment/file", map[string]string{
			"Range":    "bytes=0-15",
			"If-Range": ifRange,
		}, sessCookie)
		if irResp.StatusCode != http.StatusOK || !bytes.Equal(irBody, commentV1) {
			t.Fatalf("If-Range %q = (%d, len=%d), want (200, len=%d)", ifRange, irResp.StatusCode, len(irBody), len(commentV1))
		}
	}

	commentV2 := bytes.Replace(commentV1, []byte("comment-v1"), []byte("comment-v2"), 1)
	fpV2, err := scanner.PartialFingerprint(bytes.NewReader(commentV2), int64(len(commentV2)))
	if err != nil || fpV2 != fpV1 {
		t.Fatalf("expected identical partial fingerprint across comment edit: fp1=%s fp2=%s err=%v", fpV1, fpV2, err)
	}
	if err := os.WriteFile(commentPath, commentV2, 0o600); err != nil {
		t.Fatalf("WriteFile commented v2: %v", err)
	}
	t2 := t1.Add(150 * time.Millisecond)
	if err := os.Chtimes(commentPath, t2, t2); err != nil {
		t.Fatalf("Chtimes t2: %v", err)
	}

	inmEdited, inmEditedBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-comment/file", map[string]string{
		"If-None-Match": etag1,
	}, sessCookie)
	if inmEdited.StatusCode != http.StatusOK || !bytes.Equal(inmEditedBody, commentV2) {
		t.Fatalf("changed-file If-None-Match = (%d, len=%d), want (200, v2)", inmEdited.StatusCode, len(inmEditedBody))
	}
	if etag2 := inmEdited.Header.Get("ETag"); etag2 == etag1 || !strings.HasPrefix(etag2, `W/"`) {
		t.Fatalf("expected new weak ETag after edit, got %q (old=%q)", etag2, etag1)
	}
	for _, ifRange := range []string{etag1, lastMod1} {
		irResp, irBody := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-comment/file", map[string]string{
			"Range":    "bytes=0-15",
			"If-Range": ifRange,
		}, sessCookie)
		if irResp.StatusCode != http.StatusOK || !bytes.Equal(irBody, commentV2) {
			t.Fatalf("changed-file If-Range %q = (%d, len=%d), want (200, v2)", ifRange, irResp.StatusCode, len(irBody))
		}
	}

	// Preconditions: stale If-Match / If-Unmodified-Since return 412 without bytes before Range or If-None-Match.
	for _, tc := range []struct {
		name    string
		headers map[string]string
		want    int
	}{
		{"stale If-Match with Range", map[string]string{"If-Match": etag1, "Range": "bytes=0-15"}, http.StatusPreconditionFailed},
		{"stale If-Match beats matching If-None-Match", map[string]string{"If-Match": `"stale"`, "If-None-Match": inmEdited.Header.Get("ETag")}, http.StatusPreconditionFailed},
		{"stale If-Unmodified-Since with Range", map[string]string{"If-Unmodified-Since": t1.Add(-time.Hour).Format(http.TimeFormat), "Range": "bytes=0-15"}, http.StatusPreconditionFailed},
		{"If-Match wildcard succeeds over stale If-Unmodified-Since", map[string]string{"If-Match": "*", "If-Unmodified-Since": t1.Add(-time.Hour).Format(http.TimeFormat), "Range": "bytes=0-15"}, http.StatusPartialContent},
	} {
		pr, pb := doReq(http.MethodGet, "/comics/komga/api/v1/books/vol-dl-comment/file", tc.headers, sessCookie)
		if pr.StatusCode != tc.want {
			t.Fatalf("%s = %d, want %d", tc.name, pr.StatusCode, tc.want)
		}
		if tc.want == http.StatusPreconditionFailed && len(pb) != 0 {
			t.Fatalf("%s returned %d bytes on 412, want 0", tc.name, len(pb))
		}
	}
}

func TestDaemonKomgaOPDS(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const publicBase = "https://library.example.com/comics"
	rootDir := t.TempDir()
	rootDir2 := t.TempDir()
	imgBlue := makeSolidJPEG(t, 8, 12, color.RGBA{R: 30, G: 100, B: 220, A: 255})
	imgRed := makeSolidJPEG(t, 10, 14, color.RGBA{R: 220, G: 40, B: 40, A: 255})
	imgGreen := makeSolidJPEG(t, 12, 16, color.RGBA{R: 40, G: 180, B: 60, A: 255})

	type cbzInfo struct {
		size   int64
		digest string
		data   []byte
	}
	assets := make(map[string]cbzInfo)
	makeCBZ := func(name string, pages int, img []byte) {
		t.Helper()
		entries := make([]struct {
			name string
			data []byte
		}, pages)
		for i := range pages {
			entries[i] = struct {
				name string
				data []byte
			}{name: fmt.Sprintf("%03d.jpg", i+1), data: img}
		}
		fullPath := filepath.Join(rootDir, name)
		sz, dig := writeCustomCBZ(t, fullPath, entries)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			t.Fatalf("ReadFile %s: %v", fullPath, err)
		}
		assets[name] = cbzInfo{size: sz, digest: dig, data: raw}
	}
	makeCBZ("xml-book & #1.cbz", 3, imgBlue)
	makeCBZ("var-pref-restr.cbz", 5, imgRed)
	makeCBZ("var-alt-safe.cbz", 2, imgGreen)
	makeCBZ("only-restr.cbz", 2, imgRed)
	makeCBZ("secret-book.cbz", 2, imgRed)

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_BASE_URL=" + publicBase,
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, publicBase+"/api/v1/auth/setup")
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

	reader := createTestUserWithPassword(ctx, t, userRepo, "opdsreader", "opds-pass-123", domain.RoleReaderID)
	restricted := createTestUserWithPassword(ctx, t, userRepo, "opdskid", "kid-pass-123", domain.RoleRestrictedReaderID)
	emptyKid := createTestUserWithPassword(ctx, t, userRepo, "opdsnone", "none-pass-123", domain.RoleRestrictedReaderID)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}
	mustExec(`INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ('role-opds-noread', 'NoReadOPDS', false, false)`)
	noReadUser := createTestUserWithPassword(ctx, t, userRepo, "opdsnoread", "nr-pass-123", "role-opds-noread")
	readPAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeRead})
	writePAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeProgressWrite})

	now := time.Now().UTC().Truncate(time.Second)
	badTitle := "Alpha & <Omega>\x01\x07\x08\x0b\x0c\x1b\x1f\x7f\uFFFE\uFFFF"
	badSummary := "Summary \"1\" & <tag>\x01\x07\x0b\x0c\x1f\x7f\uFFFE\uFFFF"
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES
		('lib-opds-1', 'Manga & Comics', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1),
		('lib-opds-2', 'Archive', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $2)`,
		now.Add(-time.Hour), now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES
		('root-opds-1', 'lib-opds-1', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE'),
		('root-opds-2', 'lib-opds-2', convert_to($2, 'UTF8'), $2, lower($2), 'ONLINE')`, rootDir, rootDir2)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, summary, status, genres, tags, created_at, updated_at) VALUES
		('ser-opds-1', 'lib-opds-1', $1, 'Alpha', $2, 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $3, $4),
		('ser-opds-2', 'lib-opds-2', 'Bravo', 'Bravo', 'Clean summary', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $3, $3),
		('ser-opds-sec', 'lib-opds-1', 'Secret Series', 'Secret Series', 'Hidden', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $3, $3)`,
		badTitle, badSummary, now.Add(-time.Hour), now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, summary, page_count, created_at, updated_at) VALUES
		('vol-opds-1', 'lib-opds-1', 'VOLUME', 1, $1, $2, 3, $3, $3),
		('vol-opds-var', 'lib-opds-1', 'VOLUME', 2, 'Variant Vol', 'Variant summary', 5, $3, $3),
		('vol-opds-miss', 'lib-opds-1', 'VOLUME', 3, 'Missing Vol', NULL, 0, $3, $3),
		('vol-opds-onlyr', 'lib-opds-1', 'VOLUME', 4, 'Restricted Only', NULL, 2, $3, $3),
		('vol-opds-sec', 'lib-opds-1', 'VOLUME', 1, 'Secret Vol', NULL, 2, $3, $3)`,
		badTitle, badSummary, now)
	mustExec(`INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position, source) VALUES
		('vol-opds-1', 'ser-opds-1', true, 'SERIES', 1, 'RESOLVER'),
		('vol-opds-var', 'ser-opds-1', true, 'SERIES', 2, 'RESOLVER'),
		('vol-opds-miss', 'ser-opds-1', true, 'SERIES', 3, 'RESOLVER'),
		('vol-opds-onlyr', 'ser-opds-1', true, 'SERIES', 4, 'RESOLVER'),
		('vol-opds-sec', 'ser-opds-sec', true, 'SERIES', 1, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-opds-1', 'vol-opds-1', 'root-opds-1', convert_to('xml-book & #1.cbz', 'UTF8'), 'xml-book & #1.cbz', 'xml-book & #1.cbz', $1, $6, 'CBZ', 3, $6, $6),
		('ast-opds-vpref', 'vol-opds-var', 'root-opds-1', convert_to('var-pref-restr.cbz', 'UTF8'), 'var-pref-restr.cbz', 'var-pref-restr.cbz', $2, $6, 'CBZ', 5, $7, $7),
		('ast-opds-valt', 'vol-opds-var', 'root-opds-1', convert_to('var-alt-safe.cbz', 'UTF8'), 'var-alt-safe.cbz', 'var-alt-safe.cbz', $3, $6, 'CBZ', 2, $6, $6),
		('ast-opds-onlyr', 'vol-opds-onlyr', 'root-opds-1', convert_to('only-restr.cbz', 'UTF8'), 'only-restr.cbz', 'only-restr.cbz', $4, $6, 'CBZ', 2, $6, $6),
		('ast-opds-sec', 'vol-opds-sec', 'root-opds-1', convert_to('secret-book.cbz', 'UTF8'), 'secret-book.cbz', 'secret-book.cbz', $5, $6, 'CBZ', 2, $6, $6)`,
		assets["xml-book & #1.cbz"].size, assets["var-pref-restr.cbz"].size, assets["var-alt-safe.cbz"].size,
		assets["only-restr.cbz"].size, assets["secret-book.cbz"].size, now, now.Add(-time.Hour))
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-opds-vpref' WHERE id = 'vol-opds-var'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-opds-1', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $6),
		('ast-opds-vpref', 'XXH3_64_PARTIAL', $2, true, 'SCAN', $6),
		('ast-opds-valt', 'XXH3_64_PARTIAL', $3, true, 'SCAN', $6),
		('ast-opds-onlyr', 'XXH3_64_PARTIAL', $4, true, 'SCAN', $6),
		('ast-opds-sec', 'XXH3_64_PARTIAL', $5, true, 'SCAN', $6)`,
		assets["xml-book & #1.cbz"].digest, assets["var-pref-restr.cbz"].digest, assets["var-alt-safe.cbz"].digest,
		assets["only-restr.cbz"].digest, assets["secret-book.cbz"].digest, now)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-opds-safe', 'safe', 'SERVER'), ('lbl-opds-adult', 'adult', 'SERVER')`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-opds-safe', 'SERIES', 'ser-opds-1'),
		('lbl-opds-adult', 'SERIES', 'ser-opds-sec'),
		('lbl-opds-adult', 'ASSET', 'ast-opds-vpref'),
		('lbl-opds-adult', 'ASSET', 'ast-opds-onlyr')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES
		($1, 'lbl-opds-adult', 'RESTRICT'),
		($2, 'lbl-opds-safe', 'ALLOW'),
		($2, 'lbl-opds-adult', 'RESTRICT')`, reader.ID, restricted.ID)
	// Seed one existing progress row on vol-opds-1 so we confirm OPDS browse/download never mutates it.
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, device, source, completed, updated_at) VALUES
		($1, 'vol-opds-1', '{"type":"page","page":1,"page_count":3,"asset_id":"ast-opds-1"}'::jsonb, 0.5, 'seed-device', 'KOMGA', false, $2)`,
		reader.ID, now.Add(-10*time.Minute))

	type xmlLink struct {
		Rel    string `xml:"rel,attr"`
		Href   string `xml:"href,attr"`
		Type   string `xml:"type,attr"`
		Title  string `xml:"title,attr"`
		Length int64  `xml:"length,attr"`
	}
	type xmlEntry struct {
		ID      string    `xml:"id"`
		Title   string    `xml:"title"`
		Summary string    `xml:"summary"`
		Links   []xmlLink `xml:"link"`
	}
	type xmlFeed struct {
		XMLName xml.Name `xml:"http://www.w3.org/2005/Atom feed"`
		ID      string   `xml:"id"`
		Title   string   `xml:"title"`
		Author  struct {
			Name string `xml:"name"`
			URI  string `xml:"uri"`
		} `xml:"author"`
		Links   []xmlLink  `xml:"link"`
		Entries []xmlEntry `xml:"entry"`
	}
	findLink := func(links []xmlLink, rel string) (xmlLink, bool) {
		for _, l := range links {
			if l.Rel == rel {
				return l, true
			}
		}
		return xmlLink{}, false
	}
	decodeFeed := func(body []byte, label string) xmlFeed {
		t.Helper()
		if !utf8.Valid(body) || bytes.ContainsRune(body, utf8.RuneError) {
			t.Fatalf("%s invalid UTF-8 or U+FFFD: %q", label, string(body))
		}
		var feed xmlFeed
		dec := xml.NewDecoder(bytes.NewReader(body))
		dec.Strict = true
		if err := dec.Decode(&feed); err != nil {
			t.Fatalf("%s XML decode: %v\nbody=%s", label, err, string(body))
		}
		if feed.Author.Name != "Komga" || feed.Author.URI != "https://github.com/gotson/komga" {
			t.Fatalf("%s author = %+v", label, feed.Author)
		}
		if strings.Contains(string(body), "evil.invalid") {
			t.Fatalf("%s leaked forged host: %s", label, string(body))
		}
		return feed
	}
	reqPath := func(rawURL string) string {
		t.Helper()
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", rawURL, err)
		}
		if u.Scheme != "https" || u.Host != "library.example.com" || !strings.HasPrefix(u.Path, "/comics/") {
			t.Fatalf("link %q did not use configured TOBITEN_BASE_URL %q", rawURL, publicBase)
		}
		return u.RequestURI()
	}
	doReq := func(method, path string, body io.Reader, headers map[string]string, cookies ...*http.Cookie) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, ts.URL+path, body)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("X-Forwarded-Host", "evil.invalid")
		req.Header.Set("X-Forwarded-Proto", "http")
		req.Header.Set("Forwarded", "host=evil.invalid;proto=http")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		for _, c := range cookies {
			req.AddCookie(c)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do %s %s: %v", method, path, err)
		}
		respBody, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("ReadAll %s %s: %v", method, path, err)
		}
		return resp, respBody
	}

	// Capture reading state & outbox count before OPDS browse + downloads.
	progBefore := testdb.QueryVal[string](ctx, t, db, `SELECT locator::text || '|' || completed::text || '|' || updated_at::text FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-opds-1'`, reader.ID)
	progCountBefore := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM reading_progress`)
	eventsBefore := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM domain_events`)
	trackerBeforeResp, trackerBefore := doReq(http.MethodGet, "/comics/komga/api/v2/series/ser-opds-1/read-progress/tachiyomi", nil, map[string]string{"X-API-Key": readPAT})
	if trackerBeforeResp.StatusCode != http.StatusOK {
		t.Fatalf("tracker before = %d", trackerBeforeResp.StatusCode)
	}

	// 1. Auth checks: unauth 401, no-read 403, Basic login sets KOMGA-SESSION (path /comics/komga) & X-Auth-Token,
	// invalid Basic overrides cookie with 401.
	unauthResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, nil)
	if unauthResp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(unauthResp.Header.Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("unauth catalog = (%d, %q)", unauthResp.StatusCode, unauthResp.Header.Get("WWW-Authenticate"))
	}
	nrResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, map[string]string{"Authorization": komgaBasicHeader(noReadUser.Username, "nr-pass-123")})
	if nrResp.StatusCode != http.StatusForbidden {
		t.Fatalf("no-read catalog = %d, want 403", nrResp.StatusCode)
	}
	catResp, catBody := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, map[string]string{"Authorization": komgaBasicHeader(reader.Username, "opds-pass-123")})
	if catResp.StatusCode != http.StatusOK {
		t.Fatalf("Basic catalog = %d (%s)", catResp.StatusCode, string(catBody))
	}
	var sessCookie *http.Cookie
	for _, c := range catResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil || sessCookie.Path != "/comics/komga" {
		t.Fatalf("KOMGA-SESSION cookie = %+v, want path /comics/komga", sessCookie)
	}
	xAuthTok := catResp.Header.Get("X-Auth-Token")
	if xAuthTok == "" {
		t.Fatal("expected X-Auth-Token header on Basic OPDS login")
	}
	if badResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, map[string]string{"Authorization": komgaBasicHeader(reader.Username, "wrong")}, sessCookie); badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid Basic with cookie = %d, want 401", badResp.StatusCode)
	}
	if tokResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, map[string]string{"X-Auth-Token": xAuthTok}); tokResp.StatusCode != http.StatusOK {
		t.Fatalf("X-Auth-Token catalog = %d, want 200", tokResp.StatusCode)
	}

	// 2. Catalog shape & Panels sibling-API discovery fixture.
	catFeed := decodeFeed(catBody, "catalog")
	if catFeed.ID != "root" {
		t.Fatalf("catalog id = %q, want root", catFeed.ID)
	}
	selfCat, ok := findLink(catFeed.Links, "self")
	if !ok || selfCat.Href != publicBase+"/komga/opds/v1.2/catalog" {
		t.Fatalf("catalog self = %+v", selfCat)
	}
	discoveredAPIBase := strings.TrimSuffix(selfCat.Href, "/opds/v1.2/catalog") + "/api/v1"

	// 3. Full browse traversal with pagination: libraries -> lib-1 -> series -> latest -> ser-opds-1.
	libs0Resp, libs0Body := doReq(http.MethodGet, "/comics/komga/opds/v1.2/libraries?size=1", nil, nil, sessCookie)
	if libs0Resp.StatusCode != http.StatusOK {
		t.Fatalf("libraries page 0 = %d", libs0Resp.StatusCode)
	}
	libs0 := decodeFeed(libs0Body, "libraries-p0")
	if len(libs0.Entries) != 1 || libs0.Entries[0].ID != "lib-opds-1" {
		t.Fatalf("libraries page 0 = %+v", libs0.Entries)
	}
	libsNext, ok := findLink(libs0.Links, "next")
	if !ok {
		t.Fatal("libraries page 0 missing next")
	}
	_, libs1Body := doReq(http.MethodGet, reqPath(libsNext.Href), nil, nil, sessCookie)
	libs1 := decodeFeed(libs1Body, "libraries-p1")
	if len(libs1.Entries) != 1 || libs1.Entries[0].ID != "lib-opds-2" {
		t.Fatalf("libraries page 1 = %+v", libs1.Entries)
	}
	if _, ok := findLink(libs1.Links, "previous"); !ok {
		t.Fatal("libraries page 1 missing previous")
	}

	// Series feed (label filtering hides ser-opds-sec).
	_, serAllBody := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series?size=1", nil, nil, sessCookie)
	serAll0 := decodeFeed(serAllBody, "series-p0")
	if len(serAll0.Entries) != 1 || serAll0.Entries[0].ID != "ser-opds-1" {
		t.Fatalf("series page 0 = %+v", serAll0.Entries)
	}
	if serAll0.Entries[0].Title != "Alpha & <Omega>" {
		t.Fatalf("sanitized series title = %q", serAll0.Entries[0].Title)
	}
	serNext, ok := findLink(serAll0.Links, "next")
	if !ok {
		t.Fatal("series page 0 missing next")
	}
	_, serAll1Body := doReq(http.MethodGet, reqPath(serNext.Href), nil, nil, sessCookie)
	serAll1 := decodeFeed(serAll1Body, "series-p1")
	if len(serAll1.Entries) != 1 || serAll1.Entries[0].ID != "ser-opds-2" {
		t.Fatalf("series page 1 = %+v", serAll1.Entries)
	}
	if _, ok := findLink(serAll1.Links, "next"); ok {
		t.Fatal("restricted series ser-opds-sec leaked into series pagination")
	}

	// Library series & latest series.
	lib1Link, _ := findLink(libs0.Entries[0].Links, "subsection")
	_, lib1SerBody := doReq(http.MethodGet, reqPath(lib1Link.Href), nil, nil, sessCookie)
	lib1Ser := decodeFeed(lib1SerBody, "lib-1-series")
	if len(lib1Ser.Entries) != 1 || lib1Ser.Entries[0].ID != "ser-opds-1" {
		t.Fatalf("lib-1 series = %+v", lib1Ser.Entries)
	}
	_, latestBody := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series/latest", nil, nil, sessCookie)
	latestFeed := decodeFeed(latestBody, "latest")
	if len(latestFeed.Entries) != 2 || latestFeed.Entries[0].ID != "ser-opds-1" {
		t.Fatalf("latest series = %+v", latestFeed.Entries)
	}
	if secResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series/ser-opds-sec", nil, nil, sessCookie); secResp.StatusCode != http.StatusNotFound {
		t.Fatalf("restricted series OPDS GET = %d, want 404", secResp.StatusCode)
	}

	// Restricted reader without ALLOW sees nothing; with ALLOW sees only ser-opds-1.
	_, emptyKidBody := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series", nil, map[string]string{"Authorization": komgaBasicHeader(emptyKid.Username, "none-pass-123")})
	if f := decodeFeed(emptyKidBody, "empty-kid"); len(f.Entries) != 0 {
		t.Fatalf("emptyKid saw %d series, want 0", len(f.Entries))
	}
	_, kidBody := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series", nil, map[string]string{"Authorization": komgaBasicHeader(restricted.Username, "kid-pass-123")})
	if f := decodeFeed(kidBody, "kid"); len(f.Entries) != 1 || f.Entries[0].ID != "ser-opds-1" {
		t.Fatalf("restricted reader saw %+v, want [ser-opds-1]", f.Entries)
	}

	// 4. Series books acquisition feed: excludes missing & restricted-only, selects fallback variant, sanitizes XML.
	ser1BooksLink, _ := findLink(serAll0.Entries[0].Links, "subsection")
	_, booksBody := doReq(http.MethodGet, reqPath(ser1BooksLink.Href), nil, nil, sessCookie)
	booksFeed := decodeFeed(booksBody, "ser-1-books")
	if booksFeed.ID != "ser-opds-1" || len(booksFeed.Entries) != 2 {
		t.Fatalf("books feed = (id=%q, entries=%d), want (ser-opds-1, 2)", booksFeed.ID, len(booksFeed.Entries))
	}
	if booksFeed.Entries[0].ID != "vol-opds-1" || booksFeed.Entries[0].Title != "Alpha & <Omega>" || booksFeed.Entries[0].Summary != "Summary \"1\" & <tag>" {
		t.Fatalf("entry 0 = %+v", booksFeed.Entries[0])
	}
	if booksFeed.Entries[1].ID != "vol-opds-var" {
		t.Fatalf("entry 1 = %+v, want vol-opds-var", booksFeed.Entries[1])
	}
	acq0, ok := findLink(booksFeed.Entries[0].Links, "http://opds-spec.org/acquisition")
	if !ok || acq0.Title != "xml-book & #1.cbz" {
		t.Fatalf("acq0 = %+v", acq0)
	}
	acqVar, ok := findLink(booksFeed.Entries[1].Links, "http://opds-spec.org/acquisition")
	if !ok || acqVar.Title != "var-alt-safe.cbz" {
		t.Fatalf("acqVar = %+v, want var-alt-safe.cbz", acqVar)
	}

	// 5. Follow named acquisition links (full 200 + Range 206) and verify sibling API discovery.
	dl0Resp, dl0Body := doReq(http.MethodGet, reqPath(acq0.Href), nil, nil, sessCookie)
	if dl0Resp.StatusCode != http.StatusOK || !bytes.Equal(dl0Body, assets["xml-book & #1.cbz"].data) {
		t.Fatalf("GET acq0 = (%d, len=%d)", dl0Resp.StatusCode, len(dl0Body))
	}
	rangeResp, rangeBody := doReq(http.MethodGet, reqPath(acq0.Href), nil, map[string]string{"Range": "bytes=0-15"}, sessCookie)
	if rangeResp.StatusCode != http.StatusPartialContent || !bytes.Equal(rangeBody, assets["xml-book & #1.cbz"].data[:16]) {
		t.Fatalf("Range acq0 = (%d, len=%d)", rangeResp.StatusCode, len(rangeBody))
	}
	dlVarResp, dlVarBody := doReq(http.MethodGet, reqPath(acqVar.Href), nil, nil, sessCookie)
	if dlVarResp.StatusCode != http.StatusOK || !bytes.Equal(dlVarBody, assets["var-alt-safe.cbz"].data) {
		t.Fatalf("GET acqVar = (%d, len=%d), want fallback asset bytes", dlVarResp.StatusCode, len(dlVarBody))
	}

	// Discovered sibling API lookup using bare IDs.
	sibSerResp, sibSerBody := doReq(http.MethodGet, reqPath(discoveredAPIBase+"/series/"+serAll0.Entries[0].ID), nil, map[string]string{"X-API-Key": readPAT})
	if sibSerResp.StatusCode != http.StatusOK || !strings.Contains(string(sibSerBody), `"id":"ser-opds-1"`) {
		t.Fatalf("sibling series GET = (%d, %s)", sibSerResp.StatusCode, string(sibSerBody))
	}
	sibBookResp, sibBookBody := doReq(http.MethodGet, reqPath(discoveredAPIBase+"/books/"+booksFeed.Entries[0].ID), nil, map[string]string{"X-API-Key": readPAT})
	if sibBookResp.StatusCode != http.StatusOK || !strings.Contains(string(sibBookBody), `"id":"vol-opds-1"`) {
		t.Fatalf("sibling book GET = (%d, %s)", sibBookResp.StatusCode, string(sibBookBody))
	}

	// 6. Verify reading state, tracker summary, and outbox are completely unchanged after browse & downloads.
	progAfter := testdb.QueryVal[string](ctx, t, db, `SELECT locator::text || '|' || completed::text || '|' || updated_at::text FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-opds-1'`, reader.ID)
	progCountAfter := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM reading_progress`)
	eventsAfter := testdb.QueryVal[int](ctx, t, db, `SELECT count(*) FROM domain_events`)
	_, trackerAfter := doReq(http.MethodGet, "/comics/komga/api/v2/series/ser-opds-1/read-progress/tachiyomi", nil, map[string]string{"X-API-Key": readPAT})
	if progAfter != progBefore || progCountAfter != progCountBefore || eventsAfter != eventsBefore || !bytes.Equal(trackerAfter, trackerBefore) {
		t.Fatalf("reading state changed after OPDS browse/download: prog=(%q -> %q) count=(%d -> %d) events=(%d -> %d) tracker=(%s -> %s)",
			progBefore, progAfter, progCountBefore, progCountAfter, eventsBefore, eventsAfter, string(trackerBefore), string(trackerAfter))
	}

	// 7. Scoped credentials: read PAT via Basic + minted session cookie can browse & download, but gets 403 on PATCH.
	readBasicResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, map[string]string{"Authorization": komgaBasicHeader(reader.Username, readPAT)})
	if readBasicResp.StatusCode != http.StatusOK {
		t.Fatalf("read PAT Basic catalog = %d", readBasicResp.StatusCode)
	}
	var readSessCookie *http.Cookie
	for _, c := range readBasicResp.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			readSessCookie = c
		}
	}
	if readSessCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie for read PAT Basic login")
	}
	if dlReadResp, _ := doReq(http.MethodGet, reqPath(acq0.Href), nil, nil, readSessCookie); dlReadResp.StatusCode != http.StatusOK {
		t.Fatalf("read PAT session download = %d, want 200", dlReadResp.StatusCode)
	}
	patchPath := reqPath(discoveredAPIBase + "/books/vol-opds-1/read-progress")
	if pResp, _ := doReq(http.MethodPatch, patchPath, strings.NewReader(`{"page":2,"completed":false}`), map[string]string{"Content-Type": "application/json"}, readSessCookie); pResp.StatusCode != http.StatusForbidden {
		t.Fatalf("read PAT session PATCH = %d, want 403", pResp.StatusCode)
	}
	if pResp, _ := doReq(http.MethodPatch, patchPath, strings.NewReader(`{"page":2,"completed":false}`), map[string]string{"Content-Type": "application/json", "X-API-Key": readPAT}); pResp.StatusCode != http.StatusForbidden {
		t.Fatalf("read PAT X-API-Key PATCH = %d, want 403", pResp.StatusCode)
	}

	// progress:write PAT can browse, download, and write progress via the discovered sibling API.
	if wCatResp, _ := doReq(http.MethodGet, "/comics/komga/opds/v1.2/catalog", nil, map[string]string{"X-API-Key": writePAT}); wCatResp.StatusCode != http.StatusOK {
		t.Fatalf("write PAT catalog = %d, want 200", wCatResp.StatusCode)
	}
	if wDlResp, _ := doReq(http.MethodGet, reqPath(acq0.Href), nil, map[string]string{"X-API-Key": writePAT}); wDlResp.StatusCode != http.StatusOK {
		t.Fatalf("write PAT download = %d, want 200", wDlResp.StatusCode)
	}
	if wPatchResp, wBody := doReq(http.MethodPatch, patchPath, strings.NewReader(`{"page":2,"completed":false}`), map[string]string{"Content-Type": "application/json", "X-API-Key": writePAT}); wPatchResp.StatusCode != http.StatusNoContent {
		t.Fatalf("write PAT PATCH = (%d, %s), want 204", wPatchResp.StatusCode, string(wBody))
	}
}

func TestDaemonKomgaMixedAndVolumeOnlyNumberingAndWatermarks(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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

	reader := createTestUserWithPassword(ctx, t, userRepo, "rngreader", "rng-pass-123", domain.RoleReaderID)
	restricted := createTestUserWithPassword(ctx, t, userRepo, "rngkid", "kid-pass-123", domain.RoleRestrictedReaderID)
	readerAuth := komgaBasicHeader("rngreader", "rng-pass-123")
	kidAuth := komgaBasicHeader("rngkid", "kid-pass-123")

	now := time.Now().UTC().Truncate(time.Second)
	rootDir := t.TempDir()
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-rng', 'Range Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-rng', 'lib-rng', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, rootDir)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-rng-all', 'all', 'SERVER'), ('lbl-rng-ch', 'chapters', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-rng-all', 'ALLOW'), ($1, 'lbl-rng-ch', 'RESTRICT')`, restricted.ID)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-mix-known', 'lib-rng', 'Mixed Known', 'Mixed Known', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-mix-unk', 'lib-rng', 'Mixed Unknown', 'Mixed Unknown', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-vol-none', 'lib-rng', 'Volume Only Unknown', 'Volume Only Unknown', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-vol-part', 'lib-rng', 'Volume Only Partial', 'Volume Only Partial', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-rng-all', 'SERIES', 'ser-mix-unk')`)

	seedBook := func(seriesID, volID, kind string, num, pos float64, chStart, chEnd *float64, chSource *string, labelID string) {
		t.Helper()
		fname := volID + ".cbz"
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source, title, page_count, created_at, updated_at) VALUES ($1, 'lib-rng', $2, $3, $4, $5, $6, $7, 3, $8, $8)`,
			volID, kind, num, chStart, chEnd, chSource, volID, now)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ($1, $2, true, 'SERIES', $3, 'MANUAL')`,
			seriesID, volID, pos)
		mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-rng', convert_to($3, 'UTF8'), $3, lower($3), 100, $4, 'CBZ', 3, $4, $4)`,
			"ast-"+volID, volID, fname, now)
		mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`,
			"ast-"+volID, fmt.Sprintf("%016x", len(volID)+int(pos*100)), now)
		if labelID != "" {
			mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ($1, 'VOLUME', $2)`, labelID, volID)
		}
	}
	f64 := func(v float64) *float64 { return &v }
	str := func(v string) *string { return &v }
	manualSrc := str("MANUAL")
	archiveSrc := str("ARCHIVE")

	// 1. M1-AC21 mixed series (all known): v1-v30 covering c1-c300 + c301-c325.
	for i := 1; i <= 30; i++ {
		src := manualSrc
		if i%2 == 0 {
			src = archiveSrc
		}
		seedBook("ser-mix-known", fmt.Sprintf("mk-v%02d", i), "VOLUME", float64(i), float64(i), f64(float64((i-1)*10+1)), f64(float64(i*10)), src, "")
	}
	for c := 301; c <= 325; c++ {
		seedBook("ser-mix-known", fmt.Sprintf("mk-c%03d", c), "CHAPTER", float64(c), float64(c), nil, nil, nil, "")
	}

	// 2. M1-AC21 mixed series with unknown-range volumes (restricted reader cannot see chapters).
	seedBook("ser-mix-unk", "mu-v1", "VOLUME", 1, 1, f64(1), f64(10), manualSrc, "lbl-rng-all")
	seedBook("ser-mix-unk", "mu-unk-a", "VOLUME", 2, 2, nil, nil, nil, "lbl-rng-all")
	seedBook("ser-mix-unk", "mu-unk-b", "VOLUME", 3, 3, nil, nil, nil, "lbl-rng-all")
	for c := 11; c <= 15; c++ {
		seedBook("ser-mix-unk", fmt.Sprintf("mu-c%02d", c), "CHAPTER", float64(c), float64(c), nil, nil, nil, "lbl-rng-ch")
	}

	// 3. M1-AC26 volume-only v1-v30 with all ranges unknown.
	for i := 1; i <= 30; i++ {
		seedBook("ser-vol-none", fmt.Sprintf("vn-v%02d", i), "VOLUME", float64(i), float64(i), nil, nil, nil, "")
	}

	// 4. M1-AC26 volume-only v1-v30 with ranges populated on some volumes.
	for i := 1; i <= 30; i++ {
		var cs, ce *float64
		var src *string
		if i == 1 || i == 2 || i == 10 {
			cs = f64(float64((i-1)*10 + 1))
			ce = f64(float64(i * 10))
			src = manualSrc
		}
		seedBook("ser-vol-part", fmt.Sprintf("vp-v%02d", i), "VOLUME", float64(i), float64(i), cs, ce, src, "")
	}

	doJSON := func(method, path, auth, body string, out any) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", auth)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if out != nil && len(raw) > 0 {
			if err := json.Unmarshal(raw, out); err != nil {
				t.Fatalf("decode %s %s (%d): %v body=%s", method, path, resp.StatusCode, err, string(raw))
			}
		}
		return resp
	}

	completedIDs := func(seriesID string) []string {
		t.Helper()
		rows, err := db.Query(ctx, `
			SELECT rp.volume_id
			FROM reading_progress rp
			JOIN series_memberships sm ON sm.volume_id = rp.volume_id AND sm.series_id = $2 AND sm.is_primary = TRUE
			WHERE rp.user_id = $1 AND rp.completed = TRUE
			ORDER BY rp.volume_id ASC`, reader.ID, seriesID)
		if err != nil {
			t.Fatalf("query completed %s: %v", seriesID, err)
		}
		defer rows.Close()
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan completed id: %v", err)
			}
			ids = append(ids, id)
		}
		return ids
	}

	// Verify M1-AC21 mixed known series: watermark 305 completes v1-v30 and c301-c305.
	var mkBooks komga.SpringPage[komga.BookDto]
	mkBooksResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-mix-known/books?unpaged=true", readerAuth, "", &mkBooks)
	if mkBooksResp.StatusCode != http.StatusOK || len(mkBooks.Content) != 55 {
		t.Fatalf("ser-mix-known books = (%d, %d), want (200, 55)", mkBooksResp.StatusCode, len(mkBooks.Content))
	}
	if mkBooksResp.Header.Get(komga.DiagnosticHeader) != "" {
		t.Fatalf("ser-mix-known unexpectedly set %s=%q", komga.DiagnosticHeader, mkBooksResp.Header.Get(komga.DiagnosticHeader))
	}
	if mkBooks.Content[0].ID != "mk-v01" || mkBooks.Content[0].Metadata.Number != "1" || mkBooks.Content[0].Metadata.NumberSort != 10 {
		t.Fatalf("mk book[0] = %+v, want mk-v01 number=1 numberSort=10", mkBooks.Content[0])
	}
	if mkBooks.Content[29].ID != "mk-v30" || mkBooks.Content[29].Metadata.Number != "30" || mkBooks.Content[29].Metadata.NumberSort != 300 {
		t.Fatalf("mk book[29] = %+v, want mk-v30 number=30 numberSort=300", mkBooks.Content[29])
	}
	if mkBooks.Content[30].ID != "mk-c301" || mkBooks.Content[30].Metadata.Number != "301" || mkBooks.Content[30].Metadata.NumberSort != 301 {
		t.Fatalf("mk book[30] = %+v, want mk-c301 number=301 numberSort=301", mkBooks.Content[30])
	}
	if mkBooks.Content[54].ID != "mk-c325" || mkBooks.Content[54].Metadata.NumberSort != 325 {
		t.Fatalf("mk book[54] = %+v, want mk-c325 numberSort=325", mkBooks.Content[54])
	}

	var mkNative app.Series
	mkNativeResp := doJSON(http.MethodGet, "/comics/api/v1/series/ser-mix-known", readerAuth, "", &mkNative)
	if mkNativeResp.StatusCode != http.StatusOK || mkNative.Diagnostics != nil {
		t.Fatalf("native ser-mix-known = (%d, %+v), want diagnostics=nil", mkNativeResp.StatusCode, mkNative.Diagnostics)
	}

	var mkSum komga.TachiyomiReadProgressV2Dto
	doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-mix-known/read-progress/tachiyomi", readerAuth, "", &mkSum)
	if mkSum.BooksCount != 55 || mkSum.MaxNumberSort != 325 || mkSum.LastReadContinuousNumberSort != 0 {
		t.Fatalf("mk tracker before = %+v", mkSum)
	}

	putMK := doJSON(http.MethodPut, "/comics/komga/api/v2/series/ser-mix-known/read-progress/tachiyomi", readerAuth, `{"lastBookNumberSortRead":305}`, nil)
	if putMK.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT mk watermark 305 = %d, want 204", putMK.StatusCode)
	}
	doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-mix-known/read-progress/tachiyomi", readerAuth, "", &mkSum)
	if mkSum.BooksReadCount != 35 || mkSum.BooksUnreadCount != 20 || mkSum.LastReadContinuousNumberSort != 305 {
		t.Fatalf("mk tracker after 305 = %+v, want read=35 unread=20 continuous=305", mkSum)
	}
	gotMKDone := completedIDs("ser-mix-known")
	wantMKDone := make([]string, 0, 35)
	for c := 301; c <= 305; c++ {
		wantMKDone = append(wantMKDone, fmt.Sprintf("mk-c%03d", c))
	}
	for i := 1; i <= 30; i++ {
		wantMKDone = append(wantMKDone, fmt.Sprintf("mk-v%02d", i))
	}
	if !slices.Equal(gotMKDone, wantMKDone) {
		t.Fatalf("mk completed IDs = %v, want %v", gotMKDone, wantMKDone)
	}
	var mkAmbEvents int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'series.range_ambiguous' AND aggregate_id = 'ser-mix-known'`).Scan(&mkAmbEvents)
	if mkAmbEvents != 0 {
		t.Fatalf("ser-mix-known emitted %d series.range_ambiguous events, want 0", mkAmbEvents)
	}

	// Verify M1-AC21 mixed series with unknown-range volumes: ordering, API diagnostics, event diagnostic, standalone completion.
	var muBooks komga.SpringPage[komga.BookDto]
	muBooksResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-mix-unk/books?sort=metadata.numberSort,asc", readerAuth, "", &muBooks)
	if muBooksResp.StatusCode != http.StatusOK || len(muBooks.Content) != 8 {
		t.Fatalf("ser-mix-unk books = (%d, %d), want (200, 8)", muBooksResp.StatusCode, len(muBooks.Content))
	}
	if muBooksResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
		t.Fatalf("ser-mix-unk books missing diagnostic header, got %q", muBooksResp.Header.Get(komga.DiagnosticHeader))
	}
	wantMuOrder := []string{"mu-unk-a", "mu-unk-b", "mu-v1", "mu-c11", "mu-c12", "mu-c13", "mu-c14", "mu-c15"}
	for i, wantID := range wantMuOrder {
		if muBooks.Content[i].ID != wantID {
			t.Fatalf("muBooks[%d].ID = %q, want %q (full=%v)", i, muBooks.Content[i].ID, wantID, muBooks.Content)
		}
	}
	unkASort := muBooks.Content[0].Metadata.NumberSort
	unkBSort := muBooks.Content[1].Metadata.NumberSort
	if unkASort != 0.001 || unkBSort != 0.002 {
		t.Fatalf("unknown-range band values = (%v, %v), want exact (0.001, 0.002)", unkASort, unkBSort)
	}
	if muBooks.Content[0].Metadata.Number != "2" || muBooks.Content[1].Metadata.Number != "3" {
		t.Fatalf("unknown-range human labels = (%q, %q), want (2, 3)", muBooks.Content[0].Metadata.Number, muBooks.Content[1].Metadata.Number)
	}

	// Verify pagination preserves coverage-derived order across page boundaries.
	var muPage0, muPage1 komga.SpringPage[komga.BookDto]
	doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-mix-unk/books?page=0&size=2&sort=metadata.numberSort,asc", readerAuth, "", &muPage0)
	doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-mix-unk/books?page=1&size=2&sort=metadata.numberSort,asc", readerAuth, "", &muPage1)
	if muPage0.Content[0].ID != "mu-unk-a" || muPage0.Content[1].ID != "mu-unk-b" || muPage1.Content[0].ID != "mu-v1" || muPage1.Content[1].ID != "mu-c11" {
		t.Fatalf("paged mixed order mismatch: p0=(%s,%s) p1=(%s,%s)", muPage0.Content[0].ID, muPage0.Content[1].ID, muPage1.Content[0].ID, muPage1.Content[1].ID)
	}

	// Verify native & Komga API diagnostic surfaces.
	var muNative app.Series
	doJSON(http.MethodGet, "/comics/api/v1/series/ser-mix-unk", readerAuth, "", &muNative)
	if muNative.Diagnostics == nil || !muNative.Diagnostics.MixedUnknownChapterRange || muNative.Diagnostics.Code != string(domain.EventSeriesRangeAmbiguous) {
		t.Fatalf("native ser-mix-unk diagnostics = %+v", muNative.Diagnostics)
	}
	var muNativeVol app.Volume
	doJSON(http.MethodGet, "/comics/api/v1/volumes/mu-unk-a", readerAuth, "", &muNativeVol)
	if muNativeVol.NumberSortBand == nil || *muNativeVol.NumberSortBand != domain.NumberSortBandUnknownRange || muNativeVol.ChapterRangeSource != nil {
		t.Fatalf("native mu-unk-a = %+v, want UNKNOWN_RANGE band and nil source", muNativeVol)
	}
	muSerResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-mix-unk", readerAuth, "", nil)
	if muSerResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
		t.Fatalf("komga GET series missing diagnostic header, got %q", muSerResp.Header.Get(komga.DiagnosticHeader))
	}
	muBookResp := doJSON(http.MethodGet, "/comics/komga/api/v1/books/mu-unk-a", readerAuth, "", nil)
	if muBookResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
		t.Fatalf("komga GET book missing diagnostic header, got %q", muBookResp.Header.Get(komga.DiagnosticHeader))
	}
	var muSum komga.TachiyomiReadProgressV2Dto
	muSumResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-mix-unk/read-progress/tachiyomi", readerAuth, "", &muSum)
	if muSumResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
		t.Fatalf("komga GET tachiyomi missing diagnostic header, got %q", muSumResp.Header.Get(komga.DiagnosticHeader))
	}

	// Restricted reader cannot see chapters, so ser-mix-unk projects as volume-only with zero leakage.
	var kidMuBooks komga.SpringPage[komga.BookDto]
	kidMuResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-mix-unk/books?sort=metadata.numberSort,asc", kidAuth, "", &kidMuBooks)
	if kidMuResp.StatusCode != http.StatusOK || kidMuResp.Header.Get(komga.DiagnosticHeader) != "" {
		t.Fatalf("restricted ser-mix-unk = (%d, diag=%q), want (200, empty diag)", kidMuResp.StatusCode, kidMuResp.Header.Get(komga.DiagnosticHeader))
	}
	if len(kidMuBooks.Content) != 3 || kidMuBooks.Content[0].ID != "mu-v1" || kidMuBooks.Content[0].Metadata.NumberSort != 1 || kidMuBooks.Content[1].ID != "mu-unk-a" || kidMuBooks.Content[1].Metadata.NumberSort != 2 {
		t.Fatalf("restricted ser-mix-unk leaked mixed ordering: %+v", kidMuBooks.Content)
	}

	// Unknown-range volume can complete on its own without inferring chapter completion, and emits series.range_ambiguous.
	putUnkA := doJSON(http.MethodPut, "/comics/komga/api/v2/series/ser-mix-unk/read-progress/tachiyomi", readerAuth, fmt.Sprintf(`{"lastBookNumberSortRead":%v}`, unkASort), nil)
	if putUnkA.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT mu-unk-a watermark = %d, want 204", putUnkA.StatusCode)
	}
	if got := completedIDs("ser-mix-unk"); !slices.Equal(got, []string{"mu-unk-a"}) {
		t.Fatalf("after mu-unk-a watermark completed = %v, want [mu-unk-a] (no inferred chapter completion)", got)
	}
	var ambPayloadRaw []byte
	if err := db.QueryRow(ctx, `SELECT payload FROM domain_events WHERE kind = 'series.range_ambiguous' AND aggregate_id = 'ser-mix-unk'`).Scan(&ambPayloadRaw); err != nil {
		t.Fatalf("expected series.range_ambiguous event for ser-mix-unk: %v", err)
	}
	var ambPayload domain.SeriesRangeAmbiguousPayloadV1
	if err := json.Unmarshal(ambPayloadRaw, &ambPayload); err != nil {
		t.Fatalf("decode series.range_ambiguous payload: %v", err)
	}
	if ambPayload.SeriesID != "ser-mix-unk" || ambPayload.LibraryID != "lib-rng" || ambPayload.UnknownRangeVolumeCount != 2 || !slices.Equal(ambPayload.UnknownRangeVolumeIDs, []string{"mu-unk-a", "mu-unk-b"}) || ambPayload.Band != domain.NumberSortBandUnknownRange {
		t.Fatalf("unexpected series.range_ambiguous payload: %+v", ambPayload)
	}

	// Verify M1-AC26 volume-only v1-v30 (both all-unknown and partially-populated ranges): watermark 5 completes exactly v1-v5.
	for _, tc := range []string{"ser-vol-none", "ser-vol-part"} {
		t.Run(tc, func(t *testing.T) {
			var books komga.SpringPage[komga.BookDto]
			resp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/"+tc+"/books?unpaged=true", readerAuth, "", &books)
			if resp.StatusCode != http.StatusOK || len(books.Content) != 30 {
				t.Fatalf("%s books = (%d, %d), want (200, 30)", tc, resp.StatusCode, len(books.Content))
			}
			if resp.Header.Get(komga.DiagnosticHeader) != "" {
				t.Fatalf("%s unexpectedly set diagnostic header %q", tc, resp.Header.Get(komga.DiagnosticHeader))
			}
			for i := range 30 {
				want := float64(i + 1)
				if books.Content[i].Metadata.NumberSort != want {
					t.Fatalf("%s book[%d].numberSort = %v, want %v", tc, i, books.Content[i].Metadata.NumberSort, want)
				}
			}
			putResp := doJSON(http.MethodPut, "/comics/komga/api/v2/series/"+tc+"/read-progress/tachiyomi", readerAuth, `{"lastBookNumberSortRead":5}`, nil)
			if putResp.StatusCode != http.StatusNoContent {
				t.Fatalf("%s PUT watermark 5 = %d, want 204", tc, putResp.StatusCode)
			}
			var sum komga.TachiyomiReadProgressV2Dto
			sumResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/"+tc+"/read-progress/tachiyomi", readerAuth, "", &sum)
			if sumResp.Header.Get(komga.DiagnosticHeader) != "" {
				t.Fatalf("%s tracker unexpectedly set diagnostic header %q", tc, sumResp.Header.Get(komga.DiagnosticHeader))
			}
			if sum.BooksCount != 30 || sum.BooksReadCount != 5 || sum.BooksUnreadCount != 25 || sum.LastReadContinuousNumberSort != 5 || sum.MaxNumberSort != 30 {
				t.Fatalf("%s tracker after watermark 5 = %+v", tc, sum)
			}
			prefix := "vn"
			if tc == "ser-vol-part" {
				prefix = "vp"
			}
			want := make([]string, 0, 5)
			for i := 1; i <= 5; i++ {
				want = append(want, fmt.Sprintf("%s-v%02d", prefix, i))
			}
			if got := completedIDs(tc); !slices.Equal(got, want) {
				t.Fatalf("%s completed IDs = %v, want %v", tc, got, want)
			}
			var amb int
			_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'series.range_ambiguous' AND aggregate_id = $1`, tc).Scan(&amb)
			if amb != 0 {
				t.Fatalf("%s emitted %d series.range_ambiguous events, want 0", tc, amb)
			}
		})
	}

	// Finding 1 regression: chapter at 0 marks unknown-range band unrepresentable; initial PUT 0.0
	// must NOT complete unknown-range volumes, while explicit per-book PATCH still completes them.
	t.Run("chapter_at_zero_unrepresentable_and_put_zero_safe", func(t *testing.T) {
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-zero', 'lib-rng', 'Zero Chapter Mixed', 'Zero Chapter Mixed', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
		seedBook("ser-zero", "z-unk", "VOLUME", 1, 1, nil, nil, nil, "")
		seedBook("ser-zero", "z-c0", "CHAPTER", 0, 0, nil, nil, nil, "")

		var zNative app.Series
		doJSON(http.MethodGet, "/comics/api/v1/series/ser-zero", readerAuth, "", &zNative)
		if zNative.Diagnostics == nil || !zNative.Diagnostics.MixedUnknownChapterRange || !zNative.Diagnostics.PrecisionExhausted {
			t.Fatalf("ser-zero native diagnostics = %+v, want mixed + precision_exhausted", zNative.Diagnostics)
		}
		var zNativeVol app.Volume
		doJSON(http.MethodGet, "/comics/api/v1/volumes/z-unk", readerAuth, "", &zNativeVol)
		if zNativeVol.NumberSortBand == nil || *zNativeVol.NumberSortBand != domain.NumberSortBandUnknownRangeUnrepresentable {
			t.Fatalf("z-unk band = %+v, want %q", zNativeVol.NumberSortBand, domain.NumberSortBandUnknownRangeUnrepresentable)
		}
		var zBooks komga.SpringPage[komga.BookDto]
		zBooksResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-zero/books?sort=metadata.numberSort,asc", readerAuth, "", &zBooks)
		if zBooksResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable {
			t.Fatalf("ser-zero books header = %q, want %q", zBooksResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRangeUnrepresentable)
		}
		if len(zBooks.Content) != 2 || zBooks.Content[0].ID != "z-unk" || zBooks.Content[1].ID != "z-c0" || !(zBooks.Content[0].Metadata.NumberSort < zBooks.Content[1].Metadata.NumberSort) {
			t.Fatalf("ser-zero order = %+v, want z-unk before z-c0", zBooks.Content)
		}
		zSumResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-zero/read-progress/tachiyomi", readerAuth, "", nil)
		if zSumResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable {
			t.Fatalf("ser-zero tracker header = %q, want %q", zSumResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRangeUnrepresentable)
		}
		putZero := doJSON(http.MethodPut, "/comics/komga/api/v2/series/ser-zero/read-progress/tachiyomi", readerAuth, `{"lastBookNumberSortRead":0.0}`, nil)
		if putZero.StatusCode != http.StatusNoContent {
			t.Fatalf("PUT 0.0 on ser-zero = %d, want 204", putZero.StatusCode)
		}
		if got := completedIDs("ser-zero"); len(got) != 0 {
			t.Fatalf("PUT 0.0 completed books on ser-zero (must skip both z-unk and chapter z-c0): %v", got)
		}
		// Per-book PATCH still completes both z-unk and chapter z-c0 explicitly.
		patchUnk := doJSON(http.MethodPatch, "/comics/komga/api/v1/books/z-unk/read-progress", readerAuth, `{"page":3,"completed":true}`, nil)
		if patchUnk.StatusCode != http.StatusNoContent {
			t.Fatalf("PATCH z-unk completed = %d, want 204", patchUnk.StatusCode)
		}
		patchCh0 := doJSON(http.MethodPatch, "/comics/komga/api/v1/books/z-c0/read-progress", readerAuth, `{"page":3,"completed":true}`, nil)
		if patchCh0.StatusCode != http.StatusNoContent {
			t.Fatalf("PATCH z-c0 completed = %d, want 204", patchCh0.StatusCode)
		}
		if got := completedIDs("ser-zero"); !slices.Equal(got, []string{"z-c0", "z-unk"}) {
			t.Fatalf("expected [z-c0 z-unk] completed after explicit PATCH, got %v", got)
		}
	})

	// Finding 1b & 3b regressions:
	// - Chapter at 0.0014 leaves zero 3-decimal slots below its client-converted 0.001 value,
	//   so unknown volumes are diagnosed unrepresentable and skipped on PUT 0.001.
	// - Empty eligible tracker result still preserves mixed-range diagnostic headers.
	t.Run("fractional_chapter_0014_and_empty_eligible_tracker_diag", func(t *testing.T) {
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-frac', 'lib-rng', 'Frac Chapter Mixed', 'Frac Chapter Mixed', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
		seedBook("ser-frac", "f-unk", "VOLUME", 1, 1, nil, nil, nil, "")
		seedBook("ser-frac", "f-c0014", "CHAPTER", 0.0014, 0.0014, nil, nil, nil, "")

		var fBooks komga.SpringPage[komga.BookDto]
		fBooksResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-frac/books?sort=metadata.numberSort,asc", readerAuth, "", &fBooks)
		if fBooksResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable {
			t.Fatalf("ser-frac books header = %q, want %q", fBooksResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRangeUnrepresentable)
		}
		if len(fBooks.Content) != 2 || fBooks.Content[0].ID != "f-unk" || fBooks.Content[1].ID != "f-c0014" || !(fBooks.Content[0].Metadata.NumberSort < 0.0014) {
			t.Fatalf("ser-frac order = %+v, want f-unk (<0.0014) before f-c0014", fBooks.Content)
		}
		fSumResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-frac/read-progress/tachiyomi", readerAuth, "", nil)
		if fSumResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable {
			t.Fatalf("ser-frac tracker header = %q, want %q", fSumResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRangeUnrepresentable)
		}
		putFrac := doJSON(http.MethodPut, "/comics/komga/api/v2/series/ser-frac/read-progress/tachiyomi", readerAuth, `{"lastBookNumberSortRead":0.001}`, nil)
		if putFrac.StatusCode != http.StatusNoContent {
			t.Fatalf("PUT 0.001 on ser-frac = %d, want 204", putFrac.StatusCode)
		}
		if got := completedIDs("ser-frac"); len(got) != 0 {
			t.Fatalf("PUT 0.001 completed books on ser-frac (ambiguous 3dp collision): %v", got)
		}
		// Explicit per-book PATCH completes chapter 0.0014 without completing unknown volume f-unk.
		if pResp := doJSON(http.MethodPatch, "/comics/komga/api/v1/books/f-c0014/read-progress", readerAuth, `{"page":3,"completed":true}`, nil); pResp.StatusCode != http.StatusNoContent {
			t.Fatalf("PATCH f-c0014 completed = %d, want 204", pResp.StatusCode)
		}
		if got := completedIDs("ser-frac"); !slices.Equal(got, []string{"f-c0014"}) {
			t.Fatalf("expected only [f-c0014] completed after chapter PATCH, got %v", got)
		}
		var fracSum komga.TachiyomiReadProgressV2Dto
		fAfterCh := doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-frac/read-progress/tachiyomi", readerAuth, "", &fracSum)
		if fAfterCh.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable || fracSum.BooksReadCount != 1 || fracSum.BooksUnreadCount != 1 || fracSum.LastReadContinuousNumberSort != 0 {
			t.Fatalf("ser-frac tracker after chapter PATCH = (diag=%q, %+v), want unrepresentable diag, read=1, unread=1, continuous=0", fAfterCh.Header.Get(komga.DiagnosticHeader), fracSum)
		}
		// Explicit per-book PATCH also completes f-unk independently; continuous watermark then advances to 0.0014.
		if pResp := doJSON(http.MethodPatch, "/comics/komga/api/v1/books/f-unk/read-progress", readerAuth, `{"page":3,"completed":true}`, nil); pResp.StatusCode != http.StatusNoContent {
			t.Fatalf("PATCH f-unk completed = %d, want 204", pResp.StatusCode)
		}
		doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-frac/read-progress/tachiyomi", readerAuth, "", &fracSum)
		if fracSum.BooksReadCount != 2 || fracSum.BooksUnreadCount != 0 || fracSum.LastReadContinuousNumberSort != 0.0014 {
			t.Fatalf("ser-frac tracker after both PATCHes = %+v, want read=2 unread=0 continuous=0.0014", fracSum)
		}
		// Higher unambiguous watermark (PUT 0.002) completes representable fractional chapter 0.0014 while still skipping unrepresentable unknown volume.
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-frac-hi', 'lib-rng', 'Frac Higher Watermark', 'Frac Higher Watermark', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
		seedBook("ser-frac-hi", "fh-unk", "VOLUME", 1, 1, nil, nil, nil, "")
		seedBook("ser-frac-hi", "fh-c0014", "CHAPTER", 0.0014, 0.0014, nil, nil, nil, "")
		seedBook("ser-frac-hi", "fh-c002", "CHAPTER", 0.002, 0.002, nil, nil, nil, "")
		if pResp := doJSON(http.MethodPut, "/comics/komga/api/v2/series/ser-frac-hi/read-progress/tachiyomi", readerAuth, `{"lastBookNumberSortRead":0.002}`, nil); pResp.StatusCode != http.StatusNoContent {
			t.Fatalf("PUT 0.002 on ser-frac-hi = %d, want 204", pResp.StatusCode)
		}
		if got := completedIDs("ser-frac-hi"); !slices.Equal(got, []string{"fh-c0014", "fh-c002"}) {
			t.Fatalf("PUT 0.002 on ser-frac-hi completed = %v, want [fh-c0014 fh-c002] (fh-unk skipped)", got)
		}

		// Empty eligible tracker result (all authorized members missing) still emits diagnostic.
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-empty-trk', 'lib-rng', 'Empty Eligible Mixed', 'Empty Eligible Mixed', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ('em-unk', 'lib-rng', 'VOLUME', 1, 'em-unk', 0, $1, $1), ('em-c10', 'lib-rng', 'CHAPTER', 10, 'em-c10', 0, $1, $1)`, now)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-empty-trk', 'em-unk', true, 'SERIES', 1, 'MANUAL'), ('ser-empty-trk', 'em-c10', true, 'SERIES', 10, 'MANUAL')`)
		var emptySum komga.TachiyomiReadProgressV2Dto
		emResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/ser-empty-trk/read-progress/tachiyomi", readerAuth, "", &emptySum)
		if emResp.StatusCode != http.StatusOK || emResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
			t.Fatalf("ser-empty-trk tracker = (%d, diag=%q), want (200, %q)", emResp.StatusCode, emResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRange)
		}
		if emptySum.BooksCount != 0 {
			t.Fatalf("ser-empty-trk booksCount = %d, want 0", emptySum.BooksCount)
		}
	})

	// Finding 2 regression: missing and unusable (0-page, no-digest) authorized chapters keep
	// catalogue output, SQL order, and tracker GET/PUT on one shared numbering context while
	// preserving restricted-reader isolation and progress-write asset eligibility.
	t.Run("missing_and_unusable_chapter_shared_numbering_context", func(t *testing.T) {
		for _, chMode := range []string{"missing", "unusable"} {
			t.Run(chMode, func(t *testing.T) {
				serID := "ser-ch-" + chMode
				v1ID := chMode + "-v1"
				v2ID := chMode + "-v2"
				chID := chMode + "-c10"
				mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ($1, 'lib-rng', $2, $2, 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $3, $3)`, serID, "SharedCtx "+chMode, now)
				mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-rng-all', 'SERIES', $1)`, serID)
				seedBook(serID, v1ID, "VOLUME", 1, 1, nil, nil, nil, "lbl-rng-all")
				seedBook(serID, v2ID, "VOLUME", 2, 2, nil, nil, nil, "lbl-rng-all")
				mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, 'lib-rng', 'CHAPTER', 10, $1, 0, $2, $2)`, chID, now)
				mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ($1, $2, true, 'SERIES', 10, 'MANUAL')`, serID, chID)
				mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-rng-ch', 'VOLUME', $1)`, chID)
				if chMode == "unusable" {
					mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-rng', convert_to($3, 'UTF8'), $3, lower($3), 10, $4, 'CBZ', 0, $4, $4)`,
						"ast-"+chID, chID, chID+".cbz", now)
				}

				var books komga.SpringPage[komga.BookDto]
				bResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/"+serID+"/books?sort=metadata.numberSort,asc", readerAuth, "", &books)
				if bResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
					t.Fatalf("%s books header = %q, want %q", chMode, bResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRange)
				}
				if len(books.Content) < 2 || books.Content[0].ID != v1ID || books.Content[0].Metadata.NumberSort != 0.001 || books.Content[1].ID != v2ID || books.Content[1].Metadata.NumberSort != 0.002 {
					t.Fatalf("%s books = %+v, want [%s=0.001, %s=0.002]", chMode, books.Content, v1ID, v2ID)
				}

				var sum komga.TachiyomiReadProgressV2Dto
				sResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/"+serID+"/read-progress/tachiyomi", readerAuth, "", &sum)
				if sResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRange {
					t.Fatalf("%s tracker header = %q, want %q", chMode, sResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRange)
				}
				if sum.BooksCount != 2 || sum.MaxNumberSort != 0.002 {
					t.Fatalf("%s tracker before = %+v, want booksCount=2 maxNumberSort=0.002", chMode, sum)
				}

				putResp := doJSON(http.MethodPut, "/comics/komga/api/v2/series/"+serID+"/read-progress/tachiyomi", readerAuth, `{"lastBookNumberSortRead":0.001}`, nil)
				if putResp.StatusCode != http.StatusNoContent {
					t.Fatalf("%s PUT 0.001 = %d, want 204", chMode, putResp.StatusCode)
				}
				if got := completedIDs(serID); !slices.Equal(got, []string{v1ID}) {
					t.Fatalf("%s completed = %v, want [%s]", chMode, got, v1ID)
				}
				doJSON(http.MethodGet, "/comics/komga/api/v2/series/"+serID+"/read-progress/tachiyomi", readerAuth, "", &sum)
				if sum.BooksReadCount != 1 || sum.BooksUnreadCount != 1 || sum.LastReadContinuousNumberSort != 0.001 {
					t.Fatalf("%s tracker after = %+v, want read=1 unread=1 continuous=0.001", chMode, sum)
				}

				// Restricted reader cannot see the missing/unusable chapter, so sees volume-only positions.
				var kidBooks komga.SpringPage[komga.BookDto]
				kbResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/"+serID+"/books?sort=metadata.numberSort,asc", kidAuth, "", &kidBooks)
				if kbResp.Header.Get(komga.DiagnosticHeader) != "" {
					t.Fatalf("%s restricted books leaked diag %q", chMode, kbResp.Header.Get(komga.DiagnosticHeader))
				}
				if len(kidBooks.Content) != 2 || kidBooks.Content[0].Metadata.NumberSort != 1 || kidBooks.Content[1].Metadata.NumberSort != 2 {
					t.Fatalf("%s restricted books = %+v, want positions [1, 2]", chMode, kidBooks.Content)
				}
				var kidSum komga.TachiyomiReadProgressV2Dto
				ksResp := doJSON(http.MethodGet, "/comics/komga/api/v2/series/"+serID+"/read-progress/tachiyomi", kidAuth, "", &kidSum)
				if ksResp.Header.Get(komga.DiagnosticHeader) != "" || kidSum.MaxNumberSort != 2 {
					t.Fatalf("%s restricted tracker = (diag=%q, %+v), want no diag and max=2", chMode, ksResp.Header.Get(komga.DiagnosticHeader), kidSum)
				}
			})
		}
	})

	// Finding 3 regression: GET /books and POST /books/list honor explicit metadata.numberSort
	// sorting by emitted primary-series values across page boundaries (including standalones).
	t.Run("books_endpoints_sort_by_emitted_numbersort_across_pages", func(t *testing.T) {
		sortRoot := t.TempDir()
		mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-sort', 'Sort Library', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
		mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-sort', 'lib-sort', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, sortRoot)
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-sort-mix', 'lib-sort', 'Sort Mixed', 'Sort Mixed', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)

		seedSortBook := func(seriesID, volID, kind string, num, pos float64, cs, ce *float64, src *string) {
			t.Helper()
			fname := volID + ".cbz"
			mustExec(`INSERT INTO volumes (id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source, title, page_count, created_at, updated_at) VALUES ($1, 'lib-sort', $2, $3, $4, $5, $6, $1, 3, $7, $7)`,
				volID, kind, num, cs, ce, src, now)
			if seriesID != "" {
				mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ($1, $2, true, 'SERIES', $3, 'MANUAL')`, seriesID, volID, pos)
			}
			mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-sort', convert_to($3, 'UTF8'), $3, lower($3), 100, $4, 'CBZ', 3, $4, $4)`,
				"ast-"+volID, volID, fname, now)
			mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`,
				"ast-"+volID, fmt.Sprintf("%016x", 9000+int(num*10)+len(volID)), now)
		}
		// Intrinsic v.number order would be [1, 2, 3, 5, 11]; emitted numberSort order is [0.001, 0.002, 5, 10, 11].
		seedSortBook("ser-sort-mix", "sb-v1-known", "VOLUME", 1, 1, f64(1), f64(10), manualSrc)
		seedSortBook("ser-sort-mix", "sb-v2-unk", "VOLUME", 2, 2, nil, nil, nil)
		seedSortBook("ser-sort-mix", "sb-v3-unk", "VOLUME", 3, 3, nil, nil, nil)
		seedSortBook("ser-sort-mix", "sb-c11", "CHAPTER", 11, 11, nil, nil, nil)
		seedSortBook("", "sb-standalone", "VOLUME", 5, 5, nil, nil, nil)

		wantAscIDs := []string{"sb-v2-unk", "sb-v3-unk", "sb-standalone", "sb-v1-known", "sb-c11"}
		wantAscSorts := []float64{0.001, 0.002, 5, 10, 11}
		postBody := `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"lib-sort"}},{"deleted":{"operator":"isFalse"}}]}}`

		for _, mode := range []string{"GET", "POST"} {
			t.Run(mode, func(t *testing.T) {
				var gotIDs []string
				var gotSorts []float64
				for page := 0; page < 3; page++ {
					var p komga.SpringPage[komga.BookDto]
					if mode == "GET" {
						resp := doJSON(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/books?library_id=lib-sort&sort=metadata.numberSort,asc&page=%d&size=2", page), readerAuth, "", &p)
						if resp.StatusCode != http.StatusOK {
							t.Fatalf("GET books page %d = %d", page, resp.StatusCode)
						}
					} else {
						resp := doJSON(http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/books/list?sort=metadata.numberSort,asc&page=%d&size=2", page), readerAuth, postBody, &p)
						if resp.StatusCode != http.StatusOK {
							t.Fatalf("POST books/list page %d = %d", page, resp.StatusCode)
						}
					}
					for _, b := range p.Content {
						gotIDs = append(gotIDs, b.ID)
						gotSorts = append(gotSorts, b.Metadata.NumberSort)
					}
				}
				if !slices.Equal(gotIDs, wantAscIDs) || !slices.Equal(gotSorts, wantAscSorts) {
					t.Fatalf("%s ascending paged order = (%v, %v), want (%v, %v)", mode, gotIDs, gotSorts, wantAscIDs, wantAscSorts)
				}

				var descPage komga.SpringPage[komga.BookDto]
				if mode == "GET" {
					doJSON(http.MethodGet, "/comics/komga/api/v1/books?library_id=lib-sort&sort=metadata.numberSort,desc&page=0&size=2", readerAuth, "", &descPage)
				} else {
					doJSON(http.MethodPost, "/comics/komga/api/v1/books/list?sort=metadata.numberSort,desc&page=0&size=2", readerAuth, postBody, &descPage)
				}
				if len(descPage.Content) != 2 || descPage.Content[0].ID != "sb-c11" || descPage.Content[1].ID != "sb-v1-known" {
					t.Fatalf("%s desc page 0 = %+v, want [sb-c11, sb-v1-known]", mode, descPage.Content)
				}
			})
		}
	})

	// Finding 2b regression: ALLOW reader sees a book via an allowed secondary series while
	// its primary series is outside ALLOW. Both the primary sort value and tie-break must
	// ignore the invisible primary membership and fall back to intrinsic v.number across pages.
	t.Run("books_sort_hidden_primary_allow_reader_across_pages", func(t *testing.T) {
		allowRoot := t.TempDir()
		mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-allow-sort', 'Allow Sort Library', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
		mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-allow-sort', 'lib-allow-sort', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, allowRoot)
		allowUser := createTestUserWithPassword(ctx, t, userRepo, "sortallow", "allow-pass-123", domain.RoleRestrictedReaderID)
		mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-sort-allow', 'sort-allow', 'SERVER')`)
		mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-sort-allow', 'ALLOW')`, allowUser.ID)
		allowAuth := komgaBasicHeader("sortallow", "allow-pass-123")

		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
			('ser-sh-hidden', 'lib-allow-sort', 'Hidden Primary', 'Hidden Primary', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
			('ser-sh-allowed', 'lib-allow-sort', 'Allowed Secondary', 'Allowed Secondary', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
		mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-sort-allow', 'SERIES', 'ser-sh-allowed')`)

		seedAllowBook := func(volID, kind string, num float64) {
			t.Helper()
			fname := volID + ".cbz"
			mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, 'lib-allow-sort', $2, $3, $1, 3, $4, $4)`,
				volID, kind, num, now)
			mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-allow-sort', convert_to($3, 'UTF8'), $3, lower($3), 100, $4, 'CBZ', 3, $4, $4)`,
				"ast-"+volID, volID, fname, now)
			mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`,
				"ast-"+volID, fmt.Sprintf("%016x", 12000+int(num*10)+len(volID)), now)
		}
		// Hidden primary series is mixed and assigns position 100 to sec-hidden-prim (intrinsic number 1).
		seedAllowBook("sh-hid-c10", "CHAPTER", 10)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-sh-hidden', 'sh-hid-c10', true, 'SERIES', 10, 'MANUAL')`)
		seedAllowBook("sec-hidden-prim", "VOLUME", 1)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
			('ser-sh-hidden', 'sec-hidden-prim', true, 'SERIES', 100, 'MANUAL'),
			('ser-sh-allowed', 'sec-hidden-prim', false, 'SERIES', 2, 'MANUAL')`)
		// Standalone tie-break control at number 1: with invisible primary pos nulled, tie-break uses id ASC
		// ('sb-tie-b' < 'sec-hidden-prim'), NOT leaked membership_position 100 ahead of NULL.
		seedAllowBook("sb-tie-b", "VOLUME", 1)
		mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-sort-allow', 'VOLUME', 'sb-tie-b')`)
		// Allowed primary control at position 3 and standalone at 5.
		seedAllowBook("sb-allow-ctrl", "VOLUME", 3)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-sh-allowed', 'sb-allow-ctrl', true, 'SERIES', 3, 'MANUAL')`)
		seedAllowBook("sb-allow-st5", "VOLUME", 5)
		mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-sort-allow', 'VOLUME', 'sb-allow-st5')`)

		wantAscIDs := []string{"sb-tie-b", "sec-hidden-prim", "sb-allow-ctrl", "sb-allow-st5"}
		wantAscSorts := []float64{1, 1, 3, 5}
		wantDescIDs := []string{"sb-allow-st5", "sb-allow-ctrl", "sb-tie-b", "sec-hidden-prim"}
		postBody := `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"lib-allow-sort"}},{"deleted":{"operator":"isFalse"}}]}}`

		for _, mode := range []string{"GET", "POST"} {
			t.Run(mode, func(t *testing.T) {
				var ascIDs, descIDs []string
				var ascSorts []float64
				for page := 0; page < 2; page++ {
					var p komga.SpringPage[komga.BookDto]
					if mode == "GET" {
						doJSON(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/books?library_id=lib-allow-sort&sort=metadata.numberSort,asc&page=%d&size=2", page), allowAuth, "", &p)
					} else {
						doJSON(http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/books/list?sort=metadata.numberSort,asc&page=%d&size=2", page), allowAuth, postBody, &p)
					}
					for _, b := range p.Content {
						ascIDs = append(ascIDs, b.ID)
						ascSorts = append(ascSorts, b.Metadata.NumberSort)
					}

					var dp komga.SpringPage[komga.BookDto]
					if mode == "GET" {
						doJSON(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/books?library_id=lib-allow-sort&sort=metadata.numberSort,desc&page=%d&size=2", page), allowAuth, "", &dp)
					} else {
						doJSON(http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/books/list?sort=metadata.numberSort,desc&page=%d&size=2", page), allowAuth, postBody, &dp)
					}
					for _, b := range dp.Content {
						descIDs = append(descIDs, b.ID)
					}
				}
				if !slices.Equal(ascIDs, wantAscIDs) || !slices.Equal(ascSorts, wantAscSorts) {
					t.Fatalf("%s allow asc paged order = (%v, %v), want (%v, %v)", mode, ascIDs, ascSorts, wantAscIDs, wantAscSorts)
				}
				if !slices.Equal(descIDs, wantDescIDs) {
					t.Fatalf("%s allow desc paged order = %v, want %v", mode, descIDs, wantDescIDs)
				}
			})
		}
	})

	// Finding 2 regression at 6a68249: math.Nextafter(0.117, 0) yields capacity 115 in both
	// Go and SQL. With 116 unknown volumes, the fallback branch runs in both layers so rank-3
	// unknown volume (0.0029999999999999996) sorts strictly before a known-range volume ending
	// at 0.003 even when the known volume has an earlier membership position across pages.
	t.Run("milli_unit_boundary_0117_go_sql_parity_across_pages", func(t *testing.T) {
		bndRoot := t.TempDir()
		mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-bnd', 'Boundary Library', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
		mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-bnd', 'lib-bnd', convert_to($1, 'UTF8'), $1, lower($1), 'ONLINE')`, bndRoot)
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-bnd', 'lib-bnd', 'Boundary 0117', 'Boundary 0117', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)

		seedBnd := func(volID, kind string, num, pos float64, cs, ce *float64, src *string) {
			t.Helper()
			fname := volID + ".cbz"
			mustExec(`INSERT INTO volumes (id, library_id, kind, number, chapter_start, chapter_end, chapter_range_source, title, page_count, created_at, updated_at) VALUES ($1, 'lib-bnd', $2, $3, $4, $5, $6, $1, 3, $7, $7)`,
				volID, kind, num, cs, ce, src, now)
			mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-bnd', $1, true, 'SERIES', $2, 'MANUAL')`, volID, pos)
			mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-bnd', convert_to($3, 'UTF8'), $3, lower($3), 100, $4, 'CBZ', 3, $4, $4)`,
				"ast-"+volID, volID, fname, now)
			mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', $2, true, 'SCAN', $3)`,
				"ast-"+volID, fmt.Sprintf("%016x", 20000+int(pos*100)), now)
		}

		near0117 := math.Nextafter(0.117, 0)
		seedBnd("bnd-ch", "CHAPTER", near0117, near0117, nil, nil, nil)
		// Earlier membership position (0.5) than bnd-u003 (3.0), known range ending at 0.003.
		seedBnd("bnd-known-0003", "VOLUME", 0.5, 0.5, f64(0.001), f64(0.003), manualSrc)
		for i := 1; i <= 116; i++ {
			seedBnd(fmt.Sprintf("bnd-u%03d", i), "VOLUME", float64(i), float64(i), nil, nil, nil)
		}

		wantFirst4 := []string{"bnd-u001", "bnd-u002", "bnd-u003", "bnd-known-0003"}
		postBody := `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"lib-bnd"}},{"deleted":{"operator":"isFalse"}}]}}`
		for _, mode := range []string{"GET", "POST"} {
			t.Run(mode, func(t *testing.T) {
				var gotIDs []string
				var gotSorts []float64
				for page := 0; page < 2; page++ {
					var p komga.SpringPage[komga.BookDto]
					if mode == "GET" {
						resp := doJSON(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/books?library_id=lib-bnd&sort=metadata.numberSort,asc&page=%d&size=2", page), readerAuth, "", &p)
						if resp.StatusCode != http.StatusOK {
							t.Fatalf("GET page %d = %d", page, resp.StatusCode)
						}
					} else {
						resp := doJSON(http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/books/list?sort=metadata.numberSort,asc&page=%d&size=2", page), readerAuth, postBody, &p)
						if resp.StatusCode != http.StatusOK {
							t.Fatalf("POST page %d = %d", page, resp.StatusCode)
						}
					}
					for _, b := range p.Content {
						gotIDs = append(gotIDs, b.ID)
						gotSorts = append(gotSorts, b.Metadata.NumberSort)
					}
				}
				if !slices.Equal(gotIDs, wantFirst4) {
					t.Fatalf("%s first 4 IDs = %v (sorts=%v), want %v", mode, gotIDs, gotSorts, wantFirst4)
				}
				if !(gotSorts[0] < gotSorts[1] && gotSorts[1] < gotSorts[2] && gotSorts[2] < gotSorts[3] && gotSorts[3] == 0.003) {
					t.Fatalf("%s first 4 sorts not strictly increasing to 0.003: %v", mode, gotSorts)
				}
			})
		}

		// Also verify series-scoped endpoint emits the unrepresentable diagnostic header and matching order.
		var sb komga.SpringPage[komga.BookDto]
		sbResp := doJSON(http.MethodGet, "/comics/komga/api/v1/series/ser-bnd/books?sort=metadata.numberSort,asc&page=1&size=2", readerAuth, "", &sb)
		if sbResp.Header.Get(komga.DiagnosticHeader) != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable {
			t.Fatalf("ser-bnd diag = %q, want %q", sbResp.Header.Get(komga.DiagnosticHeader), komga.DiagnosticMixedUnknownChapterRangeUnrepresentable)
		}
		if len(sb.Content) != 2 || sb.Content[0].ID != "bnd-u003" || sb.Content[1].ID != "bnd-known-0003" || !(sb.Content[0].Metadata.NumberSort < sb.Content[1].Metadata.NumberSort) {
			t.Fatalf("ser-bnd page 1 = %+v, want [bnd-u003 < bnd-known-0003]", sb.Content)
		}
	})
}

func TestDaemonKomgaPaginationBoundariesAndAuth(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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

	pool := db.Pool
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec %s: %v", sql, err)
		}
	}

	now := time.Now().UTC().Truncate(time.Second)
	user := createTestUserWithPassword(ctx, t, userRepo, "pgreader", "pg-pass-123", domain.RoleReaderID)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-pg-nsfw', 'nsfw', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-pg-nsfw', 'RESTRICT')`, user.ID)

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-pg', 'PG Lib', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-pg-2', 'PG Lib 2', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now.Add(time.Minute))
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-pg', 'lib-pg', convert_to('/tmp/pg-lib', 'UTF8'), '/tmp/pg-lib', '/tmp/pg-lib', 'ONLINE')`)

	// 5 visible series + 1 restricted series hidden from pgreader.
	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("ser-pg-%d", i)
		title := fmt.Sprintf("Alpha %02d", i)
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ($1, 'lib-pg', $2, $3, 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $4, $4)`,
			id, title, strings.ToLower(title), now.Add(time.Duration(i)*time.Minute))
	}
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-pg-hidden', 'lib-pg', 'Alpha 00 Hidden', 'alpha 00 hidden', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-pg-nsfw', 'SERIES', 'ser-pg-hidden')`)

	// Inside ser-pg-1: 4 visible books + 1 restricted-only book + 1 truly missing book.
	for i := 1; i <= 4; i++ {
		vid := fmt.Sprintf("vol-pg-%d", i)
		aid := fmt.Sprintf("ast-pg-%d", i)
		rel := fmt.Sprintf("Alpha 01 v%02d.cbz", i)
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, 'lib-pg', 'VOLUME', $2, '', 10, $3, $3)`, vid, float64(i), now)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-pg-1', $1, true, 'VOLUME', $2, 'RESOLVER')`, vid, float64(i))
		mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-pg', convert_to($3, 'UTF8'), $3, lower($3), 100, $4, 'CBZ', 10, $4, $4)`, aid, vid, rel, now)
	}
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ('vol-pg-restr', 'lib-pg', 'VOLUME', 5, '', 10, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-pg-1', 'vol-pg-restr', true, 'VOLUME', 5, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ('ast-pg-restr', 'vol-pg-restr', 'root-pg', convert_to('Hidden.cbz', 'UTF8'), 'Hidden.cbz', 'hidden.cbz', 100, $1, 'CBZ', 10, $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-pg-nsfw', 'ASSET', 'ast-pg-restr')`)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ('vol-pg-miss', 'lib-pg', 'VOLUME', 6, '', 0, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-pg-1', 'vol-pg-miss', true, 'VOLUME', 6, 'RESOLVER')`)

	authHdr := komgaBasicHeader("pgreader", "pg-pass-123")
	client := ts.Client()
	doReq := func(method, target, body string) (*http.Response, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+target, rdr)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, target, err)
		}
		req.Header.Set("Authorization", authHdr)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, target, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, raw
	}

	// Series pagination across GET, POST, and native /api/v1/series excludes restricted series from totals and pages.
	var seenSeries []string
	for page := range 4 {
		var sp komga.SpringPage[komga.SeriesDto]
		resp, raw := doReq(http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/series/list?page=%d&size=2&sort=metadata.titleSort,asc", page), `{}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST series/list page=%d = %d (%s)", page, resp.StatusCode, raw)
		}
		if err := json.Unmarshal(raw, &sp); err != nil {
			t.Fatalf("unmarshal series page=%d: %v", page, err)
		}
		if sp.TotalElements != 5 || sp.TotalPages != 3 {
			t.Fatalf("series page=%d totals = (%d, %d), want (5, 3)", page, sp.TotalElements, sp.TotalPages)
		}
		if page == 3 && (!sp.Empty || !sp.Last || sp.First || len(sp.Content) != 0) {
			t.Fatalf("series empty boundary page=3 = %+v", sp)
		}
		if page == 2 && (sp.Empty || !sp.Last || sp.First || len(sp.Content) != 1) {
			t.Fatalf("series final page=2 = %+v", sp)
		}
		for _, s := range sp.Content {
			seenSeries = append(seenSeries, s.ID)
		}
	}
	wantSeries := []string{"ser-pg-1", "ser-pg-2", "ser-pg-3", "ser-pg-4", "ser-pg-5"}
	if !slices.Equal(seenSeries, wantSeries) {
		t.Fatalf("POST series/list IDs = %v, want %v", seenSeries, wantSeries)
	}

	var natSeries app.SeriesPage
	natResp, natRaw := doReq(http.MethodGet, "/comics/api/v1/series?limit=999&offset=0", "")
	if natResp.StatusCode != http.StatusOK {
		t.Fatalf("GET native series = %d (%s)", natResp.StatusCode, natRaw)
	}
	if err := json.Unmarshal(natRaw, &natSeries); err != nil {
		t.Fatalf("unmarshal native series: %v", err)
	}
	if natSeries.TotalCount != 5 || natSeries.Limit != app.MaxLibraryPageLimit || len(natSeries.Items) != 5 {
		t.Fatalf("native series cap/auth mismatch: total=%d limit=%d len=%d", natSeries.TotalCount, natSeries.Limit, len(natSeries.Items))
	}

	// Books pagination excludes restricted-only and missing books from totals and pages.
	var seenBooks []string
	for page := range 3 {
		var bp komga.SpringPage[komga.BookDto]
		resp, raw := doReq(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/series/ser-pg-1/books?page=%d&size=2&media_status=READY&deleted=false", page), "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET series books page=%d = %d (%s)", page, resp.StatusCode, raw)
		}
		if err := json.Unmarshal(raw, &bp); err != nil {
			t.Fatalf("unmarshal books page=%d: %v", page, err)
		}
		if bp.TotalElements != 4 || bp.TotalPages != 2 {
			t.Fatalf("books page=%d totals = (%d, %d), want (4, 2)", page, bp.TotalElements, bp.TotalPages)
		}
		if page == 1 && (bp.Empty || !bp.Last || bp.First || len(bp.Content) != 2) {
			t.Fatalf("books exact-fit final page=1 = %+v", bp)
		}
		if page == 2 && (!bp.Empty || !bp.Last || bp.First || len(bp.Content) != 0) {
			t.Fatalf("books empty boundary page=2 = %+v", bp)
		}
		for _, b := range bp.Content {
			seenBooks = append(seenBooks, b.ID)
		}
	}
	wantBooks := []string{"vol-pg-1", "vol-pg-2", "vol-pg-3", "vol-pg-4"}
	if !slices.Equal(seenBooks, wantBooks) {
		t.Fatalf("series books IDs = %v, want %v", seenBooks, wantBooks)
	}

	// Komga libraries endpoint preserves array shape while supporting bounded continuation.
	for _, tc := range []struct {
		target  string
		wantIDs []string
	}{
		{target: "/comics/komga/api/v1/libraries", wantIDs: []string{"lib-pg", "lib-pg-2"}},
		{target: "/comics/komga/api/v1/libraries?page=0&size=1", wantIDs: []string{"lib-pg"}},
		{target: "/comics/komga/api/v1/libraries?page=1&size=1", wantIDs: []string{"lib-pg-2"}},
		{target: "/comics/komga/api/v1/libraries?page=2&size=1", wantIDs: []string{}},
	} {
		resp, raw := doReq(http.MethodGet, tc.target, "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d (%s)", tc.target, resp.StatusCode, raw)
		}
		var got []komga.LibraryDto
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal %s: %v", tc.target, err)
		}
		gotIDs := make([]string, len(got))
		for i, l := range got {
			gotIDs[i] = l.ID
		}
		if !slices.Equal(gotIDs, tc.wantIDs) {
			t.Fatalf("GET %s IDs = %v, want %v", tc.target, gotIDs, tc.wantIDs)
		}
	}

	// Overflowing page returns 400 on Komga REST (including /libraries) and OPDS.
	for _, target := range []string{
		"/comics/komga/api/v1/libraries?page=4611686018427387904&size=4",
		"/comics/komga/api/v1/series?page=4611686018427387904&size=4",
		"/comics/komga/api/v1/series/ser-pg-1/books?page=200000000&size=20",
		"/comics/komga/opds/v1.2/series?page=4611686018427387904&size=4",
	} {
		resp, raw := doReq(http.MethodGet, target, "")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET %s = %d (%s), want 400", target, resp.StatusCode, raw)
		}
	}

	// OPDS series feed preserves base path, excludes hidden series, and handles final -> empty boundary links.
	opdsFinalResp, opdsFinalRaw := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series?page=2&size=2", "")
	if opdsFinalResp.StatusCode != http.StatusOK {
		t.Fatalf("OPDS final page = %d (%s)", opdsFinalResp.StatusCode, opdsFinalRaw)
	}
	opdsFinalStr := string(opdsFinalRaw)
	if !strings.Contains(opdsFinalStr, "http://localhost:8080/comics/komga/opds/v1.2/series") ||
		strings.Contains(opdsFinalStr, `rel="next"`) ||
		!strings.Contains(opdsFinalStr, `rel="previous"`) ||
		strings.Contains(opdsFinalStr, "ser-pg-hidden") {
		t.Fatalf("unexpected OPDS final page XML: %s", opdsFinalStr)
	}

	opdsPastResp, opdsPastRaw := doReq(http.MethodGet, "/comics/komga/opds/v1.2/series?page=3&size=2", "")
	if opdsPastResp.StatusCode != http.StatusOK {
		t.Fatalf("OPDS past-end page = %d (%s)", opdsPastResp.StatusCode, opdsPastRaw)
	}
	opdsPastStr := string(opdsPastRaw)
	if strings.Contains(opdsPastStr, "<entry>") ||
		strings.Contains(opdsPastStr, `rel="next"`) ||
		!strings.Contains(opdsPastStr, `page=2`) {
		t.Fatalf("unexpected OPDS empty boundary page XML: %s", opdsPastStr)
	}
}

func TestDaemonKomgaStandaloneSeriesDiscovery(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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

	client := ts.Client()
	reader := createTestUserWithPassword(ctx, t, userRepo, "standalonereader", "reader-pass-123", domain.RoleReaderID)
	other := createTestUserWithPassword(ctx, t, userRepo, "standaloneother", "other-pass-123", domain.RoleReaderID)
	restricted := createTestUserWithPassword(ctx, t, userRepo, "standalonerestricted", "restr-pass-123", domain.RoleRestrictedReaderID)

	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-ds', 'Discovery', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-ds', 'lib-ds', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-ds-all', 'ds-all', 'SERVER'), ('lbl-ds-18', 'ds-18', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-ds-18', 'RESTRICT')`, reader.ID)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-ds-all', 'ALLOW'), ($1, 'lbl-ds-18', 'RESTRICT')`, restricted.ID)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-ds-b', 'lib-ds', 'Bravo Series', 'bravo series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-ds-d', 'lib-ds', 'Delta Series', 'delta series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-ds-all', 'SERIES', 'ser-ds-b')`)

	// Regular member volume in ser-ds-b, titled standalone, filename-only standalone,
	// restricted standalone, missing standalone, restricted-asset-only standalone, and secondary-only volume.
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-ds-reg', 'lib-ds', 'VOLUME', 1, 'Bravo Vol 1', 20, $1, $1),
		('vol-ds-a', 'lib-ds', 'VOLUME', 1, NULL, 18, $1, $1),
		('vol-ds-c', 'lib-ds', 'VOLUME', 1, 'Charlie OneShot', 24, $1, $1),
		('vol-ds-restr', 'lib-ds', 'VOLUME', 1, 'Hidden OneShot', 12, $1, $1),
		('vol-ds-miss', 'lib-ds', 'VOLUME', 1, 'Missing OneShot', 0, $1, $1),
		('vol-ds-ra', 'lib-ds', 'VOLUME', 1, 'AssetHidden OneShot', 12, $1, $1),
		('vol-ds-sec', 'lib-ds', 'VOLUME', 1, 'SecondaryOnly', 12, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-ds-b', 'vol-ds-reg', TRUE, 'VOLUME', 1, 'RESOLVER'),
		('ser-ds-b', 'vol-ds-sec', TRUE, 'VOLUME', 2, 'RESOLVER')`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		('lbl-ds-all', 'VOLUME', 'vol-ds-c'),
		('lbl-ds-18', 'VOLUME', 'vol-ds-restr')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-ds-reg', 'vol-ds-reg', 'root-ds', convert_to('bravo1.cbz', 'UTF8'), 'bravo1.cbz', 'bravo1.cbz', 1000, $1, 'CBZ', 20, $1, $1),
		('ast-ds-a', 'vol-ds-a', 'root-ds', convert_to('oneshots/Alpha OneShot.cbz', 'UTF8'), 'oneshots/Alpha OneShot.cbz', 'oneshots/alpha oneshot.cbz', 1000, $1, 'CBZ', 18, $1, $1),
		('ast-ds-c', 'vol-ds-c', 'root-ds', convert_to('charlie.cbz', 'UTF8'), 'charlie.cbz', 'charlie.cbz', 1000, $1, 'CBZ', 24, $1, $1),
		('ast-ds-restr', 'vol-ds-restr', 'root-ds', convert_to('hidden.cbz', 'UTF8'), 'hidden.cbz', 'hidden.cbz', 1000, $1, 'CBZ', 12, $1, $1),
		('ast-ds-ra', 'vol-ds-ra', 'root-ds', convert_to('ahidden.cbz', 'UTF8'), 'ahidden.cbz', 'ahidden.cbz', 1000, $1, 'CBZ', 12, $1, $1),
		('ast-ds-sec', 'vol-ds-sec', 'root-ds', convert_to('sec.cbz', 'UTF8'), 'sec.cbz', 'sec.cbz', 1000, $1, 'CBZ', 12, $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-ds-18', 'ASSET', 'ast-ds-ra')`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, recorded_at) VALUES
		('ast-ds-c', 'XXH3_64_PARTIAL', '1111222233334444', TRUE, $1)`, now)

	doReq := func(authHdr, method, target, body string) (*http.Response, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+target, rdr)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, target, err)
		}
		req.Header.Set("Authorization", authHdr)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, target, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, raw
	}

	readerAuth := komgaBasicHeader(reader.Username, "reader-pass-123")
	otherAuth := komgaBasicHeader(other.Username, "other-pass-123")
	restrAuth := komgaBasicHeader(restricted.Username, "restr-pass-123")

	// 1. Reader pages across mixed regular series and standalones: Alpha (standalone), Bravo (series), Charlie (standalone), Delta (series).
	var seenIDs []string
	for page := range 2 {
		resp, raw := doReq(readerAuth, http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/series/list?page=%d&size=2&sort=metadata.titleSort,asc", page), `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST series/list p%d = %d (%s)", page, resp.StatusCode, raw)
		}
		var sp komga.SpringPage[komga.SeriesDto]
		if err := json.Unmarshal(raw, &sp); err != nil {
			t.Fatalf("unmarshal p%d: %v", page, err)
		}
		if sp.TotalElements != 4 || sp.TotalPages != 2 {
			t.Fatalf("p%d totals = (%d, %d), want (4, 2)", page, sp.TotalElements, sp.TotalPages)
		}
		for _, item := range sp.Content {
			seenIDs = append(seenIDs, item.ID)
		}
	}
	wantIDs := []string{"vol-ds-a", "ser-ds-b", "vol-ds-c", "ser-ds-d"}
	if !slices.Equal(seenIDs, wantIDs) {
		t.Fatalf("mixed series/list IDs = %v, want %v", seenIDs, wantIDs)
	}

	// 2. Native /api/v1/series preserves standalone identity (excludes vol-ds-a and vol-ds-c).
	natResp, natRaw := doReq(readerAuth, http.MethodGet, "/comics/api/v1/series?limit=50&offset=0", "")
	if natResp.StatusCode != http.StatusOK {
		t.Fatalf("GET native series = %d (%s)", natResp.StatusCode, natRaw)
	}
	var natPage app.SeriesPage
	if err := json.Unmarshal(natRaw, &natPage); err != nil {
		t.Fatalf("unmarshal native series: %v", err)
	}
	if natPage.TotalCount != 2 || len(natPage.Items) != 2 || natPage.Items[0].ID != "ser-ds-b" || natPage.Items[1].ID != "ser-ds-d" {
		t.Fatalf("native series must exclude standalones, got %+v", natPage)
	}

	// 3. Standalone detail and one-book chapter list work for both titled and filename-fallback standalones.
	for _, tc := range []struct {
		id        string
		wantTitle string
		wantPages int
	}{
		{id: "vol-ds-a", wantTitle: "Alpha OneShot", wantPages: 18},
		{id: "vol-ds-c", wantTitle: "Charlie OneShot", wantPages: 24},
	} {
		detResp, detRaw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/series/"+tc.id, "")
		if detResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /series/%s = %d (%s)", tc.id, detResp.StatusCode, detRaw)
		}
		var det komga.SeriesDto
		if err := json.Unmarshal(detRaw, &det); err != nil {
			t.Fatalf("unmarshal detail %s: %v", tc.id, err)
		}
		if !det.Oneshot || det.Name != tc.wantTitle || det.BooksCount != 1 || det.BooksUnreadCount != 1 {
			t.Fatalf("unexpected detail for %s: %+v", tc.id, det)
		}
		bkResp, bkRaw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/series/"+tc.id+"/books?unpaged=true&media_status=READY&deleted=false", "")
		if bkResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /series/%s/books = %d (%s)", tc.id, bkResp.StatusCode, bkRaw)
		}
		var bp komga.SpringPage[komga.BookDto]
		if err := json.Unmarshal(bkRaw, &bp); err != nil {
			t.Fatalf("unmarshal books %s: %v", tc.id, err)
		}
		if bp.TotalElements != 1 || !bp.Last || len(bp.Content) != 1 || bp.Content[0].ID != tc.id || bp.Content[0].SeriesID != tc.id || !bp.Content[0].Oneshot || bp.Content[0].Media.PagesCount != tc.wantPages {
			t.Fatalf("unexpected one-book chapter list for %s: %+v", tc.id, bp)
		}
	}

	// 4. Non-standalone, secondary-only, missing, restricted, and restricted-asset-only volume IDs return 404 on /series/{id} routes.
	for _, badID := range []string{"vol-ds-reg", "vol-ds-sec", "vol-ds-miss", "vol-ds-restr", "vol-ds-ra"} {
		for _, suffix := range []string{"", "/books", "/thumbnail"} {
			r, raw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/series/"+badID+suffix, "")
			if r.StatusCode != http.StatusNotFound {
				t.Fatalf("GET /series/%s%s = %d (%s), want 404", badID, suffix, r.StatusCode, raw)
			}
		}
	}

	// 5. Completing vol-ds-c updates reader's one-shot counts without affecting other user.
	patchResp, patchRaw := doReq(readerAuth, http.MethodPatch, "/comics/komga/api/v1/books/vol-ds-c/read-progress", `{"page":24,"completed":true}`)
	if patchResp.StatusCode != http.StatusNoContent {
		t.Fatalf("PATCH vol-ds-c read-progress = %d (%s)", patchResp.StatusCode, patchRaw)
	}
	rDetResp, rDetRaw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/series/vol-ds-c", "")
	if rDetResp.StatusCode != http.StatusOK {
		t.Fatalf("GET reader vol-ds-c detail = %d (%s)", rDetResp.StatusCode, rDetRaw)
	}
	var rDet komga.SeriesDto
	_ = json.Unmarshal(rDetRaw, &rDet)
	if rDet.BooksReadCount != 1 || rDet.BooksUnreadCount != 0 || rDet.BooksInProgressCount != 0 {
		t.Fatalf("expected reader vol-ds-c read=1 unread=0, got %+v", rDet)
	}
	oDetResp, oDetRaw := doReq(otherAuth, http.MethodGet, "/comics/komga/api/v1/series/vol-ds-c", "")
	if oDetResp.StatusCode != http.StatusOK {
		t.Fatalf("GET other vol-ds-c detail = %d (%s)", oDetResp.StatusCode, oDetRaw)
	}
	var oDet komga.SeriesDto
	_ = json.Unmarshal(oDetRaw, &oDet)
	if oDet.BooksReadCount != 0 || oDet.BooksUnreadCount != 1 {
		t.Fatalf("expected other vol-ds-c unread=1, got %+v", oDet)
	}

	// 6. Restricted reader with ALLOW=lbl-ds-all sees only ser-ds-b and vol-ds-c.
	restrResp, restrRaw := doReq(restrAuth, http.MethodPost, "/comics/komga/api/v1/series/list?page=0&size=20&sort=metadata.titleSort,asc", `{}`)
	if restrResp.StatusCode != http.StatusOK {
		t.Fatalf("restricted POST series/list = %d (%s)", restrResp.StatusCode, restrRaw)
	}
	restrPage := komga.SpringPage[komga.SeriesDto]{}
	_ = json.Unmarshal(restrRaw, &restrPage)
	if restrPage.TotalElements != 2 || len(restrPage.Content) != 2 || restrPage.Content[0].ID != "ser-ds-b" || restrPage.Content[1].ID != "vol-ds-c" {
		t.Fatalf("unexpected restricted series/list: %+v", restrPage)
	}

	// 7. Served-asset parity, mixed-case .CbZ suffix, legal POSIX backslash basename,
	//    numbered fallback, and leading-tab sort-key trimming across list, search, cross-page order,
	//    series detail, chapter list, and book detail.
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-ds-served', 'lib-ds', 'VOLUME', 1, NULL, 20, $1, $1),
		('vol-ds-mixed', 'lib-ds', 'VOLUME', 1, NULL, 14, $2, $2),
		('vol-ds-bs', 'lib-ds', 'VOLUME', 2, NULL, 16, $3, $3),
		('vol-ds-fb', 'lib-ds', 'VOLUME', 2, NULL, 11, $4, $4),
		('vol-ds-tab', 'lib-ds', 'VOLUME', 1, NULL, 13, $5, $5)`,
		now, now.Add(time.Minute), now.Add(2*time.Minute), now.Add(3*time.Minute), now.Add(4*time.Minute))
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-ds-pref', 'vol-ds-served', 'root-ds', convert_to('AAA Preferred.cbz', 'UTF8'), 'AAA Preferred.cbz', 'aaa preferred.cbz', 500, $1, 'CBZ', 0, $1, $1),
		('ast-ds-read', 'vol-ds-served', 'root-ds', convert_to('Readable.cbz', 'UTF8'), 'Readable.cbz', 'readable.cbz', 1500, $2, 'CBZ', 20, $2, $2),
		('ast-ds-mixed', 'vol-ds-mixed', 'root-ds', convert_to('Mixed Case.CbZ', 'UTF8'), 'Mixed Case.CbZ', 'mixed case.cbz', 900, $1, 'CBZ', 14, $1, $1),
		('ast-ds-bs', 'vol-ds-bs', 'root-ds', convert_to('Shelf/Story\.CbZ', 'UTF8'), 'Shelf/Story\.CbZ', 'shelf/story\.cbz', 900, $1, 'CBZ', 16, $1, $1),
		('ast-ds-fb', 'vol-ds-fb', 'root-ds', convert_to('Shelf/.CbZ', 'UTF8'), 'Shelf/.CbZ', 'shelf/.cbz', 900, $1, 'CBZ', 11, $1, $1),
		('ast-ds-tab', 'vol-ds-tab', 'root-ds', convert_to(E'Shelf/\tZulu.CbZ', 'UTF8'), E'Shelf/\tZulu.CbZ', E'shelf/\tzulu.cbz', 900, $1, 'CBZ', 13, $1, $1)`,
		now, now.Add(time.Minute))
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-ds-pref' WHERE id = 'vol-ds-served'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, recorded_at) VALUES
		('ast-ds-read', 'XXH3_64_PARTIAL', '2222333344445555', TRUE, $1),
		('ast-ds-mixed', 'XXH3_64_PARTIAL', '6666777788889999', TRUE, $1),
		('ast-ds-bs', 'XXH3_64_PARTIAL', '7777888899990000', TRUE, $1),
		('ast-ds-fb', 'XXH3_64_PARTIAL', '8888999900001111', TRUE, $1),
		('ast-ds-tab', 'XXH3_64_PARTIAL', '9999000011112222', TRUE, $1)`, now)

	// Cross-page order (size=2, 9 total across 5 pages):
	// p0: Alpha OneShot, Book 2 | p1: Bravo Series, Charlie OneShot | p2: Delta Series, Mixed Case
	// p3: Readable, Story\ | p4: \tZulu
	// Note: superseded 'AAA Preferred' and un-trimmed ' zulu' would both jump to p0; backslash split would turn Story\ into Book 2 on p0.
	var alignedIDs []string
	alignedByID := map[string]komga.SeriesDto{}
	pageByID := map[string]int{}
	for page := range 5 {
		resp, raw := doReq(readerAuth, http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/series/list?page=%d&size=2&sort=metadata.titleSort,asc", page), `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("aligned POST series/list p%d = %d (%s)", page, resp.StatusCode, raw)
		}
		var sp komga.SpringPage[komga.SeriesDto]
		if err := json.Unmarshal(raw, &sp); err != nil {
			t.Fatalf("unmarshal aligned p%d: %v", page, err)
		}
		if sp.TotalElements != 9 || sp.TotalPages != 5 {
			t.Fatalf("aligned p%d totals = (%d, %d), want (9, 5)", page, sp.TotalElements, sp.TotalPages)
		}
		for _, item := range sp.Content {
			alignedIDs = append(alignedIDs, item.ID)
			alignedByID[item.ID] = item
			pageByID[item.ID] = page
		}
	}
	wantAligned := []string{"vol-ds-a", "vol-ds-fb", "ser-ds-b", "vol-ds-c", "ser-ds-d", "vol-ds-mixed", "vol-ds-served", "vol-ds-bs", "vol-ds-tab"}
	if !slices.Equal(alignedIDs, wantAligned) {
		t.Fatalf("aligned cross-page order = %v, want %v", alignedIDs, wantAligned)
	}
	if pageByID["vol-ds-served"] != 3 || pageByID["vol-ds-bs"] != 3 || pageByID["vol-ds-tab"] != 4 {
		t.Fatalf("unexpected page positions: %v", pageByID)
	}

	// Search must match served title and reject unusable AAA Preferred.cbz and raw Mixed Case.CbZ suffix.
	for _, tc := range []struct {
		query  string
		wantID string
	}{
		{query: "AAA Preferred", wantID: ""},
		{query: "Readable", wantID: "vol-ds-served"},
		{query: "Mixed Case", wantID: "vol-ds-mixed"},
		{query: "Mixed Case.CbZ", wantID: ""},
		{query: `Story\`, wantID: "vol-ds-bs"},
		{query: "Book 2", wantID: "vol-ds-fb"},
		{query: "Zulu", wantID: "vol-ds-tab"},
	} {
		searchBody, err := json.Marshal(map[string]string{"fullTextSearch": tc.query})
		if err != nil {
			t.Fatalf("marshal search %q: %v", tc.query, err)
		}
		resp, raw := doReq(readerAuth, http.MethodPost, "/comics/komga/api/v1/series/list?page=0&size=20", string(searchBody))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("search %q = %d (%s)", tc.query, resp.StatusCode, raw)
		}
		var sp komga.SpringPage[komga.SeriesDto]
		_ = json.Unmarshal(raw, &sp)
		if tc.wantID == "" {
			if sp.TotalElements != 0 {
				t.Fatalf("search %q = %d results (%+v), want 0", tc.query, sp.TotalElements, sp.Content)
			}
			continue
		}
		if sp.TotalElements != 1 || len(sp.Content) != 1 || sp.Content[0].ID != tc.wantID {
			t.Fatalf("search %q = %+v, want [%s]", tc.query, sp.Content, tc.wantID)
		}
	}

	// List, detail, chapter list, and book detail must agree on title, titleSort, and served page count.
	for _, tc := range []struct {
		id        string
		wantTitle string
		wantSort  string
		wantPages int
	}{
		{id: "vol-ds-served", wantTitle: "Readable", wantSort: "readable", wantPages: 20},
		{id: "vol-ds-mixed", wantTitle: "Mixed Case", wantSort: "mixed case", wantPages: 14},
		{id: "vol-ds-bs", wantTitle: `Story\`, wantSort: `story\`, wantPages: 16},
		{id: "vol-ds-fb", wantTitle: "Book 2", wantSort: "book 2", wantPages: 11},
		{id: "vol-ds-tab", wantTitle: "\tZulu", wantSort: "zulu", wantPages: 13},
	} {
		listed := alignedByID[tc.id]
		if listed.Name != tc.wantTitle || listed.Metadata.Title != tc.wantTitle || listed.Metadata.TitleSort != tc.wantSort {
			t.Fatalf("list %s = (%q, %q, %q), want (%q, %q, %q)", tc.id, listed.Name, listed.Metadata.Title, listed.Metadata.TitleSort, tc.wantTitle, tc.wantTitle, tc.wantSort)
		}
		detResp, detRaw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/series/"+tc.id, "")
		if detResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /series/%s = %d (%s)", tc.id, detResp.StatusCode, detRaw)
		}
		var det komga.SeriesDto
		_ = json.Unmarshal(detRaw, &det)
		if det.Name != tc.wantTitle || det.Metadata.Title != tc.wantTitle || det.Metadata.TitleSort != tc.wantSort || det.BooksCount != 1 {
			t.Fatalf("detail %s = %+v, want title=%q sort=%q booksCount=1", tc.id, det, tc.wantTitle, tc.wantSort)
		}
		bkResp, bkRaw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/series/"+tc.id+"/books?unpaged=true&media_status=READY&deleted=false", "")
		if bkResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /series/%s/books = %d (%s)", tc.id, bkResp.StatusCode, bkRaw)
		}
		var bp komga.SpringPage[komga.BookDto]
		_ = json.Unmarshal(bkRaw, &bp)
		if bp.TotalElements != 1 || len(bp.Content) != 1 || bp.Content[0].SeriesTitle != tc.wantTitle || bp.Content[0].Name != tc.wantTitle || bp.Content[0].Metadata.Title != tc.wantTitle || bp.Content[0].Media.PagesCount != tc.wantPages {
			t.Fatalf("chapters %s = %+v, want title=%q pages=%d", tc.id, bp.Content, tc.wantTitle, tc.wantPages)
		}
		bDetResp, bDetRaw := doReq(readerAuth, http.MethodGet, "/comics/komga/api/v1/books/"+tc.id, "")
		if bDetResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /books/%s = %d (%s)", tc.id, bDetResp.StatusCode, bDetRaw)
		}
		var bDet komga.BookDto
		_ = json.Unmarshal(bDetRaw, &bDet)
		if bDet.SeriesTitle != tc.wantTitle || bDet.Name != tc.wantTitle || bDet.Metadata.Title != tc.wantTitle || bDet.Media.PagesCount != tc.wantPages {
			t.Fatalf("book detail %s = %+v, want title=%q pages=%d", tc.id, bDet, tc.wantTitle, tc.wantPages)
		}
	}
}
