package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image/color"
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
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

const mihonReplayDir = "testdata/mihon_replay"

type replayManifest struct {
	SourceCommit      string            `json:"source_commit"`
	MihonVersion      string            `json:"mihon_version"`
	ExtensionVersion  string            `json:"keiyoushi_komga_version"`
	Sanitized         bool              `json:"sanitized"`
	SyntheticFixtures bool              `json:"synthetic_fixtures"`
	IDMap             map[string]string `json:"id_map"`
	Fixtures          []string          `json:"fixtures"`
}

type replayPageExpect struct {
	Number           int   `json:"number"`
	Size             int   `json:"size"`
	Offset           int64 `json:"offset"`
	NumberOfElements int   `json:"numberOfElements"`
	TotalElements    int64 `json:"totalElements"`
	TotalPages       int64 `json:"totalPages"`
	First            bool  `json:"first"`
	Last             bool  `json:"last"`
	Empty            bool  `json:"empty"`
	Paged            bool  `json:"paged"`
	Unpaged          bool  `json:"unpaged"`
	Sorted           bool  `json:"sorted"`
}

type replayAuthFixture struct {
	Exchanges []struct {
		Name                        string            `json:"name"`
		Method                      string            `json:"method"`
		RequestURI                  string            `json:"request_uri"`
		Auth                        string            `json:"auth"`
		Headers                     map[string]string `json:"headers"`
		ReqBody                     string            `json:"req_body"`
		ExpectStatus                int               `json:"expect_status"`
		ExpectWWWAuthenticatePrefix string            `json:"expect_www_authenticate_prefix"`
		ExpectCacheControl          string            `json:"expect_cache_control"`
		ExpectContentType           string            `json:"expect_content_type"`
		ExpectSetsKomgaSession      bool              `json:"expect_sets_komga_session"`
		ExpectSetsXAuthToken        bool              `json:"expect_sets_x_auth_token"`
		ExpectBodyKeys              []string          `json:"expect_body_keys"`
	} `json:"exchanges"`
}

type replayLibrariesFixture struct {
	SingleLibrary replayLibraryCase `json:"single_library"`
	TwoLibraries  replayLibraryCase `json:"two_libraries"`
}

type replayLibraryCase struct {
	Method             string             `json:"method"`
	RequestURI         string             `json:"request_uri"`
	Headers            map[string]string  `json:"headers"`
	ExpectStatus       int                `json:"expect_status"`
	ExpectCacheControl string             `json:"expect_cache_control"`
	ExpectLibraries    []komga.LibraryDto `json:"expect_libraries"`
}

type replayPagingFixture struct {
	MihonUnfilteredSeriesPages []replayPagedRequest `json:"mihon_unfiltered_series_pages"`
	APIFilteredSeriesPages     []replayPagedRequest `json:"api_filtered_series_pages"`
	APIFilteredBookSummary     struct {
		Method             string `json:"method"`
		RequestURITemplate string `json:"request_uri_template"`
		ReqBody            string `json:"req_body"`
		TotalElements      int64  `json:"total_elements"`
		TotalPages         int64  `json:"total_pages"`
		PageCounts         []int  `json:"page_counts"`
	} `json:"api_filtered_book_summary"`
}

type replayPagedRequest struct {
	Method       string            `json:"method"`
	RequestURI   string            `json:"request_uri"`
	Headers      map[string]string `json:"headers"`
	ReqBody      string            `json:"req_body"`
	ExpectStatus int               `json:"expect_status"`
	ExpectPage   replayPageExpect  `json:"expect_page"`
}

type replayGapFixture struct {
	BooksExchange struct {
		Method                     string            `json:"method"`
		RequestURI                 string            `json:"request_uri"`
		Headers                    map[string]string `json:"headers"`
		ExpectStatus               int               `json:"expect_status"`
		ExpectCacheControl         string            `json:"expect_cache_control"`
		ExpectPage                 replayPageExpect  `json:"expect_page"`
		ExpectBookIDs              []string          `json:"expect_book_ids"`
		ExpectNumberSorts          []float64         `json:"expect_number_sorts"`
		ExpectMediaStatus          string            `json:"expect_media_status"`
		ExpectMediaProfile         string            `json:"expect_media_profile"`
		ExpectEpubDivinaCompatible bool              `json:"expect_epub_divina_compatible"`
		ExpectReadProgressNull     bool              `json:"expect_read_progress_null"`
	} `json:"books_exchange"`
	DetailExchange struct {
		Method                 string            `json:"method"`
		RequestURI             string            `json:"request_uri"`
		Headers                map[string]string `json:"headers"`
		ExpectStatus           int               `json:"expect_status"`
		ExpectCacheControl     string            `json:"expect_cache_control"`
		ExpectBooksCount       int64             `json:"expect_books_count"`
		ExpectBooksReadCount   int64             `json:"expect_books_read_count"`
		ExpectBooksUnreadCount int64             `json:"expect_books_unread_count"`
		ExpectBooksInProgress  int64             `json:"expect_books_in_progress_count"`
		ExpectDeleted          bool              `json:"expect_deleted"`
		ExpectOneshot          bool              `json:"expect_oneshot"`
		ExpectStatusEnum       string            `json:"expect_status_enum"`
		ExpectReadingDirection string            `json:"expect_reading_direction"`
	} `json:"detail_exchange"`
}

type replayLongBooksFixture struct {
	Exchange struct {
		Method                string            `json:"method"`
		RequestURI            string            `json:"request_uri"`
		Headers               map[string]string `json:"headers"`
		ExpectStatus          int               `json:"expect_status"`
		ExpectCacheControl    string            `json:"expect_cache_control"`
		ExpectPage            replayPageExpect  `json:"expect_page"`
		ExpectOrderedCount    int               `json:"expect_ordered_count"`
		ExpectFirstNumberSort float64           `json:"expect_first_number_sort"`
		ExpectLastNumberSort  float64           `json:"expect_last_number_sort"`
	} `json:"exchange"`
}

type replayPagesFixture struct {
	ManifestExchange struct {
		Method              string            `json:"method"`
		RequestURI          string            `json:"request_uri"`
		Headers             map[string]string `json:"headers"`
		ExpectStatus        int               `json:"expect_status"`
		ExpectContentType   string            `json:"expect_content_type"`
		ExpectFirstMimeType string            `json:"expect_first_media_type"`
		ExpectLastMimeType  string            `json:"expect_last_media_type"`
	} `json:"manifest_exchange"`
	ManifestRejectImageAccept struct {
		Method            string            `json:"method"`
		RequestURI        string            `json:"request_uri"`
		Headers           map[string]string `json:"headers"`
		ExpectStatus      int               `json:"expect_status"`
		ExpectContentType string            `json:"expect_content_type"`
	} `json:"manifest_reject_image_accept"`
	SamplePages []struct {
		Position                  string            `json:"position"`
		PageNumber                int               `json:"page_number"`
		Method                    string            `json:"method"`
		RequestURI                string            `json:"request_uri"`
		RequestURITemplate        string            `json:"request_uri_template"`
		Headers                   map[string]string `json:"headers"`
		ExpectStatus              int               `json:"expect_status"`
		ExpectContentType         string            `json:"expect_content_type"`
		ExpectCacheControl        string            `json:"expect_cache_control"`
		ExpectHasETag             bool              `json:"expect_has_etag"`
		ExpectHasDimensionHeaders bool              `json:"expect_has_dimension_headers"`
	} `json:"sample_pages"`
}

type replayTrackerFixture struct {
	Exchanges []struct {
		Name               string                            `json:"name"`
		Method             string                            `json:"method"`
		RequestURI         string                            `json:"request_uri"`
		Headers            map[string]string                 `json:"headers"`
		ReqBody            string                            `json:"req_body"`
		ExpectStatus       int                               `json:"expect_status"`
		ExpectCacheControl string                            `json:"expect_cache_control"`
		ExpectTracker      *komga.TachiyomiReadProgressV2Dto `json:"expect_tracker"`
	} `json:"exchanges"`
	ExpectV1BookStates []struct {
		ID               string `json:"id"`
		Completed        bool   `json:"completed"`
		ReadProgressNull bool   `json:"read_progress_null"`
	} `json:"expect_v1_book_states"`
}

type replayCompanionFixture struct {
	Exchanges []struct {
		Method             string `json:"method"`
		RequestURI         string `json:"request_uri"`
		ExpectStatus       int    `json:"expect_status"`
		ExpectCacheControl string `json:"expect_cache_control"`
		ExpectKind         string `json:"expect_kind"`
	} `json:"exchanges"`
}

func loadReplayJSON[T any](t *testing.T, name string, idMap map[string]string) T {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(mihonReplayDir, name))
	if err != nil {
		t.Fatalf("read replay fixture %s: %v", name, err)
	}
	text := string(raw)
	for k, v := range idMap {
		text = strings.ReplaceAll(text, "{"+k+"}", v)
	}
	var out T
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("unmarshal replay fixture %s: %v", name, err)
	}
	return out
}

func assertSpringPageMeta(t *testing.T, label string, raw map[string]any, want replayPageExpect) {
	t.Helper()
	if got := int(raw["number"].(float64)); got != want.Number {
		t.Errorf("%s number = %d, want %d", label, got, want.Number)
	}
	if got := int(raw["size"].(float64)); got != want.Size {
		t.Errorf("%s size = %d, want %d", label, got, want.Size)
	}
	if got := int(raw["numberOfElements"].(float64)); got != want.NumberOfElements {
		t.Errorf("%s numberOfElements = %d, want %d", label, got, want.NumberOfElements)
	}
	if got := int64(raw["totalElements"].(float64)); got != want.TotalElements {
		t.Errorf("%s totalElements = %d, want %d", label, got, want.TotalElements)
	}
	if got := int64(raw["totalPages"].(float64)); got != want.TotalPages {
		t.Errorf("%s totalPages = %d, want %d", label, got, want.TotalPages)
	}
	if got := raw["first"].(bool); got != want.First {
		t.Errorf("%s first = %v, want %v", label, got, want.First)
	}
	if got := raw["last"].(bool); got != want.Last {
		t.Errorf("%s last = %v, want %v", label, got, want.Last)
	}
	if got := raw["empty"].(bool); got != want.Empty {
		t.Errorf("%s empty = %v, want %v", label, got, want.Empty)
	}
	pageable := raw["pageable"].(map[string]any)
	if got := int64(pageable["offset"].(float64)); got != want.Offset {
		t.Errorf("%s pageable.offset = %d, want %d", label, got, want.Offset)
	}
	if got := pageable["paged"].(bool); got != want.Paged {
		t.Errorf("%s pageable.paged = %v, want %v", label, got, want.Paged)
	}
	if got := pageable["unpaged"].(bool); got != want.Unpaged {
		t.Errorf("%s pageable.unpaged = %v, want %v", label, got, want.Unpaged)
	}
	sortMeta := raw["sort"].(map[string]any)
	if got := sortMeta["sorted"].(bool); got != want.Sorted {
		t.Errorf("%s sort.sorted = %v, want %v", label, got, want.Sorted)
	}
	if got := sortMeta["unsorted"].(bool); got != !want.Sorted {
		t.Errorf("%s sort.unsorted = %v, want %v", label, got, !want.Sorted)
	}
}

func TestDaemonKomgaMihonReplay(t *testing.T) {
	manifest := loadReplayJSON[replayManifest](t, "manifest.json", nil)
	if !manifest.Sanitized || !manifest.SyntheticFixtures {
		t.Fatalf("replay manifest must be sanitized and synthetic: %+v", manifest)
	}
	ids := manifest.IDMap
	authFix := loadReplayJSON[replayAuthFixture](t, "01_auth_handshake.json", ids)
	libsFix := loadReplayJSON[replayLibrariesFixture](t, "02_libraries.json", ids)
	pagingFix := loadReplayJSON[replayPagingFixture](t, "03_series_list_paging.json", ids)
	gapFix := loadReplayJSON[replayGapFixture](t, "04_series_detail_and_books_gap.json", ids)
	longFix := loadReplayJSON[replayLongBooksFixture](t, "05_series_books_long_51.json", ids)
	pagesFix := loadReplayJSON[replayPagesFixture](t, "06_book_pages_manifest_and_samples.json", ids)
	trackerFix := loadReplayJSON[replayTrackerFixture](t, "07_tracker_roundtrip.json", ids)
	companionFix := loadReplayJSON[replayCompanionFixture](t, "08_companion_filters.json", ids)

	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	page1JPEG := makeSolidJPEG(t, 12, 18, color.RGBA{R: 180, G: 40, B: 40, A: 255})
	page2JPEG := makeSolidJPEG(t, 12, 18, color.RGBA{R: 40, G: 160, B: 60, A: 255})
	page3PNG := makeSolidPNG(t, 16, 24, color.RGBA{R: 40, G: 60, B: 200, A: 255})
	const syntheticPageCount = 3

	gapV1Path := filepath.Join(rootDir, "gap-v01.cbz")
	gapV1Size, gapV1Digest := writeCustomCBZ(t, gapV1Path, []struct {
		name string
		data []byte
	}{
		{"001.jpg", page1JPEG},
		{"002.jpg", page2JPEG},
		{"003.png", page3PNG},
	})

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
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

	reader := createTestUserWithPassword(ctx, t, userRepo, "replayreader", "replay-pass-123", domain.RoleReaderID)
	basicHdr := komgaBasicHeader("replayreader", "replay-pass-123")
	staleCookie := &http.Cookie{Name: app.KomgaSessionCookieName, Value: "stale-session-token"}
	client := &http.Client{Timeout: 5 * time.Second}

	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	// Seed primary fixture library with a gap series (volumes 1, 2, 4).
	primaryLib := ids["primary_lib_id"]
	catalogLib := ids["catalog_lib_id"]
	gapSer := ids["gap_series_id"]
	gapB1 := ids["gap_book_1_id"]
	gapB2 := ids["gap_book_2_id"]
	gapB4 := ids["gap_book_4_id"]
	longSer := ids["long_series_id"]

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ($1, 'Primary Fixture', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $2)`, primaryLib, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-replay-primary', $1, convert_to($2, 'UTF8'), $2, lower($2), 'ONLINE')`, primaryLib, rootDir)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ($1, $2, 'Gap Series', 'gap series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $3, $3)`, gapSer, primaryLib, now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		($1, $4, 'VOLUME', 1, 'Gap Series 1', $5, $6, $6),
		($2, $4, 'VOLUME', 2, 'Gap Series 2', 20, $6, $6),
		($3, $4, 'VOLUME', 4, 'Gap Series 4', 24, $6, $6)`, gapB1, gapB2, gapB4, primaryLib, syntheticPageCount, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		($1, $2, true, 'VOLUME', 1, 'RESOLVER'),
		($1, $3, true, 'VOLUME', 2, 'RESOLVER'),
		($1, $4, true, 'VOLUME', 4, 'RESOLVER')`, gapSer, gapB1, gapB2, gapB4)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-replay-gap-1', $1, 'root-replay-primary', convert_to('gap-v01.cbz', 'UTF8'), 'gap-v01.cbz', 'gap-v01.cbz', $4, $5, 'CBZ', $6, $5, $5),
		('ast-replay-gap-2', $2, 'root-replay-primary', convert_to('gap-v02.cbz', 'UTF8'), 'gap-v02.cbz', 'gap-v02.cbz', 2048, $5, 'CBZ', 20, $5, $5),
		('ast-replay-gap-4', $3, 'root-replay-primary', convert_to('gap-v04.cbz', 'UTF8'), 'gap-v04.cbz', 'gap-v04.cbz', 4096, $5, 'CBZ', 24, $5, $5)`,
		gapB1, gapB2, gapB4, gapV1Size, now, syntheticPageCount)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-replay-gap-1', 'XXH3_64_PARTIAL', $1, true, 'SCAN', $2),
		('ast-replay-gap-2', 'XXH3_64_PARTIAL', '0000000000000002', true, 'SCAN', $2),
		('ast-replay-gap-4', 'XXH3_64_PARTIAL', '0000000000000004', true, 'SCAN', $2)`, gapV1Digest, now)

	doReq := func(method, uri, body string, headers map[string]string, authHeader string, cookies ...*http.Cookie) (*http.Response, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, ts.URL+uri, rdr)
		if err != nil {
			t.Fatalf("NewRequest(%s %s): %v", method, uri, err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		for _, c := range cookies {
			req.AddCookie(c)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, uri, err)
		}
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read body %s %s: %v", method, uri, err)
		}
		return resp, data
	}

	// 1. Auth handshake replay (01_auth_handshake.json).
	var sessCookie *http.Cookie
	for _, ex := range authFix.Exchanges {
		var authHdr string
		var cookies []*http.Cookie
		switch ex.Auth {
		case "stale_cookie":
			cookies = []*http.Cookie{staleCookie}
		case "basic_and_stale_cookie":
			authHdr = basicHdr
			cookies = []*http.Cookie{staleCookie}
		default:
			t.Fatalf("unknown auth mode %q in %s", ex.Auth, ex.Name)
		}
		resp, data := doReq(ex.Method, ex.RequestURI, ex.ReqBody, ex.Headers, authHdr, cookies...)
		if resp.StatusCode != ex.ExpectStatus {
			t.Fatalf("%s: status = %d, want %d (body=%s)", ex.Name, resp.StatusCode, ex.ExpectStatus, string(data))
		}
		if ex.ExpectWWWAuthenticatePrefix != "" && !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), ex.ExpectWWWAuthenticatePrefix) {
			t.Errorf("%s: WWW-Authenticate = %q, want prefix %q", ex.Name, resp.Header.Get("WWW-Authenticate"), ex.ExpectWWWAuthenticatePrefix)
		}
		if ex.ExpectCacheControl != "" && resp.Header.Get("Cache-Control") != ex.ExpectCacheControl {
			t.Errorf("%s: Cache-Control = %q, want %q", ex.Name, resp.Header.Get("Cache-Control"), ex.ExpectCacheControl)
		}
		if ex.ExpectContentType != "" && !strings.Contains(resp.Header.Get("Content-Type"), ex.ExpectContentType) {
			t.Errorf("%s: Content-Type = %q, want contains %q", ex.Name, resp.Header.Get("Content-Type"), ex.ExpectContentType)
		}
		if len(ex.ExpectBodyKeys) > 0 {
			var obj map[string]any
			if err := json.Unmarshal(data, &obj); err != nil {
				t.Fatalf("%s: unmarshal JSON body: %v", ex.Name, err)
			}
			for _, k := range ex.ExpectBodyKeys {
				if _, ok := obj[k]; !ok {
					t.Errorf("%s: body missing key %q", ex.Name, k)
				}
			}
		}
		if ex.ExpectSetsXAuthToken && resp.Header.Get("X-Auth-Token") == "" {
			t.Errorf("%s: expected X-Auth-Token header", ex.Name)
		}
		if ex.ExpectSetsKomgaSession {
			var found *http.Cookie
			for _, c := range resp.Cookies() {
				if c.Name == app.KomgaSessionCookieName {
					found = c
				}
			}
			if found == nil || found.Value == "" || found.Path != "/komga" || !found.HttpOnly || found.SameSite != http.SameSiteLaxMode {
				t.Fatalf("%s: unexpected KOMGA-SESSION cookie: %+v", ex.Name, found)
			}
			sessCookie = found
		}
	}
	if sessCookie == nil {
		t.Fatal("auth handshake did not issue KOMGA-SESSION cookie")
	}

	// Verify invalid explicit X-API-Key never falls back to valid KOMGA-SESSION cookie.
	badKeyResp, _ := doReq(http.MethodGet, "/komga/api/v1/libraries", "", map[string]string{"X-API-Key": "tb_invalid_replay_key"}, "", sessCookie)
	if badKeyResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid X-API-Key with valid cookie = %d, want 401", badKeyResp.StatusCode)
	}

	// 2a. Single-library response (02_libraries.json).
	checkLibraries := func(label string, tc replayLibraryCase) {
		t.Helper()
		resp, data := doReq(tc.Method, tc.RequestURI, "", tc.Headers, "", sessCookie)
		if resp.StatusCode != tc.ExpectStatus {
			t.Fatalf("%s: status = %d, want %d (body=%s)", label, resp.StatusCode, tc.ExpectStatus, string(data))
		}
		if resp.Header.Get("Cache-Control") != tc.ExpectCacheControl {
			t.Errorf("%s: Cache-Control = %q, want %q", label, resp.Header.Get("Cache-Control"), tc.ExpectCacheControl)
		}
		var got []komga.LibraryDto
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("%s: unmarshal libraries: %v", label, err)
		}
		if len(got) != len(tc.ExpectLibraries) {
			t.Fatalf("%s: got %d libraries %+v, want %+v", label, len(got), got, tc.ExpectLibraries)
		}
		gotByID := make(map[string]komga.LibraryDto, len(got))
		for _, lib := range got {
			gotByID[lib.ID] = lib
		}
		for _, want := range tc.ExpectLibraries {
			actual, ok := gotByID[want.ID]
			if !ok || actual != want {
				t.Errorf("%s: library %q = (%+v, ok=%v), want %+v", label, want.ID, actual, ok, want)
			}
		}
	}
	checkLibraries("single_library", libsFix.SingleLibrary)

	// 3. Gap-series detail and unpaged READY chapter list (04_series_detail_and_books_gap.json).
	gapBooksResp, gapBooksData := doReq(gapFix.BooksExchange.Method, gapFix.BooksExchange.RequestURI, "", gapFix.BooksExchange.Headers, "", sessCookie)
	if gapBooksResp.StatusCode != gapFix.BooksExchange.ExpectStatus {
		t.Fatalf("gap books status = %d, want %d (body=%s)", gapBooksResp.StatusCode, gapFix.BooksExchange.ExpectStatus, string(gapBooksData))
	}
	if gapBooksResp.Header.Get("Cache-Control") != gapFix.BooksExchange.ExpectCacheControl {
		t.Errorf("gap books Cache-Control = %q, want %q", gapBooksResp.Header.Get("Cache-Control"), gapFix.BooksExchange.ExpectCacheControl)
	}
	var gapBooksRaw map[string]any
	if err := json.Unmarshal(gapBooksData, &gapBooksRaw); err != nil {
		t.Fatalf("unmarshal gap books: %v", err)
	}
	assertSpringPageMeta(t, "gap_books", gapBooksRaw, gapFix.BooksExchange.ExpectPage)
	gapContent := gapBooksRaw["content"].([]any)
	for i, wantID := range gapFix.BooksExchange.ExpectBookIDs {
		item := gapContent[i].(map[string]any)
		if item["id"] != wantID {
			t.Errorf("gap book[%d].id = %v, want %s", i, item["id"], wantID)
		}
		meta := item["metadata"].(map[string]any)
		if meta["numberSort"] != gapFix.BooksExchange.ExpectNumberSorts[i] {
			t.Errorf("gap book[%d].metadata.numberSort = %v, want %v", i, meta["numberSort"], gapFix.BooksExchange.ExpectNumberSorts[i])
		}
		media := item["media"].(map[string]any)
		if media["status"] != gapFix.BooksExchange.ExpectMediaStatus ||
			media["mediaProfile"] != gapFix.BooksExchange.ExpectMediaProfile ||
			media["epubDivinaCompatible"] != gapFix.BooksExchange.ExpectEpubDivinaCompatible {
			t.Errorf("gap book[%d].media = %+v", i, media)
		}
		if gapFix.BooksExchange.ExpectReadProgressNull {
			if val, exists := item["readProgress"]; !exists || val != nil {
				t.Errorf("gap book[%d].readProgress = (%v, exists=%v), want explicit null", i, val, exists)
			}
		}
	}

	gapDetResp, gapDetData := doReq(gapFix.DetailExchange.Method, gapFix.DetailExchange.RequestURI, "", gapFix.DetailExchange.Headers, "", sessCookie)
	if gapDetResp.StatusCode != gapFix.DetailExchange.ExpectStatus {
		t.Fatalf("gap detail status = %d, want %d (body=%s)", gapDetResp.StatusCode, gapFix.DetailExchange.ExpectStatus, string(gapDetData))
	}
	var gapDet komga.SeriesDto
	if err := json.Unmarshal(gapDetData, &gapDet); err != nil {
		t.Fatalf("unmarshal gap detail: %v", err)
	}
	if gapDet.BooksCount != gapFix.DetailExchange.ExpectBooksCount ||
		gapDet.BooksReadCount != gapFix.DetailExchange.ExpectBooksReadCount ||
		gapDet.BooksUnreadCount != gapFix.DetailExchange.ExpectBooksUnreadCount ||
		gapDet.BooksInProgressCount != gapFix.DetailExchange.ExpectBooksInProgress ||
		gapDet.Deleted != gapFix.DetailExchange.ExpectDeleted ||
		gapDet.Oneshot != gapFix.DetailExchange.ExpectOneshot ||
		gapDet.Metadata.Status != gapFix.DetailExchange.ExpectStatusEnum ||
		gapDet.Metadata.ReadingDirection != gapFix.DetailExchange.ExpectReadingDirection {
		t.Fatalf("unexpected gap series detail: %+v", gapDet)
	}

	// 4. Page manifest, Accept: image/* rejection, and 1-based page fetches with zero progress writes (06_book_pages_manifest_and_samples.json).
	rejResp, _ := doReq(pagesFix.ManifestRejectImageAccept.Method, pagesFix.ManifestRejectImageAccept.RequestURI, "", pagesFix.ManifestRejectImageAccept.Headers, "", sessCookie)
	if rejResp.StatusCode != pagesFix.ManifestRejectImageAccept.ExpectStatus || !strings.Contains(rejResp.Header.Get("Content-Type"), pagesFix.ManifestRejectImageAccept.ExpectContentType) {
		t.Fatalf("manifest Accept: image/* = (%d, %q), want (%d, %s)", rejResp.StatusCode, rejResp.Header.Get("Content-Type"), pagesFix.ManifestRejectImageAccept.ExpectStatus, pagesFix.ManifestRejectImageAccept.ExpectContentType)
	}
	manResp, manData := doReq(pagesFix.ManifestExchange.Method, pagesFix.ManifestExchange.RequestURI, "", pagesFix.ManifestExchange.Headers, "", sessCookie)
	if manResp.StatusCode != pagesFix.ManifestExchange.ExpectStatus || !strings.Contains(manResp.Header.Get("Content-Type"), pagesFix.ManifestExchange.ExpectContentType) {
		t.Fatalf("manifest = (%d, %q, %s)", manResp.StatusCode, manResp.Header.Get("Content-Type"), string(manData))
	}
	var manifestPages []komga.PageDto
	if err := json.Unmarshal(manData, &manifestPages); err != nil {
		t.Fatalf("unmarshal manifest pages: %v", err)
	}
	if len(manifestPages) != syntheticPageCount {
		t.Fatalf("manifest len = %d, want %d", len(manifestPages), syntheticPageCount)
	}
	if manifestPages[0].MediaType != pagesFix.ManifestExchange.ExpectFirstMimeType ||
		manifestPages[len(manifestPages)-1].MediaType != pagesFix.ManifestExchange.ExpectLastMimeType {
		t.Fatalf("manifest boundary MIME types = (%s, %s), want (%s, %s)",
			manifestPages[0].MediaType, manifestPages[len(manifestPages)-1].MediaType,
			pagesFix.ManifestExchange.ExpectFirstMimeType, pagesFix.ManifestExchange.ExpectLastMimeType)
	}
	wantPageBytes := map[string][]byte{
		"first": page1JPEG,
		"last":  page3PNG,
	}
	for _, sp := range pagesFix.SamplePages {
		uri := sp.RequestURI
		if uri == "" {
			uri = fmt.Sprintf(sp.RequestURITemplate, syntheticPageCount)
		}
		pResp, pBytes := doReq(sp.Method, uri, "", sp.Headers, "", sessCookie)
		if pResp.StatusCode != sp.ExpectStatus {
			t.Fatalf("page %s status = %d, want %d", sp.Position, pResp.StatusCode, sp.ExpectStatus)
		}
		if pResp.Header.Get("Content-Type") != sp.ExpectContentType {
			t.Errorf("page %s Content-Type = %q, want %q", sp.Position, pResp.Header.Get("Content-Type"), sp.ExpectContentType)
		}
		if pResp.Header.Get("Cache-Control") != sp.ExpectCacheControl {
			t.Errorf("page %s Cache-Control = %q, want %q", sp.Position, pResp.Header.Get("Cache-Control"), sp.ExpectCacheControl)
		}
		if sp.ExpectHasETag && pResp.Header.Get("ETag") == "" {
			t.Errorf("page %s missing ETag header", sp.Position)
		}
		if sp.ExpectHasDimensionHeaders {
			for _, hName := range []string{"X-Page-Width", "X-Page-Height", "X-Aspect-Ratio"} {
				if pResp.Header.Get(hName) == "" {
					t.Errorf("page %s missing %s header", sp.Position, hName)
				}
			}
		}
		if !bytes.Equal(pBytes, wantPageBytes[sp.Position]) {
			t.Errorf("page %s body mismatch (got %d bytes, want %d)", sp.Position, len(pBytes), len(wantPageBytes[sp.Position]))
		}
		if sp.ExpectHasETag {
			revalHeaders := map[string]string{"If-None-Match": pResp.Header.Get("ETag")}
			revalResp, revalBody := doReq(sp.Method, uri, "", revalHeaders, "", sessCookie)
			if revalResp.StatusCode != http.StatusNotModified || len(revalBody) != 0 {
				t.Errorf("page %s If-None-Match = (%d, %d bytes), want (304, 0)", sp.Position, revalResp.StatusCode, len(revalBody))
			}
		}
	}
	var progressRows int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM reading_progress WHERE user_id = $1`, reader.ID).Scan(&progressRows); err != nil {
		t.Fatalf("count reading_progress: %v", err)
	}
	if progressRows != 0 {
		t.Fatalf("page fetches created %d reading_progress rows, want 0", progressRows)
	}

	// 5. Cookie-only v2 tracker PUT/GET round trip and v1 book readback (07_tracker_roundtrip.json).
	for _, ex := range trackerFix.Exchanges {
		resp, data := doReq(ex.Method, ex.RequestURI, ex.ReqBody, ex.Headers, "", sessCookie)
		if resp.StatusCode != ex.ExpectStatus {
			t.Fatalf("tracker %s: status = %d, want %d (body=%s)", ex.Name, resp.StatusCode, ex.ExpectStatus, string(data))
		}
		if ex.ExpectCacheControl != "" && resp.Header.Get("Cache-Control") != ex.ExpectCacheControl {
			t.Errorf("tracker %s: Cache-Control = %q, want %q", ex.Name, resp.Header.Get("Cache-Control"), ex.ExpectCacheControl)
		}
		if ex.ExpectTracker != nil {
			var got komga.TachiyomiReadProgressV2Dto
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("tracker %s: unmarshal: %v", ex.Name, err)
			}
			if got != *ex.ExpectTracker {
				t.Fatalf("tracker %s: got %+v, want %+v", ex.Name, got, *ex.ExpectTracker)
			}
		}
	}
	afterResp, afterData := doReq(gapFix.BooksExchange.Method, gapFix.BooksExchange.RequestURI, "", gapFix.BooksExchange.Headers, "", sessCookie)
	if afterResp.StatusCode != http.StatusOK {
		t.Fatalf("post-tracker v1 books status = %d", afterResp.StatusCode)
	}
	var afterPage map[string]any
	if err := json.Unmarshal(afterData, &afterPage); err != nil {
		t.Fatalf("unmarshal post-tracker v1 books: %v", err)
	}
	afterContent := afterPage["content"].([]any)
	byBookID := make(map[string]map[string]any, len(afterContent))
	for _, raw := range afterContent {
		m := raw.(map[string]any)
		byBookID[m["id"].(string)] = m
	}
	for _, want := range trackerFix.ExpectV1BookStates {
		item, ok := byBookID[want.ID]
		if !ok {
			t.Fatalf("post-tracker book %s missing", want.ID)
		}
		rpVal, rpExists := item["readProgress"]
		if !rpExists {
			t.Fatalf("post-tracker book %s missing readProgress key", want.ID)
		}
		if want.ReadProgressNull {
			if rpVal != nil {
				t.Errorf("post-tracker book %s readProgress = %+v, want null", want.ID, rpVal)
			}
			continue
		}
		rp := rpVal.(map[string]any)
		if rp["completed"] != want.Completed {
			t.Errorf("post-tracker book %s completed = %v, want %v", want.ID, rp["completed"], want.Completed)
		}
		if int(rp["page"].(float64)) != syntheticPageCount {
			t.Errorf("post-tracker book %s page = %v, want %d", want.ID, rp["page"], syntheticPageCount)
		}
	}

	// 6. Add second pagination library (51 series: 1x51 + 48x2 + 2x3 = 153 books) and verify two-library response.
	catalogRootDir := t.TempDir()
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ($1, 'Pagination Fixture', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $2)`, catalogLib, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-replay-catalog', $1, convert_to($2, 'UTF8'), $2, lower($2), 'ONLINE')`, catalogLib, catalogRootDir)

	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ($1, $2, 'Long Series', 'long series', 'ENDED', ARRAY[]::text[], ARRAY[]::text[], $3, $3)`, longSer, catalogLib, now)
	for v := 1; v <= 51; v++ {
		volID := fmt.Sprintf("book-replay-long-v%02d", v)
		astID := fmt.Sprintf("ast-replay-long-v%02d", v)
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, $2, 'VOLUME', $3, $4, 10, $5, $5)`,
			volID, catalogLib, v, fmt.Sprintf("Long Series %d", v), now)
		mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ($1, $2, true, 'VOLUME', $3, 'RESOLVER')`,
			longSer, volID, v)
		mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-replay-catalog', convert_to($3, 'UTF8'), $3, lower($3), 1024, $4, 'CBZ', 10, $4, $4)`,
			astID, volID, volID+".cbz", now)
	}
	for s := 1; s <= 50; s++ {
		serID := fmt.Sprintf("ser-replay-cat-%02d", s)
		title := fmt.Sprintf("Catalog %02d", s)
		mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ($1, $2, $3, lower($3), 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $4, $4)`,
			serID, catalogLib, title, now)
		vols := 2
		if s <= 2 {
			vols = 3
		}
		for v := 1; v <= vols; v++ {
			volID := fmt.Sprintf("book-replay-cat-%02d-v%02d", s, v)
			astID := fmt.Sprintf("ast-replay-cat-%02d-v%02d", s, v)
			mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ($1, $2, 'VOLUME', $3, $4, 10, $5, $5)`,
				volID, catalogLib, v, fmt.Sprintf("%s %d", title, v), now)
			mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ($1, $2, true, 'VOLUME', $3, 'RESOLVER')`,
				serID, volID, v)
			mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ($1, $2, 'root-replay-catalog', convert_to($3, 'UTF8'), $3, lower($3), 1024, $4, 'CBZ', 10, $4, $4)`,
				astID, volID, volID+".cbz", now)
		}
	}
	checkLibraries("two_libraries", libsFix.TwoLibraries)

	// 7. Unfiltered and filtered series paging plus 153-book paging (03_series_list_paging.json).
	checkSeriesPaging := func(label string, cases []replayPagedRequest) {
		t.Helper()
		seen := make(map[string]bool)
		for _, tc := range cases {
			resp, data := doReq(tc.Method, tc.RequestURI, tc.ReqBody, tc.Headers, "", sessCookie)
			if resp.StatusCode != tc.ExpectStatus {
				t.Fatalf("%s p%d: status = %d, want %d (body=%s)", label, tc.ExpectPage.Number, resp.StatusCode, tc.ExpectStatus, string(data))
			}
			var raw map[string]any
			if err := json.Unmarshal(data, &raw); err != nil {
				t.Fatalf("%s p%d: unmarshal: %v", label, tc.ExpectPage.Number, err)
			}
			assertSpringPageMeta(t, fmt.Sprintf("%s_p%d", label, tc.ExpectPage.Number), raw, tc.ExpectPage)
			for _, item := range raw["content"].([]any) {
				obj := item.(map[string]any)
				id := obj["id"].(string)
				meta := obj["metadata"].(map[string]any)
				switch status := meta["status"]; status {
				case "ONGOING", "ENDED", "ABANDONED", "HIATUS":
				default:
					t.Errorf("%s: series %q has unsupported metadata.status enum %v", label, id, status)
				}
				if seen[id] {
					t.Errorf("%s: duplicate series id %q across pages", label, id)
				}
				seen[id] = true
			}
		}
		if int64(len(seen)) != cases[0].ExpectPage.TotalElements {
			t.Errorf("%s: saw %d unique series across pages, want %d", label, len(seen), cases[0].ExpectPage.TotalElements)
		}
	}
	checkSeriesPaging("mihon_unfiltered_series", pagingFix.MihonUnfilteredSeriesPages)
	checkSeriesPaging("api_filtered_series", pagingFix.APIFilteredSeriesPages)

	bookSum := pagingFix.APIFilteredBookSummary
	seenBooks := make(map[string]bool)
	for p, wantCount := range bookSum.PageCounts {
		uri := fmt.Sprintf(bookSum.RequestURITemplate, p)
		resp, data := doReq(bookSum.Method, uri, bookSum.ReqBody, map[string]string{"Content-Type": "application/json"}, "", sessCookie)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("filtered books p%d status = %d (body=%s)", p, resp.StatusCode, string(data))
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatalf("filtered books p%d unmarshal: %v", p, err)
		}
		assertSpringPageMeta(t, fmt.Sprintf("filtered_books_p%d", p), raw, replayPageExpect{
			Number:           p,
			Size:             20,
			Offset:           int64(p * 20),
			NumberOfElements: wantCount,
			TotalElements:    bookSum.TotalElements,
			TotalPages:       bookSum.TotalPages,
			First:            p == 0,
			Last:             int64(p) == bookSum.TotalPages-1,
			Empty:            false,
			Paged:            true,
			Unpaged:          false,
			Sorted:           false,
		})
		for _, item := range raw["content"].([]any) {
			id := item.(map[string]any)["id"].(string)
			if seenBooks[id] {
				t.Errorf("filtered books: duplicate book id %q across pages", id)
			}
			seenBooks[id] = true
		}
	}
	if int64(len(seenBooks)) != bookSum.TotalElements {
		t.Errorf("filtered books: saw %d unique books, want %d", len(seenBooks), bookSum.TotalElements)
	}

	// 8. 51-volume ordered chapter list (05_series_books_long_51.json).
	lEx := longFix.Exchange
	lResp, lData := doReq(lEx.Method, lEx.RequestURI, "", lEx.Headers, "", sessCookie)
	if lResp.StatusCode != lEx.ExpectStatus {
		t.Fatalf("long series books status = %d, want %d (body=%s)", lResp.StatusCode, lEx.ExpectStatus, string(lData))
	}
	if lResp.Header.Get("Cache-Control") != lEx.ExpectCacheControl {
		t.Errorf("long series Cache-Control = %q, want %q", lResp.Header.Get("Cache-Control"), lEx.ExpectCacheControl)
	}
	var lRaw map[string]any
	if err := json.Unmarshal(lData, &lRaw); err != nil {
		t.Fatalf("unmarshal long series books: %v", err)
	}
	assertSpringPageMeta(t, "long_series_books", lRaw, lEx.ExpectPage)
	lContent := lRaw["content"].([]any)
	if len(lContent) != lEx.ExpectOrderedCount {
		t.Fatalf("long series content len = %d, want %d", len(lContent), lEx.ExpectOrderedCount)
	}
	for i, item := range lContent {
		obj := item.(map[string]any)
		media := obj["media"].(map[string]any)
		if media["status"] != "READY" || media["mediaProfile"] != "DIVINA" {
			t.Fatalf("long series book[%d].media = (%v, %v), want (READY, DIVINA)", i, media["status"], media["mediaProfile"])
		}
		meta := obj["metadata"].(map[string]any)
		wantSort := float64(i + 1)
		if meta["numberSort"] != wantSort {
			t.Fatalf("long series book[%d].numberSort = %v, want %v", i, meta["numberSort"], wantSort)
		}
	}
	firstSort := lContent[0].(map[string]any)["metadata"].(map[string]any)["numberSort"].(float64)
	lastSort := lContent[len(lContent)-1].(map[string]any)["metadata"].(map[string]any)["numberSort"].(float64)
	if firstSort != lEx.ExpectFirstNumberSort || lastSort != lEx.ExpectLastNumberSort {
		t.Fatalf("long series numberSort range = (%v, %v), want (%v, %v)", firstSort, lastSort, lEx.ExpectFirstNumberSort, lEx.ExpectLastNumberSort)
	}

	// 9. Companion filter endpoints (08_companion_filters.json).
	for _, ex := range companionFix.Exchanges {
		resp, data := doReq(ex.Method, ex.RequestURI, "", nil, "", sessCookie)
		if resp.StatusCode != ex.ExpectStatus {
			t.Fatalf("companion %s status = %d, want %d", ex.RequestURI, resp.StatusCode, ex.ExpectStatus)
		}
		if resp.Header.Get("Cache-Control") != ex.ExpectCacheControl {
			t.Errorf("companion %s Cache-Control = %q, want %q", ex.RequestURI, resp.Header.Get("Cache-Control"), ex.ExpectCacheControl)
		}
		switch ex.ExpectKind {
		case "empty_page":
			var page map[string]any
			if err := json.Unmarshal(data, &page); err != nil {
				t.Fatalf("companion %s unmarshal page: %v", ex.RequestURI, err)
			}
			assertSpringPageMeta(t, ex.RequestURI, page, replayPageExpect{
				Number:           0,
				Size:             20,
				Offset:           0,
				NumberOfElements: 0,
				TotalElements:    0,
				TotalPages:       0,
				First:            true,
				Last:             true,
				Empty:            true,
				Paged:            true,
				Unpaged:          false,
				Sorted:           false,
			})
		case "empty_array":
			var arr []any
			if err := json.Unmarshal(data, &arr); err != nil {
				t.Fatalf("companion %s unmarshal array: %v", ex.RequestURI, err)
			}
			if len(arr) != 0 {
				t.Errorf("companion %s len = %d, want 0", ex.RequestURI, len(arr))
			}
		default:
			t.Fatalf("unknown companion expect_kind %q", ex.ExpectKind)
		}
	}
}
