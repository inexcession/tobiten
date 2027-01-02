package komga_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestKomgaQueryIntegration_AUD011EndToEnd(t *testing.T) {
	tdb := testdb.New(t)
	ctx := context.Background()
	if err := migrations.RunFS(ctx, tdb, migrations.CoreFS); err != nil {
		t.Fatalf("migrations.RunFS: %v", err)
	}
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := tdb.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	mustExec(`INSERT INTO users (id, username) VALUES ('k-u-a', 'alice'), ('k-u-b', 'bob'), ('k-u-t', 'timmy')`)
	mustExec(`INSERT INTO user_roles (user_id, role_id) VALUES ('k-u-a', $1), ('k-u-b', $1), ('k-u-t', $2)`, domain.RoleReaderID, domain.RoleRestrictedReaderID)
	mustExec(`INSERT INTO labels (id, scope, owner_id, name) VALUES ('k-lbl-r', 'SERVER', NULL, 'restricted'), ('k-lbl-k', 'SERVER', NULL, 'kids')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES
		('k-u-a', 'k-lbl-r', 'RESTRICT'),
		('k-u-b', 'k-lbl-r', 'RESTRICT'),
		('k-u-t', 'k-lbl-k', 'ALLOW'),
		('k-u-t', 'k-lbl-r', 'RESTRICT')`)
	mustExec(`INSERT INTO libraries (id, name, mode) VALUES ('k-lib-1', 'Lib1', 'VIRTUAL'), ('k-lib-2', 'Lib2', 'VIRTUAL')`)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES
		('k-r-1', 'k-lib-1', E'\\x2f6b31', '/k1', '/k1', 'ONLINE'),
		('k-r-2', 'k-lib-2', E'\\x2f6b32', '/k2', '/k2', 'ONLINE')`)

	now := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('k-s-1', 'k-lib-1', 'Series One', 'series one', 'ONGOING', ARRAY['Action'], ARRAY['hero'], $1, $1),
		('k-s-2', 'k-lib-2', 'Series Two', 'series two', 'ENDED', ARRAY['Drama'], ARRAY['calm'], $1, $1),
		('k-s-sec', 'k-lib-1', 'Secondary Target', 'secondary target', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)

	// Volumes:
	// - k-v-1: primary k-s-1, secondary k-s-sec, CBZ ready, READ by alice, UNREAD by bob
	// - k-v-2: primary k-s-1, truly missing (0 assets)
	// - k-v-3: primary k-s-2, CBZ ready, IN_PROGRESS by alice, READ by bob
	// - k-v-4: standalone one-shot in k-lib-1, CBZ ready, UNREAD by alice, READ by bob
	// - k-v-restr: primary k-s-1, restricted-only asset -> hidden from both!
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('k-v-1', 'k-lib-1', 'VOLUME', 1, 'Book 1', 10, $1, $1),
		('k-v-2', 'k-lib-1', 'VOLUME', 2, 'Missing Book', 0, $1, $1),
		('k-v-3', 'k-lib-2', 'VOLUME', 1, 'Lib2 Book', 12, $1, $1),
		('k-v-4', 'k-lib-1', 'SPECIAL', 1, 'Oneshot Book', 20, $1, $1),
		('k-v-restr', 'k-lib-1', 'VOLUME', 3, 'Restricted Asset Book', 5, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position, source) VALUES
		('k-v-1', 'k-s-1', TRUE, 'SERIES', 1, 'RESOLVER'),
		('k-v-1', 'k-s-sec', FALSE, 'SUB_SERIES', 1, 'METADATA'),
		('k-v-2', 'k-s-1', TRUE, 'SERIES', 2, 'RESOLVER'),
		('k-v-3', 'k-s-2', TRUE, 'SERIES', 1, 'RESOLVER'),
		('k-v-restr', 'k-s-1', TRUE, 'SERIES', 3, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count) VALUES
		('k-a-1', 'k-v-1', 'k-r-1', E'\\x6b312e63627a', 'k1.cbz', 'k1.cbz', 100, 'CBZ', 10),
		('k-a-3', 'k-v-3', 'k-r-2', E'\\x6b332e63627a', 'k3.cbz', 'k3.cbz', 100, 'CBZ', 12),
		('k-a-4', 'k-v-4', 'k-r-1', E'\\x6b342e63627a', 'k4.cbz', 'k4.cbz', 100, 'CBZ', 20),
		('k-a-r', 'k-v-restr', 'k-r-1', E'\\x6b722e63627a', 'kr.cbz', 'kr.cbz', 100, 'CBZ', 5)`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason) VALUES
		('k-a-1', 'XXH3_64_PARTIAL', 'aa11', TRUE, 'SCAN'),
		('k-a-3', 'XXH3_64_PARTIAL', 'aa33', TRUE, 'SCAN'),
		('k-a-4', 'XXH3_64_PARTIAL', 'aa44', TRUE, 'SCAN'),
		('k-a-r', 'XXH3_64_PARTIAL', 'aarr', TRUE, 'SCAN')`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('k-lbl-r', 'ASSET', 'k-a-r'), ('k-lbl-k', 'SERIES', 'k-s-1'), ('k-lbl-k', 'VOLUME', 'k-v-4')`)
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed) VALUES
		('k-u-a', 'k-v-1', '{"type":"page","page":9,"asset_id":"k-a-1","page_count":10}', 1.0, 'KOMGA', TRUE),
		('k-u-a', 'k-v-3', '{"type":"page","page":2,"asset_id":"k-a-3","page_count":12}', 0.2, 'KOMGA', FALSE),
		('k-u-b', 'k-v-3', '{"type":"page","page":11,"asset_id":"k-a-3","page_count":12}', 1.0, 'KOMGA', TRUE),
		('k-u-b', 'k-v-4', '{"type":"page","page":19,"asset_id":"k-a-4","page_count":20}', 1.0, 'KOMGA', TRUE)`)

	txer := postgres.NewTransactor(tdb.Pool)
	rawSvc, err := library.NewService(txer, library.ServiceOptions{})
	if err != nil {
		t.Fatalf("library.NewService: %v", err)
	}
	handler := komga.NewModule(&app.Services{Library: app.NewAuthorizingLibraryService(rawSvc)}, komga.Options{}).RouteMounts()[0].Handler

	var readerRole, restrRole domain.Role
	for _, r := range domain.BuiltInRoles() {
		switch r.ID {
		case domain.RoleReaderID:
			readerRole = r
		case domain.RoleRestrictedReaderID:
			restrRole = r
		}
	}
	alice := domain.NewPrincipal(domain.User{ID: "k-u-a", Username: "alice"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-a", nil)
	bob := domain.NewPrincipal(domain.User{ID: "k-u-b", Username: "bob"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-b", nil)
	timmy := domain.NewPrincipal(domain.User{ID: "k-u-t", Username: "timmy"}, []domain.Role{restrRole}, domain.CredentialKindPassword, "c-t", nil)

	postBooks := func(p *domain.Principal, path, body string) komga.SpringPage[komga.BookDto] {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), p))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s = %d body=%s", path, rec.Code, rec.Body.String())
		}
		var pg komga.SpringPage[komga.BookDto]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("unmarshal books page: %v", err)
		}
		return pg
	}
	getBooks := func(p *domain.Principal, path string) komga.SpringPage[komga.BookDto] {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), p))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d body=%s", path, rec.Code, rec.Body.String())
		}
		var pg komga.SpringPage[komga.BookDto]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("unmarshal books page: %v", err)
		}
		return pg
	}
	postSeries := func(p *domain.Principal, path, body string) komga.SpringPage[komga.SeriesDto] {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), p))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s = %d body=%s", path, rec.Code, rec.Body.String())
		}
		var pg komga.SpringPage[komga.SeriesDto]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("unmarshal series page: %v", err)
		}
		return pg
	}
	bookIDs := func(pg komga.SpringPage[komga.BookDto]) []string {
		out := make([]string, len(pg.Content))
		for i, b := range pg.Content {
			out[i] = b.ID
		}
		slices.Sort(out)
		return out
	}
	seriesIDs := func(pg komga.SpringPage[komga.SeriesDto]) []string {
		out := make([]string, len(pg.Content))
		for i, s := range pg.Content {
			out[i] = s.ID
		}
		slices.Sort(out)
		return out
	}

	// 1. Unknown seriesId -> empty page (not full catalogue!).
	if pg := postBooks(alice, "/komga/api/v1/books/list", `{"condition":{"seriesId":{"operator":"is","value":"does-not-exist"}}}`); pg.TotalElements != 0 || len(pg.Content) != 0 {
		t.Fatalf("unknown seriesId leaked %v total=%d", bookIDs(pg), pg.TotalElements)
	}

	// 2. Primary vs secondary membership + standalone self-ID.
	if pg := postBooks(alice, "/komga/api/v1/books/list", `{"condition":{"seriesId":{"operator":"is","value":"k-s-sec"}}}`); pg.TotalElements != 0 {
		t.Fatalf("secondary seriesId leaked %v", bookIDs(pg))
	}
	if pg := postBooks(alice, "/komga/api/v1/books/list", `{"condition":{"seriesId":{"operator":"is","value":"k-v-4"}}}`); !slices.Equal(bookIDs(pg), []string{"k-v-4"}) {
		t.Fatalf("oneshot seriesId got %v", bookIDs(pg))
	}

	// 3. Tagged & untagged isNot on libraryId must agree and exclude k-lib-1.
	for _, body := range []string{
		`{"condition":{"type":"libraryId","operator":{"operator":"isNot","value":"k-lib-1"}}}`,
		`{"condition":{"libraryId":{"operator":"isNot","value":"k-lib-1"}}}`,
	} {
		pg := postSeries(alice, "/komga/api/v1/series/list", body)
		if !slices.Equal(seriesIDs(pg), []string{"k-s-2"}) || pg.TotalElements != 1 {
			t.Fatalf("libraryId isNot (%s) got %v total=%d", body, seriesIDs(pg), pg.TotalElements)
		}
	}

	// 4. Disjoint allOf -> empty.
	if pg := postSeries(alice, "/komga/api/v1/series/list", `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"k-lib-1"}},{"libraryId":{"operator":"is","value":"k-lib-2"}}]}}`); pg.TotalElements != 0 {
		t.Fatalf("disjoint allOf got %v", seriesIDs(pg))
	}

	// 5. Per-principal readStatus (POST & GET) on books and series.
	if pg := postBooks(alice, "/komga/api/v1/books/list", `{"condition":{"readStatus":{"operator":"is","value":"READ"}}}`); !slices.Equal(bookIDs(pg), []string{"k-v-1"}) {
		t.Fatalf("alice POST READ books got %v", bookIDs(pg))
	}
	if pg := postBooks(bob, "/komga/api/v1/books/list", `{"condition":{"readStatus":{"operator":"is","value":"READ"}}}`); !slices.Equal(bookIDs(pg), []string{"k-v-3", "k-v-4"}) {
		t.Fatalf("bob POST READ books got %v", bookIDs(pg))
	}
	if pg := getBooks(alice, "/komga/api/v1/books?read_status=READ,IN_PROGRESS"); !slices.Equal(bookIDs(pg), []string{"k-v-1", "k-v-3"}) || pg.TotalElements != 2 {
		t.Fatalf("alice GET READ,IN_PROGRESS books got %v total=%d", bookIDs(pg), pg.TotalElements)
	}
	if pg := postSeries(bob, "/komga/api/v1/series/list", `{"condition":{"readStatus":{"operator":"is","value":"READ"}}}`); !slices.Equal(seriesIDs(pg), []string{"k-s-2", "k-v-4"}) {
		t.Fatalf("bob POST READ series got %v", seriesIDs(pg))
	}

	// 6. Mixed availability OR includes truly missing k-v-2 and READY books while hiding restricted-only k-v-restr.
	mixedBody := `{"condition":{"anyOf":[{"deleted":{"operator":"isTrue"}},{"allOf":[{"mediaStatus":{"operator":"is","value":"READY"}},{"libraryId":{"operator":"is","value":"k-lib-2"}}]}]}}`
	if pg := postBooks(alice, "/komga/api/v1/books/list", mixedBody); !slices.Equal(bookIDs(pg), []string{"k-v-2", "k-v-3"}) || pg.TotalElements != 2 {
		t.Fatalf("mixed availability got %v total=%d", bookIDs(pg), pg.TotalElements)
	}

	// 7. Unknown extension ignored; recognized unsupported narrowing yields empty.
	if pg := postSeries(alice, "/komga/api/v1/series/list", `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"k-lib-2"}},{"futureClientFlag":true}]}}`); !slices.Equal(seriesIDs(pg), []string{"k-s-2"}) {
		t.Fatalf("unknown extension got %v", seriesIDs(pg))
	}
	if pg := postBooks(alice, "/komga/api/v1/books/list", `{"condition":{"anyOf":[{"libraryId":{"operator":"is","value":"k-lib-1"}},{"author":{"operator":"is","value":"someone"}}]}}`); pg.TotalElements != 0 {
		t.Fatalf("unsupported author narrowing broadened to %v", bookIDs(pg))
	}

	// 8. size=0 preserves exact authorized count.
	zeroPg := postBooks(bob, "/komga/api/v1/books/list?size=0", `{"condition":{"readStatus":{"operator":"is","value":"READ"}}}`)
	if zeroPg.TotalElements != 2 || len(zeroPg.Content) != 0 || !zeroPg.Last {
		t.Fatalf("size=0 got %+v", zeroPg)
	}

	// 9. seriesId isNot, seriesStatus/genre/tag, and GET /series?read_status=...
	if pg := postBooks(alice, "/komga/api/v1/books/list", `{"condition":{"seriesId":{"operator":"isNot","value":"k-s-1"}}}`); !slices.Equal(bookIDs(pg), []string{"k-v-3", "k-v-4"}) {
		t.Fatalf("books seriesId isNot k-s-1 got %v", bookIDs(pg))
	}
	if pg := postSeries(alice, "/komga/api/v1/series/list", `{"condition":{"seriesStatus":{"operator":"is","value":"ONGOING"}}}`); !slices.Equal(seriesIDs(pg), []string{"k-s-1", "k-s-sec"}) {
		t.Fatalf("seriesStatus ONGOING got %v", seriesIDs(pg))
	}
	if pg := postSeries(alice, "/komga/api/v1/series/list", `{"condition":{"genre":{"operator":"is","value":"Drama"}}}`); !slices.Equal(seriesIDs(pg), []string{"k-s-2"}) {
		t.Fatalf("genre Drama got %v", seriesIDs(pg))
	}
	if pg := postSeries(alice, "/komga/api/v1/series/list", `{"condition":{"tag":{"operator":"is","value":"hero"}}}`); !slices.Equal(seriesIDs(pg), []string{"k-s-1"}) {
		t.Fatalf("tag hero got %v", seriesIDs(pg))
	}
	getSeries := func(p *domain.Principal, path string) komga.SpringPage[komga.SeriesDto] {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), p))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d body=%s", path, rec.Code, rec.Body.String())
		}
		var pg komga.SpringPage[komga.SeriesDto]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("unmarshal series page: %v", err)
		}
		return pg
	}
	if pg := getSeries(bob, "/komga/api/v1/series?read_status=READ"); !slices.Equal(seriesIDs(pg), []string{"k-s-2", "k-v-4"}) {
		t.Fatalf("bob GET /series?read_status=READ got %v", seriesIDs(pg))
	}

	// 10. Multi-page exact totalElements/IDs under restricted (ALLOW-only) principal timmy.
	var timmyIDs []string
	for pIdx, path := range []string{
		"/komga/api/v1/books/list?page=0&size=1",
		"/komga/api/v1/books/list?page=1&size=1",
		"/komga/api/v1/books/list?page=2&size=1",
	} {
		pg := postBooks(timmy, path, `{"condition":{"libraryId":{"operator":"is","value":"k-lib-1"}}}`)
		if pg.TotalElements != 2 {
			t.Fatalf("timmy page %d total=%d, want 2", pIdx, pg.TotalElements)
		}
		if pIdx < 2 && len(pg.Content) != 1 {
			t.Fatalf("timmy page %d len=%d, want 1", pIdx, len(pg.Content))
		}
		if pIdx == 2 && len(pg.Content) != 0 {
			t.Fatalf("timmy page 2 len=%d, want 0", len(pg.Content))
		}
		timmyIDs = append(timmyIDs, bookIDs(pg)...)
	}
	slices.Sort(timmyIDs)
	if !slices.Equal(timmyIDs, []string{"k-v-1", "k-v-4"}) {
		t.Fatalf("timmy paged books = %v, want [k-v-1 k-v-4]", timmyIDs)
	}

	// 11. T20.2 depth budget rejected (400) before catalogue query; unauthenticated rejected (401).
	deep := `{"libraryId":{"operator":"is","value":"k-lib-1"}}`
	for i := 1; i < 65; i++ {
		deep = `{"allOf":[` + deep + `]}`
	}
	reqDeep := httptest.NewRequest(http.MethodPost, "/komga/api/v1/books/list", strings.NewReader(`{"condition":`+deep+`}`))
	reqDeep = reqDeep.WithContext(domain.ContextWithPrincipal(reqDeep.Context(), alice))
	recDeep := httptest.NewRecorder()
	handler.ServeHTTP(recDeep, reqDeep)
	if recDeep.Code != http.StatusBadRequest {
		t.Fatalf("depth 65 status=%d, want 400", recDeep.Code)
	}
	reqUnauth := httptest.NewRequest(http.MethodPost, "/komga/api/v1/books/list", strings.NewReader(`{}`))
	recUnauth := httptest.NewRecorder()
	handler.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status=%d, want 401", recUnauth.Code)
	}

	// 12. Attempt-1 regressions: malformed groups preserve narrowing, duplicate-heavy wire trees
	// succeed end-to-end against PostgreSQL, and GET /series?media_status=... yields empty page.
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/komga/api/v1/series/list", `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"nonexistent"}},1]}}`},
		{"/komga/api/v1/series/list", `{"condition":{"type":"anyOf","conditions":[{"seriesId":{"operator":"is","value":"nonexistent"}},1]}}`},
		{"/komga/api/v1/books/list", `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"nonexistent"}},1]}}`},
		{"/komga/api/v1/books/list", `{"condition":{"type":"anyOf","conditions":[{"seriesId":{"operator":"is","value":"nonexistent"}},1]}}`},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), alice))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var pg komga.SpringPage[json.RawMessage]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("POST %s unmarshal: %v", tc.path, err)
		}
		if rec.Code != http.StatusOK || pg.TotalElements != 0 || len(pg.Content) != 0 {
			t.Fatalf("POST %s malformed group broadened: code=%d total=%d", tc.path, rec.Code, pg.TotalElements)
		}
	}

	dupLib := `{"condition":{"allOf":[` + strings.TrimSuffix(strings.Repeat(`{"libraryId":{"operator":"isNot","value":"k-lib-1"}},`, 2048), ",") + `]}}`
	if pg := postSeries(alice, "/komga/api/v1/series/list", dupLib); !slices.Equal(seriesIDs(pg), []string{"k-s-2"}) || pg.TotalElements != 1 {
		t.Fatalf("dup 2048 libraryId.isNot got %v total=%d", seriesIDs(pg), pg.TotalElements)
	}
	dupSer := `{"condition":{"allOf":[` + strings.TrimSuffix(strings.Repeat(`{"seriesId":{"operator":"is","value":"k-s-1"}},`, 1024), ",") + `]}}`
	if pg := postBooks(alice, "/komga/api/v1/books/list", dupSer); !slices.Equal(bookIDs(pg), []string{"k-v-1"}) || pg.TotalElements != 1 {
		t.Fatalf("dup 1024 books seriesId.is got %v total=%d", bookIDs(pg), pg.TotalElements)
	}
	for _, path := range []string{
		"/komga/api/v1/series?media_status=ERROR",
		"/komga/api/v1/series?media_status=UNKNOWN",
		"/komga/api/v1/series?media_status=READY",
		"/komga/api/v1/series?media_status=ERROR&size=0&read_status=READ",
	} {
		pg := getSeries(alice, path)
		if pg.TotalElements != 0 || len(pg.Content) != 0 {
			t.Fatalf("GET %s expected empty, got total=%d len=%d", path, pg.TotalElements, len(pg.Content))
		}
	}

	// 13. Attempt-2 regression: disjoint U+001F libraryId IN lists do not collapse; identical ones still deduplicate.
	disjointUS := `{"condition":{"allOf":[
		{"anyOf":[{"libraryId":{"operator":"is","value":"k-lib-1"}},{"libraryId":{"operator":"is","value":"x\u001fk-lib-2"}}]},
		{"anyOf":[{"libraryId":{"operator":"is","value":"k-lib-1\u001fx"}},{"libraryId":{"operator":"is","value":"k-lib-2"}}]}
	]}}`
	if pg := postSeries(alice, "/komga/api/v1/series/list", disjointUS); pg.TotalElements != 0 || len(pg.Content) != 0 {
		t.Fatalf("disjoint U+001F libraryId groups collapsed: got %v total=%d", seriesIDs(pg), pg.TotalElements)
	}
	dupUS := `{"condition":{"allOf":[
		{"anyOf":[{"libraryId":{"operator":"is","value":"k-lib-2"}},{"libraryId":{"operator":"is","value":"x\u001fk-lib-1"}}]},
		{"anyOf":[{"libraryId":{"operator":"is","value":"k-lib-2"}},{"libraryId":{"operator":"is","value":"x\u001fk-lib-1"}}]}
	]}}`
	if pg := postSeries(alice, "/komga/api/v1/series/list", dupUS); !slices.Equal(seriesIDs(pg), []string{"k-s-2"}) || pg.TotalElements != 1 {
		t.Fatalf("identical U+001F libraryId groups got %v total=%d, want [k-s-2]", seriesIDs(pg), pg.TotalElements)
	}
}
