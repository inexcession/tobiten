package komga_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

type fakeLibraryService struct {
	libraries         []app.Library
	series            []app.Series
	volumes           []app.Volume
	counts            map[string]app.SeriesBookCounts
	lastSeriesFilter  app.SeriesFilter
	lastVolumeFilter  app.VolumeFilter
	lastSeriesIDsCall []string
}

func (f *fakeLibraryService) ListLibraries(_ context.Context, _ *domain.Principal, _ app.LibraryFilter) (*app.LibraryPage, error) {
	return &app.LibraryPage{Items: f.libraries, TotalCount: int64(len(f.libraries)), Limit: app.MaxLibraryPageLimit}, nil
}

func (f *fakeLibraryService) GetLibrary(_ context.Context, _ *domain.Principal, id string) (*app.Library, error) {
	for i := range f.libraries {
		if f.libraries[i].ID == id {
			return &f.libraries[i], nil
		}
	}
	return nil, app.ErrNotFound
}

func (f *fakeLibraryService) BrowseFolder(_ context.Context, _ *domain.Principal, _ app.FolderBrowseFilter) (*app.FolderBrowseResult, error) {
	return &app.FolderBrowseResult{Entries: []app.FolderEntry{}}, nil
}

func (f *fakeLibraryService) ListSeries(_ context.Context, _ *domain.Principal, filter app.SeriesFilter) (*app.SeriesPage, error) {
	f.lastSeriesFilter = filter
	var filtered []app.Series
	for _, s := range f.series {
		if len(filter.IDs) > 0 && !contains(filter.IDs, s.ID) {
			continue
		}
		if len(filter.LibraryIDs) > 0 && !contains(filter.LibraryIDs, s.LibraryID) {
			continue
		}
		if filter.Search != "" && !strings.Contains(strings.ToLower(s.Title), strings.ToLower(filter.Search)) {
			continue
		}
		filtered = append(filtered, s)
	}
	total := int64(len(filtered))
	start := min(filter.Offset, len(filtered))
	end := min(start+filter.Limit, len(filtered))
	return &app.SeriesPage{
		Items:      filtered[start:end],
		TotalCount: total,
		Limit:      filter.Limit,
		Offset:     filter.Offset,
	}, nil
}

func (f *fakeLibraryService) GetSeries(_ context.Context, _ *domain.Principal, id string) (*app.Series, error) {
	for i := range f.series {
		if f.series[i].ID == id {
			return &f.series[i], nil
		}
	}
	return nil, app.ErrNotFound
}

func (f *fakeLibraryService) ListVolumes(_ context.Context, _ *domain.Principal, filter app.VolumeFilter) (*app.VolumePage, error) {
	f.lastVolumeFilter = filter
	var filtered []app.Volume
	for _, v := range f.volumes {
		if len(filter.IDs) > 0 && !contains(filter.IDs, v.ID) {
			continue
		}
		if filter.SeriesID != "" {
			matched := false
			for _, m := range v.SeriesMemberships {
				if m.SeriesID == filter.SeriesID && (!filter.PrimaryMembershipOnly || m.IsPrimary) {
					matched = true
					break
				}
			}
			if !matched && len(v.SeriesMemberships) == 0 && v.SeriesID != nil && *v.SeriesID == filter.SeriesID {
				matched = true
			}
			if !matched {
				continue
			}
		}
		if filter.ExcludeMissing && v.IsMissing {
			continue
		}
		if filter.OnlyMissing && !v.IsMissing {
			continue
		}
		if len(filter.LibraryIDs) > 0 && !contains(filter.LibraryIDs, v.LibraryID) {
			continue
		}
		if filter.Search != "" && !strings.Contains(strings.ToLower(v.Title), strings.ToLower(filter.Search)) {
			continue
		}
		filtered = append(filtered, v)
	}
	total := int64(len(filtered))
	start := min(filter.Offset, len(filtered))
	end := min(start+filter.Limit, len(filtered))
	return &app.VolumePage{
		Items:      filtered[start:end],
		TotalCount: total,
		Limit:      filter.Limit,
		Offset:     filter.Offset,
	}, nil
}

func (f *fakeLibraryService) GetVolume(_ context.Context, _ *domain.Principal, id string) (*app.Volume, error) {
	for i := range f.volumes {
		if f.volumes[i].ID == id {
			return &f.volumes[i], nil
		}
	}
	return nil, app.ErrNotFound
}

func (f *fakeLibraryService) CountSeriesVolumes(_ context.Context, _ *domain.Principal, seriesIDs []string) (map[string]app.SeriesBookCounts, error) {
	f.lastSeriesIDsCall = seriesIDs
	out := make(map[string]app.SeriesBookCounts, len(seriesIDs))
	for _, id := range seriesIDs {
		out[id] = f.counts[id]
	}
	return out, nil
}

func (f *fakeLibraryService) ScanLibrary(_ context.Context, _ *domain.Principal, _ string) (string, error) {
	return "job-1", nil
}

type fakeCurationService struct {
	lastKind domain.ItemType
	lastID   string
	data     []byte
}

func (f *fakeCurationService) GetCover(_ context.Context, _ *domain.Principal, kind domain.ItemType, targetID string) (*app.CoverRendition, error) {
	f.lastKind = kind
	f.lastID = targetID
	return &app.CoverRendition{
		TargetID:    targetID,
		ContentType: "image/jpeg",
		Data:        f.data,
		ETag:        `"etag-` + targetID + `"`,
	}, nil
}
func (f *fakeCurationService) HidePage(context.Context, *domain.Principal, app.HidePageRequest) error {
	return nil
}
func (f *fakeCurationService) StageTrash(context.Context, *domain.Principal, app.StageTrashRequest) error {
	return nil
}
func (f *fakeCurationService) ListTrash(context.Context, *domain.Principal) ([]app.TrashItem, error) {
	return nil, nil
}
func (f *fakeCurationService) RestoreTrash(context.Context, *domain.Principal, string) error {
	return nil
}
func (f *fakeCurationService) PurgeTrash(context.Context, *domain.Principal, app.PurgeTrashRequest) (string, error) {
	return "", nil
}

type fakeKomgaSessionSvc struct {
	calls int
	token string
}

func (f *fakeKomgaSessionSvc) CreateKomgaSession(_ context.Context, _ *domain.Principal, _ bool) (*app.KomgaSessionResult, error) {
	f.calls++
	return &app.KomgaSessionResult{
		Token:     f.token,
		ExpiresAt: time.Now().UTC().Add(time.Hour),
	}, nil
}

func (f *fakeKomgaSessionSvc) EnsureKomgaSession(ctx context.Context, p *domain.Principal, _ string) (*app.KomgaSessionResult, error) {
	return f.CreateKomgaSession(ctx, p, false)
}

type staticBasicAuth struct {
	principal *domain.Principal
}

func (a *staticBasicAuth) Name() string                { return "test-basic" }
func (a *staticBasicAuth) Tier() module.CredentialTier { return module.CredentialTierExplicit }
func (a *staticBasicAuth) Authenticate(r *http.Request) (module.AuthResult, error) {
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, "Basic ") {
		return module.AuthPass(), nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(hdr, "Basic "))
	if err != nil || string(raw) != "reader:secret" {
		return module.AuthResult{Handled: true}, app.ErrUnauthorized
	}
	return module.AuthSuccess(a.principal), nil
}

func contains(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func readerPrincipal() *domain.Principal {
	var readerRole domain.Role
	for _, r := range domain.BuiltInRoles() {
		if r.Name == "Reader" {
			readerRole = r
			break
		}
	}
	p := domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{readerRole},
		domain.CredentialKindPassword,
		"cred-reader",
		nil,
	)
	p.CredentialHashDigest = "digest-reader"
	return p
}

func newTestServer(t *testing.T, baseURL string, lib *fakeLibraryService, cur *fakeCurationService, ks *fakeKomgaSessionSvc) *api.Server {
	t.Helper()
	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	svcs := &app.Services{
		Library:      lib,
		Curation:     cur,
		KomgaSession: ks,
	}
	_ = reg.Register(komga.NewModule(svcs, komga.Options{
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	}))
	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: baseURL,
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:   cfg,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return srv
}

func basicHeader() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte("reader:secret"))
}

func seedFixture() (*fakeLibraryService, *fakeCurationService, *fakeKomgaSessionSvc) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	serID := "ser-1"
	num1 := 1.0
	lib := &fakeLibraryService{
		libraries: []app.Library{{ID: "lib-1", Name: "Manga", State: "ONLINE", CreatedAt: now}},
		series: []app.Series{
			{
				ID:        "ser-1",
				LibraryID: "lib-1",
				Title:     "One-Punch Man",
				TitleSort: "One-Punch Man",
				Status:    "ONGOING",
				Genres:    []string{"Action"},
				Tags:      []string{},
				CreatedAt: now,
				UpdatedAt: now,
			},
			{
				ID:        "ser-2",
				LibraryID: "lib-2",
				Title:     "Naruto",
				TitleSort: "Naruto",
				Status:    "ENDED",
				Genres:    []string{},
				Tags:      []string{},
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
		volumes: []app.Volume{
			{
				ID:                    "vol-1",
				LibraryID:             "lib-1",
				SeriesID:              &serID,
				Number:                &num1,
				NumberSort:            1,
				Title:                 "",
				PageCount:             191,
				AssetCount:            1,
				IsMissing:             false,
				SelectedAssetFileSize: 231357694,
				SelectedAssetFormat:   "CBZ",
				SelectedAssetName:     "One-Punch Man v01.cbz",
				CreatedAt:             now,
				UpdatedAt:             now,
			},
			{
				ID:         "vol-standalone",
				LibraryID:  "lib-1",
				SeriesID:   nil,
				NumberSort: 1,
				Title:      "Oneshot Story",
				PageCount:  42,
				AssetCount: 1,
				IsMissing:  false,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
			{
				ID:         "vol-missing",
				LibraryID:  "lib-1",
				SeriesID:   &serID,
				NumberSort: 99,
				Title:      "Missing Vol",
				PageCount:  0,
				AssetCount: 0,
				IsMissing:  true,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
		},
		counts: map[string]app.SeriesBookCounts{
			"ser-1": {Total: 1, Read: 0, Unread: 1, InProgress: 0},
			"ser-2": {Total: 3, Read: 1, Unread: 2, InProgress: 0},
		},
	}
	cur := &fakeCurationService{data: []byte{0xFF, 0xD8, 0xFF, 0xE0}}
	ks := &fakeKomgaSessionSvc{token: "komga-tok-123"}
	return lib, cur, ks
}

func TestKomgaAuth_UnauthenticatedReturns401WithBasicChallenge(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	cases := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/komga/api/v1/libraries"},
		{http.MethodPost, "/komga/api/v1/series/list"},
		{http.MethodGet, "/komga/api/v1/series/ser-1/books"},
		{http.MethodPost, "/komga/api/v1/books/list"},
		{http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail"},
		{http.MethodGet, "/komga/api/v1/books/vol-1/thumbnail"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want 401", tc.method, tc.path, rec.Code)
		}
		if !strings.HasPrefix(rec.Header().Get("WWW-Authenticate"), "Basic") {
			t.Errorf("%s %s missing Basic challenge: %q", tc.method, tc.path, rec.Header().Get("WWW-Authenticate"))
		}
	}
}

func TestKomgaLibrariesCompanionAndUnknown404(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "https://books.example.com/comics", lib, cur, ks)
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /komga/api/v1/libraries = %d, body=%s", rec.Code, rec.Body.String())
	}
	var libs []komga.LibraryDto
	if err := json.Unmarshal(rec.Body.Bytes(), &libs); err != nil {
		t.Fatalf("unmarshal libraries: %v", err)
	}
	if len(libs) != 1 || libs[0].ID != "lib-1" || libs[0].Name != "Manga" {
		t.Fatalf("unexpected libraries payload: %+v", libs)
	}
	if ks.calls != 1 {
		t.Errorf("CreateKomgaSession calls = %d, want 1", ks.calls)
	}
	var sessCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie on Basic auth")
	}
	if sessCookie.Path != "/comics/komga" || !sessCookie.HttpOnly || !sessCookie.Secure || sessCookie.SameSite != http.SameSiteLaxMode {
		t.Errorf("unexpected cookie attributes: %+v", sessCookie)
	}

	for _, emptyArrPath := range []string{"/komga/api/v1/genres", "/komga/api/v1/tags", "/komga/api/v1/publishers", "/komga/api/v1/authors"} {
		r := httptest.NewRequest(http.MethodGet, emptyArrPath, nil)
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != "[]" {
			t.Errorf("GET %s = (%d, %q), want (200, [])", emptyArrPath, w.Code, w.Body.String())
		}
	}

	for _, emptyPagePath := range []string{"/komga/api/v1/collections?unpaged=true", "/komga/api/v1/readlists?page=0"} {
		r := httptest.NewRequest(http.MethodGet, emptyPagePath, nil)
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", emptyPagePath, w.Code)
		}
		var page komga.SpringPage[json.RawMessage]
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatalf("unmarshal %s: %v", emptyPagePath, err)
		}
		if !page.Empty || page.TotalElements != 0 || !page.Last {
			t.Errorf("GET %s unexpected page: %+v", emptyPagePath, page)
		}
	}

	// Unknown route under /komga returns JSON 404.
	r404 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/does-not-exist", nil)
	r404.Header.Set("Authorization", basicHeader())
	w404 := httptest.NewRecorder()
	h.ServeHTTP(w404, r404)
	if w404.Code != http.StatusNotFound || !strings.Contains(w404.Header().Get("Content-Type"), "application/json") {
		t.Errorf("unknown /komga path = (%d, %q), want (404, application/json)", w404.Code, w404.Header().Get("Content-Type"))
	}
}

func TestKomgaSeriesAndBooksList_ContractAndRequiredFields(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	// Untagged condition + Lucene-escaped search term.
	body := `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}},{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}}]}]},"fullTextSearch":"One\\-Punch"}`
	req := httptest.NewRequest(http.MethodPost, "/komga/api/v1/series/list?page=0&size=20&sort=metadata.titleSort,asc", strings.NewReader(body))
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /komga/api/v1/series/list = %d, body=%s", rec.Code, rec.Body.String())
	}

	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("unmarshal series page: %v", err)
	}
	content := raw["content"].([]any)
	if len(content) != 1 {
		t.Fatalf("expected 1 series, got %d (filter=%+v)", len(content), lib.lastSeriesFilter)
	}
	s := content[0].(map[string]any)
	for _, key := range []string{"booksCount", "booksReadCount", "booksUnreadCount", "booksInProgressCount", "fileLastModified", "metadata", "booksMetadata"} {
		if _, ok := s[key]; !ok {
			t.Errorf("SeriesDto missing required field %q", key)
		}
	}
	meta := s["metadata"].(map[string]any)
	for _, key := range []string{"titleLock", "summaryLock", "readingDirectionLock", "publisherLock", "ageRatingLock", "languageLock", "genresLock", "tagsLock", "ageRating", "totalBookCount"} {
		if _, ok := meta[key]; !ok {
			t.Errorf("SeriesMetadataDto missing required field %q", key)
		}
	}
	if meta["summary"] != "" || meta["publisher"] != "" || meta["language"] != "" {
		t.Errorf("expected non-null empty strings in SeriesMetadataDto, got summary=%v publisher=%v language=%v", meta["summary"], meta["publisher"], meta["language"])
	}
	if meta["ageRating"] != nil {
		t.Errorf("expected explicit null ageRating, got %v", meta["ageRating"])
	}

	// size=0 count query (Komelia behavior).
	reqZero := httptest.NewRequest(http.MethodPost, "/komga/api/v1/series/list?size=0", strings.NewReader(`{}`))
	reqZero.Header.Set("Authorization", basicHeader())
	recZero := httptest.NewRecorder()
	h.ServeHTTP(recZero, reqZero)
	var zeroPage komga.SpringPage[komga.SeriesDto]
	if err := json.Unmarshal(recZero.Body.Bytes(), &zeroPage); err != nil {
		t.Fatalf("unmarshal zero page: %v", err)
	}
	if zeroPage.TotalElements != 2 || len(zeroPage.Content) != 0 || zeroPage.Size != 0 || !zeroPage.Last {
		t.Errorf("unexpected size=0 response: %+v", zeroPage)
	}

	// Tagged condition with deleted=isTrue on books/list returns only missing volume.
	delBody := `{"condition":{"type":"allOf","conditions":[{"type":"deleted","operator":{"operator":"isTrue"}}]}}`
	reqDel := httptest.NewRequest(http.MethodPost, "/komga/api/v1/books/list", strings.NewReader(delBody))
	reqDel.Header.Set("Authorization", basicHeader())
	recDel := httptest.NewRecorder()
	h.ServeHTTP(recDel, reqDel)
	var delPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recDel.Body.Bytes(), &delPage); err != nil {
		t.Fatalf("unmarshal deleted books: %v", err)
	}
	if len(delPage.Content) != 1 || !delPage.Content[0].Deleted || delPage.Content[0].Media.Status != "UNKNOWN" || delPage.Content[0].Media.PagesCount != 0 {
		t.Errorf("unexpected deleted books response: %+v", delPage.Content)
	}

	// Default books/list excludes missing volume and projects standalone oneshot + non-empty fallback title.
	reqBooks := httptest.NewRequest(http.MethodPost, "/komga/api/v1/books/list?unpaged=true", strings.NewReader(`{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`))
	reqBooks.Header.Set("Authorization", basicHeader())
	recBooks := httptest.NewRecorder()
	h.ServeHTTP(recBooks, reqBooks)
	var booksPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recBooks.Body.Bytes(), &booksPage); err != nil {
		t.Fatalf("unmarshal books: %v", err)
	}
	if len(booksPage.Content) != 2 || !booksPage.Pageable.Unpaged {
		t.Fatalf("unexpected books page: len=%d unpaged=%v", len(booksPage.Content), booksPage.Pageable.Unpaged)
	}
	if booksPage.Content[0].Metadata.Title == "" || booksPage.Content[0].SizeBytes != 231357694 {
		t.Errorf("unexpected first book DTO: %+v", booksPage.Content[0])
	}
	if !booksPage.Content[1].Oneshot || booksPage.Content[1].SeriesID != "vol-standalone" {
		t.Errorf("expected standalone oneshot projection, got: %+v", booksPage.Content[1])
	}
}

func TestKomgaThumbnailsAndDisabledModule(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "image/jpeg" || rec.Header().Get("Cache-Control") != "private, no-cache" || !bytes.Equal(rec.Body.Bytes(), cur.data) {
		t.Fatalf("series thumbnail mismatch: code=%d ct=%q cc=%q etag=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Cache-Control"), rec.Header().Get("ETag"))
	}
	if cur.lastKind != domain.ItemTypeSeries || cur.lastID != "ser-1" {
		t.Errorf("unexpected cover lookup: kind=%s id=%s", cur.lastKind, cur.lastID)
	}

	reqBook := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/thumbnail", nil)
	reqBook.Header.Set("Authorization", basicHeader())
	recBook := httptest.NewRecorder()
	h.ServeHTTP(recBook, reqBook)
	if recBook.Code != http.StatusOK || cur.lastKind != domain.ItemTypeVolume || cur.lastID != "vol-1" {
		t.Errorf("book thumbnail mismatch: code=%d kind=%s id=%s", recBook.Code, cur.lastKind, cur.lastID)
	}

	// Disabled komga module removes its routes (404 when authenticated via core authenticator).
	regOff := module.NewRegistry()
	_ = regOff.Register(api.NewSystemModule())
	_ = regOff.Register(komga.NewModule(&app.Services{Library: lib, Curation: cur, KomgaSession: ks}, komga.Options{}))
	srvOff, err := api.NewServer(api.ServerOptions{
		Config: &config.Config{
			Host:            "127.0.0.1",
			Port:            0,
			BaseURL:         "http://localhost:8080",
			DisabledModules: []string{"komga"},
		},
		Registry:       regOff,
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	})
	if err != nil {
		t.Fatalf("NewServer(disabled): %v", err)
	}
	reqOff := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	reqOff.Header.Set("Authorization", basicHeader())
	recOff := httptest.NewRecorder()
	srvOff.Handler().ServeHTTP(recOff, reqOff)
	if recOff.Code != http.StatusNotFound {
		t.Errorf("disabled komga module status = %d, want 404", recOff.Code)
	}
}

func TestKomgaSeriesBooks_ContractFilteringAndCap(t *testing.T) {
	lib, cur, ks := seedFixture()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	ser1 := "ser-1"
	pos1, pos2, pos4 := 1.0, 2.0, 4.0
	num1, num2, num4 := 1.0, 2.0, 4.0
	lib.volumes = []app.Volume{
		{
			ID:                    "vol-1",
			LibraryID:             "lib-1",
			SeriesID:              &ser1,
			SeriesMemberships:     []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos1}},
			Number:                &num1,
			NumberSort:            1,
			PageCount:             191,
			AssetCount:            1,
			SelectedAssetFileSize: 1000,
			SelectedAssetFormat:   "CBZ",
			SelectedAssetName:     "One-Punch Man v01.cbz",
			CreatedAt:             now,
			UpdatedAt:             now,
		},
		{
			ID:        "vol-2",
			LibraryID: "lib-1",
			SeriesID:  &ser1,
			SeriesMemberships: []app.SeriesMembership{
				{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos2},
				{SeriesID: "ser-2", IsPrimary: false, Kind: "SUB_SERIES", Position: &pos4},
			},
			Number:                &num2,
			NumberSort:            2,
			PageCount:             186,
			AssetCount:            1,
			SelectedAssetFileSize: 2000,
			SelectedAssetFormat:   "CBZ",
			SelectedAssetName:     "One-Punch Man v02.cbz",
			CreatedAt:             now,
			UpdatedAt:             now,
		},
		{
			ID:                    "vol-4",
			LibraryID:             "lib-1",
			SeriesID:              &ser1,
			SeriesMemberships:     []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos4}},
			Number:                &num4,
			NumberSort:            4,
			PageCount:             199,
			AssetCount:            1,
			SelectedAssetFileSize: 4000,
			SelectedAssetFormat:   "CBZ",
			SelectedAssetName:     "One-Punch Man v04.cbz",
			CreatedAt:             now,
			UpdatedAt:             now,
		},
		{
			ID:                "vol-missing",
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos4}},
			NumberSort:        99,
			Title:             "Missing Vol",
			IsMissing:         true,
			CreatedAt:         now,
			UpdatedAt:         now,
		},
	}

	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	// Mihon chapter-list request shape: unpaged=true&media_status=READY&deleted=false.
	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET series books = %d, body=%s", rec.Code, rec.Body.String())
	}
	if !lib.lastVolumeFilter.PrimaryMembershipOnly || !lib.lastVolumeFilter.ExcludeMissing || lib.lastVolumeFilter.SeriesID != "ser-1" {
		t.Fatalf("unexpected volume filter passed to service: %+v", lib.lastVolumeFilter)
	}

	var page komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("unmarshal series books: %v", err)
	}
	if !page.Pageable.Unpaged || page.Pageable.Paged || !page.First || !page.Last || page.TotalElements != 3 || page.NumberOfElements != 3 || page.Size != 3 || page.TotalPages != 1 {
		t.Fatalf("unexpected unpaged envelope: %+v", page)
	}
	wantNums := []string{"1", "2", "4"}
	for i, want := range wantNums {
		b := page.Content[i]
		if b.SeriesID != "ser-1" || b.SeriesTitle != "One-Punch Man" || b.Metadata.Number != want || b.Deleted || b.Media.Status != "READY" || b.Oneshot {
			t.Errorf("book[%d] mismatch: %+v", i, b)
		}
	}

	// Verify required fields and explicit null readProgress.
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("unmarshal raw: %v", err)
	}
	firstBook := raw["content"].([]any)[0].(map[string]any)
	for _, key := range []string{"id", "seriesId", "seriesTitle", "number", "sizeBytes", "media", "metadata", "readProgress", "deleted", "oneshot"} {
		if _, ok := firstBook[key]; !ok {
			t.Errorf("BookDto missing required field %q", key)
		}
	}
	if firstBook["readProgress"] != nil {
		t.Errorf("expected explicit null readProgress, got %v", firstBook["readProgress"])
	}

	// Secondary membership series returns empty page.
	reqSec := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-2/books?unpaged=true&media_status=READY&deleted=false", nil)
	reqSec.Header.Set("Authorization", basicHeader())
	recSec := httptest.NewRecorder()
	h.ServeHTTP(recSec, reqSec)
	var secPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recSec.Body.Bytes(), &secPage); err != nil {
		t.Fatalf("unmarshal secondary series books: %v", err)
	}
	if recSec.Code != http.StatusOK || !secPage.Empty || secPage.TotalElements != 0 || !secPage.Last {
		t.Fatalf("expected empty page for secondary-only series, got code=%d page=%+v", recSec.Code, secPage)
	}

	// Missing series returns JSON 404.
	req404 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/does-not-exist/books", nil)
	req404.Header.Set("Authorization", basicHeader())
	rec404 := httptest.NewRecorder()
	h.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound || !strings.Contains(rec404.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("missing series books = (%d, %q), want (404, application/json)", rec404.Code, rec404.Header().Get("Content-Type"))
	}

	// Filter combinations for media_status and deleted.
	cases := []struct {
		query         string
		wantTotal     int64
		wantOnlyMiss  bool
		wantExclMiss  bool
		wantExclRestr bool
		skipFilterChk bool
	}{
		{"deleted=true", 1, true, false, false, false},
		{"media_status=UNKNOWN", 1, true, false, false, false},
		{"media_status=UNKNOWN&deleted=true", 1, true, false, false, false},
		{"media_status=READY&deleted=true", 0, false, false, false, true},
		{"media_status=UNKNOWN&deleted=false", 0, false, false, false, true},
		{"media_status=ERROR", 0, false, false, false, true},
		{"media_status=READY,UNKNOWN", 4, false, false, true, false},
		{"media_status=READY", 3, false, true, false, false},
		{"", 3, false, true, false, false},
	}
	for _, tc := range cases {
		lib.lastVolumeFilter = app.VolumeFilter{}
		target := "/komga/api/v1/series/ser-1/books"
		if tc.query != "" {
			target += "?" + tc.query
		}
		r := httptest.NewRequest(http.MethodGet, target, nil)
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("GET %s = %d", target, w.Code)
			continue
		}
		var pg komga.SpringPage[komga.BookDto]
		if err := json.Unmarshal(w.Body.Bytes(), &pg); err != nil {
			t.Errorf("unmarshal %s: %v", target, err)
			continue
		}
		if pg.TotalElements != tc.wantTotal {
			t.Errorf("GET %s totalElements=%d, want %d", target, pg.TotalElements, tc.wantTotal)
		}
		if !tc.skipFilterChk {
			f := lib.lastVolumeFilter
			if f.OnlyMissing != tc.wantOnlyMiss || f.ExcludeMissing != tc.wantExclMiss || f.ExcludeRestrictedOnly != tc.wantExclRestr {
				t.Errorf("GET %s filter=%+v, want onlyMiss=%v exclMiss=%v exclRestr=%v", target, f, tc.wantOnlyMiss, tc.wantExclMiss, tc.wantExclRestr)
			}
		}
	}

	// size=0 count query.
	reqZero := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/books?size=0&media_status=READY&deleted=false", nil)
	reqZero.Header.Set("Authorization", basicHeader())
	recZero := httptest.NewRecorder()
	h.ServeHTTP(recZero, reqZero)
	var zeroPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recZero.Body.Bytes(), &zeroPage); err != nil {
		t.Fatalf("unmarshal zero page: %v", err)
	}
	if zeroPage.TotalElements != 3 || len(zeroPage.Content) != 0 || zeroPage.Size != 0 || !zeroPage.Last {
		t.Errorf("unexpected size=0 page: %+v", zeroPage)
	}

	// Listing cap: > MaxLibraryPageLimit with unpaged=true is bounded and sets last=false.
	const totalCapTest = app.MaxLibraryPageLimit + 5
	capped := make([]app.Volume, totalCapTest)
	for i := range capped {
		pos := float64(i + 1)
		capped[i] = app.Volume{
			ID:                fmt.Sprintf("vol-%03d", i+1),
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos}},
			Number:            &pos,
			NumberSort:        pos,
			PageCount:         10,
			AssetCount:        1,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
	}
	lib.volumes = capped
	reqCap := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", nil)
	reqCap.Header.Set("Authorization", basicHeader())
	recCap := httptest.NewRecorder()
	h.ServeHTTP(recCap, reqCap)
	var capPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recCap.Body.Bytes(), &capPage); err != nil {
		t.Fatalf("unmarshal cap page: %v", err)
	}
	if len(capPage.Content) != app.MaxLibraryPageLimit || capPage.Size != app.MaxLibraryPageLimit || capPage.NumberOfElements != app.MaxLibraryPageLimit || capPage.TotalElements != totalCapTest || !capPage.First || capPage.Last || !capPage.Pageable.Unpaged {
		t.Fatalf("unexpected capped unpaged envelope: len=%d size=%d noe=%d total=%d first=%v last=%v unpaged=%v",
			len(capPage.Content), capPage.Size, capPage.NumberOfElements, capPage.TotalElements, capPage.First, capPage.Last, capPage.Pageable.Unpaged)
	}
}
