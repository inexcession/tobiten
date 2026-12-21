package komga_test

import (
	"bytes"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

type parsedOPDSFeed struct {
	XMLName xml.Name `xml:"http://www.w3.org/2005/Atom feed"`
	ID      string   `xml:"id"`
	Title   string   `xml:"title"`
	Updated string   `xml:"updated"`
	Author  struct {
		Name string `xml:"name"`
		URI  string `xml:"uri"`
	} `xml:"author"`
	Links   []parsedOPDSLink  `xml:"link"`
	Entries []parsedOPDSEntry `xml:"entry"`
}

type parsedOPDSLink struct {
	Rel    string `xml:"rel,attr"`
	Href   string `xml:"href,attr"`
	Type   string `xml:"type,attr"`
	Title  string `xml:"title,attr"`
	Length int64  `xml:"length,attr"`
}

type parsedOPDSEntry struct {
	ID      string           `xml:"id"`
	Title   string           `xml:"title"`
	Updated string           `xml:"updated"`
	Summary string           `xml:"summary"`
	Content string           `xml:"content"`
	Links   []parsedOPDSLink `xml:"link"`
}

func (f parsedOPDSFeed) linkByRel(rel string) (parsedOPDSLink, bool) {
	for _, l := range f.Links {
		if l.Rel == rel {
			return l, true
		}
	}
	return parsedOPDSLink{}, false
}

func (e parsedOPDSEntry) linkByRel(rel string) (parsedOPDSLink, bool) {
	for _, l := range e.Links {
		if l.Rel == rel {
			return l, true
		}
	}
	return parsedOPDSLink{}, false
}

func decodeOPDSFeed(t *testing.T, body []byte) parsedOPDSFeed {
	t.Helper()
	if !utf8.Valid(body) {
		t.Fatalf("OPDS response body is not valid UTF-8: %q", body)
	}
	if bytes.ContainsRune(body, utf8.RuneError) {
		t.Fatalf("OPDS response body contains U+FFFD replacement character: %q", string(body))
	}
	var feed parsedOPDSFeed
	dec := xml.NewDecoder(bytes.NewReader(body))
	dec.Strict = true
	if err := dec.Decode(&feed); err != nil {
		t.Fatalf("strict XML decode failed: %v\nbody=%s", err, string(body))
	}
	if feed.Author.Name != "Komga" || feed.Author.URI != "https://github.com/gotson/komga" {
		t.Fatalf("author = %+v, want Komga / https://github.com/gotson/komga", feed.Author)
	}
	return feed
}

func newOPDSTestServer(t *testing.T, baseURL string, svcs *app.Services, auths ...module.Authenticator) *api.Server {
	t.Helper()
	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	_ = reg.Register(komga.NewModule(svcs, komga.Options{Authenticators: auths}))
	srv, err := api.NewServer(api.ServerOptions{
		Config: &config.Config{
			Host:    "127.0.0.1",
			Port:    0,
			BaseURL: baseURL,
		},
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("api.NewServer: %v", err)
	}
	return srv
}

func serveOPDS(t *testing.T, srv *api.Server, method, target string, authHeader string, extraHeaders map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestOPDSCatalogNavigationDiscoveryAndDownload(t *testing.T) {
	const publicBase = "https://books.example.com/comics"
	opdsPathFromPublicURL := func(rawURL string) string {
		t.Helper()
		u, err := url.Parse(rawURL)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", rawURL, err)
		}
		base, err := url.Parse(publicBase)
		if err != nil {
			t.Fatalf("url.Parse base(%q): %v", publicBase, err)
		}
		if u.Scheme != base.Scheme || u.Host != base.Host {
			t.Fatalf("link origin = %s://%s, want %s://%s (url=%q)", u.Scheme, u.Host, base.Scheme, base.Host, rawURL)
		}
		if base.Path != "" && !strings.HasPrefix(u.Path, base.Path+"/") && u.Path != base.Path {
			t.Fatalf("link %q does not preserve configured base subpath %q", rawURL, base.Path)
		}
		return u.RequestURI()
	}
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)
	t3 := t2.Add(time.Hour)

	ser1 := "ser-1"
	num1, num2 := 1.0, 2.0
	summary1 := "Hero & <Sidekick> \"Vol. 1\"\x00\x01\x07\x08\x0b\x0c\x1b\x1f\x7f\u0085\uFFFE\uFFFF\t\nend"
	cbzData := []byte("PK\x03\x04fake-cbz-bytes-for-opds-download")

	libSvc := &fakeLibraryService{
		libraries: []app.Library{
			{ID: "lib-1", Name: "Manga <1> & More", CreatedAt: t1},
			{ID: "lib-2", Name: "Western", CreatedAt: t2},
		},
		series: []app.Series{
			{ID: "ser-1", LibraryID: "lib-1", Title: "Alpha & Beta\x07", TitleSort: "Alpha & Beta", Summary: &summary1, UpdatedAt: t2},
			{ID: "ser-2", LibraryID: "lib-1", Title: "Gamma", TitleSort: "Gamma", UpdatedAt: t3},
			{ID: "ser-3", LibraryID: "lib-2", Title: "Delta", TitleSort: "Delta", UpdatedAt: t1},
		},
		volumes: []app.Volume{
			{
				ID:                    "vol-1",
				LibraryID:             "lib-1",
				SeriesID:              &ser1,
				SeriesMemberships:     []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Position: &num1}},
				Number:                &num1,
				NumberSort:            1,
				Title:                 "Vol 1 <Special>\x0b",
				Summary:               &summary1,
				SelectedAssetName:     "sub/dir/Alpha & Beta #1\x01.cbz",
				SelectedAssetFormat:   "CBZ",
				SelectedAssetFileSize: int64(len(cbzData)),
				UpdatedAt:             t2,
			},
			{
				ID:                    "vol-2",
				LibraryID:             "lib-1",
				SeriesID:              &ser1,
				SeriesMemberships:     []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Position: &num2}},
				Number:                &num2,
				NumberSort:            2,
				Title:                 "Vol 2",
				SelectedAssetName:     "..",
				SelectedAssetFormat:   "CBZ",
				SelectedAssetFileSize: int64(len(cbzData)),
				UpdatedAt:             t3,
			},
			{
				ID:                    "vol-miss",
				LibraryID:             "lib-1",
				SeriesID:              &ser1,
				SeriesMemberships:     []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Position: &num2}},
				Number:                &num2,
				NumberSort:            3,
				Title:                 "Missing Vol",
				IsMissing:             true,
				SelectedAssetFormat:   "CBZ",
				SelectedAssetFileSize: 0,
				UpdatedAt:             t3,
			},
		},
		counts: map[string]app.SeriesBookCounts{"ser-1": {Total: 2}},
	}
	pageSvc := &fakePageService{
		files:     map[string][]byte{"vol-1": cbzData, "vol-2": cbzData},
		fileNames: map[string]string{"vol-1": "Alpha & Beta #1.cbz", "vol-2": "Vol 2.cbz"},
	}

	srv := newOPDSTestServer(t, publicBase, &app.Services{
		Library: libSvc,
		Pages:   pageSvc,
	}, &staticBasicAuth{principal: readerPrincipal()})
	basic := basicHeader()
	forgedHeaders := map[string]string{
		"Host":               "evil.invalid",
		"X-Forwarded-Host":   "evil.invalid",
		"X-Forwarded-Proto":  "http",
		"X-Forwarded-Prefix": "/evil",
		"Forwarded":          "host=evil.invalid;proto=http",
	}

	// 1. Root catalog shape, HEAD support, and forged proxy headers ignored.
	catRec := serveOPDS(t, srv, http.MethodGet, "/comics/komga/opds/v1.2/catalog", basic, forgedHeaders)
	if catRec.Code != http.StatusOK {
		t.Fatalf("GET catalog = %d, body=%s", catRec.Code, catRec.Body.String())
	}
	if ct := catRec.Header().Get("Content-Type"); !strings.Contains(ct, "application/atom+xml") || !strings.Contains(ct, "kind=navigation") {
		t.Fatalf("catalog Content-Type = %q", ct)
	}
	if cc := catRec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("catalog Cache-Control = %q, want no-store", cc)
	}
	if strings.Contains(catRec.Body.String(), "evil.invalid") || strings.Contains(catRec.Body.String(), "/evil/") {
		t.Fatalf("forged proxy header leaked into OPDS catalog: %s", catRec.Body.String())
	}
	catFeed := decodeOPDSFeed(t, catRec.Body.Bytes())
	if catFeed.ID != "root" {
		t.Fatalf("catalog id = %q, want root", catFeed.ID)
	}
	selfLink, ok := catFeed.linkByRel("self")
	if !ok || selfLink.Href != publicBase+"/komga/opds/v1.2/catalog" {
		t.Fatalf("catalog self link = %+v, want %s", selfLink, publicBase+"/komga/opds/v1.2/catalog")
	}
	startLink, ok := catFeed.linkByRel("start")
	if !ok || startLink.Href != selfLink.Href {
		t.Fatalf("catalog start link = %+v, want %s", startLink, selfLink.Href)
	}
	if len(catFeed.Entries) != 3 {
		t.Fatalf("catalog entries = %d, want 3", len(catFeed.Entries))
	}

	headRec := serveOPDS(t, srv, http.MethodHead, "/comics/komga/opds/v1.2/catalog", basic, nil)
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD catalog = (%d, len=%d), want (200, 0)", headRec.Code, headRec.Body.Len())
	}
	if headRec.Header().Get("Content-Length") == "" || headRec.Header().Get("Content-Length") == "0" {
		t.Fatalf("HEAD catalog Content-Length = %q, want positive length", headRec.Header().Get("Content-Length"))
	}

	// 2. Panels sibling-API discovery rule: strip /opds/v1.2/catalog and append /api/v1.
	const suffix = "/opds/v1.2/catalog"
	if !strings.HasSuffix(selfLink.Href, suffix) {
		t.Fatalf("catalog URL %q missing suffix %q", selfLink.Href, suffix)
	}
	discoveredAPIBase := strings.TrimSuffix(selfLink.Href, suffix) + "/api/v1"
	wantAPIBase := publicBase + "/komga/api/v1"
	if discoveredAPIBase != wantAPIBase {
		t.Fatalf("discovered API base = %q, want %q", discoveredAPIBase, wantAPIBase)
	}

	// 3. Libraries feed pagination & XML escaping.
	libsRec := serveOPDS(t, srv, http.MethodGet, "/comics/komga/opds/v1.2/libraries?size=1", basic, forgedHeaders)
	if libsRec.Code != http.StatusOK {
		t.Fatalf("GET libraries = %d", libsRec.Code)
	}
	libsFeed := decodeOPDSFeed(t, libsRec.Body.Bytes())
	if len(libsFeed.Entries) != 1 || libsFeed.Entries[0].ID != "lib-1" || libsFeed.Entries[0].Title != "Manga <1> & More" {
		t.Fatalf("libraries page 0 = %+v", libsFeed.Entries)
	}
	if _, hasPrev := libsFeed.linkByRel("previous"); hasPrev {
		t.Fatal("libraries page 0 must not emit previous link")
	}
	libsNext, ok := libsFeed.linkByRel("next")
	if !ok {
		t.Fatal("libraries page 0 missing next link")
	}
	libsP1Rec := serveOPDS(t, srv, http.MethodGet, opdsPathFromPublicURL(libsNext.Href), basic, nil)
	libsP1 := decodeOPDSFeed(t, libsP1Rec.Body.Bytes())
	if len(libsP1.Entries) != 1 || libsP1.Entries[0].ID != "lib-2" {
		t.Fatalf("libraries page 1 = %+v", libsP1.Entries)
	}
	if _, hasNext := libsP1.linkByRel("next"); hasNext {
		t.Fatal("libraries last page must not emit next link")
	}
	libsPrev, ok := libsP1.linkByRel("previous")
	if !ok || !strings.Contains(libsPrev.Href, "size=1") {
		t.Fatalf("libraries page 1 previous link = %+v", libsPrev)
	}

	// 4. Library series feed & search feed (preserving search across pagination links).
	libSerLink, ok := libsFeed.Entries[0].linkByRel("subsection")
	if !ok {
		t.Fatal("library entry missing subsection link")
	}
	libSerRec := serveOPDS(t, srv, http.MethodGet, opdsPathFromPublicURL(libSerLink.Href), basic, nil)
	libSerFeed := decodeOPDSFeed(t, libSerRec.Body.Bytes())
	if libSerFeed.ID != "lib-1" || len(libSerFeed.Entries) != 2 {
		t.Fatalf("library series feed = (id=%q, entries=%d), want (lib-1, 2)", libSerFeed.ID, len(libSerFeed.Entries))
	}

	serSearchRec := serveOPDS(t, srv, http.MethodGet, "/comics/komga/opds/v1.2/series?search=Alpha&size=1", basic, nil)
	serSearchFeed := decodeOPDSFeed(t, serSearchRec.Body.Bytes())
	if len(serSearchFeed.Entries) != 1 || serSearchFeed.Entries[0].ID != "ser-1" {
		t.Fatalf("series search entries = %+v", serSearchFeed.Entries)
	}
	if serSearchFeed.Entries[0].Title != "Alpha & Beta" {
		t.Fatalf("sanitized series title = %q, want %q", serSearchFeed.Entries[0].Title, "Alpha & Beta")
	}
	serSelf, _ := serSearchFeed.linkByRel("self")
	if !strings.Contains(serSelf.Href, "search=Alpha") || !strings.Contains(serSelf.Href, "size=1") {
		t.Fatalf("series search self link missing params: %q", serSelf.Href)
	}

	latestRec := serveOPDS(t, srv, http.MethodGet, "/comics/komga/opds/v1.2/series/latest?size=2", basic, nil)
	latestFeed := decodeOPDSFeed(t, latestRec.Body.Bytes())
	if latestFeed.ID != "latestSeries" || len(latestFeed.Entries) != 2 {
		t.Fatalf("latest feed = (id=%q, entries=%d)", latestFeed.ID, len(latestFeed.Entries))
	}
	if libSvc.lastSeriesFilter.Sort[0].Field != "updated_at" || !libSvc.lastSeriesFilter.Sort[0].Desc {
		t.Fatalf("latest sort = %+v, want updated_at DESC", libSvc.lastSeriesFilter.Sort)
	}

	// 5. Series books acquisition feed, bare IDs, sibling API lookup, and named acquisition link download.
	booksLink, ok := serSearchFeed.Entries[0].linkByRel("subsection")
	if !ok {
		t.Fatal("series entry missing subsection link")
	}
	booksRec := serveOPDS(t, srv, http.MethodGet, opdsPathFromPublicURL(booksLink.Href)+"?size=1", basic, forgedHeaders)
	if ct := booksRec.Header().Get("Content-Type"); !strings.Contains(ct, "kind=acquisition") {
		t.Fatalf("books Content-Type = %q", ct)
	}
	booksFeed := decodeOPDSFeed(t, booksRec.Body.Bytes())
	if booksFeed.ID != "ser-1" || len(booksFeed.Entries) != 1 {
		t.Fatalf("books feed page 0 = (id=%q, entries=%d)", booksFeed.ID, len(booksFeed.Entries))
	}
	if !libSvc.lastVolumeFilter.ExcludeMissing || !libSvc.lastVolumeFilter.ExcludeRestrictedOnly || !libSvc.lastVolumeFilter.PrimaryMembershipOnly {
		t.Fatalf("unexpected volume filter: %+v", libSvc.lastVolumeFilter)
	}
	entry1 := booksFeed.Entries[0]
	if entry1.ID != "vol-1" || entry1.Title != "Vol 1 <Special>" {
		t.Fatalf("entry1 = %+v", entry1)
	}
	wantSanitizedSummary := "Hero & <Sidekick> \"Vol. 1\"\t\nend"
	if entry1.Summary != wantSanitizedSummary {
		t.Fatalf("entry1.Summary = %q, want %q", entry1.Summary, wantSanitizedSummary)
	}
	if strings.Contains(booksRec.Body.String(), "opds-pse") {
		t.Fatal("unexpected opds-pse streaming link emitted")
	}
	acq1, ok := entry1.linkByRel("http://opds-spec.org/acquisition")
	if !ok {
		t.Fatal("entry1 missing acquisition link")
	}
	if acq1.Title != "Alpha & Beta #1.cbz" || acq1.Type != "application/zip" || acq1.Length != int64(len(cbzData)) {
		t.Fatalf("acq1 = %+v", acq1)
	}
	if !strings.Contains(acq1.Href, "/comics/komga/api/v1/books/vol-1/file/") {
		t.Fatalf("acq1.Href = %q", acq1.Href)
	}

	// Follow exact acquisition link to full-file handler.
	dlPath := opdsPathFromPublicURL(acq1.Href)
	dlRec := serveOPDS(t, srv, http.MethodGet, dlPath, basic, nil)
	if dlRec.Code != http.StatusOK || !bytes.Equal(dlRec.Body.Bytes(), cbzData) {
		t.Fatalf("GET %s = (%d, len=%d), want (200, len=%d)", dlPath, dlRec.Code, dlRec.Body.Len(), len(cbzData))
	}
	if cd := dlRec.Header().Get("Content-Disposition"); !strings.Contains(cd, "Alpha & Beta #1.cbz") {
		t.Fatalf("Content-Disposition = %q", cd)
	}

	// Verify discovered sibling API resolves bare IDs from the OPDS feed.
	serAPIRec := serveOPDS(t, srv, http.MethodGet, opdsPathFromPublicURL(discoveredAPIBase+"/series/"+serSearchFeed.Entries[0].ID), basic, nil)
	if serAPIRec.Code != http.StatusOK {
		t.Fatalf("sibling series GET = %d", serAPIRec.Code)
	}
	bookAPIRec := serveOPDS(t, srv, http.MethodGet, opdsPathFromPublicURL(discoveredAPIBase+"/books/"+entry1.ID), basic, nil)
	if bookAPIRec.Code != http.StatusOK {
		t.Fatalf("sibling book GET = %d", bookAPIRec.Code)
	}

	// Page 1 verifies filename fallback when SelectedAssetName is invalid ("..").
	booksNext, ok := booksFeed.linkByRel("next")
	if !ok {
		t.Fatal("books page 0 missing next link")
	}
	booksP1Rec := serveOPDS(t, srv, http.MethodGet, opdsPathFromPublicURL(booksNext.Href), basic, nil)
	booksP1 := decodeOPDSFeed(t, booksP1Rec.Body.Bytes())
	if len(booksP1.Entries) != 1 || booksP1.Entries[0].ID != "vol-2" {
		t.Fatalf("books page 1 = %+v", booksP1.Entries)
	}
	acq2, ok := booksP1.Entries[0].linkByRel("http://opds-spec.org/acquisition")
	if !ok || acq2.Title != "Vol 2.cbz" {
		t.Fatalf("acq2 fallback = %+v, want Title=Vol 2.cbz", acq2)
	}
}

func TestOPDSPagingBoundsSanitizationAndAuth(t *testing.T) {
	const publicBase = "https://books.example.com"
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ser1 := "ser-1"
	num1 := 1.0
	badUTF8 := "Bad\xff\xfeTitle\x00\x01\x02\x03\x04\x05\x06\x07\x08\x0b\x0c\x0e\x1f\x7f\u0080\u009f\uFFFE\uFFFF"
	libSvc := &fakeLibraryService{
		series: []app.Series{{ID: ser1, LibraryID: "lib-1", Title: badUTF8, TitleSort: "Bad", UpdatedAt: now}},
		volumes: []app.Volume{
			{
				ID:                  "vol-1",
				LibraryID:           "lib-1",
				SeriesID:            &ser1,
				SeriesMemberships:   []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Position: &num1}},
				NumberSort:          1,
				Title:               badUTF8,
				SelectedAssetName:   "\x01\x02",
				SelectedAssetFormat: "EPUB",
				UpdatedAt:           now,
			},
		},
	}
	noReadPrincipal := domain.NewPrincipal(
		domain.User{ID: "usr-noread", Username: "reader"},
		[]domain.Role{{ID: "r1", Name: "Empty", Permissions: nil}},
		domain.CredentialKindPassword,
		"cred-nr",
		nil,
	)

	srv := newOPDSTestServer(t, publicBase, &app.Services{Library: libSvc}, &staticBasicAuth{principal: readerPrincipal()})
	basic := basicHeader()

	// Unauthenticated 401 with WWW-Authenticate: Basic.
	unauthRec := serveOPDS(t, srv, http.MethodGet, "/komga/opds/v1.2/catalog", "", nil)
	if unauthRec.Code != http.StatusUnauthorized || !strings.HasPrefix(unauthRec.Header().Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("unauth catalog = (%d, %q)", unauthRec.Code, unauthRec.Header().Get("WWW-Authenticate"))
	}

	// Missing library:read -> 403.
	noReadSrv := newOPDSTestServer(t, publicBase, &app.Services{Library: libSvc}, &staticBasicAuth{principal: noReadPrincipal})
	forbidRec := serveOPDS(t, noReadSrv, http.MethodGet, "/komga/opds/v1.2/catalog", basic, nil)
	if forbidRec.Code != http.StatusForbidden {
		t.Fatalf("no-read catalog = %d, want 403", forbidRec.Code)
	}

	// Unknown library, series, and OPDS path -> JSON 404.
	for _, path := range []string{
		"/komga/opds/v1.2/unknown",
		"/komga/opds/v1.2/libraries/missing-lib",
		"/komga/opds/v1.2/series/missing-ser",
	} {
		rec := serveOPDS(t, srv, http.MethodGet, path, basic, nil)
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("GET %s = (%d, %q), want (404, JSON)", path, rec.Code, rec.Header().Get("Content-Type"))
		}
	}

	// Paging clamping: size > 200 clamped, size <= 0 defaults to 20, page < 0 defaults to 0.
	recClamp := serveOPDS(t, srv, http.MethodGet, "/komga/opds/v1.2/series?size=9999&page=-5", basic, nil)
	if recClamp.Code != http.StatusOK {
		t.Fatalf("clamped series = %d", recClamp.Code)
	}
	if libSvc.lastSeriesFilter.Limit != app.MaxLibraryPageLimit || libSvc.lastSeriesFilter.Offset != 0 {
		t.Fatalf("clamped filter = %+v, want limit=%d offset=0", libSvc.lastSeriesFilter, app.MaxLibraryPageLimit)
	}
	recZeroSize := serveOPDS(t, srv, http.MethodGet, "/komga/opds/v1.2/series?size=0", basic, nil)
	if recZeroSize.Code != http.StatusOK || libSvc.lastSeriesFilter.Limit != 20 {
		t.Fatalf("size=0 filter = (%d, limit=%d), want (200, 20)", recZeroSize.Code, libSvc.lastSeriesFilter.Limit)
	}

	// Past-end page clamps previous link to the last non-empty page.
	recPast := serveOPDS(t, srv, http.MethodGet, "/komga/opds/v1.2/series?page=5&size=1", basic, nil)
	pastFeed := decodeOPDSFeed(t, recPast.Body.Bytes())
	prev, ok := pastFeed.linkByRel("previous")
	if !ok || prev.Href != publicBase+"/komga/opds/v1.2/series?size=1" {
		t.Fatalf("past-end previous link = %+v, want %s", prev, publicBase+"/komga/opds/v1.2/series?size=1")
	}

	// Huge overflowing page returns 400.
	for _, p := range []string{"999999999999999999999999", "200000000"} {
		rec := serveOPDS(t, srv, http.MethodGet, "/komga/opds/v1.2/series?page="+p+"&size=20", basic, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("overflow page=%s status = %d, want 400", p, rec.Code)
		}
	}

	// Invalid UTF-8 bytes and XML-invalid controls stripped without U+FFFD; EPUB fallback ext preserved.
	bookRec := serveOPDS(t, srv, http.MethodGet, "/komga/opds/v1.2/series/ser-1", basic, nil)
	if bookRec.Code != http.StatusOK {
		t.Fatalf("GET series/ser-1 = %d, body=%s", bookRec.Code, bookRec.Body.String())
	}
	bookFeed := decodeOPDSFeed(t, bookRec.Body.Bytes())
	if bookFeed.Title != "BadTitle" || bookFeed.Entries[0].Title != "BadTitle" {
		t.Fatalf("sanitized titles = (%q, %q), want BadTitle", bookFeed.Title, bookFeed.Entries[0].Title)
	}
	acq, ok := bookFeed.Entries[0].linkByRel("http://opds-spec.org/acquisition")
	if !ok || acq.Title != "BadTitle.epub" || acq.Type != "application/epub+zip" {
		t.Fatalf("epub acquisition link = %+v", acq)
	}
}
