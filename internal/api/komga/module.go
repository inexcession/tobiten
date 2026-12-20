// Package komga implements the Komga-compatible REST adapter module under /komga (ADR-0005, ADR-0020).
// It calls application services exclusively and never imports internal/storage.
package komga

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

const (
	// ModuleName is the canonical name registered in the module registry.
	ModuleName = "komga"

	maxKomgaJSONBodyBytes = 1 << 20
)

// Options configures optional authenticators supplied by the composition root.
type Options struct {
	Authenticators []module.Authenticator
}

// Module implements the Komga compatibility adapter under /komga.
type Module struct {
	services       *app.Services
	authenticators []module.Authenticator
	router         http.Handler
}

// NewModule constructs the Komga adapter module wired exclusively to application services.
func NewModule(services *app.Services, opts Options) *Module {
	m := &Module{
		services:       services,
		authenticators: opts.Authenticators,
	}
	m.router = m.buildRouter()
	return m
}

// Name returns the canonical module name ("komga").
func (m *Module) Name() string {
	return ModuleName
}

// RouteMounts declares the /komga mount prefix.
func (m *Module) RouteMounts() []module.RouteMount {
	return []module.RouteMount{
		{
			ModuleName: ModuleName,
			Prefix:     "/komga",
			Handler:    m.router,
		},
	}
}

// Authenticators returns Komga-scoped authenticators that turn off automatically if the module is disabled.
func (m *Module) Authenticators() []module.Authenticator {
	return m.authenticators
}

func (m *Module) buildRouter() http.Handler {
	mux := http.NewServeMux()

	// Libraries & companion browse/filter routes used by Mihon/Keiyoushi Komga extension.
	mux.HandleFunc("GET /komga/api/v1/libraries", m.handleListLibraries)
	mux.HandleFunc("GET /komga/api/v1/collections", m.handleEmptyPage)
	mux.HandleFunc("GET /komga/api/v1/readlists", m.handleEmptyPage)
	mux.HandleFunc("GET /komga/api/v1/genres", m.handleEmptyList)
	mux.HandleFunc("GET /komga/api/v1/tags", m.handleEmptyList)
	mux.HandleFunc("GET /komga/api/v1/publishers", m.handleEmptyList)
	mux.HandleFunc("GET /komga/api/v1/authors", m.handleEmptyList)

	// Series browse, search, detail, books listing, and cover thumbnail.
	mux.HandleFunc("POST /komga/api/v1/series/list", m.handlePostSeriesList)
	mux.HandleFunc("GET /komga/api/v1/series", m.handleGetSeriesList)
	mux.HandleFunc("GET /komga/api/v1/series/{id}", m.handleGetSeries)
	mux.HandleFunc("GET /komga/api/v1/series/{id}/books", m.handleGetSeriesBooks)
	mux.HandleFunc("GET /komga/api/v1/series/{id}/thumbnail", m.handleGetSeriesThumbnail)

	// Books browse, search, detail, and cover thumbnail.
	mux.HandleFunc("POST /komga/api/v1/books/list", m.handlePostBooksList)
	mux.HandleFunc("GET /komga/api/v1/books", m.handleGetBooksList)
	mux.HandleFunc("GET /komga/api/v1/books/{id}", m.handleGetBook)
	mux.HandleFunc("GET /komga/api/v1/books/{id}/thumbnail", m.handleGetBookThumbnail)

	// Unknown paths under /komga always return JSON 404 (KOMGA-ADAPTER §9).
	mux.HandleFunc("/komga/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
	})
	mux.HandleFunc("/komga", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := domain.PrincipalFromContext(r.Context())
		if !ok || p == nil {
			middleware.WriteUnauthorized(w, r)
			return
		}
		if middleware.IsCSRFUnverified(r.Context()) {
			middleware.WriteForbidden(w, r, "invalid csrf token")
			return
		}
		m.maybeIssueKomgaSessionCookie(w, r, p)
		mux.ServeHTTP(w, r)
	})
}

func hasBasicAuthHeader(r *http.Request) bool {
	for _, hdr := range r.Header.Values("Authorization") {
		scheme, _, _ := strings.Cut(strings.TrimSpace(hdr), " ")
		if strings.EqualFold(scheme, "Basic") {
			return true
		}
	}
	return false
}

// maybeIssueKomgaSessionCookie sets a KOMGA-SESSION cookie after a successful Basic login
// so Mihon's tracker (which sends no credentials of its own) can reuse the session (KOMGA-ADAPTER §8).
func (m *Module) maybeIssueKomgaSessionCookie(w http.ResponseWriter, r *http.Request, p *domain.Principal) {
	if m.services == nil || m.services.KomgaSession == nil {
		return
	}
	if !hasBasicAuthHeader(r) {
		return
	}
	if p.CredentialID == "" || p.CredentialHashDigest == "" {
		return
	}
	var existingToken string
	var matchCount int
	for _, c := range r.Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			matchCount++
			existingToken = c.Value
		}
	}
	if matchCount != 1 {
		existingToken = ""
	}
	sess, err := m.services.KomgaSession.EnsureKomgaSession(r.Context(), p, existingToken)
	if err != nil || sess == nil || sess.Token == "" {
		return
	}

	cookiePath := "/komga"
	secure := false
	if resolver := middleware.OriginResolverFromContext(r.Context()); resolver != nil {
		base := strings.TrimRight(resolver.NativeCookiePath(), "/")
		cookiePath = base + "/komga"
		secure = resolver.IsHTTPS()
	}
	maxAge := max(int(time.Until(sess.ExpiresAt).Seconds()), 1)
	http.SetCookie(w, &http.Cookie{
		Name:     app.KomgaSessionCookieName,
		Value:    sess.Token,
		Path:     cookiePath,
		Expires:  sess.ExpiresAt,
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
	})
	w.Header().Set("X-Auth-Token", sess.Token)
}

func (m *Module) prepareRead(w http.ResponseWriter, r *http.Request) (*domain.Principal, app.LibraryService, bool) {
	w.Header().Set("Cache-Control", "no-store")
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return nil, nil, false
	}
	if !p.HasPermission(domain.PermissionLibraryRead) {
		middleware.WriteAppError(w, r, app.ErrForbidden)
		return nil, nil, false
	}
	if m.services == nil || m.services.Library == nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "service unavailable"})
		return nil, nil, false
	}
	return p, m.services.Library, true
}

func (m *Module) handleListLibraries(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	page, err := svc.ListLibraries(r.Context(), p, app.LibraryFilter{
		Limit:  app.MaxLibraryPageLimit,
		Offset: 0,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	out := make([]LibraryDto, 0, len(page.Items))
	for _, lib := range page.Items {
		out = append(out, LibraryDto{
			ID:          lib.ID,
			Name:        lib.Name,
			Unavailable: strings.EqualFold(lib.State, "OFFLINE"),
		})
	}
	writeJSON(w, r, http.StatusOK, out)
}

func (m *Module) handleEmptyPage(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := m.prepareRead(w, r); !ok {
		return
	}
	vals := parseRawQuery(r)
	pg := parseKomgaPaging(vals)
	writeJSON(w, r, http.StatusOK, emptySpringPage[any](pg.page, pg.size, pg.unpaged))
}

func (m *Module) handleEmptyList(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := m.prepareRead(w, r); !ok {
		return
	}
	writeJSON(w, r, http.StatusOK, []string{})
}

type listPageFunc func(
	w http.ResponseWriter,
	r *http.Request,
	p *domain.Principal,
	svc app.LibraryService,
	vals url.Values,
	libraryIDs []string,
	search string,
	deleted *bool,
)

func (m *Module) handlePostList(w http.ResponseWriter, r *http.Request, serve listPageFunc) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	var body searchRequest
	if err := decodeOptionalJSONBody(w, r, &body); err != nil {
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}
	vals := parseRawQuery(r)
	cond := extractCondition(body.Condition)
	search := ""
	if body.FullTextSearch != nil {
		search = unescapeLuceneSearch(*body.FullTextSearch)
	}
	serve(w, r, p, svc, vals, cond.libraryIDs, search, cond.deleted)
}

func (m *Module) handleGetList(w http.ResponseWriter, r *http.Request, serve listPageFunc) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	vals := parseRawQuery(r)
	libIDs := parseLibraryIDsParam(vals)
	search := unescapeLuceneSearch(vals.Get("search"))
	deleted := parseDeletedParam(vals)
	serve(w, r, p, svc, vals, libIDs, search, deleted)
}

func (m *Module) handlePostSeriesList(w http.ResponseWriter, r *http.Request) {
	m.handlePostList(w, r, m.serveSeriesPage)
}

func (m *Module) handleGetSeriesList(w http.ResponseWriter, r *http.Request) {
	m.handleGetList(w, r, m.serveSeriesPage)
}

func (m *Module) serveSeriesPage(
	w http.ResponseWriter,
	r *http.Request,
	p *domain.Principal,
	svc app.LibraryService,
	vals url.Values,
	libraryIDs []string,
	search string,
	deleted *bool,
) {
	pg := parseKomgaPaging(vals)
	sortFields, sorted := parseSeriesSort(vals)

	// Series are never soft-deleted in M1B/M1; deleted=true returns a valid empty page.
	if deleted != nil && *deleted {
		writeJSON(w, r, http.StatusOK, emptySpringPage[SeriesDto](pg.page, pg.size, pg.unpaged))
		return
	}

	reqLimit := pg.size
	reqOffset := pg.page * pg.size
	if pg.zero {
		reqLimit = 1
		reqOffset = 0
	}

	page, err := svc.ListSeries(r.Context(), p, app.SeriesFilter{
		LibraryIDs: libraryIDs,
		Search:     search,
		Sort:       sortFields,
		Limit:      reqLimit,
		Offset:     reqOffset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	if pg.zero {
		writeJSON(w, r, http.StatusOK, newSpringPage([]SeriesDto{}, page.TotalCount, 0, 0, false, sorted))
		return
	}

	seriesIDs := make([]string, len(page.Items))
	for i, s := range page.Items {
		seriesIDs[i] = s.ID
	}
	countsByID, err := svc.CountSeriesVolumes(r.Context(), p, seriesIDs)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	content := make([]SeriesDto, 0, len(page.Items))
	for _, s := range page.Items {
		content = append(content, seriesToDTO(s, countsByID[s.ID]))
	}
	writeJSON(w, r, http.StatusOK, newSpringPage(content, page.TotalCount, pg.page, pg.size, pg.unpaged, sorted))
}

func (m *Module) handleGetSeries(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	ser, err := svc.GetSeries(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	counts, err := svc.CountSeriesVolumes(r.Context(), p, []string{ser.ID})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, seriesToDTO(*ser, counts[ser.ID]))
}

func (m *Module) handleGetSeriesBooks(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	ser, err := svc.GetSeries(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	vals := parseRawQuery(r)
	pg := parseKomgaPaging(vals)
	sortFields, sorted := parseBookSort(vals)
	deleted := parseDeletedParam(vals)
	avail, empty := resolveBookAvailability(vals, deleted)
	if empty {
		writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
		return
	}

	reqLimit := pg.size
	reqOffset := pg.page * pg.size
	if pg.zero {
		reqLimit = 1
		reqOffset = 0
	}

	page, err := svc.ListVolumes(r.Context(), p, app.VolumeFilter{
		SeriesID:              ser.ID,
		PrimaryMembershipOnly: true,
		ExcludeMissing:        avail.excludeMissing,
		OnlyMissing:           avail.onlyMissing,
		ExcludeRestrictedOnly: avail.excludeRestrictedOnly,
		Sort:                  sortFields,
		Limit:                 reqLimit,
		Offset:                reqOffset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	if pg.zero {
		writeJSON(w, r, http.StatusOK, newSpringPage([]BookDto{}, page.TotalCount, 0, 0, false, sorted))
		return
	}

	content := make([]BookDto, 0, len(page.Items))
	for _, v := range page.Items {
		content = append(content, bookToDTO(v, ser.Title))
	}
	writeJSON(w, r, http.StatusOK, newSpringPage(content, page.TotalCount, pg.page, pg.size, pg.unpaged, sorted))
}

func (m *Module) handlePostBooksList(w http.ResponseWriter, r *http.Request) {
	m.handlePostList(w, r, m.serveBooksPage)
}

func (m *Module) handleGetBooksList(w http.ResponseWriter, r *http.Request) {
	m.handleGetList(w, r, m.serveBooksPage)
}

func (m *Module) serveBooksPage(
	w http.ResponseWriter,
	r *http.Request,
	p *domain.Principal,
	svc app.LibraryService,
	vals url.Values,
	libraryIDs []string,
	search string,
	deleted *bool,
) {
	pg := parseKomgaPaging(vals)
	sortFields, sorted := parseBookSort(vals)

	onlyMissing := deleted != nil && *deleted
	excludeMissing := !onlyMissing

	reqLimit := pg.size
	reqOffset := pg.page * pg.size
	if pg.zero {
		reqLimit = 1
		reqOffset = 0
	}

	page, err := svc.ListVolumes(r.Context(), p, app.VolumeFilter{
		LibraryIDs:               libraryIDs,
		Search:                   search,
		IncludeSeriesTitleSearch: true,
		ExcludeMissing:           excludeMissing,
		OnlyMissing:              onlyMissing,
		Sort:                     sortFields,
		Limit:                    reqLimit,
		Offset:                   reqOffset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	if pg.zero {
		writeJSON(w, r, http.StatusOK, newSpringPage([]BookDto{}, page.TotalCount, 0, 0, false, sorted))
		return
	}

	titles, err := loadSeriesTitles(r, p, svc, page.Items)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	content := make([]BookDto, 0, len(page.Items))
	for _, v := range page.Items {
		var st string
		if v.SeriesID != nil {
			st = titles[*v.SeriesID]
		}
		content = append(content, bookToDTO(v, st))
	}
	writeJSON(w, r, http.StatusOK, newSpringPage(content, page.TotalCount, pg.page, pg.size, pg.unpaged, sorted))
}

func (m *Module) handleGetBook(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	page, err := svc.ListVolumes(r.Context(), p, app.VolumeFilter{
		IDs:                   []string{id},
		ExcludeRestrictedOnly: true,
		Limit:                 1,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if len(page.Items) == 0 {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	vol := &page.Items[0]
	titles, err := loadSeriesTitles(r, p, svc, []app.Volume{*vol})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	var st string
	if vol.SeriesID != nil {
		st = titles[*vol.SeriesID]
	}
	writeJSON(w, r, http.StatusOK, bookToDTO(*vol, st))
}

func loadSeriesTitles(r *http.Request, p *domain.Principal, svc app.LibraryService, vols []app.Volume) (map[string]string, error) {
	var ids []string
	for _, v := range vols {
		if v.SeriesID != nil && *v.SeriesID != "" {
			appendUnique(&ids, *v.SeriesID)
		}
	}
	titles := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return titles, nil
	}
	serPage, err := svc.ListSeries(r.Context(), p, app.SeriesFilter{
		IDs:   ids,
		Limit: app.MaxLibraryPageLimit,
	})
	if err != nil {
		return nil, err
	}
	for _, s := range serPage.Items {
		titles[s.ID] = s.Title
	}
	return titles, nil
}

func (m *Module) handleGetSeriesThumbnail(w http.ResponseWriter, r *http.Request) {
	m.handleGetThumbnail(w, r, domain.ItemTypeSeries)
}

func (m *Module) handleGetBookThumbnail(w http.ResponseWriter, r *http.Request) {
	m.handleGetThumbnail(w, r, domain.ItemTypeVolume)
}

func (m *Module) handleGetThumbnail(w http.ResponseWriter, r *http.Request, kind domain.ItemType) {
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return
	}
	if !p.HasPermission(domain.PermissionLibraryRead) {
		middleware.WriteAppError(w, r, app.ErrForbidden)
		return
	}
	if m.services == nil || m.services.Curation == nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "service unavailable"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	rendition, err := m.services.Curation.GetCover(r.Context(), p, kind, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if rendition == nil || len(rendition.Data) == 0 || strings.TrimSpace(rendition.ETag) == "" {
		writeJSON(w, r, http.StatusInternalServerError, map[string]string{"error": "invalid cover rendition"})
		return
	}
	contentType := strings.TrimSpace(rendition.ContentType)
	if contentType == "" {
		contentType = "image/jpeg"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "private, no-cache")
	w.Header().Set("ETag", rendition.ETag)
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(rendition.Data))
}

func parseRawQuery(r *http.Request) url.Values {
	if r == nil || r.URL == nil || r.URL.RawQuery == "" {
		return url.Values{}
	}
	vals, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return url.Values{}
	}
	return vals
}

func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxKomgaJSONBodyBytes))
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_ = json.NewEncoder(w).Encode(v)
	}
}
