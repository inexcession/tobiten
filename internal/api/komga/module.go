// Package komga implements the Komga-compatible REST adapter module under /komga (ADR-0005, ADR-0020).
// It calls application services exclusively and never imports internal/storage.
package komga

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

const (
	// ModuleName is the canonical name registered in the module registry.
	ModuleName = "komga"

	maxKomgaJSONBodyBytes = 1 << 20
)

// Options configures optional authenticators and URL builder supplied by the composition root.
type Options struct {
	Authenticators []module.Authenticator
	URLBuilder     *api.URLBuilder
}

// Module implements the Komga compatibility adapter under /komga.
type Module struct {
	services       *app.Services
	authenticators []module.Authenticator
	urlBuilder     *api.URLBuilder
	router         http.Handler
}

// NewModule constructs the Komga adapter module wired exclusively to application services.
func NewModule(services *app.Services, opts Options) *Module {
	m := &Module{
		services:       services,
		authenticators: opts.Authenticators,
		urlBuilder:     opts.URLBuilder,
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

	// Books browse, search, detail, pages, and cover thumbnail.
	mux.HandleFunc("POST /komga/api/v1/books/list", m.handlePostBooksList)
	mux.HandleFunc("GET /komga/api/v1/books", m.handleGetBooksList)
	mux.HandleFunc("GET /komga/api/v1/books/{id}", m.handleGetBook)
	mux.HandleFunc("PATCH /komga/api/v1/books/{id}/read-progress", m.handlePatchBookReadProgress)
	mux.HandleFunc("DELETE /komga/api/v1/books/{id}/read-progress", m.handleDeleteBookReadProgress)
	mux.HandleFunc("GET /komga/api/v1/books/{id}/pages", m.handleGetBookPages)
	mux.HandleFunc("GET /komga/api/v1/books/{id}/pages/{pageNumber}", m.handleGetBookPage)
	mux.HandleFunc("GET /komga/api/v1/books/{id}/file", m.handleGetBookFile)
	mux.HandleFunc("GET /komga/api/v1/books/{id}/file/{name}", m.handleGetBookFile)
	mux.HandleFunc("GET /komga/api/v1/books/{id}/thumbnail", m.handleGetBookThumbnail)

	// Mihon/Tachiyomi v2 series tracker watermark read progress.
	mux.HandleFunc("GET /komga/api/v2/series/{id}/read-progress/tachiyomi", m.handleGetSeriesTachiyomiProgress)
	mux.HandleFunc("PUT /komga/api/v2/series/{id}/read-progress/tachiyomi", m.handlePutSeriesTachiyomiProgress)

	// Minimal Komga-shaped OPDS v1.2 catalog and feeds for Panels (KOMGA-ADAPTER §10).
	mux.HandleFunc("GET /komga/opds/v1.2/catalog", m.handleOPDSCatalog)
	mux.HandleFunc("GET /komga/opds/v1.2/libraries", m.handleOPDSLibraries)
	mux.HandleFunc("GET /komga/opds/v1.2/libraries/{id}", m.handleOPDSLibrarySeries)
	mux.HandleFunc("GET /komga/opds/v1.2/series", m.handleOPDSSeries)
	mux.HandleFunc("GET /komga/opds/v1.2/series/latest", m.handleOPDSLatestSeries)
	mux.HandleFunc("GET /komga/opds/v1.2/series/{id}", m.handleOPDSSeriesBooks)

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
	pg, err := parseKomgaLibrariesPaging(parseRawQuery(r))
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	page, err := svc.ListLibraries(r.Context(), p, app.LibraryFilter{
		Limit:  pg.size,
		Offset: pg.offset,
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
	pg, err := parseKomgaPaging(vals)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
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
	cond parsedCondition,
	isPost bool,
)

func (m *Module) handlePostList(w http.ResponseWriter, r *http.Request, target komgaConditionTarget, serve listPageFunc) {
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
	cond, err := extractConditionForTarget(body.Condition, target)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	search := ""
	if body.FullTextSearch != nil {
		search = unescapeLuceneSearch(*body.FullTextSearch)
	}
	serve(w, r, p, svc, vals, nil, search, nil, cond, true)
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
	serve(w, r, p, svc, vals, libIDs, search, deleted, parsedCondition{}, false)
}

func (m *Module) handlePostSeriesList(w http.ResponseWriter, r *http.Request) {
	m.handlePostList(w, r, komgaTargetSeries, m.serveSeriesPage)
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
	cond parsedCondition,
	isPost bool,
) {
	pg, err := parseKomgaPaging(vals)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	sortFields, sorted := parseSeriesSort(vals)

	// Series are never soft-deleted in M1B/M1; deleted=true returns a valid empty page.
	if cond.empty || (deleted != nil && *deleted) {
		writeJSON(w, r, http.StatusOK, emptySpringPage[SeriesDto](pg.page, pg.size, pg.unpaged))
		return
	}

	filterExpr := cond.filter
	if !isPost {
		// media_status is recognized narrowing that is unsupported on series targets.
		if hasMS, _, _, _ := parseMediaStatusFilter(vals); hasMS {
			writeJSON(w, r, http.StatusOK, emptySpringPage[SeriesDto](pg.page, pg.size, pg.unpaged))
			return
		}
		rsExpr, empty := readStatusFilterFromValues(vals)
		if empty {
			writeJSON(w, r, http.StatusOK, emptySpringPage[SeriesDto](pg.page, pg.size, pg.unpaged))
			return
		}
		filterExpr = combineFilters(filterExpr, rsExpr)
	}

	reqLimit := pg.size
	reqOffset := pg.offset
	if pg.zero {
		reqLimit = 1
		reqOffset = 0
	}

	page, err := svc.ListSeries(r.Context(), p, app.SeriesFilter{
		LibraryIDs:         libraryIDs,
		Search:             search,
		Filter:             filterExpr,
		IncludeStandalones: true,
		Sort:               sortFields,
		Limit:              reqLimit,
		Offset:             reqOffset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	if pg.zero {
		writeJSON(w, r, http.StatusOK, newSpringPage([]SeriesDto{}, page.TotalCount, 0, 0, false, sorted))
		return
	}

	seriesIDs := make([]string, 0, len(page.Items))
	for _, s := range page.Items {
		if !s.Oneshot {
			seriesIDs = append(seriesIDs, s.ID)
		}
	}
	countsByID := map[string]app.SeriesBookCounts{}
	if len(seriesIDs) > 0 {
		countsByID, err = svc.CountSeriesVolumes(r.Context(), p, seriesIDs)
		if err != nil {
			middleware.WriteAppError(w, r, err)
			return
		}
	}

	mapSeries := func(s app.Series) SeriesDto {
		if s.Oneshot {
			return seriesToDTO(s, oneshotSeriesCounts(s.OneshotRead, s.OneshotInProgress))
		}
		return seriesToDTO(s, countsByID[s.ID])
	}
	if pg.unpaged {
		streamSpringPage(w, r, page.Items, page.TotalCount, pg, sorted, mapSeries)
		return
	}
	content := make([]SeriesDto, 0, len(page.Items))
	for _, s := range page.Items {
		content = append(content, mapSeries(s))
	}
	writeJSON(w, r, http.StatusOK, newSpringPage(content, page.TotalCount, pg.page, pg.size, pg.unpaged, sorted))
}

const (
	// DiagnosticHeader surfaces authenticated numbering diagnostics without altering
	// Komga JSON response DTOs (ADR-0020 §4–§5, M1-AC21).
	DiagnosticHeader = "X-Tobiten-Diagnostic"
	// DiagnosticMixedUnknownChapterRange marks a mixed series containing volume-kind
	// members without known chapter coverage placed in the unknown-range band.
	DiagnosticMixedUnknownChapterRange = "mixed-series-unknown-chapter-range"
	// DiagnosticMixedUnknownChapterRangeUnrepresentable marks a mixed series whose
	// unknown-range band cannot be represented distinctly at 3-decimal chapter precision.
	DiagnosticMixedUnknownChapterRangeUnrepresentable = "mixed-series-unknown-chapter-range-unrepresentable"
)

func setSeriesDiagnosticHeader(w http.ResponseWriter, ser *app.Series) {
	if ser != nil && ser.Diagnostics != nil && ser.Diagnostics.MixedUnknownChapterRange {
		if ser.Diagnostics.PrecisionExhausted {
			w.Header().Set(DiagnosticHeader, DiagnosticMixedUnknownChapterRangeUnrepresentable)
			return
		}
		w.Header().Set(DiagnosticHeader, DiagnosticMixedUnknownChapterRange)
	}
}

func (m *Module) getStandaloneSeriesVolume(ctx context.Context, p *domain.Principal, svc app.LibraryService, id string) (*app.Volume, error) {
	page, err := svc.ListVolumes(ctx, p, app.VolumeFilter{
		IDs:            []string{id},
		ExcludeMissing: true,
		Limit:          1,
	})
	if err != nil {
		return nil, err
	}
	if len(page.Items) == 0 || !isStandaloneVolume(page.Items[0]) {
		return nil, app.ErrNotFound
	}
	vol := page.Items[0]
	return &vol, nil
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
		if !errors.Is(err, app.ErrNotFound) {
			middleware.WriteAppError(w, r, err)
			return
		}
		vol, stErr := m.getStandaloneSeriesVolume(r.Context(), p, svc, id)
		if stErr != nil {
			middleware.WriteAppError(w, r, stErr)
			return
		}
		proj := standaloneVolumeToSeries(*vol)
		writeJSON(w, r, http.StatusOK, seriesToDTO(proj, oneshotSeriesCounts(proj.OneshotRead, proj.OneshotInProgress)))
		return
	}
	counts, err := svc.CountSeriesVolumes(r.Context(), p, []string{ser.ID})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	setSeriesDiagnosticHeader(w, ser)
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
		if !errors.Is(err, app.ErrNotFound) {
			middleware.WriteAppError(w, r, err)
			return
		}
		vol, stErr := m.getStandaloneSeriesVolume(r.Context(), p, svc, id)
		if stErr != nil {
			middleware.WriteAppError(w, r, stErr)
			return
		}
		m.serveStandaloneSeriesBooks(w, r, *vol)
		return
	}

	vals := parseRawQuery(r)
	pg, err := parseKomgaPaging(vals)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	sortFields, sorted := parseBookSort(vals)
	deleted := parseDeletedParam(vals)
	avail, empty := resolveBookAvailability(vals, deleted)
	if empty {
		writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
		return
	}

	rsExpr, rsEmpty := readStatusFilterFromValues(vals)
	if rsEmpty {
		writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
		return
	}

	reqLimit := pg.size
	reqOffset := pg.offset
	if pg.zero {
		reqLimit = 1
		reqOffset = 0
	}

	page, err := svc.ListVolumes(r.Context(), p, app.VolumeFilter{
		SeriesID:              ser.ID,
		PrimaryMembershipOnly: true,
		Filter:                rsExpr,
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

	setSeriesDiagnosticHeader(w, ser)
	if pg.unpaged {
		streamSpringPage(w, r, page.Items, page.TotalCount, pg, sorted, func(v app.Volume) BookDto {
			return bookToDTO(v, ser.Title)
		})
		return
	}
	content := make([]BookDto, 0, len(page.Items))
	for _, v := range page.Items {
		content = append(content, bookToDTO(v, ser.Title))
	}
	writeJSON(w, r, http.StatusOK, newSpringPage(content, page.TotalCount, pg.page, pg.size, pg.unpaged, sorted))
}

func (m *Module) serveStandaloneSeriesBooks(w http.ResponseWriter, r *http.Request, vol app.Volume) {
	vals := parseRawQuery(r)
	pg, err := parseKomgaPaging(vals)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	_, sorted := parseBookSort(vals)
	deleted := parseDeletedParam(vals)
	avail, empty := resolveBookAvailability(vals, deleted)
	if empty || avail.onlyMissing {
		writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
		return
	}
	rsExpr, rsEmpty := readStatusFilterFromValues(vals)
	if rsEmpty || (rsExpr != nil && !matchesVolumeReadStatus(vol, rsExpr)) {
		writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
		return
	}
	if pg.zero {
		writeJSON(w, r, http.StatusOK, newSpringPage([]BookDto{}, 1, 0, 0, false, sorted))
		return
	}
	title := standaloneDisplayTitle(vol)
	items := []app.Volume{vol}
	if !pg.unpaged && pg.offset >= len(items) {
		items = []app.Volume{}
	}
	if pg.unpaged {
		streamSpringPage(w, r, items, 1, pg, sorted, func(v app.Volume) BookDto {
			return bookToDTO(v, title)
		})
		return
	}
	content := make([]BookDto, 0, len(items))
	for _, v := range items {
		content = append(content, bookToDTO(v, title))
	}
	writeJSON(w, r, http.StatusOK, newSpringPage(content, 1, pg.page, pg.size, pg.unpaged, sorted))
}

func matchesVolumeReadStatus(vol app.Volume, expr *domain.FilterExpr) bool {
	if expr == nil || expr.Kind != domain.FilterExprLeaf || expr.Leaf == nil {
		return true
	}
	st := domain.ReadStatusUnread
	if vol.ReadProgress != nil {
		if vol.ReadProgress.Completed {
			st = domain.ReadStatusRead
		} else {
			st = domain.ReadStatusInProgress
		}
	}
	switch expr.Leaf.Op {
	case domain.OpEq:
		return expr.Leaf.Value.ReadStatus == st
	case domain.OpIn:
		return slices.Contains(expr.Leaf.Value.ReadStatuses, st)
	default:
		return false
	}
}

func (m *Module) prepareReading(w http.ResponseWriter, r *http.Request, write bool) (*domain.Principal, app.ReadingService, string, bool) {
	w.Header().Set("Cache-Control", "no-store")
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return nil, nil, "", false
	}
	if write {
		if !p.HasAllPermissions(domain.PermissionLibraryRead, domain.PermissionProgressWrite) {
			middleware.WriteAppError(w, r, app.ErrForbidden)
			return nil, nil, "", false
		}
	} else if !p.HasPermission(domain.PermissionLibraryRead) {
		middleware.WriteAppError(w, r, app.ErrForbidden)
		return nil, nil, "", false
	}
	if m.services == nil || m.services.Reading == nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "service unavailable"})
		return nil, nil, "", false
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return nil, nil, "", false
	}
	return p, m.services.Reading, id, true
}

func (m *Module) handleGetSeriesTachiyomiProgress(w http.ResponseWriter, r *http.Request) {
	p, reading, id, ok := m.prepareReading(w, r, false)
	if !ok {
		return
	}
	summary, err := reading.GetSeriesProgressSummary(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if summary == nil {
		writeJSON(w, r, http.StatusInternalServerError, map[string]string{"error": "invalid progress summary"})
		return
	}
	if summary.HasUnknownRangeVolumes {
		if summary.UnknownRangeUnrepresentable {
			w.Header().Set(DiagnosticHeader, DiagnosticMixedUnknownChapterRangeUnrepresentable)
		} else {
			w.Header().Set(DiagnosticHeader, DiagnosticMixedUnknownChapterRange)
		}
	}
	writeJSON(w, r, http.StatusOK, seriesProgressToTachiyomiV2DTO(*summary))
}

func (m *Module) handlePutSeriesTachiyomiProgress(w http.ResponseWriter, r *http.Request) {
	p, reading, id, ok := m.prepareReading(w, r, true)
	if !ok {
		return
	}
	var body TachiyomiReadProgressUpdateV2Dto
	if err := decodeRequiredJSONBody(w, r, &body); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, r, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}
	if body.LastBookNumberSortRead == nil || math.IsNaN(*body.LastBookNumberSortRead) || math.IsInf(*body.LastBookNumberSortRead, 0) {
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "lastBookNumberSortRead must be a finite number"})
		return
	}
	err := reading.ApplySeriesWatermark(r.Context(), p, app.ApplySeriesWatermarkRequest{
		SeriesID:               id,
		LastBookNumberSortRead: *body.LastBookNumberSortRead,
		Source:                 "KOMGA",
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *Module) handlePatchBookReadProgress(w http.ResponseWriter, r *http.Request) {
	p, reading, id, ok := m.prepareReading(w, r, true)
	if !ok {
		return
	}
	var body ReadProgressUpdateDto
	if err := decodeRequiredJSONBody(w, r, &body); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, r, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}
	if body.Page == nil && body.Completed == nil {
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "page or completed is required"})
		return
	}
	if body.Page == nil && body.Completed != nil && !*body.Completed {
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "page is required when completed is false"})
		return
	}
	req := app.UpdateProgressRequest{
		VolumeID:  id,
		Completed: body.Completed,
		Source:    "KOMGA",
	}
	if body.Page != nil {
		if *body.Page < 1 {
			writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "page must be >= 1"})
			return
		}
		req.Locator = app.Locator{
			Type: string(domain.LocatorTypePage),
			Page: *body.Page - 1,
		}
	}
	if _, err := reading.UpdateProgress(r.Context(), p, req); err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *Module) handleDeleteBookReadProgress(w http.ResponseWriter, r *http.Request) {
	p, reading, id, ok := m.prepareReading(w, r, true)
	if !ok {
		return
	}
	if err := reading.MarkAsUnreadWithSource(r.Context(), p, id, "KOMGA"); err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *Module) handlePostBooksList(w http.ResponseWriter, r *http.Request) {
	m.handlePostList(w, r, komgaTargetBooks, m.serveBooksPage)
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
	cond parsedCondition,
	isPost bool,
) {
	pg, err := parseKomgaPaging(vals)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	sortFields, sorted := parseBookSort(vals)

	if cond.empty {
		writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
		return
	}

	var avail bookAvailabilityFilter
	filterExpr := cond.filter
	if isPost {
		if cond.hasAvailability {
			avail = bookAvailabilityFilter{excludeRestrictedOnly: true}
		} else {
			avail = bookAvailabilityFilter{excludeMissing: true}
		}
	} else {
		var empty bool
		avail, empty = resolveBookAvailability(vals, deleted)
		if empty {
			writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
			return
		}
		if hasMS, _, _, hasUnsupported := parseMediaStatusFilter(vals); hasMS && hasUnsupported {
			writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
			return
		}
		rsExpr, rsEmpty := readStatusFilterFromValues(vals)
		if rsEmpty {
			writeJSON(w, r, http.StatusOK, emptySpringPage[BookDto](pg.page, pg.size, pg.unpaged))
			return
		}
		filterExpr = combineFilters(filterExpr, rsExpr)
	}

	reqLimit := pg.size
	reqOffset := pg.offset
	if pg.zero {
		reqLimit = 1
		reqOffset = 0
	}

	page, err := svc.ListVolumes(r.Context(), p, app.VolumeFilter{
		LibraryIDs:               libraryIDs,
		Search:                   search,
		Filter:                   filterExpr,
		IncludeSeriesTitleSearch: true,
		ExcludeMissing:           avail.excludeMissing,
		OnlyMissing:              avail.onlyMissing,
		ExcludeRestrictedOnly:    avail.excludeRestrictedOnly,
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

	mapBook := func(v app.Volume) BookDto {
		var st string
		if v.SeriesID != nil {
			st = titles[*v.SeriesID]
		}
		return bookToDTO(v, st)
	}
	if pg.unpaged {
		streamSpringPage(w, r, page.Items, page.TotalCount, pg, sorted, mapBook)
		return
	}
	content := make([]BookDto, 0, len(page.Items))
	for _, v := range page.Items {
		content = append(content, mapBook(v))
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
	if vol.SeriesHasUnknownRange {
		if vol.SeriesUnknownUnrepresentable {
			w.Header().Set(DiagnosticHeader, DiagnosticMixedUnknownChapterRangeUnrepresentable)
		} else {
			w.Header().Set(DiagnosticHeader, DiagnosticMixedUnknownChapterRange)
		}
	}
	writeJSON(w, r, http.StatusOK, bookToDTO(*vol, st))
}

func (m *Module) handleGetBookPages(w http.ResponseWriter, r *http.Request) {
	p, _, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	if !acceptsJSON(r.Header.Get("Accept")) {
		writeJSON(w, r, http.StatusNotAcceptable, map[string]string{"error": "not acceptable"})
		return
	}
	if m.services == nil || m.services.Pages == nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "service unavailable"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	pages, err := m.services.Pages.ListVolumePages(r.Context(), p, id)
	if err != nil {
		writeKomgaReadError(w, r, err)
		return
	}
	out := make([]PageDto, 0, len(pages))
	for _, entry := range pages {
		out = append(out, pageEntryToDTO(entry))
	}
	writeJSON(w, r, http.StatusOK, out)
}

func (m *Module) handleGetBookPage(w http.ResponseWriter, r *http.Request) {
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return
	}
	if !p.HasPermission(domain.PermissionLibraryRead) {
		middleware.WriteAppError(w, r, app.ErrForbidden)
		return
	}
	if m.services == nil || m.services.Pages == nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "service unavailable"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	pageNum, errCode := parsePageNumberParam(r.PathValue("pageNumber"))
	if errCode != 0 {
		msg := "not found"
		if errCode == http.StatusBadRequest {
			msg = "invalid page number"
		}
		writeJSON(w, r, errCode, map[string]string{"error": msg})
		return
	}
	vals := parseRawQuery(r)
	convert := strings.ToLower(strings.TrimSpace(vals.Get("convert")))
	if convert != "" && convert != "png" {
		writeJSON(w, r, http.StatusBadRequest, map[string]string{"error": "unsupported convert parameter"})
		return
	}

	stream, err := m.services.Pages.OpenVolumePage(r.Context(), p, id, pageNum, app.PageReadOptions{
		Convert:     convert,
		IfNoneMatch: r.Header.Get("If-None-Match"),
	})
	if err != nil {
		writeKomgaReadError(w, r, err)
		return
	}
	if stream == nil {
		writeJSON(w, r, http.StatusInternalServerError, map[string]string{"error": "invalid page stream"})
		return
	}
	if stream.Body != nil {
		defer func() { _ = stream.Body.Close() }()
	}
	sess := transfer.Start(w, r, transfer.MediaOptions(r.Context()))

	sess.Header().Set("Cache-Control", "private, no-cache")
	if stream.ETag != "" {
		sess.Header().Set("ETag", stream.ETag)
	}
	if stream.NotModified {
		sess.WriteHeader(http.StatusNotModified)
		logPageTransferResult(r, id, pageNum, sess.FinishForMethod(r.Method, nil))
		return
	}

	contentType := strings.TrimSpace(stream.MediaType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	sess.Header().Set("Content-Type", contentType)
	if stream.Width != nil && *stream.Width > 0 {
		sess.Header().Set("X-Page-Width", strconv.Itoa(*stream.Width))
	}
	if stream.Height != nil && *stream.Height > 0 {
		sess.Header().Set("X-Page-Height", strconv.Itoa(*stream.Height))
	}
	if stream.Width != nil && stream.Height != nil && *stream.Width > 0 && *stream.Height > 0 {
		sess.Header().Set("X-Aspect-Ratio", fmt.Sprintf("%.4f", float64(*stream.Width)/float64(*stream.Height)))
	}
	if stream.Converted && stream.SizeBytes >= 0 {
		sess.Header().Set("Content-Length", strconv.FormatInt(stream.SizeBytes, 10))
	}
	sess.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead || stream.Body == nil {
		logPageTransferResult(r, id, pageNum, sess.FinishForMethod(r.Method, nil))
		return
	}
	logPageTransferResult(r, id, pageNum, sess.Copy(stream.Body))
}

func (m *Module) handleGetBookFile(w http.ResponseWriter, r *http.Request) {
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return
	}
	if !p.HasPermission(domain.PermissionLibraryRead) {
		middleware.WriteAppError(w, r, app.ErrForbidden)
		return
	}
	if m.services == nil || m.services.Pages == nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]string{"error": "service unavailable"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}

	stream, err := m.services.Pages.OpenVolumeFile(r.Context(), p, id)
	if err != nil {
		writeKomgaReadError(w, r, err)
		return
	}
	if stream == nil || stream.Content == nil {
		writeJSON(w, r, http.StatusInternalServerError, map[string]string{"error": "invalid file stream"})
		return
	}
	defer func() { _ = stream.Content.Close() }()
	sess := transfer.Start(w, r, transfer.OriginalOptions(r.Context()))

	contentType := strings.TrimSpace(stream.MediaType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	sess.Header().Set("Content-Type", contentType)
	sess.Header().Set("Cache-Control", "private, no-cache")
	sess.Header().Set("X-Content-Type-Options", "nosniff")
	if stream.ETag != "" {
		sess.Header().Set("ETag", stream.ETag)
	}
	if disp := formatContentDisposition(r.PathValue("name"), stream.FileName); disp != "" {
		sess.Header().Set("Content-Disposition", disp)
	}

	req := prepareFileRequest(r, stream.ETag)
	res := sess.ServeContent(req, "", stream.ModTime, stream.Content)
	logFileTransferResult(r, id, stream.AssetID, res)
}

func isStrongETag(tag string) bool {
	return len(tag) >= 2 && tag[0] == '"' && tag[len(tag)-1] == '"' && !strings.ContainsRune(tag[1:len(tag)-1], '"')
}

// ifRangeHeaderAllowsRange implements RFC 9110 §13.1.5 strictly: only an exact strong ETag
// match authorizes conditional byte-range resumption. Weak ETags and HTTP-date validators
// derived from writable archive mtimes fall back to a full 200 OK representation.
func ifRangeHeaderAllowsRange(r *http.Request, etag string) bool {
	vals := r.Header.Values("If-Range")
	if len(vals) == 0 {
		return true
	}
	if len(vals) > 1 {
		return false
	}
	ifRange := strings.TrimSpace(vals[0])
	if ifRange == "" {
		return true
	}
	return isStrongETag(etag) && isStrongETag(ifRange) && ifRange == etag
}

// prepareFileRequest normalizes repeated If-Match/If-None-Match headers for http.ServeContent
// and drops Range/If-Range when If-Range does not strongly match the representation ETag.
// Preconditions (If-Match, If-Unmodified-Since, If-None-Match, If-Modified-Since) remain
// intact so http.ServeContent evaluates them in RFC 9110 §13.2.2 order.
func prepareFileRequest(r *http.Request, etag string) *http.Request {
	ifMatch := r.Header.Values("If-Match")
	ifNoneMatch := r.Header.Values("If-None-Match")
	stripRange := r.Header.Get("Range") != "" && !ifRangeHeaderAllowsRange(r, etag)
	if len(ifMatch) <= 1 && len(ifNoneMatch) <= 1 && !stripRange {
		return r
	}
	cloned := r.Clone(r.Context())
	if len(ifMatch) > 1 {
		cloned.Header.Set("If-Match", strings.Join(ifMatch, ", "))
	}
	if len(ifNoneMatch) > 1 {
		cloned.Header.Set("If-None-Match", strings.Join(ifNoneMatch, ", "))
	}
	if stripRange {
		cloned.Header.Del("Range")
		cloned.Header.Del("If-Range")
	}
	return cloned
}

func logFileTransferResult(r *http.Request, bookID, assetID string, res transfer.Result) {
	switch res.Reason {
	case transfer.ReasonNone:
		return
	case transfer.ReasonWriteError:
		slog.DebugContext(r.Context(), "file stream write stopped",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonShortWrite:
		slog.ErrorContext(r.Context(), "file stream short write",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonCanceled:
		slog.DebugContext(r.Context(), "file stream canceled by client",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonRetentionExceeded:
		slog.WarnContext(r.Context(), "file stream retention deadline exceeded",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonFlushError:
		slog.DebugContext(r.Context(), "file stream flush stopped",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonUnexpectedEOF:
		slog.ErrorContext(r.Context(), "file stream unexpected eof",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
		)
		panic(http.ErrAbortHandler)
	default:
		slog.ErrorContext(r.Context(), "file stream read failed",
			slog.String("book_id", bookID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	}
}

func sanitizePresentationFileName(raw string) string {
	if idx := max(strings.LastIndexByte(raw, '/'), strings.LastIndexByte(raw, '\\')); idx >= 0 {
		raw = raw[idx+1:]
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	name := strings.TrimSpace(b.String())
	if name == "" || name == "." || name == ".." {
		return ""
	}
	return name
}

func formatContentDisposition(requestedName, fallbackName string) string {
	name := sanitizePresentationFileName(requestedName)
	if name == "" {
		name = sanitizePresentationFileName(fallbackName)
	}
	if name == "" {
		return ""
	}
	return mime.FormatMediaType("attachment", map[string]string{"filename": name})
}

func logPageTransferResult(r *http.Request, bookID string, pageNum int, res transfer.Result) {
	switch res.Reason {
	case transfer.ReasonNone:
		return
	case transfer.ReasonWriteError:
		slog.DebugContext(r.Context(), "page stream write stopped",
			slog.String("book_id", bookID),
			slog.Int("page_number", pageNum),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonShortWrite:
		slog.ErrorContext(r.Context(), "page stream short write",
			slog.String("book_id", bookID),
			slog.Int("page_number", pageNum),
			slog.Int64("bytes_written", res.BytesWritten),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonCanceled:
		slog.DebugContext(r.Context(), "page stream canceled by client",
			slog.String("book_id", bookID),
			slog.Int("page_number", pageNum),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonRetentionExceeded:
		slog.WarnContext(r.Context(), "page stream retention deadline exceeded",
			slog.String("book_id", bookID),
			slog.Int("page_number", pageNum),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonFlushError:
		slog.DebugContext(r.Context(), "page stream flush stopped",
			slog.String("book_id", bookID),
			slog.Int("page_number", pageNum),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	default:
		slog.ErrorContext(r.Context(), "page stream read failed",
			slog.String("book_id", bookID),
			slog.Int("page_number", pageNum),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	}
}

func parsePageNumberParam(raw string) (int, int) {
	if raw == "" {
		return 0, http.StatusNotFound
	}
	if strings.HasPrefix(raw, "+") {
		return 0, http.StatusBadRequest
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, http.StatusBadRequest
	}
	if n < 1 {
		return 0, http.StatusNotFound
	}
	return n, 0
}

// acceptsJSON reports whether an HTTP Accept header permits application/json.
// Empty Accept headers are accepted per RFC 9110 §12.5.1.
func acceptsJSON(accept string) bool {
	if strings.TrimSpace(accept) == "" {
		return true
	}
	bestQ := -1.0
	bestSpec := -1
	for part := range strings.SplitSeq(accept, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		media, params, _ := strings.Cut(part, ";")
		media = strings.ToLower(strings.TrimSpace(media))
		q := 1.0
		for param := range strings.SplitSeq(params, ";") {
			k, v, ok := strings.Cut(strings.TrimSpace(param), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
				if err != nil || parsed < 0 || parsed > 1 {
					q = 0
				} else {
					q = parsed
				}
			}
		}
		var spec int
		switch media {
		case "application/json":
			spec = 3
		case "application/*":
			spec = 2
		case "*/*":
			spec = 1
		default:
			continue
		}
		if spec > bestSpec || (spec == bestSpec && q > bestQ) {
			bestSpec = spec
			bestQ = q
		}
	}
	return bestSpec > 0 && bestQ > 0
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

func writeKomgaReadError(w http.ResponseWriter, r *http.Request, err error) {
	if middleware.IsClientCancellation(r, err) {
		middleware.RecordClientCanceled(r)
		return
	}
	middleware.WriteAppError(w, r, err)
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
		if kind == domain.ItemTypeSeries && errors.Is(err, app.ErrNotFound) && m.services.Library != nil {
			if _, stErr := m.getStandaloneSeriesVolume(r.Context(), p, m.services.Library, id); stErr != nil {
				writeKomgaReadError(w, r, stErr)
				return
			}
			rendition, err = m.services.Curation.GetCover(r.Context(), p, domain.ItemTypeVolume, id)
		}
		if err != nil {
			writeKomgaReadError(w, r, err)
			return
		}
	}
	if rendition == nil || len(rendition.Data) == 0 || strings.TrimSpace(rendition.ETag) == "" {
		writeJSON(w, r, http.StatusInternalServerError, map[string]string{"error": "invalid cover rendition"})
		return
	}
	contentType := strings.TrimSpace(rendition.ContentType)
	if contentType == "" {
		contentType = "image/jpeg"
	}
	sess := transfer.Start(w, r, transfer.MediaOptions(r.Context()))
	sess.Header().Set("Content-Type", contentType)
	sess.Header().Set("Cache-Control", "private, no-cache")
	sess.Header().Set("ETag", rendition.ETag)
	res := sess.ServeContent(r, "", time.Time{}, bytes.NewReader(rendition.Data))
	if !res.OK() {
		logThumbnailTransferResult(r, kind, id, res)
	}
}

func logThumbnailTransferResult(r *http.Request, kind domain.ItemType, id string, res transfer.Result) {
	switch res.Reason {
	case transfer.ReasonWriteError, transfer.ReasonCanceled:
		slog.DebugContext(r.Context(), "thumbnail stream stopped",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonRetentionExceeded:
		slog.WarnContext(r.Context(), "thumbnail stream retention deadline exceeded",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonFlushError:
		slog.DebugContext(r.Context(), "thumbnail stream flush stopped",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	default:
		slog.ErrorContext(r.Context(), "thumbnail stream failed",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	}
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

func decodeRequiredJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil || r.Body == http.NoBody {
		return errors.New("empty request body")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxKomgaJSONBodyBytes))
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty request body")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing json data")
	}
	return nil
}

const springPageStreamFlushInterval = 16

type springPageStreamWriter struct {
	w  http.ResponseWriter
	r  *http.Request
	rc *http.ResponseController
}

func (s *springPageStreamWriter) checkCanceled() bool {
	if err := s.r.Context().Err(); err != nil {
		slog.DebugContext(s.r.Context(), "komga page stream canceled by client",
			slog.String("path", s.r.URL.Path),
			slog.Any("error", err),
		)
		return true
	}
	return false
}

func (s *springPageStreamWriter) writeChunk(b []byte) bool {
	if s.checkCanceled() {
		return false
	}
	n, err := s.w.Write(b)
	if err != nil {
		slog.DebugContext(s.r.Context(), "komga page stream write stopped",
			slog.String("path", s.r.URL.Path),
			slog.Any("error", err),
		)
		return false
	}
	if n != len(b) {
		slog.ErrorContext(s.r.Context(), "komga page stream short write",
			slog.String("path", s.r.URL.Path),
		)
		panic(http.ErrAbortHandler)
	}
	return true
}

func (s *springPageStreamWriter) flushChunk() bool {
	if err := s.rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		slog.DebugContext(s.r.Context(), "komga page stream flush stopped",
			slog.String("path", s.r.URL.Path),
			slog.Any("error", err),
		)
		return false
	}
	return !s.checkCanceled()
}

// streamSpringPage writes a Spring Page JSON envelope incrementally without buffering a
// full slice of mapped DTOs in memory (ADR-0020 §7, KOMGA-ADAPTER §3).
// It stops immediately on request cancellation, write errors, or flush errors other than
// http.ErrNotSupported.
func streamSpringPage[In any, Out any](
	w http.ResponseWriter,
	r *http.Request,
	items []In,
	totalElements int64,
	pg komgaPaging,
	sorted bool,
	mapItem func(In) Out,
) {
	sw := &springPageStreamWriter{w: w, r: r, rc: http.NewResponseController(w)}
	if sw.checkCanceled() {
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	if !sw.writeChunk([]byte(`{"content":[`)) {
		return
	}
	for i, item := range items {
		if sw.checkCanceled() || (i > 0 && !sw.writeChunk([]byte{','})) {
			return
		}
		encoded, err := json.Marshal(mapItem(item))
		if err != nil {
			slog.ErrorContext(r.Context(), "komga page stream marshal failed",
				slog.String("path", r.URL.Path),
				slog.Any("error", err),
			)
			panic(http.ErrAbortHandler)
		}
		if !sw.writeChunk(encoded) {
			return
		}
		if (i+1)%springPageStreamFlushInterval == 0 && !sw.flushChunk() {
			return
		}
	}
	if sw.checkCanceled() {
		return
	}
	meta := newSpringPageMeta(len(items), totalElements, pg.page, pg.size, pg.unpaged, sorted)
	trailer, err := json.Marshal(meta)
	if err != nil || len(trailer) < 2 {
		slog.ErrorContext(r.Context(), "komga page stream metadata marshal failed",
			slog.String("path", r.URL.Path),
			slog.Any("error", err),
		)
		panic(http.ErrAbortHandler)
	}
	if !sw.writeChunk([]byte("],")) || !sw.writeChunk(trailer[1:]) || !sw.writeChunk([]byte{'\n'}) {
		return
	}
	_ = sw.flushChunk()
}

var errEncodeKomgaJSON = errors.New("failed to encode komga JSON response")

func writeJSON(w http.ResponseWriter, r *http.Request, status int, v any) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		middleware.WriteAppError(w, r, errEncodeKomgaJSON)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return
	}
	if _, err := w.Write(buf.Bytes()); err != nil && r != nil {
		slog.WarnContext(r.Context(), "komga JSON response write failed",
			slog.String("path", r.URL.Path),
			slog.Any("error", err),
		)
	}
}
