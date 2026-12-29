package openapi

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

const (
	// epubSandboxCSP isolates untrusted EPUB XHTML/SVG/CSS content from
	// application credentials, scripts, and same-origin storage (ADR-0006, ADR-0009).
	epubSandboxCSP = "sandbox; default-src 'none'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; font-src 'self' data:"
)

func (m *Module) epubService() app.EPUBService {
	if m.services == nil {
		return nil
	}
	return m.services.EPUB
}

func (m *Module) prepareEPUBRequest(w http.ResponseWriter, r *http.Request) (*domain.Principal, app.EPUBService, bool) {
	p, ok := m.preparePrincipalPermission(w, r, domain.PermissionLibraryRead)
	if !ok {
		return nil, nil, false
	}
	svc := m.epubService()
	if svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return nil, nil, false
	}
	return p, svc, true
}

func (m *Module) handleGetVolumeEPUBPublication(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareEPUBRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	pub, err := svc.GetPublication(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	ub := m.urlBuilder
	out := *pub
	out.Manifest = make([]app.EPUBManifestItem, len(pub.Manifest))
	for i, mi := range pub.Manifest {
		item := mi
		item.URL = epubResourceURL(ub, id, mi.Path)
		out.Manifest[i] = item
	}
	out.Spine = make([]app.EPUBSpineItem, len(pub.Spine))
	for i, si := range pub.Spine {
		item := si
		item.URL = epubSpineURL(ub, id, si.Index)
		out.Spine[i] = item
	}
	writeLibraryJSON(w, r, &out)
}

func (m *Module) handleGetVolumeEPUBSpineItem(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareEPUBRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	rawIdx, err := requirePathParam(r, "index")
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	idx, err := strconv.Atoi(rawIdx)
	if err != nil || idx < 0 {
		middleware.WriteAppError(w, r, fmt.Errorf("%w: invalid spine index", app.ErrInvalidInput))
		return
	}
	stream, err := svc.OpenSpineItem(r.Context(), p, id, idx, app.EPUBReadOptions{
		IfNoneMatch: r.Header.Get("If-None-Match"),
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeEPUBStream(w, r, stream)
}

func (m *Module) handleGetVolumeEPUBResource(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareEPUBRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	vals, err := parseQueryValues(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	ref := vals.Get("path")
	if strings.TrimSpace(ref) == "" {
		middleware.WriteAppError(w, r, fmt.Errorf("%w: path query parameter is required", app.ErrInvalidInput))
		return
	}
	base := vals.Get("base")
	stream, err := svc.OpenResource(r.Context(), p, id, base, ref, app.EPUBReadOptions{
		IfNoneMatch: r.Header.Get("If-None-Match"),
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeEPUBStream(w, r, stream)
}

func writeEPUBStream(w http.ResponseWriter, r *http.Request, stream *app.EPUBResourceStream) {
	if stream.Body != nil {
		defer func() { _ = stream.Body.Close() }()
	}
	w.Header().Set("Content-Security-Policy", epubSandboxCSP)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Cache-Control", "private, no-cache")
	if stream.ETag != "" {
		w.Header().Set("ETag", stream.ETag)
	}
	if stream.NotModified {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	ct := strings.TrimSpace(stream.MediaType)
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	if stream.SizeBytes >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(stream.SizeBytes, 10))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead || stream.Body == nil {
		return
	}
	if _, err := io.Copy(w, stream.Body); err != nil {
		slog.WarnContext(r.Context(), "epub stream write failed",
			slog.String("path", r.URL.Path),
			slog.Any("error", err),
		)
	}
}

func epubSpineURL(ub URLBuilder, volumeID string, index int) string {
	ref := fmt.Sprintf("/api/v1/volumes/%s/epub/spine/%d", url.PathEscape(volumeID), index)
	if ub == nil {
		return ref
	}
	return ub.URL(ref)
}

func epubResourceURL(ub URLBuilder, volumeID, path string) string {
	ref := fmt.Sprintf("/api/v1/volumes/%s/epub/resource", url.PathEscape(volumeID))
	q := url.Values{}
	q.Set("path", path)
	if ub == nil {
		return ref + "?" + q.Encode()
	}
	return ub.URLWithQuery(ref, q)
}
