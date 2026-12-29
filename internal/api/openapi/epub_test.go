package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type stubEPUBURLBuilder struct {
	base string
}

func (s stubEPUBURLBuilder) URL(ref string) string { return s.base + ref }
func (s stubEPUBURLBuilder) URLWithQuery(ref string, q url.Values) string {
	if encoded := q.Encode(); encoded != "" {
		return s.base + ref + "?" + encoded
	}
	return s.base + ref
}

type fakeEPUBService struct {
	pub       *app.EPUBPublication
	stream    *app.EPUBResourceStream
	err       error
	lastBase  string
	lastPath  string
	lastIndex int
	lastINM   string
}

func (f *fakeEPUBService) GetPublication(_ context.Context, _ *domain.Principal, _ string) (*app.EPUBPublication, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.pub, nil
}

func (f *fakeEPUBService) OpenSpineItem(_ context.Context, _ *domain.Principal, _ string, index int, opts app.EPUBReadOptions) (*app.EPUBResourceStream, error) {
	f.lastIndex = index
	f.lastINM = opts.IfNoneMatch
	if f.err != nil {
		return nil, f.err
	}
	return f.stream, nil
}

func (f *fakeEPUBService) OpenResource(_ context.Context, _ *domain.Principal, _, basePath, ref string, opts app.EPUBReadOptions) (*app.EPUBResourceStream, error) {
	f.lastBase = basePath
	f.lastPath = ref
	f.lastINM = opts.IfNoneMatch
	if f.err != nil {
		return nil, f.err
	}
	return f.stream, nil
}

func TestOpenAPIEPUBRoutes_IsolationHeadersBaseURLAndAuth(t *testing.T) {
	ub := stubEPUBURLBuilder{base: "https://reader.example/sub"}
	svc := &fakeEPUBService{
		pub: &app.EPUBPublication{
			AssetID:  "ast-1",
			VolumeID: "vol-1",
			OPFPath:  "OEBPS/content.opf",
			Version:  "3.0",
			Metadata: app.EPUBMetadata{
				Titles:       []string{"Demo"},
				Identifiers:  map[string]string{},
				Languages:    []string{"en"},
				Descriptions: []string{},
				Publishers:   []string{},
				Subjects:     []string{},
			},
			Manifest: []app.EPUBManifestItem{
				{ID: "ch1", Href: "text/ch1.xhtml", Path: "OEBPS/text/ch1.xhtml", MediaType: "application/xhtml+xml", Properties: []string{}},
			},
			Spine: []app.EPUBSpineItem{
				{Index: 0, IDRef: "ch1", Linear: true, Href: "text/ch1.xhtml", Path: "OEBPS/text/ch1.xhtml", MediaType: "application/xhtml+xml", Properties: []string{}},
			},
		},
	}
	mod := NewModule(app.NewAuthorizingServices(&app.Services{EPUB: svc}))
	mod.SetURLBuilder(ub)
	reader := libraryTestPrincipal(domain.PermissionLibraryRead)

	// Unauthenticated request fails closed with 401.
	unauthReq := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/epub", nil)
	unauthRec := httptest.NewRecorder()
	mod.router.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth GET = %d, want 401", unauthRec.Code)
	}

	// Publication response emits configured base URL links and ignores forwarded host.
	pubReq := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/epub", nil)
	pubReq.Header.Set("X-Forwarded-Host", "evil.example")
	pubReq = pubReq.WithContext(domain.ContextWithPrincipal(pubReq.Context(), reader))
	pubRec := httptest.NewRecorder()
	mod.router.ServeHTTP(pubRec, pubReq)
	if pubRec.Code != http.StatusOK {
		t.Fatalf("GET publication = %d body=%s", pubRec.Code, pubRec.Body.String())
	}
	var pub app.EPUBPublication
	if err := json.Unmarshal(pubRec.Body.Bytes(), &pub); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := pub.Spine[0].URL; got != "https://reader.example/sub/api/v1/volumes/vol-1/epub/spine/0" {
		t.Fatalf("spine URL = %q", got)
	}
	if !strings.HasPrefix(pub.Manifest[0].URL, "https://reader.example/sub/api/v1/volumes/vol-1/epub/resource?path=") {
		t.Fatalf("manifest URL = %q", pub.Manifest[0].URL)
	}

	// Spine and resource streaming enforce strict sandbox isolation headers.
	body := []byte("<html><body>ok</body></html>")
	svc.stream = &app.EPUBResourceStream{
		AssetID:   "ast-1",
		Path:      "OEBPS/text/ch1.xhtml",
		MediaType: "application/xhtml+xml",
		SizeBytes: int64(len(body)),
		ETag:      `W/"e1"`,
		Body:      io.NopCloser(bytes.NewReader(body)),
	}
	resReq := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/epub/resource?base=OEBPS%2Ftext%2Fch1.xhtml&path=..%2Fimg%2Fa.png", nil)
	resReq = resReq.WithContext(domain.ContextWithPrincipal(resReq.Context(), reader))
	resRec := httptest.NewRecorder()
	mod.router.ServeHTTP(resRec, resReq)
	if resRec.Code != http.StatusOK {
		t.Fatalf("GET resource = %d body=%s", resRec.Code, resRec.Body.String())
	}
	if csp := resRec.Header().Get("Content-Security-Policy"); !strings.HasPrefix(csp, "sandbox;") || strings.Contains(csp, "allow-same-origin") || strings.Contains(csp, "allow-scripts") {
		t.Fatalf("unsafe CSP = %q", csp)
	}
	if resRec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff header")
	}
	if svc.lastBase != "OEBPS/text/ch1.xhtml" || svc.lastPath != "../img/a.png" {
		t.Fatalf("unexpected resolved args base=%q path=%q", svc.lastBase, svc.lastPath)
	}

	// Missing path query param returns 400.
	badReq := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/epub/resource", nil)
	badReq = badReq.WithContext(domain.ContextWithPrincipal(badReq.Context(), reader))
	badRec := httptest.NewRecorder()
	mod.router.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("missing path = %d, want 400", badRec.Code)
	}
}
