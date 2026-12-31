package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type spyCloseReadCloser struct {
	io.Reader
	closed int
}

func (s *spyCloseReadCloser) Close() error {
	s.closed++
	return nil
}

type spyCloseReadSeekCloser struct {
	*bytes.Reader
	closed int
}

func (s *spyCloseReadSeekCloser) Close() error {
	s.closed++
	return nil
}

type fakeMediaPageService struct {
	pages         []app.PageEntry
	listErr       error
	openPageErr   error
	openFileErr   error
	lastVolumeID  string
	lastPageNum   int
	lastOpts      app.PageReadOptions
	pageStream    *app.PageStream
	fileStream    *app.FileStream
	lastPageBody  *spyCloseReadCloser
	lastFileClose *spyCloseReadSeekCloser
}

func (f *fakeMediaPageService) ListVolumePages(_ context.Context, _ *domain.Principal, volumeID string) ([]app.PageEntry, error) {
	f.lastVolumeID = volumeID
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.pages, nil
}

func (f *fakeMediaPageService) OpenVolumePage(_ context.Context, _ *domain.Principal, volumeID string, pageNumber int, opts app.PageReadOptions) (*app.PageStream, error) {
	f.lastVolumeID = volumeID
	f.lastPageNum = pageNumber
	f.lastOpts = opts
	if f.openPageErr != nil {
		return nil, f.openPageErr
	}
	return f.pageStream, nil
}

func (f *fakeMediaPageService) OpenVolumeFile(_ context.Context, _ *domain.Principal, volumeID string) (*app.FileStream, error) {
	f.lastVolumeID = volumeID
	if f.openFileErr != nil {
		return nil, f.openFileErr
	}
	return f.fileStream, nil
}

func TestNativeMediaRoutes_AuthPermissionsAndServiceUnavailable(t *testing.T) {
	modNil := NewModule(nil)
	mod := NewModule(app.NewAuthorizingServices(&app.Services{Pages: &fakeMediaPageService{}}))

	targets := []string{
		"/api/v1/volumes/vol-1/pages",
		"/api/v1/volumes/vol-1/pages/1",
		"/api/v1/volumes/vol-1/file",
	}
	for _, target := range targets {
		reqUnauth := httptest.NewRequest(http.MethodGet, target, nil)
		recUnauth := httptest.NewRecorder()
		mod.router.ServeHTTP(recUnauth, reqUnauth)
		if recUnauth.Code != http.StatusUnauthorized {
			t.Fatalf("unauth GET %s = %d, want 401", target, recUnauth.Code)
		}

		reqNoPerm := httptest.NewRequest(http.MethodGet, target, nil)
		reqNoPerm = reqNoPerm.WithContext(domain.ContextWithPrincipal(reqNoPerm.Context(), libraryTestPrincipal(domain.PermissionProgressWrite)))
		recNoPerm := httptest.NewRecorder()
		mod.router.ServeHTTP(recNoPerm, reqNoPerm)
		if recNoPerm.Code != http.StatusForbidden {
			t.Fatalf("no library:read GET %s = %d, want 403", target, recNoPerm.Code)
		}

		reqUnavail := httptest.NewRequest(http.MethodGet, target, nil)
		reqUnavail = reqUnavail.WithContext(domain.ContextWithPrincipal(reqUnavail.Context(), libraryTestPrincipal(domain.PermissionLibraryRead)))
		recUnavail := httptest.NewRecorder()
		modNil.router.ServeHTTP(recUnavail, reqUnavail)
		if recUnavail.Code != http.StatusServiceUnavailable {
			t.Fatalf("nil service GET %s = %d, want 503", target, recUnavail.Code)
		}
	}
}

func TestNativeMediaRoutes_ManifestPageAndFileContracts(t *testing.T) {
	reader := libraryTestPrincipal(domain.PermissionLibraryRead)
	w800, h1200 := 800, 1200
	svc := &fakeMediaPageService{
		pages: []app.PageEntry{
			{Number: 1, FileName: "001.jpg", MediaType: "image/jpeg", Width: &w800, Height: &h1200, SizeBytes: 42},
		},
	}
	mod := NewModule(app.NewAuthorizingServices(&app.Services{Pages: svc}))
	mod.SetURLBuilder(stubEPUBURLBuilder{base: "http://example.test/tobiten"})

	// 1. Page manifest returns 1-based entries and configured base-URL links.
	reqMan := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/pages", nil)
	reqMan = reqMan.WithContext(domain.ContextWithPrincipal(reqMan.Context(), reader))
	recMan := httptest.NewRecorder()
	mod.router.ServeHTTP(recMan, reqMan)
	if recMan.Code != http.StatusOK || recMan.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("GET pages = (%d, CC=%q, body=%s)", recMan.Code, recMan.Header().Get("Cache-Control"), recMan.Body.String())
	}
	var man VolumePageManifest
	if err := json.Unmarshal(recMan.Body.Bytes(), &man); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if man.VolumeID != "vol-1" || len(man.Pages) != 1 || man.Pages[0].Number != 1 ||
		man.Pages[0].URL != "http://example.test/tobiten/api/v1/volumes/vol-1/pages/1" {
		t.Fatalf("unexpected manifest: %+v", man)
	}

	// Empty manifest (EPUB) emits [] rather than null.
	svc.pages = []app.PageEntry{}
	recEmpty := httptest.NewRecorder()
	mod.router.ServeHTTP(recEmpty, reqMan)
	if recEmpty.Code != http.StatusOK || !strings.Contains(recEmpty.Body.String(), `"pages":[]`) {
		t.Fatalf("empty manifest = (%d, %s)", recEmpty.Code, recEmpty.Body.String())
	}

	// 2. Page parameter validation rejects 0, negative, +1, non-numeric, and bad convert.
	for _, bad := range []string{
		"/api/v1/volumes/vol-1/pages/0",
		"/api/v1/volumes/vol-1/pages/-1",
		"/api/v1/volumes/vol-1/pages/+1",
		"/api/v1/volumes/vol-1/pages/abc",
		"/api/v1/volumes/vol-1/pages/1?convert=webp",
	} {
		req := httptest.NewRequest(http.MethodGet, bad, nil)
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), reader))
		rec := httptest.NewRecorder()
		mod.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", bad, rec.Code)
		}
	}

	// 3. Page GET streams bytes, sets dimension headers, and closes Body.
	bodySpy := &spyCloseReadCloser{Reader: bytes.NewReader([]byte("IMGDATA"))}
	svc.lastPageBody = bodySpy
	svc.pageStream = &app.PageStream{
		AssetID:    "ast-1",
		PageNumber: 1,
		FileName:   "001.jpg",
		MediaType:  "image/jpeg",
		Width:      &w800,
		Height:     &h1200,
		SizeBytes:  7,
		ETag:       `"page-etag-1"`,
		Body:       bodySpy,
	}
	reqPage := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/pages/1", nil)
	reqPage = reqPage.WithContext(domain.ContextWithPrincipal(reqPage.Context(), reader))
	recPage := httptest.NewRecorder()
	mod.router.ServeHTTP(recPage, reqPage)
	if recPage.Code != http.StatusOK || recPage.Body.String() != "IMGDATA" ||
		recPage.Header().Get("Content-Type") != "image/jpeg" ||
		recPage.Header().Get("Content-Length") != "7" ||
		recPage.Header().Get("X-Page-Width") != "800" ||
		recPage.Header().Get("X-Page-Height") != "1200" ||
		recPage.Header().Get("X-Aspect-Ratio") != "0.6667" ||
		recPage.Header().Get("ETag") != `"page-etag-1"` ||
		recPage.Header().Get("X-Content-Type-Options") != "nosniff" ||
		bodySpy.closed != 1 {
		t.Fatalf("GET page = (%d, body=%q, hdr=%v, closed=%d)", recPage.Code, recPage.Body.String(), recPage.Header(), bodySpy.closed)
	}

	// 4. Page HEAD passes HeadOnly=true and returns identical metadata with empty body.
	svc.pageStream = &app.PageStream{
		AssetID: "ast-1", PageNumber: 1, MediaType: "image/jpeg",
		Width: &w800, Height: &h1200, SizeBytes: 7, ETag: `"page-etag-1"`, Body: nil,
	}
	reqHead := httptest.NewRequest(http.MethodHead, "/api/v1/volumes/vol-1/pages/1", nil)
	reqHead = reqHead.WithContext(domain.ContextWithPrincipal(reqHead.Context(), reader))
	recHead := httptest.NewRecorder()
	mod.router.ServeHTTP(recHead, reqHead)
	if recHead.Code != http.StatusOK || recHead.Body.Len() != 0 || !svc.lastOpts.HeadOnly ||
		recHead.Header().Get("Content-Length") != "7" || recHead.Header().Get("ETag") != `"page-etag-1"` {
		t.Fatalf("HEAD page = (%d, len=%d, opts=%+v, hdr=%v)", recHead.Code, recHead.Body.Len(), svc.lastOpts, recHead.Header())
	}

	// 5. Page 304 Not Modified.
	svc.pageStream = &app.PageStream{ETag: `"page-etag-1"`, NotModified: true}
	req304 := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/pages/1", nil)
	req304.Header.Set("If-None-Match", `"page-etag-1"`)
	req304 = req304.WithContext(domain.ContextWithPrincipal(req304.Context(), reader))
	rec304 := httptest.NewRecorder()
	mod.router.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
		t.Fatalf("page 304 = (%d, len=%d)", rec304.Code, rec304.Body.Len())
	}

	// 6. Original file acquisition: weak ETag ignores If-Range (returns 200), strong ETag honors If-Range (returns 206).
	modTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	weakETag := `W/"weak-archive"`
	strongETag := `"strong-pdf"`
	for _, tc := range []struct {
		name       string
		mediaType  string
		fileName   string
		etag       string
		hdrs       map[string]string
		method     string
		wantStatus int
		wantBody   string
	}{
		{"weak full 200", "application/zip", "vol 1.cbz", weakETag, nil, http.MethodGet, http.StatusOK, "0123456789"},
		{"weak range 206", "application/zip", "vol 1.cbz", weakETag, map[string]string{"Range": "bytes=2-5"}, http.MethodGet, http.StatusPartialContent, "2345"},
		{"weak If-Range falls back to 200", "application/zip", "vol 1.cbz", weakETag, map[string]string{"Range": "bytes=2-5", "If-Range": weakETag}, http.MethodGet, http.StatusOK, "0123456789"},
		{"weak If-None-Match 304", "application/epub+zip", "book.epub", weakETag, map[string]string{"If-None-Match": weakETag}, http.MethodGet, http.StatusNotModified, ""},
		{"If-Modified-Since 304", "application/zip", "vol 1.cbz", weakETag, map[string]string{"If-Modified-Since": modTime.Format(http.TimeFormat)}, http.MethodGet, http.StatusNotModified, ""},
		{"If-Unmodified-Since 412", "application/zip", "vol 1.cbz", weakETag, map[string]string{"If-Unmodified-Since": modTime.Add(-time.Hour).Format(http.TimeFormat)}, http.MethodGet, http.StatusPreconditionFailed, ""},
		{"strong If-Range match 206", "application/pdf", "doc.pdf", strongETag, map[string]string{"Range": "bytes=0-3", "If-Range": strongETag}, http.MethodGet, http.StatusPartialContent, "0123"},
		{"strong If-Range mismatch 200", "application/pdf", "doc.pdf", strongETag, map[string]string{"Range": "bytes=0-3", "If-Range": `"other"`}, http.MethodGet, http.StatusOK, "0123456789"},
		{"strong If-Match mismatch 412", "application/pdf", "doc.pdf", strongETag, map[string]string{"If-Match": `"other"`}, http.MethodGet, http.StatusPreconditionFailed, ""},
		{"range out of bounds 416", "application/pdf", "doc.pdf", strongETag, map[string]string{"Range": "bytes=20-30"}, http.MethodGet, http.StatusRequestedRangeNotSatisfiable, ""},
		{"HEAD returns empty body", "application/pdf", "doc.pdf", strongETag, nil, http.MethodHead, http.StatusOK, ""},
		{"HEAD If-Modified-Since 304", "application/pdf", "doc.pdf", strongETag, map[string]string{"If-Modified-Since": modTime.Format(http.TimeFormat)}, http.MethodHead, http.StatusNotModified, ""},
		{"HEAD If-Unmodified-Since 412", "application/pdf", "doc.pdf", strongETag, map[string]string{"If-Unmodified-Since": modTime.Add(-time.Hour).Format(http.TimeFormat)}, http.MethodHead, http.StatusPreconditionFailed, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rs := &spyCloseReadSeekCloser{Reader: bytes.NewReader([]byte("0123456789"))}
			svc.lastFileClose = rs
			svc.fileStream = &app.FileStream{
				AssetID:   "ast-file",
				FileName:  tc.fileName,
				MediaType: tc.mediaType,
				SizeBytes: 10,
				ModTime:   modTime,
				ETag:      tc.etag,
				Content:   rs,
			}
			req := httptest.NewRequest(tc.method, "/api/v1/volumes/vol-1/file", nil)
			for k, v := range tc.hdrs {
				req.Header.Set(k, v)
			}
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), reader))
			rec := httptest.NewRecorder()
			mod.router.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantBody != "" && rec.Body.String() != tc.wantBody {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tc.wantBody)
			}
			if tc.method == http.MethodHead && rec.Body.Len() != 0 {
				t.Fatalf("HEAD returned non-empty body %q", rec.Body.String())
			}
			if tc.wantStatus == http.StatusOK && !strings.Contains(rec.Header().Get("Content-Disposition"), "attachment") {
				t.Fatalf("missing attachment Content-Disposition: %q", rec.Header().Get("Content-Disposition"))
			}
			if tc.wantStatus == http.StatusOK || tc.wantStatus == http.StatusPartialContent || tc.wantStatus == http.StatusPreconditionFailed {
				if rec.Header().Get("Last-Modified") != modTime.Format(http.TimeFormat) {
					t.Fatalf("Last-Modified = %q, want %q", rec.Header().Get("Last-Modified"), modTime.Format(http.TimeFormat))
				}
			}
			if rs.closed != 1 {
				t.Fatalf("file content closed %d times, want 1", rs.closed)
			}
		})
	}
}
