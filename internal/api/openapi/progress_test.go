package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type fakeNativeReadingService struct {
	getResp       *app.ReadingProgress
	getErr        error
	updateResp    *app.ReadingProgress
	updateErr     error
	deleteErr     error
	lastUpdateReq app.UpdateProgressRequest
	lastDeleteVol string
	lastDeleteSrc string
	updateCalls   int
	deleteCalls   int
}

func (f *fakeNativeReadingService) GetProgress(_ context.Context, _ *domain.Principal, _ string) (*app.ReadingProgress, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.getResp, nil
}

func (f *fakeNativeReadingService) UpdateProgress(_ context.Context, _ *domain.Principal, req app.UpdateProgressRequest) (*app.ReadingProgress, error) {
	f.updateCalls++
	f.lastUpdateReq = req
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return f.updateResp, nil
}

func (f *fakeNativeReadingService) MarkAsRead(_ context.Context, _ *domain.Principal, _ string) (*app.ReadingProgress, error) {
	return nil, app.ErrNotImplemented
}

func (f *fakeNativeReadingService) MarkAsUnread(_ context.Context, _ *domain.Principal, _ string) error {
	return app.ErrNotImplemented
}

func (f *fakeNativeReadingService) MarkAsUnreadWithSource(_ context.Context, _ *domain.Principal, volumeID, source string) error {
	f.deleteCalls++
	f.lastDeleteVol = volumeID
	f.lastDeleteSrc = source
	return f.deleteErr
}

func (f *fakeNativeReadingService) GetSeriesProgressSummary(_ context.Context, _ *domain.Principal, _ string) (*app.SeriesProgressSummary, error) {
	return &app.SeriesProgressSummary{}, nil
}

func (f *fakeNativeReadingService) ApplySeriesWatermark(_ context.Context, _ *domain.Principal, _ app.ApplySeriesWatermarkRequest) error {
	return nil
}

func TestNativeProgressRoutes_AuthScopesCSRFAndUnavailable(t *testing.T) {
	svc := &fakeNativeReadingService{}
	mod := NewModule(app.NewAuthorizingServices(&app.Services{Reading: svc}))
	modNil := NewModule(nil)

	readOnly := libraryTestPrincipal(domain.PermissionLibraryRead)
	writer := libraryTestPrincipal(domain.PermissionLibraryRead, domain.PermissionProgressWrite)

	// Unauthenticated -> 401
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		req := httptest.NewRequest(method, "/api/v1/volumes/vol-1/progress", nil)
		rec := httptest.NewRecorder()
		mod.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth %s = %d, want 401", method, rec.Code)
		}
	}

	// Read-only principal cannot PUT or DELETE -> 403
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		req := httptest.NewRequest(method, "/api/v1/volumes/vol-1/progress", strings.NewReader(`{"completed":true}`))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), readOnly))
		rec := httptest.NewRecorder()
		mod.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("read-only %s = %d, want 403", method, rec.Code)
		}
	}

	// Unverified CSRF on cookie mutation -> 403
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		req := httptest.NewRequest(method, "/api/v1/volumes/vol-1/progress", strings.NewReader(`{"completed":true}`))
		ctx := domain.ContextWithPrincipal(req.Context(), writer)
		ctx = middleware.WithCSRFUnverified(ctx)
		req = req.WithContext(ctx)
		rec := httptest.NewRecorder()
		mod.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("csrf-unverified %s = %d, want 403", method, rec.Code)
		}
	}

	// Nil service -> 503
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		req := httptest.NewRequest(method, "/api/v1/volumes/vol-1/progress", strings.NewReader(`{"completed":true}`))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), writer))
		rec := httptest.NewRecorder()
		modNil.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("nil service %s = %d, want 503", method, rec.Code)
		}
	}
}

func TestNativeProgressRoutes_ZeroRoundTripValidationAndNoOp(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	svc := &fakeNativeReadingService{}
	mod := NewModule(app.NewAuthorizingServices(&app.Services{Reading: svc}))
	writer := libraryTestPrincipal(domain.PermissionLibraryRead, domain.PermissionProgressWrite)

	// 1. GET absent progress -> 404.
	svc.getErr = app.ErrNotFound
	req404 := httptest.NewRequest(http.MethodGet, "/api/v1/volumes/vol-1/progress", nil)
	req404 = req404.WithContext(domain.ContextWithPrincipal(req404.Context(), writer))
	rec404 := httptest.NewRecorder()
	mod.router.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("GET absent progress = %d, want 404", rec404.Code)
	}

	// 2. PUT page 0 preserves page: 0 and total_progression: 0 in response JSON.
	svc.getErr = nil
	svc.updateResp = &app.ReadingProgress{
		UserID: "u-1", VolumeID: "vol-1", Completed: false, TotalProgression: 0.0,
		Locator:   app.Locator{Type: "page", Page: 0, PageCount: 10, AssetID: "ast-1", AssetDigest: "XXH3_64_PARTIAL:0123456789abcdef"},
		Source:    "REST",
		UpdatedAt: now,
	}
	reqPage0 := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", strings.NewReader(`{"locator":{"type":"page","page":0},"completed":false}`))
	reqPage0 = reqPage0.WithContext(domain.ContextWithPrincipal(reqPage0.Context(), writer))
	recPage0 := httptest.NewRecorder()
	mod.router.ServeHTTP(recPage0, reqPage0)
	if recPage0.Code != http.StatusOK || !strings.Contains(recPage0.Body.String(), `"page":0`) || !strings.Contains(recPage0.Body.String(), `"total_progression":0`) {
		t.Fatalf("PUT page 0 = (%d, %s)", recPage0.Code, recPage0.Body.String())
	}

	// 3. PUT text locator with progression 0.0 and total_progression 0.0 preserves exact zero values.
	cfi := "epubcfi(/6/4!/2/1:0)"
	svc.updateResp = &app.ReadingProgress{
		UserID: "u-1", VolumeID: "vol-epub", Completed: false, TotalProgression: 0.0,
		Locator:   app.Locator{Type: "text", Href: "OEBPS/ch1.xhtml", Progression: 0.0, CFI: &cfi, AssetID: "ast-epub", AssetDigest: "XXH3_64_PARTIAL:00000000deadbeef"},
		Source:    "REST",
		UpdatedAt: now,
	}
	reqText0 := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-epub/progress", strings.NewReader(`{"locator":{"type":"text","href":"OEBPS/ch1.xhtml","progression":0,"cfi":"epubcfi(/6/4!/2/1:0)"},"total_progression":0,"completed":false}`))
	reqText0 = reqText0.WithContext(domain.ContextWithPrincipal(reqText0.Context(), writer))
	recText0 := httptest.NewRecorder()
	mod.router.ServeHTTP(recText0, reqText0)
	if recText0.Code != http.StatusOK || !strings.Contains(recText0.Body.String(), `"progression":0`) || !strings.Contains(recText0.Body.String(), `"total_progression":0`) {
		t.Fatalf("PUT text 0 = (%d, %s)", recText0.Code, recText0.Body.String())
	}
	if !svc.lastUpdateReq.TotalProgressionSet || svc.lastUpdateReq.TotalProgression != 0.0 || svc.lastUpdateReq.Locator.Progression != 0.0 {
		t.Fatalf("unexpected UpdateProgressRequest: %+v", svc.lastUpdateReq)
	}

	// 4. PUT no-op returning nil -> 204.
	svc.updateResp = nil
	reqNoOp := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", strings.NewReader(`{"completed":false}`))
	reqNoOp = reqNoOp.WithContext(domain.ContextWithPrincipal(reqNoOp.Context(), writer))
	recNoOp := httptest.NewRecorder()
	mod.router.ServeHTTP(recNoOp, reqNoOp)
	if recNoOp.Code != http.StatusNoContent || recNoOp.Body.Len() != 0 {
		t.Fatalf("PUT no-op = (%d, %q), want 204 empty", recNoOp.Code, recNoOp.Body.String())
	}

	// 5. Invalid payloads -> 400 (and never call service).
	callsBefore := svc.updateCalls
	for _, badBody := range []string{
		`{}`,
		`{"total_progression":0.5}`,
		`{"completed":true,"total_progression":0.5}`,
		`{"locator":{"type":"page"}}`,
		`{"locator":{"type":"page","page":-1}}`,
		`{"locator":{"type":"page","page":0,"href":"ch1.xhtml"}}`,
		`{"locator":{"type":"page","page":0,"href":null}}`,
		`{"locator":{"type":"page","page":0,"progression":0}}`,
		`{"locator":{"type":"page","page":0,"progression":null}}`,
		`{"locator":{"type":"page","page":0,"cfi":null}}`,
		`{"locator":{"type":"page","page":0,"page_count":0}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml"}}`,
		`{"locator":{"type":"text","href":" ","progression":0}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":-0.5}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":1.5}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0.5},"total_progression":-0.5}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"page":0}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"page":null}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"page_count":null}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"cfi":" "}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"asset_digest":"bad"}}`,
		`{"locator":{"type":"audio","progression":0}}`,
		`{"completed":true,"unknown":1}`,
		`{"completed":true}{}`,
	} {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", strings.NewReader(badBody))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), writer))
		rec := httptest.NewRecorder()
		mod.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("PUT %s = %d, want 400 (body=%s)", badBody, rec.Code, rec.Body.String())
		}
	}
	// Invalid UTF-8 bytes in JSON body -> 400 without calling service.
	badUTF8 := append(append([]byte(`{"completed":true,"device":"`), 0xff), []byte(`"}`)...)
	reqUTF8 := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", bytes.NewReader(badUTF8))
	reqUTF8 = reqUTF8.WithContext(domain.ContextWithPrincipal(reqUTF8.Context(), writer))
	recUTF8 := httptest.NewRecorder()
	mod.router.ServeHTTP(recUTF8, reqUTF8)
	if recUTF8.Code != http.StatusBadRequest {
		t.Fatalf("invalid UTF-8 PUT = %d, want 400", recUTF8.Code)
	}
	if svc.updateCalls != callsBefore {
		t.Fatalf("invalid PUT bodies invoked UpdateProgress (%d -> %d)", callsBefore, svc.updateCalls)
	}

	// Optional recognized nulls succeed.
	svc.updateResp = nil
	for _, okBody := range []string{
		`{"completed":true,"total_progression":null,"locator":null,"device":null}`,
		`{"locator":{"type":"page","page":0,"page_count":null,"asset_id":null,"asset_digest":null}}`,
		`{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"cfi":null,"asset_id":null,"asset_digest":null}}`,
	} {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", strings.NewReader(okBody))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), writer))
		rec := httptest.NewRecorder()
		mod.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Errorf("valid optional-null PUT %s = %d, want 204 (body=%s)", okBody, rec.Code, rec.Body.String())
		}
	}

	// 6. Oversized body -> 413.
	big := `{"completed":true,"device":"` + strings.Repeat("a", maxLibraryJSONBodyBytes+16) + `"}`
	reqBig := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", bytes.NewBufferString(big))
	reqBig = reqBig.WithContext(domain.ContextWithPrincipal(reqBig.Context(), writer))
	recBig := httptest.NewRecorder()
	mod.router.ServeHTTP(recBig, reqBig)
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized PUT = %d, want 413", recBig.Code)
	}

	// 7. Conflict maps to 409.
	svc.updateErr = app.ErrConflict
	reqConflict := httptest.NewRequest(http.MethodPut, "/api/v1/volumes/vol-1/progress", strings.NewReader(`{"completed":true}`))
	reqConflict = reqConflict.WithContext(domain.ContextWithPrincipal(reqConflict.Context(), writer))
	recConflict := httptest.NewRecorder()
	mod.router.ServeHTTP(recConflict, reqConflict)
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("conflict PUT = %d, want 409", recConflict.Code)
	}

	// 8. DELETE returns 204 with REST source.
	reqDel := httptest.NewRequest(http.MethodDelete, "/api/v1/volumes/vol-1/progress", nil)
	reqDel = reqDel.WithContext(domain.ContextWithPrincipal(reqDel.Context(), writer))
	recDel := httptest.NewRecorder()
	mod.router.ServeHTTP(recDel, reqDel)
	if recDel.Code != http.StatusNoContent || svc.lastDeleteVol != "vol-1" || svc.lastDeleteSrc != "REST" {
		t.Fatalf("DELETE = (%d, vol=%q, src=%q)", recDel.Code, svc.lastDeleteVol, svc.lastDeleteSrc)
	}

	// Ensure response JSON parses cleanly.
	var decoded app.ReadingProgress
	if err := json.Unmarshal(recText0.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal text progress response: %v", err)
	}
}
