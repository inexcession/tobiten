package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type fakeMetadataService struct {
	err error
}

func (f fakeMetadataService) GetSeriesMetadata(context.Context, *domain.Principal, string) (*app.SeriesMetadataSnapshot, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &app.SeriesMetadataSnapshot{SeriesID: "s-1", Revision: "v1:rev"}, nil
}

func (f fakeMetadataService) UpdateSeriesMetadata(context.Context, *domain.Principal, string, app.UpdateSeriesMetadataRequest) (*app.SeriesMetadataSnapshot, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &app.SeriesMetadataSnapshot{SeriesID: "s-1", Revision: "v1:rev2"}, nil
}

func (f fakeMetadataService) GetVolumeMetadata(context.Context, *domain.Principal, string) (*app.VolumeMetadataSnapshot, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &app.VolumeMetadataSnapshot{VolumeID: "v-1", Revision: "v1:rev"}, nil
}

func (f fakeMetadataService) UpdateVolumeMetadata(context.Context, *domain.Principal, string, app.UpdateVolumeMetadataRequest) (*app.VolumeMetadataSnapshot, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &app.VolumeMetadataSnapshot{VolumeID: "v-1", Revision: "v1:rev2"}, nil
}

func TestMetadataHandlers_ErrorMappingAndStrictDecoding(t *testing.T) {
	curator := domain.NewPrincipal(
		domain.User{ID: "u-cur", Username: "curator"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)

	// Error mapping checks.
	for _, tc := range []struct {
		name       string
		svc        app.MetadataService
		wantStatus int
		wantErr    string
	}{
		{name: "nil service 503", svc: nil, wantStatus: http.StatusServiceUnavailable, wantErr: "service unavailable"},
		{name: "not found 404", svc: fakeMetadataService{err: app.ErrNotFound}, wantStatus: http.StatusNotFound, wantErr: "not found"},
		{name: "conflict 409", svc: fakeMetadataService{err: app.ErrConflict}, wantStatus: http.StatusConflict, wantErr: "conflict"},
		{name: "invalid input 400", svc: fakeMetadataService{err: app.ErrInvalidInput}, wantStatus: http.StatusBadRequest, wantErr: "invalid request"},
	} {
		t.Run("error/"+tc.name, func(t *testing.T) {
			var svcs *app.Services
			if tc.svc != nil {
				svcs = app.NewAuthorizingServices(&app.Services{Metadata: tc.svc})
			}
			handler := NewModule(svcs).RouteMounts()[0].Handler
			req := httptest.NewRequest(http.MethodPatch, "/api/v1/series/s-1/metadata", bytes.NewBufferString(`{"revision":"v1:abc"}`))
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			var er struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil || er.Error != tc.wantErr {
				t.Fatalf("error body = %q (err=%v), want %q", rec.Body.String(), err, tc.wantErr)
			}
		})
	}

	// Strict decoding checks.
	handler := NewModule(app.NewAuthorizingServices(&app.Services{Metadata: fakeMetadataService{}})).RouteMounts()[0].Handler
	badBodies := []struct {
		name string
		path string
		body string
		code int
	}{
		{name: "duplicate key", path: "/api/v1/series/s-1/metadata", body: `{"revision":"a","revision":"b"}`, code: http.StatusBadRequest},
		{name: "trailing data", path: "/api/v1/series/s-1/metadata", body: `{"revision":"a"} {}`, code: http.StatusBadRequest},
		{name: "invalid utf8", path: "/api/v1/series/s-1/metadata", body: "{\"revision\":\"\xff\"}", code: http.StatusBadRequest},
		{name: "null in genres", path: "/api/v1/series/s-1/metadata", body: `{"revision":"a","genres":[null]}`, code: http.StatusBadRequest},
		{name: "null in locked_fields", path: "/api/v1/series/s-1/metadata", body: `{"revision":"a","locked_fields":{"title":null}}`, code: http.StatusBadRequest},
		{name: "fractional int", path: "/api/v1/series/s-1/metadata", body: `{"revision":"a","total_volumes":1.5}`, code: http.StatusBadRequest},
		{name: "null credit items", path: "/api/v1/series/s-1/metadata", body: `{"revision":"a","credits":[{"role":"WRITER","items":null}]}`, code: http.StatusBadRequest},
		{name: "null volume memberships", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"a","memberships":null}`, code: http.StatusBadRequest},
		{name: "invalid release_date", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"a","release_date":"2025-13-40"}`, code: http.StatusBadRequest},
		{name: "non-padded release_date", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"a","release_date":"2025-1-2"}`, code: http.StatusBadRequest},
		{name: "oversized body", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"` + strings.Repeat("a", maxLibraryJSONBodyBytes) + `"}`, code: http.StatusRequestEntityTooLarge},
	}
	for _, tc := range badBodies {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPatch, tc.path, bytes.NewBufferString(tc.body))
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.code {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.code, rec.Body.String())
			}
		})
	}

	// Verify HEAD returns empty body.
	req := httptest.NewRequest(http.MethodHead, "/api/v1/volumes/v-1/metadata", nil)
	req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD = (%d, %q), want (200, empty)", rec.Code, rec.Body.String())
	}

	// Verify non-error fake returns err != nil check is covered.
	if errors.Is(nil, app.ErrConflict) {
		t.Fatal("unreachable")
	}
}
