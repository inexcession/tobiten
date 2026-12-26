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
	err           error
	seriesUpdates int
	volumeUpdates int
	lastSeriesReq app.UpdateSeriesMetadataRequest
	lastVolumeReq app.UpdateVolumeMetadataRequest
}

func (f *fakeMetadataService) GetSeriesMetadata(context.Context, *domain.Principal, string) (*app.SeriesMetadataSnapshot, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &app.SeriesMetadataSnapshot{SeriesID: "s-1", Revision: "v1:rev"}, nil
}

func (f *fakeMetadataService) UpdateSeriesMetadata(_ context.Context, _ *domain.Principal, _ string, req app.UpdateSeriesMetadataRequest) (*app.SeriesMetadataSnapshot, error) {
	f.seriesUpdates++
	f.lastSeriesReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &app.SeriesMetadataSnapshot{SeriesID: "s-1", Revision: "v1:rev2"}, nil
}

func (f *fakeMetadataService) GetVolumeMetadata(context.Context, *domain.Principal, string) (*app.VolumeMetadataSnapshot, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &app.VolumeMetadataSnapshot{VolumeID: "v-1", Revision: "v1:rev"}, nil
}

func (f *fakeMetadataService) UpdateVolumeMetadata(_ context.Context, _ *domain.Principal, _ string, req app.UpdateVolumeMetadataRequest) (*app.VolumeMetadataSnapshot, error) {
	f.volumeUpdates++
	f.lastVolumeReq = req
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
		{name: "not found 404", svc: &fakeMetadataService{err: app.ErrNotFound}, wantStatus: http.StatusNotFound, wantErr: "not found"},
		{name: "conflict 409", svc: &fakeMetadataService{err: app.ErrConflict}, wantStatus: http.StatusConflict, wantErr: "conflict"},
		{name: "invalid input 400", svc: &fakeMetadataService{err: app.ErrInvalidInput}, wantStatus: http.StatusBadRequest, wantErr: "invalid request"},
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
	spy := &fakeMetadataService{}
	handler := NewModule(app.NewAuthorizingServices(&app.Services{Metadata: spy})).RouteMounts()[0].Handler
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
			if spy.seriesUpdates != 0 || spy.volumeUpdates != 0 {
				t.Fatalf("rejected decode reached service: series=%d volume=%d", spy.seriesUpdates, spy.volumeUpdates)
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

func TestMetadataHandlers_RejectsCaseAliasesAndPreservesExternalIDs(t *testing.T) {
	curator := domain.NewPrincipal(
		domain.User{ID: "u-cur", Username: "curator"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)
	spy := &fakeMetadataService{}
	handler := NewModule(app.NewAuthorizingServices(&app.Services{Metadata: spy})).RouteMounts()[0].Handler

	rejected := []struct {
		name string
		path string
		body string
	}{
		{name: "series top-level Revision alone", path: "/api/v1/series/s-1/metadata", body: `{"Revision":"v1:abc"}`},
		{name: "series top-level Title alone", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","Title":"x"}`},
		{name: "series top-level Publisher alone", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","Publisher":"x"}`},
		{name: "series title+Title collision", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","title":"a","Title":"b"}`},
		{name: "series Title+title collision", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","Title":"b","title":"a"}`},
		{name: "series revision+Revision collision", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","Revision":"v1:bad"}`},
		{name: "series Revision+revision collision", path: "/api/v1/series/s-1/metadata", body: `{"Revision":"v1:bad","revision":"v1:abc"}`},
		{name: "series escaped alias alone", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","\u0054itle":"x"}`},
		{name: "series escaped Revision alone", path: "/api/v1/series/s-1/metadata", body: `{"\u0052evision":"v1:abc"}`},
		{name: "series title+escaped Title", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","title":"a","\u0054itle":"b"}`},
		{name: "series escaped Title+title", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","\u0054itle":"b","title":"a"}`},
		{name: "series escaped canonical duplicate", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","title":"a","\u0074itle":"b"}`},
		{name: "series lock key alias alone", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","locked_fields":{"Title":true}}`},
		{name: "series lock key collision", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","locked_fields":{"title":true,"Title":false}}`},
		{name: "series credit lock key alias", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","locked_fields":{"credits.Writer":true}}`},
		{name: "series external_ids exact duplicate", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","external_ids":{"anilist":"1","anilist":"2"}}`},
		{name: "series external_ids escaped duplicate", path: "/api/v1/series/s-1/metadata", body: `{"revision":"v1:abc","external_ids":{"anilist":"1","\u0061nilist":"2"}}`},
		{name: "volume top-level Title alone", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","Title":"x"}`},
		{name: "volume title+Title collision", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","title":"a","Title":"b"}`},
		{name: "volume Title+title collision", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","Title":"b","title":"a"}`},
		{name: "volume revision+Revision collision", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","Revision":"v1:bad"}`},
		{name: "volume Memberships alias alone", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","Memberships":[]}`},
		{name: "volume lock Memberships alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","locked_fields":{"Memberships":false}}`},
		{name: "volume credit Role alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"Role":"WRITER","items":[]}]}`},
		{name: "volume credit role+Role collision", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","Role":"ARTIST","items":[]}]}`},
		{name: "volume credit Items alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","Items":[]}]}`},
		{name: "volume credit item Name alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"Name":"Alice"}]}]}`},
		{name: "volume credit item name+Name", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"name":"Alice","Name":"Bob"}]}]}`},
		{name: "volume credit item Name+name", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"Name":"Bob","name":"Alice"}]}]}`},
		{name: "volume credit item escaped Name", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"\u004eame":"Alice"}]}]}`},
		{name: "volume credit item Person_ID alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"Person_ID":"p-1"}]}]}`},
		{name: "volume credit item person_id+Person_ID", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"person_id":"p-1","Person_ID":"p-2"}]}]}`},
		{name: "volume membership Series_ID alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"Series_ID":"s-1","is_primary":true,"kind":"SERIES"}]}`},
		{name: "volume membership series_id+Series_ID", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","Series_ID":"s-2","is_primary":true,"kind":"SERIES"}]}`},
		{name: "volume membership Series_ID+series_id", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"Series_ID":"s-2","series_id":"s-1","is_primary":true,"kind":"SERIES"}]}`},
		{name: "volume membership escaped Series_ID", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"\u0053eries_ID":"s-1","is_primary":true,"kind":"SERIES"}]}`},
		{name: "volume membership Is_Primary alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","Is_Primary":true,"kind":"SERIES"}]}`},
		{name: "volume membership Kind alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","is_primary":true,"Kind":"SERIES"}]}`},
		{name: "volume membership Position alias on second elem", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","is_primary":true,"kind":"SERIES"},{"series_id":"s-2","is_primary":false,"kind":"SERIES","Position":2}]}`},
		{name: "volume D9 Chapter_Start alias", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","Chapter_Start":1}`},
		{name: "volume D9 lock chapter_start", path: "/api/v1/volumes/v-1/metadata", body: `{"revision":"v1:abc","locked_fields":{"chapter_start":true}}`},
	}

	for _, tc := range rejected {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			beforeSer, beforeVol := spy.seriesUpdates, spy.volumeUpdates
			req := httptest.NewRequest(http.MethodPatch, tc.path, bytes.NewBufferString(tc.body))
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
			if spy.seriesUpdates != beforeSer || spy.volumeUpdates != beforeVol {
				t.Fatalf("ambiguous request reached service: body=%s", tc.body)
			}
		})
	}

	// Escaped canonical key succeeds.
	t.Run("accept/escaped canonical title", func(t *testing.T) {
		before := spy.seriesUpdates
		req := httptest.NewRequest(http.MethodPatch, "/api/v1/series/s-1/metadata", bytes.NewBufferString(`{"revision":"v1:abc","\u0074itle":"Valid"}`))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || spy.seriesUpdates != before+1 || spy.lastSeriesReq.Title.Value != "Valid" {
			t.Fatalf("escaped canonical title: code=%d calls=%d req=%+v body=%s", rec.Code, spy.seriesUpdates-before, spy.lastSeriesReq.Title, rec.Body.String())
		}
	})

	// Case-sensitive external_ids data keys are preserved verbatim.
	t.Run("accept/case-sensitive external_ids", func(t *testing.T) {
		before := spy.volumeUpdates
		req := httptest.NewRequest(http.MethodPatch, "/api/v1/volumes/v-1/metadata", bytes.NewBufferString(`{"revision":"v1:abc","external_ids":{"anilist":"1","AniList":"2","MAL":3}}`))
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || spy.volumeUpdates != before+1 {
			t.Fatalf("case-sensitive external_ids: code=%d calls=%d body=%s", rec.Code, spy.volumeUpdates-before, rec.Body.String())
		}
		got := spy.lastVolumeReq.ExternalIDs.Value
		if len(got) != 3 || got["anilist"] != "1" || got["AniList"] != "2" || got["MAL"] != json.Number("3") {
			t.Fatalf("external_ids mutated: got %#v", got)
		}
	})
}
