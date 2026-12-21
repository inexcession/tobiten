package komga_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/module"
)

// schemaNode represents a deterministic JSON value shape for ADR-0020 §4
// compatibility checks (removed/renamed fields, changed types, omitted nulls).
type schemaNode struct {
	Type     string                `json:"type"`
	Enum     []string              `json:"enum,omitempty"`
	Fields   map[string]schemaNode `json:"fields,omitempty"`
	Element  *schemaNode           `json:"element,omitempty"`
	Elements []schemaNode          `json:"elements,omitempty"`
}

func extractSchema(v any) schemaNode {
	switch val := v.(type) {
	case nil:
		return schemaNode{Type: "null"}
	case bool:
		return schemaNode{Type: "boolean"}
	case float64, json.Number:
		return schemaNode{Type: "number"}
	case string:
		return schemaNode{Type: "string"}
	case []any:
		if len(val) == 0 {
			return schemaNode{Type: "array"}
		}
		return schemaNode{Type: "array", Element: ptr(extractSchema(val[0]))}
	case map[string]any:
		fields := make(map[string]schemaNode, len(val))
		for k, fv := range val {
			fields[k] = extractSchema(fv)
		}
		return schemaNode{Type: "object", Fields: fields}
	default:
		return schemaNode{Type: fmt.Sprintf("unknown(%T)", v)}
	}
}

func ptr[T any](v T) *T { return &v }

// diffSchema checks that actual preserves every field, type, and explicit null
// declared in baseline. Additive fields on objects are permitted (ADR-0020 §4).
func diffSchema(path string, baseline schemaNode, actual any) []string {
	var diffs []string
	switch baseline.Type {
	case "null":
		if actual != nil {
			diffs = append(diffs, fmt.Sprintf("%s: expected explicit null, got %s", path, jsonType(actual)))
		}
	case "boolean":
		if _, ok := actual.(bool); !ok {
			diffs = append(diffs, fmt.Sprintf("%s: expected boolean, got %s", path, jsonType(actual)))
		}
	case "number":
		switch actual.(type) {
		case float64, json.Number:
		default:
			diffs = append(diffs, fmt.Sprintf("%s: expected number, got %s", path, jsonType(actual)))
		}
	case "string":
		str, ok := actual.(string)
		if !ok {
			diffs = append(diffs, fmt.Sprintf("%s: expected string, got %s", path, jsonType(actual)))
		} else if len(baseline.Enum) > 0 && !slices.Contains(baseline.Enum, str) {
			diffs = append(diffs, fmt.Sprintf("%s: unexpected enum value %q, want one of %v", path, str, baseline.Enum))
		}
	case "array":
		arr, ok := actual.([]any)
		if !ok {
			return append(diffs, fmt.Sprintf("%s: expected array, got %s", path, jsonType(actual)))
		}
		if len(baseline.Elements) > 0 {
			if len(arr) < len(baseline.Elements) {
				diffs = append(diffs, fmt.Sprintf("%s: expected at least %d elements, got %d", path, len(baseline.Elements), len(arr)))
				return diffs
			}
			for i, elemSchema := range baseline.Elements {
				diffs = append(diffs, diffSchema(fmt.Sprintf("%s[%d]", path, i), elemSchema, arr[i])...)
			}
		} else if baseline.Element != nil {
			if len(arr) == 0 {
				diffs = append(diffs, fmt.Sprintf("%s: expected non-empty array matching element schema, got []", path))
				return diffs
			}
			for i, item := range arr {
				diffs = append(diffs, diffSchema(fmt.Sprintf("%s[%d]", path, i), *baseline.Element, item)...)
			}
		}
	case "object":
		obj, ok := actual.(map[string]any)
		if !ok {
			return append(diffs, fmt.Sprintf("%s: expected object, got %s", path, jsonType(actual)))
		}
		keys := make([]string, 0, len(baseline.Fields))
		for k := range baseline.Fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			want := baseline.Fields[k]
			gotVal, exists := obj[k]
			if !exists {
				if want.Type == "null" {
					diffs = append(diffs, fmt.Sprintf("%s.%s: omitted explicit null field", path, k))
				} else {
					diffs = append(diffs, fmt.Sprintf("%s.%s: missing required field (removed or renamed)", path, k))
				}
				continue
			}
			diffs = append(diffs, diffSchema(path+"."+k, want, gotVal)...)
		}
	default:
		diffs = append(diffs, fmt.Sprintf("%s: unknown baseline type %q", path, baseline.Type))
	}
	return diffs
}

func jsonType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case float64, json.Number:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", v)
	}
}

func newSchemaTestHandler(t *testing.T) http.Handler {
	t.Helper()
	lib, cur, ks := seedFixture()
	// Add a completed progress entry on vol-standalone so both null and populated readProgress shapes are checked.
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	for i := range lib.volumes {
		if lib.volumes[i].ID == "vol-standalone" {
			lib.volumes[i].ReadProgress = &app.ReadingProgress{
				VolumeID:  "vol-standalone",
				Completed: true,
				Device:    "test-device",
				Locator:   app.Locator{Type: "page", Page: 41, PageCount: 42},
				UpdatedAt: now,
			}
		}
	}
	w1, h1 := 800, 1200
	pageSvc := &fakePageService{
		pages: map[string][]app.PageEntry{
			"vol-1": {
				{Number: 1, FileName: "001.jpg", MediaType: "image/jpeg", Width: &w1, Height: &h1, SizeBytes: 1536},
				{Number: 2, FileName: "002.jxl", MediaType: "image/jxl", Width: nil, Height: nil, SizeBytes: 512},
			},
		},
	}
	readSvc := &fakeReadingService{
		summary: map[string]*app.SeriesProgressSummary{
			"ser-1": {
				BooksCount:                   3,
				BooksReadCount:               1,
				BooksUnreadCount:             2,
				BooksInProgressCount:         0,
				LastReadContinuousNumberSort: 1,
				MaxNumberSort:                4,
			},
		},
	}
	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	_ = reg.Register(komga.NewModule(&app.Services{
		Library:      lib,
		Curation:     cur,
		KomgaSession: ks,
		Pages:        pageSvc,
		Reading:      readSvc,
	}, komga.Options{
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	}))
	srv, err := api.NewServer(api.ServerOptions{
		Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return srv.Handler()
}

func TestKomgaSchemaStability(t *testing.T) {
	snapshotPath := filepath.Join("testdata", "schema_snapshot.json")
	snapBytes, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatalf("read %s: %v", snapshotPath, err)
	}
	var snapshot map[string]schemaNode
	if err := json.Unmarshal(snapBytes, &snapshot); err != nil {
		t.Fatalf("unmarshal %s: %v", snapshotPath, err)
	}

	h := newSchemaTestHandler(t)
	cases := []struct {
		name       string
		method     string
		target     string
		body       string
		auth       bool
		wantStatus int
	}{
		{name: "libraries", method: http.MethodGet, target: "/komga/api/v1/libraries", auth: true, wantStatus: http.StatusOK},
		{name: "collections_empty_page", method: http.MethodGet, target: "/komga/api/v1/collections", auth: true, wantStatus: http.StatusOK},
		{name: "readlists_empty_page", method: http.MethodGet, target: "/komga/api/v1/readlists", auth: true, wantStatus: http.StatusOK},
		{name: "empty_string_array", method: http.MethodGet, target: "/komga/api/v1/genres", auth: true, wantStatus: http.StatusOK},
		{name: "series_page", method: http.MethodPost, target: "/komga/api/v1/series/list?page=0&size=20&sort=metadata.titleSort,asc", body: `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`, auth: true, wantStatus: http.StatusOK},
		{name: "series_detail", method: http.MethodGet, target: "/komga/api/v1/series/ser-1", auth: true, wantStatus: http.StatusOK},
		{name: "series_books_unpaged", method: http.MethodGet, target: "/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", auth: true, wantStatus: http.StatusOK},
		{name: "book_detail_unread", method: http.MethodGet, target: "/komga/api/v1/books/vol-1", auth: true, wantStatus: http.StatusOK},
		{name: "book_detail_read", method: http.MethodGet, target: "/komga/api/v1/books/vol-standalone", auth: true, wantStatus: http.StatusOK},
		{name: "book_pages_manifest", method: http.MethodGet, target: "/komga/api/v1/books/vol-1/pages", auth: true, wantStatus: http.StatusOK},
		{name: "tachiyomi_tracker_v2", method: http.MethodGet, target: "/komga/api/v2/series/ser-1/read-progress/tachiyomi", auth: true, wantStatus: http.StatusOK},
		{name: "error_unauthorized", method: http.MethodGet, target: "/komga/api/v1/libraries", auth: false, wantStatus: http.StatusUnauthorized},
		{name: "error_not_found", method: http.MethodGet, target: "/komga/api/v1/unknown-endpoint", auth: true, wantStatus: http.StatusNotFound},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseline, ok := snapshot[tc.name]
			if !ok {
				t.Fatalf("schema snapshot missing entry %q", tc.name)
			}
			var rdr *strings.Reader
			if tc.body != "" {
				rdr = strings.NewReader(tc.body)
			} else {
				rdr = strings.NewReader("")
			}
			req := httptest.NewRequest(tc.method, tc.target, rdr)
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			if tc.auth {
				req.Header.Set("Authorization", basicHeader())
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("%s %s = %d, want %d (body=%s)", tc.method, tc.target, rec.Code, tc.wantStatus, rec.Body.String())
			}
			var decoded any
			if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
				t.Fatalf("unmarshal response: %v (body=%s)", err, rec.Body.String())
			}
			if diffs := diffSchema(tc.name, baseline, decoded); len(diffs) > 0 {
				t.Fatalf("schema stability violation:\n- %s", strings.Join(diffs, "\n- "))
			}
		})
	}
}

func TestSchemaStabilityCheckerDetectsRegressions(t *testing.T) {
	sample := map[string]any{
		"id":           "book-1",
		"pagesCount":   float64(191),
		"readProgress": nil,
		"metadata": map[string]any{
			"ageRating": nil,
			"status":    "ONGOING",
			"title":     "Sample",
		},
	}
	baseline := extractSchema(sample)
	metaNode := baseline.Fields["metadata"]
	statusNode := metaNode.Fields["status"]
	statusNode.Enum = []string{"ONGOING", "ENDED", "ABANDONED", "HIATUS"}
	metaNode.Fields["status"] = statusNode
	baseline.Fields["metadata"] = metaNode

	// Unchanged payload passes.
	if diffs := diffSchema("book", baseline, sample); len(diffs) != 0 {
		t.Fatalf("unchanged payload failed: %v", diffs)
	}

	// Additive field is permitted (ADR-0020 §4).
	additive := map[string]any{
		"id":           "book-1",
		"pagesCount":   float64(191),
		"readProgress": nil,
		"futureField":  true,
		"metadata": map[string]any{
			"ageRating": nil,
			"status":    "ENDED",
			"title":     "Sample",
		},
	}
	if diffs := diffSchema("book", baseline, additive); len(diffs) != 0 {
		t.Fatalf("additive field should be allowed, got: %v", diffs)
	}

	// Removed field fails.
	removed := map[string]any{
		"id":           "book-1",
		"readProgress": nil,
		"metadata": map[string]any{
			"ageRating": nil,
			"status":    "ONGOING",
			"title":     "Sample",
		},
	}
	if diffs := diffSchema("book", baseline, removed); !slices.ContainsFunc(diffs, func(s string) bool {
		return strings.Contains(s, "pagesCount") && strings.Contains(s, "removed or renamed")
	}) {
		t.Fatalf("expected removed field error, got: %v", diffs)
	}

	// Renamed field fails.
	renamed := map[string]any{
		"bookId":       "book-1",
		"pagesCount":   float64(191),
		"readProgress": nil,
		"metadata": map[string]any{
			"ageRating": nil,
			"status":    "ONGOING",
			"title":     "Sample",
		},
	}
	if diffs := diffSchema("book", baseline, renamed); !slices.ContainsFunc(diffs, func(s string) bool {
		return strings.Contains(s, "book.id") && strings.Contains(s, "removed or renamed")
	}) {
		t.Fatalf("expected renamed field error, got: %v", diffs)
	}

	// Omitted explicit null field fails.
	omittedNull := map[string]any{
		"id":         "book-1",
		"pagesCount": float64(191),
		"metadata": map[string]any{
			"status": "ONGOING",
			"title":  "Sample",
		},
	}
	diffs := diffSchema("book", baseline, omittedNull)
	if !slices.ContainsFunc(diffs, func(s string) bool {
		return strings.Contains(s, "readProgress") && strings.Contains(s, "omitted explicit null")
	}) {
		t.Fatalf("expected omitted null error for readProgress, got: %v", diffs)
	}
	if !slices.ContainsFunc(diffs, func(s string) bool {
		return strings.Contains(s, "ageRating") && strings.Contains(s, "omitted explicit null")
	}) {
		t.Fatalf("expected omitted null error for ageRating, got: %v", diffs)
	}

	// Changed type fails.
	changedType := map[string]any{
		"id":           "book-1",
		"pagesCount":   "191",
		"readProgress": nil,
		"metadata": map[string]any{
			"ageRating": nil,
			"status":    "ONGOING",
			"title":     "Sample",
		},
	}
	if diffs := diffSchema("book", baseline, changedType); !slices.ContainsFunc(diffs, func(s string) bool {
		return strings.Contains(s, "pagesCount") && strings.Contains(s, "expected number, got string")
	}) {
		t.Fatalf("expected type change error, got: %v", diffs)
	}

	// Unsupported enum value of the same JSON type (string) fails.
	badEnum := map[string]any{
		"id":           "book-1",
		"pagesCount":   float64(191),
		"readProgress": nil,
		"metadata": map[string]any{
			"ageRating": nil,
			"status":    "SERIALIZING",
			"title":     "Sample",
		},
	}
	if diffs := diffSchema("book", baseline, badEnum); !slices.ContainsFunc(diffs, func(s string) bool {
		return strings.Contains(s, "metadata.status") && strings.Contains(s, "unexpected enum value")
	}) {
		t.Fatalf("expected enum value error, got: %v", diffs)
	}
}
