package komga

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

type failingKomgaJSONWriter struct {
	header      http.Header
	statusCodes []int
	writeCalls  int
	writeErr    error
}

func (w *failingKomgaJSONWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *failingKomgaJSONWriter) WriteHeader(code int) {
	w.statusCodes = append(w.statusCodes, code)
}

func (w *failingKomgaJSONWriter) Write(_ []byte) (int, error) {
	w.writeCalls++
	return 0, w.writeErr
}

func TestWriteJSON_ErrorHandlingHEADAndWriterFailure(t *testing.T) {
	t.Run("valid GET preserves JSON encoding and trailing newline", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
		rec := httptest.NewRecorder()
		writeJSON(rec, req, http.StatusOK, map[string]string{"ok": "yes"})
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q", ct)
		}
		if got := rec.Body.String(); got != "{\"ok\":\"yes\"}\n" {
			t.Fatalf("body = %q, want %q", got, "{\"ok\":\"yes\"}\n")
		}
	})

	t.Run("valid HEAD returns 200 headers and empty body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodHead, "/komga/api/v1/libraries", nil)
		rec := httptest.NewRecorder()
		writeJSON(rec, req, http.StatusOK, map[string]string{"ok": "yes"})
		if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
			t.Fatalf("HEAD = (%d, %q), want (200, empty)", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q", ct)
		}
	})

	t.Run("non-encodable GET returns generic 500 JSON before committing 200", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
		rec := httptest.NewRecorder()
		writeJSON(rec, req, http.StatusOK, map[string]float64{"bad": math.NaN()})
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 (body=%q)", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q", ct)
		}
		if got := rec.Body.String(); got != "{\"error\":\"internal server error\"}\n" {
			t.Fatalf("body = %q, want generic 500 JSON", got)
		}
	})

	t.Run("non-encodable HEAD returns 500 headers and empty body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodHead, "/komga/api/v1/libraries", nil)
		rec := httptest.NewRecorder()
		writeJSON(rec, req, http.StatusOK, map[string]float64{"bad": math.Inf(1)})
		if rec.Code != http.StatusInternalServerError || rec.Body.Len() != 0 {
			t.Fatalf("HEAD = (%d, %q), want (500, empty)", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q", ct)
		}
	})

	t.Run("post-commit writer failure does not write second status", func(t *testing.T) {
		w := &failingKomgaJSONWriter{writeErr: errors.New("broken pipe")}
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
		writeJSON(w, req, http.StatusOK, map[string]string{"ok": "yes"})
		if !reflect.DeepEqual(w.statusCodes, []int{http.StatusOK}) || w.writeCalls != 1 {
			t.Fatalf("statusCodes=%v writeCalls=%d, want [200] and 1 write", w.statusCodes, w.writeCalls)
		}
	})
}
