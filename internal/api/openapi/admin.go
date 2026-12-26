package openapi

import (
	"bytes"
	"encoding/json"
	"net/http"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

func (m *Module) systemDiagnosticsService() app.SystemDiagnosticsService {
	if m.services == nil {
		return nil
	}
	return m.services.SystemDiagnostics
}

func (m *Module) handleGetSystemDiagnostics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")

	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return
	}
	if err := app.RequireAllPermissions(p, domain.AllPermissions()...); err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	svc := m.systemDiagnosticsService()
	if svc == nil {
		writeJSONBuffer(w, r, http.StatusServiceUnavailable, errorResponse{Error: "service unavailable"})
		return
	}

	diag, err := svc.GetDiagnostics(r.Context(), p)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if diag == nil {
		writeJSONBuffer(w, r, http.StatusInternalServerError, errorResponse{Error: "internal server error"})
		return
	}

	writeJSONBuffer(w, r, http.StatusOK, diag)
}

func writeJSONBuffer(w http.ResponseWriter, r *http.Request, status int, v any) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		if r == nil || r.Method != http.MethodHead {
			_, _ = w.Write([]byte(`{"error":"internal server error"}` + "\n"))
		}
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(buf.Bytes())
}
