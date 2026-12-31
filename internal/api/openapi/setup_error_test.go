package openapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type failingSetup struct{ checkErr, createErr error }

func (s failingSetup) IsSetupSealed(context.Context) (bool, error) { return false, s.checkErr }
func (s failingSetup) SetupInitialAdmin(context.Context, app.SetupAdminRequest) (*domain.User, error) {
	return nil, s.createErr
}

type sealedSetup struct{ createCalls atomic.Int64 }

func (s *sealedSetup) IsSetupSealed(context.Context) (bool, error) { return true, nil }
func (s *sealedSetup) SetupInitialAdmin(context.Context, app.SetupAdminRequest) (*domain.User, error) {
	s.createCalls.Add(1)
	return nil, app.ErrSetupSealed
}

type errOnReadBody struct{ reads atomic.Int64 }

func (b *errOnReadBody) Read([]byte) (int, error) {
	b.reads.Add(1)
	return 0, errors.New("body must not be read")
}
func (b *errOnReadBody) Close() error { return nil }

func TestSetupPublicErrors(t *testing.T) {
	private := errors.New("postgres://operator:secret@internal:5432/database SQL private detail")
	for _, tc := range []struct {
		name    string
		service app.SetupService
		status  int
		message string
	}{
		{"check failure", failingSetup{checkErr: private}, 500, "failed to check setup status"},
		{"create failure", failingSetup{createErr: private}, 500, "setup failed"},
		{"invalid token", failingSetup{createErr: app.ErrUnauthorized}, 401, "invalid setup token"},
		{"bad input", failingSetup{createErr: app.ErrInvalidInput}, 400, "invalid setup parameters"},
		{"concurrent seal", failingSetup{createErr: app.ErrSetupSealed}, 403, "first-run setup is permanently sealed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := NewModule(&app.Services{Setup: tc.service}).RouteMounts()[0].Handler
			req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/setup", strings.NewReader(`{"setup_token":"secret-token","username":"alice","password":"secret-password"}`))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.status || strings.TrimSpace(rec.Body.String()) != `{"error":"`+tc.message+`"}` {
				t.Fatalf("response=%d %s", rec.Code, rec.Body.String())
			}
		})
	}

	t.Run("sealed returns 403 before reading body", func(t *testing.T) {
		svc := &sealedSetup{}
		body := &errOnReadBody{}
		handler := NewModule(&app.Services{Setup: svc}).RouteMounts()[0].Handler
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/setup", io.NopCloser(body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || strings.TrimSpace(rec.Body.String()) != `{"error":"first-run setup is permanently sealed"}` {
			t.Fatalf("response=%d %s", rec.Code, rec.Body.String())
		}
		if body.reads.Load() != 0 {
			t.Fatalf("sealed setup read request body %d times", body.reads.Load())
		}
		if svc.createCalls.Load() != 0 {
			t.Fatalf("sealed setup called SetupInitialAdmin %d times", svc.createCalls.Load())
		}
	})
}
