package openapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

func TestGetSystemDiagnostics_AuthAndPermissionMatrix(t *testing.T) {
	fsType := "apfs"
	netWarn := false
	diagSvc := app.NewSystemDiagnosticsService(app.SystemDiagnostics{
		StorageMode: "local",
		EmbeddedFilesystem: app.EmbeddedFilesystemDiagnostics{
			Applicable:               true,
			Observed:                 true,
			FilesystemType:           &fsType,
			NetworkFilesystemWarning: &netWarn,
		},
	})
	mod := NewModule(app.NewAuthorizingServices(&app.Services{SystemDiagnostics: diagSvc}))
	handler := mod.RouteMounts()[0].Handler

	allPerms := domain.AllPermissions()
	cases := []struct {
		name       string
		principal  *domain.Principal
		wantStatus int
	}{
		{name: "anonymous", principal: nil, wantStatus: http.StatusUnauthorized},
		{
			name: "reader",
			principal: &domain.Principal{
				User:        domain.User{ID: "u-reader", Username: "reader"},
				Permissions: []domain.Permission{domain.PermissionLibraryRead, domain.PermissionProgressWrite, domain.PermissionJobsCancelOwn},
			},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "limited PAT on admin",
			principal: domain.NewPrincipal(
				domain.User{ID: "u-admin", Username: "admin"},
				[]domain.Role{{ID: "r-admin", Name: "Admin", Permissions: allPerms}},
				domain.CredentialKindPAT,
				"pat-limited",
				[]domain.PATScope{domain.ScopeLibraryAdmin},
			),
			wantStatus: http.StatusForbidden,
		},
		{
			name: "admin-scoped PAT on reader",
			principal: domain.NewPrincipal(
				domain.User{ID: "u-reader", Username: "reader"},
				[]domain.Role{{ID: "r-reader", Name: "Reader", Permissions: []domain.Permission{domain.PermissionLibraryRead, domain.PermissionProgressWrite, domain.PermissionJobsCancelOwn}}},
				domain.CredentialKindPAT,
				"pat-admin-on-reader",
				[]domain.PATScope{domain.ScopeAdmin},
			),
			wantStatus: http.StatusForbidden,
		},
		{
			name: "custom non-admin role with all permissions",
			principal: &domain.Principal{
				User:        domain.User{ID: "u-ops", Username: "ops"},
				Roles:       []domain.Role{{ID: "r-ops", Name: "Operator"}},
				Permissions: allPerms,
			},
			wantStatus: http.StatusOK,
		},
		{
			name: "authorized admin",
			principal: &domain.Principal{
				User:        domain.User{ID: "u-admin", Username: "admin"},
				Roles:       []domain.Role{{ID: "r-admin", Name: "Admin"}},
				Permissions: allPerms,
			},
			wantStatus: http.StatusOK,
		},
	}

	for _, tc := range cases {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				req := httptest.NewRequest(method, "/api/v1/admin/system/diagnostics", nil)
				if tc.principal != nil {
					req = req.WithContext(domain.ContextWithPrincipal(req.Context(), tc.principal))
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				if rec.Code != tc.wantStatus {
					t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantStatus, rec.Body.String())
				}
				if method == http.MethodHead && rec.Body.Len() != 0 {
					t.Fatalf("HEAD returned non-empty body: %q", rec.Body.String())
				}
				if tc.wantStatus == http.StatusOK {
					if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
						t.Errorf("Cache-Control = %q, want no-store", cc)
					}
					if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
						t.Errorf("Content-Type = %q, want application/json", ct)
					}
					if method == http.MethodGet {
						var got app.SystemDiagnostics
						if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
							t.Fatalf("unmarshal: %v", err)
						}
						if got.StorageMode != "local" || !got.EmbeddedFilesystem.Applicable || !got.EmbeddedFilesystem.Observed {
							t.Fatalf("unexpected diagnostics: %+v", got)
						}
					}
				}
			})
		}
	}

	t.Run("nil service returns 503 and bodyless HEAD", func(t *testing.T) {
		admin := &domain.Principal{User: domain.User{ID: "u-admin"}, Permissions: allPerms}
		emptyMod := NewModule(&app.Services{})
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			req := httptest.NewRequest(method, "/api/v1/admin/system/diagnostics", nil)
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), admin))
			rec := httptest.NewRecorder()
			emptyMod.RouteMounts()[0].Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("%s status = %d, want 503", method, rec.Code)
			}
			if method == http.MethodHead && rec.Body.Len() != 0 {
				t.Fatalf("HEAD returned body: %q", rec.Body.String())
			}
		}
	})

	t.Run("nil snapshot returns 500 and bodyless HEAD", func(t *testing.T) {
		admin := &domain.Principal{User: domain.User{ID: "u-admin"}, Permissions: allPerms}
		nilSnapMod := NewModule(&app.Services{SystemDiagnostics: nilSnapshotDiagService{}})
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			req := httptest.NewRequest(method, "/api/v1/admin/system/diagnostics", nil)
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), admin))
			rec := httptest.NewRecorder()
			nilSnapMod.RouteMounts()[0].Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("%s status = %d, want 500", method, rec.Code)
			}
			if method == http.MethodHead && rec.Body.Len() != 0 {
				t.Fatalf("HEAD returned body: %q", rec.Body.String())
			}
		}
	})
}

type nilSnapshotDiagService struct{}

func (nilSnapshotDiagService) GetDiagnostics(context.Context, *domain.Principal) (*app.SystemDiagnostics, error) {
	return nil, nil
}

func TestGetSystemDiagnostics_ResponseShapesAndRedaction(t *testing.T) {
	admin := &domain.Principal{
		User:        domain.User{ID: "u-admin", Username: "admin"},
		Permissions: domain.AllPermissions(),
	}
	nfs := "nfs"
	warnTrue := true
	apfs := "apfs"
	warnFalse := false

	cases := []struct {
		name     string
		snapshot app.SystemDiagnostics
		wantJSON string
	}{
		{
			name: "hosted postgres marks embedded check inapplicable",
			snapshot: app.SystemDiagnostics{
				StorageMode: "postgres",
				EmbeddedFilesystem: app.EmbeddedFilesystemDiagnostics{
					Applicable:               false,
					Observed:                 false,
					FilesystemType:           nil,
					NetworkFilesystemWarning: nil,
				},
			},
			wantJSON: `{"storage_mode":"postgres","embedded_filesystem":{"applicable":false,"observed":false,"filesystem_type":null,"network_filesystem_warning":null}}`,
		},
		{
			name: "local unobserved does not claim safe",
			snapshot: app.SystemDiagnostics{
				StorageMode: "local",
				EmbeddedFilesystem: app.EmbeddedFilesystemDiagnostics{
					Applicable:               true,
					Observed:                 false,
					FilesystemType:           nil,
					NetworkFilesystemWarning: nil,
				},
			},
			wantJSON: `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":false,"filesystem_type":null,"network_filesystem_warning":null}}`,
		},
		{
			name: "local safe observed",
			snapshot: app.SystemDiagnostics{
				StorageMode: "local",
				EmbeddedFilesystem: app.EmbeddedFilesystemDiagnostics{
					Applicable:               true,
					Observed:                 true,
					FilesystemType:           &apfs,
					NetworkFilesystemWarning: &warnFalse,
				},
			},
			wantJSON: `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":true,"filesystem_type":"apfs","network_filesystem_warning":false}}`,
		},
		{
			name: "local network filesystem warning",
			snapshot: app.SystemDiagnostics{
				StorageMode: "local",
				EmbeddedFilesystem: app.EmbeddedFilesystemDiagnostics{
					Applicable:               true,
					Observed:                 true,
					FilesystemType:           &nfs,
					NetworkFilesystemWarning: &warnTrue,
				},
			},
			wantJSON: `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":true,"filesystem_type":"nfs","network_filesystem_warning":true}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mod := NewModule(app.NewAuthorizingServices(&app.Services{
				SystemDiagnostics: app.NewSystemDiagnosticsService(tc.snapshot),
			}))
			req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/system/diagnostics", nil)
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), admin))
			rec := httptest.NewRecorder()
			mod.RouteMounts()[0].Handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			got := strings.TrimSpace(rec.Body.String())
			if got != tc.wantJSON {
				t.Fatalf("body = %s\nwant = %s", got, tc.wantJSON)
			}
			// Verify only the exact minimal field set is emitted.
			var top map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &top); err != nil {
				t.Fatal(err)
			}
			if len(top) != 2 {
				t.Fatalf("expected exactly 2 top-level keys, got %v", top)
			}
			embedded, ok := top["embedded_filesystem"].(map[string]any)
			if !ok || len(embedded) != 4 {
				t.Fatalf("expected exactly 4 embedded_filesystem keys, got %#v", top["embedded_filesystem"])
			}
		})
	}
}
