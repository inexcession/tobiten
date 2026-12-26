package app

import (
	"context"
	"errors"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
)

func TestSystemDiagnosticsService_DefensiveCopy(t *testing.T) {
	fsType := "apfs"
	netWarn := false
	svc := NewSystemDiagnosticsService(SystemDiagnostics{
		StorageMode: "local",
		EmbeddedFilesystem: EmbeddedFilesystemDiagnostics{
			Applicable:               true,
			Observed:                 true,
			FilesystemType:           &fsType,
			NetworkFilesystemWarning: &netWarn,
		},
	})

	// Mutating caller's input pointers must not affect service state.
	fsType = "mutated-input"
	netWarn = true

	got, err := svc.GetDiagnostics(context.Background(), nil)
	if err != nil {
		t.Fatalf("GetDiagnostics: %v", err)
	}
	if got.EmbeddedFilesystem.FilesystemType == nil || *got.EmbeddedFilesystem.FilesystemType != "apfs" {
		t.Fatalf("FilesystemType = %v, want apfs", got.EmbeddedFilesystem.FilesystemType)
	}
	if got.EmbeddedFilesystem.NetworkFilesystemWarning == nil || *got.EmbeddedFilesystem.NetworkFilesystemWarning {
		t.Fatalf("NetworkFilesystemWarning = %v, want false", got.EmbeddedFilesystem.NetworkFilesystemWarning)
	}

	// Mutating the returned snapshot must not affect subsequent calls.
	*got.EmbeddedFilesystem.FilesystemType = "mutated-output"
	*got.EmbeddedFilesystem.NetworkFilesystemWarning = true

	got2, err := svc.GetDiagnostics(context.Background(), nil)
	if err != nil {
		t.Fatalf("second GetDiagnostics: %v", err)
	}
	if got2.EmbeddedFilesystem.FilesystemType == nil || *got2.EmbeddedFilesystem.FilesystemType != "apfs" {
		t.Fatalf("second FilesystemType = %v, want apfs", got2.EmbeddedFilesystem.FilesystemType)
	}
	if got2.EmbeddedFilesystem.NetworkFilesystemWarning == nil || *got2.EmbeddedFilesystem.NetworkFilesystemWarning {
		t.Fatalf("second NetworkFilesystemWarning = %v, want false", got2.EmbeddedFilesystem.NetworkFilesystemWarning)
	}
}

func TestAuthorizingSystemDiagnosticsService_PermissionMatrix(t *testing.T) {
	fsType := "ext4"
	netWarn := false
	called := 0
	inner := &spySystemDiagnosticsService{
		onCall: func() (*SystemDiagnostics, error) {
			called++
			return &SystemDiagnostics{
				StorageMode: "local",
				EmbeddedFilesystem: EmbeddedFilesystemDiagnostics{
					Applicable:               true,
					Observed:                 true,
					FilesystemType:           &fsType,
					NetworkFilesystemWarning: &netWarn,
				},
			}, nil
		},
	}
	svc := NewAuthorizingSystemDiagnosticsService(inner)

	allPerms := domain.AllPermissions()
	missingOne := allPerms[:len(allPerms)-1]

	cases := []struct {
		name      string
		principal *domain.Principal
		wantErr   error
	}{
		{
			name:      "anonymous nil principal",
			principal: nil,
			wantErr:   ErrUnauthorized,
		},
		{
			name: "reader role",
			principal: &domain.Principal{
				User:        domain.User{ID: "u-reader", Username: "reader"},
				Permissions: []domain.Permission{domain.PermissionLibraryRead, domain.PermissionProgressWrite, domain.PermissionJobsCancelOwn},
			},
			wantErr: ErrForbidden,
		},
		{
			name: "admin user with limited PAT",
			principal: domain.NewPrincipal(
				domain.User{ID: "u-admin", Username: "admin"},
				[]domain.Role{{ID: "r-admin", Name: "Admin", Permissions: allPerms}},
				domain.CredentialKindPAT,
				"pat-limited",
				[]domain.PATScope{domain.ScopeLibraryAdmin},
			),
			wantErr: ErrForbidden,
		},
		{
			name: "reader user with admin-scoped PAT capped by role",
			principal: domain.NewPrincipal(
				domain.User{ID: "u-reader", Username: "reader"},
				[]domain.Role{{ID: "r-reader", Name: "Reader", Permissions: []domain.Permission{domain.PermissionLibraryRead, domain.PermissionProgressWrite, domain.PermissionJobsCancelOwn}}},
				domain.CredentialKindPAT,
				"pat-admin-on-reader",
				[]domain.PATScope{domain.ScopeAdmin},
			),
			wantErr: ErrForbidden,
		},
		{
			name: "principal missing one permission",
			principal: &domain.Principal{
				User:        domain.User{ID: "u-almost", Username: "almost"},
				Roles:       []domain.Role{{ID: "r-admin", Name: "Admin"}},
				Permissions: missingOne,
			},
			wantErr: ErrForbidden,
		},
		{
			name: "custom non-admin role with all current permissions",
			principal: &domain.Principal{
				User:        domain.User{ID: "u-ops", Username: "ops"},
				Roles:       []domain.Role{{ID: "r-ops", Name: "Operations"}},
				Permissions: allPerms,
			},
			wantErr: nil,
		},
		{
			name: "authorized admin with admin-scoped PAT",
			principal: domain.NewPrincipal(
				domain.User{ID: "u-admin", Username: "admin"},
				[]domain.Role{{ID: "r-admin", Name: "Admin", Permissions: allPerms}},
				domain.CredentialKindPAT,
				"pat-admin",
				[]domain.PATScope{domain.ScopeAdmin},
			),
			wantErr: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := called
			got, err := svc.GetDiagnostics(context.Background(), tc.principal)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				if got != nil {
					t.Fatalf("got unexpected snapshot %+v", got)
				}
				if called != before {
					t.Fatalf("inner service was invoked on denied request")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err = %v", err)
			}
			if got == nil || got.StorageMode != "local" {
				t.Fatalf("got = %+v, want local snapshot", got)
			}
			if called != before+1 {
				t.Fatalf("inner service call count delta = %d, want 1", called-before)
			}
		})
	}

	t.Run("nil next returns ErrNotImplemented for authorized principal", func(t *testing.T) {
		nilSvc := NewAuthorizingSystemDiagnosticsService(nil)
		_, err := nilSvc.GetDiagnostics(context.Background(), &domain.Principal{
			User:        domain.User{ID: "u-admin", Username: "admin"},
			Permissions: allPerms,
		})
		if !errors.Is(err, ErrNotImplemented) {
			t.Fatalf("err = %v, want ErrNotImplemented", err)
		}
	})
}

func TestNewAuthorizingServices_WrapsSystemDiagnostics(t *testing.T) {
	inner := NewSystemDiagnosticsService(SystemDiagnostics{StorageMode: "postgres"})
	wrapped := NewAuthorizingServices(&Services{SystemDiagnostics: inner})
	if wrapped.SystemDiagnostics == nil {
		t.Fatal("expected wrapped SystemDiagnostics")
	}
	if _, err := wrapped.SystemDiagnostics.GetDiagnostics(context.Background(), nil); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("nil principal err = %v, want ErrUnauthorized", err)
	}
	if _, err := wrapped.SystemDiagnostics.GetDiagnostics(context.Background(), &domain.Principal{
		Permissions: []domain.Permission{domain.PermissionLibraryAdmin},
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("library:admin only err = %v, want ErrForbidden", err)
	}

	empty := NewAuthorizingServices(&Services{})
	if empty.SystemDiagnostics != nil {
		t.Fatal("expected nil SystemDiagnostics to stay nil")
	}
}

type spySystemDiagnosticsService struct {
	onCall func() (*SystemDiagnostics, error)
}

func (s *spySystemDiagnosticsService) GetDiagnostics(_ context.Context, _ *domain.Principal) (*SystemDiagnostics, error) {
	return s.onCall()
}
