package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/auth"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

type fakeLocalPostgresNoDiag struct {
	dbURL   string
	running bool
}

func (f *fakeLocalPostgresNoDiag) Start(context.Context) error { f.running = true; return nil }
func (f *fakeLocalPostgresNoDiag) Stop(context.Context) error  { f.running = false; return nil }
func (f *fakeLocalPostgresNoDiag) Running() bool               { return f.running }
func (f *fakeLocalPostgresNoDiag) DatabaseURL() string         { return f.dbURL }

type fakeLocalPostgresWithDiag struct {
	fakeLocalPostgresNoDiag
	fsType    string
	isNetwork bool
}

func (f *fakeLocalPostgresWithDiag) FilesystemType() string { return f.fsType }
func (f *fakeLocalPostgresWithDiag) IsNetworkFS() bool      { return f.isNetwork }

func TestBuildSystemDiagnosticsSnapshot_Cases(t *testing.T) {
	t.Run("hosted postgres ignores local provider and marks inapplicable", func(t *testing.T) {
		got := buildSystemDiagnosticsSnapshot("postgres", &fakeLocalPostgresWithDiag{fsType: "nfs", isNetwork: true})
		if got.StorageMode != "postgres" {
			t.Fatalf("storage_mode = %q, want postgres", got.StorageMode)
		}
		if got.EmbeddedFilesystem.Applicable || got.EmbeddedFilesystem.Observed ||
			got.EmbeddedFilesystem.FilesystemType != nil || got.EmbeddedFilesystem.NetworkFilesystemWarning != nil {
			t.Fatalf("unexpected hosted embedded diagnostics: %+v", got.EmbeddedFilesystem)
		}
	})

	t.Run("local safe observed", func(t *testing.T) {
		got := buildSystemDiagnosticsSnapshot("local", &fakeLocalPostgresWithDiag{fsType: "apfs", isNetwork: false})
		if !got.EmbeddedFilesystem.Applicable || !got.EmbeddedFilesystem.Observed {
			t.Fatalf("expected applicable & observed, got %+v", got.EmbeddedFilesystem)
		}
		if got.EmbeddedFilesystem.FilesystemType == nil || *got.EmbeddedFilesystem.FilesystemType != "apfs" {
			t.Fatalf("filesystem_type = %v, want apfs", got.EmbeddedFilesystem.FilesystemType)
		}
		if got.EmbeddedFilesystem.NetworkFilesystemWarning == nil || *got.EmbeddedFilesystem.NetworkFilesystemWarning {
			t.Fatalf("network_filesystem_warning = %v, want false", got.EmbeddedFilesystem.NetworkFilesystemWarning)
		}
	})

	t.Run("local network warning", func(t *testing.T) {
		got := buildSystemDiagnosticsSnapshot("local", &fakeLocalPostgresWithDiag{fsType: "nfs", isNetwork: true})
		if !got.EmbeddedFilesystem.Applicable || !got.EmbeddedFilesystem.Observed {
			t.Fatalf("expected applicable & observed, got %+v", got.EmbeddedFilesystem)
		}
		if got.EmbeddedFilesystem.FilesystemType == nil || *got.EmbeddedFilesystem.FilesystemType != "nfs" {
			t.Fatalf("filesystem_type = %v, want nfs", got.EmbeddedFilesystem.FilesystemType)
		}
		if got.EmbeddedFilesystem.NetworkFilesystemWarning == nil || !*got.EmbeddedFilesystem.NetworkFilesystemWarning {
			t.Fatalf("network_filesystem_warning = %v, want true", got.EmbeddedFilesystem.NetworkFilesystemWarning)
		}
	})

	t.Run("local missing provider interface stays unobserved", func(t *testing.T) {
		got := buildSystemDiagnosticsSnapshot("local", &fakeLocalPostgresNoDiag{})
		if !got.EmbeddedFilesystem.Applicable || got.EmbeddedFilesystem.Observed ||
			got.EmbeddedFilesystem.FilesystemType != nil || got.EmbeddedFilesystem.NetworkFilesystemWarning != nil {
			t.Fatalf("unexpected missing-provider diagnostics: %+v", got.EmbeddedFilesystem)
		}
	})

	t.Run("local empty fsType with false warning never claims safe", func(t *testing.T) {
		got := buildSystemDiagnosticsSnapshot("local", &fakeLocalPostgresWithDiag{fsType: "", isNetwork: false})
		if !got.EmbeddedFilesystem.Applicable || got.EmbeddedFilesystem.Observed ||
			got.EmbeddedFilesystem.FilesystemType != nil || got.EmbeddedFilesystem.NetworkFilesystemWarning != nil {
			t.Fatalf("unobserved local filesystem claimed safe: %+v", got.EmbeddedFilesystem)
		}
	})

	t.Run("local empty fsType with true warning still surfaces warning", func(t *testing.T) {
		got := buildSystemDiagnosticsSnapshot("local", &fakeLocalPostgresWithDiag{fsType: "", isNetwork: true})
		if !got.EmbeddedFilesystem.Applicable || !got.EmbeddedFilesystem.Observed ||
			got.EmbeddedFilesystem.FilesystemType != nil ||
			got.EmbeddedFilesystem.NetworkFilesystemWarning == nil || !*got.EmbeddedFilesystem.NetworkFilesystemWarning {
			t.Fatalf("expected network warning with null type, got %+v", got.EmbeddedFilesystem)
		}
	})

	t.Run("local sanitizes path or DSN out of filesystem_type", func(t *testing.T) {
		for _, bad := range []string{"/secret/pgdata", "postgres://user:pw@host/db", "ext4 error: boom"} {
			got := buildSystemDiagnosticsSnapshot("local", &fakeLocalPostgresWithDiag{fsType: bad, isNetwork: false})
			if got.EmbeddedFilesystem.Observed || got.EmbeddedFilesystem.FilesystemType != nil || got.EmbeddedFilesystem.NetworkFilesystemWarning != nil {
				t.Fatalf("bad fsType %q was not rejected/sanitized: %+v", bad, got.EmbeddedFilesystem)
			}
		}
	})
}

func createDaemonPAT(ctx context.Context, t *testing.T, repo *postgres.UserRepository, userID string, scopes []domain.PATScope) string {
	t.Helper()
	patID := domain.MustNewID()
	token, hash, err := auth.NewPAT(patID)
	if err != nil {
		t.Fatalf("NewPAT: %v", err)
	}
	scheme := auth.HashSchemeArgon2id
	exp := time.Now().UTC().Add(time.Hour)
	if err := repo.CreateCredential(ctx, &domain.Credential{
		ID:         patID,
		UserID:     userID,
		Kind:       domain.CredentialKindPAT,
		Scopes:     scopes,
		SecretHash: &hash,
		HashScheme: &scheme,
		ExpiresAt:  &exp,
	}); err != nil {
		t.Fatalf("CreateCredential(PAT): %v", err)
	}
	return token
}

func serveDaemonHandler(t *testing.T, cfg *config.Config, logger *slog.Logger, services *app.Services, fn func(srv *api.Server)) {
	t.Helper()
	reg := BuildRegistryWithServices(cfg, services)
	srv, err := api.NewServer(api.ServerOptions{
		Config:   cfg,
		Logger:   logger,
		Listener: httptest.NewUnstartedServer(nil).Listener,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() { _ = srv.Close() }()
	fn(srv)
}

func TestDaemonAdminDiagnostics_HostedPostgresEndToEnd(t *testing.T) {
	db := testdb.New(t)
	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_ADMIN_USER=diagroot",
		"TOBITEN_ADMIN_PASS=root-secret-123",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })

	deps := defaultDaemonDependencies()
	deps.startServer = func(ctx context.Context, cfg *config.Config, _ *slog.Logger, services *app.Services) error {
		discard := slog.New(slog.NewTextHandler(io.Discard, nil))
		serveDaemonHandler(t, cfg, discard, services, func(srv *api.Server) {
			userRepo := postgres.NewUserRepository(db.Pool)
			admin, err := userRepo.GetUserByUsername(ctx, "diagroot")
			if err != nil {
				t.Fatalf("GetUserByUsername: %v", err)
			}
			reader := createTestUserWithPassword(ctx, t, userRepo, "diagreader", "reader-secret-123", domain.RoleReaderID)

			// Custom non-"Admin" role carrying all current permissions.
			opsRoleID := domain.MustNewID()
			if _, err := db.Exec(ctx, `INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ($1, $2, false, false)`,
				opsRoleID, "Operations"); err != nil {
				t.Fatalf("insert Operations role: %v", err)
			}
			for _, perm := range domain.AllPermissions() {
				if _, err := db.Exec(ctx, `INSERT INTO role_permissions (role_id, permission) VALUES ($1, $2)`,
					opsRoleID, string(perm)); err != nil {
					t.Fatalf("insert role_permission %s: %v", perm, err)
				}
			}
			opsUser := createTestUserWithPassword(ctx, t, userRepo, "diagops", "ops-secret-123", opsRoleID)

			limitedAdminPAT := createDaemonPAT(ctx, t, userRepo, admin.ID, []domain.PATScope{domain.ScopeLibraryAdmin})
			readerAdminPAT := createDaemonPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeAdmin})
			fullAdminPAT := createDaemonPAT(ctx, t, userRepo, opsUser.ID, []domain.PATScope{domain.ScopeAdmin})

			doReq := func(method, path string, setup func(*http.Request)) *httptest.ResponseRecorder {
				req := httptest.NewRequest(method, path, nil)
				req.RemoteAddr = "127.0.0.1:12345"
				if setup != nil {
					setup(req)
				}
				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, req)
				return rec
			}

			cases := []struct {
				name       string
				setup      func(*http.Request)
				wantStatus int
			}{
				{name: "anonymous", setup: nil, wantStatus: http.StatusUnauthorized},
				{name: "reader basic", setup: func(r *http.Request) { r.SetBasicAuth("diagreader", "reader-secret-123") }, wantStatus: http.StatusForbidden},
				{name: "admin limited PAT", setup: func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+limitedAdminPAT) }, wantStatus: http.StatusForbidden},
				{name: "reader admin-scoped PAT", setup: func(r *http.Request) { r.Header.Set("X-API-Key", readerAdminPAT) }, wantStatus: http.StatusForbidden},
				{name: "custom all-perm role basic", setup: func(r *http.Request) { r.SetBasicAuth("diagops", "ops-secret-123") }, wantStatus: http.StatusOK},
				{name: "custom all-perm role admin PAT", setup: func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+fullAdminPAT) }, wantStatus: http.StatusOK},
				{name: "admin basic", setup: func(r *http.Request) { r.SetBasicAuth("diagroot", "root-secret-123") }, wantStatus: http.StatusOK},
			}

			for _, tc := range cases {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					rec := doReq(method, "/api/v1/admin/system/diagnostics", tc.setup)
					if rec.Code != tc.wantStatus {
						t.Errorf("%s %s status = %d, want %d (body: %s)", tc.name, method, rec.Code, tc.wantStatus, rec.Body.String())
					}
					if method == http.MethodHead && rec.Body.Len() != 0 {
						t.Errorf("%s HEAD returned non-empty body: %q", tc.name, rec.Body.String())
					}
					if tc.wantStatus == http.StatusOK {
						if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
							t.Errorf("%s %s Cache-Control = %q, want no-store", tc.name, method, cc)
						}
						if method == http.MethodGet {
							body := strings.TrimSpace(rec.Body.String())
							want := `{"storage_mode":"postgres","embedded_filesystem":{"applicable":false,"observed":false,"filesystem_type":null,"network_filesystem_warning":null}}`
							if body != want {
								t.Errorf("%s GET body = %s, want %s", tc.name, body, want)
							}
							for _, secret := range []string{db.URL, "root-secret-123", cfg.DataDir, cfg.PostgresDir, limitedAdminPAT, readerAdminPAT, fullAdminPAT} {
								if secret != "" && strings.Contains(body, secret) {
									t.Errorf("%s leaked sensitive string %q", tc.name, secret)
								}
							}
						}
					}
				}
			}

			// Healthz remains unauthenticated liveness only.
			hz := doReq(http.MethodGet, "/healthz", nil)
			if hz.Code != http.StatusOK || strings.TrimSpace(hz.Body.String()) != "ok" {
				t.Errorf("GET /healthz = (%d, %q), want (200, ok)", hz.Code, hz.Body.String())
			}
			hzHead := doReq(http.MethodHead, "/healthz", nil)
			if hzHead.Code != http.StatusOK || hzHead.Body.Len() != 0 {
				t.Errorf("HEAD /healthz = (%d, %q), want (200, empty)", hzHead.Code, hzHead.Body.String())
			}
		})
		return nil
	}
	if err := deps.runConfiguredDaemon(t.Context(), cfg); err != nil {
		t.Fatalf("runConfiguredDaemon: %v", err)
	}
}

func TestDaemonAdminDiagnostics_LocalFakeProvidersEndToEnd(t *testing.T) {
	cases := []struct {
		name      string
		makeLocal func(dbURL string) localPostgres
		wantJSON  string
		forbidden []string
	}{
		{
			name: "local safe provider",
			makeLocal: func(dbURL string) localPostgres {
				return &fakeLocalPostgresWithDiag{
					fakeLocalPostgresNoDiag: fakeLocalPostgresNoDiag{dbURL: dbURL},
					fsType:                  "apfs",
					isNetwork:               false,
				}
			},
			wantJSON: `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":true,"filesystem_type":"apfs","network_filesystem_warning":false}}`,
		},
		{
			name: "local network warning provider",
			makeLocal: func(dbURL string) localPostgres {
				return &fakeLocalPostgresWithDiag{
					fakeLocalPostgresNoDiag: fakeLocalPostgresNoDiag{dbURL: dbURL},
					fsType:                  "nfs",
					isNetwork:               true,
				}
			},
			wantJSON: `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":true,"filesystem_type":"nfs","network_filesystem_warning":true}}`,
		},
		{
			name: "local missing provider stays unobserved",
			makeLocal: func(dbURL string) localPostgres {
				return &fakeLocalPostgresNoDiag{dbURL: dbURL}
			},
			wantJSON: `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":false,"filesystem_type":null,"network_filesystem_warning":null}}`,
		},
		{
			name: "local secret-like filesystem string is redacted",
			makeLocal: func(dbURL string) localPostgres {
				return &fakeLocalPostgresWithDiag{
					fakeLocalPostgresNoDiag: fakeLocalPostgresNoDiag{dbURL: dbURL},
					fsType:                  "postgres://user:topsecret@db.internal/tobiten",
					isNetwork:               false,
				}
			},
			wantJSON:  `{"storage_mode":"local","embedded_filesystem":{"applicable":true,"observed":false,"filesystem_type":null,"network_filesystem_warning":null}}`,
			forbidden: []string{"topsecret", "db.internal", "postgres://"},
		},
	}

	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := testdb.New(t)
			dataDir := t.TempDir()
			cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
				"TOBITEN_STORAGE_MODE=local",
				"TOBITEN_DATA_DIR=" + dataDir,
				"TOBITEN_ADMIN_USER=localadmin",
				"TOBITEN_ADMIN_PASS=local-secret-123",
				"TOBITEN_LOG_FORMAT=json",
			}))
			if err != nil {
				t.Fatalf("config.Load: %v", err)
			}

			deps := defaultDaemonDependencies()
			deps.newLocalPostgres = func(embedded.Options) (localPostgres, error) {
				return tc.makeLocal(db.URL), nil
			}
			deps.startServer = func(_ context.Context, cfg *config.Config, _ *slog.Logger, services *app.Services) error {
				discard := slog.New(slog.NewTextHandler(io.Discard, nil))
				serveDaemonHandler(t, cfg, discard, services, func(srv *api.Server) {
					req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/system/diagnostics", nil)
					req.RemoteAddr = "127.0.0.1:23456"
					req.SetBasicAuth("localadmin", "local-secret-123")
					rec := httptest.NewRecorder()
					srv.Handler().ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						t.Fatalf("GET status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
					}
					body := strings.TrimSpace(rec.Body.String())
					if body != tc.wantJSON {
						t.Fatalf("body = %s\nwant = %s", body, tc.wantJSON)
					}
					for _, secret := range append([]string{dataDir, cfg.PostgresDir, db.URL, "local-secret-123"}, tc.forbidden...) {
						if secret != "" && strings.Contains(body, secret) {
							t.Errorf("leaked sensitive value %q in %s", secret, body)
						}
					}
				})
				return nil
			}
			if err := deps.runConfiguredDaemon(t.Context(), cfg); err != nil {
				t.Fatalf("runConfiguredDaemon: %v", err)
			}
		})
	}
}

func TestDaemonAdminDiagnostics_RealLocalSupervisor(t *testing.T) {
	if _, err := embedded.FindBinDir(""); err != nil {
		t.Skipf("host PostgreSQL binaries required: %v", err)
	}

	dataDir := t.TempDir()
	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=local",
		"TOBITEN_DATA_DIR=" + dataDir,
		"TOBITEN_ADMIN_USER=supadmin",
		"TOBITEN_ADMIN_PASS=sup-secret-123",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	originalLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(originalLogger) })

	var supervisor *embedded.Supervisor
	deps := defaultDaemonDependencies()
	deps.newLocalPostgres = func(opts embedded.Options) (localPostgres, error) {
		s, err := embedded.New(opts)
		supervisor = s
		return s, err
	}
	deps.startServer = func(_ context.Context, cfg *config.Config, _ *slog.Logger, services *app.Services) error {
		discard := slog.New(slog.NewTextHandler(io.Discard, nil))
		serveDaemonHandler(t, cfg, discard, services, func(srv *api.Server) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/system/diagnostics", nil)
			req.RemoteAddr = "127.0.0.1:34567"
			req.SetBasicAuth("supadmin", "sup-secret-123")
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
			}
			var got app.SystemDiagnostics
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			want := buildSystemDiagnosticsSnapshot("local", supervisor)
			if got.StorageMode != want.StorageMode ||
				got.EmbeddedFilesystem.Applicable != want.EmbeddedFilesystem.Applicable ||
				got.EmbeddedFilesystem.Observed != want.EmbeddedFilesystem.Observed {
				t.Fatalf("got %+v, want %+v", got, want)
			}
			if (got.EmbeddedFilesystem.FilesystemType == nil) != (want.EmbeddedFilesystem.FilesystemType == nil) ||
				(got.EmbeddedFilesystem.FilesystemType != nil && *got.EmbeddedFilesystem.FilesystemType != *want.EmbeddedFilesystem.FilesystemType) {
				t.Fatalf("filesystem_type mismatch: got %v, want %v", got.EmbeddedFilesystem.FilesystemType, want.EmbeddedFilesystem.FilesystemType)
			}
			if (got.EmbeddedFilesystem.NetworkFilesystemWarning == nil) != (want.EmbeddedFilesystem.NetworkFilesystemWarning == nil) ||
				(got.EmbeddedFilesystem.NetworkFilesystemWarning != nil && *got.EmbeddedFilesystem.NetworkFilesystemWarning != *want.EmbeddedFilesystem.NetworkFilesystemWarning) {
				t.Fatalf("network_filesystem_warning mismatch: got %v, want %v", got.EmbeddedFilesystem.NetworkFilesystemWarning, want.EmbeddedFilesystem.NetworkFilesystemWarning)
			}
			raw := rec.Body.String()
			for _, secret := range []string{dataDir, cfg.PostgresDir, supervisor.DatabaseURL(), "sup-secret-123"} {
				if secret != "" && strings.Contains(raw, secret) {
					t.Errorf("leaked sensitive string %q in %s", secret, raw)
				}
			}
		})
		return nil
	}
	if err := deps.runConfiguredDaemon(t.Context(), cfg); err != nil {
		t.Fatalf("runConfiguredDaemon: %v", err)
	}
	if supervisor.Running() || supervisor.DataDirLocked() || supervisor.SocketDirLocked() {
		t.Fatal("local supervisor retained ownership after daemon exit")
	}
}
