package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

type memKomgaCredStore struct {
	users map[string]domain.User
	creds map[string]domain.Credential
	roles map[string][]domain.Role
}

func (m *memKomgaCredStore) GetUserByID(_ context.Context, id string) (*domain.User, error) {
	u, ok := m.users[id]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := u
	return &cp, nil
}
func (m *memKomgaCredStore) GetUserByUsername(_ context.Context, username string) (*domain.User, error) {
	for _, u := range m.users {
		if u.Username == username {
			cp := u
			return &cp, nil
		}
	}
	return nil, storage.ErrNotFound
}
func (m *memKomgaCredStore) GetActivePasswordCredentialByUserID(_ context.Context, userID string) (*domain.Credential, error) {
	for _, c := range m.creds {
		if c.UserID == userID && c.Kind == domain.CredentialKindPassword && !c.IsRevoked() {
			cp := c
			return &cp, nil
		}
	}
	return nil, storage.ErrNotFound
}
func (m *memKomgaCredStore) GetCredentialByID(_ context.Context, id string) (*domain.Credential, error) {
	c, ok := m.creds[id]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := c
	return &cp, nil
}
func (m *memKomgaCredStore) ListUserRoles(_ context.Context, userID string) ([]domain.Role, error) {
	return m.roles[userID], nil
}
func (m *memKomgaCredStore) UpdateCredentialLastUsed(_ context.Context, _ string, _ time.Time) error {
	return nil
}

type memSessionRepo struct {
	byHash map[string]*domain.Session
}

func (m *memSessionRepo) CreateSession(_ context.Context, s *domain.Session) error {
	cp := *s
	m.byHash[s.TokenHash] = &cp
	return nil
}
func (m *memSessionRepo) GetSessionByID(_ context.Context, id string) (*domain.Session, error) {
	for _, s := range m.byHash {
		if s.ID == id {
			cp := *s
			return &cp, nil
		}
	}
	return nil, storage.ErrNotFound
}
func (m *memSessionRepo) GetSessionByTokenHash(_ context.Context, hash string) (*domain.Session, error) {
	s, ok := m.byHash[hash]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := *s
	return &cp, nil
}
func (m *memSessionRepo) UpdateSessionLastUsed(_ context.Context, _ string, _ time.Time) error {
	return nil
}
func (m *memSessionRepo) RevokeSession(_ context.Context, id string, revokedAt time.Time) error {
	for _, s := range m.byHash {
		if s.ID == id {
			s.RevokedAt = &revokedAt
			return nil
		}
	}
	return storage.ErrNotFound
}
func (m *memSessionRepo) RevokeSessionsByCredentialID(_ context.Context, _ string, _ time.Time) error {
	return nil
}
func (m *memSessionRepo) DeleteSession(_ context.Context, _ string) error { return nil }
func (m *memSessionRepo) DeleteSessionsByCredentialID(_ context.Context, _ string) error {
	return nil
}

func TestBasicAuthWithPATAndKomgaSessionScoping(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	patHash := "fake-pat-hash"
	passHash := "fake-pass-hash"

	patToken, err := FormatPAT("pat1", "secretvalue123")
	if err != nil {
		t.Fatalf("FormatPAT: %v", err)
	}

	var readerRole domain.Role
	for _, r := range domain.BuiltInRoles() {
		if r.Name == "Reader" {
			readerRole = r
			break
		}
	}
	scheme := HashSchemeArgon2id
	store := &memKomgaCredStore{
		users: map[string]domain.User{
			"u1": {ID: "u1", Username: "alice"},
			"u2": {ID: "u2", Username: "bob"},
		},
		creds: map[string]domain.Credential{
			"pw1":  {ID: "pw1", UserID: "u1", Kind: domain.CredentialKindPassword, SecretHash: &passHash, HashScheme: &scheme},
			"pat1": {ID: "pat1", UserID: "u1", Kind: domain.CredentialKindPAT, Scopes: []domain.PATScope{domain.ScopeRead}, SecretHash: &patHash, HashScheme: &scheme},
		},
		roles: map[string][]domain.Role{
			"u1": {readerRole},
			"u2": {readerRole},
		},
	}

	verify := func(secret, hash string) (bool, error) {
		return (secret == "secretvalue123" && hash == patHash) || (secret == "pw" && hash == passHash), nil
	}
	patAuth, err := NewPATAuthenticator(store, PATOptions{DisableThrottle: true, DisableCache: true, Now: func() time.Time { return now }, VerifyFunc: verify})
	if err != nil {
		t.Fatalf("NewPATAuthenticator: %v", err)
	}
	basicAuth, err := NewBasicAuthenticator(store, BasicOptions{DisableThrottle: true, DisableCache: true, PAT: patAuth, Now: func() time.Time { return now }, VerifyFunc: verify})
	if err != nil {
		t.Fatalf("NewBasicAuthenticator: %v", err)
	}

	// Valid username + own PAT succeeds and preserves PAT credential/scopes.
	p, err := basicAuth.AuthenticateBasic(ctx, "alice", patToken, "127.0.0.1")
	if err != nil {
		t.Fatalf("AuthenticateBasic(alice, pat1): %v", err)
	}
	if p.CredentialKind != domain.CredentialKindPAT || p.CredentialID != "pat1" || p.HasPermission(domain.PermissionProgressWrite) {
		t.Fatalf("expected scope-capped PAT principal, got %+v", p)
	}

	// Mismatched username + alice's PAT is rejected.
	if _, err := basicAuth.AuthenticateBasic(ctx, "bob", patToken, "127.0.0.1"); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("AuthenticateBasic(bob, alice-pat) = %v, want ErrInvalidCredentials", err)
	}

	// Mint a Komga session from the PAT principal and verify cookie scoping.
	sessRepo := &memSessionRepo{byHash: map[string]*domain.Session{}}
	ks, err := NewKomgaSessionService(store, sessRepo, KomgaSessionOptions{
		SubPath:        "/a%2Fb",
		SubPathDecoded: "/a/b",
		PAT:            patAuth,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewKomgaSessionService: %v", err)
	}
	minted, err := ks.CreateKomgaSession(ctx, p, false)
	if err != nil {
		t.Fatalf("CreateKomgaSession: %v", err)
	}

	cookieAuth := ks.CookieAuthenticator()

	// Rejected (passed through) on native API route.
	nativeReq := httptest.NewRequest(http.MethodGet, "/api/v1/libraries", nil)
	nativeReq.AddCookie(&http.Cookie{Name: app.KomgaSessionCookieName, Value: minted.Token})
	if res, err := cookieAuth.Authenticate(nativeReq); err != nil || res.Handled {
		t.Fatalf("expected cookie pass on /api/v1, got handled=%v err=%v", res.Handled, err)
	}

	// Accepted on /komga and preserves PAT scope cap.
	komgaReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	komgaReq.AddCookie(&http.Cookie{Name: app.KomgaSessionCookieName, Value: minted.Token})
	res, err := cookieAuth.Authenticate(komgaReq)
	if err != nil || !res.Handled || res.Principal == nil {
		t.Fatalf("expected cookie auth on /komga, got handled=%v err=%v", res.Handled, err)
	}
	if res.RequiresCSRF || res.Principal.HasPermission(domain.PermissionProgressWrite) {
		t.Fatalf("unexpected komga session flags/perms: csrf=%v perms=%v", res.RequiresCSRF, res.Principal.Permissions)
	}

	// Decoded /a/b/komga does not match encoded /a%2Fb subpath.
	decodedReq := httptest.NewRequest(http.MethodGet, "/a/b/komga/api/v1/libraries", nil)
	decodedReq.AddCookie(&http.Cookie{Name: app.KomgaSessionCookieName, Value: minted.Token})
	if res, err := cookieAuth.Authenticate(decodedReq); err != nil || res.Handled {
		t.Fatalf("expected cookie pass on decoded %%2F subpath, got handled=%v err=%v", res.Handled, err)
	}

	// Revoking the originating PAT immediately invalidates the Komga session.
	revoked := now
	c := store.creds["pat1"]
	c.RevokedAt = &revoked
	store.creds["pat1"] = c
	if _, err := cookieAuth.Authenticate(komgaReq); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked PAT cookie = %v, want ErrInvalidCredentials", err)
	}

	// Basic header format sanity check for test helper coverage.
	tokAuth := ks.TokenAuthenticator()
	tokReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	tokReq.Header.Set("X-Auth-Token", minted.Token)
	if _, err := tokAuth.Authenticate(tokReq); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked PAT X-Auth-Token = %v, want ErrInvalidCredentials", err)
	}
	_ = base64.StdEncoding.EncodeToString([]byte("alice:" + patToken))
}
