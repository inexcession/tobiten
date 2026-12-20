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
	"github.com/inexcession/tobiten/internal/module"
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
func (m *memSessionRepo) DeleteExpiredSessions(_ context.Context, expiresBefore time.Time) (int64, error) {
	var removed int64
	for h, s := range m.byHash {
		if !s.ExpiresAt.After(expiresBefore) {
			delete(m.byHash, h)
			removed++
		}
	}
	return removed, nil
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

	// Rejected (passed through) when resolved module is native "openapi" even if path starts with /komga.
	nativeReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	nativeReq = nativeReq.WithContext(module.WithResolvedModule(nativeReq.Context(), "openapi"))
	nativeReq.AddCookie(&http.Cookie{Name: app.KomgaSessionCookieName, Value: minted.Token})
	if res, err := cookieAuth.Authenticate(nativeReq); err != nil || res.Handled {
		t.Fatalf("expected cookie pass on resolved openapi module, got handled=%v err=%v", res.Handled, err)
	}

	// Fails closed when no resolved module is present in context.
	unresolvedReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	unresolvedReq.AddCookie(&http.Cookie{Name: app.KomgaSessionCookieName, Value: minted.Token})
	if res, err := cookieAuth.Authenticate(unresolvedReq); err != nil || res.Handled {
		t.Fatalf("expected cookie pass when resolved module is absent, got handled=%v err=%v", res.Handled, err)
	}

	// Accepted when resolved module is "komga" and preserves PAT scope cap.
	komgaReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	komgaReq = komgaReq.WithContext(module.WithResolvedModule(komgaReq.Context(), "komga"))
	komgaReq.AddCookie(&http.Cookie{Name: app.KomgaSessionCookieName, Value: minted.Token})
	res, err := cookieAuth.Authenticate(komgaReq)
	if err != nil || !res.Handled || res.Principal == nil {
		t.Fatalf("expected cookie auth on resolved komga module, got handled=%v err=%v", res.Handled, err)
	}
	if res.RequiresCSRF || res.Principal.HasPermission(domain.PermissionProgressWrite) {
		t.Fatalf("unexpected komga session flags/perms: csrf=%v perms=%v", res.RequiresCSRF, res.Principal.Permissions)
	}

	// EnsureKomgaSession reuses matching existing cookie and cached session without creating extra rows.
	if len(sessRepo.byHash) != 1 {
		t.Fatalf("expected 1 session row, got %d", len(sessRepo.byHash))
	}
	reused, err := ks.EnsureKomgaSession(ctx, p, minted.Token)
	if err != nil || reused.Token != minted.Token || len(sessRepo.byHash) != 1 {
		t.Fatalf("EnsureKomgaSession(existing) = (%+v, %v), rows=%d", reused, err, len(sessRepo.byHash))
	}
	reusedCached, err := ks.EnsureKomgaSession(ctx, p, "")
	if err != nil || reusedCached.Token != minted.Token || len(sessRepo.byHash) != 1 {
		t.Fatalf("EnsureKomgaSession(cached) = (%+v, %v), rows=%d", reusedCached, err, len(sessRepo.byHash))
	}

	// X-Auth-Token is also rejected when resolved module is not "komga".
	tokAuth := ks.TokenAuthenticator()
	tokNativeReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	tokNativeReq = tokNativeReq.WithContext(module.WithResolvedModule(tokNativeReq.Context(), "openapi"))
	tokNativeReq.Header.Set("X-Auth-Token", minted.Token)
	if res, err := tokAuth.Authenticate(tokNativeReq); err != nil || res.Handled {
		t.Fatalf("expected X-Auth-Token pass on resolved openapi module, got handled=%v err=%v", res.Handled, err)
	}

	// Revoking the originating PAT immediately invalidates the Komga session.
	revoked := now
	c := store.creds["pat1"]
	c.RevokedAt = &revoked
	store.creds["pat1"] = c
	if _, err := cookieAuth.Authenticate(komgaReq); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked PAT cookie = %v, want ErrInvalidCredentials", err)
	}

	tokReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	tokReq = tokReq.WithContext(module.WithResolvedModule(tokReq.Context(), "komga"))
	tokReq.Header.Set("X-Auth-Token", minted.Token)
	if _, err := tokAuth.Authenticate(tokReq); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("revoked PAT X-Auth-Token = %v, want ErrInvalidCredentials", err)
	}
	_ = base64.StdEncoding.EncodeToString([]byte("alice:" + patToken))
}

func TestPasswordWithPATPrefixPreservesNativeAndBasicAuth(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	scheme := HashSchemeArgon2id
	pwHash := "fake-tbt-pass-hash"
	patHash := "fake-pat-hash"
	patWithPrefix := PATPrefix + "nonexistent_secretpart"
	realPAT, err := FormatPAT("patreal", "realsecret123")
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
	store := &memKomgaCredStore{
		users: map[string]domain.User{
			"u1": {ID: "u1", Username: "alice"},
		},
		creds: map[string]domain.Credential{
			"pw1":     {ID: "pw1", UserID: "u1", Kind: domain.CredentialKindPassword, SecretHash: &pwHash, HashScheme: &scheme},
			"patreal": {ID: "patreal", UserID: "u1", Kind: domain.CredentialKindPAT, Scopes: []domain.PATScope{domain.ScopeRead}, SecretHash: &patHash, HashScheme: &scheme},
		},
		roles: map[string][]domain.Role{
			"u1": {readerRole},
		},
	}
	verify := func(secret, hash string) (bool, error) {
		if hash == pwHash {
			return secret == patWithPrefix || secret == realPAT, nil
		}
		if hash == patHash {
			return secret == "realsecret123", nil
		}
		return false, nil
	}
	patAuth, err := NewPATAuthenticator(store, PATOptions{DisableThrottle: true, DisableCache: true, Now: func() time.Time { return now }, VerifyFunc: verify})
	if err != nil {
		t.Fatalf("NewPATAuthenticator: %v", err)
	}
	basicAuth, err := NewBasicAuthenticator(store, BasicOptions{DisableThrottle: true, DisableCache: true, PAT: patAuth, Now: func() time.Time { return now }, VerifyFunc: verify})
	if err != nil {
		t.Fatalf("NewBasicAuthenticator: %v", err)
	}
	sessRepo := &memSessionRepo{byHash: map[string]*domain.Session{}}
	sessSvc, err := NewSessionService(basicAuth, store, sessRepo, SessionOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewSessionService: %v", err)
	}

	// HTTP Basic still accepts a real password starting with PATPrefix.
	p, err := basicAuth.AuthenticateBasic(ctx, "alice", patWithPrefix, "127.0.0.1")
	if err != nil || p.CredentialKind != domain.CredentialKindPassword {
		t.Fatalf("Basic password with PAT prefix = (%+v, %v), want PASSWORD principal", p, err)
	}

	// HTTP Basic with a real revoked PAT does NOT fall back to password verification.
	revoked := now
	rc := store.creds["patreal"]
	rc.RevokedAt = &revoked
	store.creds["patreal"] = rc
	if _, err := basicAuth.AuthenticateBasic(ctx, "alice", realPAT, "127.0.0.1"); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("Basic with revoked real PAT = %v, want ErrInvalidCredentials", err)
	}

	// Native SessionService.Login stays pure password auth even if password starts with PATPrefix.
	loginRes, err := sessSvc.Login(ctx, app.LoginRequest{Username: "alice", Password: patWithPrefix, RemoteAddr: "127.0.0.1:1234"})
	if err != nil || loginRes == nil || loginRes.Principal.CredentialKind != domain.CredentialKindPassword {
		t.Fatalf("SessionService.Login with PAT-prefixed password = (%+v, %v), want PASSWORD principal", loginRes, err)
	}
	// Native login does not route through PAT verification even for a PAT-ID-shaped password.
	loginRes2, err := sessSvc.Login(ctx, app.LoginRequest{Username: "alice", Password: realPAT, RemoteAddr: "127.0.0.1:1234"})
	if err != nil || loginRes2 == nil || loginRes2.Principal.CredentialKind != domain.CredentialKindPassword {
		t.Fatalf("SessionService.Login with PAT-shaped password = (%+v, %v), want PASSWORD principal", loginRes2, err)
	}
}
