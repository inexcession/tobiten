package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/storage"
)

const (
	// DefaultKomgaRememberMeTTL is the default lifetime for komga-remember-me sessions.
	DefaultKomgaRememberMeTTL = 30 * 24 * time.Hour

	komgaSessionReuseMargin = 5 * time.Minute
	maxCachedKomgaSessions  = 256
)

type komgaSessionCacheKey struct {
	userID               string
	credentialID         string
	credentialHashDigest string
}

type cachedKomgaSession struct {
	sessionID string
	token     string
	expiresAt time.Time
	cachedAt  time.Time
}

// KomgaSessionOptions configures lifetimes, path scoping, and clock behavior for Komga sessions.
type KomgaSessionOptions struct {
	TTL              time.Duration
	RememberMeTTL    time.Duration
	LastUsedInterval time.Duration
	SubPath          string // escaped base-URL subpath (e.g. "/comics" or "")
	SubPathDecoded   string // decoded base-URL subpath (e.g. "/my comics" or "")
	PAT              *PATAuthenticator
	Now              func() time.Time
}

// KomgaSessionService creates and validates credential-bound Komga adapter sessions
// (SessionKindKomga and SessionKindKomgaRememberMe) capped by originating credential scopes
// and live user role permissions (ADR-0006 §3, KOMGA-ADAPTER §8).
type KomgaSessionService struct {
	creds            SessionCredentialStore
	sessions         storage.SessionRepository
	ttl              time.Duration
	rememberMeTTL    time.Duration
	lastUsedInterval time.Duration
	pat              *PATAuthenticator
	now              func() time.Time

	cacheMu sync.Mutex
	cache   map[komgaSessionCacheKey]cachedKomgaSession
}

var _ app.KomgaSessionService = (*KomgaSessionService)(nil)

// NewKomgaSessionService constructs a KomgaSessionService backed by creds and sessions.
func NewKomgaSessionService(
	creds SessionCredentialStore,
	sessions storage.SessionRepository,
	opts KomgaSessionOptions,
) (*KomgaSessionService, error) {
	if creds == nil {
		return nil, errors.New("credential store is required")
	}
	if sessions == nil {
		return nil, errors.New("session repository is required")
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultSessionTTL
	}
	rememberTTL := opts.RememberMeTTL
	if rememberTTL <= 0 {
		rememberTTL = DefaultKomgaRememberMeTTL
	}
	lastUsed := opts.LastUsedInterval
	if lastUsed == 0 {
		lastUsed = DefaultSessionLastUsedInterval
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &KomgaSessionService{
		creds:            creds,
		sessions:         sessions,
		ttl:              ttl,
		rememberMeTTL:    rememberTTL,
		lastUsedInterval: lastUsed,
		pat:              opts.PAT,
		now:              nowFn,
		cache:            make(map[komgaSessionCacheKey]cachedKomgaSession),
	}, nil
}

// CreateKomgaSession mints a persistent session bound to principal's originating credential
// (PASSWORD or PAT) and secret hash digest. Session scopes and permissions are strictly derived
// live from the originating credential and user roles on every request.
func (s *KomgaSessionService) CreateKomgaSession(ctx context.Context, principal *domain.Principal, rememberMe bool) (*app.KomgaSessionResult, error) {
	if s == nil {
		return nil, errors.New("komga session service is nil")
	}
	if principal == nil ||
		strings.TrimSpace(principal.User.ID) == "" ||
		strings.TrimSpace(principal.CredentialID) == "" ||
		strings.TrimSpace(principal.CredentialHashDigest) == "" {
		return nil, fmt.Errorf("%w: %w", app.ErrUnauthorized, ErrInvalidCredentials)
	}

	now := s.now().UTC()
	cred, err := s.creds.GetCredentialByID(ctx, principal.CredentialID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, fmt.Errorf("%w: %w", app.ErrUnauthorized, ErrInvalidCredentials)
		}
		return nil, fmt.Errorf("loading originating credential: %w", err)
	}
	if cred.UserID != principal.User.ID ||
		cred.IsRevoked() ||
		cred.IsExpired(now) ||
		!cred.Kind.IsValid() ||
		!domain.MatchesCredentialSecretDigest(cred.Kind, cred.SecretHash, principal.CredentialHashDigest) {
		return nil, fmt.Errorf("%w: %w", app.ErrUnauthorized, ErrInvalidCredentials)
	}

	sessionID, err := domain.NewID()
	if err != nil {
		return nil, fmt.Errorf("generating komga session id: %w", err)
	}
	token, err := generateOpaqueToken()
	if err != nil {
		return nil, fmt.Errorf("generating komga session token: %w", err)
	}
	// Komga uses Origin/Fetch Metadata rather than SPA CSRF headers; store a random unused hash
	// to satisfy the shared sessions schema constraint.
	unusedCSRF, err := generateOpaqueToken()
	if err != nil {
		return nil, fmt.Errorf("generating komga session csrf placeholder: %w", err)
	}

	kind := domain.SessionKindKomga
	lifetime := s.ttl
	if rememberMe {
		kind = domain.SessionKindKomgaRememberMe
		lifetime = s.rememberMeTTL
	}
	expiresAt := now.Add(lifetime)
	lastUsed := now
	sess := &domain.Session{
		ID:                   sessionID,
		UserID:               principal.User.ID,
		CredentialID:         cred.ID,
		Kind:                 kind,
		TokenHash:            HashOpaqueToken(token),
		CSRFTokenHash:        HashOpaqueToken(unusedCSRF),
		CredentialHashDigest: principal.CredentialHashDigest,
		CreatedAt:            now,
		LastUsedAt:           &lastUsed,
		ExpiresAt:            expiresAt,
	}
	if err := s.sessions.CreateSession(ctx, sess); err != nil {
		if errors.Is(err, storage.ErrCredentialChanged) || errors.Is(err, storage.ErrNotFound) {
			return nil, fmt.Errorf("%w: %w", app.ErrUnauthorized, ErrInvalidCredentials)
		}
		return nil, fmt.Errorf("persisting komga session: %w", err)
	}

	if !rememberMe {
		s.putCachedSession(komgaSessionCacheKey{
			userID:               principal.User.ID,
			credentialID:         cred.ID,
			credentialHashDigest: principal.CredentialHashDigest,
		}, cachedKomgaSession{
			sessionID: sessionID,
			token:     token,
			expiresAt: expiresAt,
			cachedAt:  now,
		})
	}

	return &app.KomgaSessionResult{
		Token:     token,
		ExpiresAt: expiresAt,
	}, nil
}

// EnsureKomgaSession returns an active non-remember-me Komga session for the freshly verified
// principal, reusing existingToken (when it belongs to the exact same user, credential, and
// secret digest) or a bounded in-memory cached session (verified live against the session store)
// so routine Basic-authenticated requests do not create unbounded session rows.
func (s *KomgaSessionService) EnsureKomgaSession(ctx context.Context, principal *domain.Principal, existingToken string) (*app.KomgaSessionResult, error) {
	if s == nil {
		return nil, errors.New("komga session service is nil")
	}
	if principal == nil ||
		strings.TrimSpace(principal.User.ID) == "" ||
		strings.TrimSpace(principal.CredentialID) == "" ||
		strings.TrimSpace(principal.CredentialHashDigest) == "" {
		return nil, fmt.Errorf("%w: %w", app.ErrUnauthorized, ErrInvalidCredentials)
	}

	now := s.now().UTC()
	key := komgaSessionCacheKey{
		userID:               principal.User.ID,
		credentialID:         principal.CredentialID,
		credentialHashDigest: principal.CredentialHashDigest,
	}

	if existingToken != "" && !hasControlOrSpace(existingToken) {
		sess, err := s.sessions.GetSessionByTokenHash(ctx, HashOpaqueToken(existingToken))
		if err == nil && s.isReusableSession(sess, key, now) {
			s.putCachedSession(key, cachedKomgaSession{
				sessionID: sess.ID,
				token:     existingToken,
				expiresAt: sess.ExpiresAt,
				cachedAt:  now,
			})
			return &app.KomgaSessionResult{
				Token:     existingToken,
				ExpiresAt: sess.ExpiresAt,
			}, nil
		}
	}

	if cached, ok := s.getCachedSession(key, now); ok {
		sess, err := s.sessions.GetSessionByID(ctx, cached.sessionID)
		if err == nil && s.isReusableSession(sess, key, now) && sess.TokenHash == HashOpaqueToken(cached.token) {
			return &app.KomgaSessionResult{
				Token:     cached.token,
				ExpiresAt: sess.ExpiresAt,
			}, nil
		}
		s.deleteCachedSession(key, cached.sessionID)
	}

	return s.CreateKomgaSession(ctx, principal, false)
}

func (s *KomgaSessionService) isReusableSession(sess *domain.Session, key komgaSessionCacheKey, now time.Time) bool {
	if sess == nil || sess.Kind != domain.SessionKindKomga || sess.IsRevoked() || sess.IsExpired(now) {
		return false
	}
	if sess.UserID != key.userID || sess.CredentialID != key.credentialID || sess.CredentialHashDigest != key.credentialHashDigest {
		return false
	}
	// Require sufficient remaining TTL so routine requests never hand back an about-to-expire cookie.
	margin := min(komgaSessionReuseMargin, s.ttl/2)
	return sess.ExpiresAt.Sub(now) > margin
}

func (s *KomgaSessionService) getCachedSession(key komgaSessionCacheKey, now time.Time) (cachedKomgaSession, bool) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	entry, ok := s.cache[key]
	if !ok {
		return cachedKomgaSession{}, false
	}
	margin := min(komgaSessionReuseMargin, s.ttl/2)
	if entry.expiresAt.Sub(now) <= margin {
		delete(s.cache, key)
		return cachedKomgaSession{}, false
	}
	return entry, true
}

func (s *KomgaSessionService) putCachedSession(key komgaSessionCacheKey, entry cachedKomgaSession) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	if s.cache == nil {
		s.cache = make(map[komgaSessionCacheKey]cachedKomgaSession)
	}
	if _, exists := s.cache[key]; !exists && len(s.cache) >= maxCachedKomgaSessions {
		now := entry.cachedAt
		for k, v := range s.cache {
			if !now.Before(v.expiresAt) {
				delete(s.cache, k)
			}
		}
		if len(s.cache) >= maxCachedKomgaSessions {
			var oldestKey komgaSessionCacheKey
			var oldestTime time.Time
			first := true
			for k, v := range s.cache {
				if first || v.cachedAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = v.cachedAt
					first = false
				}
			}
			if !first {
				delete(s.cache, oldestKey)
			}
		}
	}
	s.cache[key] = entry
}

func (s *KomgaSessionService) deleteCachedSession(key komgaSessionCacheKey, sessionID string) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	if entry, ok := s.cache[key]; ok && entry.sessionID == sessionID {
		delete(s.cache, key)
	}
}

// AuthenticateKomgaSession verifies an opaque Komga session token (or remember-me token when
// allowRememberMe is true) and resolves a live Principal capped by the originating credential's
// scopes and the user's current roles.
func (s *KomgaSessionService) AuthenticateKomgaSession(ctx context.Context, token string, allowRememberMe bool) (*domain.Principal, error) {
	if s == nil || token == "" || hasControlOrSpace(token) {
		return nil, ErrInvalidCredentials
	}

	now := s.now().UTC()
	session, err := s.sessions.GetSessionByTokenHash(ctx, HashOpaqueToken(token))
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, ErrInvalidCredentials
		}
		return nil, fmt.Errorf("looking up komga session: %w", err)
	}
	kindOK := session.Kind == domain.SessionKindKomga || (allowRememberMe && session.Kind == domain.SessionKindKomgaRememberMe)
	if !kindOK || session.IsRevoked() || session.IsExpired(now) {
		return nil, ErrInvalidCredentials
	}

	cred, err := s.creds.GetCredentialByID(ctx, session.CredentialID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, ErrInvalidCredentials
		}
		return nil, fmt.Errorf("looking up komga session credential: %w", err)
	}
	if cred.UserID != session.UserID || cred.IsRevoked() || cred.IsExpired(now) || !matchesCredentialDigest(cred, session.CredentialHashDigest) {
		return nil, ErrInvalidCredentials
	}

	user, err := s.creds.GetUserByID(ctx, cred.UserID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, ErrInvalidCredentials
		}
		return nil, fmt.Errorf("looking up komga session user: %w", err)
	}

	roles, err := s.creds.ListUserRoles(ctx, user.ID)
	if err != nil {
		return nil, fmt.Errorf("listing komga session user roles: %w", err)
	}

	if s.lastUsedInterval < 0 || session.LastUsedAt == nil || now.Sub(*session.LastUsedAt) >= s.lastUsedInterval {
		if err := s.sessions.UpdateSessionLastUsed(ctx, session.ID, now); err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				return nil, ErrInvalidCredentials
			}
			return nil, fmt.Errorf("updating komga session last_used_at: %w", err)
		}
	}

	principal := domain.NewPrincipal(*user, roles, cred.Kind, cred.ID, cred.Scopes)
	principal.SessionID = session.ID
	principal.CredentialHashDigest = session.CredentialHashDigest
	return principal, nil
}

func (s *KomgaSessionService) isKomgaRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	mod, ok := module.ResolvedModuleFromContext(r.Context())
	return ok && mod == "komga"
}

// CookieAuthenticator returns a CredentialTierCookie authenticator that accepts
// KOMGA-SESSION and komga-remember-me cookies strictly under /komga/* (KOMGA-ADAPTER §8).
func (s *KomgaSessionService) CookieAuthenticator() module.TieredAuthenticator {
	return &komgaCookieAuthenticator{svc: s}
}

// TokenAuthenticator returns a CredentialTierExplicit authenticator that accepts
// X-Auth-Token headers carrying a Komga session token (or PAT when configured).
func (s *KomgaSessionService) TokenAuthenticator() module.TieredAuthenticator {
	return &komgaTokenAuthenticator{svc: s}
}

type komgaCookieAuthenticator struct {
	svc *KomgaSessionService
}

func (a *komgaCookieAuthenticator) Name() string                { return "komga-session-cookie" }
func (a *komgaCookieAuthenticator) Tier() module.CredentialTier { return module.CredentialTierCookie }

func (a *komgaCookieAuthenticator) Authenticate(r *http.Request) (module.AuthResult, error) {
	if !a.svc.isKomgaRequest(r) {
		return module.AuthPass(), nil
	}

	sessCount := countCookiesNamed(r, app.KomgaSessionCookieName)
	remCount := countCookiesNamed(r, app.KomgaRememberMeCookieName)
	if sessCount == 0 && remCount == 0 {
		return module.AuthPass(), nil
	}

	// Prefer KOMGA-SESSION when present; never silently fall back from an invalid session cookie.
	if sessCount > 0 {
		if sessCount > 1 {
			return module.AuthResult{Handled: true}, ErrInvalidCredentials
		}
		cookie, err := r.Cookie(app.KomgaSessionCookieName)
		if err != nil || cookie == nil || cookie.Value == "" || hasControlOrSpace(cookie.Value) {
			return module.AuthResult{Handled: true}, ErrInvalidCredentials
		}
		p, err := a.svc.AuthenticateKomgaSession(r.Context(), cookie.Value, false)
		if err != nil {
			return module.AuthResult{Handled: true}, err
		}
		return module.AuthSuccess(p), nil
	}

	if remCount > 1 {
		return module.AuthResult{Handled: true}, ErrInvalidCredentials
	}
	cookie, err := r.Cookie(app.KomgaRememberMeCookieName)
	if err != nil || cookie == nil || cookie.Value == "" || hasControlOrSpace(cookie.Value) {
		return module.AuthResult{Handled: true}, ErrInvalidCredentials
	}
	p, err := a.svc.AuthenticateKomgaSession(r.Context(), cookie.Value, true)
	if err != nil {
		return module.AuthResult{Handled: true}, err
	}
	return module.AuthSuccess(p), nil
}

type komgaTokenAuthenticator struct {
	svc *KomgaSessionService
}

func (a *komgaTokenAuthenticator) Name() string                { return "komga-x-auth-token" }
func (a *komgaTokenAuthenticator) Tier() module.CredentialTier { return module.CredentialTierExplicit }

func (a *komgaTokenAuthenticator) Authenticate(r *http.Request) (module.AuthResult, error) {
	vals := r.Header.Values("X-Auth-Token")
	if len(vals) == 0 {
		return module.AuthPass(), nil
	}
	if !a.svc.isKomgaRequest(r) {
		return module.AuthPass(), nil
	}
	token := strings.TrimSpace(vals[0])
	if token == "" || hasControlOrSpace(token) {
		return module.AuthResult{Handled: true}, ErrInvalidCredentials
	}
	if a.svc.pat != nil && strings.HasPrefix(token, PATPrefix) {
		p, err := a.svc.pat.AuthenticatePAT(r.Context(), token, extractClientIP(r.RemoteAddr))
		if err != nil {
			return module.AuthResult{Handled: true}, err
		}
		return module.AuthSuccess(p), nil
	}
	p, err := a.svc.AuthenticateKomgaSession(r.Context(), token, true)
	if err != nil {
		return module.AuthResult{Handled: true}, err
	}
	return module.AuthSuccess(p), nil
}
