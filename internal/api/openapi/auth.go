package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
)

const (
	// maxPublicAuthBodyBytes caps total JSON wire bytes for unauthenticated login and setup requests.
	maxPublicAuthBodyBytes = 16 << 10
	// defaultPublicAuthBodyReadTimeout bounds the absolute body-read duration on public auth routes.
	defaultPublicAuthBodyReadTimeout = 10 * time.Second
)

// publicAuthBodyReadTimeoutNanos allows package tests to inject a shorter body-read deadline.
var publicAuthBodyReadTimeoutNanos atomic.Int64

func publicAuthBodyReadTimeout() time.Duration {
	if ns := publicAuthBodyReadTimeoutNanos.Load(); ns > 0 {
		return time.Duration(ns)
	}
	return defaultPublicAuthBodyReadTimeout
}

// innermostResponseWriter unwraps middleware wrappers so http.MaxBytesReader
// receives the underlying *net/http.response and can call its unexported
// requestTooLarge hook on overflow.
func innermostResponseWriter(w http.ResponseWriter) http.ResponseWriter {
	type unwrapper interface {
		Unwrap() http.ResponseWriter
	}
	cur := w
	for range 16 {
		u, ok := cur.(unwrapper)
		if !ok {
			return cur
		}
		next := u.Unwrap()
		if next == nil {
			return cur
		}
		cur = next
	}
	return cur
}

func isReadTimeoutError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func abortPublicAuthBody(w http.ResponseWriter, rc *http.ResponseController, body io.ReadCloser) {
	w.Header().Set("Connection", "close")
	if rc != nil {
		// Expire the read deadline so net/http's finishRequest body close cannot block or drain indefinitely.
		_ = ignoreUnsupportedErr(rc.SetReadDeadline(time.Unix(1, 0)))
	}
	if body != nil {
		_ = body.Close()
	}
}

func decodePublicAuthJSONBody(w http.ResponseWriter, r *http.Request, dst any) (status int, msg string, ok bool) {
	body := r.Body
	if body == nil {
		body = http.NoBody
	}
	rc := http.NewResponseController(w)
	deadline := time.Now().Add(publicAuthBodyReadTimeout())
	if err := ignoreUnsupportedErr(rc.SetReadDeadline(deadline)); err != nil {
		abortPublicAuthBody(w, rc, body)
		if isReadTimeoutError(err) {
			return http.StatusRequestTimeout, "request body read timeout", false
		}
		return http.StatusBadRequest, "invalid request body", false
	}

	limited := http.MaxBytesReader(innermostResponseWriter(w), body, maxPublicAuthBodyBytes)
	raw, err := io.ReadAll(limited)
	if err != nil {
		abortPublicAuthBody(w, rc, body)
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return http.StatusRequestEntityTooLarge, "request body too large", false
		}
		if isReadTimeoutError(err) {
			return http.StatusRequestTimeout, "request body read timeout", false
		}
		return http.StatusBadRequest, "invalid request body", false
	}

	if err := ignoreUnsupportedErr(rc.SetReadDeadline(time.Time{})); err != nil {
		// Do not return a connection to the keep-alive pool with a stale deadline.
		w.Header().Set("Connection", "close")
	}

	if !utf8.Valid(raw) {
		return http.StatusBadRequest, "invalid request body", false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(dst); err != nil {
		return http.StatusBadRequest, "invalid request body", false
	}
	if _, err := dec.Token(); err != io.EOF {
		return http.StatusBadRequest, "invalid request body", false
	}
	return 0, "", true
}

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type loginResponse struct {
	User      domainUserResponse `json:"user"`
	CSRFToken string             `json:"csrf_token,omitempty"`
}

type domainUserResponse struct {
	ID       string `json:"id"`
	Username string `json:"username"`
}

type setupResponse struct {
	User    domainUserResponse `json:"user"`
	Message string             `json:"message"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}

func (m *Module) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	if m.services == nil || (m.services.Session == nil && m.services.Admin == nil) {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return
	}

	var req loginRequest
	if status, msg, ok := decodePublicAuthJSONBody(w, r, &req); !ok {
		writeError(w, status, msg)
		return
	}

	req.Username = strings.TrimSpace(req.Username)
	if req.Username == "" || req.Password == "" {
		writeError(w, http.StatusBadRequest, "username and password are required")
		return
	}

	if m.services.Session != nil {
		res, err := m.services.Session.Login(r.Context(), app.LoginRequest{
			Username:   req.Username,
			Password:   req.Password,
			RemoteAddr: r.RemoteAddr,
		})
		if err != nil {
			switch {
			case errors.Is(err, app.ErrTooManyRequests):
				writeError(w, http.StatusTooManyRequests, "too many authentication attempts")
			case errors.Is(err, app.ErrServiceBusy):
				writeError(w, http.StatusServiceUnavailable, "authentication service busy")
			case errors.Is(err, app.ErrUnauthorized):
				writeError(w, http.StatusUnauthorized, "invalid username or password")
			default:
				writeError(w, http.StatusInternalServerError, "authentication error")
			}
			return
		}
		if res == nil || res.Principal == nil || res.SessionToken == "" || res.CSRFToken == "" {
			writeError(w, http.StatusInternalServerError, "authentication error")
			return
		}

		cookiePath := "/"
		secure := false
		if resolver := middleware.OriginResolverFromContext(r.Context()); resolver != nil {
			cookiePath = resolver.NativeCookiePath()
			secure = resolver.IsHTTPS()
		}
		maxAge := max(int(time.Until(res.ExpiresAt).Seconds()), 1)

		http.SetCookie(w, &http.Cookie{
			Name:     app.NativeSessionCookieName,
			Value:    res.SessionToken,
			Path:     cookiePath,
			Expires:  res.ExpiresAt,
			MaxAge:   maxAge,
			HttpOnly: true,
			Secure:   secure,
			SameSite: http.SameSiteLaxMode,
		})
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-CSRF-Token", res.CSRFToken)

		writeJSON(w, http.StatusOK, loginResponse{
			User: domainUserResponse{
				ID:       res.Principal.User.ID,
				Username: res.Principal.User.Username,
			},
			CSRFToken: res.CSRFToken,
		})
		return
	}

	principal, err := m.services.Admin.AuthenticateUser(r.Context(), req.Username, req.Password)
	if err != nil {
		if errors.Is(err, app.ErrUnauthorized) {
			writeError(w, http.StatusUnauthorized, "invalid username or password")
			return
		}
		writeError(w, http.StatusUnauthorized, "authentication failed")
		return
	}

	writeJSON(w, http.StatusOK, loginResponse{
		User: domainUserResponse{
			ID:       principal.User.ID,
			Username: principal.User.Username,
		},
	})
}

func (m *Module) handleSetup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	service := m.setupService()
	if service == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return
	}

	// Check if setup is already sealed (permanent seal: users > 0, ADR-0014 §1)
	sealed, err := service.IsSetupSealed(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to check setup status")
		return
	}
	if sealed {
		writeError(w, http.StatusForbidden, "first-run setup is permanently sealed")
		return
	}

	var req app.SetupAdminRequest
	if status, msg, ok := decodePublicAuthJSONBody(w, r, &req); !ok {
		writeError(w, status, msg)
		return
	}

	req.Username = strings.TrimSpace(req.Username)
	if req.Username == "" || req.Password == "" {
		writeError(w, http.StatusBadRequest, "username and password are required")
		return
	}

	user, err := service.SetupInitialAdmin(r.Context(), req)
	if err != nil {
		if errors.Is(err, app.ErrSetupSealed) {
			writeError(w, http.StatusForbidden, "first-run setup is permanently sealed")
			return
		}
		if errors.Is(err, app.ErrInvalidInput) {
			writeError(w, http.StatusBadRequest, "invalid setup parameters")
			return
		}
		if errors.Is(err, app.ErrUnauthorized) {
			writeError(w, http.StatusUnauthorized, "invalid setup token")
			return
		}
		writeError(w, http.StatusInternalServerError, "setup failed")
		return
	}

	writeJSON(w, http.StatusCreated, setupResponse{
		User: domainUserResponse{
			ID:       user.ID,
			Username: user.Username,
		},
		Message: "initial admin created",
	})
}

// Existing AdminService implementations include setup; composition can wire bootstrap
// independently while account authentication and management remain unavailable.
func (m *Module) setupService() app.SetupService {
	if m.services == nil {
		return nil
	}
	if m.services.Setup != nil {
		return m.services.Setup
	}
	return m.services.Admin
}
