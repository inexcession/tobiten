package openapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

type spySessionService struct {
	mu       sync.Mutex
	calls    int
	requests []app.LoginRequest
	fn       func(context.Context, app.LoginRequest) (*app.LoginResult, error)
}

func (s *spySessionService) Login(ctx context.Context, req app.LoginRequest) (*app.LoginResult, error) {
	s.mu.Lock()
	s.calls++
	s.requests = append(s.requests, req)
	fn := s.fn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &app.LoginResult{
		Principal: &domain.Principal{
			User: domain.User{ID: "u-1", Username: req.Username},
		},
		SessionToken: "tok-123",
		CSRFToken:    "csrf-123",
		ExpiresAt:    time.Now().Add(time.Hour),
	}, nil
}

func (s *spySessionService) snapshot() (int, []app.LoginRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]app.LoginRequest, len(s.requests))
	copy(cp, s.requests)
	return s.calls, cp
}

type spySetupService struct {
	mu          sync.Mutex
	sealed      bool
	sealErr     error
	sealedCalls int
	createCalls int
	requests    []app.SetupAdminRequest
}

func (s *spySetupService) IsSetupSealed(context.Context) (bool, error) {
	s.mu.Lock()
	s.sealedCalls++
	sealed := s.sealed
	sealErr := s.sealErr
	s.mu.Unlock()
	return sealed, sealErr
}

func (s *spySetupService) SetupInitialAdmin(_ context.Context, req app.SetupAdminRequest) (*domain.User, error) {
	s.mu.Lock()
	s.createCalls++
	s.requests = append(s.requests, req)
	s.mu.Unlock()
	return &domain.User{ID: "u-admin", Username: req.Username}, nil
}

func (s *spySetupService) snapshot() (sealedCalls, createCalls int, reqs []app.SetupAdminRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]app.SetupAdminRequest, len(s.requests))
	copy(cp, s.requests)
	return s.sealedCalls, s.createCalls, cp
}

type spyAdminAuth struct {
	app.AdminService
	calls atomic.Int64
}

func (s *spyAdminAuth) AuthenticateUser(_ context.Context, username, _ string) (*domain.Principal, error) {
	s.calls.Add(1)
	return &domain.Principal{User: domain.User{ID: "u-legacy", Username: username}}, nil
}

type passthroughWriter struct {
	http.ResponseWriter
}

func (w *passthroughWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func setTestAuthBodyTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	prev := publicAuthBodyReadTimeoutNanos.Swap(int64(d))
	t.Cleanup(func() {
		publicAuthBodyReadTimeoutNanos.Store(prev)
	})
}

func startPublicAuthTCPServer(t *testing.T, services *app.Services) string {
	t.Helper()
	mod := NewModule(services)
	mux := http.NewServeMux()
	for _, mount := range mod.RouteMounts() {
		mux.Handle(mount.Prefix, mount.Handler)
		mux.Handle(mount.Prefix+"/", mount.Handler)
	}
	reg := module.NewRegistry()
	if err := reg.Register(mod); err != nil {
		t.Fatalf("register module: %v", err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := middleware.RequestLogger(logger)(
		middleware.Auth(middleware.AuthOptions{
			Registry: reg,
			Logger:   logger,
		})(mux),
	)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = ln.Close()
	})
	return ln.Addr().String()
}

func encodeChunked(chunks ...string) string {
	var b strings.Builder
	for _, c := range chunks {
		if len(c) == 0 {
			continue
		}
		fmt.Fprintf(&b, "%x\r\n%s\r\n", len(c), c)
	}
	b.WriteString("0\r\n\r\n")
	return b.String()
}

func readRawHTTPResponse(t *testing.T, conn net.Conn, br *bufio.Reader, timeout time.Duration) (*http.Response, string) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll response body: %v", err)
	}
	return resp, string(body)
}

func buildLoginJSON(password string, padSpaces int) string {
	raw, _ := json.Marshal(map[string]string{
		"username": "alice",
		"password": password,
	})
	return string(raw) + strings.Repeat(" ", padSpaces)
}

func buildSetupJSON(password string, padSpaces int) string {
	raw, _ := json.Marshal(map[string]string{
		"setup_token": "tok",
		"username":    "alice",
		"password":    password,
	})
	return string(raw) + strings.Repeat(" ", padSpaces)
}

func expectConnClosed(t *testing.T, conn net.Conn, br *bufio.Reader) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 1)
	n, err := br.Read(buf)
	if n != 0 || err == nil {
		t.Fatalf("expected closed connection, got n=%d err=%v", n, err)
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("expected immediate connection close, got timeout: %v", err)
	}
}

func TestPublicAuthBodyLimits_TCPValidationAndBoundaries(t *testing.T) {
	setTestAuthBodyTimeout(t, 2*time.Second)

	loginPrefix := `{"username":"alice","password":"`
	loginSuffix := `"}`
	exactLoginPwdLen := maxPublicAuthBodyBytes - len(loginPrefix) - len(loginSuffix)
	exactLoginBody := buildLoginJSON(strings.Repeat("p", exactLoginPwdLen), 0)
	if len(exactLoginBody) != maxPublicAuthBodyBytes {
		t.Fatalf("exactLoginBody len=%d want=%d", len(exactLoginBody), maxPublicAuthBodyBytes)
	}

	setupPrefix := `{"password":"`
	setupMid := `","setup_token":"tok","username":"alice"}`
	exactSetupPwdLen := maxPublicAuthBodyBytes - len(setupPrefix) - len(setupMid)
	exactSetupBody := buildSetupJSON(strings.Repeat("s", exactSetupPwdLen), 0)
	if len(exactSetupBody) != maxPublicAuthBodyBytes {
		t.Fatalf("exactSetupBody len=%d want=%d", len(exactSetupBody), maxPublicAuthBodyBytes)
	}

	smallLogin := buildLoginJSON("pw", 0)
	smallSetup := buildSetupJSON("pw", 0)

	routes := []struct {
		name           string
		path           string
		okStatus       int
		exactBody      string
		exactPwdLen    int
		overBody       string
		exactTrimPad   string
		overTrimPad    string
		validSmall     string
		trailingObj    string
		trailingNull   string
		trailingJunk   string
		invalidUTF8    string
		whitespaceOnly string
		missingCreds   string
	}{
		{
			name:           "login",
			path:           "/api/v1/auth/login",
			okStatus:       http.StatusOK,
			exactBody:      exactLoginBody,
			exactPwdLen:    exactLoginPwdLen,
			overBody:       buildLoginJSON(strings.Repeat("p", exactLoginPwdLen+1), 0),
			exactTrimPad:   buildLoginJSON("pw", maxPublicAuthBodyBytes-len(smallLogin)),
			overTrimPad:    buildLoginJSON("pw", maxPublicAuthBodyBytes-len(smallLogin)+1),
			validSmall:     smallLogin,
			trailingObj:    smallLogin + `{}`,
			trailingNull:   smallLogin + ` null`,
			trailingJunk:   smallLogin + ` garbage`,
			invalidUTF8:    `{"username":"alice","password":"` + string([]byte{0xff}) + `"}`,
			whitespaceOnly: "   \r\n\t ",
			missingCreds:   `{"username":"   ","password":"pw"}`,
		},
		{
			name:           "setup",
			path:           "/api/v1/auth/setup",
			okStatus:       http.StatusCreated,
			exactBody:      exactSetupBody,
			exactPwdLen:    exactSetupPwdLen,
			overBody:       buildSetupJSON(strings.Repeat("s", exactSetupPwdLen+1), 0),
			exactTrimPad:   buildSetupJSON("pw", maxPublicAuthBodyBytes-len(smallSetup)),
			overTrimPad:    buildSetupJSON("pw", maxPublicAuthBodyBytes-len(smallSetup)+1),
			validSmall:     smallSetup,
			trailingObj:    smallSetup + `{}`,
			trailingNull:   smallSetup + ` null`,
			trailingJunk:   smallSetup + ` garbage`,
			invalidUTF8:    `{"setup_token":"tok","username":"alice","password":"` + string([]byte{0xff}) + `"}`,
			whitespaceOnly: "   \r\n\t ",
			missingCreds:   `{"setup_token":"tok","username":"   ","password":"pw"}`,
		},
	}

	for _, rt := range routes {
		t.Run(rt.name, func(t *testing.T) {
			sessionSpy := &spySessionService{}
			setupSpy := &spySetupService{}
			addr := startPublicAuthTCPServer(t, &app.Services{Session: sessionSpy, Setup: setupSpy})

			serviceCalls := func() int {
				if rt.name == "login" {
					n, _ := sessionSpy.snapshot()
					return n
				}
				_, n, _ := setupSpy.snapshot()
				return n
			}

			sendRaw := func(rawReq string) (*http.Response, string, net.Conn, *bufio.Reader) {
				t.Helper()
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				if _, err := io.WriteString(conn, rawReq); err != nil {
					_ = conn.Close()
					t.Fatalf("write request: %v", err)
				}
				br := bufio.NewReader(conn)
				resp, body := readRawHTTPResponse(t, conn, br, 2*time.Second)
				return resp, body, conn, br
			}

			// Rejected cases: zero service calls.
			rejectedCases := []struct {
				name       string
				rawReq     string
				wantStatus int
				wantClose  bool
			}{
				{
					name:       "one over cap by password",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.overBody), rt.overBody),
					wantStatus: http.StatusRequestEntityTooLarge,
					wantClose:  true,
				},
				{
					name:       "one over cap by trailing whitespace",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.overTrimPad), rt.overTrimPad),
					wantStatus: http.StatusRequestEntityTooLarge,
					wantClose:  true,
				},
				{
					name:       "chunked one over cap",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n%s", rt.path, encodeChunked(rt.overBody[:8000], rt.overBody[8000:])),
					wantStatus: http.StatusRequestEntityTooLarge,
					wantClose:  true,
				},
				{
					name:       "HTTP/1.0 absent length treated as empty body",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.0\r\nHost: x\r\nContent-Type: application/json\r\n\r\n%s", rt.path, rt.overBody),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "absent length empty HTTP/1.1",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\r\n", rt.path),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "whitespace only",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.whitespaceOnly), rt.whitespaceOnly),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "malformed json",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 5\r\n\r\n{bad}", rt.path),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "top-level null",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 4\r\n\r\nnull", rt.path),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "trailing second object",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.trailingObj), rt.trailingObj),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "trailing null value",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.trailingNull), rt.trailingNull),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "trailing non-whitespace",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.trailingJunk), rt.trailingJunk),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "invalid utf8",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.invalidUTF8), rt.invalidUTF8),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "missing required credentials after trim",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.missingCreds), rt.missingCreds),
					wantStatus: http.StatusBadRequest,
				},
				{
					name:       "lying smaller content length truncates json",
					rawReq:     fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n%s", rt.path, rt.validSmall),
					wantStatus: http.StatusBadRequest,
				},
			}

			for _, tc := range rejectedCases {
				t.Run(tc.name, func(t *testing.T) {
					before := serviceCalls()
					resp, body, conn, br := sendRaw(tc.rawReq)
					defer func() { _ = conn.Close() }()
					if resp.StatusCode != tc.wantStatus {
						t.Fatalf("status=%d want=%d body=%s", resp.StatusCode, tc.wantStatus, body)
					}
					if serviceCalls() != before {
						t.Fatalf("rejected body invoked application service (%d -> %d)", before, serviceCalls())
					}
					if tc.wantClose {
						if !resp.Close {
							t.Fatalf("expected Connection: close (resp.Close=false, Connection=%q)", resp.Header.Get("Connection"))
						}
						expectConnClosed(t, conn, br)
					}
				})
			}

			// Exact cap by password (no smaller hidden credential limit).
			t.Run("exact cap by password succeeds", func(t *testing.T) {
				resp, body, conn, _ := sendRaw(fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.exactBody), rt.exactBody))
				defer func() { _ = conn.Close() }()
				if resp.StatusCode != rt.okStatus {
					t.Fatalf("status=%d want=%d body=%s", resp.StatusCode, rt.okStatus, body)
				}
				if rt.name == "login" {
					_, reqs := sessionSpy.snapshot()
					if got := len(reqs[len(reqs)-1].Password); got != rt.exactPwdLen {
						t.Fatalf("delivered password len=%d want=%d", got, rt.exactPwdLen)
					}
				} else {
					_, _, reqs := setupSpy.snapshot()
					if got := len(reqs[len(reqs)-1].Password); got != rt.exactPwdLen {
						t.Fatalf("delivered password len=%d want=%d", got, rt.exactPwdLen)
					}
				}
			})

			// Exact cap by trailing whitespace.
			t.Run("exact cap by trailing whitespace succeeds", func(t *testing.T) {
				resp, body, conn, _ := sendRaw(fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", rt.path, len(rt.exactTrimPad), rt.exactTrimPad))
				defer func() { _ = conn.Close() }()
				if resp.StatusCode != rt.okStatus {
					t.Fatalf("status=%d want=%d body=%s", resp.StatusCode, rt.okStatus, body)
				}
			})

			// Chunked exact cap succeeds.
			t.Run("chunked exact cap succeeds", func(t *testing.T) {
				chunked := encodeChunked(rt.exactBody[:4096], rt.exactBody[4096:12000], rt.exactBody[12000:])
				resp, body, conn, _ := sendRaw(fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n%s", rt.path, chunked))
				defer func() { _ = conn.Close() }()
				if resp.StatusCode != rt.okStatus {
					t.Fatalf("status=%d want=%d body=%s", resp.StatusCode, rt.okStatus, body)
				}
			})

			// Oversized stalled chunked body aborts immediately without waiting for timeout.
			t.Run("chunked oversized then stalled returns 413 promptly", func(t *testing.T) {
				before := serviceCalls()
				start := time.Now()
				partialChunk := fmt.Sprintf("%x\r\n%s", maxPublicAuthBodyBytes+1, rt.overBody)
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				defer func() { _ = conn.Close() }()
				req := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n%s", rt.path, partialChunk)
				if _, err := io.WriteString(conn, req); err != nil {
					t.Fatalf("write: %v", err)
				}
				br := bufio.NewReader(conn)
				resp, body := readRawHTTPResponse(t, conn, br, 1*time.Second)
				elapsed := time.Since(start)
				if resp.StatusCode != http.StatusRequestEntityTooLarge {
					t.Fatalf("status=%d want=413 body=%s", resp.StatusCode, body)
				}
				if elapsed > 750*time.Millisecond {
					t.Fatalf("413 took too long (%v); body drain may have blocked", elapsed)
				}
				if serviceCalls() != before {
					t.Fatalf("service called for oversized chunked body")
				}
				expectConnClosed(t, conn, br)
			})
		})
	}
}

func TestPublicAuthBodyLimits_TCPDeadlinesAndKeepAlive(t *testing.T) {
	setTestAuthBodyTimeout(t, 180*time.Millisecond)

	for _, tc := range []struct {
		name     string
		path     string
		okStatus int
		payload  string
		partial  string
	}{
		{
			name:     "login",
			path:     "/api/v1/auth/login",
			okStatus: http.StatusOK,
			payload:  `{"username":"  alice  ","password":" secret "}`,
			partial:  `{"username":"alice","pass`,
		},
		{
			name:     "setup",
			path:     "/api/v1/auth/setup",
			okStatus: http.StatusCreated,
			payload:  `{"setup_token":"tok","username":"  alice  ","password":" secret "}`,
			partial:  `{"setup_token":"tok","pass`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessionSpy := &spySessionService{}
			setupSpy := &spySetupService{}
			addr := startPublicAuthTCPServer(t, &app.Services{Session: sessionSpy, Setup: setupSpy})

			// 1. Stalled reader with lying large Content-Length returns 408 promptly and closes connection.
			t.Run("stalled lying content-length returns 408", func(t *testing.T) {
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				defer func() { _ = conn.Close() }()
				req := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 1048576\r\n\r\n%s", tc.path, tc.partial)
				start := time.Now()
				if _, err := io.WriteString(conn, req); err != nil {
					t.Fatalf("write: %v", err)
				}
				br := bufio.NewReader(conn)
				resp, body := readRawHTTPResponse(t, conn, br, 2*time.Second)
				elapsed := time.Since(start)
				if resp.StatusCode != http.StatusRequestTimeout {
					t.Fatalf("status=%d want=408 body=%s", resp.StatusCode, body)
				}
				if elapsed < 120*time.Millisecond || elapsed > 1200*time.Millisecond {
					t.Fatalf("timeout elapsed=%v outside expected window", elapsed)
				}
				if !resp.Close {
					t.Fatalf("expected Connection: close (resp.Close=false, Connection=%q)", resp.Header.Get("Connection"))
				}
				expectConnClosed(t, conn, br)

				if n, _ := sessionSpy.snapshot(); n != 0 {
					t.Fatalf("session Login called %d times on timeout", n)
				}
				if _, n, _ := setupSpy.snapshot(); n != 0 {
					t.Fatalf("setup called %d times on timeout", n)
				}
			})

			// 2. Stalled chunked reader returns 408 and closes connection.
			t.Run("stalled chunked returns 408", func(t *testing.T) {
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				defer func() { _ = conn.Close() }()
				req := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n", tc.path, len(tc.partial), tc.partial)
				if _, err := io.WriteString(conn, req); err != nil {
					t.Fatalf("write: %v", err)
				}
				br := bufio.NewReader(conn)
				resp, body := readRawHTTPResponse(t, conn, br, 2*time.Second)
				if resp.StatusCode != http.StatusRequestTimeout {
					t.Fatalf("status=%d want=408 body=%s", resp.StatusCode, body)
				}
				expectConnClosed(t, conn, br)
			})

			// 3. Keep-alive reuse after valid request (idling past deadline proves deadline was cleared).
			t.Run("keepalive reuse and deadline clear", func(t *testing.T) {
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				defer func() { _ = conn.Close() }()
				br := bufio.NewReader(conn)

				send := func(body string) (*http.Response, string) {
					t.Helper()
					req := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", tc.path, len(body), body)
					if _, err := io.WriteString(conn, req); err != nil {
						t.Fatalf("write: %v", err)
					}
					return readRawHTTPResponse(t, conn, br, 2*time.Second)
				}

				r1, b1 := send(tc.payload)
				if r1.StatusCode != tc.okStatus {
					t.Fatalf("req1 status=%d want=%d body=%s", r1.StatusCode, tc.okStatus, b1)
				}

				// Verify username trimming and raw password preservation.
				if tc.name == "login" {
					_, reqs := sessionSpy.snapshot()
					if reqs[0].Username != "alice" || reqs[0].Password != " secret " {
						t.Fatalf("unexpected credentials: %+v", reqs[0])
					}
					if r1.Header.Get("Cache-Control") != "no-store" || r1.Header.Get("X-CSRF-Token") != "csrf-123" || !strings.Contains(r1.Header.Get("Set-Cookie"), app.NativeSessionCookieName+"=tok-123") {
						t.Fatalf("missing auth headers: %v", r1.Header)
					}
				} else {
					_, _, reqs := setupSpy.snapshot()
					if reqs[0].Username != "alice" || reqs[0].Password != " secret " {
						t.Fatalf("unexpected setup credentials: %+v", reqs[0])
					}
				}

				// Idle longer than the 180ms body deadline; connection must remain open because deadline was cleared.
				time.Sleep(260 * time.Millisecond)

				r2, b2 := send(`{invalid`)
				if r2.StatusCode != http.StatusBadRequest {
					t.Fatalf("req2 status=%d want=400 body=%s", r2.StatusCode, b2)
				}

				r3, b3 := send(tc.payload)
				if r3.StatusCode != tc.okStatus {
					t.Fatalf("req3 status=%d want=%d body=%s", r3.StatusCode, tc.okStatus, b3)
				}

				// Exact 16 KiB body must also hit EOF cleanly and retain keep-alive.
				exactBase := tc.payload
				exact16K := exactBase + strings.Repeat(" ", maxPublicAuthBodyBytes-len(exactBase))
				r4, b4 := send(exact16K)
				if r4.StatusCode != tc.okStatus || r4.Close {
					t.Fatalf("req4 exact-16KiB status=%d close=%v want=%d close=false body=%s", r4.StatusCode, r4.Close, tc.okStatus, b4)
				}

				// Empty body (http.NoBody on server) must return 400 and retain keep-alive.
				r5, b5 := send("")
				if r5.StatusCode != http.StatusBadRequest || r5.Close {
					t.Fatalf("req5 empty status=%d close=%v want=400 close=false body=%s", r5.StatusCode, r5.Close, b5)
				}

				// Follow-up valid request on the exact same TCP connection proves reuse survived.
				r6, b6 := send(tc.payload)
				if r6.StatusCode != tc.okStatus || r6.Close {
					t.Fatalf("req6 post-empty status=%d close=%v want=%d close=false body=%s", r6.StatusCode, r6.Close, tc.okStatus, b6)
				}
			})
		})
	}
}

func TestPublicAuthBodyLimits_SealedSetupBeforeDeadlineOrRead(t *testing.T) {
	setTestAuthBodyTimeout(t, 150*time.Millisecond)
	setupSpy := &spySetupService{sealed: true}
	addr := startPublicAuthTCPServer(t, &app.Services{Setup: setupSpy})

	for _, tc := range []struct {
		name      string
		headers   string
		partial   string
		wantClose bool
	}{
		{"huge content-length", "Content-Length: 1073741824\r\n", `{"partial":`, true},
		{"short content-length", "Content-Length: 100\r\n", `{"partial":`, true},
		{"chunked transfer", "Transfer-Encoding: chunked\r\n", "1\r\n{\r\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforeSealed, beforeCreate, _ := setupSpy.snapshot()
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer func() { _ = conn.Close() }()

			start := time.Now()
			_, err = fmt.Fprintf(conn, "POST /api/v1/auth/setup HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n%s\r\n%s", tc.headers, tc.partial)
			if err != nil {
				t.Fatalf("write: %v", err)
			}
			br := bufio.NewReader(conn)
			resp, body := readRawHTTPResponse(t, conn, br, 1*time.Second)
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("status=%d want=403 body=%s", resp.StatusCode, body)
			}
			if tc.wantClose && !resp.Close {
				t.Fatalf("expected Connection: close (resp.Close=false, Connection=%q)", resp.Header.Get("Connection"))
			}
			if time.Since(start) > 100*time.Millisecond {
				t.Fatalf("sealed setup delayed (%v); expected immediate 403 before body read", time.Since(start))
			}
			if tc.wantClose {
				expectConnClosed(t, conn, br)
			}
			sealedCalls, createCalls, _ := setupSpy.snapshot()
			if sealedCalls != beforeSealed+1 || createCalls != beforeCreate {
				t.Fatalf("sealedCalls=%d createCalls=%d want %d, %d", sealedCalls, createCalls, beforeSealed+1, beforeCreate)
			}
		})
	}
}

func TestPublicAuthDirectModuleEarlyRejectionsTCP(t *testing.T) {
	sealed := &spySetupService{sealed: true}
	sealFail := &spySetupService{sealErr: errors.New("db unavailable")}

	scenarios := []struct {
		name     string
		services *app.Services
		cases    []struct {
			name      string
			method    string
			path      string
			withAuth  bool
			wantState int
		}
	}{
		{
			name:     "sealed setup and direct router rejections",
			services: &app.Services{Setup: sealed},
			cases: []struct {
				name      string
				method    string
				path      string
				withAuth  bool
				wantState int
			}{
				{"sealed setup POST", http.MethodPost, "/api/v1/auth/setup", false, http.StatusForbidden},
				{"login GET 405", http.MethodGet, "/api/v1/auth/login", false, http.StatusMethodNotAllowed},
				{"setup GET 405", http.MethodGet, "/api/v1/auth/setup", false, http.StatusMethodNotAllowed},
				{"login PUT unauthenticated 401", http.MethodPut, "/api/v1/auth/login", false, http.StatusUnauthorized},
				{"setup DELETE authenticated 405", http.MethodDelete, "/api/v1/auth/setup", true, http.StatusMethodNotAllowed},
			},
		},
		{
			name:     "unavailable services",
			services: &app.Services{},
			cases: []struct {
				name      string
				method    string
				path      string
				withAuth  bool
				wantState int
			}{
				{"login unavailable POST", http.MethodPost, "/api/v1/auth/login", false, http.StatusServiceUnavailable},
				{"setup unavailable POST", http.MethodPost, "/api/v1/auth/setup", false, http.StatusServiceUnavailable},
			},
		},
		{
			name:     "seal status error",
			services: &app.Services{Setup: sealFail},
			cases: []struct {
				name      string
				method    string
				path      string
				withAuth  bool
				wantState int
			}{
				{"seal error POST", http.MethodPost, "/api/v1/auth/setup", false, http.StatusInternalServerError},
			},
		},
	}

	principal := domain.NewPrincipal(domain.User{ID: "u-1", Username: "reader"}, nil, domain.CredentialKindPassword, "c-1", nil)
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			modHandler := NewModule(sc.services).RouteMounts()[0].Handler
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			srv := &http.Server{
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("X-Test-Principal") == "1" {
						r = r.WithContext(domain.ContextWithPrincipal(r.Context(), principal))
					}
					modHandler.ServeHTTP(w, r)
				}),
				ReadHeaderTimeout: 5 * time.Second,
			}
			go func() { _ = srv.Serve(ln) }()
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = srv.Shutdown(ctx)
				_ = ln.Close()
			})

			for _, tc := range sc.cases {
				for _, framing := range []struct{ name, header, partial string }{
					{"short", "Content-Length: 100\r\n", `{"partial":`},
					{"chunked", "Transfer-Encoding: chunked\r\n", "1\r\n{\r\n"},
				} {
					t.Run(tc.name+"/"+framing.name, func(t *testing.T) {
						conn, err := net.Dial("tcp", ln.Addr().String())
						if err != nil {
							t.Fatalf("dial: %v", err)
						}
						defer func() { _ = conn.Close() }()
						extra := ""
						if tc.withAuth {
							extra = "X-Test-Principal: 1\r\n"
						}
						if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
							t.Fatalf("SetDeadline: %v", err)
						}
						if _, err := fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n%s%s\r\n%s", tc.method, tc.path, extra, framing.header, framing.partial); err != nil {
							t.Fatalf("write: %v", err)
						}
						br := bufio.NewReader(conn)
						resp, err := http.ReadResponse(br, &http.Request{Method: tc.method})
						if err != nil {
							t.Fatalf("ReadResponse: %v", err)
						}
						_, err = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						if err != nil || resp.StatusCode != tc.wantState || !resp.Close {
							t.Fatalf("status=%d close=%v err=%v want status=%d close=true", resp.StatusCode, resp.Close, err, tc.wantState)
						}
						expectConnClosed(t, conn, br)
					})
				}
			}
		})
	}
	if _, calls, _ := sealed.snapshot(); calls != 0 {
		t.Fatalf("sealed setup invoked SetupInitialAdmin %d times", calls)
	}
	if _, calls, _ := sealFail.snapshot(); calls != 0 {
		t.Fatalf("seal failure invoked SetupInitialAdmin %d times", calls)
	}
}

func TestPublicAuthBodyLimits_UnwrapAndErrorSemantics(t *testing.T) {
	t.Run("innermostResponseWriter unwraps nested wrappers", func(t *testing.T) {
		inner := httptest.NewRecorder()
		outer := &passthroughWriter{ResponseWriter: &passthroughWriter{ResponseWriter: inner}}
		if got := innermostResponseWriter(outer); got != inner {
			t.Fatalf("got %T, want innermost *httptest.ResponseRecorder", got)
		}
	})

	t.Run("login preserves existing error mappings", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			err    error
			status int
		}{
			{"rate limited", app.ErrTooManyRequests, http.StatusTooManyRequests},
			{"busy", app.ErrServiceBusy, http.StatusServiceUnavailable},
			{"unauthorized", app.ErrUnauthorized, http.StatusUnauthorized},
			{"internal", errors.New("boom"), http.StatusInternalServerError},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spy := &spySessionService{
					fn: func(context.Context, app.LoginRequest) (*app.LoginResult, error) {
						return nil, tc.err
					},
				}
				handler := NewModule(&app.Services{Session: spy}).RouteMounts()[0].Handler
				req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"username":"alice","password":"pw"}`))
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != tc.status {
					t.Fatalf("status=%d want=%d body=%s", rec.Code, tc.status, rec.Body.String())
				}
			})
		}
	})

	t.Run("admin fallback login still works", func(t *testing.T) {
		admin := &spyAdminAuth{}
		handler := NewModule(&app.Services{Admin: admin}).RouteMounts()[0].Handler
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"username":"  alice ","password":"pw"}`))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || admin.calls.Load() != 1 {
			t.Fatalf("status=%d calls=%d body=%s", rec.Code, admin.calls.Load(), rec.Body.String())
		}
	})

	t.Run("default read timeout is 10s", func(t *testing.T) {
		if got := publicAuthBodyReadTimeout(); got != 10*time.Second {
			t.Fatalf("default timeout=%v want 10s", got)
		}
		if maxPublicAuthBodyBytes != 16<<10 {
			t.Fatalf("maxPublicAuthBodyBytes=%s want 16384", strconv.Itoa(maxPublicAuthBodyBytes))
		}
	})
}
