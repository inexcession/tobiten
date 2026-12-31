package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api/openapi"
	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

type passthroughAuth struct{}

func (passthroughAuth) Name() string { return "test-passthrough" }

func (passthroughAuth) Authenticate(r *http.Request) (module.AuthResult, error) {
	return module.AuthSuccess(&domain.Principal{
		User: domain.User{ID: "test-user-id", Username: "testuser"},
	}), nil
}

func TestNewServer_Validation(t *testing.T) {
	_, err := NewServer(ServerOptions{Config: nil})
	if err == nil {
		t.Errorf("expected error when Config is nil, got nil")
	}
}

func TestServer_Healthz(t *testing.T) {
	cfg := &config.Config{
		Host: "127.0.0.1",
		Port: 0,
	}
	srv, err := NewServer(ServerOptions{Config: cfg})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(ctx)
	}()

	baseURL := srv.URL()

	t.Run("GET /healthz returns 200 with no version or details", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("status = %d, want 200", resp.StatusCode)
		}

		bodyBytes, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("reading body failed: %v", err)
		}
		body := string(bodyBytes)

		// Liveness only: body must be "ok\n"
		if body != "ok\n" {
			t.Errorf("body = %q, want %q", body, "ok\n")
		}

		// Must not contain version or details
		for _, forbidden := range []string{"0.1.0", "dev", "tobitend", "version", "db", "database", "postgres", "uptime", "memory"} {
			if strings.Contains(strings.ToLower(body), forbidden) {
				t.Errorf("body contains forbidden detail %q: %s", forbidden, body)
			}
		}

		// Header must not leak server version
		if s := resp.Header.Get("Server"); s != "" {
			t.Errorf("Server header must not be set, got %q", s)
		}
		if v := resp.Header.Get("X-Version"); v != "" {
			t.Errorf("X-Version header must not be set, got %q", v)
		}
	})

	t.Run("HEAD /healthz returns 200 with empty body", func(t *testing.T) {
		resp, err := http.Head(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("HEAD /healthz failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("status = %d, want 200", resp.StatusCode)
		}
		body, _ := io.ReadAll(resp.Body)
		if len(body) != 0 {
			t.Errorf("HEAD body length = %d, want 0", len(body))
		}
	})

	t.Run("POST /healthz returns 405 Method Not Allowed", func(t *testing.T) {
		resp, err := http.Post(baseURL+"/healthz", "text/plain", nil)
		if err != nil {
			t.Fatalf("POST /healthz failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405 Method Not Allowed", resp.StatusCode)
		}
	})
}

func TestServer_GracefulShutdown_InFlightRequestsComplete(t *testing.T) {
	cfg := &config.Config{
		Host: "127.0.0.1",
		Port: 0,
	}
	srv, err := NewServer(ServerOptions{
		Config:         cfg,
		Authenticators: []module.Authenticator{passthroughAuth{}},
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	requestStarted := make(chan struct{})
	allowRequestToFinish := make(chan struct{})

	// Register a slow test handler on the mux
	srv.Mux().HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
		close(requestStarted)
		<-allowRequestToFinish
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("slow request completed"))
	})

	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(serverCtx)
	}()

	baseURL := srv.URL()

	// Start slow request in background
	type clientResult struct {
		statusCode int
		body       string
		err        error
	}
	clientCh := make(chan clientResult, 1)
	go func() {
		resp, err := http.Get(baseURL + "/slow")
		if err != nil {
			clientCh <- clientResult{err: err}
			return
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		clientCh <- clientResult{
			statusCode: resp.StatusCode,
			body:       string(b),
			err:        err,
		}
	}()

	// Wait until slow request is inside handler
	select {
	case <-requestStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for request to start")
	}

	// Request is in-flight! Now trigger server shutdown by cancelling server context
	cancelServer()

	// Small pause to ensure Shutdown has begun
	time.Sleep(50 * time.Millisecond)

	// Release slow request to finish
	close(allowRequestToFinish)

	// Check that the in-flight request completed successfully with 200 OK
	select {
	case res := <-clientCh:
		if res.err != nil {
			t.Fatalf("in-flight request failed: %v", res.err)
		}
		if res.statusCode != http.StatusOK {
			t.Errorf("in-flight request status = %d, want 200", res.statusCode)
		}
		if res.body != "slow request completed" {
			t.Errorf("in-flight request body = %q, want 'slow request completed'", res.body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight request to finish")
	}

	// Check that srv.Run returned cleanly with nil
	select {
	case err := <-serverDone:
		if err != nil {
			t.Errorf("srv.Run() returned error: %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to shut down")
	}

	// Verify that new requests are rejected after shutdown
	resp, err := http.Get(baseURL + "/healthz")
	if err == nil {
		_ = resp.Body.Close()
		t.Errorf("expected error connecting to shut down server, got nil")
	}
}

func TestServer_CanceledListen(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cfg := &config.Config{
		Host: "127.0.0.1",
		Port: 0,
	}
	srv, err := NewServerContext(ctx, ServerOptions{
		Config: cfg,
	})
	if err == nil {
		_ = srv.Close()
		t.Fatal("expected NewServerContext with canceled context to fail, got nil error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("NewServerContext err = %v, want context.Canceled", err)
	}
}

func TestServer_RequestLoggingIntegration(t *testing.T) {
	var logBuf bytes.Buffer
	testLogger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg := &config.Config{
		Host: "127.0.0.1",
		Port: 0,
	}
	srv, err := NewServer(ServerOptions{
		Config: cfg,
		Logger: testLogger,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		_ = srv.Run(ctx)
	}()

	client := &http.Client{}
	req, err := http.NewRequest(http.MethodGet, srv.URL()+"/healthz?token=supersecret_token&apiKey=secret123", nil)
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Authorization", "Bearer topsecret_pat")
	req.Header.Set("Cookie", "session=topsecret_cookie")
	req.Header.Set("X-API-Key", "topsecret_apikey")
	req.Header.Set("X-Auth-Token", "topsecret_authtoken")

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do failed: %v", err)
	}
	_ = resp.Body.Close()

	output := logBuf.String()

	// Parse JSON lines to find the "http request" record
	var requestLog map[string]any
	lines := strings.Split(strings.TrimSpace(output), "\n")
	for _, line := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err == nil {
			if m["msg"] == "http request" {
				requestLog = m
				break
			}
		}
	}

	if requestLog == nil {
		t.Fatalf("expected 'http request' log record in output:\n%s", output)
	}

	// Check path is /healthz without query string
	if requestLog["path"] != "/healthz" {
		t.Errorf("path = %v, want '/healthz'", requestLog["path"])
	}

	// Check none of the secrets or query parameters leaked
	for _, secret := range []string{
		"supersecret_token",
		"secret123",
		"topsecret_pat",
		"topsecret_cookie",
		"topsecret_apikey",
		"topsecret_authtoken",
		"token=",
		"apiKey=",
	} {
		if strings.Contains(output, secret) {
			t.Errorf("log output leaked %q:\n%s", secret, output)
		}
	}
}

func TestServer_CustomListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	defer ln.Close()

	cfg := &config.Config{
		Host: "127.0.0.1",
		Port: 8080, // should be ignored in favor of custom listener
	}
	srv, err := NewServer(ServerOptions{
		Config:   cfg,
		Listener: ln,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	if srv.Addr() != ln.Addr().String() {
		t.Errorf("srv.Addr() = %q, want %q", srv.Addr(), ln.Addr().String())
	}
}

func TestServer_URLListenerAddresses(t *testing.T) {
	for _, tc := range []struct{ addr, want string }{
		{"[::1]:8080", "http://[::1]:8080"},
		{"127.0.0.2:8080", "http://127.0.0.2:8080"},
		{"[::]:8080", "http://127.0.0.1:8080"},
		{"0.0.0.0:8080", "http://127.0.0.1:8080"},
		{":8080", "http://127.0.0.1:8080"},
	} {
		t.Run(tc.addr, func(t *testing.T) {
			srv := &Server{httpServer: &http.Server{Addr: tc.addr}}
			if got := srv.URL(); got != tc.want {
				t.Errorf("URL() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestServer_AbsoluteURLBuilder_ForwardedHeadersIgnored(t *testing.T) {
	testCases := []struct {
		name         string
		configured   string
		expectedRoot string
	}{
		{
			name:         "root base http",
			configured:   "http://localhost:8080",
			expectedRoot: "http://localhost:8080",
		},
		{
			name:         "sub-path base https",
			configured:   "https://books.example.com/comics",
			expectedRoot: "https://books.example.com/comics",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{
				Host:    "127.0.0.1",
				Port:    0,
				BaseURL: tc.configured,
			}
			srv, err := NewServer(ServerOptions{
				Config:         cfg,
				Authenticators: []module.Authenticator{passthroughAuth{}},
			})
			if err != nil {
				t.Fatalf("NewServer failed: %v", err)
			}

			// Verify Server methods
			if srv.BaseURL() != tc.expectedRoot {
				t.Errorf("srv.BaseURL() = %q, want %q", srv.BaseURL(), tc.expectedRoot)
			}
			if srv.URLBuilder().BaseURL() != tc.expectedRoot {
				t.Errorf("srv.URLBuilder().BaseURL() = %q, want %q", srv.URLBuilder().BaseURL(), tc.expectedRoot)
			}

			// Verify PublicURL builds on BaseURL, never on listener address srv.URL()
			setupPublic := srv.PublicURL("/api/v1/auth/setup")
			expectedSetup := tc.expectedRoot + "/api/v1/auth/setup"
			if setupPublic != expectedSetup {
				t.Errorf("srv.PublicURL() = %q, want %q", setupPublic, expectedSetup)
			}
			if strings.HasPrefix(setupPublic, srv.URL()) {
				t.Errorf("srv.PublicURL() must not use local listener address srv.URL() (%q)", srv.URL())
			}

			// Register a test route that exercises link generation in request context
			type linkPayload struct {
				SetupURL  string `json:"setup_url"`
				OPDSURL   string `json:"opds_url"`
				SeriesURL string `json:"series_url"`
			}

			srv.Mux().HandleFunc("GET /test/links", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				payload := linkPayload{
					SetupURL:  srv.PublicURL("/api/v1/auth/setup"),
					OPDSURL:   URLFromRequest(r, "/komga/opds/v1.2/catalog"),
					SeriesURL: URLBuilderFromRequest(r).URL("/komga/api/v1/series?page=0&size=20"),
				}
				_ = json.NewEncoder(w).Encode(payload)
			})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			serverDone := make(chan error, 1)
			go func() {
				serverDone <- srv.Run(ctx)
			}()

			// Send HTTP request to live server listener with aggressive forwarded headers
			req, err := http.NewRequest(http.MethodGet, srv.URL()+"/test/links", nil)
			if err != nil {
				t.Fatalf("http.NewRequest failed: %v", err)
			}
			req.Host = "internal-docker-host:8080"
			req.Header.Set("X-Forwarded-Host", "attacker.evil.com")
			req.Header.Set("X-Forwarded-Proto", "https")
			req.Header.Set("X-Forwarded-For", "203.0.113.195, 70.41.3.18")
			req.Header.Set("X-Forwarded-Port", "9999")
			req.Header.Set("X-Forwarded-Prefix", "/spoofed-prefix")
			req.Header.Set("Forwarded", "for=192.0.2.60;proto=https;by=203.0.113.43;host=forwarded.example.org")

			client := &http.Client{Timeout: 5 * time.Second}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("HTTP request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200", resp.StatusCode)
			}

			var payload linkPayload
			if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
				t.Fatalf("decoding response failed: %v", err)
			}

			// Validate all links match configured BaseURL exactly
			wantSetup := tc.expectedRoot + "/api/v1/auth/setup"
			wantOPDS := tc.expectedRoot + "/komga/opds/v1.2/catalog"
			wantSeries := tc.expectedRoot + "/komga/api/v1/series?page=0&size=20"

			if payload.SetupURL != wantSetup {
				t.Errorf("SetupURL = %q, want %q (forwarded headers were consulted!)", payload.SetupURL, wantSetup)
			}
			if payload.OPDSURL != wantOPDS {
				t.Errorf("OPDSURL = %q, want %q (forwarded headers were consulted!)", payload.OPDSURL, wantOPDS)
			}
			if payload.SeriesURL != wantSeries {
				t.Errorf("SeriesURL = %q, want %q (forwarded headers were consulted!)", payload.SeriesURL, wantSeries)
			}

			// Verify hostile header values are completely absent from response
			for _, forbidden := range []string{
				"attacker.evil.com",
				"internal-docker-host",
				"spoofed-prefix",
				"forwarded.example.org",
				"9999",
			} {
				if strings.Contains(payload.SetupURL, forbidden) ||
					strings.Contains(payload.OPDSURL, forbidden) ||
					strings.Contains(payload.SeriesURL, forbidden) {
					t.Errorf("response leaked forwarded/proxy header value %q", forbidden)
				}
			}

			cancel()
			select {
			case err := <-serverDone:
				if err != nil {
					t.Fatalf("srv.Run failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("server failed to shutdown within timeout")
			}
		})
	}
}

func TestServer_ModuleRouteLifecycle(t *testing.T) {
	// done_when: A test module registers a route that answers when enabled
	// and is absent when disabled by config.

	newTestModule := func() *module.SimpleModule {
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("hello from greeter module"))
		})
		mod := module.NewSimpleModule("greeter-module")
		mod.Mounts = []module.RouteMount{
			{Prefix: "/greeter", Handler: handler},
		}
		mod.Auths = []module.Authenticator{passthroughAuth{}}
		return mod
	}

	t.Run("module route answers 200 when enabled", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register error: %v", err)
		}

		cfg := &config.Config{
			Host:    "127.0.0.1",
			Port:    0,
			BaseURL: "http://localhost:8080",
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// Verify module route answers 200 OK
		resp, err := http.Get(baseURL + "/greeter/hello")
		if err != nil {
			t.Fatalf("GET /greeter/hello failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("status = %d, want 200", resp.StatusCode)
		}
		body, _ := io.ReadAll(resp.Body)
		if string(body) != "hello from greeter module" {
			t.Errorf("body = %q, want %q", string(body), "hello from greeter module")
		}

		// Bare prefix /greeter also answers 200 OK
		respBare, err := http.Get(baseURL + "/greeter")
		if err != nil {
			t.Fatalf("GET /greeter failed: %v", err)
		}
		_ = respBare.Body.Close()
		if respBare.StatusCode != http.StatusOK {
			t.Errorf("bare prefix status = %d, want 200", respBare.StatusCode)
		}

		// Core healthz route still works
		respHealth, err := http.Get(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz failed: %v", err)
		}
		_ = respHealth.Body.Close()
		if respHealth.StatusCode != http.StatusOK {
			t.Errorf("healthz status = %d, want 200", respHealth.StatusCode)
		}
	})

	t.Run("module route is absent (404) when disabled by config", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register error: %v", err)
		}

		cfg := &config.Config{
			Host:            "127.0.0.1",
			Port:            0,
			BaseURL:         "http://localhost:8080",
			DisabledModules: []string{"greeter-module"},
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// Verify module route is absent (404 Not Found)
		resp, err := http.Get(baseURL + "/greeter/hello")
		if err != nil {
			t.Fatalf("GET /greeter/hello failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("status = %d, want 404 (route must be absent when disabled)", resp.StatusCode)
		}

		// Bare prefix /greeter also absent
		respBare, err := http.Get(baseURL + "/greeter")
		if err != nil {
			t.Fatalf("GET /greeter failed: %v", err)
		}
		_ = respBare.Body.Close()
		if respBare.StatusCode != http.StatusNotFound {
			t.Errorf("bare prefix status = %d, want 404", respBare.StatusCode)
		}

		// Core healthz route still answers 200 OK
		respHealth, err := http.Get(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz failed: %v", err)
		}
		_ = respHealth.Body.Close()
		if respHealth.StatusCode != http.StatusOK {
			t.Errorf("healthz status = %d, want 200", respHealth.StatusCode)
		}
	})

	t.Run("sub-path mount agreement and reverse proxy requests (ADR-0020 §6)", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register error: %v", err)
		}

		cfg := &config.Config{
			Host:    "127.0.0.1",
			Port:    0,
			BaseURL: "http://localhost:8080/tobiten",
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		// Verify public URL generated with subpath
		wantPublicURL := "http://localhost:8080/tobiten/greeter/hello"
		if got := srv.PublicURL("/greeter/hello"); got != wantPublicURL {
			t.Errorf("PublicURL = %q, want %q", got, wantPublicURL)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// 1. Request via sub-path (as forwarded by plain reverse proxy)
		respSub, err := http.Get(baseURL + "/tobiten/greeter/hello")
		if err != nil {
			t.Fatalf("GET /tobiten/greeter/hello failed: %v", err)
		}
		defer respSub.Body.Close()

		if respSub.StatusCode != http.StatusOK {
			t.Errorf("sub-path request status = %d, want 200", respSub.StatusCode)
		}
		bodySub, _ := io.ReadAll(respSub.Body)
		if string(bodySub) != "hello from greeter module" {
			t.Errorf("sub-path body = %q, want %q", string(bodySub), "hello from greeter module")
		}

		// 2. Direct un-prefixed request also succeeds
		respDirect, err := http.Get(baseURL + "/greeter/hello")
		if err != nil {
			t.Fatalf("GET /greeter/hello failed: %v", err)
		}
		_ = respDirect.Body.Close()
		if respDirect.StatusCode != http.StatusOK {
			t.Errorf("direct request status = %d, want 200", respDirect.StatusCode)
		}

		// 3. Sub-path healthz request succeeds
		respSubHealth, err := http.Get(baseURL + "/tobiten/healthz")
		if err != nil {
			t.Fatalf("GET /tobiten/healthz failed: %v", err)
		}
		_ = respSubHealth.Body.Close()
		if respSubHealth.StatusCode != http.StatusOK {
			t.Errorf("sub-path healthz status = %d, want 200", respSubHealth.StatusCode)
		}
	})

	newRootModule := func() *module.SimpleModule {
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("hello from root module at " + r.URL.Path))
		})
		mod := module.NewSimpleModule("root-module")
		mod.Mounts = []module.RouteMount{
			{Prefix: "/", Handler: handler},
		}
		return mod
	}

	t.Run("encoded %20 base URL regression with root and prefixed mounts", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register(greeter) error: %v", err)
		}
		if err := reg.Register(newRootModule()); err != nil {
			t.Fatalf("Register(root) error: %v", err)
		}

		cfg := &config.Config{
			Host:    "127.0.0.1",
			Port:    0,
			BaseURL: "http://localhost:8080/my%20base",
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// 1. Prefixed module route under %20 base
		for _, target := range []string{
			"/my%20base/greeter",
			"/my%20base/greeter/",
			"/my%20base/greeter/hello",
		} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}

		// 2. Direct un-prefixed route
		respDirect, err := http.Get(baseURL + "/greeter/hello")
		if err != nil {
			t.Fatalf("GET /greeter/hello failed: %v", err)
		}
		_ = respDirect.Body.Close()
		if respDirect.StatusCode != http.StatusOK {
			t.Errorf("GET /greeter/hello status = %d, want 200", respDirect.StatusCode)
		}

		// 3. Root module route under %20 base (both bare and with sub-paths)
		for _, target := range []string{
			"/my%20base",
			"/my%20base/",
			"/my%20base/root-item",
		} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}

		// 4. Healthz under %20 base and at root
		for _, target := range []string{"/my%20base/healthz", "/healthz"} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}
	})

	t.Run("encoded %20 base URL with config-disabled modules", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register(greeter) error: %v", err)
		}
		if err := reg.Register(newRootModule()); err != nil {
			t.Fatalf("Register(root) error: %v", err)
		}

		cfg := &config.Config{
			Host:            "127.0.0.1",
			Port:            0,
			BaseURL:         "http://localhost:8080/my%20base",
			DisabledModules: []string{"greeter-module", "root-module"},
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// Disabled routes must return 404
		for _, target := range []string{
			"/my%20base/greeter",
			"/my%20base/greeter/hello",
			"/greeter/hello",
			"/my%20base/root-item",
		} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Errorf("GET %s status = %d, want 404 for disabled module", target, resp.StatusCode)
			}
		}

		// Core healthz must still answer 200 OK
		for _, target := range []string{"/my%20base/healthz", "/healthz"} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}
	})

	t.Run("encoded %2F base URL regression with root and prefixed mounts", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register(greeter) error: %v", err)
		}
		if err := reg.Register(newRootModule()); err != nil {
			t.Fatalf("Register(root) error: %v", err)
		}

		cfg := &config.Config{
			Host:    "127.0.0.1",
			Port:    0,
			BaseURL: "http://localhost:8080/a%2Fb",
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// 1. Prefixed module route under %2F base
		for _, target := range []string{
			"/a%2Fb/greeter",
			"/a%2Fb/greeter/",
			"/a%2Fb/greeter/hello",
		} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}

		// 2. Direct un-prefixed route
		respDirect, err := http.Get(baseURL + "/greeter/hello")
		if err != nil {
			t.Fatalf("GET /greeter/hello failed: %v", err)
		}
		_ = respDirect.Body.Close()
		if respDirect.StatusCode != http.StatusOK {
			t.Errorf("GET /greeter/hello status = %d, want 200", respDirect.StatusCode)
		}

		// 3. Root module route under %2F base
		for _, target := range []string{
			"/a%2Fb",
			"/a%2Fb/",
			"/a%2Fb/root-item",
		} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}

		// 4. Healthz under %2F base and at root
		for _, target := range []string{"/a%2Fb/healthz", "/healthz"} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}
	})

	t.Run("encoded %2F base URL with config-disabled modules", func(t *testing.T) {
		reg := module.NewRegistry()
		if err := reg.Register(newTestModule()); err != nil {
			t.Fatalf("Register(greeter) error: %v", err)
		}
		if err := reg.Register(newRootModule()); err != nil {
			t.Fatalf("Register(root) error: %v", err)
		}

		cfg := &config.Config{
			Host:            "127.0.0.1",
			Port:            0,
			BaseURL:         "http://localhost:8080/a%2Fb",
			DisabledModules: []string{"greeter-module", "root-module"},
		}
		srv, err := NewServer(ServerOptions{
			Config:         cfg,
			Registry:       reg,
			Authenticators: []module.Authenticator{passthroughAuth{}},
		})
		if err != nil {
			t.Fatalf("NewServer failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		serverDone := make(chan error, 1)
		go func() {
			serverDone <- srv.Run(ctx)
		}()

		baseURL := srv.URL()

		// Disabled routes must return 404
		for _, target := range []string{
			"/a%2Fb/greeter",
			"/a%2Fb/greeter/hello",
			"/greeter/hello",
			"/a%2Fb/root-item",
		} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Errorf("GET %s status = %d, want 404 for disabled module", target, resp.StatusCode)
			}
		}

		// Core healthz must still answer 200 OK
		for _, target := range []string{"/a%2Fb/healthz", "/healthz"} {
			resp, err := http.Get(baseURL + target)
			if err != nil {
				t.Fatalf("GET %s failed: %v", target, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", target, resp.StatusCode)
			}
		}
	})
}

func TestServer_DefaultWiringFailClosed(t *testing.T) {
	// Daemon and nil-service defaults must fail closed/unavailable until real services land
	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: "http://localhost:8080",
	}
	srv, err := NewServer(ServerOptions{Config: cfg})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(ctx)
	}()

	baseURL := srv.URL()

	t.Run("GET /healthz resolves through registry", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("status = %d, want 200", resp.StatusCode)
		}
		body, _ := io.ReadAll(resp.Body)
		if string(body) != "ok\n" {
			t.Errorf("body = %q, want 'ok\\n'", string(body))
		}
	})

	t.Run("POST /healthz returns 405 Method Not Allowed", func(t *testing.T) {
		resp, err := http.Post(baseURL+"/healthz", "text/plain", nil)
		if err != nil {
			t.Fatalf("POST /healthz failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405 Method Not Allowed", resp.StatusCode)
		}
	})

	t.Run("anonymous GET /api/v1/auth/setup is denied (405)", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/api/v1/auth/setup")
		if err != nil {
			t.Fatalf("GET /api/v1/auth/setup failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405 Method Not Allowed (denied)", resp.StatusCode)
		}
	})

	t.Run("anonymous HEAD /api/v1/auth/setup is denied (405)", func(t *testing.T) {
		resp, err := http.Head(baseURL + "/api/v1/auth/setup")
		if err != nil {
			t.Fatalf("HEAD /api/v1/auth/setup failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405 Method Not Allowed (denied)", resp.StatusCode)
		}
	})

	t.Run("POST /api/v1/auth/setup fails closed (503 Service Unavailable)", func(t *testing.T) {
		setupPayload := `{"setup_token":"token-123","username":"admin","password":"secretpassword"}`
		resp, err := http.Post(baseURL+"/api/v1/auth/setup", "application/json", strings.NewReader(setupPayload))
		if err != nil {
			t.Fatalf("POST /api/v1/auth/setup failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusServiceUnavailable {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("status = %d, want 503 Service Unavailable (body: %s)", resp.StatusCode, string(body))
		}
	})

	t.Run("POST /api/v1/auth/login fails closed (503 Service Unavailable)", func(t *testing.T) {
		loginPayload := `{"username":"admin","password":"secretpassword"}`
		resp, err := http.Post(baseURL+"/api/v1/auth/login", "application/json", strings.NewReader(loginPayload))
		if err != nil {
			t.Fatalf("POST /api/v1/auth/login failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusServiceUnavailable {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("status = %d, want 503 Service Unavailable (body: %s)", resp.StatusCode, string(body))
		}
	})
}

func TestServer_ExplicitFakeServiceWiring(t *testing.T) {
	// Permissive auth/setup fakes are explicitly test-injected
	reg := module.NewRegistry()
	_ = reg.Register(NewSystemModule())
	_ = reg.Register(openapi.NewModule(app.NewStubServices()))

	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: "http://localhost:8080",
	}
	srv, err := NewServer(ServerOptions{
		Config:   cfg,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(ctx)
	}()

	baseURL := srv.URL()

	t.Run("GET /healthz returns 200 OK", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("status = %d, want 200", resp.StatusCode)
		}
	})

	t.Run("GET /api/v1/auth/setup denied (not allowlisted)", func(t *testing.T) {
		resp, err := http.Get(baseURL + "/api/v1/auth/setup")
		if err != nil {
			t.Fatalf("GET /api/v1/auth/setup failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405 Method Not Allowed", resp.StatusCode)
		}
	})

	t.Run("HEAD /api/v1/auth/setup denied (not allowlisted)", func(t *testing.T) {
		resp, err := http.Head(baseURL + "/api/v1/auth/setup")
		if err != nil {
			t.Fatalf("HEAD /api/v1/auth/setup failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("status = %d, want 405 Method Not Allowed", resp.StatusCode)
		}
	})

	t.Run("POST /api/v1/auth/setup creates admin and seals", func(t *testing.T) {
		setupPayload := `{"setup_token":"token-123","username":"admin","password":"secretpassword"}`
		resp, err := http.Post(baseURL+"/api/v1/auth/setup", "application/json", strings.NewReader(setupPayload))
		if err != nil {
			t.Fatalf("POST /api/v1/auth/setup failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("status = %d, want 201 Created (body: %s)", resp.StatusCode, string(body))
		}

		// Subsequent setup attempt must fail with 403 Forbidden (sealed)
		resp2, err := http.Post(baseURL+"/api/v1/auth/setup", "application/json", strings.NewReader(setupPayload))
		if err != nil {
			t.Fatalf("POST /api/v1/auth/setup 2nd attempt failed: %v", err)
		}
		defer resp2.Body.Close()
		if resp2.StatusCode != http.StatusForbidden {
			t.Errorf("second setup attempt status = %d, want 403 Forbidden", resp2.StatusCode)
		}
	})

	t.Run("POST /api/v1/auth/login succeeds with credentials", func(t *testing.T) {
		loginPayload := `{"username":"admin","password":"secretpassword"}`
		resp, err := http.Post(baseURL+"/api/v1/auth/login", "application/json", strings.NewReader(loginPayload))
		if err != nil {
			t.Fatalf("POST /api/v1/auth/login failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Errorf("status = %d, want 200 OK (body: %s)", resp.StatusCode, string(body))
		}
	})

	t.Run("POST /api/v1/auth/login fails on empty credentials", func(t *testing.T) {
		loginPayload := `{"username":"","password":""}`
		resp, err := http.Post(baseURL+"/api/v1/auth/login", "application/json", strings.NewReader(loginPayload))
		if err != nil {
			t.Fatalf("POST /api/v1/auth/login failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("status = %d, want 400 Bad Request", resp.StatusCode)
		}
	})
}

func TestServer_DisablingOpenAPIModule(t *testing.T) {
	cfg := &config.Config{
		Host:            "127.0.0.1",
		Port:            0,
		BaseURL:         "http://localhost:8080",
		DisabledModules: []string{"openapi"},
	}
	srv, err := NewServer(ServerOptions{Config: cfg})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(ctx)
	}()

	baseURL := srv.URL()

	// /healthz (system module) still works
	respHealth, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	_ = respHealth.Body.Close()
	if respHealth.StatusCode != http.StatusOK {
		t.Errorf("healthz status = %d, want 200", respHealth.StatusCode)
	}

	// /api/v1/auth/login returns 404 (disabled module)
	respLogin, err := http.Post(baseURL+"/api/v1/auth/login", "application/json", strings.NewReader(`{"username":"admin","password":"pwd"}`))
	if err != nil {
		t.Fatalf("POST /api/v1/auth/login failed: %v", err)
	}
	_ = respLogin.Body.Close()
	if respLogin.StatusCode != http.StatusNotFound {
		t.Errorf("disabled openapi route status = %d, want 404", respLogin.StatusCode)
	}
}

func TestServer_DuplicatePatternComposition(t *testing.T) {
	// Tests the composition of root module (prefix: "/") and an API module (prefix: "/api")
	// when BaseURL has sub-path "/api". Both modules attempt to claim pattern "/api" and "/api/".
	// The server must compose without panicking, prioritizing direct handlers before subpath fallbacks.
	reg := module.NewRegistry()

	rootHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("root module: " + r.URL.Path))
	})
	rootMod := module.NewSimpleModule("root-module")
	rootMod.Mounts = []module.RouteMount{
		{ModuleName: "root-module", Prefix: "/", Handler: rootHandler},
	}
	if err := reg.Register(rootMod); err != nil {
		t.Fatalf("register rootMod failed: %v", err)
	}

	apiMux := http.NewServeMux()
	apiMux.HandleFunc("GET /api/specific", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("api module: specific endpoint"))
	})
	apiMod := module.NewSimpleModule("api-module")
	apiMod.Mounts = []module.RouteMount{
		{ModuleName: "api-module", Prefix: "/api", Handler: apiMux},
	}
	if err := reg.Register(apiMod); err != nil {
		t.Fatalf("register apiMod failed: %v", err)
	}

	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: "http://localhost:8080/api",
	}

	// Must NOT panic on NewServer despite duplicate "/api" and "/api/" patterns
	srv, err := NewServer(ServerOptions{
		Config:         cfg,
		Registry:       reg,
		Authenticators: []module.Authenticator{passthroughAuth{}},
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(ctx)
	}()

	baseURL := srv.URL()

	// 1. Direct request to API module's specific endpoint
	respSpecific, err := http.Get(baseURL + "/api/specific")
	if err != nil {
		t.Fatalf("GET /api/specific failed: %v", err)
	}
	defer respSpecific.Body.Close()
	if respSpecific.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", respSpecific.StatusCode)
	}
	bodySpecific, _ := io.ReadAll(respSpecific.Body)
	if string(bodySpecific) != "api module: specific endpoint" {
		t.Errorf("body = %q, want 'api module: specific endpoint'", string(bodySpecific))
	}

	// 2. Request to non-API route under /api falls back to root module
	respFallback, err := http.Get(baseURL + "/api/app.js")
	if err != nil {
		t.Fatalf("GET /api/app.js failed: %v", err)
	}
	defer respFallback.Body.Close()
	if respFallback.StatusCode != http.StatusOK {
		t.Errorf("fallback status = %d, want 200", respFallback.StatusCode)
	}
	bodyFallback, _ := io.ReadAll(respFallback.Body)
	if !strings.Contains(string(bodyFallback), "root module") {
		t.Errorf("expected root module response, got %q", string(bodyFallback))
	}

	// 3. Direct request to root module works
	respRoot, err := http.Get(baseURL + "/something-else")
	if err != nil {
		t.Fatalf("GET /something-else failed: %v", err)
	}
	_ = respRoot.Body.Close()
	if respRoot.StatusCode != http.StatusOK {
		t.Errorf("root status = %d, want 200", respRoot.StatusCode)
	}
	if err := serverTestCleanupCheck(t, cancel, serverDone); err != nil {
		t.Fatal(err)
	}
}

func serverTestCleanupCheck(t *testing.T, cancel context.CancelFunc, serverDone <-chan error) error {
	t.Helper()
	cancel()
	select {
	case err := <-serverDone:
		return err
	case <-time.After(3 * time.Second):
		return context.DeadlineExceeded
	}
}

type streamingStubEventService struct {
	attached chan struct{}
	sendCh   chan app.StreamEvent
}

func (s *streamingStubEventService) Stream(
	ctx context.Context,
	p *domain.Principal,
	_ app.EventStreamFilter,
	onAttached func() error,
	emit func(app.StreamEvent) error,
) error {
	if p == nil {
		return app.ErrUnauthorized
	}
	if onAttached != nil {
		if err := onAttached(); err != nil {
			return err
		}
	}
	select {
	case s.attached <- struct{}{}:
	default:
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-s.sendCh:
			if err := emit(ev); err != nil {
				return err
			}
		}
	}
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServer_CompositeRouteCollision_StreamingSSEFlushAndLogging(t *testing.T) {
	// Exercise colliding modules sharing the "/api/v1" pattern in both orders:
	// 1) OpenAPI first, colliding module second (OpenAPI runs inside fallbackRecorder).
	// 2) Colliding module returning 404 first, OpenAPI second (fallbackRecorder after 404).
	for _, tc := range []struct {
		name         string
		openapiFirst bool
	}{
		{name: "openapi first under composite fallbackRecorder", openapiFirst: true},
		{name: "colliding 404 module first then openapi", openapiFirst: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf syncLogBuffer
			testLogger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

			stubEvents := &streamingStubEventService{
				attached: make(chan struct{}, 1),
				sendCh:   make(chan app.StreamEvent, 4),
			}
			openapiMod := openapi.NewModule(&app.Services{
				Events: stubEvents,
			})

			colliderMux := http.NewServeMux()
			colliderMux.HandleFunc("GET /api/v1/collider", func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("from-collider"))
			})
			colliderMod := module.NewSimpleModule("collider-api")
			colliderMod.Mounts = []module.RouteMount{
				{ModuleName: "collider-api", Prefix: "/api/v1", Handler: colliderMux},
			}

			reg := module.NewRegistry()
			_ = reg.Register(NewSystemModule())
			if tc.openapiFirst {
				_ = reg.Register(openapiMod)
				_ = reg.Register(colliderMod)
			} else {
				_ = reg.Register(colliderMod)
				_ = reg.Register(openapiMod)
			}

			cfg := &config.Config{
				Host:    "127.0.0.1",
				Port:    0,
				BaseURL: "http://localhost:8080",
			}
			srv, err := NewServer(ServerOptions{
				Config:         cfg,
				Logger:         testLogger,
				Registry:       reg,
				Authenticators: []module.Authenticator{passthroughAuth{}},
			})
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			serverDone := make(chan error, 1)
			go func() {
				serverDone <- srv.Run(ctx)
			}()
			defer func() {
				_ = serverTestCleanupCheck(t, cancel, serverDone)
			}()

			baseURL := srv.URL()
			client := &http.Client{Timeout: 5 * time.Second}

			// Verify fallback routing still reaches collider endpoint.
			respCol, err := client.Get(baseURL + "/api/v1/collider")
			if err != nil {
				t.Fatalf("GET /api/v1/collider: %v", err)
			}
			colBody, _ := io.ReadAll(respCol.Body)
			_ = respCol.Body.Close()
			if respCol.StatusCode != http.StatusOK || string(colBody) != "from-collider" {
				t.Fatalf("collider response = (%d, %q), want (200, from-collider)", respCol.StatusCode, string(colBody))
			}

			// Open SSE stream over real TCP connection without timeout on body reads.
			streamCtx, cancelStream := context.WithCancel(context.Background())
			defer cancelStream()
			req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, baseURL+"/api/v1/events", nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			streamClient := &http.Client{}
			resp, err := streamClient.Do(req)
			if err != nil {
				t.Fatalf("GET /api/v1/events: %v", err)
			}
			if resp.StatusCode != http.StatusOK {
				_ = resp.Body.Close()
				t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
			}
			if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
				_ = resp.Body.Close()
				t.Fatalf("SSE Content-Type = %q, want text/event-stream", ct)
			}

			select {
			case <-stubEvents.attached:
			case <-time.After(2 * time.Second):
				_ = resp.Body.Close()
				t.Fatal("timed out waiting for SSE handler attach")
			}

			// Send an event while the stream remains open and verify the frame flushes immediately.
			stubEvents.sendCh <- app.StreamEvent{
				ID:   "7",
				Name: "job.started",
				Data: json.RawMessage(`{"sequence":7}`),
			}

			lineCh := make(chan string, 16)
			readErrCh := make(chan error, 1)
			go func() {
				buf := make([]byte, 4096)
				for {
					n, rErr := resp.Body.Read(buf)
					if n > 0 {
						lineCh <- string(buf[:n])
					}
					if rErr != nil {
						readErrCh <- rErr
						return
					}
				}
			}()

			var received strings.Builder
			deadline := time.After(2 * time.Second)
			for !strings.Contains(received.String(), "\n\n") {
				select {
				case chunk := <-lineCh:
					received.WriteString(chunk)
				case rErr := <-readErrCh:
					t.Fatalf("SSE stream ended early (%v) with partial data %q", rErr, received.String())
				case <-deadline:
					t.Fatalf("timed out waiting for flushed SSE frame while stream open; got %q", received.String())
				}
			}
			gotFrame := received.String()
			if !strings.Contains(gotFrame, "id: 7\n") || !strings.Contains(gotFrame, "event: job.started\n") || !strings.Contains(gotFrame, `data: {"sequence":7}`) {
				t.Fatalf("unexpected flushed SSE frame: %q", gotFrame)
			}

			// Close client stream and verify RequestLogger records final status 200 and bytes > 0.
			cancelStream()
			_ = resp.Body.Close()

			logDeadline := time.Now().Add(2 * time.Second)
			var foundEventsLog map[string]any
			for time.Now().Before(logDeadline) {
				for line := range strings.SplitSeq(strings.TrimSpace(logBuf.String()), "\n") {
					var m map[string]any
					if err := json.Unmarshal([]byte(line), &m); err == nil && m["msg"] == "http request" && m["path"] == "/api/v1/events" {
						foundEventsLog = m
						break
					}
				}
				if foundEventsLog != nil {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if foundEventsLog == nil {
				t.Fatalf("expected RequestLogger entry for /api/v1/events, got logs:\n%s", logBuf.String())
			}
			if st, ok := foundEventsLog["status"].(float64); !ok || int(st) != http.StatusOK {
				t.Errorf("logged status = %v, want 200", foundEventsLog["status"])
			}
			if b, ok := foundEventsLog["bytes"].(float64); !ok || int(b) < len(gotFrame) {
				t.Errorf("logged bytes = %v, want >= %d", foundEventsLog["bytes"], len(gotFrame))
			}
		})
	}
}

func TestServer_GracefulShutdown_EndsIdleSSEWhileOrdinaryInFlightCompletes(t *testing.T) {
	stubEvents := &streamingStubEventService{
		attached: make(chan struct{}, 1),
		sendCh:   make(chan app.StreamEvent, 1),
	}
	reg := module.NewRegistry()
	_ = reg.Register(NewSystemModule())
	_ = reg.Register(openapi.NewModule(&app.Services{Events: stubEvents}))

	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: "http://localhost:8080",
	}
	srv, err := NewServer(ServerOptions{
		Config:         cfg,
		Registry:       reg,
		Authenticators: []module.Authenticator{passthroughAuth{}},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	slowStarted := make(chan struct{})
	allowSlowFinish := make(chan struct{})
	srv.Mux().HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
		close(slowStarted)
		select {
		case <-allowSlowFinish:
		case <-r.Context().Done():
			http.Error(w, "unexpected request cancellation", http.StatusRequestTimeout)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ordinary request finished"))
	})

	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(serverCtx)
	}()

	baseURL := srv.URL()

	// 1. Open an idle SSE connection and keep it open on the client side.
	sseResp, err := http.Get(baseURL + "/api/v1/events")
	if err != nil {
		t.Fatalf("GET /api/v1/events: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", sseResp.StatusCode)
	}
	select {
	case <-stubEvents.attached:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE attach")
	}

	sseEOF := make(chan error, 1)
	go func() {
		_, readErr := io.ReadAll(sseResp.Body)
		sseEOF <- readErr
	}()

	// 2. Start an ordinary in-flight request that must NOT be cancelled on shutdown.
	type slowResult struct {
		status int
		body   string
		err    error
	}
	slowCh := make(chan slowResult, 1)
	go func() {
		resp, reqErr := http.Get(baseURL + "/slow")
		if reqErr != nil {
			slowCh <- slowResult{err: reqErr}
			return
		}
		defer resp.Body.Close()
		b, readErr := io.ReadAll(resp.Body)
		slowCh <- slowResult{status: resp.StatusCode, body: string(b), err: readErr}
	}()

	select {
	case <-slowStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for /slow to start")
	}

	// 3. Initiate graceful shutdown while the idle SSE client stays connected and /slow is in-flight.
	cancelServer()

	// Idle SSE stream must terminate promptly without waiting for client disconnect.
	select {
	case readErr := <-sseEOF:
		if readErr != nil {
			t.Fatalf("idle SSE ReadAll error = %v, want clean EOF", readErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for idle SSE stream to close on shutdown")
	}

	// Ordinary in-flight /slow request must still be running (not aborted) until released.
	select {
	case res := <-slowCh:
		t.Fatalf("/slow completed prematurely during shutdown: %+v", res)
	case srvErr := <-serverDone:
		t.Fatalf("srv.Run exited before ordinary in-flight /slow completed: %v", srvErr)
	case <-time.After(50 * time.Millisecond):
	}

	// 4. Release /slow and verify both /slow and srv.Run complete cleanly well before DefaultShutdownTimeout.
	close(allowSlowFinish)
	select {
	case res := <-slowCh:
		if res.err != nil || res.status != http.StatusOK || res.body != "ordinary request finished" {
			t.Fatalf("/slow result = %+v, want 200 'ordinary request finished'", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for /slow response")
	}

	select {
	case srvErr := <-serverDone:
		if srvErr != nil {
			t.Fatalf("srv.Run returned error: %v, want nil", srvErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for srv.Run to return cleanly")
	}
}

type failingFlushWriter struct {
	*httptest.ResponseRecorder
	flushErr error
}

func (f *failingFlushWriter) FlushError() error {
	f.Flush()
	return f.flushErr
}

func TestFallbackRecorder_FlushErrorPropagation(t *testing.T) {
	wantErr := errors.New("underlying flush failure")
	underlying := &failingFlushWriter{
		ResponseRecorder: httptest.NewRecorder(),
		flushErr:         wantErr,
	}
	bufferedRec := &fallbackRecorder{underlying: underlying}

	// Buffered 404 responses stay un-passed-through so Flush() is a no-op before fallback.
	bufferedRec.WriteHeader(http.StatusNotFound)
	if err := http.NewResponseController(bufferedRec).Flush(); err != nil {
		t.Fatalf("buffered 404 Flush() error = %v, want nil", err)
	}
	if bufferedRec.statusCode != http.StatusNotFound || !bufferedRec.written || bufferedRec.passedThrough {
		t.Fatalf("status=%d written=%v passedThrough=%v, want 404/true/false", bufferedRec.statusCode, bufferedRec.written, bufferedRec.passedThrough)
	}

	// Once passed through (e.g. 200 streaming response), FlushError propagates underlying FlushError error.
	streamRec := &fallbackRecorder{underlying: underlying}
	if err := http.NewResponseController(streamRec).Flush(); !errors.Is(err, wantErr) {
		t.Fatalf("stream Flush() error = %v, want %v", err, wantErr)
	}
}

type blockingServerSSEWriter struct {
	http.ResponseWriter
	mu            sync.Mutex
	deadline      time.Time
	deadlineSetCh chan time.Time
	blockingCh    chan struct{}
	flushCount    int
}

func newBlockingServerSSEWriter(w http.ResponseWriter) *blockingServerSSEWriter {
	return &blockingServerSSEWriter{
		ResponseWriter: w,
		deadlineSetCh:  make(chan time.Time, 8),
		blockingCh:     make(chan struct{}, 1),
	}
}

func (w *blockingServerSSEWriter) SetWriteDeadline(d time.Time) error {
	w.mu.Lock()
	w.deadline = d
	w.mu.Unlock()
	select {
	case w.deadlineSetCh <- d:
	default:
	}
	return http.NewResponseController(w.ResponseWriter).SetWriteDeadline(d)
}

func (w *blockingServerSSEWriter) FlushError() error {
	w.mu.Lock()
	w.flushCount++
	count := w.flushCount
	w.mu.Unlock()
	if count == 1 {
		// Header flush completes immediately so the SSE client sees 200 OK.
		return http.NewResponseController(w.ResponseWriter).Flush()
	}
	// Block subsequent frame flush deterministically until SetWriteDeadline expires.
	select {
	case w.blockingCh <- struct{}{}:
	default:
	}
	for {
		w.mu.Lock()
		d := w.deadline
		w.mu.Unlock()
		if !d.IsZero() {
			wait := time.Until(d)
			if wait <= 0 {
				return os.ErrDeadlineExceeded
			}
			select {
			case <-time.After(wait):
			case d = <-w.deadlineSetCh:
				if !d.IsZero() && !d.After(time.Now()) {
					return os.ErrDeadlineExceeded
				}
			}
			continue
		}
		d = <-w.deadlineSetCh
		if !d.IsZero() && !d.After(time.Now()) {
			return os.ErrDeadlineExceeded
		}
	}
}

func TestServer_GracefulShutdown_AbortsBlockedSSEWriteWhileOrdinaryInFlightCompletes(t *testing.T) {
	stubEvents := &streamingStubEventService{
		attached: make(chan struct{}, 1),
		sendCh:   make(chan app.StreamEvent, 1),
	}
	reg := module.NewRegistry()
	_ = reg.Register(NewSystemModule())
	_ = reg.Register(openapi.NewModule(&app.Services{Events: stubEvents}))

	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: "http://localhost:8080",
	}
	srv, err := NewServer(ServerOptions{
		Config:         cfg,
		Registry:       reg,
		Authenticators: []module.Authenticator{passthroughAuth{}},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	sseBlocked := make(chan struct{})
	var sseBlockedOnce sync.Once
	baseHandler := srv.httpServer.Handler
	srv.httpServer.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/events" && r.Method == http.MethodGet {
			bw := newBlockingServerSSEWriter(w)
			go func() {
				<-bw.blockingCh
				sseBlockedOnce.Do(func() { close(sseBlocked) })
			}()
			baseHandler.ServeHTTP(bw, r)
			return
		}
		baseHandler.ServeHTTP(w, r)
	})

	slowStarted := make(chan struct{})
	allowSlowFinish := make(chan struct{})
	srv.Mux().HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
		close(slowStarted)
		select {
		case <-allowSlowFinish:
		case <-r.Context().Done():
			http.Error(w, "unexpected request cancellation", http.StatusRequestTimeout)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ordinary request finished"))
	})

	serverCtx, cancelServer := context.WithCancel(context.Background())
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- srv.Run(serverCtx)
	}()

	baseURL := srv.URL()

	// 1. Open SSE stream and emit an event whose flush blocks mid-write.
	sseResp, err := http.Get(baseURL + "/api/v1/events")
	if err != nil {
		t.Fatalf("GET /api/v1/events: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", sseResp.StatusCode)
	}
	select {
	case <-stubEvents.attached:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE attach")
	}

	stubEvents.sendCh <- app.StreamEvent{
		ID:   "99",
		Name: "job.started",
		Data: json.RawMessage(`{"sequence":99}`),
	}
	select {
	case <-sseBlocked:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE flush to enter blocked state")
	}

	sseEOF := make(chan error, 1)
	go func() {
		_, readErr := io.ReadAll(sseResp.Body)
		sseEOF <- readErr
	}()

	// 2. Start an ordinary in-flight request that must survive shutdown cancellation until released.
	type slowResult struct {
		status int
		body   string
		err    error
	}
	slowCh := make(chan slowResult, 1)
	go func() {
		resp, reqErr := http.Get(baseURL + "/slow")
		if reqErr != nil {
			slowCh <- slowResult{err: reqErr}
			return
		}
		defer resp.Body.Close()
		b, readErr := io.ReadAll(resp.Body)
		slowCh <- slowResult{status: resp.StatusCode, body: string(b), err: readErr}
	}()
	select {
	case <-slowStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for /slow to start")
	}

	// 3. Cancel serverCtx; blocked SSE write must abort immediately while /slow keeps running.
	cancelServer()
	select {
	case readErr := <-sseEOF:
		if readErr != nil && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			t.Fatalf("aborted SSE ReadAll error = %v, want nil or unexpected EOF", readErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocked SSE stream to finish during shutdown")
	}
	select {
	case res := <-slowCh:
		t.Fatalf("/slow finished prematurely during shutdown: %+v", res)
	case srvErr := <-serverDone:
		t.Fatalf("srv.Run exited before /slow finished: %v", srvErr)
	case <-time.After(50 * time.Millisecond):
	}

	// 4. Release /slow and verify clean completion.
	close(allowSlowFinish)
	select {
	case res := <-slowCh:
		if res.err != nil || res.status != http.StatusOK || res.body != "ordinary request finished" {
			t.Fatalf("/slow result = %+v, want 200 'ordinary request finished'", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for /slow response")
	}
	select {
	case srvErr := <-serverDone:
		if srvErr != nil {
			t.Fatalf("srv.Run returned error: %v, want nil", srvErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for srv.Run to finish cleanly")
	}
}

type aud001SessionSpy struct {
	calls atomic.Int64
}

func (s *aud001SessionSpy) Login(_ context.Context, _ app.LoginRequest) (*app.LoginResult, error) {
	s.calls.Add(1)
	return nil, app.ErrUnauthorized
}

type aud001SetupSpy struct {
	sealed      atomic.Bool
	createCalls atomic.Int64
	sealErr     error
}

func (s *aud001SetupSpy) IsSetupSealed(context.Context) (bool, error) {
	return s.sealed.Load(), s.sealErr
}

func (s *aud001SetupSpy) SetupInitialAdmin(_ context.Context, req app.SetupAdminRequest) (*domain.User, error) {
	s.createCalls.Add(1)
	return &domain.User{ID: "u-1", Username: req.Username}, nil
}

func TestServer_PublicAuthBodyLimitsAndDeadline(t *testing.T) {
	sessionSpy := &aud001SessionSpy{}
	setupSpy := &aud001SetupSpy{}
	reg := module.NewRegistry()
	if err := reg.Register(openapi.NewModule(&app.Services{Session: sessionSpy, Setup: setupSpy})); err != nil {
		t.Fatalf("register openapi: %v", err)
	}
	srv, err := NewServer(ServerOptions{
		Config:   &config.Config{Host: "127.0.0.1", Port: 0},
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if srv.httpServer.ReadTimeout != 0 || srv.httpServer.WriteTimeout != 0 {
		t.Fatalf("unexpected listener-wide timeouts: ReadTimeout=%v WriteTimeout=%v", srv.httpServer.ReadTimeout, srv.httpServer.WriteTimeout)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Run(ctx) }()

	// 1. Oversized login (streaming large synthetic body) is rejected with 413 and zero service calls.
	t.Run("oversized login returns 413 without reaching service", func(t *testing.T) {
		overBody := `{"username":"x","password":"` + strings.Repeat("A", 128<<10) + `"}`
		req, err := http.NewRequest(http.MethodPost, srv.URL()+"/api/v1/auth/login", strings.NewReader(overBody))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST login: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("status=%d want=413", resp.StatusCode)
		}
		if !resp.Close {
			t.Fatalf("expected Connection: close on 413 login response")
		}
		if sessionSpy.calls.Load() != 0 {
			t.Fatalf("Session.Login called %d times on oversized body", sessionSpy.calls.Load())
		}
	})

	// 2. Oversized unsealed setup is rejected with 413 and zero SetupInitialAdmin calls.
	t.Run("oversized setup returns 413 without reaching service", func(t *testing.T) {
		overBody := `{"setup_token":"tok","username":"x","password":"` + strings.Repeat("A", 16<<10) + `"}`
		req, err := http.NewRequest(http.MethodPost, srv.URL()+"/api/v1/auth/setup", strings.NewReader(overBody))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST setup: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("status=%d want=413", resp.StatusCode)
		}
		if !resp.Close {
			t.Fatalf("expected Connection: close on 413 setup response")
		}
		if setupSpy.createCalls.Load() != 0 {
			t.Fatalf("SetupInitialAdmin called %d times on oversized body", setupSpy.createCalls.Load())
		}
	})

	// 3. Real default 10s body-read deadline fires on both login and setup over TCP (concurrently).
	t.Run("stalled login and setup hit default 10s read deadline and return 408", func(t *testing.T) {
		type res struct {
			path    string
			status  int
			elapsed time.Duration
			err     error
		}
		results := make(chan res, 2)
		for _, path := range []string{"/api/v1/auth/login", "/api/v1/auth/setup"} {
			go func(p string) {
				conn, dialErr := net.Dial("tcp", srv.Addr())
				if dialErr != nil {
					results <- res{path: p, err: dialErr}
					return
				}
				defer conn.Close()
				start := time.Now()
				_, writeErr := io.WriteString(conn, "POST "+p+" HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 1073741824\r\n\r\n{\"username\":\"x\",\"password\":\"")
				if writeErr != nil {
					results <- res{path: p, err: writeErr}
					return
				}
				if err := conn.SetReadDeadline(time.Now().Add(12 * time.Second)); err != nil {
					results <- res{path: p, err: err}
					return
				}
				br := bufio.NewReader(conn)
				resp, readErr := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
				if readErr != nil {
					results <- res{path: p, err: readErr}
					return
				}
				_ = resp.Body.Close()
				if !resp.Close {
					results <- res{path: p, err: errors.New("expected Connection: close header")}
					return
				}
				results <- res{path: p, status: resp.StatusCode, elapsed: time.Since(start)}
			}(path)
		}
		for range 2 {
			r := <-results
			if r.err != nil {
				t.Fatalf("%s error: %v", r.path, r.err)
			}
			if r.status != http.StatusRequestTimeout {
				t.Fatalf("%s status=%d want=408", r.path, r.status)
			}
			if r.elapsed < 9*time.Second || r.elapsed > 11500*time.Millisecond {
				t.Fatalf("%s elapsed=%v want ~10s", r.path, r.elapsed)
			}
		}
		if sessionSpy.calls.Load() != 0 || setupSpy.createCalls.Load() != 0 {
			t.Fatalf("stalled bodies reached services: login=%d setup=%d", sessionSpy.calls.Load(), setupSpy.createCalls.Load())
		}
	})

	// 4. Sealed setup returns 403 immediately over TCP before reading oversized/stalled body.
	t.Run("sealed setup returns 403 immediately on stalled huge body", func(t *testing.T) {
		setupSpy.sealed.Store(true)
		conn, err := net.Dial("tcp", srv.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		start := time.Now()
		_, _ = io.WriteString(conn, "POST /api/v1/auth/setup HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 1073741824\r\n\r\n{\"x\":")
		_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		br := bufio.NewReader(conn)
		resp, readErr := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
		if readErr != nil {
			t.Fatalf("read response: %v", readErr)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("status=%d want=403", resp.StatusCode)
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("sealed setup delayed: %v", time.Since(start))
		}
	})
}

type aud001CookieAuth struct{}

func aud001CSRFHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (aud001CookieAuth) Name() string                { return "test-cookie" }
func (aud001CookieAuth) Tier() module.CredentialTier { return module.CredentialTierCookie }
func (aud001CookieAuth) Authenticate(r *http.Request) (module.AuthResult, error) {
	if _, err := r.Cookie("tobiten_session"); errors.Is(err, http.ErrNoCookie) {
		return module.AuthPass(), nil
	} else if err != nil {
		return module.AuthResult{}, err
	}
	p := domain.NewPrincipal(domain.User{ID: "test-user", Username: "reader"}, nil, domain.CredentialKindPassword, "test-credential", nil)
	return module.AuthSuccessCookie(p, aud001CSRFHash("valid-csrf")), nil
}

func TestServer_PublicAuthEarlyRejectionClosesUnreadBody(t *testing.T) {
	session := &aud001SessionSpy{}
	sealed := &aud001SetupSpy{}
	sealed.sealed.Store(true)
	sealFailure := &aud001SetupSpy{sealErr: errors.New("seal status unavailable")}

	for _, subpath := range []string{"", "/tobiten"} {
		t.Run("mount="+subpath, func(t *testing.T) {
			for _, scenario := range []struct {
				name     string
				services *app.Services
				cases    []struct {
					name    string
					method  string
					path    string
					headers string
					status  int
				}
			}{
				{
					name:     "sealed and middleware rejections",
					services: &app.Services{Session: session, Setup: sealed},
					cases: []struct {
						name, method, path, headers string
						status                      int
					}{
						{"sealed setup", http.MethodPost, "/api/v1/auth/setup", "", http.StatusForbidden},
						{"sealed setup with expect continue", http.MethodPost, "/api/v1/auth/setup", "Expect: 100-continue\r\n", http.StatusForbidden},
						{"invalid login credentials", http.MethodPost, "/api/v1/auth/login", "Authorization: nonsense\r\n", http.StatusUnauthorized},
						{"invalid setup credentials", http.MethodPost, "/api/v1/auth/setup", "Authorization: nonsense\r\n", http.StatusUnauthorized},
						{"cross-origin login", http.MethodPost, "/api/v1/auth/login", "Sec-Fetch-Site: cross-site\r\n", http.StatusForbidden},
						{"cross-origin setup", http.MethodPost, "/api/v1/auth/setup", "Sec-Fetch-Site: cross-site\r\n", http.StatusForbidden},
						{"foreign origin login", http.MethodPost, "/api/v1/auth/login", "Origin: https://evil.example\r\n", http.StatusForbidden},
						{"cookie cross-origin login", http.MethodPost, "/api/v1/auth/login", "Cookie: tobiten_session=valid\r\nSec-Fetch-Site: cross-site\r\n", http.StatusForbidden},
						{"cookie cross-origin setup", http.MethodPost, "/api/v1/auth/setup", "Cookie: tobiten_session=valid\r\nSec-Fetch-Site: cross-site\r\n", http.StatusForbidden},
						{"cookie foreign origin login", http.MethodPost, "/api/v1/auth/login", "Cookie: tobiten_session=valid\r\nOrigin: https://evil.example\r\n", http.StatusForbidden},
						{"cookie foreign origin setup", http.MethodPost, "/api/v1/auth/setup", "Cookie: tobiten_session=valid\r\nOrigin: https://evil.example\r\n", http.StatusForbidden},
						{"cookie foreign referer login", http.MethodPost, "/api/v1/auth/login", "Cookie: tobiten_session=valid\r\nReferer: https://evil.example/login\r\n", http.StatusForbidden},
						{"disallowed login method", http.MethodPut, "/api/v1/auth/login", "", http.StatusMethodNotAllowed},
						{"disallowed setup method", http.MethodPatch, "/api/v1/auth/setup", "", http.StatusMethodNotAllowed},
						{"authenticated disallowed login method", http.MethodDelete, "/api/v1/auth/login", "Cookie: tobiten_session=valid\r\nX-CSRF-Token: valid-csrf\r\n", http.StatusMethodNotAllowed},
						{"cookie sealed setup", http.MethodPost, "/api/v1/auth/setup", "Cookie: tobiten_session=valid\r\n", http.StatusForbidden},
						{"cookie CSRF rejection", http.MethodPut, "/api/v1/auth/login", "Cookie: tobiten_session=valid\r\n", http.StatusForbidden},
						{"cookie setup CSRF rejection", http.MethodPatch, "/api/v1/auth/setup", "Cookie: tobiten_session=valid\r\n", http.StatusForbidden},
					},
				},
				{
					name:     "unavailable services",
					services: &app.Services{},
					cases: []struct {
						name, method, path, headers string
						status                      int
					}{
						{"login unavailable", http.MethodPost, "/api/v1/auth/login", "", http.StatusServiceUnavailable},
						{"setup unavailable", http.MethodPost, "/api/v1/auth/setup", "", http.StatusServiceUnavailable},
					},
				},
				{
					name:     "seal status error",
					services: &app.Services{Setup: sealFailure},
					cases: []struct {
						name, method, path, headers string
						status                      int
					}{
						{"seal failure", http.MethodPost, "/api/v1/auth/setup", "", http.StatusInternalServerError},
					},
				},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					reg := module.NewRegistry()
					if err := reg.Register(openapi.NewModule(scenario.services)); err != nil {
						t.Fatal(err)
					}
					srv, err := NewServer(ServerOptions{
						Config:         &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080" + subpath},
						Registry:       reg,
						Authenticators: []module.Authenticator{aud001CookieAuth{}},
					})
					if err != nil {
						t.Fatal(err)
					}
					done := make(chan error, 1)
					go func() { done <- srv.Serve() }()
					t.Cleanup(func() {
						_ = srv.Close()
						if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
							t.Error(err)
						}
					})
					for _, tc := range scenario.cases {
						for _, framing := range []struct{ name, header, partial string }{
							{"short", "Content-Length: 100\r\n", `{"partial":`},
							{"max-drain-256k", "Content-Length: 262144\r\n", `{"partial":`},
							{"chunked", "Transfer-Encoding: chunked\r\n", "1\r\n{\r\n"},
						} {
							t.Run(tc.name+"/"+framing.name, func(t *testing.T) {
								conn, err := net.Dial("tcp", srv.Addr())
								if err != nil {
									t.Fatal(err)
								}
								defer conn.Close()
								partial := framing.partial
								if strings.Contains(tc.headers, "Expect: 100-continue") {
									partial = ""
								}
								if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
									t.Fatal(err)
								}
								if _, err := fmt.Fprintf(conn, "%s %s%s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n%s%s\r\n%s", tc.method, subpath, tc.path, tc.headers, framing.header, partial); err != nil {
									t.Fatal(err)
								}
								reader := bufio.NewReader(conn)
								resp, err := http.ReadResponse(reader, &http.Request{Method: tc.method})
								if err != nil {
									t.Fatalf("read final response with unread body: %v", err)
								}
								_, err = io.Copy(io.Discard, resp.Body)
								_ = resp.Body.Close()
								if err != nil || resp.StatusCode != tc.status || !resp.Close {
									t.Fatalf("status=%d close=%v error=%v want status=%d close=true", resp.StatusCode, resp.Close, err, tc.status)
								}
								if _, err := reader.ReadByte(); err == nil {
									t.Fatal("unread request connection still open")
								} else if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
									t.Fatalf("server remains blocked draining the request: %v", err)
								}
							})
						}
					}
				})
			}
		})
	}
	if session.calls.Load() != 0 || sealed.createCalls.Load() != 0 || sealFailure.createCalls.Load() != 0 {
		t.Fatal("early rejection reached a credential or setup mutation service")
	}
}

type zeroTransferReader struct{}

func (zeroTransferReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

type transferTestAuth struct {
	principal *domain.Principal
}

func (a transferTestAuth) Name() string { return "transfer-test-auth" }
func (a transferTestAuth) Authenticate(*http.Request) (module.AuthResult, error) {
	return module.AuthSuccess(a.principal), nil
}

type transferProbeModule struct {
	prefix    string
	doneCh    chan transfer.Result
	sseReady  chan struct{}
	sseStop   chan struct{}
	sseResult chan error
}

func (m *transferProbeModule) Name() string { return "transfer-probe" }
func (m *transferProbeModule) RouteMounts() []module.RouteMount {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /probe/media", func(w http.ResponseWriter, r *http.Request) {
		ctx := transfer.WithPolicy(r.Context(), transfer.Policy{
			IdleWriteTimeout: 120 * time.Millisecond,
			MediaMaxDuration: 250 * time.Millisecond,
		})
		sess := transfer.Start(w, r.WithContext(ctx), transfer.MediaOptions(ctx))
		sess.Header().Set("Content-Type", "image/jpeg")
		sess.WriteHeader(http.StatusOK)
		res := sess.Copy(io.LimitReader(zeroTransferReader{}, 16<<20))
		m.doneCh <- res
		if res.Reason == transfer.ReasonRetentionExceeded || res.Reason == transfer.ReasonFlushError {
			panic(http.ErrAbortHandler)
		}
	})
	mux.HandleFunc("GET /probe/sse", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: hello\n\n")
		rc := http.NewResponseController(w)
		if err := rc.Flush(); err != nil {
			m.sseResult <- err
			return
		}
		close(m.sseReady)
		select {
		case <-m.sseStop:
		case <-r.Context().Done():
			m.sseResult <- r.Context().Err()
			return
		}
		_, err := io.WriteString(w, "data: still-alive\n\n")
		if err == nil {
			err = rc.Flush()
		}
		m.sseResult <- err
	})
	return []module.RouteMount{{
		ModuleName: m.Name(),
		Prefix:     m.prefix,
		Handler:    mux,
	}}
}

func TestServer_TransferUnwrapThroughMiddlewareAndSubPath_SSEUnaffected(t *testing.T) {
	probe := &transferProbeModule{
		prefix:    "/probe",
		doneCh:    make(chan transfer.Result, 1),
		sseReady:  make(chan struct{}),
		sseStop:   make(chan struct{}),
		sseResult: make(chan error, 1),
	}
	reg := module.NewRegistry()
	if err := reg.Register(probe); err != nil {
		t.Fatalf("register probe: %v", err)
	}
	srv, err := NewServer(ServerOptions{
		Config: &config.Config{
			Host:    "127.0.0.1",
			Port:    0,
			BaseURL: "https://reader.example/sub",
		},
		Registry: reg,
		Authenticators: []module.Authenticator{
			transferTestAuth{principal: domain.NewPrincipal(
				domain.User{ID: "u-1", Username: "reader"},
				[]domain.Role{domain.BuiltInRoles()[1]},
				domain.CredentialKindPassword,
				"c-1",
				nil,
			)},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", srv.Addr(), 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Start an SSE stream on the same mounted server; it must stay alive past the media deadline.
	sseResp, err := http.Get(srv.URL() + "/sub/probe/sse")
	if err != nil {
		t.Fatalf("GET sse: %v", err)
	}
	defer sseResp.Body.Close()
	<-probe.sseReady

	// Stalled media request through RequestLogger + fallbackRecorder (sub-path mount) hits deadline.
	c, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.(*net.TCPConn).SetReadBuffer(4096)
	if _, err := io.WriteString(c, "GET /sub/probe/media HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case res := <-probe.doneCh:
		if res.OK() || !transfer.IsTimeout(res.Err) {
			t.Fatalf("sub-path stalled media result = %+v, want timeout", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sub-path stalled media request did not time out through middleware/fallbackRecorder chain")
	}

	// SSE stream remained open and delivers its second event cleanly.
	close(probe.sseStop)
	if err := <-probe.sseResult; err != nil {
		t.Fatalf("SSE stream affected by media transfer deadline: %v", err)
	}
	body, err := io.ReadAll(sseResp.Body)
	if err != nil || !strings.Contains(string(body), "data: still-alive") {
		t.Fatalf("SSE body = (%q, %v), want second event", body, err)
	}
}
