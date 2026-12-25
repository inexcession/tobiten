package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/api/openapi"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/module"
)

// DefaultShutdownTimeout is the maximum duration to wait for in-flight requests
// to complete during graceful shutdown.
const DefaultShutdownTimeout = 10 * time.Second

// ServerOptions configures the Tobiten HTTP server.
type ServerOptions struct {
	Config         *config.Config
	Logger         *slog.Logger
	Listener       net.Listener           // optional; if nil, binds Config.Host:Config.Port
	Registry       module.Registry        // optional; if nil, module.NewRegistry() is used
	Authenticators []module.Authenticator // optional; test-injected authenticators
}

// Server represents the Tobiten HTTP server daemon.
type Server struct {
	cfg            *config.Config
	logger         *slog.Logger
	listener       net.Listener
	httpServer     *http.Server
	mux            *http.ServeMux
	urlBuilder     *URLBuilder
	registry       module.Registry
	shutdownCtx    context.Context
	cancelShutdown context.CancelFunc
}

// NewServer initializes a new Server with configured routes and middleware.
func NewServer(opts ServerOptions) (*Server, error) {
	return NewServerContext(context.Background(), opts)
}

// NewServerContext initializes a new Server with configured routes and middleware,
// honoring ctx when constructing the production TCP listener.
// Injected listeners in opts.Listener are used as provided.
func NewServerContext(ctx context.Context, opts ServerOptions) (*Server, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.Config == nil {
		return nil, errors.New("server config is required")
	}
	cfg := opts.Config

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	baseURL := cfg.BaseURL
	if baseURL == "" {
		baseURL = config.DefaultBaseURL
	}
	ub, err := NewURLBuilder(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid base URL: %w", err)
	}

	reg := opts.Registry
	if reg == nil {
		reg = module.NewRegistry()
		_ = reg.Register(NewSystemModule())
		_ = reg.Register(openapi.NewModule(nil))
	} else if reg.Module("system") == nil {
		_ = reg.Register(NewSystemModule())
	}
	reg.ApplyConfig(cfg)

	listener := opts.Listener
	if listener == nil {
		addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("failed to listen on %s: %w", addr, err)
		}
		var lc net.ListenConfig
		ln, err := lc.Listen(ctx, "tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("failed to listen on %s: %w", addr, err)
		}
		listener = ln
	}

	mux := http.NewServeMux()

	// Mount module routes from registry (ADR-0018 §1, ADR-0020 §6).
	// Core liveness (/healthz) and native REST (/api/v1) resolve through the registry.
	mountModuleRoutes(mux, reg, ub, logger)

	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())

	// Wrap root router with global RequestLogger, shutdown stream context, URLBuilder, and Auth middleware (ADR-0006 §1, ADR-0018 S1)
	authOpts := middleware.AuthOptions{
		Registry:        reg,
		Authenticators:  opts.Authenticators,
		SubPathResolver: ub,
		OriginResolver:  ub,
		ResolveModule:   resolveMountedModule(mux, ub),
		Logger:          logger,
	}
	inner := URLBuilderMiddleware(ub)(
		middleware.Auth(authOpts)(mux),
	)
	withShutdown := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inner.ServeHTTP(w, r.WithContext(middleware.WithShutdownContext(r.Context(), shutdownCtx)))
	})
	handler := middleware.RequestLogger(logger)(withShutdown)

	httpServer := &http.Server{
		Addr:              listener.Addr().String(),
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	return &Server{
		cfg:            cfg,
		logger:         logger,
		listener:       listener,
		httpServer:     httpServer,
		mux:            mux,
		urlBuilder:     ub,
		registry:       reg,
		shutdownCtx:    shutdownCtx,
		cancelShutdown: cancelShutdown,
	}, nil
}

// stripSubPath wraps h to strip the base URL's sub-path from incoming requests.
// It consistently strips the decoded Path and escaped RawPath so encoded bases
// (such as %20 and %2F) do not cause 404s (ADR-0020 §6).
func stripSubPath(ub *URLBuilder, h http.Handler) http.Handler {
	if ub == nil || ub.SubPath() == "" {
		return h
	}

	decodedSubPath := ub.SubPathDecoded()
	escapedSubPath := ub.SubPath()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, decodedSubPath)
		if len(p) >= len(r.URL.Path) {
			http.NotFound(w, r)
			return
		}

		var rp string
		if r.URL.RawPath != "" {
			rp = strings.TrimPrefix(r.URL.RawPath, escapedSubPath)
			if len(rp) >= len(r.URL.RawPath) {
				http.NotFound(w, r)
				return
			}
		}

		if p == "" {
			p = "/"
		}
		if r.URL.RawPath != "" && rp == "" {
			rp = "/"
		}

		r2 := new(http.Request)
		*r2 = *r
		r2.URL = new(url.URL)
		*r2.URL = *r.URL
		r2.URL.Path = p
		r2.URL.RawPath = rp
		h.ServeHTTP(w, r2)
	})
}

type routeEntry struct {
	moduleName string
	isDirect   bool
	handler    http.Handler
}

type compositeHandler struct {
	entries []routeEntry
}

func (c *compositeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if len(c.entries) == 0 {
		http.NotFound(w, r)
		return
	}
	if len(c.entries) == 1 {
		c.entries[0].handler.ServeHTTP(w, r)
		return
	}

	var first404 *fallbackRecorder

	for i, e := range c.entries {
		if i == len(c.entries)-1 && first404 == nil {
			e.handler.ServeHTTP(w, r)
			return
		}

		rec := newFallbackRecorder(w)
		e.handler.ServeHTTP(rec, r)
		if !rec.is404 {
			rec.flush()
			return
		}
		if first404 == nil {
			first404 = rec
		}
	}

	if first404 != nil {
		first404.flush()
	}
}

func (c *compositeHandler) resolvedModule(r *http.Request, ub *URLBuilder) string {
	var resolved string
	for _, e := range c.entries {
		if !e.isDirect && !matchesSubPath(r, ub) {
			continue
		}
		if resolved == "" {
			resolved = e.moduleName
			continue
		}
		if resolved != e.moduleName {
			// Ambiguous across distinct modules: fail closed so adapter credentials cannot leak.
			return ""
		}
	}
	return resolved
}

func matchesSubPath(r *http.Request, ub *URLBuilder) bool {
	if r == nil || r.URL == nil || ub == nil || ub.SubPath() == "" {
		return true
	}
	if !strings.HasPrefix(r.URL.Path, ub.SubPathDecoded()) {
		return false
	}
	if strings.Contains(strings.ToUpper(ub.SubPath()), "%2F") && r.URL.RawPath == "" {
		return false
	}
	if r.URL.RawPath != "" && !strings.HasPrefix(r.URL.RawPath, ub.SubPath()) {
		return false
	}
	return true
}

func resolveMountedModule(mux *http.ServeMux, ub *URLBuilder) func(r *http.Request) string {
	return func(r *http.Request) string {
		if mux == nil || r == nil {
			return ""
		}
		h, pattern := mux.Handler(r)
		if pattern == "" {
			return ""
		}
		ch, ok := h.(*compositeHandler)
		if !ok {
			return ""
		}
		return ch.resolvedModule(r, ub)
	}
}

type fallbackRecorder struct {
	underlying    http.ResponseWriter
	header        http.Header
	buf           bytes.Buffer
	statusCode    int
	is404         bool
	written       bool
	passedThrough bool
}

func newFallbackRecorder(w http.ResponseWriter) *fallbackRecorder {
	return &fallbackRecorder{
		underlying: w,
		header:     make(http.Header),
		statusCode: http.StatusOK,
	}
}

func (r *fallbackRecorder) Header() http.Header {
	if r.passedThrough {
		return r.underlying.Header()
	}
	return r.header
}

func (r *fallbackRecorder) copyHeadersToUnderlying() {
	dst := r.underlying.Header()
	for k, vv := range r.header {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
	clear(r.header)
}

func (r *fallbackRecorder) WriteHeader(statusCode int) {
	if r.written {
		return
	}
	if statusCode >= 100 && statusCode <= 199 && statusCode != http.StatusSwitchingProtocols {
		if !r.passedThrough {
			r.copyHeadersToUnderlying()
			r.passedThrough = true
		}
		r.underlying.WriteHeader(statusCode)
		return
	}
	r.written = true
	r.statusCode = statusCode
	if statusCode == http.StatusNotFound && !r.passedThrough {
		r.is404 = true
		return
	}
	if !r.passedThrough {
		r.copyHeadersToUnderlying()
		r.passedThrough = true
	}
	r.underlying.WriteHeader(statusCode)
}

func (r *fallbackRecorder) Write(b []byte) (int, error) {
	if !r.written {
		r.WriteHeader(http.StatusOK)
	}
	if r.passedThrough {
		return r.underlying.Write(b)
	}
	return r.buf.Write(b)
}

func (r *fallbackRecorder) Flush() {
	_ = r.FlushError()
}

// FlushError forwards flushes after pass-through so http.ResponseController
// observes real underlying flush errors.
func (r *fallbackRecorder) FlushError() error {
	if !r.written {
		r.WriteHeader(http.StatusOK)
	}
	if !r.passedThrough {
		return nil
	}
	return http.NewResponseController(r.underlying).Flush()
}

func (r *fallbackRecorder) Unwrap() http.ResponseWriter {
	return r.underlying
}

func (r *fallbackRecorder) flush() {
	if r.passedThrough {
		return
	}
	r.copyHeadersToUnderlying()
	r.underlying.WriteHeader(r.statusCode)
	if r.buf.Len() > 0 {
		_, _ = r.underlying.Write(r.buf.Bytes())
	}
}

// mountModuleRoutes registers routes from enabled modules in the registry onto mux.
// It ensures module routes agree with generated public URLs and sub-path reverse proxies (ADR-0020 §6),
// and composes direct and BASE_URL-prefixed aliases without duplicate ServeMux pattern panics (ADR-0018 §1).
func mountModuleRoutes(mux *http.ServeMux, reg module.Registry, ub *URLBuilder, logger *slog.Logger) {
	if reg == nil {
		return
	}

	patternHandlers := make(map[string]*compositeHandler)

	registerPattern := func(pattern string, moduleName string, h http.Handler, isDirect bool) {
		entry := routeEntry{
			moduleName: moduleName,
			isDirect:   isDirect,
			handler:    h,
		}
		if comp, exists := patternHandlers[pattern]; exists {
			if isDirect {
				// Direct module routes precede subpath aliases in fallback resolution order
				comp.entries = append([]routeEntry{entry}, comp.entries...)
			} else {
				comp.entries = append(comp.entries, entry)
			}
		} else {
			comp := &compositeHandler{entries: []routeEntry{entry}}
			patternHandlers[pattern] = comp
			mux.Handle(pattern, comp)
		}
	}

	for _, mount := range reg.Routes() {
		prefix := "/" + strings.Trim(mount.Prefix, "/")
		handler := mount.Handler
		if handler == nil {
			continue
		}

		moduleName := mount.ModuleName
		if moduleName != "system" && moduleName != "openapi" {
			handler = middleware.RequirePrincipal(handler)
		}
		guardedHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !reg.IsEnabled(moduleName) {
				http.NotFound(w, r)
				return
			}
			handler.ServeHTTP(w, r)
		})

		logger.Debug("mounting module route",
			slog.String("module", moduleName),
			slog.String("prefix", prefix),
		)

		if prefix == "/" {
			registerPattern("/", moduleName, guardedHandler, true)
			if ub != nil && ub.SubPath() != "" {
				subPath := ub.SubPath()
				subPathHandler := stripSubPath(ub, guardedHandler)
				registerPattern(subPath, moduleName, subPathHandler, false)
				registerPattern(subPath+"/", moduleName, subPathHandler, false)
			}
			continue
		}

		registerPattern(prefix, moduleName, guardedHandler, true)
		registerPattern(prefix+"/", moduleName, guardedHandler, true)

		if ub != nil && ub.SubPath() != "" {
			subPrefix := ub.Path(prefix)
			subPrefixHandler := stripSubPath(ub, guardedHandler)
			registerPattern(subPrefix, moduleName, subPrefixHandler, false)
			registerPattern(subPrefix+"/", moduleName, subPrefixHandler, false)
		}
	}
}

// Addr returns the network address the server is listening on.
func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.httpServer.Addr
}

// URL returns the listener-derived local HTTP base URL to communicate with this server in tests.
// Do not use this or Server.Addr() to build public links; use PublicURL() or URLBuilder() instead (ADR-0014 §2, ADR-0020 §6).
func (s *Server) URL() string {
	addr := s.Addr()
	host, port, err := net.SplitHostPort(addr)
	if err == nil {
		if host == "" || host == "0.0.0.0" || host == "::" {
			host = "127.0.0.1"
		}
		return "http://" + net.JoinHostPort(host, port)
	}
	return "http://" + addr
}

// URLBuilder returns the URLBuilder configured for this server.
func (s *Server) URLBuilder() *URLBuilder {
	return s.urlBuilder
}

// BaseURL returns the configured public base URL without trailing slashes.
func (s *Server) BaseURL() string {
	return s.urlBuilder.BaseURL()
}

// PublicURL builds an absolute public URL using the server's configured TOBITEN_BASE_URL.
// It never consults the listener address, server port, or forwarded headers (ADR-0014 §2, ADR-0020 §6).
func (s *Server) PublicURL(ref string) string {
	return s.urlBuilder.URL(ref)
}

// Mux returns the underlying *http.ServeMux used by the server.
func (s *Server) Mux() *http.ServeMux {
	return s.mux
}

// Registry returns the module registry wired to this server.
func (s *Server) Registry() module.Registry {
	return s.registry
}

// Handler returns the root HTTP handler of the server (including middleware).
func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}

// Serve starts accepting connections on the server's listener.
// It blocks until the server is closed or Shutdown is invoked.
// On clean shutdown, it returns http.ErrServerClosed.
func (s *Server) Serve() error {
	return s.httpServer.Serve(s.listener)
}

// Shutdown gracefully shuts down the server without interrupting active ordinary requests,
// signalling long-lived streaming handlers (such as SSE) to finish and waiting until ctx
// expires for in-flight requests to complete.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.cancelShutdown != nil {
		s.cancelShutdown()
	}
	return s.httpServer.Shutdown(ctx)
}

// Close immediately closes the listener and active connections.
func (s *Server) Close() error {
	if s.cancelShutdown != nil {
		s.cancelShutdown()
	}
	return s.httpServer.Close()
}

// Run serves incoming requests until ctx is cancelled, at which point it initiates
// graceful shutdown with DefaultShutdownTimeout.
func (s *Server) Run(ctx context.Context) error {
	if s.cancelShutdown != nil {
		defer s.cancelShutdown()
	}
	errCh := make(chan error, 1)
	go func() {
		s.logger.Info("starting http server",
			slog.String("addr", s.Addr()),
		)
		if err := s.Serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		s.logger.Info("shutting down http server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), DefaultShutdownTimeout)
		defer cancel()
		if err := s.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("http server shutdown: %w", err)
		}
		s.logger.Info("http server stopped cleanly")
		return nil
	}
}
