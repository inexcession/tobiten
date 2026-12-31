package openapi

import (
	"net/http"
	"net/url"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

// URLBuilder formats absolute links using the server's configured TOBITEN_BASE_URL
// (ADR-0005, ADR-0020 §6). Implemented by *internal/api.URLBuilder.
type URLBuilder interface {
	URL(ref string) string
	URLWithQuery(ref string, query url.Values) string
}

// Module implements the native REST API module under /api/v1 (ADR-0005, ADR-0018).
type Module struct {
	services   *app.Services
	urlBuilder URLBuilder
	router     http.Handler
}

// SetURLBuilder attaches the configured URL builder used for generated absolute links.
func (m *Module) SetURLBuilder(ub URLBuilder) {
	if m == nil {
		return
	}
	m.urlBuilder = ub
}

// NewModule constructs a new native REST API module wired with application services.
// If services (or services.Admin) is nil, endpoints fail closed / return 503 Service Unavailable.
func NewModule(services *app.Services) *Module {
	m := &Module{
		services: services,
	}
	m.router = m.buildRouter()
	return m
}

// Name returns the canonical module name for the native REST API (ADR-0018 §1).
func (m *Module) Name() string {
	return "openapi"
}

// RouteMounts declares HTTP routes under /api/v1 provided by this module.
func (m *Module) RouteMounts() []module.RouteMount {
	return []module.RouteMount{
		{
			ModuleName: "openapi",
			Prefix:     "/api/v1",
			Handler:    m.router,
		},
	}
}

func (m *Module) buildRouter() http.Handler {
	ops := m.operations()
	if err := ValidateOperations(ops); err != nil {
		panic("invalid native openapi operation declarations: " + err.Error())
	}

	mux := http.NewServeMux()
	publicMethods := make(map[string]map[string]bool)

	for _, op := range ops {
		if op.Handler == nil {
			panic("missing handler for native operation: " + op.ID)
		}
		mux.HandleFunc(op.Pattern(), op.Handler)
		if op.Access.Public {
			if publicMethods[op.Path] == nil {
				publicMethods[op.Path] = make(map[string]bool)
			}
			publicMethods[op.Path][op.Method] = true
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if allowed, isPublicPath := publicMethods[r.URL.Path]; isPublicPath {
			w = middleware.GuardPublicAuthBody(w, r)
			if allowed[r.Method] {
				mux.ServeHTTP(w, r)
				return
			}
			// Only declared public methods (POST) are registered on /auth/login and /auth/setup;
			// let ServeMux answer 405 for safe methods (e.g. direct module GET/HEAD calls) while
			// failing closed on any other unsafe method without a verified Principal and CSRF check.
			if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
				mux.ServeHTTP(w, r)
				return
			}
		}

		p, ok := domain.PrincipalFromContext(r.Context())
		if !ok || p == nil {
			middleware.WriteUnauthorized(w, r)
			return
		}
		if middleware.IsCSRFUnverified(r.Context()) {
			middleware.WriteForbidden(w, r, "invalid csrf token")
			return
		}
		mux.ServeHTTP(w, r)
	})
}
