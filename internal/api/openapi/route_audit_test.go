package openapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/openapi"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

type expectedRoute struct {
	Method                string   `json:"method"`
	Path                  string   `json:"path"`
	OperationID           string   `json:"operation_id"`
	Public                bool     `json:"public"`
	AllCurrentPermissions bool     `json:"all_current_permissions"`
	RequiredPermissions   []string `json:"required_permissions"`
	Statuses              []string `json:"statuses"`
	SuccessMediaTypes     []string `json:"success_media_types"`
}

type expectedInventory struct {
	ExplicitCount    int             `json:"explicit_count"`
	DerivedHEADCount int             `json:"derived_head_count"`
	Routes           []expectedRoute `json:"routes"`
}

func loadExpectedInventory(t *testing.T) expectedInventory {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("contract_testdata", "expected_routes.json"))
	if err != nil {
		t.Fatalf("read independent expectation: %v", err)
	}
	var inv expectedInventory
	if err := json.Unmarshal(raw, &inv); err != nil {
		t.Fatalf("parse independent expectation: %v", err)
	}
	return inv
}

func auditDocumentAgainstInventory(doc *openapi.Document, inv expectedInventory) error {
	if doc.OperationCounts.Explicit != inv.ExplicitCount {
		return fmt.Errorf("explicit count = %d, want %d", doc.OperationCounts.Explicit, inv.ExplicitCount)
	}
	if doc.OperationCounts.DerivedHEAD != inv.DerivedHEADCount {
		return fmt.Errorf("derived HEAD count = %d, want %d", doc.OperationCounts.DerivedHEAD, inv.DerivedHEADCount)
	}

	actualExplicit := make(map[string]openapi.OperationObject)
	actualDerived := make(map[string]openapi.OperationObject)
	seenIDs := make(map[string]string)

	for p, item := range doc.Paths {
		for method, obj := range item {
			key := strings.ToUpper(method) + " " + p
			if prev, dup := seenIDs[obj.OperationID]; dup {
				return fmt.Errorf("duplicate operationId %q on %s and %s", obj.OperationID, prev, key)
			}
			seenIDs[obj.OperationID] = key
			if obj.DerivedHEAD {
				actualDerived[key] = obj
			} else {
				actualExplicit[key] = obj
			}
		}
	}

	if len(actualExplicit) != inv.ExplicitCount {
		return fmt.Errorf("materialized explicit count = %d, want %d", len(actualExplicit), inv.ExplicitCount)
	}
	if len(actualDerived) != inv.DerivedHEADCount {
		return fmt.Errorf("materialized derived HEAD count = %d, want %d", len(actualDerived), inv.DerivedHEADCount)
	}

	wantKeys := make(map[string]expectedRoute, len(inv.Routes))
	for _, r := range inv.Routes {
		key := r.Method + " " + r.Path
		wantKeys[key] = r
		obj, ok := actualExplicit[key]
		if !ok {
			return fmt.Errorf("missing expected operation %s", key)
		}
		if obj.OperationID != r.OperationID {
			return fmt.Errorf("%s operationId = %q, want %q", key, obj.OperationID, r.OperationID)
		}
		if obj.Access.Public != r.Public {
			return fmt.Errorf("%s public = %v, want %v", key, obj.Access.Public, r.Public)
		}
		if r.Public && len(obj.Security) != 0 {
			return fmt.Errorf("%s public operation must have empty security array, got %#v", key, obj.Security)
		}
		if !r.Public && len(obj.Security) == 0 {
			return fmt.Errorf("%s authenticated operation missing security requirements", key)
		}
		if obj.Access.AllCurrentPermissions != r.AllCurrentPermissions {
			return fmt.Errorf("%s all_current_permissions = %v, want %v", key, obj.Access.AllCurrentPermissions, r.AllCurrentPermissions)
		}
		gotPerms := slices.Clone(obj.Access.RequiredPermissions)
		wantPerms := slices.Clone(r.RequiredPermissions)
		sort.Strings(gotPerms)
		sort.Strings(wantPerms)
		if (len(gotPerms) > 0 || len(wantPerms) > 0) && !reflect.DeepEqual(gotPerms, wantPerms) {
			return fmt.Errorf("%s required_permissions = %v, want %v", key, gotPerms, wantPerms)
		}

		var gotStatuses []string
		for code := range obj.Responses {
			gotStatuses = append(gotStatuses, code)
		}
		sort.Strings(gotStatuses)
		wantStatuses := slices.Clone(r.Statuses)
		sort.Strings(wantStatuses)
		if !reflect.DeepEqual(gotStatuses, wantStatuses) {
			return fmt.Errorf("%s statuses = %v, want %v", key, gotStatuses, wantStatuses)
		}

		successCode := wantStatuses[0]
		var gotMedia []string
		for mt := range obj.Responses[successCode].Content {
			gotMedia = append(gotMedia, mt)
		}
		sort.Strings(gotMedia)
		wantMedia := slices.Clone(r.SuccessMediaTypes)
		sort.Strings(wantMedia)
		if (len(gotMedia) > 0 || len(wantMedia) > 0) && !reflect.DeepEqual(gotMedia, wantMedia) {
			return fmt.Errorf("%s success media types = %v, want %v", key, gotMedia, wantMedia)
		}

		if r.Method == http.MethodGet {
			headKey := "HEAD " + r.Path
			headObj, ok := actualDerived[headKey]
			if !ok {
				return fmt.Errorf("missing derived HEAD operation for %s", key)
			}
			for code, resp := range headObj.Responses {
				if len(resp.Content) != 0 {
					return fmt.Errorf("%s response %s unexpectedly includes body content", headKey, code)
				}
			}
		}
	}

	for key := range actualExplicit {
		if _, ok := wantKeys[key]; !ok {
			return fmt.Errorf("unexpected extra explicit operation %s", key)
		}
	}
	return nil
}

func TestNativeRouteAudit_MatchesIndependentExpectation(t *testing.T) {
	inv := loadExpectedInventory(t)
	doc, err := openapi.NewModule(nil).GenerateOpenAPI()
	if err != nil {
		t.Fatalf("GenerateOpenAPI: %v", err)
	}
	if err := auditDocumentAgainstInventory(doc, inv); err != nil {
		t.Fatalf("route audit failed: %v", err)
	}
}

func TestNativeRouteAudit_DetectsMutations(t *testing.T) {
	inv := loadExpectedInventory(t)

	t.Run("missing operation", func(t *testing.T) {
		doc, err := openapi.NewModule(nil).GenerateOpenAPI()
		if err != nil {
			t.Fatal(err)
		}
		delete(doc.Paths["/api/v1/admin/system/diagnostics"], "get")
		if err := auditDocumentAgainstInventory(doc, inv); err == nil {
			t.Fatal("expected missing operation failure")
		}
	})

	t.Run("changed verb", func(t *testing.T) {
		doc, err := openapi.NewModule(nil).GenerateOpenAPI()
		if err != nil {
			t.Fatal(err)
		}
		op := doc.Paths["/api/v1/libraries/{id}/scan"]["post"]
		delete(doc.Paths["/api/v1/libraries/{id}/scan"], "post")
		doc.Paths["/api/v1/libraries/{id}/scan"]["put"] = op
		if err := auditDocumentAgainstInventory(doc, inv); err == nil {
			t.Fatal("expected changed verb failure")
		}
	})

	t.Run("extra operation", func(t *testing.T) {
		doc, err := openapi.NewModule(nil).GenerateOpenAPI()
		if err != nil {
			t.Fatal(err)
		}
		doc.Paths["/api/v1/extra"] = openapi.PathItem{
			"get": openapi.OperationObject{
				OperationID: "extraGet",
				Security:    []map[string][]string{{"basicAuth": {}}},
				Responses:   map[string]openapi.ResponseObject{"200": {Description: "ok"}},
			},
		}
		if err := auditDocumentAgainstInventory(doc, inv); err == nil {
			t.Fatal("expected extra operation failure")
		}
	})

	t.Run("security mismatch", func(t *testing.T) {
		doc, err := openapi.NewModule(nil).GenerateOpenAPI()
		if err != nil {
			t.Fatal(err)
		}
		op := doc.Paths["/api/v1/libraries"]["get"]
		op.Security = []map[string][]string{}
		doc.Paths["/api/v1/libraries"]["get"] = op
		if err := auditDocumentAgainstInventory(doc, inv); err == nil {
			t.Fatal("expected security mismatch failure")
		}
	})

	t.Run("duplicate operation id", func(t *testing.T) {
		doc, err := openapi.NewModule(nil).GenerateOpenAPI()
		if err != nil {
			t.Fatal(err)
		}
		op := doc.Paths["/api/v1/series"]["get"]
		op.OperationID = "listLibraries"
		doc.Paths["/api/v1/series"]["get"] = op
		if err := auditDocumentAgainstInventory(doc, inv); err == nil {
			t.Fatal("expected duplicate operationId failure")
		}
	})
}

type staticAuditAuth struct {
	token     string
	principal *domain.Principal
}

func (a *staticAuditAuth) Name() string                { return "audit-token" }
func (a *staticAuditAuth) Tier() module.CredentialTier { return module.CredentialTierExplicit }
func (a *staticAuditAuth) Authenticate(r *http.Request) (module.AuthResult, error) {
	if r.Header.Get("X-API-Key") != a.token {
		return module.AuthPass(), nil
	}
	return module.AuthSuccess(a.principal), nil
}

func instantiateRoutePath(path string) string {
	r := strings.NewReplacer("{job_id}", "job-1", "{root_id}", "root-1", "{id}", "item-1")
	return r.Replace(path)
}

func TestNativeRouteAudit_MountedRouter(t *testing.T) {
	inv := loadExpectedInventory(t)

	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	_ = reg.Register(openapi.NewModule(app.NewAuthorizingServices(&app.Services{
		SystemDiagnostics: app.NewSystemDiagnosticsService(app.SystemDiagnostics{StorageMode: "postgres"}),
	})))

	// Mount mock compatibility prefixes to confirm they stay separate from the native contract.
	compat := module.NewSimpleModule("compat-mock")
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	compat.Mounts = []module.RouteMount{
		{ModuleName: "compat-mock", Prefix: "/komga/api/v1", Handler: okHandler},
		{ModuleName: "compat-mock", Prefix: "/opds/v1.2", Handler: okHandler},
		{ModuleName: "compat-mock", Prefix: "/mcp", Handler: okHandler},
	}
	if err := reg.Register(compat); err != nil {
		t.Fatalf("register compat mock: %v", err)
	}

	admin := &domain.Principal{
		User:        domain.User{ID: "u-admin", Username: "admin"},
		Permissions: domain.AllPermissions(),
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:         &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
		Registry:       reg,
		Authenticators: []module.Authenticator{&staticAuditAuth{token: "audit-ok", principal: admin}},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Run(ctx) }()

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := srv.URL()

	doReq := func(method, target string, auth bool) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, baseURL+target, nil)
		if err != nil {
			t.Fatalf("NewRequest(%s %s): %v", method, target, err)
		}
		if auth {
			req.Header.Set("X-API-Key", "audit-ok")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do(%s %s): %v", method, target, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, body
	}

	for _, r := range inv.Routes {
		target := instantiateRoutePath(r.Path)

		anonResp, anonBody := doReq(r.Method, target, false)
		if r.Public {
			if anonResp.StatusCode == http.StatusUnauthorized {
				t.Errorf("public route %s %s returned 401", r.Method, target)
			}
			// Safe non-POST methods on public routes must return 405.
			safeResp, _ := doReq(http.MethodGet, target, false)
			if safeResp.StatusCode != http.StatusMethodNotAllowed {
				t.Errorf("GET %s status = %d, want 405", target, safeResp.StatusCode)
			}
			continue
		}

		if anonResp.StatusCode != http.StatusUnauthorized {
			t.Errorf("anonymous %s %s status = %d, want 401 (body: %s)", r.Method, target, anonResp.StatusCode, string(anonBody))
		}

		// Wrong verb returns 401 anonymous and 405 authenticated.
		wrongMethod := http.MethodPut
		wrongAnon, _ := doReq(wrongMethod, target, false)
		if wrongAnon.StatusCode != http.StatusUnauthorized {
			t.Errorf("anonymous %s %s status = %d, want 401", wrongMethod, target, wrongAnon.StatusCode)
		}
		wrongAuth, _ := doReq(wrongMethod, target, true)
		if wrongAuth.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("authenticated %s %s status = %d, want 405", wrongMethod, target, wrongAuth.StatusCode)
		}

		// Derived HEAD for every GET route must require auth and return no body.
		if r.Method == http.MethodGet {
			headAnon, headAnonBody := doReq(http.MethodHead, target, false)
			if headAnon.StatusCode != http.StatusUnauthorized || len(headAnonBody) != 0 {
				t.Errorf("anonymous HEAD %s = (%d, %q), want (401, empty)", target, headAnon.StatusCode, string(headAnonBody))
			}
			headAuth, headAuthBody := doReq(http.MethodHead, target, true)
			if headAuth.StatusCode == http.StatusMethodNotAllowed || headAuth.StatusCode == http.StatusNotFound {
				t.Errorf("authenticated HEAD %s unexpectedly returned %d", target, headAuth.StatusCode)
			}
			if len(headAuthBody) != 0 {
				t.Errorf("authenticated HEAD %s returned non-empty body: %q", target, string(headAuthBody))
			}
		}
	}

	// Ensure no anonymous spec route exists yet.
	specAnon, _ := doReq(http.MethodGet, "/api/v1/openapi.json", false)
	if specAnon.StatusCode != http.StatusUnauthorized {
		t.Errorf("anonymous GET /api/v1/openapi.json = %d, want 401", specAnon.StatusCode)
	}
	specAuth, _ := doReq(http.MethodGet, "/api/v1/openapi.json", true)
	if specAuth.StatusCode != http.StatusNotFound {
		t.Errorf("authenticated GET /api/v1/openapi.json = %d, want 404 (deferred to T4.6)", specAuth.StatusCode)
	}

	// Healthz remains liveness only and excluded from contract.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		hz, body := doReq(method, "/healthz", false)
		if hz.StatusCode != http.StatusOK {
			t.Errorf("%s /healthz = %d, want 200", method, hz.StatusCode)
		}
		if method == http.MethodHead && len(body) != 0 {
			t.Errorf("HEAD /healthz returned body: %q", string(body))
		}
	}
}
