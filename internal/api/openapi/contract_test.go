package openapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

func minimalValidOp(id, method, path string) Operation {
	return Operation{
		ID:     id,
		Method: method,
		Path:   path,
		Tag:    "test",
		Access: AccessRule{Rule: "authenticated"},
		Responses: []ResponseSpec{
			errorJSONResponse(http.StatusOK, "ok"),
		},
	}
}

func TestValidateOperations_RejectsDrift(t *testing.T) {
	cases := []struct {
		name string
		ops  []Operation
	}{
		{name: "empty slice", ops: nil},
		{name: "empty id", ops: []Operation{minimalValidOp("", http.MethodGet, "/api/v1/things")}},
		{
			name: "duplicate id",
			ops: []Operation{
				minimalValidOp("dup", http.MethodGet, "/api/v1/a"),
				minimalValidOp("dup", http.MethodGet, "/api/v1/b"),
			},
		},
		{
			name: "duplicate pattern",
			ops: []Operation{
				minimalValidOp("a", http.MethodGet, "/api/v1/items"),
				minimalValidOp("b", http.MethodGet, "/api/v1/items"),
			},
		},
		{name: "explicit HEAD forbidden", ops: []Operation{minimalValidOp("h", http.MethodHead, "/api/v1/items")}},
		{name: "non-native healthz", ops: []Operation{minimalValidOp("hz", http.MethodGet, "/healthz")}},
		{name: "komga compat path", ops: []Operation{minimalValidOp("k", http.MethodGet, "/komga/api/v1/series")}},
		{name: "opds compat path", ops: []Operation{minimalValidOp("o", http.MethodGet, "/opds/v1.2/catalog")}},
		{name: "mcp path", ops: []Operation{minimalValidOp("m", http.MethodPost, "/mcp")}},
		{
			name: "unallowlisted public route",
			ops: []Operation{{
				ID:     "pub",
				Method: http.MethodGet,
				Path:   "/api/v1/libraries",
				Access: AccessRule{Public: true, PublicReason: "wrong", Rule: "public"},
				Responses: []ResponseSpec{
					errorJSONResponse(http.StatusOK, "ok"),
				},
			}},
		},
		{
			name: "anonymous openapi spec route",
			ops: []Operation{{
				ID:     "spec",
				Method: http.MethodGet,
				Path:   "/api/v1/openapi.json",
				Access: AccessRule{Public: true, PublicReason: "wrong", Rule: "public"},
				Responses: []ResponseSpec{
					errorJSONResponse(http.StatusOK, "ok"),
				},
			}},
		},
		{
			name: "missing access rule on authenticated route",
			ops: []Operation{{
				ID:     "noRule",
				Method: http.MethodGet,
				Path:   "/api/v1/items",
				Responses: []ResponseSpec{
					errorJSONResponse(http.StatusOK, "ok"),
				},
			}},
		},
		{
			name: "missing public reason",
			ops: []Operation{{
				ID:     "login",
				Method: http.MethodPost,
				Path:   "/api/v1/auth/login",
				Access: AccessRule{Public: true, Rule: "public"},
				Responses: []ResponseSpec{
					errorJSONResponse(http.StatusOK, "ok"),
				},
			}},
		},
		{
			name: "missing path parameter declaration",
			ops:  []Operation{minimalValidOp("getItem", http.MethodGet, "/api/v1/items/{id}")},
		},
		{
			name: "optional path parameter",
			ops: []Operation{{
				ID:     "getItem",
				Method: http.MethodGet,
				Path:   "/api/v1/items/{id}",
				Access: AccessRule{Rule: "auth"},
				Parameters: []ParameterSpec{
					{Name: "id", In: ParamInPath, Required: false, Schema: strSchema()},
				},
				Responses: []ResponseSpec{errorJSONResponse(http.StatusOK, "ok")},
			}},
		},
		{
			name: "undeclared path parameter name",
			ops: []Operation{{
				ID:     "getItem",
				Method: http.MethodGet,
				Path:   "/api/v1/items/{id}",
				Access: AccessRule{Rule: "auth"},
				Parameters: []ParameterSpec{
					pathIDParam("other", "wrong"),
				},
				Responses: []ResponseSpec{errorJSONResponse(http.StatusOK, "ok")},
			}},
		},
		{
			name: "duplicate query param",
			ops: []Operation{{
				ID:     "list",
				Method: http.MethodGet,
				Path:   "/api/v1/items",
				Access: AccessRule{Rule: "auth"},
				Parameters: []ParameterSpec{
					queryStringParam("q", "first"),
					queryStringParam("q", "second"),
				},
				Responses: []ResponseSpec{errorJSONResponse(http.StatusOK, "ok")},
			}},
		},
		{
			name: "missing responses",
			ops: []Operation{{
				ID:     "emptyResp",
				Method: http.MethodGet,
				Path:   "/api/v1/items",
				Access: AccessRule{Rule: "auth"},
			}},
		},
		{
			name: "duplicate status",
			ops: []Operation{{
				ID:     "dupStatus",
				Method: http.MethodGet,
				Path:   "/api/v1/items",
				Access: AccessRule{Rule: "auth"},
				Responses: []ResponseSpec{
					errorJSONResponse(http.StatusOK, "first"),
					errorJSONResponse(http.StatusOK, "second"),
				},
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateOperations(tc.ops); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestBuildDocument_DerivedHEADCollision(t *testing.T) {
	ops := []Operation{
		minimalValidOp("getItem", http.MethodGet, "/api/v1/items"),
		minimalValidOp("headGetItem", http.MethodPost, "/api/v1/items/check"),
	}
	if _, err := BuildDocument(ops); err == nil {
		t.Fatal("expected collision error for derived HEAD operation ID")
	}
}

func TestBuildDocument_OpenAPI31SchemasAndMediaTypes(t *testing.T) {
	mod := NewModule(nil)
	doc, err := mod.GenerateOpenAPI()
	if err != nil {
		t.Fatalf("GenerateOpenAPI: %v", err)
	}
	if doc.OpenAPI != "3.1.0" {
		t.Fatalf("openapi = %q, want 3.1.0", doc.OpenAPI)
	}
	if doc.JSONSchemaDialect != JSONSchemaDialect {
		t.Fatalf("jsonSchemaDialect = %q, want %q", doc.JSONSchemaDialect, JSONSchemaDialect)
	}

	for _, scheme := range []string{"basicAuth", "bearerAuth", "apiKeyHeader", "sessionCookie"} {
		if _, ok := doc.Components.SecuritySchemes[scheme]; !ok {
			t.Errorf("missing security scheme %q", scheme)
		}
	}

	if sec := doc.Paths["/api/v1/auth/login"]["post"].Security; len(sec) != 0 {
		t.Errorf("login security = %#v, want empty array", sec)
	}
	if sec := doc.Paths["/api/v1/auth/setup"]["post"].Security; len(sec) != 0 {
		t.Errorf("setup security = %#v, want empty array", sec)
	}
	for _, p := range []string{"/api/v1/auth/login", "/api/v1/auth/setup"} {
		op := doc.Paths[p]["post"]
		for _, code := range []string{"408", "413"} {
			resp, ok := op.Responses[code]
			if !ok {
				t.Errorf("%s missing status %s", p, code)
				continue
			}
			mt, ok := resp.Content["application/json"]
			if !ok || mt.Schema == nil || mt.Schema.Ref != "#/components/schemas/ErrorResponse" {
				t.Errorf("%s %s missing application/json ErrorResponse schema: %#v", p, code, mt)
			}
		}
	}
	if sec := doc.Paths["/api/v1/admin/system/diagnostics"]["get"].Security; len(sec) != 4 {
		t.Errorf("diagnostics security len = %d, want 4", len(sec))
	}

	evGet := doc.Paths["/api/v1/events"]["get"]
	if _, ok := evGet.Responses["200"].Content["text/event-stream"]; !ok {
		t.Errorf("events GET missing text/event-stream media type")
	}
	evHead := doc.Paths["/api/v1/events"]["head"]
	if !evHead.DerivedHEAD || len(evHead.Responses["200"].Content) != 0 || evHead.RequestBody != nil {
		t.Errorf("events HEAD should be derived and bodyless: %+v", evHead)
	}

	for _, p := range []string{"/api/v1/series/{id}/thumbnail", "/api/v1/volumes/{id}/thumbnail"} {
		op := doc.Paths[p]["get"]
		resp := op.Responses["200"]
		for _, h := range []string{"Accept-Ranges", "Cache-Control", "Content-Length", "ETag"} {
			if _, ok := resp.Headers[h]; !ok {
				t.Errorf("%s 200 missing %s header", p, h)
			}
		}
		jpeg, ok := resp.Content["image/jpeg"]
		if !ok || jpeg.Schema == nil || jpeg.Schema.ContentEncoding != "binary" {
			t.Errorf("%s missing binary image/jpeg schema: %#v", p, jpeg)
		}
		for _, code := range []string{"206", "304", "412", "416"} {
			if _, ok := op.Responses[code]; !ok {
				t.Errorf("%s missing status %s", p, code)
			}
		}
		if _, ok := op.Responses["416"].Content["text/plain"]; !ok {
			t.Errorf("%s 416 missing text/plain media type", p)
		}
		for _, wantParam := range []string{"If-Match", "If-None-Match", "Range", "If-Range"} {
			found := false
			for _, param := range op.Parameters {
				if param.In == string(ParamInHeader) && param.Name == wantParam {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("%s missing header parameter %q", p, wantParam)
			}
		}
	}

	createLib := doc.Components.Schemas["CreateLibraryRequest"]
	if createLib == nil || len(createLib.AllOf) != 2 {
		t.Fatalf("CreateLibraryRequest missing allOf root/intake path constraints: %#v", createLib)
	}
	rootPathReq := doc.Components.Schemas["LibraryRootPathRequest"]
	if rootPathReq == nil || len(rootPathReq.OneOf) != 2 {
		t.Fatalf("LibraryRootPathRequest missing oneOf path constraints: %#v", rootPathReq)
	}

	jobSchema := doc.Components.Schemas["JobInfo"]
	if jobSchema == nil || !slices.Equal(jobSchema.Properties["created_by"].Type.([]string), []string{"string", "null"}) {
		t.Fatalf("JobInfo.created_by should be nullable string array type: %#v", jobSchema)
	}
	volDiag := doc.Components.Schemas["VolumeDiagnostics"]
	if volDiag == nil || volDiag.Properties["image_codecs"] == nil || volDiag.Properties["image_codecs"].Type != "array" {
		t.Fatalf("VolumeDiagnostics.image_codecs missing or not array: %#v", volDiag)
	}
	sysDiag := doc.Components.Schemas["EmbeddedFilesystemDiagnostics"]
	if sysDiag == nil {
		t.Fatal("missing EmbeddedFilesystemDiagnostics schema")
	}
	if !slices.Equal(sysDiag.Properties["filesystem_type"].Type.([]string), []string{"string", "null"}) {
		t.Errorf("filesystem_type should be [string, null]: %#v", sysDiag.Properties["filesystem_type"])
	}
	if !slices.Equal(sysDiag.Properties["network_filesystem_warning"].Type.([]string), []string{"boolean", "null"}) {
		t.Errorf("network_filesystem_warning should be [boolean, null]: %#v", sysDiag.Properties["network_filesystem_warning"])
	}
	raw, err := MarshalDocument(doc)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"nullable"`) {
		t.Fatal("OpenAPI 3.1 document must not emit OpenAPI 3.0 nullable keyword")
	}
}

func resolveSchemaRef(root map[string]any, ref string) (map[string]any, error) {
	if !strings.HasPrefix(ref, "#/components/schemas/") {
		return nil, fmt.Errorf("unsupported $ref %q", ref)
	}
	name := strings.TrimPrefix(ref, "#/components/schemas/")
	components := root["components"].(map[string]any)
	schemas := components["schemas"].(map[string]any)
	s, ok := schemas[name].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("schema %q not found", name)
	}
	return s, nil
}

func matchesJSONType(val any, t string) bool {
	switch t {
	case "null":
		return val == nil
	case "boolean":
		_, ok := val.(bool)
		return ok
	case "string":
		_, ok := val.(string)
		return ok
	case "integer":
		f, ok := val.(float64)
		return ok && math.Trunc(f) == f
	case "number":
		_, ok := val.(float64)
		return ok
	case "array":
		_, ok := val.([]any)
		return ok
	case "object":
		_, ok := val.(map[string]any)
		return ok
	default:
		return false
	}
}

func validateJSONAgainstSchema(root, schema map[string]any, instance any) error {
	if ref, ok := schema["$ref"].(string); ok {
		resolved, err := resolveSchemaRef(root, ref)
		if err != nil {
			return err
		}
		if err := validateJSONAgainstSchema(root, resolved, instance); err != nil {
			return err
		}
	}

	if rawType, ok := schema["type"]; ok {
		matched := false
		switch tv := rawType.(type) {
		case string:
			matched = matchesJSONType(instance, tv)
		case []any:
			for _, item := range tv {
				if ts, ok := item.(string); ok && matchesJSONType(instance, ts) {
					matched = true
					break
				}
			}
		}
		if !matched {
			return fmt.Errorf("value %#v does not match type %#v", instance, rawType)
		}
	}

	if err := validateScalarKeywords(schema, instance); err != nil {
		return err
	}
	return validateCompositeKeywords(root, schema, instance)
}

func validateScalarKeywords(schema map[string]any, instance any) error {
	if rawEnum, ok := schema["enum"].([]any); ok {
		found := false
		for _, candidate := range rawEnum {
			if candidate == instance {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("value %#v not in enum %v", instance, rawEnum)
		}
	}
	if s, ok := instance.(string); ok {
		if minLen, ok := schema["minLength"].(float64); ok && utf8.RuneCountInString(s) < int(minLen) {
			return fmt.Errorf("string %q shorter than minLength %d", s, int(minLen))
		}
		if pat, ok := schema["pattern"].(string); ok {
			re, err := regexp.Compile(pat)
			if err != nil {
				return fmt.Errorf("invalid schema pattern %q: %w", pat, err)
			}
			if !re.MatchString(s) {
				return fmt.Errorf("string %q does not match pattern %q", s, pat)
			}
		}
	}
	if f, ok := instance.(float64); ok {
		if minVal, ok := schema["minimum"].(float64); ok && f < minVal {
			return fmt.Errorf("number %v < minimum %v", f, minVal)
		}
		if maxVal, ok := schema["maximum"].(float64); ok && f > maxVal {
			return fmt.Errorf("number %v > maximum %v", f, maxVal)
		}
	}
	return nil
}

func validateCompositeKeywords(root, schema map[string]any, instance any) error {
	if obj, ok := instance.(map[string]any); ok {
		if reqRaw, ok := schema["required"].([]any); ok {
			for _, r := range reqRaw {
				key := r.(string)
				if _, exists := obj[key]; !exists {
					return fmt.Errorf("missing required property %q", key)
				}
			}
		}
		props, _ := schema["properties"].(map[string]any)
		for k, v := range obj {
			if propSchema, ok := props[k].(map[string]any); ok {
				if err := validateJSONAgainstSchema(root, propSchema, v); err != nil {
					return fmt.Errorf("property %q: %w", k, err)
				}
				continue
			}
			switch ap := schema["additionalProperties"].(type) {
			case bool:
				if !ap {
					return fmt.Errorf("unexpected additional property %q", k)
				}
			case map[string]any:
				if err := validateJSONAgainstSchema(root, ap, v); err != nil {
					return fmt.Errorf("additional property %q: %w", k, err)
				}
			}
		}
	}
	if arr, ok := instance.([]any); ok {
		if itemSchema, ok := schema["items"].(map[string]any); ok {
			for i, elem := range arr {
				if err := validateJSONAgainstSchema(root, itemSchema, elem); err != nil {
					return fmt.Errorf("item[%d]: %w", i, err)
				}
			}
		}
	}
	if allOf, ok := schema["allOf"].([]any); ok {
		for i, raw := range allOf {
			sub := raw.(map[string]any)
			if err := validateJSONAgainstSchema(root, sub, instance); err != nil {
				return fmt.Errorf("allOf[%d]: %w", i, err)
			}
		}
	}
	if oneOf, ok := schema["oneOf"].([]any); ok {
		matches := 0
		for _, raw := range oneOf {
			sub := raw.(map[string]any)
			if validateJSONAgainstSchema(root, sub, instance) == nil {
				matches++
			}
		}
		if matches != 1 {
			return fmt.Errorf("value %#v matched %d oneOf branches, want exactly 1", instance, matches)
		}
	}
	return nil
}

type provisioningFakeConfig struct{}

func (provisioningFakeConfig) CreateLibrary(_ context.Context, _ *domain.Principal, req app.CreateLibraryRequest) (*app.CreateLibraryResult, error) {
	if strings.TrimSpace(req.Name) == "" {
		return nil, app.ErrInvalidInput
	}
	return &app.CreateLibraryResult{
		Library: domain.Library{ID: "lib-1", Name: req.Name, Mode: domain.LibraryModeVirtual},
	}, nil
}

func (provisioningFakeConfig) AddRoot(_ context.Context, _ *domain.Principal, req app.AddLibraryRootRequest) (*domain.LibraryRoot, error) {
	return &domain.LibraryRoot{ID: "root-1", LibraryID: req.LibraryID, State: domain.LibraryRootStateOnline}, nil
}

func (provisioningFakeConfig) RemoveRoot(context.Context, *domain.Principal, app.RemoveLibraryRootRequest) error {
	return app.ErrNotImplemented
}

func (provisioningFakeConfig) SetManagedIntakePath(context.Context, *domain.Principal, app.SetManagedIntakePathRequest) (*domain.Library, error) {
	return nil, app.ErrNotImplemented
}

func (provisioningFakeConfig) RelocateRoot(context.Context, *domain.Principal, app.RelocateRootRequest) (string, error) {
	return "job-reloc-1", nil
}

func extractRequestSchema(t *testing.T, root map[string]any, path, method string) map[string]any {
	t.Helper()
	paths := root["paths"].(map[string]any)
	item := paths[path].(map[string]any)
	op := item[strings.ToLower(method)].(map[string]any)
	rb := op["requestBody"].(map[string]any)
	content := rb["content"].(map[string]any)
	jsonMedia := content["application/json"].(map[string]any)
	return jsonMedia["schema"].(map[string]any)
}

func TestProvisioningPathSchemas_MatchMountedHandlers(t *testing.T) {
	rawDoc, err := NewModule(nil).MarshalOpenAPI()
	if err != nil {
		t.Fatalf("MarshalOpenAPI: %v", err)
	}
	var rootDoc map[string]any
	if err := json.Unmarshal(rawDoc, &rootDoc); err != nil {
		t.Fatalf("unmarshal OpenAPI JSON: %v", err)
	}

	mod := NewModule(app.NewAuthorizingServices(&app.Services{LibraryConfig: provisioningFakeConfig{}}))
	handler := mod.RouteMounts()[0].Handler
	admin := &domain.Principal{
		User:        domain.User{ID: "u-admin", Username: "admin"},
		Permissions: []domain.Permission{domain.PermissionLibraryAdmin},
	}

	type pathCase struct {
		name      string
		body      string
		wantValid bool
	}

	createCases := []pathCase{
		{name: "plain root_path", body: `{"name":"Manga","root_path":"/books"}`, wantValid: true},
		{name: "hex root_path_hex", body: `{"name":"Manga","root_path_hex":"2f626f6f6b73"}`, wantValid: true},
		{name: "plain root_path with null hex", body: `{"name":"Manga","root_path":"/books","root_path_hex":null}`, wantValid: true},
		{name: "hex root_path_hex with null plain", body: `{"name":"Manga","root_path":null,"root_path_hex":"2F626F6F6B73"}`, wantValid: true},
		{name: "optional intake_path plain", body: `{"name":"Manga","root_path":"/books","intake_path":"/intake"}`, wantValid: true},
		{name: "optional intake_path_hex", body: `{"name":"Manga","root_path":"/books","intake_path_hex":"2f696e74616b65"}`, wantValid: true},
		{name: "both intake null", body: `{"name":"Manga","root_path":"/books","intake_path":null,"intake_path_hex":null}`, wantValid: true},
		{name: "intake plain with null hex", body: `{"name":"Manga","root_path":"/books","intake_path":"/intake","intake_path_hex":null}`, wantValid: true},
		{name: "name alone", body: `{"name":"Manga"}`, wantValid: false},
		{name: "empty object", body: `{}`, wantValid: false},
		{name: "whitespace name", body: `{"name":"   ","root_path":"/books"}`, wantValid: false},
		{name: "both root null", body: `{"name":"Manga","root_path":null,"root_path_hex":null}`, wantValid: false},
		{name: "empty root_path", body: `{"name":"Manga","root_path":""}`, wantValid: false},
		{name: "empty root_path_hex", body: `{"name":"Manga","root_path_hex":""}`, wantValid: false},
		{name: "odd-length root_path_hex", body: `{"name":"Manga","root_path_hex":"2"}`, wantValid: false},
		{name: "non-hex root_path_hex", body: `{"name":"Manga","root_path_hex":"zz"}`, wantValid: false},
		{name: "conflicting root paths", body: `{"name":"Manga","root_path":"/books","root_path_hex":"2f626f6f6b73"}`, wantValid: false},
		{name: "valid root_path with empty root_path_hex", body: `{"name":"Manga","root_path":"/books","root_path_hex":""}`, wantValid: false},
		{name: "conflicting intake paths", body: `{"name":"Manga","root_path":"/books","intake_path":"/in","intake_path_hex":"2f696e"}`, wantValid: false},
		{name: "empty intake_path", body: `{"name":"Manga","root_path":"/books","intake_path":""}`, wantValid: false},
		{name: "invalid intake_path_hex", body: `{"name":"Manga","root_path":"/books","intake_path_hex":"zz"}`, wantValid: false},
	}

	rootPathCases := []pathCase{
		{name: "plain path", body: `{"path":"/books"}`, wantValid: true},
		{name: "hex path_hex", body: `{"path_hex":"2f626f6f6b73"}`, wantValid: true},
		{name: "plain path with null hex", body: `{"path":"/books","path_hex":null}`, wantValid: true},
		{name: "hex path_hex with null plain", body: `{"path":null,"path_hex":"2F626F6F6B73"}`, wantValid: true},
		{name: "empty object", body: `{}`, wantValid: false},
		{name: "null path only", body: `{"path":null}`, wantValid: false},
		{name: "both null", body: `{"path":null,"path_hex":null}`, wantValid: false},
		{name: "empty path", body: `{"path":""}`, wantValid: false},
		{name: "empty path_hex", body: `{"path_hex":""}`, wantValid: false},
		{name: "odd-length path_hex", body: `{"path_hex":"2"}`, wantValid: false},
		{name: "non-hex path_hex", body: `{"path_hex":"zz"}`, wantValid: false},
		{name: "conflicting paths", body: `{"path":"/books","path_hex":"2f626f6f6b73"}`, wantValid: false},
		{name: "valid path with empty path_hex", body: `{"path":"/books","path_hex":""}`, wantValid: false},
		{name: "empty path with valid path_hex", body: `{"path":"","path_hex":"2f626f6f6b73"}`, wantValid: false},
	}

	endpoints := []struct {
		name       string
		specPath   string
		target     string
		wantOKCode int
		cases      []pathCase
	}{
		{name: "createLibrary", specPath: "/api/v1/libraries", target: "/api/v1/libraries", wantOKCode: http.StatusCreated, cases: createCases},
		{name: "addLibraryRoot", specPath: "/api/v1/libraries/{id}/roots", target: "/api/v1/libraries/lib-1/roots", wantOKCode: http.StatusCreated, cases: rootPathCases},
		{name: "relocateRoot", specPath: "/api/v1/admin/roots/{id}/relocate", target: "/api/v1/admin/roots/root-1/relocate", wantOKCode: http.StatusAccepted, cases: rootPathCases},
	}

	for _, ep := range endpoints {
		schema := extractRequestSchema(t, rootDoc, ep.specPath, http.MethodPost)
		for _, tc := range ep.cases {
			t.Run(ep.name+"/"+tc.name, func(t *testing.T) {
				var instance any
				if err := json.Unmarshal([]byte(tc.body), &instance); err != nil {
					t.Fatalf("unmarshal test body %s: %v", tc.body, err)
				}
				schemaErr := validateJSONAgainstSchema(rootDoc, schema, instance)
				if tc.wantValid && schemaErr != nil {
					t.Errorf("schema rejected valid body %s: %v", tc.body, schemaErr)
				}
				if !tc.wantValid && schemaErr == nil {
					t.Errorf("schema accepted invalid body %s", tc.body)
				}

				req := httptest.NewRequest(http.MethodPost, ep.target, bytes.NewBufferString(tc.body))
				req.Header.Set("Content-Type", "application/json")
				req = req.WithContext(domain.ContextWithPrincipal(req.Context(), admin))
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				wantStatus := http.StatusBadRequest
				if tc.wantValid {
					wantStatus = ep.wantOKCode
				}
				if rec.Code != wantStatus {
					t.Errorf("handler status for %s = %d, want %d (body: %s)", tc.body, rec.Code, wantStatus, rec.Body.String())
				}
			})
		}
	}
}

type schemaFakeMetadata struct{}

func (schemaFakeMetadata) GetSeriesMetadata(context.Context, *domain.Principal, string) (*app.SeriesMetadataSnapshot, error) {
	return &app.SeriesMetadataSnapshot{SeriesID: "s-1", Revision: "v1:abc"}, nil
}
func (schemaFakeMetadata) UpdateSeriesMetadata(context.Context, *domain.Principal, string, app.UpdateSeriesMetadataRequest) (*app.SeriesMetadataSnapshot, error) {
	return &app.SeriesMetadataSnapshot{SeriesID: "s-1", Revision: "v1:def"}, nil
}
func (schemaFakeMetadata) GetVolumeMetadata(context.Context, *domain.Principal, string) (*app.VolumeMetadataSnapshot, error) {
	return &app.VolumeMetadataSnapshot{VolumeID: "v-1", Revision: "v1:abc"}, nil
}
func (schemaFakeMetadata) UpdateVolumeMetadata(context.Context, *domain.Principal, string, app.UpdateVolumeMetadataRequest) (*app.VolumeMetadataSnapshot, error) {
	return &app.VolumeMetadataSnapshot{VolumeID: "v-1", Revision: "v1:def"}, nil
}

func TestMetadataSchemas_MatchMountedHandlers(t *testing.T) {
	rawDoc, err := NewModule(nil).MarshalOpenAPI()
	if err != nil {
		t.Fatalf("MarshalOpenAPI: %v", err)
	}
	var rootDoc map[string]any
	if err := json.Unmarshal(rawDoc, &rootDoc); err != nil {
		t.Fatalf("unmarshal OpenAPI JSON: %v", err)
	}

	mod := NewModule(app.NewAuthorizingServices(&app.Services{Metadata: schemaFakeMetadata{}}))
	handler := mod.RouteMounts()[0].Handler
	curator := &domain.Principal{
		User:        domain.User{ID: "u-cur", Username: "curator"},
		Permissions: []domain.Permission{domain.PermissionLibraryRead, domain.PermissionMetadataEdit},
	}

	type patchCase struct {
		name      string
		body      string
		wantValid bool
	}

	seriesCases := []patchCase{
		{name: "minimal revision only", body: `{"revision":"v1:abc"}`, wantValid: true},
		{name: "full valid patch with nullable clear", body: `{"revision":"v1:abc","title":"New","imprint":null,"status":"ENDED","genres":["Sci-Fi"],"tags":[],"total_volumes":12,"release_year":2024,"external_ids":{"anilist":123,"AniList":"456","isbn":"978"},"credits":[{"role":"WRITER","items":[{"name":"Alice"}]}],"locked_fields":{"title":true,"credits.writer":true}}`, wantValid: true},
		{name: "missing revision", body: `{"title":"NoRev"}`, wantValid: false},
		{name: "unknown field", body: `{"revision":"v1:abc","cover_policy":"MANUAL"}`, wantValid: false},
		{name: "chapter range field rejected", body: `{"revision":"v1:abc","chapter_start":1}`, wantValid: false},
		{name: "unknown lock key rejected", body: `{"revision":"v1:abc","locked_fields":{"*":true}}`, wantValid: false},
		{name: "case alias Title rejected", body: `{"revision":"v1:abc","Title":"x"}`, wantValid: false},
		{name: "case alias collision title+Title", body: `{"revision":"v1:abc","title":"a","Title":"b"}`, wantValid: false},
		{name: "case alias collision Title+title", body: `{"revision":"v1:abc","Title":"b","title":"a"}`, wantValid: false},
		{name: "escaped alias Title rejected", body: `{"revision":"v1:abc","\u0054itle":"x"}`, wantValid: false},
		{name: "lock key case alias rejected", body: `{"revision":"v1:abc","locked_fields":{"Title":true}}`, wantValid: false},
		{name: "credit item case alias rejected", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"Name":"Alice"}]}]}`, wantValid: false},
		{name: "ambiguous credit input", body: `{"revision":"v1:abc","credits":[{"role":"WRITER","items":[{"person_id":"p1","name":"Alice"}]}]}`, wantValid: false},
		{name: "invalid status", body: `{"revision":"v1:abc","status":"UNKNOWN"}`, wantValid: false},
		{name: "negative total_volumes", body: `{"revision":"v1:abc","total_volumes":-1}`, wantValid: false},
		{name: "release_year above max", body: `{"revision":"v1:abc","release_year":10000}`, wantValid: false},
	}

	volumeCases := []patchCase{
		{name: "minimal revision only", body: `{"revision":"v1:abc"}`, wantValid: true},
		{name: "clear summary and detach standalone", body: `{"revision":"v1:abc","summary":null,"number":2.5,"release_date":"2025-01-02","memberships":[]}`, wantValid: true},
		{name: "primary membership", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","is_primary":true,"kind":"SERIES","position":1}]}`, wantValid: true},
		{name: "case-sensitive external_ids allowed", body: `{"revision":"v1:abc","external_ids":{"anilist":"1","AniList":"2"}}`, wantValid: true},
		{name: "case alias Revision rejected", body: `{"Revision":"v1:abc"}`, wantValid: false},
		{name: "case alias collision revision+Revision", body: `{"revision":"v1:abc","Revision":"v1:bad"}`, wantValid: false},
		{name: "case alias collision title+Title", body: `{"revision":"v1:abc","title":"a","Title":"b"}`, wantValid: false},
		{name: "escaped alias Series_ID rejected", body: `{"revision":"v1:abc","memberships":[{"\u0053eries_ID":"s-1","is_primary":true,"kind":"SERIES"}]}`, wantValid: false},
		{name: "membership Series_ID collision rejected", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","Series_ID":"s-2","is_primary":true,"kind":"SERIES"}]}`, wantValid: false},
		{name: "D9 chapter_start rejected", body: `{"revision":"v1:abc","chapter_start":1}`, wantValid: false},
		{name: "D9 chapter_end rejected", body: `{"revision":"v1:abc","chapter_end":5}`, wantValid: false},
		{name: "D9 chapter_range_source rejected", body: `{"revision":"v1:abc","chapter_range_source":"MANUAL"}`, wantValid: false},
		{name: "D9 chapter lock key rejected", body: `{"revision":"v1:abc","locked_fields":{"chapter_start":true}}`, wantValid: false},
		{name: "membership missing kind rejected", body: `{"revision":"v1:abc","memberships":[{"series_id":"s-1","is_primary":true}]}`, wantValid: false},
		{name: "external_ids boolean value rejected", body: `{"revision":"v1:abc","external_ids":{"bad":true}}`, wantValid: false},
	}

	// Verify strict JSON validator key specs match generated OpenAPI component schemas 1-for-1.
	components := rootDoc["components"].(map[string]any)["schemas"].(map[string]any)
	for _, pair := range []struct {
		schemaName string
		spec       *jsonObjectSpec
	}{
		{"UpdateSeriesMetadataRequest", seriesMetadataPatchJSONSpec},
		{"UpdateVolumeMetadataRequest", volumeMetadataPatchJSONSpec},
		{"CreditRolePatch", creditRolePatchJSONSpec},
		{"CreditInput", creditItemJSONSpec},
		{"VolumeMembershipInput", volumeMembershipJSONSpec},
		{"SeriesMetadataLocksPatch", seriesLocksJSONSpec},
		{"VolumeMetadataLocksPatch", volumeLocksJSONSpec},
	} {
		props := components[pair.schemaName].(map[string]any)["properties"].(map[string]any)
		if len(props) != len(pair.spec.allowedKeys) {
			t.Errorf("schema %s property count %d != spec key count %d", pair.schemaName, len(props), len(pair.spec.allowedKeys))
		}
		for k := range props {
			if _, ok := pair.spec.allowedKeys[k]; !ok {
				t.Errorf("schema %s property %q missing from strict JSON spec", pair.schemaName, k)
			}
		}
		for k := range pair.spec.allowedKeys {
			if _, ok := props[k]; !ok {
				t.Errorf("strict JSON spec key %q missing from schema %s", k, pair.schemaName)
			}
		}
	}

	endpoints := []struct {
		name     string
		specPath string
		target   string
		cases    []patchCase
	}{
		{name: "series", specPath: "/api/v1/series/{id}/metadata", target: "/api/v1/series/s-1/metadata", cases: seriesCases},
		{name: "volume", specPath: "/api/v1/volumes/{id}/metadata", target: "/api/v1/volumes/v-1/metadata", cases: volumeCases},
	}

	for _, ep := range endpoints {
		schema := extractRequestSchema(t, rootDoc, ep.specPath, http.MethodPatch)
		for _, tc := range ep.cases {
			t.Run(ep.name+"/"+tc.name, func(t *testing.T) {
				var instance any
				if err := json.Unmarshal([]byte(tc.body), &instance); err != nil {
					t.Fatalf("unmarshal test body %s: %v", tc.body, err)
				}
				schemaErr := validateJSONAgainstSchema(rootDoc, schema, instance)
				if tc.wantValid && schemaErr != nil {
					t.Errorf("schema rejected valid body %s: %v", tc.body, schemaErr)
				}
				if !tc.wantValid && schemaErr == nil {
					t.Errorf("schema accepted invalid body %s", tc.body)
				}

				req := httptest.NewRequest(http.MethodPatch, ep.target, bytes.NewBufferString(tc.body))
				req.Header.Set("Content-Type", "application/json")
				req = req.WithContext(domain.ContextWithPrincipal(req.Context(), curator))
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				wantStatus := http.StatusBadRequest
				if tc.wantValid {
					wantStatus = http.StatusOK
				}
				if rec.Code != wantStatus {
					t.Errorf("handler status for %s = %d, want %d (body: %s)", tc.body, rec.Code, wantStatus, rec.Body.String())
				}
			})
		}
	}
}

func TestMediaAndProgressSchemas_ConformToGeneratedOpenAPI(t *testing.T) {
	doc, err := NewModule(nil).MarshalOpenAPI()
	if err != nil {
		t.Fatalf("MarshalOpenAPI: %v", err)
	}
	var rootDoc map[string]any
	if err := json.Unmarshal(doc, &rootDoc); err != nil {
		t.Fatalf("unmarshal OpenAPI doc: %v", err)
	}
	components := rootDoc["components"].(map[string]any)["schemas"].(map[string]any)
	putSchema := extractRequestSchema(t, rootDoc, "/api/v1/volumes/{id}/progress", http.MethodPut)

	for _, tc := range []struct {
		name      string
		body      string
		wantValid bool
	}{
		{"completion only true", `{"completed":true}`, true},
		{"completion only false", `{"completed":false}`, true},
		{"completion only with null locator", `{"completed":true,"locator":null}`, true},
		{"completion only with null total rejected? no allowed", `{"completed":true,"total_progression":null}`, true},
		{"completion only with non-null total rejected", `{"completed":true,"total_progression":0.5}`, false},
		{"page 0 only", `{"locator":{"type":"page","page":0}}`, true},
		{"page 0 with null completed", `{"locator":{"type":"page","page":0},"completed":null}`, true},
		{"page 0 with optional nulls", `{"locator":{"type":"page","page":0,"page_count":null,"asset_id":null,"asset_digest":null}}`, true},
		{"page 0 with completed", `{"locator":{"type":"page","page":0},"completed":false,"total_progression":0}`, true},
		{"page 0 with null href rejected", `{"locator":{"type":"page","page":0,"href":null}}`, false},
		{"text 0 with completed and cfi", `{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"cfi":"epubcfi(/6/4)"},"completed":false,"total_progression":0}`, true},
		{"text 0 with optional nulls", `{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"cfi":null,"asset_id":null,"asset_digest":null}}`, true},
		{"text 0 with null page rejected", `{"locator":{"type":"text","href":"ch1.xhtml","progression":0,"page":null}}`, false},
		{"text out of range rejected", `{"locator":{"type":"text","href":"ch1.xhtml","progression":1.5}}`, false},
		{"total out of range rejected", `{"locator":{"type":"text","href":"ch1.xhtml","progression":0.5},"total_progression":-0.5}`, false},
		{"both null rejected", `{"completed":null,"locator":null}`, false},
		{"empty body rejected", `{}`, false},
		{"device only rejected", `{"device":"phone"}`, false},
		{"unknown field rejected", `{"completed":true,"extra":1}`, false},
		{"page missing page rejected", `{"locator":{"type":"page"}}`, false},
		{"text missing href rejected", `{"locator":{"type":"text","progression":0}}`, false},
		{"text missing progression rejected", `{"locator":{"type":"text","href":"ch1.xhtml"}}`, false},
		{"mixed page and text rejected", `{"locator":{"type":"page","page":0,"href":"ch1.xhtml"}}`, false},
	} {
		t.Run("put/"+tc.name, func(t *testing.T) {
			var inst any
			if err := json.Unmarshal([]byte(tc.body), &inst); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.body, err)
			}
			gotErr := validateJSONAgainstSchema(rootDoc, putSchema, inst)
			if tc.wantValid && gotErr != nil {
				t.Errorf("schema rejected valid %s: %v", tc.body, gotErr)
			}
			if !tc.wantValid && gotErr == nil {
				t.Errorf("schema accepted invalid %s", tc.body)
			}
		})
	}

	// Verify ReadingProgress and VolumePageManifest response schemas validate representative zero-valued payloads.
	rpSchema := components["ReadingProgress"].(map[string]any)
	for _, sample := range []string{
		`{"user_id":"u1","volume_id":"v1","completed":false,"total_progression":0,"locator":{"type":"page","page":0,"page_count":10,"asset_id":"a1","asset_digest":"XXH3_64_PARTIAL:deadbeef"},"source":"REST","updated_at":"2026-12-31T00:00:00Z"}`,
		`{"user_id":"u1","volume_id":"v1","completed":false,"total_progression":0,"locator":{"type":"text","href":"ch1.xhtml","progression":0,"asset_id":"a2","asset_digest":"XXH3_64_PARTIAL:cafebabe"},"source":"REST","updated_at":"2026-12-31T00:00:00Z"}`,
	} {
		var inst any
		if err := json.Unmarshal([]byte(sample), &inst); err != nil {
			t.Fatalf("unmarshal sample: %v", err)
		}
		if err := validateJSONAgainstSchema(rootDoc, rpSchema, inst); err != nil {
			t.Errorf("ReadingProgress schema rejected %s: %v", sample, err)
		}
	}

	manSchema := components["VolumePageManifest"].(map[string]any)
	for _, sample := range []string{
		`{"volume_id":"v1","pages":[]}`,
		`{"volume_id":"v1","pages":[{"number":1,"file_name":"001.jpg","media_type":"image/jpeg","width":800,"height":1200,"size_bytes":42,"url":"/api/v1/volumes/v1/pages/1"}]}`,
	} {
		var inst any
		if err := json.Unmarshal([]byte(sample), &inst); err != nil {
			t.Fatalf("unmarshal manifest sample: %v", err)
		}
		if err := validateJSONAgainstSchema(rootDoc, manSchema, inst); err != nil {
			t.Errorf("VolumePageManifest schema rejected %s: %v", sample, err)
		}
	}
}
