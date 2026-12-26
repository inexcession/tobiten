package openapi

import (
	"net/http"
	"slices"
	"strings"
	"testing"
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

	// Verify security schemes cover all native auth alternatives.
	for _, scheme := range []string{"basicAuth", "bearerAuth", "apiKeyHeader", "sessionCookie"} {
		if _, ok := doc.Components.SecuritySchemes[scheme]; !ok {
			t.Errorf("missing security scheme %q", scheme)
		}
	}

	// Verify public vs authenticated security requirements.
	if sec := doc.Paths["/api/v1/auth/login"]["post"].Security; len(sec) != 0 {
		t.Errorf("login security = %#v, want empty array", sec)
	}
	if sec := doc.Paths["/api/v1/auth/setup"]["post"].Security; len(sec) != 0 {
		t.Errorf("setup security = %#v, want empty array", sec)
	}
	if sec := doc.Paths["/api/v1/admin/system/diagnostics"]["get"].Security; len(sec) != 4 {
		t.Errorf("diagnostics security len = %d, want 4", len(sec))
	}

	// Verify SSE event stream media type and derived HEAD without body.
	evGet := doc.Paths["/api/v1/events"]["get"]
	if _, ok := evGet.Responses["200"].Content["text/event-stream"]; !ok {
		t.Errorf("events GET missing text/event-stream media type")
	}
	evHead := doc.Paths["/api/v1/events"]["head"]
	if !evHead.DerivedHEAD || len(evHead.Responses["200"].Content) != 0 || evHead.RequestBody != nil {
		t.Errorf("events HEAD should be derived and bodyless: %+v", evHead)
	}

	// Verify thumbnail binary bytes and ETag header.
	for _, p := range []string{"/api/v1/series/{id}/thumbnail", "/api/v1/volumes/{id}/thumbnail"} {
		op := doc.Paths[p]["get"]
		resp := op.Responses["200"]
		if _, ok := resp.Headers["ETag"]; !ok {
			t.Errorf("%s missing ETag header", p)
		}
		jpeg, ok := resp.Content["image/jpeg"]
		if !ok || jpeg.Schema == nil || jpeg.Schema.ContentEncoding != "binary" {
			t.Errorf("%s missing binary image/jpeg schema: %#v", p, jpeg)
		}
	}

	// Verify job IDs, VolumeDiagnostics.image_codecs, and nullable fields use JSON Schema 2020-12 types.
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
