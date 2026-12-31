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

type expectedSecurityScheme struct {
	Type         string `json:"type"`
	Scheme       string `json:"scheme,omitempty"`
	BearerFormat string `json:"bearer_format,omitempty"`
	In           string `json:"in,omitempty"`
	Name         string `json:"name,omitempty"`
}

type expectedParam struct {
	Name     string `json:"name"`
	In       string `json:"in"`
	Required bool   `json:"required"`
}

type expectedRoute struct {
	Method                 string              `json:"method"`
	Path                   string              `json:"path"`
	OperationID            string              `json:"operation_id"`
	Public                 bool                `json:"public"`
	AllCurrentPermissions  bool                `json:"all_current_permissions"`
	RequiredPermissions    []string            `json:"required_permissions"`
	VisibilityRule         string              `json:"visibility_rule"`
	CSRFForCookieMutations bool                `json:"csrf_for_cookie_mutations"`
	Parameters             []expectedParam     `json:"parameters"`
	Statuses               []string            `json:"statuses"`
	ResponseMediaTypes     map[string][]string `json:"response_media_types"`
	ResponseHeaders        map[string][]string `json:"response_headers"`
}

type expectedInventory struct {
	ExplicitCount                int                               `json:"explicit_count"`
	DerivedHEADCount             int                               `json:"derived_head_count"`
	SecuritySchemes              map[string]expectedSecurityScheme `json:"security_schemes"`
	DefaultAuthenticatedSecurity []map[string][]string             `json:"default_authenticated_security"`
	Routes                       []expectedRoute                   `json:"routes"`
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

func canonicalSecurityAlternatives(sec []map[string][]string) ([]string, error) {
	out := make([]string, len(sec))
	for i, alt := range sec {
		norm := make(map[string][]string, len(alt))
		for k, scopes := range alt {
			cp := slices.Clone(scopes)
			if cp == nil {
				cp = []string{}
			}
			sort.Strings(cp)
			norm[k] = cp
		}
		raw, err := json.Marshal(norm)
		if err != nil {
			return nil, err
		}
		out[i] = string(raw)
	}
	sort.Strings(out)
	return out, nil
}

func validateSecuritySchemes(got map[string]openapi.SecuritySchemeObject, want map[string]expectedSecurityScheme) error {
	if len(got) != len(want) {
		return fmt.Errorf("securitySchemes count = %d, want %d", len(got), len(want))
	}
	for name, ws := range want {
		gs, ok := got[name]
		if !ok {
			return fmt.Errorf("missing security scheme %q", name)
		}
		if gs.Type != ws.Type || gs.Scheme != ws.Scheme || gs.BearerFormat != ws.BearerFormat || gs.In != ws.In || gs.Name != ws.Name {
			return fmt.Errorf("security scheme %q = {type:%q scheme:%q bearerFormat:%q in:%q name:%q}, want {type:%q scheme:%q bearerFormat:%q in:%q name:%q}",
				name, gs.Type, gs.Scheme, gs.BearerFormat, gs.In, gs.Name,
				ws.Type, ws.Scheme, ws.BearerFormat, ws.In, ws.Name)
		}
	}
	return nil
}

func validateOperationSecurity(label string, obj openapi.OperationObject, public bool, wantSec []map[string][]string, schemes map[string]openapi.SecuritySchemeObject) error {
	if public {
		if !obj.Access.Public {
			return fmt.Errorf("%s access.public = false, want true", label)
		}
		if strings.TrimSpace(obj.Access.PublicReason) == "" {
			return fmt.Errorf("%s public operation missing public_reason", label)
		}
		if obj.Security == nil || len(obj.Security) != 0 {
			return fmt.Errorf("%s public operation must have empty security array, got %#v", label, obj.Security)
		}
		return nil
	}
	if obj.Access.Public {
		return fmt.Errorf("%s access.public = true on authenticated operation", label)
	}
	if len(obj.Security) == 0 {
		return fmt.Errorf("%s authenticated operation missing security requirements", label)
	}
	for i, alt := range obj.Security {
		if len(alt) == 0 {
			return fmt.Errorf("%s security alternative %d is empty (anonymous access allowed)", label, i)
		}
		for ref := range alt {
			if _, ok := schemes[ref]; !ok {
				return fmt.Errorf("%s references unknown security scheme %q", label, ref)
			}
		}
	}
	gotCanon, err := canonicalSecurityAlternatives(obj.Security)
	if err != nil {
		return fmt.Errorf("%s canonicalizing got security: %w", label, err)
	}
	wantCanon, err := canonicalSecurityAlternatives(wantSec)
	if err != nil {
		return fmt.Errorf("%s canonicalizing want security: %w", label, err)
	}
	if !reflect.DeepEqual(gotCanon, wantCanon) {
		return fmt.Errorf("%s security = %v, want %v", label, gotCanon, wantCanon)
	}
	return nil
}

func validateOperationAccess(label string, got openapi.AccessRule, r expectedRoute) error {
	if got.Public != r.Public {
		return fmt.Errorf("%s public = %v, want %v", label, got.Public, r.Public)
	}
	if strings.TrimSpace(got.Rule) == "" {
		return fmt.Errorf("%s access.rule must not be empty", label)
	}
	if got.AllCurrentPermissions != r.AllCurrentPermissions {
		return fmt.Errorf("%s all_current_permissions = %v, want %v", label, got.AllCurrentPermissions, r.AllCurrentPermissions)
	}
	gotPerms := slices.Clone(got.RequiredPermissions)
	wantPerms := slices.Clone(r.RequiredPermissions)
	sort.Strings(gotPerms)
	sort.Strings(wantPerms)
	if (len(gotPerms) > 0 || len(wantPerms) > 0) && !reflect.DeepEqual(gotPerms, wantPerms) {
		return fmt.Errorf("%s required_permissions = %v, want %v", label, gotPerms, wantPerms)
	}
	if r.AllCurrentPermissions {
		var allDomain []string
		for _, p := range domain.AllPermissions() {
			allDomain = append(allDomain, string(p))
		}
		sort.Strings(allDomain)
		if !reflect.DeepEqual(gotPerms, allDomain) {
			return fmt.Errorf("%s all_current_permissions set %v != domain.AllPermissions() %v", label, gotPerms, allDomain)
		}
	}
	if got.VisibilityRule != r.VisibilityRule {
		return fmt.Errorf("%s visibility_rule = %q, want %q", label, got.VisibilityRule, r.VisibilityRule)
	}
	if got.CSRFForCookieMutations != r.CSRFForCookieMutations {
		return fmt.Errorf("%s csrf_for_cookie_mutations = %v, want %v", label, got.CSRFForCookieMutations, r.CSRFForCookieMutations)
	}
	return nil
}

func validateOperationParams(label string, got []openapi.ParameterObject, want []expectedParam) error {
	gotList := make([]expectedParam, len(got))
	for i, p := range got {
		gotList[i] = expectedParam{Name: p.Name, In: p.In, Required: p.Required}
	}
	wantList := slices.Clone(want)
	sortParams := func(ps []expectedParam) {
		sort.Slice(ps, func(i, j int) bool {
			if ps[i].In != ps[j].In {
				return ps[i].In < ps[j].In
			}
			return ps[i].Name < ps[j].Name
		})
	}
	sortParams(gotList)
	sortParams(wantList)
	if (len(gotList) > 0 || len(wantList) > 0) && !reflect.DeepEqual(gotList, wantList) {
		return fmt.Errorf("%s parameters = %+v, want %+v", label, gotList, wantList)
	}
	return nil
}

func validateOperationResponses(label string, got map[string]openapi.ResponseObject, r expectedRoute, bodyless bool) error {
	var gotStatuses []string
	for code := range got {
		gotStatuses = append(gotStatuses, code)
	}
	sort.Strings(gotStatuses)
	wantStatuses := slices.Clone(r.Statuses)
	sort.Strings(wantStatuses)
	if !reflect.DeepEqual(gotStatuses, wantStatuses) {
		return fmt.Errorf("%s statuses = %v, want %v", label, gotStatuses, wantStatuses)
	}

	for _, code := range wantStatuses {
		resp := got[code]
		if bodyless {
			if len(resp.Content) != 0 {
				return fmt.Errorf("%s response %s unexpectedly includes body content", label, code)
			}
		} else {
			var gotMedia []string
			for mt := range resp.Content {
				gotMedia = append(gotMedia, mt)
			}
			sort.Strings(gotMedia)
			wantMedia := slices.Clone(r.ResponseMediaTypes[code])
			sort.Strings(wantMedia)
			if (len(gotMedia) > 0 || len(wantMedia) > 0) && !reflect.DeepEqual(gotMedia, wantMedia) {
				return fmt.Errorf("%s response %s media types = %v, want %v", label, code, gotMedia, wantMedia)
			}
		}

		var gotHeaders []string
		for h := range resp.Headers {
			gotHeaders = append(gotHeaders, h)
		}
		sort.Strings(gotHeaders)
		wantHeaders := slices.Clone(r.ResponseHeaders[code])
		sort.Strings(wantHeaders)
		if (len(gotHeaders) > 0 || len(wantHeaders) > 0) && !reflect.DeepEqual(gotHeaders, wantHeaders) {
			return fmt.Errorf("%s response %s headers = %v, want %v", label, code, gotHeaders, wantHeaders)
		}
	}
	return nil
}

func expectedDerivedHeadID(getID string) string {
	if getID == "" {
		return "head"
	}
	return "head" + strings.ToUpper(getID[:1]) + getID[1:]
}

func auditDocumentAgainstInventory(doc *openapi.Document, inv expectedInventory) error {
	if doc.OpenAPI != openapi.OpenAPIVersion {
		return fmt.Errorf("openapi = %q, want %q", doc.OpenAPI, openapi.OpenAPIVersion)
	}
	if doc.JSONSchemaDialect != openapi.JSONSchemaDialect {
		return fmt.Errorf("jsonSchemaDialect = %q, want %q", doc.JSONSchemaDialect, openapi.JSONSchemaDialect)
	}
	if err := validateSecuritySchemes(doc.Components.SecuritySchemes, inv.SecuritySchemes); err != nil {
		return err
	}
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

	wantExplicit := make(map[string]expectedRoute, len(inv.Routes))
	wantDerived := make(map[string]expectedRoute, inv.DerivedHEADCount)
	for _, r := range inv.Routes {
		key := r.Method + " " + r.Path
		wantExplicit[key] = r
		obj, ok := actualExplicit[key]
		if !ok {
			return fmt.Errorf("missing expected operation %s", key)
		}
		if obj.OperationID != r.OperationID {
			return fmt.Errorf("%s operationId = %q, want %q", key, obj.OperationID, r.OperationID)
		}
		if err := validateOperationSecurity(key, obj, r.Public, inv.DefaultAuthenticatedSecurity, doc.Components.SecuritySchemes); err != nil {
			return err
		}
		if err := validateOperationAccess(key, obj.Access, r); err != nil {
			return err
		}
		if err := validateOperationParams(key, obj.Parameters, r.Parameters); err != nil {
			return err
		}
		if err := validateOperationResponses(key, obj.Responses, r, false); err != nil {
			return err
		}

		if r.Method == http.MethodGet {
			headKey := "HEAD " + r.Path
			wantDerived[headKey] = r
			headObj, ok := actualDerived[headKey]
			if !ok {
				return fmt.Errorf("missing derived HEAD operation for %s", key)
			}
			if wantID := expectedDerivedHeadID(r.OperationID); headObj.OperationID != wantID {
				return fmt.Errorf("%s operationId = %q, want %q", headKey, headObj.OperationID, wantID)
			}
			if err := validateOperationSecurity(headKey, headObj, r.Public, inv.DefaultAuthenticatedSecurity, doc.Components.SecuritySchemes); err != nil {
				return err
			}
			if err := validateOperationAccess(headKey, headObj.Access, r); err != nil {
				return err
			}
			if !reflect.DeepEqual(headObj.Access, obj.Access) {
				return fmt.Errorf("%s access metadata drifted from %s", headKey, key)
			}
			if headObj.RequestBody != nil {
				return fmt.Errorf("%s unexpectedly includes a requestBody", headKey)
			}
			if err := validateOperationParams(headKey, headObj.Parameters, r.Parameters); err != nil {
				return err
			}
			if err := validateOperationResponses(headKey, headObj.Responses, r, true); err != nil {
				return err
			}
		}
	}

	for key := range actualExplicit {
		if _, ok := wantExplicit[key]; !ok {
			return fmt.Errorf("unexpected extra explicit operation %s", key)
		}
	}
	for key := range actualDerived {
		if _, ok := wantDerived[key]; !ok {
			return fmt.Errorf("unexpected extra derived HEAD operation %s", key)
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
	cases := []struct {
		name   string
		mutate func(doc *openapi.Document)
	}{
		{
			name: "missing operation",
			mutate: func(doc *openapi.Document) {
				delete(doc.Paths["/api/v1/admin/system/diagnostics"], "get")
			},
		},
		{
			name: "changed verb",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries/{id}/scan"]["post"]
				delete(doc.Paths["/api/v1/libraries/{id}/scan"], "post")
				doc.Paths["/api/v1/libraries/{id}/scan"]["put"] = op
			},
		},
		{
			name: "extra operation",
			mutate: func(doc *openapi.Document) {
				doc.Paths["/api/v1/extra"] = openapi.PathItem{
					"get": {
						OperationID: "extraGet",
						Security:    []map[string][]string{{"basicAuth": {}}},
						Responses:   map[string]openapi.ResponseObject{"200": {Description: "ok"}},
					},
				}
			},
		},
		{
			name: "duplicate operation id",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/series"]["get"]
				op.OperationID = "listLibraries"
				doc.Paths["/api/v1/series"]["get"] = op
			},
		},
		{
			name: "removed security on authenticated GET",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["get"]
				op.Security = []map[string][]string{}
				doc.Paths["/api/v1/libraries"]["get"] = op
			},
		},
		{
			name: "anonymous alternative on authenticated GET",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["get"]
				op.Security = []map[string][]string{{}}
				doc.Paths["/api/v1/libraries"]["get"] = op
			},
		},
		{
			name: "dropped credential alternative on authenticated GET",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["get"]
				op.Security = op.Security[:len(op.Security)-1]
				doc.Paths["/api/v1/libraries"]["get"] = op
			},
		},
		{
			name: "changed security scheme reference on operation",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["get"]
				op.Security = []map[string][]string{
					{"basicAuth": {}},
					{"bearerAuth": {}},
					{"unknownKey": {}},
					{"sessionCookie": {}},
				}
				doc.Paths["/api/v1/libraries"]["get"] = op
			},
		},
		{
			name: "changed security scheme header name",
			mutate: func(doc *openapi.Document) {
				s := doc.Components.SecuritySchemes["apiKeyHeader"]
				s.Name = "X-Wrong-Key"
				doc.Components.SecuritySchemes["apiKeyHeader"] = s
			},
		},
		{
			name: "changed security scheme cookie name",
			mutate: func(doc *openapi.Document) {
				s := doc.Components.SecuritySchemes["sessionCookie"]
				s.Name = "wrong_cookie"
				doc.Components.SecuritySchemes["sessionCookie"] = s
			},
		},
		{
			name: "removed security on derived HEAD",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/admin/system/diagnostics"]["head"]
				op.Security = []map[string][]string{}
				doc.Paths["/api/v1/admin/system/diagnostics"]["head"] = op
			},
		},
		{
			name: "anonymous alternative on derived HEAD",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/admin/system/diagnostics"]["head"]
				op.Security = []map[string][]string{{}}
				doc.Paths["/api/v1/admin/system/diagnostics"]["head"] = op
			},
		},
		{
			name: "dropped credential alternative on derived HEAD",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/admin/system/diagnostics"]["head"]
				op.Security = op.Security[:len(op.Security)-1]
				doc.Paths["/api/v1/admin/system/diagnostics"]["head"] = op
			},
		},
		{
			name: "access metadata drift on derived HEAD",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["head"]
				op.Access.VisibilityRule = ""
				doc.Paths["/api/v1/libraries"]["head"] = op
			},
		},
		{
			name: "body content leaked onto derived HEAD",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["head"]
				resp := op.Responses["200"]
				resp.Content = map[string]openapi.MediaTypeObject{"application/json": {Schema: &openapi.Schema{Type: "object"}}}
				op.Responses["200"] = resp
				doc.Paths["/api/v1/libraries"]["head"] = op
			},
		},
		{
			name: "cleared visibility rule on cancelJob",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/jobs/{job_id}/cancel"]["post"]
				op.Access.VisibilityRule = ""
				doc.Paths["/api/v1/jobs/{job_id}/cancel"]["post"] = op
			},
		},
		{
			name: "cleared cookie CSRF flag on cancelJob",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/jobs/{job_id}/cancel"]["post"]
				op.Access.CSRFForCookieMutations = false
				doc.Paths["/api/v1/jobs/{job_id}/cancel"]["post"] = op
			},
		},
		{
			name: "permission drift on diagnostics",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/admin/system/diagnostics"]["get"]
				op.Access.RequiredPermissions = op.Access.RequiredPermissions[:len(op.Access.RequiredPermissions)-1]
				doc.Paths["/api/v1/admin/system/diagnostics"]["get"] = op
			},
		},
		{
			name: "public flag flip on protected operation",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/libraries"]["get"]
				op.Access.Public = true
				doc.Paths["/api/v1/libraries"]["get"] = op
			},
		},
		{
			name: "thumbnail 416 media type drift",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/volumes/{id}/thumbnail"]["get"]
				resp := op.Responses["416"]
				resp.Content = map[string]openapi.MediaTypeObject{"application/json": {Schema: &openapi.Schema{Type: "object"}}}
				op.Responses["416"] = resp
				doc.Paths["/api/v1/volumes/{id}/thumbnail"]["get"] = op
			},
		},
		{
			name: "missing thumbnail 206 status",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/series/{id}/thumbnail"]["get"]
				delete(op.Responses, "206")
				doc.Paths["/api/v1/series/{id}/thumbnail"]["get"] = op
			},
		},
		{
			name: "missing thumbnail conditional header parameter",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/volumes/{id}/thumbnail"]["get"]
				op.Parameters = op.Parameters[:1]
				doc.Paths["/api/v1/volumes/{id}/thumbnail"]["get"] = op
			},
		},
		{
			name: "cleared cookie CSRF flag on updateVolumeMetadata",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/volumes/{id}/metadata"]["patch"]
				op.Access.CSRFForCookieMutations = false
				doc.Paths["/api/v1/volumes/{id}/metadata"]["patch"] = op
			},
		},
		{
			name: "dropped metadata:edit permission on updateSeriesMetadata",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/series/{id}/metadata"]["patch"]
				op.Access.RequiredPermissions = []string{string(domain.PermissionLibraryRead)}
				doc.Paths["/api/v1/series/{id}/metadata"]["patch"] = op
			},
		},
		{
			name: "missing 413 status on authLogin",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/auth/login"]["post"]
				delete(op.Responses, "413")
				doc.Paths["/api/v1/auth/login"]["post"] = op
			},
		},
		{
			name: "missing 408 status on authLogin",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/auth/login"]["post"]
				delete(op.Responses, "408")
				doc.Paths["/api/v1/auth/login"]["post"] = op
			},
		},
		{
			name: "missing 413 status on authSetup",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/auth/setup"]["post"]
				delete(op.Responses, "413")
				doc.Paths["/api/v1/auth/setup"]["post"] = op
			},
		},
		{
			name: "missing 408 status on authSetup",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/auth/setup"]["post"]
				delete(op.Responses, "408")
				doc.Paths["/api/v1/auth/setup"]["post"] = op
			},
		},
		{
			name: "authLogin 413 media type drift",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/auth/login"]["post"]
				resp := op.Responses["413"]
				resp.Content = map[string]openapi.MediaTypeObject{"text/plain": {Schema: &openapi.Schema{Type: "string"}}}
				op.Responses["413"] = resp
				doc.Paths["/api/v1/auth/login"]["post"] = op
			},
		},
		{
			name: "authSetup 408 media type drift",
			mutate: func(doc *openapi.Document) {
				op := doc.Paths["/api/v1/auth/setup"]["post"]
				resp := op.Responses["408"]
				resp.Content = map[string]openapi.MediaTypeObject{"text/plain": {Schema: &openapi.Schema{Type: "string"}}}
				op.Responses["408"] = resp
				doc.Paths["/api/v1/auth/setup"]["post"] = op
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc, err := openapi.NewModule(nil).GenerateOpenAPI()
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(doc)
			if err := auditDocumentAgainstInventory(doc, inv); err == nil {
				t.Fatalf("expected audit failure for mutation %q, got nil", tc.name)
			}
		})
	}
}

type staticAuditAuth struct {
	tokens map[string]*domain.Principal
}

func (a *staticAuditAuth) Name() string                { return "audit-token" }
func (a *staticAuditAuth) Tier() module.CredentialTier { return module.CredentialTierExplicit }
func (a *staticAuditAuth) Authenticate(r *http.Request) (module.AuthResult, error) {
	p, ok := a.tokens[r.Header.Get("X-API-Key")]
	if !ok {
		return module.AuthPass(), nil
	}
	return module.AuthSuccess(p), nil
}

type staticThumbnailCuration struct {
	rendition *app.CoverRendition
}

func (s *staticThumbnailCuration) GetCover(context.Context, *domain.Principal, domain.ItemType, string) (*app.CoverRendition, error) {
	return s.rendition, nil
}
func (s *staticThumbnailCuration) HidePage(context.Context, *domain.Principal, app.HidePageRequest) error {
	return app.ErrNotImplemented
}
func (s *staticThumbnailCuration) StageTrash(context.Context, *domain.Principal, app.StageTrashRequest) error {
	return app.ErrNotImplemented
}
func (s *staticThumbnailCuration) ListTrash(context.Context, *domain.Principal) ([]app.TrashItem, error) {
	return nil, app.ErrNotImplemented
}
func (s *staticThumbnailCuration) RestoreTrash(context.Context, *domain.Principal, string) error {
	return app.ErrNotImplemented
}
func (s *staticThumbnailCuration) PurgeTrash(context.Context, *domain.Principal, app.PurgeTrashRequest) (string, error) {
	return "", app.ErrNotImplemented
}

func instantiateRoutePath(path string) string {
	r := strings.NewReplacer("{job_id}", "job-1", "{root_id}", "root-1", "{id}", "item-1", "{page}", "1", "{index}", "0")
	return r.Replace(path)
}

func TestNativeRouteAudit_MountedRouter(t *testing.T) {
	inv := loadExpectedInventory(t)

	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	_ = reg.Register(openapi.NewModule(app.NewAuthorizingServices(&app.Services{
		SystemDiagnostics: app.NewSystemDiagnosticsService(app.SystemDiagnostics{StorageMode: "postgres"}),
	})))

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
		Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
		Registry: reg,
		Authenticators: []module.Authenticator{&staticAuditAuth{tokens: map[string]*domain.Principal{
			"audit-ok": admin,
		}}},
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
			safeResp, _ := doReq(http.MethodGet, target, false)
			if safeResp.StatusCode != http.StatusMethodNotAllowed {
				t.Errorf("GET %s status = %d, want 405", target, safeResp.StatusCode)
			}
			continue
		}

		if anonResp.StatusCode != http.StatusUnauthorized {
			t.Errorf("anonymous %s %s status = %d, want 401 (body: %s)", r.Method, target, anonResp.StatusCode, string(anonBody))
		}

		wrongMethod := http.MethodPut
		if r.Method == http.MethodPut || r.Path == "/api/v1/volumes/{id}/progress" {
			wrongMethod = http.MethodPatch
		}
		wrongAnon, _ := doReq(wrongMethod, target, false)
		if wrongAnon.StatusCode != http.StatusUnauthorized {
			t.Errorf("anonymous %s %s status = %d, want 401", wrongMethod, target, wrongAnon.StatusCode)
		}
		wrongAuth, _ := doReq(wrongMethod, target, true)
		if wrongAuth.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("authenticated %s %s status = %d, want 405", wrongMethod, target, wrongAuth.StatusCode)
		}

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

	specAnon, _ := doReq(http.MethodGet, "/api/v1/openapi.json", false)
	if specAnon.StatusCode != http.StatusUnauthorized {
		t.Errorf("anonymous GET /api/v1/openapi.json = %d, want 401", specAnon.StatusCode)
	}
	specAuth, _ := doReq(http.MethodGet, "/api/v1/openapi.json", true)
	if specAuth.StatusCode != http.StatusNotFound {
		t.Errorf("authenticated GET /api/v1/openapi.json = %d, want 404 (deferred to T4.6)", specAuth.StatusCode)
	}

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

func TestNativeRouteAudit_ThumbnailConditionalAndRangeBehavior(t *testing.T) {
	const (
		etag      = `"thumb-v1"`
		readerTok = "reader-thumb-ok"
		noReadTok = "noread-thumb"
	)
	payload := []byte("ABCD")
	mod := openapi.NewModule(app.NewAuthorizingServices(&app.Services{
		Curation: &staticThumbnailCuration{
			rendition: &app.CoverRendition{
				Data:        payload,
				ContentType: "image/jpeg",
				ETag:        etag,
			},
		},
	}))
	doc, err := mod.GenerateOpenAPI()
	if err != nil {
		t.Fatalf("GenerateOpenAPI: %v", err)
	}

	reg := module.NewRegistry()
	_ = reg.Register(mod)
	srv, err := api.NewServer(api.ServerOptions{
		Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
		Registry: reg,
		Authenticators: []module.Authenticator{&staticAuditAuth{tokens: map[string]*domain.Principal{
			readerTok: {
				User:        domain.User{ID: "u-reader", Username: "reader"},
				Permissions: []domain.Permission{domain.PermissionLibraryRead},
			},
			noReadTok: {
				User:        domain.User{ID: "u-noread", Username: "noread"},
				Permissions: []domain.Permission{domain.PermissionJobsReadAll},
			},
		}}},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Run(ctx) }()

	client := &http.Client{Timeout: 3 * time.Second}
	doReq := func(method, target, tok string, hdrs map[string]string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, srv.URL()+target, nil)
		if err != nil {
			t.Fatalf("NewRequest(%s %s): %v", method, target, err)
		}
		if tok != "" {
			req.Header.Set("X-API-Key", tok)
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do(%s %s): %v", method, target, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, body
	}

	routes := []struct {
		name     string
		specPath string
		target   string
	}{
		{name: "series", specPath: "/api/v1/series/{id}/thumbnail", target: "/api/v1/series/ser-1/thumbnail"},
		{name: "volume", specPath: "/api/v1/volumes/{id}/thumbnail", target: "/api/v1/volumes/vol-1/thumbnail"},
	}

	checkSpecResponse := func(t *testing.T, specPath, method string, status int, mediaType string, resp http.Header, wantHeaders []string) {
		t.Helper()
		op := doc.Paths[specPath][strings.ToLower(method)]
		code := fmt.Sprintf("%d", status)
		specResp, ok := op.Responses[code]
		if !ok {
			t.Fatalf("%s %s missing status %s in OpenAPI spec", method, specPath, code)
		}
		if method == http.MethodHead {
			if len(specResp.Content) != 0 {
				t.Fatalf("HEAD %s status %s unexpectedly has content in OpenAPI spec", specPath, code)
			}
		} else if mediaType != "" {
			if _, ok := specResp.Content[mediaType]; !ok {
				t.Fatalf("GET %s status %s missing media type %q in OpenAPI spec", specPath, code, mediaType)
			}
		}
		for _, h := range wantHeaders {
			if _, ok := specResp.Headers[h]; !ok {
				t.Fatalf("%s %s status %s missing header %q in OpenAPI spec", method, specPath, code, h)
			}
			if resp.Get(h) == "" {
				t.Fatalf("%s %s status %s missing live response header %q", method, specPath, code, h)
			}
		}
	}

	for _, rt := range routes {
		t.Run(rt.name, func(t *testing.T) {
			// Auth must run before conditional/range evaluation.
			for _, hdrs := range []map[string]string{
				{"If-None-Match": etag},
				{"Range": "bytes=0-1"},
				{"If-Match": `"other"`},
			} {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					resp, body := doReq(method, rt.target, "", hdrs)
					if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("ETag") != "" {
						t.Errorf("anon %s %v = (%d, ETag=%q), want (401, empty ETag)", method, hdrs, resp.StatusCode, resp.Header.Get("ETag"))
					}
					if method == http.MethodHead && len(body) != 0 {
						t.Errorf("anon HEAD %v returned body %q", hdrs, string(body))
					}
					checkSpecResponse(t, rt.specPath, method, http.StatusUnauthorized, "application/json", resp.Header, nil)
				}
			}
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				resp, body := doReq(method, rt.target, noReadTok, map[string]string{"If-None-Match": etag})
				if resp.StatusCode != http.StatusForbidden || resp.Header.Get("ETag") != "" {
					t.Errorf("no-read %s = (%d, ETag=%q), want (403, empty ETag)", method, resp.StatusCode, resp.Header.Get("ETag"))
				}
				if method == http.MethodHead && len(body) != 0 {
					t.Errorf("no-read HEAD returned body %q", string(body))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusForbidden, "application/json", resp.Header, nil)
			}

			for _, method := range []string{http.MethodGet, http.MethodHead} {
				// 200 OK
				r200, b200 := doReq(method, rt.target, readerTok, nil)
				if r200.StatusCode != http.StatusOK || r200.Header.Get("Content-Length") != "4" {
					t.Errorf("%s 200 = (%d, len=%q)", method, r200.StatusCode, r200.Header.Get("Content-Length"))
				}
				if method == http.MethodGet && string(b200) != "ABCD" || method == http.MethodHead && len(b200) != 0 {
					t.Errorf("%s 200 body = %q", method, string(b200))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusOK, "image/jpeg", r200.Header, []string{"Accept-Ranges", "Cache-Control", "Content-Length", "ETag"})

				// 206 single-range
				r206, b206 := doReq(method, rt.target, readerTok, map[string]string{"Range": "bytes=0-1"})
				if r206.StatusCode != http.StatusPartialContent || r206.Header.Get("Content-Range") != "bytes 0-1/4" || r206.Header.Get("Content-Length") != "2" {
					t.Errorf("%s 206 single = (%d, CR=%q, CL=%q)", method, r206.StatusCode, r206.Header.Get("Content-Range"), r206.Header.Get("Content-Length"))
				}
				if method == http.MethodGet && string(b206) != "AB" || method == http.MethodHead && len(b206) != 0 {
					t.Errorf("%s 206 single body = %q", method, string(b206))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusPartialContent, "image/jpeg", r206.Header, []string{"Accept-Ranges", "Cache-Control", "Content-Length", "Content-Range", "ETag"})

				// 206 multi-range
				rMulti, bMulti := doReq(method, rt.target, readerTok, map[string]string{"Range": "bytes=0-0, 2-2"})
				ctMulti := rMulti.Header.Get("Content-Type")
				if rMulti.StatusCode != http.StatusPartialContent || !strings.HasPrefix(ctMulti, "multipart/byteranges") {
					t.Errorf("%s 206 multi = (%d, CT=%q)", method, rMulti.StatusCode, ctMulti)
				}
				if method == http.MethodGet && (!strings.Contains(string(bMulti), "A") || !strings.Contains(string(bMulti), "C")) {
					t.Errorf("GET 206 multi missing expected byte parts: %q", string(bMulti))
				}
				if method == http.MethodHead && len(bMulti) != 0 {
					t.Errorf("HEAD 206 multi returned body %q", string(bMulti))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusPartialContent, "multipart/byteranges", rMulti.Header, []string{"Accept-Ranges", "Cache-Control", "Content-Length", "ETag"})

				// If-Range match -> 206; mismatch -> 200 full body
				rIRMatch, bIRMatch := doReq(method, rt.target, readerTok, map[string]string{"Range": "bytes=0-1", "If-Range": etag})
				if rIRMatch.StatusCode != http.StatusPartialContent {
					t.Errorf("%s If-Range match status = %d, want 206", method, rIRMatch.StatusCode)
				}
				if method == http.MethodGet && string(bIRMatch) != "AB" || method == http.MethodHead && len(bIRMatch) != 0 {
					t.Errorf("%s If-Range match body = %q", method, string(bIRMatch))
				}
				rIRMiss, bIRMiss := doReq(method, rt.target, readerTok, map[string]string{"Range": "bytes=0-1", "If-Range": `"other"`})
				if rIRMiss.StatusCode != http.StatusOK || rIRMiss.Header.Get("Content-Length") != "4" {
					t.Errorf("%s If-Range mismatch = (%d, CL=%q), want (200, 4)", method, rIRMiss.StatusCode, rIRMiss.Header.Get("Content-Length"))
				}
				if method == http.MethodGet && string(bIRMiss) != "ABCD" || method == http.MethodHead && len(bIRMiss) != 0 {
					t.Errorf("%s If-Range mismatch body = %q", method, string(bIRMiss))
				}

				// 416 Range Not Satisfiable (text/plain on GET, bodyless on HEAD)
				r416, b416 := doReq(method, rt.target, readerTok, map[string]string{"Range": "bytes=8-10"})
				if r416.StatusCode != http.StatusRequestedRangeNotSatisfiable || !strings.HasPrefix(r416.Header.Get("Content-Type"), "text/plain") || r416.Header.Get("Content-Range") != "bytes */4" {
					t.Errorf("%s 416 = (%d, CT=%q, CR=%q)", method, r416.StatusCode, r416.Header.Get("Content-Type"), r416.Header.Get("Content-Range"))
				}
				if r416.Header.Get("ETag") != "" || r416.Header.Get("Cache-Control") != "" {
					t.Errorf("%s 416 should strip ETag/Cache-Control, got ETag=%q CC=%q", method, r416.Header.Get("ETag"), r416.Header.Get("Cache-Control"))
				}
				if method == http.MethodGet && len(b416) == 0 || method == http.MethodHead && len(b416) != 0 {
					t.Errorf("%s 416 body = %q", method, string(b416))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusRequestedRangeNotSatisfiable, "text/plain", r416.Header, []string{"Content-Range"})

				// 412 Precondition Failed
				r412, b412 := doReq(method, rt.target, readerTok, map[string]string{"If-Match": `"other"`})
				if r412.StatusCode != http.StatusPreconditionFailed || len(b412) != 0 {
					t.Errorf("%s 412 = (%d, %q), want (412, empty)", method, r412.StatusCode, string(b412))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusPreconditionFailed, "", r412.Header, nil)

				// 304 Not Modified
				r304, b304 := doReq(method, rt.target, readerTok, map[string]string{"If-None-Match": etag})
				if r304.StatusCode != http.StatusNotModified || len(b304) != 0 {
					t.Errorf("%s 304 = (%d, %q), want (304, empty)", method, r304.StatusCode, string(b304))
				}
				checkSpecResponse(t, rt.specPath, method, http.StatusNotModified, "", r304.Header, []string{"Cache-Control", "ETag"})
			}
		})
	}
}
