package openapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// OpenAPIVersion is the OpenAPI specification version emitted by this package.
const OpenAPIVersion = "3.1.0"

// JSONSchemaDialect is the JSON Schema dialect used in generated OpenAPI 3.1 documents.
const JSONSchemaDialect = "https://json-schema.org/draft/2020-12/schema"

// Document represents a deterministic OpenAPI 3.1.0 specification document.
type Document struct {
	OpenAPI           string              `json:"openapi"`
	JSONSchemaDialect string              `json:"jsonSchemaDialect"`
	Info              InfoObject          `json:"info"`
	OperationCounts   OperationCounts     `json:"x-tobiten-operation-counts"`
	Paths             map[string]PathItem `json:"paths"`
	Components        ComponentsObject    `json:"components"`
}

// OperationCounts separates explicit route registrations from ServeMux-derived HEAD operations.
type OperationCounts struct {
	Explicit    int `json:"explicit"`
	DerivedHEAD int `json:"derived_head"`
}

// InfoObject describes the native REST API.
type InfoObject struct {
	Title       string `json:"title"`
	Version     string `json:"version"`
	Description string `json:"description"`
}

// PathItem maps lowercase HTTP methods to OpenAPI operation objects.
type PathItem map[string]OperationObject

// OperationObject is the serialized OpenAPI 3.1 representation of one HTTP method on a path.
type OperationObject struct {
	OperationID string                    `json:"operationId"`
	Tags        []string                  `json:"tags,omitempty"`
	Summary     string                    `json:"summary,omitempty"`
	Description string                    `json:"description,omitempty"`
	Security    []map[string][]string     `json:"security"`
	Parameters  []ParameterObject         `json:"parameters,omitempty"`
	RequestBody *RequestBodyObject        `json:"requestBody,omitempty"`
	Responses   map[string]ResponseObject `json:"responses"`
	Access      AccessRule                `json:"x-tobiten-access"`
	DerivedHEAD bool                      `json:"x-tobiten-derived-head,omitempty"`
}

// ParameterObject represents an OpenAPI 3.1 operation parameter.
type ParameterObject struct {
	Name        string  `json:"name"`
	In          string  `json:"in"`
	Required    bool    `json:"required"`
	Description string  `json:"description,omitempty"`
	Schema      *Schema `json:"schema"`
}

// RequestBodyObject represents an OpenAPI 3.1 request body.
type RequestBodyObject struct {
	Required    bool                       `json:"required"`
	Description string                     `json:"description,omitempty"`
	Content     map[string]MediaTypeObject `json:"content"`
}

// ResponseObject represents an OpenAPI 3.1 response object.
type ResponseObject struct {
	Description string                     `json:"description"`
	Headers     map[string]HeaderObject    `json:"headers,omitempty"`
	Content     map[string]MediaTypeObject `json:"content,omitempty"`
}

// HeaderObject represents an OpenAPI 3.1 response header.
type HeaderObject struct {
	Description string  `json:"description,omitempty"`
	Schema      *Schema `json:"schema"`
}

// MediaTypeObject represents an OpenAPI 3.1 media type payload schema.
type MediaTypeObject struct {
	Schema *Schema `json:"schema"`
}

// SecuritySchemeObject represents an OpenAPI 3.1 authentication scheme definition.
type SecuritySchemeObject struct {
	Type         string `json:"type"`
	Scheme       string `json:"scheme,omitempty"`
	BearerFormat string `json:"bearerFormat,omitempty"`
	In           string `json:"in,omitempty"`
	Name         string `json:"name,omitempty"`
	Description  string `json:"description,omitempty"`
}

// ComponentsObject holds reusable schemas and security schemes.
type ComponentsObject struct {
	SecuritySchemes map[string]SecuritySchemeObject `json:"securitySchemes"`
	Schemas         map[string]*Schema              `json:"schemas"`
}

func defaultSecurityRequirements() []map[string][]string {
	return []map[string][]string{
		{"basicAuth": {}},
		{"bearerAuth": {}},
		{"apiKeyHeader": {}},
		{"sessionCookie": {}},
	}
}

func defaultSecuritySchemes() map[string]SecuritySchemeObject {
	return map[string]SecuritySchemeObject{
		"basicAuth": {
			Type:        "http",
			Scheme:      "basic",
			Description: "HTTP Basic authentication with username and password (or PAT in password field).",
		},
		"bearerAuth": {
			Type:         "http",
			Scheme:       "bearer",
			BearerFormat: "PAT",
			Description:  "Personal Access Token sent via Authorization: Bearer <token>.",
		},
		"apiKeyHeader": {
			Type:        "apiKey",
			In:          "header",
			Name:        "X-API-Key",
			Description: "Personal Access Token sent via X-API-Key header.",
		},
		"sessionCookie": {
			Type:        "apiKey",
			In:          "cookie",
			Name:        "tobiten_session",
			Description: "HttpOnly native session cookie; state-changing mutations also require X-CSRF-Token.",
		},
	}
}

// BuildDocument validates ops and produces a deterministic OpenAPI 3.1.0 document.
// For every explicit GET operation it also emits a derived bodyless HEAD operation
// reflecting net/http ServeMux dispatch, while counting explicit and derived entries separately.
func BuildDocument(ops []Operation) (*Document, error) {
	if err := ValidateOperations(ops); err != nil {
		return nil, err
	}

	paths := make(map[string]PathItem)
	seenIDs := make(map[string]struct{}, len(ops)*2)
	for _, op := range ops {
		seenIDs[op.ID] = struct{}{}
	}
	derivedCount := 0

	for _, op := range ops {
		item := paths[op.Path]
		if item == nil {
			item = make(PathItem)
		}
		methodKey := strings.ToLower(op.Method)
		item[methodKey] = buildOperationObject(op, false)

		if op.Method == http.MethodGet {
			headObj := buildOperationObject(op, true)
			if _, dup := seenIDs[headObj.OperationID]; dup {
				return nil, fmt.Errorf("derived HEAD operation ID %q collides with existing operation ID", headObj.OperationID)
			}
			seenIDs[headObj.OperationID] = struct{}{}
			item["head"] = headObj
			derivedCount++
		}
		paths[op.Path] = item
	}

	return &Document{
		OpenAPI:           OpenAPIVersion,
		JSONSchemaDialect: JSONSchemaDialect,
		Info: InfoObject{
			Title:       "Tobiten Native API",
			Version:     "v1",
			Description: "Generated contract for Tobiten native /api/v1 operations. Compatibility mounts (/komga, /opds, /mcp) and /healthz are excluded.",
		},
		OperationCounts: OperationCounts{
			Explicit:    len(ops),
			DerivedHEAD: derivedCount,
		},
		Paths: paths,
		Components: ComponentsObject{
			SecuritySchemes: defaultSecuritySchemes(),
			Schemas:         componentSchemas(),
		},
	}, nil
}

func buildOperationObject(op Operation, derivedHEAD bool) OperationObject {
	security := []map[string][]string{}
	if !op.Access.Public {
		security = defaultSecurityRequirements()
	}

	var params []ParameterObject
	if len(op.Parameters) > 0 {
		params = make([]ParameterObject, len(op.Parameters))
		for i, p := range op.Parameters {
			params[i] = ParameterObject{
				Name:        p.Name,
				In:          string(p.In),
				Required:    p.Required,
				Description: p.Description,
				Schema:      cloneSchema(p.Schema),
			}
		}
	}

	var reqBody *RequestBodyObject
	if !derivedHEAD && op.RequestBody != nil {
		content := make(map[string]MediaTypeObject, len(op.RequestBody.Content))
		for mt, mc := range op.RequestBody.Content {
			content[mt] = MediaTypeObject{Schema: cloneSchema(mc.Schema)}
		}
		reqBody = &RequestBodyObject{
			Required:    op.RequestBody.Required,
			Description: op.RequestBody.Description,
			Content:     content,
		}
	}

	responses := make(map[string]ResponseObject, len(op.Responses))
	for _, r := range op.Responses {
		var headers map[string]HeaderObject
		if len(r.Headers) > 0 {
			headers = make(map[string]HeaderObject, len(r.Headers))
			for name, h := range r.Headers {
				headers[name] = HeaderObject{
					Description: h.Description,
					Schema:      cloneSchema(h.Schema),
				}
			}
		}
		var content map[string]MediaTypeObject
		if !derivedHEAD && len(r.Content) > 0 {
			content = make(map[string]MediaTypeObject, len(r.Content))
			for mt, mc := range r.Content {
				content[mt] = MediaTypeObject{Schema: cloneSchema(mc.Schema)}
			}
		}
		responses[strconv.Itoa(r.Status)] = ResponseObject{
			Description: r.Description,
			Headers:     headers,
			Content:     content,
		}
	}

	opID := op.ID
	summary := op.Summary
	if derivedHEAD {
		opID = derivedHeadOperationID(op.ID)
		summary = op.Summary + " (headers only)"
	}

	var tags []string
	if op.Tag != "" {
		tags = []string{op.Tag}
	}

	access := op.Access
	if access.RequiredPermissions != nil {
		cp := make([]string, len(access.RequiredPermissions))
		copy(cp, access.RequiredPermissions)
		access.RequiredPermissions = cp
	}

	return OperationObject{
		OperationID: opID,
		Tags:        tags,
		Summary:     summary,
		Description: op.Description,
		Security:    security,
		Parameters:  params,
		RequestBody: reqBody,
		Responses:   responses,
		Access:      access,
		DerivedHEAD: derivedHEAD,
	}
}

func derivedHeadOperationID(getID string) string {
	if getID == "" {
		return "head"
	}
	return "head" + strings.ToUpper(getID[:1]) + getID[1:]
}

// GenerateOpenAPI returns the validated OpenAPI 3.1.0 document for this module's native operations.
func (m *Module) GenerateOpenAPI() (*Document, error) {
	return BuildDocument(m.Operations())
}

// MarshalOpenAPI encodes the module's deterministic OpenAPI 3.1.0 document as canonical JSON.
func (m *Module) MarshalOpenAPI() ([]byte, error) {
	doc, err := m.GenerateOpenAPI()
	if err != nil {
		return nil, err
	}
	return MarshalDocument(doc)
}

// MarshalDocument encodes doc as canonical, deterministically formatted JSON without HTML escaping.
func MarshalDocument(doc *Document) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
