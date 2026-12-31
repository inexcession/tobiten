package openapi

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/inexcession/tobiten/internal/domain"
)

// NativeAPIPrefix is the URL prefix owned by the native REST API module (ADR-0005).
const NativeAPIPrefix = "/api/v1/"

// ParamIn identifies where an OpenAPI operation parameter is carried.
type ParamIn string

// Supported OpenAPI parameter locations.
const (
	ParamInPath   ParamIn = "path"
	ParamInQuery  ParamIn = "query"
	ParamInHeader ParamIn = "header"
)

// ParameterSpec describes a single typed parameter on a native operation.
type ParameterSpec struct {
	Name        string
	In          ParamIn
	Required    bool
	Description string
	Schema      *Schema
}

// MediaContent describes the payload schema for one HTTP media type.
type MediaContent struct {
	Schema *Schema
}

// HeaderSpec describes a response header declared on an operation response.
type HeaderSpec struct {
	Description string
	Schema      *Schema
}

// RequestBodySpec describes the request body accepted by an operation.
type RequestBodySpec struct {
	Required    bool
	Description string
	Content     map[string]MediaContent
}

// ResponseSpec describes one HTTP status code response on an operation.
type ResponseSpec struct {
	Status      int
	Description string
	Headers     map[string]HeaderSpec
	Content     map[string]MediaContent
}

// AccessRule captures the authorization and visibility rule enforced by an operation.
type AccessRule struct {
	Public                 bool     `json:"public"`
	PublicReason           string   `json:"public_reason,omitempty"`
	RequiredPermissions    []string `json:"required_permissions,omitempty"`
	AllCurrentPermissions  bool     `json:"all_current_permissions,omitempty"`
	VisibilityRule         string   `json:"visibility_rule,omitempty"`
	Rule                   string   `json:"rule"`
	CSRFForCookieMutations bool     `json:"csrf_for_cookie_mutations,omitempty"`
}

// Operation declares one explicit native REST route together with its contract metadata.
type Operation struct {
	ID          string
	Method      string
	Path        string
	Tag         string
	Summary     string
	Description string
	Access      AccessRule
	Parameters  []ParameterSpec
	RequestBody *RequestBodySpec
	Responses   []ResponseSpec
	Handler     http.HandlerFunc
}

// Pattern returns the net/http ServeMux registration pattern ("METHOD /path").
func (o Operation) Pattern() string {
	return o.Method + " " + o.Path
}

// Clone returns a deep copy of o's metadata without exposing mutable internal slices or maps.
func (o Operation) Clone() Operation {
	cp := o
	cp.Access.RequiredPermissions = slices.Clone(o.Access.RequiredPermissions)
	if len(o.Parameters) > 0 {
		cp.Parameters = make([]ParameterSpec, len(o.Parameters))
		for i, p := range o.Parameters {
			cp.Parameters[i] = p
			cp.Parameters[i].Schema = cloneSchema(p.Schema)
		}
	}
	if o.RequestBody != nil {
		rb := &RequestBodySpec{
			Required:    o.RequestBody.Required,
			Description: o.RequestBody.Description,
			Content:     cloneMediaContentMap(o.RequestBody.Content),
		}
		cp.RequestBody = rb
	}
	if len(o.Responses) > 0 {
		cp.Responses = make([]ResponseSpec, len(o.Responses))
		for i, r := range o.Responses {
			cp.Responses[i] = ResponseSpec{
				Status:      r.Status,
				Description: r.Description,
				Headers:     cloneHeaderSpecMap(r.Headers),
				Content:     cloneMediaContentMap(r.Content),
			}
		}
	}
	return cp
}

func cloneMediaContentMap(src map[string]MediaContent) map[string]MediaContent {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]MediaContent, len(src))
	for k, v := range src {
		out[k] = MediaContent{Schema: cloneSchema(v.Schema)}
	}
	return out
}

func cloneHeaderSpecMap(src map[string]HeaderSpec) map[string]HeaderSpec {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]HeaderSpec, len(src))
	for k, v := range src {
		out[k] = HeaderSpec{
			Description: v.Description,
			Schema:      cloneSchema(v.Schema),
		}
	}
	return out
}

func isAllowedPublicOperation(method, path string) bool {
	return method == http.MethodPost && (path == "/api/v1/auth/login" || path == "/api/v1/auth/setup")
}

func isAllowedMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func extractPathPlaceholders(path string) ([]string, error) {
	var names []string
	rest := path
	for {
		start := strings.IndexByte(rest, '{')
		if start < 0 {
			if strings.ContainsRune(rest, '}') {
				return nil, fmt.Errorf("unmatched closing brace in path %q", path)
			}
			break
		}
		rest = rest[start+1:]
		end := strings.IndexByte(rest, '}')
		if end <= 0 {
			return nil, fmt.Errorf("invalid path parameter placeholder in %q", path)
		}
		name := rest[:end]
		if strings.ContainsRune(name, '{') || strings.ContainsRune(name, '/') {
			return nil, fmt.Errorf("invalid path parameter placeholder %q in %q", name, path)
		}
		names = append(names, name)
		rest = rest[end+1:]
	}
	return names, nil
}

// ValidateOperations verifies that a set of native operation declarations is unambiguous,
// stays strictly inside /api/v1/, respects the closed public allowlist, and carries complete
// response and parameter metadata.
func ValidateOperations(ops []Operation) error {
	if len(ops) == 0 {
		return errors.New("at least one native operation is required")
	}

	seenIDs := make(map[string]string, len(ops))
	seenPatterns := make(map[string]string, len(ops))

	for _, op := range ops {
		if err := validateOperationBasics(op, seenIDs, seenPatterns); err != nil {
			return err
		}
		if err := validateOperationParams(op); err != nil {
			return err
		}
		if err := validateOperationResponses(op); err != nil {
			return err
		}
	}
	return nil
}

func validateOperationBasics(op Operation, seenIDs, seenPatterns map[string]string) error {
	if strings.TrimSpace(op.ID) == "" {
		return fmt.Errorf("operation %s %s has empty operation ID", op.Method, op.Path)
	}
	if prev, dup := seenIDs[op.ID]; dup {
		return fmt.Errorf("duplicate operation ID %q on %s (already used by %s)", op.ID, op.Pattern(), prev)
	}
	seenIDs[op.ID] = op.Pattern()

	if !isAllowedMethod(op.Method) {
		return fmt.Errorf("operation %q uses unsupported method %q (GET HEAD is derived automatically)", op.ID, op.Method)
	}
	if !strings.HasPrefix(op.Path, NativeAPIPrefix) {
		return fmt.Errorf("operation %q path %q must start with %q", op.ID, op.Path, NativeAPIPrefix)
	}
	if strings.HasPrefix(op.Path, "/api/v1/openapi") && op.Access.Public {
		return fmt.Errorf("operation %q cannot expose an anonymous OpenAPI spec route", op.ID)
	}
	pattern := op.Pattern()
	if prev, dup := seenPatterns[pattern]; dup {
		return fmt.Errorf("duplicate route pattern %q on %q (already registered by %q)", pattern, op.ID, prev)
	}
	seenPatterns[pattern] = op.ID

	if op.Access.Public && !isAllowedPublicOperation(op.Method, op.Path) {
		return fmt.Errorf("operation %q (%s) is not in the closed unauthenticated allowlist", op.ID, pattern)
	}
	if !op.Access.Public && strings.TrimSpace(op.Access.Rule) == "" {
		return fmt.Errorf("authenticated operation %q (%s) must declare an access rule", op.ID, pattern)
	}
	if op.Access.Public && strings.TrimSpace(op.Access.PublicReason) == "" {
		return fmt.Errorf("public operation %q (%s) must declare a public reason", op.ID, pattern)
	}
	return nil
}

func validateOperationParams(op Operation) error {
	placeholders, err := extractPathPlaceholders(op.Path)
	if err != nil {
		return fmt.Errorf("operation %q: %w", op.ID, err)
	}
	placeholderSet := make(map[string]bool, len(placeholders))
	for _, ph := range placeholders {
		if placeholderSet[ph] {
			return fmt.Errorf("operation %q has duplicate path placeholder %q", op.ID, ph)
		}
		placeholderSet[ph] = true
	}

	seenParams := make(map[string]bool, len(op.Parameters))
	declaredPathParams := make(map[string]bool, len(placeholders))
	for _, p := range op.Parameters {
		if strings.TrimSpace(p.Name) == "" {
			return fmt.Errorf("operation %q has parameter with empty name", op.ID)
		}
		switch p.In {
		case ParamInPath, ParamInQuery, ParamInHeader:
		default:
			return fmt.Errorf("operation %q parameter %q has invalid location %q", op.ID, p.Name, p.In)
		}
		key := string(p.In) + ":" + p.Name
		if seenParams[key] {
			return fmt.Errorf("operation %q has duplicate parameter %s", op.ID, key)
		}
		seenParams[key] = true
		if p.Schema == nil {
			return fmt.Errorf("operation %q parameter %s is missing schema", op.ID, key)
		}
		if p.In == ParamInPath {
			if !p.Required {
				return fmt.Errorf("operation %q path parameter %q must be required", op.ID, p.Name)
			}
			if !placeholderSet[p.Name] {
				return fmt.Errorf("operation %q path parameter %q does not appear in %q", op.ID, p.Name, op.Path)
			}
			declaredPathParams[p.Name] = true
		}
	}
	for ph := range placeholderSet {
		if !declaredPathParams[ph] {
			return fmt.Errorf("operation %q path placeholder %q is not declared in parameters", op.ID, ph)
		}
	}
	return nil
}

func validateOperationResponses(op Operation) error {
	if len(op.Responses) == 0 {
		return fmt.Errorf("operation %q must declare at least one response", op.ID)
	}
	seenStatus := make(map[int]bool, len(op.Responses))
	for _, r := range op.Responses {
		if r.Status < 100 || r.Status > 599 {
			return fmt.Errorf("operation %q has invalid response status %d", op.ID, r.Status)
		}
		if seenStatus[r.Status] {
			return fmt.Errorf("operation %q has duplicate response status %d", op.ID, r.Status)
		}
		seenStatus[r.Status] = true
	}
	return nil
}

// Operations returns a defensive copy of the module's explicit native operation declarations.
// Derived HEAD operations generated by ServeMux for GET patterns are excluded from this slice
// and materialized separately by BuildDocument.
func (m *Module) Operations() []Operation {
	src := m.operations()
	out := make([]Operation, len(src))
	for i, op := range src {
		out[i] = op.Clone()
	}
	return out
}

func (m *Module) operations() []Operation {
	var allPerms []string
	for _, p := range domain.AllPermissions() {
		allPerms = append(allPerms, string(p))
	}
	sort.Strings(allPerms)

	ops := append(authOperations(m), jobAndEventOperations(m)...)
	ops = append(ops, libraryReadOperations(m)...)
	ops = append(ops, mediaAndProgressOperations(m)...)
	ops = append(ops, metadataOperations(m)...)
	ops = append(ops, epubOperations(m)...)
	ops = append(ops, libraryAdminOperations(m, allPerms)...)
	return ops
}

func authOperations(m *Module) []Operation {
	return []Operation{
		{
			ID:          "authLogin",
			Method:      http.MethodPost,
			Path:        "/api/v1/auth/login",
			Tag:         "auth",
			Summary:     "Create a native session",
			Description: "Authenticates with username and password (16 KiB max JSON body, 10s read deadline) and issues a native session cookie and CSRF token.",
			Access: AccessRule{
				Public:       true,
				PublicReason: "Public login endpoint (closed allowlist, ADR-0006 §1)",
				Rule:         "Public login only",
			},
			RequestBody: jsonBody("Login credentials.", schemaRef("LoginRequest")),
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "Authenticated user and optional session CSRF token.", schemaRef("LoginResponse"), map[string]HeaderSpec{
					"Cache-Control": stringHeader("Set to no-store when a session is issued."),
					"Set-Cookie":    stringHeader("Native HttpOnly session cookie (tobiten_session)."),
					"X-CSRF-Token":  stringHeader("Session-bound CSRF header token."),
				}),
				errorJSONResponse(http.StatusBadRequest, "Invalid request body or missing credentials."),
				errorJSONResponse(http.StatusUnauthorized, "Invalid username or password."),
				errorJSONResponse(http.StatusRequestTimeout, "Request body read timed out."),
				errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large."),
				errorJSONResponse(http.StatusTooManyRequests, "Too many authentication attempts."),
				errorJSONResponse(http.StatusServiceUnavailable, "Authentication service unavailable or busy."),
				errorJSONResponse(http.StatusInternalServerError, "Authentication error."),
			},
			Handler: m.handleLogin,
		},
		{
			ID:          "authSetup",
			Method:      http.MethodPost,
			Path:        "/api/v1/auth/setup",
			Tag:         "auth",
			Summary:     "Bootstrap the initial administrator",
			Description: "Creates the first administrator account while first-run setup is unsealed (16 KiB max JSON body, 10s read deadline).",
			Access: AccessRule{
				Public:       true,
				PublicReason: "Public first-run bootstrap while unsealed (closed allowlist, ADR-0006 §1, ADR-0014 §1)",
				Rule:         "Public bootstrap, unsealed only",
			},
			RequestBody: jsonBody("First-run bootstrap token and initial admin account.", schemaRef("SetupAdminRequest")),
			Responses: []ResponseSpec{
				jsonResponse(http.StatusCreated, "Initial administrator created.", schemaRef("SetupResponse"), nil),
				errorJSONResponse(http.StatusBadRequest, "Invalid setup request or parameters."),
				errorJSONResponse(http.StatusUnauthorized, "Invalid setup token."),
				errorJSONResponse(http.StatusForbidden, "First-run setup is permanently sealed."),
				errorJSONResponse(http.StatusRequestTimeout, "Request body read timed out."),
				errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large."),
				errorJSONResponse(http.StatusServiceUnavailable, "Setup service unavailable."),
				errorJSONResponse(http.StatusInternalServerError, "Setup failed."),
			},
			Handler: m.handleSetup,
		},
	}
}

func jobAndEventOperations(m *Module) []Operation {
	return []Operation{
		{
			ID:          "getJob",
			Method:      http.MethodGet,
			Path:        "/api/v1/jobs/{job_id}",
			Tag:         "jobs",
			Summary:     "Get job status",
			Description: "Returns the snapshot of a durable background job visible to the caller.",
			Access: AccessRule{
				VisibilityRule: "job_creator_or_jobs_read_all",
				Rule:           "Creator or jobs:read_all; jobs without a creator require jobs:read_all; invisible jobs return 404",
			},
			Parameters: []ParameterSpec{
				pathIDParam("job_id", "Opaque job identifier."),
			},
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "Job snapshot.", schemaRef("JobInfo"), noStoreHeaders()),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusNotFound, "Job not found or not visible to caller."),
				errorJSONResponse(http.StatusServiceUnavailable, "Job service unavailable."),
			},
			Handler: m.handleGetJob,
		},
		{
			ID:          "cancelJob",
			Method:      http.MethodPost,
			Path:        "/api/v1/jobs/{job_id}/cancel",
			Tag:         "jobs",
			Summary:     "Cancel a background job",
			Description: "Requests cancellation of a visible durable background job.",
			Access: AccessRule{
				VisibilityRule:         "job_cancel_authority",
				Rule:                   "Visible job and cancellation authority: creator requires jobs:cancel_own; others or creatorless jobs require jobs:read_all and jobs:cancel_all",
				CSRFForCookieMutations: true,
			},
			Parameters: []ParameterSpec{
				pathIDParam("job_id", "Opaque job identifier."),
			},
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "Updated job snapshot including cancel_requested.", schemaRef("JobInfo"), noStoreHeaders()),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Caller lacks cancellation authority or CSRF token is invalid."),
				errorJSONResponse(http.StatusNotFound, "Job not found or not visible to caller."),
				errorJSONResponse(http.StatusConflict, "Job is already in a terminal state."),
				errorJSONResponse(http.StatusServiceUnavailable, "Job service unavailable."),
			},
			Handler: m.handleCancelJob,
		},
		{
			ID:          "streamEvents",
			Method:      http.MethodGet,
			Path:        "/api/v1/events",
			Tag:         "events",
			Summary:     "Stream authenticated server-sent events",
			Description: "Opens the shared authenticated SSE event stream filtered to events visible to the caller.",
			Access: AccessRule{
				VisibilityRule: "event_visibility",
				Rule:           "Authenticated, enforce event visibility",
			},
			Parameters: []ParameterSpec{
				queryStringParam("job_id", "Optional opaque job identifier filter."),
			},
			Responses: []ResponseSpec{
				{
					Status:      http.StatusOK,
					Description: "Authenticated server-sent event stream.",
					Headers: map[string]HeaderSpec{
						"Cache-Control":     stringHeader("Set to no-cache, no-store."),
						"X-Accel-Buffering": stringHeader("Set to no to disable proxy buffering."),
					},
					Content: map[string]MediaContent{
						"text/event-stream": {Schema: sseStreamSchema()},
					},
				},
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Forbidden."),
				errorJSONResponse(http.StatusNotFound, "Filtered job not found or not visible."),
				errorJSONResponse(http.StatusServiceUnavailable, "Event service unavailable."),
			},
			Handler: m.handleEvents,
		},
	}
}

func thumbnailHeaderParams() []ParameterSpec {
	return []ParameterSpec{
		headerParam("If-Match", "Optional strong ETag precondition; mismatch returns 412 Precondition Failed with an empty body."),
		headerParam("If-None-Match", "Optional ETag validator; match returns 304 Not Modified with an empty body."),
		headerParam("Range", "Optional HTTP byte range specifier (e.g. bytes=0-1)."),
		headerParam("If-Range", "Optional strong ETag condition gating whether Range is honored (206) or full content is returned (200)."),
	}
}

func thumbnailResponses() []ResponseSpec {
	imageContent := map[string]MediaContent{
		"image/jpeg": {Schema: binaryBytesSchema()},
		"image/png":  {Schema: binaryBytesSchema()},
		"image/webp": {Schema: binaryBytesSchema()},
	}
	partialContent := map[string]MediaContent{
		"image/jpeg":           {Schema: binaryBytesSchema()},
		"image/png":            {Schema: binaryBytesSchema()},
		"image/webp":           {Schema: binaryBytesSchema()},
		"multipart/byteranges": {Schema: binaryBytesSchema()},
	}
	return []ResponseSpec{
		{
			Status:      http.StatusOK,
			Description: "Encoded cover thumbnail bytes.",
			Headers: map[string]HeaderSpec{
				"Accept-Ranges":  stringHeader("Set to bytes."),
				"Cache-Control":  stringHeader("Set to private, no-cache."),
				"Content-Length": stringHeader("Total byte length of the thumbnail representation."),
				"ETag":           stringHeader("Strong or weak entity tag for conditional requests."),
			},
			Content: imageContent,
		},
		{
			Status:      http.StatusPartialContent,
			Description: "Partial byte range(s) of the cover thumbnail.",
			Headers: map[string]HeaderSpec{
				"Accept-Ranges":  stringHeader("Set to bytes."),
				"Cache-Control":  stringHeader("Set to private, no-cache."),
				"Content-Length": stringHeader("Byte length of the partial response payload."),
				"Content-Range":  stringHeader("Single-range bounds (bytes <start>-<end>/<size>); omitted for multipart/byteranges."),
				"ETag":           stringHeader("Strong or weak entity tag for conditional requests."),
			},
			Content: partialContent,
		},
		{
			Status:      http.StatusNotModified,
			Description: "Cached thumbnail representation is still current (If-None-Match matched ETag).",
			Headers: map[string]HeaderSpec{
				"Cache-Control": stringHeader("Set to private, no-cache."),
				"ETag":          stringHeader("Strong or weak entity tag for conditional requests."),
			},
		},
		errorJSONResponse(http.StatusBadRequest, "Invalid identifier."),
		errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
		errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
		errorJSONResponse(http.StatusNotFound, "Resource or thumbnail not found or not visible."),
		{
			Status:      http.StatusPreconditionFailed,
			Description: "Precondition failed (If-Match did not match current ETag).",
		},
		{
			Status:      http.StatusRequestedRangeNotSatisfiable,
			Description: "Requested byte range is invalid or does not overlap the thumbnail.",
			Headers: map[string]HeaderSpec{
				"Content-Range": stringHeader("Set to bytes */<size> when the requested range does not overlap."),
			},
			Content: map[string]MediaContent{
				"text/plain": {Schema: strSchema()},
			},
		},
		errorJSONResponse(http.StatusServiceUnavailable, "Curation service unavailable."),
		errorJSONResponse(http.StatusInternalServerError, "Invalid cover rendition."),
	}
}

func libraryReadOperations(m *Module) []Operation {
	libReadAccess := AccessRule{
		RequiredPermissions: []string{string(domain.PermissionLibraryRead)},
		VisibilityRule:      "resource_visibility",
		Rule:                "library:read and resource visibility",
	}
	ops := []Operation{
		{
			ID:          "listLibraries",
			Method:      http.MethodGet,
			Path:        "/api/v1/libraries",
			Tag:         "libraries",
			Summary:     "List visible libraries",
			Description: "Returns a paginated list of libraries visible to the caller. Host filesystem paths are redacted unless caller holds library:admin.",
			Access:      libReadAccess,
			Parameters:  paginationParams(),
			Responses:   standardJSONReadResponses("LibraryPage", "Paginated list of libraries."),
			Handler:     m.handleListLibraries,
		},
		{
			ID:          "getLibrary",
			Method:      http.MethodGet,
			Path:        "/api/v1/libraries/{id}",
			Tag:         "libraries",
			Summary:     "Get a library",
			Description: "Returns one library visible to the caller. Host filesystem paths are redacted unless caller holds library:admin.",
			Access:      libReadAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque library identifier.")},
			Responses:   standardJSONReadResponses("Library", "Library details."),
			Handler:     m.handleGetLibrary,
		},
		{
			ID:          "browseLibraryFolder",
			Method:      http.MethodGet,
			Path:        "/api/v1/libraries/{id}/folders",
			Tag:         "libraries",
			Summary:     "Browse a library folder",
			Description: "Lists immediate child folders and available files within a visible library folder.",
			Access:      libReadAccess,
			Parameters: append([]ParameterSpec{
				pathIDParam("id", "Opaque library identifier."),
				queryStringParam("path", "Raw UTF-8 relative folder path."),
				queryStringParam("path_hex", "Hex-encoded relative folder path bytes (mutually exclusive with path)."),
			}, paginationParams()...),
			Responses: standardJSONReadResponses("FolderBrowseResult", "Paginated folder entries."),
			Handler:   m.handleBrowseLibraryFolder,
		},
	}
	ops = append(ops, seriesReadOperations(m, libReadAccess)...)
	ops = append(ops, volumeReadOperations(m, libReadAccess)...)
	return ops
}

func seriesReadOperations(m *Module, libReadAccess AccessRule) []Operation {
	return []Operation{
		{
			ID:          "listSeries",
			Method:      http.MethodGet,
			Path:        "/api/v1/series",
			Tag:         "series",
			Summary:     "List visible series",
			Description: "Returns a paginated list of series visible to the caller.",
			Access:      libReadAccess,
			Parameters: append([]ParameterSpec{
				queryStringParam("library_id", "Optional opaque library identifier filter."),
				queryStringParam("search", "Optional search query string."),
			}, paginationParams()...),
			Responses: standardJSONReadResponses("SeriesPage", "Paginated list of series."),
			Handler:   m.handleListSeries,
		},
		{
			ID:          "getSeries",
			Method:      http.MethodGet,
			Path:        "/api/v1/series/{id}",
			Tag:         "series",
			Summary:     "Get a series",
			Description: "Returns one series visible to the caller.",
			Access:      libReadAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque series identifier.")},
			Responses:   standardJSONReadResponses("Series", "Series details."),
			Handler:     m.handleGetSeries,
		},
		{
			ID:          "getSeriesThumbnail",
			Method:      http.MethodGet,
			Path:        "/api/v1/series/{id}/thumbnail",
			Tag:         "series",
			Summary:     "Get a series thumbnail",
			Description: "Returns the authorized thumbnail image bytes for a visible series.",
			Access:      libReadAccess,
			Parameters:  append([]ParameterSpec{pathIDParam("id", "Opaque series identifier.")}, thumbnailHeaderParams()...),
			Responses:   thumbnailResponses(),
			Handler:     m.handleGetSeriesThumbnail,
		},
	}
}

func volumeReadOperations(m *Module, libReadAccess AccessRule) []Operation {
	return []Operation{
		{
			ID:          "listVolumes",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes",
			Tag:         "volumes",
			Summary:     "List visible volumes",
			Description: "Returns a paginated list of volumes visible to the caller, including observed asset diagnostics.",
			Access:      libReadAccess,
			Parameters: append([]ParameterSpec{
				queryStringParam("library_id", "Optional opaque library identifier filter."),
				queryStringParam("series_id", "Optional opaque series identifier filter."),
				queryStringParam("search", "Optional search query string."),
			}, paginationParams()...),
			Responses: standardJSONReadResponses("VolumePage", "Paginated list of volumes."),
			Handler:   m.handleListVolumes,
		},
		{
			ID:          "getVolume",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}",
			Tag:         "volumes",
			Summary:     "Get a volume",
			Description: "Returns one volume visible to the caller, including observed asset diagnostics.",
			Access:      libReadAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			Responses:   standardJSONReadResponses("Volume", "Volume details."),
			Handler:     m.handleGetVolume,
		},
		{
			ID:          "getVolumeThumbnail",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}/thumbnail",
			Tag:         "volumes",
			Summary:     "Get a volume thumbnail",
			Description: "Returns the authorized thumbnail image bytes for a visible volume.",
			Access:      libReadAccess,
			Parameters:  append([]ParameterSpec{pathIDParam("id", "Opaque volume identifier.")}, thumbnailHeaderParams()...),
			Responses:   thumbnailResponses(),
			Handler:     m.handleGetVolumeThumbnail,
		},
	}
}

func mediaAndProgressOperations(m *Module) []Operation {
	return append(mediaOperations(m), progressOperations(m)...)
}

func mediaOperations(m *Module) []Operation {
	libReadAccess := AccessRule{
		RequiredPermissions: []string{string(domain.PermissionLibraryRead)},
		VisibilityRule:      "resource_visibility",
		Rule:                "library:read and resource visibility",
	}
	return []Operation{
		listVolumePagesOperation(m, libReadAccess),
		getVolumePageOperation(m, libReadAccess),
		getVolumeFileOperation(m, libReadAccess),
	}
}

func listVolumePagesOperation(m *Module, libReadAccess AccessRule) Operation {
	return Operation{
		ID:          "listVolumePages",
		Method:      http.MethodGet,
		Path:        "/api/v1/volumes/{id}/pages",
		Tag:         "volumes",
		Summary:     "List volume pages",
		Description: "Returns the 1-based ordered image page manifest for the selected permitted asset (empty for reflowable EPUB). Passive reads never mutate progress.",
		Access:      libReadAccess,
		Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
		Responses:   standardJSONReadResponses("VolumePageManifest", "Ordered 1-based image page manifest."),
		Handler:     m.handleListVolumePages,
	}
}

func getVolumePageOperation(m *Module, libReadAccess AccessRule) Operation {
	pageStreamHeaders := map[string]HeaderSpec{
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"Content-Length":         stringHeader("Byte length of the page representation when known."),
		"ETag":                   stringHeader("Entity tag bound to the selected asset revision and page."),
		"X-Aspect-Ratio":         stringHeader("Width divided by height when dimensions are known."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
		"X-Page-Height":          stringHeader("Pixel height of the page when known."),
		"X-Page-Width":           stringHeader("Pixel width of the page when known."),
	}
	pageNotModHeaders := map[string]HeaderSpec{
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"ETag":                   stringHeader("Entity tag bound to the selected asset revision and page."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
	}
	return Operation{
		ID:          "getVolumePage",
		Method:      http.MethodGet,
		Path:        "/api/v1/volumes/{id}/pages/{page}",
		Tag:         "volumes",
		Summary:     "Stream a volume page image",
		Description: "Streams one 1-based image page from the selected permitted asset (or PNG conversion when requested). Passive reads never mutate progress.",
		Access:      libReadAccess,
		Parameters: []ParameterSpec{
			pathIDParam("id", "Opaque volume identifier."),
			{
				Name:        "page",
				In:          ParamInPath,
				Required:    true,
				Description: "One-based image page number.",
				Schema:      &Schema{Type: "integer", Minimum: intPtr(1)},
			},
			queryStringParam("convert", "Optional target image format (only png is supported)."),
			headerParam("If-None-Match", "Optional ETag validator; match returns 304 Not Modified."),
		},
		Responses: []ResponseSpec{
			{
				Status:      http.StatusOK,
				Description: "Page image bytes.",
				Headers:     pageStreamHeaders,
				Content: map[string]MediaContent{
					"application/octet-stream": {Schema: binaryBytesSchema()},
					"image/avif":               {Schema: binaryBytesSchema()},
					"image/bmp":                {Schema: binaryBytesSchema()},
					"image/gif":                {Schema: binaryBytesSchema()},
					"image/jpeg":               {Schema: binaryBytesSchema()},
					"image/jxl":                {Schema: binaryBytesSchema()},
					"image/png":                {Schema: binaryBytesSchema()},
					"image/tiff":               {Schema: binaryBytesSchema()},
					"image/webp":               {Schema: binaryBytesSchema()},
				},
			},
			{
				Status:      http.StatusNotModified,
				Description: "Page representation matches If-None-Match.",
				Headers:     pageNotModHeaders,
			},
			errorJSONResponse(http.StatusBadRequest, "Invalid volume id, page number, or convert parameter."),
			errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
			errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
			errorJSONResponse(http.StatusNotFound, "Volume or page not found or not visible."),
			errorJSONResponse(http.StatusUnsupportedMediaType, "Requested conversion is unsupported for this page."),
			errorJSONResponse(http.StatusServiceUnavailable, "Page service unavailable, busy, or library root offline."),
			errorJSONResponse(http.StatusInternalServerError, "Invalid page stream."),
		},
		Handler: m.handleGetVolumePage,
	}
}

func originalFileHeaderParams() []ParameterSpec {
	return []ParameterSpec{
		headerParam("If-Match", "Optional strong ETag precondition; mismatch returns 412 Precondition Failed with an empty body."),
		headerParam("If-None-Match", "Optional ETag validator; match returns 304 Not Modified with an empty body."),
		headerParam("If-Modified-Since", "Optional HTTP-date validator; unmodified content returns 304 Not Modified."),
		headerParam("If-Unmodified-Since", "Optional HTTP-date precondition; modified content returns 412 Precondition Failed."),
		headerParam("Range", "Optional HTTP byte range specifier (e.g. bytes=0-1)."),
		headerParam("If-Range", "Optional strong ETag condition gating whether Range is honored (206) or full content is returned (200)."),
	}
}

func getVolumeFileOperation(m *Module, libReadAccess AccessRule) Operation {
	fileMediaContent := map[string]MediaContent{
		"application/epub+zip":         {Schema: binaryBytesSchema()},
		"application/octet-stream":     {Schema: binaryBytesSchema()},
		"application/pdf":              {Schema: binaryBytesSchema()},
		"application/x-7z-compressed":  {Schema: binaryBytesSchema()},
		"application/x-rar-compressed": {Schema: binaryBytesSchema()},
		"application/zip":              {Schema: binaryBytesSchema()},
	}
	filePartialContent := map[string]MediaContent{
		"application/epub+zip":         {Schema: binaryBytesSchema()},
		"application/octet-stream":     {Schema: binaryBytesSchema()},
		"application/pdf":              {Schema: binaryBytesSchema()},
		"application/x-7z-compressed":  {Schema: binaryBytesSchema()},
		"application/x-rar-compressed": {Schema: binaryBytesSchema()},
		"application/zip":              {Schema: binaryBytesSchema()},
		"multipart/byteranges":         {Schema: binaryBytesSchema()},
	}
	fileNotModifiedHeaders := map[string]HeaderSpec{
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"Content-Disposition":    stringHeader("Attachment filename for original acquisition."),
		"ETag":                   stringHeader("Weak validator for archives/EPUB; strong validator for PDF."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
	}
	fileValidatorHeaders := map[string]HeaderSpec{
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"Content-Disposition":    stringHeader("Attachment filename for original acquisition."),
		"ETag":                   stringHeader("Weak validator for archives/EPUB; strong validator for PDF."),
		"Last-Modified":          stringHeader("HTTP-date modification timestamp of the original file when non-zero."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
	}
	fileOKHeaders := map[string]HeaderSpec{
		"Accept-Ranges":          stringHeader("Set to bytes."),
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"Content-Disposition":    stringHeader("Attachment filename for original acquisition."),
		"Content-Length":         stringHeader("Total byte length of the original file."),
		"ETag":                   stringHeader("Weak validator for archives/EPUB; strong validator for PDF."),
		"Last-Modified":          stringHeader("HTTP-date modification timestamp of the original file when non-zero."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
	}
	filePartialHeaders := map[string]HeaderSpec{
		"Accept-Ranges":          stringHeader("Set to bytes."),
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"Content-Disposition":    stringHeader("Attachment filename for original acquisition."),
		"Content-Length":         stringHeader("Byte length of the partial response payload."),
		"Content-Range":          stringHeader("Single-range bounds (bytes <start>-<end>/<size>); omitted for multipart/byteranges."),
		"ETag":                   stringHeader("Weak validator for archives/EPUB; strong validator for PDF."),
		"Last-Modified":          stringHeader("HTTP-date modification timestamp of the original file when non-zero."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
	}
	fileRangeErrHeaders := map[string]HeaderSpec{
		"Cache-Control":          stringHeader("Set to private, no-cache."),
		"Content-Disposition":    stringHeader("Attachment filename for original acquisition."),
		"Content-Range":          stringHeader("Set to bytes */<size> when the requested range does not overlap."),
		"ETag":                   stringHeader("Weak validator for archives/EPUB; strong validator for PDF."),
		"X-Content-Type-Options": stringHeader("Set to nosniff."),
	}
	return Operation{
		ID:          "getVolumeFile",
		Method:      http.MethodGet,
		Path:        "/api/v1/volumes/{id}/file",
		Tag:         "volumes",
		Summary:     "Download original volume file",
		Description: "Streams the original container file for the selected permitted asset with HTTP range and conditional semantics. Passive downloads never mutate progress.",
		Access:      libReadAccess,
		Parameters:  append([]ParameterSpec{pathIDParam("id", "Opaque volume identifier.")}, originalFileHeaderParams()...),
		Responses: []ResponseSpec{
			{
				Status:      http.StatusOK,
				Description: "Original container file bytes.",
				Headers:     fileOKHeaders,
				Content:     fileMediaContent,
			},
			{
				Status:      http.StatusPartialContent,
				Description: "Partial byte range(s) of the original container file.",
				Headers:     filePartialHeaders,
				Content:     filePartialContent,
			},
			{
				Status:      http.StatusNotModified,
				Description: "Original file matches If-None-Match or If-Modified-Since.",
				Headers:     fileNotModifiedHeaders,
			},
			errorJSONResponse(http.StatusBadRequest, "Invalid volume identifier."),
			errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
			errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
			errorJSONResponse(http.StatusNotFound, "Volume or original file not found or not visible."),
			{
				Status:      http.StatusPreconditionFailed,
				Description: "Precondition failed (If-Match or If-Unmodified-Since failed).",
				Headers:     fileValidatorHeaders,
			},
			{
				Status:      http.StatusRequestedRangeNotSatisfiable,
				Description: "Requested byte range is invalid or does not overlap the original file.",
				Headers:     fileRangeErrHeaders,
				Content: map[string]MediaContent{
					"text/plain": {Schema: strSchema()},
				},
			},
			errorJSONResponse(http.StatusServiceUnavailable, "Page service unavailable or library root offline."),
			errorJSONResponse(http.StatusInternalServerError, "Invalid file stream."),
		},
		Handler: m.handleGetVolumeFile,
	}
}

func progressOperations(m *Module) []Operation {
	libReadAccess := AccessRule{
		RequiredPermissions: []string{string(domain.PermissionLibraryRead)},
		VisibilityRule:      "resource_visibility",
		Rule:                "library:read and resource visibility",
	}
	progressWriteAccess := AccessRule{
		RequiredPermissions:    []string{string(domain.PermissionLibraryRead), string(domain.PermissionProgressWrite)},
		VisibilityRule:         "resource_visibility",
		Rule:                   "library:read, progress:write and resource visibility",
		CSRFForCookieMutations: true,
	}
	return []Operation{
		{
			ID:          "getVolumeProgress",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}/progress",
			Tag:         "volumes",
			Summary:     "Get reading progress for a volume",
			Description: "Returns the caller's reading progress projected onto the currently served permitted asset without writing state.",
			Access:      libReadAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "Current reading progress.", schemaRef("ReadingProgress"), noStoreHeaders()),
				errorJSONResponse(http.StatusBadRequest, "Invalid volume identifier."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
				errorJSONResponse(http.StatusNotFound, "Volume not visible or no reading progress recorded."),
				errorJSONResponse(http.StatusConflict, "Reading progress revision mismatch during translation."),
				errorJSONResponse(http.StatusServiceUnavailable, "Reading service unavailable."),
			},
			Handler: m.handleGetVolumeProgress,
		},
		{
			ID:          "putVolumeProgress",
			Method:      http.MethodPut,
			Path:        "/api/v1/volumes/{id}/progress",
			Tag:         "volumes",
			Summary:     "Update reading progress for a volume",
			Description: "Records explicit page, text, or completion-only progress for the caller on the selected permitted asset.",
			Access:      progressWriteAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			RequestBody: jsonBody("Typed reading progress update.", schemaRef("UpdateReadingProgressRequest")),
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "Recorded reading progress.", schemaRef("ReadingProgress"), noStoreHeaders()),
				{
					Status:      http.StatusNoContent,
					Description: "No-op update left no progress row recorded.",
					Headers:     noStoreHeaders(),
				},
				errorJSONResponse(http.StatusBadRequest, "Invalid volume identifier, locator, or progress payload."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:read or progress:write permission or invalid CSRF token."),
				errorJSONResponse(http.StatusNotFound, "Volume not found or not visible."),
				errorJSONResponse(http.StatusConflict, "Incompatible locator kind, asset/revision mismatch, or no usable asset."),
				errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large."),
				errorJSONResponse(http.StatusServiceUnavailable, "Reading service unavailable or EPUB source offline."),
			},
			Handler: m.handlePutVolumeProgress,
		},
		{
			ID:          "deleteVolumeProgress",
			Method:      http.MethodDelete,
			Path:        "/api/v1/volumes/{id}/progress",
			Tag:         "volumes",
			Summary:     "Clear reading progress for a volume",
			Description: "Idempotently marks a visible volume unread for the caller and emits progress.updated when a row is deleted.",
			Access:      progressWriteAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			Responses: []ResponseSpec{
				{
					Status:      http.StatusNoContent,
					Description: "Progress cleared or already absent.",
					Headers:     noStoreHeaders(),
				},
				errorJSONResponse(http.StatusBadRequest, "Invalid volume identifier."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:read or progress:write permission or invalid CSRF token."),
				errorJSONResponse(http.StatusNotFound, "Volume not found or not visible."),
				errorJSONResponse(http.StatusConflict, "Concurrent revision change prevented clearing progress."),
				errorJSONResponse(http.StatusServiceUnavailable, "Reading service unavailable."),
			},
			Handler: m.handleDeleteVolumeProgress,
		},
	}
}

func epubIsolatedHeaders() map[string]HeaderSpec {
	return map[string]HeaderSpec{
		"Content-Security-Policy":      {Description: "Strict sandbox policy isolating EPUB content from app credentials.", Schema: strSchema()},
		"X-Content-Type-Options":       {Description: "Prevents MIME sniffing.", Schema: strSchema()},
		"Cross-Origin-Resource-Policy": {Description: "Restricts cross-origin embedding.", Schema: strSchema()},
		"Referrer-Policy":              {Description: "Suppresses referrer leakage.", Schema: strSchema()},
		"Cache-Control":                {Description: "private, no-cache", Schema: strSchema()},
		"ETag":                         {Description: "Weak validator bound to asset revision and resource path.", Schema: strSchema()},
	}
}

func epubOperations(m *Module) []Operation {
	libReadAccess := AccessRule{
		RequiredPermissions: []string{string(domain.PermissionLibraryRead)},
		VisibilityRule:      "resource_visibility",
		Rule:                "library:read and resource visibility",
	}
	isolatedHeaders := epubIsolatedHeaders()
	epubStreamResponses := func(okDesc string) []ResponseSpec {
		return []ResponseSpec{
			{
				Status:      http.StatusOK,
				Description: okDesc,
				Content: map[string]MediaContent{
					"application/octet-stream": {Schema: binaryBytesSchema()},
				},
				Headers: isolatedHeaders,
			},
			{
				Status:      http.StatusNotModified,
				Description: "Resource matches If-None-Match.",
				Headers:     isolatedHeaders,
			},
			errorJSONResponse(http.StatusBadRequest, "Invalid volume id, spine index, or resource reference."),
			errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
			errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
			errorJSONResponse(http.StatusNotFound, "Volume, spine item, or manifest resource not found or not visible."),
			errorJSONResponse(http.StatusUnsupportedMediaType, "Selected asset is not an EPUB."),
			errorJSONResponse(http.StatusServiceUnavailable, "EPUB service unavailable or library root offline."),
		}
	}
	return []Operation{
		{
			ID:          "getVolumeEPUBPublication",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}/epub",
			Tag:         "volumes",
			Summary:     "Get EPUB publication metadata, manifest, and spine",
			Description: "Returns validated OPF metadata, manifest items, and ordered spine references with configured base-URL links.",
			Access:      libReadAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "EPUB publication metadata.", schemaRef("EPUBPublication"), noStoreHeaders()),
				errorJSONResponse(http.StatusBadRequest, "Invalid volume identifier."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
				errorJSONResponse(http.StatusNotFound, "Volume not found or unavailable."),
				errorJSONResponse(http.StatusUnsupportedMediaType, "Selected asset is not an EPUB."),
				errorJSONResponse(http.StatusServiceUnavailable, "EPUB service unavailable or library root offline."),
			},
			Handler: m.handleGetVolumeEPUBPublication,
		},
		{
			ID:          "getVolumeEPUBSpineItem",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}/epub/spine/{index}",
			Tag:         "volumes",
			Summary:     "Stream an EPUB spine item",
			Description: "Streams one ordered EPUB spine resource with strict sandbox isolation headers.",
			Access:      libReadAccess,
			Parameters: []ParameterSpec{
				pathIDParam("id", "Opaque volume identifier."),
				{
					Name:        "index",
					In:          "path",
					Required:    true,
					Description: "Zero-based spine reading-order index.",
					Schema:      intSchema(),
				},
				{
					Name:        "If-None-Match",
					In:          "header",
					Required:    false,
					Description: "Optional ETag for conditional revalidation.",
					Schema:      strSchema(),
				},
			},
			Responses: epubStreamResponses("EPUB spine item bytes."),
			Handler:   m.handleGetVolumeEPUBSpineItem,
		},
		{
			ID:          "getVolumeEPUBResource",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}/epub/resource",
			Tag:         "volumes",
			Summary:     "Stream a manifest-listed EPUB resource",
			Description: "Resolves and streams one OPF manifest-listed EPUB resource with strict sandbox isolation headers.",
			Access:      libReadAccess,
			Parameters: []ParameterSpec{
				pathIDParam("id", "Opaque volume identifier."),
				{
					Name:        "path",
					In:          "query",
					Required:    true,
					Description: "Manifest path or relative URI reference.",
					Schema:      nonEmptyStrSchema(),
				},
				{
					Name:        "base",
					In:          "query",
					Required:    false,
					Description: "Optional archive-relative base path for resolving relative URI references.",
					Schema:      strSchema(),
				},
				{
					Name:        "If-None-Match",
					In:          "header",
					Required:    false,
					Description: "Optional ETag for conditional revalidation.",
					Schema:      strSchema(),
				},
			},
			Responses: epubStreamResponses("EPUB manifest resource bytes."),
			Handler:   m.handleGetVolumeEPUBResource,
		},
	}
}

func metadataOperations(m *Module) []Operation {
	readAccess := AccessRule{
		RequiredPermissions: []string{string(domain.PermissionLibraryRead)},
		VisibilityRule:      "resource_visibility",
		Rule:                "library:read and resource visibility",
	}
	editAccess := AccessRule{
		RequiredPermissions:    []string{string(domain.PermissionLibraryRead), string(domain.PermissionMetadataEdit)},
		VisibilityRule:         "resource_visibility",
		Rule:                   "library:read, metadata:edit and resource visibility",
		CSRFForCookieMutations: true,
	}
	editResponses := func(schemaName, okDesc string) []ResponseSpec {
		return []ResponseSpec{
			jsonResponse(http.StatusOK, okDesc, schemaRef(schemaName), noStoreHeaders()),
			errorJSONResponse(http.StatusBadRequest, "Invalid metadata patch, unknown field, or invalid revision."),
			errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
			errorJSONResponse(http.StatusForbidden, "Missing library:read or metadata:edit permission or invalid CSRF token."),
			errorJSONResponse(http.StatusNotFound, "Resource, variant, or association not found or not visible."),
			errorJSONResponse(http.StatusConflict, "Stale revision or conflicting cover-volume membership."),
			errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large."),
			errorJSONResponse(http.StatusServiceUnavailable, "Metadata service unavailable."),
		}
	}
	return []Operation{
		{
			ID:          "getSeriesMetadata",
			Method:      http.MethodGet,
			Path:        "/api/v1/series/{id}/metadata",
			Tag:         "series",
			Summary:     "Get editable series metadata",
			Description: "Returns the authorized editable bibliographic metadata, credits, lock state, and opaque revision for a series.",
			Access:      readAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque series identifier.")},
			Responses:   standardJSONReadResponses("SeriesMetadataSnapshot", "Series metadata snapshot."),
			Handler:     m.handleGetSeriesMetadata,
		},
		{
			ID:          "updateSeriesMetadata",
			Method:      http.MethodPatch,
			Path:        "/api/v1/series/{id}/metadata",
			Tag:         "series",
			Summary:     "Update editable series metadata",
			Description: "Applies a revision-guarded, lock-aware partial metadata edit to a series and emits series.metadata_changed on actual change.",
			Access:      editAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque series identifier.")},
			RequestBody: jsonBody("Revision-guarded series metadata patch.", schemaRef("UpdateSeriesMetadataRequest")),
			Responses:   editResponses("SeriesMetadataSnapshot", "Updated series metadata snapshot."),
			Handler:     m.handleUpdateSeriesMetadata,
		},
		{
			ID:          "getVolumeMetadata",
			Method:      http.MethodGet,
			Path:        "/api/v1/volumes/{id}/metadata",
			Tag:         "volumes",
			Summary:     "Get editable volume metadata",
			Description: "Returns the authorized editable bibliographic metadata, credits, visible memberships, lock state, and opaque revision for a volume.",
			Access:      readAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			Responses:   standardJSONReadResponses("VolumeMetadataSnapshot", "Volume metadata snapshot."),
			Handler:     m.handleGetVolumeMetadata,
		},
		{
			ID:          "updateVolumeMetadata",
			Method:      http.MethodPatch,
			Path:        "/api/v1/volumes/{id}/metadata",
			Tag:         "volumes",
			Summary:     "Update editable volume metadata",
			Description: "Applies a revision-guarded, lock-aware partial metadata edit to a volume (excluding chapter ranges per D9) and emits volume.metadata_changed on actual change.",
			Access:      editAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque volume identifier.")},
			RequestBody: jsonBody("Revision-guarded volume metadata patch.", schemaRef("UpdateVolumeMetadataRequest")),
			Responses:   editResponses("VolumeMetadataSnapshot", "Updated volume metadata snapshot."),
			Handler:     m.handleUpdateVolumeMetadata,
		},
	}
}

func libraryAdminOperations(m *Module, allPerms []string) []Operation {
	libAdminAccess := AccessRule{
		RequiredPermissions:    []string{string(domain.PermissionLibraryAdmin)},
		Rule:                   "library:admin",
		CSRFForCookieMutations: true,
	}
	return []Operation{
		{
			ID:          "createLibrary",
			Method:      http.MethodPost,
			Path:        "/api/v1/libraries",
			Tag:         "libraries",
			Summary:     "Create a library",
			Description: "Provisions a new library and initial filesystem root.",
			Access:      libAdminAccess,
			RequestBody: jsonBody("Library configuration and initial root path.", schemaRef("CreateLibraryRequest")),
			Responses: []ResponseSpec{
				jsonResponse(http.StatusCreated, "Created library.", schemaRef("Library"), noStoreHeaders()),
				errorJSONResponse(http.StatusBadRequest, "Invalid library configuration."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:admin permission or invalid CSRF token."),
				errorJSONResponse(http.StatusConflict, "Conflicting library or root path."),
				errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large."),
				errorJSONResponse(http.StatusServiceUnavailable, "Library configuration service unavailable."),
			},
			Handler: m.handleCreateLibrary,
		},
		{
			ID:          "addLibraryRoot",
			Method:      http.MethodPost,
			Path:        "/api/v1/libraries/{id}/roots",
			Tag:         "libraries",
			Summary:     "Add a library root",
			Description: "Adds a filesystem root path to an existing library.",
			Access:      libAdminAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque library identifier.")},
			RequestBody: jsonBody("Filesystem root path (path or path_hex).", schemaRef("LibraryRootPathRequest")),
			Responses: []ResponseSpec{
				jsonResponse(http.StatusCreated, "Created library root.", schemaRef("LibraryRoot"), noStoreHeaders()),
				errorJSONResponse(http.StatusBadRequest, "Invalid library identifier or root path."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:admin permission or invalid CSRF token."),
				errorJSONResponse(http.StatusNotFound, "Library not found."),
				errorJSONResponse(http.StatusConflict, "Conflicting root path or active job."),
				errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large."),
				errorJSONResponse(http.StatusServiceUnavailable, "Library configuration service unavailable."),
			},
			Handler: m.handleAddLibraryRoot,
		},
		{
			ID:          "removeLibraryRoot",
			Method:      http.MethodDelete,
			Path:        "/api/v1/libraries/{id}/roots/{root_id}",
			Tag:         "libraries",
			Summary:     "Remove a library root",
			Description: "Removes a configured filesystem root from a library.",
			Access:      libAdminAccess,
			Parameters: []ParameterSpec{
				pathIDParam("id", "Opaque library identifier."),
				pathIDParam("root_id", "Opaque library root identifier."),
			},
			Responses: []ResponseSpec{
				{Status: http.StatusNoContent, Description: "Library root removed.", Headers: noStoreHeaders()},
				errorJSONResponse(http.StatusBadRequest, "Invalid identifier."),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Missing library:admin permission or invalid CSRF token."),
				errorJSONResponse(http.StatusNotFound, "Library or root not found."),
				errorJSONResponse(http.StatusConflict, "Active job or last-root constraint prevents removal."),
				errorJSONResponse(http.StatusServiceUnavailable, "Library configuration service unavailable."),
			},
			Handler: m.handleRemoveLibraryRoot,
		},
		{
			ID:          "scanLibrary",
			Method:      http.MethodPost,
			Path:        "/api/v1/libraries/{id}/scan",
			Tag:         "libraries",
			Summary:     "Trigger a library scan",
			Description: "Enqueues a durable SCAN job for the specified library or returns the active scan job ID.",
			Access:      libAdminAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque library identifier.")},
			Responses:   jobTriggerResponses(),
			Handler:     m.handleScanLibrary,
		},
		{
			ID:          "relocateRoot",
			Method:      http.MethodPost,
			Path:        "/api/v1/admin/roots/{id}/relocate",
			Tag:         "admin",
			Summary:     "Relocate a library root",
			Description: "Enqueues a durable RELOCATE_ROOT job updating a root path.",
			Access:      libAdminAccess,
			Parameters:  []ParameterSpec{pathIDParam("id", "Opaque library root identifier.")},
			RequestBody: jsonBody("Target filesystem root path (path or path_hex).", schemaRef("LibraryRootPathRequest")),
			Responses:   append(jobTriggerResponses(), errorJSONResponse(http.StatusRequestEntityTooLarge, "Request body too large.")),
			Handler:     m.handleRelocateRoot,
		},
		{
			ID:          "getSystemDiagnostics",
			Method:      http.MethodGet,
			Path:        "/api/v1/admin/system/diagnostics",
			Tag:         "admin",
			Summary:     "Get redacted system diagnostics",
			Description: "Returns storage mode and embedded PostgreSQL filesystem applicability, type, and network warning without paths, DSNs, credentials, environment values, raw settings, or errors.",
			Access: AccessRule{
				RequiredPermissions:   allPerms,
				AllCurrentPermissions: true,
				Rule:                  "all current permissions via RequireAllPermissions and domain.AllPermissions",
			},
			Responses: []ResponseSpec{
				jsonResponse(http.StatusOK, "Redacted system diagnostics.", schemaRef("SystemDiagnostics"), noStoreHeaders()),
				errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
				errorJSONResponse(http.StatusForbidden, "Caller lacks the full current administrator permission set."),
				errorJSONResponse(http.StatusServiceUnavailable, "Diagnostics service unavailable."),
				errorJSONResponse(http.StatusInternalServerError, "Internal server error."),
			},
			Handler: m.handleGetSystemDiagnostics,
		},
	}
}

func standardJSONReadResponses(schemaName, desc string) []ResponseSpec {
	return []ResponseSpec{
		jsonResponse(http.StatusOK, desc, schemaRef(schemaName), noStoreHeaders()),
		errorJSONResponse(http.StatusBadRequest, "Invalid request parameters."),
		errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
		errorJSONResponse(http.StatusForbidden, "Missing library:read permission."),
		errorJSONResponse(http.StatusNotFound, "Resource not found or not visible."),
		errorJSONResponse(http.StatusServiceUnavailable, "Library service unavailable."),
	}
}

func jobTriggerResponses() []ResponseSpec {
	return []ResponseSpec{
		jsonResponse(http.StatusAccepted, "Asynchronous job accepted.", schemaRef("JobAcceptedResponse"), noStoreHeaders()),
		errorJSONResponse(http.StatusBadRequest, "Invalid request."),
		errorJSONResponse(http.StatusUnauthorized, "Authentication required."),
		errorJSONResponse(http.StatusForbidden, "Missing library:admin permission or invalid CSRF token."),
		errorJSONResponse(http.StatusNotFound, "Resource not found."),
		errorJSONResponse(http.StatusConflict, "Conflicting active job or root path."),
		errorJSONResponse(http.StatusServiceUnavailable, "Service unavailable."),
	}
}

func noStoreHeaders() map[string]HeaderSpec {
	return map[string]HeaderSpec{
		"Cache-Control": stringHeader("Set to no-store."),
	}
}

func stringHeader(desc string) HeaderSpec {
	return HeaderSpec{Description: desc, Schema: &Schema{Type: "string"}}
}

func pathIDParam(name, desc string) ParameterSpec {
	return ParameterSpec{
		Name:        name,
		In:          ParamInPath,
		Required:    true,
		Description: desc,
		Schema:      &Schema{Type: "string", MinLength: intPtr(1)},
	}
}

func queryStringParam(name, desc string) ParameterSpec {
	return ParameterSpec{
		Name:        name,
		In:          ParamInQuery,
		Required:    false,
		Description: desc,
		Schema:      &Schema{Type: "string"},
	}
}

func headerParam(name, desc string) ParameterSpec {
	return ParameterSpec{
		Name:        name,
		In:          ParamInHeader,
		Required:    false,
		Description: desc,
		Schema:      &Schema{Type: "string"},
	}
}

func paginationParams() []ParameterSpec {
	return []ParameterSpec{
		{
			Name:        "limit",
			In:          ParamInQuery,
			Required:    false,
			Description: "Maximum items to return (server-capped at 200).",
			Schema:      &Schema{Type: "integer", Minimum: intPtr(0)},
		},
		{
			Name:        "offset",
			In:          ParamInQuery,
			Required:    false,
			Description: "Non-negative offset into the result set.",
			Schema:      &Schema{Type: "integer", Minimum: intPtr(0)},
		},
	}
}

func jsonBody(desc string, schema *Schema) *RequestBodySpec {
	return &RequestBodySpec{
		Required:    true,
		Description: desc,
		Content: map[string]MediaContent{
			"application/json": {Schema: schema},
		},
	}
}

func jsonResponse(status int, desc string, schema *Schema, headers map[string]HeaderSpec) ResponseSpec {
	return ResponseSpec{
		Status:      status,
		Description: desc,
		Headers:     headers,
		Content: map[string]MediaContent{
			"application/json": {Schema: schema},
		},
	}
}

func errorJSONResponse(status int, desc string) ResponseSpec {
	return jsonResponse(status, desc, schemaRef("ErrorResponse"), nil)
}

func intPtr(v int) *int {
	return &v
}
