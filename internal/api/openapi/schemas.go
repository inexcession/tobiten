package openapi

import (
	"slices"
)

// Schema represents a JSON Schema 2020-12 / OpenAPI 3.1 schema node.
// In OpenAPI 3.1, nullable fields are represented with Type arrays (e.g. ["string", "null"])
// or OneOf containing {"type": "null"}.
type Schema struct {
	Ref                  string             `json:"$ref,omitempty"`
	Type                 any                `json:"type,omitempty"`
	Format               string             `json:"format,omitempty"`
	ContentEncoding      string             `json:"contentEncoding,omitempty"`
	Description          string             `json:"description,omitempty"`
	Enum                 []string           `json:"enum,omitempty"`
	MinLength            *int               `json:"minLength,omitempty"`
	Minimum              *int               `json:"minimum,omitempty"`
	Pattern              string             `json:"pattern,omitempty"`
	Properties           map[string]*Schema `json:"properties,omitempty"`
	Required             []string           `json:"required,omitempty"`
	Items                *Schema            `json:"items,omitempty"`
	OneOf                []*Schema          `json:"oneOf,omitempty"`
	AllOf                []*Schema          `json:"allOf,omitempty"`
	AdditionalProperties *bool              `json:"additionalProperties,omitempty"`
}

func schemaRef(name string) *Schema {
	return &Schema{Ref: "#/components/schemas/" + name}
}

func cloneSchema(s *Schema) *Schema {
	if s == nil {
		return nil
	}
	cp := *s
	if arr, ok := s.Type.([]string); ok {
		cp.Type = slices.Clone(arr)
	}
	cp.Enum = slices.Clone(s.Enum)
	cp.Required = slices.Clone(s.Required)
	if s.MinLength != nil {
		v := *s.MinLength
		cp.MinLength = &v
	}
	if s.Minimum != nil {
		v := *s.Minimum
		cp.Minimum = &v
	}
	if s.AdditionalProperties != nil {
		v := *s.AdditionalProperties
		cp.AdditionalProperties = &v
	}
	if s.Items != nil {
		cp.Items = cloneSchema(s.Items)
	}
	if len(s.OneOf) > 0 {
		cp.OneOf = make([]*Schema, len(s.OneOf))
		for i, item := range s.OneOf {
			cp.OneOf[i] = cloneSchema(item)
		}
	}
	if len(s.AllOf) > 0 {
		cp.AllOf = make([]*Schema, len(s.AllOf))
		for i, item := range s.AllOf {
			cp.AllOf[i] = cloneSchema(item)
		}
	}
	if len(s.Properties) > 0 {
		cp.Properties = make(map[string]*Schema, len(s.Properties))
		for k, v := range s.Properties {
			cp.Properties[k] = cloneSchema(v)
		}
	}
	return &cp
}

const hexPathPattern = "^([0-9a-fA-F]{2})+$"

func nullSchema() *Schema        { return &Schema{Type: "null"} }
func strSchema() *Schema         { return &Schema{Type: "string"} }
func nonEmptyStrSchema() *Schema { return &Schema{Type: "string", MinLength: intPtr(1)} }
func nullableStrSchema() *Schema { return &Schema{Type: []string{"string", "null"}} }
func nullableNonEmptyStrSchema() *Schema {
	return &Schema{Type: []string{"string", "null"}, MinLength: intPtr(1)}
}
func hexPathSchema() *Schema {
	return &Schema{Type: "string", MinLength: intPtr(2), Pattern: hexPathPattern}
}
func nullableHexPathSchema() *Schema {
	return &Schema{Type: []string{"string", "null"}, MinLength: intPtr(2), Pattern: hexPathPattern}
}

func requiredPathPairOneOf(plainField, hexField string) []*Schema {
	return []*Schema{
		{
			Required: []string{plainField},
			Properties: map[string]*Schema{
				plainField: nonEmptyStrSchema(),
				hexField:   nullSchema(),
			},
		},
		{
			Required: []string{hexField},
			Properties: map[string]*Schema{
				plainField: nullSchema(),
				hexField:   hexPathSchema(),
			},
		},
	}
}

func optionalPathPairOneOf(plainField, hexField string) []*Schema {
	return append([]*Schema{
		{
			Properties: map[string]*Schema{
				plainField: nullSchema(),
				hexField:   nullSchema(),
			},
		},
	}, requiredPathPairOneOf(plainField, hexField)...)
}
func boolSchema() *Schema         { return &Schema{Type: "boolean"} }
func nullableBoolSchema() *Schema { return &Schema{Type: []string{"boolean", "null"}} }
func intSchema() *Schema          { return &Schema{Type: "integer"} }
func int64Schema() *Schema        { return &Schema{Type: "integer", Format: "int64"} }
func nullableIntSchema() *Schema  { return &Schema{Type: []string{"integer", "null"}} }
func nullableInt64Schema() *Schema {
	return &Schema{Type: []string{"integer", "null"}, Format: "int64"}
}
func numberSchema() *Schema         { return &Schema{Type: "number"} }
func nullableNumberSchema() *Schema { return &Schema{Type: []string{"number", "null"}} }
func dateTimeSchema() *Schema       { return &Schema{Type: "string", Format: "date-time"} }
func nullableDateTimeSchema() *Schema {
	return &Schema{Type: []string{"string", "null"}, Format: "date-time"}
}
func stringArraySchema() *Schema { return &Schema{Type: "array", Items: strSchema()} }
func binaryBytesSchema() *Schema { return &Schema{Type: "string", ContentEncoding: "binary"} }
func sseStreamSchema() *Schema {
	return &Schema{
		Type:        "string",
		Description: "UTF-8 server-sent event stream framed with id, event, and data lines.",
	}
}

func nullableRef(name string) *Schema {
	return &Schema{OneOf: []*Schema{schemaRef(name), {Type: "null"}}}
}

func objectSchema(props map[string]*Schema, required ...string) *Schema {
	additional := false
	req := slices.Clone(required)
	slices.Sort(req)
	return &Schema{
		Type:                 "object",
		Properties:           props,
		Required:             req,
		AdditionalProperties: &additional,
	}
}

func componentSchemas() map[string]*Schema {
	out := make(map[string]*Schema)
	addCoreAndSystemSchemas(out)
	addLibrarySchemas(out)
	addCatalogueSchemas(out)
	return out
}

func addCoreAndSystemSchemas(out map[string]*Schema) {
	allowAdditional := true
	out["ErrorResponse"] = objectSchema(map[string]*Schema{
		"error": strSchema(),
	}, "error")
	out["UserSummary"] = objectSchema(map[string]*Schema{
		"id":       strSchema(),
		"username": strSchema(),
	}, "id", "username")
	out["LoginRequest"] = objectSchema(map[string]*Schema{
		"username": strSchema(),
		"password": strSchema(),
	}, "username", "password")
	out["LoginResponse"] = objectSchema(map[string]*Schema{
		"user":       schemaRef("UserSummary"),
		"csrf_token": strSchema(),
	}, "user")
	out["SetupAdminRequest"] = objectSchema(map[string]*Schema{
		"setup_token": strSchema(),
		"username":    strSchema(),
		"password":    strSchema(),
	}, "setup_token", "username", "password")
	out["SetupResponse"] = objectSchema(map[string]*Schema{
		"user":    schemaRef("UserSummary"),
		"message": strSchema(),
	}, "user", "message")
	out["JobAcceptedResponse"] = objectSchema(map[string]*Schema{
		"job_id": strSchema(),
	}, "job_id")
	out["JobInfo"] = objectSchema(map[string]*Schema{
		"id":               strSchema(),
		"kind":             strSchema(),
		"state":            strSchema(),
		"attempts":         intSchema(),
		"max_attempts":     intSchema(),
		"cancel_requested": boolSchema(),
		"progress_pct":     numberSchema(),
		"checkpoint": {
			Type:                 "object",
			AdditionalProperties: &allowAdditional,
		},
		"created_by":  nullableStrSchema(),
		"dedupe_key":  nullableStrSchema(),
		"run_after":   dateTimeSchema(),
		"created_at":  dateTimeSchema(),
		"started_at":  nullableDateTimeSchema(),
		"updated_at":  dateTimeSchema(),
		"finished_at": nullableDateTimeSchema(),
		"error":       nullableStrSchema(),
	}, "id", "kind", "state", "attempts", "max_attempts", "cancel_requested", "progress_pct", "checkpoint", "created_by", "dedupe_key", "run_after", "created_at", "started_at", "updated_at", "finished_at", "error")
	out["EmbeddedFilesystemDiagnostics"] = objectSchema(map[string]*Schema{
		"applicable":                 boolSchema(),
		"observed":                   boolSchema(),
		"filesystem_type":            nullableStrSchema(),
		"network_filesystem_warning": nullableBoolSchema(),
	}, "applicable", "observed", "filesystem_type", "network_filesystem_warning")
	out["SystemDiagnostics"] = objectSchema(map[string]*Schema{
		"storage_mode":        strSchema(),
		"embedded_filesystem": schemaRef("EmbeddedFilesystemDiagnostics"),
	}, "storage_mode", "embedded_filesystem")
}

func addLibrarySchemas(out map[string]*Schema) {
	out["LibraryRoot"] = objectSchema(map[string]*Schema{
		"id":              strSchema(),
		"library_id":      strSchema(),
		"path_display":    nullableStrSchema(),
		"invalid_utf8":    boolSchema(),
		"state":           {Type: "string", Enum: []string{"ONLINE", "OFFLINE"}},
		"last_checked_at": nullableDateTimeSchema(),
		"last_error":      nullableStrSchema(),
	}, "id", "library_id", "path_display", "invalid_utf8", "state", "last_checked_at", "last_error")
	out["Library"] = objectSchema(map[string]*Schema{
		"id":                      strSchema(),
		"name":                    strSchema(),
		"mode":                    {Type: "string", Enum: []string{"VIRTUAL", "MANAGED"}},
		"state":                   {Type: "string", Enum: []string{"ONLINE", "OFFLINE"}},
		"roots":                   {Type: "array", Items: schemaRef("LibraryRoot")},
		"intake_path_display":     nullableStrSchema(),
		"auto_metadata_writeback": boolSchema(),
		"resolver_chain":          stringArraySchema(),
		"metadata_precedence":     strSchema(),
		"default_cover_policy":    strSchema(),
		"created_at":              dateTimeSchema(),
	}, "id", "name", "mode", "state", "roots", "intake_path_display", "auto_metadata_writeback", "resolver_chain", "metadata_precedence", "default_cover_policy", "created_at")
	out["LibraryPage"] = objectSchema(map[string]*Schema{
		"items":       {Type: "array", Items: schemaRef("Library")},
		"total_count": int64Schema(),
		"limit":       intSchema(),
		"offset":      intSchema(),
	}, "items", "total_count", "limit", "offset")
	createReq := objectSchema(map[string]*Schema{
		"name":                    {Type: "string", MinLength: intPtr(1), Pattern: `\S`},
		"mode":                    strSchema(),
		"root_path":               nullableNonEmptyStrSchema(),
		"root_path_hex":           nullableHexPathSchema(),
		"intake_path":             nullableNonEmptyStrSchema(),
		"intake_path_hex":         nullableHexPathSchema(),
		"auto_metadata_writeback": boolSchema(),
		"resolver_chain":          stringArraySchema(),
		"metadata_precedence":     strSchema(),
		"default_cover_policy":    strSchema(),
	}, "name")
	createReq.AllOf = []*Schema{
		{OneOf: requiredPathPairOneOf("root_path", "root_path_hex")},
		{OneOf: optionalPathPairOneOf("intake_path", "intake_path_hex")},
	}
	out["CreateLibraryRequest"] = createReq

	rootPathReq := objectSchema(map[string]*Schema{
		"path":     nullableNonEmptyStrSchema(),
		"path_hex": nullableHexPathSchema(),
	})
	rootPathReq.OneOf = requiredPathPairOneOf("path", "path_hex")
	out["LibraryRootPathRequest"] = rootPathReq
	out["FolderEntry"] = objectSchema(map[string]*Schema{
		"kind":             {Type: "string", Enum: []string{"FOLDER", "FILE"}},
		"name_display":     strSchema(),
		"name_hex":         strSchema(),
		"rel_path_display": strSchema(),
		"rel_path_hex":     strSchema(),
		"invalid_utf8":     boolSchema(),
		"asset_id":         nullableStrSchema(),
		"volume_id":        nullableStrSchema(),
		"library_root_id":  nullableStrSchema(),
		"format":           nullableStrSchema(),
		"file_size":        nullableInt64Schema(),
		"page_count":       nullableIntSchema(),
	}, "kind", "name_display", "name_hex", "rel_path_display", "rel_path_hex", "invalid_utf8", "asset_id", "volume_id", "library_root_id", "format", "file_size", "page_count")
	out["FolderBrowseResult"] = objectSchema(map[string]*Schema{
		"library_id":          strSchema(),
		"folder_path_display": strSchema(),
		"folder_path_hex":     strSchema(),
		"invalid_utf8":        boolSchema(),
		"entries":             {Type: "array", Items: schemaRef("FolderEntry")},
		"total_count":         int64Schema(),
		"limit":               intSchema(),
		"offset":              intSchema(),
	}, "library_id", "folder_path_display", "folder_path_hex", "invalid_utf8", "entries", "total_count", "limit", "offset")
}

func addCatalogueSchemas(out map[string]*Schema) {
	out["SeriesDiagnostics"] = objectSchema(map[string]*Schema{
		"mixed_unknown_chapter_range": boolSchema(),
		"precision_exhausted":         boolSchema(),
		"code":                        strSchema(),
	}, "mixed_unknown_chapter_range")
	out["Series"] = objectSchema(map[string]*Schema{
		"id":             strSchema(),
		"library_id":     strSchema(),
		"title":          strSchema(),
		"title_sort":     strSchema(),
		"language":       nullableStrSchema(),
		"original_title": nullableStrSchema(),
		"romaji_title":   nullableStrSchema(),
		"franchise":      nullableStrSchema(),
		"edition_name":   nullableStrSchema(),
		"publisher":      nullableStrSchema(),
		"imprint":        nullableStrSchema(),
		"status":         strSchema(),
		"summary":        nullableStrSchema(),
		"age_rating":     nullableStrSchema(),
		"genres":         stringArraySchema(),
		"tags":           stringArraySchema(),
		"total_volumes":  nullableIntSchema(),
		"release_year":   nullableIntSchema(),
		"diagnostics":    nullableRef("SeriesDiagnostics"),
		"created_at":     dateTimeSchema(),
		"updated_at":     dateTimeSchema(),
	}, "id", "library_id", "title", "title_sort", "language", "original_title", "romaji_title", "franchise", "edition_name", "publisher", "imprint", "status", "summary", "age_rating", "genres", "tags", "total_volumes", "release_year", "diagnostics", "created_at", "updated_at")
	out["SeriesPage"] = objectSchema(map[string]*Schema{
		"items":       {Type: "array", Items: schemaRef("Series")},
		"total_count": int64Schema(),
		"limit":       intSchema(),
		"offset":      intSchema(),
	}, "items", "total_count", "limit", "offset")
	out["SeriesMembership"] = objectSchema(map[string]*Schema{
		"series_id":  strSchema(),
		"is_primary": boolSchema(),
		"kind":       strSchema(),
		"position":   nullableNumberSchema(),
	}, "series_id", "is_primary", "kind", "position")
	out["VolumeDiagnostics"] = objectSchema(map[string]*Schema{
		"asset_id":      strSchema(),
		"image_codecs":  stringArraySchema(),
		"solid_archive": boolSchema(),
	}, "asset_id", "image_codecs", "solid_archive")
	out["Volume"] = objectSchema(map[string]*Schema{
		"id":                   strSchema(),
		"library_id":           strSchema(),
		"series_id":            nullableStrSchema(),
		"series_memberships":   {Type: "array", Items: schemaRef("SeriesMembership")},
		"kind":                 strSchema(),
		"number":               nullableNumberSchema(),
		"chapter_start":        nullableNumberSchema(),
		"chapter_end":          nullableNumberSchema(),
		"chapter_range_source": nullableStrSchema(),
		"title":                strSchema(),
		"summary":              nullableStrSchema(),
		"release_date":         nullableDateTimeSchema(),
		"number_sort":          numberSchema(),
		"number_sort_band":     nullableStrSchema(),
		"page_count":           intSchema(),
		"asset_count":          intSchema(),
		"preferred_asset_id":   nullableStrSchema(),
		"diagnostics":          nullableRef("VolumeDiagnostics"),
		"is_missing":           boolSchema(),
		"created_at":           dateTimeSchema(),
		"updated_at":           dateTimeSchema(),
	}, "id", "library_id", "series_id", "series_memberships", "kind", "number", "chapter_start", "chapter_end", "chapter_range_source", "title", "summary", "release_date", "number_sort", "number_sort_band", "page_count", "asset_count", "preferred_asset_id", "diagnostics", "is_missing", "created_at", "updated_at")
	out["VolumePage"] = objectSchema(map[string]*Schema{
		"items":       {Type: "array", Items: schemaRef("Volume")},
		"total_count": int64Schema(),
		"limit":       intSchema(),
		"offset":      intSchema(),
	}, "items", "total_count", "limit", "offset")
}
