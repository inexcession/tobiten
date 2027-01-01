// Package sidecar wraps bounded local metadata parsers (ComicInfo XML, Mylar
// series.json, and OPF/Calibre sidecars) and projects them onto a common
// metadata representation built on internal/domain types.
//
// Series-level fields and volume-level fields are kept strictly distinct
// (ADR-0007 S-07). Filesystem discovery, merging, locks, precedence, artwork
// selection, and persistence belong to later slices.
//
// Input bounds enforced before decoding or calling comicinfo.Parse:
//   - MaxComicInfoBytes (1 MiB): ComicInfo XML byte ceiling (matching scanner).
//   - MaxMylarBytes (1 MiB): Mylar series.json byte ceiling.
//   - MaxJSONDepth (32): maximum JSON object/array nesting depth.
//   - MaxJSONTokens (20,000): maximum JSON tokens scanned.
//
// OPF byte, nesting, and work limits are enforced by internal/metadata/opf.
package sidecar

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/opf"
)

const (
	// MaxComicInfoBytes retains the 1 MiB ComicInfo XML ceiling used by the scanner.
	MaxComicInfoBytes = 1 * 1024 * 1024
	// MaxMylarBytes is the maximum accepted Mylar series.json size (1 MiB).
	MaxMylarBytes = 1 * 1024 * 1024
	// MaxJSONDepth is the maximum nesting depth for JSON objects and arrays.
	MaxJSONDepth = 32
	// MaxJSONTokens is the maximum total number of JSON tokens scanned.
	MaxJSONTokens = 20000
)

var (
	// ErrTooLarge indicates the input exceeded the format's byte ceiling.
	ErrTooLarge = errors.New("sidecar: input exceeds byte limit")
	// ErrMaxDepth indicates JSON nesting exceeded MaxJSONDepth.
	ErrMaxDepth = errors.New("sidecar: JSON nesting depth exceeded")
	// ErrMaxWork indicates JSON token count exceeded MaxJSONTokens.
	ErrMaxWork = errors.New("sidecar: JSON work limit exceeded")
	// ErrMalformedJSON indicates invalid UTF-8, syntax, duplicate key, or trailing content.
	ErrMalformedJSON = errors.New("sidecar: malformed JSON")
	// ErrInvalidMylar indicates a structurally invalid Mylar series.json document.
	ErrInvalidMylar = errors.New("sidecar: invalid Mylar series.json")
	// ErrInvalidString indicates a recognized metadata field or map key/value contains NUL or invalid UTF-8.
	ErrInvalidString = errors.New("sidecar: metadata contains NUL or invalid UTF-8")
	// ErrNilReader indicates a nil io.Reader was passed to a parser.
	ErrNilReader = errors.New("sidecar: nil reader")
)

// Source identifies the sidecar format that produced a Metadata projection.
type Source string

const (
	// SourceComicInfo identifies a ComicInfo.xml sidecar.
	SourceComicInfo Source = "COMICINFO"
	// SourceMylar identifies a Mylar series.json sidecar.
	SourceMylar Source = "MYLAR"
	// SourceOPF identifies an OPF 2.0, OPF 3.x, or Calibre metadata.opf sidecar.
	SourceOPF Source = "OPF"
)

// Metadata is the common metadata projection across ComicInfo, Mylar, and OPF
// sidecars. Series and Volume fields are kept separate per ADR-0007 S-07.
type Metadata struct {
	Source      Source
	Series      SeriesMetadata
	Volume      VolumeMetadata
	Memberships []Membership
	Diagnostics []Diagnostic
}

// SeriesMetadata holds series-scoped metadata fields.
type SeriesMetadata struct {
	Title        string
	TitleSort    string
	Summary      string
	Publisher    string
	Imprint      string
	Language     string
	Status       domain.SeriesStatus
	AgeRating    string
	ReleaseYear  *int
	TotalVolumes *int
	Genres       []string
	Tags         []string
	ExternalIDs  map[string]string
	Credits      []Credit
}

// VolumeMetadata holds volume-scoped metadata fields.
type VolumeMetadata struct {
	Title       string
	TitleSort   string
	Number      string
	Volume      *int32
	Summary     string
	Publisher   string
	Imprint     string
	Language    string
	AgeRating   string
	Manga       string
	Year        *int32
	Month       *int32
	Day         *int32
	Web         string
	CoverImage  string
	Genres      []string
	Tags        []string
	ExternalIDs map[string]string
	Credits     []Credit
	Entities    []Entity
}

// Credit represents a creator credit mapped onto domain.CreditRole in source order.
// RawRole preserves the original role code (for example a MARC relator) when present.
type Credit struct {
	Name    string
	Role    domain.CreditRole
	RawRole string
	FileAs  string
}

// Entity represents a narrative entity mapped onto domain.EntityKind in source order.
type Entity struct {
	Kind domain.EntityKind
	Name string
}

// Membership represents an ordered series or collection membership candidate (ADR-0008 §5).
type Membership struct {
	SeriesTitle string
	Kind        domain.MembershipKind
	Source      domain.MembershipSource
	Position    *float64
	RawPosition string
	IsPrimary   bool
}

// Diagnostic records a non-fatal warning from lenient parsing.
type Diagnostic struct {
	Field  string
	Reason string
}

// ParseComicInfo bounds r to MaxComicInfoBytes before calling comicinfo.Parse
// and maps the parsed metadata onto the common Metadata projection.
func ParseComicInfo(r io.Reader, mode comicinfo.Mode) (Metadata, error) {
	raw, err := readBounded(r, MaxComicInfoBytes)
	if err != nil {
		return Metadata{}, err
	}
	ci, diags, err := comicinfo.Parse(bytes.NewReader(raw), mode)
	if err != nil {
		return Metadata{}, err
	}
	out := fromComicInfo(ci, diags)
	if err := ValidateMetadata(out); err != nil {
		return Metadata{}, err
	}
	return out, nil
}

func fromComicInfo(ci comicinfo.Metadata, diags []comicinfo.Diagnostic) Metadata {
	out := Metadata{
		Source: SourceComicInfo,
		Series: SeriesMetadata{
			Title: ci.Series,
		},
		Volume: VolumeMetadata{
			Title:      ci.Title,
			Number:     ci.Number,
			Volume:     copyInt32(ci.Volume),
			Summary:    ci.Summary,
			Publisher:  ci.Publisher,
			Imprint:    ci.Imprint,
			Language:   ci.LanguageISO,
			AgeRating:  ci.AgeRating,
			Manga:      ci.Manga,
			Year:       copyInt32(ci.Year),
			Month:      copyInt32(ci.Month),
			Day:        copyInt32(ci.Day),
			Web:        ci.Web,
			CoverImage: ci.CoverImage,
			Genres:     cloneStrings(ci.Genre),
			Tags:       cloneStrings(ci.Tags),
		},
	}
	if ci.Count != nil {
		count := int(*ci.Count)
		out.Series.TotalVolumes = &count
	}
	if ci.GTIN != "" {
		out.Volume.ExternalIDs = map[string]string{"gtin": ci.GTIN}
	}
	if ci.Series != "" {
		out.Memberships = []Membership{{
			SeriesTitle: ci.Series,
			Kind:        domain.MembershipKindSeries,
			Source:      domain.MembershipSourceMetadata,
			Position:    parseFiniteFloat(ci.Number),
			RawPosition: ci.Number,
			IsPrimary:   true,
		}}
	}
	out.Volume.Credits = appendComicInfoCredits(ci)
	out.Volume.Entities = appendComicInfoEntities(ci)
	if len(diags) > 0 {
		out.Diagnostics = make([]Diagnostic, len(diags))
		for i, d := range diags {
			out.Diagnostics[i] = Diagnostic{Field: d.Field, Reason: d.Reason}
		}
	}
	return out
}

func appendComicInfoCredits(ci comicinfo.Metadata) []Credit {
	roles := []struct {
		role  domain.CreditRole
		names []string
	}{
		{domain.CreditRoleWriter, ci.Writer},
		{domain.CreditRolePenciller, ci.Penciller},
		{domain.CreditRoleInker, ci.Inker},
		{domain.CreditRoleColorist, ci.Colorist},
		{domain.CreditRoleLetterer, ci.Letterer},
		{domain.CreditRoleCoverArtist, ci.CoverArtist},
		{domain.CreditRoleEditor, ci.Editor},
		{domain.CreditRoleTranslator, ci.Translator},
	}
	var out []Credit
	for _, entry := range roles {
		for _, name := range entry.names {
			out = append(out, Credit{Name: name, Role: entry.role})
		}
	}
	return out
}

func appendComicInfoEntities(ci comicinfo.Metadata) []Entity {
	groups := []struct {
		kind  domain.EntityKind
		names []string
	}{
		{domain.EntityKindCharacter, ci.Characters},
		{domain.EntityKindTeam, ci.Teams},
		{domain.EntityKindLocation, ci.Locations},
	}
	var out []Entity
	for _, group := range groups {
		for _, name := range group.names {
			out = append(out, Entity{Kind: group.kind, Name: name})
		}
	}
	return out
}

// ParseMylar bounds, validates, and parses one Mylar series.json object from r.
// Series fields are populated without synthesizing volume-level fields.
func ParseMylar(r io.Reader) (Metadata, error) {
	raw, err := readBounded(r, MaxMylarBytes)
	if err != nil {
		return Metadata{}, err
	}
	if !utf8.Valid(raw) {
		return Metadata{}, fmt.Errorf("%w: invalid UTF-8", ErrMalformedJSON)
	}
	if err := validateJSON(raw); err != nil {
		return Metadata{}, err
	}
	var doc mylarDocument
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return Metadata{}, fmt.Errorf("%w: %v", ErrMalformedJSON, err)
	}
	if doc.Metadata == nil {
		return Metadata{}, fmt.Errorf("%w: missing metadata object", ErrInvalidMylar)
	}
	return mapMylar(doc.Metadata)
}

type mylarDocument struct {
	Version  string         `json:"version"`
	Metadata *mylarMetadata `json:"metadata"`
}

type mylarMetadata struct {
	Type                 string     `json:"type"`
	Publisher            string     `json:"publisher"`
	Imprint              string     `json:"imprint"`
	Name                 string     `json:"name"`
	ComicID              flexScalar `json:"comicid"`
	Year                 flexScalar `json:"year"`
	DescriptionText      string     `json:"description_text"`
	DescriptionFormatted string     `json:"description_formatted"`
	AgeRating            string     `json:"age_rating"`
	TotalIssues          flexScalar `json:"total_issues"`
	Status               string     `json:"status"`
}

// flexScalar accepts a JSON string, number, or null and preserves exact raw digits.
type flexScalar string

func (f *flexScalar) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*f = flexScalar(strings.TrimSpace(s))
		return nil
	}
	var num json.Number
	if err := json.Unmarshal(trimmed, &num); err != nil {
		return err
	}
	*f = flexScalar(strings.TrimSpace(num.String()))
	return nil
}

type mylarKeyScope int

const (
	scopeNone mylarKeyScope = iota
	scopeRoot
	scopeMetadata
)

var mylarRootKeys = []string{"version", "metadata"}

var mylarMetadataKeys = []string{
	"type",
	"publisher",
	"imprint",
	"name",
	"comicid",
	"year",
	"description_text",
	"description_formatted",
	"age_rating",
	"total_issues",
	"status",
}

type jsonFrame struct {
	isObject   bool
	expectKey  bool
	scope      mylarKeyScope
	currentKey string
	keys       map[string]struct{}
}

func checkMylarKey(key string, scope mylarKeyScope) error {
	var canonicals []string
	switch scope {
	case scopeRoot:
		canonicals = mylarRootKeys
	case scopeMetadata:
		canonicals = mylarMetadataKeys
	default:
		return nil
	}
	for _, canonical := range canonicals {
		if key == canonical {
			return nil
		}
		if strings.EqualFold(key, canonical) {
			return fmt.Errorf("%w: non-canonical alias %q for field %q", ErrMalformedJSON, key, canonical)
		}
	}
	return nil
}

func validateJSON(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var stack []jsonFrame
	tokens := 0
	seenRoot := false

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("%w: %v", ErrMalformedJSON, err)
		}
		tokens++
		if tokens > MaxJSONTokens {
			return fmt.Errorf("%w: token count exceeds %d", ErrMaxWork, MaxJSONTokens)
		}
		stack, seenRoot, err = stepJSONToken(stack, seenRoot, tok)
		if err != nil {
			return err
		}
	}
	if !seenRoot || len(stack) != 0 {
		return fmt.Errorf("%w: incomplete JSON object", ErrMalformedJSON)
	}
	return nil
}

func stepJSONToken(stack []jsonFrame, seenRoot bool, tok json.Token) ([]jsonFrame, bool, error) {
	if len(stack) == 0 {
		if seenRoot {
			return nil, true, fmt.Errorf("%w: trailing content after root object", ErrMalformedJSON)
		}
		delim, ok := tok.(json.Delim)
		if !ok || delim != '{' {
			return nil, false, fmt.Errorf("%w: root value must be an object", ErrMalformedJSON)
		}
		return []jsonFrame{{isObject: true, expectKey: true, scope: scopeRoot, keys: make(map[string]struct{})}}, true, nil
	}

	top := &stack[len(stack)-1]
	if delim, ok := tok.(json.Delim); ok {
		return stepJSONDelim(stack, top, delim, seenRoot)
	}
	if top.isObject && top.expectKey {
		key, ok := tok.(string)
		if !ok {
			return nil, seenRoot, fmt.Errorf("%w: expected object key", ErrMalformedJSON)
		}
		if err := checkMylarKey(key, top.scope); err != nil {
			return nil, seenRoot, err
		}
		if _, dup := top.keys[key]; dup {
			return nil, seenRoot, fmt.Errorf("%w: duplicate object key %q", ErrMalformedJSON, key)
		}
		top.keys[key] = struct{}{}
		top.currentKey = key
		top.expectKey = false
		return stack, seenRoot, nil
	}
	if top.isObject {
		top.currentKey = ""
		top.expectKey = true
	}
	return stack, seenRoot, nil
}

func stepJSONDelim(stack []jsonFrame, top *jsonFrame, delim json.Delim, seenRoot bool) ([]jsonFrame, bool, error) {
	switch delim {
	case '{':
		childScope := scopeNone
		if top.isObject {
			if top.scope == scopeRoot && top.currentKey == "metadata" {
				childScope = scopeMetadata
			}
			top.currentKey = ""
			top.expectKey = true
		}
		if len(stack) >= MaxJSONDepth {
			return nil, seenRoot, fmt.Errorf("%w: max %d", ErrMaxDepth, MaxJSONDepth)
		}
		return append(stack, jsonFrame{isObject: true, expectKey: true, scope: childScope, keys: make(map[string]struct{})}), seenRoot, nil
	case '[':
		if top.isObject {
			top.currentKey = ""
			top.expectKey = true
		}
		if len(stack) >= MaxJSONDepth {
			return nil, seenRoot, fmt.Errorf("%w: max %d", ErrMaxDepth, MaxJSONDepth)
		}
		return append(stack, jsonFrame{isObject: false}), seenRoot, nil
	case '}':
		if !top.isObject {
			return nil, seenRoot, fmt.Errorf("%w: unexpected '}'", ErrMalformedJSON)
		}
		return stack[:len(stack)-1], seenRoot, nil
	case ']':
		if top.isObject {
			return nil, seenRoot, fmt.Errorf("%w: unexpected ']'", ErrMalformedJSON)
		}
		return stack[:len(stack)-1], seenRoot, nil
	default:
		return nil, seenRoot, fmt.Errorf("%w: unexpected delimiter %q", ErrMalformedJSON, delim)
	}
}

func mapMylar(m *mylarMetadata) (Metadata, error) {
	if err := validateMylarFields(m); err != nil {
		return Metadata{}, err
	}
	if m.Type != "" && !strings.EqualFold(strings.TrimSpace(m.Type), "comicSeries") {
		return Metadata{}, fmt.Errorf("%w: unsupported metadata type %q", ErrInvalidMylar, m.Type)
	}
	summary := strings.TrimSpace(m.DescriptionText)
	if summary == "" {
		summary = strings.TrimSpace(m.DescriptionFormatted)
	}
	series := SeriesMetadata{
		Title:     strings.TrimSpace(m.Name),
		Summary:   summary,
		Publisher: strings.TrimSpace(m.Publisher),
		Imprint:   strings.TrimSpace(m.Imprint),
		AgeRating: strings.TrimSpace(m.AgeRating),
		Status:    mapMylarStatus(m.Status),
	}
	if m.ComicID != "" {
		series.ExternalIDs = map[string]string{"comicvine": string(m.ComicID)}
	}
	if year, ok := parseOptionalInt(string(m.Year), 1, 9999); ok {
		series.ReleaseYear = &year
	}
	if total, ok := parseOptionalInt(string(m.TotalIssues), 0, math.MaxInt32); ok {
		series.TotalVolumes = &total
	}
	out := Metadata{
		Source: SourceMylar,
		Series: series,
	}
	if err := ValidateMetadata(out); err != nil {
		return Metadata{}, err
	}
	return out, nil
}

func validateMylarFields(m *mylarMetadata) error {
	fields := []struct {
		name string
		val  string
	}{
		{"type", m.Type},
		{"publisher", m.Publisher},
		{"imprint", m.Imprint},
		{"name", m.Name},
		{"comicid", string(m.ComicID)},
		{"year", string(m.Year)},
		{"description_text", m.DescriptionText},
		{"description_formatted", m.DescriptionFormatted},
		{"age_rating", m.AgeRating},
		{"total_issues", string(m.TotalIssues)},
		{"status", m.Status},
	}
	for _, f := range fields {
		if err := validateCleanString(f.name, f.val); err != nil {
			return fmt.Errorf("%w: %w", ErrMalformedJSON, err)
		}
	}
	return nil
}

func validateCleanString(field, s string) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w: invalid UTF-8 in %s", ErrInvalidString, field)
	}
	if strings.IndexByte(s, 0) >= 0 {
		return fmt.Errorf("%w: NUL byte in %s", ErrInvalidString, field)
	}
	return nil
}

func validateCleanSlice(field string, items []string) error {
	for _, s := range items {
		if err := validateCleanString(field, s); err != nil {
			return err
		}
	}
	return nil
}

func validateCleanMap(field string, m map[string]string) error {
	for k, v := range m {
		if err := validateCleanString(field+" key", k); err != nil {
			return err
		}
		if err := validateCleanString(field+" value", v); err != nil {
			return err
		}
	}
	return nil
}

// ValidateMetadata verifies that all typed string fields, slices, and map
// keys/values in meta contain valid UTF-8 and no U+0000 (NUL) bytes before
// crossing any database boundary.
func ValidateMetadata(meta Metadata) error {
	if err := validateSeriesMetadata(meta.Series); err != nil {
		return err
	}
	if err := validateVolumeMetadata(meta.Volume); err != nil {
		return err
	}
	for _, m := range meta.Memberships {
		if err := validateCleanString("memberships.series_title", m.SeriesTitle); err != nil {
			return err
		}
		if err := validateCleanString("memberships.raw_position", m.RawPosition); err != nil {
			return err
		}
	}
	return nil
}

func validateStringFields(fields []struct{ name, val string }) error {
	for _, f := range fields {
		if err := validateCleanString(f.name, f.val); err != nil {
			return err
		}
	}
	return nil
}

func validateCredits(prefix string, credits []Credit) error {
	for _, c := range credits {
		if err := validateStringFields([]struct{ name, val string }{
			{prefix + ".name", c.Name},
			{prefix + ".raw_role", c.RawRole},
			{prefix + ".file_as", c.FileAs},
		}); err != nil {
			return err
		}
	}
	return nil
}

func validateSeriesMetadata(s SeriesMetadata) error {
	if err := validateStringFields([]struct{ name, val string }{
		{"series.title", s.Title},
		{"series.title_sort", s.TitleSort},
		{"series.summary", s.Summary},
		{"series.publisher", s.Publisher},
		{"series.imprint", s.Imprint},
		{"series.language", s.Language},
		{"series.status", string(s.Status)},
		{"series.age_rating", s.AgeRating},
	}); err != nil {
		return err
	}
	if err := validateCleanSlice("series.genres", s.Genres); err != nil {
		return err
	}
	if err := validateCleanSlice("series.tags", s.Tags); err != nil {
		return err
	}
	if err := validateCleanMap("series.external_ids", s.ExternalIDs); err != nil {
		return err
	}
	return validateCredits("series.credits", s.Credits)
}

func validateVolumeMetadata(v VolumeMetadata) error {
	if err := validateStringFields([]struct{ name, val string }{
		{"volume.title", v.Title},
		{"volume.title_sort", v.TitleSort},
		{"volume.number", v.Number},
		{"volume.summary", v.Summary},
		{"volume.publisher", v.Publisher},
		{"volume.imprint", v.Imprint},
		{"volume.language", v.Language},
		{"volume.age_rating", v.AgeRating},
		{"volume.manga", v.Manga},
		{"volume.web", v.Web},
		{"volume.cover_image", v.CoverImage},
	}); err != nil {
		return err
	}
	if err := validateCleanSlice("volume.genres", v.Genres); err != nil {
		return err
	}
	if err := validateCleanSlice("volume.tags", v.Tags); err != nil {
		return err
	}
	if err := validateCleanMap("volume.external_ids", v.ExternalIDs); err != nil {
		return err
	}
	if err := validateCredits("volume.credits", v.Credits); err != nil {
		return err
	}
	for _, e := range v.Entities {
		if err := validateCleanString("volume.entities.name", e.Name); err != nil {
			return err
		}
	}
	return nil
}

func mapMylarStatus(raw string) domain.SeriesStatus {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "continuing", "ongoing":
		return domain.SeriesStatusOngoing
	case "ended", "completed":
		return domain.SeriesStatusEnded
	case "hiatus":
		return domain.SeriesStatusHiatus
	case "abandoned", "cancelled", "canceled":
		return domain.SeriesStatusAbandoned
	default:
		return ""
	}
}

// ParseOPF parses r via the bounded OPF parser and maps it onto Metadata.
func ParseOPF(r io.Reader) (Metadata, error) {
	pkg, err := opf.Parse(r)
	if err != nil {
		return Metadata{}, err
	}
	out := FromOPF(pkg)
	if err := ValidateMetadata(out); err != nil {
		return Metadata{}, err
	}
	return out, nil
}

// FromOPF maps a parsed opf.Package onto the common Metadata projection.
// Volume titles, descriptions, identifiers, and credits remain separate from
// series/collection memberships (ADR-0007 S-07, ADR-0008 §5).
func FromOPF(pkg opf.Package) Metadata {
	out := Metadata{
		Source: SourceOPF,
		Volume: VolumeMetadata{
			Title:       selectOPFTitle(pkg.Metadata.Titles),
			TitleSort:   pkg.Metadata.Calibre.TitleSort,
			Summary:     strings.Join(pkg.Metadata.Descriptions, "\n\n"),
			Publisher:   firstNonEmpty(pkg.Metadata.Publishers),
			Language:    firstNonEmpty(pkg.Metadata.Languages),
			Tags:        cloneStrings(pkg.Metadata.Subjects),
			ExternalIDs: mapOPFIdentifiers(pkg.Metadata.Identifiers),
			Credits:     mapOPFCredits(pkg.Metadata.Credits),
		},
	}
	out.Volume.Year, out.Volume.Month, out.Volume.Day = parseOPFDate(pkg.Metadata.Dates)
	out.Memberships = mapOPFMemberships(pkg.Metadata.Collections)
	if len(out.Memberships) > 0 {
		out.Series.Title = out.Memberships[0].SeriesTitle
	}
	return out
}

func selectOPFTitle(titles []opf.Title) string {
	for _, t := range titles {
		if strings.EqualFold(t.Type, "main") && t.Value != "" {
			return t.Value
		}
	}
	for _, t := range titles {
		if t.Value != "" {
			return t.Value
		}
	}
	return ""
}

func mapOPFIdentifiers(idents []opf.Identifier) map[string]string {
	var out map[string]string
	for _, id := range idents {
		key, val := classifyOPFIdentifier(id)
		if key == "" || val == "" {
			continue
		}
		if out == nil {
			out = make(map[string]string)
		}
		if _, exists := out[key]; !exists {
			out[key] = val
		}
	}
	return out
}

func classifyOPFIdentifier(id opf.Identifier) (string, string) {
	val := strings.TrimSpace(id.Value)
	if val == "" {
		return "", ""
	}
	if strings.EqualFold(id.SchemeSource, "onix:codelist5") {
		switch strings.TrimSpace(id.Scheme) {
		case "15":
			return "isbn", val
		case "02":
			return "isbn10", val
		case "03":
			return "gtin", val
		default:
			return "onix:" + strings.ToLower(strings.TrimSpace(id.Scheme)), val
		}
	}
	if scheme := strings.ToLower(strings.TrimSpace(id.Scheme)); scheme != "" {
		return scheme, val
	}
	lower := strings.ToLower(val)
	if strings.HasPrefix(lower, "urn:isbn:") {
		return "isbn", strings.TrimSpace(val[len("urn:isbn:"):])
	}
	if strings.HasPrefix(lower, "urn:uuid:") {
		return "uuid", strings.TrimSpace(val[len("urn:uuid:"):])
	}
	if id.IsPrimary {
		return "primary", val
	}
	return "identifier", val
}

func mapOPFCredits(credits []opf.Credit) []Credit {
	var out []Credit
	for _, c := range credits {
		if len(c.Roles) == 0 {
			var role domain.CreditRole
			if c.Kind == "creator" {
				role = domain.CreditRoleAuthor
			}
			out = append(out, Credit{Name: c.Name, Role: role, FileAs: c.FileAs})
			continue
		}
		for _, r := range c.Roles {
			out = append(out, Credit{
				Name:    c.Name,
				Role:    mapMARCRole(r.Code),
				RawRole: r.Code,
				FileAs:  c.FileAs,
			})
		}
	}
	return out
}

func mapMARCRole(code string) domain.CreditRole {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "aut", "author":
		return domain.CreditRoleAuthor
	case "wri", "wam", "writer", "script":
		return domain.CreditRoleWriter
	case "ill", "artist":
		return domain.CreditRoleArtist
	case "pnc", "penciller":
		return domain.CreditRolePenciller
	case "ink", "inker":
		return domain.CreditRoleInker
	case "clr", "colorist":
		return domain.CreditRoleColorist
	case "ltg", "ltr", "letterer":
		return domain.CreditRoleLetterer
	case "cov", "cover artist":
		return domain.CreditRoleCoverArtist
	case "edt", "editor":
		return domain.CreditRoleEditor
	case "trl", "translator":
		return domain.CreditRoleTranslator
	default:
		return ""
	}
}

func mapOPFMemberships(collections []opf.Collection) []Membership {
	if len(collections) == 0 {
		return nil
	}
	out := make([]Membership, 0, len(collections))
	for _, c := range collections {
		if c.Name == "" {
			continue
		}
		kind := domain.MembershipKindOther
		switch {
		case c.ParentID != "":
			kind = domain.MembershipKindSubSeries
		case strings.EqualFold(c.Type, "series") || c.Source == "calibre":
			kind = domain.MembershipKindSeries
		case strings.EqualFold(c.Type, "set"):
			kind = domain.MembershipKindUniverse
		}
		out = append(out, Membership{
			SeriesTitle: c.Name,
			Kind:        kind,
			Source:      domain.MembershipSourceMetadata,
			Position:    copyFloat64(c.Position),
			RawPosition: c.RawPosition,
			IsPrimary:   len(out) == 0,
		})
	}
	return out
}

func parseOPFDate(dates []opf.Date) (year, month, day *int32) {
	chosen := ""
	for _, d := range dates {
		if strings.EqualFold(d.Event, "publication") && d.Value != "" {
			chosen = d.Value
			break
		}
		if chosen == "" && d.Value != "" {
			chosen = d.Value
		}
	}
	if chosen == "" {
		return nil, nil, nil
	}
	if len(chosen) >= 10 && chosen[4] == '-' && chosen[7] == '-' {
		chosen = chosen[:10]
	}
	parts := strings.Split(chosen, "-")
	y, ok := parseOptionalInt(parts[0], 1, 9999)
	if !ok {
		return nil, nil, nil
	}
	yv := int32(y)
	year = &yv
	if len(parts) < 2 {
		return year, nil, nil
	}
	m, ok := parseOptionalInt(parts[1], 1, 12)
	if !ok {
		return year, nil, nil
	}
	mv := int32(m)
	month = &mv
	if len(parts) < 3 {
		return year, month, nil
	}
	d, ok := parseOptionalInt(parts[2], 1, 31)
	if !ok || time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC).Month() != time.Month(m) {
		return year, month, nil
	}
	dv := int32(d)
	return year, month, &dv
}

func readBounded(r io.Reader, limit int) ([]byte, error) {
	if r == nil {
		return nil, ErrNilReader
	}
	raw, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, fmt.Errorf("sidecar: read: %w", err)
	}
	if len(raw) > limit {
		return nil, fmt.Errorf("%w: %d bytes (max %d)", ErrTooLarge, len(raw), limit)
	}
	return raw, nil
}

func parseOptionalInt(raw string, minVal, maxVal int) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < minVal || n > maxVal {
		return 0, false
	}
	return n, true
}

func parseFiniteFloat(raw string) *float64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}

func firstNonEmpty(items []string) string {
	for _, s := range items {
		if s != "" {
			return s
		}
	}
	return ""
}

func cloneStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	out := make([]string, len(src))
	copy(out, src)
	return out
}

func copyInt32(p *int32) *int32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func copyFloat64(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
