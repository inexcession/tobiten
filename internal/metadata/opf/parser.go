// Package opf parses bounded OPF 2.0, OPF 3.x, and Calibre metadata.opf
// package documents for both standalone sidecars and future EPUB input.
//
// Metadata fields are kept separate from manifest and spine resource entries.
// Resource lookup, filesystem discovery, merging, and persistence are out of
// scope for this package.
//
// Security and resource bounds enforced before or during XML decoding:
//   - MaxBytes (2 MiB): maximum raw input size read via io.LimitReader.
//   - MaxDepth (64): maximum XML element nesting depth.
//   - MaxElements (50,000): maximum total XML start elements processed.
//   - MaxAttributes (256): maximum attributes on a single start element.
//   - MaxTotalAttributes (100,000): maximum attributes across the document.
//   - MaxTokens (200,000): maximum XML tokens scanned (including comments/PIs).
//
// DTDs, entity declarations, other XML directives, external entity resolution,
// non-UTF-8 inputs, malformed declarations, duplicate attributes, trailing
// roots, and non-whitespace content outside the root element are rejected.
package opf

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// OPFNamespace is the XML namespace URI for OPF 2.0 and 3.x package elements.
	OPFNamespace = "http://www.idpf.org/2007/opf"
	// DCNamespace is the XML namespace URI for Dublin Core elements.
	DCNamespace = "http://purl.org/dc/elements/1.1/"

	xmlNamespace   = "http://www.w3.org/XML/1998/namespace"
	xmlnsNamespace = "http://www.w3.org/2000/xmlns/"

	// MaxBytes is the maximum accepted OPF XML document size (2 MiB).
	MaxBytes = 2 * 1024 * 1024
	// MaxDepth is the maximum XML element nesting depth.
	MaxDepth = 64
	// MaxElements is the maximum total number of XML start elements processed.
	MaxElements = 50000
	// MaxAttributes is the maximum number of attributes permitted on one element.
	MaxAttributes = 256
	// MaxTotalAttributes is the maximum total attributes permitted across the document.
	MaxTotalAttributes = 100000
	// MaxTokens is the maximum total XML tokens processed in a document.
	MaxTokens = 200000
)

var (
	// ErrTooLarge indicates the input exceeded MaxBytes.
	ErrTooLarge = errors.New("opf: input exceeds byte limit")
	// ErrMaxDepth indicates XML element nesting exceeded MaxDepth.
	ErrMaxDepth = errors.New("opf: element nesting depth exceeded")
	// ErrMaxWork indicates element, attribute, or token count exceeded its limit.
	ErrMaxWork = errors.New("opf: document work limit exceeded")
	// ErrUnsupportedDirective indicates a DTD, entity declaration, or other XML directive was found.
	ErrUnsupportedDirective = errors.New("opf: XML directives are unsupported")
	// ErrMalformedXML indicates malformed UTF-8, syntax, namespace, or trailing content.
	ErrMalformedXML = errors.New("opf: malformed XML")
	// ErrInvalidPackage indicates an invalid OPF package structure or required attribute.
	ErrInvalidPackage = errors.New("opf: invalid package")
)

var xmlDeclaration = regexp.MustCompile(`^version[ \t\r\n]*=[ \t\r\n]*("1\.0"|'1\.0')([ \t\r\n]+encoding[ \t\r\n]*=[ \t\r\n]*("[Uu][Tt][Ff]-8"|'[Uu][Tt][Ff]-8'))?([ \t\r\n]+standalone[ \t\r\n]*=[ \t\r\n]*("(yes|no)"|'(yes|no)'))?[ \t\r\n]*$`)

// Package is a parsed OPF package document (OPF 2.0, OPF 3.x, or Calibre metadata.opf).
// Metadata is kept separate from Manifest and Spine resource lookup data.
type Package struct {
	Version          string
	UniqueIdentifier string
	Dir              string
	Lang             string
	Metadata         Metadata
	Manifest         []ManifestItem
	Spine            Spine
}

// ManifestItem represents one <manifest>/<item> entry in source order.
type ManifestItem struct {
	ID           string
	Href         string
	MediaType    string
	Properties   []string
	Fallback     string
	MediaOverlay string
}

// Spine represents the <spine> reading order and attributes.
type Spine struct {
	ID                       string
	Toc                      string
	PageProgressionDirection string
	Items                    []SpineItem
}

// SpineItem represents one ordered <spine>/<itemref> reference.
type SpineItem struct {
	ID         string
	IDRef      string
	Linear     bool
	Properties []string
}

// Metadata contains parsed package-level bibliographic metadata in source order.
// Volume identifiers and descriptions are kept distinct from series/collection fields.
type Metadata struct {
	Titles       []Title
	Identifiers  []Identifier
	Languages    []string
	Descriptions []string
	Publishers   []string
	Dates        []Date
	Subjects     []string
	Credits      []Credit
	Collections  []Collection
	Meta         []MetaItem
	Calibre      CalibreMetadata
}

// Title represents a <dc:title> entry and any OPF 3 refinements.
type Title struct {
	ID    string
	Value string
	Type  string
	Lang  string
}

// Identifier represents a <dc:identifier> entry and its scheme/type.
type Identifier struct {
	ID           string
	Value        string
	Scheme       string
	SchemeSource string
	IsPrimary    bool
}

// Date represents a <dc:date> entry.
type Date struct {
	ID    string
	Value string
	Event string
}

// Role represents a creator or contributor role code (for example a MARC relator).
type Role struct {
	Code   string
	Scheme string
}

// Credit represents a <dc:creator> or <dc:contributor> entry preserving roles and source order.
type Credit struct {
	ID     string
	Name   string
	Kind   string // "creator" or "contributor"
	Roles  []Role
	FileAs string
}

// Collection represents an OPF 3 belongs-to-collection entry or a Calibre series entry.
type Collection struct {
	ID          string
	Name        string
	Type        string
	Position    *float64
	RawPosition string
	Source      string // "opf" or "calibre"
	ParentID    string
}

// MetaItem represents a raw <meta> element (OPF 2 name/content or OPF 3 property/refines/value).
type MetaItem struct {
	ID       string
	Name     string
	Content  string
	Property string
	Refines  string
	Scheme   string
	Value    string
	Lang     string
}

// CalibreMetadata holds Calibre-specific OPF 2 metadata extracted from metadata.opf.
type CalibreMetadata struct {
	Series          string
	SeriesIndex     *float64
	RawSeriesIndex  string
	TitleSort       string
	AuthorLinkMap   string
	Timestamp       string
	Rating          *float64
	RawRating       string
	PublicationType string
	CustomMeta      map[string]string
}

type node struct {
	name     xml.Name // resolved namespace URI in Space
	attrs    map[xml.Name]string
	text     strings.Builder
	children []*node
}

func (n *node) attr(space, local string) string {
	return n.attrs[xml.Name{Space: space, Local: local}]
}

// Parse reads and validates one complete bounded OPF XML document from r.
func Parse(r io.Reader) (Package, error) {
	if r == nil {
		return Package{}, fmt.Errorf("%w: nil reader", ErrInvalidPackage)
	}
	data, err := io.ReadAll(io.LimitReader(r, MaxBytes+1))
	if err != nil {
		return Package{}, fmt.Errorf("opf: read: %w", err)
	}
	if len(data) > MaxBytes {
		return Package{}, fmt.Errorf("%w: %d bytes (max %d)", ErrTooLarge, len(data), MaxBytes)
	}
	data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(data) {
		return Package{}, fmt.Errorf("%w: invalid UTF-8", ErrMalformedXML)
	}
	if err := validateXMLChars(data); err != nil {
		return Package{}, err
	}
	root, err := decodeTree(data)
	if err != nil {
		return Package{}, err
	}
	return buildPackage(root)
}

type nsBinding struct {
	prefix string
	prev   string
	had    bool
}

type nsTracker struct {
	scope    map[string]string
	bindings []nsBinding
	frames   [MaxDepth]int
	depth    int
}

func newNSTracker() *nsTracker {
	return &nsTracker{scope: map[string]string{"xml": xmlNamespace}}
}

func (ns *nsTracker) push(attrs []xml.Attr) error {
	frameStart := len(ns.bindings)
	var declared map[string]bool
	for _, a := range attrs {
		prefix, isDecl, err := parseNSDecl(a)
		if err != nil {
			return err
		}
		if !isDecl {
			continue
		}
		if declared == nil {
			declared = make(map[string]bool)
		} else if declared[prefix] {
			return fmt.Errorf("%w: duplicate namespace declaration", ErrMalformedXML)
		}
		declared[prefix] = true
		if prefix == "xmlns" || strings.Contains(prefix, ":") || a.Value == xmlnsNamespace ||
			(prefix != "" && a.Value == "") ||
			(prefix == "xml" && a.Value != xmlNamespace) ||
			(prefix != "xml" && a.Value == xmlNamespace) {
			return fmt.Errorf("%w: invalid namespace declaration", ErrMalformedXML)
		}
		prev, had := ns.scope[prefix]
		ns.bindings = append(ns.bindings, nsBinding{prefix: prefix, prev: prev, had: had})
		ns.scope[prefix] = a.Value
	}
	ns.frames[ns.depth] = frameStart
	ns.depth++
	return nil
}

func parseNSDecl(a xml.Attr) (string, bool, error) {
	if a.Name.Space == "xmlns" {
		if !validNCName(a.Name.Local) {
			return "", false, fmt.Errorf("%w: invalid namespace prefix", ErrMalformedXML)
		}
		return a.Name.Local, true, nil
	}
	if a.Name.Space == "" && a.Name.Local == "xmlns" {
		return "", true, nil
	}
	return "", false, nil
}

func (ns *nsTracker) pop() {
	ns.depth--
	frameStart := ns.frames[ns.depth]
	for i := len(ns.bindings) - 1; i >= frameStart; i-- {
		b := ns.bindings[i]
		if b.had {
			ns.scope[b.prefix] = b.prev
		} else {
			delete(ns.scope, b.prefix)
		}
	}
	ns.bindings = ns.bindings[:frameStart]
}

func (ns *nsTracker) resolve(raw xml.Name, isAttr bool) (xml.Name, error) {
	if !validNCName(raw.Local) || (raw.Space != "" && !validNCName(raw.Space)) || raw.Space == "xmlns" {
		return xml.Name{}, fmt.Errorf("%w: invalid qualified name", ErrMalformedXML)
	}
	if raw.Space == "" {
		if isAttr {
			return xml.Name{Local: raw.Local}, nil
		}
		return xml.Name{Space: ns.scope[""], Local: raw.Local}, nil
	}
	uri := ns.scope[raw.Space]
	if uri == "" {
		return xml.Name{}, fmt.Errorf("%w: undeclared namespace prefix %q", ErrMalformedXML, raw.Space)
	}
	return xml.Name{Space: uri, Local: raw.Local}, nil
}

type treeDecoder struct {
	data       []byte
	ns         *nsTracker
	root       *node
	stack      []*node
	rawTags    []xml.Name
	tokens     int
	elements   int
	totalAttrs int
}

func decodeTree(data []byte) (*node, error) {
	d := xml.NewDecoder(bytes.NewReader(data))
	td := treeDecoder{data: data, ns: newNSTracker()}
	for {
		start := d.InputOffset()
		tok, err := d.RawToken()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrMalformedXML, err)
		}
		td.tokens++
		if td.tokens > MaxTokens {
			return nil, fmt.Errorf("%w: token count exceeds %d", ErrMaxWork, MaxTokens)
		}
		end := d.InputOffset()
		if err := td.handleToken(tok, data[start:end], start); err != nil {
			return nil, err
		}
	}
	if td.root == nil || len(td.stack) != 0 {
		return nil, fmt.Errorf("%w: incomplete XML", ErrMalformedXML)
	}
	return td.root, nil
}

func (td *treeDecoder) handleToken(tok xml.Token, raw []byte, start int64) error {
	switch t := tok.(type) {
	case xml.Directive:
		return ErrUnsupportedDirective
	case xml.ProcInst:
		return validateProcInst(raw, t, start)
	case xml.StartElement:
		return td.handleStart(t, raw)
	case xml.EndElement:
		return td.handleEnd(t.Name)
	case xml.CharData:
		if err := validateCharData(raw, td.ns.depth); err != nil {
			return err
		}
		if len(td.stack) > 0 {
			td.stack[len(td.stack)-1].text.Write(t)
		}
	}
	return nil
}

func (td *treeDecoder) handleStart(t xml.StartElement, raw []byte) error {
	td.elements++
	if td.elements > MaxElements {
		return fmt.Errorf("%w: element count exceeds %d", ErrMaxWork, MaxElements)
	}
	if len(t.Attr) > MaxAttributes {
		return fmt.Errorf("%w: attribute count exceeds %d", ErrMaxWork, MaxAttributes)
	}
	td.totalAttrs += len(t.Attr)
	if td.totalAttrs > MaxTotalAttributes {
		return fmt.Errorf("%w: total attribute count exceeds %d", ErrMaxWork, MaxTotalAttributes)
	}
	if td.ns.depth >= MaxDepth {
		return fmt.Errorf("%w: max %d", ErrMaxDepth, MaxDepth)
	}
	if err := validateStartTag(raw); err != nil {
		return err
	}
	if err := td.ns.push(t.Attr); err != nil {
		return err
	}
	name, err := td.ns.resolve(t.Name, false)
	if err != nil {
		return err
	}
	attrs, err := td.resolveAttrs(t.Attr)
	if err != nil {
		return err
	}
	n := &node{name: name, attrs: attrs}
	if len(td.stack) == 0 {
		if td.root != nil {
			return fmt.Errorf("%w: multiple root elements", ErrMalformedXML)
		}
		td.root = n
	} else {
		parent := td.stack[len(td.stack)-1]
		parent.children = append(parent.children, n)
	}
	td.stack = append(td.stack, n)
	td.rawTags = append(td.rawTags, t.Name)
	return nil
}

func (td *treeDecoder) resolveAttrs(rawAttrs []xml.Attr) (map[xml.Name]string, error) {
	attrs := make(map[xml.Name]string, len(rawAttrs))
	for _, a := range rawAttrs {
		if a.Name.Space == "xmlns" || (a.Name.Space == "" && a.Name.Local == "xmlns") {
			continue
		}
		resolved, err := td.ns.resolve(a.Name, true)
		if err != nil {
			return nil, err
		}
		if _, dup := attrs[resolved]; dup {
			return nil, fmt.Errorf("%w: duplicate attribute %q", ErrMalformedXML, resolved.Local)
		}
		attrs[resolved] = a.Value
	}
	return attrs, nil
}

func (td *treeDecoder) handleEnd(raw xml.Name) error {
	if len(td.stack) == 0 {
		return fmt.Errorf("%w: unexpected end tag", ErrMalformedXML)
	}
	expected := td.rawTags[len(td.rawTags)-1]
	if raw != expected {
		return fmt.Errorf("%w: mismatched end tag %q", ErrMalformedXML, raw.Local)
	}
	if _, err := td.ns.resolve(raw, false); err != nil {
		return err
	}
	td.stack = td.stack[:len(td.stack)-1]
	td.rawTags = td.rawTags[:len(td.rawTags)-1]
	td.ns.pop()
	return nil
}

func buildPackage(root *node) (Package, error) {
	if root.name.Space != OPFNamespace || root.name.Local != "package" {
		return Package{}, fmt.Errorf("%w: root must be {%s}package", ErrInvalidPackage, OPFNamespace)
	}
	pkg := Package{
		Version:          strings.TrimSpace(root.attr("", "version")),
		UniqueIdentifier: strings.TrimSpace(root.attr("", "unique-identifier")),
		Dir:              strings.TrimSpace(root.attr("", "dir")),
		Lang:             strings.TrimSpace(root.attr(xmlNamespace, "lang")),
	}
	seenMetadata := false
	seenManifest := false
	seenSpine := false
	for _, child := range root.children {
		if child.name.Space != OPFNamespace {
			continue
		}
		switch child.name.Local {
		case "metadata":
			if seenMetadata {
				return Package{}, fmt.Errorf("%w: duplicate metadata element", ErrInvalidPackage)
			}
			seenMetadata = true
			parseMetadata(child, &pkg)
		case "manifest":
			if seenManifest {
				return Package{}, fmt.Errorf("%w: duplicate manifest element", ErrInvalidPackage)
			}
			seenManifest = true
			items, err := parseManifest(child)
			if err != nil {
				return Package{}, err
			}
			pkg.Manifest = items
		case "spine":
			if seenSpine {
				return Package{}, fmt.Errorf("%w: duplicate spine element", ErrInvalidPackage)
			}
			seenSpine = true
			spine, err := parseSpine(child)
			if err != nil {
				return Package{}, err
			}
			pkg.Spine = spine
		}
	}
	return pkg, nil
}

func parseMetadata(metaNode *node, pkg *Package) {
	md := &pkg.Metadata
	calibreIdx := -1
	for _, child := range metaNode.children {
		switch child.name.Space {
		case DCNamespace:
			parseDCElement(child, pkg)
		case OPFNamespace:
			if child.name.Local == "meta" {
				parseMetaElement(child, md, &calibreIdx)
			}
		}
	}
	applyRefinements(md, calibreIdx)
}

func parseDCElement(child *node, pkg *Package) {
	md := &pkg.Metadata
	val := strings.TrimSpace(child.text.String())
	if val == "" {
		return
	}
	id := strings.TrimSpace(child.attr("", "id"))
	lang := strings.TrimSpace(child.attr(xmlNamespace, "lang"))
	switch child.name.Local {
	case "title":
		md.Titles = append(md.Titles, Title{ID: id, Value: val, Lang: lang})
	case "identifier":
		md.Identifiers = append(md.Identifiers, Identifier{
			ID:        id,
			Value:     val,
			Scheme:    strings.TrimSpace(child.attr(OPFNamespace, "scheme")),
			IsPrimary: pkg.UniqueIdentifier != "" && id == pkg.UniqueIdentifier,
		})
	case "language":
		md.Languages = append(md.Languages, val)
	case "description":
		md.Descriptions = append(md.Descriptions, val)
	case "publisher":
		md.Publishers = append(md.Publishers, val)
	case "date":
		md.Dates = append(md.Dates, Date{
			ID:    id,
			Value: val,
			Event: strings.TrimSpace(child.attr(OPFNamespace, "event")),
		})
	case "subject":
		md.Subjects = append(md.Subjects, val)
	case "creator", "contributor":
		var roles []Role
		if roleCode := strings.TrimSpace(child.attr(OPFNamespace, "role")); roleCode != "" {
			roles = []Role{{Code: roleCode}}
		}
		md.Credits = append(md.Credits, Credit{
			ID:     id,
			Name:   val,
			Kind:   child.name.Local,
			Roles:  roles,
			FileAs: strings.TrimSpace(child.attr(OPFNamespace, "file-as")),
		})
	}
}

func parseMetaElement(child *node, md *Metadata, calibreIdx *int) {
	item := MetaItem{
		ID:       strings.TrimSpace(child.attr("", "id")),
		Name:     strings.TrimSpace(child.attr("", "name")),
		Content:  strings.TrimSpace(child.attr("", "content")),
		Property: strings.TrimSpace(child.attr("", "property")),
		Refines:  strings.TrimSpace(child.attr("", "refines")),
		Scheme:   strings.TrimSpace(child.attr("", "scheme")),
		Value:    strings.TrimSpace(child.text.String()),
		Lang:     strings.TrimSpace(child.attr(xmlNamespace, "lang")),
	}
	md.Meta = append(md.Meta, item)

	if item.Property == "belongs-to-collection" && item.Refines == "" && item.Value != "" {
		md.Collections = append(md.Collections, Collection{
			ID:     item.ID,
			Name:   item.Value,
			Source: "opf",
		})
	}
	if strings.HasPrefix(item.Name, "calibre:") {
		applyCalibreMeta(item.Name, item.Content, &md.Calibre)
		if item.Name == "calibre:series" && item.Content != "" {
			if *calibreIdx < 0 {
				*calibreIdx = len(md.Collections)
				md.Collections = append(md.Collections, Collection{
					Name:   item.Content,
					Type:   "series",
					Source: "calibre",
				})
			} else {
				md.Collections[*calibreIdx].Name = item.Content
			}
		}
	}
}

func applyCalibreMeta(name, content string, cal *CalibreMetadata) {
	switch name {
	case "calibre:series":
		cal.Series = content
	case "calibre:series_index":
		cal.RawSeriesIndex = content
		cal.SeriesIndex = parseFiniteFloat(content)
	case "calibre:title_sort":
		cal.TitleSort = content
	case "calibre:author_link_map":
		cal.AuthorLinkMap = content
	case "calibre:timestamp":
		cal.Timestamp = content
	case "calibre:rating":
		cal.RawRating = content
		cal.Rating = parseFiniteFloat(content)
	case "calibre:publication_type":
		cal.PublicationType = content
	default:
		if cal.CustomMeta == nil {
			cal.CustomMeta = make(map[string]string)
		}
		cal.CustomMeta[name] = content
	}
}

type refIndices struct {
	titles  map[string]int
	idents  map[string]int
	credits map[string]int
	colls   map[string]int
}

func applyRefinements(md *Metadata, calibreIdx int) {
	idx := refIndices{
		titles:  indexFirst(len(md.Titles), func(i int) string { return md.Titles[i].ID }),
		idents:  indexFirst(len(md.Identifiers), func(i int) string { return md.Identifiers[i].ID }),
		credits: indexFirst(len(md.Credits), func(i int) string { return md.Credits[i].ID }),
		colls:   indexFirst(len(md.Collections), func(i int) string { return md.Collections[i].ID }),
	}
	for _, m := range md.Meta {
		target := strings.TrimPrefix(m.Refines, "#")
		if m.Refines == "" || target == "" {
			continue
		}
		applyOneRefinement(md, idx, target, m)
	}
	if calibreIdx >= 0 {
		md.Collections[calibreIdx].Position = copyFloat(md.Calibre.SeriesIndex)
		md.Collections[calibreIdx].RawPosition = md.Calibre.RawSeriesIndex
	}
}

func applyOneRefinement(md *Metadata, idx refIndices, target string, m MetaItem) {
	switch m.Property {
	case "title-type":
		if i, ok := idx.titles[target]; ok {
			md.Titles[i].Type = m.Value
		}
	case "identifier-type":
		if i, ok := idx.idents[target]; ok {
			md.Identifiers[i].Scheme = m.Value
			md.Identifiers[i].SchemeSource = m.Scheme
		}
	case "role":
		if i, ok := idx.credits[target]; ok && m.Value != "" {
			md.Credits[i].Roles = append(md.Credits[i].Roles, Role{Code: m.Value, Scheme: m.Scheme})
		}
	case "file-as":
		if i, ok := idx.credits[target]; ok {
			md.Credits[i].FileAs = m.Value
		}
	case "collection-type":
		if i, ok := idx.colls[target]; ok {
			md.Collections[i].Type = m.Value
		}
	case "group-position":
		if i, ok := idx.colls[target]; ok {
			md.Collections[i].RawPosition = m.Value
			md.Collections[i].Position = parseFiniteFloat(m.Value)
		}
	case "belongs-to-collection":
		if i, ok := idx.colls[target]; ok && m.Value != "" && (m.ID == "" || m.ID != md.Collections[i].ID) {
			md.Collections[i].ParentID = m.ID
		}
	}
}

func indexFirst(n int, id func(int) string) map[string]int {
	m := make(map[string]int)
	for i := range n {
		key := id(i)
		if key == "" {
			continue
		}
		if _, exists := m[key]; !exists {
			m[key] = i
		}
	}
	return m
}

func parseManifest(manifestNode *node) ([]ManifestItem, error) {
	seenIDs := make(map[string]bool)
	var items []ManifestItem
	for _, child := range manifestNode.children {
		if child.name.Space != OPFNamespace || child.name.Local != "item" {
			continue
		}
		id := strings.TrimSpace(child.attr("", "id"))
		href := strings.TrimSpace(child.attr("", "href"))
		mediaType := strings.TrimSpace(child.attr("", "media-type"))
		if id == "" || href == "" || mediaType == "" {
			return nil, fmt.Errorf("%w: manifest item requires id, href, and media-type", ErrInvalidPackage)
		}
		if seenIDs[id] {
			return nil, fmt.Errorf("%w: duplicate manifest item id %q", ErrInvalidPackage, id)
		}
		seenIDs[id] = true
		items = append(items, ManifestItem{
			ID:           id,
			Href:         href,
			MediaType:    mediaType,
			Properties:   strings.Fields(child.attr("", "properties")),
			Fallback:     strings.TrimSpace(child.attr("", "fallback")),
			MediaOverlay: strings.TrimSpace(child.attr("", "media-overlay")),
		})
	}
	return items, nil
}

func parseSpine(spineNode *node) (Spine, error) {
	spine := Spine{
		ID:                       strings.TrimSpace(spineNode.attr("", "id")),
		Toc:                      strings.TrimSpace(spineNode.attr("", "toc")),
		PageProgressionDirection: strings.TrimSpace(spineNode.attr("", "page-progression-direction")),
	}
	for _, child := range spineNode.children {
		if child.name.Space != OPFNamespace || child.name.Local != "itemref" {
			continue
		}
		idref := strings.TrimSpace(child.attr("", "idref"))
		if idref == "" {
			return Spine{}, fmt.Errorf("%w: spine itemref requires idref", ErrInvalidPackage)
		}
		linear := !strings.EqualFold(strings.TrimSpace(child.attr("", "linear")), "no")
		spine.Items = append(spine.Items, SpineItem{
			ID:         strings.TrimSpace(child.attr("", "id")),
			IDRef:      idref,
			Linear:     linear,
			Properties: strings.Fields(child.attr("", "properties")),
		})
	}
	return spine, nil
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

func copyFloat(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func validateXMLChars(data []byte) error {
	for i := 0; i < len(data); {
		r, size := utf8.DecodeRune(data[i:])
		if (r == utf8.RuneError && size == 1) || !validXMLChar(r) {
			return fmt.Errorf("%w: illegal XML character %U", ErrMalformedXML, r)
		}
		i += size
	}
	return nil
}

func validXMLChar(r rune) bool {
	return r == 0x09 || r == 0x0A || r == 0x0D ||
		(r >= 0x20 && r <= 0xD7FF) ||
		(r >= 0xE000 && r <= 0xFFFD) ||
		(r >= 0x10000 && r <= 0x10FFFF)
}

func validateCharData(raw []byte, depth int) error {
	if depth == 0 && len(bytes.Trim(raw, " \t\r\n")) != 0 {
		return fmt.Errorf("%w: content outside root element", ErrMalformedXML)
	}
	if bytes.HasPrefix(raw, []byte("<![CDATA[")) {
		return nil
	}
	return validateCharRefs(raw)
}

func validateProcInst(raw []byte, t xml.ProcInst, start int64) error {
	if strings.EqualFold(t.Target, "xml") {
		if t.Target != "xml" || start != 0 {
			return fmt.Errorf("%w: misplaced XML declaration", ErrMalformedXML)
		}
		if !xmlDeclaration.Match(bytes.TrimSpace(t.Inst)) {
			return fmt.Errorf("%w: invalid XML declaration", ErrMalformedXML)
		}
		return nil
	}
	if !validNCName(t.Target) {
		return fmt.Errorf("%w: invalid processing instruction target", ErrMalformedXML)
	}
	prefixLen := 2 + len(t.Target)
	if len(raw) < prefixLen+2 || !bytes.HasPrefix(raw, []byte("<?")) || !bytes.HasSuffix(raw, []byte("?>")) {
		return fmt.Errorf("%w: invalid processing instruction", ErrMalformedXML)
	}
	rest := raw[prefixLen : len(raw)-2]
	if len(rest) > 0 && !isXMLSpace(rest[0]) {
		return fmt.Errorf("%w: processing instruction missing whitespace", ErrMalformedXML)
	}
	return nil
}

func validateStartTag(tag []byte) error {
	if len(tag) < 3 || tag[0] != '<' {
		return fmt.Errorf("%w: invalid start tag", ErrMalformedXML)
	}
	i := 1
	for i < len(tag) && !isXMLSpace(tag[i]) && tag[i] != '/' && tag[i] != '>' {
		i++
	}
	for i < len(tag) {
		hadSpace := false
		for i < len(tag) && isXMLSpace(tag[i]) {
			hadSpace = true
			i++
		}
		if i == len(tag) {
			return fmt.Errorf("%w: invalid start tag", ErrMalformedXML)
		}
		if tag[i] == '>' || tag[i] == '/' {
			return nil
		}
		if !hadSpace {
			return fmt.Errorf("%w: missing whitespace between attributes", ErrMalformedXML)
		}
		var err error
		i, err = skipAttr(tag, i)
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: invalid start tag", ErrMalformedXML)
}

func skipAttr(tag []byte, i int) (int, error) {
	start := i
	for i < len(tag) && !isXMLSpace(tag[i]) && tag[i] != '=' && tag[i] != '/' && tag[i] != '>' {
		i++
	}
	if i == start {
		return 0, fmt.Errorf("%w: missing attribute name", ErrMalformedXML)
	}
	for i < len(tag) && isXMLSpace(tag[i]) {
		i++
	}
	if i == len(tag) || tag[i] != '=' {
		return 0, fmt.Errorf("%w: missing equals sign in attribute", ErrMalformedXML)
	}
	i++
	for i < len(tag) && isXMLSpace(tag[i]) {
		i++
	}
	if i == len(tag) || (tag[i] != '\'' && tag[i] != '"') {
		return 0, fmt.Errorf("%w: unquoted attribute value", ErrMalformedXML)
	}
	quote := tag[i]
	i++
	end := bytes.IndexByte(tag[i:], quote)
	if end < 0 {
		return 0, fmt.Errorf("%w: unterminated attribute value", ErrMalformedXML)
	}
	if err := validateCharRefs(tag[i : i+end]); err != nil {
		return 0, err
	}
	return i + end + 1, nil
}

func validateCharRefs(b []byte) error {
	for i := 0; i < len(b); i++ {
		if b[i] != '&' || i+1 >= len(b) || b[i+1] != '#' {
			continue
		}
		j := i + 2
		base := 10
		if j < len(b) && b[j] == 'x' {
			base = 16
			j++
		}
		start := j
		for j < len(b) && b[j] != ';' {
			j++
		}
		if j == start || j >= len(b) {
			return fmt.Errorf("%w: invalid character reference", ErrMalformedXML)
		}
		var r rune
		for _, c := range b[start:j] {
			d, ok := refDigit(c, base)
			if !ok {
				return fmt.Errorf("%w: invalid character reference digit", ErrMalformedXML)
			}
			r = r*rune(base) + d
			if r > 0x10FFFF {
				return fmt.Errorf("%w: character reference out of range", ErrMalformedXML)
			}
		}
		if !validXMLChar(r) {
			return fmt.Errorf("%w: illegal character reference %U", ErrMalformedXML, r)
		}
		i = j
	}
	return nil
}

func refDigit(c byte, base int) (rune, bool) {
	switch {
	case c >= '0' && c <= '9':
		return rune(c - '0'), true
	case base == 16 && c >= 'a' && c <= 'f':
		return rune(c-'a') + 10, true
	case base == 16 && c >= 'A' && c <= 'F':
		return rune(c-'A') + 10, true
	default:
		return 0, false
	}
}

func isXMLSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

var nameStartRanges = [][2]rune{
	{'A', 'Z'}, {'a', 'z'}, {'_', '_'}, {0xC0, 0xD6}, {0xD8, 0xF6}, {0xF8, 0x2FF},
	{0x370, 0x37D}, {0x37F, 0x1FFF}, {0x200C, 0x200D}, {0x2070, 0x218F},
	{0x2C00, 0x2FEF}, {0x3001, 0xD7FF}, {0xF900, 0xFDCF}, {0xFDF0, 0xFFFD}, {0x10000, 0xEFFFF},
}

var nameExtraRanges = [][2]rune{
	{'-', '-'}, {'.', '.'}, {'0', '9'}, {0xB7, 0xB7}, {0x300, 0x36F}, {0x203F, 0x2040},
}

func inRanges(r rune, ranges [][2]rune) bool {
	for _, pair := range ranges {
		if r >= pair[0] && r <= pair[1] {
			return true
		}
	}
	return false
}

func validNCName(s string) bool {
	first := true
	for _, r := range s {
		if !inRanges(r, nameStartRanges) && (first || !inRanges(r, nameExtraRanges)) {
			return false
		}
		first = false
	}
	return !first
}
