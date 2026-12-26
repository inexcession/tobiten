package epub

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/metadata/opf"
)

const (
	containerNamespace = "urn:oasis:names:tc:opendocument:xmlns:container"
	xmlNamespace       = "http://www.w3.org/XML/1998/namespace"
	xmlnsNamespace     = "http://www.w3.org/2000/xmlns/"

	containerXMLPath  = "META-INF/container.xml"
	encryptionXMLPath = "META-INF/encryption.xml"
	opfMediaType      = "application/oebps-package+xml"
)

var xmlDeclPattern = regexp.MustCompile(`^version[ \t\r\n]*=[ \t\r\n]*("1\.0"|'1\.0')([ \t\r\n]+encoding[ \t\r\n]*=[ \t\r\n]*("[Uu][Tt][Ff]-8"|'[Uu][Tt][Ff]-8'))?([ \t\r\n]+standalone[ \t\r\n]*=[ \t\r\n]*("(yes|no)"|'(yes|no)'))?[ \t\r\n]*$`)

// Package holds the parsed and validated EPUB package document metadata,
// resolved manifest, and reading-order spine.
type Package struct {
	OPFPath          string
	Version          string
	UniqueIdentifier string
	Dir              string
	Lang             string
	Metadata         opf.Metadata
	Manifest         []ManifestItem
	Spine            Spine
}

// ManifestItem describes one manifest entry with its validated archive target.
type ManifestItem struct {
	ID           string
	Href         string
	MediaType    string
	Properties   []string
	Fallback     string
	MediaOverlay string
	Path         string
	Fragment     string
	EntryIndex   int
}

// Spine describes the package reading order and spine-level attributes.
type Spine struct {
	ID                       string
	Toc                      string
	PageProgressionDirection string
	Items                    []SpineItem
}

// SpineItem describes one ordered reading unit resolved to its manifest target.
type SpineItem struct {
	ID         string
	IDRef      string
	Linear     bool
	Properties []string
	MediaType  string
	Href       string
	Path       string
	Fragment   string
	EntryIndex int
}

type containerRootfile struct {
	fullPath  string
	mediaType string
}

type xmlNode struct {
	name     xml.Name
	attrs    map[xml.Name]string
	children []*xmlNode
}

func (n *xmlNode) attr(space, local string) string {
	return n.attrs[xml.Name{Space: space, Local: local}]
}

// parseContainerXML parses META-INF/container.xml with strict XML and resource
// bounds and returns the first supported OPF rootfile full-path in document order.
func parseContainerXML(data []byte, limits Limits) (string, error) {
	if int64(len(data)) > limits.MaxContainerXMLBytes {
		return "", fmt.Errorf("%w: container.xml size %d exceeds limit %d", ErrLimitExceeded, len(data), limits.MaxContainerXMLBytes)
	}
	data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(data) {
		return "", fmt.Errorf("%w: container.xml is not valid UTF-8", ErrInvalidContainer)
	}
	if err := validateXMLChars(data); err != nil {
		return "", err
	}
	root, err := decodeContainerTree(data, limits)
	if err != nil {
		return "", err
	}
	rootfiles, err := extractRootfiles(root, limits)
	if err != nil {
		return "", err
	}
	if len(rootfiles) == 0 {
		return "", fmt.Errorf("%w: container.xml has no rootfile entries", ErrInvalidContainer)
	}
	for _, rf := range rootfiles {
		if strings.EqualFold(rf.mediaType, opfMediaType) {
			return rf.fullPath, nil
		}
	}
	return "", fmt.Errorf("%w: no rootfile with media-type %q", ErrUnsupportedRootfile, opfMediaType)
}

func extractRootfiles(root *xmlNode, limits Limits) ([]containerRootfile, error) {
	if root.name.Space != containerNamespace || root.name.Local != "container" {
		return nil, fmt.Errorf("%w: container.xml root must be {%s}container", ErrInvalidContainer, containerNamespace)
	}
	if version := strings.TrimSpace(root.attr("", "version")); version != "1.0" {
		return nil, fmt.Errorf("%w: container.xml version must be 1.0, got %q", ErrInvalidContainer, version)
	}
	var rootfilesNode *xmlNode
	for _, child := range root.children {
		if child.name.Space != containerNamespace || child.name.Local != "rootfiles" {
			continue
		}
		if rootfilesNode != nil {
			return nil, fmt.Errorf("%w: duplicate rootfiles element in container.xml", ErrInvalidContainer)
		}
		rootfilesNode = child
	}
	if rootfilesNode == nil {
		return nil, fmt.Errorf("%w: missing rootfiles element in container.xml", ErrInvalidContainer)
	}
	var out []containerRootfile
	for _, child := range rootfilesNode.children {
		if child.name.Space != containerNamespace || child.name.Local != "rootfile" {
			continue
		}
		fullPath := strings.TrimSpace(child.attr("", "full-path"))
		mediaType := strings.TrimSpace(child.attr("", "media-type"))
		if fullPath == "" || mediaType == "" {
			return nil, fmt.Errorf("%w: rootfile requires non-empty full-path and media-type", ErrInvalidContainer)
		}
		if err := validateContainerPath(fullPath, limits.MaxPathBytes, limits.MaxArchivePathDepth); err != nil {
			return nil, fmt.Errorf("%w: invalid rootfile full-path: %w", ErrInvalidContainer, err)
		}
		out = append(out, containerRootfile{fullPath: fullPath, mediaType: mediaType})
	}
	return out, nil
}

type nsEntry struct {
	prefix string
	prev   string
	had    bool
}

type xmlNS struct {
	scope    map[string]string
	bindings []nsEntry
	frames   []int
}

func newXMLNS(maxDepth int) *xmlNS {
	return &xmlNS{
		scope:  map[string]string{"xml": xmlNamespace},
		frames: make([]int, 0, maxDepth),
	}
}

func (ns *xmlNS) push(attrs []xml.Attr) error {
	start := len(ns.bindings)
	var seen map[string]bool
	for _, a := range attrs {
		var prefix string
		switch {
		case a.Name.Space == "xmlns":
			prefix = a.Name.Local
		case a.Name.Space == "" && a.Name.Local == "xmlns":
			prefix = ""
		default:
			continue
		}
		if seen == nil {
			seen = make(map[string]bool)
		} else if seen[prefix] {
			return fmt.Errorf("%w: duplicate namespace declaration", ErrInvalidContainer)
		}
		seen[prefix] = true
		if prefix == "xmlns" || strings.Contains(prefix, ":") || a.Value == xmlnsNamespace ||
			(prefix != "" && a.Value == "") ||
			(prefix == "xml" && a.Value != xmlNamespace) ||
			(prefix != "xml" && a.Value == xmlNamespace) {
			return fmt.Errorf("%w: invalid namespace declaration", ErrInvalidContainer)
		}
		prev, had := ns.scope[prefix]
		ns.bindings = append(ns.bindings, nsEntry{prefix: prefix, prev: prev, had: had})
		ns.scope[prefix] = a.Value
	}
	ns.frames = append(ns.frames, start)
	return nil
}

func (ns *xmlNS) pop() {
	start := ns.frames[len(ns.frames)-1]
	ns.frames = ns.frames[:len(ns.frames)-1]
	for i := len(ns.bindings) - 1; i >= start; i-- {
		b := ns.bindings[i]
		if b.had {
			ns.scope[b.prefix] = b.prev
		} else {
			delete(ns.scope, b.prefix)
		}
	}
	ns.bindings = ns.bindings[:start]
}

func (ns *xmlNS) resolve(raw xml.Name, isAttr bool) (xml.Name, error) {
	if raw.Space == "xmlns" {
		return xml.Name{}, fmt.Errorf("%w: invalid qualified name", ErrInvalidContainer)
	}
	if raw.Space == "" {
		if isAttr {
			return xml.Name{Local: raw.Local}, nil
		}
		return xml.Name{Space: ns.scope[""], Local: raw.Local}, nil
	}
	uri := ns.scope[raw.Space]
	if uri == "" {
		return xml.Name{}, fmt.Errorf("%w: undeclared namespace prefix %q", ErrInvalidContainer, raw.Space)
	}
	return xml.Name{Space: uri, Local: raw.Local}, nil
}

type containerDecoder struct {
	limits     Limits
	ns         *xmlNS
	root       *xmlNode
	stack      []*xmlNode
	rawTags    []xml.Name
	tokens     int
	elements   int
	totalAttrs int
}

func decodeContainerTree(data []byte, limits Limits) (*xmlNode, error) {
	d := xml.NewDecoder(bytes.NewReader(data))
	cd := containerDecoder{limits: limits, ns: newXMLNS(limits.MaxContainerXMLDepth)}
	for {
		start := d.InputOffset()
		tok, err := d.RawToken()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%w: malformed container.xml: %v", ErrInvalidContainer, err)
		}
		cd.tokens++
		if cd.tokens > limits.MaxContainerXMLTokens {
			return nil, fmt.Errorf("%w: container.xml token count exceeds %d", ErrLimitExceeded, limits.MaxContainerXMLTokens)
		}
		if err := cd.handleToken(tok, data[start:d.InputOffset()], start); err != nil {
			return nil, err
		}
	}
	if cd.root == nil || len(cd.stack) != 0 {
		return nil, fmt.Errorf("%w: incomplete container.xml", ErrInvalidContainer)
	}
	return cd.root, nil
}

func (cd *containerDecoder) handleToken(tok xml.Token, raw []byte, start int64) error {
	switch t := tok.(type) {
	case xml.Directive:
		return fmt.Errorf("%w: XML directives are not allowed in container.xml", ErrInvalidContainer)
	case xml.ProcInst:
		return validateContainerProcInst(raw, t, start)
	case xml.StartElement:
		return cd.handleStart(t, raw)
	case xml.EndElement:
		return cd.handleEnd(t.Name)
	case xml.CharData:
		if len(cd.stack) == 0 && len(bytes.Trim(raw, " \t\r\n")) != 0 {
			return fmt.Errorf("%w: content outside root element in container.xml", ErrInvalidContainer)
		}
		if !bytes.HasPrefix(raw, []byte("<![CDATA[")) {
			return validateCharRefs(raw)
		}
	}
	return nil
}

func (cd *containerDecoder) handleStart(t xml.StartElement, raw []byte) error {
	cd.elements++
	if cd.elements > cd.limits.MaxContainerXMLElements {
		return fmt.Errorf("%w: container.xml element count exceeds %d", ErrLimitExceeded, cd.limits.MaxContainerXMLElements)
	}
	if len(t.Attr) > cd.limits.MaxContainerXMLAttributes {
		return fmt.Errorf("%w: container.xml attribute count exceeds %d", ErrLimitExceeded, cd.limits.MaxContainerXMLAttributes)
	}
	cd.totalAttrs += len(t.Attr)
	if cd.totalAttrs > cd.limits.MaxContainerXMLTotalAttributes {
		return fmt.Errorf("%w: container.xml total attribute count exceeds %d", ErrLimitExceeded, cd.limits.MaxContainerXMLTotalAttributes)
	}
	if len(cd.stack) >= cd.limits.MaxContainerXMLDepth {
		return fmt.Errorf("%w: container.xml depth exceeds %d", ErrLimitExceeded, cd.limits.MaxContainerXMLDepth)
	}
	if err := validateStartTag(raw); err != nil {
		return err
	}
	if err := cd.ns.push(t.Attr); err != nil {
		return err
	}
	name, err := cd.ns.resolve(t.Name, false)
	if err != nil {
		return err
	}
	attrs, err := cd.resolveAttrs(t.Attr)
	if err != nil {
		return err
	}
	n := &xmlNode{name: name, attrs: attrs}
	if len(cd.stack) == 0 {
		if cd.root != nil {
			return fmt.Errorf("%w: multiple root elements in container.xml", ErrInvalidContainer)
		}
		cd.root = n
	} else {
		parent := cd.stack[len(cd.stack)-1]
		parent.children = append(parent.children, n)
	}
	cd.stack = append(cd.stack, n)
	cd.rawTags = append(cd.rawTags, t.Name)
	return nil
}

func (cd *containerDecoder) resolveAttrs(rawAttrs []xml.Attr) (map[xml.Name]string, error) {
	attrs := make(map[xml.Name]string, len(rawAttrs))
	for _, a := range rawAttrs {
		if a.Name.Space == "xmlns" || (a.Name.Space == "" && a.Name.Local == "xmlns") {
			continue
		}
		resolved, err := cd.ns.resolve(a.Name, true)
		if err != nil {
			return nil, err
		}
		if _, dup := attrs[resolved]; dup {
			return nil, fmt.Errorf("%w: duplicate attribute %q in container.xml", ErrInvalidContainer, resolved.Local)
		}
		attrs[resolved] = a.Value
	}
	return attrs, nil
}

func (cd *containerDecoder) handleEnd(raw xml.Name) error {
	if len(cd.stack) == 0 {
		return fmt.Errorf("%w: unexpected end tag in container.xml", ErrInvalidContainer)
	}
	expected := cd.rawTags[len(cd.rawTags)-1]
	if raw != expected {
		return fmt.Errorf("%w: mismatched end tag %q in container.xml", ErrInvalidContainer, raw.Local)
	}
	cd.stack = cd.stack[:len(cd.stack)-1]
	cd.rawTags = cd.rawTags[:len(cd.rawTags)-1]
	cd.ns.pop()
	return nil
}

func validateContainerProcInst(raw []byte, t xml.ProcInst, start int64) error {
	if strings.EqualFold(t.Target, "xml") {
		if t.Target != "xml" || start != 0 || !xmlDeclPattern.Match(bytes.TrimSpace(t.Inst)) {
			return fmt.Errorf("%w: invalid XML declaration in container.xml", ErrInvalidContainer)
		}
		return nil
	}
	if !validNCName(t.Target) {
		return fmt.Errorf("%w: invalid processing instruction target in container.xml", ErrInvalidContainer)
	}
	prefixLen := 2 + len(t.Target)
	if len(raw) < prefixLen+2 || !bytes.HasPrefix(raw, []byte("<?")) || !bytes.HasSuffix(raw, []byte("?>")) {
		return fmt.Errorf("%w: invalid processing instruction in container.xml", ErrInvalidContainer)
	}
	rest := raw[prefixLen : len(raw)-2]
	if len(rest) > 0 && !isXMLSpace(rest[0]) {
		return fmt.Errorf("%w: processing instruction missing whitespace in container.xml", ErrInvalidContainer)
	}
	return nil
}

func validateStartTag(tag []byte) error {
	if len(tag) < 3 || tag[0] != '<' {
		return fmt.Errorf("%w: invalid start tag in container.xml", ErrInvalidContainer)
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
			return fmt.Errorf("%w: invalid start tag in container.xml", ErrInvalidContainer)
		}
		if tag[i] == '>' || tag[i] == '/' {
			return nil
		}
		if !hadSpace {
			return fmt.Errorf("%w: missing whitespace between attributes in container.xml", ErrInvalidContainer)
		}
		var err error
		i, err = skipAttr(tag, i)
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: invalid start tag in container.xml", ErrInvalidContainer)
}

func skipAttr(tag []byte, i int) (int, error) {
	start := i
	for i < len(tag) && !isXMLSpace(tag[i]) && tag[i] != '=' && tag[i] != '/' && tag[i] != '>' {
		i++
	}
	if i == start {
		return 0, fmt.Errorf("%w: missing attribute name in container.xml", ErrInvalidContainer)
	}
	for i < len(tag) && isXMLSpace(tag[i]) {
		i++
	}
	if i == len(tag) || tag[i] != '=' {
		return 0, fmt.Errorf("%w: missing equals sign in attribute in container.xml", ErrInvalidContainer)
	}
	i++
	for i < len(tag) && isXMLSpace(tag[i]) {
		i++
	}
	if i == len(tag) || (tag[i] != '\'' && tag[i] != '"') {
		return 0, fmt.Errorf("%w: unquoted attribute value in container.xml", ErrInvalidContainer)
	}
	quote := tag[i]
	i++
	end := bytes.IndexByte(tag[i:], quote)
	if end < 0 {
		return 0, fmt.Errorf("%w: unterminated attribute value in container.xml", ErrInvalidContainer)
	}
	if err := validateCharRefs(tag[i : i+end]); err != nil {
		return 0, err
	}
	return i + end + 1, nil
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

func validateXMLChars(data []byte) error {
	for i := 0; i < len(data); {
		r, size := utf8.DecodeRune(data[i:])
		if (r == utf8.RuneError && size == 1) || !validXMLChar(r) {
			return fmt.Errorf("%w: illegal XML character %U in container.xml", ErrInvalidContainer, r)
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
			return fmt.Errorf("%w: invalid character reference in container.xml", ErrInvalidContainer)
		}
		var r rune
		for _, c := range b[start:j] {
			d, ok := hexOrDecDigit(c, base)
			if !ok {
				return fmt.Errorf("%w: invalid character reference digit in container.xml", ErrInvalidContainer)
			}
			r = r*rune(base) + d
			if r > 0x10FFFF {
				return fmt.Errorf("%w: character reference out of range in container.xml", ErrInvalidContainer)
			}
		}
		if !validXMLChar(r) {
			return fmt.Errorf("%w: illegal character reference %U in container.xml", ErrInvalidContainer, r)
		}
		i = j
	}
	return nil
}

func hexOrDecDigit(c byte, base int) (rune, bool) {
	if c >= '0' && c <= '9' {
		return rune(c - '0'), true
	}
	if base == 16 {
		if v, ok := hexValue(c); ok {
			return rune(v), true
		}
	}
	return 0, false
}

// buildPackage resolves and validates all manifest items, fallback chains,
// media overlays, spine toc, and spine itemrefs against idx.
func buildPackage(opfPath string, parsed opf.Package, idx *memberIndex, limits Limits) (Package, map[string]int, error) {
	manifest := make([]ManifestItem, 0, len(parsed.Manifest))
	manifestByID := make(map[string]int, len(parsed.Manifest))
	for i, item := range parsed.Manifest {
		resolved, err := idx.resolve(opfPath, item.Href)
		if err != nil {
			return Package{}, nil, fmt.Errorf("manifest item %q (%s): %w", item.ID, item.Href, err)
		}
		manifestByID[item.ID] = i
		manifest = append(manifest, ManifestItem{
			ID:           item.ID,
			Href:         item.Href,
			MediaType:    item.MediaType,
			Properties:   append([]string(nil), item.Properties...),
			Fallback:     item.Fallback,
			MediaOverlay: item.MediaOverlay,
			Path:         resolved.Path,
			Fragment:     resolved.Fragment,
			EntryIndex:   resolved.EntryIndex,
		})
	}
	if err := validateManifestLinks(manifest, manifestByID, limits.MaxFallbackDepth); err != nil {
		return Package{}, nil, err
	}
	spine, err := buildSpine(parsed.Spine, manifest, manifestByID)
	if err != nil {
		return Package{}, nil, err
	}
	pkg := Package{
		OPFPath:          opfPath,
		Version:          parsed.Version,
		UniqueIdentifier: parsed.UniqueIdentifier,
		Dir:              parsed.Dir,
		Lang:             parsed.Lang,
		Metadata:         cloneMetadata(parsed.Metadata),
		Manifest:         manifest,
		Spine:            spine,
	}
	return pkg, manifestByID, nil
}

func validateManifestLinks(manifest []ManifestItem, byID map[string]int, maxFallbackDepth int) error {
	for _, item := range manifest {
		if item.MediaOverlay != "" {
			if _, ok := byID[item.MediaOverlay]; !ok {
				return fmt.Errorf("%w: manifest item %q references missing media-overlay %q", ErrInvalidPackage, item.ID, item.MediaOverlay)
			}
		}
		if item.Fallback == "" {
			continue
		}
		visited := map[string]bool{item.ID: true}
		cur := item.Fallback
		for step := 1; ; step++ {
			if step > maxFallbackDepth {
				return fmt.Errorf("%w: fallback chain from %q exceeds depth %d", ErrLimitExceeded, item.ID, maxFallbackDepth)
			}
			if visited[cur] {
				return fmt.Errorf("%w: fallback cycle involving %q", ErrInvalidPackage, cur)
			}
			idx, ok := byID[cur]
			if !ok {
				return fmt.Errorf("%w: manifest item %q references missing fallback %q", ErrInvalidPackage, item.ID, cur)
			}
			visited[cur] = true
			next := manifest[idx].Fallback
			if next == "" {
				break
			}
			cur = next
		}
	}
	return nil
}

func buildSpine(parsed opf.Spine, manifest []ManifestItem, byID map[string]int) (Spine, error) {
	if len(parsed.Items) == 0 {
		return Spine{}, fmt.Errorf("%w: spine contains no itemref entries", ErrInvalidPackage)
	}
	if parsed.Toc != "" {
		if _, ok := byID[parsed.Toc]; !ok {
			return Spine{}, fmt.Errorf("%w: spine toc references missing manifest item %q", ErrInvalidPackage, parsed.Toc)
		}
	}
	items := make([]SpineItem, 0, len(parsed.Items))
	for _, ref := range parsed.Items {
		miIdx, ok := byID[ref.IDRef]
		if !ok {
			return Spine{}, fmt.Errorf("%w: spine itemref references missing manifest item %q", ErrInvalidPackage, ref.IDRef)
		}
		mi := manifest[miIdx]
		items = append(items, SpineItem{
			ID:         ref.ID,
			IDRef:      ref.IDRef,
			Linear:     ref.Linear,
			Properties: append([]string(nil), ref.Properties...),
			MediaType:  mi.MediaType,
			Href:       mi.Href,
			Path:       mi.Path,
			Fragment:   mi.Fragment,
			EntryIndex: mi.EntryIndex,
		})
	}
	return Spine{
		ID:                       parsed.ID,
		Toc:                      parsed.Toc,
		PageProgressionDirection: parsed.PageProgressionDirection,
		Items:                    items,
	}, nil
}

func wrapOPFError(err error) error {
	switch {
	case errors.Is(err, opf.ErrTooLarge), errors.Is(err, opf.ErrMaxDepth), errors.Is(err, opf.ErrMaxWork):
		return fmt.Errorf("%w: %w", ErrLimitExceeded, err)
	default:
		return fmt.Errorf("%w: %w", ErrInvalidPackage, err)
	}
}

func clonePackage(p Package) Package {
	p.Metadata = cloneMetadata(p.Metadata)
	p.Manifest = cloneManifest(p.Manifest)
	p.Spine = cloneSpine(p.Spine)
	return p
}

func cloneManifest(in []ManifestItem) []ManifestItem {
	if in == nil {
		return nil
	}
	out := make([]ManifestItem, len(in))
	for i, item := range in {
		item.Properties = append([]string(nil), item.Properties...)
		out[i] = item
	}
	return out
}

func cloneSpine(in Spine) Spine {
	if in.Items == nil {
		return in
	}
	out := make([]SpineItem, len(in.Items))
	for i, item := range in.Items {
		item.Properties = append([]string(nil), item.Properties...)
		out[i] = item
	}
	in.Items = out
	return in
}

func cloneMetadata(md opf.Metadata) opf.Metadata {
	md.Titles = append([]opf.Title(nil), md.Titles...)
	md.Identifiers = append([]opf.Identifier(nil), md.Identifiers...)
	md.Languages = append([]string(nil), md.Languages...)
	md.Descriptions = append([]string(nil), md.Descriptions...)
	md.Publishers = append([]string(nil), md.Publishers...)
	md.Dates = append([]opf.Date(nil), md.Dates...)
	md.Subjects = append([]string(nil), md.Subjects...)
	if md.Credits != nil {
		credits := make([]opf.Credit, len(md.Credits))
		for i, c := range md.Credits {
			c.Roles = append([]opf.Role(nil), c.Roles...)
			credits[i] = c
		}
		md.Credits = credits
	}
	if md.Collections != nil {
		colls := make([]opf.Collection, len(md.Collections))
		for i, c := range md.Collections {
			c.Position = cloneFloatPtr(c.Position)
			colls[i] = c
		}
		md.Collections = colls
	}
	md.Meta = append([]opf.MetaItem(nil), md.Meta...)
	md.Calibre.SeriesIndex = cloneFloatPtr(md.Calibre.SeriesIndex)
	md.Calibre.Rating = cloneFloatPtr(md.Calibre.Rating)
	if md.Calibre.CustomMeta != nil {
		cp := make(map[string]string, len(md.Calibre.CustomMeta))
		for k, v := range md.Calibre.CustomMeta {
			cp[k] = v
		}
		md.Calibre.CustomMeta = cp
	}
	return md
}

func cloneFloatPtr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
