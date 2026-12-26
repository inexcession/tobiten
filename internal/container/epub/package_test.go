package epub

import (
	"errors"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/metadata/opf"
)

func TestParseContainerXML_SelectsFirstSupportedRootfile(t *testing.T) {
	xmlData := `<?xml version="1.0" encoding="UTF-8"?>
<c:container version="1.0" xmlns:c="urn:oasis:names:tc:opendocument:xmlns:container">
  <c:rootfiles>
    <c:rootfile full-path="other/doc.xml" media-type="application/x-other"/>
    <c:rootfile full-path="OPS/first.opf" media-type="APPLICATION/OEBPS-PACKAGE+XML"/>
    <c:rootfile full-path="OPS/second.opf" media-type="application/oebps-package+xml"/>
  </c:rootfiles>
</c:container>`
	got, err := parseContainerXML([]byte(xmlData), DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if got != "OPS/first.opf" {
		t.Fatalf("selected rootfile = %q, want %q", got, "OPS/first.opf")
	}
}

func TestParseContainerXML_RejectsMalformedAndUnsupported(t *testing.T) {
	cases := []struct {
		name string
		xml  string
		want error
	}{
		{
			name: "dtd",
			xml:  `<!DOCTYPE container [<!ENTITY x "y">]><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "wrong namespace",
			xml:  `<container version="1.0" xmlns="http://example.com/wrong"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "wrong version",
			xml:  `<container version="2.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "missing rootfiles",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "duplicate rootfiles",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles/><rootfiles/></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "empty rootfiles",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles/></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "only unsupported rootfile",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.xml" media-type="application/x-unknown"/></rootfiles></container>`,
			want: ErrUnsupportedRootfile,
		},
		{
			name: "missing full-path",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "escaping full-path",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="../evil.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "multiple roots",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container><extra/>`,
			want: ErrInvalidContainer,
		},
		{
			name: "duplicate attribute",
			xml:  `<container version="1.0" version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "bad utf8",
			xml:  "<container>\xff</container>",
			want: ErrInvalidContainer,
		},
		{
			name: "trailing garbage",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>junk`,
			want: ErrInvalidContainer,
		},
		{
			name: "illegal char ref",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a&#0;.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseContainerXML([]byte(tc.xml), DefaultLimits()); !errors.Is(err, tc.want) {
				t.Fatalf("parseContainerXML(%s) error = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestParseContainerXML_BoundsExactAndOneOver(t *testing.T) {
	doc := `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`

	// Bytes: exact vs one-over.
	l := DefaultLimits()
	l.MaxContainerXMLBytes = int64(len(doc))
	if _, err := parseContainerXML([]byte(doc), l); err != nil {
		t.Fatalf("exact MaxContainerXMLBytes failed: %v", err)
	}
	l.MaxContainerXMLBytes = int64(len(doc)) - 1
	if _, err := parseContainerXML([]byte(doc), l); !errors.Is(err, ErrLimitExceeded) || !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("one-over MaxContainerXMLBytes error = %v, want ErrLimitExceeded", err)
	}

	// Depth: doc has depth 3 (container -> rootfiles -> rootfile).
	l = DefaultLimits()
	l.MaxContainerXMLDepth = 3
	if _, err := parseContainerXML([]byte(doc), l); err != nil {
		t.Fatalf("exact MaxContainerXMLDepth failed: %v", err)
	}
	l.MaxContainerXMLDepth = 2
	if _, err := parseContainerXML([]byte(doc), l); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over MaxContainerXMLDepth error = %v, want ErrLimitExceeded", err)
	}

	// Elements: exact 3 vs 2.
	l = DefaultLimits()
	l.MaxContainerXMLElements = 3
	if _, err := parseContainerXML([]byte(doc), l); err != nil {
		t.Fatalf("exact MaxContainerXMLElements failed: %v", err)
	}
	l.MaxContainerXMLElements = 2
	if _, err := parseContainerXML([]byte(doc), l); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over MaxContainerXMLElements error = %v, want ErrLimitExceeded", err)
	}

	// Attributes per element: container has 2 (version, xmlns) and rootfile has 2 (full-path, media-type).
	l = DefaultLimits()
	l.MaxContainerXMLAttributes = 2
	if _, err := parseContainerXML([]byte(doc), l); err != nil {
		t.Fatalf("exact MaxContainerXMLAttributes failed: %v", err)
	}
	l.MaxContainerXMLAttributes = 1
	if _, err := parseContainerXML([]byte(doc), l); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over MaxContainerXMLAttributes error = %v, want ErrLimitExceeded", err)
	}

	// Total attributes: 4 total.
	l = DefaultLimits()
	l.MaxContainerXMLTotalAttributes = 4
	if _, err := parseContainerXML([]byte(doc), l); err != nil {
		t.Fatalf("exact MaxContainerXMLTotalAttributes failed: %v", err)
	}
	l.MaxContainerXMLTotalAttributes = 3
	if _, err := parseContainerXML([]byte(doc), l); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over MaxContainerXMLTotalAttributes error = %v, want ErrLimitExceeded", err)
	}

	// Tokens: 3 start + 3 end = 6 tokens.
	l = DefaultLimits()
	l.MaxContainerXMLTokens = 6
	if _, err := parseContainerXML([]byte(doc), l); err != nil {
		t.Fatalf("exact MaxContainerXMLTokens failed: %v", err)
	}
	l.MaxContainerXMLTokens = 5
	if _, err := parseContainerXML([]byte(doc), l); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over MaxContainerXMLTokens error = %v, want ErrLimitExceeded", err)
	}

	// Deeply nested extra elements fail depth bound.
	deep := `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">` +
		strings.Repeat("<x>", 20) + strings.Repeat("</x>", 20) +
		`<rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`
	if _, err := parseContainerXML([]byte(deep), DefaultLimits()); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("deep container.xml error = %v, want ErrLimitExceeded", err)
	}
}

func TestBuildPackage_ValidationAndFallbackDepth(t *testing.T) {
	entries := []container.Entry{
		{Index: 0, NameBytes: []byte("OEBPS/a.xhtml"), Name: "OEBPS/a.xhtml"},
		{Index: 1, NameBytes: []byte("OEBPS/b.xhtml"), Name: "OEBPS/b.xhtml"},
		{Index: 2, NameBytes: []byte("OEBPS/c.xhtml"), Name: "OEBPS/c.xhtml"},
		{Index: 3, NameBytes: []byte("OEBPS/pkg.opf"), Name: "OEBPS/pkg.opf"},
	}
	idx, err := buildMemberIndex(entries, DefaultMaxPathBytes, DefaultMaxArchivePathDepth)
	if err != nil {
		t.Fatal(err)
	}

	// Valid fallback chain a -> b -> c (depth 2).
	parsed := opf.Package{
		Version: "3.0",
		Manifest: []opf.ManifestItem{
			{ID: "a", Href: "a.xhtml", MediaType: "application/xhtml+xml", Fallback: "b"},
			{ID: "b", Href: "b.xhtml", MediaType: "application/xhtml+xml", Fallback: "c"},
			{ID: "c", Href: "c.xhtml", MediaType: "application/xhtml+xml"},
		},
		Spine: opf.Spine{Items: []opf.SpineItem{{IDRef: "a", Linear: true}}},
	}
	l := DefaultLimits()
	l.MaxFallbackDepth = 2
	if _, _, err := buildPackage("OEBPS/pkg.opf", parsed, idx, l); err != nil {
		t.Fatalf("exact MaxFallbackDepth failed: %v", err)
	}
	l.MaxFallbackDepth = 1
	if _, _, err := buildPackage("OEBPS/pkg.opf", parsed, idx, l); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over MaxFallbackDepth error = %v, want ErrLimitExceeded", err)
	}

	// Fallback cycle rejected.
	cycle := opf.Package{
		Manifest: []opf.ManifestItem{
			{ID: "a", Href: "a.xhtml", MediaType: "application/xhtml+xml", Fallback: "b"},
			{ID: "b", Href: "b.xhtml", MediaType: "application/xhtml+xml", Fallback: "a"},
		},
		Spine: opf.Spine{Items: []opf.SpineItem{{IDRef: "a", Linear: true}}},
	}
	if _, _, err := buildPackage("OEBPS/pkg.opf", cycle, idx, DefaultLimits()); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("fallback cycle error = %v, want ErrInvalidPackage", err)
	}

	// Missing spine target rejected.
	missingSpine := opf.Package{
		Manifest: []opf.ManifestItem{{ID: "a", Href: "a.xhtml", MediaType: "application/xhtml+xml"}},
		Spine:    opf.Spine{Items: []opf.SpineItem{{IDRef: "missing", Linear: true}}},
	}
	if _, _, err := buildPackage("OEBPS/pkg.opf", missingSpine, idx, DefaultLimits()); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("missing spine target error = %v, want ErrInvalidPackage", err)
	}

	// Missing toc target rejected.
	missingToc := opf.Package{
		Manifest: []opf.ManifestItem{{ID: "a", Href: "a.xhtml", MediaType: "application/xhtml+xml"}},
		Spine:    opf.Spine{Toc: "nope", Items: []opf.SpineItem{{IDRef: "a", Linear: true}}},
	}
	if _, _, err := buildPackage("OEBPS/pkg.opf", missingToc, idx, DefaultLimits()); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("missing toc error = %v, want ErrInvalidPackage", err)
	}

	// Missing media-overlay rejected.
	missingOverlay := opf.Package{
		Manifest: []opf.ManifestItem{{ID: "a", Href: "a.xhtml", MediaType: "application/xhtml+xml", MediaOverlay: "mo"}},
		Spine:    opf.Spine{Items: []opf.SpineItem{{IDRef: "a", Linear: true}}},
	}
	if _, _, err := buildPackage("OEBPS/pkg.opf", missingOverlay, idx, DefaultLimits()); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("missing media-overlay error = %v, want ErrInvalidPackage", err)
	}

	// Empty spine rejected.
	emptySpine := opf.Package{
		Manifest: []opf.ManifestItem{{ID: "a", Href: "a.xhtml", MediaType: "application/xhtml+xml"}},
	}
	if _, _, err := buildPackage("OEBPS/pkg.opf", emptySpine, idx, DefaultLimits()); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("empty spine error = %v, want ErrInvalidPackage", err)
	}
}
