package opf

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestParseEPUB3Fixture(t *testing.T) {
	f, err := os.Open("testdata/epub3.opf")
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	defer func() { _ = f.Close() }()

	pkg, err := Parse(f)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if pkg.Version != "3.0" || pkg.UniqueIdentifier != "pub-id" || pkg.Dir != "rtl" || pkg.Lang != "ja" {
		t.Fatalf("unexpected package header: %+v", pkg)
	}

	if len(pkg.Metadata.Titles) != 2 {
		t.Fatalf("got %d titles, want 2", len(pkg.Metadata.Titles))
	}
	if pkg.Metadata.Titles[0].Value != "星屑の記録" || pkg.Metadata.Titles[0].Type != "main" {
		t.Fatalf("unexpected primary title: %+v", pkg.Metadata.Titles[0])
	}
	if pkg.Metadata.Titles[1].Value != "第1巻" || pkg.Metadata.Titles[1].Type != "subtitle" {
		t.Fatalf("unexpected subtitle: %+v", pkg.Metadata.Titles[1])
	}

	if len(pkg.Metadata.Identifiers) != 2 {
		t.Fatalf("got %d identifiers, want 2", len(pkg.Metadata.Identifiers))
	}
	pubID := pkg.Metadata.Identifiers[0]
	if pubID.ID != "pub-id" || pubID.Value != "978-4-0000-0001-9" || pubID.Scheme != "15" || pubID.SchemeSource != "onix:codelist5" || !pubID.IsPrimary {
		t.Fatalf("unexpected primary identifier: %+v", pubID)
	}
	if pkg.Metadata.Identifiers[1].IsPrimary || !strings.HasPrefix(pkg.Metadata.Identifiers[1].Value, "urn:uuid:") {
		t.Fatalf("unexpected secondary identifier: %+v", pkg.Metadata.Identifiers[1])
	}

	if len(pkg.Metadata.Descriptions) != 1 || pkg.Metadata.Descriptions[0] != "Volume one summary with café & naïve details." {
		t.Fatalf("unexpected descriptions: %+v", pkg.Metadata.Descriptions)
	}
	if len(pkg.Metadata.Publishers) != 1 || pkg.Metadata.Publishers[0] != "北風出版" {
		t.Fatalf("unexpected publishers: %+v", pkg.Metadata.Publishers)
	}
	if len(pkg.Metadata.Subjects) != 2 || pkg.Metadata.Subjects[0] != "SF" || pkg.Metadata.Subjects[1] != "ミステリー" {
		t.Fatalf("unexpected subjects: %+v", pkg.Metadata.Subjects)
	}

	if len(pkg.Metadata.Credits) != 2 {
		t.Fatalf("got %d credits, want 2", len(pkg.Metadata.Credits))
	}
	c1 := pkg.Metadata.Credits[0]
	if c1.Name != "佐藤 花子" || c1.Kind != "creator" || c1.FileAs != "Sato, Hanako" || len(c1.Roles) != 2 || c1.Roles[0].Code != "aut" || c1.Roles[1].Code != "ill" || c1.Roles[0].Scheme != "marc:relators" {
		t.Fatalf("unexpected first credit: %+v", c1)
	}
	c2 := pkg.Metadata.Credits[1]
	if c2.Name != "José García" || c2.Kind != "contributor" || len(c2.Roles) != 1 || c2.Roles[0].Code != "trl" {
		t.Fatalf("unexpected second credit: %+v", c2)
	}

	if len(pkg.Metadata.Collections) != 2 {
		t.Fatalf("got %d collections, want 2", len(pkg.Metadata.Collections))
	}
	col1 := pkg.Metadata.Collections[0]
	if col1.Name != "星屑サーガ" || col1.Type != "series" || col1.Source != "opf" || col1.Position == nil || *col1.Position != 1.5 || col1.RawPosition != "1.5" {
		t.Fatalf("unexpected first collection: %+v", col1)
	}
	col2 := pkg.Metadata.Collections[1]
	if col2.Name != "銀河選集" || col2.Type != "set" || col2.Source != "opf" || col2.Position == nil || *col2.Position != 4 || col2.RawPosition != "4" {
		t.Fatalf("unexpected second collection: %+v", col2)
	}

	if len(pkg.Manifest) != 4 {
		t.Fatalf("got %d manifest items, want 4", len(pkg.Manifest))
	}
	if pkg.Manifest[0].ID != "nav" || pkg.Manifest[0].Href != "nav.xhtml" || pkg.Manifest[0].MediaType != "application/xhtml+xml" || len(pkg.Manifest[0].Properties) != 1 || pkg.Manifest[0].Properties[0] != "nav" {
		t.Fatalf("unexpected manifest[0]: %+v", pkg.Manifest[0])
	}
	if pkg.Manifest[2].Fallback != "ch1" || pkg.Manifest[2].MediaOverlay != "mo2" {
		t.Fatalf("unexpected manifest[2]: %+v", pkg.Manifest[2])
	}

	if pkg.Spine.PageProgressionDirection != "rtl" || pkg.Spine.Toc != "nav" || len(pkg.Spine.Items) != 2 {
		t.Fatalf("unexpected spine: %+v", pkg.Spine)
	}
	if pkg.Spine.Items[0].IDRef != "ch1" || !pkg.Spine.Items[0].Linear {
		t.Fatalf("unexpected spine item[0]: %+v", pkg.Spine.Items[0])
	}
	if pkg.Spine.Items[1].IDRef != "ch2" || pkg.Spine.Items[1].Linear || len(pkg.Spine.Items[1].Properties) != 1 || pkg.Spine.Items[1].Properties[0] != "page-spread-left" {
		t.Fatalf("unexpected spine item[1]: %+v", pkg.Spine.Items[1])
	}
}

func TestParseCalibreFixture(t *testing.T) {
	f, err := os.Open("testdata/calibre.opf")
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	defer func() { _ = f.Close() }()

	pkg, err := Parse(f)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if pkg.Version != "2.0" || pkg.UniqueIdentifier != "uuid_id" {
		t.Fatalf("unexpected calibre header: %+v", pkg)
	}
	if len(pkg.Metadata.Identifiers) != 3 {
		t.Fatalf("got %d identifiers, want 3", len(pkg.Metadata.Identifiers))
	}
	if pkg.Metadata.Identifiers[1].Scheme != "uuid" || !pkg.Metadata.Identifiers[1].IsPrimary {
		t.Fatalf("unexpected primary identifier: %+v", pkg.Metadata.Identifiers[1])
	}
	if pkg.Metadata.Identifiers[2].Scheme != "ISBN" || pkg.Metadata.Identifiers[2].Value != "9781234567897" {
		t.Fatalf("unexpected ISBN identifier: %+v", pkg.Metadata.Identifiers[2])
	}

	cal := pkg.Metadata.Calibre
	if cal.Series != "Überwald" || cal.SeriesIndex == nil || *cal.SeriesIndex != 2 || cal.RawSeriesIndex != "2" {
		t.Fatalf("unexpected calibre series: %+v", cal)
	}
	if cal.TitleSort != "Überwald Chronicles: Book Two" || cal.PublicationType != "book" {
		t.Fatalf("unexpected calibre fields: %+v", cal)
	}
	if cal.Rating == nil || *cal.Rating != 8.5 {
		t.Fatalf("unexpected calibre rating: %+v", cal)
	}
	if cal.CustomMeta["calibre:user_metadata:#shelf"] != "favourites" {
		t.Fatalf("unexpected calibre custom meta: %+v", cal.CustomMeta)
	}
	if len(pkg.Metadata.Collections) != 1 || pkg.Metadata.Collections[0].Source != "calibre" || pkg.Metadata.Collections[0].Name != "Überwald" || pkg.Metadata.Collections[0].Position == nil || *pkg.Metadata.Collections[0].Position != 2 {
		t.Fatalf("unexpected calibre collections: %+v", pkg.Metadata.Collections)
	}
	if len(pkg.Metadata.Dates) != 1 || pkg.Metadata.Dates[0].Event != "publication" || pkg.Metadata.Dates[0].Value != "2025-11-03" {
		t.Fatalf("unexpected dates: %+v", pkg.Metadata.Dates)
	}
}

func TestRefinementsOutOfOrderAndNonFinitePositions(t *testing.T) {
	doc := `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta refines="#c1" property="group-position">NaN</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="belongs-to-collection" id="parent">Outer</meta>
    <meta property="belongs-to-collection" id="c1">Inner</meta>
    <meta refines="#c2" property="group-position">Inf</meta>
    <meta property="belongs-to-collection" id="c2">Second</meta>
  </metadata>
</package>`
	pkg, err := Parse(strings.NewReader(doc))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if len(pkg.Metadata.Collections) != 2 {
		t.Fatalf("got %d collections, want 2", len(pkg.Metadata.Collections))
	}
	c1 := pkg.Metadata.Collections[0]
	if c1.Name != "Inner" || c1.Type != "series" || c1.Position != nil || c1.RawPosition != "NaN" || c1.ParentID != "parent" {
		t.Fatalf("unexpected c1: %+v", c1)
	}
	c2 := pkg.Metadata.Collections[1]
	if c2.Name != "Second" || c2.Position != nil || c2.RawPosition != "Inf" {
		t.Fatalf("unexpected c2: %+v", c2)
	}
}

func TestLimitsExactAndOneOver(t *testing.T) {
	t.Run("bytes", func(t *testing.T) {
		base := `<package xmlns="http://www.idpf.org/2007/opf"/>`
		exact := append([]byte(base), bytes.Repeat([]byte(" "), MaxBytes-len(base))...)
		if len(exact) != MaxBytes {
			t.Fatalf("setup len=%d want %d", len(exact), MaxBytes)
		}
		if _, err := Parse(bytes.NewReader(exact)); err != nil {
			t.Fatalf("exact MaxBytes rejected: %v", err)
		}
		over := append(append([]byte(nil), exact...), ' ')
		if _, err := Parse(bytes.NewReader(over)); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("MaxBytes+1 got err=%v want ErrTooLarge", err)
		}
	})

	t.Run("depth", func(t *testing.T) {
		makeDepth := func(depth int) string {
			var b strings.Builder
			b.WriteString(`<package xmlns="http://www.idpf.org/2007/opf">`)
			for range depth - 1 {
				b.WriteString(`<x>`)
			}
			for range depth - 1 {
				b.WriteString(`</x>`)
			}
			b.WriteString(`</package>`)
			return b.String()
		}
		if _, err := Parse(strings.NewReader(makeDepth(MaxDepth))); err != nil {
			t.Fatalf("exact MaxDepth rejected: %v", err)
		}
		if _, err := Parse(strings.NewReader(makeDepth(MaxDepth + 1))); !errors.Is(err, ErrMaxDepth) {
			t.Fatalf("MaxDepth+1 got err=%v want ErrMaxDepth", err)
		}
	})

	t.Run("elements", func(t *testing.T) {
		makeElements := func(total int) string {
			var b strings.Builder
			b.WriteString(`<package xmlns="http://www.idpf.org/2007/opf">`)
			b.WriteString(strings.Repeat(`<x/>`, total-1))
			b.WriteString(`</package>`)
			return b.String()
		}
		if _, err := Parse(strings.NewReader(makeElements(MaxElements))); err != nil {
			t.Fatalf("exact MaxElements rejected: %v", err)
		}
		if _, err := Parse(strings.NewReader(makeElements(MaxElements + 1))); !errors.Is(err, ErrMaxWork) {
			t.Fatalf("MaxElements+1 got err=%v want ErrMaxWork", err)
		}
	})

	t.Run("attributes_per_element", func(t *testing.T) {
		makeAttrs := func(n int) string {
			var b strings.Builder
			b.WriteString(`<package xmlns="http://www.idpf.org/2007/opf"`)
			for i := range n - 1 {
				fmt.Fprintf(&b, ` a%d=""`, i)
			}
			b.WriteString(`/>`)
			return b.String()
		}
		if _, err := Parse(strings.NewReader(makeAttrs(MaxAttributes))); err != nil {
			t.Fatalf("exact MaxAttributes rejected: %v", err)
		}
		if _, err := Parse(strings.NewReader(makeAttrs(MaxAttributes + 1))); !errors.Is(err, ErrMaxWork) {
			t.Fatalf("MaxAttributes+1 got err=%v want ErrMaxWork", err)
		}
	})

	t.Run("total_attributes", func(t *testing.T) {
		makeTotalAttrs := func(total int) string {
			var b strings.Builder
			b.WriteString(`<package xmlns="http://www.idpf.org/2007/opf">`)
			rem := total - 1 // xmlns on package counts as 1
			const perElem = 250
			var chunk strings.Builder
			chunk.WriteString(`<x`)
			for i := range perElem {
				fmt.Fprintf(&chunk, ` a%d=""`, i)
			}
			chunk.WriteString(`/>`)
			full := chunk.String()
			for rem >= perElem {
				b.WriteString(full)
				rem -= perElem
			}
			if rem > 0 {
				b.WriteString(`<x`)
				for i := range rem {
					fmt.Fprintf(&b, ` a%d=""`, i)
				}
				b.WriteString(`/>`)
			}
			b.WriteString(`</package>`)
			return b.String()
		}
		if _, err := Parse(strings.NewReader(makeTotalAttrs(MaxTotalAttributes))); err != nil {
			t.Fatalf("exact MaxTotalAttributes rejected: %v", err)
		}
		if _, err := Parse(strings.NewReader(makeTotalAttrs(MaxTotalAttributes + 1))); !errors.Is(err, ErrMaxWork) {
			t.Fatalf("MaxTotalAttributes+1 got err=%v want ErrMaxWork", err)
		}
	})

	t.Run("tokens", func(t *testing.T) {
		makeTokens := func(total int) string {
			var b strings.Builder
			b.WriteString(`<package xmlns="http://www.idpf.org/2007/opf">`)
			// package start + end = 2 tokens; each comment is 1 token.
			b.WriteString(strings.Repeat(`<!---->`, total-2))
			b.WriteString(`</package>`)
			return b.String()
		}
		if _, err := Parse(strings.NewReader(makeTokens(MaxTokens))); err != nil {
			t.Fatalf("exact MaxTokens rejected: %v", err)
		}
		if _, err := Parse(strings.NewReader(makeTokens(MaxTokens + 1))); !errors.Is(err, ErrMaxWork) {
			t.Fatalf("MaxTokens+1 got err=%v want ErrMaxWork", err)
		}
	})
}

func TestRejectMalformedAndUnsafeDocuments(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want error
	}{
		{
			name: "doctype_external_entity",
			data: []byte(`<!DOCTYPE package [<!ENTITY ext SYSTEM "http://127.0.0.1:1/never">]><package xmlns="http://www.idpf.org/2007/opf"><metadata/></package>`),
			want: ErrUnsupportedDirective,
		},
		{
			name: "doctype_billion_laughs",
			data: []byte(`<!DOCTYPE package [<!ENTITY a "lol"><!ENTITY b "&a;&a;">]><package xmlns="http://www.idpf.org/2007/opf"/>`),
			want: ErrUnsupportedDirective,
		},
		{
			name: "trailing_second_root",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"/><package xmlns="http://www.idpf.org/2007/opf"/>`),
			want: ErrMalformedXML,
		},
		{
			name: "trailing_text",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"/>trailing`),
			want: ErrMalformedXML,
		},
		{
			name: "cdata_outside_root",
			data: []byte(`<![CDATA[x]]><package xmlns="http://www.idpf.org/2007/opf"/>`),
			want: ErrMalformedXML,
		},
		{
			name: "misplaced_xml_decl",
			data: []byte(` <?xml version="1.0" encoding="UTF-8"?><package xmlns="http://www.idpf.org/2007/opf"/>`),
			want: ErrMalformedXML,
		},
		{
			name: "non_utf8_xml_decl",
			data: []byte(`<?xml version="1.0" encoding="ISO-8859-1"?><package xmlns="http://www.idpf.org/2007/opf"/>`),
			want: ErrMalformedXML,
		},
		{
			name: "invalid_utf8",
			data: []byte{0x3c, 0x70, 0xff, 0x3e},
			want: ErrMalformedXML,
		},
		{
			name: "illegal_char_ref",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf">&#0;</package>`),
			want: ErrMalformedXML,
		},
		{
			name: "missing_attr_whitespace",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"version="3.0"/>`),
			want: ErrMalformedXML,
		},
		{
			name: "duplicate_attr_namespace_alias",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf" xmlns:a="http://ex" xmlns:b="http://ex" a:x="1" b:x="2"/>`),
			want: ErrMalformedXML,
		},
		{
			name: "undeclared_prefix",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"><dc:title>X</dc:title></package>`),
			want: ErrMalformedXML,
		},
		{
			name: "wrong_root",
			data: []byte(`<ComicInfo/>`),
			want: ErrInvalidPackage,
		},
		{
			name: "wrong_root_namespace",
			data: []byte(`<package xmlns="http://example.com/other"/>`),
			want: ErrInvalidPackage,
		},
		{
			name: "duplicate_manifest_id",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"><manifest><item id="a" href="a.xhtml" media-type="application/xhtml+xml"/><item id="a" href="b.xhtml" media-type="application/xhtml+xml"/></manifest></package>`),
			want: ErrInvalidPackage,
		},
		{
			name: "manifest_missing_media_type",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"><manifest><item id="a" href="a.xhtml"/></manifest></package>`),
			want: ErrInvalidPackage,
		},
		{
			name: "spine_missing_idref",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"><spine><itemref/></spine></package>`),
			want: ErrInvalidPackage,
		},
		{
			name: "duplicate_manifest",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"><manifest/><manifest/></package>`),
			want: ErrInvalidPackage,
		},
		{
			name: "duplicate_spine",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf"><spine/><spine/></package>`),
			want: ErrInvalidPackage,
		},
		{
			name: "duplicate_metadata",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf" version="3.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:creator id="x">Ada</dc:creator><meta refines="#x" property="role">aut</meta><meta name="calibre:series" content="A"/></metadata><metadata/></package>`),
			want: ErrInvalidPackage,
		},
		{
			name: "unclosed_tag",
			data: []byte(`<package xmlns="http://www.idpf.org/2007/opf">`),
			want: ErrMalformedXML,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pkg, err := Parse(bytes.NewReader(tc.data))
			if !errors.Is(err, tc.want) {
				t.Fatalf("Parse got err=%v, want %v", err, tc.want)
			}
			if pkg.Version != "" || len(pkg.Metadata.Credits) != 0 || len(pkg.Metadata.Collections) != 0 || len(pkg.Manifest) != 0 || len(pkg.Spine.Items) != 0 {
				t.Fatalf("expected zero package on error, got %+v", pkg)
			}
		})
	}
}

func TestMixedCollectionSourceOrder(t *testing.T) {
	tests := []struct {
		name string
		doc  string
		want []struct {
			name   string
			source string
			pos    float64
		}
	}{
		{
			name: "calibre_then_opf",
			doc: `<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta name="calibre:series" content="First"/>
    <meta name="calibre:series_index" content="2"/>
    <meta id="c1" property="belongs-to-collection">Second</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">3</meta>
  </metadata>
</package>`,
			want: []struct {
				name   string
				source string
				pos    float64
			}{
				{name: "First", source: "calibre", pos: 2},
				{name: "Second", source: "opf", pos: 3},
			},
		},
		{
			name: "calibre_index_after_opf",
			doc: `<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta name="calibre:series" content="First"/>
    <meta id="c1" property="belongs-to-collection">Second</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">3</meta>
    <meta name="calibre:series_index" content="2"/>
  </metadata>
</package>`,
			want: []struct {
				name   string
				source string
				pos    float64
			}{
				{name: "First", source: "calibre", pos: 2},
				{name: "Second", source: "opf", pos: 3},
			},
		},
		{
			name: "opf_then_calibre",
			doc: `<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta id="c1" property="belongs-to-collection">First</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">1</meta>
    <meta name="calibre:series" content="Second"/>
    <meta name="calibre:series_index" content="2"/>
  </metadata>
</package>`,
			want: []struct {
				name   string
				source string
				pos    float64
			}{
				{name: "First", source: "opf", pos: 1},
				{name: "Second", source: "calibre", pos: 2},
			},
		},
		{
			name: "calibre_index_before_opf_and_series",
			doc: `<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta name="calibre:series_index" content="2"/>
    <meta id="c1" property="belongs-to-collection">First</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">1</meta>
    <meta name="calibre:series" content="Second"/>
  </metadata>
</package>`,
			want: []struct {
				name   string
				source string
				pos    float64
			}{
				{name: "First", source: "opf", pos: 1},
				{name: "Second", source: "calibre", pos: 2},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pkg, err := Parse(strings.NewReader(tc.doc))
			if err != nil {
				t.Fatalf("Parse failed: %v", err)
			}
			if len(pkg.Metadata.Collections) != len(tc.want) {
				t.Fatalf("got %d collections, want %d: %+v", len(pkg.Metadata.Collections), len(tc.want), pkg.Metadata.Collections)
			}
			for i, w := range tc.want {
				got := pkg.Metadata.Collections[i]
				if got.Name != w.name || got.Source != w.source || got.Type != "series" || got.Position == nil || *got.Position != w.pos {
					t.Fatalf("collection[%d] = %+v, want name=%q source=%q pos=%v", i, got, w.name, w.source, w.pos)
				}
			}
		})
	}
}

func TestParseBOMAndNilReader(t *testing.T) {
	if _, err := Parse(nil); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("Parse(nil) got err=%v want ErrInvalidPackage", err)
	}
	bomDoc := append([]byte{0xef, 0xbb, 0xbf}, []byte(`<?xml version="1.0" encoding="UTF-8"?><package xmlns="http://www.idpf.org/2007/opf" version="3.0"/>`)...)
	pkg, err := Parse(bytes.NewReader(bomDoc))
	if err != nil {
		t.Fatalf("Parse with BOM failed: %v", err)
	}
	if pkg.Version != "3.0" {
		t.Fatalf("got version %q want 3.0", pkg.Version)
	}
}
