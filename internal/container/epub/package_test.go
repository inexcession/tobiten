package epub

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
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
			name: "missing attr separator on root",
			xml:  `<container version="1.0"xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "missing attr separator on rootfile",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf"media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "unquoted attribute",
			xml:  `<container version=1.0 xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "bad processing instruction spacing",
			xml:  `<?pi"bad"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "illegal char ref",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="a&#0;.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
			want: ErrInvalidContainer,
		},
		{
			name: "illegal char ref in text",
			xml:  `<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">&#0;<rootfiles><rootfile full-path="a.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`,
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

func TestParseContainerXML_LegalWhitespace(t *testing.T) {
	xmlData := "<?xml version=\"1.0\"\tencoding='UTF-8' ?>\r\n" +
		"<container\n\tversion = '1.0'\r\n  xmlns\t=\t\"urn:oasis:names:tc:opendocument:xmlns:container\">" +
		"<rootfiles><rootfile\tfull-path=\"OPS/pkg.opf\"\nmedia-type='application/oebps-package+xml'/></rootfiles></container>"
	got, err := parseContainerXML([]byte(xmlData), DefaultLimits())
	if err != nil {
		t.Fatalf("legal XML whitespace rejected: %v", err)
	}
	if got != "OPS/pkg.opf" {
		t.Fatalf("selected rootfile = %q, want OPS/pkg.opf", got)
	}
}

func TestPreflightZipDirectory_RejectsBeforeConstructor(t *testing.T) {
	makeArchive := func(names ...string) []byte {
		var buf strings.Builder
		zw := zip.NewWriter(&buf)
		for i, name := range names {
			data := []byte("x")
			if name == "mimetype" {
				data = []byte("application/epub+zip")
			}
			h := &zip.FileHeader{Name: name, Method: zip.Store}
			if i == 0 && name == "mimetype" {
				h.CRC32 = epubMimetypeCRC
				h.CompressedSize64 = uint64(len(data))
				h.UncompressedSize64 = uint64(len(data))
				w, err := zw.CreateRaw(h)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(data); err != nil {
					t.Fatal(err)
				}
				continue
			}
			w, err := zw.CreateHeader(h)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		return []byte(buf.String())
	}

	raw := makeArchive("mimetype", "META-INF/container.xml", "OEBPS/content.opf", "OEBPS/ch1.xhtml")
	dir, err := cbz.LocateDirectory(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}

	runReject := func(t *testing.T, data []byte, limits Limits, want error) {
		t.Helper()
		calls := 0
		ctor := func(ra io.ReaderAt, size int64) (*zip.Reader, error) {
			calls++
			return zip.NewReader(ra, size)
		}
		_, err := newReaderWithZipConstructor(bytes.NewReader(data), int64(len(data)), limits, ctor)
		if !errors.Is(err, want) {
			t.Fatalf("error = %v, want %v", err, want)
		}
		if calls != 0 {
			t.Fatalf("zip.NewReader constructor called %d times, want 0", calls)
		}
	}

	// Tiny MaxEntries rejects declared count before constructor.
	l := DefaultLimits()
	l.MaxEntries = 3
	runReject(t, raw, l, ErrLimitExceeded)

	// One-short MaxCentralDirBytes rejects before constructor.
	l = DefaultLimits()
	l.MaxCentralDirBytes = dir.Size - 1
	runReject(t, raw, l, ErrLimitExceeded)

	// Lying declared count smaller than actual record count.
	under := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint16(under[dir.EndOffset+8:dir.EndOffset+10], 2)
	binary.LittleEndian.PutUint16(under[dir.EndOffset+10:dir.EndOffset+12], 2)
	runReject(t, under, DefaultLimits(), ErrInvalidContainer)

	// Lying declared count smaller than actual records AND actual > MaxEntries.
	l = DefaultLimits()
	l.MaxEntries = 3
	runReject(t, under, l, ErrLimitExceeded)

	// Lying declared count larger than actual record count.
	over := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint16(over[dir.EndOffset+8:dir.EndOffset+10], 5)
	binary.LittleEndian.PutUint16(over[dir.EndOffset+10:dir.EndOffset+12], 5)
	runReject(t, over, DefaultLimits(), ErrInvalidContainer)

	// Disk/total count mismatch in EOCD.
	mismatch := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint16(mismatch[dir.EndOffset+8:dir.EndOffset+10], 3)
	runReject(t, mismatch, DefaultLimits(), ErrInvalidContainer)

	// Bad central directory signature.
	badSig := append([]byte(nil), raw...)
	badSig[dir.Offset] ^= 0xff
	runReject(t, badSig, DefaultLimits(), ErrInvalidContainer)

	// Local header offset pointing into or past the central directory.
	badLFHOff := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(badLFHOff[dir.Offset+42:dir.Offset+46], uint32(dir.Offset))
	runReject(t, badLFHOff, DefaultLimits(), ErrInvalidContainer)

	// MaxPathBytes exceeded in central directory header before constructor.
	l = DefaultLimits()
	l.MaxPathBytes = 4
	runReject(t, raw, l, ErrLimitExceeded)

	// ZIP64 declared count > MaxEntries rejected before constructor.
	z64 := makeZIP64ArchiveWithDeclaredCount(t, 5)
	l = DefaultLimits()
	l.MaxEntries = 4
	runReject(t, z64, l, ErrLimitExceeded)

	// Source I/O error during preflight preserved.
	errBoom := errors.New("preflight disk error")
	calls := 0
	ctor := func(ra io.ReaderAt, size int64) (*zip.Reader, error) {
		calls++
		return zip.NewReader(ra, size)
	}
	errSrc := &failAtOffsetReader{data: raw, failOffset: dir.Offset, err: errBoom}
	if _, err := newReaderWithZipConstructor(errSrc, int64(len(raw)), DefaultLimits(), ctor); !errors.Is(err, errBoom) {
		t.Fatalf("preflight source error = %v, want %v", err, errBoom)
	}
	if calls != 0 {
		t.Fatalf("constructor called %d times on preflight source error, want 0", calls)
	}
}

func makeZIP64ArchiveWithDeclaredCount(t *testing.T, declared uint64) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	h := &zip.FileHeader{
		Name:               "mimetype",
		Method:             zip.Store,
		CRC32:              epubMimetypeCRC,
		CompressedSize64:   uint64(len(epubMimetype)),
		UncompressedSize64: uint64(len(epubMimetype)),
	}
	w, err := zw.CreateRaw(h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(epubMimetype)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	base := buf.Bytes()
	dir, err := cbz.LocateDirectory(bytes.NewReader(base), int64(len(base)))
	if err != nil {
		t.Fatal(err)
	}
	// Replace classic EOCD with ZIP64 end record + locator + sentinel EOCD.
	var out bytes.Buffer
	out.Write(base[:dir.EndOffset])
	z64Off := uint64(out.Len())
	var z64End [zip64EndLen]byte
	binary.LittleEndian.PutUint32(z64End[0:4], zip64EndSign)
	binary.LittleEndian.PutUint64(z64End[4:12], 44)
	binary.LittleEndian.PutUint64(z64End[24:32], declared)
	binary.LittleEndian.PutUint64(z64End[32:40], declared)
	binary.LittleEndian.PutUint64(z64End[40:48], uint64(dir.Size))
	binary.LittleEndian.PutUint64(z64End[48:56], uint64(dir.Offset))
	out.Write(z64End[:])

	var loc [20]byte
	binary.LittleEndian.PutUint32(loc[0:4], 0x07064b50)
	binary.LittleEndian.PutUint64(loc[8:16], z64Off)
	binary.LittleEndian.PutUint32(loc[16:20], 1)
	out.Write(loc[:])

	var eocd [zipEOCDLen]byte
	binary.LittleEndian.PutUint32(eocd[0:4], zipEOCDSign)
	binary.LittleEndian.PutUint16(eocd[8:10], 0xffff)
	binary.LittleEndian.PutUint16(eocd[10:12], 0xffff)
	binary.LittleEndian.PutUint32(eocd[12:16], 0xffffffff)
	binary.LittleEndian.PutUint32(eocd[16:20], 0xffffffff)
	out.Write(eocd[:])
	return out.Bytes()
}

type failAtOffsetReader struct {
	data       []byte
	failOffset int64
	err        error
}

func (f *failAtOffsetReader) ReadAt(p []byte, off int64) (int, error) {
	if off == f.failOffset {
		return 0, f.err
	}
	return bytes.NewReader(f.data).ReadAt(p, off)
}
