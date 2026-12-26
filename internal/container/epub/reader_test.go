package epub_test

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/metadata/opf"
)

type zipItem struct {
	name        string
	data        []byte
	method      uint16
	flags       uint16
	extra       []byte
	useDataDesc bool
	badCRC      bool
	lieSize     bool
	fakeUnlen   uint64
}

func buildZip(t *testing.T, items ...zipItem) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, it := range items {
		method := it.method
		if method == 0 && it.name != "mimetype" {
			method = zip.Deflate
		}
		h := &zip.FileHeader{
			Name:   it.name,
			Method: method,
			Flags:  it.flags,
			Extra:  it.extra,
		}
		if method == zip.Store && it.flags == 0 && !it.useDataDesc {
			h.CRC32 = crc32.ChecksumIEEE(it.data)
			h.CompressedSize64 = uint64(len(it.data))
			h.UncompressedSize64 = uint64(len(it.data))
			w, err := zw.CreateRaw(h)
			if err != nil {
				t.Fatalf("CreateRaw(%q): %v", it.name, err)
			}
			if _, err := w.Write(it.data); err != nil {
				t.Fatalf("Write(%q): %v", it.name, err)
			}
			continue
		}
		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatalf("CreateHeader(%q): %v", it.name, err)
		}
		if _, err := w.Write(it.data); err != nil {
			t.Fatalf("Write(%q): %v", it.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("Close zip: %v", err)
	}
	raw := buf.Bytes()
	for _, it := range items {
		if it.badCRC {
			raw = corruptFirstEntryCRC(t, raw, it.name, it.data)
		}
		if it.lieSize {
			raw = patchCentralDirUncompSize(t, raw, it.name, it.fakeUnlen)
		}
	}
	return raw
}

func minimalEPUB(t *testing.T, containerXML, opfXML string, extras ...zipItem) []byte {
	t.Helper()
	items := []zipItem{
		{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Store},
		{name: "META-INF/container.xml", data: []byte(containerXML), method: zip.Deflate},
		{name: "OEBPS/content.opf", data: []byte(opfXML), method: zip.Deflate},
	}
	items = append(items, extras...)
	return buildZip(t, items...)
}

const simpleContainerXML = `<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>`

const simpleOPFXML = `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="id1">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="id1">urn:uuid:11111111-1111-4111-8111-111111111111</dc:identifier>
    <dc:title>Simple</dc:title>
    <dc:language>en</dc:language>
  </metadata>
  <manifest>
    <item id="ch1" href="ch1.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine>
    <itemref idref="ch1"/>
  </spine>
</package>`

func TestSniff_BoundariesAndNegatives(t *testing.T) {
	makeLFH := func(name, payload string, flags, method uint16, extraLen int, compLen, uncompLen uint32) []byte {
		var b bytes.Buffer
		b.WriteString("PK\x03\x04")
		_ = binary.Write(&b, binary.LittleEndian, uint16(20)) // version
		_ = binary.Write(&b, binary.LittleEndian, flags)
		_ = binary.Write(&b, binary.LittleEndian, method)
		_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // mod time
		_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // mod date
		_ = binary.Write(&b, binary.LittleEndian, uint32(0)) // crc
		_ = binary.Write(&b, binary.LittleEndian, compLen)
		_ = binary.Write(&b, binary.LittleEndian, uncompLen)
		_ = binary.Write(&b, binary.LittleEndian, uint16(len(name)))
		_ = binary.Write(&b, binary.LittleEndian, uint16(extraLen))
		b.WriteString(name)
		b.Write(make([]byte, extraLen))
		b.WriteString(payload)
		return b.Bytes()
	}

	const mime = "application/epub+zip"
	const mlen = uint32(len(mime))
	mcrc := crc32.ChecksumIEEE([]byte(mime))

	appendDesc := func(h []byte, withSig, zip64 bool, crc uint32, cLen, uLen uint64) []byte {
		var b bytes.Buffer
		b.Write(h)
		if withSig {
			_ = binary.Write(&b, binary.LittleEndian, uint32(0x08074b50))
		}
		_ = binary.Write(&b, binary.LittleEndian, crc)
		if zip64 {
			_ = binary.Write(&b, binary.LittleEndian, cLen)
			_ = binary.Write(&b, binary.LittleEndian, uLen)
		} else {
			_ = binary.Write(&b, binary.LittleEndian, uint32(cLen))
			_ = binary.Write(&b, binary.LittleEndian, uint32(uLen))
		}
		return b.Bytes()
	}

	// Exact SniffLen fit without descriptor: 30 + 8 + extra + 20 = 1024 => extra = 966.
	exactExtra := container.SniffLen - 30 - len("mimetype") - len(mime)
	if !epub.Sniff(makeLFH("mimetype", mime, 0, zip.Store, exactExtra, mlen, mlen)) {
		t.Fatal("exact SniffLen header was not recognized")
	}
	if epub.Sniff(makeLFH("mimetype", mime, 0, zip.Store, exactExtra+1, mlen, mlen)) {
		t.Fatal("header extending past SniffLen must be rejected")
	}

	// Stored mimetype with valid data descriptor (signatured/bare, classic/ZIP64).
	for _, tc := range []struct {
		name    string
		withSig bool
		zip64   bool
		descLen int
	}{
		{"sig-classic", true, false, 16},
		{"bare-classic", false, false, 12},
		{"sig-zip64", true, true, 24},
		{"bare-zip64", false, true, 20},
	} {
		t.Run("descriptor-"+tc.name, func(t *testing.T) {
			extra := container.SniffLen - 30 - len("mimetype") - len(mime) - tc.descLen
			exact := appendDesc(makeLFH("mimetype", mime, 0x8, zip.Store, extra, 0, 0), tc.withSig, tc.zip64, mcrc, uint64(mlen), uint64(mlen))
			if !epub.Sniff(exact) {
				t.Fatalf("valid %s data descriptor at exact SniffLen rejected", tc.name)
			}
			over := appendDesc(makeLFH("mimetype", mime, 0x8, zip.Store, extra+1, 0, 0), tc.withSig, tc.zip64, mcrc, uint64(mlen), uint64(mlen))
			if epub.Sniff(over) {
				t.Fatalf("truncated %s data descriptor past SniffLen accepted", tc.name)
			}
		})
	}

	negatives := map[string][]byte{
		"empty":                  nil,
		"short":                  []byte("PK\x03\x04mimetype"),
		"deflated":               makeLFH("mimetype", mime, 0, zip.Deflate, 0, mlen, mlen),
		"encrypted":              makeLFH("mimetype", mime, 0x1, zip.Store, 0, mlen, mlen),
		"data descriptor alone":  makeLFH("mimetype", mime, 0x8, zip.Store, 0, 0, 0),
		"descriptor bad crc":     appendDesc(makeLFH("mimetype", mime, 0x8, zip.Store, 0, 0, 0), true, false, mcrc^1, uint64(mlen), uint64(mlen)),
		"descriptor bad length":  appendDesc(makeLFH("mimetype", mime, 0x8, zip.Store, 0, 0, 0), true, false, mcrc, uint64(mlen+1), uint64(mlen+1)),
		"descriptor bad lfh len": appendDesc(makeLFH("mimetype", mime, 0x8, zip.Store, 0, 5, 5), true, false, mcrc, uint64(mlen), uint64(mlen)),
		"wrong name":             makeLFH("MIMETYPE", mime, 0, zip.Store, 0, mlen, mlen),
		"wrong payload":          makeLFH("mimetype", mime+"\n", 0, zip.Store, 0, mlen+1, mlen+1),
		"size mismatch":          makeLFH("mimetype", mime, 0, zip.Store, 0, mlen+1, mlen),
		"not first":              makeLFH("page.jpg", mime, 0, zip.Store, 0, mlen, mlen),
		"substring junk":         []byte("PK\x03\x04" + strings.Repeat("x", 40) + mime),
	}
	for name, h := range negatives {
		if epub.Sniff(h) {
			t.Errorf("Sniff(%s) = true, want false", name)
		}
	}
}

func TestReader_NestedFixture(t *testing.T) {
	data, err := os.ReadFile("testdata/nested.epub")
	if err != nil {
		t.Fatal(err)
	}
	r, err := epub.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	if r.Format() != epub.FormatName {
		t.Fatalf("Format = %q, want %q", r.Format(), epub.FormatName)
	}
	if len(r.Pages()) != 0 {
		t.Fatalf("Pages() = %d, want 0 (must not fabricate comic pages)", len(r.Pages()))
	}
	if _, ok := r.ComicInfo(); ok {
		t.Fatal("ComicInfo() = true, want false for EPUB")
	}
	if got := r.OPFPath(); got != "OPS/書籍/package.opf" {
		t.Fatalf("OPFPath = %q, want %q", got, "OPS/書籍/package.opf")
	}

	pkg := r.Package()
	if pkg.Version != "3.0" || pkg.Lang != "ja" || pkg.Dir != "rtl" {
		t.Fatalf("unexpected package attrs: %+v", pkg)
	}
	if len(pkg.Metadata.Titles) != 1 || pkg.Metadata.Titles[0].Value != "風待ちの記録" {
		t.Fatalf("unexpected titles: %+v", pkg.Metadata.Titles)
	}
	if len(pkg.Metadata.Credits) != 1 || pkg.Metadata.Credits[0].Name != "高橋 葵" || len(pkg.Metadata.Credits[0].Roles) != 1 || pkg.Metadata.Credits[0].Roles[0].Code != "aut" {
		t.Fatalf("unexpected credits: %+v", pkg.Metadata.Credits)
	}
	if len(pkg.Metadata.Collections) != 1 || pkg.Metadata.Collections[0].Name != "海辺の短編集" || pkg.Metadata.Collections[0].RawPosition != "2" {
		t.Fatalf("unexpected collections: %+v", pkg.Metadata.Collections)
	}
	if len(pkg.Manifest) != 7 {
		t.Fatalf("manifest len = %d, want 7", len(pkg.Manifest))
	}

	spine := r.Spine()
	if spine.PageProgressionDirection != "rtl" || spine.Toc != "nav" || len(spine.Items) != 3 {
		t.Fatalf("unexpected spine: %+v", spine)
	}
	wantSpine := []struct {
		idref  string
		linear bool
		path   string
	}{
		{"ch1", true, "OPS/書籍/text/chapter 1.xhtml"},
		{"ch2", false, "OPS/書籍/text/章2.xhtml"},
		{"ch3", true, "root-extra.xhtml"},
	}
	for i, w := range wantSpine {
		got := spine.Items[i]
		if got.IDRef != w.idref || got.Linear != w.linear || got.Path != w.path {
			t.Fatalf("spine[%d] = %+v, want %+v", i, got, w)
		}
	}

	// Open spine chapter and resolve linked assets with percent escape + fragment.
	rc, err := r.OpenSpine(0)
	if err != nil {
		t.Fatal(err)
	}
	ch1Bytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Contains(ch1Bytes, []byte("Chapter 1")) {
		t.Fatalf("OpenSpine(0) = (%q, %v)", ch1Bytes, err)
	}

	res, arc, err := r.OpenResource(spine.Items[0].Path, "../images/%E5%9B%B3%201.svg#layer1")
	if err != nil {
		t.Fatal(err)
	}
	svgBytes, err := io.ReadAll(arc)
	_ = arc.Close()
	if err != nil || res.Path != "OPS/書籍/images/図 1.svg" || res.Fragment != "layer1" || !bytes.Contains(svgBytes, []byte("layer1")) {
		t.Fatalf("OpenResource(svg) = (%+v, %q, %v)", res, svgBytes, err)
	}

	// Defensive copy check: mutating returned slices/maps must not affect Reader.
	pkg.Manifest[0].ID = "mutated"
	pkg.Manifest[0].Properties[0] = "mutated"
	pkg.Spine.Items[0].IDRef = "mutated"
	if got, _ := r.ManifestItemByID("nav"); got.Properties[0] != "nav" {
		t.Fatalf("reader manifest mutated by caller: %+v", got)
	}
	if r.Spine().Items[0].IDRef != "ch1" {
		t.Fatal("reader spine mutated by caller")
	}
}

func TestReader_Rejections(t *testing.T) {
	ch1 := zipItem{name: "OEBPS/ch1.xhtml", data: []byte("<html/>")}

	cases := []struct {
		name string
		data []byte
		want error
	}{
		{
			name: "missing container.xml",
			data: buildZip(t,
				zipItem{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Store},
				zipItem{name: "OEBPS/content.opf", data: []byte(simpleOPFXML)},
				ch1,
			),
			want: container.ErrEntryNotFound,
		},
		{
			name: "encryption.xml present",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML,
				ch1,
				zipItem{name: "META-INF/encryption.xml", data: []byte("<encryption/>")},
			),
			want: container.ErrEncrypted,
		},
		{
			name: "zip encrypted entry",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML,
				zipItem{name: "OEBPS/ch1.xhtml", data: []byte("<html/>"), flags: 0x1},
			),
			want: container.ErrEncrypted,
		},
		{
			name: "container DTD",
			data: minimalEPUB(t, `<!DOCTYPE container>`+simpleContainerXML, simpleOPFXML, ch1),
			want: container.ErrCorrupt,
		},
		{
			name: "OPF DTD",
			data: minimalEPUB(t, simpleContainerXML, `<!DOCTYPE package>`+simpleOPFXML, ch1),
			want: opf.ErrUnsupportedDirective,
		},
		{
			name: "duplicate mimetype",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
				zipItem{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Store},
			),
			want: epub.ErrAmbiguousResource,
		},
		{
			name: "duplicate chapter",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1, ch1),
			want: epub.ErrAmbiguousResource,
		},
		{
			name: "missing spine target",
			data: minimalEPUB(t, simpleContainerXML, strings.ReplaceAll(simpleOPFXML, `idref="ch1"`, `idref="missing"`), ch1),
			want: epub.ErrInvalidPackage,
		},
		{
			name: "external manifest href",
			data: minimalEPUB(t, simpleContainerXML, strings.ReplaceAll(simpleOPFXML, `href="ch1.xhtml"`, `href="https://example.com/ch1.xhtml"`), ch1),
			want: epub.ErrInvalidResource,
		},
		{
			name: "escaping manifest href",
			data: minimalEPUB(t, simpleContainerXML, strings.ReplaceAll(simpleOPFXML, `href="ch1.xhtml"`, `href="../../ch1.xhtml"`), ch1),
			want: epub.ErrInvalidResource,
		},
		{
			name: "encoded separator href",
			data: minimalEPUB(t, simpleContainerXML, strings.ReplaceAll(simpleOPFXML, `href="ch1.xhtml"`, `href="sub%2fch1.xhtml"`), ch1),
			want: epub.ErrInvalidResource,
		},
		{
			name: "missing container attr separator",
			data: minimalEPUB(t, strings.ReplaceAll(simpleContainerXML, `"1.0" xmlns`, `"1.0"xmlns`), simpleOPFXML, ch1),
			want: container.ErrCorrupt,
		},
		{
			name: "duplicate unreferenced file",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
				zipItem{name: "OEBPS/other", data: []byte("one")},
				zipItem{name: "OEBPS/other", data: []byte("two")},
			),
			want: epub.ErrAmbiguousResource,
		},
		{
			name: "unreferenced collision canonical then alias",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
				zipItem{name: "OEBPS/other.xhtml", data: []byte("one")},
				zipItem{name: "OEBPS/sub/../other.xhtml", data: []byte("two")},
			),
			want: epub.ErrAmbiguousResource,
		},
		{
			name: "unreferenced collision alias then canonical",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
				zipItem{name: "OEBPS/sub/../other.xhtml", data: []byte("one")},
				zipItem{name: "OEBPS/other.xhtml", data: []byte("two")},
			),
			want: epub.ErrAmbiguousResource,
		},
		{
			name: "duplicate invalid utf8 raw name",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
				zipItem{name: "OEBPS/\xff", data: []byte("one")},
				zipItem{name: "OEBPS/\xff", data: []byte("two")},
			),
			want: epub.ErrAmbiguousResource,
		},
		{
			name: "missing manifest resource",
			data: minimalEPUB(t, simpleContainerXML, simpleOPFXML),
			want: container.ErrEntryNotFound,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := epub.NewReader(bytes.NewReader(tc.data), int64(len(tc.data)))
			if r != nil {
				_ = r.Close()
				t.Fatalf("expected error %v, got reader", tc.want)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("NewReader error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestReader_LimitsExactAndOneOver(t *testing.T) {
	chData := []byte("<html><body>0123456789</body></html>")
	raw := minimalEPUB(t, simpleContainerXML, simpleOPFXML,
		zipItem{name: "OEBPS/ch1.xhtml", data: chData, method: zip.Deflate},
	)
	ra := bytes.NewReader(raw)
	size := int64(len(raw))

	// MaxEntries: 4 entries exact vs 3.
	l := epub.DefaultLimits()
	l.MaxEntries = 4
	if r, err := epub.NewReaderWithLimits(ra, size, l); err != nil {
		t.Fatalf("exact MaxEntries failed: %v", err)
	} else {
		_ = r.Close()
	}
	l.MaxEntries = 3
	if _, err := epub.NewReaderWithLimits(ra, size, l); !errors.Is(err, epub.ErrLimitExceeded) {
		t.Fatalf("one-over MaxEntries error = %v, want ErrLimitExceeded", err)
	}

	// MaxOPFBytes exact vs one-over.
	l = epub.DefaultLimits()
	l.MaxOPFBytes = int64(len(simpleOPFXML))
	if r, err := epub.NewReaderWithLimits(ra, size, l); err != nil {
		t.Fatalf("exact MaxOPFBytes failed: %v", err)
	} else {
		_ = r.Close()
	}
	l.MaxOPFBytes = int64(len(simpleOPFXML)) - 1
	if _, err := epub.NewReaderWithLimits(ra, size, l); !errors.Is(err, epub.ErrLimitExceeded) {
		t.Fatalf("one-over MaxOPFBytes error = %v, want ErrLimitExceeded", err)
	}

	// MaxMetadataBytes: exact sum of mimetype + container.xml + opf vs one-over.
	totalMeta := int64(len("application/epub+zip") + len(simpleContainerXML) + len(simpleOPFXML))
	l = epub.DefaultLimits()
	l.MaxMetadataBytes = totalMeta
	if r, err := epub.NewReaderWithLimits(ra, size, l); err != nil {
		t.Fatalf("exact MaxMetadataBytes failed: %v", err)
	} else {
		_ = r.Close()
	}
	l.MaxMetadataBytes = totalMeta - 1
	if _, err := epub.NewReaderWithLimits(ra, size, l); !errors.Is(err, epub.ErrLimitExceeded) {
		t.Fatalf("one-over MaxMetadataBytes error = %v, want ErrLimitExceeded", err)
	}

	// MaxAssetBytes exact vs one-over.
	l = epub.DefaultLimits()
	l.MaxAssetBytes = int64(len(chData))
	r, err := epub.NewReaderWithLimits(ra, size, l)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := r.OpenSpine(0)
	if err != nil {
		t.Fatalf("exact MaxAssetBytes OpenSpine failed: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, chData) {
		t.Fatalf("exact MaxAssetBytes read = (%q, %v)", got, err)
	}

	l.MaxAssetBytes = int64(len(chData)) - 1
	r2, err := epub.NewReaderWithLimits(ra, size, l)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r2.OpenSpine(0); !errors.Is(err, epub.ErrLimitExceeded) {
		t.Fatalf("one-over MaxAssetBytes error = %v, want ErrLimitExceeded", err)
	}

	// MaxCentralDirBytes exact vs one-short.
	dir, err := cbz.LocateDirectory(ra, size)
	if err != nil {
		t.Fatal(err)
	}
	l = epub.DefaultLimits()
	l.MaxCentralDirBytes = dir.Size
	if r, err := epub.NewReaderWithLimits(ra, size, l); err != nil {
		t.Fatalf("exact MaxCentralDirBytes (%d) failed: %v", dir.Size, err)
	} else {
		_ = r.Close()
	}
	l.MaxCentralDirBytes = dir.Size - 1
	if _, err := epub.NewReaderWithLimits(ra, size, l); !errors.Is(err, epub.ErrLimitExceeded) {
		t.Fatalf("one-over MaxCentralDirBytes (%d) error = %v, want ErrLimitExceeded", dir.Size-1, err)
	}

	// Invalid limits rejected.
	l = epub.DefaultLimits()
	l.MaxOPFBytes = opf.MaxBytes + 1
	if _, err := epub.NewReaderWithLimits(ra, size, l); !errors.Is(err, epub.ErrInvalidContainer) {
		t.Fatalf("MaxOPFBytes > opf.MaxBytes error = %v, want ErrInvalidContainer", err)
	}
}

func TestReader_DecodedBasePathsAndUnambiguousDirs(t *testing.T) {
	sharpData := []byte("<html><body>sharp</body></html>")
	questData := []byte("<html><body>quest</body></html>")
	otherData := []byte("sibling-bytes-exact")
	opfXML := `<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="id1">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="id1">urn:uuid:22222222-2222-4222-8222-222222222222</dc:identifier>
    <dc:title>Decoded Base</dc:title>
    <dc:language>en</dc:language>
  </metadata>
  <manifest>
    <item id="s" href="c%23sharp.xhtml" media-type="application/xhtml+xml"/>
    <item id="q" href="c%3Fsharp.xhtml" media-type="application/xhtml+xml"/>
    <item id="o" href="other" media-type="text/plain"/>
  </manifest>
  <spine>
    <itemref idref="s"/>
    <itemref idref="q"/>
  </spine>
</package>`

	raw := minimalEPUB(t, simpleContainerXML, opfXML,
		zipItem{name: "OEBPS/", data: nil, method: zip.Store},
		zipItem{name: "OEBPS/c#sharp.xhtml", data: sharpData},
		zipItem{name: "OEBPS/c?sharp.xhtml", data: questData},
		zipItem{name: "OEBPS/other", data: otherData},
	)
	r, err := epub.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	spine := r.Spine()
	wantSpine := []struct {
		path string
		body []byte
	}{
		{"OEBPS/c#sharp.xhtml", sharpData},
		{"OEBPS/c?sharp.xhtml", questData},
	}
	for i, want := range wantSpine {
		if spine.Items[i].Path != want.path {
			t.Fatalf("spine[%d].Path = %q, want %q", i, spine.Items[i].Path, want.path)
		}
		rc, err := r.OpenSpine(i)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, want.body) {
			t.Fatalf("OpenSpine(%d) = (%q, %v), want %q", i, got, err, want.body)
		}

		res, arc, err := r.OpenResource(want.path, "other#frag1")
		if err != nil {
			t.Fatalf("OpenResource(%q, other#frag1): %v", want.path, err)
		}
		gotOther, err := io.ReadAll(arc)
		_ = arc.Close()
		if err != nil || res.Path != "OEBPS/other" || res.Fragment != "frag1" || !bytes.Equal(gotOther, otherData) {
			t.Fatalf("OpenResource(%q, other#frag1) = (%+v, %q, %v)", want.path, res, gotOther, err)
		}
		if _, err := r.Resolve(want.path, "other?query=1"); !errors.Is(err, epub.ErrInvalidResource) {
			t.Fatalf("incoming query ref from %q error = %v, want ErrInvalidResource", want.path, err)
		}
	}
}

func TestReader_CreateHeaderMimetypeBadCentralCRC(t *testing.T) {
	raw := buildZip(t,
		zipItem{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Store, useDataDesc: true},
		zipItem{name: "META-INF/container.xml", data: []byte(simpleContainerXML)},
		zipItem{name: "OEBPS/content.opf", data: []byte(simpleOPFXML)},
		zipItem{name: "OEBPS/ch1.xhtml", data: []byte("<html/>")},
	)
	// Valid CreateHeader archive opens cleanly.
	r, err := epub.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("CreateHeader EPUB open failed: %v", err)
	}
	_ = r.Close()

	// Corrupt central directory CRC for mimetype; Open must reject.
	corrupt := append([]byte(nil), raw...)
	dir, err := cbz.LocateDirectory(bytes.NewReader(corrupt), int64(len(corrupt)))
	if err != nil {
		t.Fatal(err)
	}
	corrupt[dir.Offset+16] ^= 0xff
	if _, err := epub.NewReader(bytes.NewReader(corrupt), int64(len(corrupt))); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("bad central CRC for mimetype error = %v, want ErrCorrupt", err)
	}
}

func TestReader_InvalidUTF8Names(t *testing.T) {
	ch1 := zipItem{name: "OEBPS/ch1.xhtml", data: []byte("<html/>")}

	// Single unreferenced non-UTF-8 member: accepted with InvalidUTF8Path set.
	single := minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
		zipItem{name: "OEBPS/\xff", data: []byte("raw-ff")},
	)
	r1, err := epub.NewReader(bytes.NewReader(single), int64(len(single)))
	if err != nil {
		t.Fatalf("single invalid UTF-8 member failed: %v", err)
	}
	if !r1.Diagnostics().InvalidUTF8Path {
		t.Fatal("expected InvalidUTF8Path for single non-UTF-8 entry")
	}
	if got := len(r1.Entries()); got != 5 {
		t.Fatalf("len(Entries) = %d, want 5", got)
	}
	rc1, err := r1.Open(4)
	if err != nil {
		t.Fatal(err)
	}
	b1, err := io.ReadAll(rc1)
	_ = rc1.Close()
	_ = r1.Close()
	if err != nil || string(b1) != "raw-ff" {
		t.Fatalf("Open(4) = (%q, %v), want raw-ff", b1, err)
	}

	// Distinct raw non-UTF-8 members: accepted and both readable by ordinal.
	distinct := minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
		zipItem{name: "OEBPS/\xfe", data: []byte("raw-fe")},
		zipItem{name: "OEBPS/\xff", data: []byte("raw-ff")},
	)
	r2, err := epub.NewReader(bytes.NewReader(distinct), int64(len(distinct)))
	if err != nil {
		t.Fatalf("distinct invalid UTF-8 members failed: %v", err)
	}
	defer func() { _ = r2.Close() }()
	if !r2.Diagnostics().InvalidUTF8Path {
		t.Fatal("expected InvalidUTF8Path for distinct non-UTF-8 entries")
	}
	if got := len(r2.Entries()); got != 6 {
		t.Fatalf("len(Entries) = %d, want 6", got)
	}
	for idx, want := range map[int]string{4: "raw-fe", 5: "raw-ff"} {
		rc, err := r2.Open(idx)
		if err != nil {
			t.Fatalf("Open(%d): %v", idx, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || string(got) != want {
			t.Fatalf("Open(%d) = (%q, %v), want %q", idx, got, err, want)
		}
	}

	// Identical raw non-UTF-8 members: rejected at open with ErrAmbiguousResource.
	dup := minimalEPUB(t, simpleContainerXML, simpleOPFXML, ch1,
		zipItem{name: "OEBPS/\xff", data: []byte("one")},
		zipItem{name: "OEBPS/\xff", data: []byte("two")},
	)
	if _, err := epub.NewReader(bytes.NewReader(dup), int64(len(dup))); !errors.Is(err, epub.ErrAmbiguousResource) {
		t.Fatalf("duplicate invalid UTF-8 member error = %v, want ErrAmbiguousResource", err)
	}
}

func TestReader_LyingDeclaredSizeCRCAndSourceErrors(t *testing.T) {
	chData := []byte("<html><body>payload-longer-than-declared</body></html>")

	// Lying declared uncompressed size (smaller than actual decoded output).
	lying := minimalEPUB(t, simpleContainerXML, simpleOPFXML,
		zipItem{name: "OEBPS/ch1.xhtml", data: chData, method: zip.Deflate, lieSize: true, fakeUnlen: uint64(len(chData) - 1)},
	)
	r, err := epub.NewReader(bytes.NewReader(lying), int64(len(lying)))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := r.OpenSpine(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rc); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("lying declared size read error = %v, want ErrCorrupt", err)
	}
	_ = rc.Close()

	// Corrupted CRC on chapter payload.
	badCRC := minimalEPUB(t, simpleContainerXML, simpleOPFXML,
		zipItem{name: "OEBPS/ch1.xhtml", data: chData, method: zip.Store, badCRC: true},
	)
	rCRC, err := epub.NewReader(bytes.NewReader(badCRC), int64(len(badCRC)))
	if err != nil {
		t.Fatal(err)
	}
	rcCRC, err := rCRC.OpenSpine(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rcCRC); !errors.Is(err, container.ErrCorrupt) || !errors.Is(err, zip.ErrChecksum) {
		t.Fatalf("bad CRC error = %v, want ErrCorrupt and zip.ErrChecksum", err)
	}
	_ = rcCRC.Close()

	// Source I/O error preserved on open and Close never closes caller source.
	valid := minimalEPUB(t, simpleContainerXML, simpleOPFXML,
		zipItem{name: "OEBPS/ch1.xhtml", data: chData, method: zip.Store},
	)
	errBoom := errors.New("disk read boom")
	failAt := &failReaderAt{data: valid, err: errBoom, failAfter: 1}
	if _, err := epub.NewReader(failAt, int64(len(valid))); !errors.Is(err, errBoom) {
		t.Fatalf("source error on open = %v, want %v", err, errBoom)
	}

	okSrc := &closeTrackingReaderAt{ReaderAt: bytes.NewReader(valid)}
	rOK, err := epub.NewReader(okSrc, int64(len(valid)))
	if err != nil {
		t.Fatal(err)
	}
	if err := rOK.Close(); err != nil {
		t.Fatal(err)
	}
	if okSrc.closed {
		t.Fatal("Reader.Close must not close caller-owned source")
	}
}

type failReaderAt struct {
	data      []byte
	err       error
	calls     int
	failAfter int
}

func (f *failReaderAt) ReadAt(p []byte, off int64) (int, error) {
	f.calls++
	if f.calls > f.failAfter {
		return 0, f.err
	}
	return bytes.NewReader(f.data).ReadAt(p, off)
}

type closeTrackingReaderAt struct {
	io.ReaderAt
	closed bool
}

func (c *closeTrackingReaderAt) Close() error {
	c.closed = true
	return nil
}

func corruptFirstEntryCRC(t *testing.T, raw []byte, name string, data []byte) []byte {
	t.Helper()
	out := append([]byte(nil), raw...)
	crc := crc32.ChecksumIEEE(data)
	bad := crc ^ 0xffffffff
	var needle, repl [4]byte
	binary.LittleEndian.PutUint32(needle[:], crc)
	binary.LittleEndian.PutUint32(repl[:], bad)
	// Replace CRC inside the local header and central directory header matching name.
	nameIdx := bytes.Index(out, []byte(name))
	if nameIdx < 30 {
		t.Fatalf("entry %q not found in zip", name)
	}
	if bytes.Equal(out[nameIdx-16:nameIdx-12], needle[:]) {
		copy(out[nameIdx-16:nameIdx-12], repl[:])
	}
	cdSig := []byte("PK\x01\x02")
	for off := 0; off < len(out); {
		i := bytes.Index(out[off:], cdSig)
		if i < 0 {
			break
		}
		pos := off + i
		if pos+46 > len(out) {
			break
		}
		nameLen := int(binary.LittleEndian.Uint16(out[pos+28 : pos+30]))
		if pos+46+nameLen <= len(out) && string(out[pos+46:pos+46+nameLen]) == name {
			copy(out[pos+16:pos+20], repl[:])
			break
		}
		off = pos + 4
	}
	return out
}

func patchCentralDirUncompSize(t *testing.T, raw []byte, name string, fakeSize uint64) []byte {
	t.Helper()
	out := append([]byte(nil), raw...)
	cdSig := []byte("PK\x01\x02")
	for off := 0; off < len(out); {
		i := bytes.Index(out[off:], cdSig)
		if i < 0 {
			break
		}
		pos := off + i
		if pos+46 > len(out) {
			break
		}
		nameLen := int(binary.LittleEndian.Uint16(out[pos+28 : pos+30]))
		if pos+46+nameLen <= len(out) && string(out[pos+46:pos+46+nameLen]) == name {
			binary.LittleEndian.PutUint32(out[pos+24:pos+28], uint32(fakeSize))
			return out
		}
		off = pos + 4
	}
	t.Fatalf("central directory entry %q not found", name)
	return out
}
