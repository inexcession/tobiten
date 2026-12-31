package library

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

func loadNestedEPUBFixture(t *testing.T, rootDir, name string) (string, *storage.AuthorizedAssetFile) {
	t.Helper()
	src := filepath.Join("..", "container", "epub", "testdata", "nested.epub")
	raw, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read nested.epub: %v", err)
	}
	dst := filepath.Join(rootDir, name)
	if err := os.WriteFile(dst, raw, 0o600); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
	f, err := os.Open(dst)
	if err != nil {
		t.Fatalf("open %s: %v", dst, err)
	}
	defer func() { _ = f.Close() }()
	digest, err := scanner.PartialFingerprint(f, int64(len(raw)))
	if err != nil {
		t.Fatalf("PartialFingerprint: %v", err)
	}
	return dst, &storage.AuthorizedAssetFile{
		AssetID:        "ast-epub-1",
		VolumeID:       "vol-epub-1",
		LibraryID:      "lib-1",
		LibraryRootID:  "root-1",
		RootPathBytes:  []byte(rootDir),
		RootState:      string(domain.LibraryRootStateOnline),
		RelPathBytes:   []byte(name),
		RelPathDisplay: name,
		FileSize:       int64(len(raw)),
		Format:         domain.MediaFormatEPUB,
		DigestKind:     domain.DigestKindXXH364Partial,
		Digest:         digest,
		PageCount:      0,
	}
}

func TestEPUBService_PublicationSpineResourceSecurityAndStale(t *testing.T) {
	root := t.TempDir()
	dst, file := loadNestedEPUBFixture(t, root, "nested.epub")
	svc, err := NewEPUBService(stubPageReadTx{file: file}, EPUBServiceOptions{})
	if err != nil {
		t.Fatalf("NewEPUBService: %v", err)
	}
	p := testPagePrincipal()
	ctx := context.Background()

	// 1. GetPublication returns OPF metadata, manifest, and spine.
	pub, err := svc.GetPublication(ctx, p, file.VolumeID)
	if err != nil {
		t.Fatalf("GetPublication: %v", err)
	}
	if pub.OPFPath == "" || len(pub.Spine) == 0 || len(pub.Manifest) == 0 {
		t.Fatalf("unexpected empty EPUB publication: %+v", pub)
	}

	// 2. OpenSpineItem streams bytes and honors If-None-Match 304.
	sp, err := svc.OpenSpineItem(ctx, p, file.VolumeID, 0, app.EPUBReadOptions{})
	if err != nil {
		t.Fatalf("OpenSpineItem(0): %v", err)
	}
	spBytes, readErr := io.ReadAll(sp.Body)
	closeErr := sp.Body.Close()
	if readErr != nil || closeErr != nil || len(spBytes) == 0 {
		t.Fatalf("spine read/close: len=%d read=%v close=%v", len(spBytes), readErr, closeErr)
	}
	sp304, err := svc.OpenSpineItem(ctx, p, file.VolumeID, 0, app.EPUBReadOptions{IfNoneMatch: sp.ETag})
	if err != nil || !sp304.NotModified {
		t.Fatalf("conditional spine = (%+v, %v), want NotModified", sp304, err)
	}
	if _, err := svc.OpenSpineItem(ctx, p, file.VolumeID, len(pub.Spine), app.EPUBReadOptions{}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("out-of-range spine = %v, want ErrNotFound", err)
	}

	// 3. OpenResource resolves manifest items directly and rejects unlisted container.xml + traversal.
	rs, err := svc.OpenResource(ctx, p, file.VolumeID, "", pub.Manifest[0].Path, app.EPUBReadOptions{})
	if err != nil {
		t.Fatalf("OpenResource(manifest[0]): %v", err)
	}
	rsBytes, _ := io.ReadAll(rs.Body)
	_ = rs.Body.Close()
	if len(rsBytes) == 0 {
		t.Fatal("expected non-empty manifest resource bytes")
	}

	if _, err := svc.OpenResource(ctx, p, file.VolumeID, "", "META-INF/container.xml", app.EPUBReadOptions{}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("unlisted META-INF/container.xml = %v, want ErrNotFound", err)
	}
	if _, err := svc.OpenResource(ctx, p, file.VolumeID, pub.OPFPath, "../../../../etc/passwd", app.EPUBReadOptions{}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("traversal resource = %v, want ErrInvalidInput", err)
	}
	if _, err := svc.OpenResource(ctx, p, file.VolumeID, pub.OPFPath, "https://evil.example/a.png", app.EPUBReadOptions{}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("external resource = %v, want ErrInvalidInput", err)
	}

	// 4. PageService returns empty page list and 404 on comic page reads for EPUB.
	pageSvc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}
	pages, err := pageSvc.ListVolumePages(ctx, p, file.VolumeID)
	if err != nil || len(pages) != 0 {
		t.Fatalf("ListVolumePages(EPUB) = (%+v, %v), want empty slice", pages, err)
	}
	if _, err := pageSvc.OpenVolumePage(ctx, p, file.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("OpenVolumePage(EPUB) = %v, want ErrNotFound", err)
	}

	// 5. Changed file fails closed with ErrNotFound.
	raw, _ := os.ReadFile(dst)
	if err := os.WriteFile(dst, append(raw, '!'), 0o600); err != nil {
		t.Fatalf("mutate epub: %v", err)
	}
	if _, err := svc.GetPublication(ctx, p, file.VolumeID); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("changed EPUB GetPublication = %v, want ErrNotFound", err)
	}

	// 6. Non-EPUB asset returns ErrUnsupportedMediaType.
	cbzFile := *file
	cbzFile.Format = domain.MediaFormatCBZ
	cbzSvc, err := NewEPUBService(stubPageReadTx{file: &cbzFile}, EPUBServiceOptions{})
	if err != nil {
		t.Fatalf("NewEPUBService(cbz): %v", err)
	}
	if _, err := cbzSvc.GetPublication(ctx, p, file.VolumeID); !errors.Is(err, app.ErrUnsupportedMediaType) {
		t.Fatalf("non-EPUB GetPublication = %v, want ErrUnsupportedMediaType", err)
	}
}

func buildSpecialNameEPUB(t *testing.T) ([]byte, map[string][]byte) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	mw, err := zw.CreateHeader(&zip.FileHeader{Name: "mimetype", Method: zip.Store})
	if err != nil {
		t.Fatalf("create mimetype: %v", err)
	}
	if _, err := mw.Write([]byte("application/epub+zip")); err != nil {
		t.Fatalf("write mimetype: %v", err)
	}
	contents := map[string][]byte{
		"OEBPS/c#sharp.xhtml": []byte("<html xmlns=\"http://www.w3.org/1999/xhtml\"><body>hash</body></html>"),
		"OEBPS/c?sharp.xhtml": []byte("<html xmlns=\"http://www.w3.org/1999/xhtml\"><body>query</body></html>"),
		"OEBPS/other.xhtml":   []byte("<html xmlns=\"http://www.w3.org/1999/xhtml\"><body>other</body></html>"),
	}
	writeEntry := func(name string, body []byte) {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if _, err := w.Write(body); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	writeEntry("META-INF/container.xml", []byte(`<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles>
</container>`))
	writeEntry("OEBPS/content.opf", []byte(`<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:identifier id="uid">urn:isbn:9780000000099</dc:identifier>
    <dc:title>Special Names</dc:title>
    <dc:language>en</dc:language>
  </metadata>
  <manifest>
    <item id="ch_hash" href="c%23sharp.xhtml" media-type="application/xhtml+xml"/>
    <item id="ch_q" href="c%3Fsharp.xhtml" media-type="application/xhtml+xml"/>
    <item id="other" href="other.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine>
    <itemref idref="ch_hash" linear="yes"/>
    <itemref idref="ch_q" linear="yes"/>
  </spine>
</package>`))
	for name, body := range contents {
		writeEntry(name, body)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close epub: %v", err)
	}
	return buf.Bytes(), contents
}

func TestEPUBService_DecodedMemberVsIncomingURIAndStaleETag(t *testing.T) {
	root := t.TempDir()
	raw, want := buildSpecialNameEPUB(t)
	const name = "special.epub"
	dst := filepath.Join(root, name)
	if err := os.WriteFile(dst, raw, 0o600); err != nil {
		t.Fatalf("write special.epub: %v", err)
	}
	f, err := os.Open(dst)
	if err != nil {
		t.Fatalf("open special.epub: %v", err)
	}
	digest, err := scanner.PartialFingerprint(f, int64(len(raw)))
	_ = f.Close()
	if err != nil {
		t.Fatalf("PartialFingerprint: %v", err)
	}
	file := &storage.AuthorizedAssetFile{
		AssetID:        "ast-epub-special",
		VolumeID:       "vol-epub-special",
		LibraryID:      "lib-1",
		LibraryRootID:  "root-1",
		RootPathBytes:  []byte(root),
		RootState:      string(domain.LibraryRootStateOnline),
		RelPathBytes:   []byte(name),
		RelPathDisplay: name,
		FileSize:       int64(len(raw)),
		Format:         domain.MediaFormatEPUB,
		DigestKind:     domain.DigestKindXXH364Partial,
		Digest:         digest,
	}
	svc, err := NewEPUBService(stubPageReadTx{file: file}, EPUBServiceOptions{})
	if err != nil {
		t.Fatalf("NewEPUBService: %v", err)
	}
	p := testPagePrincipal()
	ctx := context.Background()

	readStream := func(st *app.EPUBResourceStream, err error) ([]byte, string) {
		t.Helper()
		if err != nil {
			t.Fatalf("readStream: %v", err)
		}
		if st.Body == nil {
			t.Fatal("readStream: nil body")
		}
		b, rErr := io.ReadAll(st.Body)
		cErr := st.Body.Close()
		if rErr != nil || cErr != nil {
			t.Fatalf("readStream read/close: read=%v close=%v", rErr, cErr)
		}
		return b, st.ETag
	}

	// Exact decoded manifest member paths (with literal '#' and '?') work with empty basePath.
	for _, tc := range []struct {
		decoded string
		uriRef  string
	}{
		{decoded: "OEBPS/c#sharp.xhtml", uriRef: "c%23sharp.xhtml"},
		{decoded: "OEBPS/c?sharp.xhtml", uriRef: "c%3Fsharp.xhtml"},
	} {
		got, _ := readStream(svc.OpenResource(ctx, p, file.VolumeID, "", tc.decoded, app.EPUBReadOptions{}))
		if !bytes.Equal(got, want[tc.decoded]) {
			t.Fatalf("decoded %q = %q, want %q", tc.decoded, got, want[tc.decoded])
		}
		gotURI, _ := readStream(svc.OpenResource(ctx, p, file.VolumeID, "", tc.uriRef, app.EPUBReadOptions{}))
		if !bytes.Equal(gotURI, want[tc.decoded]) {
			t.Fatalf("incoming URI %q = %q, want %q", tc.uriRef, gotURI, want[tc.decoded])
		}
		gotSibling, _ := readStream(svc.OpenResource(ctx, p, file.VolumeID, tc.decoded, "other.xhtml", app.EPUBReadOptions{}))
		if !bytes.Equal(gotSibling, want["OEBPS/other.xhtml"]) {
			t.Fatalf("sibling from decoded base %q = %q, want %q", tc.decoded, gotSibling, want["OEBPS/other.xhtml"])
		}
	}

	// Incoming query strings and unknown bases containing '#' or '?' remain rejected.
	if _, err := svc.OpenResource(ctx, p, file.VolumeID, "", "other.xhtml?foo=1", app.EPUBReadOptions{}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("query string ref = %v, want ErrInvalidInput", err)
	}
	if _, err := svc.OpenResource(ctx, p, file.VolumeID, "OEBPS/missing#x.xhtml", "other.xhtml", app.EPUBReadOptions{}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("unknown '#' base = %v, want ErrInvalidInput", err)
	}

	// Capture valid ETags, then mutate the source EPUB and verify stale If-None-Match
	// fails closed with ErrNotFound rather than returning NotModified.
	_, spineETag := readStream(svc.OpenSpineItem(ctx, p, file.VolumeID, 0, app.EPUBReadOptions{}))
	_, resETag := readStream(svc.OpenResource(ctx, p, file.VolumeID, "", "OEBPS/other.xhtml", app.EPUBReadOptions{}))
	if err := os.WriteFile(dst, append(raw, '!'), 0o600); err != nil {
		t.Fatalf("mutate special.epub: %v", err)
	}
	if _, err := svc.OpenSpineItem(ctx, p, file.VolumeID, 0, app.EPUBReadOptions{IfNoneMatch: spineETag}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("stale spine If-None-Match = %v, want ErrNotFound", err)
	}
	if _, err := svc.OpenResource(ctx, p, file.VolumeID, "", "OEBPS/other.xhtml", app.EPUBReadOptions{IfNoneMatch: resETag}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("stale resource If-None-Match = %v, want ErrNotFound", err)
	}
}

func TestEPUBService_LoadVerifiedSpine(t *testing.T) {
	ctx := context.Background()
	_, file := loadNestedEPUBFixture(t, t.TempDir(), "spine.epub")
	svc, err := NewEPUBService(stubPageReadTx{file: file}, EPUBServiceOptions{})
	if err != nil {
		t.Fatalf("NewEPUBService: %v", err)
	}

	meta, err := svc.LoadVerifiedSpine(ctx, file)
	if err != nil {
		t.Fatalf("LoadVerifiedSpine: %v", err)
	}
	if meta.AssetID != file.AssetID || meta.Digest != file.Digest || len(meta.Items) == 0 {
		t.Fatalf("unexpected spine metadata: %+v", meta)
	}
	if meta.Items[0].Path == "" && meta.Items[0].Href == "" {
		t.Fatalf("expected non-empty spine anchor, got %+v", meta.Items[0])
	}

	// Non-EPUB format rejected with ErrUnsupportedMediaType.
	cbz := *file
	cbz.Format = domain.MediaFormatCBZ
	if _, err := svc.LoadVerifiedSpine(ctx, &cbz); !errors.Is(err, app.ErrUnsupportedMediaType) {
		t.Fatalf("non-EPUB LoadVerifiedSpine = %v, want ErrUnsupportedMediaType", err)
	}

	// Offline root returns ErrServiceBusy.
	offline := *file
	offline.RootState = string(domain.LibraryRootStateOffline)
	if _, err := svc.LoadVerifiedSpine(ctx, &offline); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("offline LoadVerifiedSpine = %v, want ErrServiceBusy", err)
	}

	// Stale digest returns ErrNotFound.
	stale := *file
	stale.Digest = "0000000000000000"
	if _, err := svc.LoadVerifiedSpine(ctx, &stale); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("stale digest LoadVerifiedSpine = %v, want ErrNotFound", err)
	}

	// Missing file returns ErrNotFound.
	missing := *file
	missing.RelPathBytes = []byte("gone.epub")
	missing.RelPathDisplay = "gone.epub"
	if _, err := svc.LoadVerifiedSpine(ctx, &missing); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("missing file LoadVerifiedSpine = %v, want ErrNotFound", err)
	}
}
