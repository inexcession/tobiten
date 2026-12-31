package library

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	stdimage "image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

type stubPageReadTx struct {
	file *storage.AuthorizedAssetFile
	err  error
}

type recordingPageCloser struct {
	name  string
	order *[]string
	err   error
}

func (c recordingPageCloser) Close() error {
	*c.order = append(*c.order, c.name)
	return c.err
}

func TestPageStreamBody_Close(t *testing.T) {
	errs := []error{errors.New("page"), errors.New("archive"), errors.New("file")}
	for _, tc := range []struct {
		name     string
		failures [3]bool
		want     error
	}{
		{"all succeed", [3]bool{}, nil},
		{"all fail", [3]bool{true, true, true}, errs[0]},
		{"archive first failure", [3]bool{false, true, true}, errs[1]},
		{"file first failure", [3]bool{false, false, true}, errs[2]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var order []string
			closers := make([]io.Closer, 3)
			for i, name := range []string{"page", "archive", "file"} {
				var err error
				if tc.failures[i] {
					err = errs[i]
				}
				closers[i] = recordingPageCloser{name: name, order: &order, err: err}
			}
			body := &pageStreamBody{rc: closers[0], cr: closers[1], f: closers[2]}
			if got := body.Close(); !errors.Is(got, tc.want) {
				t.Errorf("Close() = %v, want %v", got, tc.want)
			}
			if got := body.Close(); got != nil {
				t.Errorf("second Close() = %v, want nil", got)
			}
			if !slices.Equal(order, []string{"page", "archive", "file"}) {
				t.Errorf("close order = %v", order)
			}
		})
	}
}

func (s stubPageReadTx) WithRepeatableReadTx(_ context.Context, fn func(storage.ReadTx) error) error {
	return fn(stubPageReadTxHandle{file: s.file, err: s.err})
}

type stubPageReadTxHandle struct {
	storage.ReadTx
	file *storage.AuthorizedAssetFile
	err  error
}

func (h stubPageReadTxHandle) Catalogue() storage.CatalogueRepository {
	return stubPageCatRepo{file: h.file, err: h.err}
}

type stubPageCatRepo struct {
	storage.CatalogueRepository
	file *storage.AuthorizedAssetFile
	err  error
}

func (r stubPageCatRepo) SelectPreferredAssetFileForVolume(context.Context, storage.CatalogueReadScope, string) (*storage.AuthorizedAssetFile, error) {
	if r.err != nil {
		return nil, r.err
	}
	return r.file, nil
}

func testPagePrincipal() *domain.Principal {
	return domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"c-1",
		nil,
	)
}

func makeTestJPEGBytes(t *testing.T, w, h int) []byte {
	t.Helper()
	img := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, color.RGBA{R: 180, G: 60, B: 40, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func makeTestPNGBytes(t *testing.T, w, h int) []byte {
	t.Helper()
	img := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, color.RGBA{R: 40, G: 160, B: 200, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buf.Bytes()
}

func buildTestPageFixture(t *testing.T, entries []struct {
	name      string
	data      []byte
	encrypted bool
}) *storage.AuthorizedAssetFile {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "fixture.cbz")
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		hdr := &zip.FileHeader{Name: e.name, Method: zip.Store}
		if e.encrypted {
			hdr.Flags |= 0x1
		}
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("zip CreateHeader %s: %v", e.name, err)
		}
		if _, err := w.Write(e.data); err != nil {
			t.Fatalf("zip Write %s: %v", e.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip Close: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write fixture cbz: %v", err)
	}
	digest, err := scanner.PartialFingerprint(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("PartialFingerprint: %v", err)
	}
	return &storage.AuthorizedAssetFile{
		AssetID:       "ast-1",
		VolumeID:      "vol-1",
		RootPathBytes: []byte(root),
		RootState:     string(domain.LibraryRootStateOnline),
		RelPathBytes:  []byte("fixture.cbz"),
		FileSize:      int64(buf.Len()),
		Format:        domain.MediaFormatCBZ,
		DigestKind:    domain.DigestKindXXH364Partial,
		Digest:        digest,
		PageCount:     len(entries),
	}
}

func TestPageService_SharedConversionDedupQueueTimeoutAndCancel(t *testing.T) {
	jpg1 := makeTestJPEGBytes(t, 12, 16)
	jpg2 := makeTestJPEGBytes(t, 14, 18)
	jpg3 := makeTestJPEGBytes(t, 16, 20)
	pngOut := makeTestPNGBytes(t, 12, 16)

	file := buildTestPageFixture(t, []struct {
		name      string
		data      []byte
		encrypted bool
	}{
		{"001.jpg", jpg1, false},
		{"002.jpg", jpg2, false},
		{"003.jpg", jpg3, false},
	})

	var calls atomic.Int32
	started := make(chan int, 8)
	release := make(chan struct{})
	svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
		ConvertWorkers:      1,
		ConvertMaxQueueSize: 1,
		ConvertWaitTimeout:  200 * time.Millisecond,
		ConvertFunc: func(ctx context.Context, _ *storage.AuthorizedAssetFile, pageNum int, _ string, _ int64) ([]byte, int, int, error) {
			calls.Add(1)
			started <- pageNum
			select {
			case <-release:
				return pngOut, 12, 16, nil
			case <-ctx.Done():
				return nil, 0, 0, ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	// Raw reads succeed even before the conversion pool is started.
	raw, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("raw read before Start failed: %v", err)
	}
	rawBytes, _ := io.ReadAll(raw.Body)
	_ = raw.Body.Close()
	if !bytes.Equal(rawBytes, jpg1) {
		t.Fatalf("raw read bytes mismatch")
	}

	// Conversion fails closed with ErrServiceBusy before Start.
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{Convert: "png"}); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("convert before Start = %v, want ErrServiceBusy", err)
	}

	ctx := t.Context()
	if err := svc.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer svc.Stop()

	// 1. Caller A cancels while Caller B joins the same shared conversion; single worker runs once and Caller B succeeds.
	cancelCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var errA, errB error
	var streamB *app.PageStream
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, errA = svc.OpenVolumePage(cancelCtx, testPagePrincipal(), "vol-1", 1, app.PageReadOptions{Convert: "png"})
	}()
	// Wait until worker started page 1.
	if got := <-started; got != 1 {
		t.Fatalf("expected worker to start page 1, got %d", got)
	}
	go func() {
		defer wg.Done()
		streamB, errB = svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{Convert: "png"})
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()

	if !errors.Is(errA, context.Canceled) {
		t.Errorf("canceled caller err = %v, want context.Canceled", errA)
	}
	if errB != nil || streamB == nil {
		t.Fatalf("shared waiter failed: stream=%v err=%v", streamB, errB)
	}
	gotB, _ := io.ReadAll(streamB.Body)
	_ = streamB.Body.Close()
	if !bytes.Equal(gotB, pngOut) {
		t.Fatalf("shared waiter got wrong converted bytes")
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 shared conversion call, got %d", calls.Load())
	}

	// Second call hits shared LRU cache without invoking ConvertFunc again.
	cached, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{Convert: "png"})
	if err != nil {
		t.Fatalf("cached conversion failed: %v", err)
	}
	_ = cached.Body.Close()
	if calls.Load() != 1 {
		t.Fatalf("expected cache hit (still 1 call), got %d", calls.Load())
	}

	// 2. Bounded workers (1) + queue (1) + timeout: page 2 occupies worker, page 3 fills queue, page 2 timeout returns ErrServiceBusy.
	release2 := make(chan struct{})
	svc.convertFunc = func(ctx context.Context, _ *storage.AuthorizedAssetFile, pageNum int, _ string, _ int64) ([]byte, int, int, error) {
		started <- pageNum
		select {
		case <-release2:
			return pngOut, 12, 16, nil
		case <-ctx.Done():
			return nil, 0, 0, ctx.Err()
		}
	}

	errCh2 := make(chan error, 1)
	go func() {
		_, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 2, app.PageReadOptions{Convert: "png"})
		errCh2 <- err
	}()
	if got := <-started; got != 2 {
		t.Fatalf("expected page 2 to occupy worker, got %d", got)
	}

	// Fill the single queue slot with page 3.
	errCh3 := make(chan error, 1)
	go func() {
		_, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 3, app.PageReadOptions{Convert: "png"})
		errCh3 <- err
	}()
	time.Sleep(25 * time.Millisecond)

	// Wait for page 2 caller to time out cleanly with ErrServiceBusy.
	if err := <-errCh2; !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("timed-out conversion = %v, want ErrServiceBusy", err)
	}
	// Raw page read still succeeds immediately while conversion pool is busy!
	rawWhileBusy, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 2, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("raw read while conversion pool busy failed: %v", err)
	}
	_ = rawWhileBusy.Body.Close()

	close(release2)
	if err3 := <-errCh3; err3 != nil && !errors.Is(err3, app.ErrServiceBusy) {
		t.Fatalf("queued conversion err = %v, want nil or ErrServiceBusy", err3)
	}
}

func TestPageService_SharedSniffingAndConditionalValidation(t *testing.T) {
	misnamedPNG := makeTestPNGBytes(t, 10, 14)
	jxlStub := []byte{0xFF, 0x0A, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C}
	file := buildTestPageFixture(t, []struct {
		name      string
		data      []byte
		encrypted bool
	}{
		{"001.jpg", misnamedPNG, false},
		{"002.jxl", jxlStub, false},
		{"003.jpg", makeTestJPEGBytes(t, 8, 8), true},
	})

	var convCalls atomic.Int32
	svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
		ConvertFunc: func(context.Context, *storage.AuthorizedAssetFile, int, string, int64) ([]byte, int, int, error) {
			convCalls.Add(1)
			return misnamedPNG, 10, 14, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	// Manifest and image delivery agree on sniffed media type (image/png) and dimensions (10x14).
	manifest, err := svc.ListVolumePages(context.Background(), testPagePrincipal(), "vol-1")
	if err != nil {
		t.Fatalf("ListVolumePages: %v", err)
	}
	if len(manifest) != 3 {
		t.Fatalf("manifest len = %d, want 3", len(manifest))
	}
	if manifest[0].MediaType != "image/png" || manifest[0].Width == nil || *manifest[0].Width != 10 || manifest[0].Height == nil || *manifest[0].Height != 14 {
		t.Fatalf("manifest[0] = %+v, want image/png 10x14", manifest[0])
	}
	stream, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("OpenVolumePage(1): %v", err)
	}
	gotBytes, _ := io.ReadAll(stream.Body)
	_ = stream.Body.Close()
	if stream.MediaType != manifest[0].MediaType || !bytes.Equal(gotBytes, misnamedPNG) {
		t.Fatalf("image response mismatched manifest or bytes: ct=%q want=%q", stream.MediaType, manifest[0].MediaType)
	}

	// Valid conditional revalidation returns NotModified without invoking conversion.
	reval, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{
		IfNoneMatch: stream.ETag,
	})
	if err != nil || !reval.NotModified || convCalls.Load() != 0 {
		t.Fatalf("valid revalidation = (%+v, %v), convCalls=%d", reval, err, convCalls.Load())
	}

	// Unsupported conversion with If-None-Match: * MUST return ErrUnsupportedMediaType (415), NOT 304.
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 2, app.PageReadOptions{
		Convert:     "png",
		IfNoneMatch: "*",
	}); !errors.Is(err, app.ErrUnsupportedMediaType) {
		t.Fatalf("jxl convert=png with If-None-Match:* = %v, want ErrUnsupportedMediaType", err)
	}

	// Encrypted/unopenable archive entry with If-None-Match: * MUST return ErrNotFound (404), NOT 304.
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 3, app.PageReadOptions{
		IfNoneMatch: "*",
	}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("encrypted entry with If-None-Match:* = %v, want ErrNotFound", err)
	}

	// Out-of-range page with If-None-Match: * MUST return ErrNotFound (404), NOT 304.
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 99, app.PageReadOptions{
		IfNoneMatch: "*",
	}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("out-of-range with If-None-Match:* = %v, want ErrNotFound", err)
	}
}

type readerAtOnlyCloser struct {
	r      *bytes.Reader
	closed bool
}

func (c *readerAtOnlyCloser) ReadAt(p []byte, off int64) (int, error) {
	return c.r.ReadAt(p, off)
}

func (c *readerAtOnlyCloser) Close() error {
	c.closed = true
	return nil
}

func TestPageService_OpenVolumeFile(t *testing.T) {
	jpg := makeTestJPEGBytes(t, 8, 12)
	file := buildTestPageFixture(t, []struct {
		name      string
		data      []byte
		encrypted bool
	}{
		{name: "001.jpg", data: jpg},
	})
	file.RelPathDisplay = "fixture.cbz"
	fullPath := filepath.Join(string(file.RootPathBytes), string(file.RelPathBytes))
	diskBytes, err := os.ReadFile(fullPath)
	if err != nil {
		t.Fatalf("ReadFile fixture: %v", err)
	}

	svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	// 1. Happy path streams exact disk bytes and populates metadata and ETag.
	stream, err := svc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1")
	if err != nil {
		t.Fatalf("OpenVolumeFile: %v", err)
	}
	got, err := io.ReadAll(stream.Content)
	closeErr := stream.Content.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("read/close stream: read=%v close=%v", err, closeErr)
	}
	if !bytes.Equal(got, diskBytes) {
		t.Fatalf("stream bytes mismatch: got %d bytes, want %d", len(got), len(diskBytes))
	}
	if stream.AssetID != file.AssetID || stream.FileName != "fixture.cbz" || stream.MediaType != "application/zip" || stream.SizeBytes != int64(len(diskBytes)) || stream.ETag == "" {
		t.Fatalf("unexpected FileStream metadata: %+v", stream)
	}

	// 2. Non-ReadSeeker PageReadAtCloser falls back to SectionReader and closes underlying handle.
	rawHandle := &readerAtOnlyCloser{r: bytes.NewReader(diskBytes)}
	fallbackSvc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
		OpenFile: func(context.Context, []byte) (PageReadAtCloser, error) {
			return rawHandle, nil
		},
	})
	if err != nil {
		t.Fatalf("NewPageService fallback: %v", err)
	}
	fbStream, err := fallbackSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1")
	if err != nil {
		t.Fatalf("OpenVolumeFile fallback: %v", err)
	}
	if _, err := fbStream.Content.Seek(5, io.SeekStart); err != nil {
		t.Fatalf("Seek fallback: %v", err)
	}
	tail, err := io.ReadAll(fbStream.Content)
	if err != nil {
		t.Fatalf("ReadAll fallback: %v", err)
	}
	if !bytes.Equal(tail, diskBytes[5:]) {
		t.Fatalf("fallback tail mismatch: got %d bytes, want %d", len(tail), len(diskBytes)-5)
	}
	if err := fbStream.Content.Close(); err != nil || !rawHandle.closed {
		t.Fatalf("fallback close: err=%v closed=%v", err, rawHandle.closed)
	}

	// 3. Input/auth/availability/digest validation errors.
	if _, err := svc.OpenVolumeFile(context.Background(), nil, "vol-1"); !errors.Is(err, app.ErrUnauthorized) {
		t.Fatalf("nil principal = %v, want ErrUnauthorized", err)
	}
	if _, err := svc.OpenVolumeFile(context.Background(), testPagePrincipal(), " "); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("blank volumeID = %v, want ErrInvalidInput", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.OpenVolumeFile(canceledCtx, testPagePrincipal(), "vol-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx = %v, want context.Canceled", err)
	}

	badDigest := *file
	badDigest.Digest = "deadbeef00000000"
	badDigestSvc, _ := NewPageService(stubPageReadTx{file: &badDigest}, PageServiceOptions{})
	if _, err := badDigestSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1"); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("digest mismatch = %v, want ErrNotFound", err)
	}

	offline := *file
	offline.RootState = string(domain.LibraryRootStateOffline)
	offlineSvc, _ := NewPageService(stubPageReadTx{file: &offline}, PageServiceOptions{})
	if _, err := offlineSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1"); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("offline root = %v, want ErrServiceBusy", err)
	}

	missing := *file
	now := time.Now().UTC()
	missing.MissingSince = &now
	missingSvc, _ := NewPageService(stubPageReadTx{file: &missing}, PageServiceOptions{})
	if _, err := missingSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1"); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("missing asset = %v, want ErrNotFound", err)
	}

	// 4. Directory path (non-regular file) is rejected with ErrNotFound.
	dirFile := *file
	dirFile.RelPathBytes = []byte("subdir")
	dirFile.Digest = ""
	dirSvc, _ := NewPageService(stubPageReadTx{file: &dirFile}, PageServiceOptions{
		OpenFile: func(context.Context, []byte) (PageReadAtCloser, error) {
			return os.Open(string(file.RootPathBytes))
		},
	})
	if _, err := dirSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1"); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("directory open = %v, want ErrNotFound", err)
	}

	// 5. Digest-less file returns a distinct weak ETag derived from size and modTime.
	noDigest := *file
	noDigest.Digest = ""
	noDigestSvc, _ := NewPageService(stubPageReadTx{file: &noDigest}, PageServiceOptions{})
	ndStream, err := noDigestSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-1")
	if err != nil {
		t.Fatalf("OpenVolumeFile no digest: %v", err)
	}
	_ = ndStream.Content.Close()
	if ndStream.ETag == "" || ndStream.ETag == stream.ETag {
		t.Fatalf("expected distinct non-empty ETag for digest-less file, got %q (with digest: %q)", ndStream.ETag, stream.ETag)
	}
	if len(stream.ETag) < 4 || stream.ETag[:3] != `W/"` || stream.ETag[len(stream.ETag)-1] != '"' {
		t.Fatalf("expected weak ETag for partial-digest file, got %q", stream.ETag)
	}
	if len(ndStream.ETag) < 4 || ndStream.ETag[:3] != `W/"` || ndStream.ETag[len(ndStream.ETag)-1] != '"' {
		t.Fatalf("expected weak ETag for digest-less file, got %q", ndStream.ETag)
	}

	// 6. Editing a ZIP comment (>4KB archive) with unchanged partial fingerprint and
	//    advancing mtime (even within the same HTTP-date second) MUST change the ETag.
	root := t.TempDir()
	cbzPath := filepath.Join(root, "commented.cbz")
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	if err := zw.SetComment("comment-v1"); err != nil {
		t.Fatalf("SetComment: %v", err)
	}
	w, err := zw.CreateHeader(&zip.FileHeader{Name: "001.jpg", Method: zip.Store})
	if err != nil {
		t.Fatalf("CreateHeader: %v", err)
	}
	padded := append(append([]byte{}, jpg...), bytes.Repeat([]byte{0x42}, 6*1024)...)
	if _, err := w.Write(padded); err != nil {
		t.Fatalf("Write padded entry: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zw.Close: %v", err)
	}
	origBytes := zipBuf.Bytes()
	if !bytes.Contains(origBytes, []byte("comment-v1")) {
		t.Fatal("expected comment-v1 in zip bytes")
	}
	if err := os.WriteFile(cbzPath, origBytes, 0o600); err != nil {
		t.Fatalf("WriteFile commented.cbz: %v", err)
	}
	t1 := time.Date(2026, 12, 21, 12, 0, 0, 100_000_000, time.UTC)
	if err := os.Chtimes(cbzPath, t1, t1); err != nil {
		t.Fatalf("Chtimes t1: %v", err)
	}
	fp1, err := scanner.PartialFingerprint(bytes.NewReader(origBytes), int64(len(origBytes)))
	if err != nil {
		t.Fatalf("PartialFingerprint v1: %v", err)
	}
	commentFile := &storage.AuthorizedAssetFile{
		AssetID:        "ast-comment",
		VolumeID:       "vol-comment",
		RootPathBytes:  []byte(root),
		RootState:      string(domain.LibraryRootStateOnline),
		RelPathBytes:   []byte("commented.cbz"),
		RelPathDisplay: "commented.cbz",
		FileSize:       int64(len(origBytes)),
		Format:         domain.MediaFormatCBZ,
		DigestKind:     domain.DigestKindXXH364Partial,
		Digest:         fp1,
		PageCount:      1,
	}
	commentSvc, err := NewPageService(stubPageReadTx{file: commentFile}, PageServiceOptions{})
	if err != nil {
		t.Fatalf("NewPageService comment: %v", err)
	}
	cs1, err := commentSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-comment")
	if err != nil {
		t.Fatalf("OpenVolumeFile comment v1: %v", err)
	}
	_ = cs1.Content.Close()

	editedBytes := bytes.Replace(origBytes, []byte("comment-v1"), []byte("comment-v2"), 1)
	fp2, err := scanner.PartialFingerprint(bytes.NewReader(editedBytes), int64(len(editedBytes)))
	if err != nil {
		t.Fatalf("PartialFingerprint v2: %v", err)
	}
	if fp1 != fp2 {
		t.Fatalf("test setup expected unchanged partial fingerprint across ZIP comment edit: %s != %s", fp1, fp2)
	}
	if err := os.WriteFile(cbzPath, editedBytes, 0o600); err != nil {
		t.Fatalf("WriteFile edited commented.cbz: %v", err)
	}
	t2 := t1.Add(150 * time.Millisecond)
	if err := os.Chtimes(cbzPath, t2, t2); err != nil {
		t.Fatalf("Chtimes t2: %v", err)
	}
	cs2, err := commentSvc.OpenVolumeFile(context.Background(), testPagePrincipal(), "vol-comment")
	if err != nil {
		t.Fatalf("OpenVolumeFile comment v2: %v", err)
	}
	_ = cs2.Content.Close()
	if cs2.ETag == cs1.ETag {
		t.Fatalf("expected weak ETag to change on observed comment edit + mtime advance, stayed %q", cs1.ETag)
	}
}

func TestPageService_Tier1PreservesJXLAndAVIFBytesAndRejectsConversion(t *testing.T) {
	jxlBytes := []byte{0xFF, 0x0A, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C}
	avifBytes := []byte("\x00\x00\x00\x18ftypavif\x00\x00\x00\x00avifmif1")

	file := buildTestPageFixture(t, []struct {
		name      string
		data      []byte
		encrypted bool
	}{
		{"001.jxl", jxlBytes, false},
		{"002.avif", avifBytes, false},
	})

	svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	cases := []struct {
		page      int
		mediaType string
		want      []byte
	}{
		{page: 1, mediaType: "image/jxl", want: jxlBytes},
		{page: 2, mediaType: "image/avif", want: avifBytes},
	}

	manifest, err := svc.ListVolumePages(context.Background(), testPagePrincipal(), "vol-1")
	if err != nil {
		t.Fatalf("ListVolumePages: %v", err)
	}
	if len(manifest) != len(cases) {
		t.Fatalf("manifest len = %d, want %d", len(manifest), len(cases))
	}

	for i, tc := range cases {
		if manifest[i].MediaType != tc.mediaType {
			t.Fatalf("manifest[%d].MediaType = %q, want %q", i, manifest[i].MediaType, tc.mediaType)
		}
		stream, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", tc.page, app.PageReadOptions{})
		if err != nil {
			t.Fatalf("OpenVolumePage(%d): %v", tc.page, err)
		}
		got, readErr := io.ReadAll(stream.Body)
		closeErr := stream.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("page %d read/close: read=%v close=%v", tc.page, readErr, closeErr)
		}
		if stream.Converted || stream.MediaType != tc.mediaType || !bytes.Equal(got, tc.want) {
			t.Fatalf("page %d = (converted=%v mediaType=%q len=%d), want (false %q len=%d) byte-exact",
				tc.page, stream.Converted, stream.MediaType, len(got), tc.mediaType, len(tc.want))
		}
		if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", tc.page, app.PageReadOptions{Convert: "png"}); !errors.Is(err, app.ErrUnsupportedMediaType) {
			t.Fatalf("page %d convert=png err = %v, want ErrUnsupportedMediaType", tc.page, err)
		}
	}
}

func TestPageService_HeadOnlyRevalidatesAndReturnsMetadataWithoutBody(t *testing.T) {
	jpg := makeTestJPEGBytes(t, 32, 24)
	file := buildTestPageFixture(t, []struct {
		name      string
		data      []byte
		encrypted bool
	}{
		{"001.jpg", jpg, false},
	})
	svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	getStream, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("GET OpenVolumePage: %v", err)
	}
	_ = getStream.Body.Close()

	headStream, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{HeadOnly: true})
	if err != nil {
		t.Fatalf("HEAD OpenVolumePage: %v", err)
	}
	if headStream.Body != nil {
		_ = headStream.Body.Close()
		t.Fatal("HEAD OpenVolumePage must return nil Body when no conversion is needed")
	}
	if headStream.ETag != getStream.ETag || headStream.MediaType != getStream.MediaType ||
		headStream.SizeBytes != getStream.SizeBytes ||
		headStream.Width == nil || getStream.Width == nil || *headStream.Width != *getStream.Width ||
		headStream.Height == nil || getStream.Height == nil || *headStream.Height != *getStream.Height {
		t.Fatalf("HEAD metadata mismatch: head=%+v get=%+v", headStream, getStream)
	}

	notMod, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{
		IfNoneMatch: getStream.ETag,
		HeadOnly:    true,
	})
	if err != nil || !notMod.NotModified || notMod.Body != nil {
		t.Fatalf("HEAD 304 = (%+v, %v), want NotModified with nil Body", notMod, err)
	}

	// Mutating the file on disk must fail HEAD revalidation.
	fullPath := filepath.Join(string(file.RootPathBytes), string(file.RelPathBytes))
	if err := os.WriteFile(fullPath, []byte("corrupted"), 0o600); err != nil {
		t.Fatalf("mutate fixture: %v", err)
	}
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), "vol-1", 1, app.PageReadOptions{HeadOnly: true}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("HEAD stale source = %v, want ErrNotFound", err)
	}
}
