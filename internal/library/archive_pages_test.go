package library

import (
	"bytes"
	"context"
	"errors"
	stdimage "image"
	"image/color"
	"image/png"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/image/bmp"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

func copyArchiveFixture(t *testing.T, srcPath, dstDir, dstRel string) string {
	t.Helper()
	data, err := os.ReadFile(srcPath)
	if err != nil {
		t.Fatalf("read fixture %s: %v", srcPath, err)
	}
	return writeFixtureFile(t, dstDir, dstRel, data)
}

func makeCountingOpener(openHandles *atomic.Int64, onClose func(rawPath []byte)) func(context.Context, []byte) (PageReadAtCloser, error) {
	return func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := paths.OpenRaw(rawPath)
		if err != nil {
			return nil, err
		}
		if openHandles != nil {
			openHandles.Add(1)
		}
		clonedPath := slices.Clone(rawPath)
		return &countingPageFile{
			f:       f,
			path:    clonedPath,
			counter: openHandles,
			onClose: onClose,
		}, nil
	}
}

type countingPageFile struct {
	f       *os.File
	path    []byte
	counter *atomic.Int64
	onClose func(rawPath []byte)
	once    sync.Once
	err     error
}

func (c *countingPageFile) ReadAt(p []byte, off int64) (int, error) { return c.f.ReadAt(p, off) }
func (c *countingPageFile) Stat() (os.FileInfo, error)              { return c.f.Stat() }
func (c *countingPageFile) Close() error {
	c.once.Do(func() {
		c.err = c.f.Close()
		if c.counter != nil {
			c.counter.Add(-1)
		}
		if c.onClose != nil {
			c.onClose(c.path)
		}
	})
	return c.err
}

func makeTestBMPBytes(t *testing.T, c color.RGBA) []byte {
	t.Helper()
	const w, h = 4, 4
	img := stdimage.NewRGBA(stdimage.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := bmp.Encode(&buf, img); err != nil {
		t.Fatalf("bmp.Encode: %v", err)
	}
	return buf.Bytes()
}

func newTestArchivePageEnv(t *testing.T, capacity, maxWaiters int, cacheMaxBytes int64) (*container.DecoderLimiter, *extractcache.Service, *ArchiveOpener, *atomic.Int64) {
	t.Helper()
	reg := newTestAllFormatsRegistry(t)
	limiter := newTestLimiter(t, container.DecoderLimiterConfig{
		Capacity:    capacity,
		MaxWaiters:  maxWaiters,
		WaitTimeout: testOpenerWaitTimeout,
	})
	var cache *extractcache.Service
	if cacheMaxBytes > 0 {
		cache = newTestExtractCache(t, cacheMaxBytes, 2)
	}
	var openHandles atomic.Int64
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      reg,
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile:     makeCountingOpener(&openHandles, nil),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	return limiter, cache, opener, &openHandles
}

func TestArchivePageService_DefaultFailsClosedAndAuthBeforeOpen(t *testing.T) {
	root := t.TempDir()
	cbrPath := copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cbr"), root, "book.cbr")
	cb7Path := copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cb7"), root, "book.cb7")
	cbrBytes, err := os.ReadFile(cbrPath)
	if err != nil {
		t.Fatalf("read cbr: %v", err)
	}
	cb7Bytes, err := os.ReadFile(cb7Path)
	if err != nil {
		t.Fatalf("read cb7: %v", err)
	}

	cbrFile := makeAuthorizedAssetFile(t, "ast-cbr", root, "book.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
	cb7File := makeAuthorizedAssetFile(t, "ast-cb7", root, "book.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)

	for _, tc := range []struct {
		name      string
		file      *storage.AuthorizedAssetFile
		wantBytes []byte
	}{
		{"cbr", cbrFile, cbrBytes},
		{"cb7", cb7File, cb7Bytes},
	} {
		t.Run("default-no-opener/"+tc.name, func(t *testing.T) {
			var fileOpens atomic.Int64
			svc, err := NewPageService(stubPageReadTx{file: tc.file}, PageServiceOptions{
				OpenFile: makeCountingOpener(&fileOpens, nil),
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			if _, err := svc.ListVolumePages(context.Background(), testPagePrincipal(), tc.file.VolumeID); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, container.ErrUnsupported) {
				t.Fatalf("ListVolumePages = %v, want ErrNotFound+ErrUnsupported", err)
			}
			if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), tc.file.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, container.ErrUnsupported) {
				t.Fatalf("OpenVolumePage = %v, want ErrNotFound+ErrUnsupported", err)
			}
			if got := fileOpens.Load(); got != 0 {
				t.Fatalf("expected 0 file opens when opener absent, got %d", got)
			}

			// Original seekable file download remains unchanged and returns exact bytes.
			dl, err := svc.OpenVolumeFile(context.Background(), testPagePrincipal(), tc.file.VolumeID)
			if err != nil {
				t.Fatalf("OpenVolumeFile: %v", err)
			}
			got, readErr := io.ReadAll(dl.Content)
			closeErr := dl.Content.Close()
			if readErr != nil || closeErr != nil {
				t.Fatalf("download read/close: read=%v close=%v", readErr, closeErr)
			}
			if !bytes.Equal(got, tc.wantBytes) {
				t.Fatalf("download bytes mismatch: got %d want %d", len(got), len(tc.wantBytes))
			}
		})
	}

	// Denied, absent, unauthorized, invalid-convert, and pre-canceled requests must never open files.
	limiter, cache, opener, openHandles := newTestArchivePageEnv(t, 2, 4, 4<<20)
	var authOpens atomic.Int64
	for _, tc := range []struct {
		name      string
		tx        stubPageReadTx
		principal *domain.Principal
		volID     string
		convert   string
		cancel    bool
		wantErr   error
	}{
		{"nil-principal", stubPageReadTx{file: cbrFile}, nil, "vol-ast-cbr", "", false, app.ErrUnauthorized},
		{"blank-volume", stubPageReadTx{file: cbrFile}, testPagePrincipal(), " ", "", false, app.ErrInvalidInput},
		{"invalid-convert", stubPageReadTx{file: cbrFile}, testPagePrincipal(), "vol-ast-cbr", "webp", false, app.ErrInvalidInput},
		{"canceled-ctx", stubPageReadTx{file: cbrFile}, testPagePrincipal(), "vol-ast-cbr", "", true, context.Canceled},
		{"forbidden-tx", stubPageReadTx{err: app.ErrForbidden}, testPagePrincipal(), "vol-ast-cbr", "", false, app.ErrForbidden},
		{"missing-asset", stubPageReadTx{file: nil}, testPagePrincipal(), "vol-ast-cbr", "", false, app.ErrNotFound},
	} {
		t.Run("reject-before-open/"+tc.name, func(t *testing.T) {
			svc, err := NewPageService(tc.tx, PageServiceOptions{
				ArchiveOpener: opener,
				OpenFile:      makeCountingOpener(&authOpens, nil),
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			ctx := context.Background()
			if tc.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if tc.convert == "" {
				if _, err := svc.ListVolumePages(ctx, tc.principal, tc.volID); !errors.Is(err, tc.wantErr) {
					t.Fatalf("ListVolumePages = %v, want %v", err, tc.wantErr)
				}
			}
			if _, err := svc.OpenVolumePage(ctx, tc.principal, tc.volID, 1, app.PageReadOptions{Convert: tc.convert}); !errors.Is(err, tc.wantErr) {
				t.Fatalf("OpenVolumePage = %v, want %v", err, tc.wantErr)
			}
			if authOpens.Load() != 0 || openHandles.Load() != 0 {
				t.Fatalf("expected 0 opens, got authOpens=%d openHandles=%d", authOpens.Load(), openHandles.Load())
			}
		})
	}
	// Also verify CBZ works identically on the default constructor path (no ArchiveOpener).
	cbzFile := buildTestPageFixture(t, []struct {
		name      string
		data      []byte
		encrypted bool
	}{
		{"001.jpg", makeTestJPEGBytes(t, 4, 6), false},
	})
	cbzSvc, err := NewPageService(stubPageReadTx{file: cbzFile}, PageServiceOptions{})
	if err != nil {
		t.Fatalf("NewPageService cbz: %v", err)
	}
	if m, err := cbzSvc.ListVolumePages(context.Background(), testPagePrincipal(), cbzFile.VolumeID); err != nil || len(m) != 1 {
		t.Fatalf("CBZ default ListVolumePages = (%d, %v), want 1/nil", len(m), err)
	}

	assertNoLeakedResources(t, limiter, cache, openHandles)
}

func TestArchivePageService_ImageMetadataSniffingJXLAndRealConversion(t *testing.T) {
	limiter, cache, _, openHandles := newTestArchivePageEnv(t, 1, 2, 8<<20)

	cases := []struct {
		name   string
		rel    string
		format domain.MediaFormat
		base   container.Format
		solid  bool
	}{
		{"direct-cbr", "direct-images.cbr", domain.MediaFormatCBR, rar.Format(), false},
		{"solid-cbr", "solid-images.cbr", domain.MediaFormatCBR, rar.Format(), true},
		{"direct-cb7", "direct-images.cb7", domain.MediaFormatCB7, sevenzip.Format(), false},
		{"solid-cb7", "solid-images.cb7", domain.MediaFormatCB7, sevenzip.Format(), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			srcPath := filepath.Join("testdata", "archive-pages", tc.rel)
			fullPath := copyArchiveFixture(t, srcPath, root, tc.rel)
			rawArchive, err := os.ReadFile(fullPath)
			if err != nil {
				t.Fatalf("read %s: %v", fullPath, err)
			}
			_, gtPages, _, _, _, gtPayloads := readFixtureGroundTruth(t, tc.base, rawArchive)
			if len(gtPages) != 5 {
				t.Fatalf("expected 5 ground truth pages, got %d", len(gtPages))
			}

			file := makeAuthorizedAssetFile(t, "ast-"+tc.name, root, tc.rel, tc.format, domain.DigestKindXXH364Partial, nil)
			var visits atomic.Int64
			wrapped := tc.base
			if tc.solid {
				origVisit := tc.base.VisitSolid
				wrapped.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
					visits.Add(1)
					return origVisit(ctx, ra, size, maxBytes, visit)
				}
			}
			reg := container.NewFormatRegistry()
			if err := reg.Register(cbz.Format()); err != nil {
				t.Fatalf("register cbz: %v", err)
			}
			if err := reg.Register(wrapped); err != nil {
				t.Fatalf("register %s: %v", wrapped.Name, err)
			}
			var openCount atomic.Int64
			baseCountOpen := makeCountingOpener(openHandles, nil)
			localOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:      reg,
				Limiter:      limiter,
				ExtractCache: cache,
				OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
					openCount.Add(1)
					return baseCountOpen(ctx, rawPath)
				},
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}

			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
				ArchiveOpener:  localOpener,
				ConvertWorkers: 1,
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			if err := svc.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer svc.Stop()

			// Manifest uses header metadata only (nullable dimensions, no solid extraction).
			manifest, err := svc.ListVolumePages(context.Background(), testPagePrincipal(), file.VolumeID)
			if err != nil {
				t.Fatalf("ListVolumePages: %v", err)
			}
			if len(manifest) != 5 {
				t.Fatalf("manifest len = %d, want 5", len(manifest))
			}
			if tc.solid && visits.Load() != 0 {
				t.Fatalf("solid manifest must not extract, visits=%d", visits.Load())
			}
			if got := openCount.Load(); got != 1 {
				t.Fatalf("manifest must inspect archive once without per-page opens, opens=%d", got)
			}
			wantHeaderTypes := []string{"image/jpeg", "image/png", "image/jxl", "image/avif", "image/jpeg"}
			for i, entry := range manifest {
				if entry.Number != i+1 || entry.FileName != gtPages[i].Name || entry.MediaType != wantHeaderTypes[i] || entry.SizeBytes != gtPages[i].Size {
					t.Errorf("manifest[%d] = %+v, want num=%d name=%q type=%q size=%d", i, entry, i+1, gtPages[i].Name, wantHeaderTypes[i], gtPages[i].Size)
				}
				if entry.Width != nil || entry.Height != nil {
					t.Errorf("manifest[%d] expected nil dimensions on header-only listing, got %v x %v", i, entry.Width, entry.Height)
				}
			}

			// Raw opens sniff media type, probe dimensions, and preserve exact bytes (including JXL/AVIF).
			wantOpen := []struct {
				mediaType string
				w, h      int
			}{
				{"image/jpeg", 4, 6},
				{"image/png", 6, 4},
				{"image/jxl", 0, 0},
				{"image/avif", 0, 0},
				{"image/png", 5, 7}, // misnamed 005.jpg sniffed as PNG
			}
			var rawETags [5]string
			for i, want := range wantOpen {
				pageNum := i + 1
				s, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, pageNum, app.PageReadOptions{})
				if err != nil {
					t.Fatalf("OpenVolumePage(%d): %v", pageNum, err)
				}
				body, readErr := io.ReadAll(s.Body)
				closeErr := s.Body.Close()
				if readErr != nil || closeErr != nil {
					t.Fatalf("page %d read/close: read=%v close=%v", pageNum, readErr, closeErr)
				}
				if s.Converted || s.PageNumber != pageNum || s.FileName != gtPages[i].Name || s.MediaType != want.mediaType || s.SizeBytes != gtPages[i].Size {
					t.Errorf("page %d meta = %+v, want type=%q size=%d", pageNum, s, want.mediaType, gtPages[i].Size)
				}
				if !bytes.Equal(body, gtPayloads[gtPages[i].Index]) {
					t.Errorf("page %d bytes mismatch", pageNum)
				}
				if want.w > 0 {
					if s.Width == nil || s.Height == nil || *s.Width != want.w || *s.Height != want.h {
						t.Errorf("page %d dims = (%v, %v), want %dx%d", pageNum, s.Width, s.Height, want.w, want.h)
					}
				} else if s.Width != nil || s.Height != nil {
					t.Errorf("page %d expected nil dims for %s, got (%v, %v)", pageNum, want.mediaType, s.Width, s.Height)
				}
				if !strings.HasPrefix(s.ETag, `"`) || !strings.HasSuffix(s.ETag, `"`) {
					t.Errorf("page %d expected strong ETag, got %q", pageNum, s.ETag)
				}
				rawETags[i] = s.ETag

				// Conditional 304 on matching ETag.
				reval, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, pageNum, app.PageReadOptions{
					IfNoneMatch: s.ETag,
				})
				if err != nil || !reval.NotModified || reval.Body != nil || reval.ETag != s.ETag {
					t.Errorf("page %d conditional reval = (%+v, %v), want 304", pageNum, reval, err)
				}
			}

			// JXL and AVIF reject convert=png with ErrUnsupportedMediaType even with If-None-Match: *.
			for _, pageNum := range []int{3, 4} {
				if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, pageNum, app.PageReadOptions{
					Convert:     "png",
					IfNoneMatch: "*",
				}); !errors.Is(err, app.ErrUnsupportedMediaType) {
					t.Errorf("page %d convert=png with If-None-Match:* = %v, want ErrUnsupportedMediaType", pageNum, err)
				}
			}

			// Real bounded conversion on capacity-1 limiter (no nested permits!) for 001.jpg -> PNG.
			conv, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{
				Convert: "png",
			})
			if err != nil {
				t.Fatalf("OpenVolumePage(1, convert=png): %v", err)
			}
			pngBytes, readErr := io.ReadAll(conv.Body)
			closeErr := conv.Body.Close()
			if readErr != nil || closeErr != nil {
				t.Fatalf("converted read/close: read=%v close=%v", readErr, closeErr)
			}
			if !conv.Converted || conv.MediaType != "image/png" || conv.Width == nil || *conv.Width != 4 || conv.Height == nil || *conv.Height != 6 {
				t.Fatalf("converted meta = %+v, want Converted=true image/png 4x6", conv)
			}
			if conv.ETag == rawETags[0] {
				t.Fatalf("expected converted ETag to differ from raw ETag %q", rawETags[0])
			}
			decoded, err := png.Decode(bytes.NewReader(pngBytes))
			if err != nil || decoded.Bounds().Dx() != 4 || decoded.Bounds().Dy() != 6 {
				t.Fatalf("invalid converted PNG: bounds=%v err=%v", decoded, err)
			}

			// Already-PNG page returns as-stored bytes without conversion.
			pngAsIs, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 2, app.PageReadOptions{
				Convert: "png",
			})
			if err != nil {
				t.Fatalf("OpenVolumePage(2, convert=png): %v", err)
			}
			asIsBytes, _ := io.ReadAll(pngAsIs.Body)
			_ = pngAsIs.Body.Close()
			if pngAsIs.Converted || !bytes.Equal(asIsBytes, gtPayloads[gtPages[1].Index]) {
				t.Fatalf("page 2 convert=png should return as-stored PNG bytes")
			}

			// Solid archive traversed at most once across manifest, raw opens, and conversion.
			if tc.solid && visits.Load() != 1 {
				t.Fatalf("expected 1 solid traversal, got %d", visits.Load())
			}

			// Original file download still returns exact raw archive bytes.
			dl, err := svc.OpenVolumeFile(context.Background(), testPagePrincipal(), file.VolumeID)
			if err != nil {
				t.Fatalf("OpenVolumeFile: %v", err)
			}
			gotArchive, _ := io.ReadAll(dl.Content)
			_ = dl.Content.Close()
			if !bytes.Equal(gotArchive, rawArchive) {
				t.Fatalf("OpenVolumeFile bytes mismatch")
			}

			// Out-of-range page with If-None-Match:* returns ErrNotFound, not 304.
			if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 6, app.PageReadOptions{IfNoneMatch: "*"}); !errors.Is(err, app.ErrNotFound) {
				t.Fatalf("out-of-range with If-None-Match:* = %v, want ErrNotFound", err)
			}

			assertNoLeakedResources(t, limiter, cache, openHandles)
		})
	}
}

func TestArchivePageService_ParityDuplicatesAndSuppression(t *testing.T) {
	limiter, cache, opener, openHandles := newTestArchivePageEnv(t, 2, 4, 8<<20)

	cases := []struct {
		name       string
		srcPath    string
		rel        string
		format     domain.MediaFormat
		base       container.Format
		suppressed []int
	}{
		{"rar-non-solid", filepath.Join("..", "container", "rar", "testdata", "non-solid-control.cbr"), "ns.cbr", domain.MediaFormatCBR, rar.Format(), []int{1}},
		{"rar-non-solid-compressed", filepath.Join("..", "container", "rar", "testdata", "non-solid-compressed.cbr"), "nsc.cbr", domain.MediaFormatCBR, rar.Format(), nil},
		{"rar-solid", filepath.Join("..", "container", "rar", "testdata", "solid-control.cbr"), "solid.cbr", domain.MediaFormatCBR, rar.Format(), []int{0}},
		{"rar-dups-direct", filepath.Join("..", "container", "rar", "testdata", "duplicate-names.cbr"), "dups.cbr", domain.MediaFormatCBR, rar.Format(), []int{0}},
		{"rar-dups-solid", filepath.Join("..", "container", "rar", "testdata", "solid-duplicates.cbr"), "sdups.cbr", domain.MediaFormatCBR, rar.Format(), []int{0}},
		{"rar-empty", filepath.Join("..", "container", "rar", "testdata", "empty-only.cbr"), "empty.cbr", domain.MediaFormatCBR, rar.Format(), nil},
		{"cb7-non-solid", filepath.Join("..", "container", "sevenzip", "testdata", "non-solid-control.cb7"), "ns.cb7", domain.MediaFormatCB7, sevenzip.Format(), []int{0}},
		{"cb7-solid-deflate", filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"), "solid.cb7", domain.MediaFormatCB7, sevenzip.Format(), nil},
		{"cb7-dups-solid", filepath.Join("..", "container", "sevenzip", "testdata", "solid-dups.cb7"), "sdups.cb7", domain.MediaFormatCB7, sevenzip.Format(), []int{0}},
		{"cb7-mixed", filepath.Join("..", "container", "sevenzip", "testdata", "mixed-streams.cb7"), "mixed.cb7", domain.MediaFormatCB7, sevenzip.Format(), []int{1}},
		{"cb7-empty", filepath.Join("..", "container", "sevenzip", "testdata", "empty-only.cb7"), "empty.cb7", domain.MediaFormatCB7, sevenzip.Format(), nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			fullPath := copyArchiveFixture(t, tc.srcPath, root, tc.rel)
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				t.Fatalf("read %s: %v", fullPath, err)
			}
			_, gtPages, _, _, _, gtPayloads := readFixtureGroundTruth(t, tc.base, raw)

			// First verify unsuppressed parity.
			fileAll := makeAuthorizedAssetFile(t, "ast-all-"+tc.name, root, tc.rel, tc.format, domain.DigestKindXXH364Partial, nil)
			svcAll, err := NewPageService(stubPageReadTx{file: fileAll}, PageServiceOptions{ArchiveOpener: opener})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			manifestAll, err := svcAll.ListVolumePages(context.Background(), testPagePrincipal(), fileAll.VolumeID)
			if err != nil {
				t.Fatalf("ListVolumePages(all): %v", err)
			}
			if len(manifestAll) != len(gtPages) {
				t.Fatalf("manifestAll len = %d, want %d", len(manifestAll), len(gtPages))
			}
			for i, p := range gtPages {
				if manifestAll[i].Number != i+1 || manifestAll[i].FileName != p.Name || manifestAll[i].SizeBytes != p.Size {
					t.Errorf("manifestAll[%d] = %+v, want num=%d name=%q size=%d", i, manifestAll[i], i+1, p.Name, p.Size)
				}
				s, err := svcAll.OpenVolumePage(context.Background(), testPagePrincipal(), fileAll.VolumeID, i+1, app.PageReadOptions{})
				if err != nil {
					t.Fatalf("OpenVolumePage(all, %d): %v", i+1, err)
				}
				got, readErr := io.ReadAll(s.Body)
				closeErr := s.Body.Close()
				if readErr != nil || closeErr != nil {
					t.Fatalf("page %d read/close: %v / %v", i+1, readErr, closeErr)
				}
				if !bytes.Equal(got, gtPayloads[p.Index]) {
					t.Errorf("page %d bytes mismatch (ordinal %d)", i+1, p.Index)
				}
			}

			// Then verify suppression skips suppressed pages and renumbers visible pages 1..N consecutively.
			if len(tc.suppressed) > 0 {
				fileSup := makeAuthorizedAssetFile(t, "ast-sup-"+tc.name, root, tc.rel, tc.format, domain.DigestKindXXH364Partial, tc.suppressed)
				svcSup, err := NewPageService(stubPageReadTx{file: fileSup}, PageServiceOptions{ArchiveOpener: opener})
				if err != nil {
					t.Fatalf("NewPageService(sup): %v", err)
				}
				supSet := make(map[int]bool, len(tc.suppressed))
				for _, idx := range tc.suppressed {
					supSet[idx] = true
				}
				var wantVisible []container.Entry
				for i, p := range gtPages {
					if !supSet[i] {
						wantVisible = append(wantVisible, p)
					}
				}
				manifestSup, err := svcSup.ListVolumePages(context.Background(), testPagePrincipal(), fileSup.VolumeID)
				if err != nil {
					t.Fatalf("ListVolumePages(sup): %v", err)
				}
				if len(manifestSup) != len(wantVisible) {
					t.Fatalf("manifestSup len = %d, want %d", len(manifestSup), len(wantVisible))
				}
				for i, p := range wantVisible {
					if manifestSup[i].Number != i+1 || manifestSup[i].FileName != p.Name {
						t.Errorf("manifestSup[%d] = %+v, want num=%d name=%q", i, manifestSup[i], i+1, p.Name)
					}
					s, err := svcSup.OpenVolumePage(context.Background(), testPagePrincipal(), fileSup.VolumeID, i+1, app.PageReadOptions{})
					if err != nil {
						t.Fatalf("OpenVolumePage(sup, %d): %v", i+1, err)
					}
					got, _ := io.ReadAll(s.Body)
					_ = s.Body.Close()
					if !bytes.Equal(got, gtPayloads[p.Index]) {
						t.Errorf("suppressed page %d bytes mismatch (want ordinal %d)", i+1, p.Index)
					}
				}
				if _, err := svcSup.OpenVolumePage(context.Background(), testPagePrincipal(), fileSup.VolumeID, len(wantVisible)+1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) {
					t.Fatalf("past-visible page err = %v, want ErrNotFound", err)
				}
			}

			assertNoLeakedResources(t, limiter, cache, openHandles)
		})
	}
}

func TestArchivePageService_SharedColdAndWarmCacheWithPoolWaitSync(t *testing.T) {
	cases := []struct {
		name    string
		srcPath string
		rel     string
		format  domain.MediaFormat
		base    container.Format
	}{
		{"solid-cbr", filepath.Join("..", "container", "rar", "testdata", "solid-control.cbr"), "solid.cbr", domain.MediaFormatCBR, rar.Format()},
		{"solid-cb7", filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"), "solid.cb7", domain.MediaFormatCB7, sevenzip.Format()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			fullPath := copyArchiveFixture(t, tc.srcPath, root, tc.rel)
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				t.Fatalf("read %s: %v", fullPath, err)
			}
			_, gtPages, _, _, _, gtPayloads := readFixtureGroundTruth(t, tc.base, raw)

			// Capacity 2 allows the cold visitor and caller 2's initial inspection to avoid deadlocking
			// while proving caller 2 actually enters Pool.wait before caller 1 is canceled or gate opens.
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 4, WaitTimeout: testOpenerWaitTimeout})
			cache := newTestExtractCache(t, 4<<20, 2)

			var visits atomic.Int64
			enteredVisit := make(chan struct{}, 1)
			releaseVisit := make(chan struct{})
			wrapped := tc.base
			origVisit := tc.base.VisitSolid
			wrapped.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				if visits.Add(1) == 1 {
					enteredVisit <- struct{}{}
					select {
					case <-releaseVisit:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return origVisit(ctx, ra, size, maxBytes, visit)
			}
			reg := container.NewFormatRegistry()
			if err := reg.Register(cbz.Format()); err != nil {
				t.Fatalf("register cbz: %v", err)
			}
			if err := reg.Register(wrapped); err != nil {
				t.Fatalf("register %s: %v", wrapped.Name, err)
			}

			var openHandles atomic.Int64
			baseOpen := makeCountingOpener(&openHandles, nil)

			var inspectCloses atomic.Int64
			ctx2 := newWaitSignalContext(context.Background())
			opener1, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:      reg,
				Limiter:      limiter,
				ExtractCache: cache,
				OpenFile:     baseOpen,
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener 1: %v", err)
			}
			opener2, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:      reg,
				Limiter:      limiter,
				ExtractCache: cache,
				OpenFile: makeCountingOpener(&openHandles, func(_ []byte) {
					// OpenMember closes the verified source handle immediately before acquireSolidLease.
					if inspectCloses.Add(1) == 2 {
						ctx2.arm()
					}
				}),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener 2: %v", err)
			}

			file := makeAuthorizedAssetFile(t, "ast-shared-"+tc.name, root, tc.rel, tc.format, domain.DigestKindXXH364Partial, nil)
			svc1, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: opener1})
			if err != nil {
				t.Fatalf("NewPageService 1: %v", err)
			}
			svc2, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: opener2})
			if err != nil {
				t.Fatalf("NewPageService 2: %v", err)
			}

			type pageRes struct {
				data []byte
				err  error
			}
			res1Ch := make(chan pageRes, 1)
			res2Ch := make(chan pageRes, 1)

			ctx1, cancel1 := context.WithCancel(context.Background())
			go func() {
				s, err := svc1.OpenVolumePage(ctx1, testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
				if err != nil {
					res1Ch <- pageRes{err: err}
					return
				}
				b, rerr := io.ReadAll(s.Body)
				cerr := s.Body.Close()
				res1Ch <- pageRes{data: b, err: errors.Join(rerr, cerr)}
			}()

			waitOpenerSignal(t, enteredVisit, "cold visitor entered")

			go func() {
				s, err := svc2.OpenVolumePage(ctx2, testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
				if err != nil {
					res2Ch <- pageRes{err: err}
					return
				}
				b, rerr := io.ReadAll(s.Body)
				cerr := s.Body.Close()
				res2Ch <- pageRes{data: b, err: errors.Join(rerr, cerr)}
			}()

			waitOpenerSignalOrDone(t, ctx2.joined, res2Ch, "caller 2 entered extractcache Pool.wait")
			// Cancel initiating caller while caller 2 is confirmed waiting inside Pool.wait.
			cancel1()
			r1 := recvOpenerBounded(t, res1Ch, "caller 1 canceled")
			if !errors.Is(r1.err, context.Canceled) {
				t.Fatalf("caller 1 err = %v, want context.Canceled", r1.err)
			}

			close(releaseVisit)
			r2 := recvOpenerBounded(t, res2Ch, "caller 2 result")
			if r2.err != nil {
				t.Fatalf("caller 2 failed: %v", r2.err)
			}
			if !bytes.Equal(r2.data, gtPayloads[gtPages[0].Index]) {
				t.Fatalf("caller 2 bytes mismatch")
			}

			// Warm follow-up reuses the cached generation without a second traversal.
			warm, err := svc1.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("warm OpenVolumePage: %v", err)
			}
			warmBytes, readErr := io.ReadAll(warm.Body)
			closeErr := warm.Body.Close()
			if readErr != nil || closeErr != nil {
				t.Fatalf("warm read/close: %v / %v", readErr, closeErr)
			}
			if !bytes.Equal(warmBytes, gtPayloads[gtPages[0].Index]) {
				t.Fatalf("warm bytes mismatch")
			}
			if got := visits.Load(); got != 1 {
				t.Fatalf("expected 1 total solid traversal, got %d", got)
			}

			assertNoLeakedResources(t, limiter, cache, &openHandles)
		})
	}
}

func TestArchivePageService_EqualStatReplacementNoFalse304OrStaleConversion(t *testing.T) {
	front := bytes.Repeat([]byte("F"), 5000)
	bmpA := makeTestBMPBytes(t, color.RGBA{R: 220, G: 20, B: 20, A: 255})
	bmpB := makeTestBMPBytes(t, color.RGBA{R: 20, G: 200, B: 40, A: 255})
	if len(bmpA) != len(bmpB) || bytes.Equal(bmpA, bmpB) {
		t.Fatalf("expected distinct equal-size BMPs: %d vs %d", len(bmpA), len(bmpB))
	}
	end := bytes.Repeat([]byte("E"), 5000)

	cases := []struct {
		name   string
		rel    string
		format domain.MediaFormat
		dataA  []byte
		dataB  []byte
	}{
		{
			name:   "direct-rar4-stored",
			rel:    "replace.cbr",
			format: domain.MediaFormatCBR,
			dataA:  buildStoredRAR4(front, bmpA, end),
			dataB:  buildStoredRAR4(front, bmpB, end),
		},
		{
			name:   "direct-cb7-stored",
			rel:    "replace.cb7",
			format: domain.MediaFormatCB7,
			dataA:  buildStoredCB7(front, bmpA, end),
			dataB:  buildStoredCB7(front, bmpB, end),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.dataA) != len(tc.dataB) {
				t.Fatalf("expected equal archive lengths: %d != %d", len(tc.dataA), len(tc.dataB))
			}
			root := t.TempDir()
			fullPath := writeFixtureFile(t, root, tc.rel, tc.dataA)
			fixedTime := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
			if err := os.Chtimes(fullPath, fixedTime, fixedTime); err != nil {
				t.Fatalf("Chtimes A: %v", err)
			}
			infoA, err := os.Stat(fullPath)
			if err != nil {
				t.Fatalf("stat A: %v", err)
			}

			file := makeAuthorizedAssetFile(t, "ast-rep-"+tc.name, root, tc.rel, tc.format, domain.DigestKindXXH364Partial, nil)
			partialA := file.Digest
			partialB, err := scanner.PartialFingerprint(bytes.NewReader(tc.dataB), int64(len(tc.dataB)))
			if err != nil {
				t.Fatalf("PartialFingerprint B: %v", err)
			}
			if partialA != partialB {
				t.Fatalf("expected identical partial fingerprint across equal-stat replacement: %s != %s", partialA, partialB)
			}

			limiter, cache, opener, openHandles := newTestArchivePageEnv(t, 2, 4, 0)
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
				ArchiveOpener:  opener,
				ConvertWorkers: 1,
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			if err := svc.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer svc.Stop()

			// Read raw and converted version A.
			rawA, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("OpenVolumePage raw A: %v", err)
			}
			gotA, _ := io.ReadAll(rawA.Body)
			_ = rawA.Body.Close()
			if !bytes.Equal(gotA, bmpA) {
				t.Fatalf("raw A bytes mismatch")
			}

			convA, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
			if err != nil {
				t.Fatalf("OpenVolumePage conv A: %v", err)
			}
			pngA, _ := io.ReadAll(convA.Body)
			_ = convA.Body.Close()

			// Overwrite in place preserving inode, size, mode, mtime, and partial fingerprint.
			f, err := os.OpenFile(fullPath, os.O_WRONLY, 0)
			if err != nil {
				t.Fatalf("open in-place: %v", err)
			}
			if _, err := f.WriteAt(tc.dataB, 0); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt B: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close B: %v", err)
			}
			if err := os.Chtimes(fullPath, fixedTime, fixedTime); err != nil {
				t.Fatalf("Chtimes B: %v", err)
			}
			infoB, err := os.Stat(fullPath)
			if err != nil {
				t.Fatalf("stat B: %v", err)
			}
			if !os.SameFile(infoA, infoB) || infoA.Size() != infoB.Size() || !infoA.ModTime().Equal(infoB.ModTime()) || infoA.Mode() != infoB.Mode() {
				t.Fatalf("failed to preserve stat identity across replacement")
			}

			// Old raw ETag MUST NOT produce a false 304; must return B bytes and a new ETag.
			rawB, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{
				IfNoneMatch: rawA.ETag,
			})
			if err != nil {
				t.Fatalf("OpenVolumePage raw B: %v", err)
			}
			if rawB.NotModified {
				t.Fatalf("stale equal-stat/equal-partial replacement returned false 304")
			}
			gotB, _ := io.ReadAll(rawB.Body)
			_ = rawB.Body.Close()
			if !bytes.Equal(gotB, bmpB) || rawB.ETag == rawA.ETag {
				t.Fatalf("expected B bytes and distinct ETag: sameETag=%v", rawB.ETag == rawA.ETag)
			}

			// Mid-flight replacement between Inspect and OpenMember fails stale without leaking bytes.
			var midOpens atomic.Int64
			midOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats: newTestAllFormatsRegistry(t),
				Limiter: limiter,
				OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
					if midOpens.Add(1) == 2 {
						// Rewrite back to A with identical stat & partial digest between Inspect and OpenMember.
						rf, rerr := os.OpenFile(fullPath, os.O_WRONLY, 0)
						if rerr != nil {
							return nil, rerr
						}
						if _, werr := rf.WriteAt(tc.dataA, 0); werr != nil {
							_ = rf.Close()
							return nil, werr
						}
						if cerr := rf.Close(); cerr != nil {
							return nil, cerr
						}
						if cerr := os.Chtimes(fullPath, fixedTime, fixedTime); cerr != nil {
							return nil, cerr
						}
					}
					return makeCountingOpener(openHandles, nil)(ctx, rawPath)
				},
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener mid: %v", err)
			}
			midSvc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: midOpener})
			if err != nil {
				t.Fatalf("NewPageService mid: %v", err)
			}
			if _, err := midSvc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, ErrArchiveStale) || !errors.Is(err, extractcache.ErrStaleSource) {
				t.Fatalf("mid-flight replacement err = %v, want ErrNotFound+ErrArchiveStale+ErrStaleSource", err)
			}
			// Restore B for subsequent conversion assertion.
			rf, err := os.OpenFile(fullPath, os.O_WRONLY, 0)
			if err != nil {
				t.Fatalf("restore B open: %v", err)
			}
			if _, err := rf.WriteAt(tc.dataB, 0); err != nil {
				_ = rf.Close()
				t.Fatalf("restore B write: %v", err)
			}
			_ = rf.Close()
			if err := os.Chtimes(fullPath, fixedTime, fixedTime); err != nil {
				t.Fatalf("restore B chtimes: %v", err)
			}

			// Converted request MUST NOT return cached PNG A or false 304.
			convB, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{
				Convert:     "png",
				IfNoneMatch: convA.ETag,
			})
			if err != nil {
				t.Fatalf("OpenVolumePage conv B: %v", err)
			}
			if convB.NotModified || convB.ETag == convA.ETag {
				t.Fatalf("expected fresh converted representation for B, got NotModified=%v sameETag=%v", convB.NotModified, convB.ETag == convA.ETag)
			}
			pngB, _ := io.ReadAll(convB.Body)
			_ = convB.Body.Close()
			imgB, err := png.Decode(bytes.NewReader(pngB))
			if err != nil {
				t.Fatalf("decode png B: %v", err)
			}
			r, g, _, _ := imgB.At(0, 0).RGBA()
			if g <= r {
				t.Fatalf("expected green pixel from B, got r=%d g=%d (pngA==pngB: %v)", r, g, bytes.Equal(pngA, pngB))
			}

			assertNoLeakedResources(t, limiter, cache, openHandles)
		})
	}
}

func TestArchivePageService_ConversionReleaseBeforeWaitSnapshotReuseAndTimeout(t *testing.T) {
	root := t.TempDir()
	fullPath := copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "solid-images.cb7"), root, "solid-images.cb7")
	rawArchive, err := os.ReadFile(fullPath)
	if err != nil {
		t.Fatalf("read solid-images.cb7: %v", err)
	}
	_, gtPages, _, _, _, gtPayloads := readFixtureGroundTruth(t, sevenzip.Format(), rawArchive)

	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: 2, WaitTimeout: testOpenerWaitTimeout})
	cache := newTestExtractCache(t, 4<<20, 2)
	var openHandles atomic.Int64

	origFile := makeAuthorizedAssetFile(t, "ast-conv", root, "solid-images.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
	file1 := cloneAuthorizedAssetFile(origFile)
	file2 := cloneAuthorizedAssetFile(origFile)
	origAssetID := origFile.AssetID
	origRoot := slices.Clone(origFile.RootPathBytes)
	origRel := slices.Clone(origFile.RelPathBytes)

	var workerOpenFiles atomic.Int64
	var workerSolidReopens atomic.Int64
	var caller2Closes atomic.Int64
	var sawActive, sawPinned int
	var sawHandles int64
	var stateMu sync.Mutex
	workerAtGate := make(chan struct{}, 2)
	releaseWorker := make(chan struct{})
	ctx2 := newWaitSignalContext(withArchiveTestRole(context.Background(), "caller2"))

	baseSevenZip := sevenzip.Format()
	wrappedSevenZip := baseSevenZip
	origListSolid := baseSevenZip.ListSolid
	wrappedSevenZip.ListSolid = func(ctx context.Context, ra io.ReaderAt, size int64) ([]container.Entry, error) {
		if archiveTestRole(ctx) == "worker" {
			workerSolidReopens.Add(1)
		}
		return origListSolid(ctx, ra, size)
	}
	convReg := container.NewFormatRegistry()
	if err := convReg.Register(cbz.Format()); err != nil {
		t.Fatalf("register cbz: %v", err)
	}
	if err := convReg.Register(rar.Format()); err != nil {
		t.Fatalf("register rar: %v", err)
	}
	if err := convReg.Register(wrappedSevenZip); err != nil {
		t.Fatalf("register wrapped sevenzip: %v", err)
	}

	baseOpen := makeCountingOpener(&openHandles, func(_ []byte) {})
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      convReg,
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
			role := archiveTestRole(ctx)
			if role == "worker" {
				if workerOpenFiles.Add(1) == 1 {
					stats := limiter.Stats()
					usage := cache.Budget().Usage()
					stateMu.Lock()
					sawActive = stats.Active
					sawPinned = usage.PinnedCount
					sawHandles = openHandles.Load()
					stateMu.Unlock()
					workerAtGate <- struct{}{}
					select {
					case <-releaseWorker:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return baseOpen(ctx, rawPath)
			}
			f, openErr := baseOpen(ctx, rawPath)
			if openErr != nil {
				return nil, openErr
			}
			if role == "caller2" {
				return &closeHookPageFile{
					PageReadAtCloser: f,
					onClose: func() {
						// On a warm solid cache hit, close #2 occurs in openSolidMember
						// immediately before acquireSolidLease; Done() is next called
						// only inside runBoundedConversion's wait select after joining.
						if caller2Closes.Add(1) == 2 {
							ctx2.arm()
						}
					},
				}, nil
			}
			return f, nil
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}

	tx := dynamicPageReadTx{
		selectFn: func(ctx context.Context, _ string) (*storage.AuthorizedAssetFile, error) {
			if archiveTestRole(ctx) == "caller2" {
				return file2, nil
			}
			return file1, nil
		},
	}

	svc, err := NewPageService(tx, PageServiceOptions{
		ArchiveOpener:       opener,
		ConvertWorkers:      1,
		ConvertMaxQueueSize: 1,
		ConvertWaitTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	// Conversion fails closed with ErrServiceBusy before Start.
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), origFile.VolumeID, 1, app.PageReadOptions{Convert: "png"}); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("convert before Start = %v, want ErrServiceBusy", err)
	}

	if err := svc.Start(withArchiveTestRole(t.Context(), "worker")); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer svc.Stop()

	cancelCtx, cancel := context.WithCancel(withArchiveTestRole(context.Background(), "caller1"))
	err1Ch := make(chan error, 1)
	type convOutcome struct {
		assetID   string
		converted bool
		width     *int
		height    *int
		data      []byte
		err       error
	}
	res2Ch := make(chan convOutcome, 1)

	go func() {
		_, err := svc.OpenVolumePage(cancelCtx, testPagePrincipal(), origFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		err1Ch <- err
	}()
	recvOpenerBounded(t, workerAtGate, "real conversion worker reached reopen gate")

	stateMu.Lock()
	gotActive, gotPinned, gotHandles := sawActive, sawPinned, sawHandles
	stateMu.Unlock()
	if gotActive != 0 || gotPinned != 0 || gotHandles != 0 {
		t.Errorf("expected permit, pin, and handle released before worker reopen, got active=%d pinned=%d handles=%d", gotActive, gotPinned, gotHandles)
	}

	go func() {
		s, err := svc.OpenVolumePage(ctx2, testPagePrincipal(), origFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		if err != nil {
			res2Ch <- convOutcome{err: err}
			return
		}
		b, rerr := io.ReadAll(s.Body)
		cerr := s.Body.Close()
		res2Ch <- convOutcome{
			assetID:   s.AssetID,
			converted: s.Converted,
			width:     s.Width,
			height:    s.Height,
			data:      b,
			err:       errors.Join(rerr, cerr),
		}
	}()

	// Deterministically wait until caller 2 has joined runBoundedConversion's wait select.
	recvOpenerBounded(t, ctx2.joined, "caller 2 joined shared conversion wait")
	if stats := limiter.Stats(); stats.Active != 0 {
		t.Fatalf("expected 0 active permits while callers wait on conversion, got %d", stats.Active)
	}
	if usage := cache.Budget().Usage(); usage.PinnedCount != 0 {
		t.Fatalf("expected 0 pinned cache entries while callers wait on conversion, got %d", usage.PinnedCount)
	}

	cancel()
	if err := recvOpenerBounded(t, err1Ch, "caller 1 cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("caller 1 err = %v, want context.Canceled", err)
	}

	// Mutate/reuse caller 1's entire AuthorizedAssetFile in place immediately after
	// cancellation and before releasing the worker to prove snapshot isolation.
	retiredAt := time.Date(2026, 12, 27, 1, 2, 3, 0, time.UTC)
	missingSince := time.Date(2026, 12, 27, 4, 5, 6, 0, time.UTC)
	file1.AssetID = "mutated-after-cancel"
	file1.VolumeID = "vol-mutated"
	file1.RootState = string(domain.LibraryRootStateOffline)
	file1.Format = domain.MediaFormatCBZ
	file1.DigestKind = domain.DigestKindXXH3128Full
	file1.Digest = "deadbeef"
	file1.FileSize = 1
	for i := range file1.RootPathBytes {
		file1.RootPathBytes[i] = 'X'
	}
	for i := range file1.RelPathBytes {
		file1.RelPathBytes[i] = 'Y'
	}
	file1.SuppressedPages = []int{0}
	file1.RetiredAt = &retiredAt
	file1.MissingSince = &missingSince

	close(releaseWorker)

	r2 := recvOpenerBounded(t, res2Ch, "caller 2 conversion")
	if r2.err != nil {
		t.Fatalf("caller 2 conversion err = %v", r2.err)
	}
	if !r2.converted || r2.assetID != origAssetID {
		t.Fatalf("caller 2 meta = (converted=%v assetID=%q), want (true, %q)", r2.converted, r2.assetID, origAssetID)
	}
	img2, err := png.Decode(bytes.NewReader(r2.data))
	if err != nil {
		t.Fatalf("decode caller 2 PNG: %v", err)
	}
	if img2.Bounds().Dx() != 4 || img2.Bounds().Dy() != 6 || r2.width == nil || r2.height == nil || *r2.width != 4 || *r2.height != 6 {
		t.Fatalf("caller 2 PNG dims = %dx%d (meta=%v x %v), want 4x6", img2.Bounds().Dx(), img2.Bounds().Dy(), r2.width, r2.height)
	}
	if got := workerSolidReopens.Load(); got != 1 {
		t.Fatalf("expected 1 shared real worker OpenMember reopen, got %d", got)
	}
	workerOpensAfterConv := workerOpenFiles.Load()

	// Restore file1 fields (still distinct from worker snapshot test above) and verify warm conversion hit.
	file1 = cloneAuthorizedAssetFile(origFile)
	if !bytes.Equal(origRoot, file1.RootPathBytes) || !bytes.Equal(origRel, file1.RelPathBytes) {
		t.Fatalf("origFile unexpectedly mutated")
	}
	cached, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), origFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
	if err != nil {
		t.Fatalf("cached conversion: %v", err)
	}
	cachedBytes, readErr := io.ReadAll(cached.Body)
	closeErr := cached.Body.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(cachedBytes, r2.data) {
		t.Fatalf("cached conversion mismatch: read=%v close=%v equal=%v", readErr, closeErr, bytes.Equal(cachedBytes, r2.data))
	}
	if got := workerSolidReopens.Load(); got != 1 {
		t.Fatalf("expected cached conversion hit (still 1 worker reopen), got %d", got)
	}
	if got := workerOpenFiles.Load(); got != workerOpensAfterConv {
		t.Fatalf("expected no additional worker file opens on warm conversion hit, got %d want %d", got, workerOpensAfterConv)
	}

	// Stale equal-stat/equal-partial source replacement after initial sniff and before worker reopen.
	front := bytes.Repeat([]byte("F"), 5000)
	bmpA := makeTestBMPBytes(t, color.RGBA{R: 220, G: 20, B: 20, A: 255})
	bmpB := makeTestBMPBytes(t, color.RGBA{R: 20, G: 200, B: 40, A: 255})
	end := bytes.Repeat([]byte("E"), 5000)
	dataA := buildStoredRAR4(front, bmpA, end)
	dataB := buildStoredRAR4(front, bmpB, end)
	if len(dataA) != len(dataB) {
		t.Fatalf("expected equal archive lengths: %d != %d", len(dataA), len(dataB))
	}
	stalePath := writeFixtureFile(t, root, "stale-worker.cbr", dataA)
	fixedTime := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	if err := os.Chtimes(stalePath, fixedTime, fixedTime); err != nil {
		t.Fatalf("Chtimes stale A: %v", err)
	}
	staleFile := makeAuthorizedAssetFile(t, "ast-stale-worker", root, "stale-worker.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)

	var staleWorkerReopens atomic.Int64
	staleWorkerGate := make(chan struct{}, 1)
	releaseStaleWorker := make(chan struct{})
	staleOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      newTestAllFormatsRegistry(t),
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
			if archiveTestRole(ctx) == "worker" && staleWorkerReopens.Add(1) == 1 {
				staleWorkerGate <- struct{}{}
				select {
				case <-releaseStaleWorker:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return baseOpen(ctx, rawPath)
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener stale: %v", err)
	}
	staleSvc, err := NewPageService(stubPageReadTx{file: staleFile}, PageServiceOptions{
		ArchiveOpener:       staleOpener,
		ConvertWorkers:      1,
		ConvertMaxQueueSize: 1,
		ConvertWaitTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPageService stale: %v", err)
	}
	if err := staleSvc.Start(withArchiveTestRole(t.Context(), "worker")); err != nil {
		t.Fatalf("staleSvc.Start: %v", err)
	}
	defer staleSvc.Stop()

	staleErrCh := make(chan error, 1)
	go func() {
		_, err := staleSvc.OpenVolumePage(withArchiveTestRole(context.Background(), "caller1"), testPagePrincipal(), staleFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		staleErrCh <- err
	}()
	recvOpenerBounded(t, staleWorkerGate, "stale worker reached reopen gate")

	rf, err := os.OpenFile(stalePath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open stale archive for replacement: %v", err)
	}
	if _, err := rf.WriteAt(dataB, 0); err != nil {
		_ = rf.Close()
		t.Fatalf("WriteAt stale B: %v", err)
	}
	if err := rf.Close(); err != nil {
		t.Fatalf("close stale B: %v", err)
	}
	if err := os.Chtimes(stalePath, fixedTime, fixedTime); err != nil {
		t.Fatalf("Chtimes stale B: %v", err)
	}
	close(releaseStaleWorker)

	if err := recvOpenerBounded(t, staleErrCh, "stale worker result"); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, ErrArchiveStale) || !errors.Is(err, extractcache.ErrStaleSource) {
		t.Fatalf("stale worker reopen err = %v, want ErrNotFound+ErrArchiveStale+ErrStaleSource", err)
	}

	// Follow-up conversion against the replaced archive succeeds with B's green pixels (nothing stale cached).
	freshB, err := staleSvc.OpenVolumePage(context.Background(), testPagePrincipal(), staleFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
	if err != nil {
		t.Fatalf("fresh B conversion: %v", err)
	}
	pngB, readErr := io.ReadAll(freshB.Body)
	closeErr = freshB.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("fresh B read/close: %v / %v", readErr, closeErr)
	}
	imgB, err := png.Decode(bytes.NewReader(pngB))
	if err != nil {
		t.Fatalf("decode fresh B png: %v", err)
	}
	if r, g, _, _ := imgB.At(0, 0).RGBA(); g <= r {
		t.Fatalf("expected green pixel from replaced archive B, got r=%d g=%d", r, g)
	}
	if got := staleWorkerReopens.Load(); got != 2 {
		t.Fatalf("expected 2 worker reopens (1 stale + 1 fresh), got %d", got)
	}
	staleSvc.Stop()

	// Timeout returns ErrServiceBusy while raw reads still succeed (even on capacity-1 limiter).
	copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cbr"), root, "timeout.cbr")
	timeoutFile := makeAuthorizedAssetFile(t, "ast-timeout", root, "timeout.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
	release2 := make(chan struct{})
	timeoutGate := make(chan struct{}, 1)
	var timeoutWorkerCalls atomic.Int64
	timeoutOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      newTestAllFormatsRegistry(t),
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
			if archiveTestRole(ctx) == "worker" {
				timeoutWorkerCalls.Add(1)
				timeoutGate <- struct{}{}
				select {
				case <-release2:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return baseOpen(ctx, rawPath)
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener timeout: %v", err)
	}
	timeoutSvc, err := NewPageService(stubPageReadTx{file: timeoutFile}, PageServiceOptions{
		ArchiveOpener:       timeoutOpener,
		ConvertWorkers:      1,
		ConvertMaxQueueSize: 1,
		ConvertWaitTimeout:  150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPageService timeout: %v", err)
	}
	if err := timeoutSvc.Start(withArchiveTestRole(t.Context(), "worker")); err != nil {
		t.Fatalf("timeoutSvc.Start: %v", err)
	}
	defer timeoutSvc.Stop()

	timeoutCh := make(chan error, 1)
	go func() {
		_, err := timeoutSvc.OpenVolumePage(context.Background(), testPagePrincipal(), timeoutFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		timeoutCh <- err
	}()
	recvOpenerBounded(t, timeoutGate, "timeout worker reached reopen gate")

	// Raw page read on solid-images.cb7 succeeds while timeoutSvc's conversion worker is busy.
	rawWhileBusy, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), origFile.VolumeID, 2, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("raw read while conversion busy: %v", err)
	}
	gotRaw, _ := io.ReadAll(rawWhileBusy.Body)
	_ = rawWhileBusy.Body.Close()
	if !bytes.Equal(gotRaw, gtPayloads[gtPages[1].Index]) {
		t.Fatalf("raw read bytes mismatch while conversion busy")
	}
	if err := recvOpenerBounded(t, timeoutCh, "conversion timeout"); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("conversion timeout err = %v, want ErrServiceBusy", err)
	}
	close(release2)
	timeoutSvc.Stop()
	if timeoutWorkerCalls.Load() != 1 {
		t.Fatalf("expected 1 timeout worker reopen, got %d", timeoutWorkerCalls.Load())
	}

	assertNoLeakedResources(t, limiter, cache, &openHandles)
}

type archiveTestRoleKey struct{}

func withArchiveTestRole(ctx context.Context, role string) context.Context {
	return context.WithValue(ctx, archiveTestRoleKey{}, role)
}

func archiveTestRole(ctx context.Context) string {
	role, _ := ctx.Value(archiveTestRoleKey{}).(string)
	return role
}

type dynamicPageReadTx struct {
	selectFn func(ctx context.Context, volumeID string) (*storage.AuthorizedAssetFile, error)
}

func (d dynamicPageReadTx) WithRepeatableReadTx(ctx context.Context, fn func(storage.ReadTx) error) error {
	file, err := d.selectFn(ctx, "")
	return fn(stubPageReadTxHandle{file: file, err: err})
}

type closeHookPageFile struct {
	PageReadAtCloser
	once    sync.Once
	onClose func()
}

func (c *closeHookPageFile) Stat() (os.FileInfo, error) {
	if s, ok := c.PageReadAtCloser.(pageStatReadAtCloser); ok {
		return s.Stat()
	}
	return nil, os.ErrInvalid
}

func (c *closeHookPageFile) Close() error {
	err := c.PageReadAtCloser.Close()
	c.once.Do(c.onClose)
	return err
}

func newFaultingRARRegistry(t *testing.T, onOpen func(openSeq int, index int, realRC io.ReadCloser) io.ReadCloser) *container.FormatRegistry {
	t.Helper()
	var openSeq atomic.Int64
	base := rar.Format()
	wrapped := base
	wrapped.Open = func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
		cr, err := base.Open(ra, size)
		if err != nil {
			return nil, err
		}
		return &faultingContainerReader{
			ContainerReader: cr,
			onOpen: func(index int, realRC io.ReadCloser) io.ReadCloser {
				seq := int(openSeq.Add(1))
				if onOpen != nil {
					return onOpen(seq, index, realRC)
				}
				return realRC
			},
		}, nil
	}
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatalf("register cbz: %v", err)
	}
	if err := reg.Register(wrapped); err != nil {
		t.Fatalf("register wrapped rar: %v", err)
	}
	return reg
}

type faultingContainerReader struct {
	container.ContainerReader
	onOpen func(index int, realRC io.ReadCloser) io.ReadCloser
}

func (f *faultingContainerReader) Open(index int) (io.ReadCloser, error) {
	rc, err := f.ContainerReader.Open(index)
	if err != nil {
		return nil, err
	}
	return f.onOpen(index, rc), nil
}

type faultingMemberReadCloser struct {
	rc              io.ReadCloser
	overridePayload []byte
	overrideOff     int
	maxChunk        int
	failAfterBytes  int64 // -1 disables read fault/panic
	panicVal        any
	readErr         error
	closeErr        error
	bytesRead       atomic.Int64
	faulted         atomic.Bool
}

func (f *faultingMemberReadCloser) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if f.maxChunk > 0 && len(p) > f.maxChunk {
		p = p[:f.maxChunk]
	}
	if f.failAfterBytes >= 0 {
		cur := f.bytesRead.Load()
		if cur >= f.failAfterBytes {
			f.faulted.Store(true)
			if f.panicVal != nil {
				panic(f.panicVal)
			}
			return 0, f.readErr
		}
		rem := f.failAfterBytes - cur
		if int64(len(p)) > rem {
			p = p[:rem]
		}
	}
	if f.overridePayload != nil {
		if f.overrideOff >= len(f.overridePayload) {
			return 0, io.EOF
		}
		n := copy(p, f.overridePayload[f.overrideOff:])
		f.overrideOff += n
		f.bytesRead.Add(int64(n))
		return n, nil
	}
	n, err := f.rc.Read(p)
	if n > 0 {
		f.bytesRead.Add(int64(n))
	}
	return n, err
}

func (f *faultingMemberReadCloser) Close() error {
	err := f.rc.Close()
	if f.closeErr != nil {
		return errors.Join(err, f.closeErr)
	}
	return err
}

func TestArchivePageService_PanicCleanupAndConcurrentBodyClose(t *testing.T) {
	root := t.TempDir()
	fullPath := copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cbr"), root, "direct.cbr")
	rawArchive, err := os.ReadFile(fullPath)
	if err != nil {
		t.Fatalf("read direct-images.cbr: %v", err)
	}
	_, gtPages, _, _, _, gtPayloads := readFixtureGroundTruth(t, rar.Format(), rawArchive)
	file := makeAuthorizedAssetFile(t, "ast-panic-close", root, "direct.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)

	t.Run("panic-initial-sniff-releases-permit-and-handle", func(t *testing.T) {
		var openHandles atomic.Int64
		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
		reg := newFaultingRARRegistry(t, func(seq int, _ int, realRC io.ReadCloser) io.ReadCloser {
			if seq == 1 {
				return &faultingMemberReadCloser{
					rc:             realRC,
					failAfterBytes: 0,
					panicVal:       "injected-initial-read-panic",
				}
			}
			return realRC
		})
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:  reg,
			Limiter:  limiter,
			OpenFile: makeCountingOpener(&openHandles, nil),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: opener})
		if err != nil {
			t.Fatalf("NewPageService: %v", err)
		}

		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
		}()
		if recovered != "injected-initial-read-panic" {
			t.Fatalf("recovered = %v, want injected-initial-read-panic", recovered)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)

		// Healthy follow-up succeeds on the same capacity-1 limiter.
		follow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
		if err != nil {
			t.Fatalf("follow-up open: %v", err)
		}
		got, readErr := io.ReadAll(follow.Body)
		closeErr := follow.Body.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, gtPayloads[gtPages[0].Index]) {
			t.Fatalf("follow-up mismatch: read=%v close=%v equal=%v", readErr, closeErr, bytes.Equal(got, gtPayloads[gtPages[0].Index]))
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})

	t.Run("panic-worker-reopen-releases-permit-and-handle", func(t *testing.T) {
		var openHandles atomic.Int64
		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
		reg := newFaultingRARRegistry(t, func(seq int, _ int, realRC io.ReadCloser) io.ReadCloser {
			if seq == 2 {
				return &faultingMemberReadCloser{
					rc:             realRC,
					failAfterBytes: 0,
					panicVal:       "injected-worker-read-panic",
				}
			}
			return realRC
		})
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:  reg,
			Limiter:  limiter,
			OpenFile: makeCountingOpener(&openHandles, nil),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
			ArchiveOpener:  opener,
			ConvertWorkers: 1,
		})
		if err != nil {
			t.Fatalf("NewPageService: %v", err)
		}
		if err := svc.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer svc.Stop()

		_, err = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		if err == nil || !strings.Contains(err.Error(), "panicked") {
			t.Fatalf("worker panic err = %v, want panic error", err)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)

		// Healthy raw and converted follow-ups succeed (panicked conversion was not cached).
		rawFollow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
		if err != nil {
			t.Fatalf("raw follow-up: %v", err)
		}
		rawBytes, readErr := io.ReadAll(rawFollow.Body)
		closeErr := rawFollow.Body.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(rawBytes, gtPayloads[gtPages[0].Index]) {
			t.Fatalf("raw follow-up mismatch: read=%v close=%v equal=%v", readErr, closeErr, bytes.Equal(rawBytes, gtPayloads[gtPages[0].Index]))
		}

		convFollow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		if err != nil {
			t.Fatalf("conv follow-up: %v", err)
		}
		pngBytes, readErr := io.ReadAll(convFollow.Body)
		closeErr = convFollow.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("conv follow-up read/close: %v / %v", readErr, closeErr)
		}
		if _, err := png.Decode(bytes.NewReader(pngBytes)); err != nil {
			t.Fatalf("decode follow-up png: %v", err)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})

	for _, tc := range []struct {
		name     string
		closeErr error
	}{
		{"concurrent-close-nil", nil},
		{"concurrent-close-error", errors.New("injected close failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var openHandles atomic.Int64
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
			var inject atomic.Bool
			inject.Store(tc.closeErr != nil)
			reg := newFaultingRARRegistry(t, func(_ int, _ int, realRC io.ReadCloser) io.ReadCloser {
				if inject.Swap(false) {
					return &faultingMemberReadCloser{
						rc:             realRC,
						failAfterBytes: -1,
						closeErr:       tc.closeErr,
					}
				}
				return realRC
			})
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:  reg,
				Limiter:  limiter,
				OpenFile: makeCountingOpener(&openHandles, nil),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: opener})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}

			s, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("OpenVolumePage: %v", err)
			}

			const goroutines = 8
			start := make(chan struct{})
			errs := make([]error, goroutines)
			var wg sync.WaitGroup
			for i := range goroutines {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-start
					errs[idx] = s.Body.Close()
				}(i)
			}
			close(start)
			wg.Wait()

			repeated := s.Body.Close()
			for i, got := range append(errs, repeated) {
				if tc.closeErr == nil {
					if got != nil {
						t.Errorf("close[%d] = %v, want nil", i, got)
					}
				} else if !errors.Is(got, tc.closeErr) {
					t.Errorf("close[%d] = %v, want %v", i, got, tc.closeErr)
				}
			}
			assertNoLeakedResources(t, limiter, nil, &openHandles)

			follow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("follow-up open: %v", err)
			}
			_ = follow.Body.Close()
			assertNoLeakedResources(t, limiter, nil, &openHandles)
		})
	}
}

func TestArchivePageService_MemberReadErrorPreservation(t *testing.T) {
	root := t.TempDir()
	fullPath := copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cbr"), root, "direct.cbr")
	rawArchive, err := os.ReadFile(fullPath)
	if err != nil {
		t.Fatalf("read direct-images.cbr: %v", err)
	}
	_, gtPages, _, _, _, gtPayloads := readFixtureGroundTruth(t, rar.Format(), rawArchive)
	jpgPayload := gtPayloads[gtPages[0].Index]
	if len(jpgPayload) < 128 {
		t.Fatalf("expected direct-images.cbr page 1 >= 128 bytes, got %d", len(jpgPayload))
	}
	file := makeAuthorizedAssetFile(t, "ast-read-err", root, "direct.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)

	faults := []struct {
		name      string
		injected  error
		wantApp   error
		forbidApp error
	}{
		{
			name:      "corrupt",
			injected:  container.ErrCorrupt,
			wantApp:   app.ErrNotFound,
			forbidApp: app.ErrUnsupportedMediaType,
		},
		{
			name:      "canceled",
			injected:  context.Canceled,
			wantApp:   context.Canceled,
			forbidApp: app.ErrNotFound,
		},
	}

	assertFault := func(t *testing.T, got error, injected, wantApp, forbidApp error) {
		t.Helper()
		if !errors.Is(got, wantApp) {
			t.Fatalf("err = %v, want app sentinel %v", got, wantApp)
		}
		if !errors.Is(got, injected) {
			t.Fatalf("err = %v, lost injected sentinel %v", got, injected)
		}
		if forbidApp != nil && errors.Is(got, forbidApp) {
			t.Fatalf("err = %v, must not match %v", got, forbidApp)
		}
		if errors.Is(got, app.ErrUnsupportedMediaType) {
			t.Fatalf("err = %v, must not be reclassified as ErrUnsupportedMediaType", got)
		}
	}

	for _, flt := range faults {
		t.Run("sniff-before-304/"+flt.name, func(t *testing.T) {
			var openHandles atomic.Int64
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
			var faultReader *faultingMemberReadCloser
			reg := newFaultingRARRegistry(t, func(seq int, _ int, realRC io.ReadCloser) io.ReadCloser {
				if seq == 1 {
					faultReader = &faultingMemberReadCloser{
						rc:             realRC,
						failAfterBytes: 0,
						readErr:        flt.injected,
					}
					return faultReader
				}
				return realRC
			})
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:  reg,
				Limiter:  limiter,
				OpenFile: makeCountingOpener(&openHandles, nil),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: opener})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}

			_, err = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{
				IfNoneMatch: "*",
			})
			assertFault(t, err, flt.injected, flt.wantApp, flt.forbidApp)
			if faultReader == nil || !faultReader.faulted.Load() {
				t.Fatalf("expected sniff-phase read fault to trigger")
			}
			assertNoLeakedResources(t, limiter, nil, &openHandles)

			follow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("follow-up open: %v", err)
			}
			got, _ := io.ReadAll(follow.Body)
			_ = follow.Body.Close()
			if !bytes.Equal(got, jpgPayload) {
				t.Fatalf("follow-up bytes mismatch")
			}
			assertNoLeakedResources(t, limiter, nil, &openHandles)
		})

		t.Run("dimension-probe-before-304/"+flt.name, func(t *testing.T) {
			var openHandles atomic.Int64
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
			var faultReader *faultingMemberReadCloser
			reg := newFaultingRARRegistry(t, func(seq int, _ int, realRC io.ReadCloser) io.ReadCloser {
				if seq == 1 {
					// 12 matches initialSniffBytes so SniffReaderBounded succeeds as JPEG
					// and probePageDimensionsReplay encounters the read fault.
					faultReader = &faultingMemberReadCloser{
						rc:             realRC,
						failAfterBytes: 12,
						readErr:        flt.injected,
					}
					return faultReader
				}
				return realRC
			})
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:  reg,
				Limiter:  limiter,
				OpenFile: makeCountingOpener(&openHandles, nil),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{ArchiveOpener: opener})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}

			_, err = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{
				IfNoneMatch: "*",
			})
			assertFault(t, err, flt.injected, flt.wantApp, flt.forbidApp)
			if faultReader == nil || !faultReader.faulted.Load() || faultReader.bytesRead.Load() != 12 {
				t.Fatalf("expected dimension-probe fault at 12 bytes, reader=%+v", faultReader)
			}
			assertNoLeakedResources(t, limiter, nil, &openHandles)

			follow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("follow-up open: %v", err)
			}
			_ = follow.Body.Close()
			assertNoLeakedResources(t, limiter, nil, &openHandles)
		})

		t.Run("convert-worker-header/"+flt.name, func(t *testing.T) {
			var openHandles atomic.Int64
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
			var faultReader *faultingMemberReadCloser
			reg := newFaultingRARRegistry(t, func(seq int, _ int, realRC io.ReadCloser) io.ReadCloser {
				if seq == 2 {
					faultReader = &faultingMemberReadCloser{
						rc:             realRC,
						failAfterBytes: 0,
						readErr:        flt.injected,
					}
					return faultReader
				}
				return realRC
			})
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:  reg,
				Limiter:  limiter,
				OpenFile: makeCountingOpener(&openHandles, nil),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
				ArchiveOpener:  opener,
				ConvertWorkers: 1,
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			if err := svc.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer svc.Stop()

			_, err = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
			assertFault(t, err, flt.injected, flt.wantApp, flt.forbidApp)
			if faultReader == nil || !faultReader.faulted.Load() {
				t.Fatalf("expected worker header-read fault to trigger")
			}
			assertNoLeakedResources(t, limiter, nil, &openHandles)

			follow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
			if err != nil {
				t.Fatalf("follow-up conversion: %v", err)
			}
			_ = follow.Body.Close()
			assertNoLeakedResources(t, limiter, nil, &openHandles)
		})

		t.Run("convert-worker-decode/"+flt.name, func(t *testing.T) {
			var openHandles atomic.Int64
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
			var faultReader *faultingMemberReadCloser
			failAt := int64(len(jpgPayload) - 8)
			reg := newFaultingRARRegistry(t, func(seq int, _ int, realRC io.ReadCloser) io.ReadCloser {
				if seq == 2 {
					// maxChunk=1 prevents jpeg.DecodeConfig's bufio.Reader from reading
					// the entire tiny fixture before decodePageImage starts.
					faultReader = &faultingMemberReadCloser{
						rc:             realRC,
						maxChunk:       1,
						failAfterBytes: failAt,
						readErr:        flt.injected,
					}
					return faultReader
				}
				return realRC
			})
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:  reg,
				Limiter:  limiter,
				OpenFile: makeCountingOpener(&openHandles, nil),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
				ArchiveOpener:  opener,
				ConvertWorkers: 1,
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			if err := svc.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer svc.Stop()

			_, err = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
			assertFault(t, err, flt.injected, flt.wantApp, flt.forbidApp)
			if faultReader == nil || !faultReader.faulted.Load() || faultReader.bytesRead.Load() != failAt {
				t.Fatalf("expected worker decode-phase fault at %d bytes, reader=%+v", failAt, faultReader)
			}
			assertNoLeakedResources(t, limiter, nil, &openHandles)

			follow, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
			if err != nil {
				t.Fatalf("follow-up conversion: %v", err)
			}
			_ = follow.Body.Close()
			assertNoLeakedResources(t, limiter, nil, &openHandles)
		})
	}

	t.Run("truncated-eof-preserves-nullable-dims-and-unsupported-media", func(t *testing.T) {
		var openHandles atomic.Int64
		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
		truncated := slices.Clone(jpgPayload[:24])
		reg := newFaultingRARRegistry(t, func(_ int, _ int, realRC io.ReadCloser) io.ReadCloser {
			return &faultingMemberReadCloser{
				rc:              realRC,
				overridePayload: truncated,
				failAfterBytes:  -1,
			}
		})
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:  reg,
			Limiter:  limiter,
			OpenFile: makeCountingOpener(&openHandles, nil),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
			ArchiveOpener:  opener,
			ConvertWorkers: 1,
		})
		if err != nil {
			t.Fatalf("NewPageService: %v", err)
		}
		if err := svc.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer svc.Stop()

		raw, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{})
		if err != nil {
			t.Fatalf("raw truncated open: %v", err)
		}
		body, readErr := io.ReadAll(raw.Body)
		closeErr := raw.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("truncated read/close: %v / %v", readErr, closeErr)
		}
		if raw.MediaType != "image/jpeg" || raw.Width != nil || raw.Height != nil || !bytes.Equal(body, truncated) {
			t.Fatalf("truncated meta/bytes = (type=%q w=%v h=%v len=%d), want image/jpeg nil nil len=%d", raw.MediaType, raw.Width, raw.Height, len(body), len(truncated))
		}
		reval, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{
			IfNoneMatch: raw.ETag,
		})
		if err != nil || !reval.NotModified || reval.Body != nil {
			t.Fatalf("truncated conditional reval = (%+v, %v), want 304", reval, err)
		}
		_, err = svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		if !errors.Is(err, app.ErrUnsupportedMediaType) || errors.Is(err, container.ErrCorrupt) {
			t.Fatalf("truncated convert err = %v, want ErrUnsupportedMediaType without ErrCorrupt", err)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})
}

func TestArchivePageService_ErrorsSaturationAndClosedCache(t *testing.T) {
	root := t.TempDir()
	copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cbr"), root, "direct.cbr")
	copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "solid-images.cb7"), root, "solid.cb7")
	copyArchiveFixture(t, filepath.Join("..", "container", "rar", "testdata", "encrypted-entry.cbr"), root, "enc.cbr")

	directFile := makeAuthorizedAssetFile(t, "ast-dir", root, "direct.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
	solidFile := makeAuthorizedAssetFile(t, "ast-sol", root, "solid.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
	encFile := makeAuthorizedAssetFile(t, "ast-enc", root, "enc.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)

	// 1. Admission saturation (immediate refusal) maps to ErrServiceBusy preserving ErrDecoderSaturated, then recovers.
	reg := newTestAllFormatsRegistry(t)
	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
	var openHandles atomic.Int64
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:  reg,
		Limiter:  limiter,
		OpenFile: makeCountingOpener(&openHandles, nil),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	dirSvc, err := NewPageService(stubPageReadTx{file: directFile}, PageServiceOptions{ArchiveOpener: opener})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	// Hold the sole permit via an open direct member stream.
	held, err := dirSvc.OpenVolumePage(context.Background(), testPagePrincipal(), directFile.VolumeID, 1, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("initial open: %v", err)
	}
	if _, err := dirSvc.ListVolumePages(context.Background(), testPagePrincipal(), directFile.VolumeID); !errors.Is(err, app.ErrServiceBusy) || !errors.Is(err, container.ErrDecoderSaturated) {
		t.Fatalf("saturated ListVolumePages = %v, want ErrServiceBusy+ErrDecoderSaturated", err)
	}
	if _, err := dirSvc.OpenVolumePage(context.Background(), testPagePrincipal(), directFile.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrServiceBusy) || !errors.Is(err, container.ErrDecoderSaturated) {
		t.Fatalf("saturated OpenVolumePage = %v, want ErrServiceBusy+ErrDecoderSaturated", err)
	}
	if err := held.Body.Close(); err != nil {
		t.Fatalf("close held stream: %v", err)
	}
	// Healthy follow-up succeeds after permit release.
	follow, err := dirSvc.OpenVolumePage(context.Background(), testPagePrincipal(), directFile.VolumeID, 2, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("follow-up open: %v", err)
	}
	_ = follow.Body.Close()

	// 2. Solid archive without extract cache: header-only manifest succeeds, member open fails closed preserving ErrExtractionRequired.
	solNoCacheSvc, err := NewPageService(stubPageReadTx{file: solidFile}, PageServiceOptions{ArchiveOpener: opener})
	if err != nil {
		t.Fatalf("NewPageService solNoCache: %v", err)
	}
	if manifest, err := solNoCacheSvc.ListVolumePages(context.Background(), testPagePrincipal(), solidFile.VolumeID); err != nil || len(manifest) != 5 {
		t.Fatalf("solid manifest without cache = (%d, %v), want 5/nil", len(manifest), err)
	}
	if _, err := solNoCacheSvc.OpenVolumePage(context.Background(), testPagePrincipal(), solidFile.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, container.ErrExtractionRequired) {
		t.Fatalf("solid open without cache = %v, want ErrNotFound+ErrExtractionRequired", err)
	}

	// 3. Closed extraction cache maps to ErrServiceBusy preserving ErrShutdown.
	closedCache := newTestExtractCache(t, 4<<20, 1)
	if err := closedCache.Close(); err != nil {
		t.Fatalf("closedCache.Close: %v", err)
	}
	closedOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      reg,
		Limiter:      limiter,
		ExtractCache: closedCache,
		OpenFile:     makeCountingOpener(&openHandles, nil),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener closed: %v", err)
	}
	closedSvc, err := NewPageService(stubPageReadTx{file: solidFile}, PageServiceOptions{ArchiveOpener: closedOpener})
	if err != nil {
		t.Fatalf("NewPageService closed: %v", err)
	}
	if _, err := closedSvc.OpenVolumePage(context.Background(), testPagePrincipal(), solidFile.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrServiceBusy) || !errors.Is(err, extractcache.ErrShutdown) {
		t.Fatalf("closed cache open = %v, want ErrServiceBusy+ErrShutdown", err)
	}

	// 4. Encrypted entry maps to ErrNotFound preserving ErrEncrypted.
	encSvc, err := NewPageService(stubPageReadTx{file: encFile}, PageServiceOptions{ArchiveOpener: opener})
	if err != nil {
		t.Fatalf("NewPageService enc: %v", err)
	}
	if _, err := encSvc.OpenVolumePage(context.Background(), testPagePrincipal(), encFile.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, container.ErrEncrypted) {
		t.Fatalf("encrypted open = %v, want ErrNotFound+ErrEncrypted", err)
	}

	// 5. Missing file on disk maps to ErrNotFound preserving os.ErrNotExist.
	missingFile := cloneAuthorizedAssetFile(directFile)
	missingFile.RelPathBytes = []byte("does-not-exist.cbr")
	missingSvc, err := NewPageService(stubPageReadTx{file: missingFile}, PageServiceOptions{ArchiveOpener: opener})
	if err != nil {
		t.Fatalf("NewPageService missing: %v", err)
	}
	if _, err := missingSvc.OpenVolumePage(context.Background(), testPagePrincipal(), missingFile.VolumeID, 1, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file open = %v, want ErrNotFound+ErrNotExist", err)
	}

	assertNoLeakedResources(t, limiter, nil, &openHandles)
}

func TestClassifyArchiveOpenerError(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantApp  error
		wantOrig error
	}{
		{"canceled", context.Canceled, context.Canceled, context.Canceled},
		{"deadline", context.DeadlineExceeded, context.DeadlineExceeded, context.DeadlineExceeded},
		{"invalid-input", app.ErrInvalidInput, app.ErrInvalidInput, app.ErrInvalidInput},
		{"unsupported-media", app.ErrUnsupportedMediaType, app.ErrUnsupportedMediaType, app.ErrUnsupportedMediaType},
		{"decoder-saturated", container.ErrDecoderSaturated, app.ErrServiceBusy, container.ErrDecoderSaturated},
		{"decoder-wait-timeout", container.ErrDecoderWaitTimeout, app.ErrServiceBusy, container.ErrDecoderWaitTimeout},
		{"cache-queue-full", extractcache.ErrQueueFull, app.ErrServiceBusy, extractcache.ErrQueueFull},
		{"cache-wait-timeout", extractcache.ErrWaitTimeout, app.ErrServiceBusy, extractcache.ErrWaitTimeout},
		{"cache-capacity", extractcache.ErrCapacity, app.ErrServiceBusy, extractcache.ErrCapacity},
		{"cache-shutdown", extractcache.ErrShutdown, app.ErrServiceBusy, extractcache.ErrShutdown},
		{"cache-not-running", extractcache.ErrNotRunning, app.ErrServiceBusy, extractcache.ErrNotRunning},
		{"stale", ErrArchiveStale, app.ErrNotFound, extractcache.ErrStaleSource},
		{"suppressed", ErrArchivePageSuppressed, app.ErrNotFound, ErrArchivePageSuppressed},
		{"format-mismatch", ErrArchiveFormatMismatch, app.ErrNotFound, ErrArchiveFormatMismatch},
		{"corrupt", container.ErrCorrupt, app.ErrNotFound, container.ErrCorrupt},
		{"encrypted", container.ErrEncrypted, app.ErrNotFound, container.ErrEncrypted},
		{"entry-not-found", container.ErrEntryNotFound, app.ErrNotFound, container.ErrEntryNotFound},
		{"extraction-required", ErrArchiveCacheUnavailable, app.ErrNotFound, container.ErrExtractionRequired},
		{"not-exist", os.ErrNotExist, app.ErrNotFound, os.ErrNotExist},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyArchiveOpenerError(tc.err)
			if !errors.Is(got, tc.wantApp) {
				t.Errorf("classify(%v) = %v, want app sentinel %v", tc.err, got, tc.wantApp)
			}
			if !errors.Is(got, tc.wantOrig) {
				t.Errorf("classify(%v) = %v, lost original sentinel %v", tc.err, got, tc.wantOrig)
			}
		})
	}
}
