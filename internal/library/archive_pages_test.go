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

func makeTestBMPBytes(t *testing.T, w, h int, c color.RGBA) []byte {
	t.Helper()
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
	bmpA := makeTestBMPBytes(t, 4, 4, color.RGBA{R: 220, G: 20, B: 20, A: 255})
	bmpB := makeTestBMPBytes(t, 4, 4, color.RGBA{R: 20, G: 200, B: 40, A: 255})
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
	pngOut := makeTestPNGBytes(t, 4, 6)

	limiter, cache, opener, openHandles := newTestArchivePageEnv(t, 1, 2, 4<<20)
	file := makeAuthorizedAssetFile(t, "ast-conv", root, "solid-images.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)

	var calls atomic.Int32
	started := make(chan int, 4)
	release := make(chan struct{})
	var sawFileID string
	var sawActive, sawPinned int
	var mu sync.Mutex

	svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
		ArchiveOpener:       opener,
		ConvertWorkers:      1,
		ConvertMaxQueueSize: 1,
		ConvertWaitTimeout:  200 * time.Millisecond,
		ConvertFunc: func(ctx context.Context, snap *storage.AuthorizedAssetFile, pageNum int, _ string, _ int64) ([]byte, int, int, error) {
			calls.Add(1)
			stats := limiter.Stats()
			usage := cache.Budget().Usage()
			mu.Lock()
			sawFileID = snap.AssetID
			sawActive = stats.Active
			sawPinned = usage.PinnedCount
			mu.Unlock()
			started <- pageNum
			select {
			case <-release:
				return pngOut, 4, 6, nil
			case <-ctx.Done():
				return nil, 0, 0, ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}

	// Conversion fails closed with ErrServiceBusy before Start.
	if _, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"}); !errors.Is(err, app.ErrServiceBusy) {
		t.Fatalf("convert before Start = %v, want ErrServiceBusy", err)
	}

	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer svc.Stop()

	cancelCtx, cancel := context.WithCancel(context.Background())
	err1Ch := make(chan error, 1)
	res2Ch := make(chan struct {
		data []byte
		err  error
	}, 1)

	go func() {
		_, err := svc.OpenVolumePage(cancelCtx, testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		err1Ch <- err
	}()
	if got := recvOpenerBounded(t, started, "worker started page 1"); got != 1 {
		t.Fatalf("expected worker to start page 1, got %d", got)
	}

	// Mutate caller's AssetID after worker started; snapshot must be isolated.
	origID := file.AssetID
	file.AssetID = "mutated-after-enqueue"

	mu.Lock()
	gotID, gotActive, gotPinned := sawFileID, sawActive, sawPinned
	mu.Unlock()
	if gotID != origID {
		t.Errorf("worker saw mutated AssetID %q, want snapshot %q", gotID, origID)
	}
	if gotActive != 0 || gotPinned != 0 {
		t.Errorf("expected stream/pin released before worker wait, got active=%d pinned=%d", gotActive, gotPinned)
	}

	// Restore AssetID so caller 2 joins the exact same conversion key.
	file.AssetID = origID
	go func() {
		s, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		if err != nil {
			res2Ch <- struct {
				data []byte
				err  error
			}{err: err}
			return
		}
		b, rerr := io.ReadAll(s.Body)
		cerr := s.Body.Close()
		res2Ch <- struct {
			data []byte
			err  error
		}{data: b, err: errors.Join(rerr, cerr)}
	}()

	time.Sleep(25 * time.Millisecond)
	cancel()
	if err := recvOpenerBounded(t, err1Ch, "caller 1 cancel"); !errors.Is(err, context.Canceled) {
		t.Fatalf("caller 1 err = %v, want context.Canceled", err)
	}
	close(release)
	r2 := recvOpenerBounded(t, res2Ch, "caller 2 conversion")
	if r2.err != nil || !bytes.Equal(r2.data, pngOut) {
		t.Fatalf("caller 2 = (len=%d err=%v), want exact pngOut", len(r2.data), r2.err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 shared conversion call, got %d", calls.Load())
	}

	// Warm conversion reuse.
	cached, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 1, app.PageReadOptions{Convert: "png"})
	if err != nil {
		t.Fatalf("cached conversion: %v", err)
	}
	_ = cached.Body.Close()
	if calls.Load() != 1 {
		t.Fatalf("expected cached conversion hit (still 1 call), got %d", calls.Load())
	}

	// Timeout returns ErrServiceBusy while raw reads still succeed (even on capacity-1 limiter).
	copyArchiveFixture(t, filepath.Join("testdata", "archive-pages", "direct-images.cbr"), root, "timeout.cbr")
	timeoutFile := makeAuthorizedAssetFile(t, "ast-timeout", root, "timeout.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
	release2 := make(chan struct{})
	var secondPhase atomic.Bool
	timeoutSvc, err := NewPageService(stubPageReadTx{file: timeoutFile}, PageServiceOptions{
		ArchiveOpener:       opener,
		ConvertWorkers:      1,
		ConvertMaxQueueSize: 1,
		ConvertWaitTimeout:  150 * time.Millisecond,
		ConvertFunc: func(ctx context.Context, _ *storage.AuthorizedAssetFile, pageNum int, _ string, _ int64) ([]byte, int, int, error) {
			secondPhase.Store(true)
			started <- pageNum
			select {
			case <-release2:
				return pngOut, 4, 6, nil
			case <-ctx.Done():
				return nil, 0, 0, ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatalf("NewPageService timeout: %v", err)
	}
	if err := timeoutSvc.Start(t.Context()); err != nil {
		t.Fatalf("timeoutSvc.Start: %v", err)
	}
	defer timeoutSvc.Stop()

	timeoutCh := make(chan error, 1)
	go func() {
		_, err := timeoutSvc.OpenVolumePage(context.Background(), testPagePrincipal(), timeoutFile.VolumeID, 1, app.PageReadOptions{Convert: "png"})
		timeoutCh <- err
	}()
	if got := recvOpenerBounded(t, started, "worker started timeout page 1"); got != 1 {
		t.Fatalf("expected worker to start page 1, got %d", got)
	}
	// Raw page read on solid-images.cb7 succeeds while timeoutSvc's conversion worker is busy.
	rawWhileBusy, err := svc.OpenVolumePage(context.Background(), testPagePrincipal(), file.VolumeID, 2, app.PageReadOptions{})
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
	if !secondPhase.Load() {
		t.Fatalf("expected timeout worker to execute")
	}

	assertNoLeakedResources(t, limiter, cache, openHandles)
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
