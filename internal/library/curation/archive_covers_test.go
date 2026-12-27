package curation_test

import (
	"bytes"
	"context"
	"errors"
	"image/color"
	"image/jpeg"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/image/purego"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/library/curation"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

const testArchiveCoverTimeout = 5 * time.Second

type stubCoverReadTx struct {
	storage.ReadTx
	storage.CatalogueRepository
	files          []storage.AuthorizedAssetFile
	preferred      *storage.AuthorizedAssetFile
	listErr        error
	selectErr      error
	filesByVol     map[string][]storage.AuthorizedAssetFile
	preferredByVol map[string]*storage.AuthorizedAssetFile
}

func (s stubCoverReadTx) WithRepeatableReadTx(_ context.Context, fn func(tx storage.ReadTx) error) error {
	return fn(s)
}

func (s stubCoverReadTx) Catalogue() storage.CatalogueRepository {
	return s
}

func (s stubCoverReadTx) ListAuthorizedVolumeAssetFiles(_ context.Context, _ storage.CatalogueReadScope, volumeID string) ([]storage.AuthorizedAssetFile, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	if s.filesByVol != nil {
		files := s.filesByVol[volumeID]
		if len(files) == 0 {
			return nil, storage.ErrNotFound
		}
		return files, nil
	}
	if len(s.files) == 0 {
		return nil, storage.ErrNotFound
	}
	return s.files, nil
}

func (s stubCoverReadTx) SelectPreferredAssetFileForVolume(_ context.Context, _ storage.CatalogueReadScope, volumeID string) (*storage.AuthorizedAssetFile, error) {
	if s.selectErr != nil {
		return nil, s.selectErr
	}
	if s.preferredByVol != nil {
		f := s.preferredByVol[volumeID]
		if f == nil {
			return nil, storage.ErrNotFound
		}
		return f, nil
	}
	if s.preferred != nil {
		return s.preferred, nil
	}
	if len(s.files) > 0 {
		return &s.files[0], nil
	}
	return nil, storage.ErrNotFound
}

func archiveCoverPrincipal() *domain.Principal {
	return domain.NewPrincipal(
		domain.User{ID: "usr-cover-test", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-cover-1",
		nil,
	)
}

func newAllArchiveTestRegistry(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register format %q: %v", f.Name, err)
		}
	}
	return reg
}

func newArchiveCoverPipelineRegistry(t *testing.T) *tobitenimage.Registry {
	t.Helper()
	p, err := purego.New(purego.Options{})
	if err != nil {
		t.Fatalf("purego.New: %v", err)
	}
	reg := tobitenimage.NewRegistry()
	if err := reg.Register(p); err != nil {
		t.Fatalf("register purego pipeline: %v", err)
	}
	return reg
}

func newCountingArchiveOpenerFunc(counter *atomic.Int64, onClose func(rawPath []byte)) func(context.Context, []byte) (library.PageReadAtCloser, error) {
	return func(ctx context.Context, rawPath []byte) (library.PageReadAtCloser, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := paths.OpenRaw(rawPath)
		if err != nil {
			return nil, err
		}
		if counter != nil {
			counter.Add(1)
		}
		cloned := slices.Clone(rawPath)
		return &countingCoverFile{
			f:       f,
			path:    cloned,
			counter: counter,
			onClose: onClose,
		}, nil
	}
}

type countingCoverFile struct {
	f       *os.File
	path    []byte
	counter *atomic.Int64
	onClose func(rawPath []byte)
	once    sync.Once
	err     error
}

func (c *countingCoverFile) ReadAt(p []byte, off int64) (int, error) { return c.f.ReadAt(p, off) }
func (c *countingCoverFile) Stat() (os.FileInfo, error)              { return c.f.Stat() }
func (c *countingCoverFile) Close() error {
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

func copyArchivePageFixture(t *testing.T, fixtureName, dstDir, dstName string) string {
	t.Helper()
	src := filepath.Join("..", "testdata", "archive-pages", fixtureName)
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read fixture %s: %v", src, err)
	}
	dst := filepath.Join(dstDir, dstName)
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatalf("write fixture %s: %v", dst, err)
	}
	return dst
}

func makeArchiveAuthorizedFile(
	t *testing.T,
	assetID, volumeID, rootDir, relName string,
	format domain.MediaFormat,
	coverPageIndex int,
	suppressed []int,
) storage.AuthorizedAssetFile {
	t.Helper()
	full := filepath.Join(rootDir, relName)
	info, err := os.Stat(full)
	if err != nil {
		t.Fatalf("stat %s: %v", full, err)
	}
	f, err := os.Open(full)
	if err != nil {
		t.Fatalf("open %s: %v", full, err)
	}
	defer func() { _ = f.Close() }()
	digest, err := scanner.PartialFingerprint(f, info.Size())
	if err != nil {
		t.Fatalf("PartialFingerprint(%s): %v", full, err)
	}
	return storage.AuthorizedAssetFile{
		AssetID:         assetID,
		VolumeID:        volumeID,
		LibraryID:       "lib-1",
		LibraryRootID:   "root-1",
		RootPathBytes:   []byte(rootDir),
		RootState:       string(domain.LibraryRootStateOnline),
		RelPathBytes:    []byte(relName),
		RelPathDisplay:  relName,
		FileSize:        info.Size(),
		Format:          format,
		DigestKind:      domain.DigestKindXXH364Partial,
		Digest:          digest,
		PageCount:       5,
		CoverPageIndex:  coverPageIndex,
		SuppressedPages: slices.Clone(suppressed),
	}
}

func newArchiveExtractCache(t *testing.T, maxBytes int64, workers int, visitors map[string]container.SequentialVisitor) *extractcache.Service {
	t.Helper()
	opts := extractcache.Options{
		RootDir:     t.TempDir(),
		MaxBytes:    maxBytes,
		Workers:     workers,
		QueueSize:   8,
		WaitTimeout: testArchiveCoverTimeout,
		Visitors:    visitors,
	}
	svc, err := extractcache.NewService(opts)
	if err != nil {
		t.Fatalf("extractcache.NewService: %v", err)
	}
	if _, err := svc.Reconcile(context.Background()); err != nil {
		_ = svc.Close()
		t.Fatalf("extractcache.Reconcile: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		_ = svc.Close()
		t.Fatalf("extractcache.Start: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func assertValidJPEGCover(t *testing.T, r *app.CoverRendition) {
	t.Helper()
	if r == nil || len(r.Data) == 0 {
		t.Fatalf("expected non-empty cover rendition, got %+v", r)
	}
	if r.ContentType != "image/jpeg" {
		t.Fatalf("ContentType = %q, want image/jpeg", r.ContentType)
	}
	if _, err := jpeg.Decode(bytes.NewReader(r.Data)); err != nil {
		t.Fatalf("decode JPEG cover: %v", err)
	}
}

func assertLimiterIdle(t *testing.T, limiter *container.DecoderLimiter, openHandles *atomic.Int64) {
	t.Helper()
	st := limiter.Stats()
	if st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("limiter not idle: active=%d retained=%d waiting=%d", st.Active, st.Retained, st.Waiting)
	}
	if openHandles != nil && openHandles.Load() != 0 {
		t.Fatalf("leaked open handles: %d", openHandles.Load())
	}
}

func waitForCondition(t *testing.T, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(testArchiveCoverTimeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestArchiveCover_NilOpenerFailsClosedAndFallsBackToCBZ(t *testing.T) {
	root := t.TempDir()
	copyArchivePageFixture(t, "direct-images.cbr", root, "book.cbr")
	copyArchivePageFixture(t, "direct-images.cb7", root, "book.cb7")
	cbzBytes := buildCBZ(t, cbzEntry{name: "001.png", data: makeSolidPNG(t, 8, 8, color.RGBA{20, 120, 220, 255})})
	cbzPath := filepath.Join(root, "book.cbz")
	if err := os.WriteFile(cbzPath, cbzBytes, 0o600); err != nil {
		t.Fatalf("write cbz: %v", err)
	}

	cbrFile := makeArchiveAuthorizedFile(t, "ast-cbr", "vol-1", root, "book.cbr", domain.MediaFormatCBR, 0, nil)
	cb7File := makeArchiveAuthorizedFile(t, "ast-cb7", "vol-2", root, "book.cb7", domain.MediaFormatCB7, 0, nil)
	cbzFile := makeArchiveAuthorizedFile(t, "ast-cbz", "vol-3", root, "book.cbz", domain.MediaFormatCBZ, 0, nil)
	cbzFile.PageCount = 1

	var fileOpens atomic.Int64
	cache, err := tobitenimage.NewCoverCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewCoverCache: %v", err)
	}
	tx := stubCoverReadTx{
		filesByVol: map[string][]storage.AuthorizedAssetFile{
			"vol-1": {cbrFile},
			"vol-2": {cb7File},
			"vol-3": {cbrFile, cb7File, cbzFile},
		},
	}
	svc, err := curation.NewCoverService(curation.CoverServiceOptions{
		ReadTx:    tx,
		Cache:     cache,
		Pipelines: newArchiveCoverPipelineRegistry(t),
		OpenFile: func(ctx context.Context, rawPath []byte) (curation.ReadAtCloser, error) {
			if filepath.Base(string(rawPath)) != "book.cbz" {
				fileOpens.Add(1)
			}
			return paths.OpenRaw(rawPath)
		},
	})
	if err != nil {
		t.Fatalf("NewCoverService: %v", err)
	}
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(svc.Stop)

	for _, volID := range []string{"vol-1", "vol-2"} {
		_, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, volID)
		if !errors.Is(err, app.ErrNotFound) || !errors.Is(err, container.ErrUnsupported) {
			t.Fatalf("GetCover(%s) without opener = %v, want ErrNotFound+ErrUnsupported", volID, err)
		}
	}
	if got := fileOpens.Load(); got != 0 {
		t.Fatalf("expected 0 CBR/CB7 opens when ArchiveOpener is nil, got %d", got)
	}

	// Fallback to CBZ variant succeeds cleanly.
	r, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-3")
	if err != nil {
		t.Fatalf("GetCover fallback to CBZ failed: %v", err)
	}
	assertValidJPEGCover(t, r)
}

func TestArchiveCover_DirectAndSolidSelectionSuppressionAndJXL(t *testing.T) {
	root := t.TempDir()
	fixtures := []struct {
		name   string
		file   string
		format domain.MediaFormat
	}{
		{"direct-cbr", "direct-images.cbr", domain.MediaFormatCBR},
		{"solid-cbr", "solid-images.cbr", domain.MediaFormatCBR},
		{"direct-cb7", "direct-images.cb7", domain.MediaFormatCB7},
		{"solid-cb7", "solid-images.cb7", domain.MediaFormatCB7},
	}

	for _, fx := range fixtures {
		t.Run(fx.name, func(t *testing.T) {
			copyArchivePageFixture(t, fx.file, root, fx.name+"-"+fx.file)
			reg := newAllArchiveTestRegistry(t)
			limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
				Capacity:    2,
				MaxWaiters:  4,
				WaitTimeout: testArchiveCoverTimeout,
			})
			if err != nil {
				t.Fatalf("NewDecoderLimiter: %v", err)
			}
			cache := newArchiveExtractCache(t, 4<<20, 2, nil)
			var openHandles atomic.Int64
			opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
				Formats:      reg,
				Limiter:      limiter,
				ExtractCache: cache,
				OpenFile:     newCountingArchiveOpenerFunc(&openHandles, nil),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}
			coverCache, err := tobitenimage.NewCoverCache(t.TempDir())
			if err != nil {
				t.Fatalf("NewCoverCache: %v", err)
			}

			rel := fx.name + "-" + fx.file
			fJPG := makeArchiveAuthorizedFile(t, fx.name+"-jpg", "vol-jpg", root, rel, fx.format, 0, nil)
			fPNG := makeArchiveAuthorizedFile(t, fx.name+"-png", "vol-png", root, rel, fx.format, 1, nil)
			fSup := makeArchiveAuthorizedFile(t, fx.name+"-sup", "vol-sup", root, rel, fx.format, 0, []int{0})
			fJXL := makeArchiveAuthorizedFile(t, fx.name+"-jxl", "vol-jxl", root, rel, fx.format, 2, nil)
			fOK := makeArchiveAuthorizedFile(t, fx.name+"-ok", "vol-jxl", root, rel, fx.format, 1, nil)

			tx := stubCoverReadTx{
				filesByVol: map[string][]storage.AuthorizedAssetFile{
					"vol-jpg": {fJPG},
					"vol-png": {fPNG},
					"vol-sup": {fSup},
					"vol-jxl": {fJXL, fOK},
					"vol-jxl-only": {
						makeArchiveAuthorizedFile(t, fx.name+"-jxl-only", "vol-jxl-only", root, rel, fx.format, 2, nil),
					},
				},
			}
			svc, err := curation.NewCoverService(curation.CoverServiceOptions{
				ReadTx:        tx,
				Cache:         coverCache,
				Pipelines:     newArchiveCoverPipelineRegistry(t),
				Formats:       reg,
				ArchiveOpener: opener,
			})
			if err != nil {
				t.Fatalf("NewCoverService: %v", err)
			}
			if err := svc.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(svc.Stop)

			for _, volID := range []string{"vol-jpg", "vol-png", "vol-sup", "vol-jxl"} {
				r, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, volID)
				if err != nil {
					t.Fatalf("GetCover(%s): %v", volID, err)
				}
				assertValidJPEGCover(t, r)
			}

			// Tier 1 JXL-only variant serves the pure-Go placeholder JPEG (ADR-0004).
			jxlCover, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-jxl-only")
			if err != nil {
				t.Fatalf("GetCover(jxl-only) failed: %v", err)
			}
			assertValidJPEGCover(t, jxlCover)
			assertLimiterIdle(t, limiter, &openHandles)
		})
	}
}

func TestArchiveCover_CrossConsumerSharedColdExtractionWithPageService(t *testing.T) {
	cases := []struct {
		name      string
		fixture   string
		format    domain.MediaFormat
		fmtName   string
		baseVisit container.SequentialVisitor
	}{
		{"solid-cbr", "solid-images.cbr", domain.MediaFormatCBR, rar.FormatName, rar.VisitSolid},
		{"solid-cb7", "solid-images.cb7", domain.MediaFormatCB7, sevenzip.FormatName, sevenzip.VisitSolid},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			copyArchivePageFixture(t, tc.fixture, root, tc.fixture)
			file := makeArchiveAuthorizedFile(t, "ast-shared", "vol-shared", root, tc.fixture, tc.format, 0, nil)

			var (
				visits        atomic.Int64
				openHandles   atomic.Int64
				visitorActive = make(chan struct{}, 1)
				releaseGate   = make(chan struct{})
			)

			reg := container.NewFormatRegistry()
			rarFmt := rar.Format()
			szFmt := sevenzip.Format()
			wrappedVisit := func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				visits.Add(1)
				select {
				case visitorActive <- struct{}{}:
				default:
				}
				select {
				case <-releaseGate:
				case <-ctx.Done():
					return ctx.Err()
				}
				return tc.baseVisit(ctx, ra, size, maxBytes, visit)
			}
			if tc.fmtName == rar.FormatName {
				rarFmt.VisitSolid = wrappedVisit
			} else {
				szFmt.VisitSolid = wrappedVisit
			}
			for _, f := range []container.Format{cbz.Format(), rarFmt, szFmt} {
				if err := reg.Register(f); err != nil {
					t.Fatalf("register format %q: %v", f.Name, err)
				}
			}
			limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
				Capacity:    2,
				MaxWaiters:  4,
				WaitTimeout: testArchiveCoverTimeout,
			})
			if err != nil {
				t.Fatalf("NewDecoderLimiter: %v", err)
			}
			cache := newArchiveExtractCache(t, 4<<20, 2, nil)

			var (
				pageWaitCtx     = newCoverWaitSignalContext(context.Background())
				pageCloses      atomic.Int64
				trackPageCloses atomic.Bool
			)
			opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
				Formats:      reg,
				Limiter:      limiter,
				ExtractCache: cache,
				OpenFile: newCountingArchiveOpenerFunc(&openHandles, func(_ []byte) {
					if trackPageCloses.Load() && pageCloses.Add(1) == 2 {
						pageWaitCtx.arm()
					}
				}),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}

			pageSvc, err := library.NewPageService(stubCoverReadTx{preferred: &file, files: []storage.AuthorizedAssetFile{file}}, library.PageServiceOptions{
				Formats:       reg,
				ArchiveOpener: opener,
			})
			if err != nil {
				t.Fatalf("NewPageService: %v", err)
			}
			coverCache, err := tobitenimage.NewCoverCache(t.TempDir())
			if err != nil {
				t.Fatalf("NewCoverCache: %v", err)
			}
			coverSvc, err := curation.NewCoverService(curation.CoverServiceOptions{
				ReadTx:        stubCoverReadTx{files: []storage.AuthorizedAssetFile{file}},
				Cache:         coverCache,
				Pipelines:     newArchiveCoverPipelineRegistry(t),
				Formats:       reg,
				ArchiveOpener: opener,
				WaitTimeout:   testArchiveCoverTimeout,
			})
			if err != nil {
				t.Fatalf("NewCoverService: %v", err)
			}
			if err := coverSvc.Start(t.Context()); err != nil {
				t.Fatalf("coverSvc.Start: %v", err)
			}
			t.Cleanup(coverSvc.Stop)

			// Start the cover consumer first so it initiates the gated cold solid extraction.
			coverDone := make(chan struct {
				r   *app.CoverRendition
				err error
			}, 1)
			go func() {
				r, err := coverSvc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-shared")
				coverDone <- struct {
					r   *app.CoverRendition
					err error
				}{r, err}
			}()

			// Wait until the cover consumer has entered the gated solid traversal.
			select {
			case <-visitorActive:
			case res := <-coverDone:
				t.Fatalf("cover consumer finished early before visitor gate: err=%v", res.err)
			case <-time.After(testArchiveCoverTimeout):
				t.Fatal("timed out waiting for visitor gate")
			}

			// Start the page consumer second so it joins the same in-flight cold extraction.
			// Arm pageWaitCtx after its Inspect and OpenMember pre-Acquire handles close so
			// joined fires strictly inside extractcache.Pool.wait after joinOrEnqueue.
			trackPageCloses.Store(true)
			pageDone := make(chan struct {
				data []byte
				err  error
			}, 1)
			go func() {
				stream, err := pageSvc.OpenVolumePage(pageWaitCtx, archiveCoverPrincipal(), "vol-shared", 1, app.PageReadOptions{})
				if err != nil {
					pageDone <- struct {
						data []byte
						err  error
					}{nil, err}
					return
				}
				data, readErr := io.ReadAll(stream.Body)
				closeErr := stream.Body.Close()
				pageDone <- struct {
					data []byte
					err  error
				}{data, errors.Join(readErr, closeErr)}
			}()

			select {
			case <-pageWaitCtx.joined:
			case res := <-pageDone:
				t.Fatalf("page consumer finished before joining shared wait: err=%v", res.err)
			case <-time.After(testArchiveCoverTimeout):
				t.Fatal("timed out waiting for page consumer to join shared cold extraction")
			}
			if st := limiter.Stats(); st.Active != 1 {
				t.Fatalf("expected only visitor to hold decoder permit during shared wait, got active=%d", st.Active)
			}
			close(releaseGate)

			var pageRes struct {
				data []byte
				err  error
			}
			var coverRes struct {
				r   *app.CoverRendition
				err error
			}
			select {
			case pageRes = <-pageDone:
			case <-time.After(testArchiveCoverTimeout):
				t.Fatal("timed out waiting for page consumer")
			}
			select {
			case coverRes = <-coverDone:
			case <-time.After(testArchiveCoverTimeout):
				t.Fatal("timed out waiting for cover consumer")
			}
			if pageRes.err != nil {
				t.Fatalf("page consumer err: %v", pageRes.err)
			}
			if coverRes.err != nil {
				t.Fatalf("cover consumer err: %v", coverRes.err)
			}
			assertValidJPEGCover(t, coverRes.r)
			if len(pageRes.data) == 0 {
				t.Fatal("expected non-empty page bytes")
			}
			if got := visits.Load(); got != 1 {
				t.Fatalf("expected 1 shared solid traversal across page+cover consumers, got %d", got)
			}

			// Subsequent page read must hit warm extraction cache without re-visiting.
			warmStream, err := pageSvc.OpenVolumePage(context.Background(), archiveCoverPrincipal(), "vol-shared", 1, app.PageReadOptions{})
			if err != nil {
				t.Fatalf("warm OpenVolumePage: %v", err)
			}
			warmData, readErr := io.ReadAll(warmStream.Body)
			closeErr := warmStream.Body.Close()
			if readErr != nil || closeErr != nil {
				t.Fatalf("warm read/close: %v / %v", readErr, closeErr)
			}
			if !bytes.Equal(warmData, pageRes.data) {
				t.Fatal("warm page bytes differ from cold bytes")
			}
			if got := visits.Load(); got != 1 {
				t.Fatalf("expected warm read to skip extraction, visits=%d", got)
			}
			assertLimiterIdle(t, limiter, &openHandles)
		})
	}
}

func TestArchiveCover_StaleAndTransientBusyAreNotMemoized(t *testing.T) {
	root := t.TempDir()
	dst := copyArchivePageFixture(t, "direct-images.cbr", root, "book.cbr")
	origBytes, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read orig: %v", err)
	}
	file := makeArchiveAuthorizedFile(t, "ast-retry", "vol-retry", root, "book.cbr", domain.MediaFormatCBR, 0, nil)

	reg := newAllArchiveTestRegistry(t)
	limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity: 1,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}
	var openHandles atomic.Int64
	opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats:  reg,
		Limiter:  limiter,
		OpenFile: newCountingArchiveOpenerFunc(&openHandles, nil),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	coverCache, err := tobitenimage.NewCoverCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewCoverCache: %v", err)
	}
	svc, err := curation.NewCoverService(curation.CoverServiceOptions{
		ReadTx:         stubCoverReadTx{files: []storage.AuthorizedAssetFile{file}},
		Cache:          coverCache,
		Pipelines:      newArchiveCoverPipelineRegistry(t),
		Formats:        reg,
		ArchiveOpener:  opener,
		FailureMemoTTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewCoverService: %v", err)
	}
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(svc.Stop)

	// 1. Hold the sole decoder permit -> immediate ErrDecoderBusy -> app.ErrServiceBusy (not memoized).
	holdStream, err := opener.OpenMember(context.Background(), &file, library.OpenMemberRequest{Ordinal: 0})
	if err != nil {
		t.Fatalf("hold OpenMember: %v", err)
	}
	_, err = svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-retry")
	if !errors.Is(err, app.ErrServiceBusy) || !errors.Is(err, container.ErrDecoderBusy) {
		_ = holdStream.Close()
		t.Fatalf("GetCover while saturated = %v, want ErrServiceBusy+ErrDecoderBusy", err)
	}
	if err := holdStream.Close(); err != nil {
		t.Fatalf("close holdStream: %v", err)
	}

	// 2. Replace file with different bytes -> digest mismatch (source_changed, not memoized).
	if err := os.WriteFile(dst, append([]byte("changed-"), origBytes...), 0o600); err != nil {
		t.Fatalf("corrupt source: %v", err)
	}
	_, err = svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-retry")
	var unavail *curation.CoverUnavailableError
	if !errors.Is(err, app.ErrNotFound) || !errors.As(err, &unavail) || unavail.Reason != "source_changed" {
		t.Fatalf("GetCover with changed file = %v, want ErrNotFound(source_changed)", err)
	}

	// 3. Restore original bytes -> immediate retry must succeed (neither busy nor stale memoized).
	if err := os.WriteFile(dst, origBytes, 0o600); err != nil {
		t.Fatalf("restore source: %v", err)
	}
	r, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-retry")
	if err != nil {
		t.Fatalf("healthy follow-up GetCover failed: %v", err)
	}
	assertValidJPEGCover(t, r)
	assertLimiterIdle(t, limiter, &openHandles)
}

func TestArchiveCover_WaitTimeoutContinuesAndCancelReleases(t *testing.T) {
	root := t.TempDir()
	copyArchivePageFixture(t, "solid-images.cb7", root, "solid.cb7")
	file := makeArchiveAuthorizedFile(t, "ast-timeout", "vol-timeout", root, "solid.cb7", domain.MediaFormatCB7, 0, nil)

	var visits atomic.Int64
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	reg := container.NewFormatRegistry()
	szFmt := sevenzip.Format()
	szFmt.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
		visits.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return sevenzip.VisitSolid(ctx, ra, size, maxBytes, visit)
	}
	for _, f := range []container.Format{cbz.Format(), rar.Format(), szFmt} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register format %q: %v", f.Name, err)
		}
	}
	limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    2,
		MaxWaiters:  4,
		WaitTimeout: testArchiveCoverTimeout,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}
	cache := newArchiveExtractCache(t, 4<<20, 2, nil)
	var openHandles atomic.Int64
	opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats:      reg,
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile:     newCountingArchiveOpenerFunc(&openHandles, nil),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	coverCache, err := tobitenimage.NewCoverCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewCoverCache: %v", err)
	}
	svc, err := curation.NewCoverService(curation.CoverServiceOptions{
		ReadTx:        stubCoverReadTx{files: []storage.AuthorizedAssetFile{file}},
		Cache:         coverCache,
		Pipelines:     newArchiveCoverPipelineRegistry(t),
		Formats:       reg,
		ArchiveOpener: opener,
		WaitTimeout:   150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewCoverService: %v", err)
	}
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// First caller hits wait timeout while background extraction keeps running.
	_, err = svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-timeout")
	if !errors.Is(err, app.ErrServiceBusy) || !errors.Is(err, curation.ErrCoverWaitTimeout) {
		close(release)
		svc.Stop()
		t.Fatalf("first GetCover = %v, want ErrServiceBusy+ErrCoverWaitTimeout", err)
	}
	select {
	case <-entered:
	case <-time.After(testArchiveCoverTimeout):
		close(release)
		svc.Stop()
		t.Fatal("timed out waiting for extraction worker")
	}

	// Release the visitor so background generation completes and populates both caches.
	close(release)
	waitForCondition(t, "background cover generation to populate cover cache", func() bool {
		key, keyErr := tobitenimage.ArchiveCoverKey(file.Digest, 0, tobitenimage.DefaultCoverOptions()).Normalize()
		if keyErr != nil {
			return false
		}
		_, getErr := coverCache.Get(context.Background(), key)
		return getErr == nil
	})

	// Follow-up caller receives the cached JPEG cover without a second traversal.
	r, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-timeout")
	if err != nil {
		svc.Stop()
		t.Fatalf("follow-up GetCover failed: %v", err)
	}
	assertValidJPEGCover(t, r)
	if got := visits.Load(); got != 1 {
		svc.Stop()
		t.Fatalf("expected 1 extraction traversal, got %d", got)
	}

	svc.Stop()
	assertLimiterIdle(t, limiter, &openHandles)
}

// coverWaitSignalContext closes joined the first time Done is called after arm
// is invoked. extractcache.Pool.Acquire only calls ctx.Err before joinOrEnqueue,
// so arming after the joining caller's initial source handle closes makes joined
// fire inside Pool.wait strictly after joining the shared cold extraction.
type coverWaitSignalContext struct {
	context.Context
	armed  atomic.Bool
	once   sync.Once
	joined chan struct{}
}

func newCoverWaitSignalContext(parent context.Context) *coverWaitSignalContext {
	return &coverWaitSignalContext{
		Context: parent,
		joined:  make(chan struct{}),
	}
}

func (c *coverWaitSignalContext) arm() {
	c.armed.Store(true)
}

func (c *coverWaitSignalContext) Done() <-chan struct{} {
	if c.armed.Load() {
		c.once.Do(func() { close(c.joined) })
	}
	return c.Context.Done()
}

type faultInjectingContainerReader struct {
	container.ContainerReader
	wrapOpen func(io.ReadCloser) io.ReadCloser
}

func (r *faultInjectingContainerReader) Open(index int) (io.ReadCloser, error) {
	rc, err := r.ContainerReader.Open(index)
	if err != nil {
		return nil, err
	}
	if r.wrapOpen != nil {
		return r.wrapOpen(rc), nil
	}
	return rc, nil
}

type scriptedMemberReader struct {
	rc         io.ReadCloser
	afterBytes int64
	readSoFar  int64
	readErr    error
	panicMsg   string
	closeErr   error
	triggered  bool
}

func (r *scriptedMemberReader) Read(p []byte) (int, error) {
	if r.afterBytes < 0 {
		return r.rc.Read(p)
	}
	if r.triggered {
		if r.panicMsg != "" {
			panic(r.panicMsg)
		}
		return 0, r.readErr
	}
	if r.afterBytes == 0 {
		r.triggered = true
		if r.panicMsg != "" {
			panic(r.panicMsg)
		}
		return 0, r.readErr
	}
	remaining := r.afterBytes - r.readSoFar
	if remaining <= 0 {
		r.triggered = true
		if r.panicMsg != "" {
			panic(r.panicMsg)
		}
		return 0, r.readErr
	}
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := r.rc.Read(p)
	r.readSoFar += int64(n)
	if err != nil {
		return n, err
	}
	if r.readSoFar >= r.afterBytes {
		r.triggered = true
	}
	return n, nil
}

func (r *scriptedMemberReader) Close() error {
	return errors.Join(r.rc.Close(), r.closeErr)
}

func newFaultableCBRCoverHarness(
	t *testing.T,
	wrapOpen func() func(io.ReadCloser) io.ReadCloser,
	filesByVol map[string][]storage.AuthorizedAssetFile,
) (*curation.CoverService, *tobitenimage.CoverCache, *container.DecoderLimiter, *atomic.Int64) {
	t.Helper()
	baseRAR := rar.Format()
	wrappedRAR := baseRAR
	wrappedRAR.Open = func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
		cr, err := baseRAR.Open(ra, size)
		if err != nil {
			return nil, err
		}
		return &faultInjectingContainerReader{
			ContainerReader: cr,
			wrapOpen:        wrapOpen(),
		}, nil
	}
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), wrappedRAR, sevenzip.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register format %q: %v", f.Name, err)
		}
	}
	limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity: 1,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}
	var openHandles atomic.Int64
	opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats:  reg,
		Limiter:  limiter,
		OpenFile: newCountingArchiveOpenerFunc(&openHandles, nil),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	coverCache, err := tobitenimage.NewCoverCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewCoverCache: %v", err)
	}
	svc, err := curation.NewCoverService(curation.CoverServiceOptions{
		ReadTx:         stubCoverReadTx{filesByVol: filesByVol},
		Cache:          coverCache,
		Pipelines:      newArchiveCoverPipelineRegistry(t),
		Formats:        reg,
		ArchiveOpener:  opener,
		Workers:        1,
		WaitTimeout:    testArchiveCoverTimeout,
		FailureMemoTTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewCoverService: %v", err)
	}
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(svc.Stop)
	return svc, coverCache, limiter, &openHandles
}

func assertCoverCacheMiss(t *testing.T, cache *tobitenimage.CoverCache, file storage.AuthorizedAssetFile) {
	t.Helper()
	key, err := tobitenimage.ArchiveCoverKey(file.Digest, file.CoverPageIndex, tobitenimage.DefaultCoverOptions()).Normalize()
	if err != nil {
		t.Fatalf("ArchiveCoverKey: %v", err)
	}
	if _, err := cache.Get(context.Background(), key); !errors.Is(err, tobitenimage.ErrCacheMiss) {
		t.Fatalf("expected cover cache miss for %s, got err=%v", file.AssetID, err)
	}
}

func TestArchiveCover_RenderPanicCleanupAndHealthyFollowUp(t *testing.T) {
	cases := []struct {
		name       string
		afterBytes int64
		pageIndex  int
	}{
		{name: "initial_read_panic", afterBytes: 0, pageIndex: 0},
		{name: "later_decode_read_panic", afterBytes: 32, pageIndex: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			copyArchivePageFixture(t, "direct-images.cbr", root, "book.cbr")
			file := makeArchiveAuthorizedFile(t, "ast-panic", "vol-panic", root, "book.cbr", domain.MediaFormatCBR, tc.pageIndex, nil)

			var inject atomic.Bool
			inject.Store(true)
			svc, coverCache, limiter, openHandles := newFaultableCBRCoverHarness(
				t,
				func() func(io.ReadCloser) io.ReadCloser {
					if !inject.Load() {
						return nil
					}
					return func(rc io.ReadCloser) io.ReadCloser {
						return &scriptedMemberReader{
							rc:         rc,
							afterBytes: tc.afterBytes,
							panicMsg:   "synthetic cover member read panic",
						}
					}
				},
				map[string][]storage.AuthorizedAssetFile{"vol-panic": {file}},
			)

			_, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-panic")
			var unavail *curation.CoverUnavailableError
			if !errors.Is(err, app.ErrNotFound) || !errors.As(err, &unavail) || unavail.Reason != "worker_panic" {
				t.Fatalf("GetCover panic = %v, want ErrNotFound(worker_panic)", err)
			}
			assertCoverCacheMiss(t, coverCache, file)
			assertLimiterIdle(t, limiter, openHandles)

			// Clear fault: capacity-one healthy follow-up on the same asset succeeds immediately.
			inject.Store(false)
			r, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-panic")
			if err != nil {
				t.Fatalf("healthy follow-up after panic failed: %v", err)
			}
			assertValidJPEGCover(t, r)
			assertLimiterIdle(t, limiter, openHandles)
		})
	}
}

func TestArchiveCover_MemberReadErrorsAndCloseErrorPreservation(t *testing.T) {
	injectedCloseErr := errors.New("synthetic cover member close failure")
	cases := []struct {
		name           string
		afterBytes     int64
		pageIndex      int
		readErr        error
		closeErr       error
		wantReason     string
		wantErrs       []error
		followUpSameID bool
	}{
		{
			name:       "initial_corrupt",
			afterBytes: 0,
			pageIndex:  0,
			readErr:    container.ErrCorrupt,
			wantReason: "corrupt_or_unsupported_archive",
			wantErrs:   []error{app.ErrNotFound, container.ErrCorrupt},
		},
		{
			name:           "initial_canceled",
			afterBytes:     0,
			pageIndex:      0,
			readErr:        context.Canceled,
			wantReason:     "file_unreadable",
			wantErrs:       []error{app.ErrNotFound, context.Canceled},
			followUpSameID: true,
		},
		{
			name:       "later_decode_corrupt",
			afterBytes: 32,
			pageIndex:  1,
			readErr:    container.ErrCorrupt,
			wantReason: "corrupt_or_unsupported_archive",
			wantErrs:   []error{app.ErrNotFound, container.ErrCorrupt},
		},
		{
			name:           "later_decode_canceled",
			afterBytes:     32,
			pageIndex:      1,
			readErr:        context.Canceled,
			wantReason:     "file_unreadable",
			wantErrs:       []error{app.ErrNotFound, context.Canceled},
			followUpSameID: true,
		},
		{
			name:       "later_decode_unexpected_eof",
			afterBytes: 32,
			pageIndex:  1,
			readErr:    io.ErrUnexpectedEOF,
			wantReason: "corrupt_or_unsupported_archive",
			wantErrs:   []error{app.ErrNotFound, io.ErrUnexpectedEOF},
		},
		{
			name:           "close_error_blocks_cache_publish",
			afterBytes:     -1,
			pageIndex:      0,
			closeErr:       injectedCloseErr,
			wantReason:     "file_unreadable",
			wantErrs:       []error{app.ErrNotFound, injectedCloseErr},
			followUpSameID: true,
		},
		{
			name:           "read_and_close_errors_joined",
			afterBytes:     0,
			pageIndex:      0,
			readErr:        context.Canceled,
			closeErr:       injectedCloseErr,
			wantReason:     "file_unreadable",
			wantErrs:       []error{app.ErrNotFound, context.Canceled, injectedCloseErr},
			followUpSameID: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			copyArchivePageFixture(t, "direct-images.cbr", root, "book.cbr")
			faultFile := makeArchiveAuthorizedFile(t, "ast-fault", "vol-fault", root, "book.cbr", domain.MediaFormatCBR, tc.pageIndex, nil)
			healthyFile := makeArchiveAuthorizedFile(t, "ast-healthy", "vol-healthy", root, "book.cbr", domain.MediaFormatCBR, tc.pageIndex, nil)

			var inject atomic.Bool
			inject.Store(true)
			svc, coverCache, limiter, openHandles := newFaultableCBRCoverHarness(
				t,
				func() func(io.ReadCloser) io.ReadCloser {
					if !inject.Load() {
						return nil
					}
					return func(rc io.ReadCloser) io.ReadCloser {
						return &scriptedMemberReader{
							rc:         rc,
							afterBytes: tc.afterBytes,
							readErr:    tc.readErr,
							closeErr:   tc.closeErr,
						}
					}
				},
				map[string][]storage.AuthorizedAssetFile{
					"vol-fault":   {faultFile},
					"vol-healthy": {healthyFile},
				},
			)

			_, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, "vol-fault")
			var unavail *curation.CoverUnavailableError
			if !errors.As(err, &unavail) || unavail.Reason != tc.wantReason {
				t.Fatalf("GetCover fault = %v, want CoverUnavailableError(reason=%q)", err, tc.wantReason)
			}
			for _, want := range tc.wantErrs {
				if !errors.Is(err, want) {
					t.Fatalf("GetCover fault = %v, expected errors.Is(_, %v)", err, want)
				}
			}
			assertCoverCacheMiss(t, coverCache, faultFile)
			assertLimiterIdle(t, limiter, openHandles)

			inject.Store(false)
			followVol := "vol-healthy"
			if tc.followUpSameID {
				followVol = "vol-fault"
			}
			r, err := svc.GetCover(context.Background(), archiveCoverPrincipal(), domain.ItemTypeVolume, followVol)
			if err != nil {
				t.Fatalf("healthy follow-up (%s) failed: %v", followVol, err)
			}
			assertValidJPEGCover(t, r)
			assertLimiterIdle(t, limiter, openHandles)
		})
	}
}
