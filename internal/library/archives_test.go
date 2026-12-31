package library

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/storage"
)

const testOpenerWaitTimeout = 3 * time.Second

func waitOpenerUntilOrDone[T any](t *testing.T, cond func() bool, done <-chan T, desc string) {
	t.Helper()
	deadline := time.Now().Add(testOpenerWaitTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		select {
		case res := <-done:
			t.Fatalf("goroutine exited early while waiting for %s: %+v", desc, res)
		case <-time.After(2 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func waitOpenerSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	timer := time.NewTimer(testOpenerWaitTimeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func waitOpenerSignalOrDone[T any](t *testing.T, sig <-chan struct{}, done <-chan T, desc string) {
	t.Helper()
	timer := time.NewTimer(testOpenerWaitTimeout)
	defer timer.Stop()
	select {
	case <-sig:
	case res := <-done:
		t.Fatalf("goroutine exited early while waiting for %s: %+v", desc, res)
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", desc)
	}
}

// waitSignalContext closes joined the first time Done is called after arm is
// invoked. extractcache.Pool.Acquire only calls ctx.Err before joinOrEnqueue,
// so arming after the caller's initial source handle closes makes joined fire
// inside Pool.wait strictly after the caller has joined the shared pool task.
type waitSignalContext struct {
	context.Context
	armed  atomic.Bool
	once   sync.Once
	joined chan struct{}
}

func newWaitSignalContext(parent context.Context) *waitSignalContext {
	return &waitSignalContext{
		Context: parent,
		joined:  make(chan struct{}),
	}
}

func (c *waitSignalContext) arm() {
	c.armed.Store(true)
}

func (c *waitSignalContext) Done() <-chan struct{} {
	if c.armed.Load() {
		c.once.Do(func() { close(c.joined) })
	}
	return c.Context.Done()
}

func recvOpenerBounded[T any](t *testing.T, ch <-chan T, desc string) T {
	t.Helper()
	timer := time.NewTimer(testOpenerWaitTimeout)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		var zero T
		t.Fatalf("timed out waiting for %s", desc)
		return zero
	}
}

func newTestAllFormatsRegistry(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register format %s: %v", f.Name, err)
		}
	}
	return reg
}

func newTestCBZOnlyRegistry(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatalf("register cbz format: %v", err)
	}
	return reg
}

func newTestExtractCache(t *testing.T, maxBytes int64, workers int) *extractcache.Service {
	t.Helper()
	cacheDir := t.TempDir()
	svc, err := extractcache.NewService(extractcache.Options{
		RootDir:     cacheDir,
		MaxBytes:    maxBytes,
		Workers:     workers,
		QueueSize:   8,
		WaitTimeout: testOpenerWaitTimeout,
	})
	if err != nil {
		t.Fatalf("extractcache.NewService: %v", err)
	}
	if _, err := svc.Reconcile(t.Context()); err != nil {
		_ = svc.Close()
		t.Fatalf("extractcache.Reconcile: %v", err)
	}
	if err := svc.Start(t.Context()); err != nil {
		_ = svc.Close()
		t.Fatalf("extractcache.Start: %v", err)
	}
	t.Cleanup(func() {
		if err := svc.Close(); err != nil {
			t.Errorf("extractcache.Close: %v", err)
		}
	})
	return svc
}

func newTestLimiter(t *testing.T, cfg container.DecoderLimiterConfig) *container.DecoderLimiter {
	t.Helper()
	l, err := container.NewDecoderLimiter(cfg)
	if err != nil {
		t.Fatalf("container.NewDecoderLimiter: %v", err)
	}
	return l
}

func assertNoLeakedResources(t *testing.T, limiter *container.DecoderLimiter, cache *extractcache.Service, openHandles *atomic.Int64) {
	t.Helper()
	if limiter != nil {
		stats := limiter.Stats()
		if stats.Active != 0 || stats.Waiting != 0 || stats.Retained != 0 {
			t.Errorf("leaked limiter state: active=%d waiting=%d retained=%d", stats.Active, stats.Waiting, stats.Retained)
		}
	}
	if cache != nil {
		usage := cache.Budget().Usage()
		if usage.PinnedCount != 0 || usage.ReservedBytes != 0 {
			t.Errorf("leaked extractcache state: pinned=%d reserved=%d", usage.PinnedCount, usage.ReservedBytes)
		}
	}
	if openHandles != nil {
		if got := openHandles.Load(); got != 0 {
			t.Errorf("leaked source handles: open=%d", got)
		}
	}
}

type fixtureMember struct {
	name   string
	data   []byte
	method uint16
	isDir  bool
}

func buildCBZBytes(t *testing.T, members []fixtureMember) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, m := range members {
		hdr := &zip.FileHeader{
			Name:   m.name,
			Method: m.method,
		}
		if m.method == 0 {
			hdr.Method = zip.Store
		}
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("zip create %q: %v", m.name, err)
		}
		if !m.isDir && len(m.data) > 0 {
			if _, err := w.Write(m.data); err != nil {
				t.Fatalf("zip write %q: %v", m.name, err)
			}
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

func writeFixtureFile(t *testing.T, dir, rel string, data []byte) string {
	t.Helper()
	full := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
	return full
}

func makeAuthorizedAssetFile(
	t *testing.T,
	assetID, rootDir, rel string,
	format domain.MediaFormat,
	digestKind domain.DigestKind,
	suppressed []int,
) *storage.AuthorizedAssetFile {
	t.Helper()
	full := filepath.Join(rootDir, rel)
	info, err := os.Stat(full)
	if err != nil {
		t.Fatalf("stat %s: %v", full, err)
	}
	f, err := os.Open(full)
	if err != nil {
		t.Fatalf("open %s: %v", full, err)
	}
	defer func() { _ = f.Close() }()

	var digest string
	switch digestKind {
	case domain.DigestKindXXH364Partial:
		digest, err = scanner.PartialFingerprint(f, info.Size())
		if err != nil {
			t.Fatalf("PartialFingerprint(%s): %v", rel, err)
		}
	case domain.DigestKindXXH3128Full:
		rev, revErr := extractcache.ComputeRevision(t.Context(), strings.ToLower(string(format)), f, info.Size())
		if revErr != nil {
			t.Fatalf("ComputeRevision(%s): %v", rel, revErr)
		}
		digest = rev.Digest.String()
	}

	return &storage.AuthorizedAssetFile{
		AssetID:         assetID,
		VolumeID:        "vol-" + assetID,
		LibraryID:       "lib-1",
		LibraryRootID:   "root-1",
		RootPathBytes:   []byte(rootDir),
		RootPathDisplay: rootDir,
		RootState:       string(domain.LibraryRootStateOnline),
		RelPathBytes:    []byte(rel),
		RelPathDisplay:  rel,
		FileSize:        info.Size(),
		Format:          format,
		DigestKind:      digestKind,
		Digest:          digest,
		SuppressedPages: slices.Clone(suppressed),
	}
}

func readFixtureGroundTruth(t *testing.T, cf container.Format, data []byte) ([]container.Entry, []container.Entry, container.Entry, bool, container.Diagnostics, map[int][]byte) {
	t.Helper()
	r, err := cf.Open(bytes.NewReader(data), int64(len(data)))
	if err == nil {
		defer func() { _ = r.Close() }()
		entries := r.Entries()
		pages := r.Pages()
		ci, hasCI := r.ComicInfo()
		diag := r.Diagnostics()
		payloads := make(map[int][]byte, len(entries))
		for _, e := range entries {
			if e.IsDir {
				continue
			}
			rc, openErr := r.Open(e.Index)
			if openErr != nil {
				t.Fatalf("direct open entry %d: %v", e.Index, openErr)
			}
			b, readErr := io.ReadAll(rc)
			_ = rc.Close()
			if readErr != nil {
				t.Fatalf("direct read entry %d: %v", e.Index, readErr)
			}
			payloads[e.Index] = b
		}
		return entries, pages, ci, hasCI, diag, payloads
	}
	if !errors.Is(err, container.ErrExtractionRequired) {
		t.Fatalf("ground truth open %s: %v", cf.Name, err)
	}
	entries, err := cf.ListSolid(t.Context(), bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("ground truth ListSolid %s: %v", cf.Name, err)
	}
	pages := container.SelectPages(entries)
	ci, hasCI := findArchiveComicInfo(entries)
	diag := container.Diagnostics{
		ImageCodecs:     slices.Clone(container.DiagnoseCodecs(pages)),
		InvalidUTF8Path: hasInvalidUTF8EntryBytes(entries),
	}
	payloads := make(map[int][]byte, len(entries))
	err = cf.VisitSolid(t.Context(), bytes.NewReader(data), int64(len(data)), 16<<20, func(e container.Entry, rc io.Reader) error {
		if e.IsDir {
			return nil
		}
		b, readErr := io.ReadAll(rc)
		if readErr != nil {
			return readErr
		}
		payloads[e.Index] = b
		return nil
	})
	if err != nil {
		t.Fatalf("ground truth VisitSolid %s: %v", cf.Name, err)
	}
	return entries, pages, ci, hasCI, diag, payloads
}

type trackingHandle struct {
	PageReadAtCloser
	openCount *atomic.Int64
	onReadAt  func(p []byte, off int64) (int, error)
	onClose   func() error
	closed    atomic.Bool
}

func (h *trackingHandle) ReadAt(p []byte, off int64) (int, error) {
	if h.onReadAt != nil {
		return h.onReadAt(p, off)
	}
	return h.PageReadAtCloser.ReadAt(p, off)
}

func (h *trackingHandle) Close() error {
	var err error
	if h.onClose != nil {
		err = h.onClose()
	} else {
		err = h.PageReadAtCloser.Close()
	}
	if h.closed.CompareAndSwap(false, true) && h.openCount != nil {
		h.openCount.Add(-1)
	}
	return err
}

type statTrackingHandle struct {
	*trackingHandle
	stat pageStatReadAtCloser
}

func (h *statTrackingHandle) Stat() (os.FileInfo, error) {
	return h.stat.Stat()
}

func trackingOpener(openCount *atomic.Int64) func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
	return func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		f, err := paths.OpenRaw(rawPath)
		if err != nil {
			return nil, err
		}
		if openCount != nil {
			openCount.Add(1)
		}
		th := &trackingHandle{
			PageReadAtCloser: f,
			openCount:        openCount,
		}
		return &statTrackingHandle{trackingHandle: th, stat: f}, nil
	}
}

func copyFileReadOnly(t *testing.T, src, dstDir, rel string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Clean(src))
	if err != nil {
		t.Fatalf("read fixture %s: %v", src, err)
	}
	dst := filepath.Join(dstDir, rel)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(dst), err)
	}
	if err := os.WriteFile(dst, data, 0o444); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
	return data
}

func mustReadAllStream(t *testing.T, stream *ArchiveMemberStream) []byte {
	t.Helper()
	b, readErr := io.ReadAll(stream)
	closeErr := stream.Close()
	if readErr != nil {
		t.Fatalf("stream read: %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("stream close: %v", closeErr)
	}
	return b
}

func TestArchiveOpenerConfigAndEligibility(t *testing.T) {
	reg := newTestAllFormatsRegistry(t)
	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2})

	if _, err := NewArchiveOpener(ArchiveOpenerOptions{Limiter: limiter}); !errors.Is(err, ErrArchiveOpenerConfig) {
		t.Fatalf("nil Formats err = %v, want ErrArchiveOpenerConfig", err)
	}
	if _, err := NewArchiveOpener(ArchiveOpenerOptions{Formats: reg}); !errors.Is(err, ErrArchiveOpenerConfig) {
		t.Fatalf("nil Limiter err = %v, want ErrArchiveOpenerConfig", err)
	}

	rootDir := t.TempDir()
	cbzData := buildCBZBytes(t, []fixtureMember{
		{name: "1.png", data: []byte("page-one"), method: zip.Store},
	})
	writeFixtureFile(t, rootDir, "ok.cbz", cbzData)
	base := makeAuthorizedAssetFile(t, "a1", rootDir, "ok.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH364Partial, nil)

	var openCalls atomic.Int64
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats: reg,
		Limiter: limiter,
		OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
			openCalls.Add(1)
			return paths.OpenRaw(rawPath)
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}

	now := time.Now()
	invalidCases := []struct {
		name string
		file *storage.AuthorizedAssetFile
		want error
	}{
		{"nil file", nil, app.ErrInvalidInput},
		{"retired", func() *storage.AuthorizedAssetFile { c := *base; c.RetiredAt = &now; return &c }(), ErrArchiveUnavailable},
		{"missing", func() *storage.AuthorizedAssetFile { c := *base; c.MissingSince = &now; return &c }(), ErrArchiveUnavailable},
		{"offline root", func() *storage.AuthorizedAssetFile {
			c := *base
			c.RootState = string(domain.LibraryRootStateOffline)
			return &c
		}(), ErrArchiveRootOffline},
		{"invalid format", func() *storage.AuthorizedAssetFile { c := *base; c.Format = "MOBI"; return &c }(), app.ErrInvalidInput},
		{"negative size", func() *storage.AuthorizedAssetFile { c := *base; c.FileSize = -1; return &c }(), app.ErrInvalidInput},
		{"invalid digest kind", func() *storage.AuthorizedAssetFile { c := *base; c.DigestKind = "MD5"; return &c }(), app.ErrInvalidInput},
		{"digest without kind", func() *storage.AuthorizedAssetFile { c := *base; c.DigestKind = ""; c.Digest = "abc"; return &c }(), app.ErrInvalidInput},
		{"malformed full digest", func() *storage.AuthorizedAssetFile {
			c := *base
			c.DigestKind = domain.DigestKindXXH3128Full
			c.Digest = "BAD"
			return &c
		}(), app.ErrInvalidInput},
		{"escaping path", func() *storage.AuthorizedAssetFile { c := *base; c.RelPathBytes = []byte("../escape.cbz"); return &c }(), app.ErrInvalidInput},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := opener.Inspect(t.Context(), tc.file); !errors.Is(err, tc.want) {
				t.Errorf("Inspect err = %v, want %v", err, tc.want)
			}
			if _, err := opener.OpenMember(t.Context(), tc.file, OpenMemberRequest{Ordinal: 0}); !errors.Is(err, tc.want) {
				t.Errorf("OpenMember err = %v, want %v", err, tc.want)
			}
		})
	}
	if got := openCalls.Load(); got != 0 {
		t.Fatalf("expected 0 OpenFile calls for ineligible files, got %d", got)
	}

	// Non-regular file (directory) must fail stale and never open.
	dirPath := filepath.Join(rootDir, "subdir")
	if err := os.Mkdir(dirPath, 0o755); err != nil {
		t.Fatalf("mkdir subdir: %v", err)
	}
	dirFile := *base
	dirFile.RelPathBytes = []byte("subdir")
	dirFile.RelPathDisplay = "subdir"
	if info, err := os.Stat(dirPath); err == nil {
		dirFile.FileSize = info.Size()
	}
	dirFile.DigestKind = ""
	dirFile.Digest = ""
	if _, err := opener.Inspect(t.Context(), &dirFile); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("directory Inspect err = %v, want ErrArchiveStale", err)
	}

	// Solid archive open with nil ExtractCache fails with ErrArchiveCacheUnavailable.
	solidSrc := filepath.Join("..", "container", "rar", "testdata", "solid-control.cbr")
	solidBytes, err := os.ReadFile(solidSrc)
	if err != nil {
		t.Fatalf("read solid-control.cbr: %v", err)
	}
	writeFixtureFile(t, rootDir, "solid.cbr", solidBytes)
	solidFile := makeAuthorizedAssetFile(t, "s1", rootDir, "solid.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
	if _, err := opener.OpenMember(t.Context(), solidFile, OpenMemberRequest{Ordinal: 2}); !errors.Is(err, ErrArchiveCacheUnavailable) || !errors.Is(err, container.ErrExtractionRequired) {
		t.Fatalf("solid open with nil cache err = %v, want ErrArchiveCacheUnavailable/ErrExtractionRequired", err)
	}

	// Raw non-UTF-8 path bytes must be forwarded verbatim without UTF-8 conversion.
	rawRel := []byte{'r', 'a', 'w', '_', 0xff, 0xfe, '.', 'c', 'b', 'z'}
	expectedJoined := append(append([]byte(nil), []byte(rootDir)...), '/')
	expectedJoined = append(expectedJoined, rawRel...)
	var gotRaw []byte
	rawOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats: reg,
		Limiter: limiter,
		OpenFile: func(_ context.Context, rawPath []byte) (PageReadAtCloser, error) {
			gotRaw = append([]byte(nil), rawPath...)
			return &memReadAtCloser{Reader: bytes.NewReader(cbzData)}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener raw: %v", err)
	}
	rawFile := &storage.AuthorizedAssetFile{
		AssetID:       "raw-1",
		VolumeID:      "vol-raw",
		LibraryID:     "lib-1",
		LibraryRootID: "root-1",
		RootPathBytes: []byte(rootDir),
		RootState:     string(domain.LibraryRootStateOnline),
		RelPathBytes:  rawRel,
		FileSize:      int64(len(cbzData)),
		Format:        domain.MediaFormatCBZ,
	}
	if _, err := rawOpener.Inspect(t.Context(), rawFile); err != nil {
		t.Fatalf("raw Inspect: %v", err)
	}
	if !bytes.Equal(gotRaw, expectedJoined) {
		t.Fatalf("raw path bytes = %x, want %x", gotRaw, expectedJoined)
	}

	// Production CBZ-only registry control rejects CBR and CB7.
	cbzOnlyOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats: newTestCBZOnlyRegistry(t),
		Limiter: limiter,
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener cbz-only: %v", err)
	}
	if _, err := cbzOnlyOpener.Inspect(t.Context(), solidFile); !errors.Is(err, container.ErrUnknownFormat) {
		t.Fatalf("cbz-only Inspect(CBR) err = %v, want container.ErrUnknownFormat", err)
	}
	cb7Bytes, err := os.ReadFile(filepath.Join("..", "container", "sevenzip", "testdata", "non-solid-control.cb7"))
	if err != nil {
		t.Fatalf("read non-solid-control.cb7: %v", err)
	}
	writeFixtureFile(t, rootDir, "ctrl.cb7", cb7Bytes)
	cb7File := makeAuthorizedAssetFile(t, "c7", rootDir, "ctrl.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
	if _, err := cbzOnlyOpener.Inspect(t.Context(), cb7File); !errors.Is(err, container.ErrUnknownFormat) {
		t.Fatalf("cbz-only Inspect(CB7) err = %v, want container.ErrUnknownFormat", err)
	}

	assertNoLeakedResources(t, limiter, nil, nil)
}

func TestArchiveOpenerRealFixturesDirectAndSolidParity(t *testing.T) {
	reg := newTestAllFormatsRegistry(t)
	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 4, WaitTimeout: testOpenerWaitTimeout})
	cache := newTestExtractCache(t, 16<<20, 2)
	var openHandles atomic.Int64

	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      reg,
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile:     trackingOpener(&openHandles),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}

	roDir := t.TempDir()
	t.Cleanup(func() {
		_ = os.Chmod(roDir, 0o755)
	})

	cbzControl := buildCBZBytes(t, []fixtureMember{
		{name: "dir/", isDir: true, method: zip.Store},
		{name: ".hidden/1.png", data: []byte("hidden"), method: zip.Store},
		{name: "__MACOSX/2.png", data: []byte("macos"), method: zip.Store},
		{name: "empty", data: nil, method: zip.Store},
		{name: "10.avif", data: []byte("avif-ten"), method: zip.Deflate},
		{name: "2.jxl", data: []byte("jxl-two"), method: zip.Store},
		{name: "a.png", data: []byte("dup-first"), method: zip.Deflate},
		{name: "a.png", data: []byte("dup-second"), method: zip.Store},
		{name: "ComicInfo.xml", data: []byte("<ComicInfo><Title>Control</Title></ComicInfo>"), method: zip.Deflate},
	})
	writeFixtureFile(t, roDir, "control.cbz", cbzControl)
	if err := os.Chmod(filepath.Join(roDir, "control.cbz"), 0o444); err != nil {
		t.Fatalf("chmod control.cbz: %v", err)
	}

	type fixtureCase struct {
		name      string
		rel       string
		data      []byte
		format    domain.MediaFormat
		container container.Format
		wantSolid bool
		wantMode  ArchiveDeliveryMode
	}

	cases := []fixtureCase{
		{name: "cbz-control", rel: "control.cbz", data: cbzControl, format: domain.MediaFormatCBZ, container: cbz.Format(), wantSolid: false, wantMode: ArchiveDeliveryDirect},
	}

	rarFixtures := []struct {
		file  string
		solid bool
	}{
		{"non-solid-control.cbr", false},
		{"non-solid-compressed.cbr", false},
		{"duplicate-names.cbr", false},
		{"empty-only.cbr", false},
		{"solid-control.cbr", true},
		{"solid-duplicates.cbr", true},
	}
	for _, rf := range rarFixtures {
		src := filepath.Join("..", "container", "rar", "testdata", rf.file)
		data := copyFileReadOnly(t, src, roDir, rf.file)
		mode := ArchiveDeliveryDirect
		if rf.solid {
			mode = ArchiveDeliverySolidCache
		}
		cases = append(cases, fixtureCase{
			name:      rf.file,
			rel:       rf.file,
			data:      data,
			format:    domain.MediaFormatCBR,
			container: rar.Format(),
			wantSolid: rf.solid,
			wantMode:  mode,
		})
	}

	cb7Fixtures := []struct {
		file  string
		solid bool
	}{
		{"non-solid-control.cb7", false},
		{"selection.cb7", false},
		{"empty-only.cb7", false},
		{"empty-tail.cb7", false},
		{"direct-lzma-encoded.cb7", false},
		{"direct-lzma2-encoded.cb7", false},
		{"solid-deflate.cb7", true},
		{"solid-dups.cb7", true},
		{"solid-zstd.cb7", true},
		{"mixed-streams.cb7", true},
		{"solid-lzma-encoded.cb7", true},
		{"solid-lzma2-encoded.cb7", true},
	}
	for _, cf := range cb7Fixtures {
		src := filepath.Join("..", "container", "sevenzip", "testdata", cf.file)
		data := copyFileReadOnly(t, src, roDir, cf.file)
		mode := ArchiveDeliveryDirect
		if cf.solid {
			mode = ArchiveDeliverySolidCache
		}
		cases = append(cases, fixtureCase{
			name:      cf.file,
			rel:       cf.file,
			data:      data,
			format:    domain.MediaFormatCB7,
			container: sevenzip.Format(),
			wantSolid: cf.solid,
			wantMode:  mode,
		})
	}

	// Make directory read-only so any accidental source write fails immediately.
	if err := os.Chmod(roDir, 0o555); err != nil {
		t.Fatalf("chmod roDir: %v", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantEntries, wantPages, wantCI, wantHasCI, wantDiag, wantPayloads := readFixtureGroundTruth(t, tc.container, tc.data)
			suppressed := []int(nil)
			if len(wantPages) > 1 {
				suppressed = []int{0}
			}
			asset := makeAuthorizedAssetFile(t, tc.name, roDir, tc.rel, tc.format, domain.DigestKindXXH364Partial, suppressed)

			meta, err := opener.Inspect(t.Context(), asset)
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			if meta.Provenance.SolidArchive != tc.wantSolid || meta.Provenance.DeliveryMode != tc.wantMode {
				t.Fatalf("provenance solid=%v mode=%s, want solid=%v mode=%s",
					meta.Provenance.SolidArchive, meta.Provenance.DeliveryMode, tc.wantSolid, tc.wantMode)
			}
			if tc.wantSolid {
				if !meta.Provenance.Revision.HasExtractRevision || meta.Provenance.ExtractCacheKey == "" {
					t.Fatalf("solid archive missing extract revision/key: %+v", meta.Provenance)
				}
			} else {
				if meta.Provenance.ExtractCacheKey != "" {
					t.Fatalf("direct archive unexpectedly set extract cache key: %s", meta.Provenance.ExtractCacheKey)
				}
				if tc.format == domain.MediaFormatCBR || tc.format == domain.MediaFormatCB7 {
					if !meta.Provenance.Revision.HasExtractRevision {
						t.Fatalf("direct %s archive missing full source revision", tc.format)
					}
				} else if meta.Provenance.Revision.HasExtractRevision {
					t.Fatalf("direct %s archive unexpectedly computed full extract revision", tc.format)
				}
			}

			// Verify entry order, names, sizes, directories, and diagnostics.
			if len(meta.Entries) != len(wantEntries) {
				t.Fatalf("entry count = %d, want %d", len(meta.Entries), len(wantEntries))
			}
			for i, we := range wantEntries {
				if !entriesEqual(meta.Entries[i], we) {
					t.Fatalf("entry[%d] = %+v, want %+v", i, meta.Entries[i], we)
				}
			}
			if len(meta.Pages) != len(wantPages) {
				t.Fatalf("page count = %d, want %d", len(meta.Pages), len(wantPages))
			}
			for i, wp := range wantPages {
				gp := meta.Pages[i]
				if gp.PageIndex != i || gp.PageNumber != i+1 || gp.Ordinal != wp.Index || !entriesEqual(gp.Entry, wp) {
					t.Fatalf("page[%d] = %+v, want ordinal %d entry %+v", i, gp, wp.Index, wp)
				}
				wantSup := slices.Contains(suppressed, i)
				if gp.Suppressed != wantSup {
					t.Fatalf("page[%d].Suppressed = %v, want %v", i, gp.Suppressed, wantSup)
				}
			}
			if meta.HasComicInfo != wantHasCI || (wantHasCI && !entriesEqual(meta.ComicInfo, wantCI)) {
				t.Fatalf("ComicInfo = (%v, %+v), want (%v, %+v)", meta.HasComicInfo, meta.ComicInfo, wantHasCI, wantCI)
			}
			if !slices.Equal(meta.Diagnostics.ImageCodecs, wantDiag.ImageCodecs) || meta.Diagnostics.InvalidUTF8Path != wantDiag.InvalidUTF8Path {
				t.Fatalf("Diagnostics = %+v, want %+v", meta.Diagnostics, wantDiag)
			}

			// Snapshot independence: mutating a Clone must not mutate original metadata.
			cloned := meta.Clone()
			if len(cloned.Entries) > 0 && len(cloned.Entries[0].NameBytes) > 0 {
				cloned.Entries[0].NameBytes[0] ^= 0xff
			}
			if len(cloned.Diagnostics.ImageCodecs) > 0 {
				cloned.Diagnostics.ImageCodecs[0] = "corrupted"
			}
			if len(meta.Entries) > 0 && len(meta.Entries[0].NameBytes) > 0 && !bytes.Equal(meta.Entries[0].NameBytes, wantEntries[0].NameBytes) {
				t.Fatalf("metadata Entries mutated via clone")
			}
			if !slices.Equal(meta.Diagnostics.ImageCodecs, wantDiag.ImageCodecs) {
				t.Fatalf("metadata Diagnostics mutated via clone")
			}

			// Open every regular non-suppressed member and verify byte equality.
			supOrdinals := make(map[int]bool)
			for _, p := range meta.Pages {
				if p.Suppressed {
					supOrdinals[p.Ordinal] = true
				}
			}
			rev := meta.Provenance.Revision
			for _, e := range meta.Entries {
				if e.IsDir || supOrdinals[e.Index] {
					continue
				}
				stream, openErr := opener.OpenMember(t.Context(), asset, OpenMemberRequest{
					Ordinal:          e.Index,
					ExpectedRevision: &rev,
				})
				if openErr != nil {
					t.Fatalf("OpenMember(ordinal=%d): %v", e.Index, openErr)
				}
				got := mustReadAllStream(t, stream)
				if !bytes.Equal(got, wantPayloads[e.Index]) {
					t.Fatalf("ordinal %d bytes len=%d != want len=%d", e.Index, len(got), len(wantPayloads[e.Index]))
				}
				if stream.Provenance.DeliveryMode != tc.wantMode || !stream.Provenance.Revision.Matches(rev) {
					t.Fatalf("stream provenance mismatch: %+v", stream.Provenance)
				}
			}
			assertNoLeakedResources(t, limiter, cache, &openHandles)
		})
	}

	// Verify large CBZ performs zero full-file hashing on direct Inspect + OpenMember.
	t.Run("cbz-no-full-file-hash", func(t *testing.T) {
		if err := os.Chmod(roDir, 0o755); err != nil {
			t.Fatalf("chmod roDir: %v", err)
		}
		bigPayload := bytes.Repeat([]byte("X"), 2*1024*1024)
		bigCBZ := buildCBZBytes(t, []fixtureMember{
			{name: "1.png", data: []byte("small-first"), method: zip.Store},
			{name: "2.png", data: bigPayload, method: zip.Store},
		})
		midStart := int64(bytes.Index(bigCBZ, bigPayload)) + 128*1024
		midEnd := int64(bytes.Index(bigCBZ, bigPayload)) + int64(len(bigPayload)) - 128*1024
		if midStart <= 0 || midEnd <= midStart {
			t.Fatalf("failed to locate interior range of big payload")
		}
		writeFixtureFile(t, roDir, "big.cbz", bigCBZ)
		var readBytes, interiorHits atomic.Int64
		bigOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats: reg,
			Limiter: limiter,
			OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				f, openErr := paths.OpenRaw(rawPath)
				if openErr != nil {
					return nil, openErr
				}
				openHandles.Add(1)
				th := &trackingHandle{
					PageReadAtCloser: f,
					openCount:        &openHandles,
					onReadAt: func(p []byte, off int64) (int, error) {
						n, re := f.ReadAt(p, off)
						if n > 0 {
							readBytes.Add(int64(n))
							readEnd := off + int64(n)
							if off < midEnd && readEnd > midStart {
								interiorHits.Add(1)
							}
						}
						return n, re
					},
				}
				return &statTrackingHandle{trackingHandle: th, stat: f}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener big: %v", err)
		}
		asset := makeAuthorizedAssetFile(t, "big", roDir, "big.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH364Partial, nil)
		meta, err := bigOpener.Inspect(t.Context(), asset)
		if err != nil {
			t.Fatalf("big Inspect: %v", err)
		}
		stream, err := bigOpener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: 0, ExpectedRevision: &meta.Provenance.Revision})
		if err != nil {
			t.Fatalf("big OpenMember(0): %v", err)
		}
		if got := mustReadAllStream(t, stream); string(got) != "small-first" {
			t.Fatalf("big page 0 = %q, want small-first", got)
		}
		if got := interiorHits.Load(); got != 0 {
			t.Fatalf("CBZ read interior of unrequested payload %d times; suspected full-file hashing", got)
		}
		if readBytes.Load() >= int64(len(bigCBZ)/4) {
			t.Fatalf("CBZ read too many bytes (%d of %d); suspected full-file hashing", readBytes.Load(), len(bigCBZ))
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})
}

func TestArchiveOpenerSuppressionAndInvalidSelectionNoDecodeOrExtract(t *testing.T) {
	var directOpens, solidVisits atomic.Int64
	reg := container.NewFormatRegistry()
	for _, base := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		wrapped := container.Format{
			Name:     base.Name,
			Priority: base.Priority,
			Sniff:    base.Sniff,
			Open: func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
				r, err := base.Open(ra, size)
				if err != nil {
					return nil, err
				}
				return &countingOpenReader{ContainerReader: r, opens: &directOpens}, nil
			},
		}
		if base.ListSolid != nil {
			wrapped.ListSolid = base.ListSolid
			wrapped.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				solidVisits.Add(1)
				return base.VisitSolid(ctx, ra, size, maxBytes, visit)
			}
		}
		if err := reg.Register(wrapped); err != nil {
			t.Fatalf("register wrapped %s: %v", base.Name, err)
		}
	}

	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
	cache := newTestExtractCache(t, 8<<20, 1)
	var openHandles atomic.Int64
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      reg,
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile:     trackingOpener(&openHandles),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}

	dir := t.TempDir()
	cbzDup := buildCBZBytes(t, []fixtureMember{
		{name: "dir/", isDir: true, method: zip.Store},
		{name: "a.png", data: []byte("first"), method: zip.Store},
		{name: "a.png", data: []byte("second"), method: zip.Store},
	})
	writeFixtureFile(t, dir, "dup.cbz", cbzDup)
	copyFileReadOnly(t, filepath.Join("..", "container", "rar", "testdata", "non-solid-control.cbr"), dir, "ns.cbr")
	copyFileReadOnly(t, filepath.Join("..", "container", "sevenzip", "testdata", "non-solid-control.cb7"), dir, "ns.cb7")
	copyFileReadOnly(t, filepath.Join("..", "container", "rar", "testdata", "solid-duplicates.cbr"), dir, "solid-dup.cbr")
	copyFileReadOnly(t, filepath.Join("..", "container", "sevenzip", "testdata", "solid-dups.cb7"), dir, "solid-dup.cb7")

	cases := []struct {
		rel    string
		format domain.MediaFormat
		solid  bool
	}{
		{"dup.cbz", domain.MediaFormatCBZ, false},
		{"ns.cbr", domain.MediaFormatCBR, false},
		{"ns.cb7", domain.MediaFormatCB7, false},
		{"solid-dup.cbr", domain.MediaFormatCBR, true},
		{"solid-dup.cb7", domain.MediaFormatCB7, true},
	}

	for _, tc := range cases {
		t.Run(tc.rel, func(t *testing.T) {
			asset := makeAuthorizedAssetFile(t, tc.rel, dir, tc.rel, tc.format, domain.DigestKindXXH364Partial, []int{0})
			meta, err := opener.Inspect(t.Context(), asset)
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			if len(meta.Pages) < 2 {
				t.Fatalf("expected >= 2 pages in %s, got %d", tc.rel, len(meta.Pages))
			}

			beforeDirect := directOpens.Load()
			beforeSolid := solidVisits.Load()
			beforeCache := cache.Budget().Usage().EntryCount

			var dirOrd int
			foundDir := false
			for _, e := range meta.Entries {
				if e.IsDir {
					dirOrd = e.Index
					foundDir = true
					break
				}
			}

			if _, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: -1}); !errors.Is(err, container.ErrEntryNotFound) {
				t.Errorf("negative ordinal err = %v, want ErrEntryNotFound", err)
			}
			if _, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: len(meta.Entries)}); !errors.Is(err, container.ErrEntryNotFound) {
				t.Errorf("out-of-range ordinal err = %v, want ErrEntryNotFound", err)
			}
			if foundDir {
				if _, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: dirOrd}); !errors.Is(err, container.ErrEntryNotFound) {
					t.Errorf("dir ordinal err = %v, want ErrEntryNotFound", err)
				}
			}
			supOrd := meta.Pages[0].Ordinal
			if _, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: supOrd}); !errors.Is(err, ErrArchivePageSuppressed) {
				t.Errorf("suppressed ordinal %d err = %v, want ErrArchivePageSuppressed", supOrd, err)
			}

			if got := directOpens.Load() - beforeDirect; got != 0 {
				t.Fatalf("direct member opens = %d, want 0", got)
			}
			if got := solidVisits.Load() - beforeSolid; got != 0 {
				t.Fatalf("solid visits = %d, want 0", got)
			}
			if got := cache.Budget().Usage().EntryCount - beforeCache; got != 0 {
				t.Fatalf("cache entries added = %d, want 0", got)
			}

			// Non-suppressed sibling (page 1) must open cleanly.
			sibOrd := meta.Pages[1].Ordinal
			stream, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{
				Ordinal:          sibOrd,
				ExpectedRevision: &meta.Provenance.Revision,
			})
			if err != nil {
				t.Fatalf("open sibling ordinal %d: %v", sibOrd, err)
			}
			data := mustReadAllStream(t, stream)
			if int64(len(data)) != meta.Pages[1].Entry.Size {
				t.Fatalf("sibling len=%d, want %d", len(data), meta.Pages[1].Entry.Size)
			}
			assertNoLeakedResources(t, limiter, cache, &openHandles)
		})
	}
}

func TestArchiveOpenerStaleFormatMismatchAndReplacement(t *testing.T) {
	var directOpens, solidVisits atomic.Int64
	reg := container.NewFormatRegistry()
	for _, base := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		wrapped := container.Format{
			Name:     base.Name,
			Priority: base.Priority,
			Sniff:    base.Sniff,
			Open: func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
				r, err := base.Open(ra, size)
				if err != nil {
					return nil, err
				}
				return &countingOpenReader{ContainerReader: r, opens: &directOpens}, nil
			},
		}
		if base.ListSolid != nil {
			wrapped.ListSolid = base.ListSolid
			wrapped.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				solidVisits.Add(1)
				return base.VisitSolid(ctx, ra, size, maxBytes, visit)
			}
		}
		if err := reg.Register(wrapped); err != nil {
			t.Fatalf("register wrapped %s: %v", base.Name, err)
		}
	}

	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
	cache := newTestExtractCache(t, 8<<20, 1)
	var openHandles atomic.Int64
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:      reg,
		Limiter:      limiter,
		ExtractCache: cache,
		OpenFile:     trackingOpener(&openHandles),
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}

	dir := t.TempDir()
	cbzV1 := buildCBZBytes(t, []fixtureMember{{name: "1.png", data: []byte("aaaa-page-v1"), method: zip.Store}})
	cbzV2 := buildCBZBytes(t, []fixtureMember{{name: "1.png", data: []byte("bbbb-page-v2"), method: zip.Store}})
	writeFixtureFile(t, dir, "book.cbz", cbzV1)
	assetCBZ := makeAuthorizedAssetFile(t, "cbz-1", dir, "book.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH364Partial, nil)

	// Size mismatch.
	badSize := *assetCBZ
	badSize.FileSize++
	if _, err := opener.Inspect(t.Context(), &badSize); !errors.Is(err, ErrArchiveStale) || !errors.Is(err, extractcache.ErrStaleSource) {
		t.Fatalf("size mismatch err = %v, want ErrArchiveStale/ErrStaleSource", err)
	}

	// Partial digest mismatch.
	badPartial := *assetCBZ
	badPartial.Digest = "0000000000000000"
	if _, err := opener.Inspect(t.Context(), &badPartial); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("partial mismatch err = %v, want ErrArchiveStale", err)
	}

	// Full digest mismatch.
	badFull := makeAuthorizedAssetFile(t, "cbz-full", dir, "book.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH3128Full, nil)
	badFull.Digest = strings.Repeat("0", 32)
	if _, err := opener.Inspect(t.Context(), badFull); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("full digest mismatch err = %v, want ErrArchiveStale", err)
	}

	// Format mismatch (CBZ bytes claimed to be CBR) with zero decode/extraction.
	badFmt := *assetCBZ
	badFmt.Format = domain.MediaFormatCBR
	if _, err := opener.Inspect(t.Context(), &badFmt); !errors.Is(err, ErrArchiveFormatMismatch) {
		t.Fatalf("format mismatch err = %v, want ErrArchiveFormatMismatch", err)
	}
	if directOpens.Load() != 0 || solidVisits.Load() != 0 {
		t.Fatalf("unexpected decode/extract on mismatch checks: direct=%d solid=%d", directOpens.Load(), solidVisits.Load())
	}

	// Replacement between Inspect and OpenMember (same size, different bytes).
	metaCBZ, err := opener.Inspect(t.Context(), assetCBZ)
	if err != nil {
		t.Fatalf("Inspect cbzV1: %v", err)
	}
	writeFixtureFile(t, dir, "book.cbz", cbzV2)
	if _, err := opener.OpenMember(t.Context(), assetCBZ, OpenMemberRequest{
		Ordinal:          0,
		ExpectedRevision: &metaCBZ.Provenance.Revision,
	}); !errors.Is(err, ErrArchiveStale) {
		t.Fatalf("replaced cbz OpenMember err = %v, want ErrArchiveStale", err)
	}
	// Updated AuthorizedAssetFile succeeds.
	assetCBZv2 := makeAuthorizedAssetFile(t, "cbz-2", dir, "book.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH364Partial, nil)
	s, err := opener.OpenMember(t.Context(), assetCBZv2, OpenMemberRequest{Ordinal: 0})
	if err != nil {
		t.Fatalf("OpenMember cbzV2: %v", err)
	}
	if got := string(mustReadAllStream(t, s)); got != "bbbb-page-v2" {
		t.Fatalf("cbzV2 content = %q, want bbbb-page-v2", got)
	}

	// Same-size, same-partial-fingerprint, different-middle-bytes solid replacement.
	t.Run("solid-same-partial-different-middle", func(t *testing.T) {
		rawSolid, err := os.ReadFile(filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"))
		if err != nil {
			t.Fatalf("read solid-deflate.cb7: %v", err)
		}
		// Pad beyond 2*PartialSegmentBytes with a dummy suffix outside the 7z
		// stream (ignored by partial-head+tail when mutated in middle).
		midBuf := make([]byte, len(rawSolid)+16384)
		copy(midBuf, rawSolid)
		midIdx := 8192
		midBuf[midIdx] = 'A'

		// Use a custom non-statable handle so only digest comparison detects the flip.
		var cur atomic.Pointer[[]byte]
		cur.Store(&midBuf)
		partial, err := scanner.PartialFingerprint(bytes.NewReader(midBuf), int64(len(midBuf)))
		if err != nil {
			t.Fatalf("PartialFingerprint: %v", err)
		}
		midOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      reg,
			Limiter:      limiter,
			ExtractCache: cache,
			OpenFile: func(_ context.Context, _ []byte) (PageReadAtCloser, error) {
				b := *cur.Load()
				return &memReadAtCloser{Reader: bytes.NewReader(b)}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener mid: %v", err)
		}
		asset := &storage.AuthorizedAssetFile{
			AssetID:       "mid-1",
			VolumeID:      "vol-mid",
			LibraryID:     "lib-1",
			LibraryRootID: "root-1",
			RootPathBytes: []byte(dir),
			RootState:     string(domain.LibraryRootStateOnline),
			RelPathBytes:  []byte("mid.cb7"),
			FileSize:      int64(len(midBuf)),
			Format:        domain.MediaFormatCB7,
			DigestKind:    domain.DigestKindXXH364Partial,
			Digest:        partial,
		}
		meta, err := midOpener.Inspect(t.Context(), asset)
		if err != nil {
			t.Fatalf("mid Inspect: %v", err)
		}

		// Flip a middle byte: partial fingerprint stays identical!
		flipped := slices.Clone(midBuf)
		flipped[midIdx] = 'B'
		partial2, err := scanner.PartialFingerprint(bytes.NewReader(flipped), int64(len(flipped)))
		if err != nil {
			t.Fatalf("PartialFingerprint flipped: %v", err)
		}
		if partial2 != partial {
			t.Fatalf("expected identical partial fingerprint: %s != %s", partial2, partial)
		}
		cur.Store(&flipped)

		beforeVisits := solidVisits.Load()
		if _, err := midOpener.OpenMember(t.Context(), asset, OpenMemberRequest{
			Ordinal:          meta.Pages[0].Ordinal,
			ExpectedRevision: &meta.Provenance.Revision,
		}); !errors.Is(err, ErrArchiveStale) {
			t.Fatalf("flipped middle byte err = %v, want ErrArchiveStale", err)
		}
		if solidVisits.Load() != beforeVisits {
			t.Fatalf("expected 0 solid visits on stale full revision")
		}
	})

	// Direct-to-solid swap rejected with ErrArchiveStale.
	t.Run("direct-to-solid-swap", func(t *testing.T) {
		nsBytes, err := os.ReadFile(filepath.Join("..", "container", "rar", "testdata", "non-solid-control.cbr"))
		if err != nil {
			t.Fatalf("read non-solid-control.cbr: %v", err)
		}
		solidBytes, err := os.ReadFile(filepath.Join("..", "container", "rar", "testdata", "solid-control.cbr"))
		if err != nil {
			t.Fatalf("read solid-control.cbr: %v", err)
		}
		writeFixtureFile(t, dir, "swap.cbr", nsBytes)
		nsAsset := makeAuthorizedAssetFile(t, "swap-1", dir, "swap.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
		nsMeta, err := opener.Inspect(t.Context(), nsAsset)
		if err != nil {
			t.Fatalf("Inspect ns: %v", err)
		}
		writeFixtureFile(t, dir, "swap.cbr", solidBytes)
		solidAsset := makeAuthorizedAssetFile(t, "swap-2", dir, "swap.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil)
		if _, err := opener.OpenMember(t.Context(), solidAsset, OpenMemberRequest{
			Ordinal:          0,
			ExpectedRevision: &nsMeta.Provenance.Revision,
		}); !errors.Is(err, ErrArchiveStale) {
			t.Fatalf("direct->solid swap err = %v, want ErrArchiveStale", err)
		}
	})

	assertNoLeakedResources(t, limiter, cache, &openHandles)
}

func buildStoredRAR4(front, mid, end []byte) []byte {
	var buf bytes.Buffer
	buf.Write([]byte{'R', 'a', 'r', '!', 0x1a, 0x07, 0x00})

	mainHdr := make([]byte, 13)
	mainHdr[2] = 0x73
	binary.LittleEndian.PutUint16(mainHdr[5:7], uint16(len(mainHdr)))
	binary.LittleEndian.PutUint16(mainHdr[0:2], uint16(crc32.ChecksumIEEE(mainHdr[2:])))
	buf.Write(mainHdr)

	writeFile := func(name string, data []byte) {
		hdr := make([]byte, 32+len(name))
		hdr[2] = 0x74
		binary.LittleEndian.PutUint16(hdr[3:5], 0x8000)
		binary.LittleEndian.PutUint16(hdr[5:7], uint16(len(hdr)))
		binary.LittleEndian.PutUint32(hdr[7:11], uint32(len(data)))
		binary.LittleEndian.PutUint32(hdr[11:15], uint32(len(data)))
		hdr[15] = 0x03
		binary.LittleEndian.PutUint32(hdr[16:20], crc32.ChecksumIEEE(data))
		hdr[24] = 20
		hdr[25] = 0x30
		binary.LittleEndian.PutUint16(hdr[26:28], uint16(len(name)))
		binary.LittleEndian.PutUint32(hdr[28:32], 0o100644)
		copy(hdr[32:], name)
		binary.LittleEndian.PutUint16(hdr[0:2], uint16(crc32.ChecksumIEEE(hdr[2:])))
		buf.Write(hdr)
		buf.Write(data)
	}
	writeFile("front.bin", front)
	writeFile("001.png", mid)
	writeFile("end.bin", end)

	endHdr := []byte{0, 0, 0x7b, 0x00, 0x40, 0x07, 0x00}
	binary.LittleEndian.PutUint16(endHdr[0:2], uint16(crc32.ChecksumIEEE(endHdr[2:])))
	buf.Write(endHdr)
	return buf.Bytes()
}

func encodeSevenZipUint64(v uint64) []byte {
	if v < 0x80 {
		return []byte{byte(v)}
	}
	var out [9]byte
	for n := 1; n <= 8; n++ {
		if n == 8 || v < uint64(1)<<(7*(n+1)) {
			if n == 8 {
				out[0] = 0xff
			} else {
				out[0] = byte(0xff<<(8-n)) | byte(v>>(8*n))
			}
			for i := range n {
				out[1+i] = byte(v >> (8 * i))
			}
			return out[:1+n]
		}
	}
	return nil
}

func buildStoredCB7(front, mid, end []byte) []byte {
	members := []struct {
		name string
		data []byte
	}{
		{"front.bin", front},
		{"001.png", mid},
		{"end.bin", end},
	}
	var packed bytes.Buffer
	for _, m := range members {
		packed.Write(m.data)
	}

	var names bytes.Buffer
	for _, m := range members {
		for _, u := range utf16.Encode([]rune(m.name + "\x00")) {
			_ = binary.Write(&names, binary.LittleEndian, u)
		}
	}

	var hdr bytes.Buffer
	hdr.WriteByte(0x01) // kHeader
	hdr.WriteByte(0x04) // kMainStreamsInfo
	hdr.WriteByte(0x06) // kPackInfo
	hdr.Write(encodeSevenZipUint64(0))
	hdr.Write(encodeSevenZipUint64(uint64(len(members))))
	hdr.WriteByte(0x09) // kSize
	for _, m := range members {
		hdr.Write(encodeSevenZipUint64(uint64(len(m.data))))
	}
	hdr.WriteByte(0x00) // kEnd PackInfo
	hdr.WriteByte(0x07) // kUnpackInfo
	hdr.WriteByte(0x0b) // kFolder
	hdr.Write(encodeSevenZipUint64(uint64(len(members))))
	hdr.WriteByte(0x00) // external=0
	for range members {
		hdr.Write(encodeSevenZipUint64(1)) // numCoders=1
		hdr.WriteByte(0x01)                // idSize=1 (Copy)
		hdr.WriteByte(0x00)                // Copy coder ID
	}
	hdr.WriteByte(0x0c) // kCodersUnpackSize
	for _, m := range members {
		hdr.Write(encodeSevenZipUint64(uint64(len(m.data))))
	}
	hdr.WriteByte(0x00) // kEnd UnpackInfo
	hdr.WriteByte(0x00) // kEnd MainStreamsInfo
	hdr.WriteByte(0x05) // kFilesInfo
	hdr.Write(encodeSevenZipUint64(uint64(len(members))))
	hdr.WriteByte(0x11) // kName
	hdr.Write(encodeSevenZipUint64(uint64(1 + names.Len())))
	hdr.WriteByte(0x00) // external=0
	hdr.Write(names.Bytes())
	hdr.WriteByte(0x00) // kEnd FilesInfo
	hdr.WriteByte(0x00) // kEnd Header

	nextHdr := hdr.Bytes()
	var buf bytes.Buffer
	buf.Write([]byte{'7', 'z', 0xbc, 0xaf, 0x27, 0x1c, 0x00, 0x04})
	buf.Write(make([]byte, 4)) // start header CRC placeholder
	var start [20]byte
	binary.LittleEndian.PutUint64(start[0:8], uint64(packed.Len()))
	binary.LittleEndian.PutUint64(start[8:16], uint64(len(nextHdr)))
	binary.LittleEndian.PutUint32(start[16:20], crc32.ChecksumIEEE(nextHdr))
	buf.Write(start[:])
	buf.Write(packed.Bytes())
	buf.Write(nextHdr)
	out := buf.Bytes()
	binary.LittleEndian.PutUint32(out[8:12], crc32.ChecksumIEEE(out[12:32]))
	return out
}

func TestArchiveOpenerDirectCBRAndCB7FullRevisionAffinity(t *testing.T) {
	front := bytes.Repeat([]byte("F"), 5000)
	midA := bytes.Repeat([]byte("A"), 32)
	midB := bytes.Repeat([]byte("B"), 32)
	end := bytes.Repeat([]byte("E"), 5000)

	cases := []struct {
		name   string
		rel    string
		format domain.MediaFormat
		base   container.Format
		dataA  []byte
		dataB  []byte
	}{
		{
			name:   "direct-rar4-stored",
			rel:    "direct.cbr",
			format: domain.MediaFormatCBR,
			base:   rar.Format(),
			dataA:  buildStoredRAR4(front, midA, end),
			dataB:  buildStoredRAR4(front, midB, end),
		},
		{
			name:   "direct-cb7-stored",
			rel:    "direct.cb7",
			format: domain.MediaFormatCB7,
			base:   sevenzip.Format(),
			dataA:  buildStoredCB7(front, midA, end),
			dataB:  buildStoredCB7(front, midB, end),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.dataA) != len(tc.dataB) {
				t.Fatalf("expected equal archive lengths: %d != %d", len(tc.dataA), len(tc.dataB))
			}

			var memberOpens atomic.Int64
			reg := container.NewFormatRegistry()
			if err := reg.Register(cbz.Format()); err != nil {
				t.Fatalf("register cbz: %v", err)
			}
			if err := reg.Register(container.Format{
				Name:  tc.base.Name,
				Sniff: tc.base.Sniff,
				Open: func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
					r, err := tc.base.Open(ra, size)
					if err != nil {
						return nil, err
					}
					return &countingOpenReader{ContainerReader: r, opens: &memberOpens}, nil
				},
				ListSolid:  tc.base.ListSolid,
				VisitSolid: tc.base.VisitSolid,
			}); err != nil {
				t.Fatalf("register %s: %v", tc.name, err)
			}

			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
			var openHandles atomic.Int64
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:  reg,
				Limiter:  limiter,
				OpenFile: trackingOpener(&openHandles),
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}

			dir := t.TempDir()
			fullPath := writeFixtureFile(t, dir, tc.rel, tc.dataA)
			stat1, err := os.Stat(fullPath)
			if err != nil {
				t.Fatalf("stat1: %v", err)
			}
			asset := makeAuthorizedAssetFile(t, tc.name, dir, tc.rel, tc.format, domain.DigestKindXXH364Partial, nil)

			metaA, err := opener.Inspect(t.Context(), asset)
			if err != nil {
				t.Fatalf("Inspect A: %v", err)
			}
			if metaA.Provenance.SolidArchive || metaA.Provenance.DeliveryMode != ArchiveDeliveryDirect {
				t.Fatalf("expected direct provenance, got %+v", metaA.Provenance)
			}
			if !metaA.Provenance.Revision.HasExtractRevision {
				t.Fatalf("expected direct %s Inspect to record full source revision", tc.format)
			}
			if metaA.Provenance.ExtractCacheKey != "" {
				t.Fatalf("expected empty ExtractCacheKey for direct %s", tc.format)
			}
			if len(metaA.Pages) != 1 {
				t.Fatalf("expected 1 page (001.png), got %d", len(metaA.Pages))
			}
			pageOrd := metaA.Pages[0].Ordinal
			revA := metaA.Provenance.Revision

			// Pinned open before rewrite yields midA.
			streamA, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: pageOrd, ExpectedRevision: &revA})
			if err != nil {
				t.Fatalf("OpenMember A: %v", err)
			}
			if got := mustReadAllStream(t, streamA); !bytes.Equal(got, midA) {
				t.Fatalf("member A bytes = %q, want %q", got, midA)
			}

			// Partial-only ExpectedRevision (missing full revision) must fail stale before decode.
			partialOnlyRev := revA
			partialOnlyRev.HasExtractRevision = false
			partialOnlyRev.ExtractRevision = extractcache.Revision{}
			beforeOpens := memberOpens.Load()
			if _, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: pageOrd, ExpectedRevision: &partialOnlyRev}); !errors.Is(err, ErrArchiveStale) {
				t.Fatalf("partial-only ExpectedRevision err = %v, want ErrArchiveStale", err)
			}
			if memberOpens.Load() != beforeOpens {
				t.Fatalf("expected 0 member opens for partial-only ExpectedRevision")
			}

			// Rewrite the same inode in place with midB bytes and restore original mtime.
			f, err := os.OpenFile(fullPath, os.O_WRONLY, 0)
			if err != nil {
				t.Fatalf("open for in-place rewrite: %v", err)
			}
			if _, err := f.WriteAt(tc.dataB, 0); err != nil {
				_ = f.Close()
				t.Fatalf("write in place: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close rewrite: %v", err)
			}
			if err := os.Chtimes(fullPath, stat1.ModTime(), stat1.ModTime()); err != nil {
				t.Fatalf("restore mtime: %v", err)
			}
			stat2, err := os.Stat(fullPath)
			if err != nil {
				t.Fatalf("stat2: %v", err)
			}
			if !os.SameFile(stat1, stat2) || stat1.Size() != stat2.Size() || stat1.Mode() != stat2.Mode() || !stat1.ModTime().Equal(stat2.ModTime()) {
				t.Fatalf("expected identical inode/size/mode/mtime after in-place rewrite")
			}
			partialB, err := scanner.PartialFingerprint(bytes.NewReader(tc.dataB), int64(len(tc.dataB)))
			if err != nil {
				t.Fatalf("PartialFingerprint B: %v", err)
			}
			if partialB != asset.Digest {
				t.Fatalf("expected identical partial fingerprint: %s != %s", partialB, asset.Digest)
			}

			// Stale pinned open must fail before member decoding.
			beforeStaleOpens := memberOpens.Load()
			if _, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: pageOrd, ExpectedRevision: &revA}); !errors.Is(err, ErrArchiveStale) || !errors.Is(err, extractcache.ErrStaleSource) {
				t.Fatalf("stale in-place rewrite err = %v, want ErrArchiveStale/ErrStaleSource", err)
			}
			if memberOpens.Load() != beforeStaleOpens {
				t.Fatalf("expected 0 member decodes on stale direct %s rewrite, got %d", tc.format, memberOpens.Load()-beforeStaleOpens)
			}

			// Healthy follow-up with fresh Inspect returns midB and a distinct full revision.
			metaB, err := opener.Inspect(t.Context(), asset)
			if err != nil {
				t.Fatalf("Inspect B: %v", err)
			}
			if metaB.Provenance.Revision.Matches(revA) || metaB.Provenance.Revision.ExtractRevision == revA.ExtractRevision {
				t.Fatalf("expected updated full revision after in-place rewrite")
			}
			revB := metaB.Provenance.Revision
			streamB, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: pageOrd, ExpectedRevision: &revB})
			if err != nil {
				t.Fatalf("OpenMember B: %v", err)
			}
			if got := mustReadAllStream(t, streamB); !bytes.Equal(got, midB) {
				t.Fatalf("member B bytes = %q, want %q", got, midB)
			}

			// Recorded XXH3_128_FULL reuses verified digest without repeating a full hash.
			// Use 80 KiB front/end padding so the middle region is outside both the
			// 4 KiB partial head and the 64 KiB ZIP EOCD probe window.
			bigFront := bytes.Repeat([]byte("F"), 80*1024)
			bigEnd := bytes.Repeat([]byte("E"), 80*1024)
			var bigData []byte
			if tc.format == domain.MediaFormatCBR {
				bigData = buildStoredRAR4(bigFront, midA, bigEnd)
			} else {
				bigData = buildStoredCB7(bigFront, midA, bigEnd)
			}
			bigRel := "big-" + tc.rel
			writeFixtureFile(t, dir, bigRel, bigData)
			fullAsset := makeAuthorizedAssetFile(t, tc.name+"-full", dir, bigRel, tc.format, domain.DigestKindXXH3128Full, nil)
			midStart := int64(16 * 1024)
			midEnd := int64(len(bigData)) - 72*1024
			var midReadBytes atomic.Int64
			singleHashOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats: reg,
				Limiter: limiter,
				OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
					fh, openErr := paths.OpenRaw(rawPath)
					if openErr != nil {
						return nil, openErr
					}
					openHandles.Add(1)
					th := &trackingHandle{
						PageReadAtCloser: fh,
						openCount:        &openHandles,
						onReadAt: func(p []byte, off int64) (int, error) {
							n, re := fh.ReadAt(p, off)
							if n > 0 {
								lo := max(off, midStart)
								hi := min(off+int64(n), midEnd)
								if hi > lo {
									midReadBytes.Add(hi - lo)
								}
							}
							return n, re
						},
					}
					return &statTrackingHandle{trackingHandle: th, stat: fh}, nil
				},
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener singleHash: %v", err)
			}
			metaFull, err := singleHashOpener.Inspect(t.Context(), fullAsset)
			if err != nil {
				t.Fatalf("Inspect fullAsset: %v", err)
			}
			if !metaFull.Provenance.Revision.HasExtractRevision || metaFull.Provenance.Revision.ExtractRevision.Digest.String() != fullAsset.Digest {
				t.Fatalf("full digest revision mismatch")
			}
			midSpan := midEnd - midStart
			// Allow up to one 4 KiB buffered header read by rardecode.List at the
			// middle member offset; a repeated full hash would read >= 2*midSpan.
			if got := midReadBytes.Load(); got < midSpan || got > midSpan+4096 {
				t.Fatalf("middle region read %d bytes, want [%d, %d] (one full hash pass)", got, midSpan, midSpan+4096)
			}

			assertNoLeakedResources(t, limiter, nil, &openHandles)
		})
	}
}

func TestArchiveOpenerSharedColdExtractionWarmHitAndCallerValidation(t *testing.T) {
	solidFixtures := []struct {
		name   string
		rel    string
		format domain.MediaFormat
		base   container.Format
	}{
		{"solid-cbr", filepath.Join("..", "container", "rar", "testdata", "solid-control.cbr"), domain.MediaFormatCBR, rar.Format()},
		{"solid-cb7", filepath.Join("..", "container", "sevenzip", "testdata", "solid-dups.cb7"), domain.MediaFormatCB7, sevenzip.Format()},
	}

	for _, fx := range solidFixtures {
		t.Run(fx.name, func(t *testing.T) {
			var visitCount atomic.Int64
			visitEntered := make(chan struct{}, 4)
			releaseVisit := make(chan struct{})
			var releaseOnce sync.Once
			t.Cleanup(func() { releaseOnce.Do(func() { close(releaseVisit) }) })

			reg := container.NewFormatRegistry()
			wrapped := container.Format{
				Name:      fx.base.Name,
				Sniff:     fx.base.Sniff,
				Open:      fx.base.Open,
				ListSolid: fx.base.ListSolid,
				VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
					visitCount.Add(1)
					select {
					case visitEntered <- struct{}{}:
					default:
					}
					select {
					case <-releaseVisit:
					case <-ctx.Done():
						return ctx.Err()
					}
					return fx.base.VisitSolid(ctx, ra, size, maxBytes, visit)
				},
			}
			if err := reg.Register(wrapped); err != nil {
				t.Fatalf("register %s: %v", fx.name, err)
			}

			dir := t.TempDir()
			data, err := os.ReadFile(fx.rel)
			if err != nil {
				t.Fatalf("read %s: %v", fx.rel, err)
			}
			_, _, _, _, _, payloads := readFixtureGroundTruth(t, fx.base, data)

			writeFixtureFile(t, dir, "p1"+filepath.Ext(fx.rel), data)
			p2Path := writeFixtureFile(t, dir, "p2"+filepath.Ext(fx.rel), data)
			writeFixtureFile(t, dir, "p3"+filepath.Ext(fx.rel), data)

			// Use capacity 2 so caller 2 finishes InspectDirect + ListSolid while caller 1 holds VisitSolid.
			limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 4, WaitTimeout: testOpenerWaitTimeout})
			cache := newTestExtractCache(t, 8<<20, 2)
			var openHandles atomic.Int64
			ctx2 := newWaitSignalContext(t.Context())
			var p2Closes atomic.Int64
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{
				Formats:      reg,
				Limiter:      limiter,
				ExtractCache: cache,
				OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					f, openErr := paths.OpenRaw(rawPath)
					if openErr != nil {
						return nil, openErr
					}
					openHandles.Add(1)
					isP2 := string(rawPath) == p2Path
					th := &trackingHandle{
						PageReadAtCloser: f,
						openCount:        &openHandles,
						onClose: func() error {
							cerr := f.Close()
							if isP2 && p2Closes.Add(1) == 1 {
								ctx2.arm()
							}
							return cerr
						},
					}
					return &statTrackingHandle{trackingHandle: th, stat: f}, nil
				},
			})
			if err != nil {
				t.Fatalf("NewArchiveOpener: %v", err)
			}

			asset1 := makeAuthorizedAssetFile(t, "a1", dir, "p1"+filepath.Ext(fx.rel), fx.format, domain.DigestKindXXH364Partial, nil)
			asset2 := makeAuthorizedAssetFile(t, "a2", dir, "p2"+filepath.Ext(fx.rel), fx.format, domain.DigestKindXXH364Partial, nil)
			asset3 := makeAuthorizedAssetFile(t, "a3", dir, "p3"+filepath.Ext(fx.rel), fx.format, domain.DigestKindXXH364Partial, nil)

			meta1, err := opener.Inspect(t.Context(), asset1)
			if err != nil {
				t.Fatalf("Inspect p1: %v", err)
			}
			if len(meta1.Pages) < 2 {
				t.Fatalf("expected >= 2 pages, got %d", len(meta1.Pages))
			}

			type callRes struct {
				data []byte
				err  error
			}
			ch1 := make(chan callRes, 1)
			ch2 := make(chan callRes, 1)
			go func() {
				s, e := opener.OpenMember(t.Context(), asset1, OpenMemberRequest{Ordinal: meta1.Pages[0].Ordinal})
				if e != nil {
					ch1 <- callRes{err: e}
					return
				}
				b, re := io.ReadAll(s)
				ce := s.Close()
				ch1 <- callRes{data: b, err: errors.Join(re, ce)}
			}()
			waitOpenerSignal(t, visitEntered, "shared cold extraction entry")
			go func() {
				s, e := opener.OpenMember(ctx2, asset2, OpenMemberRequest{Ordinal: meta1.Pages[1].Ordinal})
				if e != nil {
					ch2 <- callRes{err: e}
					return
				}
				b, re := io.ReadAll(s)
				ce := s.Close()
				ch2 <- callRes{data: b, err: errors.Join(re, ce)}
			}()
			waitOpenerSignalOrDone(t, ctx2.joined, ch2, "caller 2 joined shared pool wait")
			if st := limiter.Stats(); st.Active != 1 {
				t.Fatalf("expected only visitor permit active while caller 2 waits, got active=%d", st.Active)
			}

			releaseOnce.Do(func() { close(releaseVisit) })
			res1 := recvOpenerBounded(t, ch1, "caller 1 result")
			res2 := recvOpenerBounded(t, ch2, "caller 2 result")
			if res1.err != nil || res2.err != nil {
				t.Fatalf("shared cold errs: c1=%v c2=%v", res1.err, res2.err)
			}
			if !bytes.Equal(res1.data, payloads[meta1.Pages[0].Ordinal]) {
				t.Fatalf("caller 1 payload mismatch")
			}
			if !bytes.Equal(res2.data, payloads[meta1.Pages[1].Ordinal]) {
				t.Fatalf("caller 2 payload mismatch")
			}
			if got := visitCount.Load(); got != 1 {
				t.Fatalf("VisitSolid count = %d, want 1", got)
			}

			// Independent warm hit by caller 3 with different AssetID and path.
			s3, err := opener.OpenMember(t.Context(), asset3, OpenMemberRequest{Ordinal: meta1.Pages[0].Ordinal})
			if err != nil {
				t.Fatalf("warm hit open: %v", err)
			}
			if got := mustReadAllStream(t, s3); !bytes.Equal(got, payloads[meta1.Pages[0].Ordinal]) {
				t.Fatalf("warm hit payload mismatch")
			}
			if got := visitCount.Load(); got != 1 {
				t.Fatalf("expected warm hit without re-extraction, visits=%d", got)
			}
			assertNoLeakedResources(t, limiter, cache, &openHandles)
		})
	}

	// Cancelling the initiating caller while caller 2 is joined and immediately
	// mutating/reusing caller 1's AuthorizedAssetFile must not corrupt the shared job.
	t.Run("caller-cancel-and-input-reuse", func(t *testing.T) {
		var visitCount atomic.Int64
		visitEntered := make(chan struct{}, 2)
		releaseVisit := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseVisit) }) })

		base := sevenzip.Format()
		reg := container.NewFormatRegistry()
		if err := reg.Register(container.Format{
			Name:      base.Name,
			Sniff:     base.Sniff,
			Open:      base.Open,
			ListSolid: base.ListSolid,
			VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				visitCount.Add(1)
				select {
				case visitEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseVisit:
				case <-ctx.Done():
					return ctx.Err()
				}
				return base.VisitSolid(ctx, ra, size, maxBytes, visit)
			},
		}); err != nil {
			t.Fatalf("register cb7: %v", err)
		}

		dir := t.TempDir()
		data, err := os.ReadFile(filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"))
		if err != nil {
			t.Fatalf("read solid-deflate.cb7: %v", err)
		}
		_, _, _, _, _, payloads := readFixtureGroundTruth(t, base, data)
		writeFixtureFile(t, dir, "p1.cb7", data)
		p2Path := writeFixtureFile(t, dir, "p2.cb7", data)
		p3Path := writeFixtureFile(t, dir, "p3.cb7", data)
		writeFixtureFile(t, dir, "p4.cb7", data)

		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 4, WaitTimeout: testOpenerWaitTimeout})
		cache := newTestExtractCache(t, 8<<20, 2)
		var openHandles atomic.Int64
		ctx2 := newWaitSignalContext(t.Context())
		ctx3 := newWaitSignalContext(t.Context())
		var p2Closes, p3Closes atomic.Int64
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      reg,
			Limiter:      limiter,
			ExtractCache: cache,
			OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				f, openErr := paths.OpenRaw(rawPath)
				if openErr != nil {
					return nil, openErr
				}
				openHandles.Add(1)
				pathStr := string(rawPath)
				th := &trackingHandle{
					PageReadAtCloser: f,
					openCount:        &openHandles,
					onClose: func() error {
						cerr := f.Close()
						if pathStr == p2Path && p2Closes.Add(1) == 1 {
							ctx2.arm()
						}
						if pathStr == p3Path && p3Closes.Add(1) == 1 {
							ctx3.arm()
						}
						return cerr
					},
				}
				return &statTrackingHandle{trackingHandle: th, stat: f}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}

		asset1 := makeAuthorizedAssetFile(t, "k1", dir, "p1.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
		asset2 := makeAuthorizedAssetFile(t, "k2", dir, "p2.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
		asset3 := makeAuthorizedAssetFile(t, "k3", dir, "p3.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
		asset4 := makeAuthorizedAssetFile(t, "k4", dir, "p4.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)

		meta, err := opener.Inspect(t.Context(), asset1)
		if err != nil {
			t.Fatalf("Inspect: %v", err)
		}
		targetOrd := meta.Pages[0].Ordinal

		type callRes struct {
			data []byte
			err  error
		}
		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		err1Ch := make(chan error, 1)
		res2Ch := make(chan callRes, 1)
		err3Ch := make(chan error, 1)

		go func() {
			s, e := opener.OpenMember(ctx1, asset1, OpenMemberRequest{Ordinal: targetOrd})
			if e == nil {
				_, re := io.ReadAll(s)
				e = errors.Join(re, s.Close())
			}
			err1Ch <- e
		}()
		waitOpenerSignal(t, visitEntered, "shared cold job entered")

		go func() {
			s, e := opener.OpenMember(ctx2, asset2, OpenMemberRequest{Ordinal: targetOrd})
			if e != nil {
				res2Ch <- callRes{err: e}
				return
			}
			b, re := io.ReadAll(s)
			ce := s.Close()
			res2Ch <- callRes{data: b, err: errors.Join(re, ce)}
		}()
		go func() {
			s, e := opener.OpenMember(ctx3, asset3, OpenMemberRequest{Ordinal: targetOrd})
			if e == nil {
				_, re := io.ReadAll(s)
				e = errors.Join(re, s.Close())
			}
			err3Ch <- e
		}()

		waitOpenerSignalOrDone(t, ctx2.joined, res2Ch, "caller 2 joined shared pool wait")
		waitOpenerSignalOrDone(t, ctx3.joined, err3Ch, "caller 3 joined shared pool wait")
		if st := limiter.Stats(); st.Active != 1 {
			t.Fatalf("expected only visitor permit active while callers 2 and 3 wait, got active=%d", st.Active)
		}

		// Cancel initiating caller 1 and immediately reuse/mutate its record.
		cancel1()
		if e1 := recvOpenerBounded(t, err1Ch, "caller 1 cancel"); !errors.Is(e1, context.Canceled) {
			t.Fatalf("caller 1 err = %v, want context.Canceled", e1)
		}
		now := time.Now()
		asset1.FileSize = 999999
		asset1.Format = domain.MediaFormatCBZ
		asset1.DigestKind = domain.DigestKindXXH3128Full
		asset1.Digest = strings.Repeat("f", 32)
		asset1.RootState = string(domain.LibraryRootStateOffline)
		asset1.RootPathBytes[0] ^= 0xff
		asset1.RelPathBytes[0] ^= 0xff
		asset1.RetiredAt = &now
		asset1.MissingSince = &now
		asset1.SuppressedPages = []int{0, 1, 2}

		// Delete caller 3's file while the shared job is still gated.
		if err := os.Remove(p3Path); err != nil {
			t.Fatalf("remove p3: %v", err)
		}

		releaseOnce.Do(func() { close(releaseVisit) })

		res2 := recvOpenerBounded(t, res2Ch, "caller 2 result")
		if res2.err != nil {
			t.Fatalf("caller 2 failed after caller 1 cancel and input reuse: %v", res2.err)
		}
		if !bytes.Equal(res2.data, payloads[targetOrd]) {
			t.Fatalf("caller 2 payload mismatch")
		}
		e3 := recvOpenerBounded(t, err3Ch, "caller 3 stale result")
		if !errors.Is(e3, ErrArchiveStale) || !errors.Is(e3, extractcache.ErrStaleSource) || !errors.Is(e3, os.ErrNotExist) {
			t.Fatalf("caller 3 err = %v, want ErrArchiveStale/ErrStaleSource/ErrNotExist", e3)
		}
		if got := visitCount.Load(); got != 1 {
			t.Fatalf("VisitSolid count = %d, want 1", got)
		}

		// Independent warm hit by caller 4 reuses cached extraction with zero extra visits.
		s4, err := opener.OpenMember(t.Context(), asset4, OpenMemberRequest{Ordinal: targetOrd})
		if err != nil {
			t.Fatalf("warm hit caller 4: %v", err)
		}
		if got := mustReadAllStream(t, s4); !bytes.Equal(got, payloads[targetOrd]) {
			t.Fatalf("caller 4 warm payload mismatch")
		}
		if got := visitCount.Load(); got != 1 {
			t.Fatalf("expected warm hit without re-extraction, visits=%d", got)
		}
		assertNoLeakedResources(t, limiter, cache, &openHandles)
	})

	// Caller-specific revalidation on shared cold job (delete P2 while gated)
	// and on warm hit (delete P3 between initial open and ValidateSource).
	t.Run("caller-specific-revalidation", func(t *testing.T) {
		visitEntered := make(chan struct{}, 2)
		releaseVisit := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseVisit) }) })

		base := sevenzip.Format()
		reg := container.NewFormatRegistry()
		if err := reg.Register(container.Format{
			Name:      base.Name,
			Sniff:     base.Sniff,
			Open:      base.Open,
			ListSolid: base.ListSolid,
			VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				select {
				case visitEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseVisit:
				case <-ctx.Done():
					return ctx.Err()
				}
				return base.VisitSolid(ctx, ra, size, maxBytes, visit)
			},
		}); err != nil {
			t.Fatalf("register cb7: %v", err)
		}

		dir := t.TempDir()
		data, err := os.ReadFile(filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"))
		if err != nil {
			t.Fatalf("read solid-deflate.cb7: %v", err)
		}
		writeFixtureFile(t, dir, "p1.cb7", data)
		p2Path := writeFixtureFile(t, dir, "p2.cb7", data)

		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 2, WaitTimeout: testOpenerWaitTimeout})
		cache := newTestExtractCache(t, 8<<20, 2)
		var openHandles atomic.Int64
		ctx2 := newWaitSignalContext(t.Context())
		var p2Closes atomic.Int64
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      reg,
			Limiter:      limiter,
			ExtractCache: cache,
			OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				f, openErr := paths.OpenRaw(rawPath)
				if openErr != nil {
					return nil, openErr
				}
				openHandles.Add(1)
				isP2 := string(rawPath) == p2Path
				th := &trackingHandle{
					PageReadAtCloser: f,
					openCount:        &openHandles,
					onClose: func() error {
						cerr := f.Close()
						if isP2 && p2Closes.Add(1) == 1 {
							ctx2.arm()
						}
						return cerr
					},
				}
				return &statTrackingHandle{trackingHandle: th, stat: f}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}

		asset1 := makeAuthorizedAssetFile(t, "c1", dir, "p1.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
		asset2 := makeAuthorizedAssetFile(t, "c2", dir, "p2.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)

		meta, err := opener.Inspect(t.Context(), asset1)
		if err != nil {
			t.Fatalf("Inspect: %v", err)
		}
		err1Ch := make(chan error, 1)
		err2Ch := make(chan error, 1)
		go func() {
			s, e := opener.OpenMember(t.Context(), asset1, OpenMemberRequest{Ordinal: meta.Pages[0].Ordinal})
			if e == nil {
				_, re := io.ReadAll(s)
				e = errors.Join(re, s.Close())
			}
			err1Ch <- e
		}()
		waitOpenerSignal(t, visitEntered, "gated cold extraction")
		go func() {
			s, e := opener.OpenMember(ctx2, asset2, OpenMemberRequest{Ordinal: meta.Pages[0].Ordinal})
			if e == nil {
				_, re := io.ReadAll(s)
				e = errors.Join(re, s.Close())
			}
			err2Ch <- e
		}()
		waitOpenerSignalOrDone(t, ctx2.joined, err2Ch, "caller 2 joined shared pool wait")
		if st := limiter.Stats(); st.Active != 1 {
			t.Fatalf("expected only visitor permit active while caller 2 waits, got active=%d", st.Active)
		}

		// Delete P2 while shared job is active; P1 remains valid.
		if err := os.Remove(p2Path); err != nil {
			t.Fatalf("remove p2: %v", err)
		}
		releaseOnce.Do(func() { close(releaseVisit) })

		if e1 := recvOpenerBounded(t, err1Ch, "caller 1"); e1 != nil {
			t.Fatalf("caller 1 unexpected error: %v", e1)
		}
		e2 := recvOpenerBounded(t, err2Ch, "caller 2")
		if !errors.Is(e2, ErrArchiveStale) || !errors.Is(e2, extractcache.ErrStaleSource) || !errors.Is(e2, os.ErrNotExist) {
			t.Fatalf("caller 2 err = %v, want ErrArchiveStale/ErrStaleSource/ErrNotExist", e2)
		}

		// Warm-hit caller revalidation: delete p3 on the second open (ValidateSource).
		p3Path := writeFixtureFile(t, dir, "p3.cb7", data)
		asset3 := makeAuthorizedAssetFile(t, "c3", dir, "p3.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
		var p3Opens atomic.Int64
		warmOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      reg,
			Limiter:      limiter,
			ExtractCache: cache,
			OpenFile: func(ctx context.Context, rawPath []byte) (PageReadAtCloser, error) {
				if string(rawPath) == p3Path && p3Opens.Add(1) == 2 {
					if remErr := os.Remove(p3Path); remErr != nil {
						return nil, remErr
					}
				}
				return paths.OpenRaw(rawPath)
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener warm: %v", err)
		}
		_, warmErr := warmOpener.OpenMember(t.Context(), asset3, OpenMemberRequest{Ordinal: meta.Pages[0].Ordinal})
		if !errors.Is(warmErr, ErrArchiveStale) || !errors.Is(warmErr, os.ErrNotExist) {
			t.Fatalf("warm revalidation err = %v, want ErrArchiveStale/ErrNotExist", warmErr)
		}

		// Distinct content with same AssetID and filename gets distinct cache key.
		data2, err := os.ReadFile(filepath.Join("..", "container", "sevenzip", "testdata", "solid-dups.cb7"))
		if err != nil {
			t.Fatalf("read solid-dups.cb7: %v", err)
		}
		writeFixtureFile(t, dir, "p1.cb7", data2)
		asset1v2 := makeAuthorizedAssetFile(t, "c1", dir, "p1.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)
		meta2, err := opener.Inspect(t.Context(), asset1v2)
		if err != nil {
			t.Fatalf("Inspect v2: %v", err)
		}
		if meta2.Provenance.ExtractCacheKey == meta.Provenance.ExtractCacheKey {
			t.Fatalf("distinct archive contents reused cache key %s", meta2.Provenance.ExtractCacheKey)
		}

		assertNoLeakedResources(t, limiter, cache, &openHandles)
	})
}

func TestArchiveOpenerAdmissionSaturationCancellationAndTimeout(t *testing.T) {
	reg := newTestAllFormatsRegistry(t)
	dir := t.TempDir()
	cbzBytes := buildCBZBytes(t, []fixtureMember{
		{name: "1.png", data: []byte("page-1"), method: zip.Store},
	})
	writeFixtureFile(t, dir, "a.cbz", cbzBytes)
	asset := makeAuthorizedAssetFile(t, "a1", dir, "a.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH364Partial, nil)

	// Immediate refusal with capacity 1, max waiters 0.
	t.Run("immediate-refusal", func(t *testing.T) {
		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
		var openHandles atomic.Int64
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:  reg,
			Limiter:  limiter,
			OpenFile: trackingOpener(&openHandles),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		held, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: 0})
		if err != nil {
			t.Fatalf("first OpenMember: %v", err)
		}
		if _, err := opener.Inspect(t.Context(), asset); !errors.Is(err, container.ErrDecoderSaturated) || !errors.Is(err, container.ErrDecoderBusy) {
			_ = held.Close()
			t.Fatalf("contended Inspect err = %v, want ErrDecoderSaturated/ErrDecoderBusy", err)
		}
		_ = mustReadAllStream(t, held)
		if _, err := opener.Inspect(t.Context(), asset); err != nil {
			t.Fatalf("recovery Inspect: %v", err)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})

	// Bounded FIFO waiting, timeout, excess refusal, and handoff.
	t.Run("bounded-wait-timeout-and-handoff", func(t *testing.T) {
		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: 1, WaitTimeout: 60 * time.Millisecond})
		var openHandles atomic.Int64
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:  reg,
			Limiter:  limiter,
			OpenFile: trackingOpener(&openHandles),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		held, err := opener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: 0})
		if err != nil {
			t.Fatalf("held OpenMember: %v", err)
		}
		waitErrCh := make(chan error, 1)
		go func() {
			_, e := opener.Inspect(t.Context(), asset)
			waitErrCh <- e
		}()
		waitOpenerUntilOrDone(t, func() bool { return limiter.Stats().Waiting == 1 }, waitErrCh, "waiter queued")

		if _, err := opener.Inspect(t.Context(), asset); !errors.Is(err, container.ErrDecoderSaturated) {
			_ = held.Close()
			t.Fatalf("excess waiter err = %v, want ErrDecoderSaturated", err)
		}
		if err := recvOpenerBounded(t, waitErrCh, "waiter timeout"); !errors.Is(err, container.ErrDecoderWaitTimeout) {
			_ = held.Close()
			t.Fatalf("waiter timeout err = %v, want ErrDecoderWaitTimeout", err)
		}

		// Queued waiter succeeds when holder releases.
		handoffCh := make(chan error, 1)
		go func() {
			_, e := opener.Inspect(t.Context(), asset)
			handoffCh <- e
		}()
		waitOpenerUntilOrDone(t, func() bool { return limiter.Stats().Waiting == 1 }, handoffCh, "handoff waiter queued")
		_ = mustReadAllStream(t, held)
		if err := recvOpenerBounded(t, handoffCh, "handoff result"); err != nil {
			t.Fatalf("handoff Inspect: %v", err)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})

	// Pre-canceled and read-time canceled contexts.
	t.Run("cancellation", func(t *testing.T) {
		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
		var openHandles atomic.Int64
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:  reg,
			Limiter:  limiter,
			OpenFile: trackingOpener(&openHandles),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		preCtx, preCancel := context.WithCancel(t.Context())
		preCancel()
		if _, err := opener.Inspect(preCtx, asset); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Inspect err = %v, want context.Canceled", err)
		}
		if _, err := opener.OpenMember(preCtx, asset, OpenMemberRequest{Ordinal: 0}); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled OpenMember err = %v, want context.Canceled", err)
		}

		// Cancel after first read so subsequent read observes context cancellation.
		readCtx, readCancel := context.WithCancel(t.Context())
		var readCalls atomic.Int64
		cancelOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats: reg,
			Limiter: limiter,
			OpenFile: func(_ context.Context, rawPath []byte) (PageReadAtCloser, error) {
				f, openErr := paths.OpenRaw(rawPath)
				if openErr != nil {
					return nil, openErr
				}
				openHandles.Add(1)
				th := &trackingHandle{
					PageReadAtCloser: f,
					openCount:        &openHandles,
					onReadAt: func(p []byte, off int64) (int, error) {
						n, re := f.ReadAt(p, off)
						if readCalls.Add(1) == 1 {
							readCancel()
						}
						return n, re
					},
				}
				return &statTrackingHandle{trackingHandle: th, stat: f}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener cancel: %v", err)
		}
		if _, err := cancelOpener.Inspect(readCtx, asset); !errors.Is(err, context.Canceled) {
			t.Fatalf("read-time cancel err = %v, want context.Canceled", err)
		}
		assertNoLeakedResources(t, limiter, nil, &openHandles)
	})

	// Extraction wait timeout leaves background extraction to finish and warm the cache.
	t.Run("extract-wait-timeout-and-zero-budget", func(t *testing.T) {
		visitEntered := make(chan struct{}, 2)
		releaseVisit := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseVisit) }) })
		var visits atomic.Int64

		base := sevenzip.Format()
		solidReg := container.NewFormatRegistry()
		if err := solidReg.Register(cbz.Format()); err != nil {
			t.Fatalf("register cbz: %v", err)
		}
		if err := solidReg.Register(container.Format{
			Name:      base.Name,
			Sniff:     base.Sniff,
			Open:      base.Open,
			ListSolid: base.ListSolid,
			VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				visits.Add(1)
				select {
				case visitEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseVisit:
				case <-ctx.Done():
					return ctx.Err()
				}
				return base.VisitSolid(ctx, ra, size, maxBytes, visit)
			},
		}); err != nil {
			t.Fatalf("register cb7: %v", err)
		}

		solidData, err := os.ReadFile(filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"))
		if err != nil {
			t.Fatalf("read solid-deflate.cb7: %v", err)
		}
		writeFixtureFile(t, dir, "s.cb7", solidData)
		solidAsset := makeAuthorizedAssetFile(t, "s1", dir, "s.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil)

		limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: 2, WaitTimeout: testOpenerWaitTimeout})
		cache := newTestExtractCache(t, 8<<20, 1)
		var openHandles atomic.Int64
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      solidReg,
			Limiter:      limiter,
			ExtractCache: cache,
			OpenFile:     trackingOpener(&openHandles),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener: %v", err)
		}
		meta, err := opener.Inspect(t.Context(), solidAsset)
		if err != nil {
			t.Fatalf("Inspect: %v", err)
		}
		_, err = opener.OpenMember(t.Context(), solidAsset, OpenMemberRequest{
			Ordinal:     meta.Pages[0].Ordinal,
			WaitTimeout: 40 * time.Millisecond,
		})
		if !errors.Is(err, extractcache.ErrWaitTimeout) {
			t.Fatalf("extract timeout err = %v, want extractcache.ErrWaitTimeout", err)
		}
		waitOpenerSignal(t, visitEntered, "background cold extraction started")
		releaseOnce.Do(func() { close(releaseVisit) })

		// Follow-up caller waits for background job completion and gets warm hit without re-extraction.
		stream, err := opener.OpenMember(t.Context(), solidAsset, OpenMemberRequest{Ordinal: meta.Pages[0].Ordinal})
		if err != nil {
			t.Fatalf("follow-up OpenMember: %v", err)
		}
		_ = mustReadAllStream(t, stream)
		if visits.Load() != 1 {
			t.Fatalf("expected 1 visit total, got %d", visits.Load())
		}

		// Zero-budget cache refuses solid extraction while direct CBZ stays usable.
		zeroCache := newTestExtractCache(t, 0, 1)
		zeroOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      solidReg,
			Limiter:      limiter,
			ExtractCache: zeroCache,
			OpenFile:     trackingOpener(&openHandles),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener zero: %v", err)
		}
		if _, err := zeroOpener.OpenMember(t.Context(), solidAsset, OpenMemberRequest{Ordinal: meta.Pages[0].Ordinal}); !errors.Is(err, extractcache.ErrExtractionLimit) || !errors.Is(err, container.ErrExtractionLimit) {
			t.Fatalf("zero-budget solid err = %v, want ErrExtractionLimit", err)
		}
		directStream, err := zeroOpener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: 0})
		if err != nil {
			t.Fatalf("zero-budget direct CBZ err = %v", err)
		}
		_ = mustReadAllStream(t, directStream)
		assertNoLeakedResources(t, limiter, cache, &openHandles)
		assertNoLeakedResources(t, limiter, zeroCache, nil)
	})
}

func TestArchiveOpenerStreamErrorsCleanupAndConcurrentClose(t *testing.T) {
	errOpen := errors.New("boom open")
	errStat := errors.New("boom stat")
	errRead := errors.New("boom read")
	errMemberClose := errors.New("boom member close")
	errReaderClose := errors.New("boom reader close")
	errSourceClose := errors.New("boom source close")

	dir := t.TempDir()
	cbzBytes := buildCBZBytes(t, []fixtureMember{{name: "1.png", data: []byte("hello"), method: zip.Store}})
	writeFixtureFile(t, dir, "ok.cbz", cbzBytes)
	asset := makeAuthorizedAssetFile(t, "e1", dir, "ok.cbz", domain.MediaFormatCBZ, domain.DigestKindXXH364Partial, nil)
	limiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 1})
	reg := newTestAllFormatsRegistry(t)

	// OpenFile error preserved verbatim.
	openErrOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats: reg,
		Limiter: limiter,
		OpenFile: func(_ context.Context, _ []byte) (PageReadAtCloser, error) {
			return nil, errOpen
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	if _, err := openErrOpener.Inspect(t.Context(), asset); !errors.Is(err, errOpen) {
		t.Fatalf("OpenFile err = %v, want errOpen", err)
	}

	// Stat error joined with source Close error.
	statErrOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats: reg,
		Limiter: limiter,
		OpenFile: func(_ context.Context, _ []byte) (PageReadAtCloser, error) {
			return &statErrHandle{statErr: errStat, closeErr: errSourceClose}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	if _, err := statErrOpener.Inspect(t.Context(), asset); !errors.Is(err, errStat) || !errors.Is(err, errSourceClose) {
		t.Fatalf("Stat+Close err = %v, want both errStat and errSourceClose", err)
	}

	// Direct stream preserves read error and joins member, reader, and source close errors while releasing permit.
	// Call 1 serves InspectDirect cleanly; call 2 injects read/close errors for OpenMember.
	var fakeOpenCalls atomic.Int64
	fakeReg := container.NewFormatRegistry()
	if err := fakeReg.Register(container.Format{
		Name:  "cbz",
		Sniff: cbz.Sniff,
		Open: func(_ io.ReaderAt, _ int64) (container.ContainerReader, error) {
			if fakeOpenCalls.Add(1) == 1 {
				return &fakeStreamReader{
					entry: container.Entry{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 5},
				}, nil
			}
			return &fakeStreamReader{
				entry:          container.Entry{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 5},
				readErr:        errRead,
				memberCloseErr: errMemberClose,
				readerCloseErr: errReaderClose,
			}, nil
		},
	}); err != nil {
		t.Fatalf("register fake cbz: %v", err)
	}
	var srcCloseCount atomic.Int64
	errOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats: fakeReg,
		Limiter: limiter,
		OpenFile: func(_ context.Context, _ []byte) (PageReadAtCloser, error) {
			return &trackingHandle{
				PageReadAtCloser: &memReadAtCloser{Reader: bytes.NewReader(cbzBytes)},
				onClose: func() error {
					srcCloseCount.Add(1)
					return errSourceClose
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener err: %v", err)
	}
	stream, err := errOpener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: 0})
	if err != nil {
		t.Fatalf("OpenMember: %v", err)
	}
	var buf [8]byte
	if _, err := stream.Read(buf[:]); !errors.Is(err, errRead) {
		t.Fatalf("Read err = %v, want errRead", err)
	}
	cerr := stream.Close()
	if !errors.Is(cerr, errMemberClose) || !errors.Is(cerr, errReaderClose) || !errors.Is(cerr, errSourceClose) {
		t.Fatalf("Close err = %v, want member+reader+source sentinels", cerr)
	}
	if _, err := stream.Read(buf[:]); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("post-close Read err = %v, want fs.ErrClosed", err)
	}
	if cerr2 := stream.Close(); !errors.Is(cerr2, errMemberClose) || !errors.Is(cerr2, errReaderClose) || !errors.Is(cerr2, errSourceClose) {
		t.Fatalf("second Close err = %v, want identical joined error", cerr2)
	}
	if srcCloseCount.Load() != 1 {
		t.Fatalf("source Close count = %d, want 1", srcCloseCount.Load())
	}
	assertNoLeakedResources(t, limiter, nil, nil)

	// In-flight Read blocks concurrent Close calls, keeps permit retained, closes once, and recovers cleanly.
	t.Run("inflight-read-blocks-close", func(t *testing.T) {
		readEntered := make(chan struct{})
		releaseRead := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseRead) }) })

		var gOpenCalls, memCloses, rdrCloses, srcOpenCalls, streamSrcCloses, contendedSrcCloses atomic.Int64
		gReg := container.NewFormatRegistry()
		if err := gReg.Register(container.Format{
			Name:  "cbz",
			Sniff: cbz.Sniff,
			Open: func(_ io.ReaderAt, _ int64) (container.ContainerReader, error) {
				if gOpenCalls.Add(1) == 1 {
					return &fakeStreamReader{
						entry: container.Entry{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 5},
					}, nil
				}
				return &fakeStreamReader{
					entry:          container.Entry{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 5},
					readEntered:    readEntered,
					releaseRead:    releaseRead,
					memberCloses:   &memCloses,
					readerCloses:   &rdrCloses,
					memberCloseErr: errMemberClose,
				}, nil
			},
		}); err != nil {
			t.Fatalf("register gated cbz: %v", err)
		}
		gOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats: gReg,
			Limiter: limiter,
			OpenFile: func(_ context.Context, _ []byte) (PageReadAtCloser, error) {
				isStream := srcOpenCalls.Add(1) == 1
				return &trackingHandle{
					PageReadAtCloser: &memReadAtCloser{Reader: bytes.NewReader(cbzBytes)},
					onClose: func() error {
						if isStream {
							streamSrcCloses.Add(1)
							return errSourceClose
						}
						contendedSrcCloses.Add(1)
						return nil
					},
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener gated: %v", err)
		}
		s, err := gOpener.OpenMember(t.Context(), asset, OpenMemberRequest{Ordinal: 0})
		if err != nil {
			t.Fatalf("OpenMember gated: %v", err)
		}

		readDone := make(chan error, 1)
		go func() {
			var b [4]byte
			_, re := s.Read(b[:])
			readDone <- re
		}()
		waitOpenerSignal(t, readEntered, "in-flight read entered")

		closeDone1 := make(chan error, 1)
		closeDone2 := make(chan error, 1)
		go func() { closeDone1 <- s.Close() }()
		go func() { closeDone2 <- s.Close() }()

		waitOpenerUntilOrDone(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.closing
		}, closeDone1, "Close waiting on in-flight read")

		// While Read is still blocked: permit retained, nothing closed, new Reads get fs.ErrClosed.
		if st := limiter.Stats(); st.Active != 1 || st.Retained != 1 {
			t.Fatalf("expected permit retained during blocked read, got active=%d retained=%d", st.Active, st.Retained)
		}
		if memCloses.Load() != 0 || rdrCloses.Load() != 0 || streamSrcCloses.Load() != 0 {
			t.Fatalf("teardown began before in-flight read finished: mem=%d rdr=%d src=%d", memCloses.Load(), rdrCloses.Load(), streamSrcCloses.Load())
		}
		var b [1]byte
		if _, err := s.Read(b[:]); !errors.Is(err, fs.ErrClosed) {
			t.Fatalf("new Read during closing err = %v, want fs.ErrClosed", err)
		}
		if _, err := gOpener.Inspect(t.Context(), asset); !errors.Is(err, container.ErrDecoderSaturated) {
			t.Fatalf("contended Inspect while closing err = %v, want ErrDecoderSaturated", err)
		}
		if contendedSrcCloses.Load() != 1 {
			t.Fatalf("contended Inspect source close count = %d, want 1", contendedSrcCloses.Load())
		}

		releaseOnce.Do(func() { close(releaseRead) })
		if err := recvOpenerBounded(t, readDone, "read completion"); !errors.Is(err, io.EOF) {
			t.Fatalf("in-flight Read err = %v, want io.EOF", err)
		}
		c1 := recvOpenerBounded(t, closeDone1, "close 1")
		c2 := recvOpenerBounded(t, closeDone2, "close 2")
		if !errors.Is(c1, errMemberClose) || !errors.Is(c1, errSourceClose) ||
			!errors.Is(c2, errMemberClose) || !errors.Is(c2, errSourceClose) {
			t.Fatalf("concurrent close errs = (%v, %v), want joined sentinels", c1, c2)
		}
		if memCloses.Load() != 1 || rdrCloses.Load() != 1 || streamSrcCloses.Load() != 1 {
			t.Fatalf("expected exactly-once teardown, got mem=%d rdr=%d src=%d", memCloses.Load(), rdrCloses.Load(), streamSrcCloses.Load())
		}
		assertNoLeakedResources(t, limiter, nil, nil)

		// Healthy follow-up on the normal registry.
		okOpener, err := NewArchiveOpener(ArchiveOpenerOptions{Formats: reg, Limiter: limiter})
		if err != nil {
			t.Fatalf("NewArchiveOpener ok: %v", err)
		}
		if _, err := okOpener.Inspect(t.Context(), asset); err != nil {
			t.Fatalf("healthy follow-up Inspect: %v", err)
		}
		assertNoLeakedResources(t, limiter, nil, nil)
	})

	// Concurrent mixed direct+solid race stress across CBZ, CBR, CB7.
	t.Run("mixed-concurrent-stress", func(t *testing.T) {
		stressLimiter := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 8, WaitTimeout: testOpenerWaitTimeout})
		stressCache := newTestExtractCache(t, 8<<20, 2)
		var openHandles atomic.Int64
		stressOpener, err := NewArchiveOpener(ArchiveOpenerOptions{
			Formats:      reg,
			Limiter:      stressLimiter,
			ExtractCache: stressCache,
			OpenFile:     trackingOpener(&openHandles),
		})
		if err != nil {
			t.Fatalf("NewArchiveOpener stress: %v", err)
		}
		copyFileReadOnly(t, filepath.Join("..", "container", "rar", "testdata", "non-solid-compressed.cbr"), dir, "ns.cbr")
		copyFileReadOnly(t, filepath.Join("..", "container", "rar", "testdata", "solid-control.cbr"), dir, "s.cbr")
		copyFileReadOnly(t, filepath.Join("..", "container", "sevenzip", "testdata", "solid-deflate.cb7"), dir, "s.cb7")

		assets := []*storage.AuthorizedAssetFile{
			asset,
			makeAuthorizedAssetFile(t, "ns-cbr", dir, "ns.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil),
			makeAuthorizedAssetFile(t, "s-cbr", dir, "s.cbr", domain.MediaFormatCBR, domain.DigestKindXXH364Partial, nil),
			makeAuthorizedAssetFile(t, "s-cb7", dir, "s.cb7", domain.MediaFormatCB7, domain.DigestKindXXH364Partial, nil),
		}
		pageOrds := make([]int, len(assets))
		for i, a := range assets {
			m, err := stressOpener.Inspect(t.Context(), a)
			if err != nil {
				t.Fatalf("stress Inspect %s: %v", a.AssetID, err)
			}
			pageOrds[i] = m.Pages[0].Ordinal
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 32)
		for g := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := range 6 {
					idx := (id + i) % len(assets)
					s, e := stressOpener.OpenMember(t.Context(), assets[idx], OpenMemberRequest{Ordinal: pageOrds[idx]})
					if e != nil {
						if errors.Is(e, container.ErrDecoderBusy) || errors.Is(e, extractcache.ErrWaitTimeout) {
							continue
						}
						errCh <- e
						return
					}
					_, re := io.ReadAll(s)
					ce := s.Close()
					if e := errors.Join(re, ce); e != nil {
						errCh <- e
						return
					}
				}
			}(g)
		}
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		waitOpenerSignal(t, done, "concurrent mixed stress")
		close(errCh)
		for e := range errCh {
			t.Fatalf("stress error: %v", e)
		}
		assertNoLeakedResources(t, stressLimiter, stressCache, &openHandles)
	})
}

type memReadAtCloser struct {
	*bytes.Reader
}

func (m *memReadAtCloser) Close() error { return nil }

type statErrHandle struct {
	statErr  error
	closeErr error
}

func (h *statErrHandle) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }
func (h *statErrHandle) Stat() (os.FileInfo, error)        { return nil, h.statErr }
func (h *statErrHandle) Close() error                      { return h.closeErr }

type countingOpenReader struct {
	container.ContainerReader
	opens *atomic.Int64
}

func (r *countingOpenReader) Open(index int) (io.ReadCloser, error) {
	r.opens.Add(1)
	return r.ContainerReader.Open(index)
}

type fakeStreamReader struct {
	entry          container.Entry
	readErr        error
	memberCloseErr error
	readerCloseErr error
	readEntered    chan struct{}
	releaseRead    chan struct{}
	memberCloses   *atomic.Int64
	readerCloses   *atomic.Int64
}

func (f *fakeStreamReader) Format() string                     { return "cbz" }
func (f *fakeStreamReader) Entries() []container.Entry         { return []container.Entry{f.entry.Clone()} }
func (f *fakeStreamReader) Pages() []container.Entry           { return []container.Entry{f.entry.Clone()} }
func (f *fakeStreamReader) ComicInfo() (container.Entry, bool) { return container.Entry{}, false }
func (f *fakeStreamReader) Diagnostics() container.Diagnostics { return container.Diagnostics{} }
func (f *fakeStreamReader) Close() error {
	if f.readerCloses != nil {
		f.readerCloses.Add(1)
	}
	return f.readerCloseErr
}

func (f *fakeStreamReader) Open(int) (io.ReadCloser, error) {
	return &fakeStreamMember{
		readErr:     f.readErr,
		closeErr:    f.memberCloseErr,
		readEntered: f.readEntered,
		releaseRead: f.releaseRead,
		closes:      f.memberCloses,
	}, nil
}

type fakeStreamMember struct {
	readErr     error
	closeErr    error
	readEntered chan struct{}
	releaseRead chan struct{}
	closes      *atomic.Int64
	enteredOnce sync.Once
}

func (m *fakeStreamMember) Read(p []byte) (int, error) {
	if m.readEntered != nil {
		m.enteredOnce.Do(func() { close(m.readEntered) })
	}
	if m.releaseRead != nil {
		<-m.releaseRead
	}
	if m.readErr != nil {
		return 0, m.readErr
	}
	if len(p) == 0 {
		return 0, nil
	}
	p[0] = 'x'
	return 1, io.EOF
}

func (m *fakeStreamMember) Close() error {
	if m.closes != nil {
		m.closes.Add(1)
	}
	return m.closeErr
}

type libTransferZeroReader struct{}

func (libTransferZeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

type libTransferDirectArchive struct {
	format   string
	pageSize int64
	payload  []byte
	onOpen   func()
	closes   *atomic.Int64
}

func (a libTransferDirectArchive) entries() []container.Entry {
	sz := a.pageSize
	if len(a.payload) > 0 {
		sz = int64(len(a.payload))
	}
	return []container.Entry{{Index: 0, NameBytes: []byte("001.jpg"), Name: "001.jpg", Size: sz}}
}
func (a libTransferDirectArchive) Format() string             { return a.format }
func (a libTransferDirectArchive) Entries() []container.Entry { return a.entries() }
func (a libTransferDirectArchive) Pages() []container.Entry   { return a.entries() }
func (a libTransferDirectArchive) ComicInfo() (container.Entry, bool) {
	return container.Entry{}, false
}
func (a libTransferDirectArchive) Diagnostics() container.Diagnostics { return container.Diagnostics{} }
func (a libTransferDirectArchive) Close() error                       { return nil }
func (a libTransferDirectArchive) Open(i int) (io.ReadCloser, error) {
	if i != 0 {
		return nil, container.ErrEntryNotFound
	}
	if a.onOpen != nil {
		a.onOpen()
	}
	var r io.Reader
	if len(a.payload) > 0 {
		r = bytes.NewReader(a.payload)
	} else {
		r = io.LimitReader(libTransferZeroReader{}, a.pageSize)
	}
	return &libTransferCloseMember{r: r, closes: a.closes}, nil
}

type libTransferCloseMember struct {
	r      io.Reader
	closes *atomic.Int64
}

func (m *libTransferCloseMember) Read(p []byte) (int, error) { return m.r.Read(p) }
func (m *libTransferCloseMember) Close() error {
	if m.closes != nil {
		m.closes.Add(1)
	}
	return nil
}

type libPipeListener struct {
	mu     sync.Mutex
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newLibPipeListener() *libPipeListener {
	return &libPipeListener{
		conns:  make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
}

func (l *libPipeListener) Dial() net.Conn {
	srvConn, cliConn := net.Pipe()
	l.mu.Lock()
	select {
	case <-l.closed:
		l.mu.Unlock()
		_ = srvConn.Close()
		_ = cliConn.Close()
		return nil
	default:
		l.conns <- srvConn
	}
	l.mu.Unlock()
	return cliConn
}

func (l *libPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *libPipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *libPipeListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}
}

type libTransferPolicyModule struct {
	name   string
	prefix string
	h      http.Handler
	policy transfer.Policy
}

func (m libTransferPolicyModule) Name() string { return m.name }
func (m libTransferPolicyModule) RouteMounts() []module.RouteMount {
	return []module.RouteMount{{
		ModuleName: m.name,
		Prefix:     m.prefix,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			m.h.ServeHTTP(w, r.WithContext(transfer.WithPolicy(r.Context(), m.policy)))
		}),
	}}
}

type libTransferReaderAuth struct{}

func (libTransferReaderAuth) Name() string { return "lib-test-reader" }
func (libTransferReaderAuth) Authenticate(*http.Request) (module.AuthResult, error) {
	return module.AuthSuccess(testPagePrincipal()), nil
}

func startLibTransferServerWithListener(t *testing.T, ln net.Listener, pages app.PageService, policy transfer.Policy) {
	t.Helper()
	mod := komga.NewModule(&app.Services{Pages: pages}, komga.Options{})
	mount := mod.RouteMounts()[0]
	reg := module.NewRegistry()
	if err := reg.Register(libTransferPolicyModule{name: mod.Name(), prefix: mount.Prefix, h: mount.Handler, policy: policy}); err != nil {
		t.Fatalf("register komga: %v", err)
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:         &config.Config{Host: "127.0.0.1", Port: 0},
		Listener:       ln,
		Registry:       reg,
		Authenticators: []module.Authenticator{libTransferReaderAuth{}},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = srv.Run(ctx) }()
}

type libTransferSolidPages struct {
	svc    *PageService
	opener *ArchiveOpener
	file   *storage.AuthorizedAssetFile
}

func (p libTransferSolidPages) ListVolumePages(ctx context.Context, pr *domain.Principal, id string) ([]app.PageEntry, error) {
	return p.svc.ListVolumePages(ctx, pr, id)
}
func (p libTransferSolidPages) OpenVolumeFile(ctx context.Context, pr *domain.Principal, id string) (*app.FileStream, error) {
	return p.svc.OpenVolumeFile(ctx, pr, id)
}
func (p libTransferSolidPages) OpenVolumePage(ctx context.Context, pr *domain.Principal, _ string, page int, _ app.PageReadOptions) (*app.PageStream, error) {
	s, err := p.opener.OpenMember(ctx, p.file, OpenMemberRequest{Ordinal: page - 1})
	if err != nil {
		return nil, err
	}
	return &app.PageStream{
		AssetID:    p.file.AssetID,
		PageNumber: page,
		FileName:   "001.jpg",
		MediaType:  "image/jpeg",
		SizeBytes:  s.Entry.Size,
		Body:       s,
	}, nil
}

func TestArchiveOpenerBoundedTransfer_DirectAndSolidCachePinRelease(t *testing.T) {
	for _, variant := range []struct {
		name   string
		format domain.MediaFormat
		ext    string
		magic  string
	}{
		{"direct-cbr", domain.MediaFormatCBR, ".cbr", "L03T212CBR"},
		{"direct-cb7", domain.MediaFormatCB7, ".cb7", "L03T212CB7"},
	} {
		t.Run(variant.name+" stalled and trickling clients free 3 simultaneous permits for inspect and 4th reader", func(t *testing.T) {
			const pageSize = 16 << 20
			magic := []byte(variant.magic)
			var serveHealthy atomic.Bool
			healthyPayload := []byte("healthy-" + string(variant.format) + "-page-bytes")
			var memberCloses atomic.Int64
			var gateActive atomic.Bool
			gateActive.Store(true)
			allThreeHeld := make(chan struct{})
			var heldCount atomic.Int32

			formats := container.NewFormatRegistry()
			if err := formats.Register(container.Format{
				Name:  strings.ToLower(string(variant.format)),
				Sniff: func(h []byte) bool { return bytes.HasPrefix(h, magic) },
				Open: func(io.ReaderAt, int64) (container.ContainerReader, error) {
					if serveHealthy.Load() {
						return libTransferDirectArchive{format: strings.ToLower(string(variant.format)), payload: healthyPayload, closes: &memberCloses}, nil
					}
					return libTransferDirectArchive{
						format:   strings.ToLower(string(variant.format)),
						pageSize: pageSize,
						closes:   &memberCloses,
						onOpen: func() {
							if gateActive.Load() {
								if heldCount.Add(1) == 3 {
									close(allThreeHeld)
								}
								<-allThreeHeld
							}
						},
					}, nil
				},
			}); err != nil {
				t.Fatal(err)
			}
			lim := newTestLimiter(t, container.DecoderLimiterConfig{
				Capacity:    3,
				MaxWaiters:  32,
				WaitTimeout: 120 * time.Millisecond,
			})
			opener, err := NewArchiveOpener(ArchiveOpenerOptions{Formats: formats, Limiter: lim})
			if err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			data := append(append([]byte(nil), magic...), make([]byte, 4096)...)
			fileName := "book" + variant.ext
			if err := os.WriteFile(filepath.Join(root, fileName), data, 0o600); err != nil {
				t.Fatal(err)
			}
			fp, err := scanner.PartialFingerprint(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}
			file := &storage.AuthorizedAssetFile{
				AssetID: "ast-direct-" + string(variant.format), VolumeID: "vol-1",
				RootPathBytes: []byte(root), RootState: string(domain.LibraryRootStateOnline),
				RelPathBytes: []byte(fileName), FileSize: int64(len(data)),
				Format: variant.format, DigestKind: domain.DigestKindXXH364Partial,
				Digest: fp, PageCount: 1,
			}
			svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{Formats: formats, ArchiveOpener: opener})
			if err != nil {
				t.Fatal(err)
			}
			ln := newLibPipeListener()
			startLibTransferServerWithListener(t, ln, svc, transfer.Policy{
				IdleWriteTimeout: 150 * time.Millisecond,
				MediaMaxDuration: 280 * time.Millisecond,
			})

			// Three stalled clients hold all 3 daemon-equivalent permits simultaneously.
			var conns []net.Conn
			for range 3 {
				c := ln.Dial()
				if _, err := io.WriteString(c, "GET /komga/api/v1/books/vol-1/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
					t.Fatal(err)
				}
				conns = append(conns, c)
			}
			defer func() {
				for _, c := range conns {
					_ = c.Close()
				}
			}()

			select {
			case <-allThreeHeld:
			case <-time.After(3 * time.Second):
				t.Fatalf("did not reach 3 simultaneously held permits: stats=%+v", lim.Stats())
			}
			// Wait briefly for the 3rd OpenMember call to transition Active -> Retained.
			waitDeadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(waitDeadline) {
				if st := lim.Stats(); st.Active == 3 && st.Retained == 3 {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if st := lim.Stats(); st.Active != 3 || st.Retained != 3 {
				t.Fatalf("expected 3 active and 3 retained permits, got %+v", st)
			}
			// While all 3 are pinned, scanner/cover Inspect is refused.
			if _, busyErr := opener.Inspect(t.Context(), file); !errors.Is(busyErr, container.ErrDecoderBusy) && !errors.Is(busyErr, container.ErrDecoderWaitTimeout) {
				t.Fatalf("expected Inspect to be refused while 3 permits held, got %v", busyErr)
			}

			// Bounded idle write deadline releases all 3 permits and closes each member once.
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				st := lim.Stats()
				if st.Active == 0 && st.Retained == 0 && memberCloses.Load() == 3 {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			assertNoLeakedResources(t, lim, nil, nil)
			if memberCloses.Load() != 3 {
				t.Fatalf("member closes after 3 stalled clients = %d, want 3", memberCloses.Load())
			}

			// Independent scanner/cover path (opener.Inspect) and healthy 4th reader both succeed.
			gateActive.Store(false)
			if _, err := opener.Inspect(t.Context(), file); err != nil {
				t.Fatalf("opener.Inspect after stalled release failed: %v", err)
			}
			serveHealthy.Store(true)
			c4 := ln.Dial()
			defer c4.Close()
			_ = c4.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := io.WriteString(c4, "GET /komga/api/v1/books/vol-1/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			resp4, err := http.ReadResponse(bufio.NewReader(c4), &http.Request{Method: http.MethodGet})
			if err != nil {
				t.Fatal(err)
			}
			got4, _ := io.ReadAll(resp4.Body)
			_ = resp4.Body.Close()
			if resp4.StatusCode != http.StatusOK || !bytes.Equal(got4, healthyPayload) {
				t.Fatalf("healthy 4th page = (%d, %q), want (200, %q)", resp4.StatusCode, got4, healthyPayload)
			}
			// Wait for the healthy fourth response's deferred cleanup before snapshotting beforeCloses.
			deadline = time.Now().Add(2 * time.Second)
			for (memberCloses.Load() != 4 || lim.Stats().Active != 0 || lim.Stats().Retained != 0) && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if memberCloses.Load() != 4 || lim.Stats().Active != 0 || lim.Stats().Retained != 0 {
				t.Fatalf("healthy fourth cleanup not complete: closes=%d stats=%+v", memberCloses.Load(), lim.Stats())
			}

			// Trickling client on net.Pipe progresses steadily below 150ms idle and aborts at 280ms cap.
			serveHealthy.Store(false)
			beforeCloses := memberCloses.Load()
			cT := ln.Dial()
			defer cT.Close()
			_ = cT.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := io.WriteString(cT, "GET /komga/api/v1/books/vol-1/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			respT, err := http.ReadResponse(bufio.NewReader(cT), &http.Request{Method: http.MethodGet})
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 32*1024)
			startTrickle := time.Now()
			var readErr error
			var chunksRead int
			for {
				n, err := respT.Body.Read(buf)
				if n > 0 {
					chunksRead++
				}
				if err != nil {
					readErr = err
					break
				}
				time.Sleep(35 * time.Millisecond)
			}
			trickleElapsed := time.Since(startTrickle)
			_ = respT.Body.Close()
			if errors.Is(readErr, io.EOF) {
				t.Fatal("expected trickling direct archive reader to abort at MediaMaxDuration, got clean EOF")
			}
			if chunksRead < 3 || trickleElapsed < 240*time.Millisecond {
				t.Fatalf("trickling direct %s stopped too early: chunks=%d elapsed=%s (want near 280ms cap)", variant.format, chunksRead, trickleElapsed)
			}
			deadline = time.Now().Add(2 * time.Second)
			for (memberCloses.Load() != beforeCloses+1 || lim.Stats().Active != 0) && time.Now().Before(deadline) {
				time.Sleep(15 * time.Millisecond)
			}
			if memberCloses.Load() != beforeCloses+1 {
				t.Fatalf("trickling member close count = %d, want %d", memberCloses.Load(), beforeCloses+1)
			}
			assertNoLeakedResources(t, lim, nil, nil)
		})
	}

	t.Run("solid extraction cache pin releases after stalled client deadline", func(t *testing.T) {
		const solidPageSize = 8 << 20
		magic := []byte("SOLIDT212CB7")
		formats := container.NewFormatRegistry()
		if err := formats.Register(container.Format{
			Name:  "cb7",
			Sniff: func(h []byte) bool { return bytes.HasPrefix(h, magic) },
			Open: func(io.ReaderAt, int64) (container.ContainerReader, error) {
				return nil, container.ErrExtractionRequired
			},
			ListSolid: func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) {
				return []container.Entry{{
					Index: 0, Name: "001.jpg", NameBytes: []byte("001.jpg"), Size: solidPageSize,
				}}, nil
			},
			VisitSolid: func(_ context.Context, _ io.ReaderAt, _, _ int64, visit container.MemberVisitor) error {
				return visit(container.Entry{
					Index: 0, Name: "001.jpg", NameBytes: []byte("001.jpg"), Size: solidPageSize,
				}, io.LimitReader(libTransferZeroReader{}, solidPageSize))
			},
		}); err != nil {
			t.Fatal(err)
		}
		lim := newTestLimiter(t, container.DecoderLimiterConfig{Capacity: 3, MaxWaiters: 32, WaitTimeout: 200 * time.Millisecond})
		cache := newTestExtractCache(t, 64<<20, 1)
		opener, err := NewArchiveOpener(ArchiveOpenerOptions{Formats: formats, Limiter: lim, ExtractCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		data := append(append([]byte(nil), magic...), make([]byte, 4096)...)
		if err := os.WriteFile(filepath.Join(root, "solid.cb7"), data, 0o600); err != nil {
			t.Fatal(err)
		}
		fp, err := scanner.PartialFingerprint(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		file := &storage.AuthorizedAssetFile{
			AssetID: "ast-solid", VolumeID: "vol-solid",
			RootPathBytes: []byte(root), RootState: string(domain.LibraryRootStateOnline),
			RelPathBytes: []byte("solid.cb7"), FileSize: int64(len(data)),
			Format: domain.MediaFormatCB7, DigestKind: domain.DigestKindXXH364Partial,
			Digest: fp, PageCount: 1,
		}
		svc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{Formats: formats, ArchiveOpener: opener})
		if err != nil {
			t.Fatal(err)
		}
		ln := newLibPipeListener()
		startLibTransferServerWithListener(t, ln, libTransferSolidPages{svc: svc, opener: opener, file: file}, transfer.Policy{
			IdleWriteTimeout: 120 * time.Millisecond,
			MediaMaxDuration: 260 * time.Millisecond,
		})

		c := ln.Dial()
		defer c.Close()
		if _, err := io.WriteString(c, "GET /komga/api/v1/books/vol-solid/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}

		// Explicitly observe the pin held during the stalled response, then released.
		var sawPinned bool
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			u := cache.Budget().Usage()
			if u.PinnedCount > 0 {
				sawPinned = true
			}
			if sawPinned && u.CommittedBytes > 0 && u.PinnedCount == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !sawPinned {
			t.Fatalf("did not observe active extraction cache pin before release, usage=%+v", cache.Budget().Usage())
		}
		assertNoLeakedResources(t, lim, cache, nil)
		if u := cache.Budget().Usage(); u.CommittedBytes == 0 {
			t.Fatalf("expected solid archive generation to have been extracted, usage=%+v", u)
		}
	})
}
