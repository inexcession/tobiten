package scanner

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
)

func testInjectedRegistry(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register %q: %v", f.Name, err)
		}
	}
	return reg
}

func readFixtureBytes(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read testdata/%s: %v", name, err)
	}
	return b
}

func TestWalkRoot_SuffixEligibilityAndContentSniffing(t *testing.T) {
	cbrData := readFixtureBytes(t, "non-solid-comic.cbr")
	cb7Data := readFixtureBytes(t, "non-solid-comic.cb7")
	rar4Data := readFixtureBytes(t, "rar4-stored-comic.cbr")

	root := t.TempDir()
	// Default CBZ-only registry must reject .cbr/.rar/.cb7/.7z as non_cbz.
	for name, data := range map[string][]byte{
		"a.cbr": cbrData,
		"b.RAR": cbrData,
		"c.cb7": cb7Data,
		"d.7z":  cb7Data,
		"e.zip": cbrData,
		"f.pdf": cbrData,
		".cbr":  cbrData,
		".7z":   cb7Data,
	} {
		if err := os.WriteFile(filepath.Join(root, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	defRes, err := WalkRoot(context.Background(), []byte(root), WalkOptions{})
	if err != nil {
		t.Fatalf("default WalkRoot: %v", err)
	}
	if defRes.InspectedCount != 0 || defRes.SkippedByReason[SkipReasonNonCBZ] != 6 || defRes.SkippedByReason[SkipReasonHidden] != 2 {
		t.Fatalf("default registry: inspected=%d skipped=%+v, want 0 inspected, 6 non_cbz, 2 hidden", defRes.InspectedCount, defRes.SkippedByReason)
	}

	// Under injected CBR/CB7 registry, valid suffixes are accepted case-insensitively
	// and content sniffing determines the actual MediaFormat regardless of extension.
	reg := testInjectedRegistry(t)
	cbzPath := filepath.Join(t.TempDir(), "fake.cbz")
	if err := os.WriteFile(cbzPath, []byte("not-an-archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	cbzBytes := mustBuildCBZBytes(t, map[string]string{
		"1.png": "one",
		"2.png": "two",
	})

	mixRoot := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(mixRoot, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("rar-as.cbz", cbrData)
	write("cbz-as.CBR", cbzBytes)
	write("cb7-as.RAR", cb7Data)
	write("cbr-as.7Z", cbrData)
	write("legacy.rar", rar4Data)
	write("solid.7z", readFixtureBytes(t, "solid-no-meta.cb7"))
	write("corrupt.cbr", []byte("not-a-rar-archive"))
	write("plain.zip", cbzBytes)
	write(".cbr", cbrData)
	write(".7z", cb7Data)

	// Record SHA-256 before scan to assert scanner never mutates sources.
	before := make(map[string][32]byte)
	entries, err := os.ReadDir(mixRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range entries {
		raw, readErr := os.ReadFile(filepath.Join(mixRoot, de.Name()))
		if readErr != nil {
			t.Fatal(readErr)
		}
		before[de.Name()] = sha256.Sum256(raw)
	}

	res, err := WalkRoot(context.Background(), []byte(mixRoot), WalkOptions{Formats: reg})
	if err != nil {
		t.Fatalf("injected WalkRoot: %v", err)
	}
	wantFormats := map[string]domain.MediaFormat{
		"rar-as.cbz": domain.MediaFormatCBR,
		"cbz-as.CBR": domain.MediaFormatCBZ,
		"cb7-as.RAR": domain.MediaFormatCB7,
		"cbr-as.7Z":  domain.MediaFormatCBR,
		"legacy.rar": domain.MediaFormatCBR,
		"solid.7z":   domain.MediaFormatCB7,
	}
	if len(res.Files) != len(wantFormats) {
		t.Fatalf("inspected %d files, want %d: %+v (skipped=%+v)", len(res.Files), len(wantFormats), res.Files, res.Skipped)
	}
	for _, f := range res.Files {
		name := string(f.RelPath.Bytes)
		want, ok := wantFormats[name]
		if !ok {
			t.Errorf("unexpected inspected file %q", name)
			continue
		}
		if f.Format != want {
			t.Errorf("%s format = %s, want %s", name, f.Format, want)
		}
		if name == "legacy.rar" {
			if f.PageCount != 2 || f.ComicInfo == nil || f.ComicInfo.Series != "Legacy Run" || f.SolidArchive {
				t.Errorf("legacy.rar unexpected inspection: %+v", f)
			}
			if !reflect.DeepEqual(f.ImageCodecs, []string{"jxl"}) {
				t.Errorf("legacy.rar codecs = %v, want [jxl]", f.ImageCodecs)
			}
		}
	}
	if res.SkippedByReason[SkipReasonCorruptArchive] != 1 {
		t.Errorf("corrupt_archive skips = %d, want 1", res.SkippedByReason[SkipReasonCorruptArchive])
	}
	if res.SkippedByReason[SkipReasonNonCBZ] != 1 {
		t.Errorf("non_cbz skips = %d, want 1 (plain.zip)", res.SkippedByReason[SkipReasonNonCBZ])
	}
	if res.SkippedByReason[SkipReasonHidden] != 2 {
		t.Errorf("hidden skips = %d, want 2 (.cbr, .7z)", res.SkippedByReason[SkipReasonHidden])
	}

	// Verify source bytes are untouched.
	for name, wantSum := range before {
		raw, readErr := os.ReadFile(filepath.Join(mixRoot, name))
		if readErr != nil {
			t.Fatal(readErr)
		}
		if got := sha256.Sum256(raw); got != wantSum {
			t.Errorf("source file %q mutated during scan", name)
		}
	}
}

func TestInspectSolid_NoMetaSkipsPayloadDecode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		file   string
		base   container.Format
		format domain.MediaFormat
	}{
		{"cbr", "solid-no-meta.cbr", rar.Format(), domain.MediaFormatCBR},
		{"cb7", "solid-no-meta.cb7", sevenzip.Format(), domain.MediaFormatCB7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := readFixtureBytes(t, tc.file)
			var visitCalls atomic.Int32
			wrapped := tc.base
			wrapped.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, v container.MemberVisitor) error {
				visitCalls.Add(1)
				return tc.base.VisitSolid(ctx, ra, size, maxBytes, v)
			}
			got, cancelled, err := inspectSolidArchive(context.Background(), bytes.NewReader(data), int64(len(data)), wrapped, tc.format, maxSolidScanMetadataBytes)
			if err != nil || cancelled {
				t.Fatalf("inspectSolidArchive = (cancelled=%v, err=%v)", cancelled, err)
			}
			if visitCalls.Load() != 0 {
				t.Fatalf("VisitSolid called %d times when no root ComicInfo.xml exists", visitCalls.Load())
			}
			if !got.SolidArchive || got.Format != tc.format || got.PageCount != 2 || got.CoverPageIndex != 0 {
				t.Fatalf("unexpected inspected result: %+v", got)
			}
			if !reflect.DeepEqual(got.ImageCodecs, []string{"jxl", "avif"}) {
				t.Fatalf("ImageCodecs = %v, want [jxl avif]", got.ImageCodecs)
			}
			if got.ComicInfo != nil || got.ComicInfoErr != nil {
				t.Fatalf("expected nil ComicInfo and ComicInfoErr, got (%+v, %v)", got.ComicInfo, got.ComicInfoErr)
			}
		})
	}
}

func TestInspectSolid_DependentMetadataAndEarlyStop(t *testing.T) {
	for _, tc := range []struct {
		name   string
		file   string
		base   container.Format
		format domain.MediaFormat
	}{
		{"cbr", "solid-comic.cbr", rar.Format(), domain.MediaFormatCBR},
		{"cb7", "solid-comic.cb7", sevenzip.Format(), domain.MediaFormatCB7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := readFixtureBytes(t, tc.file)
			var visitedNames []string
			wrapped := tc.base
			wrapped.VisitSolid = func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, v container.MemberVisitor) error {
				return tc.base.VisitSolid(ctx, ra, size, maxBytes, func(e container.Entry, r io.Reader) error {
					visitedNames = append(visitedNames, string(e.NameBytes))
					return v(e, r)
				})
			}
			got, cancelled, err := inspectSolidArchive(context.Background(), bytes.NewReader(data), int64(len(data)), wrapped, tc.format, maxSolidScanMetadataBytes)
			if err != nil || cancelled {
				t.Fatalf("inspectSolidArchive = (cancelled=%v, err=%v)", cancelled, err)
			}
			if !got.SolidArchive || got.Format != tc.format {
				t.Fatalf("format/solid mismatch: %+v", got)
			}
			if got.PageCount != 6 || got.CoverPageIndex != 2 || !reflect.DeepEqual(got.SuppressedPages, []int{0}) {
				t.Fatalf("layout mismatch: pages=%d cover=%d suppressed=%v", got.PageCount, got.CoverPageIndex, got.SuppressedPages)
			}
			if !reflect.DeepEqual(got.ImageCodecs, []string{"jxl", "avif"}) {
				t.Fatalf("ImageCodecs = %v, want [jxl avif]", got.ImageCodecs)
			}
			if got.ComicInfoErr != nil || got.ComicInfo == nil {
				t.Fatalf("expected valid ComicInfo, got meta=%+v err=%v", got.ComicInfo, got.ComicInfoErr)
			}
			if got.ComicInfo.Series != "Solid Saga" || got.ComicInfo.Volume == nil || *got.ComicInfo.Volume != 2 || got.ComicInfo.Number != "3" {
				t.Fatalf("unexpected ComicInfo: %+v", got.ComicInfo)
			}
			// Must visit ComicInfo.xml and stop before trailing dup.png/notes.txt/z-after.png.
			if len(visitedNames) == 0 || visitedNames[len(visitedNames)-1] != "ComicInfo.xml" {
				t.Fatalf("expected traversal to stop at ComicInfo.xml, visited=%v", visitedNames)
			}
			for _, name := range visitedNames {
				if name == "dup.png" || name == "notes.txt" || name == "z-after.png" {
					t.Fatalf("traversal decoded trailing entry %q after ComicInfo.xml: %v", name, visitedNames)
				}
			}
		})
	}
}

func TestInspectSolid_BoundsInvalidUTF8CancellationAndMismatch(t *testing.T) {
	noopSniff := func([]byte) bool { return true }
	noopOpen := func(io.ReaderAt, int64) (container.ContainerReader, error) {
		return nil, container.ErrExtractionRequired
	}

	t.Run("oversized-xml-retains-layout", func(t *testing.T) {
		var visited atomic.Int32
		f := container.Format{
			Name:  "cbr",
			Sniff: noopSniff,
			Open:  noopOpen,
			ListSolid: func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) {
				return []container.Entry{
					{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 10},
					{Index: 1, NameBytes: []byte("ComicInfo.xml"), Name: "ComicInfo.xml", Size: maxComicInfoBytes + 1},
				}, nil
			},
			VisitSolid: func(context.Context, io.ReaderAt, int64, int64, container.MemberVisitor) error {
				visited.Add(1)
				return nil
			},
		}
		got, cancelled, err := inspectSolidArchive(context.Background(), bytes.NewReader(nil), 0, f, domain.MediaFormatCBR, maxSolidScanMetadataBytes)
		if err != nil || cancelled {
			t.Fatalf("unexpected error=%v cancelled=%v", err, cancelled)
		}
		if visited.Load() != 0 {
			t.Fatal("VisitSolid must not be called for oversized XML")
		}
		if !got.SolidArchive || got.PageCount != 1 || got.ComicInfoErr == nil || !strings.Contains(got.ComicInfoErr.Error(), "exceeds") {
			t.Fatalf("unexpected result: %+v", got)
		}
	})

	t.Run("prefix-exceeds-ceiling-retains-layout", func(t *testing.T) {
		var visited atomic.Int32
		f := container.Format{
			Name:  "cb7",
			Sniff: noopSniff,
			Open:  noopOpen,
			ListSolid: func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) {
				return []container.Entry{
					{Index: 0, NameBytes: []byte("1.jxl"), Name: "1.jxl", Size: 2048},
					{Index: 1, NameBytes: []byte("ComicInfo.xml"), Name: "ComicInfo.xml", Size: 32},
				}, nil
			},
			VisitSolid: func(context.Context, io.ReaderAt, int64, int64, container.MemberVisitor) error {
				visited.Add(1)
				return nil
			},
		}
		got, cancelled, err := inspectSolidArchive(context.Background(), bytes.NewReader(nil), 0, f, domain.MediaFormatCB7, 1024)
		if err != nil || cancelled {
			t.Fatalf("unexpected error=%v cancelled=%v", err, cancelled)
		}
		if visited.Load() != 0 {
			t.Fatal("VisitSolid must not be called when prefix exceeds ceiling")
		}
		if !got.SolidArchive || got.PageCount != 1 || !reflect.DeepEqual(got.ImageCodecs, []string{"jxl"}) || got.ComicInfoErr == nil {
			t.Fatalf("unexpected result: %+v", got)
		}
	})

	t.Run("header-mismatch-rejected", func(t *testing.T) {
		f := container.Format{
			Name:  "cbr",
			Sniff: noopSniff,
			Open:  noopOpen,
			ListSolid: func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) {
				return []container.Entry{
					{Index: 0, NameBytes: []byte("ComicInfo.xml"), Name: "ComicInfo.xml", Size: 10},
				}, nil
			},
			VisitSolid: func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
				return v(container.Entry{Index: 0, NameBytes: []byte("OTHER.xml"), Name: "OTHER.xml", Size: 10}, bytes.NewReader(make([]byte, 10)))
			},
		}
		_, _, err := inspectSolidArchive(context.Background(), bytes.NewReader(nil), 0, f, domain.MediaFormatCBR, maxSolidScanMetadataBytes)
		if !errors.Is(err, container.ErrCorrupt) {
			t.Fatalf("err = %v, want ErrCorrupt", err)
		}
	})

	t.Run("invalid-utf8-member-recorded-separately", func(t *testing.T) {
		badName := []byte{'1', '_', 0xff, '.', 'p', 'n', 'g'}
		f := container.Format{
			Name:  "cbr",
			Sniff: noopSniff,
			Open:  noopOpen,
			ListSolid: func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) {
				return []container.Entry{
					{Index: 0, NameBytes: badName, Name: `1_\xff.png`, Size: 5},
				}, nil
			},
			VisitSolid: func(context.Context, io.ReaderAt, int64, int64, container.MemberVisitor) error {
				t.Fatal("should not visit without ComicInfo.xml")
				return nil
			},
		}
		got, _, err := inspectSolidArchive(context.Background(), bytes.NewReader(nil), 0, f, domain.MediaFormatCBR, maxSolidScanMetadataBytes)
		if err != nil {
			t.Fatal(err)
		}
		if !got.ArchiveInvalidUTF8 || !got.SolidArchive || got.PageCount != 1 {
			t.Fatalf("unexpected result: %+v", got)
		}
	})

	t.Run("cancellation-propagated", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		data := readFixtureBytes(t, "solid-comic.cbr")
		cancel()
		_, cancelled, err := inspectSolidArchive(ctx, bytes.NewReader(data), int64(len(data)), rar.Format(), domain.MediaFormatCBR, maxSolidScanMetadataBytes)
		if !cancelled || err != nil {
			t.Fatalf("cancelled list: cancelled=%v err=%v, want true/nil", cancelled, err)
		}

		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		wrapped := rar.Format()
		wrapped.VisitSolid = func(c context.Context, ra io.ReaderAt, size, maxBytes int64, v container.MemberVisitor) error {
			cancel2()
			return rar.VisitSolid(c, ra, size, maxBytes, v)
		}
		_, cancelled, err = inspectSolidArchive(ctx2, bytes.NewReader(data), int64(len(data)), wrapped, domain.MediaFormatCBR, maxSolidScanMetadataBytes)
		if !cancelled || err != nil {
			t.Fatalf("cancelled visit: cancelled=%v err=%v, want true/nil", cancelled, err)
		}
	})

	t.Run("damaged-payload-before-comicinfo-fails", func(t *testing.T) {
		data := bytes.Clone(readFixtureBytes(t, "solid-comic.cb7"))
		// Corrupt first byte of packed stream (starts at offset 32 in 7z).
		data[32] ^= 0xff
		_, cancelled, err := inspectSolidArchive(context.Background(), bytes.NewReader(data), int64(len(data)), sevenzip.Format(), domain.MediaFormatCB7, maxSolidScanMetadataBytes)
		if cancelled || !errors.Is(err, container.ErrCorrupt) {
			t.Fatalf("damaged solid stream: cancelled=%v err=%v, want false/ErrCorrupt", cancelled, err)
		}
	})
}

func mustBuildCBZBytes(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
