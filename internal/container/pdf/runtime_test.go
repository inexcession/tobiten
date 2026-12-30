package pdf

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
)

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func buildSyntheticPDF(objects []string) []byte {
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, 1, len(objects)+1)
	for i, obj := range objects {
		offsets = append(offsets, b.Len())
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, obj)
	}
	startXref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, off := range offsets[1:] {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), startXref)
	return b.Bytes()
}

func buildRotatedPDF(rotate int) []byte {
	c := "1 0 0 rg 0 0 100 100 re f\n0 0 1 rg 0 100 100 100 re f\n"
	return buildSyntheticPDF([]string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
		fmt.Sprintf("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 200] /Rotate %d /Resources << >> /Contents 4 0 R >>", rotate),
		fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(c), c),
	})
}

func buildMultiPagePDF(count int) []byte {
	objs := make([]string, 0, 2+count)
	kids := make([]string, count)
	for i := range count {
		kids[i] = fmt.Sprintf("%d 0 R", i+3)
	}
	objs = append(objs,
		"<< /Type /Catalog /Pages 2 0 R >>",
		fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), count),
	)
	for range count {
		objs = append(objs, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 64 64] /Resources << >> >>")
	}
	return buildSyntheticPDF(objs)
}

func decodePNG(t *testing.T, data []byte) image.Image {
	t.Helper()
	img, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("png.Decode: %v", err)
	}
	return img
}

func decodeJPEG(t *testing.T, data []byte) image.Image {
	t.Helper()
	img, err := jpeg.Decode(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("jpeg.Decode: %v", err)
	}
	return img
}

func assertPixelNear(t *testing.T, img image.Image, x, y int, wantR, wantG, wantB uint8, tol int) {
	t.Helper()
	r16, g16, b16, _ := img.At(x, y).RGBA()
	r, g, b := int(r16>>8), int(g16>>8), int(b16>>8)
	abs := func(v int) int {
		if v < 0 {
			return -v
		}
		return v
	}
	if abs(r-int(wantR)) > tol || abs(g-int(wantG)) > tol || abs(b-int(wantB)) > tol {
		t.Fatalf("pixel (%d,%d) = RGB(%d,%d,%d), want ~RGB(%d,%d,%d) ±%d", x, y, r, g, b, wantR, wantG, wantB, tol)
	}
}

func TestPinnedWASMArtifactAndNotices(t *testing.T) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/klippa-app/go-pdfium").Output()
	if err != nil {
		t.Fatalf("locate go-pdfium module dir: %v", err)
	}
	wasmPath := filepath.Join(strings.TrimSpace(string(out)), "internal", "pdfium_wasm", "pdfium.wasm")
	wasmBytes, err := os.ReadFile(wasmPath)
	if err != nil {
		t.Fatalf("read embedded pdfium.wasm at %s: %v", wasmPath, err)
	}
	if len(wasmBytes) != PinnedWASMBytes {
		t.Fatalf("embedded pdfium.wasm size = %d, want %d", len(wasmBytes), PinnedWASMBytes)
	}
	sum := sha256.Sum256(wasmBytes)
	if got := hex.EncodeToString(sum[:]); got != PinnedWASMSHA256 {
		t.Fatalf("embedded pdfium.wasm sha256 = %s, want %s", got, PinnedWASMSHA256)
	}
	prov, err := os.ReadFile(filepath.Join("engine", "PROVENANCE.md"))
	if err != nil || !bytes.Contains(prov, []byte(PinnedWASMSHA256)) {
		t.Fatalf("engine/PROVENANCE.md missing or does not record pinned SHA: err=%v", err)
	}
	entries, err := os.ReadDir(filepath.Join("engine", "licenses"))
	if err != nil {
		t.Fatalf("read engine/licenses: %v", err)
	}
	required := []string{
		"go-pdfium.txt",
		"wazero-LICENSE.txt",
		"wazero-NOTICE.txt",
		"go-commons-pool.txt",
		"pdfium.txt",
		"pdfium-binaries-fork.txt",
		"emscripten-LICENSE.txt",
		"emscripten-musl-COPYRIGHT.txt",
		"emscripten-libcxx-LICENSE.txt",
		"emscripten-libcxxabi-LICENSE.txt",
		"emscripten-libunwind-LICENSE.txt",
		"emscripten-compiler-rt-LICENSE.txt",
		"emscripten-llvm-libc-LICENSE.txt",
		"emscripten-dlmalloc.txt",
		"wasi-libc-LICENSE-MIT.txt",
		"wasi-libc-LICENSE-APACHE-LLVM.txt",
	}
	present := make(map[string]bool, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil || info.Size() == 0 {
			t.Fatalf("notice file %s is empty or unreadable: %v", e.Name(), err)
		}
		present[e.Name()] = true
	}
	for _, name := range required {
		if !present[name] {
			t.Errorf("missing required notice file %s", name)
		}
	}
}

func TestDocumentFSIsolationAndBounds(t *testing.T) {
	full := []byte("0123456789TRAILING")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dfs := newDocumentFS(ctx, bytes.NewReader(full), 10)
	if _, err := dfs.Open("etc/passwd"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open(etc/passwd) err = %v, want ErrNotExist", err)
	}
	if _, err := dfs.Open("../secret"); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("Open(../secret) err = %v, want ErrInvalid", err)
	}

	dirEntries, err := dfs.ReadDir(".")
	if err != nil || len(dirEntries) != 1 || dirEntries[0].Name() != VirtualDocumentName {
		t.Fatalf("ReadDir(.) = %v, %v; want [%s]", dirEntries, err, VirtualDocumentName)
	}

	f, err := dfs.Open(VirtualDocumentName)
	if err != nil {
		t.Fatalf("Open(%s): %v", VirtualDocumentName, err)
	}
	defer func() { _ = f.Close() }()

	got, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "0123456789" {
		t.Fatalf("ReadAll = %q, want bounded prefix %q", got, "0123456789")
	}

	sf := f.(io.Seeker)
	pos, err := sf.Seek(-4, io.SeekEnd)
	if err != nil || pos != 6 {
		t.Fatalf("Seek(-4, End) = (%d, %v), want (6, nil)", pos, err)
	}
	buf := make([]byte, 10)
	n, err := f.Read(buf)
	if !errors.Is(err, io.EOF) || string(buf[:n]) != "6789" {
		t.Fatalf("bounded tail read = (%q, %v), want (\"6789\", EOF)", buf[:n], err)
	}

	cancel()
	if _, err := f.(io.ReaderAt).ReadAt(buf, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ReadAt err = %v, want context.Canceled", err)
	}
}

func TestRuntimeInspectAndRenderFixtures(t *testing.T) {
	rt, err := NewRuntime(RuntimeOptions{})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer func() {
		if err := rt.Close(context.Background()); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	multipage := loadFixture(t, "multipage.pdf")
	origSum := sha256.Sum256(multipage)

	info, err := rt.Inspect(ctx, bytes.NewReader(multipage), int64(len(multipage)))
	if err != nil {
		t.Fatalf("Inspect multipage: %v", err)
	}
	if info.PageCount != 3 || len(info.Pages) != 3 {
		t.Fatalf("PageCount=%d len(Pages)=%d, want 3", info.PageCount, len(info.Pages))
	}
	if info.Pages[0].WidthPoints != 100 || info.Pages[0].HeightPoints != 200 || info.Pages[0].RotationDegrees != 0 {
		t.Fatalf("page 0 metadata unexpected: %+v", info.Pages[0])
	}
	if info.Pages[2].WidthPoints != 200 || info.Pages[2].HeightPoints != 100 {
		t.Fatalf("page 2 metadata unexpected: %+v", info.Pages[2])
	}

	// Render first page (red, portrait 1:2) scaled to fit 100x100 -> 50x100 PNG.
	first, err := rt.Render(ctx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 0,
		MaxWidth:  100,
		MaxHeight: 100,
		Format:    RenderFormatPNG,
	})
	if err != nil {
		t.Fatalf("Render first page: %v", err)
	}
	if first.Width != 50 || first.Height != 100 {
		t.Fatalf("first page size = %dx%d, want 50x100", first.Width, first.Height)
	}
	firstImg := decodePNG(t, first.Data)
	assertPixelNear(t, firstImg, 25, 50, 255, 0, 0, 5)

	// Render middle page (green, square 1:1) height-only -> 64x64 PNG.
	middle, err := rt.Render(ctx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 1,
		MaxWidth:  0,
		MaxHeight: 64,
		Format:    RenderFormatPNG,
	})
	if err != nil {
		t.Fatalf("Render middle page: %v", err)
	}
	if middle.Width != 64 || middle.Height != 64 {
		t.Fatalf("middle page size = %dx%d, want 64x64", middle.Width, middle.Height)
	}
	assertPixelNear(t, decodePNG(t, middle.Data), 32, 32, 0, 255, 0, 5)

	// Render last page (blue, landscape 2:1) width-only -> 80x40 JPEG.
	last, err := rt.Render(ctx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 2,
		MaxWidth:  80,
		MaxHeight: 0,
		Format:    RenderFormatJPEG,
		Quality:   90,
	})
	if err != nil {
		t.Fatalf("Render last page: %v", err)
	}
	if last.Width != 80 || last.Height != 40 {
		t.Fatalf("last page size = %dx%d, want 80x40", last.Width, last.Height)
	}
	lastImg := decodeJPEG(t, last.Data)
	assertPixelNear(t, lastImg, 40, 20, 0, 0, 255, 15)

	// Ensure source bytes were never modified.
	if afterSum := sha256.Sum256(multipage); afterSum != origSum {
		t.Fatalf("source PDF modified during inspect/render")
	}

	// Verify rotated.pdf (100x200 with /Rotate 90 -> 200x100, blue left, red right).
	rotated := loadFixture(t, "rotated.pdf")
	rotInfo, err := rt.Inspect(ctx, bytes.NewReader(rotated), int64(len(rotated)))
	if err != nil {
		t.Fatalf("Inspect rotated: %v", err)
	}
	if rotInfo.Pages[0].RotationDegrees != 90 {
		t.Fatalf("rotated page rotation = %d, want 90", rotInfo.Pages[0].RotationDegrees)
	}
	rotOut, err := rt.Render(ctx, bytes.NewReader(rotated), int64(len(rotated)), RenderRequest{
		PageIndex: 0,
		MaxWidth:  100,
		MaxHeight: 100,
		Format:    RenderFormatPNG,
	})
	if err != nil {
		t.Fatalf("Render rotated: %v", err)
	}
	if rotOut.Width != 100 || rotOut.Height != 50 {
		t.Fatalf("rotated rendered size = %dx%d, want 100x50", rotOut.Width, rotOut.Height)
	}
	rotImg := decodePNG(t, rotOut.Data)
	// Bottom half of unrotated MediaBox (red) rotates 90 deg CW to the left;
	// top half (blue) rotates to the right.
	assertPixelNear(t, rotImg, 20, 25, 255, 0, 0, 5)
	assertPixelNear(t, rotImg, 80, 25, 0, 0, 255, 5)

	// Check 180 and 270 degree rotations.
	for _, deg := range []int{180, 270} {
		data := buildRotatedPDF(deg)
		ri, err := rt.Inspect(ctx, bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("Inspect rotate %d: %v", deg, err)
		}
		if ri.Pages[0].RotationDegrees != deg {
			t.Fatalf("rotation = %d, want %d", ri.Pages[0].RotationDegrees, deg)
		}
	}

	// Invalid page indices.
	for _, idx := range []int{-1, 3, 99} {
		_, err := rt.Render(ctx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
			PageIndex: idx,
			MaxWidth:  64,
			MaxHeight: 64,
		})
		if !errors.Is(err, ErrInvalidPageIndex) || !errors.Is(err, container.ErrEntryNotFound) {
			t.Fatalf("index %d err = %v, want ErrInvalidPageIndex/ErrEntryNotFound", idx, err)
		}
	}

	// Encrypted PDF.
	encrypted := loadFixture(t, "encrypted.pdf")
	if _, err := rt.Inspect(ctx, bytes.NewReader(encrypted), int64(len(encrypted))); !errors.Is(err, ErrEncryptedPDF) || !errors.Is(err, container.ErrEncrypted) {
		t.Fatalf("encrypted err = %v, want ErrEncryptedPDF/ErrEncrypted", err)
	}

	// Truncated & malformed PDFs.
	for _, name := range []string{"truncated.pdf", "malformed.pdf"} {
		data := loadFixture(t, name)
		if _, err := rt.Inspect(ctx, bytes.NewReader(data), int64(len(data))); !errors.Is(err, ErrCorruptPDF) || !errors.Is(err, container.ErrCorrupt) {
			t.Fatalf("%s err = %v, want ErrCorruptPDF/ErrCorrupt", name, err)
		}
	}

	// Verify rendered bytes are fully detached from guest runtime after Close.
	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	afterCloseImg := decodePNG(t, first.Data)
	assertPixelNear(t, afterCloseImg, 25, 50, 255, 0, 0, 5)
	if _, err := rt.Inspect(ctx, bytes.NewReader(multipage), int64(len(multipage))); !errors.Is(err, ErrRuntimeClosed) {
		t.Fatalf("Inspect after Close err = %v, want ErrRuntimeClosed", err)
	}
}

func TestRuntimeIsolationMemoryCapsAndRecovery(t *testing.T) {
	multipage := loadFixture(t, "multipage.pdf")
	phaseCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 120*time.Second)
	}

	// 1. Host filesystem path denied inside guest.
	hostRT, err := NewRuntime(RuntimeOptions{VirtualPath: "/etc/passwd"})
	if err != nil {
		t.Fatalf("NewRuntime hostRT: %v", err)
	}
	defer func() { _ = hostRT.Close(context.Background()) }()
	ctx1, cancel1 := phaseCtx()
	defer cancel1()
	if _, err := hostRT.Inspect(ctx1, bytes.NewReader(multipage), int64(len(multipage))); err == nil {
		t.Fatalf("expected /etc/passwd to be denied inside guest FS")
	}

	// 2. Minimum memory limit refused at instantiation (initial memory is 291 pages).
	minMemRT, err := NewRuntime(RuntimeOptions{MemoryLimitPages: 1})
	if err != nil {
		t.Fatalf("NewRuntime minMemRT: %v", err)
	}
	defer func() { _ = minMemRT.Close(context.Background()) }()
	ctx2, cancel2 := phaseCtx()
	defer cancel2()
	if _, err := minMemRT.Inspect(ctx2, bytes.NewReader(multipage), int64(len(multipage))); !errors.Is(err, ErrMemoryLimit) {
		t.Fatalf("1-page memory limit err = %v, want ErrMemoryLimit", err)
	}

	// 3. Runtime memory-growth refusal (cap just above initial 291 pages while requesting a large bitmap).
	tightMemRT, err := NewRuntime(RuntimeOptions{MemoryLimitPages: 320})
	if err != nil {
		t.Fatalf("NewRuntime tightMemRT: %v", err)
	}
	defer func() { _ = tightMemRT.Close(context.Background()) }()
	ctx3, cancel3 := phaseCtx()
	defer cancel3()
	_, err = tightMemRT.Render(ctx3, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 1,
		MaxWidth:  4096,
		MaxHeight: 4096,
	})
	if !errors.Is(err, ErrMemoryLimit) {
		t.Fatalf("tight memory-growth render err = %v, want ErrMemoryLimit", err)
	}

	// 4. Page count, dimension, pixel, and encoded byte caps.
	capRT, err := NewRuntime(RuntimeOptions{
		MaxPages:        5,
		MaxDimension:    128,
		MaxPixels:       64 * 64,
		MaxEncodedBytes: 32,
	})
	if err != nil {
		t.Fatalf("NewRuntime capRT: %v", err)
	}
	defer func() { _ = capRT.Close(context.Background()) }()

	ctx4, cancel4 := phaseCtx()
	defer cancel4()
	sixPages := buildMultiPagePDF(6)
	if _, err := capRT.Inspect(ctx4, bytes.NewReader(sixPages), int64(len(sixPages))); !errors.Is(err, ErrPageCountLimit) {
		t.Fatalf("page count cap err = %v, want ErrPageCountLimit", err)
	}
	if _, err := capRT.Render(ctx4, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{PageIndex: 0, MaxWidth: 129}); !errors.Is(err, ErrDimensionLimit) {
		t.Fatalf("dimension cap err = %v, want ErrDimensionLimit", err)
	}
	if _, err := capRT.Render(ctx4, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{PageIndex: 0, MaxWidth: 0, MaxHeight: 0}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero dims err = %v, want ErrInvalidRequest", err)
	}
	if _, err := capRT.Render(ctx4, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{PageIndex: 1, MaxWidth: 100, MaxHeight: 100}); !errors.Is(err, ErrPixelLimit) {
		t.Fatalf("pixel cap err = %v, want ErrPixelLimit", err)
	}
	if _, err := capRT.Render(ctx4, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{PageIndex: 1, MaxWidth: 64, MaxHeight: 64}); !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("output cap err = %v, want ErrOutputLimit", err)
	}

	// 5. Real guest cancellation + cleanup hook + healthy retry.
	var cleanupCount atomic.Int32
	rt, err := NewRuntime(RuntimeOptions{
		OnCleanupDone: func(string) { cleanupCount.Add(1) },
	})
	if err != nil {
		t.Fatalf("NewRuntime healthy: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	ctx, cancel := phaseCtx()
	defer cancel()
	// Warm the compilation cache so cancellation hits active render work quickly.
	if _, err := rt.Render(ctx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 0,
		MaxWidth:  32,
		MaxHeight: 32,
	}); err != nil {
		t.Fatalf("warm render: %v", err)
	}
	beforeCancel := cleanupCount.Load()

	cancelCtx, abort := context.WithCancel(ctx)
	timer := time.AfterFunc(2*time.Millisecond, abort)
	_, err = rt.Render(cancelCtx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 1,
		MaxWidth:  4096,
		MaxHeight: 4096,
	})
	timer.Stop()
	abort()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("active render cancel err = %v, want context.Canceled", err)
	}
	if cleanupCount.Load() != beforeCancel+1 {
		t.Fatalf("cleanup count after cancel = %d, want %d", cleanupCount.Load(), beforeCancel+1)
	}

	// Healthy fresh render after cancellation.
	okOut, err := rt.Render(ctx, bytes.NewReader(multipage), int64(len(multipage)), RenderRequest{
		PageIndex: 0,
		MaxWidth:  64,
		MaxHeight: 64,
	})
	if err != nil {
		t.Fatalf("healthy retry after cancel: %v", err)
	}
	assertPixelNear(t, decodePNG(t, okOut.Data), 16, 32, 255, 0, 0, 5)

	// 6. Hard-limit constructor validation (including one-over and Wazero >65536).
	for _, tc := range []struct {
		name string
		opts RuntimeOptions
	}{
		{name: "memory limit one over", opts: RuntimeOptions{MemoryLimitPages: DefaultMemoryLimitPages + 1}},
		{name: "memory limit over wazero max", opts: RuntimeOptions{MemoryLimitPages: 65537}},
		{name: "max pages one over", opts: RuntimeOptions{MaxPages: DefaultMaxPages + 1}},
		{name: "max pages negative", opts: RuntimeOptions{MaxPages: -1}},
		{name: "max dimension one over", opts: RuntimeOptions{MaxDimension: DefaultMaxDimension + 1}},
		{name: "max dimension negative", opts: RuntimeOptions{MaxDimension: -1}},
		{name: "max pixels one over", opts: RuntimeOptions{MaxPixels: DefaultMaxPixels + 1}},
		{name: "max pixels negative", opts: RuntimeOptions{MaxPixels: -1}},
		{name: "max encoded one over", opts: RuntimeOptions{MaxEncodedBytes: DefaultMaxEncodedBytes + 1}},
		{name: "max encoded negative", opts: RuntimeOptions{MaxEncodedBytes: -1}},
		{name: "log sink one over", opts: RuntimeOptions{LogSinkBytes: DefaultLogSinkBytes + 1}},
		{name: "log sink negative", opts: RuntimeOptions{LogSinkBytes: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewRuntime(tc.opts); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewRuntime(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}

func TestRuntimeWarm_PrecompilesEmptyFSAndReusesCache(t *testing.T) {
	var warmStarts, warmCleanups atomic.Int64
	rt, err := NewRuntime(RuntimeOptions{
		OnCallStart: func(op string) {
			if op == "warm" {
				warmStarts.Add(1)
			}
		},
		OnCleanupDone: func(op string) {
			if op == "warm" {
				warmCleanups.Add(1)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	// Verify emptyFS exposes no user documents or ambient host paths.
	if _, err := (emptyFS{}).Open(VirtualDocumentName); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("emptyFS.Open(%s) = %v, want ErrNotExist", VirtualDocumentName, err)
	}
	if _, err := (emptyFS{}).Open("etc/passwd"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("emptyFS.Open(etc/passwd) = %v, want ErrNotExist", err)
	}
	entries, err := (emptyFS{}).ReadDir(".")
	if err != nil || len(entries) != 0 {
		t.Fatalf("emptyFS.ReadDir(.) = (%v, %v), want empty nil", entries, err)
	}

	// Pre-canceled context must fail immediately without running warm.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := rt.Warm(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Warm(canceled) = %v, want context.Canceled", err)
	}
	if warmStarts.Load() != 0 {
		t.Fatalf("warm ran on canceled context: %d", warmStarts.Load())
	}

	// Real no-document warm compiles pinned engine into shared cache and closes temp pool.
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := rt.Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	if warmStarts.Load() != 1 || warmCleanups.Load() != 1 {
		t.Fatalf("warm hooks = (start=%d, cleanup=%d), want (1, 1)", warmStarts.Load(), warmCleanups.Load())
	}

	// First real document inspection reuses the warmed compilation cache quickly.
	data := loadFixture(t, "multipage.pdf")
	inspectCtx, inspectCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer inspectCancel()
	info, err := rt.Inspect(inspectCtx, bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("Inspect after Warm: %v", err)
	}
	if info.PageCount != 3 {
		t.Fatalf("PageCount = %d, want 3", info.PageCount)
	}

	// Closed runtime refuses Warm.
	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := rt.Warm(context.Background()); !errors.Is(err, ErrRuntimeClosed) {
		t.Fatalf("Warm after Close = %v, want ErrRuntimeClosed", err)
	}
}
