package library

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"image/png"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

func loadLibraryPDFFixture(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "container", "pdf", "testdata", "multipage.pdf"))
	if err != nil {
		t.Fatalf("read pdf fixture multipage.pdf: %v", err)
	}
	return data
}

func startLibraryTestPDFService(t *testing.T, opts pdf.ServiceOptions) *pdf.Service {
	t.Helper()
	svc, err := pdf.NewService(opts)
	if err != nil {
		t.Fatalf("pdf.NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		_ = svc.Stop()
		t.Fatalf("pdf.Service.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop()
	})
	return svc
}

func newLibraryTestPDFOpener(t *testing.T, svc *pdf.Service, openFn func(context.Context, []byte) (PageReadAtCloser, error)) (*ArchiveOpener, *container.DecoderLimiter) {
	t.Helper()
	reg := container.NewFormatRegistry()
	if err := reg.Register(pdf.Format(svc)); err != nil {
		t.Fatalf("register pdf: %v", err)
	}
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    2,
		MaxWaiters:  8,
		WaitTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}
	opener, err := NewArchiveOpener(ArchiveOpenerOptions{
		Formats:  reg,
		Limiter:  lim,
		PDF:      svc,
		OpenFile: openFn,
	})
	if err != nil {
		t.Fatalf("NewArchiveOpener: %v", err)
	}
	return opener, lim
}

func makeAuthorizedPDFFile(t *testing.T, root, name string, data []byte, suppressed []int) *storage.AuthorizedAssetFile {
	t.Helper()
	full := filepath.Join(root, name)
	if err := os.WriteFile(full, data, 0o600); err != nil {
		t.Fatal(err)
	}
	fp, err := scanner.PartialFingerprint(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	return &storage.AuthorizedAssetFile{
		AssetID:         "ast-pdf-1",
		VolumeID:        "vol-pdf-1",
		LibraryID:       "lib-1",
		LibraryRootID:   "root-1",
		RootPathBytes:   []byte(root),
		RootState:       string(domain.LibraryRootStateOnline),
		RelPathBytes:    []byte(name),
		RelPathDisplay:  name,
		FileSize:        int64(len(data)),
		Format:          domain.MediaFormatPDF,
		DigestKind:      domain.DigestKindXXH364Partial,
		Digest:          fp,
		PageCount:       3,
		CoverPageIndex:  0,
		SuppressedPages: suppressed,
	}
}

func testPDFPrincipal() *domain.Principal {
	return domain.NewPrincipal(
		domain.User{ID: "u-pdf", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-pdf",
		nil,
	)
}

func buildEqualStatPDFPair(t *testing.T) (a, b []byte) {
	t.Helper()
	build := func(marker string) []byte {
		if len(marker) != 16 {
			t.Fatalf("marker length = %d, want 16", len(marker))
		}
		objs := []string{
			"<< /Type /Catalog /Pages 2 0 R >>",
			"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
			"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 120 120] /Resources << >> /Contents 4 0 R >>",
			// Pad before and after marker so middle edits sit strictly outside head & tail 4 KiB partial fingerprint!
			fmt.Sprintf("<< /Length %d >>\nstream\n1 0 0 rg 0 0 120 120 re f\n%% %s%s%s\nendstream", 29+4500+16+4500, strings.Repeat("A", 4500), marker, strings.Repeat("A", 4500)),
		}
		var buf bytes.Buffer
		buf.WriteString("%PDF-1.4\n")
		offsets := make([]int, 1, len(objs)+1)
		for i, obj := range objs {
			offsets = append(offsets, buf.Len())
			fmt.Fprintf(&buf, "%d 0 obj\n%s\nendobj\n", i+1, obj)
		}
		startXref := buf.Len()
		fmt.Fprintf(&buf, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
		for _, off := range offsets[1:] {
			fmt.Fprintf(&buf, "%010d 00000 n \n", off)
		}
		fmt.Fprintf(&buf, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), startXref)
		return buf.Bytes()
	}
	a = build("AAAAAAAAAAAAAAAA")
	b = build("BBBBBBBBBBBBBBBB")
	if len(a) != len(b) || len(a) <= 8192 {
		t.Fatalf("pair lengths = (%d, %d), want equal and > 8192", len(a), len(b))
	}
	fpA, err := scanner.PartialFingerprint(bytes.NewReader(a), int64(len(a)))
	if err != nil {
		t.Fatal(err)
	}
	fpB, err := scanner.PartialFingerprint(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	if fpA != fpB {
		t.Fatalf("expected identical partial fingerprint for middle-edited PDF pair: %s vs %s", fpA, fpB)
	}
	return a, b
}

func TestPDFLeaseReadCloser_CloseWaitsForActiveReadsAndReleasesOnce(t *testing.T) {
	svc := startLibraryTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	data := loadLibraryPDFFixture(t)
	lease, err := svc.RenderPage(context.Background(), "lease-test-rev", pdf.RenderRequest{
		PageIndex: 0,
		MaxWidth:  128,
		MaxHeight: 128,
		Format:    pdf.RenderFormatPNG,
	}, func(context.Context) (pdf.Source, error) {
		return pdf.NewBytesSource(data), nil
	})
	if err != nil {
		t.Fatalf("RenderPage: %v", err)
	}
	wantBytes := lease.CopyBytes()
	if svc.Stats().RetainedBytes <= 0 {
		t.Fatalf("expected retained bytes while lease held, got %+v", svc.Stats())
	}

	rc := NewPDFLeaseReadCloser(lease)
	if rc == nil {
		t.Fatal("expected non-nil ReadCloser")
	}

	// Concurrent readers and closers must not race, panic, or double-release.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 32)
			for {
				_, err := rc.Read(buf)
				if err != nil {
					return
				}
			}
		}()
	}
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := rc.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	wg.Wait()

	if _, err := rc.Read(make([]byte, 8)); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("Read after Close = %v, want fs.ErrClosed", err)
	}
	if st := svc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("retained bytes after Close = %d, want 0", st.RetainedBytes)
	}

	// Fresh lease reads exact bytes and drops reference on Close.
	lease2, err := svc.RenderPage(context.Background(), "lease-test-rev-2", pdf.RenderRequest{
		PageIndex: 0,
		MaxWidth:  128,
		MaxHeight: 128,
		Format:    pdf.RenderFormatPNG,
	}, func(context.Context) (pdf.Source, error) {
		return pdf.NewBytesSource(data), nil
	})
	if err != nil {
		t.Fatalf("RenderPage #2: %v", err)
	}
	rc2 := NewPDFLeaseReadCloser(lease2)
	got, err := io.ReadAll(rc2)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, wantBytes) {
		t.Fatalf("bytes mismatch: got %d want %d", len(got), len(wantBytes))
	}
	if err := rc2.Close(); err != nil {
		t.Fatalf("Close #2: %v", err)
	}
	if err := rc2.Close(); err != nil {
		t.Fatalf("second Close #2: %v", err)
	}
	if st := svc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("retained bytes after Close #2 = %d, want 0", st.RetainedBytes)
	}
}

func TestPDFPageService_ListRenderConditionalOriginalAndNoDecoderPermit(t *testing.T) {
	var countCalls, inspectCalls, renderCalls atomic.Int64
	svc := startLibraryTestPDFService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				switch op {
				case "count":
					countCalls.Add(1)
				case "inspect":
					inspectCalls.Add(1)
				case "render":
					renderCalls.Add(1)
				}
			},
		},
		Pool: pdf.PoolOptions{Workers: 2, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}

	root := t.TempDir()
	rawPDF := loadLibraryPDFFixture(t)
	// Suppress ordinal 1 (middle page) -> visible pages are 1 (ordinal 0) and 2 (ordinal 2).
	file := makeAuthorizedPDFFile(t, root, "sample.pdf", rawPDF, []int{1})
	opener, lim := newLibraryTestPDFOpener(t, svc, nil)
	pageSvc, err := NewPageService(stubPageReadTx{file: file}, PageServiceOptions{
		ArchiveOpener: opener,
	})
	if err != nil {
		t.Fatalf("NewPageService: %v", err)
	}
	principal := testPDFPrincipal()

	// 1. Page list uses metadata only (zero rasterization, nil pixel dimensions, 0 sizeBytes).
	pages, err := pageSvc.ListVolumePages(context.Background(), principal, file.VolumeID)
	if err != nil {
		t.Fatalf("ListVolumePages: %v", err)
	}
	if len(pages) != 2 {
		t.Fatalf("len(pages) = %d, want 2 (ordinal 1 suppressed)", len(pages))
	}
	if pages[0].Number != 1 || pages[0].FileName != "page-0001.png" || pages[0].MediaType != "image/png" || pages[0].Width != nil || pages[0].Height != nil || pages[0].SizeBytes != 0 {
		t.Fatalf("unexpected page 0: %+v", pages[0])
	}
	if pages[1].Number != 2 || pages[1].FileName != "page-0003.png" || pages[1].MediaType != "image/png" || pages[1].Width != nil || pages[1].Height != nil || pages[1].SizeBytes != 0 {
		t.Fatalf("unexpected page 1: %+v", pages[1])
	}
	if renderCalls.Load() != 0 {
		t.Fatalf("ListVolumePages triggered %d render calls, want 0", renderCalls.Load())
	}
	if countCalls.Load() != 1 || inspectCalls.Load() != 0 {
		t.Fatalf("ListVolumePages ops count=%d inspect=%d, want 1/0", countCalls.Load(), inspectCalls.Load())
	}

	// 2. OpenVolumePage renders fixed 2048x2048 fit PNG with lease metadata & strong ETag.
	stream, err := pageSvc.OpenVolumePage(context.Background(), principal, file.VolumeID, 1, app.PageReadOptions{})
	if err != nil {
		t.Fatalf("OpenVolumePage(1): %v", err)
	}
	if stream.MediaType != "image/png" || !stream.Converted || stream.FileName != "page-0001.png" || stream.Width == nil || stream.Height == nil || stream.SizeBytes <= 0 {
		_ = stream.Body.Close()
		t.Fatalf("unexpected page stream metadata: %+v", stream)
	}
	if !strings.HasPrefix(stream.ETag, `"`) || !strings.HasSuffix(stream.ETag, `"`) {
		_ = stream.Body.Close()
		t.Fatalf("expected strong ETag, got %q", stream.ETag)
	}
	pngBytes, err := io.ReadAll(stream.Body)
	if err != nil {
		_ = stream.Body.Close()
		t.Fatalf("ReadAll page 1: %v", err)
	}
	if err := stream.Body.Close(); err != nil {
		t.Fatalf("Close page 1: %v", err)
	}
	if int64(len(pngBytes)) != stream.SizeBytes {
		t.Fatalf("png len = %d, want SizeBytes=%d", len(pngBytes), stream.SizeBytes)
	}
	img, err := png.Decode(bytes.NewReader(pngBytes))
	if err != nil {
		t.Fatalf("png.Decode: %v", err)
	}
	if img.Bounds().Dx() != *stream.Width || img.Bounds().Dy() != *stream.Height {
		t.Fatalf("decoded bounds = %v, want %dx%d", img.Bounds(), *stream.Width, *stream.Height)
	}
	if max(img.Bounds().Dx(), img.Bounds().Dy()) > PDFPageFitMaxDimension {
		t.Fatalf("rendered dimension %v exceeds %d", img.Bounds(), PDFPageFitMaxDimension)
	}
	if svc.Stats().RetainedBytes != 0 {
		t.Fatalf("retained bytes after page stream close = %d, want 0", svc.Stats().RetainedBytes)
	}

	// 3. Explicit convert=png produces the exact same ETag and conditional 304 skips rasterization.
	beforeRenders := renderCalls.Load()
	notMod, err := pageSvc.OpenVolumePage(context.Background(), principal, file.VolumeID, 1, app.PageReadOptions{
		Convert:     "png",
		IfNoneMatch: stream.ETag,
	})
	if err != nil {
		t.Fatalf("OpenVolumePage(304): %v", err)
	}
	if !notMod.NotModified || notMod.ETag != stream.ETag || notMod.Body != nil {
		t.Fatalf("expected 304 NotModified without body, got %+v", notMod)
	}
	if renderCalls.Load() != beforeRenders {
		t.Fatalf("conditional 304 triggered rasterization: %d -> %d", beforeRenders, renderCalls.Load())
	}

	// 4. Out-of-range visible page number returns ErrNotFound.
	if _, err := pageSvc.OpenVolumePage(context.Background(), principal, file.VolumeID, 3, app.PageReadOptions{}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("OpenVolumePage(3) = %v, want ErrNotFound", err)
	}

	// 5. Original download streams untouched raw PDF bytes with strong revision-aware ETag.
	fsOut, err := pageSvc.OpenVolumeFile(context.Background(), principal, file.VolumeID)
	if err != nil {
		t.Fatalf("OpenVolumeFile: %v", err)
	}
	defer func() { _ = fsOut.Content.Close() }()
	gotRaw, err := io.ReadAll(fsOut.Content)
	if err != nil {
		t.Fatalf("ReadAll file: %v", err)
	}
	if fsOut.MediaType != "application/pdf" || fsOut.FileName != "sample.pdf" || fsOut.SizeBytes != int64(len(rawPDF)) || !bytes.Equal(gotRaw, rawPDF) {
		t.Fatalf("unexpected file stream: mediaType=%q name=%q size=%d bytesEq=%v", fsOut.MediaType, fsOut.FileName, fsOut.SizeBytes, bytes.Equal(gotRaw, rawPDF))
	}
	if !strings.HasPrefix(fsOut.ETag, `"`) || !strings.HasSuffix(fsOut.ETag, `"`) {
		t.Fatalf("expected strong PDF file ETag, got %q", fsOut.ETag)
	}

	// 6. Verify NO full inspect and NO archive decoder permit was ever used for PDF page operations.
	if inspectCalls.Load() != 0 {
		t.Fatalf("PDF manifest/page operations triggered %d full inspect calls, want 0", inspectCalls.Load())
	}
	if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.PeakActive != 0 || st.Waiting != 0 {
		t.Fatalf("decoder limiter was touched by PDF operations: %+v", st)
	}

	// 7. Large path-heavy valid PDF (1000x3000 ops): count-only listing and
	// targeted first/last page renders succeed with zero full inspect calls.
	heavyPDF := buildLibraryPathHeavyPDF(1000, 3000)
	heavyFile := makeAuthorizedPDFFile(t, root, "heavy.pdf", heavyPDF, nil)
	heavyFile.AssetID = "ast-pdf-heavy"
	heavyFile.VolumeID = "vol-pdf-heavy"
	heavyFile.PageCount = 1000
	heavyPageSvc, err := NewPageService(stubPageReadTx{file: heavyFile}, PageServiceOptions{
		ArchiveOpener: opener,
	})
	if err != nil {
		t.Fatalf("NewPageService heavy: %v", err)
	}
	heavyPages, err := heavyPageSvc.ListVolumePages(context.Background(), principal, heavyFile.VolumeID)
	if err != nil || len(heavyPages) != 1000 {
		t.Fatalf("heavy ListVolumePages = (%d, %v), want 1000", len(heavyPages), err)
	}
	for _, pageNum := range []int{1, 1000} {
		ps, err := heavyPageSvc.OpenVolumePage(context.Background(), principal, heavyFile.VolumeID, pageNum, app.PageReadOptions{})
		if err != nil {
			t.Fatalf("heavy OpenVolumePage(%d): %v", pageNum, err)
		}
		data, rErr := io.ReadAll(ps.Body)
		cErr := ps.Body.Close()
		if rErr != nil || cErr != nil || len(data) == 0 || ps.Width == nil || ps.Height == nil {
			t.Fatalf("heavy page %d read failed: len=%d rErr=%v cErr=%v", pageNum, len(data), rErr, cErr)
		}
	}
	if inspectCalls.Load() != 0 {
		t.Fatalf("heavy PDF triggered %d full inspect calls, want 0", inspectCalls.Load())
	}
	if svc.Stats().RetainedBytes != 0 {
		t.Fatalf("retained bytes after heavy renders = %d, want 0", svc.Stats().RetainedBytes)
	}
}

func buildLibraryPathHeavyPDF(pages, opsPerPage int) []byte {
	var heavyContent bytes.Buffer
	for i := range opsPerPage {
		fmt.Fprintf(&heavyContent, "%d %d m %d %d l S\n", i%600, i%700, (i*7)%600, (i*13)%700)
	}
	firstContent := []byte("1 0 0 rg 0 0 612 792 re f\n")
	lastContent := []byte("0 0 1 rg 0 0 612 792 re f\n")
	var out bytes.Buffer
	var offsets []int
	obj := func(body string) {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n%s\nendobj\n", len(offsets), body)
	}
	streamObj := func(data []byte) {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n<< /Length %d >>\nstream\n", len(offsets), len(data))
		out.Write(data)
		out.WriteString("\nendstream\nendobj\n")
	}
	out.WriteString("%PDF-1.4\n")
	obj("<< /Type /Catalog /Pages 2 0 R >>")
	var kids strings.Builder
	for i := range pages {
		fmt.Fprintf(&kids, "%d 0 R ", 6+i)
	}
	obj(fmt.Sprintf("<< /Type /Pages /Count %d /MediaBox [0 0 612 792] /Kids [%s] >>", pages, kids.String()))
	streamObj(heavyContent.Bytes()) // object 3: heavy content shared by interior pages
	streamObj(firstContent)         // object 4: lightweight target first page
	streamObj(lastContent)          // object 5: lightweight target last page
	for i := range pages {
		contentObj := 3
		switch i {
		case 0:
			contentObj = 4
		case pages - 1:
			contentObj = 5
		}
		obj(fmt.Sprintf("<< /Type /Page /Parent 2 0 R /Contents %d 0 R >>", contentObj))
	}
	xref := out.Len()
	fmt.Fprintf(&out, "xref\n0 %d\n0000000000 65535 f \n", len(offsets)+1)
	for _, off := range offsets {
		fmt.Fprintf(&out, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&out, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets)+1, xref)
	return out.Bytes()
}

func TestPDFOpener_EqualStatReplacementAndUnauthorizedSubmitNoWork(t *testing.T) {
	svc := startLibraryTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}

	pdfA, pdfB := buildEqualStatPDFPair(t)
	root := t.TempDir()
	file := makeAuthorizedPDFFile(t, root, "equal.pdf", pdfA, nil)
	fullPath := filepath.Join(root, "equal.pdf")
	origInfo, err := os.Stat(fullPath)
	if err != nil {
		t.Fatal(err)
	}

	opener, _ := newLibraryTestPDFOpener(t, svc, nil)
	verifiedA, err := opener.VerifyPDF(context.Background(), file)
	if err != nil {
		t.Fatalf("VerifyPDF(A): %v", err)
	}

	// Offline/missing/retired asset submits ZERO PDF jobs.
	offline := *file
	offline.RootState = string(domain.LibraryRootStateOffline)
	beforeCompleted := svc.Stats().TotalCompleted
	if _, err := opener.InspectPDF(context.Background(), &offline); !errors.Is(err, ErrArchiveRootOffline) {
		t.Fatalf("InspectPDF(offline) = %v, want ErrArchiveRootOffline", err)
	}
	if svc.Stats().TotalCompleted != beforeCompleted {
		t.Fatal("offline InspectPDF submitted work to pdf.Service")
	}

	// Replace in place with equal size and preserved mtime (middle-byte edit).
	if err := os.WriteFile(fullPath, pdfB, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(fullPath, origInfo.ModTime(), origInfo.ModTime()); err != nil {
		t.Fatal(err)
	}

	// RenderPDFPage pinned to verifiedA must reject stale equal-stat replacement before submitting work.
	if res, err := opener.RenderPDFPage(context.Background(), file, &verifiedA, pdf.RenderRequest{
		PageIndex: 0,
		MaxWidth:  128,
		MaxHeight: 128,
		Format:    pdf.RenderFormatPNG,
	}); res != nil || !errors.Is(err, ErrArchiveStale) {
		if res != nil && res.Lease != nil {
			res.Lease.Release()
		}
		t.Fatalf("RenderPDFPage with stale equal-stat source = (%v, %v), want nil + ErrArchiveStale", res, err)
	}
	if svc.Stats().TotalCompleted != beforeCompleted {
		t.Fatal("stale RenderPDFPage submitted work to pdf.Service")
	}

	// Fresh VerifyPDF produces a distinct full-revision ExtractKey.
	verifiedB, err := opener.VerifyPDF(context.Background(), file)
	if err != nil {
		t.Fatalf("VerifyPDF(B): %v", err)
	}
	if verifiedB.ExtractKey == verifiedA.ExtractKey || verifiedB.Matches(verifiedA) {
		t.Fatalf("equal-stat middle edit did not change ExtractKey: A=%s B=%s", verifiedA.ExtractKey, verifiedB.ExtractKey)
	}
	if verifiedB.Revision.ExtractRevision.Digest == (extractcache.SourceDigest{}) {
		t.Fatal("expected non-zero full extract revision digest")
	}
}

func TestPDFServiceError_Classification(t *testing.T) {
	live := context.Background()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	for _, err := range []error{
		pdf.ErrQueueFull,
		pdf.ErrWaitersFull,
		pdf.ErrWaitTimeout,
		pdf.ErrShutdown,
		pdf.ErrNotRunning,
		pdf.ErrRuntimeClosed,
		pdf.ErrResultBudgetExceeded,
		context.DeadlineExceeded,
	} {
		if got := classifyPDFServiceError(live, err); !errors.Is(got, app.ErrServiceBusy) {
			t.Errorf("classifyPDFServiceError(live, %v) = %v, want ErrServiceBusy", err, got)
		}
	}
	if got := classifyPDFServiceError(canceled, context.Canceled); !errors.Is(got, context.Canceled) {
		t.Errorf("classifyPDFServiceError(canceled, Canceled) = %v, want context.Canceled", got)
	}
	for _, err := range []error{
		pdf.ErrCorruptPDF,
		pdf.ErrEncryptedPDF,
		pdf.ErrPageCountLimit,
		pdf.ErrMemoryLimit,
		pdf.ErrInvalidPageIndex,
		ErrArchiveStale,
	} {
		if got := classifyPDFServiceError(live, err); !errors.Is(got, app.ErrNotFound) {
			t.Errorf("classifyPDFServiceError(live, %v) = %v, want ErrNotFound", err, got)
		}
	}
}

func TestPDFVerifiedSourceAndCoalescedCaller(t *testing.T) {
	gateActive := atomic.Bool{}
	workerOpened := make(chan struct{}, 4)
	releaseWorker := make(chan struct{})
	var gateOnce sync.Once

	svc := startLibraryTestPDFService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				if op == "render" && gateActive.Load() {
					gateOnce.Do(func() { close(workerOpened) })
					<-releaseWorker
				}
			},
		},
		Pool: pdf.PoolOptions{Workers: 2, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}

	pdfA, pdfB := buildEqualStatPDFPair(t)
	root := t.TempDir()
	fileA := makeAuthorizedPDFFile(t, root, "owner.pdf", pdfA, nil)
	fileB := makeAuthorizedPDFFile(t, root, "joiner.pdf", pdfA, nil)
	fileB.AssetID = "ast-pdf-2"
	fileB.VolumeID = "vol-pdf-2"
	pathA := filepath.Join(root, "owner.pdf")
	pathB := filepath.Join(root, "joiner.pdf")
	infoA, err := os.Stat(pathA)
	if err != nil {
		t.Fatal(err)
	}
	infoB, err := os.Stat(pathB)
	if err != nil {
		t.Fatal(err)
	}

	opener, _ := newLibraryTestPDFOpener(t, svc, nil)
	req := pdf.RenderRequest{PageIndex: 0, MaxWidth: 128, MaxHeight: 128, Format: pdf.RenderFormatPNG}

	// 1. Coalesced joiner whose source changes (equal stat, middle bytes) while
	// worker renders must fail revalidation while the valid owner succeeds.
	gateActive.Store(true)
	type renderOut struct {
		res *PDFRenderResult
		err error
	}
	ownerCh := make(chan renderOut, 1)
	go func() {
		res, err := opener.RenderPDFPage(context.Background(), fileA, nil, req)
		ownerCh <- renderOut{res: res, err: err}
	}()
	select {
	case <-workerOpened:
	case <-time.After(15 * time.Second):
		close(releaseWorker)
		t.Fatal("worker did not reach render gate")
	}

	// Wait until owner job has started and attach joiner with identical content revision.
	joinerCh := make(chan renderOut, 1)
	go func() {
		res, err := opener.RenderPDFPage(context.Background(), fileB, nil, req)
		joinerCh <- renderOut{res: res, err: err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if svc.Stats().TotalCoalesced >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if svc.Stats().TotalCoalesced < 1 {
		close(releaseWorker)
		t.Fatalf("joiner did not coalesce onto owner render job: stats=%+v", svc.Stats())
	}

	// Edit joiner's middle bytes while preserving size, mtime, and partial fingerprint.
	if err := os.WriteFile(pathB, pdfB, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(pathB, infoB.ModTime(), infoB.ModTime()); err != nil {
		t.Fatal(err)
	}
	close(releaseWorker)

	ownerOut := <-ownerCh
	joinerOut := <-joinerCh
	if ownerOut.err != nil || ownerOut.res == nil || ownerOut.res.Lease == nil {
		t.Fatalf("owner render failed: err=%v res=%v", ownerOut.err, ownerOut.res)
	}
	ownerOut.res.Lease.Release()
	if joinerOut.res != nil || !errors.Is(joinerOut.err, ErrArchiveStale) {
		if joinerOut.res != nil && joinerOut.res.Lease != nil {
			joinerOut.res.Lease.Release()
		}
		t.Fatalf("stale coalesced joiner = (%v, %v), want nil + ErrArchiveStale", joinerOut.res, joinerOut.err)
	}
	if st := svc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("retained bytes leaked after coalesced stale joiner: %+v", st)
	}

	// 2. Edit owner's middle bytes during render -> worker Close rehash rejects result.
	workerOpened = make(chan struct{}, 4)
	releaseWorker = make(chan struct{})
	gateOnce = sync.Once{}
	editCh := make(chan renderOut, 1)
	go func() {
		res, err := opener.RenderPDFPage(context.Background(), fileA, nil, req)
		editCh <- renderOut{res: res, err: err}
	}()
	select {
	case <-workerOpened:
	case <-time.After(15 * time.Second):
		close(releaseWorker)
		t.Fatal("worker did not reach second render gate")
	}
	if err := os.WriteFile(pathA, pdfB, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(pathA, infoA.ModTime(), infoA.ModTime()); err != nil {
		t.Fatal(err)
	}
	close(releaseWorker)

	editOut := <-editCh
	if editOut.res != nil || !errors.Is(editOut.err, ErrArchiveStale) {
		if editOut.res != nil && editOut.res.Lease != nil {
			editOut.res.Lease.Release()
		}
		t.Fatalf("mid-render equal-stat edit = (%v, %v), want nil + ErrArchiveStale", editOut.res, editOut.err)
	}
	if st := svc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("retained bytes leaked after mid-render edit: %+v", st)
	}

	// 3. Healthy retry on updated file succeeds cleanly.
	gateActive.Store(false)
	retryRes, err := opener.RenderPDFPage(context.Background(), fileA, nil, req)
	if err != nil || retryRes == nil || retryRes.Lease == nil {
		t.Fatalf("healthy retry failed: (%v, %v)", retryRes, err)
	}
	retryRes.Lease.Release()
	if st := svc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("retained bytes after healthy retry = %+v", st)
	}
}

func TestPDFLeaseReadCloser_ActiveReadBarrier(t *testing.T) {
	svc := startLibraryTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	data := loadLibraryPDFFixture(t)
	lease, err := svc.RenderPage(context.Background(), "barrier-rev", pdf.RenderRequest{
		PageIndex: 0,
		MaxWidth:  128,
		MaxHeight: 128,
		Format:    pdf.RenderFormatPNG,
	}, func(context.Context) (pdf.Source, error) {
		return pdf.NewBytesSource(data), nil
	})
	if err != nil {
		t.Fatalf("RenderPage: %v", err)
	}
	wantBytes := lease.CopyBytes()
	retainedBefore := svc.Stats().RetainedBytes
	if retainedBefore <= 0 {
		t.Fatalf("expected positive retained bytes, got %d", retainedBefore)
	}

	rc := NewPDFLeaseReadCloser(lease).(*pdfLeaseReadCloser)
	// Hold readMu so the actual Read enters the active-read section and blocks inside it.
	rc.readMu.Lock()
	readDone := make(chan struct {
		data []byte
		err  error
	}, 1)
	go func() {
		buf := make([]byte, len(wantBytes)+16)
		n, err := rc.Read(buf)
		readDone <- struct {
			data []byte
			err  error
		}{data: buf[:n], err: err}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rc.mu.Lock()
		nReads := rc.reads
		rc.mu.Unlock()
		if nReads == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	rc.mu.Lock()
	if rc.reads != 1 {
		rc.mu.Unlock()
		rc.readMu.Unlock()
		t.Fatalf("expected 1 active read, got %d", rc.reads)
	}
	rc.mu.Unlock()

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- rc.Close()
	}()

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rc.mu.Lock()
		isClosing := rc.closing
		rc.mu.Unlock()
		if isClosing {
			break
		}
		time.Sleep(time.Millisecond)
	}
	rc.mu.Lock()
	stillClosing := rc.closing && !rc.closed && rc.lease != nil && rc.reader != nil
	rc.mu.Unlock()
	if !stillClosing {
		rc.readMu.Unlock()
		t.Fatal("expected Close to block in barrier with lease and reader retained")
	}
	select {
	case err := <-closeDone:
		rc.readMu.Unlock()
		t.Fatalf("Close returned before active Read exited: %v", err)
	default:
	}
	if got := svc.Stats().RetainedBytes; got != retainedBefore {
		rc.readMu.Unlock()
		t.Fatalf("retained bytes dropped while Read active: got %d want %d", got, retainedBefore)
	}

	rc.readMu.Unlock()
	gotRead := <-readDone
	if gotRead.err != nil || !bytes.Equal(gotRead.data, wantBytes) {
		t.Fatalf("active Read result = (len=%d, err=%v), want %d bytes", len(gotRead.data), gotRead.err, len(wantBytes))
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close after Read exit: %v", err)
	}
	rc.mu.Lock()
	cleared := rc.closed && rc.lease == nil && rc.reader == nil
	rc.mu.Unlock()
	if !cleared {
		t.Fatal("expected closed=true and cleared lease/reader references")
	}
	if got := svc.Stats().RetainedBytes; got != 0 {
		t.Fatalf("retained bytes after Close = %d, want 0", got)
	}
}

type pdfTransferPaddedBody struct {
	prefix     io.ReadCloser
	padding    io.Reader
	prefixDone bool
	closes     atomic.Int64
}

func (b *pdfTransferPaddedBody) Read(p []byte) (int, error) {
	if !b.prefixDone && b.prefix != nil {
		n, err := b.prefix.Read(p)
		if errors.Is(err, io.EOF) {
			b.prefixDone = true
			return n, nil
		}
		return n, err
	}
	return b.padding.Read(p)
}

func (b *pdfTransferPaddedBody) Close() error {
	b.closes.Add(1)
	if b.prefix != nil {
		return b.prefix.Close()
	}
	return nil
}

type pdfTransferPages struct {
	svc        *pdf.Service
	data       []byte
	lastBody   atomic.Pointer[pdfTransferPaddedBody]
	serveSmall atomic.Bool
}

func (p *pdfTransferPages) ListVolumePages(context.Context, *domain.Principal, string) ([]app.PageEntry, error) {
	return nil, app.ErrNotFound
}
func (p *pdfTransferPages) OpenVolumeFile(context.Context, *domain.Principal, string) (*app.FileStream, error) {
	return nil, app.ErrNotFound
}
func (p *pdfTransferPages) OpenVolumePage(ctx context.Context, _ *domain.Principal, _ string, _ int, _ app.PageReadOptions) (*app.PageStream, error) {
	lease, err := p.svc.RenderPage(ctx, "bounded-pdf-rev", pdf.RenderRequest{
		PageIndex: 0, MaxWidth: 128, MaxHeight: 128, Format: pdf.RenderFormatPNG,
	}, func(context.Context) (pdf.Source, error) {
		return pdf.NewBytesSource(p.data), nil
	})
	if err != nil {
		return nil, err
	}
	rc := NewPDFLeaseReadCloser(lease)
	if p.serveSmall.Load() {
		return &app.PageStream{
			AssetID: "ast-pdf-ok", PageNumber: 1, FileName: "page-0001.png",
			MediaType: "image/png", SizeBytes: lease.Size(), Converted: true, Body: rc,
		}, nil
	}
	body := &pdfTransferPaddedBody{
		prefix:  rc,
		padding: io.LimitReader(libTransferZeroReader{}, 16<<20),
	}
	p.lastBody.Store(body)
	return &app.PageStream{
		AssetID: "ast-pdf-stall", PageNumber: 1, FileName: "page-0001.png",
		MediaType: "image/png", SizeBytes: 16 << 20, Body: body,
	}, nil
}

func TestPDFPageService_BoundedTransferReleasesLease(t *testing.T) {
	svc := startLibraryTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	data := loadLibraryPDFFixture(t)
	pages := &pdfTransferPages{svc: svc, data: data}
	ln := newLibPipeListener()
	startLibTransferServerWithListener(t, ln, pages, transfer.Policy{
		IdleWriteTimeout: 120 * time.Millisecond,
		MediaMaxDuration: 260 * time.Millisecond,
	})

	// 1. Stalled client over net.Pipe (deterministic backpressure) holding a real
	// pdf.ResultLease releases the lease once at IdleWriteTimeout.
	c := ln.Dial()
	defer c.Close()
	if _, err := io.WriteString(c, "GET /komga/api/v1/books/vol-pdf/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	var sawRetained bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		b := pages.lastBody.Load()
		if b != nil && svc.Stats().RetainedBytes > 0 {
			sawRetained = true
		}
		if b != nil && b.closes.Load() == 1 && svc.Stats().RetainedBytes == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !sawRetained {
		t.Fatalf("did not observe retained PDF lease bytes while stalled: stats=%+v", svc.Stats())
	}
	if b := pages.lastBody.Load(); b == nil || b.closes.Load() != 1 || svc.Stats().RetainedBytes != 0 {
		t.Fatalf("stalled PDF lease not released: body=%v stats=%+v", b, svc.Stats())
	}

	// 2. Subsequent healthy PDF render succeeds and releases its lease cleanly.
	pages.serveSmall.Store(true)
	cOK := ln.Dial()
	defer cOK.Close()
	_ = cOK.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(cOK, "GET /komga/api/v1/books/vol-pdf/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(cOK), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	pngBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	deadline = time.Now().Add(2 * time.Second)
	for svc.Stats().RetainedBytes != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if resp.StatusCode != http.StatusOK || len(pngBytes) == 0 || svc.Stats().RetainedBytes != 0 {
		t.Fatalf("healthy PDF render = (%d, len=%d, retained=%d)", resp.StatusCode, len(pngBytes), svc.Stats().RetainedBytes)
	}
}
