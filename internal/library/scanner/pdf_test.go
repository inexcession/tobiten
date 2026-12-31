package scanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
)

func startTestPDFService(t *testing.T, opts pdf.ServiceOptions) *pdf.Service {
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

func testPDFRegistry(t *testing.T, svc *pdf.Service) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatalf("register cbz: %v", err)
	}
	if err := reg.Register(pdf.Format(svc)); err != nil {
		t.Fatalf("register pdf: %v", err)
	}
	return reg
}

func TestWalkRoot_PDFOptInNeverCallsFormatOpenAndIsolatesFailures(t *testing.T) {
	validPDF := loadScannerPDFFixture(t, "multipage.pdf")
	malformedPDF := loadScannerPDFFixture(t, "malformed.pdf")
	encryptedPDF := loadScannerPDFFixture(t, "encrypted.pdf")
	truncatedPDF := loadScannerPDFFixture(t, "truncated.pdf")
	cbzBytes := mustBuildCBZBytes(t, map[string]string{"1.png": "one"})

	root := t.TempDir()
	for name, data := range map[string][]byte{
		"good.PDF":      validPDF,
		"pdf-as.cbz":    validPDF,
		"bad.pdf":       malformedPDF,
		"locked.pdf":    encryptedPDF,
		"cut.pdf":       truncatedPDF,
		"comic.cbz":     cbzBytes,
		"cbz-as.pdf":    cbzBytes,
		".hidden.pdf":   validPDF,
		"not-a-pdf.txt": validPDF,
	} {
		if err := os.WriteFile(filepath.Join(root, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// Default CBZ-only registry must treat .pdf files as non_cbz (opt-in only).
	defRes, err := WalkRoot(context.Background(), []byte(root), WalkOptions{})
	if err != nil {
		t.Fatalf("default WalkRoot: %v", err)
	}
	if defRes.InspectedCount != 1 || len(defRes.Files) != 1 || defRes.Files[0].RelPath.Display != "comic.cbz" || defRes.Files[0].Format != domain.MediaFormatCBZ {
		t.Fatalf("default registry inspected = (%d, %+v), want single valid comic.cbz", defRes.InspectedCount, defRes.Files)
	}
	if defRes.SkippedByReason[SkipReasonNonCBZ] != 6 || defRes.SkippedByReason[SkipReasonCorruptArchive] != 1 || defRes.SkippedByReason[SkipReasonHidden] != 1 {
		t.Fatalf("default registry skipped = %+v, want non_cbz=6 corrupt_archive=1 hidden=1", defRes.SkippedByReason)
	}

	svc := startTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("pdf warm: %v", err)
	}

	// Poison Format.Open to prove scanner strictly uses context-aware pdf.NewReader.
	var openCalled atomic.Bool
	poisonPDF := pdf.Format(svc)
	poisonPDF.Open = func(io.ReaderAt, int64) (container.ContainerReader, error) {
		openCalled.Store(true)
		return nil, errors.New("contextless Format.Open must not be called by scanner")
	}
	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatalf("register cbz: %v", err)
	}
	if err := reg.Register(poisonPDF); err != nil {
		t.Fatalf("register poison pdf: %v", err)
	}

	res, err := WalkRoot(context.Background(), []byte(root), WalkOptions{
		Workers:    1,
		Formats:    reg,
		PDFService: svc,
	})
	if err != nil {
		t.Fatalf("pdf WalkRoot: %v", err)
	}
	if !res.Complete {
		t.Fatalf("expected Complete walk with isolated bad PDFs, got incomplete=%+v", res.IncompletePrefixes)
	}
	if openCalled.Load() {
		t.Fatal("scanner invoked contextless Format.Open for PDF")
	}

	wantDigest, err := PartialFingerprint(bytes.NewReader(validPDF), int64(len(validPDF)))
	if err != nil {
		t.Fatalf("PartialFingerprint: %v", err)
	}
	byName := make(map[string]InspectedFile, len(res.Files))
	for _, f := range res.Files {
		byName[f.RelPath.Display] = f
	}
	if len(byName) != 4 {
		t.Fatalf("inspected files = %d (%v), want 4", len(byName), byName)
	}
	for _, name := range []string{"good.PDF", "pdf-as.cbz"} {
		f, ok := byName[name]
		if !ok {
			t.Fatalf("missing inspected PDF %s", name)
		}
		if f.Format != domain.MediaFormatPDF || f.PageCount != 3 || f.DigestKind != domain.DigestKindXXH364Partial || f.Digest != wantDigest || f.CoverPageIndex != 0 {
			t.Fatalf("unexpected inspected %s: %+v", name, f)
		}
	}
	if f := byName["cbz-as.pdf"]; f.Format != domain.MediaFormatCBZ {
		t.Fatalf("cbz-as.pdf format = %s, want CBZ (sniffed)", f.Format)
	}
	if f := byName["comic.cbz"]; f.Format != domain.MediaFormatCBZ {
		t.Fatalf("comic.cbz format = %s, want CBZ", f.Format)
	}
	if res.SkippedByReason[SkipReasonCorruptArchive] != 3 {
		t.Fatalf("corrupt_archive count = %d, want 3 (bad/locked/cut); skipped=%+v", res.SkippedByReason[SkipReasonCorruptArchive], res.SkippedByReason)
	}

	// Verify over-limit page count PDF is isolated as corrupt_archive without affecting healthy siblings.
	limitSvc := startTestPDFService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{MaxPages: 2},
		Pool:    pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	limitWarmCtx, limitWarmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer limitWarmCancel()
	if err := limitSvc.Runtime().Warm(limitWarmCtx); err != nil {
		t.Fatalf("limitSvc warm: %v", err)
	}
	limitRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(limitRoot, "over.pdf"), validPDF, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(limitRoot, "ok.cbz"), cbzBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	limitRes, err := WalkRoot(context.Background(), []byte(limitRoot), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, limitSvc),
		PDFService: limitSvc,
	})
	if err != nil {
		t.Fatalf("over-limit WalkRoot: %v", err)
	}
	if !limitRes.Complete || limitRes.InspectedCount != 1 || limitRes.SkippedByReason[SkipReasonCorruptArchive] != 1 {
		t.Fatalf("over-limit isolation failed: complete=%v inspected=%d skipped=%+v",
			limitRes.Complete, limitRes.InspectedCount, limitRes.SkippedByReason)
	}
}

func TestIsRetryablePDFError_Classification(t *testing.T) {
	ctx := context.Background()
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	retryable := []error{
		pdf.ErrQueueFull,
		pdf.ErrWaitersFull,
		pdf.ErrWaitTimeout,
		pdf.ErrShutdown,
		pdf.ErrNotRunning,
		pdf.ErrRuntimeClosed,
		pdf.ErrResultBudgetExceeded,
		context.DeadlineExceeded,
	}
	for _, err := range retryable {
		if !isRetryablePDFError(ctx, err) {
			t.Errorf("isRetryablePDFError(live, %v) = false, want true", err)
		}
	}

	// Genuine caller cancellation is handled by isContextAbortErr, not retryable admission.
	if isRetryablePDFError(canceledCtx, context.DeadlineExceeded) {
		t.Error("isRetryablePDFError(canceledCtx, DeadlineExceeded) = true, want false")
	}

	// Typed started document timeout is an incomplete per-document observation, not retryable admission.
	docTimeoutErr := &pdf.DocumentTimeoutError{Key: pdf.WorkKey{Kind: pdf.WorkKindCount, PageIndex: -1}, Timeout: 30 * time.Second, Err: context.DeadlineExceeded}
	if isRetryablePDFError(ctx, docTimeoutErr) {
		t.Error("isRetryablePDFError(live, DocumentTimeoutError) = true, want false")
	}
	if !isDocumentTimeoutPDFError(ctx, docTimeoutErr) {
		t.Error("isDocumentTimeoutPDFError(live, DocumentTimeoutError) = false, want true")
	}
	if isDocumentTimeoutPDFError(canceledCtx, docTimeoutErr) {
		t.Error("isDocumentTimeoutPDFError(canceledCtx, DocumentTimeoutError) = true, want false")
	}
	pendingExpiredCtx := testPendingDeadlineContext{Context: context.Background(), at: time.Now().Add(-time.Millisecond)}
	if isDocumentTimeoutPDFError(pendingExpiredCtx, docTimeoutErr) {
		t.Error("isDocumentTimeoutPDFError(pendingExpiredCtx, DocumentTimeoutError) = true, want false")
	}
	if !isContextAbortErr(pendingExpiredCtx, context.DeadlineExceeded) {
		t.Error("isContextAbortErr(pendingExpiredCtx, DeadlineExceeded) = false, want true")
	}
	if isRetryablePDFError(pendingExpiredCtx, context.DeadlineExceeded) {
		t.Error("isRetryablePDFError(pendingExpiredCtx, DeadlineExceeded) = true, want false")
	}

	nonRetryable := []error{
		pdf.ErrCorruptPDF,
		pdf.ErrEncryptedPDF,
		pdf.ErrPageCountLimit,
		pdf.ErrDimensionLimit,
		pdf.ErrPixelLimit,
		pdf.ErrOutputLimit,
		pdf.ErrMemoryLimit,
		pdf.ErrInvalidPageIndex,
		pdf.ErrInvalidRequest,
	}
	for _, err := range nonRetryable {
		if isRetryablePDFError(ctx, err) {
			t.Errorf("isRetryablePDFError(live, %v) = true, want false", err)
		}
		if got := classifyOpenArchiveError(err); got != SkipReasonCorruptArchive {
			t.Errorf("classifyOpenArchiveError(%v) = %s, want %s", err, got, SkipReasonCorruptArchive)
		}
	}
}

func TestWalkRoot_PDFAdmissionAndShutdownIncompleteRetry(t *testing.T) {
	validPDF := loadScannerPDFFixture(t, "multipage.pdf")
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "doc.pdf"), validPDF, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Nil PDFService when PDF format is registered -> incomplete walk with ErrNotRunning.
	nilSvcRes, err := WalkRoot(context.Background(), []byte(root), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, nil),
		PDFService: nil,
	})
	if nilSvcRes.Complete || !errors.Is(err, pdf.ErrNotRunning) {
		t.Fatalf("nil PDFService WalkRoot = (complete=%v, err=%v), want incomplete + ErrNotRunning", nilSvcRes.Complete, err)
	}

	// 2. Stopped PDFService -> incomplete walk with ErrShutdown (not corrupt).
	stoppedSvc, err := pdf.NewService(pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 100 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := stoppedSvc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := stoppedSvc.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	stoppedRes, err := WalkRoot(context.Background(), []byte(root), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, stoppedSvc),
		PDFService: stoppedSvc,
	})
	if stoppedRes.Complete || !errors.Is(err, pdf.ErrShutdown) {
		t.Fatalf("stopped PDFService WalkRoot = (complete=%v, err=%v), want incomplete + ErrShutdown", stoppedRes.Complete, err)
	}

	// 3. Saturated pool (wait timeout) -> incomplete walk with ErrWaitTimeout.
	// Hold the sole worker with a real Pool task using an explicitly longer wait
	// and job deadline than the scanner wait budget so the blocker cannot expire first.
	svc := startTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, QueueSize: 2, WaitTimeout: 3 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	blockerStarted := make(chan struct{})
	releaseBlocker := make(chan struct{})
	var startOnce sync.Once
	holdErrCh := make(chan error, 1)
	go func() {
		_, err := svc.Pool().Execute(
			context.Background(),
			pdf.WorkKey{Kind: pdf.WorkKindInspect, Revision: "hold-worker", PageIndex: -1},
			10*time.Second,
			false,
			func(ctx context.Context, _ *pdf.ResultBudget) (pdf.PoolResult, error) {
				startOnce.Do(func() { close(blockerStarted) })
				select {
				case <-releaseBlocker:
					return pdf.PoolResult{}, nil
				case <-ctx.Done():
					return pdf.PoolResult{}, ctx.Err()
				}
			},
		)
		holdErrCh <- err
	}()
	select {
	case <-blockerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("blocker job did not start")
	}

	busyRes, err := WalkRoot(context.Background(), []byte(root), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, svc),
		PDFService: svc,
	})
	if busyRes.Complete || !errors.Is(err, pdf.ErrWaitTimeout) {
		close(releaseBlocker)
		if hErr := <-holdErrCh; hErr != nil {
			t.Logf("blocker exit: %v", hErr)
		}
		t.Fatalf("saturated WalkRoot = (complete=%v, err=%v), want incomplete + ErrWaitTimeout", busyRes.Complete, err)
	}
	if busyRes.SkippedByReason[SkipReasonCorruptArchive] != 0 || busyRes.InspectedCount != 0 {
		close(releaseBlocker)
		if hErr := <-holdErrCh; hErr != nil {
			t.Logf("blocker exit: %v", hErr)
		}
		t.Fatalf("busy walk mutated outcomes: inspected=%d skipped=%+v", busyRes.InspectedCount, busyRes.SkippedByReason)
	}
	close(releaseBlocker)
	if holdErr := <-holdErrCh; holdErr != nil {
		t.Fatalf("blocker job failed while intentionally held: %v", holdErr)
	}
	if st := svc.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 || st.RetainedBytes != 0 {
		t.Fatalf("pdf pool not idle after busy walk: %+v", st)
	}

	// Healthy retry after blocker release succeeds with real page count.
	retryRes, err := WalkRoot(context.Background(), []byte(root), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, svc),
		PDFService: svc,
	})
	if err != nil || !retryRes.Complete || retryRes.InspectedCount != 1 || retryRes.Files[0].PageCount != 3 {
		t.Fatalf("healthy retry WalkRoot = (complete=%v, count=%d, err=%v), want complete + 1 file (3 pages)",
			retryRes.Complete, retryRes.InspectedCount, err)
	}

	// 4. Genuine scan cancellation propagates context.Canceled cleanly.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, cancelErr := WalkRoot(cancelCtx, []byte(root), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, svc),
		PDFService: svc,
	})
	if !errors.Is(cancelErr, context.Canceled) {
		t.Fatalf("canceled WalkRoot err = %v, want context.Canceled", cancelErr)
	}
}

func TestWalkRoot_PDFCountOnlyHeavyAndDocumentTimeoutIncomplete(t *testing.T) {
	var opsMu sync.Mutex
	var ops []string
	svc := startTestPDFService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				opsMu.Lock()
				ops = append(ops, op)
				opsMu.Unlock()
			},
		},
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := svc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	opsMu.Lock()
	ops = nil
	opsMu.Unlock()

	// 1. Heavy path-op PDF (1000x3000) completes via count-only without calling inspect.
	heavyPDF := buildScannerPathHeavyPDF(1000, 3000)
	cbzBytes := mustBuildCBZBytes(t, map[string]string{"1.png": "one"})
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "heavy.pdf"), heavyPDF, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "ok.cbz"), cbzBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	res, err := WalkRoot(context.Background(), []byte(root), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, svc),
		PDFService: svc,
	})
	elapsed := time.Since(start)
	if err != nil || !res.Complete || res.InspectedCount != 2 {
		t.Fatalf("heavy WalkRoot = (complete=%v, count=%d, err=%v), want complete + 2", res.Complete, res.InspectedCount, err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("heavy WalkRoot took %s, expected well under 5s with count-only", elapsed)
	}
	opsMu.Lock()
	gotOps := append([]string(nil), ops...)
	opsMu.Unlock()
	if len(gotOps) != 1 || gotOps[0] != "count" {
		t.Fatalf("scanner PDF runtime ops = %v, want [count]", gotOps)
	}
	for _, f := range res.Files {
		if f.RelPath.Display == "heavy.pdf" && f.PageCount != 1000 {
			t.Fatalf("heavy.pdf PageCount = %d, want 1000", f.PageCount)
		}
	}

	// 2. Started PDF execution deadline expiry with live scan/service records
	// SkipReasonDocumentTimeout on the exact raw path while keeping healthy siblings.
	var countStarted atomic.Bool
	timeoutSvc := startTestPDFService(t, pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				if op == "count" {
					countStarted.Store(true)
				}
			},
		},
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 2 * time.Second, JobTimeout: 1500 * time.Millisecond},
	})
	tWarmCtx, tWarmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer tWarmCancel()
	if err := timeoutSvc.Runtime().Warm(tWarmCtx); err != nil {
		t.Fatalf("timeoutSvc Warm: %v", err)
	}
	timeoutRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(timeoutRoot, "slow.pdf"), loadScannerPDFFixture(t, "multipage.pdf"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(timeoutRoot, "sibling.cbz"), cbzBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	tRes, tErr := WalkRoot(context.Background(), []byte(timeoutRoot), WalkOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, timeoutSvc),
		PDFService: timeoutSvc,
		Open: func(_ context.Context, rawPath []byte) (ReadAtCloser, error) {
			f, err := os.Open(string(rawPath))
			if err != nil {
				return nil, err
			}
			if filepath.Base(string(rawPath)) == "slow.pdf" {
				return &slowAfterCountStartReadAtCloser{File: f, stall: &countStarted, delay: 1800 * time.Millisecond}, nil
			}
			return f, nil
		},
	})
	if tErr != nil {
		t.Fatalf("document-timeout WalkRoot returned fatal err: %v", tErr)
	}
	if tRes.Complete {
		t.Fatal("document-timeout WalkRoot must have Complete=false")
	}
	if tRes.InspectedCount != 1 || tRes.Files[0].RelPath.Display != "sibling.cbz" {
		t.Fatalf("expected healthy sibling.cbz inspected, got %+v", tRes.Files)
	}
	if tRes.SkippedByReason[SkipReasonDocumentTimeout] != 1 {
		t.Fatalf("skippedByReason = %+v, want document_timeout=1", tRes.SkippedByReason)
	}
	if len(tRes.IncompletePrefixes) != 1 || tRes.IncompletePrefixes[0].Reason != SkipReasonDocumentTimeout || tRes.IncompletePrefixes[0].RelPath.Display != "slow.pdf" {
		t.Fatalf("IncompletePrefixes = %+v, want single document_timeout for slow.pdf", tRes.IncompletePrefixes)
	}
	if st := timeoutSvc.Stats(); st.Active != 0 || st.Queued != 0 || st.Waiting != 0 {
		t.Fatalf("timeoutSvc not idle after document timeout: %+v", st)
	}
}

type testPendingDeadlineContext struct {
	context.Context
	at time.Time
}

func (c testPendingDeadlineContext) Deadline() (time.Time, bool) { return c.at, true }

type slowAfterCountStartReadAtCloser struct {
	*os.File
	stall *atomic.Bool
	delay time.Duration
}

func (s *slowAfterCountStartReadAtCloser) ReadAt(p []byte, off int64) (int, error) {
	// Stall guest PDF reads only after the runtime count operation has actually started.
	if s.stall != nil && s.stall.Load() {
		time.Sleep(s.delay)
	}
	return s.File.ReadAt(p, off)
}

func buildScannerPathHeavyPDF(pages, opsPerPage int) []byte {
	var content bytes.Buffer
	for i := range opsPerPage {
		fmt.Fprintf(&content, "%d %d m %d %d l S\n", i%600, i%700, (i*7)%600, (i*13)%700)
	}
	var out bytes.Buffer
	var offsets []int
	obj := func(body string) {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n%s\nendobj\n", len(offsets), body)
	}
	out.WriteString("%PDF-1.4\n")
	obj("<< /Type /Catalog /Pages 2 0 R >>")
	var kids strings.Builder
	for i := range pages {
		fmt.Fprintf(&kids, "%d 0 R ", 4+i)
	}
	obj(fmt.Sprintf("<< /Type /Pages /Count %d /MediaBox [0 0 612 792] /Kids [%s] >>", pages, kids.String()))
	offsets = append(offsets, out.Len())
	fmt.Fprintf(&out, "3 0 obj\n<< /Length %d >>\nstream\n", content.Len())
	out.Write(content.Bytes())
	out.WriteString("\nendstream\nendobj\n")
	for range pages {
		obj("<< /Type /Page /Parent 2 0 R /Contents 3 0 R >>")
	}
	xref := out.Len()
	fmt.Fprintf(&out, "xref\n0 %d\n0000000000 65535 f \n", len(offsets)+1)
	for _, off := range offsets {
		fmt.Fprintf(&out, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&out, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets)+1, xref)
	return out.Bytes()
}
