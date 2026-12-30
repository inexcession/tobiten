package scanner

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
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
