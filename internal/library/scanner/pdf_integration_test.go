package scanner

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestPDFScan_PersistEditRenameAndRetrySafety(t *testing.T) {
	db := testdb.NewMigrated(t)
	tx := postgres.NewTransactor(db.Pool)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	svc := startTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	if err := svc.Runtime().Warm(ctx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	formats := testPDFRegistry(t, svc)

	root := t.TempDir()
	pdfV1 := buildScannerSyntheticPDF(2, "v1")
	pdfV2 := buildScannerSyntheticPDF(4, "v2-edited")
	origPath := filepath.Join(root, "Series Vol 01.pdf")
	if err := os.WriteFile(origPath, pdfV1, 0o600); err != nil {
		t.Fatal(err)
	}

	rootID, err := domain.NewRootPathIdentity([]byte(root))
	if err != nil {
		t.Fatal(err)
	}
	var libID string
	err = tx.WithTx(ctx, func(tCtx storage.Tx) error {
		lib := domain.Library{Name: "PDFs", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
		if err := tCtx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		libID = lib.ID
		lr := domain.LibraryRoot{LibraryID: lib.ID, Path: rootID, State: domain.LibraryRootStateOnline}
		return tCtx.Libraries().CreateLibraryRoot(ctx, &lr)
	})
	if err != nil {
		t.Fatalf("seed library: %v", err)
	}

	sc, err := NewScanner(tx, Options{PDFService: svc})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}

	// 1. Initial scan indexes PDF with real page count and non-ZIP partial fingerprint.
	res1, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil {
		t.Fatalf("initial ScanLibrary: %v", err)
	}
	if !res1.Complete || res1.IndexedCount != 1 {
		t.Fatalf("initial scan = %+v, want complete with 1 indexed", res1)
	}
	wantFP1, err := PartialFingerprint(bytes.NewReader(pdfV1), int64(len(pdfV1)))
	if err != nil {
		t.Fatal(err)
	}
	assets := mustListLibraryAssets(ctx, t, tx, libID)
	if len(assets) != 1 {
		t.Fatalf("assets = %d, want 1", len(assets))
	}
	a1 := assets[0]
	if a1.Format != domain.MediaFormatPDF || a1.PageCount != 2 || a1.MissingSince != nil || a1.RetiredAt != nil {
		t.Fatalf("initial asset = %+v", a1)
	}
	if cur := currentAssetDigest(a1); cur != wantFP1 {
		t.Fatalf("initial digest = %q, want %q", cur, wantFP1)
	}

	// 2. Rename preserves asset and volume IDs via non-ZIP fingerprint.
	renamedPath := filepath.Join(root, "Series Vol 01 Renamed.pdf")
	if err := os.Rename(origPath, renamedPath); err != nil {
		t.Fatal(err)
	}
	res2, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil {
		t.Fatalf("rename ScanLibrary: %v", err)
	}
	if !res2.Complete || res2.MovedCount != 1 || res2.MissingCount != 0 {
		t.Fatalf("rename scan = %+v, want 1 moved, 0 missing", res2)
	}
	assets = mustListLibraryAssets(ctx, t, tx, libID)
	if len(assets) != 1 || assets[0].ID != a1.ID || assets[0].VolumeID != a1.VolumeID || assets[0].PageCount != 2 {
		t.Fatalf("after rename asset = %+v, want same ID=%s VolumeID=%s", assets, a1.ID, a1.VolumeID)
	}

	// 3. Edit replaces content -> updates page count and records new digest while keeping IDs.
	newTime := time.Now().Add(2 * time.Second)
	if err := os.WriteFile(renamedPath, pdfV2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(renamedPath, newTime, newTime); err != nil {
		t.Fatal(err)
	}
	wantFP2, err := PartialFingerprint(bytes.NewReader(pdfV2), int64(len(pdfV2)))
	if err != nil {
		t.Fatal(err)
	}
	res3, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil {
		t.Fatalf("edit ScanLibrary: %v", err)
	}
	if !res3.Complete || res3.ModifiedCount != 1 {
		t.Fatalf("edit scan = %+v, want 1 modified", res3)
	}
	assets = mustListLibraryAssets(ctx, t, tx, libID)
	if len(assets) != 1 || assets[0].ID != a1.ID || assets[0].PageCount != 4 || currentAssetDigest(assets[0]) != wantFP2 {
		t.Fatalf("after edit asset = %+v, want PageCount=4 digest=%s", assets, wantFP2)
	}

	// 4. Stopped PDF service during rescan after edit aborts without marking existing PDF missing or corrupt.
	pdfV3 := buildScannerSyntheticPDF(5, "v3-retry")
	newTime3 := newTime.Add(2 * time.Second)
	if err := os.WriteFile(renamedPath, pdfV3, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(renamedPath, newTime3, newTime3); err != nil {
		t.Fatal(err)
	}
	stoppedSvc, err := pdf.NewService(pdf.ServiceOptions{Pool: pdf.PoolOptions{Workers: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := stoppedSvc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	_ = stoppedSvc.Stop()
	retryRes, retryErr := sc.ScanLibrary(ctx, libID, ScanOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, stoppedSvc),
		PDFService: stoppedSvc,
	})
	if retryRes.Complete || retryRes.ApplyRemovals || !errors.Is(retryErr, pdf.ErrShutdown) {
		t.Fatalf("stopped retry scan = (complete=%v, applyRemovals=%v, err=%v), want incomplete + ErrShutdown",
			retryRes.Complete, retryRes.ApplyRemovals, retryErr)
	}
	assets = mustListLibraryAssets(ctx, t, tx, libID)
	if len(assets) != 1 || assets[0].MissingSince != nil || assets[0].PageCount != 4 {
		t.Fatalf("after stopped retry scan asset mutated: %+v", assets)
	}

	// 5. Healthy retry succeeds and persists the updated 5-page PDF.
	res5, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil {
		t.Fatalf("healthy retry ScanLibrary: %v", err)
	}
	if !res5.Complete || res5.ModifiedCount != 1 {
		t.Fatalf("healthy retry scan = %+v, want complete + 1 modified", res5)
	}
	assets = mustListLibraryAssets(ctx, t, tx, libID)
	if len(assets) != 1 || assets[0].PageCount != 5 || assets[0].MissingSince != nil {
		t.Fatalf("after healthy retry asset = %+v, want PageCount=5", assets)
	}
}

func mustListLibraryAssets(ctx context.Context, t *testing.T, tx storage.Transactor, libID string) []domain.MediaAsset {
	t.Helper()
	var assets []domain.MediaAsset
	if err := tx.WithTx(ctx, func(tCtx storage.Tx) error {
		var err error
		assets, err = tCtx.CatalogueWrites().ListAssetsByLibrary(ctx, libID)
		return err
	}); err != nil {
		t.Fatalf("ListAssetsByLibrary: %v", err)
	}
	return assets
}

func currentAssetDigest(a domain.MediaAsset) string {
	for _, d := range a.Digests {
		if d.IsCurrent && d.Kind == domain.DigestKindXXH364Partial {
			return d.Value
		}
	}
	return ""
}

func TestPDFScan_DocumentTimeoutPartialProtectsMovedSiblingsAndRecovers(t *testing.T) {
	db := testdb.NewMigrated(t)
	tx := postgres.NewTransactor(db.Pool)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	// Warm one PDF runtime cache and share it across the healthy and short-deadline services.
	healthySvc := startTestPDFService(t, pdf.ServiceOptions{
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	if err := healthySvc.Runtime().Warm(ctx); err != nil {
		t.Fatalf("Warm: %v", err)
	}
	formats := testPDFRegistry(t, healthySvc)

	base := t.TempDir()
	rootA := filepath.Join(base, "rootA")
	rootB := filepath.Join(base, "rootB")
	if err := os.MkdirAll(rootA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(rootB, 0o755); err != nil {
		t.Fatal(err)
	}

	slowPDFV1 := buildScannerSyntheticPDF(2, "slow-v1")
	slowPDFV2 := buildScannerSyntheticPDF(3, "slow-v2-current")
	slowPDFV3 := buildScannerSyntheticPDF(4, "slow-v3-timeout")
	movedPDF := buildScannerSyntheticPDF(3, "moved-across-roots")
	healthyCBZ := mustBuildCBZBytes(t, map[string]string{"01.png": "healthy"})
	anchorCBZ := mustBuildCBZBytes(t, map[string]string{"01.png": "anchor-root-a"})
	sourceCBZ := mustBuildCBZBytes(t, map[string]string{"01.png": "source-competing"})
	targetCBZ := mustBuildCBZBytes(t, map[string]string{"01.png": "target-original"})
	newCBZ := mustBuildCBZBytes(t, map[string]string{"01.png": "brand-new"})

	slowPath := filepath.Join(rootA, "slow.pdf")
	movedSrc := filepath.Join(rootB, "moved.pdf")
	movedDst := filepath.Join(rootA, "moved-dest.pdf")
	sourcePath := filepath.Join(rootA, "source.cbz")
	targetPath := filepath.Join(rootB, "target.cbz")
	if err := os.WriteFile(slowPath, slowPDFV1, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootA, "anchor.cbz"), anchorCBZ, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sourcePath, sourceCBZ, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(movedSrc, movedPDF, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, targetCBZ, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootB, "healthy.cbz"), healthyCBZ, 0o600); err != nil {
		t.Fatal(err)
	}

	rAID, err := domain.NewRootPathIdentity([]byte(rootA))
	if err != nil {
		t.Fatal(err)
	}
	rBID, err := domain.NewRootPathIdentity([]byte(rootB))
	if err != nil {
		t.Fatal(err)
	}
	var libID string
	if err := tx.WithTx(ctx, func(tCtx storage.Tx) error {
		lib := domain.Library{Name: "DocTimeout Siblings", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
		if err := tCtx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		libID = lib.ID
		lrA := domain.LibraryRoot{LibraryID: lib.ID, Path: rAID, State: domain.LibraryRootStateOnline}
		lrB := domain.LibraryRoot{LibraryID: lib.ID, Path: rBID, State: domain.LibraryRootStateOnline}
		if err := tCtx.Libraries().CreateLibraryRoot(ctx, &lrA); err != nil {
			return err
		}
		return tCtx.Libraries().CreateLibraryRoot(ctx, &lrB)
	}); err != nil {
		t.Fatalf("seed library: %v", err)
	}

	sc, err := NewScanner(tx, Options{PDFService: healthySvc})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}

	// 1. Initial healthy scan indexes slow.pdf (v1), anchor.cbz, source.cbz, moved.pdf, target.cbz, healthy.cbz.
	initRes, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil || !initRes.Complete || initRes.IndexedCount != 6 {
		t.Fatalf("initial scan = (%+v, %v), want complete with 6 indexed", initRes, err)
	}
	// Edit slow.pdf v1 -> v2 so slow.pdf carries both current (v2) and historical (v1) digests.
	if err := os.WriteFile(slowPath, slowPDFV2, 0o600); err != nil {
		t.Fatal(err)
	}
	v2Time := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(slowPath, v2Time, v2Time); err != nil {
		t.Fatal(err)
	}
	modRes, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil || !modRes.Complete || modRes.ModifiedCount != 1 {
		t.Fatalf("slow v2 modify scan = (%+v, %v), want complete with 1 modified", modRes, err)
	}

	before := mustListLibraryAssets(ctx, t, tx, libID)
	byRel := make(map[string]domain.MediaAsset, len(before))
	for _, a := range before {
		byRel[string(a.RelPathBytes)] = a
	}
	origSlow := byRel["slow.pdf"]
	origMoved := byRel["moved.pdf"]
	origSource := byRel["source.cbz"]
	origTarget := byRel["target.cbz"]
	if origSlow.ID == "" || origMoved.ID == "" || origSource.ID == "" || origTarget.ID == "" {
		t.Fatalf("missing seeded assets: %+v", byRel)
	}
	if len(origSlow.Digests) < 2 {
		t.Fatalf("expected slow.pdf to carry both current and historical digests, got %+v", origSlow.Digests)
	}

	// 2. Edit slow.pdf to v3 (will time out), drop copies of its current (v2) and historical (v1)
	// digests in rootB, remove source.cbz from rootA and overwrite occupied target.cbz in rootB
	// with source.cbz bytes, move moved.pdf rootB -> rootA, and add independent brand-new.cbz in rootB.
	if err := os.WriteFile(slowPath, slowPDFV3, 0o600); err != nil {
		t.Fatal(err)
	}
	v3Time := v2Time.Add(2 * time.Second)
	if err := os.Chtimes(slowPath, v3Time, v3Time); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootB, "slow-current-copy.pdf"), slowPDFV2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootB, "slow-history-copy.pdf"), slowPDFV1, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(sourcePath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, sourceCBZ, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(targetPath, v3Time, v3Time); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(movedSrc, movedDst); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootB, "brand-new.cbz"), newCBZ, 0o600); err != nil {
		t.Fatal(err)
	}

	// Construct a Scanner whose slow.pdf ReadAt stalls past a short JobTimeout,
	// exercising durable SCAN job completion (partial SUCCEEDED) via real jobs.Runner.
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
	if err := timeoutSvc.Runtime().Warm(ctx); err != nil {
		t.Fatalf("timeoutSvc Warm: %v", err)
	}
	timeoutSc, err := NewScanner(tx, Options{
		PDFService: timeoutSvc,
		Open: func(_ context.Context, rawPath []byte) (ReadAtCloser, error) {
			f, openErr := os.Open(string(rawPath))
			if openErr != nil {
				return nil, openErr
			}
			if filepath.Base(string(rawPath)) == "slow.pdf" {
				return &slowAfterCountStartReadAtCloser{File: f, stall: &countStarted, delay: 1800 * time.Millisecond}, nil
			}
			return f, nil
		},
	})
	if err != nil {
		t.Fatalf("NewScanner timeout: %v", err)
	}
	timeoutMod, err := NewModule(timeoutSc, ModuleOptions{
		Workers:    1,
		Formats:    testPDFRegistry(t, timeoutSvc),
		PDFService: timeoutSvc,
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	jobRepo := postgres.NewJobRepository(db.Pool)
	jobSvc := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	runner := jobs.NewRunner(jobRepo, jobs.RunnerOptions{})
	if err := timeoutMod.RegisterJobs(runner); err != nil {
		t.Fatalf("RegisterJobs: %v", err)
	}
	if _, err := runner.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	jobID, err := TriggerScan(ctx, jobSvc, libID, TriggerScanOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("TriggerScan: %v", err)
	}
	if claimed, err := runner.ClaimAndRunNext(ctx, domain.JobKindScan); err != nil || !claimed {
		t.Fatalf("ClaimAndRunNext = (%v, %v), want (true, nil)", claimed, err)
	}
	finalJob, err := jobRepo.GetJobByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if finalJob == nil || finalJob.State != domain.JobStateSucceeded || finalJob.Attempts != 1 {
		t.Fatalf("partial SCAN job = %+v, want SUCCEEDED in 1 attempt (no permanent retry loop)", finalJob)
	}

	// Verify persisted state after partial scan:
	// - brand-new.cbz in healthy sibling rootB IS indexed
	// - slow.pdf retains original identity/current+historical digests/v2 page count and is active
	// - slow-current-copy.pdf and slow-history-copy.pdf are NOT duplicated as new assets
	// - source.cbz is NOT missing/retired/moved and occupied target.cbz is NOT modified
	// - moved.pdf in rootB is NOT missing, NOT retired, NOT moved, and moved-dest.pdf is NOT duplicated
	midAssets := mustListLibraryAssets(ctx, t, tx, libID)
	if len(midAssets) != 7 {
		t.Fatalf("assets after partial scan = %d (%+v), want 7 (6 original + brand-new.cbz)", len(midAssets), midAssets)
	}
	midByRel := make(map[string]domain.MediaAsset, len(midAssets))
	for _, a := range midAssets {
		midByRel[string(a.RelPathBytes)] = a
	}
	if _, ok := midByRel["brand-new.cbz"]; !ok {
		t.Fatal("healthy sibling brand-new.cbz was not indexed during partial scan")
	}
	for _, deferred := range []string{"moved-dest.pdf", "slow-current-copy.pdf", "slow-history-copy.pdf"} {
		if _, ok := midByRel[deferred]; ok {
			t.Fatalf("unresolved/protected candidate %q was duplicated as a new asset", deferred)
		}
	}
	if s := midByRel["slow.pdf"]; s.ID != origSlow.ID || s.PageCount != 3 || s.MissingSince != nil || currentAssetDigest(s) != currentAssetDigest(origSlow) || len(s.Digests) != len(origSlow.Digests) {
		t.Fatalf("slow.pdf mutated during timeout scan: %+v", s)
	}
	if m := midByRel["moved.pdf"]; m.ID != origMoved.ID || m.MissingSince != nil || m.RetiredAt != nil {
		t.Fatalf("unconfirmed moved.pdf mutated during timeout scan: %+v", m)
	}
	if src := midByRel["source.cbz"]; src.ID != origSource.ID || src.MissingSince != nil || src.RetiredAt != nil {
		t.Fatalf("unconfirmed source.cbz mutated during timeout scan: %+v", src)
	}
	if tgt := midByRel["target.cbz"]; tgt.ID != origTarget.ID || tgt.MissingSince != nil || currentAssetDigest(tgt) != currentAssetDigest(origTarget) {
		t.Fatalf("ambiguous occupied target.cbz was modified during timeout scan: %+v", tgt)
	}

	// 3. Healthy recovery scan completes, follows normal move matching for slow.pdf (v2 -> slow-current-copy.pdf)
	// and moved.pdf (-> moved-dest.pdf), indexes vacated slow.pdf (v3) and slow-history-copy.pdf (v1),
	// and resolves target.cbz/source.cbz normally.
	recRes, err := sc.ScanLibrary(ctx, libID, ScanOptions{Workers: 1, Formats: formats})
	if err != nil || !recRes.Complete || !recRes.ApplyRemovals || recRes.MovedCount != 2 || recRes.ModifiedCount != 1 || recRes.MissingCount != 1 || recRes.IndexedCount != 2 {
		t.Fatalf("recovery scan = (%+v, %v), want complete + applyRemovals + 2 moved + 1 modified + 1 missing + 2 indexed", recRes, err)
	}
	afterAssets := mustListLibraryAssets(ctx, t, tx, libID)
	if len(afterAssets) != 9 {
		t.Fatalf("assets after recovery = %d, want 9", len(afterAssets))
	}
	afterByRel := make(map[string]domain.MediaAsset, len(afterAssets))
	for _, a := range afterAssets {
		afterByRel[string(a.RelPathBytes)] = a
	}
	if sc := afterByRel["slow-current-copy.pdf"]; sc.ID != origSlow.ID || sc.VolumeID != origSlow.VolumeID || sc.PageCount != 3 || sc.MissingSince != nil {
		t.Fatalf("slow-current-copy.pdf after recovery = %+v, want ID=%s VolumeID=%s PageCount=3 active", sc, origSlow.ID, origSlow.VolumeID)
	}
	if s := afterByRel["slow.pdf"]; s.ID == origSlow.ID || s.PageCount != 4 || s.MissingSince != nil {
		t.Fatalf("vacated slow.pdf (v3) after recovery = %+v, want new asset PageCount=4 active", s)
	}
	if m := afterByRel["moved-dest.pdf"]; m.ID != origMoved.ID || m.VolumeID != origMoved.VolumeID || m.MissingSince != nil {
		t.Fatalf("moved-dest.pdf after recovery = %+v, want ID=%s VolumeID=%s active", m, origMoved.ID, origMoved.VolumeID)
	}
	if _, ok := afterByRel["slow-history-copy.pdf"]; !ok {
		t.Fatal("expected slow-history-copy.pdf indexed on healthy recovery")
	}
	if src := afterByRel["source.cbz"]; src.ID != origSource.ID || src.MissingSince == nil {
		t.Fatalf("expected source.cbz marked missing on healthy recovery, got %+v", src)
	}
	if tgt := afterByRel["target.cbz"]; tgt.ID != origTarget.ID || currentAssetDigest(tgt) != currentAssetDigest(origSource) {
		t.Fatalf("expected target.cbz modified to source digest on healthy recovery, got %+v", tgt)
	}
}
