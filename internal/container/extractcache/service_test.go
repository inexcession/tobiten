package extractcache

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
)

type memHandle struct {
	*bytes.Reader
	closed bool
}

func (m *memHandle) Close() error {
	m.closed = true
	return nil
}

func TestService_ZeroBudgetAndConfigIsolation(t *testing.T) {
	cfg, err := config.Load(nil, config.WithEnviron([]string{
		"TOBITEN_CACHE_DIR=" + t.TempDir(),
		"TOBITEN_EXTRACT_CACHE_MAX_MB=0",
		"TOBITEN_EXTRACT_WORKERS=3",
		"TOBITEN_EXTRACT_WAIT_TIMEOUT=7s",
		"TOBITEN_THUMB_CACHE_MAX_MB=999",
		"TOBITEN_THUMBNAIL_WAIT_TIMEOUT=11s",
	}), config.WithoutEnvFile())
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	opts, err := OptionsFromConfig(cfg)
	if err != nil {
		t.Fatalf("OptionsFromConfig: %v", err)
	}
	if opts.MaxBytes != 0 {
		t.Fatalf("MaxBytes = %d, want 0", opts.MaxBytes)
	}
	if opts.Workers != 3 || opts.WaitTimeout != 7*1e9 {
		t.Fatalf("unexpected opts: %+v", opts)
	}
	if opts.RootDir != filepath.Join(cfg.CacheDir, "extract") {
		t.Fatalf("RootDir = %q, want %q", opts.RootDir, filepath.Join(cfg.CacheDir, "extract"))
	}

	svc, err := NewServiceFromConfig(cfg)
	if err != nil {
		t.Fatalf("NewServiceFromConfig: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	rev, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("x")), 1)
	if _, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev}); !errors.Is(err, ErrExtractionLimit) {
		t.Fatalf("zero budget Acquire err = %v, want ErrExtractionLimit", err)
	}
}

func TestService_StaleSourceBeforeHitAndBeforePublish(t *testing.T) {
	svc, err := NewService(Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: 1 << 20,
		Workers:  2,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srcBytes := []byte("fake-archive-source")
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(srcBytes), int64(len(srcBytes)))
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	fakeVisitor := func(_ context.Context, _ io.ReaderAt, _, _ int64, visit container.MemberVisitor) error {
		return visit(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}

	// Stale source during publish must fail and publish nothing.
	stale := false
	_, err = svc.Acquire(t.Context(), AcquireRequest{
		Revision: rev,
		Visit:    fakeVisitor,
		OpenSource: func(context.Context) (SourceHandle, int64, error) {
			return &memHandle{Reader: bytes.NewReader(srcBytes)}, int64(len(srcBytes)), nil
		},
		ValidateSource: func(context.Context, Revision, SourceHandle, int64) error {
			if stale {
				return ErrStaleSource
			}
			stale = true
			return ErrStaleSource
		},
	})
	if !errors.Is(err, ErrStaleSource) {
		t.Fatalf("stale publish err = %v, want ErrStaleSource", err)
	}
	key, _ := rev.Key()
	if _, err := svc.Store().Open(t.Context(), key); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("stale publish left entry on disk: %v", err)
	}

	// Populate cleanly.
	lease, err := svc.Acquire(t.Context(), AcquireRequest{
		Revision: rev,
		Visit:    fakeVisitor,
		OpenSource: func(context.Context) (SourceHandle, int64, error) {
			return &memHandle{Reader: bytes.NewReader(srcBytes)}, int64(len(srcBytes)), nil
		},
	})
	if err != nil {
		t.Fatalf("clean Acquire: %v", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("lease.Close: %v", err)
	}

	// Warm hit with stale validator must reject instead of serving stale data.
	_, err = svc.Acquire(t.Context(), AcquireRequest{
		Revision: rev,
		ValidateSource: func(context.Context, Revision, SourceHandle, int64) error {
			return os.ErrNotExist
		},
	})
	if !errors.Is(err, ErrStaleSource) {
		t.Fatalf("stale warm hit err = %v, want ErrStaleSource", err)
	}
}

func TestReviewCoalescedStaleWaiter(t *testing.T) {
	svc, err := NewService(Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: 1 << 20,
		Workers:  2,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srcBytes := []byte("coalesced-source")
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(srcBytes), int64(len(srcBytes)))
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	key, _ := rev.Key()

	entered := make(chan struct{})
	release := make(chan struct{})
	visit := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		close(entered)
		<-release
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}
	opener := newMemOpener(srcBytes)

	type acqResult struct {
		lease *Lease
		err   error
	}
	res1Ch := make(chan acqResult, 1)
	res2Ch := make(chan acqResult, 1)

	go func() {
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit})
		res1Ch <- acqResult{lease: l, err: err}
	}()
	<-entered

	go func() {
		l, err := svc.Acquire(t.Context(), AcquireRequest{
			Revision:   rev,
			OpenSource: opener,
			Visit:      visit,
			ValidateSource: func(context.Context, Revision, SourceHandle, int64) error {
				return ErrStaleSource
			},
		})
		res2Ch <- acqResult{lease: l, err: err}
	}()

	waitForWaiters(t, svc.Pool(), key, 2)
	close(release)

	r1 := <-res1Ch
	r2 := <-res2Ch
	if r1.err != nil || r1.lease == nil {
		t.Fatalf("valid caller failed: lease=%v err=%v", r1.lease, r1.err)
	}
	if !errors.Is(r2.err, ErrStaleSource) || r2.lease != nil {
		if r2.lease != nil {
			_ = r2.lease.Close()
		}
		t.Fatalf("stale coalesced caller = (lease=%v, err=%v), want (nil, ErrStaleSource)", r2.lease, r2.err)
	}
	// Only the valid caller should hold a pin.
	if u := svc.Budget().Usage(); u.PinnedCount != 1 {
		t.Fatalf("PinnedCount = %d, want 1", u.PinnedCount)
	}
	_ = r1.lease.Close()
	if u := svc.Budget().Usage(); u.PinnedCount != 0 {
		t.Fatalf("PinnedCount after close = %d, want 0", u.PinnedCount)
	}
}

func TestReviewParentSyncFailureAccountingAndRetry(t *testing.T) {
	svc, err := NewService(Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: 1 << 20,
		Workers:  2,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srcBytes := []byte("parent-sync-source")
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(srcBytes), int64(len(srcBytes)))
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	key, _ := rev.Key()
	parentRel := generationParentRel(key)
	injected := errors.New("injected parent sync failure")

	origSyncDir := svc.Store().ops.syncDir
	failParent := true
	svc.Store().ops.syncDir = func(root *os.Root, name string) error {
		if failParent && name == parentRel {
			return injected
		}
		return origSyncDir(root, name)
	}

	visit := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}
	opener := newMemOpener(srcBytes)

	if _, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit}); !errors.Is(err, injected) {
		t.Fatalf("Acquire err = %v, want injected parent sync error", err)
	}
	genInfo, err := svc.Store().Open(t.Context(), key)
	if err != nil {
		t.Fatalf("expected complete generation after rename+sync failure, got %v", err)
	}
	if u := svc.Budget().Usage(); u.CommittedBytes != genInfo.DiskBytes || u.ReservedBytes != 0 || u.PinnedCount != 0 {
		t.Fatalf("budget diverged after parent sync failure: usage=%+v diskBytes=%d", u, genInfo.DiskBytes)
	}

	// While parent sync still fails, retry must still fail without serving success.
	if _, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit}); !errors.Is(err, injected) {
		t.Fatalf("retry while sync still fails err = %v, want injected error", err)
	}

	// Once normal fs ops return, retry succeeds cleanly without double accounting.
	failParent = false
	lease, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit})
	if err != nil {
		t.Fatalf("retry after sync recovery failed: %v", err)
	}
	rc, err := lease.Open(0)
	if err != nil {
		t.Fatalf("lease.Open(0): %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	_ = lease.Close()
	if err != nil || string(got) != "hello" {
		t.Fatalf("read = (%q, %v), want (\"hello\", nil)", got, err)
	}
	if u := svc.Budget().Usage(); u.CommittedBytes != genInfo.DiskBytes || u.EntryCount != 1 || u.ReservedBytes != 0 {
		t.Fatalf("unexpected usage after retry: %+v", u)
	}
}

func TestReviewAbortDeletionFailureRetainsAccounting(t *testing.T) {
	const maxBytes = 8
	svc, err := NewService(Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: maxBytes,
		Workers:  1,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	src1 := []byte("abort-fail-1")
	rev1, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src1), int64(len(src1)))
	visitErr := errors.New("visitor aborted")
	rmErr := errors.New("injected removeAll failure")

	origRemoveAll := svc.Store().ops.removeAll
	failRemove := true
	svc.Store().ops.removeAll = func(root *os.Root, name string) error {
		if failRemove {
			return rmErr
		}
		return origRemoveAll(root, name)
	}

	_, err = svc.Acquire(t.Context(), AcquireRequest{
		Revision:   rev1,
		OpenSource: newMemOpener(src1),
		Visit: func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
			if verr := v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello"))); verr != nil {
				return verr
			}
			return visitErr
		},
	})
	if !errors.Is(err, visitErr) || !errors.Is(err, rmErr) {
		t.Fatalf("Acquire err = %v, want both visitor and removeAll errors", err)
	}
	if u := svc.Budget().Usage(); u.ReservedBytes != 5 {
		t.Fatalf("orphan reserved bytes = %d, want 5", u.ReservedBytes)
	}

	// Another distinct generation needing 4 bytes (5 orphan + 4 > 8) must be rejected with ErrCapacity.
	src2 := []byte("abort-fail-2")
	rev2, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src2), int64(len(src2)))
	_, err = svc.Acquire(t.Context(), AcquireRequest{
		Revision:   rev2,
		OpenSource: newMemOpener(src2),
		Visit: func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
			return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 4}, bytes.NewReader([]byte("1234")))
		},
	})
	if !errors.Is(err, ErrCapacity) {
		t.Fatalf("distinct generation under orphan pressure err = %v, want ErrCapacity", err)
	}

	// Once RemoveAll recovers, reclaiming frees the orphan bytes and lets subsequent work proceed.
	failRemove = false
	svc.reclaimOrphans()
	if u := svc.Budget().Usage(); u.ReservedBytes != 0 {
		t.Fatalf("reserved bytes after orphan cleanup = %d, want 0", u.ReservedBytes)
	}
}

func TestReviewCorruptHitRetry(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	svc, err := NewService(Options{
		RootDir:  rootDir,
		MaxBytes: 1 << 20,
		Workers:  2,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srcBytes := []byte("corrupt-retry-source")
	rev, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(srcBytes), int64(len(srcBytes)))
	key, _ := rev.Key()
	visit := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}
	opener := newMemOpener(srcBytes)

	lease1, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit})
	if err != nil {
		t.Fatalf("initial Acquire: %v", err)
	}
	openStream, err := lease1.Open(0)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	_ = lease1.Close()

	// Overwrite cached member with same-length corrupt payload.
	s1, s2 := key.Shards()
	memberPath := filepath.Join(rootDir, s1, s2, string(key), membersDirName, "0")
	if err := os.WriteFile(memberPath, []byte("xxxxx"), 0o600); err != nil {
		t.Fatalf("corrupt member: %v", err)
	}

	// While an open reader stream still holds a pin, repair must return retryable ErrCapacity.
	if _, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("corrupt hit while pinned err = %v, want ErrCapacity", err)
	}
	_ = openStream.Close()

	// Once unpinned, same-key Acquire repairs cleanly without restart.
	lease2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: opener, Visit: visit})
	if err != nil {
		t.Fatalf("corrupt hit retry after unpin: %v", err)
	}
	rc, err := lease2.Open(0)
	if err != nil {
		t.Fatalf("repaired Open(0): %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	_ = lease2.Close()
	if err != nil || string(got) != "hello" {
		t.Fatalf("repaired read = (%q, %v), want (\"hello\", nil)", got, err)
	}
	if u := svc.Budget().Usage(); u.EntryCount != 1 || u.PinnedCount != 0 || u.ReservedBytes != 0 {
		t.Fatalf("unexpected usage after repair: %+v", u)
	}
}

func TestReviewStoppedServiceRejectsWarmAcquire(t *testing.T) {
	svc, err := NewService(Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: 1 << 20,
		Workers:  2,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Store().Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srcBytes := []byte("stopped-warm-source")
	rev, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(srcBytes), int64(len(srcBytes)))
	visit := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}
	lease, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(srcBytes), Visit: visit})
	if err != nil {
		t.Fatalf("warm seed Acquire: %v", err)
	}
	// Keep an open member stream across Stop and confirm it still reads and closes cleanly.
	stream, err := lease.Open(0)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	_ = lease.Close()

	svc.Stop()

	if _, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev}); !errors.Is(err, ErrShutdown) {
		t.Fatalf("warm Acquire after Stop err = %v, want ErrShutdown", err)
	}
	got, err := io.ReadAll(stream)
	closeErr := stream.Close()
	if err != nil || closeErr != nil || string(got) != "hello" {
		t.Fatalf("existing stream after Stop read=(%q, %v) close=%v", got, err, closeErr)
	}
}

func TestReviewUnaccountedStageAfterFailedStartupCleanup(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")

	// Leave an abandoned 700-byte private stage on disk before restart.
	seedStore, err := OpenStore(rootDir)
	if err != nil {
		t.Fatalf("OpenStore seed: %v", err)
	}
	stageSrc := bytes.Repeat([]byte("s"), 64)
	stageRev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(stageSrc), int64(len(stageSrc)))
	if err != nil {
		t.Fatalf("ComputeRevision stage: %v", err)
	}
	stage, err := seedStore.BeginStage(t.Context(), stageRev)
	if err != nil {
		t.Fatalf("BeginStage: %v", err)
	}
	if _, err := stage.WriteMember(
		t.Context(),
		container.Entry{Index: 0, NameBytes: []byte("page.png"), Size: 700},
		bytes.NewReader(bytes.Repeat([]byte("p"), 700)),
		nil,
	); err != nil {
		t.Fatalf("WriteMember stage: %v", err)
	}
	if err := seedStore.Close(); err != nil {
		t.Fatalf("Close seed store: %v", err)
	}

	const maxBytes = 1024
	svc, err := NewService(Options{
		RootDir:  rootDir,
		MaxBytes: maxBytes,
		Workers:  1,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()

	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	newSrc := bytes.Repeat([]byte("n"), 64)
	newRev, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(newSrc), int64(len(newSrc)))
	newKey, _ := newRev.Key()
	newVisit := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(
			container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 500},
			bytes.NewReader(bytes.Repeat([]byte("q"), 500)),
		)
	}

	// Non-empty un-reconciled cache must block cold extraction before Reconcile runs.
	if _, err := svc.Acquire(t.Context(), AcquireRequest{
		Revision:   newRev,
		OpenSource: newMemOpener(newSrc),
		Visit:      newVisit,
	}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("Acquire before Reconcile on non-empty root err = %v, want ErrCapacity", err)
	}

	// Inject RemoveAll failure only for the abandoned stage directory.
	rmErr := errors.New("injected stage cleanup failure")
	origRemoveAll := svc.Store().ops.removeAll
	svc.Store().ops.removeAll = func(root *os.Root, name string) error {
		if name == stage.stageRel {
			return rmErr
		}
		return origRemoveAll(root, name)
	}

	if _, err := svc.Reconcile(t.Context()); !errors.Is(err, rmErr) {
		t.Fatalf("Reconcile with failing stage cleanup err = %v, want injected error", err)
	}
	// Cold extraction MUST remain blocked while abandoned stage bytes are unaccounted.
	if _, err := svc.Acquire(t.Context(), AcquireRequest{
		Revision:   newRev,
		OpenSource: newMemOpener(newSrc),
		Visit:      newVisit,
	}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("Acquire after failed stage cleanup err = %v, want ErrCapacity", err)
	}
	if _, err := svc.Store().Open(t.Context(), newKey); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("new generation should not have been published, Open err = %v", err)
	}

	// Restore RemoveAll and retry Reconcile: stage is cleaned and extraction proceeds within budget.
	svc.Store().ops.removeAll = origRemoveAll
	rec, err := svc.Reconcile(t.Context())
	if err != nil {
		t.Fatalf("retry Reconcile: %v", err)
	}
	if rec.RemovedStages != 1 {
		t.Fatalf("RemovedStages = %d, want 1", rec.RemovedStages)
	}
	lease, err := svc.Acquire(t.Context(), AcquireRequest{
		Revision:   newRev,
		OpenSource: newMemOpener(newSrc),
		Visit:      newVisit,
	})
	if err != nil {
		t.Fatalf("Acquire after successful Reconcile: %v", err)
	}
	_ = lease.Close()

	genInfo, err := svc.Store().Open(t.Context(), newKey)
	if err != nil {
		t.Fatalf("Store.Open new gen: %v", err)
	}
	if genInfo.DiskBytes > maxBytes {
		t.Fatalf("published generation %d exceeds cap %d", genInfo.DiskBytes, maxBytes)
	}
	if u := svc.Budget().Usage(); u.CommittedBytes != genInfo.DiskBytes || u.ReservedBytes != 0 || u.EntryCount != 1 {
		t.Fatalf("unexpected usage after recovery: %+v (disk=%d)", u, genInfo.DiskBytes)
	}
}

func TestReviewStartupReconcileCancelledBlocksAdmission(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	src1 := []byte("cancel-reconcile-seed")
	rev1, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src1), int64(len(src1)))
	key1, _ := rev1.Key()
	visit1 := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}

	svc1, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1})
	if err != nil {
		t.Fatalf("NewService 1: %v", err)
	}
	if err := svc1.Start(t.Context()); err != nil {
		t.Fatalf("Start 1: %v", err)
	}
	l1, err := svc1.Acquire(t.Context(), AcquireRequest{Revision: rev1, OpenSource: newMemOpener(src1), Visit: visit1})
	if err != nil {
		t.Fatalf("seed Acquire: %v", err)
	}
	_ = l1.Close()
	info1, _ := svc1.Store().Open(t.Context(), key1)
	if err := svc1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	svc2, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1})
	if err != nil {
		t.Fatalf("NewService 2: %v", err)
	}
	defer func() { _ = svc2.Close() }()

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := svc2.Reconcile(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Reconcile err = %v, want context.Canceled", err)
	}
	if u := svc2.Budget().Usage(); u.CommittedBytes != 0 || u.EntryCount != 0 {
		t.Fatalf("cancelled Reconcile should not partially seed budget: %+v", u)
	}
	if err := svc2.Start(t.Context()); err != nil {
		t.Fatalf("Start 2: %v", err)
	}

	src2 := []byte("cancel-reconcile-new")
	rev2, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src2), int64(len(src2)))
	if _, err := svc2.Acquire(t.Context(), AcquireRequest{
		Revision:   rev2,
		OpenSource: newMemOpener(src2),
		Visit:      visit1,
	}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("cold Acquire after cancelled Reconcile err = %v, want ErrCapacity", err)
	}

	// Retry Reconcile twice and verify no duplicate accounting.
	for range 2 {
		if _, err := svc2.Reconcile(t.Context()); err != nil {
			t.Fatalf("retry Reconcile: %v", err)
		}
	}
	if u := svc2.Budget().Usage(); u.CommittedBytes != info1.DiskBytes || u.EntryCount != 1 {
		t.Fatalf("unexpected usage after repeated Reconcile: %+v (want %d)", u, info1.DiskBytes)
	}
	l2, err := svc2.Acquire(t.Context(), AcquireRequest{Revision: rev2, OpenSource: newMemOpener(src2), Visit: visit1})
	if err != nil {
		t.Fatalf("cold Acquire after complete Reconcile: %v", err)
	}
	_ = l2.Close()
}

func TestReviewStartupInvalidGenerationCleanupFailureBlocksAdmission(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	src1 := []byte("invalid-gen-seed")
	rev1, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src1), int64(len(src1)))
	key1, _ := rev1.Key()
	visit1 := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}

	svc1, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1})
	if err != nil {
		t.Fatalf("NewService 1: %v", err)
	}
	if err := svc1.Start(t.Context()); err != nil {
		t.Fatalf("Start 1: %v", err)
	}
	l1, err := svc1.Acquire(t.Context(), AcquireRequest{Revision: rev1, OpenSource: newMemOpener(src1), Visit: visit1})
	if err != nil {
		t.Fatalf("seed Acquire: %v", err)
	}
	_ = l1.Close()
	if err := svc1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Corrupt the stored member so restart Reconcile must remove the invalid generation.
	s1, s2 := key1.Shards()
	memberPath := filepath.Join(rootDir, s1, s2, string(key1), membersDirName, "0")
	if err := os.WriteFile(memberPath, []byte("xxxxx"), 0o600); err != nil {
		t.Fatalf("corrupt member: %v", err)
	}

	svc2, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1})
	if err != nil {
		t.Fatalf("NewService 2: %v", err)
	}
	defer func() { _ = svc2.Close() }()

	rmErr := errors.New("injected invalid generation removal failure")
	origRemoveAll := svc2.Store().ops.removeAll
	svc2.Store().ops.removeAll = func(*os.Root, string) error { return rmErr }

	if _, err := svc2.Reconcile(t.Context()); !errors.Is(err, rmErr) {
		t.Fatalf("Reconcile err = %v, want injected removal error", err)
	}
	if err := svc2.Start(t.Context()); err != nil {
		t.Fatalf("Start 2: %v", err)
	}

	src2 := []byte("invalid-gen-new")
	rev2, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src2), int64(len(src2)))
	if _, err := svc2.Acquire(t.Context(), AcquireRequest{
		Revision:   rev2,
		OpenSource: newMemOpener(src2),
		Visit:      visit1,
	}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("cold Acquire after failed invalid-gen cleanup err = %v, want ErrCapacity", err)
	}

	// Restore RemoveAll and retry Reconcile: invalid generation is removed and cold work resumes.
	svc2.Store().ops.removeAll = origRemoveAll
	rec, err := svc2.Reconcile(t.Context())
	if err != nil {
		t.Fatalf("retry Reconcile: %v", err)
	}
	if rec.RemovedInvalid != 1 {
		t.Fatalf("RemovedInvalid = %d, want 1", rec.RemovedInvalid)
	}
	if u := svc2.Budget().Usage(); u.CommittedBytes != 0 || u.ReservedBytes != 0 {
		t.Fatalf("expected empty budget after invalid-gen cleanup, got %+v", u)
	}
	l2, err := svc2.Acquire(t.Context(), AcquireRequest{Revision: rev2, OpenSource: newMemOpener(src2), Visit: visit1})
	if err != nil {
		t.Fatalf("cold Acquire after invalid-gen cleanup retry: %v", err)
	}
	_ = l2.Close()
}

type panicAfterBytesReader struct {
	prefix []byte
	sent   bool
}

func (r *panicAfterBytesReader) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		return copy(p, r.prefix), nil
	}
	panic("synthetic mid-member read panic")
}

func TestService_ColdJobPanicCleanupAndPostRenameAccounting(t *testing.T) {
	t.Run("member read panic cleans stage closes handle wakes coalesced waiters and allows retry", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		svc, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1, WaitTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := svc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Close() }()

		src := []byte("cold-panic-source")
		rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src), int64(len(src)))
		if err != nil {
			t.Fatal(err)
		}
		key, _ := rev.Key()

		var opened atomic.Int32
		var closes atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		openFn := func(ctx context.Context) (SourceHandle, int64, error) {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			opened.Add(1)
			return &trackingMemHandle{Reader: bytes.NewReader(src), closes: &closes}, int64(len(src)), nil
		}
		panicVisit := func(_ context.Context, _ io.ReaderAt, _ int64, _ int64, visit container.MemberVisitor) error {
			close(entered)
			<-release
			return visit(container.Entry{Index: 0, NameBytes: []byte("001.png"), Size: 16}, &panicAfterBytesReader{prefix: []byte("part")})
		}

		const nWaiters = 2
		errCh := make(chan error, nWaiters)
		var wg sync.WaitGroup
		for range nWaiters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				l, acqErr := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: openFn, Visit: panicVisit})
				if l != nil {
					_ = l.Close()
					t.Error("expected nil lease on panic")
				}
				errCh <- acqErr
			}()
		}
		<-entered
		waitForWaiters(t, svc.Pool(), key, nWaiters)
		close(release)
		wg.Wait()
		close(errCh)

		for acqErr := range errCh {
			if !errors.Is(acqErr, container.ErrWorkerPanic) {
				t.Fatalf("waiter err = %v, want container.ErrWorkerPanic", acqErr)
			}
		}
		if closes.Load() != opened.Load() {
			t.Fatalf("handle leak: opened=%d closes=%d", opened.Load(), closes.Load())
		}
		if u := svc.Budget().Usage(); u.ReservedBytes != 0 || u.CommittedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("budget leak after cold job panic: %+v", u)
		}

		// Healthy retry succeeds.
		okVisit := func(_ context.Context, _ io.ReaderAt, _ int64, _ int64, visit container.MemberVisitor) error {
			return visit(container.Entry{Index: 0, NameBytes: []byte("001.png"), Size: 4}, bytes.NewReader([]byte("page")))
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: openFn, Visit: okVisit})
		if err != nil {
			t.Fatalf("healthy retry Acquire: %v", err)
		}
		_ = l.Close()
		if u := svc.Budget().Usage(); u.ReservedBytes != 0 || u.PinnedCount != 0 || u.CommittedBytes == 0 {
			t.Fatalf("unexpected usage after healthy retry: %+v", u)
		}
	})

	t.Run("parent sync panic after rename accounts committed bytes and marks pending sync", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		svc, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1, WaitTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := svc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Close() }()

		src := []byte("post-rename-panic")
		rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src), int64(len(src)))
		if err != nil {
			t.Fatal(err)
		}
		key, _ := rev.Key()

		var panicSync atomic.Bool
		panicSync.Store(true)
		origSyncDir := svc.Store().ops.syncDir
		svc.Store().ops.syncDir = func(root *os.Root, name string) error {
			if panicSync.Load() && name == generationParentRel(key) {
				panic("synthetic parent syncDir panic")
			}
			return origSyncDir(root, name)
		}

		visit := func(_ context.Context, _ io.ReaderAt, _ int64, _ int64, v container.MemberVisitor) error {
			return v(container.Entry{Index: 0, NameBytes: []byte("001.png"), Size: 4}, bytes.NewReader([]byte("page")))
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil {
			_ = l.Close()
			t.Fatal("expected nil lease on parent sync panic")
		}
		if !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("Acquire err = %v, want container.ErrWorkerPanic", err)
		}
		if !svc.isParentSyncPending(key) {
			t.Fatal("expected pendingParentSync to be marked true after post-rename panic")
		}
		if u := svc.Budget().Usage(); u.CommittedBytes <= 0 || u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("unexpected accounting after post-rename panic: %+v", u)
		}

		// Recovery: next Acquire flushes parent sync and succeeds.
		panicSync.Store(false)
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("follow-up Acquire after parent sync panic: %v", err)
		}
		_ = l2.Close()
		if svc.isParentSyncPending(key) {
			t.Fatal("expected pendingParentSync to be cleared after flush")
		}
	})

	t.Run("abort panic retains orphan bytes and reclaimOrphans preserves remaining entries", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		svc, err := NewService(Options{RootDir: rootDir, MaxBytes: 1 << 20, Workers: 1, WaitTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := svc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Close() }()

		src1 := []byte("orphan-stage-1")
		src2 := []byte("orphan-stage-2")
		rev1, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src1), int64(len(src1)))
		if err != nil {
			t.Fatal(err)
		}
		rev2, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src2), int64(len(src2)))
		if err != nil {
			t.Fatal(err)
		}
		k1, _ := rev1.Key()
		k2, _ := rev2.Key()
		res1, err := svc.Budget().BeginReservation(k1, 100)
		if err != nil {
			t.Fatal(err)
		}
		res2, err := svc.Budget().BeginReservation(k2, 200)
		if err != nil {
			t.Fatal(err)
		}
		st1, err := svc.Store().BeginStage(t.Context(), rev1)
		if err != nil {
			t.Fatal(err)
		}
		st2, err := svc.Store().BeginStage(t.Context(), rev2)
		if err != nil {
			t.Fatal(err)
		}
		svc.addOrphan(orphanEntry{stage: st1, res: res1})
		svc.addOrphan(orphanEntry{stage: st2, res: res2})

		var panicRemove atomic.Bool
		panicRemove.Store(true)
		origRemoveAll := svc.Store().ops.removeAll
		svc.Store().ops.removeAll = func(root *os.Root, name string) error {
			if panicRemove.Load() && strings.Contains(name, string(k1)) {
				panic("synthetic orphan removeAll panic")
			}
			return origRemoveAll(root, name)
		}

		// Direct panic inside reclaimOrphans must not drop st1 or st2.
		var rec any
		func() {
			defer func() { rec = recover() }()
			svc.reclaimOrphans()
		}()
		if rec == nil {
			t.Fatal("expected panic from reclaimOrphans on st1")
		}
		svc.stateMu.Lock()
		remainingOrphans := len(svc.orphans)
		svc.stateMu.Unlock()
		if remainingOrphans != 2 {
			t.Fatalf("orphans dropped on panic: got %d, want 2", remainingOrphans)
		}
		if u := svc.Budget().Usage(); u.ReservedBytes != 300 {
			t.Fatalf("orphan bytes dropped on reclaimOrphans panic: %+v", u)
		}

		src := []byte("abort-panic-source")
		rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src), int64(len(src)))
		if err != nil {
			t.Fatal(err)
		}
		key, _ := rev.Key()
		res3, err := svc.Budget().BeginReservation(key, 50)
		if err != nil {
			t.Fatal(err)
		}
		stage, err := svc.Store().BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatal(err)
		}
		svc.Store().ops.removeAll = func(root *os.Root, name string) error {
			if panicRemove.Load() && strings.Contains(name, stageDirPrefix) {
				panic("synthetic stage abort panic")
			}
			return origRemoveAll(root, name)
		}
		var abortRec any
		func() {
			defer func() { abortRec = recover() }()
			_ = svc.abortAndAccount(stage, res3, errors.New("visit failed"))
		}()
		if abortRec == nil {
			t.Fatal("expected panic from abortAndAccount")
		}
		if u := svc.Budget().Usage(); u.ReservedBytes != 350 {
			t.Fatalf("staged bytes dropped on abort panic: %+v, want 350", u)
		}
		svc.Store().ops.removeAll = origRemoveAll
		panicRemove.Store(false)
		svc.reclaimOrphans()
		if u := svc.Budget().Usage(); u.ReservedBytes != 0 {
			t.Fatalf("expected all orphans reclaimed, got %+v", u)
		}
	})
}

type trackingMemHandle struct {
	*bytes.Reader
	closes *atomic.Int32
}

func (m *trackingMemHandle) Close() error {
	m.closes.Add(1)
	return nil
}

type panicCloseHandle struct {
	*bytes.Reader
	closes *atomic.Int32
}

func (h *panicCloseHandle) Close() error {
	h.closes.Add(1)
	panic("synthetic source close panic after publish")
}

func newAttempt2Fixture(t *testing.T) (*Service, Revision, []byte, container.SequentialVisitor) {
	t.Helper()
	svc, err := NewService(Options{RootDir: filepath.Join(t.TempDir(), "extract"), MaxBytes: 1 << 20, Workers: 1, WaitTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	if _, err := svc.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	src := []byte("attempt2-ownership-source")
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src), int64(len(src)))
	if err != nil {
		t.Fatal(err)
	}
	visit := func(_ context.Context, _ io.ReaderAt, _, _ int64, v container.MemberVisitor) error {
		return v(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 4}, bytes.NewReader([]byte("page")))
	}
	return svc, rev, src, visit
}

func TestService_Attempt2OwnershipRegressions(t *testing.T) {
	t.Run("source Close panic after CommitAndPin releases base pin and stays evictable", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		var closes atomic.Int32
		l, err := svc.Acquire(t.Context(), AcquireRequest{
			Revision: rev,
			Visit:    visit,
			OpenSource: func(ctx context.Context) (SourceHandle, int64, error) {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
				return &panicCloseHandle{Reader: bytes.NewReader(src), closes: &closes}, int64(len(src)), nil
			},
		})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) || closes.Load() != 1 {
			t.Fatalf("lease=%v err=%v closes=%d", l, err, closes.Load())
		}
		key, _ := rev.Key()
		if u := svc.Budget().Usage(); u.PinnedCount != 0 || u.ReservedBytes != 0 || u.CommittedBytes == 0 {
			t.Fatalf("unexpected usage after Close panic: %+v", u)
		}
		if err := svc.Budget().removeIfUnpinned(key); err != nil {
			t.Fatalf("committed generation could not be evicted after Close panic: %v", err)
		}
		// Healthy retry succeeds after eviction.
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("healthy retry Acquire: %v", err)
		}
		_ = l2.Close()
	})

	t.Run("pending parent sync miss releases repair pin before removeIfUnpinned", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		key, _ := rev.Key()
		svc.markParentSyncPending(key)

		// External pin still prevents removal.
		extPin, ok := svc.Budget().TryPin(key)
		if !ok {
			t.Fatal("expected external TryPin to succeed")
		}
		var missOnce atomic.Bool
		missOnce.Store(true)
		origSync := svc.Store().ops.syncDir
		svc.Store().ops.syncDir = func(root *os.Root, name string) error {
			if name == generationParentRel(key) && missOnce.CompareAndSwap(true, false) {
				return os.ErrNotExist
			}
			return origSync(root, name)
		}
		_, handled, err := svc.checkOrRepairExisting(t.Context(), key, rev)
		if handled || !errors.Is(err, ErrCapacity) || !strings.Contains(err.Error(), "is pinned") {
			extPin.Release()
			t.Fatalf("expected external pin block, got handled=%v err=%v", handled, err)
		}
		extPin.Release()

		// Without external pin, flushParentSync miss releases repair pin and removes cleanly.
		svc.markParentSyncPending(key)
		missOnce.Store(true)
		_, handled, err = svc.checkOrRepairExisting(t.Context(), key, rev)
		if err != nil || handled {
			t.Fatalf("repair after single missing parent sync: handled=%v err=%v", handled, err)
		}
		if u := svc.Budget().Usage(); u.CommittedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("expected generation removed, got %+v", u)
		}
	})

	t.Run("stage creation panic after mkdir cleans stage and reservation", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		var panicOnce atomic.Bool
		panicOnce.Store(true)
		origMkdir := svc.Store().ops.mkdir
		svc.Store().ops.mkdir = func(root *os.Root, name string, perm fs.FileMode) error {
			err := origMkdir(root, name, perm)
			if err == nil && strings.HasPrefix(filepath.Base(name), stageDirPrefix) && panicOnce.CompareAndSwap(true, false) {
				panic("synthetic panic after stage mkdir")
			}
			return err
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		svc.Budget().mu.Lock()
		resCount := len(svc.Budget().reservations)
		svc.Budget().mu.Unlock()
		svc.stateMu.Lock()
		orphanCount := len(svc.orphans)
		svc.stateMu.Unlock()
		if resCount != 0 || orphanCount != 0 {
			t.Fatalf("expected zero live reservations and orphans, got res=%d orphans=%d", resCount, orphanCount)
		}
		key, _ := rev.Key()
		entries, err := fs.ReadDir(svc.Store().root.FS(), generationParentRel(key))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), stageDirPrefix) {
				t.Fatalf("leftover stage dir %s", e.Name())
			}
		}
		// Healthy retry succeeds.
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("healthy retry after stage creation panic: %v", err)
		}
		_ = l2.Close()
	})

	t.Run("stage creation panic with failing Abort retains retryable orphan", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		origMkdir := svc.Store().ops.mkdir
		origRemoveAll := svc.Store().ops.removeAll
		svc.Store().ops.mkdir = func(root *os.Root, name string, perm fs.FileMode) error {
			err := origMkdir(root, name, perm)
			if err == nil && strings.HasPrefix(filepath.Base(name), stageDirPrefix) {
				panic("synthetic panic after stage mkdir with abort failure")
			}
			return err
		}
		svc.Store().ops.removeAll = func(*os.Root, string) error {
			return errors.New("injected abort failure")
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		svc.stateMu.Lock()
		orphanCount := len(svc.orphans)
		svc.stateMu.Unlock()
		if orphanCount != 1 {
			t.Fatalf("expected 1 retryable orphan after failed Abort, got %d", orphanCount)
		}
		svc.Store().ops.removeAll = origRemoveAll
		svc.reclaimOrphans()
		svc.Budget().mu.Lock()
		resCount := len(svc.Budget().reservations)
		svc.Budget().mu.Unlock()
		if resCount != 0 {
			t.Fatalf("expected reservation released after orphan reclaim, got %d", resCount)
		}
	})

	t.Run("rename callback panic after real rename commits bytes and marks pending sync", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		origRename := svc.Store().ops.rename
		svc.Store().ops.rename = func(root *os.Root, oldName, newName string) error {
			if err := origRename(root, oldName, newName); err != nil {
				return err
			}
			panic("synthetic panic after real rename")
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		key, _ := rev.Key()
		info, err := svc.Store().Open(t.Context(), key)
		if err != nil {
			t.Fatalf("expected published generation on disk: %v", err)
		}
		if !svc.isParentSyncPending(key) {
			t.Fatal("expected pendingParentSync=true after rename callback panic")
		}
		if u := svc.Budget().Usage(); u.CommittedBytes != info.DiskBytes || u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("unexpected accounting after rename panic: disk=%d usage=%+v", info.DiskBytes, u)
		}
		// Healthy retry flushes parent sync and returns valid lease.
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("healthy retry after rename panic: %v", err)
		}
		_ = l2.Close()
		if svc.isParentSyncPending(key) {
			t.Fatal("expected pendingParentSync cleared after flush")
		}
	})

	t.Run("rename callback panic before rename cleans stage with zero retained bytes", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		var panicOnce atomic.Bool
		panicOnce.Store(true)
		origRename := svc.Store().ops.rename
		svc.Store().ops.rename = func(root *os.Root, oldName, newName string) error {
			if panicOnce.CompareAndSwap(true, false) {
				panic("synthetic panic before rename")
			}
			return origRename(root, oldName, newName)
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		key, _ := rev.Key()
		if _, err := svc.Store().Open(t.Context(), key); !errors.Is(err, ErrCacheMiss) {
			t.Fatalf("expected ErrCacheMiss after pre-rename panic, got %v", err)
		}
		if svc.isParentSyncPending(key) {
			t.Fatal("unexpected pendingParentSync after pre-rename panic")
		}
		if u := svc.Budget().Usage(); u.CommittedBytes != 0 || u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("expected zero usage after pre-rename panic, got %+v", u)
		}
		// Healthy retry succeeds.
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("healthy retry after pre-rename panic: %v", err)
		}
		_ = l2.Close()
	})

	t.Run("ambiguous rename panic keeps bytes reserved without touching unrelated destination", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		var unrelatedPath string
		svc.Store().ops.rename = func(root *os.Root, oldName, newName string) error {
			// Simulate external removal of stage and an unrelated directory occupying finalRel.
			if err := root.RemoveAll(oldName); err != nil {
				return err
			}
			unrelatedPath = newName
			if err := root.Mkdir(newName, stageDirPerm); err != nil {
				return err
			}
			if err := root.WriteFile(filepath.Join(newName, "keep.txt"), []byte("unrelated"), 0o600); err != nil {
				return err
			}
			panic("synthetic ambiguous rename panic")
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		if u := svc.Budget().Usage(); u.CommittedBytes != 0 || u.ReservedBytes == 0 || u.PinnedCount != 0 {
			t.Fatalf("expected conservative reserved accounting on ambiguous rename, got %+v", u)
		}
		// reclaimOrphans must neither release the ambiguous reservation nor delete the unrelated destination.
		svc.reclaimOrphans()
		if u := svc.Budget().Usage(); u.CommittedBytes != 0 || u.ReservedBytes == 0 {
			t.Fatalf("ambiguous orphan wrongly released by reclaimOrphans: %+v", u)
		}
		marker, err := svc.Store().root.ReadFile(filepath.Join(unrelatedPath, "keep.txt"))
		if err != nil || string(marker) != "unrelated" {
			t.Fatalf("unrelated destination was altered or removed: data=%q err=%v", string(marker), err)
		}
	})
}

func TestService_Attempt3OwnershipRegressions(t *testing.T) {
	t.Run("runColdJob EEXIST collision preserves existing stage and releases reservation", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		origMkdir := svc.Store().ops.mkdir
		var occupied string
		svc.Store().ops.mkdir = func(root *os.Root, name string, perm fs.FileMode) error {
			if strings.HasPrefix(filepath.Base(name), stageDirPrefix) {
				occupied = name
				if err := origMkdir(root, name, perm); err != nil {
					return err
				}
				if err := root.WriteFile(filepath.Join(name, "keep.txt"), []byte("other owner"), 0o600); err != nil {
					return err
				}
				return origMkdir(root, name, perm)
			}
			return origMkdir(root, name, perm)
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, os.ErrExist) {
			t.Fatalf("lease=%v err=%v, want (nil, os.ErrExist)", l, err)
		}
		svc.Budget().mu.Lock()
		reservations := len(svc.Budget().reservations)
		svc.Budget().mu.Unlock()
		svc.stateMu.Lock()
		orphans := len(svc.orphans)
		svc.stateMu.Unlock()
		if reservations != 0 || orphans != 0 {
			t.Fatalf("unexpected tracking: reservations=%d orphans=%d", reservations, orphans)
		}
		data, err := svc.Store().root.ReadFile(filepath.Join(occupied, "keep.txt"))
		if err != nil || string(data) != "other owner" {
			t.Fatalf("existing stage removed or altered: %q err=%v", data, err)
		}
	})

	t.Run("confirmed absence releases reservation initially and after later removal", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		origRename := svc.Store().ops.rename
		svc.Store().ops.rename = func(root *os.Root, oldName, _ string) error {
			if err := root.RemoveAll(oldName); err != nil {
				return err
			}
			panic("rename interrupted after stage disappeared")
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		if u := svc.Budget().Usage(); u.CommittedBytes != 0 || u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("confirmed absence retained bytes: %+v", u)
		}
		svc.Store().ops.rename = origRename
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("healthy retry after confirmed absence: %v", err)
		}
		_ = l2.Close()

		// Later removal of an initially occupied ambiguous destination also releases reservation.
		src2 := []byte("attempt3-later-removed")
		rev2, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(src2), int64(len(src2)))
		if err != nil {
			t.Fatal(err)
		}
		var occupied string
		svc.Store().ops.rename = func(root *os.Root, oldName, newName string) error {
			if err := root.RemoveAll(oldName); err != nil {
				return err
			}
			if err := root.Mkdir(newName, stageDirPerm); err != nil {
				return err
			}
			occupied = newName
			panic("unrelated destination during rename")
		}
		l3, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev2, OpenSource: newMemOpener(src2), Visit: visit})
		if l3 != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l3, err)
		}
		if u := svc.Budget().Usage(); u.ReservedBytes == 0 {
			t.Fatalf("expected ambiguous reservation retained while occupied: %+v", u)
		}
		if err := svc.Store().root.RemoveAll(occupied); err != nil {
			t.Fatal(err)
		}
		svc.Store().ops.rename = origRename
		svc.reclaimOrphans()
		if u := svc.Budget().Usage(); u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("expected stale reservation released after destination removal: %+v", u)
		}
	})

	t.Run("rename resolution openRead panic retains orphan and recovers via reclaim", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		key, _ := rev.Key()
		origRename := svc.Store().ops.rename
		origRead := svc.Store().ops.openRead
		svc.Store().ops.rename = func(root *os.Root, oldName, newName string) error {
			if err := origRename(root, oldName, newName); err != nil {
				return err
			}
			panic("rename completed before callback panic")
		}
		svc.Store().ops.openRead = func(root *os.Root, name string) (*os.File, error) {
			if name == filepath.Join(generationParentRel(key), string(key), manifestFileName) {
				panic("synthetic manifest openRead panic during resolution")
			}
			return origRead(root, name)
		}
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) {
			t.Fatalf("lease=%v err=%v", l, err)
		}
		svc.Store().ops.openRead = origRead
		svc.Store().ops.rename = origRename
		info, err := svc.Store().Open(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		svc.stateMu.Lock()
		orphans := len(svc.orphans)
		svc.stateMu.Unlock()
		if u := svc.Budget().Usage(); u.ReservedBytes != info.DiskBytes || u.CommittedBytes != 0 || u.PinnedCount != 0 || orphans != 1 {
			t.Fatalf("lost recoverable owner: disk=%d usage=%+v orphans=%d", info.DiskBytes, u, orphans)
		}
		if !svc.isParentSyncPending(key) {
			t.Fatal("expected pendingParentSync=true after resolution panic")
		}
		svc.reclaimOrphans()
		if u := svc.Budget().Usage(); u.CommittedBytes != info.DiskBytes || u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("reclaim did not recover committed accounting: disk=%d usage=%+v", info.DiskBytes, u)
		}
		// Warm Acquire flushes pending parent sync and eviction succeeds afterwards.
		l2, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if err != nil {
			t.Fatalf("warm Acquire after reclaim: %v", err)
		}
		_ = l2.Close()
		if err := svc.Budget().removeIfUnpinned(key); err != nil {
			t.Fatalf("removeIfUnpinned after reclaim: %v", err)
		}
	})

	t.Run("normal Commit error with closeFile panic in resolution retains orphan", func(t *testing.T) {
		svc, rev, src, visit := newAttempt2Fixture(t)
		key, _ := rev.Key()
		origRename := svc.Store().ops.rename
		origClose := svc.Store().ops.closeFile
		svc.Store().ops.rename = func(root *os.Root, oldName, newName string) error {
			if err := origRename(root, oldName, newName); err != nil {
				return err
			}
			return errors.New("injected error after rename")
		}
		var panicClose atomic.Bool
		panicClose.Store(true)
		var held *os.File
		svc.Store().ops.closeFile = func(f *os.File) error {
			if panicClose.Load() && filepath.Base(f.Name()) == manifestFileName {
				// Only panic when reading the published generation (not during writeManifest).
				if strings.Contains(f.Name(), string(key)) && !strings.Contains(f.Name(), stageDirPrefix) {
					held = f
					panic("synthetic manifest closeFile panic during resolution")
				}
			}
			return origClose(f)
		}
		t.Cleanup(func() {
			if held != nil {
				_ = held.Close()
			}
		})
		l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
		if l != nil || !errors.Is(err, container.ErrWorkerPanic) || held == nil {
			t.Fatalf("lease=%v err=%v held=%v", l, err, held)
		}
		if _, statErr := held.Stat(); !errors.Is(statErr, os.ErrClosed) {
			t.Fatalf("recovery manifest file left open on closeFile panic: stat err=%v", statErr)
		}
		panicClose.Store(false)
		svc.Store().ops.closeFile = origClose
		svc.Store().ops.rename = origRename
		info, err := svc.Store().Open(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		svc.reclaimOrphans()
		if _, statErr := held.Stat(); !errors.Is(statErr, os.ErrClosed) {
			t.Fatalf("recovery manifest file still open after reclaim: stat err=%v", statErr)
		}
		if u := svc.Budget().Usage(); u.CommittedBytes != info.DiskBytes || u.ReservedBytes != 0 || u.PinnedCount != 0 {
			t.Fatalf("reclaim after normal Commit error + closeFile panic failed: disk=%d usage=%+v", info.DiskBytes, u)
		}
	})

	t.Run("staged member and manifest closeFile panic close actual files", func(t *testing.T) {
		for _, target := range []string{"member", "manifest"} {
			t.Run(target, func(t *testing.T) {
				svc, rev, src, visit := newAttempt2Fixture(t)
				origClose := svc.Store().ops.closeFile
				var held *os.File
				var calls atomic.Int32
				svc.Store().ops.closeFile = func(f *os.File) error {
					isManifest := filepath.Base(f.Name()) == manifestFileName
					if strings.Contains(f.Name(), stageDirPrefix) && ((target == "manifest" && isManifest) || (target == "member" && !isManifest)) {
						calls.Add(1)
						held = f
						panic("synthetic staged closeFile panic before close")
					}
					return origClose(f)
				}
				t.Cleanup(func() {
					if held != nil {
						_ = held.Close()
					}
				})
				l, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev, OpenSource: newMemOpener(src), Visit: visit})
				if l != nil || !errors.Is(err, container.ErrWorkerPanic) || held == nil {
					t.Fatalf("lease=%v err=%v held=%v", l, err, held)
				}
				if calls.Load() != 1 {
					t.Fatalf("closeFile calls = %d, want 1", calls.Load())
				}
				if _, statErr := held.Stat(); !errors.Is(statErr, os.ErrClosed) {
					t.Fatalf("staged %s file left open on closeFile panic: stat err=%v", target, statErr)
				}
				if u := svc.Budget().Usage(); u.CommittedBytes != 0 || u.ReservedBytes != 0 || u.PinnedCount != 0 {
					t.Fatalf("unexpected retained usage after staged %s close panic: %+v", target, u)
				}
			})
		}
	})
}
