package extractcache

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
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

type fixtureSpec struct {
	name   string
	format string
	path   string
	visit  container.SequentialVisitor
}

func solidFixtures() []fixtureSpec {
	return []fixtureSpec{
		{
			name:   "rar-solid-duplicates",
			format: rar.FormatName,
			path:   filepath.Join("..", "rar", "testdata", "solid-duplicates.cbr"),
			visit:  rar.VisitSolid,
		},
		{
			name:   "rar-solid-control",
			format: rar.FormatName,
			path:   filepath.Join("..", "rar", "testdata", "solid-control.cbr"),
			visit:  rar.VisitSolid,
		},
		{
			name:   "cb7-solid-dups",
			format: sevenzip.FormatName,
			path:   filepath.Join("..", "sevenzip", "testdata", "solid-dups.cb7"),
			visit:  sevenzip.VisitSolid,
		},
		{
			name:   "cb7-solid-zstd",
			format: sevenzip.FormatName,
			path:   filepath.Join("..", "sevenzip", "testdata", "solid-zstd.cb7"),
			visit:  sevenzip.VisitSolid,
		},
	}
}

func readFixtureExpected(t *testing.T, f fixtureSpec) ([]container.Entry, [][]byte, Revision) {
	t.Helper()
	raw, err := os.ReadFile(f.path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", f.path, err)
	}
	rev, err := ComputeRevision(t.Context(), f.format, bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("ComputeRevision %s: %v", f.name, err)
	}
	var entries []container.Entry
	var payloads [][]byte
	if err := f.visit(t.Context(), bytes.NewReader(raw), int64(len(raw)), 1<<20, func(e container.Entry, r io.Reader) error {
		entries = append(entries, e.Clone())
		if e.IsDir || e.Size == 0 {
			payloads = append(payloads, nil)
			return nil
		}
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		payloads = append(payloads, b)
		return nil
	}); err != nil {
		t.Fatalf("baseline visit %s: %v", f.name, err)
	}
	return entries, payloads, rev
}

func TestIntegration_CrossFormatColdRaceExpiryRestartAndPinnedPressure(t *testing.T) {
	for _, fx := range solidFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			wantEntries, wantPayloads, rev := readFixtureExpected(t, fx)
			raw, err := os.ReadFile(fx.path)
			if err != nil {
				t.Fatalf("read fixture: %v", err)
			}

			rootDir := filepath.Join(t.TempDir(), "extract")
			svc, err := NewService(Options{
				RootDir:     rootDir,
				MaxBytes:    64 * 1024,
				Workers:     2,
				WaitTimeout: 2 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewService: %v", err)
			}
			if _, err := svc.Reconcile(t.Context()); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if err := svc.Start(t.Context()); err != nil {
				t.Fatalf("Start: %v", err)
			}

			var visitCalls atomic.Int32
			visitEntered := make(chan struct{})
			allowVisit := make(chan struct{})
			var enterOnce sync.Once

			wrappedVisit := func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, v container.MemberVisitor) error {
				visitCalls.Add(1)
				enterOnce.Do(func() { close(visitEntered) })
				<-allowVisit
				return fx.visit(ctx, ra, size, maxBytes, v)
			}

			opener := newMemOpener(raw)
			key, err := rev.Key()
			if err != nil {
				t.Fatalf("rev.Key: %v", err)
			}

			// Launch two overlapping cold opens: caller 1 expires/cancels, caller 2 succeeds.
			ctx1, cancel1 := context.WithCancel(t.Context())
			err1Ch := make(chan error, 1)
			res2Ch := make(chan struct {
				lease *Lease
				err   error
			}, 1)

			go func() {
				_, err := svc.Acquire(ctx1, AcquireRequest{
					Revision:   rev,
					OpenSource: opener,
					Visit:      wrappedVisit,
				})
				err1Ch <- err
			}()
			<-visitEntered

			go func() {
				l, err := svc.Acquire(t.Context(), AcquireRequest{
					Revision:   rev,
					OpenSource: opener,
					Visit:      wrappedVisit,
				})
				res2Ch <- struct {
					lease *Lease
					err   error
				}{lease: l, err: err}
			}()

			// Wait deterministically for caller 2 to join the shared in-flight job before cancelling caller 1.
			waitForWaiters(t, svc.Pool(), key, 2)
			cancel1()
			if err := <-err1Ch; !errors.Is(err, context.Canceled) {
				t.Fatalf("expiring caller err = %v, want context.Canceled", err)
			}
			waitForWaiters(t, svc.Pool(), key, 1)

			// Let shared extraction finish; caller 2 must receive a complete validated lease.
			close(allowVisit)
			r2 := <-res2Ch
			if r2.err != nil {
				t.Fatalf("surviving caller Acquire: %v", r2.err)
			}
			if visitCalls.Load() != 1 {
				t.Fatalf("expected single shared traversal, got %d", visitCalls.Load())
			}

			verifyLease(t, r2.lease, wantEntries, wantPayloads)

			// Verify an open member reader remains pinned after Lease.Close().
			posIdx := firstPositiveIndex(wantEntries)
			if posIdx >= 0 {
				rc, err := r2.lease.Open(posIdx)
				if err != nil {
					t.Fatalf("open pinned member %d: %v", posIdx, err)
				}
				if err := r2.lease.Close(); err != nil {
					t.Fatalf("lease.Close: %v", err)
				}
				// Even under extreme pressure, pinned member prevents eviction.
				otherKey := testKey(t, "pressure-other")
				if _, err := svc.Budget().BeginReservation(otherKey, svc.Budget().MaxBytes()); !errors.Is(err, ErrCapacity) {
					t.Fatalf("expected ErrCapacity while member stream pinned, got %v", err)
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				if err != nil || !bytes.Equal(got, wantPayloads[posIdx]) {
					t.Fatalf("pinned member read mismatch: err=%v got=%q want=%q", err, got, wantPayloads[posIdx])
				}
			} else {
				_ = r2.lease.Close()
			}

			// Restart service over the same cache directory and verify warm hit survives.
			if err := svc.Close(); err != nil {
				t.Fatalf("svc.Close: %v", err)
			}
			restarted, err := NewService(Options{
				RootDir:     rootDir,
				MaxBytes:    64 * 1024,
				Workers:     2,
				WaitTimeout: 2 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewService restart: %v", err)
			}
			defer func() { _ = restarted.Close() }()
			rec, err := restarted.Reconcile(t.Context())
			if err != nil {
				t.Fatalf("Reconcile restart: %v", err)
			}
			if len(rec.Valid) != 1 {
				t.Fatalf("restarted valid gens = %d, want 1", len(rec.Valid))
			}
			if err := restarted.Start(t.Context()); err != nil {
				t.Fatalf("Start restart: %v", err)
			}

			warmLease, err := restarted.Acquire(t.Context(), AcquireRequest{
				Revision: rev,
				OpenSource: func(context.Context) (SourceHandle, int64, error) {
					t.Fatal("warm hit unexpectedly called OpenSource")
					return nil, 0, nil
				},
			})
			if err != nil {
				t.Fatalf("warm Acquire after restart: %v", err)
			}
			verifyLease(t, warmLease, wantEntries, wantPayloads)
			_ = warmLease.Close()
		})
	}
}

func verifyLease(t *testing.T, lease *Lease, wantEntries []container.Entry, wantPayloads [][]byte) {
	t.Helper()
	gotEntries := lease.Entries()
	if len(gotEntries) != len(wantEntries) {
		t.Fatalf("entries len = %d, want %d", len(gotEntries), len(wantEntries))
	}
	// Mutate returned slice to confirm defensive cloning.
	if len(gotEntries) > 0 && len(gotEntries[0].NameBytes) > 0 {
		gotEntries[0].NameBytes[0] ^= 0xff
		if bytes.Equal(lease.Entries()[0].NameBytes, gotEntries[0].NameBytes) {
			t.Fatal("Entries() did not isolate caller mutation")
		}
	}
	for i, we := range wantEntries {
		ge := lease.Entries()[i]
		if ge.Index != we.Index || ge.IsDir != we.IsDir || ge.Size != we.Size || !bytes.Equal(ge.NameBytes, we.NameBytes) {
			t.Fatalf("entry %d mismatch: got %+v want %+v", i, ge, we)
		}
		rc, err := lease.Open(i)
		if we.IsDir {
			if !errors.Is(err, ErrInvalidMemberIndex) || !errors.Is(err, container.ErrEntryNotFound) {
				t.Fatalf("dir entry %d Open err = %v, want ErrInvalidMemberIndex/ErrEntryNotFound", i, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("entry %d Open: %v", i, err)
		}
		got, err := io.ReadAll(rc)
		closeErr := rc.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("entry %d read=%v close=%v", i, err, closeErr)
		}
		if we.Size == 0 {
			if len(got) != 0 {
				t.Fatalf("empty entry %d returned %d bytes", i, len(got))
			}
			continue
		}
		if !bytes.Equal(got, wantPayloads[i]) {
			t.Fatalf("entry %d payload mismatch: got %q want %q", i, got, wantPayloads[i])
		}
	}
	// Out-of-range index fails cleanly.
	if _, err := lease.Open(len(wantEntries)); !errors.Is(err, ErrInvalidMemberIndex) {
		t.Fatalf("out-of-range Open err = %v, want ErrInvalidMemberIndex", err)
	}
}

func newMemOpener(raw []byte) SourceOpener {
	return func(context.Context) (SourceHandle, int64, error) {
		return &memHandle{Reader: bytes.NewReader(raw)}, int64(len(raw)), nil
	}
}

func TestIntegration_ReducedBudgetRestartAndFailedRemoval(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	base := time.Now().Add(-10 * time.Minute).Truncate(time.Second)

	svc1, err := NewService(Options{RootDir: rootDir, MaxBytes: 64 * 1024, Workers: 2})
	if err != nil {
		t.Fatalf("NewService 1: %v", err)
	}
	if err := svc1.Start(t.Context()); err != nil {
		t.Fatalf("Start 1: %v", err)
	}

	fx := solidFixtures()[0]
	raw, err := os.ReadFile(fx.path)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	_, _, revOld := readFixtureExpected(t, fx)
	keyOld, _ := revOld.Key()
	lOld, err := svc1.Acquire(t.Context(), AcquireRequest{Revision: revOld, OpenSource: newMemOpener(raw)})
	if err != nil {
		t.Fatalf("Acquire old: %v", err)
	}
	_ = lOld.Close()

	fx2 := solidFixtures()[2]
	raw2, err := os.ReadFile(fx2.path)
	if err != nil {
		t.Fatalf("read fixture 2: %v", err)
	}
	_, _, revNew := readFixtureExpected(t, fx2)
	keyNew, _ := revNew.Key()
	lNew, err := svc1.Acquire(t.Context(), AcquireRequest{Revision: revNew, OpenSource: newMemOpener(raw2)})
	if err != nil {
		t.Fatalf("Acquire new: %v", err)
	}
	_ = lNew.Close()

	svc1.Store().TouchAccess(keyOld, base.Add(1*time.Minute))
	svc1.Store().TouchAccess(keyNew, base.Add(5*time.Minute))
	infoOld, _ := svc1.Store().Open(t.Context(), keyOld)
	infoNew, _ := svc1.Store().Open(t.Context(), keyNew)
	if err := svc1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Restart with a reduced budget that fits only the newer generation, while RemoveAll fails.
	reducedCap := infoNew.DiskBytes
	svc2, err := NewService(Options{RootDir: rootDir, MaxBytes: reducedCap, Workers: 2})
	if err != nil {
		t.Fatalf("NewService 2: %v", err)
	}
	defer func() { _ = svc2.Close() }()
	rmErr := errors.New("injected overflow removal error")
	origRemoveAll := svc2.Store().ops.removeAll
	svc2.Store().ops.removeAll = func(*os.Root, string) error { return rmErr }

	if _, err := svc2.Reconcile(t.Context()); !errors.Is(err, rmErr) {
		t.Fatalf("Reconcile err = %v, want injected overflow removal error", err)
	}
	// Repeating Reconcile while overflow removal still fails must not double-account orphan bytes.
	if _, err := svc2.Reconcile(t.Context()); !errors.Is(err, rmErr) {
		t.Fatalf("second Reconcile err = %v, want injected overflow removal error", err)
	}
	if u := svc2.Budget().Usage(); u.CommittedBytes != infoNew.DiskBytes || u.ReservedBytes != infoOld.DiskBytes {
		t.Fatalf("expected newest committed and failed-removal oldest retained as orphan: %+v (old=%d new=%d)",
			u, infoOld.DiskBytes, infoNew.DiskBytes)
	}
	if err := svc2.Start(t.Context()); err != nil {
		t.Fatalf("Start 2: %v", err)
	}
	// Newest must remain a warm hit.
	warmNew, err := svc2.Acquire(t.Context(), AcquireRequest{Revision: revNew})
	if err != nil {
		t.Fatalf("Acquire retained newest: %v", err)
	}
	_ = warmNew.Close()

	// Restore removal and confirm orphan cleans up cleanly.
	svc2.Store().ops.removeAll = origRemoveAll
	svc2.reclaimOrphans()
	if u := svc2.Budget().Usage(); u.CommittedBytes != infoNew.DiskBytes || u.ReservedBytes != 0 {
		t.Fatalf("unexpected usage after orphan cleanup: %+v", u)
	}
	if _, err := svc2.Store().Open(t.Context(), keyOld); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("old generation should be removed after cleanup, got %v", err)
	}
}

func firstPositiveIndex(entries []container.Entry) int {
	for i, e := range entries {
		if !e.IsDir && e.Size > 0 {
			return i
		}
	}
	return -1
}
