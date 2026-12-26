package extractcache_test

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
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

type countingSourceHandle struct {
	*bytes.Reader
	mu        sync.Mutex
	readBytes int64
	events    [][2]int64
	closed    atomic.Bool
}

func (h *countingSourceHandle) ReadAt(p []byte, off int64) (int, error) {
	n, err := h.Reader.ReadAt(p, off)
	h.mu.Lock()
	h.readBytes += int64(n)
	h.events = append(h.events, [2]int64{off, int64(n)})
	h.mu.Unlock()
	return n, err
}

func (h *countingSourceHandle) Close() error {
	h.closed.Store(true)
	return nil
}

func (h *countingSourceHandle) totalRead() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.readBytes
}

func (h *countingSourceHandle) startsInRange(start, end int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, ev := range h.events {
		if ev[1] > 0 && ev[0] >= start && ev[0] < end {
			count++
		}
	}
	return count
}

func mustReadFixture(t *testing.T, rel string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(rel))
	if err != nil {
		t.Fatalf("read fixture %s: %v", rel, err)
	}
	return b
}

func mustRevision(t *testing.T, format string, data []byte) (extractcache.Revision, extractcache.Key) {
	t.Helper()
	rev, err := extractcache.ComputeRevision(t.Context(), format, bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("ComputeRevision(%s): %v", format, err)
	}
	key, err := rev.Key()
	if err != nil {
		t.Fatalf("rev.Key(%s): %v", format, err)
	}
	return rev, key
}

const testWaitTimeout = 2 * time.Second

func waitUntilOrDone[T any](t *testing.T, cond func() bool, done <-chan T, desc string) {
	t.Helper()
	deadline := time.Now().Add(testWaitTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		select {
		case res := <-done:
			t.Fatalf("goroutine exited early waiting for %s: %+v", desc, res)
		case <-time.After(2 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func recvBounded[T any](t *testing.T, ch <-chan T, desc string) T {
	t.Helper()
	timer := time.NewTimer(testWaitTimeout)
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

func countedFormat(f container.Format, visits *atomic.Int64) container.Format {
	return container.Format{
		Name:      f.Name,
		Priority:  f.Priority,
		Sniff:     f.Sniff,
		Open:      f.Open,
		ListSolid: f.ListSolid,
		VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
			visits.Add(1)
			return f.VisitSolid(ctx, ra, size, maxBytes, visit)
		},
	}
}

func assertNoCacheEntry(t *testing.T, svc *extractcache.Service, key extractcache.Key) {
	t.Helper()
	if _, err := svc.Store().Open(t.Context(), key); !errors.Is(err, extractcache.ErrCacheMiss) {
		t.Fatalf("expected ErrCacheMiss for %s, got %v", key, err)
	}
}

func TestAdmissionExtractCacheOptionsVisitorsAndNoPartialPublish(t *testing.T) {
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	var cbrVisits, cb7Visits atomic.Int64
	cbrFmt := countedFormat(rar.Format(), &cbrVisits)
	cb7Fmt := countedFormat(sevenzip.Format(), &cb7Visits)

	svc, err := extractcache.NewService(extractcache.Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: 1 << 20,
		Workers:  2,
		Visitors: map[string]container.SequentialVisitor{
			rar.FormatName:      lim.SequentialVisitor(cbrFmt),
			sevenzip.FormatName: lim.SequentialVisitor(cb7Fmt),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	if err := svc.Start(t.Context()); err != nil {
		t.Fatal(err)
	}

	cb7Direct := mustReadFixture(t, "../sevenzip/testdata/direct-lzma2-encoded.cb7")
	cbrDirect := mustReadFixture(t, "../rar/testdata/non-solid-compressed.cbr")
	cbrSolid := mustReadFixture(t, "../rar/testdata/solid-control.cbr")
	cb7SolidDups := mustReadFixture(t, "../sevenzip/testdata/solid-dups.cb7")

	cbrRev, cbrKey := mustRevision(t, rar.FormatName, cbrSolid)
	cb7Rev, cb7Key := mustRevision(t, sevenzip.FormatName, cb7SolidDups)

	// Hold CB7 direct stream -> contending CBR extraction fails with ErrDecoderSaturated, no publish.
	cb7Stream, err := lim.OpenMember(t.Context(), cb7Fmt, bytes.NewReader(cb7Direct), int64(len(cb7Direct)), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cb7Stream.Close() })
	_, err = svc.Acquire(t.Context(), extractcache.AcquireRequest{
		Revision: cbrRev,
		OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
			return &countingSourceHandle{Reader: bytes.NewReader(cbrSolid)}, int64(len(cbrSolid)), nil
		},
	})
	if !errors.Is(err, container.ErrDecoderSaturated) || !errors.Is(err, container.ErrDecoderBusy) || errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("contending CBR Acquire err = %v, want ErrDecoderSaturated only", err)
	}
	if cbrVisits.Load() != 0 {
		t.Fatalf("refused CBR Acquire invoked visitor %d times", cbrVisits.Load())
	}
	assertNoCacheEntry(t, svc, cbrKey)
	if u := svc.Budget().Usage(); u.ReservedBytes != 0 || u.CommittedBytes != 0 {
		t.Fatalf("budget leaked bytes on refusal: %+v", u)
	}

	if err := cb7Stream.Close(); err != nil {
		t.Fatal(err)
	}

	// Retry CBR Acquire -> succeeds in one pass; limiter permit released even while lease stays open.
	// Total reads cover verifySignature (8) + List preflight + single sequential NewReader pass
	// + extractcache ValidateSourceIdentity full-source digest check.
	var cbrHandle *countingSourceHandle
	cbrLease, err := svc.Acquire(t.Context(), extractcache.AcquireRequest{
		Revision: cbrRev,
		OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
			cbrHandle = &countingSourceHandle{Reader: bytes.NewReader(cbrSolid)}
			return cbrHandle, int64(len(cbrSolid)), nil
		},
	})
	if err != nil {
		t.Fatalf("retry CBR Acquire: %v", err)
	}
	if cbrVisits.Load() != 1 || cbrHandle.totalRead() > int64(len(cbrSolid))*3+8 {
		t.Fatalf("expected one-pass CBR visit: visits=%d bytes=%d size=%d", cbrVisits.Load(), cbrHandle.totalRead(), len(cbrSolid))
	}
	if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
		t.Fatalf("decoder permit held past extraction while lease open: %+v", st)
	}
	entries := cbrLease.Entries()
	if len(entries) != 7 {
		t.Fatalf("CBR lease entries = %d, want 7", len(entries))
	}
	if err := cbrLease.Close(); err != nil {
		t.Fatal(err)
	}

	// Symmetrically hold CBR direct stream -> contending CB7 solid-dups fails with ErrDecoderSaturated.
	cbrStream, err := lim.OpenMember(t.Context(), cbrFmt, bytes.NewReader(cbrDirect), int64(len(cbrDirect)), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cbrStream.Close() })
	_, err = svc.Acquire(t.Context(), extractcache.AcquireRequest{
		Revision: cb7Rev,
		OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
			return &countingSourceHandle{Reader: bytes.NewReader(cb7SolidDups)}, int64(len(cb7SolidDups)), nil
		},
	})
	if !errors.Is(err, container.ErrDecoderSaturated) || cb7Visits.Load() != 0 {
		t.Fatalf("contending CB7 Acquire err=%v visits=%d", err, cb7Visits.Load())
	}
	assertNoCacheEntry(t, svc, cb7Key)
	if err := cbrStream.Close(); err != nil {
		t.Fatal(err)
	}

	// Retry CB7 solid-dups -> duplicate ordinals preserved and packed stream read once.
	var cb7Handle *countingSourceHandle
	cb7Lease, err := svc.Acquire(t.Context(), extractcache.AcquireRequest{
		Revision: cb7Rev,
		OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
			cb7Handle = &countingSourceHandle{Reader: bytes.NewReader(cb7SolidDups)}
			return cb7Handle, int64(len(cb7SolidDups)), nil
		},
	})
	if err != nil {
		t.Fatalf("retry CB7 Acquire: %v", err)
	}
	defer func() { _ = cb7Lease.Close() }()
	for idx, wantBody := range map[int]string{5: "first-dup-body", 6: "second-dup-body!"} {
		rc, err := cb7Lease.Open(idx)
		if err != nil {
			t.Fatalf("cb7Lease.Open(%d): %v", idx, err)
		}
		b, rerr := io.ReadAll(rc)
		cerr := rc.Close()
		if rerr != nil || cerr != nil || string(b) != wantBody {
			t.Fatalf("cb7 dup[%d] = (%q, %v, %v), want %q", idx, b, rerr, cerr, wantBody)
		}
	}
	// solid-dups.cb7 next-header offset starts at byte 32+offset.
	offset := int64(cb7SolidDups[12]) | int64(cb7SolidDups[13])<<8 | int64(cb7SolidDups[14])<<16 | int64(cb7SolidDups[15])<<24
	if got := cb7Handle.startsInRange(32, 32+offset); got != 1 {
		t.Fatalf("solid-dups packed region reads starting inside range = %d, want 1", got)
	}
	if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.PeakActive != 1 || st.PeakRetained != 1 {
		t.Fatalf("unexpected final limiter stats: %+v", st)
	}
}

func TestAdmissionExtractCacheAcquireRequestVisitAndBoundedWait(t *testing.T) {
	cbrDirect := mustReadFixture(t, "../rar/testdata/non-solid-compressed.cbr")
	cb7SolidZstd := mustReadFixture(t, "../sevenzip/testdata/solid-zstd.cb7")
	cb7SolidDeflate := mustReadFixture(t, "../sevenzip/testdata/solid-deflate.cb7")

	t.Run("queued-acquire-unblocks-on-stream-close", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
			Capacity:    1,
			MaxWaiters:  1,
			WaitTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := extractcache.NewService(extractcache.Options{
			RootDir:  filepath.Join(t.TempDir(), "extract"),
			MaxBytes: 1 << 20,
			Workers:  1,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = svc.Close() })
		if err := svc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}

		cbrStream, err := lim.OpenMember(t.Context(), rar.Format(), bytes.NewReader(cbrDirect), int64(len(cbrDirect)), 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cbrStream.Close() })
		rev, _ := mustRevision(t, sevenzip.FormatName, cb7SolidZstd)

		type acquireOutcome struct {
			lease *extractcache.Lease
			err   error
		}
		done := make(chan acquireOutcome, 1)
		go func() {
			lease, err := svc.Acquire(t.Context(), extractcache.AcquireRequest{
				Revision: rev,
				Visit:    lim.SequentialVisitor(sevenzip.Format()),
				OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
					return &countingSourceHandle{Reader: bytes.NewReader(cb7SolidZstd)}, int64(len(cb7SolidZstd)), nil
				},
			})
			done <- acquireOutcome{lease, err}
		}()

		waitUntilOrDone(t, func() bool { return lim.Stats().Waiting == 1 }, done, "extractcache job queued on limiter")
		if err := cbrStream.Close(); err != nil {
			t.Fatal(err)
		}
		res := recvBounded(t, done, "queued Acquire completion")
		if res.err != nil {
			t.Fatalf("queued Acquire failed: %v", res.err)
		}
		defer func() { _ = res.lease.Close() }()
		if len(res.lease.Entries()) != 8 {
			t.Fatalf("solid-zstd entries = %d, want 8", len(res.lease.Entries()))
		}
		if st := lim.Stats(); st.Active != 0 || st.Waiting != 0 || st.Retained != 0 {
			t.Fatalf("unexpected limiter stats: %+v", st)
		}
	})

	t.Run("bounded-wait-timeout-publishes-nothing", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
			Capacity:    1,
			MaxWaiters:  1,
			WaitTimeout: 40 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		var cb7Visits atomic.Int64
		svc, err := extractcache.NewService(extractcache.Options{
			RootDir:  filepath.Join(t.TempDir(), "extract"),
			MaxBytes: 1 << 20,
			Workers:  1,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = svc.Close() })
		if err := svc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}

		cbrStream, err := lim.OpenMember(t.Context(), rar.Format(), bytes.NewReader(cbrDirect), int64(len(cbrDirect)), 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cbrStream.Close() })
		rev, key := mustRevision(t, sevenzip.FormatName, cb7SolidDeflate)
		cb7Fmt := countedFormat(sevenzip.Format(), &cb7Visits)
		_, err = svc.Acquire(t.Context(), extractcache.AcquireRequest{
			Revision: rev,
			Visit:    lim.SequentialVisitor(cb7Fmt),
			OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
				return &countingSourceHandle{Reader: bytes.NewReader(cb7SolidDeflate)}, int64(len(cb7SolidDeflate)), nil
			},
		})
		if !errors.Is(err, container.ErrDecoderWaitTimeout) || !errors.Is(err, container.ErrDecoderBusy) || errors.Is(err, container.ErrCorrupt) {
			t.Fatalf("timeout Acquire err = %v, want ErrDecoderWaitTimeout only", err)
		}
		if cb7Visits.Load() != 0 {
			t.Fatalf("timed-out Acquire invoked visitor %d times", cb7Visits.Load())
		}
		assertNoCacheEntry(t, svc, key)
		if u := svc.Budget().Usage(); u.ReservedBytes != 0 || u.CommittedBytes != 0 {
			t.Fatalf("budget leaked on wait timeout: %+v", u)
		}
		if err := cbrStream.Close(); err != nil {
			t.Fatal(err)
		}
		lease, err := svc.Acquire(t.Context(), extractcache.AcquireRequest{
			Revision: rev,
			Visit:    lim.SequentialVisitor(cb7Fmt),
			OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
				return &countingSourceHandle{Reader: bytes.NewReader(cb7SolidDeflate)}, int64(len(cb7SolidDeflate)), nil
			},
		})
		if err != nil {
			t.Fatalf("follow-up Acquire failed: %v", err)
		}
		_ = lease.Close()
	})
}

func TestAdmissionExtractCacheMixedCapacityTwoAndFailureCleanup(t *testing.T) {
	cb7Direct := mustReadFixture(t, "../sevenzip/testdata/direct-lzma-encoded.cb7")
	cbrSolidDup := mustReadFixture(t, "../rar/testdata/solid-duplicates.cbr")
	cb7SolidDeflate := mustReadFixture(t, "../sevenzip/testdata/solid-deflate.cb7")

	t.Run("capacity-2-mixed-direct-and-extract", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
			Capacity:    2,
			MaxWaiters:  2,
			WaitTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := extractcache.NewService(extractcache.Options{
			RootDir:  filepath.Join(t.TempDir(), "extract"),
			MaxBytes: 1 << 20,
			Workers:  2,
			Visitors: map[string]container.SequentialVisitor{
				rar.FormatName: lim.SequentialVisitor(rar.Format()),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = svc.Close() })
		if err := svc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}

		cb7Stream, err := lim.OpenMember(t.Context(), sevenzip.Format(), bytes.NewReader(cb7Direct), int64(len(cb7Direct)), 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cb7Stream.Close() })
		rev, _ := mustRevision(t, rar.FormatName, cbrSolidDup)
		lease, err := svc.Acquire(t.Context(), extractcache.AcquireRequest{
			Revision: rev,
			OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
				return &countingSourceHandle{Reader: bytes.NewReader(cbrSolidDup)}, int64(len(cbrSolidDup)), nil
			},
		})
		if err != nil {
			t.Fatalf("concurrent Acquire under capacity 2 failed: %v", err)
		}
		if st := lim.Stats(); st.PeakActive != 2 || st.PeakRetained != 1 || st.Active != 1 || st.Retained != 1 {
			t.Fatalf("unexpected stats during held CB7 + completed CBR extract: %+v", st)
		}
		_ = lease.Close()
		if err := cb7Stream.Close(); err != nil {
			t.Fatal(err)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("unexpected final stats: %+v", st)
		}
	})

	t.Run("mid-visit-budget-failure-and-shutdown-release-permit", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Mid-visit budget failure (MaxBytes: 10 < solid-deflate total 12 bytes).
		smallSvc, err := extractcache.NewService(extractcache.Options{
			RootDir:  filepath.Join(t.TempDir(), "extract-small"),
			MaxBytes: 10,
			Workers:  1,
			Visitors: map[string]container.SequentialVisitor{
				sevenzip.FormatName: lim.SequentialVisitor(sevenzip.Format()),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = smallSvc.Close() })
		if err := smallSvc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		rev, key := mustRevision(t, sevenzip.FormatName, cb7SolidDeflate)
		_, err = smallSvc.Acquire(t.Context(), extractcache.AcquireRequest{
			Revision: rev,
			OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
				return &countingSourceHandle{Reader: bytes.NewReader(cb7SolidDeflate)}, int64(len(cb7SolidDeflate)), nil
			},
		})
		if !errors.Is(err, extractcache.ErrExtractionLimit) {
			t.Fatalf("over-budget Acquire err = %v, want ErrExtractionLimit", err)
		}
		assertNoCacheEntry(t, smallSvc, key)
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked after budget failure: %+v", st)
		}

		// Mid-visit shutdown releases permit and publishes nothing.
		entered := make(chan struct{})
		releaseVisitor := make(chan struct{})
		var unlockOnce sync.Once
		unlockVisitor := func() { unlockOnce.Do(func() { close(releaseVisitor) }) }
		pauseFmt := container.Format{
			Name:  sevenzip.FormatName,
			Sniff: sevenzip.Sniff,
			Open:  sevenzip.Open,
			VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
				return sevenzip.VisitSolid(ctx, ra, size, maxBytes, func(e container.Entry, r io.Reader) error {
					select {
					case <-entered:
					default:
						close(entered)
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-releaseVisitor:
						return errors.New("test cleanup abort")
					}
				})
			},
		}
		stopSvc, err := extractcache.NewService(extractcache.Options{
			RootDir:  filepath.Join(t.TempDir(), "extract-stop"),
			MaxBytes: 1 << 20,
			Workers:  1,
			Visitors: map[string]container.SequentialVisitor{
				sevenzip.FormatName: lim.SequentialVisitor(pauseFmt),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		// LIFO cleanup order: unlockVisitor runs before stopSvc.Close waits on worker shutdown.
		t.Cleanup(func() { _ = stopSvc.Close() })
		t.Cleanup(unlockVisitor)
		if err := stopSvc.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		errCh := make(chan error, 1)
		go func() {
			_, err := stopSvc.Acquire(t.Context(), extractcache.AcquireRequest{
				Revision: rev,
				OpenSource: func(context.Context) (extractcache.SourceHandle, int64, error) {
					return &countingSourceHandle{Reader: bytes.NewReader(cb7SolidDeflate)}, int64(len(cb7SolidDeflate)), nil
				},
			})
			errCh <- err
		}()
		waitTimer := time.NewTimer(testWaitTimeout)
		select {
		case <-entered:
		case err := <-errCh:
			waitTimer.Stop()
			t.Fatalf("Acquire exited before entering visitor: %v", err)
		case <-waitTimer.C:
			t.Fatal("timed out waiting for paused visitor entry")
		}
		waitTimer.Stop()
		if st := lim.Stats(); st.Active != 1 {
			t.Fatalf("expected active=1 while paused in visitor, got %+v", st)
		}
		stopSvc.Stop()
		if err := recvBounded(t, errCh, "shutdown Acquire error"); !errors.Is(err, extractcache.ErrShutdown) {
			t.Fatalf("shutdown Acquire err = %v, want ErrShutdown", err)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked after shutdown: %+v", st)
		}
		assertNoCacheEntry(t, stopSvc, key)
		unlockVisitor()
		_ = stopSvc.Close()

		// Healthy follow-up succeeds on the shared limiter.
		if _, err := lim.InspectDirect(t.Context(), rar.Format(), bytes.NewReader(mustReadFixture(t, "../rar/testdata/non-solid-control.cbr")), int64(len(mustReadFixture(t, "../rar/testdata/non-solid-control.cbr")))); err != nil {
			t.Fatalf("healthy follow-up after failures failed: %v", err)
		}
	})
}
