package container_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
)

type fakeAdmissionReader struct {
	format      string
	entries     []container.Entry
	pages       []container.Entry
	comicInfo   container.Entry
	hasComic    bool
	diagnostics container.Diagnostics
	openFn      func(index int) (io.ReadCloser, error)
	closeFn     func() error
	closes      atomic.Int64
}

func (r *fakeAdmissionReader) Format() string { return r.format }
func (r *fakeAdmissionReader) Entries() []container.Entry {
	out := make([]container.Entry, len(r.entries))
	for i, e := range r.entries {
		out[i] = e.Clone()
	}
	return out
}
func (r *fakeAdmissionReader) Pages() []container.Entry {
	out := make([]container.Entry, len(r.pages))
	for i, e := range r.pages {
		out[i] = e.Clone()
	}
	return out
}
func (r *fakeAdmissionReader) ComicInfo() (container.Entry, bool) {
	return r.comicInfo.Clone(), r.hasComic
}
func (r *fakeAdmissionReader) Diagnostics() container.Diagnostics {
	d := r.diagnostics
	d.ImageCodecs = append([]string(nil), d.ImageCodecs...)
	return d
}
func (r *fakeAdmissionReader) Open(index int) (io.ReadCloser, error) {
	if r.openFn != nil {
		return r.openFn(index)
	}
	return &fakeAdmissionStream{data: []byte("hello world")}, nil
}
func (r *fakeAdmissionReader) Close() error {
	r.closes.Add(1)
	if r.closeFn != nil {
		return r.closeFn()
	}
	return nil
}

type fakeAdmissionStream struct {
	data    []byte
	pos     int
	readFn  func([]byte) (int, error)
	closeFn func() error
	closes  atomic.Int64
}

func (s *fakeAdmissionStream) Read(p []byte) (int, error) {
	if s.readFn != nil {
		return s.readFn(p)
	}
	if s.pos >= len(s.data) {
		return 0, io.EOF
	}
	n := copy(p, s.data[s.pos:])
	s.pos += n
	return n, nil
}

func (s *fakeAdmissionStream) Close() error {
	s.closes.Add(1)
	if s.closeFn != nil {
		return s.closeFn()
	}
	return nil
}

func newFakeAdmissionFormat(
	name string,
	openCalls, listCalls, visitCalls *atomic.Int64,
	openReader func(io.ReaderAt, int64) (container.ContainerReader, error),
	listFn func(context.Context, io.ReaderAt, int64) ([]container.Entry, error),
	visitFn func(context.Context, io.ReaderAt, int64, int64, container.MemberVisitor) error,
) container.Format {
	return container.Format{
		Name:  name,
		Sniff: func([]byte) bool { return true },
		Open: func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
			if openCalls != nil {
				openCalls.Add(1)
			}
			if openReader != nil {
				return openReader(ra, size)
			}
			return &fakeAdmissionReader{
				format:  name,
				entries: []container.Entry{{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 11}},
				pages:   []container.Entry{{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 11}},
			}, nil
		},
		ListSolid: func(ctx context.Context, ra io.ReaderAt, size int64) ([]container.Entry, error) {
			if listCalls != nil {
				listCalls.Add(1)
			}
			if listFn != nil {
				return listFn(ctx, ra, size)
			}
			return []container.Entry{{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 5}}, nil
		},
		VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
			if visitCalls != nil {
				visitCalls.Add(1)
			}
			if visitFn != nil {
				return visitFn(ctx, ra, size, maxBytes, visit)
			}
			return visit(container.Entry{Index: 0, NameBytes: []byte("1.png"), Name: "1.png", Size: 5}, bytes.NewReader([]byte("hello")))
		},
	}
}

func assertBusyDistinct(t *testing.T, err error, want error) {
	t.Helper()
	if !errors.Is(err, want) || !errors.Is(err, container.ErrDecoderBusy) {
		t.Fatalf("err = %v, want %v (and ErrDecoderBusy)", err, want)
	}
	for _, other := range []error{
		container.ErrCorrupt,
		container.ErrUnsupported,
		container.ErrExtractionRequired,
		container.ErrEncrypted,
		container.ErrExtractionLimit,
		container.ErrUnknownFormat,
		context.Canceled,
		context.DeadlineExceeded,
	} {
		if errors.Is(err, other) {
			t.Fatalf("busy error %v must not match %v", err, other)
		}
	}
}

const testWaitTimeout = 2 * time.Second

func waitForCondition(t *testing.T, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(testWaitTimeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func waitConditionOrErr(t *testing.T, fn func() bool, errCh <-chan error, msg string) {
	t.Helper()
	deadline := time.Now().Add(testWaitTimeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		select {
		case err := <-errCh:
			t.Fatalf("goroutine exited early waiting for %s: %v", msg, err)
		case <-time.After(2 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func waitSignalOrDone(t *testing.T, sig <-chan struct{}, done <-chan struct{}, msg string) {
	t.Helper()
	timer := time.NewTimer(testWaitTimeout)
	defer timer.Stop()
	select {
	case <-sig:
	case <-done:
		t.Fatalf("goroutines finished before signaling: %s", msg)
	case <-timer.C:
		t.Fatalf("timed out waiting for: %s", msg)
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	timer := time.NewTimer(testWaitTimeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for: %s", msg)
	}
}

func recvErr(t *testing.T, ch <-chan error, msg string) error {
	t.Helper()
	timer := time.NewTimer(testWaitTimeout)
	defer timer.Stop()
	select {
	case err := <-ch:
		return err
	case <-timer.C:
		t.Fatalf("timed out waiting for error from: %s", msg)
		return nil
	}
}

func waitGroupBounded(t *testing.T, wg *sync.WaitGroup, msg string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	waitSignal(t, done, msg)
}

func TestAdmissionConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     container.DecoderLimiterConfig
		wantErr bool
	}{
		{"zero-capacity", container.DecoderLimiterConfig{Capacity: 0}, true},
		{"negative-capacity", container.DecoderLimiterConfig{Capacity: -1}, true},
		{"negative-waiters", container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: -1}, true},
		{"negative-timeout", container.DecoderLimiterConfig{Capacity: 1, WaitTimeout: -time.Millisecond}, true},
		{"waiters-without-timeout", container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: 2, WaitTimeout: 0}, true},
		{"timeout-without-waiters", container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: 0, WaitTimeout: time.Millisecond}, true},
		{"immediate-refusal-cap1", container.DecoderLimiterConfig{Capacity: 1}, false},
		{"immediate-refusal-cap2", container.DecoderLimiterConfig{Capacity: 2}, false},
		{"bounded-wait", container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 3, WaitTimeout: 50 * time.Millisecond}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lim, err := container.NewDecoderLimiter(tc.cfg)
			if tc.wantErr {
				if !errors.Is(err, container.ErrInvalidAdmissionConfig) || lim != nil {
					t.Fatalf("NewDecoderLimiter(%+v) = (%v, %v), want ErrInvalidAdmissionConfig", tc.cfg, lim, err)
				}
				return
			}
			if err != nil || lim == nil {
				t.Fatalf("NewDecoderLimiter(%+v) = (%v, %v), want limiter", tc.cfg, lim, err)
			}
			if lim.Capacity() != tc.cfg.Capacity {
				t.Fatalf("Capacity() = %d, want %d", lim.Capacity(), tc.cfg.Capacity)
			}
		})
	}

	var nilLim *container.DecoderLimiter
	if nilLim.Capacity() != 0 || nilLim.Stats() != (container.DecoderLimiterStats{}) {
		t.Fatalf("nil limiter stats/capacity should be zero")
	}
	var openCalls, listCalls, visitCalls atomic.Int64
	fmtFake := newFakeAdmissionFormat("fake", &openCalls, &listCalls, &visitCalls, nil, nil, nil)
	src := bytes.NewReader([]byte("x"))
	noopVisit := func(container.Entry, io.Reader) error { return nil }

	if _, err := nilLim.InspectDirect(context.Background(), fmtFake, src, 1); !errors.Is(err, container.ErrInvalidAdmissionConfig) {
		t.Fatalf("nil InspectDirect err = %v", err)
	}
	if _, err := nilLim.OpenMember(context.Background(), fmtFake, src, 1, 0); !errors.Is(err, container.ErrInvalidAdmissionConfig) {
		t.Fatalf("nil OpenMember err = %v", err)
	}
	if _, err := nilLim.ListSolid(context.Background(), fmtFake, src, 1); !errors.Is(err, container.ErrInvalidAdmissionConfig) {
		t.Fatalf("nil ListSolid err = %v", err)
	}
	if err := nilLim.VisitSolid(context.Background(), fmtFake, src, 1, 1, noopVisit); !errors.Is(err, container.ErrInvalidAdmissionConfig) {
		t.Fatalf("nil VisitSolid err = %v", err)
	}

	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := lim.InspectDirect(nil, fmtFake, src, 1); err == nil { //nolint:staticcheck // intentionally testing nil context guard
		t.Fatal("expected error for nil context")
	}
	if _, err := lim.InspectDirect(canceledCtx, fmtFake, src, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled InspectDirect err = %v", err)
	}
	if _, err := lim.InspectDirect(context.Background(), container.Format{Name: "no-open"}, src, 1); !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("missing Open err = %v", err)
	}
	if _, err := lim.InspectDirect(context.Background(), fmtFake, nil, 1); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("nil source err = %v", err)
	}
	if _, err := lim.InspectDirect(context.Background(), fmtFake, src, -1); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("negative size err = %v", err)
	}
	if _, err := lim.OpenMember(context.Background(), fmtFake, src, 1, -1); !errors.Is(err, container.ErrEntryNotFound) {
		t.Fatalf("negative index err = %v", err)
	}
	if _, err := lim.ListSolid(context.Background(), container.Format{Name: "no-list"}, src, 1); !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("missing ListSolid err = %v", err)
	}
	if err := lim.VisitSolid(context.Background(), container.Format{Name: "no-visit"}, src, 1, 1, noopVisit); !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("missing VisitSolid err = %v", err)
	}
	if openCalls.Load() != 0 || listCalls.Load() != 0 || visitCalls.Load() != 0 || lim.Stats().TotalGrants != 0 {
		t.Fatalf("invalid calls must not acquire permit or invoke constructors: open=%d list=%d visit=%d stats=%+v",
			openCalls.Load(), listCalls.Load(), visitCalls.Load(), lim.Stats())
	}
}

func TestAdmissionCapacityOneAndTwoImmediateRefusal(t *testing.T) {
	for _, capacity := range []int{1, 2} {
		t.Run(string(rune('0'+capacity)), func(t *testing.T) {
			lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: capacity})
			if err != nil {
				t.Fatal(err)
			}
			var openCalls, listCalls, visitCalls atomic.Int64
			fmtFake := newFakeAdmissionFormat("fake", &openCalls, &listCalls, &visitCalls, nil, nil, nil)
			src := bytes.NewReader([]byte("archive"))

			streams := make([]io.ReadCloser, 0, capacity)
			for range capacity {
				rc, err := lim.OpenMember(context.Background(), fmtFake, src, 7, 0)
				if err != nil {
					t.Fatalf("OpenMember failed under capacity %d: %v", capacity, err)
				}
				streams = append(streams, rc)
			}
			st := lim.Stats()
			if st.Active != capacity || st.Retained != capacity || st.PeakActive != capacity || st.PeakRetained != capacity {
				t.Fatalf("stats while full = %+v, want active/retained/peaks=%d", st, capacity)
			}

			beforeOpen := openCalls.Load()
			_, err = lim.InspectDirect(context.Background(), fmtFake, src, 7)
			assertBusyDistinct(t, err, container.ErrDecoderSaturated)
			_, err = lim.OpenMember(context.Background(), fmtFake, src, 7, 0)
			assertBusyDistinct(t, err, container.ErrDecoderSaturated)
			_, err = lim.ListSolid(context.Background(), fmtFake, src, 7)
			assertBusyDistinct(t, err, container.ErrDecoderSaturated)
			err = lim.VisitSolid(context.Background(), fmtFake, src, 7, 64, func(container.Entry, io.Reader) error { return nil })
			assertBusyDistinct(t, err, container.ErrDecoderSaturated)

			if openCalls.Load() != beforeOpen || listCalls.Load() != 0 || visitCalls.Load() != 0 {
				t.Fatalf("refused calls invoked constructors: open=%d (was %d) list=%d visit=%d",
					openCalls.Load(), beforeOpen, listCalls.Load(), visitCalls.Load())
			}
			if lim.Stats().TotalRefused != 4 {
				t.Fatalf("TotalRefused = %d, want 4", lim.Stats().TotalRefused)
			}

			for _, rc := range streams {
				if err := rc.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}
			st = lim.Stats()
			if st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
				t.Fatalf("stats after close = %+v, want zeros", st)
			}
			if _, err := lim.InspectDirect(context.Background(), fmtFake, src, 7); err != nil {
				t.Fatalf("follow-up InspectDirect failed: %v", err)
			}
		})
	}
}

func TestAdmissionBoundedWaitQueueTimeoutAndCancellation(t *testing.T) {
	t.Run("fifo-queue-bound-and-cancel", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
			Capacity:    1,
			MaxWaiters:  2,
			WaitTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		var openCalls, listCalls atomic.Int64
		fmtFake := newFakeAdmissionFormat("fake", &openCalls, &listCalls, nil, nil, nil, nil)
		src := bytes.NewReader([]byte("archive"))

		holder, err := lim.OpenMember(context.Background(), fmtFake, src, 7, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = holder.Close() })

		ctx1, cancel1 := context.WithCancel(context.Background())
		defer cancel1()
		err1Ch := make(chan error, 1)
		go func() {
			_, err := lim.ListSolid(ctx1, fmtFake, src, 7)
			err1Ch <- err
		}()
		waitConditionOrErr(t, func() bool { return lim.Stats().Waiting == 1 }, err1Ch, "first waiter queued")

		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		err2Ch := make(chan error, 1)
		go func() {
			_, err := lim.ListSolid(ctx2, fmtFake, src, 7)
			err2Ch <- err
		}()
		waitConditionOrErr(t, func() bool { return lim.Stats().Waiting == 2 }, err2Ch, "second waiter queued")

		// Third waiter exceeds MaxWaiters and must fail immediately.
		_, err = lim.ListSolid(context.Background(), fmtFake, src, 7)
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)

		// Cancel first queued waiter.
		cancel1()
		if err := recvErr(t, err1Ch, "first waiter cancel"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter err = %v, want context.Canceled", err)
		}
		waitForCondition(t, func() bool { return lim.Stats().Waiting == 1 }, "first waiter removed")
		if listCalls.Load() != 0 {
			t.Fatalf("canceled/refused waiters invoked ListSolid %d times", listCalls.Load())
		}

		// Releasing holder unblocks second waiter cleanly.
		if err := holder.Close(); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, err2Ch, "second waiter grant"); err != nil {
			t.Fatalf("second waiter err = %v, want nil", err)
		}
		st := lim.Stats()
		if st.Active != 0 || st.Retained != 0 || st.Waiting != 0 || st.PeakWaiters != 2 || st.TotalCanceled != 1 || st.TotalRefused != 1 {
			t.Fatalf("unexpected stats = %+v", st)
		}
	})

	t.Run("wait-timeout-and-caller-deadline", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
			Capacity:    1,
			MaxWaiters:  2,
			WaitTimeout: 40 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		var openCalls, listCalls atomic.Int64
		fmtFake := newFakeAdmissionFormat("fake", &openCalls, &listCalls, nil, nil, nil, nil)
		src := bytes.NewReader([]byte("archive"))

		holder, err := lim.OpenMember(context.Background(), fmtFake, src, 7, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, err = lim.ListSolid(context.Background(), fmtFake, src, 7)
		assertBusyDistinct(t, err, container.ErrDecoderWaitTimeout)

		shortCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()
		_, err = lim.ListSolid(shortCtx, fmtFake, src, 7)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, container.ErrDecoderBusy) {
			t.Fatalf("caller deadline err = %v, want context.DeadlineExceeded only", err)
		}
		if listCalls.Load() != 0 {
			t.Fatalf("timed-out waiters invoked ListSolid %d times", listCalls.Load())
		}
		if err := holder.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := lim.ListSolid(context.Background(), fmtFake, src, 7); err != nil {
			t.Fatalf("follow-up ListSolid failed: %v", err)
		}
		if st := lim.Stats(); st.TotalTimedOut != 1 || st.TotalCanceled != 1 || st.Active != 0 {
			t.Fatalf("unexpected stats = %+v", st)
		}
	})
}

func TestAdmissionReleaseOnEveryErrorAndClosePath(t *testing.T) {
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	src := bytes.NewReader([]byte("archive"))
	sentinelOpen := errors.New("boom open")
	sentinelMember := errors.New("boom member")
	sentinelStreamClose := errors.New("boom stream close")
	sentinelReaderClose := errors.New("boom reader close")
	sentinelList := errors.New("boom list")
	sentinelVisit := errors.New("boom visit")

	// 1. format.Open failure releases permit.
	failOpenFmt := newFakeAdmissionFormat("fail-open", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
		return nil, sentinelOpen
	}, nil, nil)
	if _, err := lim.OpenMember(context.Background(), failOpenFmt, src, 7, 0); !errors.Is(err, sentinelOpen) {
		t.Fatalf("open error = %v, want sentinelOpen", err)
	}

	// 2. r.Open failure closes reader before releasing permit.
	var readerClosed atomic.Bool
	failMemberFmt := newFakeAdmissionFormat("fail-member", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
		return &fakeAdmissionReader{
			format: "fail-member",
			openFn: func(int) (io.ReadCloser, error) { return nil, sentinelMember },
			closeFn: func() error {
				if lim.Stats().Active != 1 {
					t.Error("permit released before reader.Close on r.Open failure")
				}
				readerClosed.Store(true)
				return nil
			},
		}, nil
	}, nil, nil)
	if _, err := lim.OpenMember(context.Background(), failMemberFmt, src, 7, 0); !errors.Is(err, sentinelMember) || !readerClosed.Load() {
		t.Fatalf("fail member err=%v readerClosed=%v", err, readerClosed.Load())
	}

	// 3. Partial read, close gate proves permit held during Close, joined close errors,
	//    concurrent double Close calls underlying Close exactly once, post-close Read returns fs.ErrClosed.
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})
	var unlockOnce sync.Once
	unlockClose := func() { unlockOnce.Do(func() { close(releaseClose) }) }
	var fakeR *fakeAdmissionReader
	var fakeS *fakeAdmissionStream
	gatedFmt := newFakeAdmissionFormat("gated", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
		fakeS = &fakeAdmissionStream{
			data:    []byte("hello world"),
			closeFn: func() error { return sentinelStreamClose },
		}
		fakeR = &fakeAdmissionReader{
			format: "gated",
			openFn: func(int) (io.ReadCloser, error) { return fakeS, nil },
			closeFn: func() error {
				close(closeEntered)
				<-releaseClose
				return sentinelReaderClose
			},
		}
		return fakeR, nil
	}, nil, nil)
	rc, err := lim.OpenMember(context.Background(), gatedFmt, src, 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	var partial [3]byte
	if n, err := rc.Read(partial[:]); err != nil || string(partial[:n]) != "hel" {
		unlockClose()
		_ = rc.Close()
		t.Fatalf("partial read = (%q, %v), want hel", partial[:n], err)
	}
	var wg sync.WaitGroup
	closersDone := make(chan struct{})
	errs := make([]error, 8)
	for i := range errs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = rc.Close()
		}(i)
	}
	go func() {
		wg.Wait()
		close(closersDone)
	}()
	// LIFO: unlockClose runs before waiting on closersDone so t.Fatalf never strands goroutines.
	defer waitSignal(t, closersDone, "gated closers finished")
	defer unlockClose()

	waitSignalOrDone(t, closeEntered, closersDone, "reader.Close entered")
	if st := lim.Stats(); st.Active != 1 || st.Retained != 1 {
		t.Fatalf("permit released while reader.Close blocked: %+v", st)
	}
	if _, err := lim.ListSolid(context.Background(), gatedFmt, src, 7); !errors.Is(err, container.ErrDecoderSaturated) {
		t.Fatalf("expected saturation during blocked close, got %v", err)
	}
	unlockClose()
	waitSignal(t, closersDone, "gated closers completed")
	for i, ce := range errs {
		if !errors.Is(ce, sentinelStreamClose) || !errors.Is(ce, sentinelReaderClose) {
			t.Fatalf("close[%d] = %v, want joined stream+reader errors", i, ce)
		}
	}
	if fakeS.closes.Load() != 1 || fakeR.closes.Load() != 1 {
		t.Fatalf("closes stream=%d reader=%d, want 1 each", fakeS.closes.Load(), fakeR.closes.Load())
	}
	if _, err := rc.Read(partial[:]); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("post-close Read err = %v, want fs.ErrClosed", err)
	}

	// 4. InspectDirect close error preserved and permit released.
	inspectCloseErrFmt := newFakeAdmissionFormat("inspect-close-err", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
		return &fakeAdmissionReader{
			format: "inspect-close-err",
			closeFn: func() error {
				// Stats call inside Close proves no lock held around decoder cleanup.
				if lim.Stats().Active != 1 {
					t.Error("expected active=1 during InspectDirect Close")
				}
				return sentinelReaderClose
			},
		}, nil
	}, nil, nil)
	if _, err := lim.InspectDirect(context.Background(), inspectCloseErrFmt, src, 7); !errors.Is(err, sentinelReaderClose) {
		t.Fatalf("InspectDirect close err = %v, want sentinelReaderClose", err)
	}

	// 5. ListSolid error and VisitSolid callback error / early stop release permit and hold no lock.
	errFmt := newFakeAdmissionFormat("errs", nil, nil, nil, nil,
		func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) {
			if lim.Stats().Active != 1 {
				t.Error("expected active=1 inside ListSolid")
			}
			return nil, sentinelList
		},
		func(_ context.Context, _ io.ReaderAt, _, _ int64, visit container.MemberVisitor) error {
			if lim.Stats().Active != 1 {
				t.Error("expected active=1 inside VisitSolid")
			}
			return visit(container.Entry{Index: 0, NameBytes: []byte("a"), Size: 1}, bytes.NewReader([]byte("a")))
		},
	)
	if _, err := lim.ListSolid(context.Background(), errFmt, src, 7); !errors.Is(err, sentinelList) {
		t.Fatalf("ListSolid err = %v, want sentinelList", err)
	}
	if err := lim.VisitSolid(context.Background(), errFmt, src, 7, 16, func(container.Entry, io.Reader) error {
		if lim.Stats().Active != 1 {
			t.Error("expected active=1 inside visitor callback")
		}
		return sentinelVisit
	}); !errors.Is(err, sentinelVisit) {
		t.Fatalf("VisitSolid err = %v, want sentinelVisit", err)
	}

	if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("leaked permit after errors: %+v", st)
	}
}

func TestAdmissionConcurrentRaceStress(t *testing.T) {
	const capacity = 2
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    capacity,
		MaxWaiters:  4,
		WaitTimeout: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	var inflight atomic.Int64
	var maxSeen atomic.Int64
	track := func() func() {
		cur := inflight.Add(1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		return func() { inflight.Add(-1) }
	}

	fmtFake := newFakeAdmissionFormat("stress", nil, nil, nil,
		func(io.ReaderAt, int64) (container.ContainerReader, error) {
			done := track()
			return &fakeAdmissionReader{
				format: "stress",
				openFn: func(int) (io.ReadCloser, error) {
					return &fakeAdmissionStream{data: []byte("stress-payload")}, nil
				},
				closeFn: func() error {
					done()
					return nil
				},
			}, nil
		},
		func(ctx context.Context, _ io.ReaderAt, _ int64) ([]container.Entry, error) {
			done := track()
			defer done()
			time.Sleep(time.Millisecond)
			return []container.Entry{{Index: 0, NameBytes: []byte("a"), Size: 1}}, ctx.Err()
		},
		func(ctx context.Context, _ io.ReaderAt, _, _ int64, visit container.MemberVisitor) error {
			done := track()
			defer done()
			time.Sleep(time.Millisecond)
			return visit(container.Entry{Index: 0, NameBytes: []byte("a"), Size: 1}, bytes.NewReader([]byte("x")))
		},
	)
	src := bytes.NewReader([]byte("archive"))

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				ctx := context.Background()
				var cancel context.CancelFunc
				if (id+i)%5 == 0 {
					ctx, cancel = context.WithTimeout(ctx, 3*time.Millisecond)
				}
				switch (id + i) % 4 {
				case 0:
					_, _ = lim.InspectDirect(ctx, fmtFake, src, 7)
				case 1:
					rc, err := lim.OpenMember(ctx, fmtFake, src, 7, 0)
					if err == nil {
						var buf [4]byte
						_, _ = rc.Read(buf[:])
						var cwg sync.WaitGroup
						for range 2 {
							cwg.Add(1)
							go func() {
								defer cwg.Done()
								_ = rc.Close()
							}()
						}
						cwg.Wait()
					}
				case 2:
					_, _ = lim.ListSolid(ctx, fmtFake, src, 7)
				case 3:
					_ = lim.VisitSolid(ctx, fmtFake, src, 7, 64, func(_ container.Entry, r io.Reader) error {
						_, err := io.ReadAll(r)
						return err
					})
				}
				if cancel != nil {
					cancel()
				}
			}
		}(g)
	}
	waitGroupBounded(t, &wg, "race stress workers finished")

	st := lim.Stats()
	if maxSeen.Load() > capacity {
		t.Fatalf("decoder inflight peak = %d, exceeded capacity %d", maxSeen.Load(), capacity)
	}
	if st.Active != 0 || st.Waiting != 0 || st.Retained != 0 || st.PeakActive > capacity {
		t.Fatalf("unexpected final stats = %+v", st)
	}
	if _, err := lim.InspectDirect(context.Background(), fmtFake, src, 7); err != nil {
		t.Fatalf("healthy follow-up failed: %v", err)
	}
}

func TestAdmissionInFlightReadBlocksCloseAndRetainsPermit(t *testing.T) {
	setup := func(t *testing.T, cfg container.DecoderLimiterConfig) (
		lim *container.DecoderLimiter,
		fmtFake container.Format,
		openCalls *atomic.Int64,
		rc io.ReadCloser,
		fakeR *fakeAdmissionReader,
		fakeS *fakeAdmissionStream,
		readErrCh <-chan error,
		closersDone <-chan struct{},
		closeErrs []error,
		unlockRead func(),
	) {
		t.Helper()
		var err error
		lim, err = container.NewDecoderLimiter(cfg)
		if err != nil {
			t.Fatal(err)
		}
		openCalls = &atomic.Int64{}
		entered := make(chan struct{})
		var enteredOnce sync.Once
		release := make(chan struct{})
		var releaseOnce sync.Once
		unlockRead = func() { releaseOnce.Do(func() { close(release) }) }

		sentinelClose := errors.New("stream close err")
		var blockedFirst atomic.Bool
		fakeS = &fakeAdmissionStream{
			readFn: func(p []byte) (int, error) {
				if blockedFirst.CompareAndSwap(false, true) {
					enteredOnce.Do(func() { close(entered) })
					<-release
					return copy(p, "ok"), nil
				}
				return 0, nil
			},
			closeFn: func() error { return sentinelClose },
		}
		fakeR = &fakeAdmissionReader{
			format: "overlap",
			openFn: func(int) (io.ReadCloser, error) { return fakeS, nil },
		}
		fmtFake = newFakeAdmissionFormat("overlap", openCalls, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
			if openCalls.Load() == 1 {
				return fakeR, nil
			}
			return &fakeAdmissionReader{format: "overlap"}, nil
		}, nil, nil)

		rc, err = lim.OpenMember(context.Background(), fmtFake, bytes.NewReader([]byte("x")), 1, 0)
		if err != nil {
			t.Fatal(err)
		}

		rErr := make(chan error, 1)
		var readWG sync.WaitGroup
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			var buf [4]byte
			n, err := rc.Read(buf[:])
			if err == nil && string(buf[:n]) != "ok" {
				rErr <- errors.New("unexpected read payload")
				return
			}
			rErr <- err
		}()

		cDone := make(chan struct{})
		closeErrs = make([]error, 4)
		var closeWG sync.WaitGroup
		t.Cleanup(func() {
			unlockRead()
			waitGroupBounded(t, &readWG, "in-flight read cleanup")
			waitGroupBounded(t, &closeWG, "concurrent closers cleanup")
		})

		waitSignalOrDone(t, entered, nil, "in-flight Read entered")

		for i := range closeErrs {
			closeWG.Add(1)
			go func(idx int) {
				defer closeWG.Done()
				closeErrs[idx] = rc.Close()
			}(i)
		}
		go func() {
			closeWG.Wait()
			close(cDone)
		}()

		// New reads must be rejected with fs.ErrClosed once Close starts waiting.
		waitForCondition(t, func() bool {
			var probe [1]byte
			_, err := rc.Read(probe[:])
			return errors.Is(err, fs.ErrClosed)
		}, "Close entered closing state and blocked new Read")

		if fakeS.closes.Load() != 0 || fakeR.closes.Load() != 0 {
			t.Fatalf("Close ran teardown while Read was in flight: streamCloses=%d readerCloses=%d", fakeS.closes.Load(), fakeR.closes.Load())
		}
		select {
		case <-cDone:
			t.Fatal("Close returned while Read was still in flight")
		default:
		}
		if st := lim.Stats(); st.Active != 1 || st.Retained != 1 {
			t.Fatalf("permit not retained while Read in flight: %+v", st)
		}
		return lim, fmtFake, openCalls, rc, fakeR, fakeS, rErr, cDone, closeErrs, unlockRead
	}

	t.Run("immediate-refusal", func(t *testing.T) {
		lim, fmtFake, openCalls, rc, fakeR, fakeS, readErrCh, closersDone, closeErrs, unlockRead :=
			setup(t, container.DecoderLimiterConfig{Capacity: 1})

		beforeOpen := openCalls.Load()
		_, err := lim.InspectDirect(context.Background(), fmtFake, bytes.NewReader([]byte("x")), 1)
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		if openCalls.Load() != beforeOpen {
			t.Fatalf("refused InspectDirect invoked constructor")
		}

		unlockRead()
		if err := recvErr(t, readErrCh, "blocked Read"); err != nil {
			t.Fatalf("in-flight Read failed: %v", err)
		}
		waitSignal(t, closersDone, "all concurrent closers finished")
		for i, ce := range closeErrs {
			if ce == nil || ce.Error() != "stream close err" {
				t.Fatalf("close[%d] = %v, want stream close err", i, ce)
			}
		}
		if fakeS.closes.Load() != 1 || fakeR.closes.Load() != 1 {
			t.Fatalf("teardown counts stream=%d reader=%d, want 1 each", fakeS.closes.Load(), fakeR.closes.Load())
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
			t.Fatalf("unexpected stats after close: %+v", st)
		}
		var probe [1]byte
		if _, err := rc.Read(probe[:]); !errors.Is(err, fs.ErrClosed) {
			t.Fatalf("post-close Read err = %v, want fs.ErrClosed", err)
		}
		if ce := rc.Close(); ce == nil || ce.Error() != "stream close err" {
			t.Fatalf("idempotent Close err = %v, want stream close err", ce)
		}
		if _, err := lim.InspectDirect(context.Background(), fmtFake, bytes.NewReader([]byte("x")), 1); err != nil {
			t.Fatalf("healthy follow-up InspectDirect failed: %v", err)
		}
	})

	t.Run("queued-waiter", func(t *testing.T) {
		lim, fmtFake, openCalls, _, fakeR, fakeS, readErrCh, closersDone, _, unlockRead :=
			setup(t, container.DecoderLimiterConfig{Capacity: 1, MaxWaiters: 1, WaitTimeout: testWaitTimeout})

		beforeOpen := openCalls.Load()
		waiterErrCh := make(chan error, 1)
		go func() {
			_, err := lim.InspectDirect(context.Background(), fmtFake, bytes.NewReader([]byte("x")), 1)
			waiterErrCh <- err
		}()
		waitConditionOrErr(t, func() bool { return lim.Stats().Waiting == 1 }, waiterErrCh, "contending InspectDirect queued")
		if fakeR.closes.Load() != 0 || fakeS.closes.Load() != 0 || openCalls.Load() != beforeOpen {
			t.Fatalf("queued waiter proceeded before in-flight Read finished")
		}

		unlockRead()
		if err := recvErr(t, readErrCh, "blocked Read"); err != nil {
			t.Fatalf("in-flight Read failed: %v", err)
		}
		waitSignal(t, closersDone, "all concurrent closers finished")
		if err := recvErr(t, waiterErrCh, "queued InspectDirect"); err != nil {
			t.Fatalf("queued InspectDirect failed: %v", err)
		}
		if fakeS.closes.Load() != 1 || fakeR.closes.Load() != 1 {
			t.Fatalf("teardown counts stream=%d reader=%d, want 1 each", fakeS.closes.Load(), fakeR.closes.Load())
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
			t.Fatalf("unexpected stats after queued completion: %+v", st)
		}
	})
}

func TestAdmissionCleanupErrorsPreservedOnFailureAndCancel(t *testing.T) {
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	src := bytes.NewReader([]byte("archive"))
	sentinelMember := errors.New("member open failed")
	sentinelStreamClose := errors.New("stream close failed")
	sentinelReaderClose := errors.New("reader close failed")

	t.Run("open-member-failure-and-reader-close-error", func(t *testing.T) {
		var closeSawActive bool
		f := newFakeAdmissionFormat("mfail", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
			return &fakeAdmissionReader{
				format: "mfail",
				openFn: func(int) (io.ReadCloser, error) { return nil, sentinelMember },
				closeFn: func() error {
					closeSawActive = lim.Stats().Active == 1
					return sentinelReaderClose
				},
			}, nil
		}, nil, nil)
		_, err := lim.OpenMember(context.Background(), f, src, 7, 0)
		if !errors.Is(err, sentinelMember) || !errors.Is(err, sentinelReaderClose) || !closeSawActive {
			t.Fatalf("err=%v closeSawActive=%v, want sentinelMember+sentinelReaderClose with active=1", err, closeSawActive)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	t.Run("open-member-cancel-in-open-and-reader-close-error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var closeSawActive bool
		f := newFakeAdmissionFormat("ocancel", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
			cancel()
			return &fakeAdmissionReader{
				format: "ocancel",
				closeFn: func() error {
					closeSawActive = lim.Stats().Active == 1
					return sentinelReaderClose
				},
			}, nil
		}, nil, nil)
		_, err := lim.OpenMember(ctx, f, src, 7, 0)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, sentinelReaderClose) || !closeSawActive {
			t.Fatalf("err=%v closeSawActive=%v, want context.Canceled+sentinelReaderClose with active=1", err, closeSawActive)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	t.Run("open-member-cancel-in-member-open-and-both-close-errors", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var streamCloseActive, readerCloseActive bool
		f := newFakeAdmissionFormat("mcancel", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
			return &fakeAdmissionReader{
				format: "mcancel",
				openFn: func(int) (io.ReadCloser, error) {
					cancel()
					return &fakeAdmissionStream{
						closeFn: func() error {
							streamCloseActive = lim.Stats().Active == 1
							return sentinelStreamClose
						},
					}, nil
				},
				closeFn: func() error {
					readerCloseActive = lim.Stats().Active == 1
					return sentinelReaderClose
				},
			}, nil
		}, nil, nil)
		_, err := lim.OpenMember(ctx, f, src, 7, 0)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, sentinelStreamClose) || !errors.Is(err, sentinelReaderClose) || !streamCloseActive || !readerCloseActive {
			t.Fatalf("err=%v streamActive=%v readerActive=%v, want all three errors with active=1", err, streamCloseActive, readerCloseActive)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	t.Run("inspect-direct-cancel-and-reader-close-error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var closeSawActive bool
		f := newFakeAdmissionFormat("icancel", nil, nil, nil, func(io.ReaderAt, int64) (container.ContainerReader, error) {
			cancel()
			return &fakeAdmissionReader{
				format: "icancel",
				closeFn: func() error {
					closeSawActive = lim.Stats().Active == 1
					return sentinelReaderClose
				},
			}, nil
		}, nil, nil)
		_, err := lim.InspectDirect(ctx, f, src, 7)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, sentinelReaderClose) || !closeSawActive {
			t.Fatalf("err=%v closeSawActive=%v, want context.Canceled+sentinelReaderClose with active=1", err, closeSawActive)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	healthyFmt := newFakeAdmissionFormat("healthy", nil, nil, nil, nil, nil, nil)
	if _, err := lim.InspectDirect(context.Background(), healthyFmt, src, 7); err != nil {
		t.Fatalf("healthy follow-up failed: %v", err)
	}
}

type panicAdmissionReader struct {
	fakeAdmissionReader
	panicEntries bool
	panicOpen    bool
	closed       atomic.Int32
}

func (r *panicAdmissionReader) Entries() []container.Entry {
	if r.panicEntries {
		panic("synthetic Entries panic")
	}
	return r.fakeAdmissionReader.Entries()
}

func (r *panicAdmissionReader) Open(index int) (io.ReadCloser, error) {
	if r.panicOpen {
		panic("synthetic Open panic")
	}
	return r.fakeAdmissionReader.Open(index)
}

func (r *panicAdmissionReader) Close() error {
	r.closed.Add(1)
	return r.fakeAdmissionReader.Close()
}

type panicCloseStream struct {
	fakeAdmissionStream
	panicClose bool
}

func (s *panicCloseStream) Close() error {
	if s.panicClose {
		panic("synthetic stream Close panic")
	}
	return s.fakeAdmissionStream.Close()
}

func TestDecoderLimiter_PanicClosesResourcesAndReleasesPermit(t *testing.T) {
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	src := bytes.NewReader([]byte("payload"))

	t.Run("InspectDirect closes reader on panic", func(t *testing.T) {
		r := &panicAdmissionReader{panicEntries: true}
		f := container.Format{
			Name: "panic-inspect",
			Open: func(io.ReaderAt, int64) (container.ContainerReader, error) { return r, nil },
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_, _ = lim.InspectDirect(context.Background(), f, src, 7)
		}()
		if rec == nil || r.closed.Load() != 1 {
			t.Fatalf("rec=%v closed=%d, want panic and closed=1", rec, r.closed.Load())
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	t.Run("OpenMember closes reader on Open panic", func(t *testing.T) {
		r := &panicAdmissionReader{panicOpen: true}
		f := container.Format{
			Name: "panic-open",
			Open: func(io.ReaderAt, int64) (container.ContainerReader, error) { return r, nil },
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_, _ = lim.OpenMember(context.Background(), f, src, 7, 0)
		}()
		if rec == nil || r.closed.Load() != 1 {
			t.Fatalf("rec=%v closed=%d, want panic and closed=1", rec, r.closed.Load())
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	t.Run("stream Close closes reader and releases permit on rc.Close panic", func(t *testing.T) {
		stream := &panicCloseStream{panicClose: true}
		r := &panicAdmissionReader{
			fakeAdmissionReader: fakeAdmissionReader{
				openFn: func(int) (io.ReadCloser, error) { return stream, nil },
			},
		}
		f := container.Format{
			Name: "panic-stream-close",
			Open: func(io.ReaderAt, int64) (container.ContainerReader, error) { return r, nil },
		}
		rc, err := lim.OpenMember(context.Background(), f, src, 7, 0)
		if err != nil {
			t.Fatalf("OpenMember: %v", err)
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_ = rc.Close()
		}()
		if rec == nil || r.closed.Load() != 1 {
			t.Fatalf("rec=%v closed=%d, want panic and closed=1", rec, r.closed.Load())
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 {
			t.Fatalf("permit leaked: %+v", st)
		}
	})

	healthyFmt := newFakeAdmissionFormat("healthy", nil, nil, nil, nil, nil, nil)
	if _, err := lim.InspectDirect(context.Background(), healthyFmt, src, 7); err != nil {
		t.Fatalf("healthy follow-up failed: %v", err)
	}
}
