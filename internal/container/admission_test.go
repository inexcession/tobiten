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
	closeFn func() error
	closes  atomic.Int64
}

func (s *fakeAdmissionStream) Read(p []byte) (int, error) {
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

func waitForCondition(t *testing.T, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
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

		ctx1, cancel1 := context.WithCancel(context.Background())
		err1Ch := make(chan error, 1)
		go func() {
			_, err := lim.ListSolid(ctx1, fmtFake, src, 7)
			err1Ch <- err
		}()
		waitForCondition(t, func() bool { return lim.Stats().Waiting == 1 }, "first waiter queued")

		err2Ch := make(chan error, 1)
		go func() {
			_, err := lim.ListSolid(context.Background(), fmtFake, src, 7)
			err2Ch <- err
		}()
		waitForCondition(t, func() bool { return lim.Stats().Waiting == 2 }, "second waiter queued")

		// Third waiter exceeds MaxWaiters and must fail immediately.
		_, err = lim.ListSolid(context.Background(), fmtFake, src, 7)
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)

		// Cancel first queued waiter.
		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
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
		if err := <-err2Ch; err != nil {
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
		t.Fatalf("partial read = (%q, %v), want hel", partial[:n], err)
	}
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = rc.Close()
		}(i)
	}
	<-closeEntered
	if st := lim.Stats(); st.Active != 1 || st.Retained != 1 {
		t.Fatalf("permit released while reader.Close blocked: %+v", st)
	}
	if _, err := lim.ListSolid(context.Background(), gatedFmt, src, 7); !errors.Is(err, container.ErrDecoderSaturated) {
		t.Fatalf("expected saturation during blocked close, got %v", err)
	}
	close(releaseClose)
	wg.Wait()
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
	wg.Wait()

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
