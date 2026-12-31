package transfer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeDeadlineWriter struct {
	mu           sync.Mutex
	header       http.Header
	buf          bytes.Buffer
	statusCode   int
	wroteHeader  bool
	deadlines    []time.Time
	writeErr     error
	deadlineErr  error
	flushErr     error
	flushCount   int
	shortWriteAt int // if > 0, return n-shortWriteAt, nil on Write
	onWrite      func(int)
	onFlush      func()
}

func newFakeDeadlineWriter() *fakeDeadlineWriter {
	return &fakeDeadlineWriter{header: make(http.Header)}
}

func (w *fakeDeadlineWriter) Header() http.Header { return w.header }

func (w *fakeDeadlineWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
		return
	}
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.statusCode = code
}

func (w *fakeDeadlineWriter) SetWriteDeadline(d time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.deadlineErr != nil {
		return w.deadlineErr
	}
	w.deadlines = append(w.deadlines, d)
	return nil
}

func (w *fakeDeadlineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	if !w.wroteHeader {
		w.wroteHeader = true
		w.statusCode = http.StatusOK
	}
	if w.writeErr != nil {
		err := w.writeErr
		w.mu.Unlock()
		return 0, err
	}
	if w.shortWriteAt > 0 && len(p) > w.shortWriteAt {
		n := len(p) - w.shortWriteAt
		w.buf.Write(p[:n])
		w.mu.Unlock()
		return n, nil
	}
	n, _ := w.buf.Write(p)
	cb := w.onWrite
	w.mu.Unlock()
	if cb != nil {
		cb(n)
	}
	return n, nil
}

func (w *fakeDeadlineWriter) FlushError() error {
	w.mu.Lock()
	w.flushCount++
	err := w.flushErr
	cb := w.onFlush
	w.mu.Unlock()
	if cb != nil {
		cb()
	}
	return err
}

func (w *fakeDeadlineWriter) deadlineSnapshot() []time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]time.Time, len(w.deadlines))
	copy(out, w.deadlines)
	return out
}

type wrappingWriter struct {
	inner http.ResponseWriter
}

func (w wrappingWriter) Header() http.Header         { return w.inner.Header() }
func (w wrappingWriter) WriteHeader(code int)        { w.inner.WriteHeader(code) }
func (w wrappingWriter) Write(p []byte) (int, error) { return w.inner.Write(p) }
func (w wrappingWriter) Unwrap() http.ResponseWriter { return w.inner }

type errReader struct {
	prefix []byte
	sent   bool
	err    error
}

func (r *errReader) Read(p []byte) (int, error) {
	if !r.sent && len(r.prefix) > 0 {
		r.sent = true
		n := copy(p, r.prefix)
		if n < len(r.prefix) {
			r.prefix = r.prefix[n:]
			r.sent = false
			return n, nil
		}
		return n, nil
	}
	return 0, r.err
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestPolicyDefaultsAndContext(t *testing.T) {
	if DefaultIdleWriteTimeout != 30*time.Second || DefaultMediaMaxDuration != 120*time.Second {
		t.Fatalf("unexpected defaults: idle=%s max=%s", DefaultIdleWriteTimeout, DefaultMediaMaxDuration)
	}
	def := PolicyFromContext(context.Background())
	if def.IdleWriteTimeout != 30*time.Second || def.MediaMaxDuration != 120*time.Second {
		t.Fatalf("default policy = %+v", def)
	}
	ctx := WithPolicy(context.Background(), Policy{IdleWriteTimeout: 5 * time.Second, MediaMaxDuration: -1})
	media := MediaOptions(ctx)
	if media.IdleTimeout != 5*time.Second || media.MaxDuration != 120*time.Second {
		t.Fatalf("media opts = %+v", media)
	}
	orig := OriginalOptions(ctx)
	if orig.IdleTimeout != 5*time.Second || orig.MaxDuration != 0 {
		t.Fatalf("original opts = %+v", orig)
	}
}

func TestSession_DoesNotImplementReaderFrom(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	s := Start(newFakeDeadlineWriter(), req, Options{})
	var w http.ResponseWriter = s
	if _, ok := w.(io.ReaderFrom); ok {
		t.Fatal("Session must not implement io.ReaderFrom so io.Copy cannot bypass Write deadlines")
	}
}

func TestSession_DeadlineMinIdleAndAbsoluteThroughUnwrapAndFlush(t *testing.T) {
	t0 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{now: t0}
	inner := newFakeDeadlineWriter()
	wrapped := wrappingWriter{inner: wrappingWriter{inner: inner}}

	req := httptest.NewRequest(http.MethodGet, "/media", nil)
	sess := Start(wrapped, req, Options{
		IdleTimeout: 30 * time.Second,
		MaxDuration: 100 * time.Second,
		Now:         clk.Now,
	})
	sess.Header().Set("Content-Length", "12")
	sess.WriteHeader(http.StatusContinue) // 1xx ignored
	sess.WriteHeader(http.StatusOK)

	if _, err := sess.Write([]byte("abcd")); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	clk.Advance(85 * time.Second)
	if _, err := sess.Write([]byte("efgh")); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	clk.Advance(5 * time.Second) // t0+90s -> min(t0+120s, t0+100s) = t0+100s
	if _, err := sess.Write([]byte("ijkl")); err != nil {
		t.Fatalf("write 3: %v", err)
	}
	res := sess.Finish(nil)
	if !res.OK() || res.StatusCode != http.StatusOK || res.BytesWritten != 12 {
		t.Fatalf("unexpected result: %+v", res)
	}
	deadlines := inner.deadlineSnapshot()
	if len(deadlines) != 6 {
		// 100 Continue, 200 OK, write 1, write 2, write 3, final flush (retained for net/http finishRequest).
		t.Fatalf("expected 6 deadlines (100, 200, 3 writes, flush); got %d: %v", len(deadlines), deadlines)
	}
	// Write 1 deadline = t0 + 30s
	if !deadlines[2].Equal(t0.Add(30 * time.Second)) {
		t.Fatalf("write 1 deadline = %v, want %v", deadlines[2], t0.Add(30*time.Second))
	}
	// Write 2 at t0+85s -> capped at t0+100s (not t0+115s)
	if !deadlines[3].Equal(t0.Add(100 * time.Second)) {
		t.Fatalf("write 2 deadline = %v, want %v", deadlines[3], t0.Add(100*time.Second))
	}
	// Write 3 at t0+90s -> capped at t0+100s (not t0+120s)
	if !deadlines[4].Equal(t0.Add(100 * time.Second)) {
		t.Fatalf("write 3 deadline = %v, want %v", deadlines[4], t0.Add(100*time.Second))
	}
	// Flush deadline at t0+90s -> capped at t0+100s and retained (NOT cleared to zero).
	if !deadlines[5].Equal(t0.Add(100 * time.Second)) {
		t.Fatalf("flush deadline = %v, want %v", deadlines[5], t0.Add(100*time.Second))
	}
	if inner.flushCount != 1 {
		t.Fatalf("flushCount = %d, want 1", inner.flushCount)
	}
}

func TestSession_RetentionExceededStopsTricklingAndDoesNotClearDeadline(t *testing.T) {
	t0 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{now: t0}
	inner := newFakeDeadlineWriter()
	inner.onWrite = func(int) { clk.Advance(40 * time.Millisecond) }

	req := httptest.NewRequest(http.MethodGet, "/media", nil)
	sess := Start(inner, req, Options{
		IdleTimeout: 60 * time.Millisecond,
		MaxDuration: 100 * time.Millisecond,
		Now:         clk.Now,
	})
	sess.WriteHeader(http.StatusOK)
	// 4 chunks of 32 KiB: chunk 3 finishes at 120ms >= 100ms, so chunk 4 stops with ErrRetentionExceeded.
	res := sess.Copy(bytes.NewReader(make([]byte, 4*copyChunkSize)))
	if res.Reason != ReasonRetentionExceeded || !errors.Is(res.Err, ErrRetentionExceeded) {
		t.Fatalf("result = %+v, want ReasonRetentionExceeded", res)
	}
	if inner.flushCount != 0 {
		t.Fatalf("must not flush after retention exceeded, got %d flushes", inner.flushCount)
	}
	deadlines := inner.deadlineSnapshot()
	if deadlines[len(deadlines)-1].IsZero() {
		t.Fatal("must not clear write deadline after failed transfer")
	}
}

func TestSession_ChunksLargeWritesForWriterToSources(t *testing.T) {
	t0 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{now: t0}
	inner := newFakeDeadlineWriter()
	var writes int
	inner.onWrite = func(int) {
		writes++
		clk.Advance(25 * time.Millisecond)
	}

	req := httptest.NewRequest(http.MethodGet, "/thumb", nil)
	sess := Start(inner, req, Options{
		IdleTimeout: 40 * time.Millisecond,
		MaxDuration: 60 * time.Millisecond,
		Now:         clk.Now,
	})
	// bytes.Reader implements io.WriterTo and attempts one large Write(128 KiB).
	res := sess.ServeContent(req, "", time.Time{}, bytes.NewReader(make([]byte, 128*1024)))
	if res.Reason != ReasonRetentionExceeded {
		t.Fatalf("result = %+v, want ReasonRetentionExceeded", res)
	}
	if writes != 3 {
		t.Fatalf("expected 3 chunked writes before stopping at 75ms >= 60ms, got %d", writes)
	}
}

func TestSession_FailureReasonsNoFlushNoClear(t *testing.T) {
	t.Run("short write", func(t *testing.T) {
		inner := newFakeDeadlineWriter()
		inner.shortWriteAt = 2
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		sess := Start(inner, req, Options{IdleTimeout: time.Second, MaxDuration: 5 * time.Second})
		res := sess.Copy(bytes.NewReader([]byte("abcdef")))
		if res.Reason != ReasonShortWrite || !errors.Is(res.Err, ErrShortWrite) {
			t.Fatalf("result = %+v, want ReasonShortWrite", res)
		}
		if inner.flushCount != 0 {
			t.Fatalf("expected 0 flushes, got %d", inner.flushCount)
		}
		if d := inner.deadlineSnapshot(); len(d) > 0 && d[len(d)-1].IsZero() {
			t.Fatal("must not clear deadline on short write")
		}
	})

	t.Run("unexpected eof on declared content length", func(t *testing.T) {
		inner := newFakeDeadlineWriter()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		sess := Start(inner, req, Options{IdleTimeout: time.Second, MaxDuration: 5 * time.Second})
		sess.Header().Set("Content-Length", "100")
		sess.WriteHeader(http.StatusOK)
		res := sess.Copy(bytes.NewReader([]byte("short")))
		if res.Reason != ReasonUnexpectedEOF || !errors.Is(res.Err, ErrUnexpectedEOF) {
			t.Fatalf("result = %+v, want ReasonUnexpectedEOF", res)
		}
		if inner.flushCount != 0 {
			t.Fatalf("expected 0 flushes, got %d", inner.flushCount)
		}
	})

	t.Run("read error skips flush", func(t *testing.T) {
		inner := newFakeDeadlineWriter()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		sess := Start(inner, req, Options{IdleTimeout: time.Second, MaxDuration: 5 * time.Second})
		res := sess.Copy(&errReader{prefix: []byte("abc"), err: io.ErrUnexpectedEOF})
		if res.Reason != ReasonReadError || !errors.Is(res.Err, io.ErrUnexpectedEOF) {
			t.Fatalf("result = %+v, want ReasonReadError", res)
		}
		if inner.flushCount != 0 {
			t.Fatalf("expected 0 flushes, got %d", inner.flushCount)
		}
	})

	t.Run("flush error does not clear deadline", func(t *testing.T) {
		inner := newFakeDeadlineWriter()
		inner.flushErr = errors.New("flush timeout")
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		sess := Start(inner, req, Options{IdleTimeout: time.Second, MaxDuration: 5 * time.Second})
		res := sess.Copy(bytes.NewReader([]byte("ok")))
		if res.Reason != ReasonFlushError {
			t.Fatalf("result = %+v, want ReasonFlushError", res)
		}
		if d := inner.deadlineSnapshot(); len(d) > 0 && d[len(d)-1].IsZero() {
			t.Fatal("must not clear deadline on flush error")
		}
	})

	t.Run("canceled context stops before read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		inner := newFakeDeadlineWriter()
		req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
		sess := Start(inner, req, Options{IdleTimeout: time.Second, MaxDuration: 5 * time.Second})
		var reads atomic.Int32
		res := sess.Copy(readerFunc(func([]byte) (int, error) {
			reads.Add(1)
			return 0, io.EOF
		}))
		if res.Reason != ReasonCanceled || reads.Load() != 0 {
			t.Fatalf("result=%+v reads=%d, want canceled with 0 reads", res, reads.Load())
		}
	})

	t.Run("original options allow elapsed time beyond idle when writes keep progressing", func(t *testing.T) {
		t0 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
		clk := &fakeClock{now: t0}
		inner := newFakeDeadlineWriter()
		inner.onWrite = func(int) { clk.Advance(25 * time.Millisecond) }

		ctx := WithPolicy(context.Background(), Policy{IdleWriteTimeout: 50 * time.Millisecond, MediaMaxDuration: 60 * time.Millisecond})
		req := httptest.NewRequest(http.MethodGet, "/orig", nil).WithContext(ctx)
		sess := Start(inner, req, OriginalOptions(ctx))
		sess.now = clk.Now
		payload := make([]byte, 5*copyChunkSize)
		res := sess.ServeContent(req, "", time.Time{}, bytes.NewReader(payload))
		if !res.OK() || res.BytesWritten != int64(len(payload)) {
			t.Fatalf("original slow transfer failed: %+v", res)
		}
	})
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestSession_RealTCP_StalledTricklingBufferedFlushAndKeepAlive(t *testing.T) {
	t.Run("stalled chunked transfer hits idle deadline and closes without complete body", func(t *testing.T) {
		done := make(chan Result, 1)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{
			ReadHeaderTimeout: 5 * time.Second,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sess := Start(w, r, Options{IdleTimeout: 100 * time.Millisecond, MaxDuration: 2 * time.Second})
				sess.WriteHeader(http.StatusOK)
				res := sess.Copy(io.LimitReader(zeroReader{}, 8<<20))
				done <- res
				if res.Reason == ReasonRetentionExceeded || res.Reason == ReasonFlushError {
					panic(http.ErrAbortHandler)
				}
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()

		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.(*net.TCPConn).SetReadBuffer(4096)
		if _, err := io.WriteString(c, "GET /stalled HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}

		select {
		case res := <-done:
			if res.Reason != ReasonWriteError || !IsTimeout(res.Err) {
				t.Fatalf("stalled result = %+v, want ReasonWriteError timeout", res)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("stalled transfer did not terminate at idle write deadline")
		}
	})

	t.Run("stalled terminal chunk write keeps active deadline on net.Pipe", func(t *testing.T) {
		serverConn, client := net.Pipe()
		defer client.Close()
		observed := &observedPipeConn{
			Conn:            serverConn,
			terminalStarted: make(chan time.Time, 1),
			terminalDone:    make(chan error, 1),
		}
		listener := &singleConnListener{conn: observed, closed: make(chan struct{})}
		result := make(chan Result, 1)
		srv := &http.Server{
			ReadHeaderTimeout: 5 * time.Second,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				s := Start(w, r, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 150 * time.Millisecond})
				s.Header().Set("Content-Type", "image/jpeg")
				s.WriteHeader(http.StatusOK)
				result <- s.Copy(bytes.NewReader([]byte("abc")))
			}),
		}
		go func() { _ = srv.Serve(listener) }()
		defer func() { _ = client.Close(); _ = srv.Close() }()

		if err := client.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(client, "GET /page HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(client)
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if line == "\r\n" {
				break
			}
		}
		line, err := br.ReadString('\n')
		if err != nil || line != "3\r\n" {
			t.Fatalf("chunk header = %q err=%v", line, err)
		}
		body := make([]byte, 5)
		if _, err := io.ReadFull(br, body); err != nil || string(body) != "abc\r\n" {
			t.Fatalf("body = %q err=%v", body, err)
		}
		// Do not read the terminal 0\r\n\r\n chunk. net/http finishRequest must
		// still hold a bounded non-zero deadline and time out deterministically.
		var dl time.Time
		select {
		case dl = <-observed.terminalStarted:
		case <-time.After(time.Second):
			t.Fatal("terminal chunk write did not start")
		}
		if dl.IsZero() {
			t.Fatal("terminal chunk write had zero deadline")
		}
		res := <-result
		if !res.OK() {
			t.Fatalf("expected Copy to finish cleanly before terminal chunk block, got %+v", res)
		}
		select {
		case err := <-observed.terminalDone:
			if !IsTimeout(err) {
				t.Fatalf("terminal chunk write err = %v, want timeout", err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("terminal chunk blocked beyond configured deadline %v", dl)
		}
	})

	t.Run("trickling client hits absolute retention deadline and aborts", func(t *testing.T) {
		done := make(chan Result, 1)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{
			ReadHeaderTimeout: 5 * time.Second,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sess := Start(w, r, Options{IdleTimeout: 150 * time.Millisecond, MaxDuration: 250 * time.Millisecond})
				sess.WriteHeader(http.StatusOK)
				res := sess.Copy(io.LimitReader(zeroReader{}, 16<<20))
				done <- res
				if res.Reason == ReasonRetentionExceeded {
					panic(http.ErrAbortHandler)
				}
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()

		resp, err := http.Get("http://" + ln.Addr().String() + "/trickle")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()

		buf := make([]byte, 8192)
		var readErr error
		start := time.Now()
		for {
			_, readErr = resp.Body.Read(buf)
			if readErr != nil {
				break
			}
			time.Sleep(25 * time.Millisecond) // keep progressing well under 150ms idle
		}
		elapsed := time.Since(start)
		if errors.Is(readErr, io.EOF) {
			t.Fatalf("expected truncated/aborted read error on trickling client, got clean EOF after %s", elapsed)
		}
		select {
		case res := <-done:
			if !IsTimeout(res.Err) {
				t.Fatalf("trickling result = %+v, want timeout/retention exceeded", res)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("trickling handler did not stop")
		}
	})

	t.Run("keep-alive clears write deadline after clean transfer and multipart works", func(t *testing.T) {
		payload := []byte("0123456789abcdef-multipart-payload")
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{
			ReadHeaderTimeout: 5 * time.Second,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/slow-next" {
					// Wait longer than the previous request's 60ms idle write timeout.
					time.Sleep(120 * time.Millisecond)
					w.Header().Set("Content-Type", "text/plain")
					_, _ = w.Write([]byte("ok"))
					return
				}
				sess := Start(w, r, Options{IdleTimeout: 60 * time.Millisecond, MaxDuration: 500 * time.Millisecond})
				res := sess.ServeContent(r, "", time.Time{}, bytes.NewReader(payload))
				if !res.OK() {
					panic(http.ErrAbortHandler)
				}
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()

		tr := &http.Transport{MaxIdleConnsPerHost: 1}
		defer tr.CloseIdleConnections()
		client := &http.Client{Transport: tr}

		req1, _ := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+"/file", nil)
		req1.Header.Set("Range", "bytes=0-3, 8-11")
		resp1, err := client.Do(req1)
		if err != nil {
			t.Fatal(err)
		}
		ct, params, err := mime.ParseMediaType(resp1.Header.Get("Content-Type"))
		if err != nil || ct != "multipart/byteranges" {
			t.Fatalf("unexpected multipart content-type: %q err=%v", resp1.Header.Get("Content-Type"), err)
		}
		mr := multipart.NewReader(resp1.Body, params["boundary"])
		for i, want := range []string{"0123", "89ab"} {
			part, err := mr.NextPart()
			if err != nil {
				t.Fatalf("NextPart(%d): %v", i, err)
			}
			got, _ := io.ReadAll(part)
			_ = part.Close()
			if string(got) != want {
				t.Fatalf("part %d = %q, want %q", i, got, want)
			}
		}
		_, _ = io.Copy(io.Discard, resp1.Body)
		_ = resp1.Body.Close()

		var reused bool
		req2, _ := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+"/slow-next", nil)
		req2 = req2.WithContext(httptrace.WithClientTrace(req2.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
		}))
		resp2, err := client.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		body2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if !reused {
			t.Fatal("expected follow-up request to reuse the exact same keep-alive socket")
		}
		if resp2.StatusCode != http.StatusOK || !strings.EqualFold(string(body2), "ok") {
			t.Fatalf("keep-alive follow-up = (%d, %q), want (200, ok)", resp2.StatusCode, body2)
		}
	})
}

type singleConnListener struct {
	conn     net.Conn
	closed   chan struct{}
	once     sync.Once
	accepted bool
}

func (l *singleConnListener) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l.conn, nil
	}
	<-l.closed
	return nil, net.ErrClosed
}
func (l *singleConnListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *singleConnListener) Addr() net.Addr { return l.conn.LocalAddr() }

type observedPipeConn struct {
	net.Conn
	mu              sync.Mutex
	deadline        time.Time
	terminalStarted chan time.Time
	terminalDone    chan error
}

func (c *observedPipeConn) SetWriteDeadline(d time.Time) error {
	c.mu.Lock()
	c.deadline = d
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(d)
}

func (c *observedPipeConn) Write(p []byte) (int, error) {
	if bytes.Equal(p, []byte("0\r\n\r\n")) {
		c.mu.Lock()
		d := c.deadline
		c.mu.Unlock()
		c.terminalStarted <- d
		n, err := c.Conn.Write(p)
		c.terminalDone <- err
		return n, err
	}
	return c.Conn.Write(p)
}

type countingReadSeeker struct {
	r            *bytes.Reader
	mu           sync.Mutex
	reads, seeks int
}

func (r *countingReadSeeker) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.reads++
	r.mu.Unlock()
	return r.r.Read(p)
}

func (r *countingReadSeeker) Seek(o int64, w int) (int64, error) {
	r.mu.Lock()
	r.seeks++
	r.mu.Unlock()
	return r.r.Seek(o, w)
}

func (r *countingReadSeeker) counts() (reads, seeks int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads, r.seeks
}

func TestSession_LateFlushAndWriteCannotPublishSuccess(t *testing.T) {
	t.Run("late successful flush returns retention exceeded", func(t *testing.T) {
		clk := &fakeClock{now: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
		w := newFakeDeadlineWriter()
		w.onFlush = func() { clk.Advance(101 * time.Millisecond) }
		req := httptest.NewRequest(http.MethodGet, "/page", nil)
		s := Start(w, req, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 100 * time.Millisecond, Now: clk.Now})
		res := s.Copy(bytes.NewReader([]byte("abc")))
		if res.Reason != ReasonRetentionExceeded || !errors.Is(res.Err, ErrRetentionExceeded) {
			t.Fatalf("flush completed beyond cap reported %+v", res)
		}
		deadlines := w.deadlineSnapshot()
		if len(deadlines) == 0 || deadlines[len(deadlines)-1].IsZero() {
			t.Fatalf("expected non-zero deadline retained on late flush, got %v", deadlines)
		}
	})

	t.Run("FlushError rechecks absolute deadline after flush", func(t *testing.T) {
		clk := &fakeClock{now: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
		w := newFakeDeadlineWriter()
		w.onFlush = func() { clk.Advance(101 * time.Millisecond) }
		req := httptest.NewRequest(http.MethodGet, "/page", nil)
		s := Start(w, req, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 100 * time.Millisecond, Now: clk.Now})
		s.WriteHeader(http.StatusOK)
		if err := s.FlushError(); !errors.Is(err, ErrRetentionExceeded) {
			t.Fatalf("FlushError = %v, want ErrRetentionExceeded", err)
		}
	})

	t.Run("failed deadline install prevents WriteHeader and Write", func(t *testing.T) {
		w := newFakeDeadlineWriter()
		w.deadlineErr = errors.New("set deadline failed")
		req := httptest.NewRequest(http.MethodGet, "/page", nil)
		s := Start(w, req, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 100 * time.Millisecond})
		s.WriteHeader(http.StatusOK)
		if w.wroteHeader {
			t.Fatal("WriteHeader must not delegate when SetWriteDeadline fails")
		}
		if _, err := s.Write([]byte("abc")); err == nil || w.buf.Len() != 0 {
			t.Fatalf("Write after failed deadline = (len=%d, err=%v), want error with 0 bytes", w.buf.Len(), err)
		}
	})

	t.Run("expired WriteHeader does not delegate", func(t *testing.T) {
		clk := &fakeClock{now: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
		w := newFakeDeadlineWriter()
		req := httptest.NewRequest(http.MethodGet, "/page", nil)
		s := Start(w, req, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 100 * time.Millisecond, Now: clk.Now})
		clk.Advance(101 * time.Millisecond)
		s.WriteHeader(http.StatusOK)
		if w.wroteHeader || s.result().Reason != ReasonRetentionExceeded {
			t.Fatalf("expired WriteHeader delegated=%v result=%+v", w.wroteHeader, s.result())
		}
	})
}

func TestSession_ServeContentGuardsSourceOperations(t *testing.T) {
	t.Run("expired before entry performs zero seeks and reads", func(t *testing.T) {
		clk := &fakeClock{now: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
		w := newFakeDeadlineWriter()
		req := httptest.NewRequest(http.MethodGet, "/cover", nil)
		s := Start(w, req, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 100 * time.Millisecond, Now: clk.Now})
		s.Header().Set("Content-Type", "image/jpeg")
		clk.Advance(101 * time.Millisecond)
		src := &countingReadSeeker{r: bytes.NewReader(bytes.Repeat([]byte("x"), 64<<10))}
		res := s.ServeContent(req, "", time.Time{}, src)
		reads, seeks := src.counts()
		if res.Reason != ReasonRetentionExceeded || reads != 0 || seeks != 0 || w.wroteHeader {
			t.Fatalf("expired source performed work: reads=%d seeks=%d wroteHeader=%v result=%+v", reads, seeks, w.wroteHeader, res)
		}
	})

	t.Run("expiry during first write prevents second read", func(t *testing.T) {
		clk := &fakeClock{now: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
		w := newFakeDeadlineWriter()
		w.onWrite = func(int) { clk.Advance(101 * time.Millisecond) }
		req := httptest.NewRequest(http.MethodGet, "/cover", nil)
		s := Start(w, req, Options{IdleTimeout: 80 * time.Millisecond, MaxDuration: 100 * time.Millisecond, Now: clk.Now})
		s.Header().Set("Content-Type", "image/jpeg")
		src := &countingReadSeeker{r: bytes.NewReader(bytes.Repeat([]byte("x"), 64<<10))}
		res := s.ServeContent(req, "", time.Time{}, src)
		reads, seeks := src.counts()
		if res.Reason != ReasonRetentionExceeded || reads != 1 {
			t.Fatalf("source reentered after absolute deadline: reads=%d seeks=%d result=%+v", reads, seeks, res)
		}
	})

	t.Run("multipart write error refuses subsequent source operations", func(t *testing.T) {
		w := newFakeDeadlineWriter()
		w.writeErr = errors.New("client disconnected")
		req := httptest.NewRequest(http.MethodGet, "/file", nil)
		req.Header.Set("Range", "bytes=0-3, 16-19, 32-35")
		s := Start(w, req, Options{IdleTimeout: time.Second, MaxDuration: 0})
		src := &countingReadSeeker{r: bytes.NewReader(bytes.Repeat([]byte("z"), 1024))}
		res := s.ServeContent(req, "", time.Time{}, src)
		readsAfter, seeksAfter := src.counts()
		if res.Reason != ReasonWriteError {
			t.Fatalf("result = %+v, want ReasonWriteError", res)
		}
		// Give any exiting multipart producer goroutine a brief moment; counts must stay stopped.
		time.Sleep(20 * time.Millisecond)
		readsLater, seeksLater := src.counts()
		if readsLater != readsAfter || seeksLater != seeksAfter {
			t.Fatalf("multipart producer ran after stop: before=(%d,%d) after=(%d,%d)", readsAfter, seeksAfter, readsLater, seeksLater)
		}
	})
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }
