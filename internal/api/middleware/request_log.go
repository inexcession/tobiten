package middleware

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/logging"
)

type requestOutcomeKey struct{}

type requestOutcome struct {
	canceled atomic.Bool
}

// IsClientCancellation reports whether err resulted from the caller canceling
// the request context before a response was committed. It never matches
// app.ErrServiceBusy (worker-wait exhaustion) or unrelated internal errors.
func IsClientCancellation(r *http.Request, err error) bool {
	if r == nil || err == nil || errors.Is(err, app.ErrServiceBusy) {
		return false
	}
	return errors.Is(r.Context().Err(), context.Canceled) && errors.Is(err, context.Canceled)
}

// RecordClientCanceled marks the current request as canceled by the client
// before response headers were written so RequestLogger emits an explicit
// DEBUG cancellation record instead of misclassifying it as 200 or 500.
func RecordClientCanceled(r *http.Request) {
	if r == nil {
		return
	}
	if outcome, ok := r.Context().Value(requestOutcomeKey{}).(*requestOutcome); ok && outcome != nil {
		outcome.canceled.Store(true)
	}
}

// responseRecorder wraps an http.ResponseWriter to capture the HTTP status code
// and response size in bytes.
type responseRecorder struct {
	http.ResponseWriter
	statusCode   int
	bytesWritten int64
	wroteHeader  bool
}

func (rw *responseRecorder) WriteHeader(code int) {
	if rw.wroteHeader {
		return
	}
	if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
		rw.ResponseWriter.WriteHeader(code)
		return
	}
	rw.statusCode = code
	rw.wroteHeader = true
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseRecorder) Write(b []byte) (int, error) {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusOK)
	}
	n, err := rw.ResponseWriter.Write(b)
	rw.bytesWritten += int64(n)
	return n, err
}

func (rw *responseRecorder) Flush() {
	_ = rw.FlushError()
}

// FlushError forwards flushes to the underlying ResponseWriter and preserves
// any flush or write-deadline error for http.ResponseController.
func (rw *responseRecorder) FlushError() error {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusOK)
	}
	return http.NewResponseController(rw.ResponseWriter).Flush()
}

func (rw *responseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := rw.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("underlying ResponseWriter does not implement http.Hijacker")
}

func (rw *responseRecorder) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

// RequestLogger returns HTTP middleware that logs request execution with slog.
// It records method, path, status, duration_ms, bytes, and remote_addr.
// In accordance with ADR-0006 and slice M1-T1.2 decrees:
// - User-controlled data is kept strictly in attributes, never in the log message.
// - Credentials are NEVER recorded: no Authorization, Cookie, X-API-Key, or X-Auth-Token headers.
// - Query strings are NEVER recorded (logs URL path only, as query strings may carry tokens).
func RequestLogger(logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			outcome := &requestOutcome{}
			r = r.WithContext(context.WithValue(r.Context(), requestOutcomeKey{}, outcome))

			rec := &responseRecorder{
				ResponseWriter: w,
				statusCode:     http.StatusOK,
			}

			defer func() {
				if recVal := recover(); recVal != nil {
					if recVal == http.ErrAbortHandler {
						duration := time.Since(start)
						path := r.URL.Path
						if path == "" {
							path = "/"
						}
						logger.ErrorContext(r.Context(), "http request aborted",
							slog.String("method", r.Method),
							slog.String("path", path),
							slog.Int("status", rec.statusCode),
							logging.Duration(duration),
							slog.Int64("bytes", rec.bytesWritten),
							slog.String("remote_addr", r.RemoteAddr),
						)
					}
					panic(recVal)
				}
			}()

			next.ServeHTTP(rec, r)

			duration := time.Since(start)

			path := r.URL.Path
			if path == "" {
				path = "/"
			}

			if outcome.canceled.Load() && !rec.wroteHeader {
				logger.DebugContext(r.Context(), "http request canceled by client",
					slog.String("method", r.Method),
					slog.String("path", path),
					slog.Int("status", 0),
					logging.Duration(duration),
					slog.Int64("bytes", rec.bytesWritten),
					slog.String("remote_addr", r.RemoteAddr),
					slog.Bool("canceled", true),
				)
				return
			}

			attrs := []any{
				slog.String("method", r.Method),
				slog.String("path", path),
				slog.Int("status", rec.statusCode),
				logging.Duration(duration),
				slog.Int64("bytes", rec.bytesWritten),
				slog.String("remote_addr", r.RemoteAddr),
			}

			const msg = "http request"

			switch {
			case rec.statusCode >= 500:
				logger.ErrorContext(r.Context(), msg, attrs...)
			case rec.statusCode >= 400:
				logger.WarnContext(r.Context(), msg, attrs...)
			default:
				logger.InfoContext(r.Context(), msg, attrs...)
			}
		})
	}
}
