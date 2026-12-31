package container

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"unicode/utf8"
)

// MaxWorkerPanicStackBytes caps captured stack traces for contained worker panics.
const MaxWorkerPanicStackBytes = 8 << 10

// MaxWorkerPanicValueBytes caps formatted panic values in errors and logs.
const MaxWorkerPanicValueBytes = 512

const panicTruncatedSuffix = "... [truncated]"

// ErrWorkerPanic indicates an unexpected panic inside a worker task or callback
// was contained by a recovery boundary.
var ErrWorkerPanic = errors.New("container: worker task panicked")

// WorkerPanicError describes a recovered worker panic with bounded diagnostic text.
type WorkerPanicError struct {
	Worker  string
	Message string
	Stack   string
}

// Error implements error with a concise bounded message (excluding the stack trace).
func (e *WorkerPanicError) Error() string {
	if e == nil {
		return ErrWorkerPanic.Error()
	}
	if e.Worker != "" {
		return fmt.Sprintf("%s (%s): %s", ErrWorkerPanic, e.Worker, e.Message)
	}
	return fmt.Sprintf("%s: %s", ErrWorkerPanic, e.Message)
}

// Unwrap returns ErrWorkerPanic.
func (e *WorkerPanicError) Unwrap() error { return ErrWorkerPanic }

// RecoverWorkerPanic converts a recovered panic value into a bounded
// *WorkerPanicError and logs it once with a bounded stack trace.
// It returns nil when rec is nil.
func RecoverWorkerPanic(worker string, rec any) *WorkerPanicError {
	if rec == nil {
		return nil
	}
	err := &WorkerPanicError{
		Worker:  worker,
		Message: formatPanicValue(rec),
		Stack:   truncateUTF8(string(debug.Stack()), MaxWorkerPanicStackBytes),
	}
	slog.Error("worker task panicked",
		slog.String("worker", worker),
		slog.String("panic", err.Message),
		slog.String("stack", err.Stack),
	)
	return err
}

// RunWithPanicRecovery executes fn and converts any recovered panic into a
// bounded *WorkerPanicError after logging it once.
func RunWithPanicRecovery(worker string, fn func() error) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = RecoverWorkerPanic(worker, rec)
		}
	}()
	return fn()
}

func formatPanicValue(rec any) (msg string) {
	defer func() {
		if recover() != nil {
			msg = fmt.Sprintf("<panic formatting %T>", rec)
		}
	}()
	return truncateUTF8(fmt.Sprintf("%v", rec), MaxWorkerPanicValueBytes)
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(panicTruncatedSuffix) {
		return panicTruncatedSuffix[:maxBytes]
	}
	limit := maxBytes - len(panicTruncatedSuffix)
	for back := 0; back < utf8.UTFMax-1 && limit > 0 && !utf8.RuneStart(s[limit]); back++ {
		limit--
	}
	return s[:limit] + panicTruncatedSuffix
}
