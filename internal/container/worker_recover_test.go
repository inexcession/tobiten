package container

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"unicode/utf8"
)

type panickingStringer struct{}

func (panickingStringer) String() string {
	panic("String() boom")
}

func TestWorkerRecover_BoundsAndSingleLog(t *testing.T) {
	if got := RecoverWorkerPanic("test", nil); got != nil {
		t.Fatalf("RecoverWorkerPanic(nil) = %v, want nil", got)
	}

	var logBuf bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(orig) })

	if err := RunWithPanicRecovery("clean", func() error { return nil }); err != nil {
		t.Fatalf("clean run err = %v", err)
	}
	if logBuf.Len() != 0 {
		t.Fatalf("unexpected log on clean run: %s", logBuf.String())
	}

	huge := strings.Repeat("界", MaxWorkerPanicValueBytes)
	err := RunWithPanicRecovery("pdf", func() error {
		panic(huge)
	})
	var pErr *WorkerPanicError
	if !errors.As(err, &pErr) || !errors.Is(err, ErrWorkerPanic) {
		t.Fatalf("err = %v, want *WorkerPanicError matching ErrWorkerPanic", err)
	}
	if len(pErr.Message) > MaxWorkerPanicValueBytes {
		t.Fatalf("panic message exceeded bound: %d > %d", len(pErr.Message), MaxWorkerPanicValueBytes)
	}
	if !utf8.ValidString(pErr.Message) || !strings.HasSuffix(pErr.Message, panicTruncatedSuffix) {
		t.Fatalf("unexpected truncated message: valid=%v msg=%q", utf8.ValidString(pErr.Message), pErr.Message)
	}
	if len(pErr.Stack) == 0 || len(pErr.Stack) > MaxWorkerPanicStackBytes {
		t.Fatalf("stack len = %d out of [1, %d]", len(pErr.Stack), MaxWorkerPanicStackBytes)
	}
	if strings.Contains(pErr.Error(), "goroutine ") {
		t.Fatalf("Error() should exclude full stack trace: %q", pErr.Error())
	}
	if got := strings.Count(logBuf.String(), "worker task panicked"); got != 1 {
		t.Fatalf("log count = %d, want 1; log=%s", got, logBuf.String())
	}

	pErr2 := RunWithPanicRecovery("fmt", func() error {
		panic(panickingStringer{})
	})
	if !errors.Is(pErr2, ErrWorkerPanic) || !strings.Contains(pErr2.Error(), "PANIC=String method") {
		t.Fatalf("panicking Stringer err = %v", pErr2)
	}

	longStack := strings.Repeat("x", MaxWorkerPanicStackBytes+1000)
	trunc := truncateUTF8(longStack, MaxWorkerPanicStackBytes)
	if len(trunc) != MaxWorkerPanicStackBytes || !strings.HasSuffix(trunc, panicTruncatedSuffix) {
		t.Fatalf("truncateUTF8 len=%d suffix=%q", len(trunc), trunc[len(trunc)-len(panicTruncatedSuffix):])
	}
}
