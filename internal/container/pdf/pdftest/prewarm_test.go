package pdftest_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container/pdf/pdftest"
)

func TestPrewarmCompilationCache(t *testing.T) {
	dir := strings.TrimSpace(os.Getenv(pdftest.CacheDirEnv))
	if dir == "" {
		t.Skipf("%s not set", pdftest.CacheDirEnv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if err := pdftest.PrewarmDir(ctx, dir); err != nil {
		t.Fatalf("pdftest.PrewarmDir(%q): %v", dir, err)
	}
}
