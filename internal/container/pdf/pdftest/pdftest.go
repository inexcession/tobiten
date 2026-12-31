// Package pdftest provides shared Wazero compilation cache and service helpers
// for PDF integration tests.
package pdftest

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/tetratelabs/wazero"
)

// CacheDirEnv names the environment variable specifying a persistent directory
// holding a prewarmed Wazero compilation cache for PDF tests.
const CacheDirEnv = "TOBITEN_TEST_PDF_CACHE_DIR"

var (
	sharedCacheOnce sync.Once
	sharedCache     wazero.CompilationCache
	sharedCacheErr  error
)

// PrewarmDir opens a directory-backed Wazero compilation cache at dir and
// precompiles the embedded PDFium WASM module into it using an empty guest FS.
func PrewarmDir(ctx context.Context, dir string) error {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return errors.New("pdftest: cache directory is required")
	}
	cache, err := wazero.NewCompilationCacheWithDir(dir)
	if err != nil {
		return err
	}
	defer func() { _ = cache.Close(context.Background()) }()

	rt, err := pdf.NewRuntime(pdf.RuntimeOptions{CompilationCache: cache})
	if err != nil {
		return err
	}
	defer func() { _ = rt.Close(context.Background()) }()

	return rt.Warm(ctx)
}

// SharedCompilationCache returns a process-wide warmed Wazero compilation cache
// backed by CacheDirEnv when set, or an in-memory cache otherwise.
func SharedCompilationCache(tb testing.TB) wazero.CompilationCache {
	tb.Helper()
	sharedCacheOnce.Do(func() {
		var (
			cache wazero.CompilationCache
			err   error
		)
		if dir := strings.TrimSpace(os.Getenv(CacheDirEnv)); dir != "" {
			cache, err = wazero.NewCompilationCacheWithDir(dir)
			if err != nil {
				sharedCacheErr = err
				return
			}
		} else {
			cache = wazero.NewCompilationCache()
		}

		rt, err := pdf.NewRuntime(pdf.RuntimeOptions{CompilationCache: cache})
		if err != nil {
			_ = cache.Close(context.Background())
			sharedCacheErr = err
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		warmErr := rt.Warm(ctx)
		_ = rt.Close(context.Background())
		if warmErr != nil {
			_ = cache.Close(context.Background())
			sharedCacheErr = warmErr
			return
		}
		sharedCache = cache
	})
	if sharedCacheErr != nil {
		tb.Fatalf("warm shared PDF compilation cache: %v", sharedCacheErr)
	}
	return sharedCache
}

// StartService constructs and starts a pdf.Service wired to
// SharedCompilationCache when opts.Runtime.CompilationCache is nil, and
// registers Stop with tb.Cleanup.
func StartService(tb testing.TB, opts pdf.ServiceOptions) *pdf.Service {
	tb.Helper()
	if opts.Runtime.CompilationCache == nil {
		opts.Runtime.CompilationCache = SharedCompilationCache(tb)
	}
	svc, err := pdf.NewService(opts)
	if err != nil {
		tb.Fatalf("pdf.NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		_ = svc.Stop()
		tb.Fatalf("pdf.Service.Start: %v", err)
	}
	tb.Cleanup(func() {
		_ = svc.Stop()
	})
	return svc
}
