package extractcache

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
)

type memHandle struct {
	*bytes.Reader
	closed bool
}

func (m *memHandle) Close() error {
	m.closed = true
	return nil
}

func TestService_ZeroBudgetAndConfigIsolation(t *testing.T) {
	cfg, err := config.Load(nil, config.WithEnviron([]string{
		"TOBITEN_CACHE_DIR=" + t.TempDir(),
		"TOBITEN_EXTRACT_CACHE_MAX_MB=0",
		"TOBITEN_EXTRACT_WORKERS=3",
		"TOBITEN_EXTRACT_WAIT_TIMEOUT=7s",
		"TOBITEN_THUMB_CACHE_MAX_MB=999",
		"TOBITEN_THUMBNAIL_WAIT_TIMEOUT=11s",
	}), config.WithoutEnvFile())
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	opts, err := OptionsFromConfig(cfg)
	if err != nil {
		t.Fatalf("OptionsFromConfig: %v", err)
	}
	if opts.MaxBytes != 0 {
		t.Fatalf("MaxBytes = %d, want 0", opts.MaxBytes)
	}
	if opts.Workers != 3 || opts.WaitTimeout != 7*1e9 {
		t.Fatalf("unexpected opts: %+v", opts)
	}
	if opts.RootDir != filepath.Join(cfg.CacheDir, "extract") {
		t.Fatalf("RootDir = %q, want %q", opts.RootDir, filepath.Join(cfg.CacheDir, "extract"))
	}

	svc, err := NewServiceFromConfig(cfg)
	if err != nil {
		t.Fatalf("NewServiceFromConfig: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	rev, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("x")), 1)
	if _, err := svc.Acquire(t.Context(), AcquireRequest{Revision: rev}); !errors.Is(err, ErrExtractionLimit) {
		t.Fatalf("zero budget Acquire err = %v, want ErrExtractionLimit", err)
	}
}

func TestService_StaleSourceBeforeHitAndBeforePublish(t *testing.T) {
	svc, err := NewService(Options{
		RootDir:  filepath.Join(t.TempDir(), "extract"),
		MaxBytes: 1 << 20,
		Workers:  2,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() { _ = svc.Close() }()
	if err := svc.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	srcBytes := []byte("fake-archive-source")
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(srcBytes), int64(len(srcBytes)))
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	fakeVisitor := func(_ context.Context, _ io.ReaderAt, _, _ int64, visit container.MemberVisitor) error {
		return visit(container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, bytes.NewReader([]byte("hello")))
	}

	// Stale source during publish must fail and publish nothing.
	stale := false
	_, err = svc.Acquire(t.Context(), AcquireRequest{
		Revision: rev,
		Visit:    fakeVisitor,
		OpenSource: func(context.Context) (SourceHandle, int64, error) {
			return &memHandle{Reader: bytes.NewReader(srcBytes)}, int64(len(srcBytes)), nil
		},
		ValidateSource: func(context.Context, Revision, SourceHandle, int64) error {
			if stale {
				return ErrStaleSource
			}
			stale = true
			return ErrStaleSource
		},
	})
	if !errors.Is(err, ErrStaleSource) {
		t.Fatalf("stale publish err = %v, want ErrStaleSource", err)
	}
	key, _ := rev.Key()
	if _, err := svc.Store().Open(t.Context(), key); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("stale publish left entry on disk: %v", err)
	}

	// Populate cleanly.
	lease, err := svc.Acquire(t.Context(), AcquireRequest{
		Revision: rev,
		Visit:    fakeVisitor,
		OpenSource: func(context.Context) (SourceHandle, int64, error) {
			return &memHandle{Reader: bytes.NewReader(srcBytes)}, int64(len(srcBytes)), nil
		},
	})
	if err != nil {
		t.Fatalf("clean Acquire: %v", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("lease.Close: %v", err)
	}

	// Warm hit with stale validator must reject instead of serving stale data.
	_, err = svc.Acquire(t.Context(), AcquireRequest{
		Revision: rev,
		ValidateSource: func(context.Context, Revision, SourceHandle, int64) error {
			return os.ErrNotExist
		},
	})
	if !errors.Is(err, ErrStaleSource) {
		t.Fatalf("stale warm hit err = %v, want ErrStaleSource", err)
	}
}
