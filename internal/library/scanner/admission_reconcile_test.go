package scanner

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestWalkRoot_DecoderBusyAbortsAndProtectsMovedAsset(t *testing.T) {
	modes := []struct {
		name       string
		maxWaiters int
		timeout    time.Duration
		wantErr    error
	}{
		{name: "wait_timeout", maxWaiters: 32, timeout: 20 * time.Millisecond, wantErr: container.ErrDecoderWaitTimeout},
		{name: "immediate_saturation", maxWaiters: 0, timeout: 0, wantErr: container.ErrDecoderSaturated},
	}

	for _, fixture := range []string{"rar4-direct-images.cbr", "rar4-solid-images.cbr"} {
		for _, mode := range modes {
			t.Run(fixture+"/"+mode.name, func(t *testing.T) {
				root := t.TempDir()
				data, err := os.ReadFile(filepath.Join("..", "testdata", "archive-pages", fixture))
				if err != nil {
					t.Fatalf("read fixture %s: %v", fixture, err)
				}
				direct, err := os.ReadFile(filepath.Join("..", "testdata", "archive-pages", "rar4-direct-images.cbr"))
				if err != nil {
					t.Fatalf("read direct fixture: %v", err)
				}
				anchorPath := filepath.Join(root, "anchor.cbr")
				if err := os.WriteFile(anchorPath, direct, 0o600); err != nil {
					t.Fatalf("write anchor: %v", err)
				}
				info, err := os.Stat(anchorPath)
				if err != nil {
					t.Fatalf("stat anchor: %v", err)
				}
				mtime := normalizeMtime(info.ModTime())
				if err := os.WriteFile(filepath.Join(root, "new.cbr"), data, 0o600); err != nil {
					t.Fatalf("write moved target: %v", err)
				}

				lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
					Capacity:    3,
					MaxWaiters:  mode.maxWaiters,
					WaitTimeout: mode.timeout,
				})
				if err != nil {
					t.Fatalf("NewDecoderLimiter: %v", err)
				}
				held := make([]io.ReadCloser, 0, 3)
				defer func() {
					for _, rc := range held {
						_ = rc.Close()
					}
				}()
				for i := range 3 {
					rc, err := lim.OpenMember(context.Background(), rar.Format(), bytes.NewReader(direct), int64(len(direct)), 0)
					if err != nil {
						t.Fatalf("OpenMember(%d): %v", i, err)
					}
					held = append(held, rc)
				}

				formats := container.NewFormatRegistry()
				if err := formats.Register(rar.Format()); err != nil {
					t.Fatalf("Register rar: %v", err)
				}
				opts := WalkOptions{
					Workers:        1,
					Formats:        formats,
					DecoderLimiter: lim,
					Known:          map[string]KnownFile{"anchor.cbr": {Size: info.Size(), Mtime: &mtime}},
				}

				observed, walkErr := WalkRoot(context.Background(), []byte(root), opts)
				if observed.Complete || !errors.Is(walkErr, container.ErrDecoderBusy) || !errors.Is(walkErr, mode.wantErr) {
					t.Fatalf("busy walk = (complete=%v, err=%v), want incomplete + ErrDecoderBusy + %v",
						observed.Complete, walkErr, mode.wantErr)
				}
				// Verify the walk returned an error (so ScanLibrary aborts before reconciliation)
				// and did not report Complete=true even though healthy anchor.cbr was unchanged.
				if observed.UnchangedCount != 1 || observed.InspectedCount != 0 {
					t.Fatalf("unexpected busy walk counters: unchanged=%d inspected=%d",
						observed.UnchangedCount, observed.InspectedCount)
				}

				for _, rc := range held {
					if err := rc.Close(); err != nil {
						t.Fatalf("close held permit: %v", err)
					}
				}
				held = nil

				recovered, err := WalkRoot(context.Background(), []byte(root), opts)
				if err != nil || !recovered.Complete || recovered.InspectedCount != 1 {
					t.Fatalf("recovery walk = (%+v, %v), want complete with 1 inspected", recovered, err)
				}
				if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
					t.Fatalf("limiter not idle after recovery: %+v", st)
				}
			})
		}
	}
}

func TestScanLibrary_DecoderBusySkipsReconcileAndRetries(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	direct, err := os.ReadFile(filepath.Join("..", "testdata", "archive-pages", "rar4-direct-images.cbr"))
	if err != nil {
		t.Fatalf("read rar4-direct-images.cbr: %v", err)
	}
	solid, err := os.ReadFile(filepath.Join("..", "testdata", "archive-pages", "rar4-solid-images.cbr"))
	if err != nil {
		t.Fatalf("read rar4-solid-images.cbr: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "anchor.cbr"), direct, 0o600); err != nil {
		t.Fatalf("write anchor.cbr: %v", err)
	}
	oldPath := filepath.Join(rootDir, "old.cbr")
	newPath := filepath.Join(rootDir, "new.cbr")
	if err := os.WriteFile(oldPath, solid, 0o600); err != nil {
		t.Fatalf("write old.cbr: %v", err)
	}

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var rootID string
	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		lib = domain.Library{
			Name:          "Decoder Busy Retry Lib",
			Mode:          domain.LibraryModeVirtual,
			ResolverChain: domain.DefaultResolverChain(),
		}
		if err := st.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		rp, err := domain.NewRootPathIdentity([]byte(rootDir))
		if err != nil {
			return err
		}
		r := domain.LibraryRoot{LibraryID: lib.ID, Path: rp, State: domain.LibraryRootStateOnline}
		if err := st.Libraries().CreateLibraryRoot(ctx, &r); err != nil {
			return err
		}
		rootID = r.ID
		return nil
	}); err != nil {
		t.Fatalf("seed library/root: %v", err)
	}
	loadAssets := func() []domain.MediaAsset {
		t.Helper()
		var out []domain.MediaAsset
		if err := tx.WithTx(ctx, func(st storage.Tx) error {
			var err error
			out, err = st.CatalogueWrites().ListAssetsByRoot(ctx, rootID)
			return err
		}); err != nil {
			t.Fatalf("ListAssetsByRoot: %v", err)
		}
		return out
	}

	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    3,
		MaxWaiters:  32,
		WaitTimeout: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}
	formats := container.NewFormatRegistry()
	if err := formats.Register(rar.Format()); err != nil {
		t.Fatalf("Register rar: %v", err)
	}
	sc, err := NewScanner(tx, Options{DecoderLimiter: lim})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}

	// Initial healthy scan indexes anchor.cbr and old.cbr.
	initial, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Workers: 2, Formats: formats, DecoderLimiter: lim})
	if err != nil || initial.IndexedCount != 2 {
		t.Fatalf("initial ScanLibrary = (%+v, %v), want 2 indexed", initial, err)
	}
	beforeAssets := loadAssets()
	if len(beforeAssets) != 2 {
		t.Fatalf("assets before move = %d, want 2", len(beforeAssets))
	}
	var movedID, movedVolID string
	for _, a := range beforeAssets {
		if string(a.RelPathBytes) == "old.cbr" {
			movedID = a.ID
			movedVolID = a.VolumeID
		}
	}
	if movedID == "" {
		t.Fatal("missing initial old.cbr asset")
	}

	// Move old.cbr -> new.cbr while leaving healthy anchor.cbr unchanged.
	if err := os.Rename(oldPath, newPath); err != nil {
		t.Fatalf("rename old.cbr -> new.cbr: %v", err)
	}

	// Hold all 3 decoder permits so the moved destination hits ErrDecoderWaitTimeout.
	held := make([]io.ReadCloser, 0, 3)
	for i := range 3 {
		rc, err := lim.OpenMember(ctx, rar.Format(), bytes.NewReader(direct), int64(len(direct)), 0)
		if err != nil {
			for _, h := range held {
				_ = h.Close()
			}
			t.Fatalf("OpenMember(%d): %v", i, err)
		}
		held = append(held, rc)
	}
	_, busyErr := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Workers: 2, Formats: formats, DecoderLimiter: lim})
	for _, h := range held {
		if cerr := h.Close(); cerr != nil {
			t.Fatalf("close held permit: %v", cerr)
		}
	}
	if !errors.Is(busyErr, container.ErrDecoderBusy) {
		t.Fatalf("busy ScanLibrary err = %v, want ErrDecoderBusy", busyErr)
	}

	// Verify reconciliation was skipped: no missing/retired transition, no duplicate asset.
	duringAssets := loadAssets()
	if len(duringAssets) != 2 {
		t.Fatalf("assets after busy scan = %d, want 2 active assets", len(duringAssets))
	}
	for _, a := range duringAssets {
		if a.MissingSince != nil || a.RetiredAt != nil {
			t.Fatalf("asset %s marked missing/retired during busy scan: missing=%v retired=%v", a.ID, a.MissingSince, a.RetiredAt)
		}
		if a.ID == movedID && string(a.RelPathBytes) != "old.cbr" {
			t.Fatalf("moved asset path unexpectedly changed to %q during busy scan", string(a.RelPathBytes))
		}
	}

	// Retry after permits are released: move must succeed and preserve original asset & volume IDs.
	retryRes, err := sc.ScanLibrary(ctx, lib.ID, ScanOptions{Workers: 2, Formats: formats, DecoderLimiter: lim})
	if err != nil {
		t.Fatalf("retry ScanLibrary failed: %v", err)
	}
	if retryRes.MovedCount != 1 {
		t.Fatalf("retry ScanLibrary = %+v, want MovedCount=1", retryRes)
	}
	afterAssets := loadAssets()
	if len(afterAssets) != 2 {
		t.Fatalf("assets after retry = %d, want 2", len(afterAssets))
	}
	foundMoved := false
	for _, a := range afterAssets {
		if a.ID == movedID {
			foundMoved = true
			if a.VolumeID != movedVolID || string(a.RelPathBytes) != "new.cbr" || a.MissingSince != nil || a.RetiredAt != nil {
				t.Fatalf("moved asset after retry = %+v, want ID=%s Vol=%s path=new.cbr active", a, movedID, movedVolID)
			}
		}
	}
	if !foundMoved {
		t.Fatalf("original moved asset ID %s not preserved after retry", movedID)
	}
	if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("limiter not idle after retry: %+v", st)
	}
}
