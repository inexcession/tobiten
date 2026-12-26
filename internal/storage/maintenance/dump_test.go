package maintenance

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestListArchive_RejectsInvalidFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	tools, err := ResolveTools(ctx, "", func(major int) bool { return major == embedded.PinnedMajor }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}

	dir := t.TempDir()
	cases := []struct {
		name string
		path string
	}{
		{"empty path", ""},
		{"missing", filepath.Join(dir, "missing.dump")},
		{"directory", dir},
	}
	for _, tc := range cases {
		if _, err := ListArchive(ctx, tools, tc.path); !errors.Is(err, ErrArchiveInvalid) {
			t.Fatalf("%s: got %v, want ErrArchiveInvalid", tc.name, err)
		}
	}

	emptyFile := filepath.Join(dir, "empty.dump")
	if err := os.WriteFile(emptyFile, nil, 0600); err != nil {
		t.Fatalf("write empty: %v", err)
	}
	if _, err := ListArchive(ctx, tools, emptyFile); !errors.Is(err, ErrArchiveInvalid) {
		t.Fatalf("empty file: got %v, want ErrArchiveInvalid", err)
	}

	garbage := filepath.Join(dir, "garbage.dump")
	if err := os.WriteFile(garbage, []byte("not a postgres custom archive"), 0600); err != nil {
		t.Fatalf("write garbage: %v", err)
	}
	if _, err := ListArchive(ctx, tools, garbage); !errors.Is(err, ErrArchiveInvalid) {
		t.Fatalf("garbage file: got %v, want ErrArchiveInvalid", err)
	}
}

func TestPublishNoOverwrite(t *testing.T) {
	dir := t.TempDir()
	tmp := filepath.Join(dir, "tmp.dump")
	dst := filepath.Join(dir, "existing.dump")

	if err := os.WriteFile(tmp, []byte("new-data"), 0600); err != nil {
		t.Fatalf("write tmp: %v", err)
	}
	if err := os.WriteFile(dst, []byte("original-data"), 0600); err != nil {
		t.Fatalf("write dst: %v", err)
	}

	if err := publishNoOverwrite(tmp, dst); !errors.Is(err, ErrBackupExists) {
		t.Fatalf("expected ErrBackupExists, got: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil || string(got) != "original-data" {
		t.Fatalf("existing file was modified: (%q, %v)", string(got), err)
	}

	linkDst := filepath.Join(dir, "existing-link.dump")
	if err := os.Symlink(filepath.Join(dir, "missing-target"), linkDst); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if err := publishNoOverwrite(tmp, linkDst); !errors.Is(err, ErrBackupExists) {
		t.Fatalf("expected ErrBackupExists for dangling symlink, got: %v", err)
	}
}

func TestDump_HostedZstdAndNoPartialOnFailureOrCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	// Close pool so CheckNoOtherConnections sees no stray client backends.
	db.Close()

	cfg := hostedConfigForURL(t, db.URL)
	outDir := filepath.Join(t.TempDir(), "backups")
	outPath := filepath.Join(outDir, "hosted.dump")

	res, err := Dump(ctx, cfg, DumpOptions{OutputPath: outPath})
	if err != nil {
		t.Fatalf("Dump hosted: %v", err)
	}
	if res.Compression != "zstd" || res.ArchiveEntries == 0 || res.SizeBytes == 0 {
		t.Fatalf("unexpected DumpResult: %+v", res)
	}

	dirInfo, err := os.Stat(outDir)
	if err != nil || dirInfo.Mode().Perm() != 0700 {
		t.Fatalf("backup dir perm = %v (err=%v), want 0700", dirInfo.Mode().Perm(), err)
	}
	fileInfo, err := os.Stat(outPath)
	if err != nil || fileInfo.Mode().Perm() != 0600 {
		t.Fatalf("dump file perm = %v (err=%v), want 0600", fileInfo.Mode().Perm(), err)
	}

	// Refuse overwrite.
	if _, err := Dump(ctx, cfg, DumpOptions{OutputPath: outPath}); !errors.Is(err, ErrBackupExists) {
		t.Fatalf("expected ErrBackupExists on overwrite attempt, got: %v", err)
	}

	// Wrapper verifying zero secrets in argv and partial cleanup on tool failure / cancellation.
	wrapDir := t.TempDir()
	argvLog := filepath.Join(wrapDir, "argv.log")
	pgRestoreReal, err := ResolveTools(ctx, "", func(major int) bool { return major == 18 }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}
	if err := os.Symlink(pgRestoreReal.PgRestore, filepath.Join(wrapDir, "pg_restore")); err != nil {
		t.Fatalf("symlink pg_restore: %v", err)
	}
	failDump := `#!/bin/sh
if [ "$1" = "--version" ]; then echo "pg_dump (PostgreSQL) 18.6"; exit 0; fi
printf '%s\n' "$@" > "` + argvLog + `"
echo "partial-bytes"
echo "simulated failure" >&2
exit 1
`
	if err := os.WriteFile(filepath.Join(wrapDir, "pg_dump"), []byte(failDump), 0755); err != nil {
		t.Fatalf("write wrapper: %v", err)
	}

	cfgWrap := *cfg
	cfgWrap.PgBin = wrapDir
	failOut := filepath.Join(t.TempDir(), "should-not-exist.dump")
	_, err = Dump(ctx, &cfgWrap, DumpOptions{OutputPath: failOut})
	if err == nil {
		t.Fatal("expected wrapper dump failure")
	}
	if _, statErr := os.Stat(failOut); !os.IsNotExist(statErr) {
		t.Fatalf("partial output file should not exist: %v", statErr)
	}
	entries, _ := os.ReadDir(filepath.Dir(failOut))
	if len(entries) != 0 {
		t.Fatalf("expected no temp files left behind, found: %v", entries)
	}
	argvData, err := os.ReadFile(argvLog)
	if err != nil {
		t.Fatalf("read argv log: %v", err)
	}
	argvStr := string(argvData)
	for _, forbidden := range []string{"postgres://", "postgresql://", db.Name, "127.0.0.1"} {
		if strings.Contains(argvStr, forbidden) {
			t.Fatalf("pg_dump argv unexpectedly contained %q: %s", forbidden, argvStr)
		}
	}

	// Cancellation test with sleeping wrapper.
	sleepDump := `#!/bin/sh
if [ "$1" = "--version" ]; then echo "pg_dump (PostgreSQL) 18.6"; exit 0; fi
echo "partial-cancel"
exec sleep 30
`
	if err := os.WriteFile(filepath.Join(wrapDir, "pg_dump"), []byte(sleepDump), 0755); err != nil {
		t.Fatalf("write sleep wrapper: %v", err)
	}
	cancelCtx, cancelFn := context.WithCancel(ctx)
	go func() {
		time.Sleep(150 * time.Millisecond)
		cancelFn()
	}()
	cancelOut := filepath.Join(t.TempDir(), "cancelled.dump")
	_, err = Dump(cancelCtx, &cfgWrap, DumpOptions{OutputPath: cancelOut})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
	entries, _ = os.ReadDir(filepath.Dir(cancelOut))
	if len(entries) != 0 {
		t.Fatalf("expected no partial or temp files after cancellation, found: %v", entries)
	}
}
