package embedded

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestParsePgMajorVersion(t *testing.T) {
	tests := []struct {
		input       string
		expectMajor int
		expectErr   bool
	}{
		{"initdb (PostgreSQL) 18.6", 18, false},
		{"pg_ctl (PostgreSQL) 18.0", 18, false},
		{"postgres (PostgreSQL) 18.1.2", 18, false},
		{"PostgreSQL 18.6 on aarch64-apple-darwin", 18, false},
		{"PostgreSQL 17.2", 17, false},
		{"PostgreSQL 19.0beta1", 19, false},
		{"invalid version output", 0, true},
		{"", 0, true},
	}

	for _, tc := range tests {
		major, err := ParsePgMajorVersion(tc.input)
		if tc.expectErr {
			if err == nil {
				t.Errorf("expected error for %q, got nil", tc.input)
			}
			continue
		}
		if err != nil {
			t.Errorf("unexpected error for %q: %v", tc.input, err)
			continue
		}
		if major != tc.expectMajor {
			t.Errorf("for input %q: expected major %d, got %d", tc.input, tc.expectMajor, major)
		}
	}
}

func TestFindBinDir(t *testing.T) {
	dir, err := FindBinDir("")
	if err != nil {
		t.Skipf("skipping TestFindBinDir: no PostgreSQL %d binaries found on host: %v", PinnedMajor, err)
	}
	if dir == "" {
		t.Fatal("expected non-empty binary directory")
	}

	if !IsValidBinDir(dir, func(major int) bool { return major == PinnedMajor }) {
		t.Fatalf("directory %q is not a valid postgresql %d bin directory", dir, PinnedMajor)
	}
}

func TestFindBinDirAtLeast(t *testing.T) {
	dir, err := FindBinDirAtLeast(18, "")
	if err != nil {
		t.Skipf("skipping TestFindBinDirAtLeast: no PostgreSQL 18+ binaries found on host: %v", err)
	}
	if dir == "" {
		t.Fatal("expected non-empty binary directory")
	}

	if !IsValidBinDir(dir, func(major int) bool { return major >= 18 }) {
		t.Fatalf("directory %q is not a valid postgresql 18+ bin directory", dir)
	}
}

func TestFindBinDir_NotFound(t *testing.T) {
	tmpEmpty := t.TempDir()
	_, err := FindBinDirMatching(tmpEmpty, func(major int) bool {
		return major == 9999
	})
	if err == nil {
		t.Fatal("expected error when no matching binaries exist, got nil")
	}
}

func createDummyBinary(t *testing.T, dir, name string, version string, executable bool) {
	t.Helper()
	p := filepath.Join(dir, name)
	script := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then\n  echo \"%s (PostgreSQL) %s\"\nfi\nexit 0\n", name, version)
	mode := os.FileMode(0644)
	if executable {
		mode = 0755
	}
	if err := os.WriteFile(p, []byte(script), mode); err != nil {
		t.Fatalf("failed to create dummy binary %s: %v", name, err)
	}
}

func TestValidateBinDir_CompleteSet(t *testing.T) {
	tmpDir := t.TempDir()

	createDummyBinary(t, tmpDir, "pg_ctl", "18.6", true)
	createDummyBinary(t, tmpDir, "initdb", "18.6", true)
	createDummyBinary(t, tmpDir, "postgres", "18.6", true)

	if err := ValidateBinDir(tmpDir, func(m int) bool { return m == 18 }); err != nil {
		t.Fatalf("expected valid binary set to pass, got: %v", err)
	}
}

func TestValidateBinDir_MissingBinary(t *testing.T) {
	// Missing postgres
	tmp1 := t.TempDir()
	createDummyBinary(t, tmp1, "pg_ctl", "18.6", true)
	createDummyBinary(t, tmp1, "initdb", "18.6", true)
	if err := ValidateBinDir(tmp1, func(m int) bool { return m == 18 }); err == nil {
		t.Fatal("expected error for missing postgres binary, got nil")
	}

	// Missing initdb
	tmp2 := t.TempDir()
	createDummyBinary(t, tmp2, "pg_ctl", "18.6", true)
	createDummyBinary(t, tmp2, "postgres", "18.6", true)
	if err := ValidateBinDir(tmp2, func(m int) bool { return m == 18 }); err == nil {
		t.Fatal("expected error for missing initdb binary, got nil")
	}

	// Missing pg_ctl
	tmp3 := t.TempDir()
	createDummyBinary(t, tmp3, "initdb", "18.6", true)
	createDummyBinary(t, tmp3, "postgres", "18.6", true)
	if err := ValidateBinDir(tmp3, func(m int) bool { return m == 18 }); err == nil {
		t.Fatal("expected error for missing pg_ctl binary, got nil")
	}
}

func TestValidateBinDir_NonExecutable(t *testing.T) {
	tmpDir := t.TempDir()
	createDummyBinary(t, tmpDir, "pg_ctl", "18.6", false) // non-executable
	createDummyBinary(t, tmpDir, "initdb", "18.6", true)
	createDummyBinary(t, tmpDir, "postgres", "18.6", true)

	if err := ValidateBinDir(tmpDir, func(m int) bool { return m == 18 }); err == nil {
		t.Fatal("expected error for non-executable pg_ctl, got nil")
	}
}

func TestValidateBinDir_MismatchedVersion(t *testing.T) {
	tmpDir := t.TempDir()
	createDummyBinary(t, tmpDir, "pg_ctl", "17.2", true) // major 17
	createDummyBinary(t, tmpDir, "initdb", "17.2", true)
	createDummyBinary(t, tmpDir, "postgres", "17.2", true)

	if err := ValidateBinDir(tmpDir, func(m int) bool { return m == 18 }); err == nil {
		t.Fatal("expected error for major version 17 when 18 required, got nil")
	}
}

func TestRequiredBinaries_ReturnedAsCopy(t *testing.T) {
	want := []string{"pg_ctl", "initdb", "postgres"}
	first := RequiredBinaries()
	if !slices.Equal(first, want) {
		t.Fatalf("RequiredBinaries() = %v, want %v", first, want)
	}

	first[0] = "mutated_binary"
	second := RequiredBinaries()
	if !slices.Equal(second, want) {
		t.Fatalf("mutating RequiredBinaries() leaked to next caller: got %v, want %v", second, want)
	}
}

func createMarkerDummyBinary(t *testing.T, dir, name, markerPath string) {
	t.Helper()
	p := filepath.Join(dir, name)
	script := fmt.Sprintf("#!/bin/sh\necho \"%s\" >> \"%s\"\nif [ \"$1\" = \"--version\" ]; then\n  echo \"%s (PostgreSQL) 18.6\"\nfi\nexit 0\n", name, markerPath, name)
	if err := os.WriteFile(p, []byte(script), 0755); err != nil {
		t.Fatalf("failed to create marker binary %s: %v", name, err)
	}
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for marker file %s", path)
}

func killRecordedPID(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 0 {
		return
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
}

func TestFindBinDirContext_PreCancelledLaunchesNoProbes(t *testing.T) {
	tmpDir := t.TempDir()
	fakeDir := filepath.Join(tmpDir, "fake")
	if err := os.MkdirAll(fakeDir, 0755); err != nil {
		t.Fatalf("mkdir fake: %v", err)
	}
	marker := filepath.Join(tmpDir, "invoked.log")
	for _, name := range RequiredBinaries() {
		createMarkerDummyBinary(t, fakeDir, name, marker)
	}

	t.Setenv("TOBITEN_PG_BIN", fakeDir)
	t.Setenv("PATH", fakeDir)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := FindBinDirContext(ctx, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("FindBinDirContext(cancelled, \"\") err = %v, want context.Canceled", err)
	}
	if _, err := FindBinDirContext(ctx, fakeDir); !errors.Is(err, context.Canceled) {
		t.Fatalf("FindBinDirContext(cancelled, explicit) err = %v, want context.Canceled", err)
	}
	if err := ValidateBinDirContext(ctx, fakeDir, func(m int) bool { return m == PinnedMajor }); !errors.Is(err, context.Canceled) {
		t.Fatalf("ValidateBinDirContext(cancelled) err = %v, want context.Canceled", err)
	}

	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		data, _ := os.ReadFile(marker)
		t.Fatalf("pre-cancelled discovery unexpectedly launched probes:\n%s", string(data))
	}
}

func TestFindBinDirContext_InFlightCancellationStopsFakeProbe(t *testing.T) {
	tmpDir := t.TempDir()
	slowDir := filepath.Join(tmpDir, "slow")
	fallbackDir := filepath.Join(tmpDir, "fallback")
	if err := os.MkdirAll(slowDir, 0755); err != nil {
		t.Fatalf("mkdir slowDir: %v", err)
	}
	if err := os.MkdirAll(fallbackDir, 0755); err != nil {
		t.Fatalf("mkdir fallbackDir: %v", err)
	}

	pidFile := filepath.Join(tmpDir, "probe.pid")
	startedMarker := filepath.Join(tmpDir, "probe.started")
	fallbackMarker := filepath.Join(tmpDir, "fallback.invoked")

	slowScript := fmt.Sprintf("#!/bin/sh\necho $$ > \"%s\"\necho started > \"%s\"\nexec sleep 10\n", pidFile, startedMarker)
	if err := os.WriteFile(filepath.Join(slowDir, "pg_ctl"), []byte(slowScript), 0755); err != nil {
		t.Fatalf("write slow pg_ctl: %v", err)
	}
	createMarkerDummyBinary(t, slowDir, "initdb", fallbackMarker)
	createMarkerDummyBinary(t, slowDir, "postgres", fallbackMarker)

	for _, name := range RequiredBinaries() {
		createMarkerDummyBinary(t, fallbackDir, name, fallbackMarker)
	}

	t.Cleanup(func() { killRecordedPID(pidFile) })
	t.Setenv("TOBITEN_PG_BIN", slowDir)
	t.Setenv("PATH", fallbackDir)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type result struct {
		dir string
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		dir, err := FindBinDirContext(ctx, "")
		resCh <- result{dir: dir, err: err}
	}()

	waitForFile(t, startedMarker, 2*time.Second)
	startCancel := time.Now()
	cancel()

	var res result
	select {
	case res = <-resCh:
	case <-time.After(2 * time.Second):
		t.Fatal("FindBinDirContext did not return promptly after cancellation")
	}
	if elapsed := time.Since(startCancel); elapsed > 1500*time.Millisecond {
		t.Fatalf("cancellation took too long: %v", elapsed)
	}
	if res.dir != "" || !errors.Is(res.err, context.Canceled) {
		t.Fatalf("FindBinDirContext = (%q, %v), want (\"\", context.Canceled)", res.dir, res.err)
	}

	if _, err := os.Stat(fallbackMarker); !errors.Is(err, os.ErrNotExist) {
		data, _ := os.ReadFile(fallbackMarker)
		t.Fatalf("cancelled discovery fell back or continued probing:\n%s", string(data))
	}

	pidData, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read pidFile: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(pidData)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid recorded probe pid %q: %v", string(pidData), err)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected fake probe pid %d to be stopped after cancellation, got kill(0) err = %v", pid, err)
	}
}

func TestValidateBinDirContext_PerProbeTimeoutAndWaitDelay(t *testing.T) {
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bins")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir binDir: %v", err)
	}

	grandchildPIDFile := filepath.Join(tmpDir, "grandchild.pid")
	probePIDFile := filepath.Join(tmpDir, "probe.pid")
	t.Cleanup(func() {
		killRecordedPID(grandchildPIDFile)
		killRecordedPID(probePIDFile)
	})

	// Spawn a child inheriting stdout so the pipe stays open until WaitDelay bounds the wait.
	script := fmt.Sprintf("#!/bin/sh\necho $$ > \"%s\"\nsleep 4 &\necho $! > \"%s\"\nexec sleep 4\n", probePIDFile, grandchildPIDFile)
	if err := os.WriteFile(filepath.Join(binDir, "pg_ctl"), []byte(script), 0755); err != nil {
		t.Fatalf("write pg_ctl: %v", err)
	}
	createDummyBinary(t, binDir, "initdb", "18.6", true)
	createDummyBinary(t, binDir, "postgres", "18.6", true)

	parentCtx, parentCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer parentCancel()

	start := time.Now()
	err := validateBinDirWithTimeout(parentCtx, binDir, func(m int) bool { return m == PinnedMajor }, 100*time.Millisecond)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("validateBinDirWithTimeout err = %v, want context.DeadlineExceeded", err)
	}
	if parentCtx.Err() != nil {
		t.Fatalf("expected parent context to remain active, got %v", parentCtx.Err())
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected per-probe timeout and WaitDelay to bound pipe wait (< 2s), took %v", elapsed)
	}
}

func TestValidateBinDirContext_ParentDeadlineIdentity(t *testing.T) {
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bins")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir binDir: %v", err)
	}

	otherMarker := filepath.Join(tmpDir, "other.invoked")
	script := "#!/bin/sh\nexec sleep 5\n"
	if err := os.WriteFile(filepath.Join(binDir, "pg_ctl"), []byte(script), 0755); err != nil {
		t.Fatalf("write pg_ctl: %v", err)
	}
	createMarkerDummyBinary(t, binDir, "initdb", otherMarker)
	createMarkerDummyBinary(t, binDir, "postgres", otherMarker)

	parentCtx, parentCancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer parentCancel()

	start := time.Now()
	err := validateBinDirWithTimeout(parentCtx, binDir, func(m int) bool { return m == PinnedMajor }, 2*time.Second)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if parentCtx.Err() != context.DeadlineExceeded {
		t.Fatalf("parentCtx.Err() = %v, want context.DeadlineExceeded", parentCtx.Err())
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("expected prompt parent deadline stop (< 1.5s), took %v", elapsed)
	}
	if _, err := os.Stat(otherMarker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expected subsequent binaries not to be probed after parent deadline")
	}
}
