package embedded

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

func writeDiscoveryHelperScript(t *testing.T, dir, name, mode, addr string) {
	t.Helper()
	testBin, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}
	script := fmt.Sprintf(
		"#!/bin/sh\nTOBITEN_DISCOVERY_HELPER=%s TOBITEN_DISCOVERY_ADDR=%s exec %s -test.run=^TestDiscoveryHelperProcess$\n",
		shellSingleQuote(mode),
		shellSingleQuote(addr),
		shellSingleQuote(testBin),
	)
	if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0755); err != nil {
		t.Fatalf("write helper script %s: %v", name, err)
	}
}

func listenLoopback(t *testing.T) *net.TCPListener {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen loopback: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

func acceptWithTimeout(t *testing.T, ln *net.TCPListener, timeout time.Duration) net.Conn {
	t.Helper()
	if err := ln.SetDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatalf("set accept deadline: %v", err)
	}
	conn, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept helper connection: %v", err)
	}
	return conn
}

// TestDiscoveryHelperProcess acts as a disposable, bounded fake PostgreSQL executable
// for cancellation and inherited-pipe tests without relying on PATH or PID-file signals.
func TestDiscoveryHelperProcess(t *testing.T) {
	mode := os.Getenv("TOBITEN_DISCOVERY_HELPER")
	if mode == "" {
		return
	}
	os.Exit(runDiscoveryHelper(mode, os.Getenv("TOBITEN_DISCOVERY_ADDR")))
}

func runDiscoveryHelper(mode, addr string) int {
	if addr == "" {
		return 2
	}

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return 3
	}
	defer func() { _ = conn.Close() }()

	switch mode {
	case "slow":
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = io.WriteString(conn, "started\n")
		var buf [1]byte
		_, _ = conn.Read(buf[:])
		return 0

	case "pipe_probe":
		self, err := os.Executable()
		if err != nil {
			return 4
		}
		holderEnv := make([]string, 0, len(os.Environ())+2)
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "TOBITEN_DISCOVERY_HELPER=") || strings.HasPrefix(kv, "TOBITEN_DISCOVERY_ADDR=") {
				continue
			}
			holderEnv = append(holderEnv, kv)
		}
		holderEnv = append(holderEnv, "TOBITEN_DISCOVERY_HELPER=pipe_holder", "TOBITEN_DISCOVERY_ADDR="+addr)

		cmd := exec.Command(self, "-test.run=^TestDiscoveryHelperProcess$")
		cmd.Env = holderEnv
		cmd.Stdout = os.Stdout // Deliberately inherit the probe stdout pipe.
		if err := cmd.Start(); err != nil {
			return 5
		}
		_, _ = io.WriteString(conn, "probe\n")

		// Wait until killed by CommandContext (or finite safety bound).
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		var buf [1]byte
		_, _ = conn.Read(buf[:])
		return 0

	case "pipe_holder":
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = io.WriteString(conn, "holder\n")
		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			switch scanner.Text() {
			case "ping":
				_, _ = io.WriteString(conn, "alive\n")
			case "stop":
				_, _ = io.WriteString(conn, "stopped\n")
				return 0
			}
		}
		return 0

	default:
		return 6
	}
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

	ln := listenLoopback(t)
	fallbackMarker := filepath.Join(tmpDir, "fallback.invoked")

	writeDiscoveryHelperScript(t, slowDir, "pg_ctl", "slow", ln.Addr().String())
	createMarkerDummyBinary(t, slowDir, "initdb", fallbackMarker)
	createMarkerDummyBinary(t, slowDir, "postgres", fallbackMarker)

	for _, name := range RequiredBinaries() {
		createMarkerDummyBinary(t, fallbackDir, name, fallbackMarker)
	}

	t.Setenv("TOBITEN_PG_BIN", slowDir)
	t.Setenv("PATH", fallbackDir)

	ctx, cancel := context.WithCancel(context.Background())

	var resDir string
	var resErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		resDir, resErr = FindBinDirContext(ctx, "")
	}()
	defer func() {
		cancel()
		<-done
	}()

	conn := acceptWithTimeout(t, ln, 2*time.Second)
	defer func() { _ = conn.Close() }()

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "started" {
		t.Fatalf("expected fake probe started handshake, got (%q, %v)", line, err)
	}

	select {
	case <-done:
		t.Fatalf("FindBinDirContext exited before cancellation: (%q, %v)", resDir, resErr)
	default:
	}

	startCancel := time.Now()
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("FindBinDirContext did not return promptly after cancellation")
	}
	if elapsed := time.Since(startCancel); elapsed > 1500*time.Millisecond {
		t.Fatalf("cancellation took too long: %v", elapsed)
	}
	if resDir != "" || !errors.Is(resErr, context.Canceled) {
		t.Fatalf("FindBinDirContext = (%q, %v), want (\"\", context.Canceled)", resDir, resErr)
	}

	// Verify the OS closed the live helper socket when CommandContext stopped the probe.
	if err := conn.SetReadDeadline(time.Now().Add(1 * time.Second)); err != nil {
		t.Fatalf("set EOF deadline: %v", err)
	}
	var buf [1]byte
	if n, err := conn.Read(buf[:]); err == nil || n != 0 {
		t.Fatalf("expected fake probe connection to close after cancellation, got n=%d err=%v", n, err)
	}

	if _, err := os.Stat(fallbackMarker); !errors.Is(err, os.ErrNotExist) {
		data, _ := os.ReadFile(fallbackMarker)
		t.Fatalf("cancelled discovery fell back or continued probing:\n%s", string(data))
	}
}

func TestValidateBinDirContext_PerProbeTimeoutAndWaitDelay(t *testing.T) {
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bins")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir binDir: %v", err)
	}

	ln := listenLoopback(t)
	writeDiscoveryHelperScript(t, binDir, "pg_ctl", "pipe_probe", ln.Addr().String())
	createDummyBinary(t, binDir, "initdb", "18.6", true)
	createDummyBinary(t, binDir, "postgres", "18.6", true)

	parentCtx, parentCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer parentCancel()

	var (
		probeConn  net.Conn
		holderConn net.Conn
	)
	defer func() {
		if holderConn != nil {
			_ = holderConn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
			_, _ = io.WriteString(holderConn, "stop\n")
			_ = holderConn.Close()
		}
		if probeConn != nil {
			_ = probeConn.Close()
		}
	}()

	start := time.Now()
	var validateErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		validateErr = validateBinDirWithTimeout(parentCtx, binDir, func(m int) bool { return m == PinnedMajor }, 800*time.Millisecond)
	}()
	defer func() {
		parentCancel()
		<-done
	}()

	// Accept both the probe and its inherited-pipe child in either order.
	for range 2 {
		c := acceptWithTimeout(t, ln, 3*time.Second)
		if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			_ = c.Close()
			t.Fatalf("set handshake deadline: %v", err)
		}
		line, err := bufio.NewReader(c).ReadString('\n')
		if err != nil {
			_ = c.Close()
			t.Fatalf("read helper handshake: %v", err)
		}
		switch strings.TrimSpace(line) {
		case "probe":
			probeConn = c
		case "holder":
			holderConn = c
		default:
			_ = c.Close()
			t.Fatalf("unexpected helper handshake %q", line)
		}
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("validateBinDirWithTimeout did not return promptly under per-probe timeout and WaitDelay")
	}
	elapsed := time.Since(start)

	if !errors.Is(validateErr, context.DeadlineExceeded) {
		t.Fatalf("validateBinDirWithTimeout err = %v, want context.DeadlineExceeded", validateErr)
	}
	if parentCtx.Err() != nil {
		t.Fatalf("expected parent context to remain active, got %v", parentCtx.Err())
	}
	if elapsed > 3*time.Second {
		t.Fatalf("expected per-probe timeout and WaitDelay to bound pipe wait (< 3s), took %v", elapsed)
	}

	// Verify the direct probe terminated.
	if err := probeConn.SetReadDeadline(time.Now().Add(1 * time.Second)); err != nil {
		t.Fatalf("set probe EOF deadline: %v", err)
	}
	var buf [1]byte
	if n, err := probeConn.Read(buf[:]); err == nil || n != 0 {
		t.Fatalf("expected direct probe connection to close at timeout, got n=%d err=%v", n, err)
	}

	// Confirm the child was still holding the stdout pipe after WaitDelay returned,
	// proving WaitDelay (not child exit) bounded the pipe wait.
	holderRW := bufio.NewReader(holderConn)
	if err := holderConn.SetDeadline(time.Now().Add(1 * time.Second)); err != nil {
		t.Fatalf("set ping deadline: %v", err)
	}
	if _, err := io.WriteString(holderConn, "ping\n"); err != nil {
		t.Fatalf("send ping to pipe holder: %v", err)
	}
	reply, err := holderRW.ReadString('\n')
	if err != nil || strings.TrimSpace(reply) != "alive" {
		t.Fatalf("expected pipe holder to still be alive after WaitDelay, got (%q, %v)", reply, err)
	}

	// Cleanly stop the bounded pipe holder and confirm completion.
	if _, err := io.WriteString(holderConn, "stop\n"); err != nil {
		t.Fatalf("send stop to pipe holder: %v", err)
	}
	reply, err = holderRW.ReadString('\n')
	if err != nil || strings.TrimSpace(reply) != "stopped" {
		t.Fatalf("expected pipe holder stop confirmation, got (%q, %v)", reply, err)
	}
	if _, err := holderRW.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected pipe holder connection EOF after stop, got %v", err)
	}
}

func TestValidateBinDirContext_ParentDeadlineIdentity(t *testing.T) {
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bins")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatalf("mkdir binDir: %v", err)
	}

	ln := listenLoopback(t)
	otherMarker := filepath.Join(tmpDir, "other.invoked")
	writeDiscoveryHelperScript(t, binDir, "pg_ctl", "slow", ln.Addr().String())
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
