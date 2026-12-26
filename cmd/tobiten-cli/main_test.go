package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLI_RootHelpAndVersion(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := runContext(t.Context(), []string{"--help"}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 0 {
		t.Fatalf("--help exit = %d, want 0 (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "db dump") || !strings.Contains(out.String(), "db restore") {
		t.Fatalf("expected db dump/restore in help output: %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	code = runContext(t.Context(), []string{"--version"}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 0 || !strings.Contains(out.String(), "tobiten-cli") {
		t.Fatalf("--version exit=%d out=%q err=%q", code, out.String(), errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = runContext(t.Context(), nil, cliIO{stdout: &out, stderr: &errBuf})
	if code != 2 {
		t.Fatalf("no args exit = %d, want 2", code)
	}

	out.Reset()
	errBuf.Reset()
	code = runContext(t.Context(), []string{"unknown"}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 2 {
		t.Fatalf("unknown cmd exit = %d, want 2", code)
	}
}
