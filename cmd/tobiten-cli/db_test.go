package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLI_DBHelpAndInvalidArgs(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := runContext(t.Context(), []string{"db", "--help"}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("db --help exit = %d, want 0", code)
	}
	if !strings.Contains(out.String(), "dump") || !strings.Contains(out.String(), "restore") {
		t.Fatalf("unexpected db help output: %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runContext(t.Context(), []string{"db", "dump", "--help"}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("db dump --help exit = %d, want 0", code)
	}
	if !strings.Contains(out.String(), "--output") {
		t.Fatalf("expected --output in dump help: %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := runContext(t.Context(), []string{"db", "restore", "--help"}, cliIO{stdout: &out, stderr: &errBuf}); code != 0 {
		t.Fatalf("db restore --help exit = %d, want 0", code)
	}
	if !strings.Contains(out.String(), "--target") || !strings.Contains(out.String(), "TOBITEN_RESTORE_TARGET_URL") {
		t.Fatalf("expected --target and TOBITEN_RESTORE_TARGET_URL in restore help: %s", out.String())
	}

	// Missing required restore flags.
	errBuf.Reset()
	if code := runContext(t.Context(), []string{"db", "restore"}, cliIO{stdout: &out, stderr: &errBuf}); code != 2 {
		t.Fatalf("restore missing --file exit = %d, want 2", code)
	}

	errBuf.Reset()
	if code := runContext(t.Context(), []string{"db", "restore", "--file", "/tmp/a.dump"}, cliIO{stdout: &out, stderr: &errBuf}); code != 2 {
		t.Fatalf("restore missing --target exit = %d, want 2", code)
	}

	// Unknown subcommand.
	errBuf.Reset()
	if code := runContext(t.Context(), []string{"db", "bogus"}, cliIO{stdout: &out, stderr: &errBuf}); code != 2 {
		t.Fatalf("db bogus exit = %d, want 2", code)
	}
}

func TestCLI_InvalidConfigAndNoEnvLeak(t *testing.T) {
	secret := "top-secret-cli-config-pw"
	t.Setenv("TOBITEN_STORAGE_MODE", "local")
	t.Setenv("TOBITEN_DATABASE_URL", "postgres://user:"+secret+"@127.0.0.1:5432/db")

	envFile := filepath.Join(t.TempDir(), "tobiten.env")
	origEnv := "TOBITEN_LOG_LEVEL=info\n"
	if err := os.WriteFile(envFile, []byte(origEnv), 0600); err != nil {
		t.Fatalf("write env file: %v", err)
	}

	var out, errBuf bytes.Buffer
	code := runContext(t.Context(), []string{"db", "dump", "--env-file", envFile}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 1 {
		t.Fatalf("invalid config exit = %d, want 1 (stderr=%s)", code, errBuf.String())
	}
	if strings.Contains(out.String(), secret) || strings.Contains(errBuf.String(), secret) {
		t.Fatalf("CLI leaked secret in output: out=%q err=%q", out.String(), errBuf.String())
	}

	afterEnv, err := os.ReadFile(envFile)
	if err != nil || string(afterEnv) != origEnv {
		t.Fatalf("env file was modified: %q (err=%v)", string(afterEnv), err)
	}
}

func TestSplitSubcommandFlags(t *testing.T) {
	sub, rest, help, err := splitSubcommandFlags([]string{
		"--data-dir", "/tmp/data",
		"--output=/tmp/out.dump",
		"--storage-mode", "local",
	}, dumpValueFlags)
	if err != nil || help {
		t.Fatalf("splitSubcommandFlags err=%v help=%v", err, help)
	}
	if sub["output"] != "/tmp/out.dump" {
		t.Fatalf("output = %q, want /tmp/out.dump", sub["output"])
	}
	if len(rest) != 4 || rest[0] != "--data-dir" || rest[1] != "/tmp/data" {
		t.Fatalf("unexpected remaining flags: %v", rest)
	}

	if _, _, _, err := splitSubcommandFlags([]string{"positional"}, dumpValueFlags); err == nil {
		t.Fatal("expected error for positional argument")
	}
	if _, _, _, err := splitSubcommandFlags([]string{"--output"}, dumpValueFlags); err == nil {
		t.Fatal("expected error for missing value")
	}
}
