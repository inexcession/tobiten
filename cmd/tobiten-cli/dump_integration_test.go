package main

import (
	"bytes"
	"context"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/maintenance"
	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/inexcession/tobiten/internal/testdb"
)

func initAndSeedLocalCluster(t *testing.T, dataDir string, seed func(context.Context, *pgx.Conn)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	sup, err := embedded.New(embedded.Options{
		DataDir: filepath.Join(dataDir, "postgres"),
		NoSync:  true,
	})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	if err := sup.Start(ctx); err != nil {
		t.Fatalf("sup.Start: %v", err)
	}
	conn, err := pgx.Connect(ctx, sup.DatabaseURL())
	if err != nil {
		_ = sup.Stop(context.Background())
		t.Fatalf("connect local cluster: %v", err)
	}
	if err := migrations.RunFS(ctx, conn, migrations.CoreFS); err != nil {
		_ = conn.Close(ctx)
		_ = sup.Stop(context.Background())
		t.Fatalf("migrate local cluster: %v", err)
	}
	if seed != nil {
		seed(ctx, conn)
	}
	_ = conn.Close(ctx)
	if err := sup.Stop(ctx); err != nil {
		t.Fatalf("sup.Stop: %v", err)
	}
}

func assertArchiveListsZstd(t *testing.T, archivePath string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tools, err := maintenance.ResolveTools(ctx, "", func(major int) bool { return major == 18 }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}
	cmd := exec.CommandContext(ctx, tools.PgRestore, "--list", archivePath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("pg_restore --list failed: %v (output: %s)", err, string(out))
	}
	text := string(out)
	if !strings.Contains(strings.ToLower(text), "zstd") {
		t.Fatalf("expected zstd compression in pg_restore --list header, got:\n%s", text)
	}
	if !strings.Contains(text, "schema_migrations") {
		t.Fatalf("expected schema_migrations in pg_restore --list output, got:\n%s", text)
	}
}

func TestCLI_DumpLocalDefaultPathPermissionsAndNoOverwrite(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	initAndSeedLocalCluster(t, dataDir, func(ctx context.Context, conn *pgx.Conn) {
		if _, err := conn.Exec(ctx, "INSERT INTO system_settings (key, value) VALUES ('test.key', '\"local-ok\"'::jsonb)"); err != nil {
			t.Fatalf("seed local setting: %v", err)
		}
	})

	envFile := filepath.Join(t.TempDir(), "tobiten.env")
	envContent := "TOBITEN_STORAGE_MODE=local\nTOBITEN_DATA_DIR=" + dataDir + "\n"
	if err := os.WriteFile(envFile, []byte(envContent), 0600); err != nil {
		t.Fatalf("write env: %v", err)
	}
	t.Setenv("TOBITEN_STORAGE_MODE", "")
	t.Setenv("TOBITEN_DATABASE_URL", "")
	t.Setenv("TOBITEN_DATA_DIR", "")

	var out, errBuf bytes.Buffer
	code := runContext(t.Context(), []string{"db", "dump", "--env-file", envFile}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 0 {
		t.Fatalf("local dump exit = %d, want 0 (stderr=%s)", code, errBuf.String())
	}

	backupsDir := filepath.Join(dataDir, "backups")
	dirInfo, err := os.Stat(backupsDir)
	if err != nil || dirInfo.Mode().Perm() != 0700 {
		t.Fatalf("backups dir perm = %v (err=%v), want 0700", dirInfo.Mode().Perm(), err)
	}
	entries, err := os.ReadDir(backupsDir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("expected 2 files (.dump and .sha256) in %s, got %v (err=%v)", backupsDir, entries, err)
	}
	var archivePath string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".dump") {
			archivePath = filepath.Join(backupsDir, e.Name())
		}
	}
	if archivePath == "" {
		t.Fatalf("expected .dump archive in %s, got %v", backupsDir, entries)
	}
	fileInfo, err := os.Stat(archivePath)
	if err != nil || fileInfo.Mode().Perm() != 0600 {
		t.Fatalf("archive perm = %v (err=%v), want 0600", fileInfo.Mode().Perm(), err)
	}
	digestInfo, err := os.Stat(maintenance.DigestPath(archivePath))
	if err != nil || digestInfo.Mode().Perm() != 0600 {
		t.Fatalf("digest sidecar perm = %v (err=%v), want 0600", digestInfo.Mode().Perm(), err)
	}
	assertArchiveListsZstd(t, archivePath)

	// Verify existing file refusal leaves original bytes untouched.
	origBytes, _ := os.ReadFile(archivePath)
	out.Reset()
	errBuf.Reset()
	code = runContext(t.Context(), []string{"db", "dump", "--env-file", envFile, "--output", archivePath}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 1 {
		t.Fatalf("overwrite attempt exit = %d, want 1", code)
	}
	afterBytes, _ := os.ReadFile(archivePath)
	if !bytes.Equal(origBytes, afterBytes) {
		t.Fatal("existing dump file was overwritten")
	}

	// Verify .env was untouched.
	afterEnv, err := os.ReadFile(envFile)
	if err != nil || string(afterEnv) != envContent {
		t.Fatalf(".env was modified: %q (err=%v)", string(afterEnv), err)
	}
}

func TestCLI_DumpHostedWithSCRAMAuthNoSecretLeak(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// Spin up a disposable SCRAM-authenticated PG18 cluster to prove PGPASSFILE works end-to-end.
	tools, err := maintenance.ResolveTools(ctx, "", func(major int) bool { return major == 18 }, false)
	if err != nil {
		t.Fatalf("ResolveTools: %v", err)
	}
	dir := t.TempDir()
	pgData := filepath.Join(dir, "pg")
	pw := "scram-secret:pass\\word"
	pwFile := filepath.Join(dir, "pw")
	if err := os.WriteFile(pwFile, []byte(pw+"\n"), 0600); err != nil {
		t.Fatalf("write pwfile: %v", err)
	}

	initCmd := exec.CommandContext(ctx, filepath.Join(tools.BinDir, "initdb"),
		"-D", pgData, "-U", "tobiten", "--auth=scram-sha-256", "--pwfile="+pwFile, "--no-sync")
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("initdb scram: %v (%s)", err, string(out))
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()

	pgCtl := filepath.Join(tools.BinDir, "pg_ctl")
	logFile := filepath.Join(dir, "pg.log")
	opts := "-p " + strconv.Itoa(port) + " -h 127.0.0.1 -k '' -c fsync=off -c synchronous_commit=off"
	startCmd := exec.CommandContext(ctx, pgCtl, "-w", "-D", pgData, "-l", logFile, "-o", opts, "start")
	if out, err := startCmd.CombinedOutput(); err != nil {
		t.Fatalf("pg_ctl start scram: %v (%s)", err, string(out))
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = exec.CommandContext(stopCtx, pgCtl, "-w", "-D", pgData, "-m", "immediate", "stop").Run()
	})

	u := &url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword("tobiten", pw),
		Host:     net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
		Path:     "/postgres",
		RawQuery: "sslmode=disable",
	}
	dbURL := u.String()

	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect scram: %v", err)
	}
	if err := migrations.RunFS(ctx, conn, migrations.CoreFS); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("migrate scram: %v", err)
	}
	_ = conn.Close(ctx)

	t.Setenv("TOBITEN_STORAGE_MODE", "postgres")
	t.Setenv("TOBITEN_DATABASE_URL", dbURL)
	archivePath := filepath.Join(t.TempDir(), "scram.dump")
	var out, errBuf bytes.Buffer
	code := runContext(ctx, []string{"db", "dump", "--output", archivePath}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 0 {
		t.Fatalf("scram hosted dump exit = %d, stderr=%s", code, errBuf.String())
	}
	for _, forbidden := range []string{pw, url.QueryEscape(pw), dbURL} {
		if strings.Contains(out.String(), forbidden) || strings.Contains(errBuf.String(), forbidden) {
			t.Fatalf("output leaked secret %q", forbidden)
		}
	}
	assertArchiveListsZstd(t, archivePath)

	// Verify restore against SCRAM-authenticated disposable target via hosted testdb too.
	targetDB := testdb.New(t)
	targetDB.Close()
	out.Reset()
	errBuf.Reset()
	code = runContext(ctx, []string{"db", "restore", "--file", archivePath, "--target", targetDB.URL}, cliIO{stdout: &out, stderr: &errBuf})
	if code != 0 {
		t.Fatalf("scram restore exit = %d, stderr=%s", code, errBuf.String())
	}
}
