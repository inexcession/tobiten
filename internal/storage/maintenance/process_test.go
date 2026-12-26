package maintenance

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/storage/embedded"
)

func TestRedactSecrets(t *testing.T) {
	rawPass := "s3cr3t:p@ss/with+chars"
	rawURL := "postgres://tobiten:" + url.QueryEscape(rawPass) + "@db.example.com:5432/tobiten?sslmode=require&sslpassword=keypw"

	input := "connect failed for " + rawURL + " using password=" + rawPass + " and secret='my-secret' and sslpassword=\"keypw\""
	got := RedactSecrets(input, rawURL, rawPass)

	for _, forbidden := range []string{rawPass, url.QueryEscape(rawPass), "keypw", "my-secret", "tobiten:"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("redacted output leaked %q: %s", forbidden, got)
		}
	}
	if !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in output: %s", got)
	}
}

func TestPrepareConnEnv_SecurePGPassAndSanitizedEnv(t *testing.T) {
	t.Setenv("TOBITEN_DATABASE_URL", "postgres://leak:leakpw@example/leak")
	t.Setenv("TOBITEN_RESTORE_TARGET_URL", "postgres://leak2:leakpw2@example/leak2")
	t.Setenv("TOBITEN_ADMIN_PASS", "admin-leak")
	t.Setenv("TOBITEN_SECRET_KEY", "secret-leak")
	t.Setenv("PGPASSWORD", "parent-pgpassword-leak")

	password := `p@ss:word\with:special`
	rawURL := "postgres://alice:" + url.QueryEscape(password) + "@127.0.0.1:5433/mydb?sslmode=verify-full&connect_timeout=5"

	ce, err := PrepareConnEnv(rawURL)
	if err != nil {
		t.Fatalf("PrepareConnEnv: %v", err)
	}
	t.Cleanup(func() { _ = ce.Close() })

	if ce.DBName() != "mydb" {
		t.Fatalf("DBName = %q, want mydb", ce.DBName())
	}

	envMap := make(map[string]string)
	for _, kv := range ce.Env() {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			envMap[k] = v
		}
	}

	for _, stripped := range []string{
		"TOBITEN_DATABASE_URL",
		"TOBITEN_RESTORE_TARGET_URL",
		"TOBITEN_ADMIN_PASS",
		"TOBITEN_SECRET_KEY",
		"PGPASSWORD",
	} {
		if _, exists := envMap[stripped]; exists {
			t.Fatalf("expected %s to be stripped from child env", stripped)
		}
	}

	if envMap["PGHOST"] != "127.0.0.1" || envMap["PGPORT"] != "5433" || envMap["PGUSER"] != "alice" || envMap["PGDATABASE"] != "mydb" {
		t.Fatalf("unexpected PG env vars: %v", envMap)
	}
	if envMap["PGSSLMODE"] != "verify-full" || envMap["PGCONNECT_TIMEOUT"] != "5" {
		t.Fatalf("unexpected SSL/timeout env vars: %v", envMap)
	}

	pgpassPath := envMap["PGPASSFILE"]
	if pgpassPath == "" {
		t.Fatal("expected PGPASSFILE to be set when password is present")
	}

	dirInfo, err := os.Stat(filepath.Dir(pgpassPath))
	if err != nil {
		t.Fatalf("stat pgpass dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0700 {
		t.Fatalf("pgpass dir perm = %o, want 0700", perm)
	}

	fileInfo, err := os.Stat(pgpassPath)
	if err != nil {
		t.Fatalf("stat pgpass file: %v", err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0600 {
		t.Fatalf("pgpass file perm = %o, want 0600", perm)
	}

	contentBytes, err := os.ReadFile(pgpassPath)
	if err != nil {
		t.Fatalf("read pgpass file: %v", err)
	}
	wantLine := `127.0.0.1:5433:mydb:alice:p@ss\:word\\with\:special` + "\n"
	if string(contentBytes) != wantLine {
		t.Fatalf("pgpass line = %q, want %q", string(contentBytes), wantLine)
	}

	if err := ce.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(pgpassPath)); !os.IsNotExist(err) {
		t.Fatalf("expected temp pgpass dir to be removed on Close, stat err = %v", err)
	}
}

func TestPrepareConnEnv_UnixSocketAndRejectsSSLPassword(t *testing.T) {
	ce, err := PrepareConnEnv("postgres://postgres:pw@/mydb?host=/tmp/tbt-sock&port=5432")
	if err != nil {
		t.Fatalf("PrepareConnEnv unix socket: %v", err)
	}
	t.Cleanup(func() { _ = ce.Close() })

	var pgpassPath string
	for _, kv := range ce.Env() {
		if after, ok := strings.CutPrefix(kv, "PGPASSFILE="); ok {
			pgpassPath = after
		}
	}
	data, err := os.ReadFile(pgpassPath)
	if err != nil {
		t.Fatalf("read pgpass: %v", err)
	}
	if !strings.HasPrefix(string(data), "*:5432:mydb:postgres:pw\n") {
		t.Fatalf("expected wildcard host for unix socket pgpass line, got %q", string(data))
	}

	badURL := "postgres://alice:pw@127.0.0.1:5432/mydb?sslpassword=topsecretkeypass"
	_, err = PrepareConnEnv(badURL)
	if err == nil {
		t.Fatal("expected sslpassword URL to be rejected")
	}
	if strings.Contains(err.Error(), "topsecretkeypass") || strings.Contains(err.Error(), ":pw@") {
		t.Fatalf("error leaked secret: %v", err)
	}
}

func TestSameDatabaseTargetAndLocalDir(t *testing.T) {
	same, err := SameDatabaseTarget(
		"postgres://u1:p1@localhost/tobiten?sslmode=disable",
		"postgres://u2:p2@127.0.0.1:5432/tobiten",
	)
	if err != nil || !same {
		t.Fatalf("SameDatabaseTarget = (%v, %v), want (true, nil)", same, err)
	}

	same, err = SameDatabaseTarget(
		"postgres://u1:p1@127.0.0.1:5432/source_db",
		"postgres://u1:p1@127.0.0.1:5432/target_db",
	)
	if err != nil || same {
		t.Fatalf("SameDatabaseTarget different db = (%v, %v), want (false, nil)", same, err)
	}

	dir := t.TempDir()
	realPGDir := filepath.Join(dir, "real-postgres")
	if err := os.MkdirAll(realPGDir, 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	linkDir := filepath.Join(dir, "link-postgres")
	if err := os.Symlink(realPGDir, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	targetURL := "postgres://postgres@/postgres?host=" + url.QueryEscape(linkDir) + "&port=5432"
	isLocal, err := TargetsLocalPostgresDir(targetURL, realPGDir)
	if err != nil || !isLocal {
		t.Fatalf("TargetsLocalPostgresDir = (%v, %v), want (true, nil)", isLocal, err)
	}
}

func TestResolveTools_RealPG18AndRejectsBadExplicit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	tools, err := ResolveTools(ctx, "", func(major int) bool {
		return major == embedded.PinnedMajor
	}, false)
	if err != nil {
		t.Fatalf("ResolveTools real PG18: %v", err)
	}
	if tools.PgDumpMajor != 18 || tools.PgRestoreMajor != 18 {
		t.Fatalf("unexpected tool majors: dump=%d restore=%d", tools.PgDumpMajor, tools.PgRestoreMajor)
	}

	emptyDir := t.TempDir()
	if _, err := ResolveTools(ctx, emptyDir, func(major int) bool { return major == 18 }, true); err == nil {
		t.Fatal("expected explicit empty dir to fail without falling back to PATH")
	}

	fakeDir := t.TempDir()
	for _, name := range []string{"pg_dump", "pg_restore"} {
		p := filepath.Join(fakeDir, name)
		script := "#!/bin/sh\necho '" + name + " (PostgreSQL) 17.2'\n"
		if err := os.WriteFile(p, []byte(script), 0755); err != nil {
			t.Fatalf("write fake %s: %v", name, err)
		}
	}
	if _, err := ResolveTools(ctx, fakeDir, func(major int) bool { return major >= 18 }, true); err == nil {
		t.Fatal("expected PG17 explicit dir to be rejected")
	}
}

func TestRunChild_CancellationAndRedaction(t *testing.T) {
	dir := t.TempDir()
	secret := "super-secret-child-token"

	failScript := filepath.Join(dir, "fail.sh")
	body := "#!/bin/sh\necho 'error password=" + secret + " postgres://u:" + secret + "@h/db' >&2\nexit 1\n"
	if err := os.WriteFile(failScript, []byte(body), 0755); err != nil {
		t.Fatalf("write fail script: %v", err)
	}
	err := runChild(t.Context(), failScript, nil, sanitizedBaseEnv(), nil, []string{secret})
	if err == nil {
		t.Fatal("expected failure")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("runChild leaked secret: %v", err)
	}

	sleepScript := filepath.Join(dir, "sleep.sh")
	if err := os.WriteFile(sleepScript, []byte("#!/bin/sh\nexec sleep 30\n"), 0755); err != nil {
		t.Fatalf("write sleep script: %v", err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	go func() {
		time.Sleep(150 * time.Millisecond)
		cancel(ErrOwnershipLost)
	}()
	start := time.Now()
	err = runChild(ctx, sleepScript, nil, sanitizedBaseEnv(), nil, nil)
	if !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("expected ErrOwnershipLost, got: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("child cancellation took too long: %s", elapsed)
	}

	bb := newBoundedBuffer(16)
	_, _ = bb.Write([]byte("0123456789abcdef"))
	_, _ = bb.Write([]byte("overflow"))
	if got := bb.String(); !strings.Contains(got, "truncated") || len(got) > 40 {
		t.Fatalf("unexpected boundedBuffer output: %q", got)
	}

	ce, err := PrepareConnEnv("postgres://postgres@127.0.0.1:5432/postgres")
	if err != nil {
		t.Fatalf("PrepareConnEnv no-pass: %v", err)
	}
	defer func() { _ = ce.Close() }()
	if slices.ContainsFunc(ce.Env(), func(kv string) bool { return strings.HasPrefix(kv, "PGPASSFILE=") }) {
		t.Fatal("expected no PGPASSFILE when password is empty")
	}
}
