package maintenance

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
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
	err := runChild(t.Context(), failScript, nil, sanitizedBaseEnv(), []string{secret})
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
	err = runChild(ctx, sleepScript, nil, sanitizedBaseEnv(), nil)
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

func TestPrepareConnEnv_RejectsAmbiguousRoutingAndAmbientDB(t *testing.T) {
	t.Setenv("PGDATABASE", "ambient_wrong_db")
	t.Setenv("PGHOST", "ambient-wrong-host")

	ambiguous := []struct {
		name string
		url  string
	}{
		{"multi-host URI", "postgres://u:p@host1:5432,host2:5433/tobiten"},
		{"multi-host query", "postgres://u:p@/tobiten?host=/tmp/s1,/tmp/s2"},
		{"multi-hostaddr", "postgres://u:p@db/tobiten?hostaddr=127.0.0.1,127.0.0.2"},
		{"multi-port", "postgres://u:p@db/tobiten?port=5432,5433"},
		{"target_session_attrs", "postgres://u:p@127.0.0.1:5432/tobiten?target_session_attrs=read-write"},
		{"load_balance_hosts", "postgres://u:p@127.0.0.1:5432/tobiten?load_balance_hosts=random"},
		{"service", "postgres://u:p@127.0.0.1:5432/tobiten?service=prod"},
		{"servicefile", "postgres://u:p@127.0.0.1:5432/tobiten?servicefile=/tmp/pg_service.conf"},
		{"database-less URI with ambient PGDATABASE", "postgres://u:p@127.0.0.1:5432"},
		{"database-less kv with ambient PGDATABASE", "host=127.0.0.1 port=5432 user=u password=p"},
	}
	for _, tc := range ambiguous {
		if _, err := PrepareConnEnv(tc.url); err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	if _, err := SameDatabaseTarget("postgres://u:p@127.0.0.1:5432/src", "postgres://u:p@127.0.0.1:5432"); err == nil {
		t.Fatal("SameDatabaseTarget should reject database-less URL even when PGDATABASE is set")
	}

	// Create a real temporary self-signed CA cert so pgconn.ParseConfig accepts verify-full.
	caPath := writeTempSelfSignedCA(t)

	// Pinned endpoint overrides ambient PG* env vars and preserves TLS settings.
	pinned := &PinnedEndpoint{
		Host:     "10.0.0.5",
		Port:     5439,
		Database: "checked_db",
		User:     "checked_user",
		Password: "checked-password",
	}
	ce, err := PreparePinnedConnEnv(
		"postgres://u:orig@127.0.0.1:5432/orig_db?sslmode=verify-full&sslrootcert="+url.QueryEscape(caPath)+"&ssl_min_protocol_version=TLSv1.3",
		pinned,
	)
	if err != nil {
		t.Fatalf("PreparePinnedConnEnv: %v", err)
	}
	t.Cleanup(func() { _ = ce.Close() })

	envMap := make(map[string]string)
	for _, kv := range ce.Env() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	if envMap["PGHOST"] != "10.0.0.5" || envMap["PGPORT"] != "5439" || envMap["PGDATABASE"] != "checked_db" || envMap["PGUSER"] != "checked_user" {
		t.Fatalf("expected pinned endpoint in env, got: %v", envMap)
	}
	if envMap["PGSSLMODE"] != "verify-full" || envMap["PGSSLROOTCERT"] != caPath || envMap["PGSSLMINPROTOCOLVERSION"] != "TLSv1.3" {
		t.Fatalf("expected TLS params preserved in env, got: %v", envMap)
	}
}

func TestPreparePinnedConnEnv_DNSHostWithPeerIPAndEnvTLS(t *testing.T) {
	caPath := writeTempSelfSignedCA(t)
	t.Setenv("PGSSLMODE", "verify-full")
	t.Setenv("PGSSLROOTCERT", caPath)
	t.Setenv("PGDATABASE", "ambient_wrong_db")
	t.Setenv("PGHOST", "ambient-wrong-host")

	rawURL := "postgres://alice:pw@one.invalid:5432/checked_db"
	effective, err := captureEffectiveSecurityParams(rawURL, true, false)
	if err != nil {
		t.Fatalf("captureEffectiveSecurityParams: %v", err)
	}
	if effective["sslmode"] != "verify-full" || effective["sslrootcert"] != caPath {
		t.Fatalf("expected env TLS settings captured, got: %v", effective)
	}

	pinned := &PinnedEndpoint{
		Host:            "one.invalid",
		HostAddr:        "127.0.0.1",
		Port:            5439,
		Database:        "checked_db",
		User:            "alice",
		Password:        "pw",
		EffectiveParams: effective,
	}
	ce, err := PreparePinnedConnEnv(rawURL, pinned)
	if err != nil {
		t.Fatalf("PreparePinnedConnEnv: %v", err)
	}
	t.Cleanup(func() { _ = ce.Close() })

	envMap := make(map[string]string)
	for _, kv := range ce.Env() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	if envMap["PGHOST"] != "one.invalid" {
		t.Fatalf("PGHOST = %q, want one.invalid (for TLS cert check)", envMap["PGHOST"])
	}
	if envMap["PGHOSTADDR"] != "127.0.0.1" {
		t.Fatalf("PGHOSTADDR = %q, want 127.0.0.1 (pinned peer IP)", envMap["PGHOSTADDR"])
	}
	if envMap["PGPORT"] != "5439" || envMap["PGDATABASE"] != "checked_db" || envMap["PGUSER"] != "alice" {
		t.Fatalf("unexpected pinned endpoint env: %v", envMap)
	}
	if envMap["PGSSLMODE"] != "verify-full" || envMap["PGSSLROOTCERT"] != caPath {
		t.Fatalf("expected env TLS settings forwarded to child, got: %v", envMap)
	}
}

func TestCaptureEffectiveSecurityParams_ImplicitSSLMode(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	t.Setenv("PGSSLROOTCERT", "")

	// Omitted sslmode on non-TLS TCP must stay "prefer", never "require".
	nonTLS, err := captureEffectiveSecurityParams("postgres://reader@one.invalid:5432/demo", true, false)
	if err != nil {
		t.Fatalf("non-TLS TCP: %v", err)
	}
	if nonTLS["sslmode"] != "prefer" {
		t.Fatalf("non-TLS omitted sslmode = %q, want prefer", nonTLS["sslmode"])
	}

	// Omitted sslmode when TLS was actually negotiated upgrades pinned policy to "require".
	tlsOn, err := captureEffectiveSecurityParams("postgres://reader@one.invalid:5432/demo", true, true)
	if err != nil {
		t.Fatalf("TLS TCP: %v", err)
	}
	if tlsOn["sslmode"] != "require" {
		t.Fatalf("TLS omitted sslmode = %q, want require", tlsOn["sslmode"])
	}

	// Omitted sslmode on Unix socket leaves sslmode unset.
	sock, err := captureEffectiveSecurityParams("postgres://reader@/demo?host=/tmp/sock", false, false)
	if err != nil {
		t.Fatalf("unix socket: %v", err)
	}
	if sock["sslmode"] != "" {
		t.Fatalf("unix socket omitted sslmode = %q, want empty", sock["sslmode"])
	}
}

func writeTempSelfSignedCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tobiten-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	f, err := os.OpenFile(caPath, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatalf("create CA file: %v", err)
	}
	if err := pem.Encode(f, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
		_ = f.Close()
		t.Fatalf("encode CA PEM: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close CA file: %v", err)
	}
	return caPath
}
