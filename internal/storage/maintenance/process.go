// Package maintenance implements offline PostgreSQL maintenance operations
// (exclusive sessions, dump, and fresh restore) using compatible pg_dump and
// pg_restore binaries without starting HTTP handlers, workers, or migrations.
package maintenance

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/inexcession/tobiten/internal/storage/embedded"
)

const (
	toolProbeTimeout       = 3 * time.Second
	toolProbeWaitDelay     = 500 * time.Millisecond
	childWaitDelay         = 2 * time.Second
	maxCapturedStderrBytes = 64 * 1024
)

var (
	toolVersionRegex    = regexp.MustCompile(`(?i)(?:pg_dump|pg_restore)\s+(?:\([^\)]+\)\s+)?(\d+)(?:\.(\d+))?`)
	postgresURIRegex    = regexp.MustCompile(`(?i)postgres(?:ql)?://[^\s"'` + "`" + `]+`)
	sensitiveKVRegex    = regexp.MustCompile(`(?i)\b(password|sslpassword|pass|secret|token)\s*=\s*(?:'[^']*'|"[^"]*"|\S+)`)
	sensitiveQueryNames = map[string]bool{
		"password":    true,
		"sslpassword": true,
		"passfile":    true,
	}
	strippedEnvKeys = map[string]bool{
		"TOBITEN_DATABASE_URL":       true,
		"TOBITEN_RESTORE_TARGET_URL": true,
		"TOBITEN_ADMIN_PASS":         true,
		"TOBITEN_SECRET_KEY":         true,
		"PGPASSWORD":                 true,
		"PGPASSFILE":                 true,
		"PGHOST":                     true,
		"PGHOSTADDR":                 true,
		"PGPORT":                     true,
		"PGUSER":                     true,
		"PGDATABASE":                 true,
		"PGSSLMODE":                  true,
		"PGSSLROOTCERT":              true,
		"PGSSLCERT":                  true,
		"PGSSLKEY":                   true,
		"PGSSLCRL":                   true,
		"PGSSLCRLDIR":                true,
		"PGSSLPASSWORD":              true,
		"PGSSLMINPROTOCOLVERSION":    true,
		"PGSSLMAXPROTOCOLVERSION":    true,
		"PGCHANNELBINDING":           true,
		"PGCONNECT_TIMEOUT":          true,
		"PGAPPNAME":                  true,
		"PGTARGETSESSIONATTRS":       true,
		"PGLOADBALANCEHOSTS":         true,
		"PGSERVICE":                  true,
		"PGSERVICEFILE":              true,
		"PGOPTIONS":                  true,
		"LANG":                       true,
	}
	ambiguousConnParams = map[string]bool{
		"target_session_attrs": true,
		"load_balance_hosts":   true,
		"service":              true,
		"servicefile":          true,
	}
)

// Tools holds validated paths and version details for pg_dump and pg_restore.
type Tools struct {
	BinDir           string
	PgDump           string
	PgRestore        string
	PgDumpMajor      int
	PgRestoreMajor   int
	PgDumpVersion    string
	PgRestoreVersion string
}

// ResolveTools locates and validates pg_dump and pg_restore from a compatible
// PostgreSQL binary directory. It reuses embedded.FindBinDirMatchingContext
// first. When allowClientOnly is true and server binaries are absent, it also
// checks client-only directories without falling back away from an explicit
// binary directory.
func ResolveTools(ctx context.Context, explicitBinDir string, match func(major int) bool, allowClientOnly bool) (Tools, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Tools{}, err
	}

	var firstErr error
	binDir, err := embedded.FindBinDirMatchingContext(ctx, explicitBinDir, match)
	if err == nil {
		return validateToolsInDir(ctx, binDir, match)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return Tools{}, ctxErr
	}
	firstErr = err

	if !allowClientOnly {
		return Tools{}, firstErr
	}

	candidates := clientOnlyCandidateDirs(explicitBinDir)
	seen := make(map[string]bool, len(candidates))
	for _, dir := range candidates {
		if err := ctx.Err(); err != nil {
			return Tools{}, err
		}
		clean, absErr := filepath.Abs(dir)
		if absErr != nil {
			clean = filepath.Clean(dir)
		}
		if seen[clean] {
			continue
		}
		seen[clean] = true
		tools, valErr := validateToolsInDir(ctx, clean, match)
		if valErr == nil {
			return tools, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Tools{}, ctxErr
		}
		if explicitBinDir != "" || os.Getenv("TOBITEN_PG_BIN") != "" {
			return Tools{}, fmt.Errorf("compatible postgresql client tools in %q are invalid: %w", clean, valErr)
		}
	}

	return Tools{}, firstErr
}

func clientOnlyCandidateDirs(explicitBinDir string) []string {
	if explicitBinDir != "" {
		return []string{explicitBinDir}
	}
	if envBin := os.Getenv("TOBITEN_PG_BIN"); envBin != "" {
		return []string{envBin}
	}
	dirs := []string{
		fmt.Sprintf("/opt/local/lib/postgresql%d/bin", embedded.PinnedMajor),
		fmt.Sprintf("/opt/homebrew/opt/postgresql@%d/bin", embedded.PinnedMajor),
		fmt.Sprintf("/usr/local/opt/postgresql@%d/bin", embedded.PinnedMajor),
		fmt.Sprintf("/usr/lib/postgresql/%d/bin", embedded.PinnedMajor),
	}
	if pathBin, err := exec.LookPath("pg_dump"); err == nil {
		dirs = append(dirs, filepath.Dir(pathBin))
	}
	return dirs
}

func validateToolsInDir(ctx context.Context, binDir string, match func(major int) bool) (Tools, error) {
	if binDir == "" {
		return Tools{}, errors.New("postgresql binary directory is empty")
	}

	dumpPath := filepath.Join(binDir, "pg_dump")
	restorePath := filepath.Join(binDir, "pg_restore")

	dumpMajor, dumpVer, err := probeToolBinary(ctx, dumpPath, "pg_dump", match)
	if err != nil {
		return Tools{}, err
	}
	restoreMajor, restoreVer, err := probeToolBinary(ctx, restorePath, "pg_restore", match)
	if err != nil {
		return Tools{}, err
	}

	return Tools{
		BinDir:           binDir,
		PgDump:           dumpPath,
		PgRestore:        restorePath,
		PgDumpMajor:      dumpMajor,
		PgRestoreMajor:   restoreMajor,
		PgDumpVersion:    dumpVer,
		PgRestoreVersion: restoreVer,
	}, nil
}

func probeToolBinary(ctx context.Context, binPath, name string, match func(major int) bool) (int, string, error) {
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	fi, err := os.Stat(binPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, "", fmt.Errorf("missing required postgresql binary %q in %s", name, filepath.Dir(binPath))
		}
		return 0, "", fmt.Errorf("cannot stat binary %q: %w", name, err)
	}
	if fi.IsDir() {
		return 0, "", fmt.Errorf("binary %q is a directory", binPath)
	}
	if (fi.Mode().Perm() & 0111) == 0 {
		return 0, "", fmt.Errorf("binary %q is not executable", binPath)
	}

	cmdCtx, cancel := context.WithTimeout(ctx, toolProbeTimeout)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, binPath, "--version")
	cmd.WaitDelay = toolProbeWaitDelay
	out, err := cmd.Output()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, "", fmt.Errorf("failed to run %s --version: %w", name, ctxErr)
		}
		return 0, "", fmt.Errorf("failed to run %s --version: %w", name, err)
	}

	verLine := strings.TrimSpace(string(out))
	matches := toolVersionRegex.FindStringSubmatch(verLine)
	if len(matches) < 2 {
		return 0, "", fmt.Errorf("unable to parse %s version string %q", name, verLine)
	}
	major, convErr := strconv.Atoi(matches[1])
	if convErr != nil {
		return 0, "", fmt.Errorf("invalid %s major version in %q: %w", name, verLine, convErr)
	}
	if match != nil && !match(major) {
		return 0, "", fmt.Errorf("%s has major version %d, which does not satisfy version requirements", name, major)
	}
	return major, verLine, nil
}

// PinnedEndpoint captures the exact PostgreSQL endpoint verified by the owner
// session so child tools connect to the same database without ambient defaults.
// For TCP connections, Host preserves the DNS name for TLS certificate checks
// while HostAddr pins libpq to the numeric peer IP actually connected to.
type PinnedEndpoint struct {
	Host            string
	HostAddr        string
	Port            uint16
	Database        string
	User            string
	Password        string
	EffectiveParams map[string]string
}

// ConnEnv holds a sanitized environment and temporary 0600 pgpass file for
// invoking pg_dump or pg_restore without secret-bearing child arguments.
type ConnEnv struct {
	env     []string
	dbName  string
	secrets []string
	tempDir string
	closed  bool
}

// PrepareConnEnv parses rawURL and builds a child environment plus an optional
// temporary 0600 pgpass file so credentials never appear in argv.
// It rejects ambiguous multi-host/routing parameters and missing explicit database names.
func PrepareConnEnv(rawURL string) (*ConnEnv, error) {
	return PreparePinnedConnEnv(rawURL, nil)
}

// PreparePinnedConnEnv builds a child environment pinned to the specified
// verified owner endpoint (when non-nil) and the safe connection parameters
// from rawURL, rejecting ambiguous multi-host/routing parameters and missing
// explicit database names.
func PreparePinnedConnEnv(rawURL string, pinned *PinnedEndpoint) (*ConnEnv, error) {
	secrets := extractSecrets(rawURL)
	if strings.TrimSpace(rawURL) == "" {
		return nil, errors.New("database connection URL is empty")
	}

	params, explicitDB, err := validateSingleEndpointURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid database connection URL: %s", RedactSecrets(err.Error(), secrets...))
	}

	cfg, err := pgconn.ParseConfig(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid database connection URL: %s", RedactSecrets(err.Error(), secrets...))
	}
	if cfg.Password != "" {
		secrets = appendSecret(secrets, cfg.Password)
	}
	if pinned != nil && pinned.Password != "" {
		secrets = appendSecret(secrets, pinned.Password)
	}
	secrets = appendSecret(secrets, rawURL)

	host, hostAddr, port, dbName, user, password := resolveEffectiveEndpoint(cfg, explicitDB, pinned)
	if err := validateSafeDBName(dbName); err != nil {
		return nil, err
	}

	effectiveParams := resolveEffectiveSecurityParams(params, pinned)
	if pw, ok := effectiveParams["sslpassword"]; ok && pw != "" {
		return nil, errors.New("sslpassword is not supported for child tool execution; use an unencrypted key file or external credential mechanism")
	}
	if os.Getenv("PGSSLPASSWORD") != "" {
		return nil, errors.New("PGSSLPASSWORD is not supported for child tool execution; use an unencrypted key file or external credential mechanism")
	}
	if hostAddr != "" {
		effectiveParams["hostaddr"] = hostAddr
	}

	ce := &ConnEnv{
		env:     buildChildPGEnv(host, port, dbName, user, effectiveParams),
		dbName:  dbName,
		secrets: secrets,
	}

	if password != "" {
		dir, err := writeTempPGPass(host, port, dbName, user, password)
		if err != nil {
			return nil, err
		}
		ce.tempDir = dir
		ce.env = append(ce.env, "PGPASSFILE="+filepath.Join(dir, "pgpass"))
	}

	return ce, nil
}

func resolveEffectiveEndpoint(cfg *pgconn.Config, explicitDB string, pinned *PinnedEndpoint) (string, string, uint16, string, string, string) {
	host, hostAddr, port, dbName, user, password := cfg.Host, "", cfg.Port, explicitDB, cfg.User, cfg.Password
	if pinned == nil {
		return host, hostAddr, port, dbName, user, password
	}
	if pinned.Host != "" {
		host = pinned.Host
	}
	if pinned.HostAddr != "" {
		hostAddr = pinned.HostAddr
	}
	if pinned.Port > 0 {
		port = pinned.Port
	}
	if pinned.Database != "" {
		dbName = pinned.Database
	}
	if pinned.User != "" {
		user = pinned.User
	}
	if pinned.Password != "" {
		password = pinned.Password
	}
	return host, hostAddr, port, dbName, user, password
}

var effectiveSecurityEnvMapping = []struct{ queryKey, envKey string }{
	{"sslmode", "PGSSLMODE"},
	{"sslrootcert", "PGSSLROOTCERT"},
	{"sslcert", "PGSSLCERT"},
	{"sslkey", "PGSSLKEY"},
	{"sslcrl", "PGSSLCRL"},
	{"sslcrldir", "PGSSLCRLDIR"},
	{"ssl_min_protocol_version", "PGSSLMINPROTOCOLVERSION"},
	{"ssl_max_protocol_version", "PGSSLMAXPROTOCOLVERSION"},
	{"channel_binding", "PGCHANNELBINDING"},
	{"connect_timeout", "PGCONNECT_TIMEOUT"},
	{"application_name", "PGAPPNAME"},
}

// resolveEffectiveSecurityParams merges security/TLS parameters from the URL,
// the pinned owner snapshot, and ambient PG* env vars (in priority order:
// pinned > URL > environment) so verified TLS settings always reach the child.
func resolveEffectiveSecurityParams(urlParams map[string]string, pinned *PinnedEndpoint) map[string]string {
	merged := make(map[string]string, len(effectiveSecurityEnvMapping)+1)
	for _, entry := range effectiveSecurityEnvMapping {
		if val := strings.TrimSpace(os.Getenv(entry.envKey)); val != "" {
			merged[entry.queryKey] = val
		}
	}
	for k, v := range urlParams {
		if strings.TrimSpace(v) != "" {
			merged[k] = v
		}
	}
	if pinned != nil {
		for k, v := range pinned.EffectiveParams {
			if strings.TrimSpace(v) != "" {
				merged[k] = v
			}
		}
	}
	return merged
}

// captureEffectiveSecurityParams records the effective TLS/connection policy
// for the owner connection from rawURL and the current environment. If the
// connected pgx config enables TLS without an explicit sslmode, the policy is
// derived conservatively (matching verify-full / verify-ca / require).
func captureEffectiveSecurityParams(rawURL string, tlsCfg *tls.Config) (map[string]string, error) {
	urlParams := extractConnQueryParams(rawURL)
	if pw := os.Getenv("PGSSLPASSWORD"); pw != "" {
		return nil, errors.New("PGSSLPASSWORD is not supported for child tool execution")
	}
	if pw := urlParams["sslpassword"]; pw != "" {
		return nil, errors.New("sslpassword is not supported for child tool execution")
	}
	merged := resolveEffectiveSecurityParams(urlParams, nil)
	if tlsCfg != nil && merged["sslmode"] == "" {
		switch {
		case !tlsCfg.InsecureSkipVerify && tlsCfg.ServerName != "":
			merged["sslmode"] = "verify-full"
		case !tlsCfg.InsecureSkipVerify && tlsCfg.RootCAs != nil:
			merged["sslmode"] = "verify-ca"
		default:
			merged["sslmode"] = "require"
		}
	}
	return merged, nil
}

func peerTCPAddress(remote net.Addr) (string, uint16) {
	tcpAddr, ok := remote.(*net.TCPAddr)
	if !ok || tcpAddr == nil || tcpAddr.IP == nil {
		return "", 0
	}
	return tcpAddr.IP.String(), uint16(tcpAddr.Port)
}

func buildChildPGEnv(host string, port uint16, dbName, user string, params map[string]string) []string {
	env := sanitizedBaseEnv()
	if host != "" {
		env = append(env, "PGHOST="+host)
	}
	if port > 0 {
		env = append(env, "PGPORT="+strconv.Itoa(int(port)))
	}
	if user != "" {
		env = append(env, "PGUSER="+user)
	}
	env = append(env, "PGDATABASE="+dbName)

	for _, key := range []struct{ queryKey, envKey string }{
		{"hostaddr", "PGHOSTADDR"},
		{"sslmode", "PGSSLMODE"},
		{"sslrootcert", "PGSSLROOTCERT"},
		{"sslcert", "PGSSLCERT"},
		{"sslkey", "PGSSLKEY"},
		{"sslcrl", "PGSSLCRL"},
		{"sslcrldir", "PGSSLCRLDIR"},
		{"ssl_min_protocol_version", "PGSSLMINPROTOCOLVERSION"},
		{"ssl_max_protocol_version", "PGSSLMAXPROTOCOLVERSION"},
		{"channel_binding", "PGCHANNELBINDING"},
		{"connect_timeout", "PGCONNECT_TIMEOUT"},
		{"application_name", "PGAPPNAME"},
	} {
		if val, ok := params[key.queryKey]; ok && val != "" {
			env = append(env, key.envKey+"="+val)
		}
	}
	return env
}

func writeTempPGPass(host string, port uint16, dbName, user, password string) (string, error) {
	dir, err := os.MkdirTemp("", "tobiten-pgpass-*")
	if err != nil {
		return "", fmt.Errorf("failed to create credential directory: %w", err)
	}
	pgpassPath := filepath.Join(dir, "pgpass")
	line := formatPGPassLine(host, port, dbName, user, password)
	if err := writePrivateFile(pgpassPath, []byte(line)); err != nil {
		_ = os.RemoveAll(dir)
		return "", fmt.Errorf("failed to write temporary pgpass file: %w", err)
	}
	return dir, nil
}

// validateSingleEndpointURL inspects the raw URI or keyword/value string without
// consulting ambient PG* environment variables. It rejects ambiguous multi-host
// routing, service files, and missing explicit database names.
func validateSingleEndpointURL(rawURL string) (map[string]string, string, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, "", errors.New("database connection URL is empty")
	}

	params := extractConnQueryParams(trimmed)
	for key := range ambiguousConnParams {
		if val, ok := params[key]; ok && strings.TrimSpace(val) != "" {
			return nil, "", fmt.Errorf("unsupported ambiguous connection parameter %q", key)
		}
	}
	if strings.Contains(params["host"], ",") {
		return nil, "", errors.New("multiple hosts in connection URL are not supported")
	}
	if strings.Contains(params["hostaddr"], ",") {
		return nil, "", errors.New("multiple hostaddr values in connection URL are not supported")
	}
	if strings.Contains(params["port"], ",") {
		return nil, "", errors.New("multiple ports in connection URL are not supported")
	}

	var explicitDB string
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "postgres://") || strings.HasPrefix(lower, "postgresql://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return nil, "", err
		}
		if strings.Contains(u.Host, ",") {
			return nil, "", errors.New("multiple hosts in connection URL are not supported")
		}
		if pathDB := strings.TrimPrefix(u.Path, "/"); pathDB != "" {
			explicitDB = pathDB
		}
	}
	if qDB := strings.TrimSpace(params["dbname"]); qDB != "" {
		explicitDB = qDB
	}
	if explicitDB == "" {
		return nil, "", errors.New("database connection URL must explicitly specify a database name")
	}
	if err := validateSafeDBName(explicitDB); err != nil {
		return nil, "", err
	}

	// Cross-check pgconn.ParseConfig to ensure no multi-endpoint fallbacks exist.
	cfg, err := pgconn.ParseConfig(trimmed)
	if err != nil {
		return nil, "", err
	}
	for _, fb := range cfg.Fallbacks {
		if canonicalHost(fb.Host) != canonicalHost(cfg.Host) || canonicalPort(fb.Port) != canonicalPort(cfg.Port) {
			return nil, "", errors.New("multiple connection endpoints in connection URL are not supported")
		}
	}

	return params, explicitDB, nil
}

func validateSafeDBName(dbName string) error {
	trimmed := strings.TrimSpace(dbName)
	if trimmed == "" {
		return errors.New("database connection URL must specify a database name")
	}
	if strings.Contains(dbName, "://") || strings.ContainsAny(dbName, "@=\r\n\x00") {
		return errors.New("database name contains unsupported characters")
	}
	return nil
}

func writePrivateFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func formatPGPassLine(host string, port uint16, dbName, user, password string) string {
	// libpq matches Unix socket connections against "localhost" or "*" in pgpass files.
	passHost := host
	if passHost == "" || strings.HasPrefix(passHost, "/") {
		passHost = "*"
	}
	passPort := "*"
	if port > 0 {
		passPort = strconv.Itoa(int(port))
	}
	passDB := dbName
	if passDB == "" {
		passDB = "*"
	}
	passUser := user
	if passUser == "" {
		passUser = "*"
	}
	return strings.Join([]string{
		escapePGPassField(passHost),
		escapePGPassField(passPort),
		escapePGPassField(passDB),
		escapePGPassField(passUser),
		escapePGPassField(password),
	}, ":") + "\n"
}

func escapePGPassField(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `:`, `\:`)
	return s
}

func sanitizedBaseEnv() []string {
	raw := os.Environ()
	out := make([]string, 0, len(raw)+3)
	for _, kv := range raw {
		key, _, hasEq := strings.Cut(kv, "=")
		if !hasEq {
			continue
		}
		if strippedEnvKeys[key] || strings.HasPrefix(key, "LC_") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "LC_ALL=C", "LC_MESSAGES=C", "LANG=C")
}

func extractConnQueryParams(rawURL string) map[string]string {
	out := make(map[string]string)
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(rawURL)), "postgres://") ||
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(rawURL)), "postgresql://") {
		if u, err := url.Parse(rawURL); err == nil {
			for k, vals := range u.Query() {
				if len(vals) > 0 && vals[0] != "" {
					out[strings.ToLower(k)] = vals[0]
				}
			}
		}
		return out
	}

	for _, match := range kvPairRegex.FindAllStringSubmatch(rawURL, -1) {
		if len(match) != 3 {
			continue
		}
		key := strings.ToLower(match[1])
		val := unquoteConnValue(match[2])
		if val != "" {
			out[key] = val
		}
	}
	return out
}

var kvPairRegex = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_]*)\s*=\s*('(?:\\.|[^'])*'|"(?:\\.|[^"])*"|\S+)`)

func unquoteConnValue(v string) string {
	if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
		inner := v[1 : len(v)-1]
		inner = strings.ReplaceAll(inner, `\'`, `'`)
		inner = strings.ReplaceAll(inner, `\\`, `\`)
		return inner
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		inner := v[1 : len(v)-1]
		inner = strings.ReplaceAll(inner, `\"`, `"`)
		inner = strings.ReplaceAll(inner, `\\`, `\`)
		return inner
	}
	return v
}

// Env returns a copy of the sanitized environment slice for child execution.
func (c *ConnEnv) Env() []string {
	if c == nil {
		return sanitizedBaseEnv()
	}
	return slices.Clone(c.env)
}

// DBName returns the validated target database name.
func (c *ConnEnv) DBName() string {
	if c == nil {
		return ""
	}
	return c.dbName
}

// Secrets returns a copy of known secret values used for error redaction.
func (c *ConnEnv) Secrets() []string {
	if c == nil {
		return nil
	}
	return slices.Clone(c.secrets)
}

// Redact scrubs any known secrets or credential patterns from msg.
func (c *ConnEnv) Redact(msg string) string {
	if c == nil {
		return RedactSecrets(msg)
	}
	return RedactSecrets(msg, c.secrets...)
}

// Close removes the temporary pgpass directory and clears in-memory secret references.
func (c *ConnEnv) Close() error {
	if c == nil || c.closed {
		return nil
	}
	c.closed = true
	dir := c.tempDir
	c.tempDir = ""
	c.secrets = nil
	c.env = nil
	if dir != "" {
		return os.RemoveAll(dir)
	}
	return nil
}

func extractSecrets(rawURL string) []string {
	var secrets []string
	secrets = appendSecret(secrets, rawURL)
	if u, err := url.Parse(rawURL); err == nil {
		if u.User != nil {
			if pw, ok := u.User.Password(); ok && pw != "" {
				secrets = appendSecret(secrets, pw)
			}
		}
		for k, vals := range u.Query() {
			if sensitiveQueryNames[strings.ToLower(k)] {
				for _, v := range vals {
					secrets = appendSecret(secrets, v)
				}
			}
		}
	}
	if cfg, err := pgconn.ParseConfig(rawURL); err == nil && cfg.Password != "" {
		secrets = appendSecret(secrets, cfg.Password)
	}
	return secrets
}

func appendSecret(secrets []string, val string) []string {
	if val == "" {
		return secrets
	}
	for _, candidate := range []string{val, url.QueryEscape(val), url.PathEscape(val)} {
		if candidate != "" && !slices.Contains(secrets, candidate) {
			secrets = append(secrets, candidate)
		}
	}
	return secrets
}

// RedactSecrets scrubs explicit secrets, PostgreSQL URIs containing credentials,
// and sensitive key=value pairs from msg.
func RedactSecrets(msg string, secrets ...string) string {
	if msg == "" {
		return ""
	}
	out := msg

	var expanded []string
	for _, s := range secrets {
		expanded = appendSecret(expanded, s)
	}
	slices.SortFunc(expanded, func(a, b string) int {
		return len(b) - len(a)
	})
	for _, s := range expanded {
		out = strings.ReplaceAll(out, s, "[REDACTED]")
	}

	out = postgresURIRegex.ReplaceAllStringFunc(out, redactPostgresURI)
	out = sensitiveKVRegex.ReplaceAllString(out, "$1=[REDACTED]")
	return out
}

func redactPostgresURI(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "postgres://[REDACTED]"
	}
	if u.User != nil {
		u.User = url.UserPassword("[REDACTED]", "[REDACTED]")
	}
	q := u.Query()
	changed := false
	for k := range q {
		if sensitiveQueryNames[strings.ToLower(k)] {
			q.Set(k, "[REDACTED]")
			changed = true
		}
	}
	if changed {
		u.RawQuery = q.Encode()
	}
	return u.String()
}

// TargetDescription returns a credential-free host:port/database string for logs and output.
func TargetDescription(rawURL string) string {
	cfg, err := pgconn.ParseConfig(rawURL)
	if err != nil {
		return "[invalid target]"
	}
	host := cfg.Host
	if host == "" {
		host = "local"
	}
	if cfg.Port > 0 {
		return fmt.Sprintf("%s:%d/%s", host, cfg.Port, cfg.Database)
	}
	return fmt.Sprintf("%s/%s", host, cfg.Database)
}

// SameDatabaseTarget reports whether urlA and urlB refer to the same PostgreSQL
// host, port, and explicit database name (independent of ambient PGDATABASE).
func SameDatabaseTarget(urlA, urlB string) (bool, error) {
	_, dbA, err := validateSingleEndpointURL(urlA)
	if err != nil {
		return false, fmt.Errorf("invalid source database URL: %s", RedactSecrets(err.Error(), urlA))
	}
	_, dbB, err := validateSingleEndpointURL(urlB)
	if err != nil {
		return false, fmt.Errorf("invalid target database URL: %s", RedactSecrets(err.Error(), urlB))
	}
	cfgA, err := pgconn.ParseConfig(urlA)
	if err != nil {
		return false, fmt.Errorf("invalid source database URL: %s", RedactSecrets(err.Error(), urlA))
	}
	cfgB, err := pgconn.ParseConfig(urlB)
	if err != nil {
		return false, fmt.Errorf("invalid target database URL: %s", RedactSecrets(err.Error(), urlB))
	}
	return canonicalHost(cfgA.Host) == canonicalHost(cfgB.Host) &&
		canonicalPort(cfgA.Port) == canonicalPort(cfgB.Port) &&
		dbA == dbB, nil
}

func canonicalHost(host string) string {
	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "/") {
		if canon, err := embedded.CanonicalPath(h); err == nil {
			return canon
		}
		return filepath.Clean(h)
	}
	lower := strings.ToLower(h)
	switch lower {
	case "", "localhost", "127.0.0.1", "::1":
		return "localhost"
	default:
		return lower
	}
}

func canonicalPort(port uint16) uint16 {
	if port == 0 {
		return 5432
	}
	return port
}

// TargetsLocalPostgresDir reports whether rawURL connects to the Unix socket
// directory used by the local embedded PostgreSQL cluster at postgresDir.
func TargetsLocalPostgresDir(rawURL, postgresDir string) (bool, error) {
	if strings.TrimSpace(postgresDir) == "" {
		return false, nil
	}
	cfg, err := pgconn.ParseConfig(rawURL)
	if err != nil {
		return false, fmt.Errorf("invalid target database URL: %s", RedactSecrets(err.Error(), rawURL))
	}
	if !strings.HasPrefix(cfg.Host, "/") {
		return false, nil
	}
	canonTarget, err := embedded.CanonicalPath(cfg.Host)
	if err != nil {
		canonTarget = filepath.Clean(cfg.Host)
	}
	canonLocal, err := embedded.CanonicalPath(postgresDir)
	if err != nil {
		canonLocal = filepath.Clean(postgresDir)
	}
	if canonTarget == canonLocal {
		return true, nil
	}
	// Also inspect postmaster.pid line 5 (socket directory) if present for fallback temp sockets.
	if pidBytes, readErr := os.ReadFile(filepath.Join(canonLocal, "postmaster.pid")); readErr == nil {
		lines := strings.Split(string(pidBytes), "\n")
		if len(lines) >= 5 {
			sockDir := strings.TrimSpace(lines[4])
			if sockDir != "" {
				canonSock, sErr := embedded.CanonicalPath(sockDir)
				if sErr != nil {
					canonSock = filepath.Clean(sockDir)
				}
				if canonTarget == canonSock {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

type boundedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newBoundedBuffer(limit int) *boundedBuffer {
	if limit <= 0 {
		limit = maxCapturedStderrBytes
	}
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	origLen := len(p)
	remaining := b.limit - b.buf.Len()
	if remaining <= 0 {
		b.truncated = true
		return origLen, nil
	}
	if len(p) > remaining {
		_, _ = b.buf.Write(p[:remaining])
		b.truncated = true
	} else {
		_, _ = b.buf.Write(p)
	}
	return origLen, nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	if b.truncated {
		return s + "... (truncated)"
	}
	return s
}

func runChild(ctx context.Context, binPath string, args, env, secrets []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return err
	}

	stderrBuf := newBoundedBuffer(maxCapturedStderrBytes)
	outBuf := newBoundedBuffer(maxCapturedStderrBytes)
	cmd := exec.CommandContext(ctx, binPath, args...)
	cmd.Env = env
	cmd.Stdout = outBuf
	cmd.Stderr = stderrBuf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = childWaitDelay

	err := cmd.Run()
	if err == nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return ctxErr
		}
		return nil
	}

	if ctx.Err() != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return ctx.Err()
	}

	stderrText := strings.TrimSpace(RedactSecrets(stderrBuf.String(), secrets...))
	errText := RedactSecrets(err.Error(), secrets...)
	if stderrText != "" {
		return fmt.Errorf("%s failed: %s: %s", filepath.Base(binPath), errText, stderrText)
	}
	return fmt.Errorf("%s failed: %s", filepath.Base(binPath), errText)
}
