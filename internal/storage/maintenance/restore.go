package maintenance

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/embedded"
)

// RestoreOptions configures an offline pg_restore operation into a fresh target database.
type RestoreOptions struct {
	InputPath             string
	TargetURL             string
	Logger                *slog.Logger
	MonitorInterval       time.Duration
	ConnectTimeout        time.Duration
	CleanupMaxAttempts    int
	CleanupRetryInterval  time.Duration
	CleanupAttemptTimeout time.Duration
}

// RestoreResult describes a completed offline restore operation.
type RestoreResult struct {
	InputPath        string
	DigestPath       string
	SHA256           string
	Target           string
	ArchiveEntries   int
	PgRestoreVersion string
	TargetMajor      int
}

// Restore verifies a custom-format backup archive's whole-file SHA-256 against
// its companion .sha256 sidecar while staging a private snapshot, validates the
// snapshot TOC, acquires exclusive ownership on a fresh empty PostgreSQL 18+
// target database, rejects wrong targets and active writers, and runs pg_restore
// against the verified snapshot in a single transaction with --exit-on-error.
// The source database and operator configuration are never modified.
func Restore(ctx context.Context, cfg *config.Config, opts RestoreOptions) (res *RestoreResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg == nil {
		return nil, errors.New("configuration is required")
	}
	inputPath, err := validateRestoreInput(opts.InputPath)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.TargetURL) == "" {
		return nil, fmt.Errorf("%w: target database URL is required (use --target or TOBITEN_RESTORE_TARGET_URL)", ErrWrongTarget)
	}
	if err := validateTargetDistinctFromSource(cfg, opts.TargetURL); err != nil {
		return nil, err
	}

	digestPath := DigestPath(inputPath)
	expectedDigest, err := readExpectedDigest(digestPath, inputPath)
	if err != nil {
		return nil, err
	}

	tools, err := ResolveTools(ctx, cfg.PgBin, func(major int) bool {
		return major >= embedded.PinnedMajor
	}, true)
	if err != nil {
		return nil, err
	}

	snapshotPath, cleanupSnapshot, actualDigest, err := stageVerifiedArchive(inputPath, expectedDigest)
	if err != nil {
		return nil, err
	}
	defer cleanupSnapshot()

	entries, err := ListArchive(ctx, tools, snapshotPath)
	if err != nil {
		return nil, err
	}

	session, err := OpenSession(ctx, cfg, SessionOptions{
		Logger:                opts.Logger,
		MonitorInterval:       opts.MonitorInterval,
		ConnectTimeout:        opts.ConnectTimeout,
		CleanupMaxAttempts:    opts.CleanupMaxAttempts,
		CleanupRetryInterval:  opts.CleanupRetryInterval,
		CleanupAttemptTimeout: opts.CleanupAttemptTimeout,
		OverrideURL:           opts.TargetURL,
	})
	if err != nil {
		if session != nil && session.NeedsCleanup() {
			if cleanupErr := session.FinishCleanup(); cleanupErr != nil {
				return nil, errors.Join(err, cleanupErr)
			}
		}
		return nil, err
	}
	defer func() {
		if closeErr := session.FinishCleanup(); closeErr != nil {
			err = errors.Join(err, closeErr)
			res = nil
		}
	}()

	if tools.PgRestoreMajor < session.ServerMajor() {
		return nil, fmt.Errorf("pg_restore (%d) must be at least target server major version %d",
			tools.PgRestoreMajor, session.ServerMajor())
	}
	if err := session.CheckNoOtherConnections(ctx); err != nil {
		return nil, err
	}
	if err := session.CheckFreshTarget(ctx); err != nil {
		return nil, err
	}

	connEnv, err := PreparePinnedConnEnv(session.ConnURL(), session.Pinned())
	if err != nil {
		return nil, err
	}
	defer func() { _ = connEnv.Close() }()

	runErr := session.RunWithOwnership(ctx, func(opCtx context.Context) error {
		args := []string{
			"--format=custom",
			"--no-password",
			"--exit-on-error",
			"--single-transaction",
			"--no-owner",
			"--no-privileges",
			"--dbname=" + connEnv.DBName(),
			snapshotPath,
		}
		return runChild(opCtx, tools.PgRestore, args, connEnv.Env(), connEnv.Secrets())
	})
	if runErr != nil {
		return nil, runErr
	}

	return &RestoreResult{
		InputPath:        inputPath,
		DigestPath:       digestPath,
		SHA256:           actualDigest,
		Target:           session.SafeTarget(),
		ArchiveEntries:   len(entries),
		PgRestoreVersion: tools.PgRestoreVersion,
		TargetMajor:      session.ServerMajor(),
	}, nil
}

func readExpectedDigest(digestPath, inputPath string) (string, error) {
	fi, err := os.Stat(digestPath)
	if err != nil {
		return "", fmt.Errorf("%w: missing or unreadable checksum file %q: %v", ErrArchiveIntegrity, digestPath, err)
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%w: checksum file %q is not a regular file", ErrArchiveIntegrity, digestPath)
	}
	if fi.Size() == 0 || fi.Size() > 4096 {
		return "", fmt.Errorf("%w: checksum file %q has invalid size", ErrArchiveIntegrity, digestPath)
	}
	data, err := os.ReadFile(digestPath)
	if err != nil {
		return "", fmt.Errorf("%w: reading checksum file %q: %v", ErrArchiveIntegrity, digestPath, err)
	}

	var nonEmpty []string
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			nonEmpty = append(nonEmpty, trimmed)
		}
	}
	if len(nonEmpty) != 1 {
		return "", fmt.Errorf("%w: checksum file %q must contain exactly one SHA-256 entry", ErrArchiveIntegrity, digestPath)
	}

	line := nonEmpty[0]
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "", fmt.Errorf("%w: checksum file %q is empty", ErrArchiveIntegrity, digestPath)
	}
	hexPart := strings.ToLower(fields[0])
	if len(hexPart) != 64 {
		return "", fmt.Errorf("%w: invalid SHA-256 digest length in %q", ErrArchiveIntegrity, digestPath)
	}
	if _, err := hex.DecodeString(hexPart); err != nil {
		return "", fmt.Errorf("%w: invalid SHA-256 hex digest in %q", ErrArchiveIntegrity, digestPath)
	}
	if len(fields) >= 2 {
		// Standard sha256sum format: "<hex>  <filename>" or "<hex> *<filename>"
		namePart := strings.TrimSpace(strings.TrimPrefix(line[len(fields[0]):], " "))
		namePart = strings.TrimPrefix(namePart, "*")
		wantBase := filepath.Base(inputPath)
		if namePart != wantBase && namePart != inputPath {
			return "", fmt.Errorf("%w: checksum filename %q does not match archive %q", ErrArchiveIntegrity, namePart, wantBase)
		}
	}
	return hexPart, nil
}

// stageVerifiedArchive copies inputPath into a private 0700/0600 snapshot while
// verifying its whole-file SHA-256, binding ListArchive and pg_restore to the
// exact verified bytes without TOCTOU exposure.
func stageVerifiedArchive(inputPath, expectedHex string) (string, func(), string, error) {
	src, err := os.Open(inputPath)
	if err != nil {
		return "", nil, "", fmt.Errorf("%w: cannot open archive %q: %v", ErrArchiveInvalid, inputPath, err)
	}
	defer func() { _ = src.Close() }()

	fi, err := src.Stat()
	if err != nil {
		return "", nil, "", fmt.Errorf("%w: cannot stat archive %q: %v", ErrArchiveInvalid, inputPath, err)
	}
	if !fi.Mode().IsRegular() || fi.Size() == 0 {
		return "", nil, "", fmt.Errorf("%w: archive %q must be a non-empty regular file", ErrArchiveInvalid, inputPath)
	}

	dir, err := os.MkdirTemp("", "tobiten-restore-*")
	if err != nil {
		return "", nil, "", fmt.Errorf("creating private restore staging directory: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(dir) }

	snapPath := filepath.Join(dir, "archive.dump")
	dst, err := os.OpenFile(snapPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		cleanup()
		return "", nil, "", fmt.Errorf("creating private restore snapshot: %w", err)
	}

	hasher := sha256.New()
	if _, err := io.Copy(io.MultiWriter(dst, hasher), src); err != nil {
		_ = dst.Close()
		cleanup()
		return "", nil, "", fmt.Errorf("%w: copying archive %q: %v", ErrArchiveInvalid, inputPath, err)
	}
	if err := dst.Sync(); err != nil {
		_ = dst.Close()
		cleanup()
		return "", nil, "", fmt.Errorf("syncing restore snapshot: %w", err)
	}
	if err := dst.Close(); err != nil {
		cleanup()
		return "", nil, "", fmt.Errorf("closing restore snapshot: %w", err)
	}

	actualHex := hex.EncodeToString(hasher.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(actualHex), []byte(expectedHex)) != 1 {
		cleanup()
		return "", nil, "", fmt.Errorf("%w: SHA-256 mismatch for %q (expected %s, got %s)", ErrArchiveIntegrity, inputPath, expectedHex, actualHex)
	}
	return snapPath, cleanup, actualHex, nil
}

func validateRestoreInput(inputPath string) (string, error) {
	trimmed := strings.TrimSpace(inputPath)
	if trimmed == "" {
		return "", fmt.Errorf("%w: backup archive path is required (--file)", ErrArchiveInvalid)
	}
	absPath, err := filepath.Abs(trimmed)
	if err != nil {
		return "", fmt.Errorf("resolving archive path: %w", err)
	}
	fi, err := os.Stat(absPath)
	if err != nil {
		return "", fmt.Errorf("%w: cannot stat archive %q: %v", ErrArchiveInvalid, absPath, err)
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%w: archive %q is not a regular file", ErrArchiveInvalid, absPath)
	}
	if fi.Size() == 0 {
		return "", fmt.Errorf("%w: archive %q is empty", ErrArchiveInvalid, absPath)
	}
	return absPath, nil
}

func validateTargetDistinctFromSource(cfg *config.Config, targetURL string) error {
	_, explicitDB, err := validateSingleEndpointURL(targetURL)
	if err != nil {
		return fmt.Errorf("%w: invalid target database URL: %s", ErrWrongTarget, RedactSecrets(err.Error(), targetURL))
	}
	if explicitDB == "template0" || explicitDB == "template1" {
		return fmt.Errorf("%w: refusing to restore into template database %q", ErrWrongTarget, explicitDB)
	}

	if strings.EqualFold(cfg.StorageMode, "postgres") && strings.TrimSpace(cfg.DatabaseURL) != "" {
		same, cmpErr := SameDatabaseTarget(cfg.DatabaseURL, targetURL)
		if cmpErr != nil {
			return fmt.Errorf("%w: %s", ErrWrongTarget, RedactSecrets(cmpErr.Error(), cfg.DatabaseURL, targetURL))
		}
		if same {
			return fmt.Errorf("%w: refusing to restore onto the configured source database (%s)", ErrWrongTarget, TargetDescription(targetURL))
		}
	}

	if strings.EqualFold(cfg.StorageMode, "local") && strings.TrimSpace(cfg.DataDir) != "" {
		postgresDir := cfg.PostgresDir
		if postgresDir == "" {
			if canon, canonErr := embedded.CanonicalPath(cfg.DataDir); canonErr == nil {
				postgresDir = filepath.Join(canon, "postgres")
			} else {
				postgresDir = filepath.Join(cfg.DataDir, "postgres")
			}
		}
		isLocal, cmpErr := TargetsLocalPostgresDir(targetURL, postgresDir)
		if cmpErr != nil {
			return fmt.Errorf("%w: %s", ErrWrongTarget, RedactSecrets(cmpErr.Error(), targetURL))
		}
		if isLocal {
			return fmt.Errorf("%w: refusing to restore onto the local source cluster (%s)", ErrWrongTarget, TargetDescription(targetURL))
		}
	}

	return nil
}
