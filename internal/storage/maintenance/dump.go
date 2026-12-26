package maintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/embedded"
)

// DumpOptions configures an offline pg_dump operation.
type DumpOptions struct {
	// OutputPath specifies the destination dump archive path.
	// If empty, DefaultDumpPath(cfg.BackupsDir, now) is used.
	OutputPath            string
	Logger                *slog.Logger
	MonitorInterval       time.Duration
	ConnectTimeout        time.Duration
	CleanupMaxAttempts    int
	CleanupRetryInterval  time.Duration
	CleanupAttemptTimeout time.Duration
	LocalPostgresFactory  func(embedded.Options) (LocalPostgres, error)
	// Now overrides the clock for default output filenames (primarily for tests).
	Now func() time.Time
}

// DumpResult describes a completed and verified dump archive.
type DumpResult struct {
	OutputPath       string
	DigestPath       string
	SHA256           string
	SizeBytes        int64
	ArchiveEntries   int
	PgDumpVersion    string
	PgRestoreVersion string
	SourceMode       string
	Compression      string
	Target           string
}

// DigestPath returns the companion SHA-256 sidecar path for archivePath.
func DigestPath(archivePath string) string {
	return archivePath + ".sha256"
}

// FormatDigestLine formats a standard sha256sum-compatible sidecar line.
func FormatDigestLine(hexDigest, archivePath string) string {
	return fmt.Sprintf("%s  %s\n", strings.ToLower(hexDigest), filepath.Base(archivePath))
}

func computeFileSHA256(f *os.File) (string, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", fmt.Errorf("seeking archive for checksum: %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hashing archive: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// DefaultDumpPath returns the default timestamped dump archive path inside backupsDir.
func DefaultDumpPath(backupsDir string, now time.Time) string {
	if now.IsZero() {
		now = time.Now()
	}
	return filepath.Join(backupsDir, fmt.Sprintf("tobiten-%s.dump", now.UTC().Format("20060102T150405Z")))
}

// ListArchive inspects a PostgreSQL custom-format archive using pg_restore --list
// without connecting to a database, returning non-comment TOC entries.
func ListArchive(ctx context.Context, tools Tools, archivePath string) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(archivePath) == "" {
		return nil, fmt.Errorf("%w: archive path is empty", ErrArchiveInvalid)
	}
	fi, err := os.Stat(archivePath)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot stat archive %q: %v", ErrArchiveInvalid, archivePath, err)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: archive %q is not a regular file", ErrArchiveInvalid, archivePath)
	}
	if fi.Size() == 0 {
		return nil, fmt.Errorf("%w: archive %q is empty", ErrArchiveInvalid, archivePath)
	}

	outBuf := newBoundedBuffer(4 * 1024 * 1024)
	stderrBuf := newBoundedBuffer(maxCapturedStderrBytes)
	cmd := exec.CommandContext(ctx, tools.PgRestore, "--list", archivePath)
	cmd.Env = sanitizedBaseEnv()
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

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			if cause := context.Cause(ctx); cause != nil {
				return nil, cause
			}
			return nil, ctx.Err()
		}
		stderrText := strings.TrimSpace(RedactSecrets(stderrBuf.String()))
		if stderrText != "" {
			return nil, fmt.Errorf("%w: pg_restore --list failed: %s", ErrArchiveInvalid, stderrText)
		}
		return nil, fmt.Errorf("%w: pg_restore --list failed: %v", ErrArchiveInvalid, err)
	}

	var entries []string
	var header string
	for _, line := range strings.Split(outBuf.String(), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, ";") {
			header += trimmed + "\n"
			continue
		}
		entries = append(entries, trimmed)
	}
	if header == "" {
		return nil, fmt.Errorf("%w: archive %q did not produce a valid table of contents header", ErrArchiveInvalid, archivePath)
	}
	return entries, nil
}

// Dump creates a custom-format PostgreSQL dump compressed with native zstd while
// holding exclusive maintenance ownership, verifies the archive with pg_restore --list,
// writes a companion SHA-256 sidecar, and publishes both atomically without overwriting
// any existing file. Cleanup errors are propagated and never silently discarded.
func Dump(ctx context.Context, cfg *config.Config, opts DumpOptions) (res *DumpResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg == nil {
		return nil, errors.New("configuration is required")
	}
	resolved := *cfg
	if err := resolved.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %s", RedactSecrets(err.Error(), resolved.DatabaseURL))
	}
	if resolved.StorageMode == "local" {
		canonicalDataDir, err := embedded.CanonicalPath(resolved.DataDir)
		if err != nil {
			return nil, fmt.Errorf("resolving data directory: %w", err)
		}
		resolved.SetResolvedDataDir(canonicalDataDir)
	}

	outputPath, err := resolveDumpOutputPath(&resolved, opts)
	if err != nil {
		return nil, err
	}
	digestPath := DigestPath(outputPath)
	if err := ensureOutputPathAbsent(outputPath); err != nil {
		return nil, err
	}
	if err := ensureOutputPathAbsent(digestPath); err != nil {
		return nil, err
	}

	tools, err := resolveToolsForMode(ctx, resolved.StorageMode, resolved.PgBin)
	if err != nil {
		return nil, err
	}

	session, err := OpenSession(ctx, &resolved, SessionOptions{
		Logger:                 opts.Logger,
		RequireExistingCluster: true,
		MonitorInterval:        opts.MonitorInterval,
		ConnectTimeout:         opts.ConnectTimeout,
		CleanupMaxAttempts:     opts.CleanupMaxAttempts,
		CleanupRetryInterval:   opts.CleanupRetryInterval,
		CleanupAttemptTimeout:  opts.CleanupAttemptTimeout,
		LocalPostgresFactory:   opts.LocalPostgresFactory,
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

	if err := checkToolCompatibility(tools, session.ServerMajor(), session.IsLocal()); err != nil {
		return nil, err
	}
	if err := session.CheckNoOtherConnections(ctx); err != nil {
		return nil, err
	}

	return executeDump(ctx, session, tools, resolved.StorageMode, outputPath, digestPath)
}

func resolveDumpOutputPath(cfg *config.Config, opts DumpOptions) (string, error) {
	outputPath := strings.TrimSpace(opts.OutputPath)
	if outputPath == "" {
		now := time.Now()
		if opts.Now != nil {
			now = opts.Now()
		}
		outputPath = DefaultDumpPath(cfg.BackupsDir, now)
	}
	absPath, err := filepath.Abs(outputPath)
	if err != nil {
		return "", fmt.Errorf("resolving output path: %w", err)
	}
	return absPath, nil
}

func ensureOutputPathAbsent(outputPath string) error {
	_, err := os.Lstat(outputPath)
	if err == nil {
		return fmt.Errorf("%w: %s", ErrBackupExists, outputPath)
	}
	if !os.IsNotExist(err) {
		return fmt.Errorf("inspecting output path %q: %w", outputPath, err)
	}
	return nil
}

func resolveToolsForMode(ctx context.Context, storageMode, pgBin string) (Tools, error) {
	if storageMode == "local" {
		return ResolveTools(ctx, pgBin, func(major int) bool {
			return major == embedded.PinnedMajor
		}, false)
	}
	return ResolveTools(ctx, pgBin, func(major int) bool {
		return major >= embedded.PinnedMajor
	}, true)
}

func checkToolCompatibility(tools Tools, serverMajor int, isLocal bool) error {
	if isLocal {
		if tools.PgDumpMajor != embedded.PinnedMajor || tools.PgRestoreMajor != embedded.PinnedMajor {
			return fmt.Errorf("local mode requires PostgreSQL %d pg_dump/pg_restore (got %s, %s)",
				embedded.PinnedMajor, tools.PgDumpVersion, tools.PgRestoreVersion)
		}
		return nil
	}
	if tools.PgDumpMajor < serverMajor || tools.PgRestoreMajor < serverMajor {
		return fmt.Errorf("pg_dump (%d) and pg_restore (%d) must be at least server major version %d",
			tools.PgDumpMajor, tools.PgRestoreMajor, serverMajor)
	}
	return nil
}

func writeTempDigest(outDir, digestHex, outputPath string) (string, error) {
	f, err := os.CreateTemp(outDir, ".tobiten-dump-*.sha256.tmp")
	if err != nil {
		return "", fmt.Errorf("creating temporary checksum file: %w", err)
	}
	tmpPath := f.Name()
	if _, err := f.WriteString(FormatDigestLine(digestHex, outputPath)); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("writing temporary checksum file: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("syncing temporary checksum file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("closing temporary checksum file: %w", err)
	}
	return tmpPath, nil
}

func executeDump(ctx context.Context, session *Session, tools Tools, storageMode, outputPath, digestPath string) (*DumpResult, error) {
	outDir := filepath.Dir(outputPath)
	if err := os.MkdirAll(outDir, 0700); err != nil {
		return nil, fmt.Errorf("creating backup directory %q: %w", outDir, err)
	}

	connEnv, err := PreparePinnedConnEnv(session.ConnURL(), session.Pinned())
	if err != nil {
		return nil, err
	}
	defer func() { _ = connEnv.Close() }()

	tmpFile, err := os.CreateTemp(outDir, ".tobiten-dump-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("creating temporary backup file: %w", err)
	}
	tmpPath := tmpFile.Name()
	var tmpDigestPath string
	publishedArchive := false
	publishedDigest := false
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if !publishedArchive {
			_ = os.Remove(tmpPath)
		}
		if tmpDigestPath != "" && !publishedDigest {
			_ = os.Remove(tmpDigestPath)
		}
		if publishedArchive && !publishedDigest {
			_ = os.Remove(outputPath)
		}
	}()

	var entryCount int
	var fileSize int64
	var digestHex string

	runErr := session.RunWithOwnership(ctx, func(opCtx context.Context) error {
		tmpFileToClose := tmpFile
		tmpFile = nil
		size, hexDigest, dumpErr := runPgDumpToFile(opCtx, tools, connEnv, tmpFileToClose)
		if dumpErr != nil {
			return dumpErr
		}
		fileSize = size
		digestHex = hexDigest

		entries, err := ListArchive(opCtx, tools, tmpPath)
		if err != nil {
			return err
		}
		entryCount = len(entries)

		tmpDigestPath, err = writeTempDigest(outDir, digestHex, outputPath)
		if err != nil {
			return err
		}
		if err := checkOpContextAndOwnership(opCtx, session); err != nil {
			return err
		}
		return publishDumpPair(tmpPath, outputPath, tmpDigestPath, digestPath, &publishedArchive, &publishedDigest)
	})
	if runErr != nil {
		return nil, runErr
	}

	return &DumpResult{
		OutputPath:       outputPath,
		DigestPath:       digestPath,
		SHA256:           digestHex,
		SizeBytes:        fileSize,
		ArchiveEntries:   entryCount,
		PgDumpVersion:    tools.PgDumpVersion,
		PgRestoreVersion: tools.PgRestoreVersion,
		SourceMode:       storageMode,
		Compression:      "zstd",
		Target:           session.SafeTarget(),
	}, nil
}

func checkOpContextAndOwnership(opCtx context.Context, session *Session) error {
	if err := opCtx.Err(); err != nil {
		if cause := context.Cause(opCtx); cause != nil {
			return cause
		}
		return err
	}
	return session.VerifyOwnership(opCtx)
}

func publishDumpPair(tmpArchive, outputPath, tmpDigest, digestPath string, publishedArchive, publishedDigest *bool) error {
	if err := publishNoOverwrite(tmpArchive, outputPath); err != nil {
		return err
	}
	*publishedArchive = true
	if err := publishNoOverwrite(tmpDigest, digestPath); err != nil {
		return err
	}
	*publishedDigest = true
	return nil
}

func runPgDumpToFile(opCtx context.Context, tools Tools, connEnv *ConnEnv, tmpFile *os.File) (int64, string, error) {
	tmpPath := tmpFile.Name()
	// Close our descriptor before handing --file to pg_dump so pg_dump writes
	// a seekable custom-format archive without duplicating the TOC (observed on
	// PostgreSQL 18.7 Alpine when writing to stdout), while keeping mode 0600.
	if err := tmpFile.Close(); err != nil {
		return 0, "", fmt.Errorf("closing temporary backup file before dump: %w", err)
	}
	args := []string{
		"--format=custom",
		"--compress=zstd",
		"--no-password",
		"--file=" + tmpPath,
	}
	if err := runChild(opCtx, tools.PgDump, args, connEnv.Env(), connEnv.Secrets()); err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "zstd") && (strings.Contains(lower, "not supported") || strings.Contains(lower, "built without") || strings.Contains(lower, "invalid")) {
			return 0, "", fmt.Errorf("pg_dump does not support native zstd compression: %w", err)
		}
		return 0, "", err
	}
	f, err := os.OpenFile(tmpPath, os.O_RDWR, 0)
	if err != nil {
		return 0, "", fmt.Errorf("opening completed temporary backup file: %w", err)
	}
	defer func() { _ = f.Close() }()
	if err := f.Sync(); err != nil {
		return 0, "", fmt.Errorf("syncing temporary backup file: %w", err)
	}
	fi, err := f.Stat()
	if err != nil {
		return 0, "", fmt.Errorf("stat temporary backup file: %w", err)
	}
	digestHex, err := computeFileSHA256(f)
	if err != nil {
		return 0, "", err
	}
	return fi.Size(), digestHex, nil
}

// publishNoOverwrite atomically links tmpPath to dstPath without overwriting
// an existing file or symlink, then unlinks tmpPath and syncs the directory.
func publishNoOverwrite(tmpPath, dstPath string) error {
	if err := os.Link(tmpPath, dstPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: %s", ErrBackupExists, dstPath)
		}
		return fmt.Errorf("publishing backup file %q: %w", dstPath, err)
	}
	if err := os.Remove(tmpPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("removing temporary backup file %q after publish: %w", tmpPath, err)
	}
	syncDirBestEffort(filepath.Dir(dstPath))
	return nil
}

func syncDirBestEffort(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	defer func() { _ = d.Close() }()
	_ = d.Sync()
}
