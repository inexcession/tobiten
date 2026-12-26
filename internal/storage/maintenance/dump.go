package maintenance

import (
	"context"
	"errors"
	"fmt"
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
	OutputPath      string
	Logger          *slog.Logger
	MonitorInterval time.Duration
	ConnectTimeout  time.Duration
	// Now overrides the clock for default output filenames (primarily for tests).
	Now func() time.Time
}

// DumpResult describes a completed and verified dump archive.
type DumpResult struct {
	OutputPath       string
	SizeBytes        int64
	ArchiveEntries   int
	PgDumpVersion    string
	PgRestoreVersion string
	SourceMode       string
	Compression      string
	Target           string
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
// and publishes it atomically without overwriting any existing file.
func Dump(ctx context.Context, cfg *config.Config, opts DumpOptions) (*DumpResult, error) {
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
	if err := ensureOutputPathAbsent(outputPath); err != nil {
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
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
		defer cancel()
		_ = session.Close(closeCtx)
	}()

	if err := checkToolCompatibility(tools, session.ServerMajor(), session.IsLocal()); err != nil {
		return nil, err
	}
	if err := session.CheckNoOtherConnections(ctx); err != nil {
		return nil, err
	}

	return executeDump(ctx, session, tools, resolved.StorageMode, outputPath)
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

func executeDump(ctx context.Context, session *Session, tools Tools, storageMode, outputPath string) (*DumpResult, error) {
	outDir := filepath.Dir(outputPath)
	if err := os.MkdirAll(outDir, 0700); err != nil {
		return nil, fmt.Errorf("creating backup directory %q: %w", outDir, err)
	}

	connEnv, err := PrepareConnEnv(session.ConnURL())
	if err != nil {
		return nil, err
	}
	defer func() { _ = connEnv.Close() }()

	tmpFile, err := os.CreateTemp(outDir, ".tobiten-dump-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("creating temporary backup file: %w", err)
	}
	tmpPath := tmpFile.Name()
	published := false
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if !published {
			_ = os.Remove(tmpPath)
		}
	}()

	var entryCount int
	var fileSize int64

	runErr := session.RunWithOwnership(ctx, func(opCtx context.Context) error {
		args := []string{
			"--format=custom",
			"--compress=zstd",
			"--no-password",
		}
		if err := runChild(opCtx, tools.PgDump, args, connEnv.Env(), tmpFile, connEnv.Secrets()); err != nil {
			lower := strings.ToLower(err.Error())
			if strings.Contains(lower, "zstd") && (strings.Contains(lower, "not supported") || strings.Contains(lower, "built without") || strings.Contains(lower, "invalid")) {
				return fmt.Errorf("pg_dump does not support native zstd compression: %w", err)
			}
			return err
		}

		if err := tmpFile.Sync(); err != nil {
			return fmt.Errorf("syncing temporary backup file: %w", err)
		}
		fi, err := tmpFile.Stat()
		if err != nil {
			return fmt.Errorf("stat temporary backup file: %w", err)
		}
		fileSize = fi.Size()

		if err := tmpFile.Close(); err != nil {
			tmpFile = nil
			return fmt.Errorf("closing temporary backup file: %w", err)
		}
		tmpFile = nil

		entries, err := ListArchive(opCtx, tools, tmpPath)
		if err != nil {
			return err
		}
		entryCount = len(entries)

		if err := opCtx.Err(); err != nil {
			if cause := context.Cause(opCtx); cause != nil {
				return cause
			}
			return err
		}

		if err := publishNoOverwrite(tmpPath, outputPath); err != nil {
			return err
		}
		published = true
		return nil
	})
	if runErr != nil {
		return nil, runErr
	}

	return &DumpResult{
		OutputPath:       outputPath,
		SizeBytes:        fileSize,
		ArchiveEntries:   entryCount,
		PgDumpVersion:    tools.PgDumpVersion,
		PgRestoreVersion: tools.PgRestoreVersion,
		SourceMode:       storageMode,
		Compression:      "zstd",
		Target:           session.SafeTarget(),
	}, nil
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
