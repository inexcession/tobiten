package maintenance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/embedded"
)

// RestoreOptions configures an offline pg_restore operation into a fresh target database.
type RestoreOptions struct {
	InputPath       string
	TargetURL       string
	Logger          *slog.Logger
	MonitorInterval time.Duration
	ConnectTimeout  time.Duration
}

// RestoreResult describes a completed offline restore operation.
type RestoreResult struct {
	InputPath        string
	Target           string
	ArchiveEntries   int
	PgRestoreVersion string
	TargetMajor      int
}

// Restore validates a custom-format backup archive, acquires exclusive ownership
// on an empty PostgreSQL 18+ target database, rejects wrong targets and active
// writers, and runs pg_restore in a single transaction with --exit-on-error.
// The source database and operator configuration are never modified.
func Restore(ctx context.Context, cfg *config.Config, opts RestoreOptions) (*RestoreResult, error) {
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

	tools, err := ResolveTools(ctx, cfg.PgBin, func(major int) bool {
		return major >= embedded.PinnedMajor
	}, true)
	if err != nil {
		return nil, err
	}

	entries, err := ListArchive(ctx, tools, inputPath)
	if err != nil {
		return nil, err
	}

	session, err := OpenSession(ctx, cfg, SessionOptions{
		Logger:          opts.Logger,
		MonitorInterval: opts.MonitorInterval,
		ConnectTimeout:  opts.ConnectTimeout,
		OverrideURL:     opts.TargetURL,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
		defer cancel()
		_ = session.Close(closeCtx)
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

	connEnv, err := PrepareConnEnv(session.ConnURL())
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
			inputPath,
		}
		return runChild(opCtx, tools.PgRestore, args, connEnv.Env(), nil, connEnv.Secrets())
	})
	if runErr != nil {
		return nil, runErr
	}

	return &RestoreResult{
		InputPath:        inputPath,
		Target:           session.SafeTarget(),
		ArchiveEntries:   len(entries),
		PgRestoreVersion: tools.PgRestoreVersion,
		TargetMajor:      session.ServerMajor(),
	}, nil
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
	targetCfg, err := pgconn.ParseConfig(targetURL)
	if err != nil {
		return fmt.Errorf("%w: invalid target database URL: %s", ErrWrongTarget, RedactSecrets(err.Error(), targetURL))
	}
	if err := validateSafeDBName(targetCfg.Database); err != nil {
		return fmt.Errorf("%w: %v", ErrWrongTarget, err)
	}
	if targetCfg.Database == "template0" || targetCfg.Database == "template1" {
		return fmt.Errorf("%w: refusing to restore into template database %q", ErrWrongTarget, targetCfg.Database)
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
