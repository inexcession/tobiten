package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/maintenance"
)

var restoreValueFlags = map[string]bool{
	"file":   true,
	"target": true,
}

func printRestoreUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: tobiten-cli db restore --file <archive> --target <database-url> [options]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Restore a verified custom-format dump archive into a fresh empty PostgreSQL 18+ database.")
	fmt.Fprintln(w, "The source database and operator configuration are never modified.")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Restore options:")
	fmt.Fprintln(w, "  --file path     Path to the backup dump archive (required)")
	fmt.Fprintf(w, "  --target url    Target PostgreSQL database URL (or set %s to avoid CLI argv exposure)\n", restoreTargetEnvVar)
	fmt.Fprintln(w, "  --help          Show help and exit")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Configuration options:")
	config.PrintUsage(w)
}

func runRestoreCommand(ctx context.Context, args []string, ioSet cliIO) int {
	subVals, configArgs, showHelp, err := splitSubcommandFlags(args, restoreValueFlags)
	if err != nil {
		fmt.Fprintf(ioSet.stderr, "tobiten-cli db restore: %s\n", maintenance.RedactSecrets(err.Error()))
		return 2
	}
	if showHelp {
		printRestoreUsage(ioSet.stdout)
		return 0
	}

	targetURL := strings.TrimSpace(subVals["target"])
	if targetURL == "" {
		targetURL = strings.TrimSpace(os.Getenv(restoreTargetEnvVar))
	}
	inputPath := strings.TrimSpace(subVals["file"])
	if inputPath == "" {
		fmt.Fprintln(ioSet.stderr, "tobiten-cli db restore: --file is required")
		return 2
	}
	if targetURL == "" {
		fmt.Fprintf(ioSet.stderr, "tobiten-cli db restore: --target or %s is required\n", restoreTargetEnvVar)
		return 2
	}

	cfg, code := loadCLIConfig(configArgs, ioSet.stderr)
	if code >= 0 {
		if code == 0 {
			printRestoreUsage(ioSet.stdout)
		}
		return code
	}

	logger := newCLILogger(cfg, ioSet.stderr)
	res, err := maintenance.Restore(ctx, cfg, maintenance.RestoreOptions{
		InputPath: inputPath,
		TargetURL: targetURL,
		Logger:    logger,
	})
	if err != nil {
		fmt.Fprintf(ioSet.stderr, "tobiten-cli db restore: %s\n", maintenance.RedactSecrets(err.Error(), cfg.DatabaseURL, targetURL))
		return 1
	}

	fmt.Fprintf(ioSet.stdout, "Restore completed successfully.\n")
	fmt.Fprintf(ioSet.stdout, "  Archive:     %s\n", res.InputPath)
	fmt.Fprintf(ioSet.stdout, "  Checksum:    %s\n", res.DigestPath)
	fmt.Fprintf(ioSet.stdout, "  SHA-256:     %s\n", res.SHA256)
	fmt.Fprintf(ioSet.stdout, "  Target:      %s (PostgreSQL %d)\n", res.Target, res.TargetMajor)
	fmt.Fprintf(ioSet.stdout, "  Entries:     %d\n", res.ArchiveEntries)
	fmt.Fprintf(ioSet.stdout, "  pg_restore:  %s\n", res.PgRestoreVersion)
	fmt.Fprintln(ioSet.stdout)
	fmt.Fprintln(ioSet.stdout, "Next steps (manual operator cutover; Tobiten did not modify your configuration):")
	fmt.Fprintln(ioSet.stdout, "  1. Verify the restored database contents before switching.")
	fmt.Fprintln(ioSet.stdout, "  2. Update TOBITEN_STORAGE_MODE=postgres and TOBITEN_DATABASE_URL in your configuration.")
	fmt.Fprintln(ioSet.stdout, "  3. Start tobitend. Keep the original source intact until cutover is confirmed.")
	return 0
}
