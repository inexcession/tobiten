package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/logging"
	"github.com/inexcession/tobiten/internal/storage/maintenance"
)

const restoreTargetEnvVar = "TOBITEN_RESTORE_TARGET_URL"

func printDBUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: tobiten-cli db <subcommand> [options]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Subcommands:")
	fmt.Fprintln(w, "  dump     Create a verified custom-format zstd dump while writers are stopped")
	fmt.Fprintln(w, "  restore  Restore a dump archive into a fresh empty PostgreSQL 18+ target database")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Run 'tobiten-cli db <subcommand> --help' for subcommand options.")
}

func runDBCommand(ctx context.Context, args []string, ioSet cliIO) int {
	if len(args) == 0 {
		printDBUsage(ioSet.stderr)
		return 2
	}

	switch args[0] {
	case "--help", "-h", "help":
		printDBUsage(ioSet.stdout)
		return 0
	case "dump":
		return runDumpCommand(ctx, args[1:], ioSet)
	case "restore":
		return runRestoreCommand(ctx, args[1:], ioSet)
	default:
		fmt.Fprintf(ioSet.stderr, "tobiten-cli db: unknown subcommand %q\n", args[0])
		printDBUsage(ioSet.stderr)
		return 2
	}
}

func splitSubcommandFlags(args []string, valueFlags map[string]bool) (map[string]string, []string, bool, error) {
	subVals := make(map[string]string)
	var remaining []string
	showHelp := false

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			remaining = append(remaining, args[i+1:]...)
			break
		}
		if arg == "--help" || arg == "-help" || arg == "-h" {
			showHelp = true
			continue
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			return nil, nil, false, fmt.Errorf("unexpected positional argument %q", arg)
		}

		trimmed := strings.TrimPrefix(arg, "--")
		if trimmed == arg {
			trimmed = strings.TrimPrefix(arg, "-")
		}
		name, val, hasEq := strings.Cut(trimmed, "=")
		if valueFlags[name] {
			if hasEq {
				subVals[name] = val
				continue
			}
			if i+1 >= len(args) {
				return nil, nil, false, fmt.Errorf("flag --%s requires a value", name)
			}
			i++
			subVals[name] = args[i]
			continue
		}

		remaining = append(remaining, arg)
		if !hasEq && !isDaemonBoolFlag(name) && i+1 < len(args) {
			i++
			remaining = append(remaining, args[i])
		}
	}

	return subVals, remaining, showHelp, nil
}

func isDaemonBoolFlag(name string) bool {
	return name == "version" || name == "v"
}

func loadCLIConfig(configArgs []string, stderr io.Writer) (*config.Config, int) {
	cfg, err := config.Load(configArgs)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, 0
		}
		if errors.Is(err, config.ErrInvalidFlag) {
			fmt.Fprintf(stderr, "tobiten-cli: %s\n", maintenance.RedactSecrets(err.Error()))
			return nil, 2
		}
		fmt.Fprintf(stderr, "tobiten-cli: %s\n", maintenance.RedactSecrets(err.Error()))
		return nil, 1
	}
	if cfg.ShowVersion {
		return nil, 0
	}
	return cfg, -1
}

func newCLILogger(cfg *config.Config, stderr io.Writer) *slog.Logger {
	format := logging.FormatJSON
	level := "info"
	if cfg != nil {
		if cfg.LogFormat != "" {
			format = cfg.LogFormat
		}
		if cfg.LogLevel != "" {
			level = cfg.LogLevel
		}
	}
	logger, err := logging.New(logging.Options{
		Writer:  stderr,
		Format:  format,
		Level:   level,
		Service: "tobiten-cli",
		NoColor: true,
	})
	if err != nil {
		fallback, fbErr := logging.New(logging.Options{
			Writer:  stderr,
			Service: "tobiten-cli",
			NoColor: true,
		})
		if fbErr != nil {
			return slog.Default()
		}
		return fallback
	}
	return logger
}
