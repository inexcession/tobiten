package main

import (
	"context"
	"fmt"
	"io"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/maintenance"
)

var dumpValueFlags = map[string]bool{
	"output": true,
}

func printDumpUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: tobiten-cli db dump [options]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Dump a quiesced PostgreSQL database to a custom-format archive compressed with zstd.")
	fmt.Fprintln(w, "Stop tobitend and all writers before running this command.")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Dump options:")
	fmt.Fprintln(w, "  --output path   Output archive file path (default <data-dir>/backups/tobiten-<timestamp>.dump)")
	fmt.Fprintln(w, "  --help          Show help and exit")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Configuration options:")
	config.PrintUsage(w)
}

func runDumpCommand(ctx context.Context, args []string, ioSet cliIO) int {
	subVals, configArgs, showHelp, err := splitSubcommandFlags(args, dumpValueFlags)
	if err != nil {
		fmt.Fprintf(ioSet.stderr, "tobiten-cli db dump: %s\n", maintenance.RedactSecrets(err.Error()))
		return 2
	}
	if showHelp {
		printDumpUsage(ioSet.stdout)
		return 0
	}

	cfg, code := loadCLIConfig(configArgs, ioSet.stderr)
	if code >= 0 {
		if code == 0 {
			printDumpUsage(ioSet.stdout)
		}
		return code
	}

	logger := newCLILogger(cfg, ioSet.stderr)
	res, err := maintenance.Dump(ctx, cfg, maintenance.DumpOptions{
		OutputPath: subVals["output"],
		Logger:     logger,
	})
	if err != nil {
		fmt.Fprintf(ioSet.stderr, "tobiten-cli db dump: %s\n", maintenance.RedactSecrets(err.Error(), cfg.DatabaseURL))
		return 1
	}

	fmt.Fprintf(ioSet.stdout, "Dump completed successfully.\n")
	fmt.Fprintf(ioSet.stdout, "  Archive:     %s\n", res.OutputPath)
	fmt.Fprintf(ioSet.stdout, "  Checksum:    %s\n", res.DigestPath)
	fmt.Fprintf(ioSet.stdout, "  SHA-256:     %s\n", res.SHA256)
	fmt.Fprintf(ioSet.stdout, "  Size:        %d bytes\n", res.SizeBytes)
	fmt.Fprintf(ioSet.stdout, "  Entries:     %d\n", res.ArchiveEntries)
	fmt.Fprintf(ioSet.stdout, "  Compression: %s\n", res.Compression)
	fmt.Fprintf(ioSet.stdout, "  Source:      %s (%s)\n", res.SourceMode, res.Target)
	fmt.Fprintf(ioSet.stdout, "  pg_dump:     %s\n", res.PgDumpVersion)
	fmt.Fprintf(ioSet.stdout, "  pg_restore:  %s\n", res.PgRestoreVersion)
	fmt.Fprintln(ioSet.stdout, "Keep tobitend and all writers stopped until restore and cutover are complete.")
	return 0
}
