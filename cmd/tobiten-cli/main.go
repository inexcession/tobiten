// Command tobiten-cli provides offline administration commands for Tobiten,
// including database dump and fresh-target restore (ADR-0001).
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// Version is the build version of tobiten-cli.
var Version = "0.1.0-dev"

type cliIO struct {
	stdout io.Writer
	stderr io.Writer
}

func defaultCLIIO() cliIO {
	return cliIO{stdout: os.Stdout, stderr: os.Stderr}
}

func printRootUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: tobiten-cli <command> [options]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Commands:")
	fmt.Fprintln(w, "  db dump      Dump a quiesced PostgreSQL database to a zstd custom-format archive")
	fmt.Fprintln(w, "  db restore   Restore a dump archive into a fresh empty PostgreSQL 18+ target database")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Options:")
	fmt.Fprintln(w, "  --help       Show help and exit")
	fmt.Fprintln(w, "  --version    Print version and exit")
}

func runContext(ctx context.Context, args []string, ioSet cliIO) int {
	if len(args) == 0 {
		printRootUsage(ioSet.stderr)
		return 2
	}

	switch args[0] {
	case "--help", "-h", "help":
		printRootUsage(ioSet.stdout)
		return 0
	case "--version", "-v", "version":
		fmt.Fprintf(ioSet.stdout, "tobiten-cli %s\n", Version)
		return 0
	case "db":
		return runDBCommand(ctx, args[1:], ioSet)
	default:
		fmt.Fprintf(ioSet.stderr, "tobiten-cli: unknown command %q\n", args[0])
		printRootUsage(ioSet.stderr)
		return 2
	}
}

func run(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runContext(ctx, args, defaultCLIIO())
}

func main() {
	os.Exit(run(os.Args[1:]))
}
