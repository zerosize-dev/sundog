// Command olric-embedded runs a sundog-bench plan against an Olric node
// embedded in this process and writes every measured latency to a file.
//
//	olric-embedded -plan <path> -out <path>
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
)

func main() {
	os.Exit(command(os.Args[1:], os.Stderr))
}

// command runs the program over args, reports a failure on stderr and returns
// the exit status.
func command(args []string, stderr io.Writer) int {
	if err := run(args); err != nil {
		fmt.Fprintln(stderr, failureLine(err))
		return 1
	}
	return 0
}

// failureLine is the one-line report of a failed run.
func failureLine(err error) string {
	return "olric-embedded: " + strings.ReplaceAll(err.Error(), "\n", "; ")
}

// parseArgs reads the plan and outcome paths off the command line.
func parseArgs(args []string) (planPath, outPath string, err error) {
	flags := flag.NewFlagSet("olric-embedded", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&planPath, "plan", "", "plan file to run")
	flags.StringVar(&outPath, "out", "", "outcome file to write")
	if err := flags.Parse(args); err != nil {
		return "", "", err
	}
	if planPath == "" || outPath == "" || flags.NArg() > 0 {
		return "", "", errors.New("usage: olric-embedded -plan <path> -out <path>")
	}
	return planPath, outPath, nil
}

// run loads, warms up and measures the plan against embedded Olric, then writes
// the outcome.
func run(args []string) (err error) {
	planPath, outPath, err := parseArgs(args)
	if err != nil {
		return err
	}
	p, err := readPlan(planPath)
	if err != nil {
		return err
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return errors.New("the binary carries no build information")
	}
	build, err := buildString(info, runtime.Version())
	if err != nil {
		return err
	}
	s, err := startOlric()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.shutdown()) }()
	seen, err := execute(context.Background(), s, p)
	if err != nil {
		return err
	}
	return newOutcome(seen, build).write(outPath)
}

// execute loads every key, runs the warm-up phase and returns what the measured
// phase records.
func execute(ctx context.Context, s store, p *plan) (observed, error) {
	if err := load(ctx, s, p); err != nil {
		return observed{}, err
	}
	// One running worker per core, as for the Rust-driven in-process targets.
	cores := runtime.GOMAXPROCS(0)
	runPhase(ctx, s, p.Warmup, p.ValueBytes, cores)
	return runPhase(ctx, s, p.Measured, p.ValueBytes, cores), nil
}
