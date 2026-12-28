package main

import (
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// readGauge gauges reads alone: load writes with every worker at once.
type readGauge struct{ gaugeStore }

func (g *readGauge) write(context.Context, string, []byte) error { return nil }

func TestExecuteRunsOneWorkerPerCoreInBothPhases(t *testing.T) {
	cores := runtime.GOMAXPROCS(0)
	workers := 4 * cores
	p := &plan{Keys: 1, ValueBytes: 1, Concurrency: uint64(workers)}
	for range workers {
		p.Warmup = append(p.Warmup, []uint64{0, 0})
		p.Measured = append(p.Measured, []uint64{0, 0})
	}
	g := &readGauge{}
	seen, err := execute(context.Background(), g, p)
	if err != nil {
		t.Fatal(err)
	}
	if peak := g.peak.Load(); peak < 1 || peak > int64(cores) {
		t.Errorf("%d reads in flight on %d cores", peak, cores)
	}
	if g.calls.Load() != int64(4*workers) || len(seen.readNanos) != 2*workers {
		t.Errorf("%d reads, %d measured", g.calls.Load(), len(seen.readNanos))
	}
}

func TestRunMeasuresTheFixturePlanOnEmbeddedOlric(t *testing.T) {
	out := filepath.Join(t.TempDir(), "outcome.json")
	if err := run([]string{"-plan", "testdata/plan.json", "-out", out}); err != nil {
		t.Fatal(err)
	}
	got, _ := readOutcome(t, out)
	// The measured phase reads codes 4, 14, 2 and 0 and writes 15 and 1.
	if len(got.ReadNanos) != 4 || len(got.WriteNanos) != 2 {
		t.Errorf("%d reads, %d writes", len(got.ReadNanos), len(got.WriteNanos))
	}
	if got.ReadMisses != 0 || got.Errors != 0 || got.ElapsedSecs <= 0 {
		t.Errorf("%+v", got)
	}
	shape := regexp.MustCompile(`^github\.com/olric-data/olric v0\.8\.1, go\d+\.\d+`)
	if !shape.MatchString(got.Build) {
		t.Errorf("build %q", got.Build)
	}
}

func TestRunRejectsBadArgumentsAndPlans(t *testing.T) {
	if err := run(nil); err == nil {
		t.Error("run without arguments succeeds")
	}
	out := filepath.Join(t.TempDir(), "outcome.json")
	if err := run([]string{"-plan", "testdata/absent.json", "-out", out}); err == nil {
		t.Error("run without a plan succeeds")
	}
}

func TestCommandReportsFailureAndSuccessByStatus(t *testing.T) {
	out := filepath.Join(t.TempDir(), "outcome.json")
	for _, args := range [][]string{nil, {"-plan", "testdata/absent.json", "-out", out}} {
		var stderr strings.Builder
		status := command(args, &stderr)
		line := stderr.String()
		if status != 1 || !strings.HasPrefix(line, "olric-embedded: ") || strings.Count(line, "\n") != 1 {
			t.Errorf("command(%q) = %d, %q", args, status, line)
		}
	}
	var stderr strings.Builder
	if status := command([]string{"-plan", "testdata/plan.json", "-out", out}, &stderr); status != 0 || stderr.Len() != 0 {
		t.Errorf("command = %d, %q", status, stderr.String())
	}
	if got, _ := readOutcome(t, out); len(got.ReadNanos) != 4 {
		t.Errorf("%+v", got)
	}
}

func TestParseArgs(t *testing.T) {
	plan, out, err := parseArgs([]string{"-plan", "p", "-out", "o"})
	if plan != "p" || out != "o" || err != nil {
		t.Errorf("parseArgs = %q, %q, %v", plan, out, err)
	}
	for _, args := range [][]string{nil, {"-plan", "p"}, {"-out", "o"}, {"-nope"}, {"-plan", "p", "-out", "o", "extra"}} {
		if _, _, err := parseArgs(args); err == nil {
			t.Errorf("parseArgs(%q) succeeds", args)
		}
	}
}

func TestFailureLineIsOneLine(t *testing.T) {
	got := failureLine(errors.Join(errors.New("a"), errors.New("b")))
	if got != "olric-embedded: a; b" {
		t.Errorf("failureLine = %q", got)
	}
}

func TestExecuteLoadsWarmsUpAndMeasures(t *testing.T) {
	f := newFakeStore()
	p := fixturePlan(t)
	seen, err := execute(context.Background(), f, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(seen.readNanos) != 4 || len(seen.writeNanos) != 2 || seen.readMisses != 0 || seen.errors != 0 {
		t.Errorf("%+v", seen)
	}
	// 8 loads, 3 warm-up ops and 6 measured ops.
	if len(f.log) != 17 || !strings.HasPrefix(f.log[0], "write ") {
		t.Errorf("ops %q", f.log)
	}
	f.fails = map[string]bool{keyFor(0): true}
	if _, err := execute(context.Background(), f, p); !errors.Is(err, errFake) {
		t.Errorf("execute = %v", err)
	}
}
