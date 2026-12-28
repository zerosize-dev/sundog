package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func fixturePlan(t *testing.T) *plan {
	t.Helper()
	p, err := readPlan("testdata/plan.json")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadPlanDecodesTheFixture(t *testing.T) {
	want := &plan{
		Keys:        8,
		ValueBytes:  4,
		Concurrency: 2,
		Warmup:      [][]uint64{{0, 6}, {11}},
		Measured:    [][]uint64{{4, 14, 15}, {2, 0, 1}},
	}
	if got := fixturePlan(t); !reflect.DeepEqual(got, want) {
		t.Fatalf("plan = %+v", got)
	}
}

func TestReadPlanReportsMissingAndMalformedFiles(t *testing.T) {
	dir := t.TempDir()
	if _, err := readPlan(filepath.Join(dir, "absent")); err == nil || !strings.Contains(err.Error(), "read plan") {
		t.Errorf("missing file: %v", err)
	}
	path := filepath.Join(dir, "plan.json")
	for content, want := range map[string]string{
		"{":  "decode plan",
		"{}": "invalid plan",
	} {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := readPlan(path); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", content, err, want)
		}
	}
}

func TestValidateBoundsTheValueSize(t *testing.T) {
	p := fixturePlan(t)
	p.ValueBytes = maxValueBytes
	if err := p.validate(); err != nil {
		t.Errorf("validate at the limit = %v", err)
	}
	for _, size := range []uint64{maxValueBytes + 1, 1<<64 - 1} {
		p.ValueBytes = size
		err := p.validate()
		if err == nil || !strings.Contains(err.Error(), "value_bytes") || strings.Contains(err.Error(), "\n") {
			t.Errorf("validate of %d = %v", size, err)
		}
	}
}

func TestValidateRejectsEachBrokenPlan(t *testing.T) {
	for want, breakIt := range map[string]func(*plan){
		"keys must be positive":        func(p *plan) { p.Keys = 0 },
		"concurrency must be positive": func(p *plan) { p.Concurrency = 0 },
		"warmup has 1 workers":         func(p *plan) { p.Warmup = p.Warmup[:1] },
		"measured has 3 workers":       func(p *plan) { p.Measured = append(p.Measured, nil) },
		"warmup worker 1: code 16":     func(p *plan) { p.Warmup[1] = []uint64{16} },
		"measured worker 0: code 17":   func(p *plan) { p.Measured[0] = []uint64{17} },
	} {
		p := fixturePlan(t)
		breakIt(p)
		if err := p.validate(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("validate = %v, want %q", err, want)
		}
	}
}
