package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"
)

func fieldNames(t *testing.T, data []byte) []string {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	var names []string
	for name := range fields {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func readOutcome(t *testing.T, path string) (outcome, []byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var o outcome
	if err := json.Unmarshal(data, &o); err != nil {
		t.Fatal(err)
	}
	return o, data
}

func TestOutcomeWritesTheFieldsOfTheFixture(t *testing.T) {
	fixture, data := readOutcome(t, "testdata/outcome.json")
	made := newOutcome(observed{
		readNanos:  []uint64{120, 340, 95},
		writeNanos: []uint64{1500, 900},
		readMisses: 1,
		elapsed:    250 * time.Millisecond,
	}, "github.com/olric-data/olric v0.8.1, go1.26.0")
	if !reflect.DeepEqual(made, fixture) {
		t.Fatalf("outcome %+v, fixture %+v", made, fixture)
	}
	path := filepath.Join(t.TempDir(), "outcome.json")
	if err := made.write(path); err != nil {
		t.Fatal(err)
	}
	read, written := readOutcome(t, path)
	if !reflect.DeepEqual(read, fixture) {
		t.Errorf("round trip %+v", read)
	}
	if got, want := fieldNames(t, written), fieldNames(t, data); !slices.Equal(got, want) {
		t.Errorf("fields %v, want %v", got, want)
	}
}

func TestOutcomeWriteReportsAnUnwritablePath(t *testing.T) {
	err := outcome{}.write(filepath.Join(t.TempDir(), "absent", "outcome.json"))
	if err == nil || !strings.Contains(err.Error(), "write outcome") {
		t.Fatalf("write = %v", err)
	}
}

func TestBuildStringNamesTheOlricModuleAndGo(t *testing.T) {
	info := &debug.BuildInfo{Deps: []*debug.Module{
		{Path: "example.com/other", Version: "v1.0.0"},
		{Path: olricModule, Version: "v0.8.1"},
	}}
	got, err := buildString(info, "go1.26.0")
	if err != nil || got != "github.com/olric-data/olric v0.8.1, go1.26.0" {
		t.Errorf("buildString = %q, %v", got, err)
	}
	if _, err := buildString(&debug.BuildInfo{}, "go1.26.0"); err == nil {
		t.Error("a build without olric has no build string")
	}
}
