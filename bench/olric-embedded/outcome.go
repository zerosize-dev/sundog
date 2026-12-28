package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
)

// olricModule is the module path of the library under measurement.
const olricModule = "github.com/olric-data/olric"

// outcome is the result file of one run.
type outcome struct {
	ReadNanos   []uint64 `json:"read_nanos"`
	WriteNanos  []uint64 `json:"write_nanos"`
	ReadMisses  uint64   `json:"read_misses"`
	Errors      uint64   `json:"errors"`
	ElapsedSecs float64  `json:"elapsed_secs"`
	Build       string   `json:"build"`
}

// newOutcome is the result file for a measured phase run by build.
func newOutcome(seen observed, build string) outcome {
	return outcome{
		ReadNanos:   seen.readNanos,
		WriteNanos:  seen.writeNanos,
		ReadMisses:  seen.readMisses,
		Errors:      seen.errors,
		ElapsedSecs: seen.elapsed.Seconds(),
		Build:       build,
	}
}

// write encodes the outcome into the file at path.
func (o outcome) write(path string) error {
	data, err := json.Marshal(o)
	if err != nil {
		return fmt.Errorf("encode outcome: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write outcome: %w", err)
	}
	return nil
}

// buildString names the Olric module version and the Go release of a binary
// with the given build information.
func buildString(info *debug.BuildInfo, goVersion string) (string, error) {
	for _, dep := range info.Deps {
		if dep.Path == olricModule {
			return fmt.Sprintf("%s %s, %s", olricModule, dep.Version, goVersion), nil
		}
	}
	return "", errors.New("the build information does not list " + olricModule)
}
