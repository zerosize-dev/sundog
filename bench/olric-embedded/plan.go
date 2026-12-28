package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

// maxValueBytes is the largest value a plan asks for.
const maxValueBytes = 1 << 30

// plan is one run's work: the key space, the value size, and every worker's op
// codes for the warm-up and the measured phase.
type plan struct {
	Keys        uint64     `json:"keys"`
	ValueBytes  uint64     `json:"value_bytes"`
	Concurrency uint64     `json:"concurrency"`
	Warmup      [][]uint64 `json:"warmup"`
	Measured    [][]uint64 `json:"measured"`
}

// readPlan reads and validates the plan file at path.
func readPlan(path string) (*plan, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read plan: %w", err)
	}
	var p plan
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, fmt.Errorf("decode plan: %w", err)
	}
	if err := p.validate(); err != nil {
		return nil, fmt.Errorf("invalid plan: %w", err)
	}
	return &p, nil
}

// validate checks that the plan has keys and workers, values of at most
// maxValueBytes, one op list per worker in each phase, and no op outside the key
// space.
func (p *plan) validate() error {
	if p.Keys == 0 {
		return errors.New("keys must be positive")
	}
	if p.Concurrency == 0 {
		return errors.New("concurrency must be positive")
	}
	if p.ValueBytes > maxValueBytes {
		return fmt.Errorf("value_bytes %d is above the limit of %d", p.ValueBytes, maxValueBytes)
	}
	for _, phase := range []struct {
		name    string
		workers [][]uint64
	}{{"warmup", p.Warmup}, {"measured", p.Measured}} {
		if uint64(len(phase.workers)) != p.Concurrency {
			return fmt.Errorf("%s has %d workers, concurrency is %d", phase.name, len(phase.workers), p.Concurrency)
		}
		for worker, codes := range phase.workers {
			for _, code := range codes {
				if index, _ := decodeOp(code); index >= p.Keys {
					return fmt.Errorf("%s worker %d: code %d is outside %d keys", phase.name, worker, code, p.Keys)
				}
			}
		}
	}
	return nil
}
