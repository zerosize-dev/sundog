package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// store is the cache under measurement.
type store interface {
	// read fetches a key's value and reports whether the key is there.
	read(ctx context.Context, key string) (hit bool, err error)
	// write stores a value under a key.
	write(ctx context.Context, key string, value []byte) error
}

// observed is what one phase recorded: a latency in nanoseconds per operation,
// and the misses, failures and wall time.
type observed struct {
	readNanos  []uint64
	writeNanos []uint64
	readMisses uint64
	errors     uint64
	elapsed    time.Duration
}

// load writes every key of the plan once, worker w taking keys w,
// w+concurrency, w+2*concurrency and so on. A worker stops at its first error.
func load(ctx context.Context, s store, p *plan) error {
	failures := make([]error, p.Concurrency)
	var workers sync.WaitGroup
	for worker := range p.Concurrency {
		workers.Go(func() {
			for i := worker; i < p.Keys; i += p.Concurrency {
				if err := s.write(ctx, keyFor(i), valueFor(i, p.ValueBytes)); err != nil {
					failures[worker] = fmt.Errorf("load %s: %w", keyFor(i), err)
					return
				}
			}
		})
	}
	workers.Wait()
	return errors.Join(failures...)
}

// runPhase runs one goroutine per op list, each executing its ops in order, and
// merges what they recorded. At most limit workers run at once, each holding its
// slot for its whole op list; a limit below 1 or above the number of op lists
// lets all of them run. The Rust-driven in-process targets run one worker per
// core at a time, so a caller passing GOMAXPROCS gives a timed call here the
// same company as theirs, with no wait behind the other workers in it.
func runPhase(ctx context.Context, s store, ops [][]uint64, valueBytes uint64, limit int) observed {
	results := make([]observed, len(ops))
	for worker, codes := range ops {
		results[worker] = newObserved(codes)
	}
	if limit < 1 || limit > len(ops) {
		limit = len(ops)
	}
	slots := make(chan struct{}, limit)
	var workers sync.WaitGroup
	started := time.Now()
	for worker, codes := range ops {
		workers.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			// A local copy keeps workers off each other's cache lines.
			seen := results[worker]
			runWorker(ctx, s, codes, valueBytes, &seen)
			results[worker] = seen
		})
	}
	workers.Wait()
	return merge(results, time.Since(started))
}

// newObserved is an empty record with room for every latency of codes.
func newObserved(codes []uint64) observed {
	writes := 0
	for _, code := range codes {
		if _, write := decodeOp(code); write {
			writes++
		}
	}
	return observed{
		readNanos:  make([]uint64, 0, len(codes)-writes),
		writeNanos: make([]uint64, 0, writes),
	}
}

// runWorker executes codes in order. Keys and values are built before the
// clock starts, so a latency covers the store's call alone.
func runWorker(ctx context.Context, s store, codes []uint64, valueBytes uint64, seen *observed) {
	for _, code := range codes {
		index, write := decodeOp(code)
		key := keyFor(index)
		if write {
			value := valueFor(index, valueBytes)
			started := time.Now()
			err := s.write(ctx, key, value)
			seen.writeNanos = append(seen.writeNanos, uint64(time.Since(started)))
			if err != nil {
				seen.errors++
			}
			continue
		}
		started := time.Now()
		hit, err := s.read(ctx, key)
		seen.readNanos = append(seen.readNanos, uint64(time.Since(started)))
		switch {
		case err != nil:
			seen.errors++
		case !hit:
			seen.readMisses++
		}
	}
}

// merge concatenates the workers' latencies and sums their counts.
func merge(results []observed, elapsed time.Duration) observed {
	reads, writes := 0, 0
	for _, r := range results {
		reads += len(r.readNanos)
		writes += len(r.writeNanos)
	}
	total := observed{
		readNanos:  make([]uint64, 0, reads),
		writeNanos: make([]uint64, 0, writes),
		elapsed:    elapsed,
	}
	for _, r := range results {
		total.readNanos = append(total.readNanos, r.readNanos...)
		total.writeNanos = append(total.writeNanos, r.writeNanos...)
		total.readMisses += r.readMisses
		total.errors += r.errors
	}
	return total
}
