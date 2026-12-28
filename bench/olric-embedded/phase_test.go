package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errFake = errors.New("the fake fails")

// fakeStore is an in-memory store that misses and fails on chosen keys.
type fakeStore struct {
	mu     sync.Mutex
	values map[string][]byte
	writes map[string]int
	log    []string
	misses map[string]bool
	fails  map[string]bool
}

func newFakeStore() *fakeStore {
	return &fakeStore{values: map[string][]byte{}, writes: map[string]int{}}
}

func (f *fakeStore) read(_ context.Context, key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, "read "+key)
	if f.fails[key] {
		return false, errFake
	}
	_, hit := f.values[key]
	return hit && !f.misses[key], nil
}

func (f *fakeStore) write(_ context.Context, key string, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, "write "+key)
	if f.fails[key] {
		return errFake
	}
	f.values[key] = value
	f.writes[key]++
	return nil
}

func TestLoadWritesEveryKeyOnceWithItsValue(t *testing.T) {
	for _, p := range []*plan{
		{Keys: 101, ValueBytes: 16, Concurrency: 4},
		{Keys: 3, ValueBytes: 0, Concurrency: 8},
	} {
		f := newFakeStore()
		if err := load(context.Background(), f, p); err != nil {
			t.Fatal(err)
		}
		if uint64(len(f.values)) != p.Keys {
			t.Fatalf("%d keys loaded, want %d", len(f.values), p.Keys)
		}
		for i := range p.Keys {
			key := keyFor(i)
			if f.writes[key] != 1 || !bytes.Equal(f.values[key], valueFor(i, p.ValueBytes)) {
				t.Errorf("%s: %d writes of %v", key, f.writes[key], f.values[key])
			}
		}
	}
}

func TestLoadFailsOnAWriteError(t *testing.T) {
	f := newFakeStore()
	f.fails = map[string]bool{keyFor(5): true}
	err := load(context.Background(), f, &plan{Keys: 20, Concurrency: 2})
	if !errors.Is(err, errFake) || !strings.Contains(err.Error(), keyFor(5)) {
		t.Fatalf("load = %v", err)
	}
	if f.writes[keyFor(7)] != 0 {
		t.Error("the failing worker goes on after its error")
	}
}

func TestRunPhaseCountsAndTimesEveryOperation(t *testing.T) {
	f := newFakeStore()
	for i := range uint64(4) {
		f.values[keyFor(i)] = nil
	}
	f.misses = map[string]bool{keyFor(1): true}
	f.fails = map[string]bool{keyFor(2): true}
	// Worker 0 reads keys 0, 1, 2 and writes 2. Worker 1 reads 1 and 3 and
	// writes 3.
	seen := runPhase(context.Background(), f, [][]uint64{{0, 2, 4, 5}, {2, 6, 7}}, 4, 2)
	if len(seen.readNanos) != 5 || len(seen.writeNanos) != 2 {
		t.Errorf("%d reads, %d writes", len(seen.readNanos), len(seen.writeNanos))
	}
	if seen.readMisses != 2 || seen.errors != 2 {
		t.Errorf("%d misses, %d errors", seen.readMisses, seen.errors)
	}
	if seen.elapsed <= 0 {
		t.Errorf("elapsed %s", seen.elapsed)
	}
	if !bytes.Equal(f.values[keyFor(3)], valueFor(3, 4)) {
		t.Errorf("written value %v", f.values[keyFor(3)])
	}
}

// gaugeStore counts the calls in flight, their peak and their total.
type gaugeStore struct {
	inFlight, peak, calls atomic.Int64
}

func (g *gaugeStore) call() {
	running := g.inFlight.Add(1)
	for peak := g.peak.Load(); running > peak && !g.peak.CompareAndSwap(peak, running); peak = g.peak.Load() {
	}
	time.Sleep(2 * time.Millisecond)
	g.calls.Add(1)
	g.inFlight.Add(-1)
}

func (g *gaugeStore) read(context.Context, string) (bool, error) {
	g.call()
	return true, nil
}

func (g *gaugeStore) write(context.Context, string, []byte) error {
	g.call()
	return nil
}

func TestRunPhaseRunsAtMostLimitWorkersAtOnce(t *testing.T) {
	ops := make([][]uint64, 8)
	for worker := range ops {
		ops[worker] = []uint64{0, 1, 2}
	}
	for _, c := range []struct {
		limit   int
		maxPeak int64
	}{{1, 1}, {2, 2}, {0, 8}, {-1, 8}, {100, 8}} {
		g := &gaugeStore{}
		seen := runPhase(context.Background(), g, ops, 1, c.limit)
		if peak := g.peak.Load(); peak < 1 || peak > c.maxPeak {
			t.Errorf("limit %d: %d calls in flight, at most %d", c.limit, peak, c.maxPeak)
		}
		if g.calls.Load() != 24 || len(seen.readNanos) != 16 || len(seen.writeNanos) != 8 {
			t.Errorf("limit %d: %d calls, %d reads, %d writes", c.limit, g.calls.Load(), len(seen.readNanos), len(seen.writeNanos))
		}
	}
}

func TestRunWorkerKeepsTheOrderOfItsCodes(t *testing.T) {
	f := newFakeStore()
	codes := []uint64{1, 0, 2}
	seen := newObserved(codes)
	runWorker(context.Background(), f, codes, 1, &seen)
	want := "write key:0000000000,read key:0000000000,read key:0000000001"
	if got := strings.Join(f.log, ","); got != want {
		t.Errorf("ops %q", got)
	}
	if seen.readMisses != 1 || seen.errors != 0 {
		t.Errorf("%+v", seen)
	}
}

func TestNewObservedReservesOneSlotPerLatency(t *testing.T) {
	seen := newObserved([]uint64{0, 1, 2, 4})
	if len(seen.readNanos) != 0 || cap(seen.readNanos) != 3 || len(seen.writeNanos) != 0 || cap(seen.writeNanos) != 1 {
		t.Errorf("reads %d/%d, writes %d/%d", len(seen.readNanos), cap(seen.readNanos), len(seen.writeNanos), cap(seen.writeNanos))
	}
}

func TestMergeConcatenatesLatenciesAndSumsCounts(t *testing.T) {
	total := merge([]observed{
		{readNanos: []uint64{1, 2}, writeNanos: []uint64{3}, readMisses: 1, errors: 2},
		{readNanos: []uint64{4}, readMisses: 3, errors: 4},
	}, time.Second)
	if len(total.readNanos) != 3 || len(total.writeNanos) != 1 || total.readMisses != 4 || total.errors != 6 || total.elapsed != time.Second {
		t.Errorf("%+v", total)
	}
}
