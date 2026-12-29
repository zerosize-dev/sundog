# Benchmarks

`sundog-bench`, the `bench` crate in the repository, runs one workload
against sundog and the systems it is compared with: two other in-process
caches, moka and embedded Olric, and five servers, Redis, Valkey, Dragonfly,
Olric and Hazelcast. Each target gets the same keys, values, operation mix,
worker count and random seed. The report gives read and write latency at p50
and p99, throughput, and memory per entry.

## The workload

- **Keys**: 100,000 fixed-width keys of 14 bytes (`key:` and ten digits),
  all loaded before measuring.
- **Values**: 100 bytes, different for every key, so no server can share
  one value across keys.
- **Mix**: 90% reads and 10% writes.
- **Key choice**: a zipf distribution with exponent 0.99, so a few keys
  take most of the traffic, as in a real cache.
- **Workers**: 16. Each has its own connection to a server; the workers of an
  in-process target share the one cache.
- **Operations**: 20,000 unmeasured warm-up operations, then 200,000
  measured ones.

Every value is a flag on the command line, listed by `sundog-bench --help`.

## The targets

| Target | What runs | How a worker reaches it |
|---|---|---|
| `sundog-local` | one node, `Mode::Local` | in-process |
| `sundog-replicated` | three nodes, `Mode::Replicated` | in-process; reads never leave the process |
| `sundog-distributed` | three nodes, `Mode::distributed()` with two owners | in-process; `fetch` of a key this node does not own is one loopback round trip |
| `moka` | `moka::sync::Cache` with no capacity bound, like the sundog caches | in-process |
| `olric-embedded` | one Olric node embedded in a Go program, `bench/olric-embedded` | in-process, inside that program |
| `redis` | `redis:8` | loopback TCP, RESP `GET` and `SET` |
| `valkey` | `ghcr.io/valkey-io/valkey:8` | loopback TCP, RESP `GET` and `SET` |
| `dragonfly` | the Dragonfly image | loopback TCP, RESP `GET` and `SET` |
| `olric` | `ghcr.io/olric-data/olric` | loopback TCP, RESP `DM.GET` and `DM.PUT` |
| `hazelcast` | `hazelcast/hazelcast:5.5` | loopback TCP, the memcache text protocol |

sundog runs inside the benchmark process, the way a service embeds it,
and every worker uses node 0's cache handle. The three sundog nodes of a
cluster run in the same process and talk over loopback. A
`sundog-distributed` read goes through `fetch`, which serves a key this
node owns locally and asks an owner for the rest.

moka runs in the benchmark process too, and the same Rust workers drive it.

Olric is a Go library, so the workers of `olric-embedded` are goroutines in a
Go program that `sundog-bench` builds with `go build` and starts.
`sundog-bench` draws every operation, the program runs them against its
embedded node and returns each latency, and the report is built from those
latencies the same way as for every other target. A sundog or moka read
returns an owned copy of the value. An embedded Olric read returns the value
as a view of Olric's storage, without copying it.

The workers of an in-process target take turns on the cores. The Rust workers
are tasks on a runtime with one thread per core, and a call that never waits
keeps its thread, so a worker runs its operations back to back and at most one
worker per core runs at a time. A `sundog-distributed` fetch from another node
waits for the network, and another worker takes the thread meanwhile. The Go
program runs `olric-embedded` like the calls that never wait: it starts the 16
goroutines and lets as many run at once as there are cores.

Throughput is the measured operations over the wall time of the measured
phase, which includes the harness's own work between operations. The Rust
workers draw each operation as they go. The Go program receives its operations
drawn, so the `olric-embedded` throughput leaves that work out.

Each server runs in its own container, started through
[`rightsize`](https://crates.io/crates/rightsize), and the benchmark reaches
it over the container's published port. Against a server, the comparison is
an embedded cache against a networked one: a server read costs a round trip
that an embedded read does not. The report says how each target is reached,
next to its figures. The like-for-like comparison for `sundog-local` is with
`moka` and `olric-embedded`: all three keep one copy in the process that
reads it.

`SUNDOG_BENCH_<SERVER>_IMAGE` replaces a server's image, for example
`SUNDOG_BENCH_REDIS_IMAGE=redis:7.4`. The weekly workflow takes the Redis
and Hazelcast images, which Docker Hub hosts, from `mirror.gcr.io`, and its
report lists them by those names. The Valkey, Dragonfly and Olric images
come from registries other than Docker Hub, so its rate limit does not reach
them and they need no mirror. A server start that a registry answers with a
rate limit is tried again after 30 s, 60 s and 120 s, and every other failure
surfaces at once.

## Results

On one machine, at the median, a `Local` or `Replicated` read is more than
500 times faster than a Redis, Valkey or Dragonfly read, a write more than
100 times faster, and throughput more than 50 times higher. The weakest pairing
in each case is `Replicated` against Valkey: 212 µs / 0.36 µs is 589 for
reads, 212 µs / 1.82 µs is 116 for writes, and 4.25M / 67.4K ops/s is 63 for
throughput. The ratios are for `Local` and `Replicated`. A `Distributed` read
of a key another node owns costs a round trip, which sets its 452 µs read
p99 and holds its throughput to 252K ops/s.

The figures below come from one run of the workload above on a 4-core
GitHub Actions runner:

| Target | Read p50 | Read p99 | Write p50 | Write p99 | Throughput |
|---|---:|---:|---:|---:|---:|
| sundog, `Local` | 0.35 µs | 0.74 µs | 1.55 µs | 2.20 µs | 4.26M ops/s |
| sundog, `Replicated`, 3 nodes | 0.36 µs | 0.79 µs | 1.82 µs | 4.13 µs | 4.25M ops/s |
| sundog, `Distributed`, 3 nodes | 1.67 µs | 452 µs | 2.96 µs | 5.80 µs | 252K ops/s |
| moka | 0.32 µs | 12 µs | 1.14 µs | 2.40 µs | 3.82M ops/s |
| Olric, embedded | 1.10 µs | 11 µs | 1.55 µs | 9.17 µs | 1.68M ops/s |
| Redis 8 | 242 µs | 693 µs | 241 µs | 682 µs | 58.3K ops/s |
| Valkey 8 | 212 µs | 596 µs | 212 µs | 605 µs | 67.4K ops/s |
| Dragonfly | 301 µs | 702 µs | 303 µs | 712 µs | 49.7K ops/s |
| Olric, server | 301 µs | 722 µs | 303 µs | 727 µs | 50.3K ops/s |
| Hazelcast 5.5 | 428 µs | 936 µs | 434 µs | 946 µs | 35.1K ops/s |

Both Olric rows measure Olric 0.8.1: the server pulled as
`ghcr.io/olric-data/olric:latest`, and the embedded node built from the Go
module with Go 1.26.0.

Among `Local`, moka and embedded Olric, the three caches that keep one copy in
the process that reads it, moka has the lowest medians: a 0.32 µs read and a
1.14 µs write, against 0.35 µs and 1.55 µs for `Local`. `Local` has the lowest
read p99, 0.74 µs against moka's 12 µs, and the highest throughput, 4.26M
ops/s against 3.82M. A moka read adds a record to a log, and so does a write.
A read that finds 64 or more read records waiting applies both logs on its own
thread before it returns, unless another thread is doing so. About one read in
64 does that work, and those reads set moka's read p99. Embedded Olric reads
in 1.10 µs at the median and 11 µs at p99, writes in 1.55 µs at the median,
and reaches 1.68M ops/s, a figure that leaves out the work of drawing the
operations.

Against a server, the comparison is an embedded cache against a networked
one, so three things shape that comparison:

- **The servers**: their figures include the loopback TCP round trip to the
  container. Across a real network that round trip grows, while a `Local` or
  `Replicated` read stays in memory.
- **Writes**: a `Replicated` write returns once the local copy is applied and
  the write is queued for its peers. A `Distributed` write returns once it is
  applied, or queued for the owners when this node does not own the part.
  Neither waits on the network, so their latency leaves out the network.
- **`Distributed` reads**: a node owns about two thirds of the keys (two
  owners on three nodes). It reads those from memory, and each of the rest
  costs one round trip to an owner. Those remote reads set the 452 µs p99.

The servers hold each entry in less memory: Redis and Valkey used 166 to 168
bytes per entry, Dragonfly 131, and sundog 205 to 250 bytes per copy. moka
used 405 bytes per entry.
[Bytes per entry](sizing.md#bytes-per-entry) breaks down sundog's layout.

## Memory per entry

Memory is read before the load and again after it, and the difference is
divided by the key count times the copies held:

- **sundog**: bytes in use and not yet freed: jemalloc's allocated
  count less the freed memory its thread caches keep for reuse. It is the
  same kind of figure Redis reports as `used_memory`.
  A `sundog-replicated` cluster holds three copies of each entry and a
  `sundog-distributed` one holds two, so both report bytes per copy.
- **moka**: the same jemalloc figure as sundog, for one copy of each entry.
- **Redis, Valkey and Dragonfly**: `used_memory` from `INFO memory`.
- **`olric-embedded`**: not reported. Olric allocates its storage in 1 MiB
  tables for each of its 271 partitions, so at 100,000 keys the heap growth
  measures those tables and not the entries.
- **The Olric server and Hazelcast**: not reported. Hazelcast's memcache
  protocol has no memory figure, and the Olric server's Go heap still holds
  garbage its collector has not reclaimed.

Every target runs in a fresh child process, so memory one target freed
never makes the next one look smaller.

## The gate

`ops/bench-gate.json` sets limits the run must meet: a read and write p99
under one millisecond for `sundog-local` and `sundog-replicated`, and no
errors from any sundog mode. A target the gate names that fails or is
missing from the report also fails the gate. The Scale workflow keeps its
own 100 ms fetch p99 limit, for a 4-million-key cluster whose fetches cross
the network and the SSD.

## Running it

```sh
RIGHTSIZE_BACKEND=docker cargo run --release -p sundog-bench -- \
  --report-md bench-report.md --gate ops/bench-gate.json
```

`olric-embedded` needs the Go toolchain on `PATH`, in the version
`bench/olric-embedded/go.mod` names; `go` fetches that version when the
installed one is older.

`--targets` picks a subset. sundog and moka need no container backend:

```sh
cargo run --release -p sundog-bench -- \
  --targets sundog-local,sundog-replicated,sundog-distributed,moka
```

`.github/workflows/weekly-bench.yml` runs the full set every week and posts
the report on the run's summary page. A manual dispatch takes a different
target list, key count, operation count or runner.

Latency depends on the machine, and a shared CI runner is noisy. Compare
targets from the same run, not across runs.
