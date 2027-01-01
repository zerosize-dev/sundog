# Sizing

## Entries per node

How many entries a node holds depends on the mode:

| Mode | Entries on each node |
|---|---|
| `Local`, `Invalidation` | what that node reads or writes, up to `max_capacity` |
| `Replicated` | every entry in the cache |
| `Distributed` | about `owners / nodes` of the entries |

A `Distributed` cache of 30 million entries on six nodes with two owners
holds about 10 million entries per node. After a node leaves, the
survivors pull its parts, so size each node for the share it holds with
one node gone: 12 million in that example.

## Bytes per entry

A live entry is a 56-byte slot, 80 with the `spill` feature, plus about 5
bytes of hash index. The slot holds the version, the expiry, a last-access
stamp and the encoded key and value together. A key and value that encode
to 22 bytes or less between them live inside the slot with no heap
allocation. A longer pair takes one allocation for the encoded bytes.
A spilled entry that the spill tier's fingerprint index holds without its key
takes a 32-byte row and an 8-byte index entry instead
([The spill tier](#the-spill-tier)).

Measured on a 4-core Linux machine under glibc, one node, settled resident
memory divided by entry count:

| Shape | Entries | Bytes per entry |
|---|---:|---:|
| 7-byte key, 8-byte value | 4,000,000 | 76.3 |
| 7-byte key, 8-byte value | 64,000,000 | 67.3 |
| 16-byte key, 100-byte value | 4,000,000 | 212.2 |

For comparison, Redis 7 uses 85 to 100 bytes per key for the first shape
and 195 to 230 for the second, from `used_memory` over `DBSIZE`. To measure
Redis at the first shape:

```sh
redis-server --daemonize yes --save '' --appendonly no
seq 1 4000000 | awk '{printf "SET %07d %08d\n", $1, $1}' | redis-cli --pipe
redis-cli info memory | grep used_memory:
redis-cli dbsize
```

`used_memory` divided by `dbsize` is Redis's bytes per entry. For the second
shape, run `redis-cli flushall` and load again:

```sh
seq 1 4000000 | awk '{printf "SET %016d %0100d\n", $1, $1}' | redis-cli --pipe
```

`redis-cli shutdown nosave` stops the server.

For a shape of your own, estimate 60 bytes per entry plus the encoded key
and value rounded up to the allocator's next size class, then confirm with
the entry diet bench:

```sh
SUNDOG_BENCH=1 cargo test --release -p sundog --test entry_diet_bench \
    -- --test-threads=1 --nocapture
```

`CacheBuilder::capacity_hint` preallocates for an expected entry count at
`open`, which avoids growing each table as it fills. Pass this
node's own share, not the cluster total.
Each of the 1024 stripes presizes for at most 1024 entries, so a hint above
about a million entries presizes that many and the tables grow past it as usual.
A background pass in every cache, merging or not, gives back the capacity of a
stripe left at or under an eighth full, and so does an expiry sweep or a
release of a part, so resident memory follows the live entry count after a
peak. The hint is a floor: a stripe shrinks to its live count or to its
hinted preallocation, whichever is larger, so a cold cache keeps the
capacity the hint reserved.

## Tombstones

A removed key keeps a tombstone for `tombstone_ttl`, 10 minutes by default,
and for up to `tombstone_max_ttl` while a member is absent, in a
`Distributed` cache a member that shares a part with this node. In a
`Replicated` or `Distributed` cache whose resolver does not merge, an entry
that expires keeps one too, for `tombstone_ttl` from its expiry and no
longer, whoever is absent: the sweep turns the entry into a tombstone at its
version, which holds the key and its version but no value. Budget for the
expiry rate times `tombstone_ttl`, plus the removal rate times
`tombstone_ttl`, and while a member is absent, whether down, flapping or
partitioned, the removal rate times up to `tombstone_max_ttl`: at the default
24 hours, a full day of deletes. A TTL-heavy cache at the default holds ten
minutes of expiries as tombstones in every case. Tombstones sit outside
`max_capacity` and the memory ceiling. `sundog_tombstones{cache}` counts the
ones this node holds; alert on it before an absent member makes it grow, and
lower `tombstone_max_ttl` if a day of deletes does not fit.

Every node collects on a wall-clock grid, at each multiple of a quarter of
`tombstone_ttl` (at least a second), and one rule gives every tombstone its
deadline. A tombstone counts its retention from an instant all replicas agree
on, capped at the receiving node's clock: the expiry for the tombstone of an
expired entry, the delete's own version stamp for a delete. Every replica that
learns of one, by sweeping or from a peer, derives the same deadlines, so they
collect it at the same grid instant, up to the clock skew between the nodes. A
tombstone a peer sends that arrives already past its retention is ignored, so
a replica that collected it never takes it back from one that still holds it.
The window in which one replica holds it and another does not is that clock
skew. A node's own delete is stored however late it applies, and collected at
its next tick.

A node defers collection for an absent member, for its first `tombstone_ttl`
after opening, and for `tombstone_ttl` after a pause. While it defers, it keeps
its deletes to `tombstone_max_ttl` and judges an arriving one against that
cap, so a delete lasts longer there than on a node that does not defer. The
tombstone of an expired entry is collected `tombstone_ttl` after its expiry
whether or not the node defers.

A pause is a gap between a node's collections of more than a period plus a
jitter room of a quarter of the period and at least a second (3 minutes 7.5
seconds at the default `tombstone_ttl` of 10 minutes), from a node that did
not run or a wall clock that stepped forward. The hold costs the deletes the
node would have collected during the `tombstone_ttl` after the pause: budget
for the removal rate times that retention on top of the usual count, outside
`max_capacity` and visible in `sundog_tombstones{cache}`. A
host that stalls a node for longer than the gap costs the hold each time; a
longer `tombstone_ttl` widens the gap.

In a `Distributed` cache the deferral is node-wide, while an absent member
affects only the parts it shares with this node. A node that shares a part
with the absent member defers and keeps offering its deletes to a co-owner
that does not defer, which ignores them each anti-entropy round. The bucket
digests of the two differ until the deferring node collects, up to
`tombstone_max_ttl`, and each round lists and pulls the lapsed tombstones of
the mismatched buckets again: about 23 bytes per listed entry and 40 bytes per
pulled tombstone, per mismatched bucket per round. The cost grows with the
delete rate, and `sundog_tombstones_ignored_total{cache}` counts
what the non-deferring node ignores. A `Replicated` cache sees the same absent
member on every node, so its nodes defer together.

## Allocator

sundog sets no global allocator; your service chooses. Under glibc's
default arenas, bulk loads and anti-entropy leave transient buffers
resident. The demos and the test node use jemalloc, and on a three-node
run of 4 million keys the demo settles at 1.7 GiB under jemalloc against
3.2 GiB under glibc, with bulk ingest about twice as fast.

## Memory ceiling

`CacheBuilder::max_resident_bytes(n)` caps a cache's memory on each node,
in every mode and without a spill tier. A local write, `insert`,
`insert_with_ttl`, `insert_many`, `merge`, `merge_with_ttl`, `merge_sequenced`
or `merge_sequenced_with_ttl`, that finds `Cache::resident_bytes()` at `n` or
over fails with
`CacheError::OverMemoryCeiling`, and a `get_or_load` fill returns its value
to every waiting caller without storing it. A batch that starts under the
ceiling applies whole.

The ceiling is soft. Nothing is evicted, and removals and writes arriving
from peers always apply, so every replica keeps the same entries and a
node passes its ceiling by what its peers send. Expiry, removals and
`max_capacity` eviction bring it back under. Refusals count in
`sundog_ceiling_refusals_total{cache, kind}`, and `sundog_cache_bytes{cache}`
tracks the figure the ceiling checks.

Only a cache with a ceiling counts bytes. Without one, writes skip the
check, `resident_bytes()` returns `None`, and neither metric is exported.

`resident_bytes` counts each entry's slot and index bytes and its record's
heap allocation. A spilled entry that the fingerprint index holds without its
key counts 41 bytes, or 58 with a TTL longer than about 49.7 days. Allocator
rounding, spare arena capacity, tombstones and
in-flight buffers are not counted, so set the ceiling below the memory you
can give the cache: the counter reads about 180 bytes per entry where the
resident set measures 212, for a 16-byte key and a 100-byte value.

## The spill tier

With the `spill` feature, a cache's `max_capacity` bounds RAM and entries
past it move to a ring of region files on local disk. Only the value moves.
A spilled entry keeps its slot, its index entry and its key in RAM, plus
a 16-byte row in the reverse index of the region that holds its value. A
read of a spilled entry reads the value back and promotes the entry into
RAM, evicting colder entries first so RAM stays within `max_capacity`. The
promotion never deletes another entry, in any mode: a victim the tier
refuses, most often behind a full flush queue, stays resident. A read that
finds no room answers from disk and leaves the entry there, as for an entry
heavier than the whole cap.

A value handed to the flusher stays in RAM until it is written, on top of
`max_capacity`. The flush queue (`SpillConfig::flush_queue_bytes`, one region
by default) and the batch being written bound those values. A CRDT
compaction pass leaves such a value as it is, as it leaves a value on disk. A
value whose disk write fails stays resident. A `Local` or `Invalidation`
cache holds it past `max_capacity` until a later write evicts; `Replicated`
and `Distributed` evict again once the flusher has resolved the failed batch.

`SpillConfig::fingerprint_index(true)` drops the key and version of a spilled
entry from RAM. Each such entry is a 32-byte row, in an array of its region,
plus an 8-byte index entry and a control byte in a hash table between 7/16 and
7/8 full: 32 + 9 / load, about 42 to 53 bytes, however long the key. Measured
on a 4-core Linux machine, live heap allocated per entry, for 1,000,000 entries
with 16-byte keys and 256-byte values in a `Local` cache that keeps 1,000 of
them in RAM:

| Spill index | TTL | Live heap per entry | `resident_bytes` per entry |
|---|---|---:|---:|
| keys (default) | none | 118.1 | 85.3 |
| fingerprint | none | 51.4 | 41.3 |
| keys (default) | 90 days | 243.7 | 85.3 |
| fingerprint | 90 days | 73.8 | 58.3 |

The figures count the bytes the process asks its allocator for, not its
resident set. Both indexes hold a TTL past about 49.7 days in a side table.
Measure both on your own build with:

```sh
SUNDOG_BENCH=1 cargo test --release -p sundog --features spill \
    --test spill_index_bench -- --nocapture
```

Three things take more than those figures:

- an entry with a TTL keeps its key, and saves nothing, in a `Replicated` or
  `Distributed` cache whose resolver does not merge;
- a row that a write, a promotion or an expiry leaves dead holds its 32 bytes
  until its region is reclaimed, so churn holds at most one row for each record
  the disk holds;
- a row array grows in 16 KiB chunks, one partly filled for each region.

The saving costs disk reads, since only the record names a row's key. An
overwrite or a delete of a spilled key reads its record first, where the keyed
index reads nothing under last-write-wins. `keys` and `for_each_key` read every
spilled entry, and `clear` reads each one twice. An anti-entropy listing of a
differing bucket reads each spilled entry it lists, and a state transfer of a
bucket or part reads each one twice.

`SpillConfig::new(dir, capacity_bytes)` bounds the disk, and
`capacity_bytes` must hold at least two regions of `region_bytes`, 64 MiB
by default. When the ring wraps, the oldest region is reclaimed, and the
entries whose values still live in it leave the cache. Every spilled read
is one random read, so local NVMe serves the tier best.

`SpillConfig::read_concurrency` bounds the spilled reads in flight, 16 by
default. The spill bench measures what raising it gives on a device of your
own, on Linux:

```sh
SUNDOG_BENCH=1 SUNDOG_SPILL_BENCH_DIR=/mnt/nvme \
    cargo test --release -p sundog --features spill,prometheus \
    --test spill_bench read_sweep -- --test-threads=1 --nocapture
```

It writes `SUNDOG_SPILL_BENCH_GIB` GiB (8 by default) of 4 KiB values under
that directory, split over one cache for each of 1, 4, 16, 64, 256 and 512
permits. Each row reads its own cache's share with 512 concurrent `get`s: one
untimed warm-up round, then timed rounds until they add up to at least 5
seconds. Each round reads the next eighth of the row's keys in shuffled order,
wrapping after the last one, so a fast device reads keys more than once. The
latencies in the table include the wait for a permit. No read promotes, since
every value outweighs the cache's `max_capacity`.

The bench syncs every cache's region files and drops them from the page cache
before the first measurement, and drops the measured cache's files before each
timed round. It fails a row whose timed reads average under 6 KiB read from
storage for each `get`; an uncached read of one of these records costs about
8 KiB. It does not control:

- a hypervisor's, controller's or drive's own cache;
- the drive's write cache and garbage collection after the write phase. Rows
  read different data written at different times, so that state differs by
  row;
- filesystem or drive compression. The values are pseudo-random text over a
  64-character alphabet, which compression can shrink by about a quarter;
- filesystem readahead, which the device KiB per read column shows;
- other load on the device, and CPU frequency.

Run it more than once on an idle device.

For the device's own limit, run fio on the same filesystem with the block size
near the table's device KiB per read and `--numjobs` set to a permit count:

```sh
fio --name=spill --filename=/mnt/nvme/fio.dat --size=8G --rw=randread --bs=8k \
    --direct=1 --ioengine=psync --thread --numjobs=64 --group_reporting \
    --runtime=30 --time_based
```

When the bench's reads per second stop rising with the permit count while
fio's keep rising, check CPU use first: decoding and task scheduling can be the
bound. With CPU to spare, the gap points at the read path rather than the disk.

The sweep measures single-key `get`s only. A fetch answer, anti-entropy or a
state transfer reads a batch of records one after another under one permit,
`get_many` keeps at most 8 spilled reads in flight per call, and the disk read
a conflict resolution makes takes no permit, so `read_concurrency` does not
bound it.

## Container memory limits

Set a container's memory limit above the resident set the tables above
predict, plus the fan-out backlog: each cache queues up to
`fan_out_backlog_capacity` keys, 262,144 by default, while peers are slow,
and past it while writes wait out `fan_out_wait_timeout`. A `Distributed`
owner that stops reading holds the backlog until it has taken nothing for
`fan_out_stall_timeout`. Each peer's replicate outbox and its invalidate
queue each hold up to `outbox_bytes` of queued records, encoded and decoded,
64 MiB by default, and the re-forward lane toward it up to 64 MiB more;
allow that much per peer that can fall behind at once.
