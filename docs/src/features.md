# Feature flags

Every feature is off by default and additive:

```sh
cargo add sundog --features tls,prometheus,spill
```

| Flag | What it adds |
|---|---|
| `tls` | mutual TLS on every data-plane connection, through `rustls` |
| `prometheus` | a Prometheus recorder, served by `ClusterBuilder::prometheus_listen` or rendered through `telemetry::prometheus_handle` |
| `spill` | a local SSD or NVMe tier that holds evicted values on disk |
| `sim` | swaps the network for `turmoil`'s deterministic simulation; for tests only |
| `fuzzing` | exposes the store's reference model to the fuzz targets; changes no behavior |

## tls

Set `ClusterBuilder::tls` with a `TlsConfig`: the node's certificate chain,
its private key and the root CAs to trust, all DER-encoded. Both sides of
every connection verify the other against those roots, and every
certificate carries `sundog-mesh.internal` as a DNS subject alternative
name. [Deployment](deployment.md#mutual-tls) covers what TLS protects.

## prometheus

`ClusterBuilder::prometheus_listen(addr)` installs the recorder and serves
`/metrics`, `/readyz` and `/healthz` on `addr`. A service that already runs
an HTTP server calls `telemetry::prometheus_handle()` instead, serves
`PrometheusHandle::render` from its own route, and calls
`PrometheusHandle::run_upkeep` on an interval. Either way, install the
recorder before opening caches. [Operations](operations.md) lists every
metric.

## spill

`CacheBuilder::spill(SpillConfig::new(dir, capacity_bytes))` gives a cache
a disk tier under `dir/<cache name>`. With a tier configured, `open` rejects a
cache name that is empty, `.` or `..`, absolute, or contains `/`, `\` or a NUL
byte, with `CacheError::InvalidSpillConfig`. Once the cache passes `max_capacity`, eviction writes the
coldest values to a ring of region files instead of discarding them, and a
later read promotes an entry back into RAM. A `Replicated` or `Distributed`
cache needs a tier to take a `max_capacity` at all.

| Setting | Default | What it bounds |
|---|---|---|
| `capacity_bytes` | required | disk used by the tier; at least two regions |
| `region_bytes` | 64 MiB | each region file in the ring |
| `read_concurrency` | 16 | spilled reads in flight at once; at least 1, at most `tokio::sync::Semaphore::MAX_PERMITS`; [Sizing](sizing.md#the-spill-tier) says how to measure it |
| `flush_queue_bytes` | one region | values queued for the flusher but not yet written; a record larger than the budget is admitted whenever the queue is empty |
| `spill_wait_timeout` | 2 s | how long eviction waits for queue room |
| `warm_reopen` | off | whether a clean close checkpoints the tier for a fast restart |
| `fingerprint_index` | off | whether a spilled entry drops its key and version from RAM |

When the flusher falls behind, a batch write's eviction waits up to
`spill_wait_timeout` for queue room, its waits counted together and the
time the batch spends applying left out; a single write's or a read's takes
room only when it is free. A write's eviction then deletes the victim in a
`Local` or `Invalidation` cache. A `Replicated` or `Distributed` cache
keeps it resident for a later pass instead, since deleting it locally
would only have anti-entropy pull it back. A read's eviction keeps its
victim in every mode, so a read of a spilled key behind a full queue finds
no room, answers from disk and leaves its own entry spilled.

A queued value is charged at least its share of the flush channel's 262,144
slots, the budget divided by 262,144, which is 256 bytes at the default 64
MiB. Many tiny values therefore fill the byte bound before the channel, and
the refusal follows the policy above, never a stalled writer. A budget of
12 MiB or less charges every value its length. A hand-off the channel cannot
take because the tier closed or its flusher stopped counts as no eviction
progress: the victim stays resident and the pass ends.

With `fingerprint_index` on, a spilled entry keeps a fixed-size row in RAM:
its key's hash, a fingerprint of its key and version, its record's location
and its expiry. [Sizing](sizing.md#the-spill-tier) gives the bytes it saves.
One kind of entry keeps its key and version as with the setting off: an entry
with a TTL in a `Replicated` or `Distributed` cache whose resolver does not
merge, so the tombstone its expiry leaves never depends on the disk. The setting
can differ between the nodes of a cluster, since nothing on the wire changes.
For every other spilled entry, which key a row names is known only from its
record:

- a write, a remove, an invalidation, a re-arm (`expire`, `touch`, `persist`),
  `contains_key` and `explain` of a spilled key read its record;
- `contains_key_sync`, `ttl_of`, `keys` and `for_each_key` read the disk on the
  calling thread, and so do `insert_sync` and `remove_sync` on a spilled key;
- `get_sync` answers a miss for a spilled entry with no read, as with the
  setting off;
- `clear` removes every key it can read, and returns
  `CacheError::SpillUnreadable` when a spilled entry's record is damaged or
  cannot be read;
- a delete, made on this node or by a peer, a write made on this node, and
  `invalidate_local` drop a disk copy whose read fails and apply, and a peer's
  invalidation drops it too. A peer's write, a loader fill, a reload and a
  re-arm store nothing until a later read succeeds, except that in a
  `Mode::Invalidation` cache a peer's message drops the entry, and that an
  entry past its expiry or idle is removed. A peer's delete already past its
  retention is ignored and drops nothing
  ([Guarantees](guarantees.md#unreadable-records-under-the-fingerprint-index)).

An owner in a `Distributed` cache that cannot read such an entry under
`expire`, `touch` or `persist` asks the other owners for the record. With a
live record from one of them it forwards the re-armed record to the part's
owners and returns `true`; while its own record stays unreadable, its entry
stays as it is and it stores nothing. The node does not retain that forward to
resend it, and anti-entropy repairs an owner that misses it. The call returns
`false` when the owner that answers holds no live record, and
`CacheError::FetchUnavailable` when no owner answers. In the other modes it
returns `false`.

A read that finds a spilled record unreadable drops the entry: its bytes fail
their checksum, lie past the end of a region file cut short, or no longer
decode as the cache's value type, as after a value type change across a warm
reopen. A `get` drops it, and so do the reads a `fetch`, `fetch_many`,
`expire`, `touch` or `persist` makes of this node's copy, anti-entropy, state
transfer and a fetch answer. The node stops counting and advertising the key.
A conflict resolution whose resolver reads values drops it too, and the
incoming write meets no stored side; an entry that has expired or gone idle
keeps its version instead, as a readable one does. A read that fails with any
other I/O error keeps the entry, and the next read tries again.

What the node answers for a dropped key depends on the mode:

- `Distributed`: the key's part counts as cold until the node pulls it from a
  co-owner, so `fetch`, `fetch_many`, `expire`, `touch` and `persist` ask the
  other owners and the node declines a peer's miss. A part with no other owner
  serves again as [Guarantees](guarantees.md#reads-while-ownership-moves)
  describes.
- `Replicated`: a miss until anti-entropy supplies the key, since a read asks
  no other node.
- `Local` and `Invalidation`: a plain miss.

No tombstone is written, so a `Replicated` or `Distributed` peer that holds
the key supplies it again through anti-entropy, and a `Distributed` node also
through its pull of the part.

`get` and `get_many` have no error to return and read an entry they cannot
read as a miss. `get_or_load` on an owner of the key takes it as a miss as
well, so the loader runs. A `fetch` or `fetch_many` on a `Distributed` node
never answers from such an entry: it looks once more and then asks the key's
other owners, and returns `CacheError::FetchUnavailable` when none of them can
answer. `expire`, `touch` and `persist` on a `Distributed` cache do the same,
and re-arm the record an owner answers with. `Shard`'s three methods, and all
three on a cache that is not `Distributed`, return `false` for such an entry.
A peer's fetch of an entry kept after an I/O error is declined every time, and
one that finds the damage is declined, so the peer asks the next owner.
`sundog_spill_reads_total` counts a damaged or undecodable record as `corrupt`
and any other failed read as `io_error`, a conflict resolution's reads aside,
and the first drop in a cache logs a warning.

### Warm reopen

With `SpillConfig::warm_reopen(true)`, a clean `close` or `shutdown` writes
every resident entry to the tier and a snapshot of every live entry's key,
version, expiry and disk location beside the region files. The next open
against the same directory replays the snapshot instead of starting empty,
reading no values into RAM. A replayed bucket answers `fetch` only after a
live co-owner confirms it, after the warm-up finds no co-owner to ask, or
after the warm-up gives up on [missed pulls](guarantees.md), which serves it
unverified.

A `Mode::Invalidation` cache opens cold whatever `warm_reopen` says, with
fallback reason `mode`. It runs no anti-entropy, and an invalidation sent while
the node is down reaches nobody, so a replayed entry could be one a peer
removed or rewrote. `Mode::Local`, `Replicated` and `Distributed` caches
replay.

A replayed entry counts as last accessed at the reopen, so a cache with `tti`
gives each replayed entry a full idle window from the restart. An entry whose
key no longer decodes as the cache's key type, or encodes to different bytes,
is dropped at reopen and counted under
`sundog_spill_reopen_entries_total{stage="dropped_key_mismatch"}`.

A cache checkpoints once. A second `close` from another clone, or a `close`
after `shutdown`, waits for the first to finish and writes nothing, so it
cannot overwrite the snapshot of a cache that has reopened the directory
since. The checkpoint runs on its own task: a `close` dropped part-way, such
as one cut short by a timeout, leaves it running, and the next `close` waits
for it.

With `fingerprint_index` on, the snapshot holds the key's hash, the
fingerprint, the expiry and the disk location of each spilled entry, resident
entries the close wrote included, and no key or version. A reopen reads each
record twice: once to check them all, as for a snapshot with keys, where one bad
record opens the whole tier cold, and once to learn the key and version it
installs. An expired entry or one whose part the node does not own is dropped
without the second read. An entry that the second read cannot serve is skipped
and its part is not treated as warm: the part's other entries are replayed, and
a `Distributed` node, which holds every replayed part unverified, pulls this
one. A setting changed between the close and the open opens cold with reason
`stale_snapshot`. A release without the setting cannot read this snapshot and
opens cold.

A warm reopen advances the node's clock past the greatest version it
replays, so a write or delete made after the restart stamps after every
replayed entry and wins over it, even when the system clock restarted behind
those stamps. If a replayed stamp leads the system clock by more than
`max_clock_skew`, the node logs one warning, at the reopen, and the first
write after it does not repeat it.

That floor covers the entries the snapshot holds. A delete stamped ahead of
the restarted clock leaves a tombstone, which the snapshot does not hold, so
the floor does not include its stamp. A tombstone counts its retention from
its stamp, capped at the clock of the node that holds it, so a tombstone
stamped ahead of that clock counts from the clock's reading when it lands. A
peer that still keeps that tombstone refuses the node's lower-stamped write of
the same key until the clock passes it, and anti-entropy then deletes the value
the node wrote. A tombstone the node receives from a peer pulls its clock past
the tombstone's stamp when that stamp is within `max_clock_skew`, so only a
write made before it arrives, or against a stamp ahead by more than
`max_clock_skew`, meets it.

The snapshot holds no tombstones and no expired entries. A crash leaves no
snapshot, a successful warm reopen deletes the one it replayed, so a second
open with no clean close between is cold, and a node down longer than
`tombstone_ttl` opens cold regardless, since a peer may already have
collected a tombstone that would outvote a stale replayed entry. A snapshot
stamped more than `max_clock_skew` ahead of the clock at reopen also opens
cold, since the real downtime is unknown, with reason `clock_behind_snapshot`. A node
defers tombstone collection for its first `tombstone_ttl` after it opens, so a
delete from a peer that is past `tombstone_ttl` but not `tombstone_max_ttl` of
its stamp still removes an older replayed entry. The tombstone of an expired
entry gets no such deferral: one past `tombstone_ttl` of its expiry is ignored.
`sundog_spill_reopen_total{outcome, reason}` records which path each open
took.

## sim and fuzzing

Both exist for sundog's own test suites. `sim` replaces the network with
`turmoil` so the net layer runs inside a deterministic simulation. Never
enable it in a deployment.
