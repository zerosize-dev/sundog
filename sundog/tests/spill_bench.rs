//! SSD spill tier performance baseline: real single-node, loopback
//! [`Mode::Local`] caches, public API only. The benchmarks measure and print
//! rather than test the library's correctness.
//!
//! Every benchmark is gated on `SUNDOG_BENCH=1`, an `eprintln!` and early
//! return otherwise, so a plain `cargo test` run compiles them without the
//! wall-clock cost. The unit tests and the small smoke sweep in `read_sweep`
//! run ungated. This file's own binary is the sole claimant of the
//! process-global Prometheus recorder slot: [`metrics_handle`] installs it
//! once, lazily, the first time anything in this binary needs it, before that
//! caller opens its first cache; every later caller in the same run shares
//! the same handle.
//!
//! ```text
//! SUNDOG_BENCH=1 cargo test --release -p sundog --features spill,prometheus \
//!     --test spill_bench -- --test-threads=1 --nocapture
//! ```
//!
//! Each `BENCH` line is one `key=value`-per-metric record, `grep`able.
//!
//! The `read_sweep` module, Linux only, sweeps `read_concurrency` over the
//! directory `SUNDOG_SPILL_BENCH_DIR` names, with `SUNDOG_SPILL_BENCH_GIB`
//! (8 by default) GiB of values, and prints a markdown table.
//! `docs/src/sizing.md` says how to read it.
//!
//! ```text
//! SUNDOG_BENCH=1 SUNDOG_SPILL_BENCH_DIR=/mnt/nvme cargo test --release \
//!     -p sundog --features spill,prometheus --test spill_bench read_sweep \
//!     -- --test-threads=1 --nocapture
//! ```

#![cfg(all(feature = "spill", feature = "prometheus"))]

mod common;

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use sundog::{Cache, Cluster, Mode, PrometheusHandle, SpillConfig};

fn bench_enabled() -> bool {
    std::env::var("SUNDOG_BENCH").as_deref() == Ok("1")
}

/// Every value this file writes is padded to exactly this many bytes, so a
/// byte-counting weigher turns `max_capacity` into a RAM budget in bytes
/// rather than an entry count.
const VALUE_LEN: usize = 256;

/// A fixed-length, easily eyeballed value: `v0000000042-xxxx...`, padded
/// with `x` out to [`VALUE_LEN`] bytes regardless of `i`'s digit count.
fn bench_value(i: u32) -> String {
    let prefix = format!("v{i:010}-");
    let pad = VALUE_LEN.saturating_sub(prefix.len());
    let mut value = String::with_capacity(VALUE_LEN);
    value.push_str(&prefix);
    value.extend(std::iter::repeat_n('x', pad));
    value
}

/// The byte-counting weigher every benchmark cache installs: weight is the
/// value's encoded length, so `CacheBuilder::max_capacity` reads as a RAM
/// byte budget instead of an entry count. Ignores the key's own bytes,
/// which are negligible next to [`VALUE_LEN`].
#[allow(
    clippy::trivially_copy_pass_by_ref,
    clippy::ptr_arg,
    reason = "CacheBuilder::weigher requires Fn(&K, &V) -> u32; K = u32 and V = String are fixed \
              by the cache this weigher is installed on"
)]
fn byte_weigher(_key: &u32, value: &String) -> u32 {
    u32::try_from(value.len()).unwrap_or(u32::MAX)
}

/// Region size generous enough that every scenario using it never triggers
/// a region reclaim: [`spill_reclaim`] is the one benchmark that deliberately
/// undersizes this instead.
const GENEROUS_REGION_BYTES: u64 = 8 * 1024 * 1024;
/// Paired with [`GENEROUS_REGION_BYTES`]: 16 regions, comfortably more than
/// any scenario here spills.
const GENEROUS_CAPACITY_BYTES: u64 = 128 * 1024 * 1024;
/// [`SpillConfig::read_concurrency`] used wherever a benchmark does not
/// deliberately vary it.
const DEFAULT_READ_CONCURRENCY: usize = 16;

/// A directory under [`std::env::temp_dir`], unique to this process and this
/// call, never created ahead of time: `SpillTier::open` creates it. The
/// caller removes it once the benchmark is done with it.
fn fresh_temp_dir(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "sundog-spill-bench-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock is after the unix epoch")
            .as_nanos()
    ))
}

/// A single-node, loopback, `Static`-discovery cluster: every benchmark's
/// cache lives on this one node, so `Mode::Local` is all that is ever
/// needed.
async fn local_cluster(name: &str) -> Cluster {
    Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(common::fast_config())
        .build()
        .await
        .expect("single-node loopback cluster builds")
}

/// Opens a `Mode::Local` cache with a spill tier: `max_capacity` bytes
/// resident, everything past that demoted to `dir` instead of discarded.
async fn open_spilling_cache(
    cluster: &Cluster,
    cache_name: &str,
    max_capacity: u64,
    dir: &Path,
    region_bytes: u64,
    capacity_bytes: u64,
    read_concurrency: usize,
) -> Cache<u32, String> {
    // A cache binds its per-cache metric handles when it opens, so the
    // recorder has to exist first; otherwise those handles stay on the
    // no-op recorder and the scrapes below read zero.
    let _ = metrics_handle();
    let cfg = SpillConfig::new(dir, capacity_bytes)
        .region_bytes(region_bytes)
        .read_concurrency(read_concurrency);
    cluster
        .cache::<u32, String>(cache_name)
        .mode(Mode::Local)
        .max_capacity(max_capacity)
        .weigher(byte_weigher)
        .spill(cfg)
        .open()
        .await
        .expect("spilling cache opens")
}

/// [`open_spilling_cache`]'s counterpart with no spill tier at all: past
/// `max_capacity`, eviction discards the coldest entries outright, the
/// baseline every spill scenario is measured against.
async fn open_plain_cache(
    cluster: &Cluster,
    cache_name: &str,
    max_capacity: u64,
) -> Cache<u32, String> {
    cluster
        .cache::<u32, String>(cache_name)
        .mode(Mode::Local)
        .max_capacity(max_capacity)
        .weigher(byte_weigher)
        .open()
        .await
        .expect("plain cache opens")
}

/// Writes `[0, entries)` through `insert_many`, `chunk` keys at a time: the
/// bulk-loader shape every benchmark here writes through.
async fn insert_chunks(cache: &Cache<u32, String>, entries: u32, chunk: u32) {
    let mut start = 0u32;
    while start < entries {
        let end = (start + chunk).min(entries);
        cache
            .insert_many((start..end).map(|i| (i, bench_value(i))))
            .await
            .expect("insert_many succeeds");
        start = end;
    }
}

/// This binary's one claim on the process-global Prometheus recorder slot,
/// installed lazily on first use and shared by every benchmark that runs
/// after it. `None` if this process somehow lost the race for the slot
/// (never expected for a single-purpose test binary, but tolerated the way
/// `tests/prometheus_exporter/` tolerates it): every metric read below
/// then reads back as zero instead of panicking.
static METRICS_HANDLE: OnceLock<Option<PrometheusHandle>> = OnceLock::new();

fn metrics_handle() -> Option<&'static PrometheusHandle> {
    METRICS_HANDLE
        .get_or_init(|| sundog::prometheus_handle().ok())
        .as_ref()
}

/// Finds `metric{label1="value1",...} <number>` in Prometheus
/// text-exposition `body`, tolerant of label ordering and
/// integer-vs-float rendering. Mirrors the `tests/prometheus_exporter/` suite's own
/// `scraped_metric_value`, kept local since integration test binaries don't
/// share code beyond `mod common`.
fn scraped_metric(body: &str, metric: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let wanted: Vec<String> = labels
        .iter()
        .map(|&(k, v)| format!("{k}=\"{v}\""))
        .collect();
    body.lines().find_map(|line| {
        let rest = line.strip_prefix(metric)?;
        let rest = rest.strip_prefix('{')?;
        let (line_labels, value) = rest.split_once('}')?;
        let line_labels: Vec<&str> = line_labels.split(',').collect();
        if !wanted.iter().all(|w| line_labels.contains(&w.as_str())) {
            return None;
        }
        value.trim().parse::<f64>().ok()
    })
}

/// Every `sundog_spill_*` counter and gauge this file reads holds an
/// exact-integer count, so reading it back through `f64` and
/// rounding to `u64` sidesteps `clippy::float_cmp` entirely: every
/// comparison and settle-poll below compares `u64`s, never `f64`s.
fn metric_count(name: &str, labels: &[(&str, &str)]) -> u64 {
    let value = metrics_handle().and_then(|h| scraped_metric(&h.render(), name, labels));
    #[allow(
        clippy::cast_sign_loss,
        clippy::cast_possible_truncation,
        reason = "every metric read here is a nonnegative counter or gauge"
    )]
    let count = value.unwrap_or(0.0).round() as u64;
    count
}

/// Polls `sundog_spill_writes_total{cache}` until it stops changing across
/// `STABLE_ROUNDS` consecutive checks, or `timeout` elapses either way:
/// the flusher thread has caught up with everything `try_spill` queued.
/// Returns the wall time from call to settle, the "flusher drain" figure
/// each write-path benchmark reports.
async fn wait_for_flusher_drain(cache_name: &str, timeout: Duration) -> Duration {
    const STABLE_ROUNDS: u32 = 5;
    const POLL_INTERVAL: Duration = Duration::from_millis(50);

    let start = Instant::now();
    let mut last: Option<u64> = None;
    let mut stable_for = 0u32;
    loop {
        let current = metric_count("sundog_spill_writes_total", &[("cache", cache_name)]);
        if last == Some(current) {
            stable_for += 1;
            if stable_for >= STABLE_ROUNDS {
                return start.elapsed();
            }
        } else {
            stable_for = 0;
        }
        last = Some(current);
        if start.elapsed() >= timeout {
            return start.elapsed();
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// A `u64` count read back as `f64`, for a rate or ratio computation. Every
/// value this is used on, byte counts and metric readings, fits exactly in
/// `f64`'s 52-bit mantissa at this benchmark's scale.
#[allow(clippy::cast_precision_loss)]
fn count_f64(n: u64) -> f64 {
    n as f64
}

/// The `p`th percentile (0-100) of an ascending-sorted `durations`, nearest-
/// rank, reported in microseconds. `0.0` for an empty slice.
fn percentile_micros(sorted: &[Duration], p: f64) -> f64 {
    let Some(last_idx) = sorted.len().checked_sub(1) else {
        return 0.0;
    };
    #[allow(clippy::cast_precision_loss)]
    let rank = (p / 100.0) * last_idx as f64;
    #[allow(
        clippy::cast_sign_loss,
        clippy::cast_possible_truncation,
        reason = "rank is always within [0, last_idx], both nonnegative"
    )]
    let idx = (rank.round() as usize).min(last_idx);
    sorted[idx].as_secs_f64() * 1_000_000.0
}

/// A simple xorshift64* step: cheap, seeded, and reproducible run to run.
/// Not cryptographic; a benchmark's read pattern only needs to look skewed,
/// not be unpredictable.
fn xorshift64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// `2^53`, exact in `f64`: the standard "top 53 bits over `2^53`" recipe for
/// turning a `u64` into a uniform double in `[0, 1)`.
const TWO_POW_53: f64 = 9_007_199_254_740_992.0;

/// A key in `[0, n)`, biased toward the low end: draws a uniform fraction
/// from `state` and squares it before scaling by `n`, so low keys land far
/// more often than high ones. A cheap zipfian-*ish* stand-in, not an
/// attempt at a real zipfian distribution.
fn skewed_key(state: &mut u64, n: u32) -> u32 {
    let raw = xorshift64(state);
    #[allow(clippy::cast_precision_loss)]
    let uniform = (raw >> 11) as f64 / TWO_POW_53;
    let biased = uniform * uniform;
    #[allow(
        clippy::cast_sign_loss,
        clippy::cast_possible_truncation,
        reason = "biased is in [0, 1) and n is a small positive count"
    )]
    let idx = (biased * f64::from(n)) as u32;
    idx.min(n - 1)
}

/// Runs `reads` skewed lookups (see [`skewed_key`]) against `cache`, timing
/// every call, and returns `(hit_ratio, reads_per_sec, p99_micros)`.
async fn skewed_read_bench(
    cache: &Cache<u32, String>,
    n: u32,
    reads: u32,
    seed: u64,
) -> (f64, f64, f64) {
    let mut state = seed;
    let mut durations = Vec::with_capacity(reads as usize);
    let mut hits = 0u32;
    let started = Instant::now();
    for _ in 0..reads {
        let key = skewed_key(&mut state, n);
        let t0 = Instant::now();
        let got = cache.get(&key).await;
        durations.push(t0.elapsed());
        if got.is_some() {
            hits += 1;
        }
    }
    let elapsed = started.elapsed();
    durations.sort_unstable();
    let hit_ratio = f64::from(hits) / f64::from(reads);
    let reads_per_sec = f64::from(reads) / elapsed.as_secs_f64();
    let p99 = percentile_micros(&durations, 99.0);
    (hit_ratio, reads_per_sec, p99)
}

/// Bulk-write cost with the tier on versus off: 200k `insert_many`d entries
/// against a cache whose 25%-of-total-bytes RAM budget forces most of them
/// onto disk, next to the same insert against an identically-weighed cache
/// with no spill tier at all. Reports the write path's own overhead (per-
/// insert micros, spill versus no spill) plus the flusher's own throughput
/// once the insert loop returns and the queue drains.
#[allow(
    clippy::too_many_lines,
    reason = "one self-contained scenario: two cache setups, one insert loop each, one report"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spill_write_path() {
    const ENTRIES: u32 = 200_000;
    const CHUNK: u32 = 10_000;
    const RAM_NUMERATOR: u64 = 1;
    const RAM_DENOMINATOR: u64 = 4; // 25%

    if !bench_enabled() {
        eprintln!("skipping: SUNDOG_BENCH=1 not set");
        return;
    }

    let total_bytes = u64::from(ENTRIES) * VALUE_LEN as u64;
    let max_capacity = total_bytes * RAM_NUMERATOR / RAM_DENOMINATOR;

    let cluster = local_cluster("bench-spill-write-path").await;
    let dir = fresh_temp_dir("write-path");

    let spill_cache = open_spilling_cache(
        &cluster,
        "write-spill",
        max_capacity,
        &dir,
        GENEROUS_REGION_BYTES,
        GENEROUS_CAPACITY_BYTES,
        DEFAULT_READ_CONCURRENCY,
    )
    .await;

    let started = Instant::now();
    insert_chunks(&spill_cache, ENTRIES, CHUNK).await;
    let insert_elapsed = started.elapsed();
    let per_insert_micros_spill = insert_elapsed.as_secs_f64() * 1_000_000.0 / f64::from(ENTRIES);

    let drain_elapsed = wait_for_flusher_drain("write-spill", Duration::from_secs(120)).await;

    let spilled_entries = metric_count("sundog_spill_entries", &[("cache", "write-spill")]);
    let bytes_written = metric_count("sundog_spill_bytes_used", &[("cache", "write-spill")]);
    let dropped_queue_full = metric_count(
        "sundog_spill_dropped_total",
        &[("cache", "write-spill"), ("reason", "queue_full")],
    );
    let io_errors = metric_count(
        "sundog_spill_reads_total",
        &[("cache", "write-spill"), ("outcome", "io_error")],
    );
    let drain_secs = drain_elapsed.as_secs_f64().max(0.001);
    let mb_per_sec = count_f64(bytes_written) / 1_000_000.0 / drain_secs;

    let plain_cache = open_plain_cache(&cluster, "write-nospill", max_capacity).await;
    let started = Instant::now();
    insert_chunks(&plain_cache, ENTRIES, CHUNK).await;
    let plain_elapsed = started.elapsed();
    let per_insert_micros_nospill = plain_elapsed.as_secs_f64() * 1_000_000.0 / f64::from(ENTRIES);

    println!(
        "BENCH spill_write_path entries={ENTRIES} max_capacity_bytes={max_capacity} \
         insert_secs_spill={:.3} per_insert_micros_spill={per_insert_micros_spill:.2} \
         insert_secs_nospill={:.3} per_insert_micros_nospill={per_insert_micros_nospill:.2} \
         drain_secs={:.3} spilled_entries={spilled_entries} bytes_written={bytes_written} \
         mb_per_sec={mb_per_sec:.2} dropped_queue_full={dropped_queue_full}",
        insert_elapsed.as_secs_f64(),
        plain_elapsed.as_secs_f64(),
        drain_elapsed.as_secs_f64(),
    );

    assert!(
        spilled_entries > 0,
        "a 25%-of-total RAM budget must force some spilling"
    );
    assert_eq!(io_errors, 0, "a pure write workload never reads off disk");

    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// RAM hit versus tier hit, side by side: once a 200k-entry, 25%-RAM spill
/// population settles, one `get` per key for 20k distinct spilled keys
/// (each promotes) and 20k distinct resident keys, timed individually.
/// Also times `get_sync` on spilled keys, a miss by contract since the
/// synchronous path never touches disk.
#[allow(
    clippy::too_many_lines,
    reason = "one self-contained scenario: fill, three read passes, one report"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spill_read_latency() {
    const ENTRIES: u32 = 200_000;
    const CHUNK: u32 = 10_000;
    const SAMPLE: u32 = 20_000;
    const SYNC_MISS_SAMPLE: u32 = 5_000;

    if !bench_enabled() {
        eprintln!("skipping: SUNDOG_BENCH=1 not set");
        return;
    }

    let total_bytes = u64::from(ENTRIES) * VALUE_LEN as u64;
    let max_capacity = total_bytes / 4; // 25%

    let cluster = local_cluster("bench-spill-read-latency").await;
    let dir = fresh_temp_dir("read-latency");
    let cache = open_spilling_cache(
        &cluster,
        "read-latency",
        max_capacity,
        &dir,
        GENEROUS_REGION_BYTES,
        GENEROUS_CAPACITY_BYTES,
        DEFAULT_READ_CONCURRENCY,
    )
    .await;

    insert_chunks(&cache, ENTRIES, CHUNK).await;
    wait_for_flusher_drain("read-latency", Duration::from_secs(120)).await;

    // `get_sync` never disk-reads, so it tells resident from not-resident
    // with zero I/O; `contains_key_sync` then tells a currently-spilled key
    // (still live, only not in RAM) from one queue_full/too_large dropped
    // outright during eviction, which `get_sync` alone cannot distinguish.
    let mut resident_keys = Vec::with_capacity(SAMPLE as usize);
    let mut spilled_keys = Vec::with_capacity((SAMPLE + SYNC_MISS_SAMPLE) as usize);
    for k in 0..ENTRIES {
        if resident_keys.len() >= SAMPLE as usize
            && spilled_keys.len() >= (SAMPLE + SYNC_MISS_SAMPLE) as usize
        {
            break;
        }
        if cache.get_sync(&k).is_some() {
            if resident_keys.len() < SAMPLE as usize {
                resident_keys.push(k);
            }
        } else if cache.contains_key_sync(&k)
            && spilled_keys.len() < (SAMPLE + SYNC_MISS_SAMPLE) as usize
        {
            spilled_keys.push(k);
        }
    }
    assert!(
        resident_keys.len() == SAMPLE as usize,
        "the 25% RAM budget must leave at least {SAMPLE} resident keys"
    );
    assert!(
        spilled_keys.len() == (SAMPLE + SYNC_MISS_SAMPLE) as usize,
        "the 75% overflow must spill at least {} keys",
        SAMPLE + SYNC_MISS_SAMPLE
    );

    // get_sync on a currently-spilled key: a miss by contract, timed before
    // any of these particular keys are touched through `get`.
    let mut sync_miss_durations = Vec::with_capacity(SYNC_MISS_SAMPLE as usize);
    for &k in &spilled_keys[SAMPLE as usize..] {
        let t0 = Instant::now();
        let got = cache.get_sync(&k);
        sync_miss_durations.push(t0.elapsed());
        assert!(got.is_none(), "get_sync never reads a spilled key's bytes");
    }
    let sync_miss_avg_nanos = sync_miss_durations
        .iter()
        .map(Duration::as_secs_f64)
        .sum::<f64>()
        * 1_000_000_000.0
        / f64::from(SYNC_MISS_SAMPLE);

    // `get` on a spilled key: a tier hit, and it promotes the entry.
    let mut spill_durations = Vec::with_capacity(SAMPLE as usize);
    let spill_started = Instant::now();
    for &k in &spilled_keys[..SAMPLE as usize] {
        let t0 = Instant::now();
        let got = cache.get(&k).await;
        spill_durations.push(t0.elapsed());
        assert!(
            got.is_some(),
            "a currently-spilled key is a tier hit through get"
        );
    }
    let spill_elapsed = spill_started.elapsed();
    spill_durations.sort_unstable();

    // `get` on a resident key: a plain RAM hit.
    let mut resident_durations = Vec::with_capacity(SAMPLE as usize);
    let resident_started = Instant::now();
    for &k in &resident_keys {
        let t0 = Instant::now();
        let got = cache.get(&k).await;
        resident_durations.push(t0.elapsed());
        assert!(got.is_some(), "a resident key is a RAM hit through get");
    }
    let resident_elapsed = resident_started.elapsed();
    resident_durations.sort_unstable();

    let spill_p50 = percentile_micros(&spill_durations, 50.0);
    let spill_p99 = percentile_micros(&spill_durations, 99.0);
    let spill_max = spill_durations
        .last()
        .map_or(0.0, |d| d.as_secs_f64() * 1_000_000.0);
    let spill_reads_per_sec = f64::from(SAMPLE) / spill_elapsed.as_secs_f64();

    let resident_p50 = percentile_micros(&resident_durations, 50.0);
    let resident_p99 = percentile_micros(&resident_durations, 99.0);
    let resident_max = resident_durations
        .last()
        .map_or(0.0, |d| d.as_secs_f64() * 1_000_000.0);
    let resident_reads_per_sec = f64::from(SAMPLE) / resident_elapsed.as_secs_f64();

    println!(
        "BENCH spill_read_latency entries={ENTRIES} sample={SAMPLE} \
         tier_p50_micros={spill_p50:.2} tier_p99_micros={spill_p99:.2} tier_max_micros={spill_max:.2} \
         tier_reads_per_sec={spill_reads_per_sec:.0} \
         ram_p50_micros={resident_p50:.2} ram_p99_micros={resident_p99:.2} ram_max_micros={resident_max:.2} \
         ram_reads_per_sec={resident_reads_per_sec:.0} \
         get_sync_miss_avg_nanos={sync_miss_avg_nanos:.0}"
    );

    assert_eq!(
        metric_count(
            "sundog_spill_reads_total",
            &[("cache", "read-latency"), ("outcome", "io_error")]
        ),
        0,
        "no disk read should fail on a freshly written tier"
    );

    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tier undersized on purpose: 4 regions of 4 MiB while the workload
/// spills tens of megabytes, forcing repeated region reclaim. Reports how
/// many reclaims happened, how many entries the live count lost to them,
/// and the latency of a `get` on a key known to have been reclaimed, a
/// miss with no disk touched at all since the key sits outside `live`.
#[allow(
    clippy::too_many_lines,
    reason = "one self-contained scenario: fill, settle, one reclaimed-key read pass, one report"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spill_reclaim() {
    const ENTRIES: u32 = 200_000;
    const CHUNK: u32 = 10_000;
    const REGION_BYTES: u64 = 4 * 1024 * 1024;
    const REGIONS: u64 = 4;
    const CAPACITY_BYTES: u64 = REGION_BYTES * REGIONS;
    // A tiny RAM budget: almost every insert evicts something to disk,
    // so the tier's total spilled volume comfortably exceeds its capacity.
    const MAX_CAPACITY: u64 = 4096;
    const RECLAIMED_SAMPLE: u32 = 1_000;

    if !bench_enabled() {
        eprintln!("skipping: SUNDOG_BENCH=1 not set");
        return;
    }

    let cluster = local_cluster("bench-spill-reclaim").await;
    let dir = fresh_temp_dir("reclaim");
    let cache = open_spilling_cache(
        &cluster,
        "reclaim",
        MAX_CAPACITY,
        &dir,
        REGION_BYTES,
        CAPACITY_BYTES,
        DEFAULT_READ_CONCURRENCY,
    )
    .await;

    insert_chunks(&cache, ENTRIES, CHUNK).await;
    wait_for_flusher_drain("reclaim", Duration::from_secs(120)).await;

    let region_reclaims = metric_count(
        "sundog_spill_region_reclaims_total",
        &[("cache", "reclaim")],
    );
    let dropped_queue_full = metric_count(
        "sundog_spill_dropped_total",
        &[("cache", "reclaim"), ("reason", "queue_full")],
    );
    let live_entries = cache.entry_count().await;
    let entries_lost = u64::from(ENTRIES).saturating_sub(live_entries);

    assert!(
        region_reclaims > 0,
        "spilling far more than {CAPACITY_BYTES} bytes into a {REGIONS}-region tier must reclaim \
         at least one region"
    );

    // The earliest-written keys are the ones the FIFO ring reclaims first;
    // by the time all 200k entries have settled, they are gone entirely,
    // not merely spilled, so `get` misses without ever touching disk.
    let mut reclaimed_durations = Vec::with_capacity(RECLAIMED_SAMPLE as usize);
    for k in 0..RECLAIMED_SAMPLE {
        let t0 = Instant::now();
        let got = cache.get(&k).await;
        reclaimed_durations.push(t0.elapsed());
        assert!(
            got.is_none(),
            "an early key must have been reclaimed off the FIFO ring by now"
        );
    }
    reclaimed_durations.sort_unstable();
    let reclaimed_avg_nanos = reclaimed_durations
        .iter()
        .map(Duration::as_secs_f64)
        .sum::<f64>()
        * 1_000_000_000.0
        / f64::from(RECLAIMED_SAMPLE);
    let reclaimed_p99_nanos = percentile_micros(&reclaimed_durations, 99.0) * 1_000.0;

    println!(
        "BENCH spill_reclaim entries={ENTRIES} capacity_bytes={CAPACITY_BYTES} \
         region_bytes={REGION_BYTES} regions={REGIONS} region_reclaims={region_reclaims} \
         live_entries={live_entries} entries_lost_to_reclaim={entries_lost} \
         dropped_queue_full={dropped_queue_full} \
         reclaimed_get_avg_nanos={reclaimed_avg_nanos:.0} \
         reclaimed_get_p99_nanos={reclaimed_p99_nanos:.0}"
    );

    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The case for spilling instead of discarding: a 100k-entry working set
/// against a 40%-of-total RAM budget, read 500k times with a skew biased
/// toward low keys (see [`skewed_key`]): the same keys eviction-without-
/// spill drops earliest, since they are also the first written. With a
/// spill tier every one of those reads is still reachable from disk; with
/// plain eviction they are gone for good.
#[allow(
    clippy::too_many_lines,
    reason = "one self-contained scenario: two cache setups, one skewed read pass each, one report"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spill_vs_eviction_hit_ratio() {
    const ENTRIES: u32 = 100_000;
    const CHUNK: u32 = 10_000;
    const READS: u32 = 500_000;
    const RAM_FRACTION_PERCENT: u64 = 40;
    const SEED: u64 = 0x5EED_5EED;

    if !bench_enabled() {
        eprintln!("skipping: SUNDOG_BENCH=1 not set");
        return;
    }

    let total_bytes = u64::from(ENTRIES) * VALUE_LEN as u64;
    let max_capacity = total_bytes * RAM_FRACTION_PERCENT / 100;

    let cluster_spill = local_cluster("bench-hit-ratio-spill").await;
    let dir = fresh_temp_dir("hit-ratio");
    let cache_spill = open_spilling_cache(
        &cluster_spill,
        "hit-ratio-spill",
        max_capacity,
        &dir,
        GENEROUS_REGION_BYTES,
        GENEROUS_CAPACITY_BYTES,
        DEFAULT_READ_CONCURRENCY,
    )
    .await;
    insert_chunks(&cache_spill, ENTRIES, CHUNK).await;
    wait_for_flusher_drain("hit-ratio-spill", Duration::from_secs(120)).await;

    let (hit_ratio_spill, reads_per_sec_spill, p99_spill) =
        skewed_read_bench(&cache_spill, ENTRIES, READS, SEED).await;

    cluster_spill.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);

    let cluster_plain = local_cluster("bench-hit-ratio-nospill").await;
    let cache_plain = open_plain_cache(&cluster_plain, "hit-ratio-nospill", max_capacity).await;
    insert_chunks(&cache_plain, ENTRIES, CHUNK).await;

    let (hit_ratio_nospill, reads_per_sec_nospill, p99_nospill) =
        skewed_read_bench(&cache_plain, ENTRIES, READS, SEED).await;

    cluster_plain.shutdown().await;

    println!(
        "BENCH spill_vs_eviction_hit_ratio entries={ENTRIES} reads={READS} \
         max_capacity_bytes={max_capacity} \
         hit_ratio_spill={hit_ratio_spill:.4} reads_per_sec_spill={reads_per_sec_spill:.0} \
         p99_micros_spill={p99_spill:.2} \
         hit_ratio_nospill={hit_ratio_nospill:.4} reads_per_sec_nospill={reads_per_sec_nospill:.0} \
         p99_micros_nospill={p99_nospill:.2}"
    );

    assert!(
        hit_ratio_spill > hit_ratio_nospill,
        "a spill tier sized to hold the whole overflow must retain more of the working set than \
         plain eviction: spill={hit_ratio_spill:.4} nospill={hit_ratio_nospill:.4}"
    );
}

/// How `read_concurrency` moves spilled-read throughput on a real device.
///
/// One cache per permit count holds its own share of the data with a
/// `max_capacity` of one byte, so every value outweighs the whole cap, no
/// read promotes, and each `get` is one permit, one blocking read and one
/// decode. The region files leave the page cache before every timed round.
#[cfg(all(test, target_os = "linux"))]
mod read_sweep {
    use std::fmt::Write as _;
    use std::ops::Range;
    use std::os::fd::AsRawFd as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    const SWEEP_PERMITS: [usize; 6] = [1, 4, 16, 64, 256, 512];
    const SWEEP_VALUE_LEN: usize = 4096;
    /// The offered load: concurrent `get`s, the same for every row.
    const SWEEP_READERS: usize = 512;
    /// A round reads one part in this many of a row's keys.
    const SAMPLE_DIVISOR: u32 = 8;
    /// Keys per `insert_many`: 4 MiB, far under the 64 MiB flush queue.
    const SWEEP_CHUNK: u32 = 1_000;
    const SWEEP_REGION_BYTES: u64 = 64 << 20;
    const DEFAULT_GIB: u64 = 8;
    /// Read time each row accumulates before it stops.
    const MIN_SECS: u64 = 5;
    /// The floor [`reached_device`] holds a row to. A record is a 48-byte
    /// header, the key and a 4,098-byte value, so an uncached read costs about
    /// two 4 KiB pages; one and a half allows sampled neighbours to share a
    /// boundary page.
    const MIN_DEVICE_BYTES_PER_READ: u64 = 6_144;

    /// The size and stop rule of one sweep, the same for every row.
    #[derive(Debug, Clone, Copy)]
    struct SweepPlan {
        entries_per_row: u32,
        reads_per_round: u32,
        capacity_bytes: u64,
        /// Timed rounds repeat until this much read time has passed ...
        min_secs: u64,
        /// ... and at least this many rounds have run.
        min_rounds: u32,
    }

    impl SweepPlan {
        /// Splits `total_bytes` of values evenly over `rows` caches, each with
        /// room for its whole share, so no region is reclaimed.
        fn new(total_bytes: u64, rows: usize) -> Self {
            let value_len = SWEEP_VALUE_LEN as u64;
            let entries = total_bytes / rows as u64 / value_len;
            let entries_per_row = u32::try_from(entries).unwrap_or(u32::MAX);
            let row_bytes = u64::from(entries_per_row) * value_len;
            Self {
                entries_per_row,
                reads_per_round: entries_per_row / SAMPLE_DIVISOR,
                capacity_bytes: row_bytes + row_bytes / 4 + 4 * SWEEP_REGION_BYTES,
                min_secs: MIN_SECS,
                min_rounds: 1,
            }
        }

        /// The part of the shuffled keys round `round` reads: consecutive
        /// rounds take disjoint chunks, and past the last chunk they wrap.
        fn round_keys(&self, round: u32) -> Range<usize> {
            let chunk = self.reads_per_round as usize;
            let chunks = self.entries_per_row / self.reads_per_round;
            let start = (round % chunks) as usize * chunk;
            start..start + chunk
        }

        /// Whether a row that has run `rounds` timed rounds over `secs` of
        /// read time is finished.
        fn is_done(&self, rounds: u32, secs: f64) -> bool {
            rounds >= self.min_rounds && secs >= count_f64(self.min_secs)
        }
    }

    /// One measured permit count. `reads`, `secs`, the percentiles and
    /// `device_bytes` cover the timed rounds only.
    #[derive(Debug, Clone, Copy)]
    struct Row {
        permits: usize,
        reads: u64,
        secs: f64,
        p50_micros: f64,
        p99_micros: f64,
        device_bytes: Option<u64>,
        /// Region files the page-cache drops before the timed rounds advised,
        /// summed over the rounds.
        advised: usize,
    }

    /// What [`run_sweep`] returns.
    struct Sweep {
        /// Region files advised per row before the first measurement.
        settled: Vec<usize>,
        rows: Vec<Row>,
    }

    /// The data set size `SUNDOG_SPILL_BENCH_GIB` asks for.
    fn data_bytes(var: Option<&str>) -> Result<u64, String> {
        let Some(text) = var else {
            return Ok(DEFAULT_GIB << 30);
        };
        text.parse::<u64>()
            .ok()
            .filter(|&gib| gib >= 1)
            .and_then(|gib| gib.checked_mul(1 << 30))
            .ok_or_else(|| {
                format!("SUNDOG_SPILL_BENCH_GIB must be a whole number of GiB, got {text:?}")
            })
    }

    /// The read order: a seeded Fisher-Yates permutation of `0..n`.
    fn shuffled_keys(n: u32, seed: u64) -> Vec<u32> {
        let mut keys: Vec<u32> = (0..n).collect();
        let mut state = seed | 1;
        for i in (1..keys.len()).rev() {
            let j = xorshift64(&mut state) % (i as u64 + 1);
            keys.swap(i, usize::try_from(j).expect("j is at most i"));
        }
        keys
    }

    /// The value of key `i`: pseudo-random text over a 64-character alphabet,
    /// the same on every call.
    fn sweep_value(i: u32) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut state = u64::from(i).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..SWEEP_VALUE_LEN)
            .map(|_| {
                let index = xorshift64(&mut state) >> 58;
                char::from(ALPHABET[usize::try_from(index).expect("six bits")])
            })
            .collect()
    }

    /// The bytes this process has caused to be read from storage, from the
    /// text of `/proc/self/io`.
    fn device_read_bytes(proc_io: &str) -> Option<u64> {
        proc_io
            .lines()
            .find_map(|line| line.strip_prefix("read_bytes:"))?
            .trim()
            .parse()
            .ok()
    }

    fn proc_read_bytes() -> Option<u64> {
        device_read_bytes(&std::fs::read_to_string("/proc/self/io").ok()?)
    }

    /// Whether `reads` reads pulled enough from storage to have missed the
    /// page cache.
    fn reached_device(device_bytes: Option<u64>, reads: u64) -> bool {
        device_bytes.is_some_and(|bytes| bytes >= reads * MIN_DEVICE_BYTES_PER_READ)
    }

    /// Panics on the first row whose reads average too little from storage for
    /// [`reached_device`].
    fn assert_reached_device(rows: &[Row]) {
        for row in rows {
            assert!(
                reached_device(row.device_bytes, row.reads),
                "read_concurrency {}: {:?} bytes from storage for {} reads. Reads were served \
                 from memory, or the kernel reports no I/O accounting, so the table is not a \
                 device measurement",
                row.permits,
                row.device_bytes,
                row.reads,
            );
        }
    }

    /// `(fstype, source)` of the `/proc/mounts` entry that holds `dir`: the
    /// longest mount point that is a path prefix of it, the later line on a
    /// tie.
    fn mount_of(mounts: &str, dir: &Path) -> Option<(String, String)> {
        mounts
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                let source = fields.next()?;
                let point = Path::new(fields.next()?);
                let fstype = fields.next()?;
                dir.starts_with(point)
                    .then(|| (point.components().count(), fstype, source))
            })
            .max_by_key(|&(depth, ..)| depth)
            .map(|(_, fstype, source)| (fstype.to_owned(), source.to_owned()))
    }

    /// Entries the tier of `cache` has dropped, over every reason, in the
    /// Prometheus text `body`.
    fn dropped_total(body: &str, cache: &str) -> u64 {
        let dropped: f64 = body
            .lines()
            .filter_map(|line| {
                scraped_metric(line, "sundog_spill_dropped_total", &[("cache", cache)])
            })
            .sum();
        #[allow(
            clippy::cast_sign_loss,
            clippy::cast_possible_truncation,
            reason = "a sum of nonnegative counters"
        )]
        let dropped = dropped.round() as u64;
        dropped
    }

    fn reads_per_sec(row: &Row) -> f64 {
        count_f64(row.reads) / row.secs
    }

    /// The markdown table, each row's throughput also given against the
    /// 16-permit row's.
    fn sweep_table(rows: &[Row]) -> String {
        let base = rows.iter().find(|row| row.permits == 16).map(reads_per_sec);
        let mut table = String::from(
            "| read_concurrency | reads | reads/s | p50 us | p99 us | device KiB/read | vs 16 |\n\
             |---:|---:|---:|---:|---:|---:|---:|\n",
        );
        for row in rows {
            let kib = row.device_bytes.map_or_else(
                || "-".to_owned(),
                |bytes| format!("{:.1}", count_f64(bytes) / count_f64(row.reads) / 1024.0),
            );
            let ratio = base.map_or_else(
                || "-".to_owned(),
                |base| format!("{:.2}", reads_per_sec(row) / base),
            );
            writeln!(
                table,
                "| {} | {} | {:.0} | {:.0} | {:.0} | {kib} | {ratio} |",
                row.permits,
                row.reads,
                reads_per_sec(row),
                row.p50_micros,
                row.p99_micros,
            )
            .expect("writing to a String");
        }
        table
    }

    /// Syncs every region file in `cache_dir` and asks the kernel to drop its
    /// pages, returning how many files it advised. The sync comes first
    /// because the advice leaves dirty pages in place.
    fn drop_page_cache(cache_dir: &Path) -> std::io::Result<usize> {
        let mut advised = 0;
        for entry in std::fs::read_dir(cache_dir)? {
            let path = entry?.path();
            if path.extension().is_none_or(|ext| ext != "reg") {
                continue;
            }
            let file = std::fs::File::open(&path)?;
            file.sync_all()?;
            // SAFETY: `file` owns the descriptor and stays open across the
            // call, which takes no pointers.
            let rc =
                unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
            if rc != 0 {
                return Err(std::io::Error::from_raw_os_error(rc));
            }
            advised += 1;
        }
        Ok(advised)
    }

    /// [`drop_page_cache`] over every row's directory, so no row is measured
    /// while the kernel writes another row's fill back. Returns the files
    /// advised in each.
    fn drop_every_row(cache_dirs: &[PathBuf]) -> std::io::Result<Vec<usize>> {
        cache_dirs.iter().map(|dir| drop_page_cache(dir)).collect()
    }

    /// Opens the cache `name` and writes its share of the data, returning once
    /// every entry is on disk. Panics on the first dropped entry.
    async fn fill_row(
        cluster: &Cluster,
        root: &Path,
        name: &str,
        permits: usize,
        plan: &SweepPlan,
    ) -> Cache<u32, String> {
        let cache = open_spilling_cache(
            cluster,
            name,
            1,
            root,
            SWEEP_REGION_BYTES,
            plan.capacity_bytes,
            permits,
        )
        .await;
        let assert_none_dropped = || {
            let body = metrics_handle().expect("recorder installed").render();
            let dropped = dropped_total(&body, name);
            assert_eq!(
                dropped, 0,
                "{name}: the tier dropped entries during the fill"
            );
        };

        let mut start = 0;
        while start < plan.entries_per_row {
            let end = plan.entries_per_row.min(start.saturating_add(SWEEP_CHUNK));
            cache
                .insert_many((start..end).map(|i| (i, sweep_value(i))))
                .await
                .expect("insert_many succeeds");
            assert_none_dropped();
            start = end;
        }

        let deadline = Instant::now() + Duration::from_secs(600);
        loop {
            assert_none_dropped();
            let on_disk = metric_count("sundog_spill_entries", &[("cache", name)]);
            if on_disk == u64::from(plan.entries_per_row) {
                return cache;
            }
            assert!(
                Instant::now() < deadline,
                "{name}: {on_disk} of {} entries on disk at the deadline",
                plan.entries_per_row
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Reads `keys` with [`SWEEP_READERS`] tasks and returns each `get`'s time.
    async fn read_round(cache: &Cache<u32, String>, keys: &[u32]) -> Vec<Duration> {
        let keys: Arc<[u32]> = keys.into();
        let next = Arc::new(AtomicUsize::new(0));
        let readers: Vec<_> = (0..SWEEP_READERS)
            .map(|_| {
                let (cache, keys, next) = (cache.clone(), Arc::clone(&keys), Arc::clone(&next));
                tokio::spawn(async move {
                    let mut durations = Vec::new();
                    while let Some(key) = keys.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let started = Instant::now();
                        let got = cache.get(key).await;
                        durations.push(started.elapsed());
                        assert!(got.is_some(), "key {key} is on disk");
                    }
                    durations
                })
            })
            .collect();
        let mut durations = Vec::with_capacity(keys.len());
        for reader in readers {
            durations.extend(reader.await.expect("reader task did not panic"));
        }
        durations
    }

    /// Measures one row: an untimed warm-up round, so the blocking pool's
    /// threads exist before the timer starts, then timed rounds until `plan`
    /// is done, each after a page-cache drop.
    async fn read_row(
        cache: &Cache<u32, String>,
        cache_dir: &Path,
        permits: usize,
        plan: &SweepPlan,
    ) -> Row {
        let keys = shuffled_keys(plan.entries_per_row, 0x5EED ^ permits as u64);
        read_round(cache, &keys[plan.round_keys(0)]).await;

        let mut durations = Vec::new();
        let mut secs = 0.0;
        let mut device_bytes = Some(0);
        let mut advised = 0;
        let mut rounds = 0;
        while !plan.is_done(rounds, secs) {
            rounds += 1;
            advised += drop_page_cache(cache_dir).expect("page cache drops");
            let before = proc_read_bytes();
            let started = Instant::now();
            durations.extend(read_round(cache, &keys[plan.round_keys(rounds)]).await);
            secs += started.elapsed().as_secs_f64();
            let delta = before
                .zip(proc_read_bytes())
                .map(|(before, after)| after.saturating_sub(before));
            device_bytes = device_bytes.zip(delta).map(|(total, delta)| total + delta);
        }
        durations.sort_unstable();
        Row {
            permits,
            reads: durations.len() as u64,
            secs,
            p50_micros: percentile_micros(&durations, 50.0),
            p99_micros: percentile_micros(&durations, 99.0),
            device_bytes,
            advised,
        }
    }

    /// Fills one cache per permit count under `root`, drops all of them from
    /// the page cache, then measures them in order. Checks that every read
    /// came from the tier and that none promoted.
    async fn run_sweep(root: &Path, prefix: &str, permits: &[usize], plan: &SweepPlan) -> Sweep {
        let cluster = local_cluster(&format!("bench-{prefix}")).await;
        let mut caches = Vec::with_capacity(permits.len());
        for &count in permits {
            let name = format!("{prefix}-{count}");
            let cache = fill_row(&cluster, root, &name, count, plan).await;
            caches.push((name, count, cache));
        }
        // The tier keeps a cache's region files in a subdirectory named for it.
        let dirs: Vec<PathBuf> = caches.iter().map(|(name, ..)| root.join(name)).collect();
        let settled = drop_every_row(&dirs).expect("page cache drops");

        let mut rows = Vec::with_capacity(caches.len());
        for ((name, count, cache), dir) in caches.iter().zip(&dirs) {
            let row = read_row(cache, dir, *count, plan).await;
            assert_eq!(
                metric_count(
                    "sundog_spill_reads_total",
                    &[("cache", name), ("outcome", "hit")]
                ),
                row.reads + u64::from(plan.reads_per_round),
                "{name}: every timed and warm-up read is a tier hit"
            );
            assert_eq!(
                metric_count("sundog_spill_promotions_total", &[("cache", name)]),
                0,
                "{name}: no read promotes"
            );
            rows.push(row);
        }
        cluster.shutdown().await;
        Sweep { settled, rows }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn spill_read_concurrency_sweep() {
        let dir = std::env::var_os("SUNDOG_SPILL_BENCH_DIR").filter(|_| bench_enabled());
        let Some(dir) = dir else {
            eprintln!("skipping: SUNDOG_BENCH=1 and SUNDOG_SPILL_BENCH_DIR not both set");
            return;
        };
        let gib = std::env::var("SUNDOG_SPILL_BENCH_GIB").ok();
        let total = data_bytes(gib.as_deref()).unwrap_or_else(|err| panic!("{err}"));

        let root = PathBuf::from(dir).join(format!("sundog-spill-sweep-{}", std::process::id()));
        std::fs::create_dir_all(&root).expect("bench directory is writable");
        let root = root.canonicalize().expect("bench directory resolves");

        let plan = SweepPlan::new(total, SWEEP_PERMITS.len());
        let rows = run_sweep(&root, "sweep", &SWEEP_PERMITS, &plan).await.rows;
        std::fs::remove_dir_all(&root).expect("bench directory is removed");

        let mounts = std::fs::read_to_string("/proc/mounts").unwrap_or_default();
        let (fstype, source) =
            mount_of(&mounts, &root).unwrap_or_else(|| ("unknown".into(), "unknown".into()));
        let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
        let cores = std::thread::available_parallelism().map_or(0, std::num::NonZero::get);
        println!(
            "BENCH spill_read_sweep dir={} fstype={fstype} source={source} kernel={} \
             cores={cores} value_bytes={SWEEP_VALUE_LEN} data_bytes={total} \
             readers={SWEEP_READERS} min_secs={} reads_per_round={}",
            root.parent().unwrap_or(&root).display(),
            kernel.trim(),
            plan.min_secs,
            plan.reads_per_round,
        );
        println!("{}", sweep_table(&rows));

        assert_reached_device(&rows);
    }

    #[test]
    fn data_bytes_defaults_to_8_gib_and_rejects_zero_and_text() {
        assert_eq!(data_bytes(None), Ok(8 << 30));
        assert_eq!(data_bytes(Some("2")), Ok(2 << 30));
        for bad in ["0", "x", "", "18446744073709551615"] {
            let err = data_bytes(Some(bad)).expect_err(bad);
            assert!(err.contains("SUNDOG_SPILL_BENCH_GIB"), "{err}");
        }
    }

    #[test]
    fn sweep_plan_splits_the_data_across_rows_and_never_reclaims() {
        let plan = SweepPlan::new(8 << 30, 6);
        assert_eq!(plan.entries_per_row, 349_525);
        assert_eq!(plan.reads_per_round, 43_690);
        assert!(plan.capacity_bytes > u64::from(plan.entries_per_row) * (4096 + 64));
        assert!(plan.capacity_bytes >= 2 * SWEEP_REGION_BYTES);
        assert_eq!((plan.min_secs, plan.min_rounds), (5, 1));
    }

    #[test]
    fn sweep_plan_rounds_take_disjoint_chunks_and_wrap() {
        // 17 entries in chunks of 2: eight whole chunks and one key left over.
        let plan = SweepPlan {
            entries_per_row: 17,
            reads_per_round: 2,
            ..SweepPlan::new(8 << 30, 6)
        };
        assert_eq!(plan.round_keys(0), 0..2);
        assert_eq!(plan.round_keys(1), 2..4);
        assert_eq!(plan.round_keys(7), 14..16);
        assert_eq!(plan.round_keys(8), 0..2);
        assert_eq!(plan.round_keys(9), 2..4);
    }

    #[test]
    fn sweep_plan_is_done_after_both_the_time_and_the_rounds() {
        let plan = SweepPlan {
            min_secs: 5,
            min_rounds: 2,
            ..SweepPlan::new(8 << 30, 6)
        };
        assert!(!plan.is_done(1, 9.0), "too few rounds");
        assert!(!plan.is_done(9, 4.9), "too little time");
        assert!(plan.is_done(2, 5.0));

        let smoke = SweepPlan {
            min_secs: 0,
            ..plan
        };
        assert!(!smoke.is_done(0, 0.0));
        assert!(smoke.is_done(2, 0.0));
    }

    #[test]
    fn shuffled_keys_is_a_seeded_permutation() {
        let keys = shuffled_keys(1000, 7);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..1000).collect::<Vec<_>>());
        assert_ne!(keys, sorted);
        assert_eq!(keys, shuffled_keys(1000, 7));
        assert_eq!(shuffled_keys(0, 7), [] as [u32; 0]);
        assert_eq!(shuffled_keys(1, 7), [0]);
    }

    #[test]
    fn sweep_value_has_the_set_length_and_differs_per_key() {
        assert_eq!(sweep_value(0).len(), 4096);
        assert_eq!(sweep_value(u32::MAX).len(), 4096);
        assert_ne!(sweep_value(0), sweep_value(1));
        assert_eq!(sweep_value(5), sweep_value(5));
        let distinct: std::collections::HashSet<char> = sweep_value(1).chars().collect();
        assert!(
            distinct.len() > 32,
            "{} distinct characters",
            distinct.len()
        );
    }

    #[test]
    fn device_read_bytes_reads_only_its_own_line() {
        let io = "rchar: 111\nwchar: 222\nread_bytes: 333\nwrite_bytes: 444\n\
                  cancelled_write_bytes: 555\n";
        assert_eq!(device_read_bytes(io), Some(333));
        assert_eq!(device_read_bytes("rchar: 111\n"), None);
        assert_eq!(device_read_bytes("read_bytes: many\n"), None);
    }

    #[test]
    fn reached_device_refuses_a_pass_served_from_memory() {
        assert!(!reached_device(None, 100));
        assert!(!reached_device(Some(0), 100));
        assert!(!reached_device(Some(100 * 4096), 100), "half cached");
        assert!(!reached_device(Some(100 * 6144 - 1), 100));
        assert!(reached_device(Some(100 * 6144), 100));
    }

    fn gate_row(permits: usize, device_bytes: u64) -> Row {
        Row {
            permits,
            reads: 100,
            secs: 1.0,
            p50_micros: 1.0,
            p99_micros: 1.0,
            device_bytes: Some(device_bytes),
            advised: 1,
        }
    }

    #[test]
    fn assert_reached_device_accepts_rows_that_all_reach_storage() {
        assert_reached_device(&[gate_row(1, 100 * 8192), gate_row(4, 100 * 6144)]);
    }

    #[test]
    #[should_panic(expected = "read_concurrency 4: Some(409600) bytes from storage")]
    fn assert_reached_device_panics_on_a_later_half_cached_row() {
        assert_reached_device(&[gate_row(1, 100 * 8192), gate_row(4, 100 * 4096)]);
    }

    #[test]
    fn mount_of_picks_the_longest_mount_prefix() {
        let mounts = "/dev/sda / ext4 rw 0 0\n\
                      tmpfs /mnt tmpfs rw 0 0\n\
                      /dev/nvme0n1 /mnt/nvme xfs rw 0 0\n";
        let of = |mounts: &str, dir: &str| mount_of(mounts, Path::new(dir));
        let found = |fstype: &str, source: &str| Some((fstype.to_owned(), source.to_owned()));
        assert_eq!(of(mounts, "/mnt/nvme/x"), found("xfs", "/dev/nvme0n1"));
        assert_eq!(of(mounts, "/mnt/nvmex"), found("tmpfs", "tmpfs"));
        assert_eq!(of(mounts, "/var"), found("ext4", "/dev/sda"));
        let over = format!("{mounts}/dev/sdb /mnt/nvme btrfs rw 0 0\n");
        assert_eq!(of(&over, "/mnt/nvme/x"), found("btrfs", "/dev/sdb"));
        assert_eq!(of("", "/mnt"), None);
    }

    #[test]
    fn dropped_total_sums_every_reason_of_one_cache() {
        let body = "sundog_spill_dropped_total{cache=\"sweep-1\",reason=\"queue_full\"} 2\n\
                    sundog_spill_dropped_total{cache=\"sweep-1\",reason=\"disk_error\"} 3\n\
                    sundog_spill_dropped_total{cache=\"sweep-16\",reason=\"queue_full\"} 7\n\
                    sundog_spill_writes_total{cache=\"sweep-1\"} 11\n";
        assert_eq!(dropped_total(body, "sweep-1"), 5);
        assert_eq!(dropped_total(body, "sweep-4"), 0);
    }

    #[test]
    fn sweep_table_compares_each_row_with_16_permits() {
        let row = |permits, reads, device_bytes| Row {
            permits,
            reads,
            secs: 1.0,
            p50_micros: 10.0,
            p99_micros: 20.0,
            device_bytes,
            advised: 1,
        };
        let table = sweep_table(&[row(16, 1000, Some(1000 * 8192)), row(64, 2000, None)]);
        assert!(
            table.contains("| 16 | 1000 | 1000 | 10 | 20 | 8.0 | 1.00 |"),
            "{table}"
        );
        assert!(
            table.contains("| 64 | 2000 | 2000 | 10 | 20 | - | 2.00 |"),
            "{table}"
        );
        let without = sweep_table(&[row(64, 2000, None)]);
        assert!(
            without.contains("| 64 | 2000 | 2000 | 10 | 20 | - | - |"),
            "{without}"
        );
    }

    /// File selection and unchanged contents. Eviction depends on the
    /// filesystem, so the bench checks that itself at run time.
    #[test]
    fn drop_page_cache_selects_only_region_files_and_keeps_their_bytes() {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("drop-page-cache-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("test directory");
        let files = ["a.reg", "b.reg", "c.snap"];
        for name in files {
            std::fs::write(dir.join(name), name).expect("test file");
        }

        assert_eq!(drop_page_cache(&dir).expect("advice accepted"), 2);
        for name in files {
            assert_eq!(
                std::fs::read(dir.join(name)).expect("file"),
                name.as_bytes()
            );
        }
        assert_eq!(
            drop_every_row(&[dir.clone(), dir.clone()]).expect("advice accepted"),
            [2, 2]
        );
        assert!(drop_page_cache(&dir.join("missing")).is_err());
        std::fs::remove_dir_all(&dir).expect("test directory is removed");
    }

    /// The whole sweep on a few MiB. It says nothing about the device: the
    /// filesystem under the target directory may serve every read from memory.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sweep_reads_every_sample_from_the_tier_and_promotes_nothing() {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("sweep-smoke-{}", std::process::id()));
        let plan = SweepPlan {
            min_secs: 0,
            min_rounds: 8,
            ..SweepPlan::new(2 << 20, 2)
        };

        let sweep = run_sweep(&root, "sweep-smoke", &[1, 4], &plan).await;
        std::fs::remove_dir_all(&root).expect("test directory is removed");

        assert_eq!(sweep.settled.len(), 2);
        assert!(sweep.settled.iter().all(|&n| n >= 1), "{:?}", sweep.settled);
        assert_eq!(
            sweep.rows.iter().map(|r| r.permits).collect::<Vec<_>>(),
            [1, 4]
        );
        for row in sweep.rows {
            assert_eq!(row.reads, 8 * u64::from(plan.reads_per_round));
            assert!(row.advised >= 8, "every round drops the pages: {row:?}");
        }
    }
}
