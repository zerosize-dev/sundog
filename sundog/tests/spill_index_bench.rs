//! What a spilled entry costs in RAM under each spill index: a real,
//! single-node, loopback [`Mode::Local`] cache whose entries nearly all live
//! on disk, public API only. Not a correctness suite; it measures, prints and
//! asserts the saving `SpillConfig::fingerprint_index` is scored against.
//!
//! Gated on `SUNDOG_BENCH=1`; a plain `cargo test` run still compiles
//! without the wall-clock cost. It writes about 300 MB of spill files under
//! the system temp directory per run, four runs one after another:
//!
//! ```text
//! SUNDOG_BENCH=1 cargo test --release -p sundog --features spill \
//!     --test spill_index_bench -- --nocapture
//! ```
//!
//! Each `BENCH` line is one `key=value`-per-metric record, `grep`able.

#![cfg(feature = "spill")]

mod common;
#[path = "common/counting_alloc.rs"]
mod counting_alloc;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use counting_alloc::live_heap_bytes;
use sundog::{Cache, Cluster, Mode, SpillConfig};

/// Entries each run writes.
const ENTRIES: u32 = 1_000_000;

/// Entries the cache keeps in RAM; every other one is spilled.
const MAX_CAPACITY: u64 = 1_000;

/// Value length in bytes.
const VALUE_LEN: usize = 256;

/// Disk budget of one run, several times what [`ENTRIES`] records take, so no
/// region is reclaimed.
const SPILL_CAPACITY_BYTES: u64 = 1 << 30;

/// The TTL of the runs with one: past what a spilled entry's 32-bit deadline
/// holds.
const LONG_TTL: Duration = Duration::from_hours(90 * 24);

/// Entries written between two waits for the flusher.
const CHUNK: u32 = 10_000;

/// A 16-byte key.
fn bench_key(i: u32) -> String {
    format!("{i:016}")
}

/// A [`VALUE_LEN`]-byte value.
fn bench_value(i: u32) -> String {
    format!("{i:0VALUE_LEN$}")
}

/// The `resident_bytes` under which the flusher has caught up with `written`
/// entries: more than either index holds for a spilled entry, plus room for
/// the entries still in RAM.
fn caught_up_bound(written: u32) -> u64 {
    u64::from(written) * 150 + 4 * 1024 * 1024
}

/// One run's heap growth over `ENTRIES`, per entry.
#[allow(clippy::cast_precision_loss, reason = "reporting and a coarse bound")]
fn bytes_per_entry(before: u64, after: u64) -> f64 {
    after.saturating_sub(before) as f64 / f64::from(ENTRIES)
}

/// Waits until the cache's `resident_bytes` and the live heap both hold still
/// for longer than the capacity-reclaim pass takes to walk every stripe.
async fn settle(cache: &Cache<String, String>) {
    const STABLE_ROUNDS: u32 = 8;
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut last = (None, 0u64);
    let mut stable = 0;
    while stable < STABLE_ROUNDS {
        assert!(Instant::now() < deadline, "the run never settled: {last:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = (cache.resident_bytes(), live_heap_bytes());
        // The runtime's own allocations move the heap by a few KiB.
        if now.0 == last.0 && now.1.abs_diff(last.1) < 64 * 1024 {
            stable += 1;
        } else {
            stable = 0;
        }
        last = now;
    }
}

/// Writes [`ENTRIES`] entries to a fresh spilling cache and returns its live
/// heap growth per entry since the open.
async fn measure(cluster: &Cluster, fingerprint: bool, ttl: Option<Duration>) -> f64 {
    let layout = if fingerprint {
        "fingerprint"
    } else {
        "classic"
    };
    let ttl_label = if ttl.is_some() { "90d" } else { "none" };
    let name = format!("spill-ram-{layout}-{ttl_label}");
    let dir: PathBuf =
        std::env::temp_dir().join(format!("sundog-bench-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut builder = cluster
        .cache::<String, String>(&name)
        .mode(Mode::Local)
        .max_capacity(MAX_CAPACITY)
        .max_resident_bytes(1 << 40)
        .spill(SpillConfig::new(&dir, SPILL_CAPACITY_BYTES).fingerprint_index(fingerprint));
    if let Some(ttl) = ttl {
        builder = builder.ttl(ttl);
    }
    let cache = builder.open().await.expect("cache opens");
    let before = live_heap_bytes();

    let mut written = 0;
    while written < ENTRIES {
        let end = (written + CHUNK).min(ENTRIES);
        cache
            .insert_many((written..end).map(|i| (bench_key(i), bench_value(i))))
            .await
            .expect("insert_many succeeds");
        written = end;
        // A hand-off the flusher's queue has no room for drops the entry, so
        // the writer waits for it.
        let deadline = Instant::now() + Duration::from_secs(60);
        while cache.resident_bytes().unwrap_or(0) > caught_up_bound(written) {
            assert!(Instant::now() < deadline, "the flusher never caught up");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    settle(&cache).await;
    let after = live_heap_bytes();
    let per_entry = bytes_per_entry(before, after);
    let resident = cache.resident_bytes().expect("a capped cache counts");
    assert_eq!(
        cache.entry_count().await,
        u64::from(ENTRIES),
        "{name}: every entry is kept"
    );
    println!(
        "BENCH spill_ram layout={layout} ttl={ttl_label} \
         live_heap_bytes_per_entry={per_entry:.1} resident_bytes_per_entry={:.1}",
        bytes_per_entry(0, resident)
    );
    cache.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    per_entry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spill_ram_per_entry() {
    if std::env::var("SUNDOG_BENCH").as_deref() != Ok("1") {
        eprintln!("skipping: SUNDOG_BENCH=1 not set");
        return;
    }
    let cluster = Cluster::builder("bench-spill-ram")
        .seeds(std::iter::empty())
        .config(common::fast_config())
        .build()
        .await
        .expect("single-node loopback cluster builds");
    let classic = measure(&cluster, false, None).await;
    let fingerprint = measure(&cluster, true, None).await;
    measure(&cluster, false, Some(LONG_TTL)).await;
    measure(&cluster, true, Some(LONG_TTL)).await;
    cluster.shutdown().await;

    assert!(
        fingerprint < 70.0,
        "a spilled entry costs {fingerprint:.1} bytes under the fingerprint index"
    );
    assert!(
        fingerprint < classic,
        "the fingerprint index costs {fingerprint:.1} bytes an entry, the classic one {classic:.1}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bench_keys_and_values_hold_their_stated_widths() {
        for i in [0, ENTRIES - 1] {
            assert_eq!(bench_key(i).len(), 16);
            assert_eq!(bench_value(i).len(), VALUE_LEN);
        }
    }

    #[test]
    fn caught_up_bound_grows_with_what_is_written() {
        assert_eq!(caught_up_bound(0), 4 * 1024 * 1024);
        assert_eq!(caught_up_bound(100) - caught_up_bound(0), 15_000);
    }

    #[test]
    fn bytes_per_entry_is_the_growth_over_the_entry_count() {
        assert!((bytes_per_entry(10, 10 + u64::from(ENTRIES) * 41) - 41.0).abs() < f64::EPSILON);
        assert!(bytes_per_entry(10, 0).abs() < f64::EPSILON);
    }

    #[test]
    fn live_heap_bytes_counts_a_held_allocation() {
        let held = std::hint::black_box(vec![0u8; 1 << 20]);
        assert!(live_heap_bytes() >= 1 << 20);
        drop(held);
    }
}
