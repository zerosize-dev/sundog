//! A joiner does not take a whole-cache transfer as complete from a donor that cannot read one of
//! its spilled keys: it asks another donor, and stays cold while none can read the key.

use std::path::Path;

use metrics_util::debugging::DebuggingRecorder;

use super::fetch_unreadable::{SeriesSnapshot, counter_total, hold_spilled, spill_dir, value_of};
use super::*;

/// The keys every donor holds. Donor `a` keeps one resident and spills two.
const KEYS: [u32; 3] = [1, 2, 3];

/// `config` for a donor: a zero transfer budget opens it warm at once, and it
/// never pulls, so `sundog_state_transfer_records_total` counts the joiner's
/// transfers alone.
fn donor_config() -> ClusterConfig {
    without_repair(patient_config()).with(|c| c.state_transfer_budget = Duration::ZERO)
}

/// A node of `name`'s cluster with id `id`, seeded from `seed`.
async fn node_at(
    name: &'static str,
    id: u64,
    seed: Option<SocketAddr>,
    config: ClusterConfig,
) -> Cluster {
    Cluster::builder(name)
        .node_id(NodeId::from(id))
        .seeds(seed)
        .config(config)
        .build()
        .await
        .expect("node builds")
}

/// Donor `a`, the lowest id, holding [`KEYS`] in a `Mode::Replicated` cache
/// with one resident and the returned two spilled under `dir`.
async fn spilling_donor(name: &'static str, dir: &Path) -> (Cluster, Cache<u32, String>, Vec<u32>) {
    let keyless = cfg!(feature = "spill-fingerprint-default");
    spilling_donor_in(name, dir, keyless).await
}

/// [`spilling_donor`] with `a`'s fingerprint index set to `keyless`.
async fn spilling_donor_in(
    name: &'static str,
    dir: &Path,
    keyless: bool,
) -> (Cluster, Cache<u32, String>, Vec<u32>) {
    let a = node_at(name, 1, None, donor_config()).await;
    let cache = a
        .cache::<u32, String>(name)
        .mode(Mode::Replicated)
        .max_capacity(1)
        .spill(
            SpillConfig::new(dir, 1 << 20)
                .region_bytes(4096)
                .fingerprint_index(keyless),
        )
        .open()
        .await
        .expect("a opens");
    let spilled = hold_spilled(&cache, a.node_id(), &KEYS).await;
    (a, cache, spilled)
}

/// Opens `name`'s cache on a joiner that waits for `peers` peers first.
async fn joined(joiner: &Cluster, name: &'static str, peers: usize) -> Cache<u32, String> {
    wait_for_peer_count(joiner, peers).await;
    joiner
        .cache::<u32, String>(name)
        .mode(Mode::Replicated)
        .open()
        .await
        .expect("the joiner opens")
}

fn holds(cache: &Cache<u32, String>, key: u32) -> bool {
    cache.get_sync(&key) == Some(value_of(key))
}

/// The one key of [`KEYS`] that is not in `spilled`.
fn resident_of(spilled: &[u32]) -> u32 {
    KEYS.into_iter()
        .find(|key| !spilled.contains(key))
        .expect("one key is resident")
}

fn transferred(seen: &[SeriesSnapshot], name: &str) -> u64 {
    counter_total(seen, "sundog_state_transfer_records_total", ("cache", name))
}

#[tokio::test]
async fn a_joiner_takes_keys_its_first_donor_cannot_read_from_another_donor() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-transfer-second-donor";
    let dir = spill_dir(name);
    let (a, cache_a, _) = spilling_donor(name, &dir).await;
    let via_a = Some(a.local_gossip_addr());

    let b = node_at(name, 2, via_a, donor_config()).await;
    wait_for_peer_count(&b, 1).await;
    let cache_b = b
        .cache::<u32, String>(name)
        .mode(Mode::Replicated)
        .open()
        .await
        .expect("b opens");
    let records = KEYS
        .iter()
        .map(|&key| test_record(key, &value_of(key), a.node_id()))
        .collect();
    ShardOps::apply_remote_batch(cache_b.shard.as_ref(), records).await;
    cache_a.shard.debug_fail_spill_reads(true);

    let joiner = node_at(name, 3, via_a, without_repair(patient_config())).await;
    wait_for_peer_count(&joiner, 2).await;
    let _ = snapshotter.snapshot();
    let cache = joined(&joiner, name, 2).await;

    assert!(joiner.is_warm(&SmolStr::new(name)));
    for key in KEYS {
        assert!(holds(&cache, key), "key {key}");
    }
    let seen = snapshotter.snapshot().into_vec();
    assert_eq!(transferred(&seen, name), 3, "b's transfer alone completes");
    assert!(
        counter_total(&seen, "sundog_spill_reads_total", ("outcome", "io_error")) >= 4,
        "a reads each spilled key twice"
    );

    joiner.shutdown().await;
    b.shutdown().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_joiner_whose_only_donor_cannot_read_a_key_stays_cold_until_the_disk_reads() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-transfer-only-donor-heals";
    let dir = spill_dir(name);
    let (a, cache_a, spilled) = spilling_donor(name, &dir).await;
    cache_a.shard.debug_fail_spill_reads(true);

    let config =
        without_repair(patient_config()).with(|c| c.state_transfer_budget = Duration::from_secs(3));
    let joiner = node_at(name, 3, Some(a.local_gossip_addr()), config).await;
    let _ = snapshotter.snapshot();
    let cache = joined(&joiner, name, 1).await;

    assert!(!joiner.is_warm(&SmolStr::new(name)));
    // One pass reads each of the two spilled keys twice. The waits between
    // failed passes are 200, 400, 800 and 1000 ms, so at most five passes
    // start within the 3 s budget, however slowly each runs.
    let reads = counter_total(
        &snapshotter.snapshot().into_vec(),
        "sundog_spill_reads_total",
        ("outcome", "io_error"),
    );
    assert!(reads <= 20, "{reads} failed reads");
    // A pull of the warm-up lands it where no pass finished within the
    // budget.
    let resident = resident_of(&spilled);
    wait_until(CONVERGE, "what a can read lands", async || {
        holds(&cache, resident)
    })
    .await;
    assert!(!joiner.is_warm(&SmolStr::new(name)));
    for &key in &spilled {
        assert_eq!(cache.get_sync(&key), None, "key {key}");
    }

    cache_a.shard.debug_fail_spill_reads(false);
    wait_until(CONVERGE, "a's transfer completes", async || {
        joiner.is_warm(&SmolStr::new(name)) && KEYS.iter().all(|&key| holds(&cache, key))
    })
    .await;

    joiner.shutdown().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_joiner_whose_only_donor_never_reads_a_key_warms_without_it_after_the_give_up() {
    only_donor_never_reads_a_key("cache-it-transfer-only-donor-gives-up", false).await;
}

/// The same where the donor keeps no key for a spilled entry.
#[tokio::test]
async fn a_joiner_whose_only_donor_never_names_a_key_warms_without_it_after_the_give_up() {
    only_donor_never_reads_a_key("cache-it-transfer-keyless-donor-gives-up", true).await;
}

/// Runs a joiner until its warm-up gives up on a donor that never reads its
/// spilled keys. `keyless` turns the donor's fingerprint index on.
async fn only_donor_never_reads_a_key(name: &'static str, keyless: bool) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let dir = spill_dir(name);
    let (a, cache_a, spilled) = spilling_donor_in(name, &dir, keyless).await;
    cache_a.shard.debug_fail_spill_reads(true);

    // Anti-entropy runs every 200 ms here, so the warm-up gives up once its
    // pulls have missed for two such intervals and three passes.
    let config = patient_config().with(|c| c.state_transfer_budget = Duration::from_secs(2));
    let joiner = node_at(name, 3, Some(a.local_gossip_addr()), config).await;
    wait_for_peer_count(&joiner, 1).await;
    let _ = snapshotter.snapshot();
    let cache = joined(&joiner, name, 1).await;
    wait_until(CONVERGE, "the warm-up gives up", async || {
        joiner.is_warm(&SmolStr::new(name))
    })
    .await;

    assert!(
        holds(&cache, resident_of(&spilled)),
        "what a can read lands"
    );
    let nothing_transferred = || {
        let seen = snapshotter.snapshot().into_vec();
        assert_eq!(transferred(&seen, name), 0, "no transfer completes");
    };
    // With no key in memory, the entries show only once the disk reads again,
    // which lets a transfer through, so the joiner is looked at first.
    if keyless {
        for &key in &spilled {
            assert_eq!(cache.get_sync(&key), None, "key {key}");
            let key_bytes = encode_key(&key).expect("u32 encodes");
            assert_eq!(
                cache_a.shard.local_record(&key_bytes).1,
                LocalRecord::Unreadable
            );
        }
        nothing_transferred();
        cache_a.shard.debug_fail_spill_reads(false);
    }
    for &key in &spilled {
        if !keyless {
            assert_eq!(cache.get_sync(&key), None, "key {key}");
        }
        let key_bytes = encode_key(&key).expect("u32 encodes");
        assert!(
            matches!(
                cache_a.shard.local_record(&key_bytes).1,
                LocalRecord::Live { spilled: true, .. }
            ),
            "a still holds key {key}"
        );
    }
    if !keyless {
        nothing_transferred();
    }

    joiner.shutdown().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
