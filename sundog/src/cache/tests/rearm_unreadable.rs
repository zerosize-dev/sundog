//! `expire`, `touch` and `persist` of a key spilled here whose value cannot be read ask the key's
//! other owners, and re-arm the record one of them answers with.

use std::path::PathBuf;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::fetch_many_driver::{Rig, view_of};
use super::fetch_unreadable::{
    Pair, corrupt_on_disk, hold_spilled, keys_shared_with, leave_one_resident, spill_dir,
    spilling_rig, spilling_shard_in, value_of,
};
use super::*;
use crate::hlc::Hlc;
use crate::store::FanOutItem;

const LIFE: Duration = Duration::from_secs(60);

/// What `expire`, `touch` and `persist` of `key` answer, in that order.
async fn every_method(cache: &Cache<u32, String>, key: u32) -> [Result<bool, CacheError>; 3] {
    [
        cache.expire(&key, LIFE).await,
        cache.touch(&key).await,
        cache.persist(&key).await,
    ]
}

async fn assert_every_method_is_unavailable(cache: &Cache<u32, String>, key: u32) {
    for got in every_method(cache, key).await {
        assert!(
            matches!(got, Err(CacheError::FetchUnavailable { .. })),
            "key {key}: {got:?}"
        );
    }
}

async fn assert_every_method_is_false(cache: &Cache<u32, String>, key: u32) {
    for got in every_method(cache, key).await {
        assert!(matches!(got, Ok(false)), "key {key}: {got:?}");
    }
}

/// The keys of the writes queued for fan-out since the last call.
fn queued(cache: &Cache<u32, String>) -> Vec<u32> {
    cache
        .shard
        .fan_out_queue()
        .drain()
        .into_iter()
        .map(|item| match item {
            FanOutItem::Applied(key, _) => key,
            FanOutItem::Forward(rec)
            | FanOutItem::Relay(rec)
            | FanOutItem::Resend(rec)
            | FanOutItem::HandOff(rec, _) => postcard::from_bytes(&rec.key).expect("u32 decodes"),
        })
        .collect()
}

/// The read, hit, miss and fetch counters that moved since the last call, as
/// `(name, outcome, count)`: a snapshot drains them.
fn read_counters(snapshotter: &Snapshotter) -> Vec<(String, String, u64)> {
    let mut counters: Vec<(String, String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, value)| {
            let name = key.key().name();
            let read = [
                "sundog_spill_reads_total",
                "sundog_cache_hits_total",
                "sundog_cache_misses_total",
                "sundog_fetch_total",
            ]
            .contains(&name);
            let outcome = key
                .key()
                .labels()
                .find(|label| label.key() == "outcome")
                .map_or("", |label| label.value());
            match value {
                DebugValue::Counter(n) if read && n > 0 => {
                    Some((name.to_string(), outcome.to_string(), n))
                }
                _ => None,
            }
        })
        .collect();
    counters.sort();
    counters
}

fn spill_reads(outcome: &str, n: u64) -> Vec<(String, String, u64)> {
    vec![(
        "sundog_spill_reads_total".to_string(),
        outcome.to_string(),
        n,
    )]
}

fn held_by_b(key: u32) -> String {
    format!("b holds {key}")
}

/// Two nodes that never gossip with each other. `b` is a warm
/// `Mode::Distributed` owner of everything, holding each key with a value of
/// its own that is newer than `a`'s. `a` decides under a view over both, holds
/// `keys` with all but one spilled under `dir`, and knows `b` by hand. Nothing
/// replicates between them, and `a`'s fan-out queue is never drained by a task.
/// `b`'s own tasks end once it is open, so only a test marks its parts.
struct HandFed {
    a: Cluster,
    b: Cluster,
    cache_a: Cache<u32, String>,
    cache_b: Cache<u32, String>,
    residency_a: Arc<crate::ownership::ResidencySet>,
    views_a: watch::Sender<Arc<OwnershipView>>,
    keys: Vec<u32>,
    spilled: Vec<u32>,
    dir: PathBuf,
}

impl HandFed {
    async fn start(name: &'static str) -> Self {
        Self::start_with(name, without_repair(patient_config()), |shard| shard).await
    }

    /// [`HandFed::start`] with both nodes under `config`, and `a`'s shard
    /// passed through `shape` before the cache is built over it.
    async fn start_with(
        name: &'static str,
        config: ClusterConfig,
        shape: impl FnOnce(Shard<u32, String>) -> Shard<u32, String>,
    ) -> Self {
        let keyless = cfg!(feature = "spill-fingerprint-default");
        Self::start_in(name, config, keyless, shape).await
    }

    /// [`HandFed::start_with`] with `a`'s fingerprint index set to `keyless`.
    async fn start_in(
        name: &'static str,
        config: ClusterConfig,
        keyless: bool,
        shape: impl FnOnce(Shard<u32, String>) -> Shard<u32, String>,
    ) -> Self {
        let a = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config.clone())
            .build()
            .await
            .expect("a builds");
        let b = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config)
            .build()
            .await
            .expect("b builds");
        let cache_b = b
            .cache::<u32, String>(name)
            .mode(Mode::distributed())
            .open()
            .await
            .expect("b opens alone");
        // A node that opens alone starts a warm-up pass that declares every
        // part it owns serving. The pass first runs when the test next
        // yields, and clears any mark set on `b`'s parts by hand before then.
        cache_b.cancel.cancel();
        cache_b.tasks.close();
        cache_b.tasks.wait().await;
        let peer_b = b.local_peer();
        feed_mesh_by_hand(&a, vec![peer_b.clone()]).await;

        let view = Arc::new(OwnershipView::compute(
            a.node_id(),
            vec![a.node_id(), peer_b.node],
            Mode::DEFAULT_OWNERS,
        ));
        let keys = keys_shared_with(&view, peer_b.node, 4);
        let dir = spill_dir(name);
        let shard = shape(spilling_shard_in(name, a.node_id(), &dir, keyless));
        let (cache_a, residency_a, views_a) = cache_over(&a, shard, &view);
        let spilled = hold_spilled(&cache_a, a.node_id(), &keys).await;
        for &key in &keys {
            cache_b
                .insert_with_ttl(key, held_by_b(key), Duration::from_secs(600))
                .await
                .expect("b inserts");
        }
        Self {
            a,
            b,
            cache_a,
            cache_b,
            residency_a,
            views_a,
            keys,
            spilled,
            dir,
        }
    }

    async fn down(self) {
        self.cache_b.close().await;
        self.b.shutdown().await;
        self.a.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn a_rearm_of_a_spilled_key_this_owner_cannot_read_is_made_from_the_other_owners_record() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    // The re-arm is applied to this node's own entry, which keeps its key.
    let config = without_repair(patient_config());
    let pair = HandFed::start_in("cache-it-rearm-from-owner", config, false, |shard| shard).await;
    let cache_a = &pair.cache_a;
    let [expired, touched, persisted] = pair.spilled[..] else {
        panic!("three keys spill: {:?}", pair.spilled);
    };
    cache_a.shard.debug_fail_spill_reads(true);
    assert_eq!(queued(cache_a), Vec::<u32>::new());
    let _ = read_counters(&snapshotter);

    assert!(cache_a.expire(&expired, LIFE).await.expect("b answers"));
    assert_eq!(queued(cache_a), [expired]);
    assert!(
        matches!(cache_a.ttl_of(&expired), Some(Ttl::Remaining(left)) if left <= LIFE),
        "{:?}",
        cache_a.ttl_of(&expired)
    );
    assert!(cache_a.touch(&touched).await.expect("b answers"));
    assert_eq!(queued(cache_a), [touched]);
    assert_eq!(cache_a.ttl_of(&touched), Some(Ttl::Never));
    assert!(cache_a.persist(&persisted).await.expect("b answers"));
    assert_eq!(queued(cache_a), [persisted]);
    assert_eq!(cache_a.ttl_of(&persisted), Some(Ttl::Never));
    // Two looks for each re-arm, and no read by the owner ask.
    assert_eq!(read_counters(&snapshotter), spill_reads("io_error", 6));

    cache_a.shard.debug_fail_spill_reads(false);
    for key in [expired, touched, persisted] {
        assert_eq!(cache_a.get(&key).await, Some(held_by_b(key)));
    }
    pair.down().await;
}

/// The records forwarded since the last call, which are all that is queued.
fn forwards(cache: &Cache<u32, String>) -> Vec<WireRecord> {
    cache
        .shard
        .fan_out_queue()
        .drain()
        .into_iter()
        .map(|item| match item {
            FanOutItem::Forward(rec) => rec,
            other => panic!("only forwards are queued: {other:?}"),
        })
        .collect()
}

/// Runs `records`, drained from `a`'s fan-out queue as forwards of the cache
/// `name`, through one pass of `a`'s fan-out.
async fn fan_out(pair: &HandFed, name: &str, records: Vec<WireRecord>) {
    crate::cluster::fan_out::fan_out_batch(
        &pair.cache_a.shard,
        &pair.a,
        &SmolStr::new(name),
        Mode::distributed(),
        records.into_iter().map(FanOutItem::Forward).collect(),
    )
    .await;
}

/// The version `cache`'s shard stores for `key`, read without a promotion.
fn stored_version(cache: &Cache<u32, String>, key: u32) -> Hlc {
    let key_bytes = encode_key(&key).expect("u32 encodes");
    match cache.shard.local_record(&key_bytes).1 {
        LocalRecord::Live { version, .. } => version,
        other => panic!("key {key} is live: {other:?}"),
    }
}

/// With no key or version in memory this owner cannot order the re-armed
/// record against its unreadable entry, so it keeps the entry and forwards the
/// record: the other owner takes the lifetime at once, and this node takes the
/// record once its disk reads again.
#[tokio::test]
async fn a_rearm_of_a_spilled_key_this_owner_cannot_order_is_forwarded_to_the_owners() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let config = without_repair(patient_config());
    let pair = HandFed::start_in("cache-it-rearm-forwarded", config, true, |shard| shard).await;
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    let [expired, touched, persisted] = pair.spilled[..] else {
        panic!("three keys spill: {:?}", pair.spilled);
    };
    let before: Vec<Hlc> = pair
        .spilled
        .iter()
        .map(|&key| stored_version(cache_a, key))
        .collect();
    cache_a.shard.debug_fail_spill_reads(true);
    assert_eq!(queued(cache_a), Vec::<u32>::new());
    let _ = read_counters(&snapshotter);

    let mut records = Vec::new();
    for (key, method) in [(expired, 0), (touched, 1), (persisted, 2)] {
        let answered = match method {
            0 => cache_a.expire(&key, LIFE).await,
            1 => cache_a.touch(&key).await,
            _ => cache_a.persist(&key).await,
        };
        assert!(answered.expect("b answers"), "key {key}");
        let mut forwarded = forwards(cache_a);
        assert_eq!(forwarded.len(), 1, "key {key}");
        records.append(&mut forwarded);
    }
    // Two looks for each re-arm, and no read by the owner ask.
    assert_eq!(read_counters(&snapshotter), spill_reads("io_error", 6));

    // While the read fails, the fan-out's apply here is refused, and `b` takes
    // each record.
    fan_out(&pair, "cache-it-rearm-forwarded", records.clone()).await;
    wait_until(CONVERGE, "b takes the lifetimes", async || {
        matches!(cache_b.ttl_of(&expired), Some(Ttl::Remaining(left)) if left <= LIFE)
            && cache_b.ttl_of(&touched) == Some(Ttl::Never)
            && cache_b.ttl_of(&persisted) == Some(Ttl::Never)
    })
    .await;

    cache_a.shard.debug_fail_spill_reads(false);
    for (&key, &version) in pair.spilled.iter().zip(&before) {
        assert_eq!(stored_version(cache_a, key), version, "key {key}");
        assert_eq!(cache_a.ttl_of(&key), Some(Ttl::Never), "key {key}");
    }
    // The fan-out applies each record here too, as this node owns the part.
    fan_out(&pair, "cache-it-rearm-forwarded", records).await;
    assert!(matches!(
        cache_a.ttl_of(&expired),
        Some(Ttl::Remaining(left)) if left <= LIFE
    ));
    for key in [expired, touched, persisted] {
        assert_eq!(cache_a.get(&key).await, Some(held_by_b(key)));
    }
    pair.down().await;
}

#[tokio::test]
async fn a_rearm_that_drops_a_damaged_entry_restores_it_from_the_other_owner() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let pair = HandFed::start("cache-it-rearm-damaged").await;
    let cache_a = &pair.cache_a;
    let [expired, touched, persisted] = pair.spilled[..] else {
        panic!("three keys spill: {:?}", pair.spilled);
    };
    for &key in &pair.spilled {
        corrupt_on_disk(&pair.dir, &value_of(key));
    }
    let _ = read_counters(&snapshotter);

    assert!(cache_a.expire(&expired, LIFE).await.expect("b answers"));
    assert_eq!(queued(cache_a), [expired]);
    assert!(cache_a.touch(&touched).await.expect("b answers"));
    assert_eq!(queued(cache_a), [touched]);
    assert!(cache_a.persist(&persisted).await.expect("b answers"));
    assert_eq!(queued(cache_a), [persisted]);
    assert_eq!(read_counters(&snapshotter), spill_reads("corrupt", 3));
    for key in [expired, touched, persisted] {
        assert!(
            cache_a.shard.is_cold_part(part_of(key)),
            "the drop marks it"
        );
        assert_eq!(cache_a.get(&key).await, Some(held_by_b(key)));
    }
    pair.down().await;
}

#[tokio::test]
async fn a_rearm_the_other_owner_cannot_serve_or_vouches_against() {
    let pair = HandFed::start("cache-it-rearm-refused").await;
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    let parts: Vec<PartId> = pair.spilled.iter().map(|&key| part_of(key)).collect();
    let residency_b = cache_b.shard.residency().expect("b is distributed");
    cache_a.shard.debug_fail_spill_reads(true);

    residency_b.mark_stale(&parts);
    for &key in &pair.spilled {
        assert_every_method_is_unavailable(cache_a, key).await;
    }
    assert_eq!(queued(cache_a), Vec::<u32>::new());

    residency_b.clear_unverified(&parts);
    for &key in &pair.spilled {
        cache_b.remove(&key).await.expect("b removes");
        assert_every_method_is_false(cache_a, key).await;
        assert_eq!(cache_b.get(&key).await, None, "the removal stands");
    }
    assert_eq!(queued(cache_a), Vec::<u32>::new());

    cache_a.shard.debug_fail_spill_reads(false);
    for &key in &pair.spilled {
        assert_eq!(cache_a.get(&key).await, Some(value_of(key)));
        assert_eq!(cache_a.ttl_of(&key), Some(Ttl::Never));
        assert_eq!(cache_b.get(&key).await, None);
    }
    pair.down().await;
}

#[tokio::test]
async fn a_rearm_answers_from_the_copy_a_moved_view_lets_it_read() {
    let pair = HandFed::start("cache-it-rearm-moved-view").await;
    let cache_a = &pair.cache_a;
    let me = pair.a.node_id();
    let wider = Arc::new(OwnershipView::compute(
        me,
        vec![me, pair.b.node_id(), NodeId::from(u64::MAX)],
        Mode::DEFAULT_OWNERS,
    ));
    // A key `a` and `b` own under both views, which neither holds.
    let key = keys_shared_with(&wider, pair.b.node_id(), pair.keys.len() + 8)
        .into_iter()
        .find(|key| !pair.keys.contains(key))
        .expect("a key neither holds");
    pair.residency_a.mark_cold(&[part_of(key)]);

    let got = {
        let mut rearm = std::pin::pin!(cache_a.expire(&key, LIFE));
        assert!(
            futures::poll!(rearm.as_mut()).is_pending(),
            "the owner ask waits for b"
        );
        ShardOps::apply_remote_batch(
            cache_a.shard.as_ref(),
            vec![test_record(key, &value_of(key), me)],
        )
        .await;
        pair.residency_a.mark_serving(&[part_of(key)]);
        pair.views_a.send(wider).expect("receiver alive");
        rearm.await
    };

    assert!(got.expect("a's own copy answers"));
    assert_eq!(queued(cache_a), [key]);
    assert!(matches!(cache_a.ttl_of(&key), Some(Ttl::Remaining(_))));
    pair.down().await;
}

/// Whether `cache`'s shard holds `key` live with its value on disk, read
/// without touching the entry.
fn is_spilled(cache: &Cache<u32, String>, key: u32) -> bool {
    let key_bytes = encode_key(&key).expect("u32 encodes");
    matches!(
        cache.shard.local_record(&key_bytes).1,
        LocalRecord::Live { spilled: true, .. }
    )
}

/// Reads `key` until it is in RAM on `cache`'s shard with no eviction hand-off
/// in flight. A write's eviction and the flusher's own capacity pass can both
/// answer the same overage, so which entry a write leaves in RAM is not
/// fixed. A read of a spilled key promotes it, and a one-entry cap spills the
/// entry that was in RAM.
async fn read_into_ram(cache: &Cache<u32, String>, key: u32) {
    wait_until(CONVERGE, "the key read is the one in RAM", async || {
        cache.get(&key).await == Some(value_of(key))
            && cache.shard.debug_pending_spill_weight() == 0
            && !is_spilled(cache, key)
    })
    .await;
}

/// The owner ask answers from this node's copy under a view that moved, and
/// the copy is spilled behind a failing disk by the time the re-arm reads it:
/// the other owner is asked, with no further read of this node's copy.
#[tokio::test]
async fn a_rearm_whose_copy_turns_unreadable_after_it_answers_asks_the_other_owner() {
    copy_turns_unreadable("cache-it-rearm-turns-unreadable", false).await;
}

/// The same where this node keeps no key for a spilled entry, so the owner's
/// record is forwarded and this node's entry stays as it was.
#[tokio::test]
async fn a_rearm_whose_copy_turns_unorderable_after_it_answers_forwards_the_owners_record() {
    copy_turns_unreadable("cache-it-rearm-turns-unorderable", true).await;
}

/// Runs a re-arm whose copy turns unreadable once it has answered the owner
/// ask. `keyless` turns this node's fingerprint index on.
#[allow(clippy::too_many_lines, reason = "one walk-through of one re-arm")]
async fn copy_turns_unreadable(name: &'static str, keyless: bool) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    // The owner ask is left unpolled while `a`'s copy is arranged, so its
    // attempt has as long as that can take.
    let config = without_repair(patient_config().with(|c| c.fetch_timeout = CONVERGE));
    // One queued write fills `a`'s fan-out queue, and a re-arm waits for room
    // in it before it reads.
    let pair = HandFed::start_in(name, config, keyless, |shard| {
        shard
            .with_fan_out_backlog_capacity(1)
            .with_fan_out_wait_timeout(CONVERGE)
    })
    .await;
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    let me = pair.a.node_id();
    let wider = Arc::new(OwnershipView::compute(
        me,
        vec![me, pair.b.node_id(), NodeId::from(u64::MAX)],
        Mode::DEFAULT_OWNERS,
    ));
    // Keys `a` and `b` own under both views, which neither holds.
    let [key, filler, other] = keys_shared_with(&wider, pair.b.node_id(), pair.keys.len() + 3)
        .into_iter()
        .filter(|key| !pair.keys.contains(key))
        .take(3)
        .collect::<Vec<_>>()[..]
    else {
        panic!("three keys neither holds");
    };
    pair.residency_a.mark_cold(&[part_of(key)]);
    assert_eq!(queued(cache_a), Vec::<u32>::new());

    let version;
    let got = {
        let mut rearm = std::pin::pin!(cache_a.expire(&key, LIFE));
        assert!(
            futures::poll!(rearm.as_mut()).is_pending(),
            "the owner ask waits for b"
        );
        cache_a
            .insert(filler, value_of(filler))
            .await
            .expect("a writes into the empty queue");
        ShardOps::apply_remote_batch(
            cache_a.shard.as_ref(),
            vec![test_record(key, &value_of(key), me)],
        )
        .await;
        read_into_ram(cache_a, key).await;
        pair.residency_a.mark_serving(&[part_of(key)]);
        pair.views_a.send(wider).expect("receiver alive");
        let _ = read_counters(&snapshotter);

        // `b` answers `Stale`, the view has moved, and `a`'s copy answers:
        // the re-arm that follows waits for room in the fan-out queue.
        let mut read = Vec::new();
        let deadline = Instant::now() + CONVERGE;
        while read.is_empty() {
            assert!(Instant::now() < deadline, "a's copy never answers");
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert!(
                futures::poll!(rearm.as_mut()).is_pending(),
                "the re-arm waits for room in the fan-out queue"
            );
            read = read_counters(&snapshotter);
        }
        assert_eq!(
            read,
            [("sundog_cache_hits_total".to_string(), String::new(), 1)],
            "the owner ask reads a's copy"
        );

        ShardOps::apply_remote_batch(
            cache_a.shard.as_ref(),
            vec![test_record(other, &value_of(other), me)],
        )
        .await;
        read_into_ram(cache_a, other).await;
        wait_until(CONVERGE, "the key spills on a", async || {
            cache_a.shard.debug_pending_spill_weight() == 0 && is_spilled(cache_a, key)
        })
        .await;
        version = keyless.then(|| stored_version(cache_a, key));
        cache_a.shard.debug_fail_spill_reads(true);
        cache_b
            .insert_with_ttl(key, held_by_b(key), Duration::from_secs(600))
            .await
            .expect("b inserts");
        let _ = read_counters(&snapshotter);
        assert_eq!(queued(cache_a), [filler], "draining makes room");
        rearm.await
    };

    assert!(got.expect("b answers"));
    // Two looks by the re-arm, and no read by the owner ask that follows.
    assert_eq!(read_counters(&snapshotter), spill_reads("io_error", 2));
    if keyless {
        let records = forwards(cache_a);
        assert_eq!(records.len(), 1);
        cache_a.shard.debug_fail_spill_reads(false);
        assert_eq!(Some(stored_version(cache_a, key)), version);
        assert_eq!(cache_a.ttl_of(&key), Some(Ttl::Never));
        // One pass of the fan-out takes the forward both here and to `b`.
        fan_out(&pair, name, records).await;
        wait_until(
            CONVERGE,
            "b takes the lifetime",
            async || matches!(cache_b.ttl_of(&key), Some(Ttl::Remaining(left)) if left <= LIFE),
        )
        .await;
    } else {
        assert_eq!(queued(cache_a), [key]);
    }
    assert!(
        matches!(cache_a.ttl_of(&key), Some(Ttl::Remaining(left)) if left <= LIFE),
        "{:?}",
        cache_a.ttl_of(&key)
    );
    cache_a.shard.debug_fail_spill_reads(false);
    assert_eq!(cache_a.get(&key).await, Some(held_by_b(key)));
    pair.down().await;
}

#[tokio::test]
async fn a_rearm_of_a_key_removed_while_it_reads_asks_no_owner() {
    let pair = HandFed::start("cache-it-rearm-removed").await;
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    let key = pair.spilled[0];
    assert_eq!(queued(cache_a), Vec::<u32>::new());

    let got = {
        let held = cache_a.shard.debug_hold_spill_reads().await;
        let mut rearm = std::pin::pin!(cache_a.expire(&key, LIFE));
        assert!(
            futures::poll!(rearm.as_mut()).is_pending(),
            "the disk read waits for a permit"
        );
        cache_a.remove(&key).await.expect("a removes");
        cache_a.shard.debug_fail_spill_reads(true);
        drop(held);
        rearm.await
    };

    assert!(matches!(got, Ok(false)), "{got:?}");
    assert_eq!(queued(cache_a), [key], "only the removal");
    assert_eq!(cache_a.get(&key).await, None);
    assert_eq!(cache_b.get(&key).await, Some(held_by_b(key)), "b holds it");
    pair.down().await;
}

/// A sole-owner view of `rig`'s node.
fn alone(rig: &Rig) -> Arc<OwnershipView> {
    view_of(rig.cluster.node_id(), &[], 2)
}

#[tokio::test]
async fn a_rearm_no_owner_can_answer_is_unavailable() {
    let (rig, _keys, spilled, dir) = spilling_rig("rearm-unavailable", 2, &[0xb]).await;
    let key = spilled[0];
    rig.cache.shard.debug_fail_spill_reads(true);

    assert_every_method_is_unavailable(&rig.cache, key).await;
    rig.views.send(alone(&rig)).expect("receiver alive");
    assert_every_method_is_unavailable(&rig.cache, key).await;
    assert_eq!(queued(&rig.cache), Vec::<u32>::new());

    rig.cache.shard.debug_fail_spill_reads(false);
    assert_eq!(rig.cache.get(&key).await, Some(value_of(key)));
    assert_eq!(rig.cache.ttl_of(&key), Some(Ttl::Never));
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_sole_owner_that_drops_a_damaged_entry_is_unavailable_while_the_part_is_cold() {
    let (rig, _keys, spilled, dir) = spilling_rig("rearm-damaged-alone", 2, &[0xb]).await;
    let key = spilled[0];
    corrupt_on_disk(&dir, &value_of(key));
    rig.views.send(alone(&rig)).expect("receiver alive");

    for _ in 0..2 {
        let got = rig.cache.persist(&key).await;
        assert!(
            matches!(got, Err(CacheError::FetchUnavailable { .. })),
            "{got:?}"
        );
        assert!(rig.cache.shard.is_cold_part(part_of(key)));
    }

    // A part declared serving answers for the key: it is absent.
    rig.residency.mark_serving(&[part_of(key)]);
    assert!(!rig.cache.shard.is_cold_part(part_of(key)));
    assert_every_method_is_false(&rig.cache, key).await;
    assert_eq!(rig.cache.get(&key).await, None);
    assert_eq!(rig.cache.shard.tombstone_count(), 0);
    assert_eq!(queued(&rig.cache), Vec::<u32>::new());
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_owner_ask_that_skips_the_local_copy_never_answers_from_it() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (rig, keys, spilled, dir) = spilling_rig("rearm-skips-local", 2, &[0xb]).await;
    let resident = *keys.iter().find(|k| !spilled.contains(k)).expect("one");
    let view = view_of(rig.cluster.node_id(), &[0xb], 2);
    let _ = read_counters(&snapshotter);

    for key in [resident, spilled[0]] {
        let mut attempts = 0;
        let got = rig
            .cache
            .owner_answer(
                &key,
                &encode_key(&key).expect("u32 encodes"),
                Arc::clone(&view),
                &tracing::Span::none(),
                LocalCopy::Skip,
                &mut attempts,
            )
            .await;
        assert!(
            matches!(got, Err(CacheError::FetchUnavailable { .. })),
            "only the other owner, which is out of reach, can answer"
        );
        assert_eq!(attempts, 1);
    }
    assert_eq!(read_counters(&snapshotter), Vec::new());

    let mut attempts = 0;
    let got = rig
        .cache
        .owner_answer(
            &resident,
            &encode_key(&resident).expect("u32 encodes"),
            view,
            &tracing::Span::none(),
            LocalCopy::Consult,
            &mut attempts,
        )
        .await;
    assert!(
        matches!(got, Ok(OwnerAnswer::Local(Some(value))) if value == value_of(resident)),
        "the same ask answers from the copy when it consults it"
    );
    assert_eq!(attempts, 0);
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The owner loop reads this node's copy again when a `Stale` answer finds its
/// view moved, and `Skip` leaves that read out too.
#[tokio::test]
async fn an_owner_ask_that_skips_the_local_copy_reads_none_after_the_view_moves() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let pair = HandFed::start("cache-it-rearm-skips-moved").await;
    let cache_a = &pair.cache_a;
    let me = pair.a.node_id();
    // `b` does not hold the key, and its view is its own, so it answers
    // `Stale` for as long as it is asked.
    let old = Arc::new(OwnershipView::compute(
        me,
        vec![me, pair.b.node_id(), NodeId::from(u64::MAX)],
        Mode::DEFAULT_OWNERS,
    ));
    // `b` ranks among the owners of the key under the view the ask sets out
    // under.
    let absent = keys_shared_with(&old, pair.b.node_id(), pair.keys.len() + 8)
        .into_iter()
        .find(|key| !pair.keys.contains(key))
        .expect("a key b does not hold");
    ShardOps::apply_remote_batch(
        cache_a.shard.as_ref(),
        vec![test_record(absent, &value_of(absent), me)],
    )
    .await;
    let _ = read_counters(&snapshotter);

    let mut attempts = 0;
    let got = cache_a
        .owner_answer(
            &absent,
            &encode_key(&absent).expect("u32 encodes"),
            old,
            &tracing::Span::none(),
            LocalCopy::Skip,
            &mut attempts,
        )
        .await;
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "the held copy is not an answer"
    );
    assert!(attempts > 1, "b is asked again under the fresh view");
    assert_eq!(read_counters(&snapshotter), Vec::new());
    pair.down().await;
}

#[tokio::test]
async fn expire_of_an_unreadable_key_on_a_replicated_cache_answers_false() {
    let name = "cache-it-rearm-replicated";
    let dir = spill_dir(name);
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("a builds");
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::Replicated)
        .max_capacity(1)
        .spill(SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
        .open()
        .await
        .expect("a opens");
    for key in [1, 2] {
        cache_a.insert(key, value_of(key)).await.expect("insert");
    }
    let key = leave_one_resident(&cache_a, &[1, 2]).await[0];
    cache_a.shard.debug_fail_spill_reads(true);

    assert_every_method_is_false(&cache_a, key).await;

    cache_a.shard.debug_fail_spill_reads(false);
    assert_eq!(cache_a.get(&key).await, Some(value_of(key)));
    assert_eq!(cache_a.ttl_of(&key), Some(Ttl::Never));
    cache_a.close().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_an_owner_makes_for_an_unreadable_key_reaches_the_other_owner() {
    let pair = Pair::start("cache-it-rearm-reaches", patient_config()).await;
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    let key = leave_one_resident(cache_a, &[1, 2]).await[0];
    assert_eq!(cache_b.ttl_of(&key), Some(Ttl::Never));
    cache_a.shard.debug_fail_spill_reads(true);

    let life = Duration::from_secs(600);
    assert!(cache_a.expire(&key, life).await.expect("b answers"));
    wait_until(
        CONVERGE,
        "b takes the lifetime",
        async || matches!(cache_b.ttl_of(&key), Some(Ttl::Remaining(left)) if left <= life),
    )
    .await;

    cache_a.shard.debug_fail_spill_reads(false);
    let gone = leave_one_resident(cache_a, &[1, 2]).await[0];
    cache_a.shard.debug_fail_spill_reads(true);
    // `a` cannot read its copy, so nothing repairs `b`'s.
    cache_b.invalidate_local(&gone).await;
    assert!(!cache_a.expire(&gone, life).await.expect("b answers"));
    assert_eq!(cache_b.get(&gone).await, None, "the miss stands");
    cache_a.shard.debug_fail_spill_reads(false);
    pair.down().await;
}
