//! A `fetch` or `fetch_many` of a key spilled here whose value cannot be read asks the key's
//! other owners instead of answering from this node's copy, and a pull served by a node that
//! cannot read a key does not count the key's part as landed.

use std::path::{Path, PathBuf};

use metrics::SharedString;
use metrics_util::CompositeKey;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::fetch_many_driver::{
    Rig, Say, all, asked_of, node, sorted, unavailable, values, view_of,
};
use super::*;
use crate::store::part::PART_SPACE;

/// One series of a recorder snapshot.
pub(super) type SeriesSnapshot = (
    CompositeKey,
    Option<metrics::Unit>,
    Option<SharedString>,
    DebugValue,
);

/// A fresh spill directory.
pub(super) fn spill_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "sundog-cache-fetch-unreadable-{label}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

pub(super) fn value_of(key: u32) -> String {
    format!("the value written for key {key}.")
}

/// Flips one byte of `value`'s encoding in the only file under `dir` that
/// holds it, so its record fails its checksum.
pub(super) fn corrupt_on_disk(dir: &Path, value: &str) {
    let needle = value.as_bytes();
    let mut flipped = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(path) = stack.pop() {
        for entry in std::fs::read_dir(&path).expect("read dir").flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let mut bytes = std::fs::read(&p).expect("read file");
            if let Some(at) = bytes.windows(needle.len()).position(|w| w == needle) {
                bytes[at] ^= 0x01;
                std::fs::write(&p, &bytes).expect("write file");
                flipped += 1;
            }
        }
    }
    assert_eq!(flipped, 1, "exactly one region file holds the value");
}

/// A `Mode::Distributed` shard of `node`'s named `name`, holding one entry in
/// RAM and spilling the rest under `dir`.
pub(super) fn spilling_shard(name: &str, node: NodeId, dir: &Path) -> Shard<u32, String> {
    let keyless = cfg!(feature = "spill-fingerprint-default");
    spilling_shard_in(name, node, dir, keyless)
}

/// [`spilling_shard`] with its fingerprint index set to `keyless`.
pub(super) fn spilling_shard_in(
    name: &str,
    node: NodeId,
    dir: &Path,
    keyless: bool,
) -> Shard<u32, String> {
    let spill = SpillConfig::new(dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(keyless);
    Shard::<u32, String>::new(SmolStr::new(name), Mode::distributed(), node, 1, None, None)
        .with_spill(&spill)
        .expect("tier opens")
}

/// How long a rig waits for the spill flusher to resolve what evictions
/// handed it.
const SPILL_WAIT: Duration = Duration::from_secs(10);

/// Stores `keys` in `cache`'s shard as records of `node`, and leaves exactly
/// one of them resident. Returns the spilled ones, ascending.
pub(super) async fn hold_spilled(
    cache: &Cache<u32, String>,
    node: NodeId,
    keys: &[u32],
) -> Vec<u32> {
    let records = keys
        .iter()
        .map(|&key| test_record(key, &value_of(key), node))
        .collect();
    ShardOps::apply_remote_batch(cache.shard.as_ref(), records).await;
    leave_one_resident(cache, keys).await
}

/// Waits until `cache`'s shard has no eviction hand-off in flight and all
/// of `keys` but one spilled. Returns the spilled keys, ascending.
pub(super) async fn leave_one_resident(cache: &Cache<u32, String>, keys: &[u32]) -> Vec<u32> {
    let spilled = || -> Vec<u32> {
        keys.iter()
            .copied()
            .filter(|key| cache.get_sync(key).is_none())
            .collect()
    };
    let settled = || cache.shard.debug_pending_spill_weight() == 0;
    wait_until(
        SPILL_WAIT,
        "every hand-off resolves and all keys but one spill",
        async || settled() && spilled().len() == keys.len() - 1,
    )
    .await;
    sorted(spilled())
}

/// The first `n` keys whose part this node owns with `other` under `view`.
pub(super) fn keys_shared_with(view: &OwnershipView, other: NodeId, n: usize) -> Vec<u32> {
    (0..2_000_000u32)
        .filter(|&key| view.owns(part_of(key)) && view.owners_of(part_of(key)).contains(&other))
        .take(n)
        .collect()
}

/// A rig whose cache holds `count` keys, all of them owned by this node and
/// `0xb`, and all but one spilled. The clock is paused once they are.
pub(super) async fn spilling_rig(
    label: &str,
    count: usize,
    others: &[u64],
) -> (Rig, Vec<u32>, Vec<u32>, PathBuf) {
    let cluster = Cluster::builder(label)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node builds");
    let me = cluster.node_id();
    let view = view_of(me, &[0xb], 2);
    // Keys that keep `0xb` as their co-owner under the view over `others`.
    let next = view_of(me, others, 2);
    let keys: Vec<u32> = keys_shared_with(&next, node(0xb), count);
    let dir = spill_dir(label);
    let shard = spilling_shard("fetch-many-driver", me, &dir);
    let (cache, residency, views) = cache_over(&cluster, shard, &view);
    let spilled = hold_spilled(&cache, me, &keys).await;
    tokio::time::pause();
    let rig = Rig {
        cluster,
        cache,
        residency,
        views,
    };
    (rig, keys, spilled, dir)
}

/// `sundog_fetch_total` by outcome since the last call: a snapshot drains
/// it.
fn outcomes(snapshotter: &Snapshotter) -> Vec<(String, u64)> {
    let mut outcomes: Vec<(String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == "sundog_fetch_total")
        .filter_map(|(key, _, _, value)| {
            let outcome = key.key().labels().find(|l| l.key() == "outcome")?;
            match value {
                DebugValue::Counter(n) if n > 0 => Some((outcome.value().to_string(), n)),
                _ => None,
            }
        })
        .collect();
    outcomes.sort();
    outcomes
}

fn counted(pairs: &[(&str, u64)]) -> Vec<(String, u64)> {
    pairs.iter().map(|&(o, n)| (o.to_string(), n)).collect()
}

#[tokio::test]
async fn a_fetch_of_a_spilled_key_this_owner_cannot_read_is_answered_by_the_other_owner() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-fetch-unreadable";
    let dir = spill_dir("two-owners");
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(patient_config())
        .build()
        .await
        .expect("a builds");
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .max_capacity(1)
        .spill(SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
        .open()
        .await
        .expect("a opens");
    let b = Cluster::builder(name)
        .seeds([a.local_gossip_addr()])
        .config(patient_config())
        .build()
        .await
        .expect("b builds");
    wait_for_peer_count(&b, 1).await;
    let cache_b = b
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("b opens");
    wait_for_peer_count(&a, 1).await;
    wait_until(
        CONVERGE,
        "both nodes warm up and rank two owners",
        async || {
            a.is_warm(&SmolStr::new(name))
                && b.is_warm(&SmolStr::new(name))
                && [1, 2]
                    .iter()
                    .all(|k| cache_a.owners_of(k).len() == 2 && cache_b.owners_of(k).len() == 2)
        },
    )
    .await;
    for key in [1, 2] {
        cache_a.insert(key, value_of(key)).await.expect("insert");
    }
    wait_until(CONVERGE, "b holds both keys and a spills one", async || {
        cache_b.get(&1).await.is_some()
            && cache_b.get(&2).await.is_some()
            && [1, 2].iter().any(|k| cache_a.get_sync(k).is_none())
    })
    .await;
    let key = leave_one_resident(&cache_a, &[1, 2]).await[0];
    cache_a.shard.debug_fail_spill_reads(true);
    let _ = outcomes(&snapshotter);

    assert_eq!(cache_a.get(&key).await, None, "a get reads it as a miss");
    assert!(!cache_a.get_many([key]).await.contains_key(&key));
    assert_eq!(
        cache_a.fetch(&key).await.expect("b answers"),
        Some(value_of(key))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("remote", 1)]));
    assert_eq!(
        cache_a.fetch_many([1, 2]).await.expect("b answers"),
        values(&[(1, &value_of(1)), (2, &value_of(2))])
    );
    assert_eq!(
        outcomes(&snapshotter),
        counted(&[("local", 1), ("remote", 1)])
    );

    // b's miss vouches for the key: a cannot read its copy to repair b's.
    cache_b.invalidate_local(&key).await;
    assert_eq!(cache_a.fetch(&key).await.expect("b answers"), None);
    assert_eq!(outcomes(&snapshotter), counted(&[("miss", 1)]));

    cache_b
        .shard
        .residency()
        .expect("b is distributed")
        .mark_cold(&[part_of(key)]);
    let got = cache_a.fetch(&key).await;
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "no other owner can answer: {got:?}"
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("error", 1)]));

    cache_a.shard.debug_fail_spill_reads(false);
    assert_eq!(
        cache_a.fetch(&key).await.expect("local"),
        Some(value_of(key))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("local", 1)]));

    cache_b.close().await;
    cache_a.close().await;
    b.shutdown().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_fetch_does_not_answer_from_a_damaged_entry_it_dropped_when_the_view_moves() {
    let name = "owner-answer-unreadable";
    let mut config = loopback_config();
    // Each request to `b` has one `fetch_timeout` to be answered, dial
    // included, and `b`'s stale answers are retried for one `fetch_timeout`
    // under the fresh view, so the test lasts about that long.
    config.fetch_timeout = Duration::from_secs(5);
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(config)
        .build()
        .await
        .expect("node a builds");
    // `b` never gossips with `a`, so its view differs from the one `a`
    // sends and a key it does not hold is answered `Stale`.
    let b = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node b builds");
    let cache_b = b
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("b opens alone");
    let peer_b = b.local_peer();
    feed_mesh_by_hand(&a, vec![peer_b.clone()]).await;

    let owners = Mode::DEFAULT_OWNERS;
    let view = |others: &[NodeId]| {
        let mut members = vec![a.node_id()];
        members.extend_from_slice(others);
        Arc::new(OwnershipView::compute(a.node_id(), members, owners))
    };
    let fresh = view(&[peer_b.node]);
    let old = view(&[peer_b.node, NodeId::from(u64::MAX)]);
    let keys = keys_shared_with(&old, peer_b.node, 2);
    let dir = spill_dir("moved-view");
    let shard = spilling_shard(name, a.node_id(), &dir);
    let (cache_a, _residency, _views) = cache_over(&a, shard, &fresh);
    let spilled = hold_spilled(&cache_a, a.node_id(), &keys).await;
    let key = spilled[0];
    corrupt_on_disk(&dir, &value_of(key));

    let mut attempts = 0;
    let answer = cache_a
        .owner_answer(
            &key,
            &encode_key(&key).expect("u32 encodes"),
            old,
            &tracing::Span::none(),
            LocalCopy::Consult,
            &mut attempts,
        )
        .await;
    assert!(
        matches!(answer, Err(CacheError::FetchUnavailable { .. })),
        "the dropped entry is no warm miss to answer with"
    );
    assert!(attempts > 1, "b is asked again under the fresh view");
    let later = cache_a.fetch(&key).await;
    assert!(
        matches!(later, Err(CacheError::FetchUnavailable { .. })),
        "the part is cold and b cannot vouch for a miss: {later:?}"
    );

    cache_b.close().await;
    b.shutdown().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_batch_asks_the_other_owner_once_for_each_spilled_key_it_cannot_read() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (rig, keys, spilled, dir) = spilling_rig("unreadable-batch", 3, &[0xb]).await;
    let b = node(0xb);
    let resident = *keys.iter().find(|k| !spilled.contains(k)).expect("one");
    let local = value_of(resident);
    rig.cache.shard.debug_fail_spill_reads(true);
    let _ = outcomes(&snapshotter);

    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |_| Say::Value("from b"))
        })
        .await;
    assert_eq!(
        got.expect("b answers"),
        values(&[
            (resident, &local),
            (spilled[0], "from b"),
            (spilled[1], "from b"),
        ])
    );
    assert_eq!(asked_of(&calls, b), vec![spilled.clone()]);
    assert_eq!(calls.len(), 1);
    assert_eq!(
        outcomes(&snapshotter),
        counted(&[("local", 1), ("remote", 2)])
    );

    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |_| Say::Miss)
        })
        .await;
    assert_eq!(got.expect("b answers"), values(&[(resident, &local)]));
    assert_eq!(asked_of(&calls, b), vec![spilled.clone()]);

    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |_| Say::Decline)
        })
        .await;
    assert!(unavailable(&got), "{got:?}");
    assert_eq!(asked_of(&calls, b), vec![spilled.clone()]);

    rig.views
        .send(view_of(rig.cluster.node_id(), &[], 2))
        .expect("receiver alive");
    let (got, calls) = rig
        .run(keys.clone(), |_, _, _| unreachable!("no other owner"))
        .await;
    assert!(unavailable(&got), "{got:?}");
    assert_eq!(calls.len(), 0);

    rig.cache.shard.debug_fail_spill_reads(false);
    let (got, calls) = rig
        .run(keys.clone(), |_, _, _| unreachable!("all local"))
        .await;
    assert_eq!(got.expect("local").len(), 3);
    assert_eq!(calls.len(), 0);
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_batch_does_not_answer_from_a_damaged_entry_it_dropped_when_it_restarts() {
    let (rig, keys, spilled, dir) = spilling_rig("unreadable-restart", 2, &[0xb, 0xc]).await;
    let key = spilled[0];
    corrupt_on_disk(&dir, &value_of(key));
    let fresh = view_of(rig.cluster.node_id(), &[0xb, 0xc], 2);

    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, before| {
            if before == 0 {
                rig.views.send(Arc::clone(&fresh)).expect("receiver alive");
                all(owner, asked, |_| Say::Stale)
            } else {
                all(owner, asked, |_| Say::Value("from b"))
            }
        })
        .await;
    assert_eq!(
        got.expect("b answers").get(&key).map(String::as_str),
        Some("from b")
    );
    assert_eq!(asked_of(&calls, node(0xb)), vec![vec![key], vec![key]]);
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_batch_does_not_answer_from_a_damaged_entry_a_discarded_read_dropped() {
    let (rig, keys, spilled, dir) = spilling_rig("unreadable-replan", 2, &[0xb, 0xc]).await;
    let key = spilled[0];
    corrupt_on_disk(&dir, &value_of(key));
    let fresh = view_of(rig.cluster.node_id(), &[0xb, 0xc], 2);

    let (got, calls) = {
        let held = rig.cache.shard.debug_hold_spill_reads().await;
        let mut read = std::pin::pin!(rig.run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |_| Say::Value("from b"))
        }));
        assert!(
            futures::poll!(read.as_mut()).is_pending(),
            "the disk read waits for a permit"
        );
        rig.views.send(fresh).expect("receiver alive");
        drop(held);
        read.await
    };

    assert_eq!(
        got.expect("b answers").get(&key).map(String::as_str),
        Some("from b")
    );
    assert_eq!(asked_of(&calls, node(0xb)), vec![vec![key]]);
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_batch_asks_the_owner_for_a_key_whose_part_turns_cold_while_it_reads() {
    let (rig, keys, spilled, dir) = spilling_rig("cold-during-batch", 2, &[0xb]).await;
    let held_key = spilled[0];
    let view = view_of(rig.cluster.node_id(), &[0xb], 2);
    let absent = keys_shared_with(&view, node(0xb), keys.len() + 8)
        .into_iter()
        .find(|k| !keys.contains(k) && part_of(*k) != part_of(held_key))
        .expect("a shared key in another part");

    let (got, calls) = {
        let held = rig.cache.shard.debug_hold_spill_reads().await;
        let mut read = std::pin::pin!(rig.run([held_key, absent], |owner, asked, _| {
            all(owner, asked, |_| Say::Miss)
        }));
        assert!(
            futures::poll!(read.as_mut()).is_pending(),
            "the disk read waits for a permit"
        );
        rig.residency.mark_cold(&[part_of(absent)]);
        drop(held);
        read.await
    };

    assert_eq!(
        got.expect("b answers"),
        values(&[(held_key, &value_of(held_key))])
    );
    assert_eq!(asked_of(&calls, node(0xb)), vec![vec![absent]]);
    assert_eq!(calls.len(), 1);
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The key is deleted and its part marked cold while its read waits on the
/// disk, so the read finds nothing in a part that was warm when it began.
#[tokio::test]
async fn a_fetch_does_not_miss_in_a_part_that_turns_cold_while_it_reads() {
    let (rig, _keys, spilled, dir) = spilling_rig("cold-during-fetch", 2, &[0xb]).await;
    let key = spilled[0];
    let view = view_of(rig.cluster.node_id(), &[0xb], 2);
    rig.cache.shard.debug_fail_spill_reads(true);

    let mut attempts = 0;
    let answer = {
        let held = rig.cache.shard.debug_hold_spill_reads().await;
        let key_bytes = encode_key(&key).expect("u32 encodes");
        let span = tracing::Span::none();
        let mut read = std::pin::pin!(rig.cache.owner_answer(
            &key,
            &key_bytes,
            view,
            &span,
            LocalCopy::Consult,
            &mut attempts,
        ));
        assert!(
            futures::poll!(read.as_mut()).is_pending(),
            "the disk read waits for a permit"
        );
        rig.cache.remove(&key).await.expect("remove");
        rig.residency.mark_cold(&[part_of(key)]);
        drop(held);
        read.await
    };

    assert!(
        matches!(answer, Err(CacheError::FetchUnavailable { .. })),
        "only the other owner, which is out of reach, can answer"
    );
    assert_eq!(attempts, 1, "the other owner is asked");
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two nodes of one cluster under `config`, both warm and owning every part
/// of their `Mode::Distributed` cache. `a` holds keys 1 and 2 with one of
/// them spilled under `dir`, and `b` holds both in RAM.
pub(super) struct Pair {
    pub(super) a: Cluster,
    pub(super) b: Cluster,
    pub(super) cache_a: Cache<u32, String>,
    pub(super) cache_b: Cache<u32, String>,
    pub(super) dir: PathBuf,
}

impl Pair {
    pub(super) async fn start(name: &'static str, config: ClusterConfig) -> Self {
        let keyless = cfg!(feature = "spill-fingerprint-default");
        Self::start_in(name, config, keyless).await
    }

    /// [`Pair::start`] with `a`'s fingerprint index set to `keyless`.
    pub(super) async fn start_in(name: &'static str, config: ClusterConfig, keyless: bool) -> Self {
        let dir = spill_dir(name);
        let a = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config.clone())
            .build()
            .await
            .expect("a builds");
        let cache_a = a
            .cache::<u32, String>(name)
            .mode(Mode::distributed())
            .max_capacity(1)
            .spill(
                SpillConfig::new(&dir, 1 << 20)
                    .region_bytes(4096)
                    .fingerprint_index(keyless),
            )
            .open()
            .await
            .expect("a opens");
        let b = Cluster::builder(name)
            .seeds([a.local_gossip_addr()])
            .config(config)
            .build()
            .await
            .expect("b builds");
        wait_for_peer_count(&b, 1).await;
        let cache_b = b
            .cache::<u32, String>(name)
            .mode(Mode::distributed())
            .open()
            .await
            .expect("b opens");
        wait_for_peer_count(&a, 1).await;
        wait_until(
            CONVERGE,
            "both nodes warm up and rank two owners",
            async || {
                a.is_warm(&SmolStr::new(name))
                    && b.is_warm(&SmolStr::new(name))
                    && [1, 2]
                        .iter()
                        .all(|k| cache_a.owners_of(k).len() == 2 && cache_b.owners_of(k).len() == 2)
            },
        )
        .await;
        for key in [1, 2] {
            cache_a.insert(key, value_of(key)).await.expect("insert");
        }
        wait_until(CONVERGE, "b holds both keys and a spills one", async || {
            cache_b.get(&1).await.is_some()
                && cache_b.get(&2).await.is_some()
                && [1, 2].iter().any(|k| cache_a.get_sync(k).is_none())
        })
        .await;
        Self {
            a,
            b,
            cache_a,
            cache_b,
            dir,
        }
    }

    /// Damages `a`'s spilled record and reads it there, which drops it.
    /// Returns the key.
    async fn drop_damaged_on_a(&self) -> u32 {
        let key = leave_one_resident(&self.cache_a, &[1, 2]).await[0];
        corrupt_on_disk(&self.dir, &value_of(key));
        assert_eq!(self.cache_a.get(&key).await, None, "the read drops it");
        key
    }

    pub(super) async fn down(self) {
        self.cache_b.close().await;
        self.cache_a.close().await;
        self.b.shutdown().await;
        self.a.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn explain_of_a_warm_owner_with_an_unreadable_keyless_entry_predicts_its_fetch() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let pair = Pair::start_in(
        "cache-it-explain-unreadable",
        without_repair(patient_config()),
        true,
    )
    .await;
    let spilled = leave_one_resident(&pair.cache_a, &[1, 2]).await[0];
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    cache_a.shard.debug_fail_spill_reads(true);
    let _ = outcomes(&snapshotter);

    let explained = cache_a.explain(&spilled).await.expect("explains");
    assert_eq!(explained.local, LocalRecord::Unreadable);
    assert_eq!(
        explained.source,
        ReadSource::Owner {
            node: pair.b.node_id(),
            hit: true,
        }
    );
    let read = explained.distributed.expect("a distributed read");
    assert!(!read.residency.cold_marked, "the part is warm");
    assert_eq!(read.local_read, LocalRead::Unreadable);
    assert_eq!(read.serves_peers, ServeVerdict::DeclineUnreadable);
    assert_eq!(outcomes(&snapshotter), counted(&[]), "explain is no fetch");

    assert_eq!(
        cache_a.fetch(&spilled).await.expect("b answers"),
        Some(value_of(spilled))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("remote", 1)]));
    let probes = cache_b
        .explain(&spilled)
        .await
        .expect("explains")
        .distributed
        .expect("a distributed read")
        .probes;
    assert_eq!(
        probes,
        [OwnerProbe {
            node: pair.a.node_id(),
            answer: ProbeAnswer::Declined,
        }],
        "a declines the fetch of a key it cannot read"
    );

    cache_a.shard.debug_fail_spill_reads(false);
    let explained = cache_a.explain(&spilled).await.expect("explains");
    assert!(explained.local.is_live(), "the entry is still there");
    pair.down().await;
}

#[tokio::test]
async fn a_fetch_after_the_drop_asks_the_other_owner_and_declines_its_peers() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let pair = Pair::start(
        "cache-it-damaged-declines",
        without_repair(patient_config()),
    )
    .await;
    let key = pair.drop_damaged_on_a().await;
    let (cache_a, cache_b) = (&pair.cache_a, &pair.cache_b);
    let other = 3 - key;
    let _ = outcomes(&snapshotter);

    assert_eq!(
        cache_a.fetch(&key).await.expect("b answers"),
        Some(value_of(key))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("remote", 1)]));
    assert_eq!(
        cache_a.fetch_many([key, other]).await.expect("b answers"),
        values(&[(key, &value_of(key)), (other, &value_of(other))])
    );
    assert_eq!(
        outcomes(&snapshotter),
        counted(&[("local", 1), ("remote", 1)])
    );
    assert!(!cache_a.get_many([key]).await.contains_key(&key));

    let explained = cache_a.explain(&key).await.expect("explains");
    let read = explained.distributed.expect("a distributed read");
    assert!(read.residency.cold_marked);
    assert_eq!(read.local_read, LocalRead::ColdMiss);
    assert_eq!(read.serves_peers, ServeVerdict::DeclineCold);
    let explained = cache_b.explain(&key).await.expect("explains");
    let probes = explained.distributed.expect("a distributed read").probes;
    assert_eq!(
        probes,
        [OwnerProbe {
            node: pair.a.node_id(),
            answer: ProbeAnswer::Declined,
        }]
    );

    let absent = (3..u32::MAX)
        .find(|&k| part_of(k) == part_of(key))
        .expect("a key in the same part");
    let _ = outcomes(&snapshotter);
    assert_eq!(cache_a.fetch(&absent).await.expect("b vouches"), None);
    assert_eq!(outcomes(&snapshotter), counted(&[("miss", 1)]));
    pair.down().await;
}

#[tokio::test]
async fn a_damaged_part_is_pulled_again_and_the_node_answers() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let pair = Pair::start("cache-it-damaged-pulled", patient_config()).await;
    let key = pair.drop_damaged_on_a().await;
    let cache_a = &pair.cache_a;
    assert!(
        cache_a.shard.is_cold_part(part_of(key)),
        "the drop leaves the part cold"
    );

    wait_until(
        CONVERGE,
        "a pull warms the part and restores the key",
        async || {
            !cache_a.shard.is_cold_part(part_of(key))
                && cache_a.get(&key).await == Some(value_of(key))
        },
    )
    .await;
    let _ = outcomes(&snapshotter);
    assert_eq!(
        cache_a.fetch(&key).await.expect("local"),
        Some(value_of(key))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("local", 1)]));
    pair.down().await;
}

/// With no other owner a damaged part is unanswerable only until the next
/// rebalance tick.
#[tokio::test]
async fn a_damaged_part_with_no_other_owner_answers_again() {
    // The rig runs no tick, so the part stays cold.
    let (rig, _keys, spilled, dir) = spilling_rig("damaged-alone", 2, &[0xb]).await;
    let key = spilled[0];
    corrupt_on_disk(&dir, &value_of(key));
    assert_eq!(rig.cache.get(&key).await, None);
    rig.views
        .send(view_of(rig.cluster.node_id(), &[], 2))
        .expect("receiver alive");
    let got = rig.cache.fetch(&key).await;
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "{got:?}"
    );
    rig.down().await;
    let _ = std::fs::remove_dir_all(&dir);

    let name = "cache-it-damaged-lone";
    let dir = spill_dir(name);
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("a builds");
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .max_capacity(1)
        .spill(SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
        .open()
        .await
        .expect("a opens");
    // Stored through the peer-apply path, which queues no fan-out: the `get`
    // below is the read that finds the damage.
    let key = hold_spilled(&cache_a, a.node_id(), &[1, 2]).await[0];
    corrupt_on_disk(&dir, &value_of(key));
    assert_eq!(cache_a.get(&key).await, None);
    assert!(
        cache_a.shard.is_cold_part(part_of(key)),
        "the drop leaves the part cold"
    );

    wait_until(CONVERGE, "a tick serves the part again", async || {
        matches!(cache_a.fetch(&key).await, Ok(None)) && !cache_a.shard.is_cold_part(part_of(key))
    })
    .await;
    cache_a.close().await;
    a.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The two nodes a joiner pulls from, both warm and owning every part of
/// their `Mode::Distributed` cache of three owners. `b` holds one entry in RAM
/// and spills the rest under `dir`, and `c` holds everything in RAM.
struct Donors {
    b: Cluster,
    c: Cluster,
    cache_b: Cache<u32, String>,
    cache_c: Cache<u32, String>,
    dir: PathBuf,
}

/// Whether `b` ranks ahead of `c` in `owners`, the order a joiner asks them
/// for a part in. A node's rendezvous weight does not depend on the other
/// members, so a join leaves this as it is.
fn ranks_ahead(owners: &[NodeId], b: NodeId, c: NodeId) -> bool {
    let at = |node: NodeId| owners.iter().position(|&n| n == node);
    at(b) < at(c)
}

impl Donors {
    async fn start(name: &'static str, config: ClusterConfig, mode: Mode) -> Self {
        let keyless = cfg!(feature = "spill-fingerprint-default");
        Self::start_in(name, config, mode, keyless).await
    }

    /// [`Donors::start`] with `b`'s fingerprint index set to `keyless`.
    async fn start_in(
        name: &'static str,
        config: ClusterConfig,
        mode: Mode,
        keyless: bool,
    ) -> Self {
        let dir = spill_dir(name);
        let b = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config.clone())
            .build()
            .await
            .expect("b builds");
        let cache_b = b
            .cache::<u32, String>(name)
            .mode(mode)
            .max_capacity(1)
            .spill(
                SpillConfig::new(&dir, 1 << 20)
                    .region_bytes(4096)
                    .fingerprint_index(keyless),
            )
            .open()
            .await
            .expect("b opens");
        let c = Cluster::builder(name)
            .seeds([b.local_gossip_addr()])
            .config(config)
            .build()
            .await
            .expect("c builds");
        wait_for_peer_count(&c, 1).await;
        let cache_c = c
            .cache::<u32, String>(name)
            .mode(mode)
            .open()
            .await
            .expect("c opens");
        wait_for_peer_count(&b, 1).await;
        wait_until(
            CONVERGE,
            "b and c warm up and rank each other",
            async || {
                b.is_warm(&SmolStr::new(name))
                    && c.is_warm(&SmolStr::new(name))
                    && cache_b.owners_of(&0).len() == 2
                    && cache_c.owners_of(&0).len() == 2
            },
        )
        .await;
        Self {
            b,
            c,
            cache_b,
            cache_c,
            dir,
        }
    }

    /// Stores two keys whose parts rank `b` ahead of `c` and leaves one of
    /// them spilled on `b`. Returns that key.
    async fn spill_a_key_on_b(&self) -> u32 {
        let (b, c) = (self.b.node_id(), self.c.node_id());
        let keys: Vec<u32> = (0..u32::MAX)
            .filter(|key| ranks_ahead(&self.cache_b.owners_of(key), b, c))
            .take(2)
            .collect();
        for &key in &keys {
            self.cache_b
                .insert(key, value_of(key))
                .await
                .expect("insert");
        }
        wait_until(CONVERGE, "c holds both keys", async || {
            keys.iter().all(|key| self.cache_c.get_sync(key).is_some())
        })
        .await;
        leave_one_resident(&self.cache_b, &keys).await[0]
    }

    /// [`Donors::spill_a_key_on_b`], then damages the spilled record without
    /// reading it on `b`.
    async fn damage_a_key_on_b(&self) -> u32 {
        let key = self.spill_a_key_on_b().await;
        corrupt_on_disk(&self.dir, &value_of(key));
        key
    }

    async fn down(self) {
        self.cache_c.close().await;
        self.cache_b.close().await;
        self.c.shutdown().await;
        self.b.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Three owners, so every node owns every part. `b` ranks ahead of `c` for
/// the key it holds spilled and damaged, so a joiner asks `b` for that part
/// first, and `b`'s stream is the read that drops the record. `c` counts the
/// part as cold until that drop, so it donates no group holding the part
/// ahead of `b`, in whichever order the two adopt a view holding the joiner.
#[tokio::test]
async fn a_joiner_takes_a_part_from_another_owner_when_its_first_donor_drops_a_damaged_record() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-damaged-donor";
    let config = without_repair(patient_config());
    let mode = Mode::Distributed {
        owners: std::num::NonZeroU8::new(3).expect("three is not zero"),
    };
    let donors = Donors::start(name, config.clone(), mode).await;
    let key = donors.damage_a_key_on_b().await;
    let residency_c = donors
        .cache_c
        .shard
        .residency()
        .expect("a distributed cache has a residency set");
    residency_c.mark_cold(&[part_of(key)]);

    let a = Cluster::builder(name)
        .seeds([donors.b.local_gossip_addr()])
        .config(config)
        .build()
        .await
        .expect("a builds");
    wait_for_peer_count(&a, 2).await;
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(mode)
        .open()
        .await
        .expect("a opens");
    wait_until(
        CONVERGE,
        "b's stream drops the damaged record",
        async || donors.cache_b.shard.is_cold_part(part_of(key)),
    )
    .await;
    residency_c.mark_serving(&[part_of(key)]);
    wait_until(CONVERGE, "a warms up", async || {
        a.is_warm(&SmolStr::new(name))
    })
    .await;

    let owners = cache_a.owners_of(&key);
    assert_eq!(owners.len(), 3);
    assert!(
        ranks_ahead(&owners, donors.b.node_id(), donors.c.node_id()),
        "a asks b before c"
    );
    let _ = outcomes(&snapshotter);
    assert_eq!(
        cache_a.fetch(&key).await.expect("local"),
        Some(value_of(key))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("local", 1)]));
    assert!(
        donors.cache_b.shard.is_cold_part(part_of(key)),
        "b holds the part cold"
    );
    assert_eq!(donors.cache_c.get(&key).await, Some(value_of(key)));

    cache_a.close().await;
    a.shutdown().await;
    donors.down().await;
}

/// The counter `name` summed over the series of `seen` that carry `label`.
pub(super) fn counter_total(seen: &[SeriesSnapshot], name: &str, label: (&str, &str)) -> u64 {
    seen.iter()
        .filter(|(key, ..)| {
            key.key().name() == name && key.key().labels().any(|l| (l.key(), l.value()) == label)
        })
        .map(|(.., value)| match value {
            DebugValue::Counter(n) => *n,
            _ => 0,
        })
        .sum()
}

/// `config` for a joiner whose pull has as long as the test waits for the
/// joiner to warm: a joiner that warms inside that wait does so on one pull,
/// with no part credited twice and no part served for want of a pull.
fn with_one_pull(config: ClusterConfig) -> ClusterConfig {
    config.with(|c| c.state_transfer_budget = CONVERGE)
}

/// The pulls of `cache` that ran out their budget, among `seen`.
fn pull_timeouts(seen: &[SeriesSnapshot], cache: &str) -> u64 {
    counter_total(
        seen,
        "sundog_rebalance_pull_timeouts_total",
        ("cache", cache),
    )
}

/// A node `b` that owns every part of its `Mode::Distributed` cache alone,
/// holds one entry in RAM and spills the rest under `dir`, and has warmed. A
/// lone node's warm-up waits for a peer and would pull from the next one to
/// join, so `b` warms against a second node, which then closes its cache: `b`
/// pulls nothing from a later joiner. Returns `b`, its cache and the second
/// node.
async fn warmed_lone_donor(
    name: &'static str,
    config: &ClusterConfig,
    dir: &Path,
) -> (Cluster, Cache<u32, String>, Cluster) {
    let spill = SpillConfig::new(dir, 1 << 20).region_bytes(4096);
    warmed_lone_donor_over(name, config, spill).await
}

/// [`warmed_lone_donor`] with `b` spilling as `spill` says.
async fn warmed_lone_donor_over(
    name: &'static str,
    config: &ClusterConfig,
    spill: SpillConfig,
) -> (Cluster, Cache<u32, String>, Cluster) {
    let b = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(config.clone())
        .build()
        .await
        .expect("b builds");
    let cache_b = b
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .max_capacity(1)
        .spill(spill)
        .open()
        .await
        .expect("b opens");
    let warmer = Cluster::builder(name)
        .seeds([b.local_gossip_addr()])
        .config(config.clone())
        .build()
        .await
        .expect("the warmer builds");
    wait_for_peer_count(&warmer, 1).await;
    let warmer_cache = warmer
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("the warmer opens");
    wait_until(CONVERGE, "b and the warmer warm up", async || {
        b.is_warm(&SmolStr::new(name)) && warmer.is_warm(&SmolStr::new(name))
    })
    .await;
    warmer_cache.close().await;
    wait_until(CONVERGE, "b owns every part alone", async || {
        cache_b.owners_of(&0).len() == 1
    })
    .await;
    (b, cache_b, warmer)
}

/// Two owners, so both nodes own every part, and `b` is the only donor the
/// joiner has. The stream that reads the damaged record ends without vouching
/// for its part, `b` declines the part as cold from then on, and the joiner
/// serves what landed.
#[tokio::test]
async fn a_joiner_whose_only_donor_drops_a_damaged_record_serves_what_landed() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-damaged-only-donor";
    let dir = spill_dir(name);
    let config = without_repair(patient_config());
    let (b, cache_b, warmer) = warmed_lone_donor(name, &config, &dir).await;
    let first = 0;
    let second = (1..u32::MAX)
        .find(|&k| part_of(k) == part_of(first))
        .expect("a key in the same part");
    // Stored through the peer-apply path, which queues no fan-out: the
    // fan-out of a local write reads its record back, and one that runs
    // after the corruption can find the damage ahead of the pull.
    let key = hold_spilled(&cache_b, b.node_id(), &[first, second]).await[0];
    let kept = first + second - key;
    corrupt_on_disk(&dir, &value_of(key));
    let _ = snapshotter.snapshot();

    let a = Cluster::builder(name)
        .seeds([b.local_gossip_addr()])
        .config(with_one_pull(config))
        .build()
        .await
        .expect("a builds");
    wait_for_peer_count(&a, 2).await;
    assert!(
        !cache_b.shard.is_cold_part(part_of(key)),
        "b donates the part"
    );
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("a opens");
    wait_until(
        CONVERGE,
        "b's stream drops the damaged record",
        async || cache_b.shard.is_cold_part(part_of(key)),
    )
    .await;
    wait_until(CONVERGE, "a warms up", async || {
        a.is_warm(&SmolStr::new(name))
    })
    .await;

    assert_eq!(cache_a.owners_of(&key).len(), 2);
    assert!(
        !cache_a.shard.is_cold_part(part_of(key)),
        "a serves the part"
    );
    let seen = snapshotter.snapshot().into_vec();
    assert_eq!(
        counter_total(&seen, "sundog_spill_reads_total", ("outcome", "corrupt")),
        1,
        "one read finds the damage"
    );
    assert_eq!(pull_timeouts(&seen, name), 0, "one pull settles every part");
    // `a` pulls every part. The stream that ends unfinished credits only the
    // parts whose `StBucketDone` `a` reads before the connection breaks, a
    // count that varies run to run; the rest are settled, not credited. `b`
    // counts nothing of that stream as served.
    let parts = u64::try_from(PART_SPACE).expect("the part count fits");
    let pulled_in = counter_total(&seen, "sundog_rebalance_parts_total", ("direction", "in"));
    assert!(pulled_in < parts, "{pulled_in} of {parts} parts credited");
    assert_eq!(
        counter_total(
            &seen,
            "sundog_rebalance_parts_total",
            ("direction", "served")
        ),
        0
    );

    // `kept` lands by the stream or by anti-entropy with the cold donor.
    assert_eq!(
        cache_a.fetch(&kept).await.expect("local"),
        Some(value_of(kept))
    );
    assert_eq!(outcomes(&snapshotter), counted(&[("local", 1)]));
    // `a` owns the part warm, so its own miss answers.
    assert_eq!(cache_a.fetch(&key).await.expect("local"), None);
    assert_eq!(outcomes(&snapshotter), counted(&[("local", 1)]));

    assert!(
        cache_b.shard.is_cold_part(part_of(key)),
        "no repair runs, so b holds the part cold"
    );
    assert_eq!(cache_b.fetch(&key).await.expect("a answers"), None);
    assert_eq!(outcomes(&snapshotter), counted(&[("miss", 1)]));

    cache_a.close().await;
    cache_b.close().await;
    a.shutdown().await;
    warmer.shutdown().await;
    b.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two owners, so `b` is the only donor the joiner has, and `b` cannot read
/// a key it holds. The pull never vouches for the key's part, so it runs out
/// its budget inside `open`. Anti-entropy is off, so no round carries the key
/// and no warm-up gives up: until the disk reads the part stays cold, and once
/// it does only a pull can bring the key.
#[cfg(not(feature = "sim"))]
#[tokio::test]
async fn a_key_its_only_donor_cannot_read_during_a_pull_keeps_the_joiners_part_cold_until_the_disk_reads()
 {
    only_donor_cannot_read_a_key_during_a_pull("cache-it-unreadable-only-donor", false).await;
}

/// The same where the donor keeps no key for a spilled entry, so its listing
/// for the pull lacks the key whose record it cannot read.
#[cfg(not(feature = "sim"))]
#[tokio::test]
async fn a_key_its_only_donor_cannot_list_during_a_pull_keeps_the_joiners_part_cold_until_the_disk_reads()
 {
    only_donor_cannot_read_a_key_during_a_pull("cache-it-unlisted-only-donor", true).await;
}

/// Runs a joiner against its only donor while the donor's disk fails, then
/// while it reads. `keyless` turns the donor's fingerprint index on.
#[cfg(not(feature = "sim"))]
#[allow(clippy::too_many_lines, reason = "one walk-through of one joiner")]
async fn only_donor_cannot_read_a_key_during_a_pull(name: &'static str, keyless: bool) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let dir = spill_dir(name);
    let config = without_repair(patient_config());
    let spill = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(keyless);
    let (b, cache_b, warmer) = warmed_lone_donor_over(name, &config, spill).await;
    // Stored through the peer-apply path, which queues no fan-out: `b` reads
    // the spilled one off disk only to serve the joiner.
    let key = hold_spilled(&cache_b, b.node_id(), &[1, 2]).await[0];
    cache_b.shard.debug_fail_spill_reads(true);
    let _ = snapshotter.snapshot();

    let a = Cluster::builder(name)
        .seeds([b.local_gossip_addr()])
        .config(config)
        .build()
        .await
        .expect("a builds");
    wait_for_peer_count(&a, 2).await;
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("a opens");

    assert!(!a.is_warm(&SmolStr::new(name)), "no pull lands");
    assert!(cache_a.shard.is_cold_part(part_of(key)));
    let got = cache_a.fetch(&key).await;
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "neither owner can answer: {got:?}"
    );
    let seen = snapshotter.snapshot().into_vec();
    assert_eq!(pull_timeouts(&seen, name), 0, "no warm-up gave up");
    assert_eq!(
        counter_total(
            &seen,
            "sundog_rebalance_parts_total",
            ("direction", "served")
        ),
        0,
        "b counts no unfinished stream as served"
    );
    assert!(
        counter_total(&seen, "sundog_spill_reads_total", ("outcome", "io_error")) >= 1,
        "the donor's read failed"
    );
    // With no key in memory, only a read that works names the key.
    let key_bytes = encode_key(&key).expect("u32 encodes");
    let held = matches!(
        cache_b.shard.local_record(&key_bytes).1,
        LocalRecord::Live { spilled: true, .. }
    );
    assert_eq!(held, !keyless);
    assert!(!cache_b.shard.is_cold_part(part_of(key)));

    cache_b.shard.debug_fail_spill_reads(false);
    wait_until(
        CONVERGE,
        "a pull carries the key and a warms up",
        async || a.is_warm(&SmolStr::new(name)) && cache_a.get_sync(&key) == Some(value_of(key)),
    )
    .await;
    let seen = snapshotter.snapshot().into_vec();
    assert_eq!(pull_timeouts(&seen, name), 0, "a pull lands");

    cache_a.close().await;
    cache_b.close().await;
    a.shutdown().await;
    warmer.shutdown().await;
    b.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Three owners, so every node owns every part. `b` ranks ahead of `c` for
/// the key it holds spilled and cannot read, so a joiner asks `b` for that
/// part first. `c` counts the part as cold until a read on `b` has failed, so
/// it donates no group holding the part ahead of `b`. Anti-entropy is off, so
/// the key reaches the joiner by a pull.
#[cfg(not(feature = "sim"))]
#[tokio::test]
async fn a_joiner_takes_a_key_its_first_donor_cannot_read_from_another_owner() {
    first_donor_cannot_read_a_key("cache-it-unreadable-donor", false).await;
}

/// The same where the first donor keeps no key for a spilled entry.
#[cfg(not(feature = "sim"))]
#[tokio::test]
async fn a_joiner_takes_a_key_its_first_donor_cannot_list_from_another_owner() {
    first_donor_cannot_read_a_key("cache-it-unlisted-donor", true).await;
}

/// Runs a joiner whose first donor for a key cannot read it. `keyless` turns
/// that donor's fingerprint index on.
#[cfg(not(feature = "sim"))]
async fn first_donor_cannot_read_a_key(name: &'static str, keyless: bool) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let config = without_repair(patient_config());
    let mode = Mode::Distributed {
        owners: std::num::NonZeroU8::new(3).expect("three is not zero"),
    };
    let donors = Donors::start_in(name, config.clone(), mode, keyless).await;
    let key = donors.spill_a_key_on_b().await;
    donors.cache_b.shard.debug_fail_spill_reads(true);
    let residency_c = donors
        .cache_c
        .shard
        .residency()
        .expect("a distributed cache has a residency set");
    residency_c.mark_cold(&[part_of(key)]);
    let _ = snapshotter.snapshot();

    let a = Cluster::builder(name)
        .seeds([donors.b.local_gossip_addr()])
        .config(config)
        .build()
        .await
        .expect("a builds");
    wait_for_peer_count(&a, 2).await;
    let mut seen: Vec<SeriesSnapshot> = Vec::new();
    let opening = a.cache::<u32, String>(name).mode(mode).open();
    let unmarking = async {
        wait_until(CONVERGE, "a read on b fails", async || {
            seen.extend(snapshotter.snapshot().into_vec());
            counter_total(&seen, "sundog_spill_reads_total", ("outcome", "io_error")) >= 1
        })
        .await;
        residency_c.mark_serving(&[part_of(key)]);
    };
    let (opened, ()) = tokio::join!(opening, unmarking);
    let cache_a = opened.expect("a opens");
    wait_until(CONVERGE, "a warms up", async || {
        a.is_warm(&SmolStr::new(name))
    })
    .await;

    let owners = cache_a.owners_of(&key);
    assert_eq!(owners.len(), 3);
    assert!(
        ranks_ahead(&owners, donors.b.node_id(), donors.c.node_id()),
        "a asks b before c"
    );
    assert_eq!(cache_a.get_sync(&key), Some(value_of(key)));
    seen.extend(snapshotter.snapshot().into_vec());
    assert_eq!(pull_timeouts(&seen, name), 0, "a pull lands");
    assert!(!donors.cache_b.shard.is_cold_part(part_of(key)));
    let key_bytes = encode_key(&key).expect("u32 encodes");
    assert_still_spilled_on(&donors.cache_b, &key_bytes, keyless);

    cache_a.close().await;
    a.shutdown().await;
    donors.down().await;
}

/// Asserts that `donor`, whose disk fails, still holds the spilled entry of
/// `key_bytes`. With `keyless`, its fingerprint index keeps no key in memory,
/// so the entry shows only once the disk reads again.
fn assert_still_spilled_on(donor: &Cache<u32, String>, key_bytes: &bytes::Bytes, keyless: bool) {
    if keyless {
        assert_eq!(
            donor.shard.local_record(key_bytes).1,
            LocalRecord::Unreadable
        );
        donor.shard.debug_fail_spill_reads(false);
    }
    assert!(matches!(
        donor.shard.local_record(key_bytes).1,
        LocalRecord::Live { spilled: true, .. }
    ));
}

/// The exception to a donor holding a part back: with no other donor, a
/// warm-up that gives up on missed pulls serves the part without the key its
/// donor cannot read. The disk fails for the whole test, so no pull or
/// anti-entropy round ever carries the key.
#[cfg(not(feature = "sim"))]
#[tokio::test]
async fn a_joiner_whose_only_donor_never_reads_a_key_serves_without_it_once_the_warm_up_gives_up() {
    only_donor_never_reads_a_key("cache-it-unreadable-give-up", false).await;
}

/// The same where the donor keeps no key for a spilled entry.
#[cfg(not(feature = "sim"))]
#[tokio::test]
async fn a_joiner_whose_only_donor_never_lists_a_key_serves_without_it_once_the_warm_up_gives_up() {
    only_donor_never_reads_a_key("cache-it-unlisted-give-up", true).await;
}

/// Runs a joiner until its warm-up gives up on a donor that never reads one
/// key. `keyless` turns the donor's fingerprint index on.
#[cfg(not(feature = "sim"))]
async fn only_donor_never_reads_a_key(name: &'static str, keyless: bool) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let dir = spill_dir(name);
    let config = patient_config();
    let spill = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(keyless);
    let (b, cache_b, warmer) = warmed_lone_donor_over(name, &config, spill).await;
    let key = hold_spilled(&cache_b, b.node_id(), &[1, 2]).await[0];
    cache_b.shard.debug_fail_spill_reads(true);
    let _ = snapshotter.snapshot();

    let a = Cluster::builder(name)
        .seeds([b.local_gossip_addr()])
        .config(config)
        .build()
        .await
        .expect("a builds");
    wait_for_peer_count(&a, 2).await;
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("a opens");
    // The warm-up runs three pulls of `state_transfer_budget` each before it
    // gives up.
    wait_until(CONVERGE * 2, "the warm-up gives up", async || {
        a.is_warm(&SmolStr::new(name))
    })
    .await;

    let seen = snapshotter.snapshot().into_vec();
    assert_eq!(pull_timeouts(&seen, name), 1, "the warm-up gave up");
    assert!(!cache_a.shard.is_cold_part(part_of(key)));
    assert_eq!(cache_a.get_sync(&key), None);
    assert_eq!(cache_a.fetch(&key).await.expect("local"), None);
    let key_bytes = encode_key(&key).expect("u32 encodes");
    assert_still_spilled_on(&cache_b, &key_bytes, keyless);

    cache_a.close().await;
    cache_b.close().await;
    a.shutdown().await;
    warmer.shutdown().await;
    b.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
