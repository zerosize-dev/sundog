//! A `fetch` or `fetch_many` of a key spilled here whose value cannot be read asks the key's
//! other owners instead of answering from this node's copy.

use std::path::{Path, PathBuf};

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::fetch_many_driver::{
    Rig, Say, all, asked_of, node, sorted, unavailable, values, view_of,
};
use super::*;

/// A fresh spill directory.
fn spill_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "sundog-cache-fetch-unreadable-{label}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn value_of(key: u32) -> String {
    format!("the value written for key {key}")
}

/// Flips one byte of `value`'s encoding in the only file under `dir` that
/// holds it, so its record fails its checksum.
fn corrupt_on_disk(dir: &Path, value: &str) {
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
fn spilling_shard(name: &str, node: NodeId, dir: &Path) -> Shard<u32, String> {
    Shard::<u32, String>::new(SmolStr::new(name), Mode::distributed(), node, 1, None, None)
        .with_spill(&SpillConfig::new(dir, 1 << 20).region_bytes(4096))
        .expect("tier opens")
}

/// How long a rig waits for the spill flusher to resolve what evictions
/// handed it.
const SPILL_WAIT: Duration = Duration::from_secs(10);

/// Stores `keys` in `cache`'s shard as records of `node`, and leaves exactly
/// one of them resident. Returns the spilled ones, ascending.
async fn hold_spilled(cache: &Cache<u32, String>, node: NodeId, keys: &[u32]) -> Vec<u32> {
    let records = keys
        .iter()
        .map(|&key| test_record(key, &value_of(key), node))
        .collect();
    ShardOps::apply_remote_batch(cache.shard.as_ref(), records).await;
    leave_one_resident(cache, keys).await
}

/// Waits until `cache`'s shard has no eviction hand-off in flight and at
/// most one of `keys` resident, and reads the last key back when none is.
/// Returns the spilled keys, ascending: all of `keys` but one.
///
/// A write's eviction and the flusher's capacity retry each evict for the
/// overage they read, so writes into room for one entry can leave every key
/// on disk and that room free. A disk read then promotes its key into it.
async fn leave_one_resident(cache: &Cache<u32, String>, keys: &[u32]) -> Vec<u32> {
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
        async || settled() && spilled().len() >= keys.len() - 1,
    )
    .await;
    if spilled().len() == keys.len() {
        let back = *keys.last().expect("at least one key");
        wait_until(
            SPILL_WAIT,
            "a disk read promotes the last key",
            async || cache.get(&back).await.is_some() && cache.get_sync(&back).is_some(),
        )
        .await;
        wait_until(
            SPILL_WAIT,
            "the promotion's hand-offs resolve",
            async || settled(),
        )
        .await;
    }
    let spilled = sorted(spilled());
    assert_eq!(spilled.len(), keys.len() - 1, "exactly one key is resident");
    spilled
}

/// The first `n` keys whose part this node owns with `other` under `view`.
fn keys_shared_with(view: &OwnershipView, other: NodeId, n: usize) -> Vec<u32> {
    (0..2_000_000u32)
        .filter(|&key| view.owns(part_of(key)) && view.owners_of(part_of(key)).contains(&other))
        .take(n)
        .collect()
}

/// A rig whose cache holds `count` keys, all of them owned by this node and
/// `0xb`, and all but one spilled. The clock is paused once they are.
async fn spilling_rig(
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
async fn leave_one_resident_reads_a_key_back_when_every_key_spilled() {
    let label = "every-key-spilled";
    let cluster = Cluster::builder(label)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node builds");
    let me = cluster.node_id();
    let view = view_of(me, &[0xb], 2);
    let keys = keys_shared_with(&view, node(0xb), 4);
    let (held, extra) = keys.split_at(3);
    let dir = spill_dir(label);
    let shard = spilling_shard(label, me, &dir);
    let (cache, _residency, _views) = cache_over(&cluster, shard, &view);
    hold_spilled(&cache, me, held).await;
    // One more write takes the only room, so every key of `held` is on disk.
    let record = test_record(extra[0], &value_of(extra[0]), me);
    ShardOps::apply_remote_batch(cache.shard.as_ref(), vec![record]).await;
    wait_until(
        SPILL_WAIT,
        "the write spills the resident key",
        async || held.iter().all(|key| cache.get_sync(key).is_none()),
    )
    .await;

    let spilled = leave_one_resident(&cache, held).await;

    assert_eq!(spilled, &held[..2]);
    assert_eq!(cache.get_sync(&held[2]), Some(value_of(held[2])));
    for key in &spilled {
        assert_eq!(cache.get_sync(key), None, "key {key} stays on disk");
    }
    cluster.shutdown().await;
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
            &mut attempts,
        )
        .await;
    assert!(
        matches!(answer, Err(CacheError::FetchUnavailable { .. })),
        "the dropped entry is no warm miss to answer with"
    );
    assert!(attempts > 1, "b is asked again under the fresh view");
    assert_eq!(
        cache_a.fetch(&key).await.expect("local"),
        None,
        "a later fetch finds a key the node does not hold, in a warm part"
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
