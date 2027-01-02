//! Invalidations, writes, fills and panics that meet a spilled entry kept
//! without its key.

use std::sync::atomic::{AtomicBool, Ordering};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::fetch_unreadable::corrupt_on_disk;
use super::*;
use crate::Origin;
use crate::explain::{LocalRecord, ReadSource};
use crate::hlc::Hlc;
use crate::store::{ConflictResolver, PartId, RecordView, ShardOps, Winner};

fn dir(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "sundog-cache-spill-drops-{label}-{}-{}",
        std::process::id(),
        now_ms()
    ))
}

/// A cluster of one node.
async fn lone(name: &str) -> Cluster {
    Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("build succeeds")
}

fn tier(dir: &std::path::Path) -> SpillConfig {
    SpillConfig::new(dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true)
}

/// Writes key 1 and then key 2 to a cache that holds one entry, and waits for
/// key 1 to leave RAM for a cold row.
async fn spill_first(cache: &Cache<u32, String>) {
    cache.insert(1, "one".to_string()).await.expect("insert");
    cache.insert(2, "two".to_string()).await.expect("insert");
    wait_until(Duration::from_secs(10), "key 1 spills", async || {
        !cache.shard.debug_cold_locs(&1).is_empty()
    })
    .await;
}

/// A version stamped by another node now.
fn peer_version() -> Hlc {
    Hlc {
        wall_ms: now_ms() + 1_000,
        logical: 0,
        node: NodeId::from(99u64),
    }
}

#[tokio::test]
async fn a_load_held_across_a_peer_invalidation_of_an_unreadable_entry_stores_nothing() {
    let dir = dir("load");
    let cluster = lone("cache-it-spill-drops-load").await;
    let cache = cluster
        .cache::<u32, String>("sessions")
        .mode(Mode::Replicated)
        .max_capacity(1)
        .spill(tier(&dir))
        .open()
        .await
        .expect("open succeeds");
    spill_first(&cache).await;
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    // Every lookup fails, so the loader runs.
    cache.shard.debug_fail_spill_reads(true);
    let load = tokio::spawn({
        let cache = cache.clone();
        async move {
            cache
                .get_or_load(&1, async |_| {
                    let _ = entered_tx.send(());
                    let _ = release_rx.await;
                    Ok::<_, std::io::Error>("loaded".to_string())
                })
                .await
        }
    });
    entered_rx.await.expect("the loader runs");

    let key = encode_key(&1u32).expect("encodes");
    ShardOps::invalidate(&*cache.shard, key, peer_version()).await;
    assert_eq!(cache.shard.debug_cold_locs(&1), [], "the entry is dropped");
    cache.shard.debug_fail_spill_reads(false);
    release_tx.send(()).expect("the loader waits");

    assert_eq!(load.await.expect("joins").expect("loads"), "loaded");
    assert_eq!(cache.get(&1).await, None, "the loaded value is not stored");
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A merging resolver, under which a cache keeps no key for a spilled entry
/// that expires: it leaves no expiry tombstone.
struct Merging;

impl ConflictResolver for Merging {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.ver >= b.ver { Winner::A } else { Winner::B }
    }

    fn merges(&self) -> bool {
        true
    }
}

/// How long the entry [`spill_expired`] writes lives.
const LIFE: Duration = Duration::from_secs(2);

/// Writes key 1 with [`LIFE`] and then key 2 to a cache that holds one entry,
/// and waits for key 1 to leave RAM for a cold row and then to expire.
async fn spill_expired(cache: &Cache<u32, String>) {
    cache
        .insert_with_ttl(1, "one".to_string(), LIFE)
        .await
        .expect("insert");
    cache.insert(2, "two".to_string()).await.expect("insert");
    wait_until(Duration::from_secs(10), "key 1 spills", async || {
        !cache.shard.debug_cold_locs(&1).is_empty()
    })
    .await;
    tokio::time::sleep(LIFE).await;
    let _ = cache.shard.debug_take_read_threads();
}

/// How many fresh caches a test of an expired row tries. A sweep takes a
/// lapsed row too, and an operation after one meets nothing.
const ATTEMPTS: u32 = 5;

#[tokio::test]
async fn a_peer_put_or_a_load_lands_over_an_expired_entry_that_cannot_be_read() {
    for (label, load) in [("put", false), ("load", true)] {
        let mut met = false;
        for attempt in 0..ATTEMPTS {
            let dir = dir(&format!("{label}-{attempt}"));
            let cluster = lone(&format!("cache-it-spill-drops-{label}")).await;
            let cache = cluster
                .cache::<u32, String>("sessions")
                .mode(Mode::Replicated)
                .max_capacity(1)
                .resolver(Arc::new(Merging))
                .spill(tier(&dir))
                .open()
                .await
                .expect("open succeeds");
            spill_expired(&cache).await;
            cache.shard.debug_fail_spill_reads(true);
            if load {
                let got = cache
                    .get_or_load(&1, async |_| Ok::<_, std::io::Error>("new".to_string()))
                    .await
                    .expect("loads");
                assert_eq!(got, "new");
            } else {
                let record = WireRecord {
                    key: encode_key(&1u32).expect("encodes"),
                    value: Some(bytes::Bytes::from(
                        postcard::to_stdvec("new").expect("encodes"),
                    )),
                    ver: peer_version(),
                    expires_at_ms: None,
                };
                let applied =
                    ShardOps::apply_remote_batch_counted(&*cache.shard, vec![record]).await;
                assert_eq!((applied.accepted, applied.unreadable), (1, 0));
            }
            // A record read says the operation met the row.
            met = !cache.shard.debug_take_read_threads().is_empty();
            cache.shard.debug_fail_spill_reads(false);

            assert_eq!(cache.get(&1).await.as_deref(), Some("new"), "{label}");
            cluster.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
            if met {
                break;
            }
        }
        assert!(met, "{label} meets the expired row");
    }
}

#[tokio::test]
async fn invalidate_local_over_an_expired_entry_of_no_use_marks_no_part_damaged() {
    for (label, damaged) in [("failing", false), ("damaged", true)] {
        let mut met = false;
        for attempt in 0..ATTEMPTS {
            let dir = dir(&format!("inval-{label}-{attempt}"));
            let cluster = lone(&format!("cache-it-spill-drops-inval-{label}")).await;
            let cache = cluster
                .cache::<u32, String>("sessions")
                .mode(Mode::distributed())
                .max_capacity(1)
                .resolver(Arc::new(Merging))
                .spill(tier(&dir))
                .open()
                .await
                .expect("open succeeds");
            spill_expired(&cache).await;
            if damaged {
                corrupt_on_disk(&dir, "one");
            } else {
                cache.shard.debug_fail_spill_reads(true);
            }

            cache.invalidate_local(&1).await;
            // Read with no await after the removal, so no pull has run since.
            let marked = cache
                .shard
                .residency()
                .expect("a distributed cache")
                .damaged_parts()
                .contains(PartId::of_key(&encode_key(&1u32).expect("encodes")));
            met = !cache.shard.debug_take_read_threads().is_empty();

            assert!(!marked, "{label}: the entry was dead");
            assert_eq!(cache.shard.debug_cold_locs(&1), [], "{label}");
            cluster.shutdown().await;
            let _ = std::fs::remove_dir_all(&dir);
            if met {
                break;
            }
        }
        assert!(met, "{label} meets the expired row");
    }
}

#[tokio::test]
async fn a_panicking_weigher_over_a_spilled_entry_leaves_one_entry_for_the_key() {
    let dir = dir("panic");
    let cluster = lone("cache-it-spill-drops-panic").await;
    let armed = Arc::new(AtomicBool::new(false));
    let weighs = Arc::clone(&armed);
    let cache = cluster
        .cache::<u32, String>("sessions")
        .max_capacity(1)
        .weigher(move |_: &u32, _: &String| {
            assert!(!weighs.load(Ordering::Relaxed), "the weigher panics");
            1
        })
        .spill(tier(&dir))
        .open()
        .await
        .expect("open succeeds");
    spill_first(&cache).await;
    let held = cache.shard.debug_cold_locs(&1);
    armed.store(true, Ordering::Relaxed);

    let outcome = tokio::spawn({
        let cache = cache.clone();
        async move { cache.insert(1, "again".to_string()).await }
    })
    .await;

    assert!(outcome.is_err_and(|err| err.is_panic()));
    armed.store(false, Ordering::Relaxed);
    assert_eq!(cache.shard.debug_cold_locs(&1), held);
    // One entry stands for the key, so one removal takes it all.
    cache.invalidate_local(&1).await;
    assert_eq!(cache.get(&1).await, None);
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_delete_of_an_unreadable_entry_holds_after_reads_recover() {
    for (label, mode) in [
        ("distributed", Mode::distributed()),
        ("replicated", Mode::Replicated),
    ] {
        let dir = dir(&format!("peer-delete-{label}"));
        let cluster = lone(&format!("cache-it-spill-drops-peer-delete-{label}")).await;
        let cache = cluster
            .cache::<u32, String>("sessions")
            .mode(mode)
            .max_capacity(1)
            .spill(tier(&dir))
            .open()
            .await
            .expect("open succeeds");
        spill_first(&cache).await;
        let mut events = cache.events();
        let key = encode_key(&1u32).expect("encodes");
        cache.shard.debug_fail_spill_reads(true);

        let put = WireRecord {
            key: key.clone(),
            value: Some(bytes::Bytes::from(
                postcard::to_stdvec("theirs").expect("encodes"),
            )),
            ver: peer_version(),
            expires_at_ms: None,
        };
        let applied = ShardOps::apply_remote_batch_counted(&*cache.shard, vec![put]).await;
        assert_eq!((applied.accepted, applied.unreadable), (0, 1), "{label}");
        assert!(!cache.shard.debug_cold_locs(&1).is_empty(), "{label}");

        let delete = WireRecord {
            key,
            value: None,
            ver: peer_version(),
            expires_at_ms: None,
        };
        let applied =
            ShardOps::apply_remote_batch_counted(&*cache.shard, vec![delete.clone()]).await;
        cache.shard.debug_fail_spill_reads(false);

        assert_eq!((applied.accepted, applied.unreadable), (1, 0), "{label}");
        assert_eq!(cache.shard.debug_cold_locs(&1), [], "{label}");
        let event = events.try_recv().expect("the delete is announced");
        assert!(
            matches!(
                event,
                Event::Removed {
                    key: 1,
                    origin: Origin::Remote(node)
                } if node == delete.ver.node
            ),
            "{label}: {event:?}"
        );
        assert_eq!(cache.get(&1).await, None, "{label}");
        let explained = cache.explain(&1).await.expect("explains");
        assert!(
            matches!(
                explained.local,
                LocalRecord::Tombstone { version } if version == delete.ver
            ),
            "{label}: {:?}",
            explained.local
        );

        cluster.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn explain_of_an_unreadable_keyless_entry_says_so_and_fetch_misses() {
    let dir = dir("explain");
    let cluster = lone("cache-it-spill-drops-explain").await;
    let cache = cluster
        .cache::<u32, String>("sessions")
        .mode(Mode::Replicated)
        .max_capacity(1)
        .spill(tier(&dir))
        .open()
        .await
        .expect("open succeeds");
    spill_first(&cache).await;
    cache.shard.debug_fail_spill_reads(true);

    let explained = cache.explain(&1).await.expect("explains");
    assert_eq!(explained.local, LocalRecord::Unreadable);
    assert_eq!(explained.source, ReadSource::Local { hit: false });
    assert_eq!(cache.fetch(&1).await.expect("a local read"), None);

    cache.close().await;
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_close_with_queued_hand_offs_counts_no_cold_entry_gone() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let dir = dir("close-queued");
    let cluster = lone("cache-it-spill-drops-close-queued").await;
    // The flusher starts paused, so every hand-off stays queued.
    crate::store::spill::START_FLUSHER_PAUSED.with(|paused| paused.set(true));
    let cache = cluster
        .cache::<u32, String>("sessions")
        .mode(Mode::Local)
        .max_capacity(3)
        .spill(tier(&dir).warm_reopen(true))
        .open()
        .await
        .expect("open succeeds");
    for key in 0..20 {
        cache
            .insert(key, format!("value-{key}"))
            .await
            .expect("insert");
    }
    let closing = tokio::spawn(cache.clone().close());
    wait_until(
        Duration::from_secs(10),
        "the checkpoint captures and waits for the flusher",
        async || cache.shard.debug_spill_checkpoint_runs() == 1,
    )
    .await;
    cache.shard.debug_resume_spill_flusher();
    closing.await.expect("the close ends");

    let stages: HashMap<String, u64> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == "sundog_spill_checkpoint_entries_total")
        .filter_map(|(key, _, _, value)| {
            let stage = key.key().labels().find(|label| label.key() == "stage")?;
            match value {
                DebugValue::Counter(n) => Some((stage.value().to_string(), n)),
                _ => None,
            }
        })
        .collect();
    let stage = |name: &str| stages.get(name).copied().unwrap_or(0);
    assert_eq!(stage("dropped_gone"), 0, "{stages:?}");
    assert!(stage("dropped_version_changed") > 0, "{stages:?}");
    assert_eq!(stage("snapshot"), 20, "{stages:?}");

    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
