//! Writes, removals, invalidations and fills of a key the spill tier keeps
//! no entry for: each orders itself against the record on disk, and says what
//! it does when that record cannot be read.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tracing_subscriber::layer::SubscriberExt as _;

use serde::Deserialize;

use super::super::merging::SumResolver;
use super::cold::{
    assert_counts, cold_shard, cold_shard_in, collide, hash, row, settled, spill_all, value,
    ver_on_disk,
};
use super::unreadable::Warnings;
use super::*;
use crate::cluster::state_transfer::{DonorResult, pull_buckets_from_donor};
use crate::error::CodecError;
use crate::explain::LocalRecord;
use crate::net::{AckVeto, BucketStreamItem};
use crate::store::engine::{ColdRead, stripe_index_from_hash};
use crate::store::load::Fill;
use crate::store::refresh::{RefreshRequest, RefreshTally};
use crate::store::shard_spill::SpilledRead;
use crate::store::{Loader, Ttl};
use crate::wire::WireRecord;

/// The tier under `shard`.
fn tier<V>(shard: &Shard<u32, V>) -> Arc<SpillTier>
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    Arc::clone(shard.engine.spill().expect("a tier"))
}

/// A peer's put of `value` for `key` at `ver`.
fn peer_put<V: Serialize>(key: u32, value: &V, ver: Hlc) -> WireRecord {
    WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(
            postcard::to_stdvec(value).expect("test value encodes"),
        )),
        ver,
        expires_at_ms: None,
    }
}

/// A peer's removal of `key` at `ver`.
fn peer_removal(key: u32, ver: Hlc) -> WireRecord {
    WireRecord {
        key: key_bytes(&key),
        value: None,
        ver,
        expires_at_ms: None,
    }
}

/// A version older than any write of the shard under test.
fn stale() -> Hlc {
    hlc(now_ms() - 5_000, 2)
}

/// A version newer than any write of the shard under test.
fn newer() -> Hlc {
    hlc(ahead_ms(), 2)
}

/// A `Mode::Local` shard of `V` under `resolver` whose entries all spill.
fn merging_shard<V>(label: &str, resolver: Arc<dyn ConflictResolver>) -> (Shard<u32, V>, PathBuf)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, V>::new(
        SmolStr::new(label),
        Mode::Local,
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_resolver(resolver)
    .with_spill(&cfg)
    .expect("tier opens");
    (shard, dir)
}

/// Waits for the only key written to `shard`, `key`, to get its cold row.
async fn spilled<V>(shard: &Shard<u32, V>, key: u32)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_pending_spill_weight() == 0
                && !shard
                    .engine
                    .debug_cold_rows(hash_key_bytes(&key_bytes(&key)))
                    .is_empty()
        })
        .await,
        "key {key} has a cold row"
    );
}

#[tokio::test]
async fn an_lww_overwrite_of_a_cold_key_swaps_the_digest_once() {
    let (shard, dir) = cold_shard("mut-overwrite", 0);
    spill_all(&shard, [1]).await;
    let before = shard.engine.digests();

    shard.insert(1, "second".to_string()).await.expect("insert");
    settled(&shard).await;

    assert_ne!(shard.engine.digests(), before);
    assert_eq!(shard.engine.debug_cold_rows(hash(1)).len(), 1);
    assert_eq!(shard.engine.debug_spilled_slab_entries(), 0);
    assert_counts(&shard, 1);
    assert_eq!(shard.get(&1).await.as_deref(), Some("second"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_stale_peer_write_is_rejected_against_the_disk_version_and_the_row_stays() {
    let (shard, dir) = cold_shard("mut-stale", 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let digests = shard.engine.digests();

    let applied = ShardOps::apply_remote_batch_counted(
        &*shard,
        vec![peer_put(1, &"old".to_string(), stale())],
    )
    .await;

    assert_eq!(applied.unreadable, 0);
    assert_eq!(row(&shard, 1), Some(held), "the row is as it was");
    assert_eq!(shard.engine.digests(), digests);
    assert_counts(&shard, 1);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_remove_of_a_cold_key_leaves_a_tombstone_and_no_row() {
    let (shard, dir) = cold_shard("mut-remove", 0);
    spill_all(&shard, [1]).await;

    shard.remove(&1).await.expect("remove");

    assert_eq!(row(&shard, 1), None);
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_counts(&shard, 0);
    assert_eq!(shard.get(&1).await, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_merge_against_a_cold_counter_folds_the_stored_value() {
    let delta = |node: u64, n| PnCounter::local_delta(WriterId::new(NodeId::from(node), 1), n);
    for (label, batch, total) in [
        ("mut-merge-plain", vec![delta(2, 4)], 7),
        ("mut-merge-folded", vec![delta(2, 4), delta(3, 5)], 12),
    ] {
        let (shard, dir) = merging_shard::<PnCounter>(label, Arc::new(PnCounterResolver));
        shard.insert(1, delta(1, 3)).await.expect("insert");
        spilled(&shard, 1).await;

        let records = batch
            .iter()
            .zip(0..)
            .map(|(delta, i)| peer_put(1, delta, hlc(ahead_ms() + i, 2)))
            .collect();
        let mut events = shard.events();
        ShardOps::apply_remote_batch_counted(&shard, records).await;

        // No pre-fold starts from nothing over the stored value, so each
        // record applies and publishes on its own.
        assert_eq!(
            std::iter::from_fn(|| events.try_recv().ok()).count(),
            batch.len(),
            "{label}"
        );
        let found = shard.get(&1).await.expect("the counter");
        assert_eq!(found.value(), total, "{label}");
        assert_eq!(shard.engine.live_entry_count(), 1);
        assert_eq!(shard.engine.debug_spilled_slab_entries(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A number whose stored bytes no longer decode once it is 13.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Unlucky(u32);

impl<'de> Deserialize<'de> for Unlucky {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match u32::deserialize(deserializer)? {
            13 => Err(serde::de::Error::custom("13 does not decode")),
            n => Ok(Self(n)),
        }
    }
}

#[tokio::test]
async fn an_undecodable_cold_value_is_dropped_by_a_merging_write() {
    let (shard, dir) = merging_shard::<Unlucky>("mut-undecodable", Arc::new(SumResolver));
    shard.insert(1, Unlucky(13)).await.expect("insert");
    spilled(&shard, 1).await;

    shard.insert(1, Unlucky(5)).await.expect("insert");

    assert_eq!(
        shard.get(&1).await,
        Some(Unlucky(5)),
        "nothing is summed in"
    );
    assert_eq!(shard.engine.live_entry_count(), 1);
    assert_eq!(shard.engine.tombstone_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn writing_one_of_two_colliding_keys_leaves_the_other() {
    let (shard, dir) = cold_shard("mut-collide", 0);
    let common = collide(&shard).await;

    shard.insert(1, "second".to_string()).await.expect("insert");
    settled(&shard).await;

    assert_eq!(shard.engine.live_entry_count(), 2);
    for (key, want) in [(1u32, "second".to_string()), (2, value(2))] {
        let read = shard.read_spilled_outcome(&key_bytes(&key), common).await;
        assert!(
            matches!(read, SpilledRead::Read(_, ref got, _) if *got == want),
            "key {key}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_write_with_a_failing_read_drops_a_colliding_row() {
    let (shard, dir) = cold_shard("mut-collide-failing", 0);
    let common = collide(&shard).await;
    // Neither record reads, so neither can be told from the written key's.
    tier(&shard).fail_next_reads(2);

    shard.insert(1, "second".to_string()).await.expect("insert");
    settled(&shard).await;

    assert_eq!(shard.engine.live_entry_count(), 1);
    assert_eq!(shard.get(&1).await.as_deref(), Some("second"));
    let read = shard.read_spilled_outcome(&key_bytes(&2u32), common).await;
    assert!(matches!(read, SpilledRead::Absent));
    assert_eq!(shard.engine.tombstone_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn invalidate_and_invalidate_local_drop_a_cold_key() {
    let (shard, dir) = cold_shard("mut-invalidate", 0);
    spill_all(&shard, [1, 2]).await;

    ShardOps::invalidate(&*shard, key_bytes(&1u32), stale()).await;
    assert!(row(&shard, 1).is_some(), "an older version changes nothing");

    ShardOps::invalidate(&*shard, key_bytes(&1u32), newer()).await;
    shard.invalidate_local(&2).await;

    assert_eq!(row(&shard, 1), None);
    assert_eq!(row(&shard, 2), None);
    assert_eq!(shard.engine.tombstone_count(), 0);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_counts(&shard, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_loader_fill_over_a_cold_key_counts_it_once() {
    let (shard, dir) = cold_shard("mut-loader", 0);
    spill_all(&shard, [1]).await;
    // The lookup cannot read the record, so the loader runs; the fill's own
    // read then finds the stored value and replaces it.
    tier(&shard).fail_next_reads(1);

    let got = shard
        .get_or_load(&1, async |_| Ok::<_, std::io::Error>("loaded".to_string()))
        .await
        .expect("loads");
    settled(&shard).await;

    assert_eq!(got, "loaded");
    assert_eq!(shard.engine.debug_cold_rows(hash(1)).len(), 1);
    assert_eq!(shard.engine.debug_spill_entries_count(), 1);
    assert_counts(&shard, 1);
    assert_eq!(shard.get(&1).await.as_deref(), Some("loaded"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_delete_with_a_failing_read_drops_the_row() {
    let (shard, dir) = cold_shard("mut-delete-failing", 0);
    spill_all(&shard, [1]).await;
    tier(&shard).fail_next_reads(1);

    shard.remove(&1).await.expect("remove");

    assert_eq!(row(&shard, 1), None);
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_counts(&shard, 0);
    assert_eq!(shard.get(&1).await, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_tombstone_with_a_failing_read_drops_the_row_as_an_invalidate_does() {
    let (shard, dir) = cold_shard_in("mut-peer-failing", Mode::Replicated, 0);
    spill_all(&shard, [1, 2]).await;
    let held = row(&shard, 1).expect("a row");

    tier(&shard).fail_next_reads(1);
    let put = peer_put(1, &"theirs".to_string(), newer());
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![put]).await;
    assert_eq!((applied.accepted, applied.unreadable), (0, 1));
    assert_eq!(row(&shard, 1), Some(held), "a put leaves the row");
    assert_eq!(shard.get(&1).await, Some(value(1)), "the kept row serves");
    settled(&shard).await;
    assert!(row(&shard, 1).is_some(), "the entry is on disk");
    let mut events = shard.events();
    tier(&shard).fail_next_reads(1);
    ShardOps::invalidate(&*shard, key_bytes(&1u32), stale()).await;

    assert_eq!(row(&shard, 1), None, "a miss is safe, a stale value is not");
    assert_eq!(shard.engine.tombstone_count(), 0);
    assert_counts(&shard, 1);
    let event = events.try_recv().expect("the drop is announced");
    assert!(
        matches!(
            event,
            Event::Removed {
                key: 1,
                origin: Origin::Remote(_)
            }
        ),
        "{event:?}"
    );
    assert_eq!(shard.get(&1).await, None);

    // Older than the stored version, which is not read.
    let delete = peer_removal(2, stale());
    tier(&shard).fail_next_reads(1);
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![delete.clone()]).await;

    assert_eq!((applied.accepted, applied.unreadable), (1, 0));
    assert_eq!(row(&shard, 2), None);
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_counts(&shard, 0);
    let event = events.try_recv().expect("the delete is announced");
    assert!(
        matches!(
            event,
            Event::Removed {
                key: 2,
                origin: Origin::Remote(node)
            } if node == delete.ver.node
        ),
        "{event:?}"
    );
    assert_eq!(shard.get(&2).await, None);
    let kb = key_bytes(&2u32);
    assert!(matches!(
        shard.local_record(&kb).1,
        LocalRecord::Tombstone { version } if version == delete.ver
    ));
    let listed = ShardOps::bucket_entries(&*shard, bucket_of(&kb)).await;
    assert!(
        listed
            .iter()
            .any(|entry| entry.key == kb && entry.version == delete.ver),
        "{listed:?}"
    );
    assert_eq!(
        ShardOps::records_for(&*shard, vec![kb]).await,
        std::slice::from_ref(&delete),
        "anti-entropy offers the delete"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_forwarded_delete_with_a_failing_read_is_answered_as_settled() {
    let (shard, dir) = cold_shard_in("mut-forward-delete", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let delete = peer_removal(1, newer());

    tier(&shard).fail_reads(true);
    let said =
        ShardOps::apply_forward_run_settling(&*shard, vec![delete.clone()], Vec::new()).await;
    tier(&shard).fail_reads(false);

    assert_eq!(said.settled, vec![delete.ver]);
    assert_eq!(said.refused, Vec::<Hlc>::new());
    assert_eq!(row(&shard, 1), None);
    assert_eq!(shard.get(&1).await, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn each_record_of_a_batch_over_an_unreadable_row_is_counted_by_its_own_kind() {
    let base = ahead_ms();
    let put = |wall: u64| peer_put(1, &format!("put-{wall}"), hlc(base + wall, 2));
    let delete = |wall: u64| peer_removal(1, hlc(base + wall, 2));
    // Each batch, then what is accepted and unread, which records are
    // answered and what the key reads as.
    let cases = [
        ("put-delete", vec![put(1), delete(2)], (1, 1), vec![2], None),
        (
            "delete-put",
            vec![delete(1), put(2)],
            (2, 0),
            vec![1, 2],
            Some(2),
        ),
        (
            "put-delete-put",
            vec![put(1), delete(2), put(3)],
            (2, 1),
            vec![2, 3],
            Some(3),
        ),
    ];
    for (label, batch, counts, answered, reads) in cases {
        for forwarded in [false, true] {
            let name = format!("mut-batch-{label}-{forwarded}");
            let (shard, dir) = cold_shard_in(&name, Mode::Replicated, 0);
            spill_all(&shard, [1]).await;
            tier(&shard).fail_reads(true);

            if forwarded {
                let said =
                    ShardOps::apply_forward_run_settling(&*shard, batch.clone(), Vec::new()).await;
                let want: Vec<Hlc> = answered.iter().map(|wall| hlc(base + wall, 2)).collect();
                assert_eq!(said.settled, want, "{name}");
                assert_eq!(said.refused, Vec::<Hlc>::new(), "{name}");
            } else {
                let applied = ShardOps::apply_remote_batch_counted(&*shard, batch.clone()).await;
                assert_eq!((applied.accepted, applied.unreadable), counts, "{name}");
            }
            tier(&shard).fail_reads(false);

            assert_eq!(
                shard.get(&1).await,
                reads.map(|wall| format!("put-{wall}")),
                "{name}"
            );
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

#[tokio::test]
async fn a_fill_or_reload_with_a_failing_read_keeps_the_row() {
    let (shard, dir) = cold_shard("mut-fill-failing", 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");

    tier(&shard).fail_reads(true);
    let got = shard
        .get_or_load(&1, async |_| Ok::<_, std::io::Error>("loaded".to_string()))
        .await
        .expect("loads");
    assert_eq!(got, "loaded", "the caller gets the loaded value");
    assert_eq!(row(&shard, 1), Some(held), "the fill stores nothing");

    let key_bytes = key_bytes(&1u32);
    let inflight = shard
        .engine
        .begin_refresh(&key_bytes, hash(1))
        .expect("no load runs");
    let stored = shard.store_reloaded(
        &1,
        &key_bytes,
        hash(1),
        (newer(), held_version()),
        &inflight,
        Fill::loaded("reloaded".to_string()),
    );
    tier(&shard).fail_reads(false);

    assert!(!stored, "the reload stores nothing");
    assert_eq!(row(&shard, 1), Some(held));
    assert_counts(&shard, 1);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A version for a reload to expect: the record is not read, so which does
/// not matter.
fn held_version() -> Hlc {
    stale()
}

#[tokio::test]
async fn a_forwarded_put_with_a_failing_read_counts_as_unreadable_not_accepted() {
    let (shard, dir) = cold_shard_in("mut-forward-failing", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let record = peer_put(1, &"forwarded".to_string(), newer());

    tier(&shard).fail_next_reads(1);
    let said =
        ShardOps::apply_forward_run_settling(&*shard, vec![record.clone()], Vec::new()).await;
    assert_eq!(said.settled, Vec::<Hlc>::new(), "no answer");
    assert_eq!(said.refused, Vec::<Hlc>::new(), "no answer");

    tier(&shard).fail_next_reads(1);
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![record.clone()]).await;
    assert_eq!((applied.accepted, applied.unreadable), (0, 1));
    assert_eq!(row(&shard, 1), Some(held));
    assert_counts(&shard, 1);

    let said =
        ShardOps::apply_forward_run_settling(&*shard, vec![record.clone()], Vec::new()).await;
    assert_eq!(
        said.settled,
        vec![record.ver],
        "the record sent again lands"
    );
    assert_eq!(shard.get(&1).await.as_deref(), Some("forwarded"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_invalidation_with_a_failing_read_drops_the_row_in_an_invalidation_cache() {
    let (shard, dir) = cold_shard_in("mut-inval-mode", Mode::Invalidation, 0);
    spill_all(&shard, [1]).await;
    let mut events = shard.events();
    tier(&shard).fail_next_reads(1);

    ShardOps::invalidate(&*shard, key_bytes(&1u32), stale()).await;

    let event = events.try_recv().expect("the removal is published");
    assert!(
        matches!(event, Event::Removed { key: 1, origin: Origin::Remote(node) } if node == stale().node),
        "{event:?}"
    );
    assert_eq!(row(&shard, 1), None);
    assert_eq!(shard.engine.tombstone_count(), 0);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_counts(&shard, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_chunk_with_an_unreadable_record_withholds_the_bucket_ack() {
    let (shard, dir) = cold_shard_in("mut-chunk", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    tier(&shard).fail_next_reads(1);
    let ops: Arc<dyn ShardOps> = Arc::clone(&shard) as Arc<dyn ShardOps>;
    let (unreadable_done, taken_done) = (AckVeto::default(), AckVeto::default());
    let chunk = |key| BucketStreamItem::Chunk(vec![peer_put(key, &"pulled".to_string(), newer())]);
    let items: Vec<Result<BucketStreamItem, CodecError>> = vec![
        Ok(chunk(1)),
        Ok(BucketStreamItem::BucketDone {
            bucket: 0,
            veto: unreadable_done.clone(),
        }),
        Ok(chunk(2)),
        Ok(BucketStreamItem::BucketDone {
            bucket: 1,
            veto: taken_done.clone(),
        }),
    ];

    let (result, _) = pull_buckets_from_donor(
        &ops,
        NodeId::from(9),
        async { Ok(Some(futures::stream::iter(items))) },
        |_| {},
    )
    .await;

    assert_eq!(result, DonorResult::Done);
    assert!(unreadable_done.is_withheld());
    assert!(!taken_done.is_withheld());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_chunk_with_a_delete_of_an_unreadable_record_does_not_withhold_the_bucket_ack() {
    let (shard, dir) = cold_shard_in("mut-chunk-delete", Mode::Replicated, 0);
    spill_all(&shard, [1, 2]).await;
    tier(&shard).fail_reads(true);
    let ops: Arc<dyn ShardOps> = Arc::clone(&shard) as Arc<dyn ShardOps>;
    let (deleted, refused) = (AckVeto::default(), AckVeto::default());
    let items: Vec<Result<BucketStreamItem, CodecError>> = vec![
        Ok(BucketStreamItem::Chunk(vec![peer_removal(1, newer())])),
        Ok(BucketStreamItem::BucketDone {
            bucket: 0,
            veto: deleted.clone(),
        }),
        Ok(BucketStreamItem::Chunk(vec![peer_put(
            2,
            &"pulled".to_string(),
            newer(),
        )])),
        Ok(BucketStreamItem::BucketDone {
            bucket: 1,
            veto: refused.clone(),
        }),
    ];

    let (result, _) = pull_buckets_from_donor(
        &ops,
        NodeId::from(9),
        async { Ok(Some(futures::stream::iter(items))) },
        |_| {},
    )
    .await;
    tier(&shard).fail_reads(false);

    assert_eq!(result, DonorResult::Done);
    assert!(!deleted.is_withheld());
    assert!(refused.is_withheld());
    assert_eq!(shard.get(&1).await, None);
    assert_eq!(shard.get(&2).await, Some(value(2)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_with_a_failing_recheck_reports_unreadable() {
    let (shard, dir) = cold_shard_in("mut-rearm", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    // The record reads once, then stops reading before the recheck.
    let failing = tier(&shard);
    let armed = AtomicBool::new(false);
    shard.engine.set_probe_hook(Box::new(move |_| {
        if !armed.swap(true, Ordering::SeqCst) {
            failing.fail_reads(true);
        }
    }));

    let rearmed = shard
        .rearm_local(&1, Lifetime::For(Duration::from_secs(60)))
        .await
        .expect("rearm");
    tier(&shard).fail_reads(false);

    assert_eq!(rearmed, LocalRearm::Unreadable);
    assert_eq!(queue.len(), 0, "nothing fans out");
    assert_eq!(row(&shard, 1), Some(held));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn async_writes_of_cold_keys_read_off_the_runtime_thread() {
    let (shard, dir) = cold_shard_in("mut-threads", Mode::Replicated, 0);
    // Key 11 is left alone until the sync write, so its row is still cold.
    spill_all(&shard, 1..=11).await;
    let _ = shard.engine.debug_take_read_threads();

    shard.insert(1, value(1)).await.expect("insert");
    shard
        .insert_with_ttl(2, value(2), Duration::from_secs(600))
        .await
        .expect("insert");
    shard.remove(&3).await.expect("remove");
    shard.invalidate_local(&4).await;
    ShardOps::invalidate(&*shard, key_bytes(&5u32), newer()).await;
    ShardOps::apply_remote_batch_counted(&*shard, vec![peer_put(6, &value(6), newer())]).await;
    shard
        .insert_many([(7, value(7))])
        .await
        .expect("insert many");
    shard.merge(8, value(8)).await.expect("merge");
    assert!(shard.persist(&9).await.expect("persist"));
    tier(&shard).fail_next_reads(1);
    let _ = shard
        .get_or_load(&10, async |_| Ok::<_, std::io::Error>(value(10)))
        .await
        .expect("loads");

    let reads = shard.engine.debug_take_read_threads();
    let here = std::thread::current().id();
    assert_eq!(
        reads.len(),
        12,
        "each write reads its record once, and persist and the load once more to look the value up"
    );
    assert!(
        reads.iter().all(|&thread| thread != here),
        "no record is read on the runtime thread"
    );

    shard.insert_sync(11, value(11)).expect("insert");
    assert_eq!(
        shard
            .engine
            .debug_take_read_threads()
            .into_iter()
            .collect::<HashSet<_>>(),
        HashSet::from([here]),
        "a sync write reads on the calling thread"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The next number of a linear congruential sequence.
fn next(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *state >> 33
}

#[tokio::test]
async fn no_spilled_slab_entry_survives_a_write_lock() {
    let (cold, cold_dir) = cold_shard("mut-random-cold", 4);
    let classic_dir = temp_dir("mut-random-classic");
    let classic = Shard::<u32, String>::new(
        SmolStr::new("mut-random-classic"),
        Mode::Local,
        NodeId::from(1u64),
        4,
        None,
        None,
    )
    .with_spill(&SpillConfig::new(&classic_dir, 1 << 20).region_bytes(4096))
    .expect("tier opens");
    let base = ahead_ms();
    let mut state = 7;
    let mut met_a_row = 0;

    for step in 0..600u64 {
        settled(&cold).await;
        let key = u32::try_from(next(&mut state) % 24).expect("small");
        // Versions out of order, so some writes lose to what is stored.
        let ver = hlc(base + step * 4 + next(&mut state) % 40, 2);
        let record = peer_put(key, &format!("{key}-{step}"), ver);
        let op = next(&mut state) % 8;
        // Every operation but 3, a read, mutates the key.
        met_a_row += u32::from(op != 3 && !cold.engine.debug_cold_rows(hash(key)).is_empty());
        match op {
            0 => {
                for shard in [&*cold, &classic] {
                    ShardOps::apply_remote_batch_counted(shard, vec![peer_removal(key, ver)]).await;
                }
            }
            1 => {
                for shard in [&*cold, &classic] {
                    ShardOps::invalidate(shard, key_bytes(&key), ver).await;
                }
            }
            2 => {
                cold.invalidate_local(&key).await;
                classic.invalidate_local(&key).await;
            }
            3 => {
                assert_eq!(cold.get(&key).await, classic.get(&key).await, "step {step}");
            }
            _ => {
                for shard in [&*cold, &classic] {
                    ShardOps::apply_remote_batch_counted(shard, vec![record.clone()]).await;
                }
            }
        }
        assert_eq!(cold.engine.debug_spilled_slab_entries(), 0, "step {step}");
        assert_eq!(
            cold.engine.digests(),
            classic.engine.digests(),
            "step {step}"
        );
        assert_eq!(
            cold.engine.live_entry_count(),
            classic.engine.live_entry_count(),
            "step {step}"
        );
    }
    assert!(met_a_row > 100, "{met_a_row} mutations met a cold row");
    settled(&cold).await;
    assert_counts(&cold, classic.engine.live_entry_count());
    for key in 0..24 {
        assert_eq!(cold.get(&key).await, classic.get(&key).await, "key {key}");
    }
    let _ = std::fs::remove_dir_all(&cold_dir);
    let _ = std::fs::remove_dir_all(&classic_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_reads_and_rotation_do_not_deadlock() {
    let dir = temp_dir("mut-concurrent");
    let cfg = SpillConfig::new(&dir, 16_384)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Arc::new(
        Shard::<u32, String>::new(
            SmolStr::new("mut-concurrent"),
            Mode::Local,
            NodeId::from(1u64),
            4,
            None,
            None,
        )
        .with_spill(&cfg)
        .expect("tier opens"),
    );
    let tasks: Vec<_> = (0..4u64)
        .map(|seed| {
            let shard = Arc::clone(&shard);
            tokio::spawn(async move {
                let mut state = seed + 1;
                for _ in 0..400 {
                    let key = u32::try_from(next(&mut state) % 64).expect("small");
                    match next(&mut state) % 6 {
                        0 => shard.remove(&key).await.expect("remove"),
                        1 => shard.invalidate_local(&key).await,
                        2 => drop(shard.get(&key).await),
                        _ => shard.insert(key, "x".repeat(200)).await.expect("insert"),
                    }
                }
            })
        })
        .collect();

    tokio::time::timeout(Duration::from_secs(60), async {
        for task in tasks {
            task.await.expect("a writer finishes");
        }
    })
    .await
    .expect("no writer deadlocks");

    settled(&shard).await;
    assert_eq!(shard.engine.debug_spilled_slab_entries(), 0);
    assert_eq!(
        shard.engine.live_entry_count(),
        shard.engine.recompute_live_entry_count()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_merge_sweep_over_a_cold_key_folds_off_the_runtime_thread() {
    let dir = temp_dir("mut-sweep");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Arc::new(
        Shard::<u32, u32>::new(
            SmolStr::new("mut-sweep"),
            Mode::Local,
            NodeId::from(1u64),
            0,
            None,
            None,
        )
        .with_resolver(Arc::new(SumResolver))
        .with_merge_coalesce_window(Duration::from_secs(60))
        .with_spill(&cfg)
        .expect("tier opens"),
    );
    shard.insert(1, 3).await.expect("insert");
    spilled(&shard, 1).await;
    shard.merge(1, 4).await.expect("merge");
    let _ = shard.engine.debug_take_read_threads();

    shard.flush_due_pending_merges_off_thread(u64::MAX).await;

    let reads = shard.engine.debug_take_read_threads();
    assert_ne!(reads, Vec::new());
    assert!(!reads.contains(&std::thread::current().id()));
    assert_eq!(shard.get(&1).await, Some(7));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_spilled_record_behind_an_io_error_is_kept_for_the_next_read_with_the_fingerprint_index()
{
    let (shard, dir) = cold_shard_in("mut-kept", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let digests = shard.engine.digests();
    tier(&shard).fail_reads(true);

    assert_eq!(shard.get(&1).await, None, "a failed read is a miss");
    assert_eq!(
        row(&shard, 1),
        Some(held),
        "the entry stays for the next read"
    );
    assert_eq!(shard.engine.digests(), digests);

    tier(&shard).fail_reads(false);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_of_a_spilled_entry_behind_an_io_error_is_unreadable_and_writes_nothing_with_the_fingerprint_index()
 {
    let (shard, dir) = cold_shard_in("mut-rearm-error", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    tier(&shard).fail_reads(true);

    let rearmed = shard
        .rearm_local(&1, Lifetime::Unbounded)
        .await
        .expect("rearm");

    assert_eq!(rearmed, LocalRearm::Unreadable);
    assert!(!shard.persist(&1).await.expect("persist"));
    assert_eq!(row(&shard, 1), Some(held), "the entry is as it was");
    assert_eq!(queue.len(), 0, "nothing fans out");
    tier(&shard).fail_reads(false);
    assert_eq!(shard.ttl_of(&1), Some(Ttl::Never));
    assert_eq!(shard.get(&1).await, Some(value(1)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_whose_record_rotates_out_every_round_is_unreadable_with_the_fingerprint_index() {
    let (shard, dir) = cold_shard_in("mut-rearm-rotates", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    tier(&shard).rotate_reads(true);

    let rearmed = shard
        .rearm_local(&1, Lifetime::Unbounded)
        .await
        .expect("rearm");

    assert_eq!(rearmed, LocalRearm::Unreadable);
    assert_eq!(row(&shard, 1), Some(held), "the entry is kept");
    tier(&shard).rotate_reads(false);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_from_an_older_record_writes_nothing_over_an_unreadable_entry_or_a_tombstone_with_the_fingerprint_index()
 {
    let (shard, dir) = cold_shard_in("mut-rearm-older", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    let older = peer_put(1, &"old".to_string(), stale());
    let lifetime = Lifetime::For(Duration::from_secs(60));
    tier(&shard).fail_reads(true);

    assert!(
        !shard
            .forward_rearm(1, older.clone(), lifetime)
            .await
            .expect("rearm")
    );
    assert_eq!(row(&shard, 1), Some(held));
    assert_eq!(queue.len(), 0);
    tier(&shard).fail_reads(false);
    assert_eq!(shard.get(&1).await, Some(value(1)));

    shard.remove(&1).await.expect("remove");
    let _ = queue.drain();
    assert!(
        shard
            .forward_rearm(1, older, lifetime)
            .await
            .expect("rearm")
    );
    assert_eq!(shard.get(&1).await, None);
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(queue.len(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn the_first_write_refused_for_an_unreadable_record_warns_and_later_ones_do_not() {
    let warnings = Warnings::default();
    let _guard = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(warnings.clone()),
    );
    let (shard, dir) = cold_shard_in("mut-warn-once", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    tier(&shard).fail_reads(true);
    warnings.0.lock().expect("lock").clear();

    for _ in 0..3 {
        let applied = ShardOps::apply_remote_batch_counted(
            &*shard,
            vec![peer_put(1, &"refused".to_string(), newer())],
        )
        .await;
        assert_eq!((applied.accepted, applied.unreadable), (0, 1));
    }

    let seen = warnings.0.lock().expect("lock").clone();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].contains("is not stored"), "{seen:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_from_an_equal_version_over_an_unreadable_entry_reports_no_rearm() {
    let (shard, dir) = cold_shard_in("mut-rearm-equal", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    let same = peer_put(1, &value(1), ver_on_disk(&shard, &held));
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    tier(&shard).fail_reads(true);

    let rearmed = shard
        .forward_rearm(1, same, Lifetime::For(Duration::from_secs(60)))
        .await
        .expect("rearm");

    assert!(!rearmed);
    assert_eq!(queue.len(), 0, "nothing fans out");
    assert_eq!(row(&shard, 1), Some(held));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_read_ahead_hold_value_bytes_only_for_a_resolver_that_reads_them() {
    let (shard, dir) = cold_shard("mut-ahead-bytes", 0);
    spill_all(&shard, [1]).await;
    let wanted = [(hash(1), key_bytes(&1u32))];

    for decode in [false, true] {
        let reads = shard.engine.read_ahead(&wanted, decode);
        let held: Vec<bool> = reads
            .values()
            .map(|read| match read {
                ColdRead::Record { encoded, .. } => encoded.is_some(),
                other => panic!("the record reads: {other:?}"),
            })
            .collect();
        assert_eq!(held, vec![decode]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Keys 1 and 2, in the order a batch visits their stripes.
fn in_stripe_order() -> [u32; 2] {
    let mut keys = [1, 2];
    keys.sort_by_key(|&key| stripe_index_from_hash(hash(key)));
    assert_ne!(
        stripe_index_from_hash(hash(keys[0])),
        stripe_index_from_hash(hash(keys[1]))
    );
    keys
}

/// Holds the second record `shard` reads for a write. The first receiver
/// resolves when that read starts, and the sender lets it go on.
fn hold_second_read(
    shard: &Shard<u32, String>,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let mut entered_tx = Some(entered_tx);
    let mut reads = 0;
    shard.engine.set_read_hook(move || {
        reads += 1;
        if reads == 2 {
            if let Some(entered) = entered_tx.take() {
                let _ = entered.send(());
            }
            let _ = released.recv();
        }
    });
    (entered, release)
}

#[tokio::test]
async fn a_bulk_write_reads_one_stripe_at_a_time_and_fans_out_what_it_applied() {
    let (shard, dir) = cold_shard_in("mut-bulk-stripes", Mode::Replicated, 0);
    spill_all(&shard, [1, 2]).await;
    let [first, second] = in_stripe_order();
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    let (entered, release) = hold_second_read(&shard);

    let mut write = Box::pin(shard.insert_many([(1, "new".to_string()), (2, "new".to_string())]));
    tokio::select! {
        _ = &mut write => panic!("the write waits for its second read"),
        entered = entered => entered.expect("the second read starts"),
    }
    drop(write);
    release.send(()).expect("the read waits");

    assert_eq!(queue.drain().len(), 1, "the applied key fans out");
    assert_eq!(shard.get(&first).await.as_deref(), Some("new"));
    assert_eq!(shard.get(&second).await, Some(value(second)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_inbound_batch_reads_one_stripe_at_a_time() {
    let (shard, dir) = cold_shard_in("mut-inbound-stripes", Mode::Replicated, 0);
    spill_all(&shard, [1, 2]).await;
    let [first, _] = in_stripe_order();
    let mut events = shard.events();
    let (entered, release) = hold_second_read(&shard);
    let records = [1, 2]
        .map(|key| peer_put(key, &"new".to_string(), newer()))
        .to_vec();

    let mut apply = Box::pin(ShardOps::apply_remote_batch_counted(&*shard, records));
    tokio::select! {
        _ = &mut apply => panic!("the batch waits for its second read"),
        entered = entered => entered.expect("the second read starts"),
    }

    let event = events.try_recv().expect("the first stripe has applied");
    assert!(
        matches!(event, Event::Updated { key, .. } if key == first),
        "{event:?}"
    );
    release.send(()).expect("the read waits");
    let applied = apply.await;
    assert_eq!((applied.accepted, applied.unreadable), (2, 0));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Asserts that records have been read since the last call, `count` of them,
/// none on the calling thread.
fn assert_read_elsewhere(shard: &Shard<u32, String>, count: usize, label: &str) {
    let reads = shard.engine.debug_take_read_threads();
    assert_eq!(reads.len(), count, "{label}");
    assert!(
        !reads.contains(&std::thread::current().id()),
        "{label}: a record is read on the runtime thread"
    );
}

#[tokio::test]
async fn loads_reloads_and_other_async_writes_of_cold_keys_read_off_the_runtime_thread() {
    let dir = temp_dir("mut-threads-loaded");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new("mut-threads-loaded"),
        Mode::Replicated,
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_loader(Loader::batch(|keys: Vec<u32>| async move {
        Ok::<_, std::io::Error>(
            keys.into_iter()
                .map(|key| (key, value(key)))
                .collect::<std::collections::HashMap<_, _>>(),
        )
    }))
    .with_refresh_ahead(800)
    .with_spill(&cfg)
    .expect("tier opens");
    spill_all(&shard, 1..=5).await;
    let versions: Vec<Hlc> = (1..=5)
        .map(|key| ver_on_disk(&shard, &row(&shard, key).expect("a row")))
        .collect();
    let _ = shard.engine.debug_take_read_threads();

    shard.remove_many([1]).await.expect("remove many");
    assert_read_elsewhere(&shard, 1, "remove_many");

    let writer = WriterId::new(NodeId::from(1u64), 1);
    shard
        .merge_sequenced(2, writer, |_, _| value(2))
        .await
        .expect("merge");
    assert_read_elsewhere(&shard, 1, "merge_sequenced");

    let base = peer_put(3, &value(3), versions[2]);
    let lifetime = Lifetime::For(Duration::from_secs(600));
    assert!(shard.forward_rearm(3, base, lifetime).await.expect("rearm"));
    assert_read_elsewhere(&shard, 1, "forward_rearm");

    // The lookup cannot read the record, so the loader runs and its fill
    // reads the record.
    tier(&shard).fail_next_reads(1);
    shard.load_many([4]).await.expect("loads");
    assert_read_elsewhere(&shard, 2, "load_many");

    let tally = shard
        .refresh(vec![RefreshRequest {
            key: 5,
            key_bytes: key_bytes(&5u32),
            ver: versions[4],
            hinted: true,
        }])
        .await;
    assert_eq!(
        tally,
        RefreshTally {
            loaded: 1,
            ..RefreshTally::default()
        }
    );
    // The lifetime before the loader call, and the reload after it.
    assert_read_elsewhere(&shard, 2, "refresh");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `Mode::Distributed` shard that owns every part with one other node, over
/// a fingerprint tier that keeps nothing resident.
fn owner_shard(label: &str) -> (Shard<u32, String>, PathBuf) {
    let (me, other) = (NodeId::from(1u64), NodeId::from(2u64));
    let owners = NonZeroU8::new(2).expect("nonzero");
    let (tracker, views) =
        OwnershipTracker::seed(me, &[], &HashMap::new(), &SmolStr::new(label), owners);
    views
        .send(Arc::new(OwnershipView::compute(
            me,
            vec![me, other],
            owners,
        )))
        .expect("the tracker holds a receiver");
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new(label),
        Mode::Distributed { owners },
        me,
        0,
        None,
        None,
    )
    .with_ownership(tracker, Arc::new(ResidencySet::new()))
    .with_spill(&cfg)
    .expect("tier opens");
    (shard, dir)
}

/// An owner that cannot read its own row forwards the re-armed record and
/// keeps the row, whatever the record's age against the stored one. Once the
/// disk reads, the record is taken here unless the stored one is newer. The
/// record names no writer, so the ledger retains nothing of it.
#[tokio::test]
async fn an_owner_forwards_a_rearm_it_cannot_order_against_its_unreadable_row() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let lifetime = Lifetime::For(Duration::from_secs(60));
    for (label, age) in [
        ("older", std::cmp::Ordering::Less),
        ("equal", std::cmp::Ordering::Equal),
        ("newer", std::cmp::Ordering::Greater),
    ] {
        let (shard, dir) = owner_shard(&format!("rearm-forward-{label}"));
        spill_all(&shard, [1]).await;
        let held = row(&shard, 1).expect("a row");
        let stored = ver_on_disk(&shard, &held);
        let base = match age {
            std::cmp::Ordering::Less => peer_put(1, &"theirs".to_string(), stale()),
            std::cmp::Ordering::Equal => peer_put(1, &value(1), stored),
            std::cmp::Ordering::Greater => peer_put(1, &"theirs".to_string(), newer()),
        };
        let _ = shard.take_and_retain_for_test();
        let _ = snapshotter.snapshot();
        let mut events = shard.events();
        tier(&shard).fail_reads(true);

        assert!(
            shard
                .forward_rearm(1, base.clone(), lifetime)
                .await
                .expect("rearm"),
            "{label}"
        );

        assert_eq!(row(&shard, 1), Some(held), "{label}");
        assert_counts(&shard, 1);
        let items = shard.take_and_retain_for_test();
        let [FanOutItem::Forward(rec)] = items.as_slice() else {
            panic!("{label}: one forward is queued: {items:?}");
        };
        assert!(rec.ver > base.ver, "{label}");
        assert_eq!(rec.value, base.value, "{label}");
        assert!(rec.expires_at_ms.is_some(), "{label}");
        assert_eq!(shard.forwards_retained(), (0, 0), "{label}");
        let forwarded: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "sundog_forwarded_writes_total")
            .map(|(.., value)| match value {
                DebugValue::Counter(n) => n,
                _ => 0,
            })
            .sum();
        assert_eq!(forwarded, 1, "{label}");
        // The fan-out applies the record to a part this node owns, which is
        // refused while the read fails.
        let answers = shard
            .apply_forward_run_settling(vec![rec.clone()], Vec::new())
            .await;
        assert_eq!(answers, ForwardAnswers::default(), "{label}");
        assert_eq!(row(&shard, 1), Some(held), "{label}");
        assert!(events.try_recv().is_err(), "{label}: nothing is stored");

        tier(&shard).fail_reads(false);
        shard
            .apply_forward_run_settling(vec![rec.clone()], Vec::new())
            .await;
        // Only a record the apply stores is announced.
        assert_eq!(
            events.try_recv().is_ok(),
            age != std::cmp::Ordering::Less,
            "{label}"
        );
        let (expected, lifetime_taken) = match age {
            std::cmp::Ordering::Less => (value(1), false),
            std::cmp::Ordering::Equal => (value(1), true),
            std::cmp::Ordering::Greater => ("theirs".to_string(), true),
        };
        assert_eq!(
            matches!(shard.ttl_of(&1), Some(Ttl::Remaining(_))),
            lifetime_taken,
            "{label}"
        );
        assert_eq!(shard.get(&1).await, Some(expected), "{label}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
