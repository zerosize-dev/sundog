//! Point reads of a shard whose spill tier keeps no key for a spilled entry:
//! each verifies the key on disk, and stays right while the entry moves.

use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

use metrics_util::debugging::DebuggingRecorder;

use super::unreadable::{corrupt_on_disk, reads};
use super::*;
use crate::explain::LocalRecord;
use crate::store::Ttl;
use crate::store::engine::{ColdHit, hash_key_bytes};
use crate::store::shard_spill::SpilledRead;
use crate::verdict::CopyRead;

/// A `Mode::Local` shard over a fresh tier with the fingerprint index on,
/// holding at most `max_capacity` entries in RAM.
pub(super) fn cold_shard(label: &str, max_capacity: u64) -> (Arc<Shard<u32, String>>, PathBuf) {
    cold_shard_in(label, Mode::Local, max_capacity)
}

/// [`cold_shard`] in `mode`.
pub(super) fn cold_shard_in(
    label: &str,
    mode: Mode,
    max_capacity: u64,
) -> (Arc<Shard<u32, String>>, PathBuf) {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new(label),
        mode,
        NodeId::from(1u64),
        max_capacity,
        None,
        None,
    )
    .with_spill(&cfg)
    .expect("tier opens");
    (Arc::new(shard), dir)
}

/// The value stored for `key`.
pub(super) fn value(key: u32) -> String {
    format!("value-{key}")
}

/// The hash of `key`'s encoded bytes.
pub(super) fn hash(key: u32) -> u64 {
    hash_key_bytes(&key_bytes(&key))
}

/// The cold row of `key`, if it has one.
pub(super) fn row(shard: &Shard<u32, String>, key: u32) -> Option<ColdHit> {
    shard.engine.debug_cold_rows(hash(key)).into_iter().next()
}

/// Waits for every hand-off to the flusher to resolve.
pub(super) async fn settled(shard: &Shard<u32, String>) {
    assert!(
        poll_until(POLL_TIMEOUT, || shard.engine.debug_pending_spill_weight()
            == 0)
        .await,
        "hand-offs settle"
    );
}

/// Writes `keys` to a shard that holds nothing in RAM, and waits for each to
/// get its cold row.
pub(super) async fn spill_all(
    shard: &Shard<u32, String>,
    keys: impl IntoIterator<Item = u32> + Clone,
) {
    for key in keys.clone() {
        shard.insert(key, value(key)).await.expect("insert");
    }
    settled(shard).await;
    for key in keys {
        assert!(
            poll_until(POLL_TIMEOUT, || row(shard, key).is_some()).await,
            "key {key} has a cold row"
        );
    }
}

/// The digests, the live count and the spill gauge agree with what is stored.
pub(super) fn assert_counts(shard: &Shard<u32, String>, live: u64) {
    assert_eq!(shard.engine.live_entry_count(), live);
    assert_eq!(shard.engine.recompute_live_entry_count(), live);
    let parts = shard.engine.recompute_digests();
    let buckets: Vec<(u16, u64)> = parts
        .chunks(PART_COUNT)
        .zip(0u16..)
        .map(|(bucket, id)| (id, bucket.iter().fold(0, |acc, digest| acc ^ digest)))
        .collect();
    assert_eq!(shard.engine.digests(), buckets);
}

/// How many records the shard's tier has read.
pub(super) fn read_calls(shard: &Shard<u32, String>) -> u64 {
    shard.engine.spill().expect("a tier").read_calls()
}

/// The version of the record `hit` points at.
pub(super) fn ver_on_disk(shard: &Shard<u32, String>, hit: &ColdHit) -> Hlc {
    let tier = shard.engine.spill().expect("a tier");
    match tier.read_record(hit.loc).expect("the record reads") {
        crate::store::spill::SpillReadAt::Found(record) => record.ver,
        other => panic!("no record at the row: {other:?}"),
    }
}

#[tokio::test]
async fn a_get_of_a_cold_key_reads_promotes_and_kills_the_row() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("cold-get", 1);
    shard.insert(1, value(1)).await.expect("insert");
    shard.insert(2, value(2)).await.expect("insert");
    settled(&shard).await;
    let spilled = if row(&shard, 1).is_some() { 1 } else { 2 };
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, spilled).is_some()).await);
    assert_eq!(
        shard.get_sync(&spilled),
        None,
        "a sync read never reads disk"
    );
    let _ = reads(&snapshotter);

    assert_eq!(shard.get(&spilled).await, Some(value(spilled)));

    assert_eq!(reads(&snapshotter).get("hit"), Some(&1));
    assert_eq!(row(&shard, spilled), None, "the row is dead");
    assert_eq!(shard.get_sync(&spilled), Some(value(spilled)), "promoted");
    settled(&shard).await;
    assert_counts(&shard, 2);
    assert_eq!(shard.get(&99).await, None, "a key with no row");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn get_many_reads_cold_keys() {
    let (shard, dir) = cold_shard("cold-get-many", 0);
    spill_all(&shard, 1..=3).await;
    let before = read_calls(&shard);

    let found = shard.get_many([1, 2, 3, 4]).await;

    assert_eq!(found, (1..=3).map(|key| (key, value(key))).collect());
    assert_eq!(read_calls(&shard) - before, 3, "one read per cold key");
    assert_counts(&shard, 3);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Refiles the rows of keys 1 and 2 under one hash, that of key 1, and
/// returns the hash.
pub(super) async fn collide(shard: &Shard<u32, String>) -> u64 {
    spill_all(shard, [1, 2]).await;
    let rows = [1, 2].map(|key| row(shard, key).expect("a row"));
    let versions = rows.map(|hit| ver_on_disk(shard, &hit));
    let buckets = [1u32, 2].map(|key| bucket_of(&key_bytes(&key)));
    let _ = ShardOps::release_buckets(shard, &buckets).await;
    for ((key, hit), ver) in [1u32, 2].into_iter().zip(rows).zip(versions) {
        shard
            .engine
            .debug_insert_cold(hash(1), &key_bytes(&key), ver, hit.loc);
    }
    hash(1)
}

#[tokio::test]
async fn two_keys_with_one_hash_each_read_their_own_value() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("cold-collide", 0);
    let common = collide(&shard).await;
    let _ = reads(&snapshotter);

    for key in [1, 2] {
        let read = shard.read_spilled_outcome(&key_bytes(&key), common).await;
        assert!(
            matches!(read, SpilledRead::Read(_, ref got, _) if *got == value(key)),
            "key {key} reads its own value"
        );
    }
    assert_eq!(
        reads(&snapshotter),
        HashMap::from([("hit".to_string(), 2)]),
        "a read of the other key is not counted"
    );
    assert!(matches!(
        shard.read_spilled_outcome(&key_bytes(&3u32), common).await,
        SpilledRead::Absent
    ));
    assert_eq!(
        shard
            .engine
            .ttl_of(&key_bytes(&2u32), common, shard.now_ms()),
        Some(Ttl::Never)
    );
    assert_eq!(
        shard
            .engine
            .ttl_of(&key_bytes(&3u32), common, shard.now_ms()),
        None
    );
    assert_eq!(shard.engine.debug_cold_rows(common).len(), 2, "both stay");
    assert_counts(&shard, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_damaged_cold_record_drops_the_row_and_its_fingerprint() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("cold-damaged", 0);
    spill_all(&shard, [1, 2, 3]).await;
    corrupt_on_disk(&dir, &value(1));
    corrupt_on_disk(&dir, &value(2));
    let _ = reads(&snapshotter);

    assert_eq!(shard.get(&1).await, None);

    assert_eq!(reads(&snapshotter).get("corrupt"), Some(&1));
    assert_eq!(row(&shard, 1), None);
    assert_counts(&shard, 2);
    assert_eq!(shard.engine.debug_spill_entries_count(), 2);
    assert_eq!(
        shard.engine.tombstone_count(),
        0,
        "a damaged record leaves no tombstone"
    );
    assert!(!shard.contains_key_sync(&2), "a sync probe drops it too");
    assert_eq!(row(&shard, 2), None);
    assert_counts(&shard, 1);
    assert_eq!(shard.get(&3).await, Some(value(3)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_io_error_keeps_the_row_and_reports_unreadable() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("cold-io-error", 0);
    spill_all(&shard, [1]).await;
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    let _ = reads(&snapshotter);
    tier.fail_reads(true);

    assert_eq!(shard.get(&1).await, None);
    assert_eq!(reads(&snapshotter).get("io_error"), Some(&1));
    assert_eq!(shard.get_for_fetch(&1).await, CopyRead::Unreadable);
    assert!(!shard.contains_key(&1).await);
    assert!(!shard.contains_key_sync(&1));
    assert_eq!(shard.ttl_of(&1), None);
    let unreadable = LocalRecord::Unreadable;
    assert_eq!(shard.local_record(&key_bytes(&1u32)).1, unreadable);
    assert_eq!(
        shard.local_record_off_thread(&key_bytes(&1u32)).await.1,
        unreadable
    );
    assert_eq!(
        shard.local_record(&key_bytes(&2u32)).1,
        LocalRecord::Absent,
        "no row, nothing to read"
    );
    assert!(row(&shard, 1).is_some(), "the row stays");
    assert_counts(&shard, 1);

    tier.fail_reads(false);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_damaged_record_of_a_cold_key_reads_unreadable_once_and_then_absent() {
    let (shard, dir) = cold_shard("cold-record-damaged", 0);
    spill_all(&shard, [1]).await;
    corrupt_on_disk(&dir, &value(1));

    assert_eq!(
        shard.local_record_off_thread(&key_bytes(&1u32)).await.1,
        LocalRecord::Unreadable
    );
    assert_eq!(row(&shard, 1), None, "the read drops the row");
    assert_eq!(shard.local_record(&key_bytes(&1u32)).1, LocalRecord::Absent);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn contains_key_and_ttl_of_verify_the_key_on_disk() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("cold-contains", 0);
    spill_all(&shard, [1]).await;
    shard
        .insert_with_ttl(2, value(2), Duration::from_secs(3600))
        .await
        .expect("insert");
    settled(&shard).await;
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, 2).is_some()).await);
    let before = read_calls(&shard);

    assert!(shard.contains_key(&1).await);
    assert!(shard.contains_key_sync(&1));
    assert_eq!(shard.ttl_of(&1), Some(Ttl::Never));
    assert!(matches!(shard.ttl_of(&2), Some(Ttl::Remaining(left))
        if left <= Duration::from_secs(3600) && left > Duration::from_secs(3500)));
    assert_eq!(read_calls(&shard) - before, 4, "each answer is verified");

    let before = read_calls(&shard);
    assert!(!shard.contains_key(&9).await);
    assert!(!shard.contains_key_sync(&9));
    assert_eq!(shard.ttl_of(&9), None);
    assert_eq!(read_calls(&shard), before, "no row, no read");
    assert_eq!(reads(&snapshotter).values().sum::<u64>(), 0, "none counted");

    // A key whose hash is key 1's: only the disk says the row is not its.
    let other = key_bytes(&9u32);
    assert_eq!(shard.engine.ttl_of(&other, hash(1), shard.now_ms()), None);
    assert_eq!(read_calls(&shard) - before, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn local_record_of_a_cold_key_reports_the_disk_version() {
    let (shard, dir) = cold_shard("cold-local-record", 0);
    spill_all(&shard, [1]).await;
    let hit = row(&shard, 1).expect("a row");
    let version = ver_on_disk(&shard, &hit);
    let before = read_calls(&shard);

    assert_eq!(
        shard.local_record(&key_bytes(&1u32)).1,
        LocalRecord::Live {
            version,
            expires_at_ms: None,
            spilled: true,
        }
    );
    assert_eq!(read_calls(&shard) - before, 1);
    assert_eq!(
        shard
            .engine
            .lifetime_of(&key_bytes(&1u32), hash(1), shard.now_ms()),
        Some((version, None))
    );
    assert_eq!(shard.local_record(&key_bytes(&2u32)).1, LocalRecord::Absent);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_single_flight_waiter_gets_the_value_read_from_a_cold_row() {
    const CALLS: usize = 16;
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("cold-single-flight", 0);
    spill_all(&shard, [1]).await;
    let _ = reads(&snapshotter);
    let held = hold_spill_reads(&shard).await;
    let loads = AtomicUsize::new(0);
    let mut calls = std::pin::pin!(futures::future::join_all((0..CALLS).map(|_| {
        shard.get_or_load(&1, async |_| {
            loads.fetch_add(1, Ordering::Relaxed);
            Ok::<_, std::io::Error>(String::new())
        })
    })));
    assert!(
        futures::poll!(calls.as_mut()).is_pending(),
        "the owner waits for a read permit and every other call joins its load"
    );
    drop(held);

    let answers = calls.await;

    assert!(
        answers
            .iter()
            .all(|answer| answer.as_ref().ok() == Some(&value(1)))
    );
    assert_eq!(loads.load(Ordering::Relaxed), 0);
    assert_eq!(reads(&snapshotter).get("hit"), Some(&1), "one disk read");
    assert!(row(&shard, 1).is_some(), "no room, so it stays on disk");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Sets a probe hook that, the first time a read is checked, promotes `key`
/// from its row. Returns whether it did.
fn promote_on_probe(shard: &Shard<u32, String>, key: u32) -> Arc<AtomicBool> {
    let promoted = Arc::new(AtomicBool::new(false));
    let engine = Arc::downgrade(&shard.engine);
    let done = Arc::clone(&promoted);
    let now_ms = shard.now_ms();
    shard.engine.set_probe_hook(move |_| {
        if done.load(Ordering::Relaxed) {
            return;
        }
        let engine = engine.upgrade().expect("the engine lives");
        let hit = engine.debug_cold_rows(hash(key))[0];
        let tier = engine.spill().expect("a tier");
        let Ok(crate::store::spill::SpillReadAt::Found(record)) = tier.read_record(hit.loc) else {
            panic!("the record reads");
        };
        let value: String = postcard::from_bytes(&record.encoded).expect("decodes");
        done.store(
            engine.promote_locked(
                &key_bytes(&key),
                hash(key),
                record.ver,
                &value,
                &record.encoded,
                now_ms,
            ),
            Ordering::Relaxed,
        );
    });
    promoted
}

#[tokio::test]
async fn a_key_promoted_between_a_probe_and_its_recheck_is_still_present() {
    let (shard, dir) = cold_shard("cold-promote-probe", 1);
    shard.insert(1, value(1)).await.expect("insert");
    shard.insert(2, value(2)).await.expect("insert");
    settled(&shard).await;
    let spilled = if row(&shard, 1).is_some() { 1 } else { 2 };
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, spilled).is_some()).await);

    let promoted = promote_on_probe(&shard, spilled);
    assert!(shard.contains_key_sync(&spilled));
    assert!(promoted.load(Ordering::Relaxed), "the hook promoted it");
    assert_eq!(row(&shard, spilled), None);
    settled(&shard).await;
    assert_counts(&shard, 2);

    let other = 3 - spilled;
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, other).is_some()).await);
    let promoted = promote_on_probe(&shard, other);
    assert_eq!(shard.get(&other).await, Some(value(other)), "and a get");
    assert!(promoted.load(Ordering::Relaxed));
    settled(&shard).await;
    assert_counts(&shard, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Sets a probe hook that files one more colliding row, holding key 2, under
/// key 1's hash each time an off-lock read of key 1 is checked, so the
/// candidates differ every round. Returns the `locked` flag of each run.
pub(super) fn keep_losing(shard: &Shard<u32, String>) -> Arc<Mutex<Vec<bool>>> {
    let runs = Arc::new(Mutex::new(Vec::new()));
    let engine = Arc::downgrade(&shard.engine);
    let seen = Arc::clone(&runs);
    let hit = row(shard, 2).expect("a row");
    let ver = ver_on_disk(shard, &hit);
    shard.engine.set_probe_hook(move |locked| {
        seen.lock().expect("lock").push(locked);
        let engine = engine.upgrade().expect("the engine lives");
        if locked {
            let bucket = engine::stripe_index_from_hash(hash(1));
            assert!(
                engine.stripe_lock(bucket).try_write().is_none(),
                "the last read holds the stripe lock"
            );
        } else {
            engine.debug_insert_cold(hash(1), &key_bytes(&2u32), ver, hit.loc);
        }
    });
    runs
}

#[tokio::test]
async fn a_probe_that_keeps_losing_reads_under_the_stripe_lock() {
    let (shard, dir) = cold_shard("cold-losing", 0);
    spill_all(&shard, [1, 2]).await;

    let runs = keep_losing(&shard);
    assert!(shard.contains_key_sync(&1));
    assert_eq!(*runs.lock().expect("lock"), [false, false, true]);

    let runs = keep_losing(&shard);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    assert_eq!(*runs.lock().expect("lock"), [false, false, true]);

    // A record that rotates out on every read, the locked one included,
    // answers no sync read and leaves the row.
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    shard.engine.set_probe_hook(|_| {});
    tier.rotate_reads(true);
    assert!(!shard.contains_key_sync(&1));
    assert_eq!(shard.get_for_fetch(&1).await, CopyRead::Unreadable);
    tier.rotate_reads(false);
    assert!(shard.contains_key_sync(&1));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_get_of_a_cold_key_restarts_its_rows_idle_clock() {
    const START: u64 = 1_000_000;
    let dir = temp_dir("cold-idle-clock");
    let clock = Arc::new(AtomicU64::new(START));
    let read = Arc::clone(&clock);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new("cold-idle-clock"),
        Mode::Local,
        NodeId::from(1u64),
        0,
        None,
        Some(Duration::from_secs(60)),
    )
    .with_clock(Arc::new(move || read.load(Ordering::Relaxed)))
    .with_spill(&cfg)
    .expect("tier opens");
    spill_all(&shard, [1]).await;
    let stamp = || shard.engine.debug_cold_last_access(hash(1));
    assert_eq!(stamp(), [1_000_000]);

    clock.store(START + 40_000, Ordering::Relaxed);
    assert_eq!(shard.get(&1).await, Some(value(1)));
    assert_eq!(stamp(), [1_040_000], "a get");

    clock.store(START + 80_000, Ordering::Relaxed);
    assert_eq!(
        shard.get_many([1]).await,
        HashMap::from([(1, value(1))]),
        "past the idle time of the write"
    );
    assert_eq!(stamp(), [1_080_000], "and a get_many");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn async_reads_of_a_cold_key_read_off_the_runtime_thread() {
    let (shard, dir) = cold_shard("cold-off-thread", 0);
    spill_all(&shard, [1]).await;
    let threads = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&threads);
    shard.engine.set_probe_hook(move |_| {
        seen.lock().expect("lock").push(std::thread::current().id());
    });
    let kb = key_bytes(&1u32);

    assert!(shard.contains_key(&1).await);
    assert!(matches!(
        shard.local_record_off_thread(&kb).await.1,
        LocalRecord::Live { spilled: true, .. }
    ));
    assert_eq!(
        shard
            .after_unreadable(CopyRead::<String>::Nothing, &kb)
            .await,
        CopyRead::Unreadable
    );

    let threads = threads.lock().expect("lock").clone();
    assert_eq!(threads.len(), 3, "each read the record");
    assert!(threads.iter().all(|&id| id != std::thread::current().id()));

    // A read that found a value or could not read needs no record.
    let before = read_calls(&shard);
    for again in [CopyRead::Value(value(1)), CopyRead::Unreadable] {
        assert_eq!(shard.after_unreadable(again.clone(), &kb).await, again);
    }
    assert_eq!(read_calls(&shard), before);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_of_a_cold_key_moves_its_expiry() {
    let (shard, dir) = cold_shard("cold-rearm", 0);
    spill_all(&shard, [1]).await;

    assert!(
        shard
            .expire(&1, Duration::from_secs(3600))
            .await
            .expect("expire")
    );
    settled(&shard).await;
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, 1).is_some()).await);
    assert!(matches!(shard.ttl_of(&1), Some(Ttl::Remaining(left))
        if left > Duration::from_secs(3500)));

    assert!(shard.persist(&1).await.expect("persist"));
    settled(&shard).await;
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, 1).is_some()).await);
    assert_eq!(shard.ttl_of(&1), Some(Ttl::Never));
    assert_eq!(shard.get(&1).await, Some(value(1)));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn resident_bytes_counts_cold_rows() {
    // A cold row costs its 32 bytes, its 8-byte index entry and the index's
    // control byte, and 17 more in the side map for a deadline past about
    // 49.7 days.
    const ROW: u64 = 32 + 8 + 1;
    const LONG_EXPIRY: u64 = 17;
    let dir = temp_dir("cold-resident-bytes");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new("cold-resident-bytes"),
        Mode::Local,
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_max_resident_bytes(1 << 40)
    .with_spill(&cfg)
    .expect("tier opens");
    assert_eq!(shard.resident_bytes(), Some(0));

    spill_all(&shard, 0..3).await;
    assert_eq!(
        shard.resident_bytes(),
        Some(3 * ROW),
        "a cold row holds neither key nor value"
    );

    let ninety_days = Duration::from_hours(90 * 24);
    shard
        .insert_with_ttl(3, value(3), ninety_days)
        .await
        .expect("insert");
    settled(&shard).await;
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, 3).is_some()).await);
    assert_eq!(shard.resident_bytes(), Some(4 * ROW + LONG_EXPIRY));

    shard.remove(&3).await.expect("remove");
    assert_eq!(shard.resident_bytes(), Some(3 * ROW), "a dead row is free");
    let _ = std::fs::remove_dir_all(&dir);
}
