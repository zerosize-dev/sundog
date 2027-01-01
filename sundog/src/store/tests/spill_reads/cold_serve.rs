//! Records served out of a tier that keeps no key for a spilled entry: the
//! answers to named keys and to hashes, the state transfer and the fan-out
//! each read the records that name the keys, and verify them.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use metrics_util::debugging::DebuggingRecorder;

use super::cold::{
    cold_shard, cold_shard_in, collide, hash, keep_losing, read_calls, row, settled, spill_all,
    value, ver_on_disk,
};
use super::unreadable::{Warnings, corrupt_on_disk, counts, reads};
use super::*;
use crate::store::engine::{Lapsed, LockedRecord};
use crate::store::spill::Unreadable;

fn tier(shard: &Shard<u32, String>) -> Arc<SpillTier> {
    Arc::clone(shard.engine.spill().expect("a tier"))
}

fn encoded(key: u32) -> Bytes {
    Bytes::from(postcard::to_stdvec(&value(key)).expect("encodes"))
}

/// `records` as key and value bytes, sorted, `None` for a tombstone.
fn sent(records: &[WireRecord]) -> Vec<(u32, Option<Bytes>)> {
    let mut out: Vec<(u32, Option<Bytes>)> = records
        .iter()
        .map(|rec| {
            let key = postcard::from_bytes(&rec.key).expect("decodes");
            (key, rec.value.clone())
        })
        .collect();
    out.sort_unstable();
    out
}

/// What a state transfer reads off `shard`: the records it sends and how many
/// entries it does not vouch for.
async fn transfer(shard: &Shard<u32, String>) -> (Vec<WireRecord>, usize) {
    let unread = Arc::new(AtomicUsize::new(0));
    let records = ShardOps::snapshot_chunks_noting(shard, Arc::clone(&unread))
        .collect::<Vec<_>>()
        .await
        .concat();
    (records, unread.load(Ordering::Relaxed))
}

/// `count` keys of one bucket, and the bucket.
fn keys_of_one_bucket(count: usize) -> (u16, Vec<u32>) {
    let bucket = bucket_of(&key_bytes(&1u32));
    let keys = (1..)
        .filter(|key| bucket_of(&key_bytes(key)) == bucket)
        .take(count)
        .collect();
    (bucket, keys)
}

#[tokio::test]
async fn records_for_serves_cold_keys_without_promoting() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("serve-records", 0);
    spill_all(&shard, 1..=4).await;
    let _ = reads(&snapshotter);
    let _ = shard.engine.debug_take_read_threads();

    let asked = [1u32, 2, 3, 4, 9].map(|key| key_bytes(&key)).to_vec();
    let records = ShardOps::records_for(shard.as_ref(), asked).await;

    let expected: Vec<(u32, Option<Bytes>)> =
        (1..=4).map(|key| (key, Some(encoded(key)))).collect();
    assert_eq!(sent(&records), expected);
    for rec in &records {
        let key: u32 = postcard::from_bytes(&rec.key).expect("decodes");
        let hit = row(&shard, key).expect("the row stays");
        assert_eq!(rec.ver, ver_on_disk(&shard, &hit));
        assert_eq!(shard.get_sync(&key), None, "serving never promotes");
    }
    assert_eq!(reads(&snapshotter), HashMap::from([("hit".to_string(), 4)]));
    let threads = shard.engine.debug_take_read_threads();
    assert_eq!(threads.len(), 4);
    assert!(threads.iter().all(|&id| id != std::thread::current().id()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_for_fetch_reports_only_failed_candidates_as_unreadable() {
    let (shard, dir) = cold_shard("serve-fetch", 0);
    spill_all(&shard, [1, 2]).await;
    // A row under key 3's hash that holds key 1: a collision.
    let hit = row(&shard, 1).expect("a row");
    let ver = ver_on_disk(&shard, &hit);
    shard
        .engine
        .debug_insert_cold(hash(3), &key_bytes(&1u32), ver, hit.loc);
    let asked: Vec<Bytes> = [3u32, 9].map(|key| key_bytes(&key)).to_vec();

    let (records, unreadable) = ShardOps::records_for_fetch(shard.as_ref(), asked.clone()).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(unreadable, Vec::<Bytes>::new(), "another key is no failure");

    tier(&shard).fail_reads(true);
    let (records, unreadable) = ShardOps::records_for_fetch(shard.as_ref(), asked.clone()).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(
        unreadable,
        [asked[0].clone()],
        "a failed candidate may hold it"
    );
    tier(&shard).fail_reads(false);

    let semaphore = Arc::clone(&shard.spill_read.get().expect("a tier").semaphore);
    semaphore.close();
    let asked = vec![key_bytes(&2u32)];
    let (records, unreadable) = ShardOps::records_for_fetch(shard.as_ref(), asked.clone()).await;
    assert_eq!(records, Vec::<WireRecord>::new(), "nothing is read");
    assert_eq!(unreadable, asked);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_answer_to_keys_takes_the_write_that_lands_during_its_read() {
    let (shard, dir) = cold_shard("serve-overwritten", 0);
    spill_all(&shard, [1]).await;
    let weak = Arc::downgrade(&shard);
    let wrote = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&wrote);
    shard.engine.set_probe_hook(move |_| {
        if !done.swap(true, Ordering::Relaxed) {
            let shard = weak.upgrade().expect("the shard lives");
            shard.insert_sync(1, "newer".into()).expect("overwrite");
        }
    });

    let records = ShardOps::records_for(shard.as_ref(), vec![key_bytes(&1u32)]).await;

    assert!(wrote.load(Ordering::Relaxed));
    let newer = Bytes::from(postcard::to_stdvec("newer").expect("encodes"));
    assert_eq!(sent(&records), [(1, Some(newer))]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_answer_to_keys_that_keeps_losing_reads_under_the_stripe_lock() {
    let (shard, dir) = cold_shard("serve-losing", 0);
    spill_all(&shard, [1, 2]).await;
    let runs = keep_losing(&shard);

    let records = ShardOps::records_for(shard.as_ref(), vec![key_bytes(&1u32)]).await;

    assert_eq!(sent(&records), [(1, Some(encoded(1)))]);
    assert_eq!(*runs.lock().expect("lock"), [false, false, true]);

    // A record that rotates out on every read, the locked one included, is
    // unreadable and keeps its row.
    shard.engine.set_probe_hook(|_| {});
    tier(&shard).rotate_reads(true);
    let asked = vec![key_bytes(&1u32)];
    let (records, unreadable) = ShardOps::records_for_fetch(shard.as_ref(), asked.clone()).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(unreadable, asked);
    assert!(row(&shard, 1).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A shard holding, in one bucket, a tombstone, a cold row, a keyed spilled
/// entry and an entry still in RAM, with the bucket and the four keys in that
/// order. `others` are written first and end up spilled.
async fn one_of_each(
    label: &str,
    others: &[u32],
) -> (Arc<Shard<u32, String>>, u16, [u32; 4], PathBuf) {
    let (shard, dir) = cold_shard_in(label, Mode::Replicated, 1);
    let (bucket, keys) = keys_of_one_bucket(4);
    let [dead, keyed, first, last] = [keys[0], keys[1], keys[2], keys[3]];
    shard.insert(dead, value(dead)).await.expect("insert");
    shard.remove(&dead).await.expect("remove");
    for &other in others {
        shard.insert(other, value(other)).await.expect("insert");
    }
    shard
        .insert_with_ttl(keyed, value(keyed), Duration::from_secs(3600))
        .await
        .expect("insert");
    shard.insert(first, value(first)).await.expect("insert");
    shard.insert(last, value(last)).await.expect("insert");
    settled(&shard).await;
    // One of the last two writes stays in RAM.
    let (cold, hot) = if shard.get_sync(&first).is_none() {
        (first, last)
    } else {
        (last, first)
    };
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, cold).is_some()).await);
    assert_eq!(shard.get_sync(&hot), Some(value(hot)), "hot");
    assert_eq!(shard.get_sync(&keyed), None, "spilled");
    assert!(row(&shard, keyed).is_none(), "a TTL entry stays keyed");
    (shard, bucket, [dead, cold, keyed, hot], dir)
}

#[tokio::test]
async fn records_for_hashes_serves_a_tombstone_a_hot_a_keyed_and_a_cold_key() {
    let (shard, bucket, keys, dir) = one_of_each("serve-hashes", &[]).await;
    let [dead, cold, keyed, hot] = keys;
    let mut expected = vec![
        (dead, None),
        (cold, Some(encoded(cold))),
        (keyed, Some(encoded(keyed))),
        (hot, Some(encoded(hot))),
    ];
    expected.sort_unstable();
    let wanted: Vec<u64> = keys.iter().map(|&key| hash(key)).collect();

    let records = ShardOps::records_for_hashes(shard.as_ref(), bucket, wanted.clone()).await;
    assert_eq!(sent(&records), expected);

    let one = ShardOps::records_for_hashes(shard.as_ref(), bucket, vec![hash(cold)]).await;
    assert_eq!(sent(&one), [(cold, Some(encoded(cold)))]);
    let none = ShardOps::records_for_hashes(shard.as_ref(), bucket, vec![hash(cold) ^ 1]).await;
    assert_eq!(none, Vec::<WireRecord>::new());
    let elsewhere = ShardOps::records_for_hashes(shard.as_ref(), u16::MAX, wanted.clone()).await;
    assert_eq!(elsewhere, Vec::<WireRecord>::new());

    // A record that cannot be read leaves its key out and no other.
    let reads_before = read_calls(&shard);
    tier(&shard).fail_reads(true);
    let records = ShardOps::records_for_hashes(shard.as_ref(), bucket, wanted).await;
    let left: Vec<u32> = sent(&records).into_iter().map(|(key, _)| key).collect();
    let mut resident = vec![dead, hot];
    resident.sort_unstable();
    assert_eq!(left, resident);
    assert_eq!(read_calls(&shard) - reads_before, 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_for_hashes_reads_only_the_wanted_rows_and_counts_the_hit() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("serve-one-hash", 0);
    let (bucket, keys) = keys_of_one_bucket(2);
    spill_all(&shard, keys.clone()).await;
    let _ = reads(&snapshotter);
    let before = read_calls(&shard);

    let records = ShardOps::records_for_hashes(shard.as_ref(), bucket, vec![hash(keys[0])]).await;

    assert_eq!(sent(&records), [(keys[0], Some(encoded(keys[0])))]);
    assert_eq!(read_calls(&shard) - before, 1, "no other row is read");
    assert_eq!(reads(&snapshotter), counts(&[("hit", 1)]));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_for_serves_a_spilled_entry_that_keeps_its_key() {
    let (shard, dir) = cold_shard_in("serve-keyed", Mode::Replicated, 0);
    shard
        .insert_with_ttl(1, value(1), Duration::from_secs(3600))
        .await
        .expect("insert");
    settled(&shard).await;
    assert_eq!(shard.get_sync(&1), None, "spilled");
    assert!(row(&shard, 1).is_none(), "a TTL entry stays keyed");
    let asked = vec![key_bytes(&1u32)];

    let records = ShardOps::records_for(shard.as_ref(), asked.clone()).await;
    assert_eq!(sent(&records), [(1, Some(encoded(1)))]);
    assert!(records[0].expires_at_ms.is_some(), "with its deadline");
    let (fetched, unreadable) = ShardOps::records_for_fetch(shard.as_ref(), asked.clone()).await;
    assert_eq!(fetched, records);
    assert_eq!(unreadable, Vec::<Bytes>::new());

    tier(&shard).fail_reads(true);
    let (fetched, unreadable) = ShardOps::records_for_fetch(shard.as_ref(), asked.clone()).await;
    assert_eq!(fetched, Vec::<WireRecord>::new());
    assert_eq!(unreadable, asked);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A listing for a donation names the bucket, or part, of each row it cannot
/// read, since the listing lacks that row's key.
#[tokio::test]
async fn a_donor_listing_names_the_groups_whose_rows_cannot_be_read() {
    let (shard, dir) = cold_shard("serve-donor-listing", 0);
    spill_all(&shard, [1]).await;
    let part = PartId::of_key(&key_bytes(&1u32));
    let bucket = part.bucket();
    let named = BucketPart {
        bucket,
        part: part.part(),
    };
    let listed = |entries: &[KeyVersion]| -> Vec<Bytes> {
        entries.iter().map(|entry| entry.key.clone()).collect()
    };

    for failing in [false, true, false] {
        tier(&shard).fail_reads(failing);
        let keys = if failing {
            Vec::new()
        } else {
            vec![key_bytes(&1u32)]
        };

        let (buckets, lacking) =
            ShardOps::donor_entries_for_buckets(shard.as_ref(), vec![bucket]).await;
        assert_eq!(buckets.len(), 1);
        assert_eq!(listed(&buckets[0].1), keys);
        assert_eq!(lacking, if failing { vec![bucket] } else { Vec::new() });

        let (parts, lacking) = ShardOps::donor_entries_for_parts(shard.as_ref(), vec![named]).await;
        assert_eq!(parts.len(), 1);
        assert_eq!(listed(&parts[0].1), keys);
        assert_eq!(lacking, if failing { vec![named] } else { Vec::new() });
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A classic listing holds every key, so it names no group, whatever the disk
/// does.
#[tokio::test]
async fn a_donor_listing_of_a_classic_shard_lacks_nothing() {
    let dir = temp_dir("serve-donor-classic");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(false);
    let shard = Shard::<u32, String>::new(
        SmolStr::new("serve-donor-classic"),
        Mode::Local,
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_spill(&cfg)
    .expect("tier opens");
    shard.insert(1, value(1)).await.expect("insert");
    settled(&shard).await;
    tier(&shard).fail_reads(true);
    let part = PartId::of_key(&key_bytes(&1u32));
    let named = BucketPart {
        bucket: part.bucket(),
        part: part.part(),
    };

    let (buckets, lacking) = ShardOps::donor_entries_for_buckets(&shard, vec![part.bucket()]).await;
    assert_eq!(buckets[0].1.len(), 1);
    assert_eq!(lacking, Vec::<u16>::new());
    let (parts, lacking) = ShardOps::donor_entries_for_parts(&shard, vec![named]).await;
    assert_eq!(parts[0].1.len(), 1);
    assert_eq!(lacking, Vec::<BucketPart>::new());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A semaphore closed after the last unlocked read leaves the row the locked
/// read would take, and the transfer does not vouch for it.
#[tokio::test]
async fn a_state_transfer_counts_a_row_its_locked_read_has_no_permit_for() {
    let (shard, dir) = cold_shard("serve-no-permit", 0);
    spill_all(&shard, [1]).await;
    tier(&shard).rotate_reads(true);
    let semaphore = Arc::clone(&shard.spill_read.get().expect("a tier").semaphore);
    let rounds = crate::store::shard_spill::SPILL_READ_ROUNDS;
    let mut seen = 0;
    shard.engine.set_read_hook(move || {
        seen += 1;
        if seen == rounds {
            semaphore.close();
        }
    });
    let before = read_calls(&shard);

    let (records, unread) = transfer(&shard).await;

    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(unread, 1);
    assert_eq!(read_calls(&shard) - before, u64::from(rounds));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_for_hashes_reads_nothing_for_a_part_it_does_not_serve() {
    let (tracker, views) = OwnershipTracker::seed(
        NodeId::from(1u64),
        &[],
        &HashMap::new(),
        &SmolStr::new("serve-unowned"),
        NonZeroU8::MIN,
    );
    let residency = Arc::new(ResidencySet::new());
    let dir = temp_dir("serve-unowned");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new("serve-unowned"),
        Mode::distributed(),
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_ownership(tracker, residency)
    .with_spill(&cfg)
    .expect("tier opens");
    let me = NodeId::from(1u64);
    views
        .send(Arc::new(OwnershipView::compute(
            me,
            vec![me],
            NonZeroU8::MIN,
        )))
        .expect("the tracker holds a receiver");
    spill_all(&shard, [1]).await;
    let part = PartId::of_key(&key_bytes(&1u32));
    let elsewhere = (2..100u64)
        .map(|peer| OwnershipView::compute(me, vec![me, NodeId::from(peer)], NonZeroU8::MIN))
        .find(|view| !view.owns(part))
        .expect("some peer outranks this node for the part");
    views
        .send(Arc::new(elsewhere))
        .expect("the tracker holds a receiver");
    let before = read_calls(&shard);

    let records = ShardOps::records_for_hashes(&shard, part.bucket(), vec![hash(1)]).await;

    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(read_calls(&shard), before);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_state_transfer_sends_every_cold_entry_once() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (bucket, _) = keys_of_one_bucket(1);
    let others: Vec<u32> = (1..200)
        .filter(|key| bucket_of(&key_bytes(key)) != bucket)
        .take(40)
        .collect();
    let (shard, _bucket, keys, dir) = one_of_each("serve-transfer", &others).await;
    let [dead, cold, keyed, hot] = keys;
    let mut expected: Vec<(u32, Option<Bytes>)> = others
        .iter()
        .chain(&[cold, keyed, hot])
        .map(|&key| (key, Some(encoded(key))))
        .chain([(dead, None)])
        .collect();
    expected.sort_unstable();
    let _ = reads(&snapshotter);

    let (records, unread) = transfer(&shard).await;
    assert_eq!(sent(&records), expected);
    assert_eq!(unread, 0);
    let read = reads(&snapshotter);
    assert_eq!(read.len(), 1, "{read:?}");
    assert!(read["hit"] >= 42, "every spilled record is read: {read:?}");

    // One failed read is taken again, and nothing is sent twice.
    tier(&shard).fail_next_reads(1);
    let (records, unread) = transfer(&shard).await;
    assert_eq!(sent(&records), expected);
    assert_eq!(unread, 0);
    assert_eq!(reads(&snapshotter).get("io_error"), Some(&1));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_state_transfer_sends_each_of_two_colliding_keys_once() {
    let (shard, dir) = cold_shard("serve-collide", 0);
    let _ = collide(&shard).await;
    let both = [(1, Some(encoded(1))), (2, Some(encoded(2)))];

    let (records, unread) = transfer(&shard).await;
    assert_eq!(sent(&records), both);
    assert_eq!(unread, 0);

    // The second look at the hash reads both rows again.
    tier(&shard).fail_next_reads(1);
    let (records, unread) = transfer(&shard).await;
    assert_eq!(sent(&records), both);
    assert_eq!(unread, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_state_transfer_counts_an_unreadable_cold_row_in_unread() {
    let warnings = Warnings::default();
    let _subscriber = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::layer::SubscriberExt::with(
            tracing_subscriber::registry(),
            warnings.clone(),
        ),
    );
    let (shard, dir) = cold_shard("serve-unread", 0);
    spill_all(&shard, [1, 2, 3]).await;
    corrupt_on_disk(&dir, &value(1));

    let (records, unread) = transfer(&shard).await;
    assert_eq!(sent(&records).len(), 2);
    assert_eq!(unread, 1, "a damaged record is counted once");
    assert!(row(&shard, 1).is_none(), "and its row dropped");

    tier(&shard).fail_reads(true);
    warnings.0.lock().expect("lock").clear();
    let (records, unread) = transfer(&shard).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(unread, 2);
    let seen = warnings.0.lock().expect("lock").clone();
    let failed = seen
        .iter()
        .filter(|line| line.contains("anti-entropy/snapshot read failed"))
        .count();
    assert_eq!(failed, 2, "one warning a pass: {seen:?}");
    assert!(
        seen.iter().any(|line| line.contains("not reported done")),
        "{seen:?}"
    );

    // A closed semaphore reads nothing and vouches for nothing.
    tier(&shard).fail_reads(false);
    let before = read_calls(&shard);
    Arc::clone(&shard.spill_read.get().expect("a tier").semaphore).close();
    let (records, unread) = transfer(&shard).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(unread, 2);
    assert_eq!(read_calls(&shard), before);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_state_transfer_counts_a_damaged_row_another_read_drops_first() {
    let (shard, dir) = cold_shard("serve-dropped-first", 0);
    spill_all(&shard, [1, 2]).await;
    corrupt_on_disk(&dir, &value(1));
    let hit = row(&shard, 1).expect("a row");
    let engine = Arc::downgrade(&shard.engine);
    // Runs before each read, so the row is gone once it is read.
    shard.engine.set_read_hook(move || {
        let engine = engine.upgrade().expect("the shard holds its engine");
        engine.drop_unreadable_spilled(&[], hit.hash, hit.loc, Unreadable::Damaged);
    });

    let (records, unread) = transfer(&shard).await;

    assert_eq!(sent(&records), [(2, Some(encoded(2)))]);
    assert_eq!(unread, 1, "the donor does not vouch for the key it lost");
    assert!(row(&shard, 1).is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn the_fan_out_reads_a_lapsed_cold_write() {
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000_000));
    let reader = Arc::clone(&clock);
    let dir = temp_dir("serve-fan-out-lapsed");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = Shard::<u32, String>::new(
        SmolStr::new("serve-fan-out-lapsed"),
        Mode::Local,
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_clock(Arc::new(move || reader.load(Ordering::Relaxed)))
    .with_spill(&cfg)
    .expect("tier opens");
    shard
        .insert_with_ttl(1, value(1), Duration::from_secs(1))
        .await
        .expect("insert");
    spill_all(&shard, [2]).await;
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, 1).is_some()).await);
    let writes: Vec<(u32, Hlc)> = [1, 2]
        .map(|key| (key, ver_on_disk(&shard, &row(&shard, key).expect("a row"))))
        .to_vec();
    clock.store(1_002_000, Ordering::Relaxed);
    let before = read_calls(&shard);

    let fan = shard.fan_out_records(&writes).await;

    assert_eq!(sent(&fan.records), [(2, Some(encoded(2)))]);
    assert_eq!(fan.departed.len(), 1, "the lapsed write invalidates peers");
    assert_eq!(fan.departed[0].key, key_bytes(&1u32));
    assert_eq!(fan.departed[0].ver, writes[0].1);
    assert_eq!(
        read_calls(&shard) - before,
        1,
        "only the live write is read"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_locked_record_read_answers_from_ram_a_keyed_entry_or_the_rows() {
    let (shard, _bucket, keys, dir) = one_of_each("serve-locked", &[]).await;
    let [dead, cold, keyed, hot] = keys;
    let now = shard.now_ms();
    let read = |key: u32| {
        shard
            .engine
            .read_record_locked(&key_bytes(&key), now, Lapsed::Hidden, |_| true)
    };

    assert!(matches!(read(dead), LockedRecord::Ram(Some(rec)) if rec.value.is_none()));
    assert!(matches!(read(hot), LockedRecord::Ram(Some(rec)) if rec.value.is_some()));
    assert!(matches!(read(9u32), LockedRecord::Cold(reads) if reads.is_empty()));
    assert!(matches!(read(keyed), LockedRecord::Keyed(pointer) if pointer.0 == key_bytes(&keyed)));
    assert!(matches!(read(cold), LockedRecord::Cold(reads) if reads.len() == 1));
    assert!(matches!(
        shard
            .engine
            .read_record_locked(&key_bytes(&cold), now, Lapsed::Hidden, |_| false),
        LockedRecord::Cold(reads) if reads.is_empty()
    ));

    let looked = shard.engine.cold_lookups(
        &[dead, cold, keyed, hot, 9u32].map(|key| key_bytes(&key)),
        now,
        Lapsed::Hidden,
    );
    assert_eq!(looked.records.len(), 2, "the tombstone and the hot entry");
    assert_eq!(looked.keyed.len(), 1);
    assert_eq!(looked.cold.len(), 1);
    assert_eq!(looked.cold[0].0, key_bytes(&cold));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_moved_hash_hands_a_value_read_its_keyed_entries() {
    let (shard, _bucket, keys, dir) = one_of_each("serve-moved", &[]).await;
    let keyed = keys[2];
    let now = shard.now_ms();
    for values in [true, false] {
        let mut pointers = Vec::new();
        let mut found = Vec::new();
        let rows = shard.engine.resolve_moved(
            &[hash(keyed)],
            now,
            values,
            &mut pointers,
            &mut |key, _, _, _| found.push(key),
        );
        assert_eq!(rows, Vec::new());
        assert_eq!(pointers.len(), usize::from(values));
        assert_eq!(found.len(), usize::from(!values));

        let observed = Mutex::new(0);
        let observe = |_: &crate::store::engine::ColdRead, _: std::time::Instant| {
            *observed.lock().expect("lock") += 1;
        };
        let reading = crate::store::engine::Reading {
            values,
            observe: &observe,
        };
        let mut found = Vec::new();
        let pass = shard.engine.read_listed_locked(
            &[hash(keyed), hash(keys[1])],
            now,
            &reading,
            &mut |key, _, _, _| found.push(key),
        );
        assert_eq!(pass.keyed.len(), usize::from(values));
        assert_eq!(found.len(), 2 - usize::from(values));
        assert_eq!(*observed.lock().expect("lock"), 1, "the cold row is read");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn records_for_hashes_of_a_classic_shard_answers_from_its_listing() {
    let dir = temp_dir("serve-hashes-classic");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(false);
    let (shard, dir) = spill_shard_over(&cfg, "serve-hashes-classic", Mode::Replicated, 0, dir);
    shard.insert(1, value(1)).await.expect("insert");
    settled(&shard).await;

    let records =
        ShardOps::records_for_hashes(&shard, bucket_of(&key_bytes(&1u32)), vec![hash(1)]).await;

    assert_eq!(sent(&records), [(1, Some(encoded(1)))]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A state transfer's listing counts each read of a record it cannot list its
/// key from, two for a record that stays unreadable. An anti-entropy listing
/// counts none, and neither counts a record whose key the listing names.
#[tokio::test]
async fn a_donor_listing_counts_only_the_records_it_cannot_list() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_shard("serve-donor-listing", 0);
    let (bucket, keys) = keys_of_one_bucket(2);
    spill_all(&shard, keys.clone()).await;
    let _ = reads(&snapshotter);

    let (listed, lacking) = ShardOps::donor_entries_for_buckets(shard.as_ref(), vec![bucket]).await;
    assert_eq!(listed[0].1.len(), 2);
    assert_eq!(lacking, Vec::<u16>::new());
    assert_eq!(reads(&snapshotter), counts(&[]));

    let parts: Vec<BucketPart> = keys
        .iter()
        .map(|key| {
            let part = PartId::of_key(&key_bytes(key));
            BucketPart {
                bucket: part.bucket(),
                part: part.part(),
            }
        })
        .collect();
    let mut wanted = parts.clone();
    wanted.sort_unstable_by_key(|part| (part.bucket, part.part));
    wanted.dedup();
    let (listed, lacking) = ShardOps::donor_entries_for_parts(shard.as_ref(), wanted.clone()).await;
    let named: usize = listed.iter().map(|(_, entries)| entries.len()).sum();
    assert_eq!((named, lacking), (2, Vec::new()));
    assert_eq!(reads(&snapshotter), counts(&[]));

    // One failed read is looked at again, and the key is listed.
    tier(&shard).fail_next_reads(1);
    let (listed, lacking) = ShardOps::donor_entries_for_buckets(shard.as_ref(), vec![bucket]).await;
    assert_eq!(listed[0].1.len(), 2);
    assert_eq!(lacking, Vec::<u16>::new());
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1)]));

    tier(&shard).fail_reads(true);
    let _ = ShardOps::entries_for_buckets(shard.as_ref(), vec![bucket]).await;
    let _ = ShardOps::bucket_entries(shard.as_ref(), bucket).await;
    let _ = ShardOps::entries_for_parts(shard.as_ref(), wanted.clone()).await;
    assert_eq!(reads(&snapshotter), counts(&[]));
    let (listed, lacking) = ShardOps::donor_entries_for_buckets(shard.as_ref(), vec![bucket]).await;
    assert_eq!(listed[0].1, Vec::new());
    assert_eq!(lacking, [bucket]);
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 4)]));
    let (_, lacking) = ShardOps::donor_entries_for_parts(shard.as_ref(), wanted.clone()).await;
    assert_eq!(lacking, wanted);
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 4)]));

    tier(&shard).fail_reads(false);
    corrupt_on_disk(&dir, &value(keys[0]));
    let (listed, lacking) = ShardOps::donor_entries_for_buckets(shard.as_ref(), vec![bucket]).await;
    assert_eq!(listed[0].1.len(), 1);
    assert_eq!(lacking, Vec::<u16>::new(), "a damaged row is dropped");
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    let _ = std::fs::remove_dir_all(&dir);
}
