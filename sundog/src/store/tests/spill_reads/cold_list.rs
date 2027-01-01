//! Enumerations of a shard whose spill tier keeps no key for a spilled entry:
//! `keys`, `for_each_key`, `clear` and the anti-entropy listings read the
//! records that name the keys, and list every key held while the read runs.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::thread::ThreadId;

use tracing_subscriber::layer::SubscriberExt as _;

use super::cold::{
    assert_counts, cold_shard, cold_shard_in, collide, hash, row, settled, spill_all, value,
};
use super::unreadable::{Warnings, corrupt_on_disk};
use super::*;
use crate::store::engine::hash_key_bytes;

fn tier(shard: &Shard<u32, String>) -> Arc<SpillTier> {
    Arc::clone(shard.engine.spill().expect("a tier"))
}

/// `keys()` sorted.
fn sorted_keys(shard: &Shard<u32, String>) -> Vec<u32> {
    let mut keys = shard.keys();
    keys.sort_unstable();
    keys
}

/// What `for_each_key` visits, sorted.
fn visited(shard: &Shard<u32, String>) -> Vec<u32> {
    let mut keys = Vec::new();
    shard.for_each_key(|key| keys.push(key));
    keys.sort_unstable();
    keys
}

fn bucket_of_key(key: u32) -> u16 {
    PartId::of_key(&key_bytes(&key)).bucket()
}

/// The keys `entries` name, sorted.
fn listed_keys(entries: &[KeyVersion]) -> Vec<u32> {
    let mut keys: Vec<u32> = entries
        .iter()
        .map(|entry| postcard::from_bytes(&entry.key).expect("decodes"))
        .collect();
    keys.sort_unstable();
    keys
}

/// Waits, with no runtime, for every hand-off to the flusher to resolve.
fn settled_blocking(shard: &Shard<u32, String>) {
    let deadline = std::time::Instant::now() + POLL_TIMEOUT;
    while shard.engine.debug_pending_spill_weight() != 0 {
        assert!(std::time::Instant::now() < deadline, "hand-offs settle");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[tokio::test]
async fn keys_and_for_each_key_return_cold_keys() {
    let (shard, dir) = cold_shard("list-keys", 1);
    for key in 1..=8 {
        shard.insert(key, value(key)).await.expect("insert");
    }
    settled(&shard).await;
    assert!(
        poll_until(POLL_TIMEOUT, || (1..=8)
            .filter(|&key| row(&shard, key).is_some())
            .count()
            >= 6)
        .await
    );
    shard.remove(&3).await.expect("remove");
    let _ = shard.engine.debug_take_read_threads();

    assert_eq!(sorted_keys(&shard), [1, 2, 4, 5, 6, 7, 8]);
    let threads = shard.engine.debug_take_read_threads();
    assert!(!threads.is_empty(), "the cold keys are read");
    assert!(
        threads.iter().all(|&id| id == std::thread::current().id()),
        "a sync listing reads on the calling thread"
    );
    assert_eq!(visited(&shard), [1, 2, 4, 5, 6, 7, 8]);
    assert_counts(&shard, 7);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn keys_names_each_of_two_colliding_keys_once() {
    let (shard, dir) = cold_shard("list-collide", 0);
    let _ = collide(&shard).await;

    assert_eq!(sorted_keys(&shard), [1, 2]);
    assert_eq!(visited(&shard), [1, 2]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tier of four small regions, holding nothing in RAM past `max_capacity`
/// entries.
fn small_regions(label: &str, max_capacity: u64) -> (Arc<Shard<u32, String>>, PathBuf) {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 4 * 4096)
        .region_bytes(4096)
        .fingerprint_index(true);
    let (shard, dir) = spill_shard_over(&cfg, label, Mode::Local, max_capacity, dir);
    (Arc::new(shard), dir)
}

/// Writes keys of other buckets than key 1's, from `next` up, until `done`.
fn fill_until(shard: &Shard<u32, String>, next: &AtomicUsize, mut done: impl FnMut() -> bool) {
    let avoid = bucket_of_key(1);
    for _ in 0..200 {
        if done() {
            return;
        }
        let key = loop {
            let key = u32::try_from(next.fetch_add(1, Ordering::Relaxed)).expect("a small key");
            if bucket_of_key(key) != avoid {
                break key;
            }
        };
        shard
            .insert_sync(key, "f".repeat(900))
            .expect("filler insert");
        settled_blocking(shard);
    }
    panic!("the filler never got there");
}

/// Leaves key 1 alone in the tier, in a cold row of a region the tier has
/// moved on from, so that its next record lands in a later one.
fn key_1_behind_the_active_region(shard: &Shard<u32, String>, next: &AtomicUsize) {
    shard.insert_sync(1, value(1)).expect("insert");
    settled_blocking(shard);
    fill_until(shard, next, || {
        (100..u32::try_from(next.load(Ordering::Relaxed)).expect("small"))
            .any(|key| row(shard, key).is_some_and(|hit| hit.loc.region != 0))
    });
    let others: Vec<u16> = (0..1024).filter(|&b| b != bucket_of_key(1)).collect();
    let _ = shard.engine.release_buckets(&others);
    assert!(row(shard, 1).is_some_and(|hit| hit.loc.region == 0));
}

/// Makes the first record read after this call run `change` and then rotate
/// key 1's original record out before it is read. Returns whether it ran.
fn move_and_rotate_on_read(
    shard: &Arc<Shard<u32, String>>,
    next: &Arc<AtomicUsize>,
    change: impl Fn(&Shard<u32, String>) + Send + 'static,
) -> Arc<AtomicBool> {
    let ran = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&ran);
    let next = Arc::clone(next);
    let weak = Arc::downgrade(shard);
    let original = row(shard, 1).expect("a row").loc;
    shard.engine.set_read_hook(move || {
        if seen.swap(true, Ordering::Relaxed) {
            return;
        }
        let shard = weak.upgrade().expect("the shard lives");
        change(&shard);
        settled_blocking(&shard);
        let tier = tier(&shard);
        fill_until(&shard, &next, || {
            matches!(
                tier.read_record(original),
                Ok(crate::store::spill::SpillReadAt::Rotated)
            )
        });
    });
    ran
}

fn promote_key_1(shard: &Shard<u32, String>) {
    let hit = row(shard, 1).expect("a row");
    let Ok(crate::store::spill::SpillReadAt::Found(record)) = tier(shard).read_record(hit.loc)
    else {
        panic!("the record reads");
    };
    let stored: String = postcard::from_bytes(&record.encoded).expect("decodes");
    assert!(shard.engine.promote_locked(
        &key_bytes(&1u32),
        hash(1),
        record.ver,
        &stored,
        &record.encoded,
        shard.now_ms(),
    ));
}

fn overwrite_key_1(shard: &Shard<u32, String>) {
    shard.insert_sync(1, "another".into()).expect("overwrite");
}

/// Lists key 1, changing it with `change` and rotating its first record out
/// between the collection and the read, with `keys`, `for_each_key` and a
/// bucket listing.
async fn lists_key_1_through(label: &str, max_capacity: u64, change: fn(&Shard<u32, String>)) {
    for way in ["keys", "for_each_key", "bucket_entries"] {
        let (shard, dir) = small_regions(&format!("{label}-{way}"), max_capacity);
        let next = Arc::new(AtomicUsize::new(100));
        key_1_behind_the_active_region(&shard, &next);
        let ran = move_and_rotate_on_read(&shard, &next, change);

        let listed = match way {
            "keys" => sorted_keys(&shard),
            "for_each_key" => visited(&shard),
            _ => listed_keys(&ShardOps::bucket_entries(&*shard, bucket_of_key(1)).await),
        };

        assert!(ran.load(Ordering::Relaxed), "{way}: the hook ran");
        assert!(listed.contains(&1), "{way}: {listed:?}");
        assert_eq!(
            listed.iter().filter(|&&key| key == 1).count(),
            1,
            "{way}: listed once"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_promoted_and_rotated_during_enumeration_is_still_listed() {
    lists_key_1_through("list-promoted", 1, promote_key_1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_overwritten_and_rotated_during_enumeration_is_still_listed() {
    lists_key_1_through("list-overwritten", 0, overwrite_key_1).await;
}

#[tokio::test]
async fn a_listing_whose_read_fails_after_the_entry_moved_lists_it_from_its_new_place() {
    let (shard, dir) = cold_shard("list-failed-moved", 0);
    spill_all(&shard, [1]).await;
    let weak = Arc::downgrade(&shard);
    let ran = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&ran);
    shard.engine.set_read_hook(move || {
        if seen.swap(true, Ordering::Relaxed) {
            return;
        }
        let shard = weak.upgrade().expect("the shard lives");
        shard.insert_sync(1, "another".into()).expect("overwrite");
        settled_blocking(&shard);
        tier(&shard).fail_next_reads(1);
    });

    assert_eq!(sorted_keys(&shard), [1]);
    assert!(ran.load(Ordering::Relaxed));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_listing_of_a_damaged_record_replaced_before_its_read_lists_the_key() {
    let (shard, dir) = cold_shard("list-damaged-moved", 0);
    spill_all(&shard, [1]).await;
    corrupt_on_disk(&dir, &value(1));
    let weak = Arc::downgrade(&shard);
    let ran = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&ran);
    shard.engine.set_read_hook(move || {
        if seen.swap(true, Ordering::Relaxed) {
            return;
        }
        let shard = weak.upgrade().expect("the shard lives");
        shard.insert_sync(1, "another".into()).expect("overwrite");
        settled_blocking(&shard);
    });

    assert_eq!(sorted_keys(&shard), [1]);
    assert!(ran.load(Ordering::Relaxed));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_unreadable_row_looked_up_again_is_counted_once() {
    let (shard, dir) = cold_shard("list-counted-once", 0);
    let _ = collide(&shard).await;
    let tier = tier(&shard);
    let mut calls = 0;
    // One row fails and the other rotates, so both are looked up again, and
    // every later read fails.
    shard.engine.set_read_hook(move || {
        match calls {
            0 => tier.fail_next_reads(1),
            1 => tier.rotate_reads(true),
            _ => {
                tier.rotate_reads(false);
                tier.fail_reads(true);
            }
        }
        calls += 1;
    });

    let err = shard.clear().await.expect_err("neither key can be read");

    assert!(
        matches!(&err, CacheError::SpillUnreadable { keys: 2, .. }),
        "{err:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Makes the first two record reads report their records rotated out.
fn rotate_two_reads(shard: &Arc<Shard<u32, String>>) -> Arc<AtomicUsize> {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let tier = tier(shard);
    shard.engine.set_read_hook(move || {
        let call = seen.fetch_add(1, Ordering::Relaxed);
        tier.rotate_reads(call < 2);
    });
    calls
}

#[tokio::test]
async fn a_listing_that_keeps_losing_reads_under_the_stripe_lock() {
    let (shard, dir) = cold_shard("list-losing", 0);
    spill_all(&shard, [1]).await;
    let locked = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&locked);
    let engine = Arc::downgrade(&shard.engine);
    shard.engine.set_probe_hook(move |held| {
        let engine = engine.upgrade().expect("the engine lives");
        let bucket = engine::stripe_index_from_hash(hash(1));
        seen.lock()
            .expect("lock")
            .push(held && engine.stripe_lock(bucket).try_write().is_none());
    });

    let calls = rotate_two_reads(&shard);
    assert_eq!(sorted_keys(&shard), [1]);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    let calls = rotate_two_reads(&shard);
    let listed = ShardOps::bucket_entries(&*shard, bucket_of_key(1)).await;
    assert_eq!(listed_keys(&listed), [1]);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(*locked.lock().expect("lock"), [true, true]);

    // Rotated on every read, the locked one included: no key, and the row
    // stays.
    shard.engine.set_read_hook(|| {});
    tier(&shard).rotate_reads(true);
    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());
    assert!(row(&shard, 1).is_some());
    tier(&shard).rotate_reads(false);
    assert_eq!(sorted_keys(&shard), [1]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_listing_drops_a_damaged_record_and_leaves_an_unreadable_one() {
    let (shard, dir) = cold_shard("list-damaged", 0);
    spill_all(&shard, [1, 2]).await;

    tier(&shard).fail_reads(true);
    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());
    assert_eq!(
        listed_keys(&ShardOps::bucket_entries(&*shard, bucket_of_key(1)).await),
        Vec::<u32>::new()
    );
    tier(&shard).fail_reads(false);
    assert_counts(&shard, 2);

    corrupt_on_disk(&dir, &value(1));
    assert_eq!(sorted_keys(&shard), [2]);
    assert_eq!(row(&shard, 1), None, "the damaged row is dropped");
    assert_counts(&shard, 1);

    corrupt_on_disk(&dir, &value(2));
    let listed = ShardOps::bucket_entries(&*shard, bucket_of_key(2)).await;
    assert_eq!(listed_keys(&listed), Vec::<u32>::new());
    assert_counts(&shard, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_tombstones_cold_keys() {
    let (shard, dir) = cold_shard_in("list-clear", Mode::Replicated, 1);
    for key in 1..=6 {
        shard.insert(key, value(key)).await.expect("insert");
    }
    settled(&shard).await;
    assert!(
        poll_until(POLL_TIMEOUT, || (1..=6)
            .any(|key| row(&shard, key).is_some()))
        .await
    );
    let _ = shard.engine.debug_take_read_threads();

    shard.clear().await.expect("clear");

    let threads: Vec<ThreadId> = shard.engine.debug_take_read_threads();
    assert!(!threads.is_empty(), "the cold keys are read");
    assert!(
        threads.iter().all(|&id| id != std::thread::current().id()),
        "an async clear reads nothing on a runtime worker"
    );
    for key in 1..=6 {
        assert_eq!(row(&shard, key), None, "key {key}");
        assert!(
            matches!(
                shard.local_record_off_thread(&key_bytes(&key)).await.1,
                crate::explain::LocalRecord::Tombstone { .. }
            ),
            "key {key}"
        );
    }
    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());
    assert_counts(&shard, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_reports_spill_unreadable_and_keeps_the_row() {
    let (shard, dir) = cold_shard("list-clear-unreadable", 1);
    shard.insert(1, value(1)).await.expect("insert");
    shard.insert(2, value(2)).await.expect("insert");
    settled(&shard).await;
    let cold = if row(&shard, 1).is_some() { 1 } else { 2 };
    assert!(poll_until(POLL_TIMEOUT, || row(&shard, cold).is_some()).await);

    tier(&shard).fail_reads(true);
    let err = shard.clear().await.expect_err("a key cannot be read");
    assert!(
        matches!(&err, CacheError::SpillUnreadable { cache, keys: 1 }
            if cache.as_str() == "list-clear-unreadable"),
        "{err:?}"
    );
    tier(&shard).fail_reads(false);

    assert!(row(&shard, cold).is_some(), "the unread row stays");
    assert!(
        !shard.contains_key(&(3 - cold)).await,
        "the other is removed"
    );
    assert_eq!(shard.get(&cold).await, Some(value(cold)));
    shard.clear().await.expect("clear");
    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `Mode::Replicated` shard over a tier of `fingerprint_index`'s layout,
/// holding one entry in RAM.
fn listing_shard(label: &str, fingerprint_index: bool) -> (Arc<Shard<u32, String>>, PathBuf) {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(fingerprint_index);
    let (shard, dir) = spill_shard_over(&cfg, label, Mode::Replicated, 1, dir);
    (Arc::new(shard), dir)
}

fn sorted_listing<G: Copy + Ord>(
    mut listing: Vec<(G, Vec<KeyVersion>)>,
) -> Vec<(G, Vec<(Bytes, Hlc)>)> {
    listing.sort_unstable_by_key(|&(group, _)| group);
    listing
        .into_iter()
        .map(|(group, entries)| {
            let mut entries: Vec<(Bytes, Hlc)> = entries
                .into_iter()
                .map(|entry| (entry.key, entry.version))
                .collect();
            entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            (group, entries)
        })
        .collect()
}

#[tokio::test]
async fn bucket_and_part_listings_match_the_classic_listing() {
    let (classic, classic_dir) = listing_shard("list-match-classic", false);
    let (cold, cold_dir) = listing_shard("list-match-cold", true);
    let now = now_ms();
    let record = |key: u32, value: Option<&str>, expires_at_ms: Option<u64>| WireRecord {
        key: key_bytes(&key),
        value: value.map(|v| Bytes::from(postcard::to_stdvec(v).expect("encodes"))),
        ver: hlc(now + u64::from(key), 2),
        expires_at_ms,
    };
    let mut records: Vec<WireRecord> = (1..=40).map(|key| record(key, Some("v"), None)).collect();
    records.extend((41..=44).map(|key| record(key, Some("ttl"), Some(now + 3_600_000))));
    records.extend((45..=48).map(|key| record(key, Some("gone"), Some(now.saturating_sub(1)))));
    records.extend((49..=52).map(|key| record(key, None, None)));
    for shard in [&classic, &cold] {
        ShardOps::apply_remote_batch(&**shard, records.clone()).await;
        settled(shard).await;
    }
    assert!(
        poll_until(POLL_TIMEOUT, || (1..=40)
            .filter(|&key| row(&cold, key).is_some())
            .count()
            >= 30)
        .await,
        "the cold shard keeps rows"
    );

    let keys: Vec<u32> = (1..=52).collect();
    let mut buckets: Vec<u16> = keys.iter().map(|&key| bucket_of_key(key)).collect();
    let empty = (0..1024)
        .find(|b| !buckets.contains(b))
        .expect("an empty bucket");
    buckets.push(empty);
    let parts: Vec<BucketPart> = keys
        .iter()
        .map(|&key| {
            let part = PartId::from_hash(hash_key_bytes(&key_bytes(&key)));
            BucketPart {
                bucket: part.bucket(),
                part: part.part(),
            }
        })
        .collect();

    let by_bucket = sorted_listing(ShardOps::entries_for_buckets(&*cold, buckets.clone()).await);
    assert_eq!(
        by_bucket,
        sorted_listing(ShardOps::entries_for_buckets(&*classic, buckets.clone()).await)
    );
    assert_eq!(
        by_bucket
            .iter()
            .map(|(_, entries)| entries.len())
            .sum::<usize>(),
        48,
        "forty values, four with a TTL and four tombstones"
    );
    assert_eq!(
        sorted_listing(ShardOps::entries_for_parts(&*cold, parts.clone()).await),
        sorted_listing(ShardOps::entries_for_parts(&*classic, parts).await)
    );
    for &bucket in &buckets {
        let of = |entries| sorted_listing(vec![(bucket, entries)]);
        assert_eq!(
            of(ShardOps::bucket_entries(&*cold, bucket).await),
            of(ShardOps::bucket_entries(&*classic, bucket).await),
            "bucket {bucket}"
        );
    }
    let _ = std::fs::remove_dir_all(&classic_dir);
    let _ = std::fs::remove_dir_all(&cold_dir);
}

#[tokio::test]
async fn an_async_listing_reads_off_the_runtime_thread() {
    let (shard, dir) = cold_shard("list-off-thread", 0);
    spill_all(&shard, [1]).await;
    let _ = shard.engine.debug_take_read_threads();

    let listed = ShardOps::bucket_entries(&*shard, bucket_of_key(1)).await;

    assert_eq!(listed_keys(&listed), [1]);
    let threads = shard.engine.debug_take_read_threads();
    assert_eq!(threads.len(), 1);
    assert_ne!(threads[0], std::thread::current().id());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn keys_logs_one_warning_with_the_count_of_unreadable_entries() {
    let warnings = Warnings::default();
    let _guard = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(warnings.clone()),
    );
    let (shard, dir) = cold_shard("list-one-warning", 0);
    spill_all(&shard, 1..=3).await;
    tier(&shard).fail_reads(true);
    warnings.0.lock().expect("lock").clear();

    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());

    let seen = warnings.0.lock().expect("lock").clone();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].contains("not listed"), "{seen:?}");
    assert!(seen[0].contains("keys=3;"), "{seen:?}");
    assert!(seen[0].contains("error="), "{seen:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_async_listing_waits_for_a_spill_read_permit() {
    let (shard, dir) = cold_shard("list-permit", 0);
    spill_all(&shard, [1]).await;
    let permits = hold_spill_reads(&shard).await;
    let _ = shard.engine.debug_take_read_threads();

    let listing = tokio::spawn({
        let shard = Arc::clone(&shard);
        async move { ShardOps::bucket_entries(&*shard, bucket_of_key(1)).await }
    });
    // A listing that reads without a permit has the time to finish.
    assert!(!poll_until(Duration::from_millis(200), || listing.is_finished()).await);
    assert!(shard.engine.debug_take_read_threads().is_empty(), "no read");

    drop(permits);
    let listed = listing.await.expect("the listing runs");
    assert_eq!(listed_keys(&listed), [1]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_counts_a_damaged_row_it_drops_and_removes_every_other_key() {
    let (shard, dir) = cold_shard_in("list-clear-damaged", Mode::Replicated, 0);
    spill_all(&shard, [1, 2, 3]).await;
    corrupt_on_disk(&dir, &value(2));

    let err = shard.clear().await.expect_err("one key is not tombstoned");

    assert!(
        matches!(&err, CacheError::SpillUnreadable { keys: 1, .. }),
        "{err:?}"
    );
    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());
    assert!(row(&shard, 2).is_none(), "the damaged row is gone");
    assert_counts(&shard, 0);
    for (key, tombstoned) in [(1u32, true), (2, false), (3, true)] {
        assert_eq!(
            matches!(
                shard.local_record(&key_bytes(&key)).1,
                crate::explain::LocalRecord::Tombstone { .. }
            ),
            tombstoned,
            "key {key}"
        );
    }
    shard.clear().await.expect("nothing is left to lose");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_counts_a_damaged_row_another_read_drops_first() {
    let (shard, dir) = cold_shard("list-clear-dropped-first", 0);
    spill_all(&shard, [1, 2]).await;
    corrupt_on_disk(&dir, &value(1));
    shard.debug_drop_row_before_reads(&1);

    let err = shard.clear().await.expect_err("the key is not tombstoned");

    assert!(
        matches!(&err, CacheError::SpillUnreadable { keys: 1, .. }),
        "{err:?}"
    );
    assert!(row(&shard, 1).is_none());
    assert_eq!(sorted_keys(&shard), Vec::<u32>::new());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_counts_a_damaged_row_its_locked_read_drops() {
    let (shard, dir) = cold_shard("list-clear-damaged-locked", 0);
    spill_all(&shard, [1]).await;
    corrupt_on_disk(&dir, &value(1));
    let calls = rotate_two_reads(&shard);

    let err = shard.clear().await.expect_err("the key is not tombstoned");

    assert!(
        matches!(&err, CacheError::SpillUnreadable { keys: 1, .. }),
        "{err:?}"
    );
    assert!(calls.load(Ordering::Relaxed) > 2, "the locked round reads");
    assert!(row(&shard, 1).is_none());
    let _ = std::fs::remove_dir_all(&dir);
}
