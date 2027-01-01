//! What the engine lists over a tier with the fingerprint index: slab entries,
//! and cold rows whose keys only their records name.

use super::cold::Rig;
use super::*;
use crate::store::engine::cold_list::Resolved;
use crate::store::now_ms;
use crate::store::shard_cold::{ColdUse, list_cold};
use crate::store::spill::Unreadable;

fn part_of(key: u32) -> PartId {
    PartId::from_hash(hash_key_bytes(key_bytes(key).as_ref()))
}

#[test]
fn resolve_cold_returns_the_hot_keyed_or_cold_entry_of_a_hash() {
    let now = now_ms();
    let deadline = now + 3_600_000;
    let rig = Rig::new("cold-resolve", true);
    rig.spill(1, Some(deadline));
    rig.spill(2, None);
    let _ = put(
        &rig.engine,
        3,
        key_bytes(3),
        "hot".into(),
        hlc(4, 1),
        None,
        7,
    );
    let resolve = |key: u32, at: u64| {
        rig.engine
            .resolve_cold(hash_key_bytes(key_bytes(key).as_ref()), at)
    };

    assert!(matches!(
        resolve(1, now).as_slice(),
        [Resolved::Keyed((key, _, Some(expires), _))]
            if *key == key_bytes(1) && *expires == deadline
    ));
    assert!(matches!(
        resolve(2, now).as_slice(),
        [Resolved::Cold(hit)] if *hit == rig.row(2).expect("a row").1
    ));
    assert!(matches!(
        resolve(3, now).as_slice(),
        [Resolved::Hot(rec)] if rec.key == key_bytes(3) && rec.value.is_some()
    ));
    assert!(resolve(1, deadline).is_empty(), "lapsed");
    assert!(resolve(4, now).is_empty());
}

#[test]
fn cold_listings_leave_out_lapsed_rows_and_name_the_others_by_part() {
    let now = now_ms();
    let deadline = now + 3_600_000;
    let rig = Rig::new("cold-listings", false);
    rig.spill(1, Some(deadline));
    rig.spill(2, None);
    let rows_of = |key: u32, at: u64| {
        let part = part_of(key);
        let buckets = rig.engine.collect_buckets_cold(&[part.bucket()], at);
        let parts = rig.engine.collect_parts_cold(
            &[BucketPart {
                bucket: part.bucket(),
                part: part.part(),
            }],
            at,
        );
        assert_eq!(buckets.len(), 1);
        assert_eq!(parts.len(), 1);
        assert!(buckets[0].1.is_empty() && parts[0].1.is_empty());
        assert_eq!(buckets[0].2, parts[0].2);
        parts[0].2.len()
    };

    assert_eq!((rows_of(1, now), rows_of(2, now)), (1, 1));
    assert_eq!((rows_of(1, deadline), rows_of(2, deadline)), (0, 1));
    assert_eq!(rig.engine.collect_buckets_cold(&[u16::MAX], now).len(), 0);
}

#[test]
fn keys_counting_counts_the_rows_it_cannot_read() {
    let rig = Rig::new("cold-keys-counting", false);
    rig.spill(1, None);
    rig.spill(2, None);
    let keys = |now| {
        let (mut keys, unread) = rig.engine.keys_counting(now);
        keys.sort_unstable();
        (keys, unread)
    };

    assert_eq!(keys(now_ms()), (vec![1, 2], 0));
    rig.tier.fail_reads(true);
    assert_eq!(keys(now_ms()), (Vec::new(), 2));
    rig.tier.fail_reads(false);
    assert_eq!(keys(now_ms()), (vec![1, 2], 0));
}

#[test]
fn drop_listed_damaged_returns_the_hashes_of_rows_already_gone() {
    let rig = Rig::new("cold-drop-gone", false);
    rig.spill(1, None);
    let hit = rig.row(1).expect("a row").1;
    let damaged = [(hit, Unreadable::Damaged)];

    assert_eq!(rig.engine.drop_listed_damaged(&damaged), [] as [u64; 0]);
    assert!(rig.row(1).is_none());
    assert_eq!(rig.engine.drop_listed_damaged(&damaged), [hit.hash]);
}

/// Key 1 resident, and key 2 in a cold row filed under key 1's hash, as two
/// keys with one hash are held. The first record read after this reports its
/// record rotated out, so the row is looked up again and finds key 1 too.
#[tokio::test]
async fn a_moved_row_does_not_list_a_resident_key_of_its_hash_twice() {
    let rig = Rig::new("cold-resident-twice", false);
    rig.spill(2, None);
    let loc = rig.row(2).expect("a row").1.loc;
    let hash_of = |key: u32| hash_key_bytes(key_bytes(key).as_ref());
    let buckets = [part_of(1).bucket(), part_of(2).bucket()];
    assert_ne!(buckets[0], buckets[1]);
    let _ = rig.engine.release_buckets(&buckets[1..]);
    rig.engine
        .debug_insert_cold(hash_of(1), &key_bytes(2), hlc(3, 1), loc);
    let _ = put(
        &rig.engine,
        1,
        key_bytes(1),
        "hot".into(),
        hlc(4, 1),
        None,
        7,
    );
    let rotate_one_read = || {
        let tier = Arc::clone(&rig.tier);
        let mut calls = 0;
        rig.engine.set_read_hook(move || {
            tier.rotate_reads(calls == 0);
            calls += 1;
        });
    };

    rotate_one_read();
    let (mut keys, unread) = rig.engine.keys_counting(now_ms());
    keys.sort_unstable();
    assert_eq!((keys, unread), (vec![1, 2], 0));

    rotate_one_read();
    let listed = rig.engine.collect_buckets_cold(&buckets, now_ms());
    let (listed, lacking) = list_cold(
        Arc::clone(&rig.engine),
        None,
        "cold-resident-twice",
        listed,
        now_ms(),
        ColdUse::Listing,
        |hash| PartId::from_hash(hash).bucket(),
    )
    .await;
    let mut keys: Vec<u32> = listed
        .iter()
        .flat_map(|(_, entries)| entries)
        .map(|entry| postcard::from_bytes(&entry.key).expect("decodes"))
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, [1, 2]);
    assert_eq!(lacking, Vec::<u16>::new(), "every row is read");
}
