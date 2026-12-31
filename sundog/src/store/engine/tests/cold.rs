//! Tests for the fingerprint layout's row store, and for the engine's cold rows filed without a disk.

use super::super::cold::{
    COLD_ENTRY_OVERHEAD_BYTES, COLD_LONG_EXPIRY_BYTES, ColdRef, ColdStore, ROWS_PER_CHUNK,
    cold_row_lapsed, freezes,
};
use super::super::expiry::touch_stamp;
use super::super::record::entry_bytes;
use super::*;

/// A policy under which every entry goes to a cold row.
const FREEZES_ALL: ColdPolicy = ColdPolicy {
    keeps_ttl_keys: false,
    drops_on_peer_failure: false,
};

fn at(region: u32, offset: u32, generation: u32) -> SpillLoc {
    SpillLoc {
        region,
        offset,
        len: 10,
        generation,
    }
}

/// An engine in the fingerprint layout, counting resident bytes.
fn cold_engine(policy: ColdPolicy) -> Engine<u32, String> {
    let engine = engine_u32_string(u64::MAX, None).count_resident_bytes();
    engine.init_cold(4, policy);
    engine
}

/// The first `count` keys sharing key `0`'s bucket.
fn keys_of_one_bucket(count: usize) -> (usize, Vec<u32>) {
    let bucket_of = |k: u32| stripe_index_from_hash(hash_key_bytes(key_bytes(k).as_ref()));
    let bucket = bucket_of(0);
    let keys = (0..10_000_000)
        .filter(|&k| bucket_of(k) == bucket)
        .take(count)
        .collect();
    (bucket, keys)
}

#[test]
fn cold_row_is_32_bytes_and_ref_is_8() {
    assert_eq!(ColdStore::row_bytes(), 32);
    assert_eq!(size_of::<ColdRef>(), 8);
    assert_eq!(COLD_ENTRY_OVERHEAD_BYTES, 41);
    assert_eq!(COLD_LONG_EXPIRY_BYTES, 17);
}

#[test]
fn cold_store_push_and_read_back_a_row() {
    let store = ColdStore::new(2, FREEZES_ALL);
    assert_eq!(store.generation(1), None);
    let loc = SpillLoc {
        region: 1,
        offset: 40,
        len: 99,
        generation: 3,
    };

    let r = store.push(7, 11, loc, Some(5_000), 123, 1_000);

    assert_eq!(r, ColdRef { region: 1, row: 0 });
    let hit = store.hit(r);
    assert_eq!(
        (hit.hash, hit.fingerprint, hit.expires_at_ms, hit.loc),
        (7, 11, Some(5_000), loc)
    );
    assert_eq!(store.hash_of(r), 7);
    assert_eq!(store.last_access(r), 123);
    assert_eq!(store.generation(1), Some(3));
    assert_eq!((store.rows(0), store.rows(1)), (0, 1));
    assert_eq!(store.charge(r), COLD_ENTRY_OVERHEAD_BYTES);
    store.kill(r);
    assert_eq!(store.hit(r).loc.len, 0, "a dead row has no length");
    assert_eq!(store.rows(1), 1, "its slot stays taken");
}

#[test]
fn cold_store_keeps_long_and_past_deadlines_exact() {
    let store = ColdStore::new(1, FREEZES_ALL);
    let base = 1_000_000;
    let deadlines = [
        None,
        Some(base),
        Some(base + MAX_INLINE_TTL_MS),
        Some(base + MAX_INLINE_TTL_MS + 1),
        Some(base - 1),
        Some(0),
        Some(u64::MAX - 1),
    ];
    let refs: Vec<ColdRef> = deadlines
        .iter()
        .map(|&d| store.push(1, 1, at(0, 0, 0), d, 0, base))
        .collect();

    for (&r, &deadline) in refs.iter().zip(&deadlines) {
        assert_eq!(store.hit(r).expires_at_ms, deadline);
    }
    let long = COLD_ENTRY_OVERHEAD_BYTES + COLD_LONG_EXPIRY_BYTES;
    let charges: Vec<u64> = refs.iter().map(|&r| store.charge(r)).collect();
    assert_eq!(
        charges,
        [41, 41, 41, long, long, long, long],
        "only a deadline out of the inline range takes the side map"
    );
}

#[test]
fn cold_store_push_past_a_chunk_keeps_earlier_refs_valid() {
    let store = ColdStore::new(1, FREEZES_ALL);
    let count = u32::try_from(2 * ROWS_PER_CHUNK + 1).expect("fits");
    let refs: Vec<ColdRef> = (0..count)
        .map(|i| store.push(u64::from(i), 0, at(0, i, 0), None, 0, 0))
        .collect();

    assert_eq!(store.rows(0), count);
    for (i, &r) in (0..count).zip(&refs) {
        assert_eq!((r.row, store.hash_of(r)), (i, u64::from(i)));
        assert_eq!(store.hit(r).loc.offset, i);
    }
}

#[test]
fn cold_store_reset_empties_the_region_and_takes_a_new_generation() {
    let store = ColdStore::new(2, FREEZES_ALL);
    store.push(1, 1, at(0, 0, 4), Some(u64::MAX - 1), 0, 100);
    store.push(2, 2, at(1, 0, 9), None, 0, 100);

    store.reset(0);

    assert_eq!((store.rows(0), store.generation(0)), (0, None));
    assert_eq!(store.rows(1), 1, "another region keeps its rows");
    let r = store.push(3, 3, at(0, 0, 5), Some(700), 0, 600);
    assert_eq!(r.row, 0);
    assert_eq!(store.generation(0), Some(5));
    assert_eq!(store.hit(r).expires_at_ms, Some(700), "a fresh base time");
}

#[test]
fn freezes_keeps_an_expiring_entry_keyed_only_under_tombstones() {
    assert!(freezes(None, false));
    assert!(freezes(None, true));
    assert!(freezes(Some(1), false));
    assert!(!freezes(Some(1), true));
}

#[test]
fn init_cold_takes_the_first_policy_and_a_classic_engine_files_nothing() {
    let engine = engine_u32_string(u64::MAX, None);
    assert!(!engine.is_cold_layout());
    assert_eq!(engine.debug_cold_policy(), None);
    let kb = key_bytes(1);
    let hash = hash_key_bytes(kb.as_ref());
    let bucket = stripe_index_from_hash(hash);
    let _ = put(&engine, 1, kb.clone(), "v".to_string(), hlc(1, 1), None, 0);
    {
        let mut stripe = engine.stripe_lock(bucket).write();
        engine.freeze(&mut stripe, hash, kb.as_ref(), at(0, 0, 0), 0);
        engine.file_row(&mut stripe, hash, 1, at(0, 0, 0), None, 0, 0);
        assert_eq!((stripe.live.len(), stripe.cold_len()), (1, 0));
        assert_eq!(engine.cold_hashes(&stripe).count(), 0);
        assert_eq!(engine.cold_refs(&stripe, hash), []);
        assert_eq!(engine.release_cold(&mut stripe, |_| true), 0);
    }
    assert_eq!(engine.reclaim_cold(0, 0), 0);

    engine.init_cold(4, FREEZES_ALL);
    engine.init_cold(
        4,
        ColdPolicy {
            keeps_ttl_keys: true,
            drops_on_peer_failure: true,
        },
    );
    assert!(engine.is_cold_layout());
    assert_eq!(engine.debug_cold_policy(), Some(FREEZES_ALL));
}

/// A frozen entry keeps its count, digest, version fingerprint, deadline
/// and access stamp, and gives up its slab slot.
#[test]
fn freeze_moves_a_slab_entry_to_a_row() {
    let engine = cold_engine(FREEZES_ALL);
    let kb = key_bytes(1);
    let hash = hash_key_bytes(kb.as_ref());
    let bucket = stripe_index_from_hash(hash);
    let deadline = MAX_INLINE_TTL_MS + 5_000;
    let _ = put(
        &engine,
        1,
        kb.clone(),
        "v".to_string(),
        hlc(10, 1),
        Some(deadline),
        77,
    );
    let digests = engine.digests();

    let mut stripe = engine.stripe_lock(bucket).write();
    engine.freeze(&mut stripe, hash, kb.as_ref(), at(2, 8, 1), 1_000);
    assert_eq!((stripe.live.len(), stripe.cold_len()), (0, 1));
    assert!(stripe.long_ttl.is_empty());
    assert_eq!(stripe.next_expiry_ms, deadline);
    let refs = engine.cold_refs(&stripe, hash);
    let cold = engine.cold.get().expect("cold layout");
    let hit = cold.hit(refs[0]);
    assert_eq!(hit.fingerprint, entry_fingerprint(kb.as_ref(), hlc(10, 1)));
    assert_eq!((hit.hash, hit.expires_at_ms), (hash, Some(deadline)));
    assert_eq!(hit.loc, at(2, 8, 1));
    assert_eq!(cold.last_access(refs[0]), touch_stamp(77));
    drop(stripe);

    assert_eq!(engine.digests(), digests);
    assert_eq!(engine.digests(), engine.recompute_digests_paired());
    assert_eq!(engine.live_entry_count(), 1);
    assert_eq!(engine.recompute_live_entry_count(), 1);
    assert_eq!(
        engine.resident_bytes(),
        Some(engine.recount_resident_bytes())
    );
}

#[test]
fn cold_refs_and_cold_hashes_list_the_rows_of_a_stripe() {
    let engine = cold_engine(FREEZES_ALL);
    let mut stripe = engine.stripe_lock(5).write();
    engine.file_row(&mut stripe, 5, 1, at(0, 0, 0), None, 0, 0);
    engine.file_row(&mut stripe, 5, 2, at(0, 10, 0), None, 0, 0);
    engine.file_row(&mut stripe, 1_029, 3, at(0, 20, 0), None, 0, 0);

    let mut of_five = engine.cold_refs(&stripe, 5);
    of_five.sort_by_key(|r| r.row);
    assert_eq!(of_five.iter().map(|r| r.row).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(engine.cold_refs(&stripe, 6), []);
    let mut hashes: Vec<u64> = engine.cold_hashes(&stripe).collect();
    hashes.sort_unstable();
    assert_eq!(hashes, [5, 5, 1_029]);

    assert!(engine.kill_row(&mut stripe, of_five[0]));
    assert!(
        !engine.kill_row(&mut stripe, of_five[0]),
        "a row is killed once"
    );
    assert_eq!(engine.cold_refs(&stripe, 5), [of_five[1]]);
    assert_eq!(engine.release_cold(&mut stripe, |hash| hash == 1_029), 1);
    assert_eq!(stripe.cold_len(), 1);
    drop(stripe);
    assert_eq!(engine.resident_bytes(), Some(COLD_ENTRY_OVERHEAD_BYTES));
}

#[test]
fn debug_insert_spilled_files_a_row_only_where_the_policy_frees_the_key() {
    let engine = cold_engine(ColdPolicy {
        keeps_ttl_keys: true,
        drops_on_peer_failure: false,
    });
    let (cold_key, keyed_key) = (key_bytes(1), key_bytes(2));
    engine.debug_insert_spilled(&cold_key, hlc(1, 1), None, at(0, 0, 0), 0);
    engine.debug_insert_spilled(&keyed_key, hlc(2, 1), Some(9_000), at(0, 10, 0), 0);

    let stripe_of = |kb: &Bytes| {
        let bucket = stripe_index_from_hash(hash_key_bytes(kb.as_ref()));
        engine.stripe_lock(bucket).read()
    };
    assert_eq!(stripe_of(&cold_key).cold_len(), 1);
    assert!(stripe_of(&keyed_key).live.iter().any(is_spilled));
    assert_eq!(engine.debug_totals().0, 2);
    assert_eq!(engine.recompute_live_entry_count(), 2);
    assert_eq!(engine.debug_spill_entries_count(), 2);
    assert_eq!(engine.digests(), engine.recompute_digests_paired());
    let keyed: u64 = stripe_of(&keyed_key).live.iter().map(entry_bytes).sum();
    assert_eq!(
        engine.resident_bytes(),
        Some(COLD_ENTRY_OVERHEAD_BYTES + keyed)
    );
    assert_eq!(engine.recount_resident_bytes(), 41 + keyed);
}

#[test]
#[should_panic(expected = "no key or value for a cold row")]
fn debug_snapshot_refuses_an_engine_with_a_cold_row() {
    let engine = cold_engine(FREEZES_ALL);
    engine.debug_insert_spilled(&key_bytes(1), hlc(1, 1), None, at(0, 0, 0), 0);
    let _ = engine.debug_snapshot();
}

/// A release that leaves an index sparse shrinks it, rehashing from the
/// rows, and one that empties it drops it.
#[test]
fn shrinking_a_stripe_shrinks_and_then_drops_its_cold_index() {
    let engine = cold_engine(FREEZES_ALL);
    let (bucket, keys) = keys_of_one_bucket(64);
    for (offset, &key) in (0..).zip(&keys) {
        engine.debug_insert_spilled(&key_bytes(key), hlc(1, 1), None, at(0, offset, 0), 0);
    }
    let capacity = |engine: &Engine<u32, String>| {
        let stripe = engine.stripe_lock(bucket).read();
        stripe.cold.as_ref().map(|index| index.capacity())
    };
    let full = capacity(&engine).expect("an index");

    let kept = hash_key_bytes(key_bytes(keys[0]).as_ref());
    {
        let mut stripe = engine.stripe_lock(bucket).write();
        engine.release_cold(&mut stripe, |hash| hash != kept);
    }
    assert_eq!(engine.shrink_pass(crate::store::BUCKET_COUNT), 1);
    assert!(capacity(&engine).expect("an index") < full);
    {
        let stripe = engine.stripe_lock(bucket).read();
        assert_eq!(engine.cold_refs(&stripe, kept).len(), 1);
    }

    {
        let mut stripe = engine.stripe_lock(bucket).write();
        engine.release_cold(&mut stripe, |_| true);
    }
    assert_eq!(engine.shrink_pass(crate::store::BUCKET_COUNT), 1);
    assert_eq!(capacity(&engine), None);
}

#[test]
fn cold_row_lapsed_covers_expiry_and_idle() {
    for (expires_at_ms, idle, now_ms, want) in [
        (None, false, u64::MAX, false),
        (None, true, 0, true),
        (Some(100), false, 99, false),
        (Some(100), false, 100, true),
        (Some(100), false, 101, true),
        (Some(100), true, 0, true),
        (Some(100), true, 200, true),
    ] {
        assert_eq!(
            cold_row_lapsed(expires_at_ms, idle, now_ms),
            want,
            "{expires_at_ms:?} idle={idle} at {now_ms}"
        );
    }
}

/// The sweep recomputes a stripe's next expiry from the rows that stay, so a
/// later deadline is swept in its turn.
#[test]
fn sweeping_cold_rows_keeps_the_next_deadline_of_a_survivor() {
    let engine = cold_engine(FREEZES_ALL);
    let (bucket, keys) = keys_of_one_bucket(3);
    for (offset, (&key, expires_at_ms)) in
        (0u32..).zip(keys.iter().zip([Some(100), Some(200), None]))
    {
        engine.debug_insert_spilled(
            &key_bytes(key),
            hlc(1, 1),
            expires_at_ms,
            at(0, offset * 8, 0),
            0,
        );
    }
    let next = || engine.stripe_lock(bucket).read().next_expiry_ms;
    assert_eq!(next(), 100);

    engine.sweep(100, None);

    assert_eq!(next(), 200);
    assert_eq!(engine.live_entry_count(), 2);

    engine.sweep(200, None);

    assert_eq!(next(), u64::MAX);
    assert_eq!(engine.live_entry_count(), 1);
    assert_eq!(engine.debug_spill_entries_count(), 1);
    assert_eq!(engine.digests(), engine.recompute_digests_paired());
    assert_eq!(
        engine.resident_bytes(),
        Some(engine.recount_resident_bytes())
    );
}
