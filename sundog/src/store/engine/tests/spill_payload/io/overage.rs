//! Tests for how much one overage costs: what a write, the capacity retry and
//! a promotion hand to the spill tier.

use super::super::super::super::evict::{VictimOutcome, WEIGHTS_AT_SEND};
use super::*;

/// A tier under `label` whose flusher is parked before it takes its first
/// job, attached to an engine capped at `cap` unit-weight entries, with its
/// scratch directory. Every hand-off stays in flight until the test resolves
/// it.
fn paused_unit_engine(
    label: &str,
    cap: u64,
    keep_resident: bool,
) -> (Arc<Engine<u32, String>>, Arc<SpillTier>, std::path::PathBuf) {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 22)
        .region_bytes(1 << 20)
        .flush_queue_bytes(1 << 20);
    let tier = Arc::new(SpillTier::open(&cfg, label).expect("tier opens"));
    tier.set_keep_resident_when_refused(keep_resident);
    tier.pause_flusher();
    let weigher: Weigher<u32, String> = Box::new(|_k, _v| 1);
    let engine = Engine::<u32, String>::new(cap, None, Some(weigher), None);
    engine.set_spill(Arc::clone(&tier));
    let engine = Arc::new(engine);
    tier.attach(Arc::downgrade(&(Arc::clone(&engine) as Arc<dyn SpillSink>)));
    (engine, tier, dir)
}

/// The stripe `key` lives in.
fn stripe_of(key: u32) -> usize {
    stripe_index_from_hash(hash_key_bytes(key_bytes(key).as_ref()))
}

/// Stores `key` at time `now` the way [`put`] stores, which never enforces
/// the cap.
fn store(engine: &Engine<u32, String>, key: u32, now: u64) {
    let _ = put(
        engine,
        key,
        key_bytes(key),
        key.to_string(),
        hlc(now + 1, 1),
        None,
        now,
    );
}

/// Exactly two keys in every stripe, and the next key after the last of them.
fn two_keys_per_stripe() -> (Vec<u32>, u32) {
    let mut per_stripe = vec![0u8; BUCKET_COUNT];
    let mut keys = Vec::with_capacity(2 * BUCKET_COUNT);
    let mut candidate = 0u32;
    while keys.len() < 2 * BUCKET_COUNT {
        let stripe = stripe_of(candidate);
        if per_stripe[stripe] < 2 {
            per_stripe[stripe] += 1;
            keys.push(candidate);
        }
        candidate += 1;
    }
    (keys, candidate)
}

#[test]
fn a_write_over_a_populated_cache_hands_off_only_the_overage() {
    let (keys, extra) = two_keys_per_stripe();
    let cap = keys.len() as u64;
    let (engine, tier, dir) = paused_unit_engine("populated-overage", cap, false);
    for (now, &key) in (0u64..).zip(&keys) {
        store(&engine, key, now);
    }
    assert_eq!(engine.debug_totals(), (cap, cap), "full to the cap");

    store(&engine, extra, cap);
    engine.enforce_capacity(
        stripe_of(extra),
        &mut Written::of(hash_key_bytes(key_bytes(extra).as_ref())),
        cap,
    );

    assert_eq!(
        engine.debug_pending_spill_weight(),
        1,
        "one entry over the cap, one hand-off"
    );
    assert_eq!(engine.debug_totals().1, cap, "resident weight at the cap");
    assert_eq!(engine.debug_eviction_lock_acquisitions(), 1);

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The key bytes and hash of `key`.
fn bytes_and_hash(key: u32) -> (Bytes, u64) {
    let kb = key_bytes(key);
    let hash = hash_key_bytes(kb.as_ref());
    (kb, hash)
}

/// The first key in a stripe other than `key`'s.
fn key_elsewhere(key: u32) -> u32 {
    (key + 1..1_000_000)
        .find(|&k| stripe_of(k) != stripe_of(key))
        .expect("a key in another stripe")
}

#[test]
fn a_writer_and_the_capacity_retry_hand_off_one_victim_between_them() {
    let (engine, tier, dir) = paused_unit_engine("writer-and-retry", 1, true);
    let first_probe = stripe_index_from_hash(0);
    let a = (0..1_000_000u32)
        .find(|&k| stripe_of(k) == first_probe)
        .expect("a key in the retry's first stripe");
    let b = key_elsewhere(a);
    store(&engine, a, 0);
    store(&engine, b, 1);
    // The xorshift of 0 is 0, so the retry starts at `a`'s stripe.
    engine.evict_cursor.store(0, Ordering::Relaxed);

    std::thread::scope(|scope| {
        let guard = engine.stripe_lock(first_probe).write();
        let retry = scope.spawn(|| engine.retry_capacity(2));
        assert!(
            poll_until(POLL_TIMEOUT, || engine.debug_eviction_lock_acquisitions()
                == 1),
            "the retry waits for the held stripe"
        );
        // The writer's one pass over its own stripe.
        let _ = engine.evict_batch_sampled(stripe_of(b), 1, 2);
        drop(guard);
        retry.join().expect("the retry returns");
    });

    assert_eq!(engine.debug_pending_spill_weight(), 1, "one hand-off");
    assert_eq!(engine.debug_totals().1, 1);
    let (kb, hash) = bytes_and_hash(a);
    let stripe = engine.stripe_lock(first_probe).read();
    let live = stripe
        .live
        .find(hash, |l| record_key(&l.record) == kb.as_ref())
        .expect("present");
    assert_eq!(live.weight, 1, "the retry's candidate stays resident");
    drop(stripe);

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_batch_hand_off_leaves_total_weight_before_it_is_sent() {
    let (engine, tier, dir) = paused_unit_engine("total-before-send", u64::MAX, false);
    let (a, b, bucket) = same_bucket_pair(100_000);
    store(&engine, a, 0);
    store(&engine, b, 1);
    WEIGHTS_AT_SEND.set(None);

    let outcome = engine.evict_batch_sampled(bucket, 1, 2);

    assert_eq!(outcome.removed_weight, 1);
    assert_eq!(
        WEIGHTS_AT_SEND.get(),
        Some((1, 1)),
        "the victim is counted in pending_spill_weight and not in total_weight"
    );

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_hand_off_with_no_overage_returns_its_admission() {
    let (engine, tier, dir) = paused_unit_engine("claim-lost", u64::MAX, false);
    let key = 1u32;
    store(&engine, key, 0);
    let (kb, hash) = bytes_and_hash(key);
    let (_, total) = engine.debug_totals();

    let outcome = {
        let mut stripe = engine.stripe_lock(stripe_of(key)).write();
        engine.evict_victim_locked(
            &mut stripe,
            stripe_of(key),
            &kb,
            None,
            OnRefusal::TierPolicy,
            total,
        )
    };

    assert!(matches!(outcome, VictimOutcome::Covered));
    assert_eq!(tier.queued_bytes(), 0, "the admission is returned");
    assert_eq!(engine.debug_pending_spill_weight(), 0);
    assert_eq!(engine.debug_totals(), (1, total));
    let stripe = engine.stripe_lock(stripe_of(key)).read();
    let live = stripe
        .live
        .find(hash, |l| record_key(&l.record) == kb.as_ref())
        .expect("present");
    assert_eq!(live.weight, 1, "the entry's weight is untouched");
    drop(stripe);

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_reservation_funded_hand_off_with_no_overage_returns_its_admission() {
    let (engine, tier, dir) = paused_unit_engine("claim-lost-reserved", u64::MAX, false);
    let key = 1u32;
    store(&engine, key, 0);
    let (kb, _) = bytes_and_hash(key);
    let (_, total) = engine.debug_totals();
    let queue = tier.whole_queue_permits();
    let mut reservation = tier
        .reserve(1024, POLL_TIMEOUT)
        .await
        .expect("the queue is free");

    let outcome = {
        let mut stripe = engine.stripe_lock(stripe_of(key)).write();
        engine.evict_victim_locked(
            &mut stripe,
            stripe_of(key),
            &kb,
            Some(&mut reservation),
            OnRefusal::TierPolicy,
            total,
        )
    };

    assert!(matches!(outcome, VictimOutcome::Covered));
    assert!(
        reservation.remaining() < 1024,
        "the reservation funds the admission"
    );
    drop(reservation);
    assert_eq!(tier.queued_bytes(), 0, "every permit comes back");
    let _whole = tier
        .reserve(queue, POLL_TIMEOUT)
        .await
        .expect("the whole queue is free");
    assert!(!tier.has_queue_room(), "no permit comes back twice");

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_deleting_tier_leaves_a_failed_write_resident_until_the_next_eviction() {
    let (engine, tier, dir) = paused_unit_engine("abandon-delete-mode", 1, false);
    let a = 1u32;
    let b = key_elsewhere(a);
    store(&engine, a, 0);
    store(&engine, b, 1);
    let _ = engine.evict_one_sampled(stripe_of(a), 2);
    assert_eq!(engine.debug_totals().1, 1);
    assert_eq!(engine.debug_pending_spill_weight(), 1);
    let (kb, hash) = bytes_and_hash(a);
    let locks = engine.debug_eviction_lock_acquisitions();

    SpillSink::abandon(engine.as_ref(), stripe_of(a), &kb, hash, hlc(1, 1), 1);
    SpillSink::batch_resolved(engine.as_ref());

    assert_eq!(engine.debug_totals(), (2, 2), "over the cap, both resident");
    assert_eq!(engine.debug_pending_spill_weight(), 0);
    assert_eq!(engine.debug_eviction_lock_acquisitions(), locks);

    engine.enforce_capacity(stripe_of(b), &mut Written::default(), 3);
    assert_eq!(engine.debug_totals().1, 1, "down to the cap");

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_capacity_retry_ignores_weight_still_in_flight() {
    let (engine, tier, dir) = paused_unit_engine("retry-in-flight", 1, true);
    let a = 1u32;
    let b = key_elsewhere(a);
    store(&engine, a, 0);
    store(&engine, b, 1);
    let _ = engine.evict_one_sampled(stripe_of(a), 2);
    assert_eq!(engine.debug_totals().1, 1, "resident weight at the cap");
    assert_eq!(engine.debug_pending_spill_weight(), 1);
    let locks = engine.debug_eviction_lock_acquisitions();

    engine.retry_capacity(3);

    assert_eq!(engine.debug_eviction_lock_acquisitions(), locks);
    assert_eq!(engine.debug_pending_spill_weight(), 1);

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_promotion_beside_a_pending_hand_off_evicts_nothing_more() {
    let (engine, tier, dir) = paused_unit_engine("promote-beside-pending", 2, true);
    let (b, c, bucket) = same_bucket_pair(100_000);
    let a = (c + 1..1_000_000)
        .find(|&k| stripe_of(k) != bucket)
        .expect("a key in another stripe");
    store(&engine, a, 0);
    store(&engine, b, 1);
    let _ = engine.evict_one_sampled(stripe_of(a), 2);
    assert_eq!(engine.debug_pending_spill_weight(), 1);
    let (kb, hash) = bytes_and_hash(c);
    engine.debug_insert_spilled(&kb, hlc(10, 1), None, super::loc(0, 0, 10, 0), 2);
    let value = c.to_string();
    let encoded = Bytes::from(postcard::to_stdvec(&value).expect("string encodes"));

    assert!(engine.promote_locked(kb.as_ref(), hash, hlc(10, 1), &value, &encoded, 3));

    assert_eq!(
        engine.debug_pending_spill_weight(),
        1,
        "no further hand-off"
    );
    assert_eq!(engine.debug_totals().1, 2);
    assert_eq!(engine.get(&b, 3), Some(b.to_string()));
    let (kb_b, hash_b) = bytes_and_hash(b);
    let stripe = engine.stripe_lock(bucket).read();
    let live = stripe
        .live
        .find(hash_b, |l| record_key(&l.record) == kb_b.as_ref())
        .expect("present");
    assert_eq!(live.weight, 1, "b stays resident");
    drop(stripe);

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_abandoned_hand_off_is_retried_down_to_the_cap_and_no_further() {
    let (engine, tier, dir) = paused_unit_engine("abandon-retry", 1, true);
    let a = 1u32;
    let b = key_elsewhere(a);
    store(&engine, a, 0);
    store(&engine, b, 1);
    let _ = engine.evict_one_sampled(stripe_of(a), 2);
    assert_eq!(engine.debug_totals().1, 1);
    assert_eq!(engine.debug_pending_spill_weight(), 1);
    let (kb, hash) = bytes_and_hash(a);

    SpillSink::abandon(engine.as_ref(), stripe_of(a), &kb, hash, hlc(1, 1), 1);
    assert_eq!(engine.debug_totals().1, 2, "the weight comes back");
    assert_eq!(engine.debug_pending_spill_weight(), 0);
    SpillSink::batch_resolved(engine.as_ref());

    assert_eq!(engine.debug_totals().1, 1, "down to the cap");
    assert_eq!(engine.debug_pending_spill_weight(), 1, "and no further");

    tier.resume_flusher();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A compaction pass's replace of `key` at `expected` with `value` at `new`.
fn compact_replace(
    engine: &Engine<u32, String>,
    key: u32,
    expected: Hlc,
    new: Hlc,
    value: &str,
) -> bool {
    let (kb, hash) = bytes_and_hash(key);
    let value = value.to_string();
    let encoded = Bytes::from(postcard::to_stdvec(&value).expect("string encodes"));
    engine.compact_replace_if_current(CompactReplace {
        key: &key,
        key_bytes: kb.as_ref(),
        hash,
        expected_ver: expected,
        new_ver: new,
        value,
        encoded,
    })
}

/// The weight and version of the resident or spilled entry at `key`.
fn weight_and_ver(engine: &Engine<u32, String>, key: u32) -> (u32, Hlc) {
    let (kb, hash) = bytes_and_hash(key);
    let stripe = engine.stripe_lock(stripe_of(key)).read();
    let live = stripe
        .live
        .find(hash, |l| record_key(&l.record) == kb.as_ref())
        .expect("present");
    (live.weight, live.ver())
}

#[test]
fn compaction_leaves_an_entry_in_hand_off_for_the_flusher() {
    let (engine, tier, dir) = paused_unit_engine("compaction-in-hand-off", 1, false);
    let a = 1u32;
    let b = key_elsewhere(a);
    store(&engine, a, 0);
    store(&engine, b, 1);
    let _ = engine.evict_one_sampled(stripe_of(a), 2);
    assert_eq!(engine.debug_totals(), (2, 1));
    assert_eq!(engine.debug_pending_spill_weight(), 1);
    assert_eq!(weight_and_ver(&engine, a), (0, hlc(1, 1)));

    assert!(!compact_replace(&engine, a, hlc(1, 1), hlc(1, 2), "folded"));

    assert_eq!(engine.debug_totals(), (2, 1), "nothing comes back to RAM");
    assert_eq!(engine.debug_pending_spill_weight(), 1);
    assert_eq!(weight_and_ver(&engine, a), (0, hlc(1, 1)));
    assert!(
        compact_replace(&engine, b, hlc(2, 1), hlc(2, 2), "folded"),
        "an entry with no hand-off is rewritten"
    );
    assert_eq!(engine.debug_totals(), (2, 1));

    tier.resume_flusher();
    assert!(poll_until(POLL_TIMEOUT, || engine
        .debug_pending_spill_weight()
        == 0));
    let (kb, _) = bytes_and_hash(a);
    assert!(
        is_spilled(&engine, &kb),
        "the flusher installs the hand-off"
    );
    assert_eq!(engine.debug_totals(), (2, 1), "at the cap");
    assert!(!compact_replace(&engine, a, hlc(1, 1), hlc(1, 2), "folded"));

    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compaction_rewrites_an_entry_whose_hand_off_is_abandoned() {
    let (engine, tier, dir) = paused_unit_engine("compaction-after-abandon", 1, false);
    let a = 1u32;
    let b = key_elsewhere(a);
    store(&engine, a, 0);
    store(&engine, b, 1);
    let _ = engine.evict_one_sampled(stripe_of(a), 2);
    let (kb, hash) = bytes_and_hash(a);
    SpillSink::abandon(engine.as_ref(), stripe_of(a), &kb, hash, hlc(1, 1), 1);

    assert!(compact_replace(&engine, a, hlc(1, 1), hlc(1, 2), "folded"));

    assert_eq!(engine.debug_totals(), (2, 2));
    assert_eq!(engine.debug_pending_spill_weight(), 0);
    assert_eq!(weight_and_ver(&engine, a), (1, hlc(1, 2)));

    // The engine goes first, so the flusher never resolves the queued job a
    // second time.
    drop(engine);
    tier.resume_flusher();
    let _ = std::fs::remove_dir_all(&dir);
}
