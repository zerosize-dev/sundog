//! Tests for reading the records behind cold rows: verification, the probe
//! and its recheck, thaw and settle, and the drop of an unusable row.

use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

use super::cold::Rig;
use super::unreadable::damage;
use super::*;
use crate::explain::{Lapse, LocalRecord};
use crate::store::engine::cold::{ColdHit, ColdPolicy};
use crate::store::engine::cold_read::{
    Candidate, ColdRead, ColdReads, LockedRead, OnFailedRead, Thaw, judge_candidate,
    on_failed_read, read_cold_blocking, verify_record,
};
use crate::store::engine::{ApplyOutcome, Arrival};
use crate::store::{Ttl, now_ms};

/// The hash of `key`'s encoded bytes.
fn hash(key: u32) -> u64 {
    hash_key_bytes(key_bytes(key).as_ref())
}

/// Writes `key` at `ver` to a rig and waits for its row.
fn spill_at(rig: &Rig, key: u32, ver: Hlc, expires_at_ms: Option<u64>) -> ColdHit {
    let kb = key_bytes(key);
    let _ = put(
        &rig.engine,
        key,
        kb,
        format!("value-{}", ver.wall_ms),
        ver,
        expires_at_ms,
        now_ms(),
    );
    let _ = rig
        .engine
        .evict_one_sampled(stripe_index_from_hash(hash(key)), 0);
    // The flusher counts an entry into the spill gauge after it lets go of the
    // stripe lock it installed the row under.
    assert!(poll_until(POLL_TIMEOUT, || {
        rig.row(key).is_some()
            && u64::try_from(rig.engine.debug_spill_entries_count())
                == Ok(rig.engine.live_entry_count())
    }));
    rig.row(key).expect("a row").1
}

/// Takes `key`'s row away, with its counts.
fn drop_row_of(rig: &Rig, key: u32) {
    let (r, hit) = rig.row(key).expect("a row");
    let bucket = stripe_index_from_hash(hit.hash);
    assert!(rig.engine.drop_row(
        &mut rig.engine.stripe_lock(bucket).write(),
        bucket,
        r,
        false
    ));
    rig.engine.note_spill_departures(1);
}

#[test]
fn verify_record_rejects_a_wrong_key_or_version() {
    let hit = ColdHit {
        hash: hash(1),
        fingerprint: entry_fingerprint(key_bytes(1).as_ref(), hlc(5, 1)),
        expires_at_ms: None,
        loc: SpillLoc {
            region: 0,
            offset: 0,
            len: 1,
            generation: 0,
        },
    };
    assert!(verify_record(&hit, key_bytes(1).as_ref(), hlc(5, 1)));
    assert!(!verify_record(&hit, key_bytes(2).as_ref(), hlc(5, 1)));
    assert!(!verify_record(&hit, key_bytes(1).as_ref(), hlc(5, 2)));
    assert!(!verify_record(&hit, key_bytes(1).as_ref(), hlc(6, 1)));
}

#[test]
fn judge_candidate_tells_a_match_from_a_collision_and_a_failure() {
    let record = |key: u32| ColdRead::Record {
        key: key_bytes(key),
        ver: hlc(3, 1),
        encoded: Some(Bytes::from_static(b"v")),
    };
    let kb = key_bytes(1);
    assert_eq!(
        judge_candidate(record(1), kb.as_ref()),
        Candidate::Match(hlc(3, 1), Some(Bytes::from_static(b"v")))
    );
    assert_eq!(
        judge_candidate(record(2), kb.as_ref()),
        Candidate::Collision
    );
    assert_eq!(
        judge_candidate(ColdRead::Damaged(Unreadable::Damaged), kb.as_ref()),
        Candidate::Damaged(Unreadable::Damaged)
    );
    assert_eq!(
        judge_candidate(ColdRead::Failed, kb.as_ref()),
        Candidate::Failed
    );
    assert_eq!(
        judge_candidate(ColdRead::Rotated, kb.as_ref()),
        Candidate::Rotated
    );
}

#[test]
fn read_cold_blocking_reports_each_outcome() {
    let rig = Rig::new("cold-read-blocking", true);
    let hit = spill_at(&rig, 1, hlc(2, 1), None);
    let read = |hit: &ColdHit| read_cold_blocking::<String>(&rig.tier, hit, false);

    assert!(matches!(
        read(&hit),
        ColdRead::Record { key, ver, encoded: Some(_) }
            if key == key_bytes(1) && ver == hlc(2, 1)
    ));
    assert!(matches!(
        read_cold_blocking::<String>(&rig.tier, &hit, true),
        ColdRead::Record { .. }
    ));
    assert_eq!(
        read_cold_blocking::<bool>(&rig.tier, &hit, true),
        ColdRead::Damaged(Unreadable::Undecodable)
    );
    let other = ColdHit {
        fingerprint: hit.fingerprint ^ 1,
        ..hit
    };
    assert_eq!(read(&other), ColdRead::Damaged(Unreadable::Damaged));
    let gone = ColdHit {
        loc: SpillLoc {
            generation: hit.loc.generation + 1,
            ..hit.loc
        },
        ..hit
    };
    assert_eq!(read(&gone), ColdRead::Rotated);
    let short = ColdHit {
        loc: SpillLoc {
            len: hit.loc.len - 1,
            ..hit.loc
        },
        ..hit
    };
    assert_eq!(read(&short), ColdRead::Damaged(Unreadable::Damaged));
    rig.tier.fail_reads(true);
    assert_eq!(read(&hit), ColdRead::Failed);
}

#[test]
fn a_cold_key_reads_as_spilled_and_needs_a_probe() {
    let rig = Rig::new("cold-read-spilled", true);
    let hit = spill_at(&rig, 1, hlc(2, 1), None);
    let kb = key_bytes(1);
    let now = now_ms();

    assert_eq!(
        rig.engine.spilled_loc(kb.as_ref(), hash(1), now),
        SpilledLookup::Cold(vec![hit])
    );
    let mut out = Vec::new();
    rig.engine.read_stripe(
        stripe_index_from_hash(hash(1)),
        [(kb.as_ref(), hash(1))],
        false,
        now,
        &mut out,
    );
    assert_eq!(out, [BatchRead::<String>::Spilled]);
    assert_eq!(rig.engine.get(&1, now), None);
    assert!(
        rig.engine
            .contains_key_in_ram(kb.as_ref(), hash(1), now)
            .is_none()
    );
    assert!(
        rig.engine
            .contains_key_in_ram(key_bytes(2).as_ref(), hash(2), now)
            .is_some()
    );
    assert!(matches!(
        rig.engine.read_spilled_locked(&rig.tier, kb.as_ref(), hash(1), now),
        LockedRead::Read(reads) if reads.len() == 1
    ));

    // A tombstoned key is absent whatever rows share its hash.
    rig.engine
        .debug_insert_cold(hash(2), key_bytes(1).as_ref(), hlc(2, 1), hit.loc);
    assert!(
        rig.engine
            .contains_key_in_ram(key_bytes(3).as_ref(), hash(2), now)
            .is_none()
    );
    let _ = tombstone(&rig.engine, 2, key_bytes(2), hlc(3, 1), now);
    assert!(
        rig.engine
            .contains_key_in_ram(key_bytes(2).as_ref(), hash(2), now)
            .is_some()
    );
    assert!(matches!(
        rig.engine
            .read_spilled_locked(&rig.tier, key_bytes(2).as_ref(), hash(2), now),
        LockedRead::Absent
    ));
    assert_eq!(
        rig.engine.spilled_loc(key_bytes(2).as_ref(), hash(2), now),
        SpilledLookup::Absent
    );
    assert!(!rig.engine.contains_key(&2, now));
}

#[test]
fn read_spilled_locked_answers_the_slab_too() {
    let deadline = now_ms() + 3_600_000;
    let rig = Rig::new("cold-read-locked-slab", true);
    rig.spill(1, Some(deadline));
    let read = |key: u32, now: u64| {
        rig.engine
            .read_spilled_locked(&rig.tier, key_bytes(key).as_ref(), hash(key), now)
    };
    assert!(matches!(read(1, now_ms()), LockedRead::Read(reads)
        if matches!(reads[..], [(_, ColdRead::Record { .. })])));
    assert!(matches!(read(1, deadline + 1), LockedRead::Absent));
    let _ = put(
        &rig.engine,
        2,
        key_bytes(2),
        "resident".to_string(),
        hlc(4, 1),
        None,
        7,
    );
    assert!(matches!(read(2, now_ms()), LockedRead::Resident));
    assert!(matches!(read(3, now_ms()), LockedRead::Absent));
}

#[test]
fn a_row_that_cannot_be_read_reads_unreadable_only_while_a_read_returns_it() {
    let rig = Rig::with_tti("cold-read-unreadable", false, Some(Duration::from_secs(60)));
    let written = now_ms();
    let deadline = written + 3_600_000;
    let _ = spill_at(&rig, 1, hlc(2, 1), Some(deadline));
    let kb = key_bytes(1);
    let engine = &rig.engine;
    rig.tier.fail_reads(true);

    assert_eq!(
        engine.inspect(kb.as_ref(), written + 1_000),
        LocalRecord::Unreadable
    );
    assert!(!engine.contains_key(&1, written + 1_000));
    for lapsed_at in [written + 120_000, deadline] {
        assert_eq!(
            engine.inspect(kb.as_ref(), lapsed_at),
            LocalRecord::Absent,
            "a read returns no lapsed entry, read or not"
        );
    }
}

#[test]
fn an_expired_or_idle_cold_row_lapses() {
    let rig = Rig::with_tti("cold-read-lapsed", false, Some(Duration::from_secs(60)));
    let written = now_ms();
    let deadline = written + 3_600_000;
    let _ = spill_at(&rig, 1, hlc(2, 1), Some(deadline));
    let kb = key_bytes(1);
    let engine = &rig.engine;

    assert!(engine.contains_key(&1, written + 1_000));
    assert_eq!(
        engine.ttl_of(kb.as_ref(), hash(1), deadline - 1),
        None,
        "idle long before its deadline"
    );
    assert!(matches!(
        engine.inspect(kb.as_ref(), written + 120_000),
        LocalRecord::Lapsed { cause: Lapse::Idle, version, .. } if version == hlc(2, 1)
    ));
    assert!(matches!(
        engine.inspect(kb.as_ref(), deadline),
        LocalRecord::Lapsed {
            cause: Lapse::Expired,
            ..
        }
    ));
    assert!(!engine.contains_key(&1, deadline));
    assert_eq!(engine.lifetime_of(kb.as_ref(), hash(1), deadline), None);
    assert!(
        engine.contains_key_in_ram(kb.as_ref(), hash(1), deadline) == Some(false),
        "a lapsed row is not read for a value"
    );
    assert_eq!(
        engine.spilled_loc(kb.as_ref(), hash(1), deadline),
        SpilledLookup::Absent
    );
}

#[test]
fn only_a_verified_key_restarts_a_rows_idle_clock() {
    let rig = Rig::with_tti("cold-read-touch", false, Some(Duration::from_secs(60)));
    let written = now_ms();
    let hit = spill_at(&rig, 1, hlc(2, 1), None);
    let cold = rig.engine.cold.get().expect("cold layout");
    let r = rig.row(1).expect("a row").0;
    let at = |ms| super::super::super::super::expiry::touch_stamp(ms);

    // Key 1's record filed under key 9's hash: a lookup of key 9 reads it,
    // finds another key and leaves the stamp.
    rig.engine
        .debug_insert_cold(hash(9), key_bytes(1).as_ref(), hlc(2, 1), hit.loc);
    rig.engine.touch_row(hit.loc, hash(9), written);
    let before = rig.engine.debug_cold_last_access(hash(9));
    assert_eq!(before, [at(written)]);
    let reads = rig.tier.read_calls();
    assert!(!rig.engine.contains_key(&9, written + 30_000));
    assert_eq!(rig.tier.read_calls() - reads, 1, "the row was read");
    assert_eq!(rig.engine.debug_cold_last_access(hash(9)), before);
    // Not an access either.
    assert_eq!(
        rig.engine
            .ttl_of(key_bytes(1).as_ref(), hash(1), written + 30_000),
        Some(Ttl::Never)
    );
    assert_ne!(cold.last_access(r), at(written + 30_000));

    assert!(rig.engine.contains_key(&1, written + 40_000));
    assert_eq!(cold.last_access(r), at(written + 40_000));
    rig.engine.touch_row(hit.loc, hash(1), written + 50_000);
    assert_eq!(cold.last_access(r), at(written + 50_000));
}

#[test]
fn drop_unreadable_spilled_drops_the_cold_row_at_the_pointer() {
    let rig = Rig::new("cold-read-drop", true);
    let residency = Arc::new(ResidencySet::new());
    rig.engine.set_residency(Arc::clone(&residency));
    let hit = spill_at(&rig, 1, hlc(2, 1), None);
    let elsewhere = SpillLoc {
        offset: hit.loc.offset + 1,
        ..hit.loc
    };

    assert!(!rig.engine.drop_cold_row_at(hash(1), elsewhere));
    rig.assert_counts(1);
    assert!(rig.engine.drop_unreadable_spilled(
        key_bytes(1).as_ref(),
        hash(1),
        hit.loc,
        Unreadable::Damaged
    ));

    assert!(rig.row(1).is_none());
    assert!(
        residency
            .damaged_parts()
            .contains(PartId::from_hash(hash(1)))
    );
    rig.assert_counts(0);
    assert!(!rig.engine.drop_cold_row_at(hash(1), hit.loc));
}

#[test]
fn thaw_verified_makes_an_entry_that_settle_keeps_or_retires_the_row_for() {
    let rig = Rig::new("cold-read-thaw", false);
    let deadline = now_ms() + 2 * super::super::super::super::expiry::MAX_INLINE_TTL_MS;
    let hit = spill_at(&rig, 1, hlc(2, 1), Some(deadline));
    let kb = key_bytes(1);
    let bucket = stripe_index_from_hash(hash(1));
    let bytes = rig.engine.resident_bytes();
    {
        let mut stripe = rig.engine.stripe_lock(bucket).write();
        assert!(
            rig.engine
                .thaw_verified(&mut stripe, hash(1), kb.as_ref(), hlc(2, 2))
                .is_none(),
            "another version is another row"
        );
        let thawed = rig
            .engine
            .thaw_verified(&mut stripe, hash(1), kb.as_ref(), hlc(2, 1))
            .expect("the row");
        assert!(
            rig.engine
                .thaw_verified(&mut stripe, hash(1), kb.as_ref(), hlc(2, 1))
                .is_none(),
            "the key has its slab entry"
        );
        rig.engine.settle(&mut stripe, hash(1), kb.as_ref(), thawed);
    }
    assert_eq!(rig.slab_bytes(1), 0, "an unchanged entry leaves the slab");
    assert_eq!(rig.row(1).expect("and keeps its row").1, hit);
    assert_eq!(rig.engine.resident_bytes(), bytes);
    rig.assert_counts(1);

    {
        let mut stripe = rig.engine.stripe_lock(bucket).write();
        let thawed = rig
            .engine
            .thaw_verified(&mut stripe, hash(1), kb.as_ref(), hlc(2, 1))
            .expect("the row");
        let entry = stripe
            .live
            .find_mut(hash(1), |l| record_key(&l.record) == kb.as_ref())
            .expect("thawed");
        assert_eq!(
            decode_expiry(entry.wall_ms, entry.expiry, kb.as_ref(), &stripe.long_ttl),
            Some(deadline)
        );
        stripe
            .live
            .find_mut(hash(1), |l| record_key(&l.record) == kb.as_ref())
            .expect("thawed")
            .state = EntryState::Resident;
        rig.engine.settle(&mut stripe, hash(1), kb.as_ref(), thawed);
    }
    assert!(rig.row(1).is_none(), "a changed entry retires the row");
    assert!(rig.slab_bytes(1) > 0);
}

#[test]
fn finish_spilled_read_hands_a_cold_value_only_to_a_row_still_unexpired() {
    let rig = Rig::new("cold-read-finish", false);
    let deadline = now_ms() + 3_600_000;
    let _ = spill_at(&rig, 1, hlc(2, 1), Some(deadline));
    let kb = key_bytes(1);
    let finish = |ver: Hlc, now: u64| {
        let JoinOutcome::Owner(inflight) = rig.engine.miss_or_join(&kb, hash(1), now) else {
            panic!("this call owns the load");
        };
        rig.engine
            .finish_spilled_read(&kb, hash(1), &inflight, ver, "read".to_string(), now);
        inflight.value.get().cloned()
    };
    assert_eq!(finish(hlc(2, 1), now_ms()), Some("read".to_string()));
    assert_eq!(finish(hlc(2, 2), now_ms()), None, "another version");
    assert_eq!(finish(hlc(2, 1), deadline), None, "expired");
}

#[test]
fn a_key_overwritten_between_a_probe_and_its_recheck_is_still_present() {
    let rig = Rig::new("cold-read-overwrite", true);
    let old = spill_at(&rig, 1, hlc(2, 1), None);
    drop_row_of(&rig, 1);
    let new = spill_at(&rig, 1, hlc(5, 1), None);
    drop_row_of(&rig, 1);
    let kb = key_bytes(1);
    rig.engine
        .debug_insert_cold(hash(1), kb.as_ref(), hlc(2, 1), old.loc);

    let overwritten = Arc::new(AtomicBool::new(false));
    let (engine, done, key) = (
        Arc::downgrade(&rig.engine),
        Arc::clone(&overwritten),
        kb.clone(),
    );
    let versions = Arc::new(Mutex::new(0));
    let runs = Arc::clone(&versions);
    rig.engine.set_probe_hook(move |_| {
        *runs.lock().expect("lock") += 1;
        if done.swap(true, Ordering::Relaxed) {
            return;
        }
        let engine = engine.upgrade().expect("the engine lives");
        let (hit_hash, bucket) = (hash(1), stripe_index_from_hash(hash(1)));
        {
            let mut stripe = engine.stripe_lock(bucket).write();
            let r = engine.cold_refs(&stripe, hit_hash)[0];
            assert!(engine.drop_row(&mut stripe, bucket, r, false));
        }
        engine.debug_insert_cold(hit_hash, key.as_ref(), hlc(5, 1), new.loc);
    });

    assert_eq!(
        rig.engine.lifetime_of(kb.as_ref(), hash(1), now_ms()),
        Some((hlc(5, 1), None)),
        "the second look reads the overwrite"
    );
    assert!(overwritten.load(Ordering::Relaxed));
    assert_eq!(*versions.lock().expect("lock"), 2, "one lost round");
    assert!(rig.engine.contains_key(&1, now_ms()));
}

#[test]
fn apply_if_current_thaws_a_cold_row_and_settles_it_on_every_path() {
    let rig = Rig::new("cold-read-apply-current", false);
    let deadline = now_ms() + 3_600_000;
    let hit = spill_at(&rig, 1, hlc(2, 1), Some(deadline));
    let apply = |expected: Hlc, ver: Hlc, now: u64| {
        rig.engine.apply_if_current(
            put_entry(1, "again", ver, None),
            expected,
            &LwwResolver,
            60_000,
            600_000,
            now,
        )
    };

    assert!(apply(hlc(2, 2), hlc(3, 1), now_ms()).is_none());
    assert!(apply(hlc(2, 1), hlc(3, 1), deadline).is_none(), "lapsed");
    assert!(matches!(
        apply(hlc(2, 1), hlc(1, 1), now_ms()),
        Some(ApplyOutcome::Rejected)
    ));
    assert_eq!(rig.row(1).expect("the row stays").1, hit);
    assert_eq!(rig.slab_bytes(1), 0, "and the slab holds nothing");
    rig.assert_counts(1);

    assert!(matches!(
        apply(hlc(2, 1), hlc(3, 1), now_ms()),
        Some(ApplyOutcome::Put { created: false, .. })
    ));
    assert!(rig.row(1).is_none(), "the row is retired");
    assert_eq!(rig.engine.get(&1, now_ms()), Some("again".to_string()));
    assert_eq!(rig.engine.live_entry_count(), 1);
    assert_eq!(rig.engine.debug_spill_entries_count(), 0, "resident");
    assert_eq!(rig.engine.digests(), rig.engine.recompute_digests_paired());
    assert_eq!(
        rig.engine.resident_bytes(),
        Some(rig.engine.recount_resident_bytes())
    );
}

#[test]
fn on_failed_read_drops_for_local_writes_deletes_and_invalidation_caches() {
    use OnFailedRead::{DropRow, Refuse};

    for (arrival, drops, tombstone, want) in [
        (Arrival::Local, false, false, DropRow),
        (Arrival::Local, false, true, DropRow),
        (Arrival::Local, true, false, DropRow),
        (Arrival::Local, true, true, DropRow),
        (Arrival::Peer, false, false, Refuse),
        (Arrival::Peer, false, true, DropRow),
        (Arrival::Peer, true, false, DropRow),
        (Arrival::Peer, true, true, DropRow),
        (Arrival::Rearm, false, false, Refuse),
        (Arrival::Rearm, false, true, Refuse),
        (Arrival::Rearm, true, false, Refuse),
        (Arrival::Rearm, true, true, Refuse),
    ] {
        assert_eq!(
            on_failed_read(arrival, drops, tombstone),
            want,
            "{arrival:?} drops={drops} tombstone={tombstone}"
        );
    }
}

#[test]
fn an_unreadable_outcome_names_no_key_version_or_size() {
    let outcome = ApplyOutcome::<u32, String>::Unreadable;
    assert!(outcome.is_unreadable());
    assert_eq!(outcome.key(), None);
    assert_eq!(outcome.version(), None);
    assert_eq!(outcome.too_large(), None);
    assert!(!ApplyOutcome::<u32, String>::Rejected.is_unreadable());
}

#[test]
fn records_read_ahead_stand_in_for_the_reads_made_under_the_lock() {
    let rig = Rig::new("cold-read-ahead", false);
    let hit = spill_at(&rig, 1, hlc(2, 1), None);
    let kb = key_bytes(1);
    assert!(rig.engine.needs_cold_read(kb.as_ref(), hash(1)));
    assert!(!rig.engine.needs_cold_read(key_bytes(2).as_ref(), hash(2)));
    let calls = rig.tier.read_calls();

    let mut reads = rig.engine.read_ahead(&[(hash(1), kb.clone())], false);
    assert!(matches!(reads.get(&hit.loc), Some(ColdRead::Record { .. })));
    assert_eq!(rig.tier.read_calls(), calls + 1);

    let lent = rig
        .engine
        .with_reads_ahead(&mut reads, || rig.engine.read_for(&hit, false));
    assert!(matches!(lent, ColdRead::Record { .. }));
    assert_eq!(rig.tier.read_calls(), calls + 1, "the lent record is used");
    assert_eq!(reads.len(), 1, "and handed back");
    let _ = rig.engine.read_for(&hit, false);
    assert_eq!(rig.tier.read_calls(), calls + 2, "nothing stays lent");

    let _ = put(
        &rig.engine,
        2,
        key_bytes(2),
        "v".to_string(),
        hlc(3, 1),
        None,
        0,
    );
    assert!(
        rig.engine
            .prefetch_cold(
                stripe_index_from_hash(hash(2)),
                [(hash(2), key_bytes(2).as_ref())],
                false
            )
            .is_empty(),
        "a key in the slab needs no record"
    );
}

#[test]
fn thaw_makes_refuses_or_drops_by_what_the_read_says() {
    let rig = Rig::new("cold-thaw-rules", false);
    let hit = spill_at(&rig, 1, hlc(2, 1), None);
    let kb = key_bytes(1);
    let bucket = stripe_index_from_hash(hash(1));
    let thaw = |on_failed| {
        let mut stripe = rig.engine.stripe_lock(bucket).write();
        let (thaw, dropped) = rig.engine.thaw(
            &mut stripe,
            bucket,
            hash(1),
            kb.as_ref(),
            &ColdReads::new(),
            false,
            on_failed,
            now_ms(),
        );
        rig.engine.note_spill_departures(dropped);
        let made = match thaw {
            Thaw::NotCold => "not cold",
            Thaw::Refused => "refused",
            Thaw::Thawed(thawed, _) => {
                assert_eq!(thawed.loc, hit.loc);
                rig.engine.settle(&mut stripe, hash(1), kb.as_ref(), thawed);
                "thawed"
            }
        };
        (made, dropped)
    };

    assert_eq!(thaw(OnFailedRead::Refuse), ("thawed", 0));
    rig.tier.fail_next_reads(1);
    assert_eq!(thaw(OnFailedRead::Refuse), ("refused", 0));
    assert_eq!(rig.row(1).expect("the row stays").1, hit);
    rig.assert_counts(1);
    rig.tier.fail_next_reads(1);
    assert_eq!(thaw(OnFailedRead::DropRow), ("not cold", 1));
    assert!(rig.row(1).is_none());
    rig.assert_counts(0);
    assert_eq!(thaw(OnFailedRead::Refuse), ("not cold", 0), "no row");
}

#[test]
fn an_engine_with_no_tier_reads_the_records_filed_for_its_rows() {
    let engine = Engine::<u32, String>::new(u64::MAX, None, None, None);
    engine.init_cold(
        1024,
        ColdPolicy {
            keeps_ttl_keys: false,
            drops_on_peer_failure: false,
        },
    );
    let kb = key_bytes(1);
    let loc = SpillLoc {
        region: 3,
        offset: 0,
        len: 1,
        generation: 1,
    };
    engine.debug_insert_spilled(&kb, hlc(2, 1), None, loc, now_ms());

    assert!(engine.needs_cold_read(kb.as_ref(), hash(1)));
    assert!(engine.contains_key(&1, now_ms()));
    engine.invalidate_local(kb.as_ref(), hash(1), now_ms());
    assert!(!engine.contains_key(&1, now_ms()));
    assert_eq!(engine.live_entry_count(), 0);
}

#[test]
fn a_conditional_apply_over_a_damaged_cold_record_lands() {
    let rig = Rig::new("cold-conditional-damaged", false);
    let _ = spill_at(&rig, 1, hlc(2, 1), None);
    let kb = key_bytes(1);
    damage(&rig.dir, b"value-2");
    let value = "newer".to_string();
    let encoded = Bytes::from(postcard::to_stdvec(&value).expect("encodes"));

    let outcome = rig.engine.apply_if_current(
        (
            hash(1),
            1,
            kb,
            hlc(3, 1),
            Incoming::Put {
                value: value.clone(),
                expires_at_ms: None,
                encoded,
            },
        ),
        hlc(2, 1),
        &LwwResolver,
        60_000,
        600_000,
        0,
    );

    assert!(matches!(outcome, Some(ApplyOutcome::Put { .. })));
    assert!(rig.row(1).is_none());
    assert_eq!(rig.engine.get(&1, 0), Some(value));
}
