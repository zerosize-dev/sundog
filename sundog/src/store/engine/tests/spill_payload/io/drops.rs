//! Tests for what a thaw does with a lapsed row it cannot read, and what a
//! panic in user code between a thaw and its settle leaves behind.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};

use super::cold::Rig;
use super::*;
use crate::explain::LocalRecord;
use crate::hlc::Hlc;
use crate::store::engine::apply::ArrivalRule;
use crate::store::engine::cold_read::{ColdRead, ColdReads, OnFailedRead, Thaw};
use crate::store::engine::tests::apply::MaxStringResolver;
use crate::store::engine::{ApplyOutcome, ApplyScope, Arrival, FreshLoad, Written};
use crate::store::resolver::Merged;
use crate::store::{RecordView, Winner, now_ms};

/// The hash of `key`'s encoded bytes.
fn hash(key: u32) -> u64 {
    hash_key_bytes(key_bytes(key).as_ref())
}

#[test]
fn a_thaw_removes_a_lapsed_row_it_cannot_read_without_marking_its_part() {
    let rig = Rig::new("drops-thaw-lapsed", false);
    let residency = Arc::new(ResidencySet::new());
    rig.engine.set_residency(Arc::clone(&residency));
    let deadline = now_ms() + 3_600_000;
    rig.spill(1, Some(deadline));
    let bucket = stripe_index_from_hash(hash(1));
    let thaw = |now: u64| {
        let mut stripe = rig.engine.stripe_lock(bucket).write();
        let (thaw, dropped) = rig.engine.thaw(
            &mut stripe,
            bucket,
            hash(1),
            key_bytes(1).as_ref(),
            &ColdReads::new(),
            false,
            OnFailedRead::Refuse,
            now,
        );
        rig.engine.note_spill_departures(dropped);
        (matches!(thaw, Thaw::Refused), dropped)
    };

    rig.tier.fail_next_reads(1);
    assert_eq!(thaw(now_ms()), (true, 0), "a live row is kept");
    rig.assert_counts(1);
    rig.tier.fail_next_reads(1);
    assert_eq!(thaw(deadline), (false, 1), "a lapsed one is removed");
    rig.assert_counts(0);
    assert!(
        !residency
            .damaged_parts()
            .contains(PartId::of_key(&key_bytes(1)))
    );
}

#[test]
fn a_rearm_over_a_lapsed_row_that_cannot_be_read_applies_nothing() {
    let rig = Rig::new("drops-rearm-lapsed", false);
    let deadline = now_ms() + 3_600_000;
    rig.spill(1, Some(deadline));
    rig.tier.fail_next_reads(1);

    let outcome = rig.engine.apply_if_current(
        put_entry(
            1,
            "again",
            Hlc {
                wall_ms: 3,
                logical: 0,
                node: NodeId::from(1),
            },
            None,
        ),
        hlc(2, 1),
        &LwwResolver,
        60_000,
        600_000,
        deadline,
    );

    assert!(outcome.is_none());
    assert!(rig.row(1).is_none());
    rig.assert_counts(0);
}

/// A merging resolver that keeps side `a`, and panics while armed.
struct Panicking(Arc<AtomicBool>);

impl ConflictResolver for Panicking {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.ver >= b.ver { Winner::A } else { Winner::B }
    }

    fn merges(&self) -> bool {
        true
    }

    fn merge(&self, _key: &[u8], a: RecordView<'_>, _b: RecordView<'_>) -> Option<Merged> {
        assert!(!self.0.load(Ordering::Relaxed), "the resolver panics");
        Some(Merged {
            value: Bytes::copy_from_slice(a.value?),
            expires_at_ms: None,
        })
    }
}

/// Applies `value` for `key` at `ver` under `resolver`, as a local write does.
fn apply(rig: &Rig, key: u32, ver: Hlc, resolver: &dyn ConflictResolver) {
    let _ = rig.engine.apply_many_in(
        ApplyScope::Any,
        Arrival::Local,
        stripe_index_from_hash(hash(key)),
        vec![put_entry(key, "again", ver, None)],
        resolver,
        60_000,
        600_000,
        now_ms(),
        None,
        &mut Written::default(),
    );
}

/// Each way user code runs between a thaw and its settle, panicking over a
/// cold row, then the row's region rotating away.
#[test]
fn a_panic_over_a_cold_row_leaves_the_engine_as_a_classic_one_that_never_saw_it() {
    let armed = Arc::new(AtomicBool::new(false));
    let weigher = |armed: Arc<AtomicBool>| -> Weigher<u32, String> {
        Box::new(move |_, _| {
            assert!(!armed.load(Ordering::Relaxed), "the weigher panics");
            1
        })
    };
    let weighs = Arc::new(AtomicBool::new(false));
    let cold = Rig::weighed("drops-panic-cold", weigher(Arc::clone(&weighs)), true);
    let classic = Rig::weighed("drops-panic-classic", weigher(Arc::clone(&weighs)), false);
    let resolver = Panicking(Arc::clone(&armed));
    for rig in [&cold, &classic] {
        rig.spill(1, None);
    }
    let held = cold.row(1).expect("a cold row").1;
    let digests = cold.engine.digests();
    let newer = hlc(now_ms(), 1);

    let panics = |label: &str, write: &dyn Fn()| {
        assert!(catch_unwind(AssertUnwindSafe(write)).is_err(), "{label}");
        assert_eq!(cold.row(1).expect("the row stays").1, held, "{label}");
        assert_eq!(cold.slab_bytes(1), 0, "{label}: no slab entry");
        assert_eq!(cold.engine.digests(), digests, "{label}");
        cold.assert_counts(1);
    };
    armed.store(true, Ordering::Relaxed);
    panics("a merge", &|| apply(&cold, 1, newer, &resolver));
    panics("a merge of a re-arm", &|| {
        let _ = cold.engine.apply_if_current(
            put_entry(1, "again", newer, None),
            hlc(2, 1),
            &resolver,
            60_000,
            600_000,
            now_ms(),
        );
    });
    armed.store(false, Ordering::Relaxed);
    weighs.store(true, Ordering::Relaxed);
    panics("a weigher of a write", &|| {
        apply(&cold, 1, newer, &LwwResolver);
    });
    panics("a weigher of a fill", &|| {
        let kb = key_bytes(1);
        let inflight = cold
            .engine
            .begin_refresh(&kb, hash(1))
            .expect("no load runs");
        let value = "filled".to_string();
        let _ = cold.engine.complete_fresh_load(
            FreshLoad {
                key: &1,
                key_bytes: &kb,
                hash: hash(1),
                ver: newer,
                encoded: Bytes::from(postcard::to_stdvec(&value).expect("encodes")),
                value,
                expires_at_ms: None,
            },
            now_ms(),
            &inflight,
        );
        cold.engine.abandon_inflight(&kb, hash(1), &inflight);
    });
    weighs.store(false, Ordering::Relaxed);

    // Enough records to rotate into the first region, which holds key 1.
    for rig in [&cold, &classic] {
        for key in 2..=7 {
            rig.spill(key, None);
        }
    }
    assert!(cold.row(1).is_none(), "the region is reclaimed");
    assert_eq!(
        cold.engine.live_entry_count(),
        classic.engine.live_entry_count()
    );
    assert_eq!(cold.engine.digests(), classic.engine.digests());
    cold.assert_counts(classic.engine.live_entry_count());
}

#[test]
fn a_peer_tombstone_drops_a_row_it_cannot_read_and_a_peer_put_leaves_it() {
    let rig = Rig::new("drops-peer-delete", false);
    let residency = Arc::new(ResidencySet::new());
    rig.engine.set_residency(Arc::clone(&residency));
    rig.spill(1, None);
    let bucket = stripe_index_from_hash(hash(1));
    let part = PartId::from_hash(hash(1));
    let now = now_ms();
    let peer = |wall_ms| Hlc {
        wall_ms,
        logical: 0,
        node: NodeId::from(2),
    };
    let arrive = |entry| {
        rig.engine
            .apply_many_in(
                ApplyScope::Any,
                Arrival::Peer,
                bucket,
                vec![entry],
                &LwwResolver,
                60_000,
                600_000,
                now,
                None,
                &mut Written::default(),
            )
            .0
            .pop()
            .expect("one outcome")
    };

    rig.tier.fail_reads(true);
    assert!(arrive(put_entry(1, "theirs", peer(now + 1), None)).is_unreadable());
    assert!(rig.row(1).is_some(), "the put leaves the row");
    assert!(!residency.damaged_parts().contains(part));
    rig.assert_counts(1);

    let delete = peer(now + 2);
    let outcome = arrive((
        hash(1),
        1,
        key_bytes(1),
        delete,
        Incoming::Tombstone {
            expired_at_ms: None,
        },
    ));
    rig.tier.fail_reads(false);

    assert!(
        matches!(outcome, ApplyOutcome::Tombstoned { key: 1, version } if version == delete),
        "the delete is stored"
    );
    assert!(rig.row(1).is_none());
    assert!(residency.damaged_parts().contains(part));
    assert_eq!(rig.engine.tombstone_count(), 1);
    rig.assert_counts(0);
    assert_eq!(rig.engine.get(&1, now), None);
    assert!(matches!(
        rig.engine.inspect(key_bytes(1).as_ref(), now),
        LocalRecord::Tombstone { version } if version == delete
    ));
}

/// The value the record of `key`'s cold row holds.
fn row_value(rig: &Rig, key: u32) -> String {
    let hit = rig.row(key).expect("a row").1;
    let ColdRead::Record {
        encoded: Some(encoded),
        ..
    } = rig.engine.read_for(&hit, true)
    else {
        panic!("the row's record reads");
    };
    postcard::from_bytes(&encoded).expect("the value decodes")
}

/// Applies `entry` as a peer's batch of one at `now` under `resolver`, with a
/// delete retention of `ttl_ms`.
fn peer_arrival(
    rig: &Rig,
    entry: BatchEntry<u32, String>,
    resolver: &dyn ConflictResolver,
    ttl_ms: u64,
    now: u64,
) -> ApplyOutcome<u32, String> {
    rig.engine
        .apply_many_in(
            ApplyScope::Any,
            Arrival::Peer,
            stripe_index_from_hash(entry.0),
            vec![entry],
            resolver,
            ttl_ms,
            600_000,
            now,
            None,
            &mut Written::default(),
        )
        .0
        .pop()
        .expect("one outcome")
}

#[test]
fn a_peer_expiry_tombstone_drops_a_row_it_cannot_read_while_it_is_retained() {
    const TTL_MS: u64 = 60_000;
    let now = now_ms();
    let version = Hlc {
        wall_ms: now,
        logical: 0,
        node: NodeId::from(2),
    };
    let rule = ArrivalRule {
        from_peer: true,
        deferring: false,
        ttl_ms: TTL_MS,
        max_ttl_ms: 600_000,
        now_ms: now,
    };
    for (label, expired_at_ms, retained) in [
        ("drops-expiry-retained", now - TTL_MS + 1, true),
        ("drops-expiry-lapsed", now - TTL_MS, false),
    ] {
        let rig = Rig::new(label, false);
        let residency = Arc::new(ResidencySet::new());
        rig.engine.set_residency(Arc::clone(&residency));
        rig.spill(1, None);
        let tombstone = || Incoming::<String>::Tombstone {
            expired_at_ms: Some(expired_at_ms),
        };
        assert_eq!(
            rule.ignores(rule.deadlines(&tombstone(), version)),
            !retained,
            "{label}"
        );
        let held = rig.row(1).expect("a row").1;
        let held_len = row_value(&rig, 1).len();

        rig.tier.fail_reads(true);
        let entry = (hash(1), 1, key_bytes(1), version, tombstone());
        let outcome = peer_arrival(&rig, entry, &LwwResolver, TTL_MS, now);
        rig.tier.fail_reads(false);

        let marked = residency
            .damaged_parts()
            .contains(PartId::from_hash(hash(1)));
        let record = rig.engine.inspect(key_bytes(1).as_ref(), now);
        if retained {
            assert!(
                matches!(outcome, ApplyOutcome::Tombstoned { key: 1, version: v } if v == version),
                "{label}: the tombstone is stored"
            );
            assert!(rig.row(1).is_none(), "{label}");
            assert!(marked, "{label}");
            assert!(
                matches!(record, LocalRecord::Tombstone { version: v } if v == version),
                "{label}"
            );
            assert_eq!(rig.engine.tombstone_count(), 1, "{label}");
            rig.assert_counts(0);
        } else {
            assert!(matches!(outcome, ApplyOutcome::Rejected), "{label}");
            assert_eq!(rig.row(1).expect("the row stays").1, held, "{label}");
            assert!(!marked, "{label}");
            assert_eq!(rig.engine.tombstone_count(), 0, "{label}");
            rig.assert_counts(1);
            assert_eq!(row_value(&rig, 1).len(), held_len, "{label}");
        }
    }
}

#[test]
fn a_peer_put_with_a_deadline_leaves_an_unreadable_row_without_one_under_a_merging_resolver() {
    let rig = Rig::new("drops-merging-put", false);
    let residency = Arc::new(ResidencySet::new());
    rig.engine.set_residency(Arc::clone(&residency));
    rig.spill(1, None);
    let now = now_ms();
    let held = rig.row(1).expect("a row").1;
    let own = row_value(&rig, 1);
    let digests = rig.engine.digests();
    // The merge takes the greater string, so a fold would show this one.
    let theirs = "z";
    assert!(own.as_str() < theirs);
    let version = Hlc {
        wall_ms: now,
        logical: 0,
        node: NodeId::from(2),
    };

    rig.tier.fail_reads(true);
    let entry = put_entry(1, theirs, version, Some(now + 60_000));
    let outcome = peer_arrival(&rig, entry, &MaxStringResolver, 60_000, now);
    rig.tier.fail_reads(false);

    assert!(outcome.is_unreadable());
    assert_eq!(rig.row(1).expect("the row stays").1, held);
    assert_eq!(held.expires_at_ms, None);
    assert_eq!(row_value(&rig, 1), own);
    assert!(matches!(
        rig.engine.inspect(key_bytes(1).as_ref(), now),
        LocalRecord::Live {
            expires_at_ms: None,
            ..
        }
    ));
    assert_eq!(rig.engine.digests(), digests);
    assert!(
        !residency
            .damaged_parts()
            .contains(PartId::from_hash(hash(1)))
    );
    rig.assert_counts(1);
}
