//! Tests for the fingerprint layout over a real spill tier: install, resident bytes, sweep, reclaim and release.

use std::path::Path;

use super::super::super::super::cold::{
    COLD_ENTRY_OVERHEAD_BYTES, COLD_LONG_EXPIRY_BYTES, ColdHit, ColdRef,
};
use super::super::super::super::expiry::touch_stamp;
use super::super::super::super::record::entry_bytes;
use super::unreadable::damage;
use super::*;
use crate::store::engine::{Arrival, TombstoneRetention};
use crate::store::now_ms;

/// The bytes of each value [`Rig::spill`] writes: three records fill a
/// region of 4096.
const VALUE_LEN: usize = 1_000;

/// An engine in the fingerprint layout over a two-region tier, counting
/// resident bytes.
pub(super) struct Rig {
    pub(super) engine: Arc<Engine<u32, String>>,
    pub(super) tier: Arc<SpillTier>,
    pub(super) dir: std::path::PathBuf,
}

impl Rig {
    pub(super) fn new(label: &str, keeps_ttl_keys: bool) -> Self {
        Self::with_tti(label, keeps_ttl_keys, None)
    }

    /// [`Rig::new`] over an engine with a time-to-idle of `tti`.
    pub(super) fn with_tti(label: &str, keeps_ttl_keys: bool, tti: Option<Duration>) -> Self {
        let dir = temp_dir(label);
        let (engine, tier) = Self::open(&dir, label, keeps_ttl_keys, tti);
        Self { engine, tier, dir }
    }

    /// A rig whose entries `weigher` weighs, in the fingerprint layout or
    /// with `fingerprint` off in the classic one.
    pub(super) fn weighed(label: &str, weigher: Weigher<u32, String>, fingerprint: bool) -> Self {
        let dir = temp_dir(label);
        let (engine, tier) = Self::build(&dir, label, false, None, Some(weigher), fingerprint);
        Self { engine, tier, dir }
    }

    fn open(
        dir: &Path,
        label: &str,
        keeps_ttl_keys: bool,
        tti: Option<Duration>,
    ) -> (Arc<Engine<u32, String>>, Arc<SpillTier>) {
        Self::build(dir, label, keeps_ttl_keys, tti, None, true)
    }

    fn build(
        dir: &Path,
        label: &str,
        keeps_ttl_keys: bool,
        tti: Option<Duration>,
        weigher: Option<Weigher<u32, String>>,
        fingerprint: bool,
    ) -> (Arc<Engine<u32, String>>, Arc<SpillTier>) {
        let cfg = SpillConfig::new(dir, 8192)
            .region_bytes(4096)
            .fingerprint_index(fingerprint);
        let tier = Arc::new(SpillTier::open(&cfg, label).expect("tier opens"));
        let engine =
            Engine::<u32, String>::new(u64::MAX, tti, weigher, None).count_resident_bytes();
        if fingerprint {
            engine.init_cold(
                tier.region_count(),
                ColdPolicy {
                    keeps_ttl_keys,
                    drops_on_peer_failure: false,
                },
            );
        }
        engine.set_spill(Arc::clone(&tier));
        let engine = Arc::new(engine);
        tier.attach(Arc::downgrade(&(Arc::clone(&engine) as Arc<dyn SpillSink>)));
        (engine, tier)
    }

    /// Writes `key` and waits for the flusher to install it on disk. Every
    /// entry of a rig spills, so the install is through once the spill gauge
    /// counts them all.
    pub(super) fn spill(&self, key: u32, expires_at_ms: Option<u64>) {
        let kb = key_bytes(key);
        let bucket = stripe_index_from_hash(hash_key_bytes(kb.as_ref()));
        let _ = put(
            &self.engine,
            key,
            kb,
            "x".repeat(VALUE_LEN),
            hlc(u64::from(key) + 1, 1),
            expires_at_ms,
            7,
        );
        let _ = self.engine.evict_one_sampled(bucket, 0);
        assert!(
            poll_until(POLL_TIMEOUT, || {
                (self.row(key).is_some() || is_spilled(&self.engine, &key_bytes(key)))
                    && u64::try_from(self.engine.debug_spill_entries_count())
                        == Ok(self.engine.live_entry_count())
            }),
            "the flusher installs key {key}"
        );
    }

    /// The row of `key`, if it has one.
    pub(super) fn row(&self, key: u32) -> Option<(ColdRef, ColdHit)> {
        let hash = hash_key_bytes(key_bytes(key).as_ref());
        let stripe = self.engine.stripe_lock(stripe_index_from_hash(hash)).read();
        let r = *self.engine.cold_refs(&stripe, hash).first()?;
        Some((r, self.engine.cold.get()?.hit(r)))
    }

    /// The slab entry's bytes for `key`, `0` with none.
    pub(super) fn slab_bytes(&self, key: u32) -> u64 {
        let kb = key_bytes(key);
        let hash = hash_key_bytes(kb.as_ref());
        self.engine
            .stripe_lock(stripe_index_from_hash(hash))
            .read()
            .live
            .find(hash, |l| record_key(&l.record) == kb.as_ref())
            .map_or(0, entry_bytes)
    }

    /// The counts that agree whatever layout each entry is in.
    pub(super) fn assert_counts(&self, live: u64) {
        assert_eq!(self.engine.live_entry_count(), live, "the live count");
        assert_eq!(self.engine.recompute_live_entry_count(), live);
        assert_eq!(
            self.engine.debug_spill_entries_count(),
            i64::try_from(live).expect("fits"),
            "the spill gauge"
        );
        assert_eq!(
            self.engine.digests(),
            self.engine.recompute_digests_paired()
        );
        assert_eq!(
            self.engine.resident_bytes(),
            Some(self.engine.recount_resident_bytes())
        );
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.tier.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn set_spill_selects_the_layout_a_fingerprint_tier_asks_for() {
    for (enabled, label) in [(false, "layout-off"), (true, "layout-on")] {
        let dir = temp_dir(label);
        let cfg = SpillConfig::new(&dir, 1 << 20)
            .region_bytes(4096)
            .fingerprint_index(enabled);
        let tier = Arc::new(SpillTier::open(&cfg, label).expect("tier opens"));
        assert_eq!(tier.fingerprint_index(), enabled);
        assert_eq!(tier.region_count(), 256);
        let engine = Engine::<u32, String>::new(u64::MAX, None, None, None);
        engine.set_spill(Arc::clone(&tier));
        assert_eq!(
            engine.debug_cold_policy(),
            enabled.then_some(ColdPolicy {
                keeps_ttl_keys: true,
                drops_on_peer_failure: false,
            })
        );
        assert_eq!(engine.debug_cold_regions(), enabled.then_some(256));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn install_moves_the_entry_to_a_cold_row_and_keeps_digest_and_counts() {
    let rig = Rig::new("cold-install", true);
    let kb = key_bytes(1);
    let hash = hash_key_bytes(kb.as_ref());
    let _ = put(
        &rig.engine,
        1,
        kb.clone(),
        "x".repeat(VALUE_LEN),
        hlc(2, 1),
        None,
        7,
    );
    let digests = rig.engine.digests();

    let _ = rig
        .engine
        .evict_one_sampled(stripe_index_from_hash(hash), 0);
    assert!(poll_until(POLL_TIMEOUT, || rig.tier.bytes_used() > 0));

    let (r, hit) = rig.row(1).expect("a cold row");
    assert_eq!(rig.slab_bytes(1), 0, "the slab holds no entry");
    assert_eq!(hit.hash, hash);
    assert_eq!(hit.fingerprint, entry_fingerprint(kb.as_ref(), hlc(2, 1)));
    assert_eq!(hit.expires_at_ms, None);
    assert_eq!(
        rig.engine.cold.get().unwrap().last_access(r),
        touch_stamp(7)
    );
    assert!(matches!(
        rig.tier.read_record(hit.loc),
        Ok(SpillReadAt::Found(record)) if record.ver == hlc(2, 1)
    ));
    assert_eq!(rig.tier.bytes_used(), u64::from(hit.loc.len));
    assert_eq!(
        rig.tier.reverse_index_len(hit.loc.region),
        0,
        "a cold row is not listed in the reverse index"
    );
    assert_eq!(rig.engine.digests(), digests);
    assert_eq!(rig.engine.debug_totals(), (1, 0));
    rig.assert_counts(1);
}

#[test]
fn install_keeps_a_ttl_entry_keyed_and_indexed_where_expiry_leaves_tombstones() {
    let deadline = now_ms() + 3_600_000;
    let rig = Rig::new("cold-keyed", true);
    rig.spill(1, Some(deadline));
    rig.spill(2, None);
    assert!(rig.row(1).is_none());
    assert!(is_spilled(&rig.engine, &key_bytes(1)));
    let record = u64::from(rig.row(2).expect("a cold row").1.loc.len);
    assert!(poll_until(POLL_TIMEOUT, || rig.tier.bytes_used() == 2 * record));
    assert_eq!(
        rig.tier.reverse_index_len(0),
        1,
        "only the keyed entry is listed for reclaim"
    );
    rig.assert_counts(2);

    let rig = Rig::new("cold-no-tombstones", false);
    rig.spill(1, Some(deadline));
    let (_, hit) = rig.row(1).expect("no tombstones, so the key goes");
    assert_eq!(hit.expires_at_ms, Some(deadline));
    rig.assert_counts(1);
}

#[test]
fn resident_bytes_charges_cold_rows_and_long_expiries() {
    let rig = Rig::new("cold-bytes", false);
    rig.spill(1, None);
    rig.spill(2, Some(now_ms() + 3_600_000));
    rig.spill(3, Some(now_ms() + 2 * MAX_INLINE_TTL_MS));
    assert_eq!(
        rig.engine.resident_bytes(),
        Some(3 * COLD_ENTRY_OVERHEAD_BYTES + COLD_LONG_EXPIRY_BYTES)
    );
    rig.assert_counts(3);
    rig.engine.release_buckets(&(0..1024).collect::<Vec<u16>>());
    assert_eq!(rig.engine.resident_bytes(), Some(0), "dead rows are free");

    let rig = Rig::new("cold-bytes-keyed", true);
    rig.spill(1, None);
    rig.spill(2, Some(now_ms() + 3_600_000));
    let keyed = rig.slab_bytes(2);
    assert!(keyed > COLD_ENTRY_OVERHEAD_BYTES);
    assert_eq!(
        rig.engine.resident_bytes(),
        Some(COLD_ENTRY_OVERHEAD_BYTES + keyed)
    );
}

/// Seven writes of three records to a region fill both regions and rotate
/// into the first one again, which takes its cold rows and its keyed
/// entries with it.
#[test]
fn rotation_reclaims_cold_rows_and_keyed_entries() {
    let deadline = now_ms() + 3_600_000;
    let rig = Rig::new("cold-rotate", true);
    let ttl = |key: u32| key.is_multiple_of(2).then_some(deadline);
    for key in 1..=6 {
        rig.spill(key, ttl(key));
    }
    rig.assert_counts(6);
    assert_eq!(rig.row(1).expect("cold").1.loc.region, 0);
    assert_eq!(rig.row(5).expect("cold").1.loc.region, 1);

    rig.spill(7, ttl(7));

    for key in 1..=3 {
        assert!(rig.row(key).is_none(), "key {key}'s row is reclaimed");
        assert_eq!(rig.slab_bytes(key), 0, "key {key}'s entry is reclaimed");
    }
    for key in [5, 7] {
        assert!(rig.row(key).is_some());
    }
    for key in [4, 6] {
        assert!(is_spilled(&rig.engine, &key_bytes(key)));
    }
    assert_eq!(rig.row(7).expect("cold").0.row, 0, "the array restarts");
    let record = u64::from(rig.row(7).expect("cold").1.loc.len);
    assert!(
        poll_until(POLL_TIMEOUT, || rig.tier.bytes_used() == 4 * record),
        "the reclaimed region's bytes leave the tier"
    );
    rig.assert_counts(4);
}

#[test]
fn reclaim_skips_dead_rows() {
    let rig = Rig::new("cold-dead", true);
    let residency = Arc::new(ResidencySet::new());
    rig.engine.set_residency(Arc::clone(&residency));
    rig.spill(1, None);
    rig.spill(2, None);
    let (dead, hit) = rig.row(1).expect("cold");
    let bucket = stripe_index_from_hash(hit.hash);
    {
        let mut stripe = rig.engine.stripe_lock(bucket).write();
        assert!(rig.engine.drop_row(&mut stripe, bucket, dead, true));
        assert!(
            !rig.engine.drop_row(&mut stripe, bucket, dead, true),
            "a dead row is dropped once"
        );
    }
    rig.engine.note_spill_departures(1);
    assert!(
        residency
            .damaged_parts()
            .contains(PartId::from_hash(hit.hash))
    );
    rig.assert_counts(1);

    let (live, other) = rig.row(2).expect("cold");
    let cold = rig.engine.cold.get().expect("cold layout");
    assert_eq!(
        SpillSink::reclaim(&*rig.engine, live.region, other.loc.generation + 1, &[]),
        0,
        "rows of another generation stay"
    );
    assert_eq!(cold.rows(live.region), 2);

    let removed = SpillSink::reclaim(&*rig.engine, live.region, other.loc.generation, &[]);

    assert_eq!(removed, 1, "the dead row is not removed twice");
    assert_eq!(cold.rows(live.region), 0);
    assert!(
        !residency
            .damaged_parts()
            .contains(PartId::from_hash(other.hash)),
        "a reclaim marks nothing damaged"
    );
    rig.assert_counts(0);
}

/// Two keys of one bucket in different parts.
fn one_bucket_two_parts() -> (u32, u32) {
    let part_of = |k: u32| PartId::from_hash(hash_key_bytes(key_bytes(k).as_ref()));
    let first = part_of(0);
    let other = (1..10_000_000)
        .find(|&k| part_of(k).bucket() == first.bucket() && part_of(k) != first)
        .expect("a second part of the bucket");
    (0, other)
}

#[test]
fn release_parts_drops_the_cold_rows_of_released_parts_only() {
    let rig = Rig::new("cold-release", true);
    let (released, kept) = one_bucket_two_parts();
    rig.spill(released, None);
    rig.spill(kept, None);
    let released_part = PartId::from_hash(hash_key_bytes(key_bytes(released).as_ref()));

    assert_eq!(rig.engine.release_parts(&[released_part]), 1);

    assert!(rig.row(released).is_none());
    assert!(rig.row(kept).is_some());
    rig.assert_counts(1);

    assert_eq!(rig.engine.release_buckets(&[released_part.bucket()]), 1);
    rig.assert_counts(0);
    assert!(
        rig.engine
            .stripe_lock(usize::from(released_part.bucket()))
            .read()
            .cold
            .is_none(),
        "an emptied index is dropped"
    );
}

#[test]
fn held_parts_and_bucket_len_include_cold_rows() {
    let rig = Rig::new("cold-held", true);
    rig.spill(1, None);
    let part = PartId::from_hash(hash_key_bytes(key_bytes(1).as_ref()));

    assert_eq!(rig.engine.held_parts(), [part]);
    assert_eq!(rig.engine.bucket_len(part.bucket()), 1);
}

#[test]
fn holds_key_is_true_only_for_a_keyed_entry_at_the_pointer() {
    let rig = Rig::new("cold-holds-key", true);
    rig.spill(1, Some(now_ms() + 3_600_000));
    rig.spill(2, None);
    let kb = key_bytes(1);
    let hash = hash_key_bytes(kb.as_ref());
    let bucket = stripe_index_from_hash(hash);
    let (_, loc) = rig
        .engine
        .spilled_loc(kb.as_ref(), hash, now_ms())
        .spilled()
        .expect("a keyed entry");

    assert!(SpillSink::holds_key(&*rig.engine, bucket, hash, loc));
    let elsewhere = SpillLoc {
        offset: loc.offset + 1,
        ..loc
    };
    assert!(!SpillSink::holds_key(&*rig.engine, bucket, hash, elsewhere));
    let (_, cold) = rig.row(2).expect("a cold row");
    assert!(!SpillSink::holds_key(
        &*rig.engine,
        stripe_index_from_hash(cold.hash),
        cold.hash,
        cold.loc
    ));
}

/// The retention the sweep tests leave expiry tombstones under.
const RETENTION: TombstoneRetention = TombstoneRetention { ttl_ms: 3_600_000 };

/// The version and the expiry of `key`'s tombstone, if it has one.
fn tombstone_of(rig: &Rig, key: u32) -> Option<(Hlc, Option<u64>)> {
    let kb = key_bytes(key);
    rig.engine
        .stripe_lock(stripe_index_from_hash(hash_key_bytes(kb.as_ref())))
        .read()
        .tombstones
        .get(kb.as_ref())
        .map(|tombstone| (tombstone.ver, tombstone.expired_at_ms))
}

#[test]
fn sweep_drops_an_expired_or_idle_cold_row_without_a_read() {
    let tti = Duration::from_secs(3_600);
    let rig = Rig::with_tti("cold-sweep", false, Some(tti));
    let residency = Arc::new(ResidencySet::new());
    rig.engine.set_residency(Arc::clone(&residency));
    let start = now_ms();
    let deadline = start + 1_000;
    let sweep_at = start + 3_600_000;
    rig.spill(1, Some(deadline));
    rig.spill(2, None);
    rig.spill(3, None);
    let cold = rig.engine.cold.get().expect("cold layout");
    // Key 1 is read just before the sweep and only its deadline has passed,
    // key 2 is idle and key 3 is neither.
    for (key, stamp) in [(1, sweep_at - 1), (2, start), (3, sweep_at - 1)] {
        cold.touch(rig.row(key).expect("cold").0, touch_stamp(stamp));
    }
    let _ = rig.engine.debug_take_read_threads();

    rig.engine.sweep(sweep_at, Some(RETENTION));

    assert!(rig.engine.debug_take_read_threads().is_empty(), "no read");
    for key in [1, 2] {
        assert!(rig.row(key).is_none(), "key {key}");
        assert_eq!(tombstone_of(&rig, key), None, "key {key}");
    }
    assert!(rig.row(3).is_some());
    assert_eq!(rig.engine.tombstone_count(), 0);
    assert!(residency.damaged_parts().is_empty());
    rig.assert_counts(1);
}

#[test]
fn an_expired_and_idle_keyed_entry_still_leaves_a_tombstone() {
    let tti = Duration::from_secs(3_600);
    let rig = Rig::with_tti("cold-sweep-keyed", true, Some(tti));
    let start = now_ms();
    let deadline = start + 1_000;
    rig.spill(1, Some(deadline));
    let kb = key_bytes(1);
    let hash = hash_key_bytes(kb.as_ref());
    rig.engine
        .stripe_lock(stripe_index_from_hash(hash))
        .read()
        .live
        .find(hash, |l| record_key(&l.record) == kb.as_ref())
        .expect("a keyed entry")
        .last_access_ms
        .store(touch_stamp(start), Ordering::Relaxed);

    rig.engine.sweep(start + 3_600_000, Some(RETENTION));

    assert_eq!(rig.slab_bytes(1), 0);
    assert_eq!(tombstone_of(&rig, 1), Some((hlc(2, 1), Some(deadline))));
    assert_eq!(rig.engine.live_entry_count(), 0);
    assert_eq!(rig.engine.debug_spill_entries_count(), 0);
    assert_eq!(rig.engine.digests(), rig.engine.recompute_digests_paired());
}

/// The sweep builds the tombstone of a keyed entry from the key and version in
/// RAM, so a damaged record and the rotation of its region leave the delete in
/// place.
#[test]
fn an_expired_spilled_entry_leaves_a_tombstone_though_its_record_is_unreadable() {
    let rig = Rig::new("cold-sweep-unreadable", true);
    let deadline = now_ms() + 3_600_000;
    rig.spill(1, Some(deadline));
    damage(&rig.dir, "x".repeat(VALUE_LEN).as_bytes());

    rig.engine.sweep(deadline, Some(RETENTION));

    let tombstone = Some((hlc(2, 1), Some(deadline)));
    assert_eq!(tombstone_of(&rig, 1), tombstone);
    // Three records fill a region of two, so the seventh write rotates into
    // the first region again.
    for key in 2..=7 {
        rig.spill(key, None);
    }
    assert_eq!(rig.row(7).expect("cold").1.loc.region, 0, "rotated");
    assert_eq!(tombstone_of(&rig, 1), tombstone);

    let kb = key_bytes(1);
    let hash = hash_key_bytes(kb.as_ref());
    let value = "older".to_string();
    let outcomes = rig.engine.apply_many(
        Arrival::Peer,
        stripe_index_from_hash(hash),
        vec![(
            hash,
            1,
            kb,
            hlc(1, 1),
            Incoming::Put {
                encoded: Bytes::from(postcard::to_stdvec(&value).expect("encodes")),
                value,
                expires_at_ms: None,
            },
        )],
        &LwwResolver,
        60_000,
        600_000,
        deadline,
    );

    assert!(matches!(outcomes.as_slice(), [ApplyOutcome::Rejected]));
    assert!(rig.row(1).is_none());
    assert_eq!(tombstone_of(&rig, 1), tombstone);
    assert_eq!(rig.engine.digests(), rig.engine.recompute_digests_paired());
}

#[test]
fn install_new_files_a_row_or_a_keyed_entry_and_refuses_what_is_already_there() {
    let rig = Rig::new("cold-install-new", true);
    let deadline = now_ms() + 3_600_000;
    let at = |offset: u32| SpillLoc {
        region: 0,
        offset,
        len: 64,
        generation: 0,
    };
    let install = |key: u32, ver: Hlc, expires_at_ms: Option<u64>, offset: u32| {
        let kb = key_bytes(key);
        let hash = hash_key_bytes(kb.as_ref());
        SpillSink::install_new(
            &*rig.engine,
            stripe_index_from_hash(hash),
            &kb,
            hash,
            ver,
            expires_at_ms,
            at(offset),
            0,
            now_ms(),
        )
    };

    assert!(install(1, hlc(2, 1), None, 0));
    assert!(install(2, hlc(3, 1), Some(deadline), 64));
    let (_, hit) = rig.row(1).expect("a row");
    assert_eq!(hit.loc, at(0));
    assert_eq!(
        hit.fingerprint,
        entry_fingerprint(key_bytes(1).as_ref(), hlc(2, 1))
    );
    assert!(rig.row(2).is_none(), "an expiring entry keeps its key");
    assert!(is_spilled(&rig.engine, &key_bytes(2)));
    assert!(SpillSink::holds_key(
        &*rig.engine,
        stripe_index_from_hash(hash_key_bytes(key_bytes(2).as_ref())),
        hash_key_bytes(key_bytes(2).as_ref()),
        at(64),
    ));
    rig.assert_counts(2);

    assert!(!install(1, hlc(2, 1), None, 128), "a live row of the entry");
    assert!(!install(2, hlc(9, 1), None, 128), "a key in the slab");
    let bucket = stripe_index_from_hash(hash_key_bytes(key_bytes(3).as_ref()));
    tombstone(&rig.engine, 3, key_bytes(3), hlc(5, 1), 0);
    assert!(!install(3, hlc(4, 1), None, 128), "a tombstoned key");
    assert!(
        rig.engine
            .stripe_lock(bucket)
            .read()
            .tombstones
            .contains_key(key_bytes(3).as_ref())
    );
    assert!(rig.row(3).is_none());
    rig.assert_counts(2);
}

#[test]
fn snapshot_hits_lists_cold_rows_and_keyed_entries() {
    let rig = Rig::new("cold-snapshot-hits", true);
    let deadline = now_ms() + 3_600_000;
    rig.spill(1, None);
    rig.spill(2, Some(deadline));

    let mut hits = rig.engine.snapshot_hits(now_ms());

    hits.sort_unstable_by_key(|hit| (hit.loc.region, hit.loc.offset));
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0], rig.row(1).expect("a row").1);
    assert_eq!(
        hits[1].hash,
        hash_key_bytes(key_bytes(2).as_ref()),
        "the keyed entry"
    );
    assert_eq!(
        hits[1].fingerprint,
        entry_fingerprint(key_bytes(2).as_ref(), hlc(3, 1))
    );
    assert_eq!(hits[1].expires_at_ms, Some(deadline));
    assert_eq!(
        rig.engine.snapshot_hits(deadline + 1).len(),
        1,
        "an expired entry is left out"
    );
}
