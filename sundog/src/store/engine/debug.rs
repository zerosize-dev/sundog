//! Test-only accessors on `Engine`: snapshots, recounts and counters the unit tests read directly.

use std::hash::Hash;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use parking_lot::RwLock;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::hlc::Hlc;
#[cfg(feature = "spill")]
use crate::store::spill::SpillLoc;
#[cfg(doc)]
use crate::store::spill::SpillTier;
use crate::store::{BUCKET_COUNT, PART_COUNT, entry_fingerprint};

#[cfg(feature = "spill-fingerprint-default")]
use super::ColdPolicy;
#[cfg(feature = "spill")]
use super::cold::freezes;
#[cfg(feature = "spill")]
use super::expiry::{encode_expiry, touch_stamp};
#[cfg(feature = "spill")]
use super::keys::hasher_for;
use super::keys::{digest_slot, hash_key_bytes, part_index_from_hash, stripe_index_from_hash};
#[cfg(feature = "spill")]
use super::record::build_key_only_record;
use super::record::{entry_bytes, record_key, record_key_bytes, record_value_bytes};
use super::{Engine, Stripe, is_resident};
#[cfg(feature = "spill")]
use super::{EntryState, Live};

/// One live entry as [`Engine::debug_snapshot`] reports it: key bytes, encoded
/// value, version.
#[cfg(test)]
type DebugLive = (Bytes, Bytes, Hlc);

/// One tombstone as [`Engine::debug_snapshot`] reports it: key bytes and
/// version.
#[cfg(test)]
type DebugTombstone = (Bytes, Hlc);

/// The regions [`Engine::debug_insert_spilled`] gives the cold rows of an
/// engine with no tier, past any region a test's pointer or tier names.
#[cfg(all(test, feature = "spill-fingerprint-default"))]
const DEBUG_COLD_REGIONS: u32 = 1024;

#[cfg(test)]
impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Recomputes every part digest from scratch, `BUCKET_COUNT * PART_COUNT`
    /// values indexed by [`digest_slot`], to check against the incrementally
    /// maintained ones.
    pub(crate) fn recompute_digests(&self) -> Vec<u64> {
        let mut out = vec![0u64; BUCKET_COUNT * PART_COUNT];
        for (idx, stripe_lock) in self.stripes.iter().enumerate() {
            let stripe = stripe_lock.read();
            for live in stripe.live.iter() {
                let part = part_index_from_hash(hash_key_bytes(record_key(&live.record)));
                out[digest_slot(idx, part)] ^=
                    entry_fingerprint(record_key(&live.record), live.ver());
            }
            for (key_bytes, t) in &stripe.tombstones {
                let part = part_index_from_hash(hash_key_bytes(key_bytes));
                out[digest_slot(idx, part)] ^= entry_fingerprint(key_bytes, t.ver);
            }
            #[cfg(feature = "spill")]
            if let (Some(cold), Some(index)) = (self.cold.get(), stripe.cold.as_ref()) {
                for &r in index.iter() {
                    let hit = cold.hit(r);
                    out[digest_slot(idx, part_index_from_hash(hit.hash))] ^= hit.fingerprint;
                }
            }
        }
        out
    }

    /// Every stripe's raw contents, for building a canonical state to compare
    /// across replicas. Every test that calls this configures no spill tier,
    /// so nothing is ever spilled; it panics if that ever changes, rather
    /// than silently reporting a partial snapshot.
    pub(crate) fn debug_snapshot(&self) -> (Vec<DebugLive>, Vec<DebugTombstone>) {
        let mut live_out = Vec::new();
        let mut tomb_out = Vec::new();
        for stripe_lock in &self.stripes {
            let stripe = stripe_lock.read();
            assert_eq!(
                stripe.cold_len(),
                0,
                "debug_snapshot: no key or value for a cold row; this helper is for tests that \
                 never configure a spill tier"
            );
            for live in stripe.live.iter() {
                assert!(
                    is_resident(live),
                    "debug_snapshot: no resident bytes for a spilled entry; this helper is \
                     for tests that never configure a spill tier"
                );
                live_out.push((
                    record_key_bytes(&live.record),
                    record_value_bytes(&live.record),
                    live.ver(),
                ));
            }
            for (key_bytes, t) in &stripe.tombstones {
                tomb_out.push((key_bytes.clone(), t.ver));
            }
        }
        (live_out, tomb_out)
    }

    /// Total live entries and current total weight, for capacity eviction
    /// tests.
    pub(crate) fn debug_totals(&self) -> (u64, u64) {
        (
            self.live_entry_count(),
            self.total_weight.load(Ordering::Relaxed),
        )
    }

    /// Forces the tombstone at `key_bytes` past `ttl_deadline_ms`, past
    /// `max_deadline_ms` too when `past_max`.
    pub(crate) fn debug_force_tombstone_ttl_past(&self, key_bytes: &[u8], past_max: bool) {
        let hash = hash_key_bytes(key_bytes);
        let bucket = stripe_index_from_hash(hash);
        let mut stripe = self.stripes[bucket].write();
        if let Some(t) = stripe.tombstones.get_mut(key_bytes) {
            t.ttl_deadline_ms = 0;
            if past_max {
                t.max_deadline_ms = 0;
            }
        }
    }

    /// Direct access to one stripe's lock, for tests proving stripe
    /// independence at the lock level: a raw [`parking_lot::RwLock`] blocks
    /// the OS thread that waits on it.
    pub(crate) fn stripe_lock(&self, bucket: usize) -> &RwLock<Stripe<K, V>> {
        &self.stripes[bucket]
    }

    /// [`Engine::live_entry_count`] by a full pass over every stripe.
    pub(crate) fn recompute_live_entry_count(&self) -> u64 {
        self.stripes
            .iter()
            .map(|s| {
                let stripe = s.read();
                u64::try_from(stripe.live.len() + stripe.cold_len()).unwrap_or(u64::MAX)
            })
            .fold(0u64, u64::saturating_add)
    }

    pub(crate) fn debug_eviction_lock_acquisitions(&self) -> u64 {
        self.eviction_lock_acquisitions.load(Ordering::Relaxed)
    }

    /// Test-only: how many stripe read locks [`Engine::compact`] has taken
    /// in total, across every call on this engine.
    pub(crate) fn debug_compact_lock_acquisitions(&self) -> u64 {
        self.compact_lock_acquisitions.load(Ordering::Relaxed)
    }

    /// Test-only: [`Engine::compact`]'s current cursor position, the index
    /// of the next stripe a future call resumes from.
    pub(crate) fn debug_compact_cursor(&self) -> u64 {
        self.compact_cursor.load(Ordering::Relaxed)
    }

    /// Test-only: pins [`Engine::compact`]'s cursor to `stripe`, so a test
    /// can start a pass from a known stripe instead of wherever the
    /// previous pass left it.
    pub(crate) fn debug_set_compact_cursor(&self, stripe: u64) {
        self.compact_cursor.store(stripe, Ordering::Relaxed);
    }

    /// Test-only: inserts a live entry already pointing at `loc`, with the
    /// same digest/`live_count`/`sundog_spill_entries` bookkeeping a genuine
    /// spill install would have left behind, bypassing the normal
    /// Resident-only write path. In the fingerprint layout an entry
    /// [`freezes`] gives up its key for is filed as a cold row. Lets mutation tests exercise a spilled key
    /// with no real disk I/O and no dependency on a real [`SpillTier`]'s
    /// flusher thread. Takes no decoded key: `Live` carries none, so the
    /// caller only ever needs `key_bytes`.
    #[cfg(feature = "spill")]
    pub(crate) fn debug_insert_spilled(
        &self,
        key_bytes: &Bytes,
        ver: Hlc,
        expires_at_ms: Option<u64>,
        loc: SpillLoc,
        now_ms: u64,
    ) {
        #[cfg(feature = "spill-fingerprint-default")]
        self.init_cold(
            DEBUG_COLD_REGIONS,
            ColdPolicy {
                keeps_ttl_keys: true,
                drops_on_peer_failure: false,
            },
        );
        self.debug_insert_spilled_classic(key_bytes, ver, expires_at_ms, loc, now_ms);
    }

    /// Test-only: [`Engine::debug_insert_spilled`] in the engine's own
    /// layout, so an engine with no cold store gets the key-only slab entry
    /// whatever the crate's features: for a test of that entry, its pointer
    /// or its reverse-index row.
    #[cfg(feature = "spill")]
    pub(crate) fn debug_insert_spilled_classic(
        &self,
        key_bytes: &Bytes,
        ver: Hlc,
        expires_at_ms: Option<u64>,
        loc: SpillLoc,
        now_ms: u64,
    ) {
        let hash = hash_key_bytes(key_bytes.as_ref());
        let bucket = stripe_index_from_hash(hash);
        let part = part_index_from_hash(hash);
        let cold_row = self
            .cold
            .get()
            .is_some_and(|cold| freezes(expires_at_ms, cold.policy().keeps_ttl_keys));
        if cold_row {
            if let Some(cold) = self.cold.get() {
                cold.file_record(loc, key_bytes.clone(), ver);
            }
            let mut stripe = self.stripes[bucket].write();
            self.file_row(
                &mut stripe,
                hash,
                entry_fingerprint(key_bytes.as_ref(), ver),
                loc,
                expires_at_ms,
                touch_stamp(now_ms),
                now_ms,
            );
        } else {
            let mut stripe = self.stripes[bucket].write();
            let (expiry, long_ttl_value) = encode_expiry(ver.wall_ms, expires_at_ms);
            if let Some(deadline) = long_ttl_value {
                stripe.long_ttl.insert(key_bytes.clone(), deadline);
            }
            stripe.live.insert_unique(
                hash,
                Live::new(
                    build_key_only_record(key_bytes.as_ref()),
                    ver,
                    expiry,
                    0,
                    now_ms,
                    EntryState::Spilled(loc),
                ),
                hasher_for,
            );
            if let Some(exp) = expires_at_ms {
                stripe.next_expiry_ms = stripe.next_expiry_ms.min(exp);
            }
        }
        self.digest[digest_slot(bucket, part)].fetch_xor(
            entry_fingerprint(key_bytes.as_ref(), ver),
            Ordering::Relaxed,
        );
        self.live_count.fetch_add(1, Ordering::Relaxed);
        self.note_spill_arrival();
    }

    /// Test-only: files a cold row for `key_bytes` at `ver`, pointing at
    /// `loc`, under `hash`, which need not be the key's own, with the
    /// bookkeeping of an install. Two keys filed under one hash collide as
    /// two keys of one hash do.
    #[cfg(feature = "spill")]
    pub(crate) fn debug_insert_cold(&self, hash: u64, key_bytes: &[u8], ver: Hlc, loc: SpillLoc) {
        let bucket = stripe_index_from_hash(hash);
        let fingerprint = entry_fingerprint(key_bytes, ver);
        self.file_row(
            &mut self.stripes[bucket].write(),
            hash,
            fingerprint,
            loc,
            None,
            0,
            crate::store::now_ms(),
        );
        self.digest[digest_slot(bucket, part_index_from_hash(hash))]
            .fetch_xor(fingerprint, Ordering::Relaxed);
        self.live_count.fetch_add(1, Ordering::Relaxed);
        self.note_spill_arrival();
    }

    /// Test-only: the threads this engine has read cold records on since the
    /// last call.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn debug_take_read_threads(&self) -> Vec<std::thread::ThreadId> {
        self.cold
            .get()
            .map_or_else(Vec::new, super::cold::ColdStore::take_read_threads)
    }

    /// Test-only: records the calling thread among
    /// [`Engine::debug_take_read_threads`], for a read that goes to the tier
    /// without the engine.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn debug_note_read_thread(&self) {
        if let Some(cold) = self.cold.get() {
            cold.note_read_thread();
        }
    }

    /// Test-only: runs `hook` before each record read for a mutation or a
    /// sync probe.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn set_read_hook(&self, hook: impl FnMut() + Send + 'static) {
        self.cold
            .get()
            .expect("a read hook needs the fingerprint layout")
            .set_read_hook(Box::new(hook));
    }

    /// Test-only: how many slab entries stand for a record on disk.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn debug_spilled_slab_entries(&self) -> usize {
        self.stripes
            .iter()
            .map(|stripe| {
                stripe
                    .read()
                    .live
                    .iter()
                    .filter(|entry| matches!(entry.state, super::EntryState::Spilled(_)))
                    .count()
            })
            .sum()
    }

    /// Test-only: the cold rows filed under `hash`.
    #[cfg(feature = "spill")]
    pub(crate) fn debug_cold_rows(&self, hash: u64) -> Vec<super::ColdHit> {
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        let Some(cold) = self.cold.get() else {
            return Vec::new();
        };
        self.cold_refs(&stripe, hash)
            .into_iter()
            .map(|r| cold.hit(r))
            .collect()
    }

    /// Test-only: runs `hook` between each off-lock read of a cold row and
    /// its recheck, and, passed `true`, inside the lock of a locked read.
    #[cfg(feature = "spill")]
    pub(crate) fn set_probe_hook(&self, hook: impl FnMut(bool) + Send + 'static) {
        self.cold
            .get()
            .expect("a probe hook needs the fingerprint layout")
            .set_probe_hook(Box::new(hook));
    }

    /// The access stamp of each cold row filed under `hash`.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn debug_cold_last_access(&self, hash: u64) -> Vec<u32> {
        let Some(cold) = self.cold.get() else {
            return Vec::new();
        };
        let stripe = self.stripes[super::keys::stripe_index_from_hash(hash)].read();
        self.cold_refs(&stripe, hash)
            .into_iter()
            .map(|r| cold.last_access(r))
            .collect()
    }

    /// The fingerprint layout's settings, `None` in the classic layout.
    #[cfg(feature = "spill")]
    pub(crate) fn debug_cold_policy(&self) -> Option<super::ColdPolicy> {
        self.cold.get().map(super::cold::ColdStore::policy)
    }

    /// How many regions the cold rows cover, `None` in the classic layout.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn debug_cold_regions(&self) -> Option<usize> {
        self.cold.get().map(super::cold::ColdStore::region_count)
    }

    /// This engine's current `sundog_spill_entries{cache}` value, mirrored
    /// through [`Engine::note_spill_arrival`]/[`Engine::note_spill_departures`]
    /// regardless of whether a real gauge, and thus a real metrics
    /// recorder, is attached. See `spill_entries_test_count`'s own doc for
    /// why tests need this instead of reading the gauge itself.
    #[cfg(feature = "spill")]
    pub(crate) fn debug_spill_entries_count(&self) -> i64 {
        self.spill_entries_test_count.load(Ordering::Relaxed)
    }

    /// [`Engine::pending_spill_weight_or_zero`], for tests: this engine's
    /// current `pending_spill_weight`, only ever nonzero once a spill
    /// hand-off has zeroed a victim's weight and before its flusher
    /// install or abandon resolves it.
    #[cfg(all(feature = "spill", test))]
    pub(crate) fn debug_pending_spill_weight(&self) -> u64 {
        self.pending_spill_weight_or_zero()
    }

    /// [`Engine::resident_bytes`] recomputed from scratch by walking every
    /// stripe: the reference the maintained counter must equal.
    #[cfg(test)]
    pub(crate) fn recount_resident_bytes(&self) -> u64 {
        self.stripes
            .iter()
            .map(|stripe| {
                let stripe = stripe.read();
                let slab = stripe.live.iter().map(entry_bytes).sum::<u64>();
                #[cfg(feature = "spill")]
                let slab = slab
                    + self
                        .cold
                        .get()
                        .zip(stripe.cold.as_deref())
                        .map_or(0, |(cold, index)| {
                            index.iter().map(|&r| cold.charge(r)).sum::<u64>()
                        });
                slab
            })
            .sum()
    }
}
