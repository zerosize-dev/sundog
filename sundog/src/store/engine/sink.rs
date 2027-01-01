//! The engine side of the spill tier's flusher callbacks: installing a flushed record, abandoning a pending one and reclaiming a rotated-out region; and dropping a spilled entry a read found unreadable.

use std::hash::Hash;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::hlc::Hlc;
#[cfg(feature = "spill")]
use crate::store::PartId;
use crate::store::entry_fingerprint;
#[cfg(doc)]
use crate::store::spill::SpillTier;
use crate::store::spill::{ReclaimRef, SpillLoc, SpillSink, Unreadable, spilled_is_current};

use super::cold::freezes;
use super::expiry::{decode_expiry, encode_expiry, touch_stamp};
use super::keys::{digest_slot, hasher_for, part_index_from_hash, stripe_index_from_hash};
use super::record::{build_key_only_record, record_key, set_record};
use super::{Engine, EntryState, Live, SlabEntry, Stripe};

/// The engine-side callback surface [`SpillTier`]'s flusher drives, so
/// installing a flushed record and reclaiming a rotated-out region both flip
/// existing `live` entries in place rather than routing back through
/// `apply_locked`'s fan-out/event machinery: neither changes a key's
/// version, value, or expiry, so nothing about it differs from the
/// cluster's point of view.
#[cfg(feature = "spill")]
impl<K, V> SpillSink for Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Resolves the job either way: `weight` leaves `pending_spill_weight`
    /// whether the flip happens or the key moved on, so a write, tombstone,
    /// or expiry that displaced a pending key never strands its share. In the
    /// fingerprint layout the flip moves the entry to a cold row unless
    /// [`freezes`] keeps its key.
    fn install(
        &self,
        stripe_idx: usize,
        key_bytes: &Bytes,
        hash: u64,
        ver: Hlc,
        loc: SpillLoc,
        weight: u32,
    ) -> bool {
        let flipped = {
            let mut guard = self.stripes[stripe_idx].write();
            // One explicit reborrow, so the entry and the long-TTL map are
            // disjoint field projections.
            let stripe: &mut Stripe<K, V> = &mut guard;
            let stored_tombstone_ver = stripe.tombstones.get(key_bytes.as_ref()).map(|t| t.ver);
            match stripe
                .live
                .find_mut(hash, |l| record_key(&l.record) == key_bytes.as_ref())
            {
                Some(live)
                    if spilled_is_current(stored_tombstone_ver, Some(live.ver()), ver)
                        && live.weight == 0
                        && matches!(live.state, EntryState::Resident) =>
                {
                    self.flip_to_spilled(stripe, hash, key_bytes, loc, crate::store::now_ms());
                    true
                }
                _ => false,
            }
        };
        self.pending_spill_weight
            .fetch_sub(u64::from(weight), Ordering::Relaxed);
        if flipped {
            self.note_spill_arrival();
        }
        flipped
    }

    /// Whether `key_bytes` decode as `K` and re-encode to the same bytes.
    fn key_round_trips(&self, key_bytes: &[u8]) -> bool {
        postcard::from_bytes::<K>(key_bytes)
            .ok()
            .and_then(|key| postcard::to_allocvec(&key).ok())
            .is_some_and(|encoded| encoded == key_bytes)
    }

    /// Originates a fresh entry straight from an on-disk [`SpillLoc`], with
    /// no value bytes ever read into RAM: the warm tier-reopen replay
    /// primitive, distinct from `install`, which only flips an
    /// already-present entry. `record` holds only the key half
    /// ([`build_key_only_record`]); the entry starts at weight `0` like a
    /// freshly installed one (a later [`Engine::promote_locked`] recomputes
    /// the real weight). `weight` mirrors `install`'s parameter for
    /// signature symmetry and is never folded into `total_weight`.
    ///
    /// `now_ms` is the entry's last-access stamp, so its idle clock starts at
    /// the reopen rather than at its write. A key that does not decode as `K`
    /// and re-encode to the same bytes is refused (`false`): it was written
    /// under another key type or encoding.
    ///
    /// Never overwrites a key already present, live or tombstoned: `false`
    /// and a no-op either way, so this can never resurrect a deleted key or
    /// clobber a fresher write. Folds the fresh entry's fingerprint into
    /// the bucket's digest like every other insert path. In the fingerprint
    /// layout the entry is a cold row unless [`freezes`] keeps its key, and a
    /// live row of the same hash and fingerprint refuses it too.
    #[allow(clippy::too_many_arguments)]
    fn install_new(
        &self,
        stripe_idx: usize,
        key_bytes: &Bytes,
        hash: u64,
        ver: Hlc,
        expires_at_ms: Option<u64>,
        loc: SpillLoc,
        _weight: u32,
        now_ms: u64,
    ) -> bool {
        if !self.key_round_trips(key_bytes) {
            return false;
        }
        let part = part_index_from_hash(hash);
        let fingerprint = entry_fingerprint(key_bytes.as_ref(), ver);
        let inserted = {
            let mut stripe = self.stripes[stripe_idx].write();
            if stripe.tombstones.contains_key(key_bytes.as_ref())
                || stripe
                    .live
                    .find(hash, |l| record_key(&l.record) == key_bytes.as_ref())
                    .is_some()
                || self.cold.get().is_some_and(|cold| {
                    self.cold_refs(&stripe, hash)
                        .into_iter()
                        .any(|r| cold.hit(r).fingerprint == fingerprint)
                })
            {
                false
            } else if self
                .cold
                .get()
                .is_some_and(|cold| freezes(expires_at_ms, cold.policy().keeps_ttl_keys))
            {
                self.file_row(
                    &mut stripe,
                    hash,
                    fingerprint,
                    loc,
                    expires_at_ms,
                    touch_stamp(now_ms),
                    now_ms,
                );
                self.digest[digest_slot(stripe_idx, part)]
                    .fetch_xor(fingerprint, Ordering::Relaxed);
                true
            } else {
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
                // Under the guard, so a release of the part cannot zero the
                // digest between the insert and this XOR.
                self.digest[digest_slot(stripe_idx, part)]
                    .fetch_xor(fingerprint, Ordering::Relaxed);
                true
            }
        };
        if inserted {
            self.live_count.fetch_add(1, Ordering::Relaxed);
            self.note_spill_arrival();
        }
        inserted
    }

    fn holds_key(&self, stripe_idx: usize, hash: u64, loc: SpillLoc) -> bool {
        self.stripes[stripe_idx]
            .read()
            .live
            .find(
                hash,
                |l| matches!(&l.state, EntryState::Spilled(at) if *at == loc),
            )
            .is_some()
    }

    fn batch_resolved(&self) {
        self.retry_capacity(crate::store::now_ms());
    }

    /// Resolves a job the tier could not write: `weight` leaves
    /// `pending_spill_weight` unconditionally, and goes back onto the entry
    /// and `total_weight` only while the entry is still the pending one.
    fn abandon(&self, stripe_idx: usize, key_bytes: &Bytes, hash: u64, ver: Hlc, weight: u32) {
        {
            let mut stripe = self.stripes[stripe_idx].write();
            if let Some(live) = stripe
                .live
                .find_mut(hash, |l| record_key(&l.record) == key_bytes.as_ref())
                && live.ver() == ver
                && live.weight == 0
                && matches!(live.state, EntryState::Resident)
            {
                live.weight = weight;
                // Under the stripe lock, so a claim on this entry finds its
                // weight already in the total.
                self.total_weight
                    .fetch_add(u64::from(weight), Ordering::Relaxed);
            }
        }
        self.pending_spill_weight
            .fetch_sub(u64::from(weight), Ordering::Relaxed);
    }

    fn reclaim(&self, region: u32, generation: u32, rows: &[ReclaimRef]) -> usize {
        let mut removed = if self.is_cold_layout() {
            self.reclaim_cold(region, generation)
        } else {
            0
        };
        for row in rows {
            // Location identifies the entry: one record occupies one offset
            // of one region generation, so no key compare is needed, and an
            // entry since overwritten, promoted or spilled again elsewhere no
            // longer matches.
            let removed_this = self.remove_spilled_where(
                usize::from(row.stripe),
                row.hash,
                |l| {
                    matches!(
                        &l.state,
                        EntryState::Spilled(loc) if loc.region == region
                            && loc.generation == generation
                            && loc.offset == row.offset
                    )
                },
                || {},
            );
            if removed_this {
                removed += 1;
            }
        }
        self.note_spill_departures(removed);
        removed
    }
}

#[cfg(feature = "spill")]
impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Turns the resident entry of `key_bytes`, hashed `hash`, whose value is
    /// on disk at `loc`, into its spilled form in `stripe`: a cold row where
    /// [`freezes`] gives up its key, the key-only slab entry otherwise.
    /// Weights, counts, digests and the spill gauge are the caller's.
    pub(super) fn flip_to_spilled(
        &self,
        stripe: &mut Stripe<K, V>,
        hash: u64,
        key_bytes: &[u8],
        loc: SpillLoc,
        now_ms: u64,
    ) {
        let Some(live) = stripe
            .live
            .find_mut(hash, |l| record_key(&l.record) == key_bytes)
        else {
            return;
        };
        let cold_row = self.cold.get().is_some_and(|cold| {
            let expires_at_ms =
                decode_expiry(live.wall_ms, live.expiry, key_bytes, &stripe.long_ttl);
            freezes(expires_at_ms, cold.policy().keeps_ttl_keys)
        });
        if cold_row {
            self.freeze(stripe, hash, key_bytes, loc, now_ms);
        } else {
            // A fresh copy of the key half, never a slice of the record
            // (which would keep its value bytes resident).
            let key_only = build_key_only_record(record_key(&live.record));
            set_record(live, key_only, self.resident_bytes.as_deref());
            live.state = EntryState::Spilled(loc);
        }
    }

    /// Drops `key_bytes`'s entry, found by `hash`, if it is still spilled at
    /// `loc`, the pointer a read found unreadable for the reason `why`. The
    /// entry leaves the digests, the live count and the spill gauge as a
    /// reclaimed one does, and no tombstone is written, so a peer that holds
    /// the key can supply it again. Where a residency set is attached, the
    /// key's part is marked damaged under the same stripe lock, so a read
    /// that finds the key gone finds the mark too. The drop is logged through
    /// the tier ([`SpillTier::log_unreadable_drop`]). An entry overwritten,
    /// promoted, removed or spilled again elsewhere since that read does not
    /// match and is kept. In the fingerprint layout the row of `hash` at
    /// `loc` is dropped too, whichever key it stands for, since a record that
    /// cannot be read names none. Returns whether it dropped the entry.
    pub(crate) fn drop_unreadable_spilled(
        &self,
        key_bytes: &[u8],
        hash: u64,
        loc: SpillLoc,
        why: Unreadable,
    ) -> bool {
        let dropped = self.remove_spilled_where(
            stripe_index_from_hash(hash),
            hash,
            |l| {
                matches!(&l.state, EntryState::Spilled(at) if *at == loc)
                    && record_key(&l.record) == key_bytes
            },
            || {
                if let Some(residency) = self.residency.get() {
                    residency.mark_damaged(PartId::from_hash(hash));
                }
            },
        ) || self.drop_cold_row_at(hash, loc);
        if dropped {
            self.note_spill_departures(1);
            if let Some(tier) = self.spill() {
                tier.log_unreadable_drop(key_bytes.len(), why);
            }
        }
        dropped
    }

    /// Removes the spilled entry in stripe `bucket` that `hash` and `is_it`
    /// pick out, under the stripe write lock, together with its long-TTL row,
    /// its digest fingerprint and its share of the live count. Writes no
    /// tombstone and leaves the spill gauge to the caller, which counts its
    /// departures once. `removed_under_lock` runs under that lock, and only
    /// when an entry is removed. Returns whether it removed one.
    fn remove_spilled_where(
        &self,
        bucket: usize,
        hash: u64,
        is_it: impl Fn(&Live<K, V>) -> bool,
        removed_under_lock: impl FnOnce(),
    ) -> bool {
        {
            let mut stripe = self.stripes[bucket].write();
            let SlabEntry::Occupied(occ) = stripe.live.entry(hash, is_it, hasher_for) else {
                return false;
            };
            let (removed_entry, _vacant) = occ.remove();
            let key_bytes = record_key(&removed_entry.record);
            stripe.long_ttl.remove(key_bytes);
            let part = part_index_from_hash(hash);
            self.digest[digest_slot(bucket, part)].fetch_xor(
                entry_fingerprint(key_bytes, removed_entry.ver()),
                Ordering::Relaxed,
            );
            removed_under_lock();
        }
        self.live_count.fetch_sub(1, Ordering::Relaxed);
        true
    }
}
