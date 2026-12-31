//! Reading the records behind cold rows: verifying a record against its row,
//! the probe a point read makes with the disk read off the stripe lock, and
//! the thaw that turns a verified row back into a slab entry.
//!
//! A lookup that reads disk off-lock is checked again after the read: it
//! retakes the stripe lock, redoes the whole lookup and accepts what it read
//! only if the candidate rows are the ones it read and no slab entry or
//! tombstone answers. After [`SPILL_READ_ROUNDS`] lost rounds the next one
//! reads while holding the stripe read lock, where a live row is neither
//! killed nor rotated away.

use std::hash::Hash;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::hlc::Hlc;
use crate::store::entry_fingerprint;
use crate::store::shard_spill::SPILL_READ_ROUNDS;
use crate::store::spill::{SpillLoc, SpillReadKeyed, SpillTier, Unreadable};

use super::cold::{ColdHit, ColdRef};
use super::expiry::{encode_expiry, idle_elapsed_ms, touch_stamp};
use super::keys::{hasher_for, stripe_index_from_hash};
use super::record::{build_key_only_record, record_key};
use super::{Engine, EntryState, Live, Stripe, remove_live};

/// What a read of the record a cold row points at found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ColdRead {
    /// The row's record. `encoded` holds the value bytes, `None` where the
    /// source of the record holds none.
    Record {
        key: Bytes,
        ver: Hlc,
        encoded: Option<Bytes>,
    },
    /// The record cannot be used: it does not frame a record, fails its
    /// checksum, lies past the end of its region file, is not the row's by
    /// [`verify_record`], or its value does not decode where the read checks
    /// that.
    Damaged(Unreadable),
    /// The read failed with an I/O error a later read can get past.
    Failed,
    /// The record's region was reclaimed since the row was copied.
    Rotated,
}

/// What one candidate row's record says about the key a read asks for.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Candidate {
    /// The record holds the key: its version and value bytes.
    Match(Hlc, Option<Bytes>),
    /// The record is the row's and holds another key with the same hash.
    Collision,
    /// The record cannot be used.
    Damaged(Unreadable),
    /// The read failed with an I/O error.
    Failed,
    /// The record's region was reclaimed since the row was copied.
    Rotated,
}

/// What [`Engine::cold_probe`] found for a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Probe<T> {
    /// A slab entry or tombstone answers.
    Hot(T),
    /// A verified cold row holds the key at `ver`. `lapsed` says the row is
    /// past its expiry or idle.
    Cold {
        hit: ColdHit,
        ver: Hlc,
        lapsed: bool,
    },
    /// Nothing here holds the key, or no record that would can be read.
    Absent,
}

/// What [`Engine::read_spilled_locked`] found for a key.
#[derive(Debug)]
pub(crate) enum LockedRead {
    /// The key is resident in RAM.
    Resident,
    /// No live entry and no candidate row.
    Absent,
    /// The records read under the stripe read lock, up to the first that
    /// holds the key.
    Read(Vec<(ColdHit, ColdRead)>),
}

/// A cold row's temporary slab entry, which [`Engine::settle`] resolves in
/// the write-lock hold that made it.
#[derive(Debug)]
#[must_use = "a thawed entry is settled in the lock hold that thawed it"]
pub(super) struct Thawed {
    r: ColdRef,
    loc: SpillLoc,
}

/// Whether the record holding `key` at `ver` is the one the row `hit` was
/// copied from was filed for. The row's fingerprint covers the key and the
/// version, which the record checksum does not. Pure; unit tested directly.
pub(super) fn verify_record(hit: &ColdHit, key: &[u8], ver: Hlc) -> bool {
    entry_fingerprint(key, ver) == hit.fingerprint
}

/// Reads and verifies the record of `hit`. With `decode`, a value that does
/// not decode as `V` is [`Unreadable::Undecodable`]. Blocking.
pub(crate) fn read_cold_blocking<V: DeserializeOwned>(
    tier: &SpillTier,
    hit: &ColdHit,
    decode: bool,
) -> ColdRead {
    match tier.read_record_with_key(hit.loc) {
        Ok(SpillReadKeyed::Found(key, record)) => {
            if !verify_record(hit, &key, record.ver) {
                ColdRead::Damaged(Unreadable::Damaged)
            } else if decode && postcard::from_bytes::<V>(&record.encoded).is_err() {
                ColdRead::Damaged(Unreadable::Undecodable)
            } else {
                ColdRead::Record {
                    key,
                    ver: record.ver,
                    encoded: Some(record.encoded),
                }
            }
        }
        Ok(SpillReadKeyed::Rotated) => ColdRead::Rotated,
        Ok(SpillReadKeyed::Corrupt) => ColdRead::Damaged(Unreadable::Damaged),
        Err(err) => {
            tracing::warn!(
                cache = %tier.cache_name(),
                error = %err,
                "sundog spill: positional read failed"
            );
            ColdRead::Failed
        }
    }
}

/// What `read`, a candidate row's record, says about `key_bytes`. Pure; unit
/// tested directly.
pub(crate) fn judge_candidate(read: ColdRead, key_bytes: &[u8]) -> Candidate {
    match read {
        ColdRead::Record { key, ver, encoded } if key == key_bytes => {
            Candidate::Match(ver, encoded)
        }
        ColdRead::Record { .. } => Candidate::Collision,
        ColdRead::Damaged(why) => Candidate::Damaged(why),
        ColdRead::Failed => Candidate::Failed,
        ColdRead::Rotated => Candidate::Rotated,
    }
}

/// What the reads of one round of candidate rows found.
#[derive(Default)]
struct RoundReads {
    /// The row holding the key, with its version.
    found: Option<(ColdHit, Hlc)>,
    /// The rows whose records cannot be used.
    damaged: Vec<(ColdHit, Unreadable)>,
    /// Whether a record rotated out before its read.
    rotated: bool,
}

/// Reads `hits` in turn, up to the first that holds `key_bytes`.
fn read_round<V: DeserializeOwned>(
    tier: &SpillTier,
    key_bytes: &[u8],
    hits: &[(ColdHit, bool)],
) -> RoundReads {
    let mut round = RoundReads::default();
    for &(hit, _) in hits {
        match judge_candidate(read_cold_blocking::<V>(tier, &hit, false), key_bytes) {
            Candidate::Match(ver, _) => {
                round.found = Some((hit, ver));
                break;
            }
            Candidate::Damaged(why) => round.damaged.push((hit, why)),
            Candidate::Rotated => round.rotated = true,
            Candidate::Collision | Candidate::Failed => {}
        }
    }
    round
}

impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Whether the row `r`, copied as `hit`, is past its expiry, or idle for
    /// `tti_ms`, at `now_ms`.
    fn row_lapsed(&self, r: ColdRef, hit: &ColdHit, now_ms: u64) -> bool {
        hit.expires_at_ms.is_some_and(|deadline| now_ms >= deadline)
            || self.tti_ms.is_some_and(|tti| {
                self.cold
                    .get()
                    .is_some_and(|cold| idle_elapsed_ms(now_ms, cold.last_access(r)) >= tti)
            })
    }

    /// The rows of `stripe` whose key hashes to `hash`, each with whether it
    /// is lapsed at `now_ms`, in region and offset order. Allocates nothing
    /// when there is none.
    fn cold_candidates(
        &self,
        stripe: &Stripe<K, V>,
        hash: u64,
        now_ms: u64,
    ) -> Vec<(ColdHit, bool)> {
        let Some(cold) = self.cold.get() else {
            return Vec::new();
        };
        let mut hits: Vec<(ColdHit, bool)> = self
            .cold_refs(stripe, hash)
            .into_iter()
            .map(|r| {
                let hit = cold.hit(r);
                (hit, self.row_lapsed(r, &hit, now_ms))
            })
            .collect();
        hits.sort_unstable_by_key(|(hit, _)| (hit.loc.region, hit.loc.offset));
        hits
    }

    /// The candidates a value read of `hash` reads in `stripe`: the rows of
    /// that hash that are not lapsed at `now_ms`.
    pub(super) fn live_cold_hits(
        &self,
        stripe: &Stripe<K, V>,
        hash: u64,
        now_ms: u64,
    ) -> Vec<ColdHit> {
        self.cold_candidates(stripe, hash, now_ms)
            .into_iter()
            .filter_map(|(hit, lapsed)| (!lapsed).then_some(hit))
            .collect()
    }

    /// The rows a lookup of `key_bytes` in `stripe` has to read, or the
    /// answer that needs no disk: `hot`'s, from the slab entry or tombstone,
    /// and [`Probe::Absent`] with no row to read. With `lapsed_rows`, a row
    /// past its expiry or idle at `now_ms` is one to read.
    fn look_up<T>(
        &self,
        stripe: &Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
        lapsed_rows: bool,
        hot: impl Fn(&Stripe<K, V>) -> Option<T>,
    ) -> Result<Vec<(ColdHit, bool)>, Probe<T>> {
        if let Some(answer) = hot(stripe) {
            return Err(Probe::Hot(answer));
        }
        let mut hits = self.cold_candidates(stripe, hash, now_ms);
        hits.retain(|&(_, lapsed)| lapsed_rows || !lapsed);
        if hits.is_empty() || stripe.tombstones.contains_key(key_bytes) {
            return Err(Probe::Absent);
        }
        Ok(hits)
    }

    /// [`Engine::cold_probe`] under one hold of the stripe read lock and with
    /// no disk read: `None` when only a record can answer.
    pub(super) fn probe_ram<T>(
        &self,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
        lapsed_rows: bool,
        hot: impl Fn(&Stripe<K, V>) -> Option<T>,
    ) -> Option<Probe<T>> {
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        self.look_up(&stripe, key_bytes, hash, now_ms, lapsed_rows, hot)
            .err()
    }

    /// The row of `stripe` that stands for `key_bytes` at `ver`, found by the
    /// hash and the fingerprint of the two.
    pub(super) fn cold_row_at(
        &self,
        stripe: &Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        ver: Hlc,
    ) -> Option<(ColdRef, ColdHit)> {
        let cold = self.cold.get()?;
        let fingerprint = entry_fingerprint(key_bytes, ver);
        self.cold_refs(stripe, hash)
            .into_iter()
            .map(|r| (r, cold.hit(r)))
            .find(|(_, hit)| hit.fingerprint == fingerprint)
    }

    /// Whether `stripe` holds a row for `key_bytes` at `ver` that is not
    /// lapsed at `now_ms`.
    pub(super) fn has_live_cold_row(
        &self,
        stripe: &Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        ver: Hlc,
        now_ms: u64,
    ) -> bool {
        self.cold_row_at(stripe, key_bytes, hash, ver)
            .is_some_and(|(r, hit)| !self.row_lapsed(r, &hit, now_ms))
    }

    /// Restarts the idle clock of the row pointing at `loc`, under the
    /// condition [`Engine::touch`] stamps a slab entry. A caller has verified
    /// the key behind the row, so another key with its hash keeps nothing
    /// warm.
    pub(crate) fn touch_row(&self, loc: SpillLoc, hash: u64, now_ms: u64) {
        if !self.tracks_last_access() {
            return;
        }
        let Some(cold) = self.cold.get() else {
            return;
        };
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        for r in self.cold_refs(&stripe, hash) {
            if cold.hit(r).loc == loc {
                cold.touch(r, touch_stamp(now_ms));
            }
        }
    }

    /// Drops the row of hash `hash` pointing at `loc`, whose record cannot be
    /// used, marking its part damaged ([`Engine::drop_row`]). The spill gauge
    /// is the caller's. Returns whether there was such a row.
    pub(super) fn drop_cold_row_at(&self, hash: u64, loc: SpillLoc) -> bool {
        let Some(cold) = self.cold.get() else {
            return false;
        };
        let bucket = stripe_index_from_hash(hash);
        let mut stripe = self.stripes[bucket].write();
        let found = self
            .cold_refs(&stripe, hash)
            .into_iter()
            .find(|&r| cold.hit(r).loc == loc);
        found.is_some_and(|r| self.drop_row(&mut stripe, bucket, r, true))
    }

    /// Turns the row standing for `key_bytes` at `ver` into a temporary
    /// spilled slab entry, with no disk read, for a caller that has verified
    /// the key and version. The row stays filed until [`Engine::settle`].
    /// `None` with no such row, or with a slab entry for the key.
    pub(super) fn thaw_verified(
        &self,
        stripe: &mut Stripe<K, V>,
        hash: u64,
        key_bytes: &[u8],
        ver: Hlc,
    ) -> Option<Thawed> {
        if stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)
            .is_some()
        {
            return None;
        }
        let (r, hit) = self.cold_row_at(stripe, key_bytes, hash, ver)?;
        let last_access = self.cold.get()?.last_access(r);
        let (expiry, long_ttl_value) = encode_expiry(ver.wall_ms, hit.expires_at_ms);
        if let Some(deadline) = long_ttl_value {
            stripe
                .long_ttl
                .insert(Bytes::copy_from_slice(key_bytes), deadline);
        }
        stripe.live.insert_unique(
            hash,
            Live::new(
                build_key_only_record(key_bytes),
                ver,
                expiry,
                0,
                u64::from(last_access),
                EntryState::Spilled(hit.loc),
            ),
            hasher_for,
        );
        Some(Thawed { r, loc: hit.loc })
    }

    /// Resolves a thawed entry in the lock hold that thawed it: an entry
    /// still spilled at the row's place leaves the slab and the row stays;
    /// anything else kills the row. Digests, counts and the spill gauge are
    /// the caller's.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "settling consumes the thaw, so one is settled once"
    )]
    pub(super) fn settle(
        &self,
        stripe: &mut Stripe<K, V>,
        hash: u64,
        key_bytes: &[u8],
        thawed: Thawed,
    ) {
        let unchanged = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)
            .is_some_and(|live| matches!(live.state, EntryState::Spilled(at) if at == thawed.loc));
        if unchanged {
            let _ = remove_live(stripe, hash, key_bytes);
        } else {
            let _ = self.kill_row(stripe, thawed.r);
        }
    }

    /// Looks `key_bytes`, hashed `hash`, up in its slab entry, tombstone and
    /// cold rows, reading the disk on the calling thread when only a row can
    /// answer. `hot` answers from the stripe's slab entry or tombstone, and
    /// runs under one lock hold with the search of the rows, so a key moving
    /// between the two is never missed. With `lapsed_rows`, a row past its
    /// expiry or idle is read and reported too. A record that cannot be used
    /// drops its row; one that cannot be read leaves it and answers
    /// [`Probe::Absent`].
    pub(super) fn cold_probe<T>(
        &self,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
        lapsed_rows: bool,
        hot: impl Fn(&Stripe<K, V>) -> Option<T>,
    ) -> Probe<T> {
        let held = &self.stripes[stripe_index_from_hash(hash)];
        let look = |stripe: &Stripe<K, V>| {
            self.look_up(stripe, key_bytes, hash, now_ms, lapsed_rows, &hot)
        };
        for _ in 0..SPILL_READ_ROUNDS {
            let hits = match look(&held.read()) {
                Ok(hits) => hits,
                Err(answer) => return answer,
            };
            let Some(tier) = self.spill() else {
                return Probe::Absent;
            };
            let round = read_round::<V>(tier, key_bytes, &hits);
            self.run_probe_hook(false);
            let again = look(&held.read());
            self.drop_damaged_rows(key_bytes, hash, &round.damaged);
            match again {
                Ok(again) if again == hits && !round.rotated => {
                    return cold_answer(&hits, round.found);
                }
                Ok(_) => {}
                // A look with nothing to read is a whole lookup of its own,
                // so its answer stands.
                Err(answer) => return answer,
            }
        }
        let Some(tier) = self.spill() else {
            return Probe::Absent;
        };
        let stripe = held.read();
        let hits = match look(&stripe) {
            Ok(hits) => hits,
            Err(answer) => return answer,
        };
        let round = read_round::<V>(tier, key_bytes, &hits);
        self.run_probe_hook(true);
        drop(stripe);
        self.drop_damaged_rows(key_bytes, hash, &round.damaged);
        cold_answer(&hits, round.found)
    }

    /// Drops each row of `damaged`, found while looking `key_bytes` up. No
    /// stripe lock is held.
    fn drop_damaged_rows(&self, key_bytes: &[u8], hash: u64, damaged: &[(ColdHit, Unreadable)]) {
        for &(hit, why) in damaged {
            self.drop_unreadable_spilled(key_bytes, hash, hit.loc, why);
        }
    }

    /// Reads the records `key_bytes` can be behind while holding its stripe's
    /// read lock, where neither a row nor a keyed spilled entry can be
    /// reclaimed: the round that ends a read which keeps losing to writes and
    /// rotation. Blocking.
    pub(crate) fn read_spilled_locked(
        &self,
        tier: &SpillTier,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> LockedRead {
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        let hits = if let Some(live) = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)
        {
            if self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms) {
                return LockedRead::Absent;
            }
            let EntryState::Spilled(loc) = live.state else {
                return LockedRead::Resident;
            };
            vec![ColdHit {
                hash,
                fingerprint: entry_fingerprint(key_bytes, live.ver()),
                expires_at_ms: None,
                loc,
            }]
        } else if stripe.tombstones.contains_key(key_bytes) {
            return LockedRead::Absent;
        } else {
            self.live_cold_hits(&stripe, hash, now_ms)
        };
        if hits.is_empty() {
            return LockedRead::Absent;
        }
        let mut reads = Vec::with_capacity(1);
        for hit in hits {
            let read = read_cold_blocking::<V>(tier, &hit, false);
            let holds_key = matches!(&read, ColdRead::Record { key, .. } if key == key_bytes);
            reads.push((hit, read));
            if holds_key {
                break;
            }
        }
        self.run_probe_hook(true);
        LockedRead::Read(reads)
    }

    /// Test-only: runs the hook [`Engine::set_probe_hook`] set, between a
    /// read and the check that follows it, or with `locked` while the read's
    /// stripe read lock is still held. A no-op in other builds.
    #[cfg_attr(
        not(test),
        allow(
            clippy::unused_self,
            reason = "the hook this runs only exists under cfg(test)"
        )
    )]
    pub(crate) fn run_probe_hook(&self, locked: bool) {
        #[cfg(test)]
        if let Some(cold) = self.cold.get() {
            cold.run_probe_hook(locked);
        }
        #[cfg(not(test))]
        let _ = locked;
    }
}

/// What a round that read `hits` and was not overtaken answers.
fn cold_answer<T>(hits: &[(ColdHit, bool)], found: Option<(ColdHit, Hlc)>) -> Probe<T> {
    found.map_or(Probe::Absent, |(hit, ver)| Probe::Cold {
        hit,
        ver,
        lapsed: hits.iter().any(|&(held, lapsed)| held == hit && lapsed),
    })
}
