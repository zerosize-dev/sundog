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

use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::Hash;
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::Ordering;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::hlc::Hlc;
use crate::store::shard_spill::SPILL_READ_ROUNDS;
use crate::store::spill::{SpillLoc, SpillReadKeyed, SpillTier, Unreadable};
use crate::store::{ConflictResolver, entry_fingerprint};

use super::apply::Arrival;
use super::cold::{ColdHit, ColdRef, cold_row_lapsed};
use super::expiry::{encode_expiry, idle_elapsed_ms, touch_stamp};
use super::keys::{digest_slot, hasher_for, part_index_from_hash, stripe_index_from_hash};
use super::prefold::{BatchEntry, PrefoldSeed};
use super::record::{build_key_only_record, record_key};
use super::{Engine, EntryState, Live, Stripe, remove_live};

/// What a read of the record a cold row points at found.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// A live row that can hold the key has a record that cannot be read or
    /// cannot be used, and no other holds the key.
    Unreadable,
    /// Nothing here holds the key.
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

/// Records read off any lock, by the place each was read from.
pub(crate) type ColdReads = HashMap<SpillLoc, ColdRead>;

thread_local! {
    /// The records [`Engine::with_reads_ahead`] lends the calls under it,
    /// with the address of the engine they were read for.
    static READ_AHEAD: RefCell<Option<(usize, ColdReads)>> = const { RefCell::new(None) };
}

/// What a mutation does with a key whose only candidate records cannot be
/// read for an I/O error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OnFailedRead {
    /// The row stays and nothing is stored: the write cannot be ordered
    /// against a version that is not read.
    Refuse,
    /// The row is dropped, as a damaged record's is, and the write or delete
    /// applies.
    DropRow,
}

/// What a batch does with a failed read, by who asks and what arrives. This
/// node's own write supersedes the stored copy. A delete drops the entry
/// whoever makes it (`tombstone`): a miss is safe and a deleted value served
/// again is not, and a newer value another owner holds outvotes the tombstone
/// and comes back by repair. A `Mode::Invalidation` cache
/// (`drops_on_peer_failure`) drops the copy for any peer arrival: a lost
/// cached copy is a miss and a kept one can be stale. Every other peer arrival
/// keeps the row, and so does a re-arm, whatever it carries, since it brings
/// an older copy. Pure; unit tested directly.
pub(super) const fn on_failed_read(
    arrival: Arrival,
    drops_on_peer_failure: bool,
    tombstone: bool,
) -> OnFailedRead {
    match arrival {
        Arrival::Local => OnFailedRead::DropRow,
        Arrival::Peer if drops_on_peer_failure || tombstone => OnFailedRead::DropRow,
        Arrival::Peer | Arrival::Rearm => OnFailedRead::Refuse,
    }
}

/// What [`Engine::thaw`] made of a key.
#[derive(Debug)]
pub(super) enum Thaw {
    /// No cold row stands for the key, so the slab answers for it.
    NotCold,
    /// The key's row is a slab entry until [`Engine::settle`]; the bytes are
    /// the value its record holds.
    Thawed(Thawed, Option<Bytes>),
    /// A candidate record cannot be read and the row is kept: the write
    /// stores nothing.
    Refused,
}

/// A cold row's temporary slab entry, which [`Engine::settle`] resolves in
/// the write-lock hold that made it.
#[derive(Debug)]
#[must_use = "a thawed entry is settled in the lock hold that thawed it"]
pub(super) struct Thawed {
    r: ColdRef,
    pub(super) loc: SpillLoc,
}

/// Whether the record holding `key` at `ver` is the one the row `hit` was
/// copied from was filed for. The row's fingerprint covers the key and the
/// version, which the record checksum does not. Pure; unit tested directly.
pub(super) fn verify_record(hit: &ColdHit, key: &[u8], ver: Hlc) -> bool {
    entry_fingerprint(key, ver) == hit.fingerprint
}

/// Reads and verifies the record of `hit`. With `decode`, a value that does
/// not decode as `V` is [`Unreadable::Undecodable`]. A read that fails with an
/// I/O error is logged. Blocking.
pub(crate) fn read_cold_blocking<V: DeserializeOwned>(
    tier: &SpillTier,
    hit: &ColdHit,
    decode: bool,
) -> ColdRead {
    let (read, err) = read_cold_quiet::<V>(tier, hit, decode);
    if let Some(err) = err {
        log_failed_read(tier, &err);
    }
    read
}

/// Logs one failed positional read of a cold row's record.
fn log_failed_read(tier: &SpillTier, err: &io::Error) {
    tracing::warn!(
        cache = %tier.cache_name(),
        error = %err,
        "sundog spill: positional read failed"
    );
}

/// [`read_cold_blocking`] that logs nothing and hands back the I/O error of a
/// [`ColdRead::Failed`], for a caller that reports many reads at once.
fn read_cold_quiet<V: DeserializeOwned>(
    tier: &SpillTier,
    hit: &ColdHit,
    decode: bool,
) -> (ColdRead, Option<io::Error>) {
    let read = match tier.read_record_with_key(hit.loc) {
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
        Err(err) => return (ColdRead::Failed, Some(err)),
    };
    (read, None)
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
    /// Whether the record of a row a read returns could not be read or used.
    unread: bool,
}

impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Reads and verifies the record of `hit`, taking the one
    /// [`Engine::with_reads_ahead`] lent for it first. An engine with no tier
    /// reads the records its test helpers filed. Blocking.
    pub(super) fn read_for(&self, hit: &ColdHit, decode: bool) -> ColdRead {
        let engine = std::ptr::from_ref(self).addr();
        let ahead = READ_AHEAD.with_borrow(|ahead| {
            ahead
                .as_ref()
                .filter(|(owner, _)| *owner == engine)
                .and_then(|(_, reads)| reads.get(&hit.loc).cloned())
        });
        if let Some(read) = ahead {
            return read;
        }
        let (read, err) = self.read_record_for(hit, decode);
        if let (Some(err), Some(tier)) = (err, self.spill()) {
            log_failed_read(tier, &err);
        }
        read
    }

    /// The disk read of [`Engine::read_for`], with the I/O error of a failed
    /// one returned and not logged. Blocking.
    pub(crate) fn read_record_for(
        &self,
        hit: &ColdHit,
        decode: bool,
    ) -> (ColdRead, Option<io::Error>) {
        #[cfg(test)]
        if let Some(cold) = self.cold.get() {
            cold.note_read();
        }
        if let Some(tier) = self.spill() {
            return read_cold_quiet::<V>(tier, hit, decode);
        }
        #[cfg(test)]
        if let Some(read) = self.cold.get().and_then(|cold| cold.filed_record(hit.loc)) {
            return (read, None);
        }
        (ColdRead::Failed, None)
    }

    /// Reads `hits` in turn, up to the first that holds `key_bytes`.
    fn read_round(&self, key_bytes: &[u8], hits: &[(ColdHit, bool)]) -> RoundReads {
        let mut round = RoundReads::default();
        for &(hit, lapsed) in hits {
            match judge_candidate(self.read_for(&hit, false), key_bytes) {
                Candidate::Match(ver, _) => {
                    round.found = Some((hit, ver));
                    break;
                }
                Candidate::Damaged(why) => {
                    round.damaged.push((hit, why));
                    round.unread |= !lapsed;
                }
                Candidate::Failed => round.unread |= !lapsed,
                Candidate::Rotated => round.rotated = true,
                Candidate::Collision => {}
            }
        }
        round
    }

    /// Whether only the record behind a cold row can say what this engine
    /// holds for `key_bytes`: no slab entry or tombstone answers and a row
    /// has its hash.
    pub(crate) fn needs_cold_read(&self, key_bytes: &[u8], hash: u64) -> bool {
        if !self.is_cold_layout() {
            return false;
        }
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        !holds_in_ram(&stripe, key_bytes, hash) && !self.cold_refs(&stripe, hash).is_empty()
    }

    /// Reads the record of every cold row a mutation of `keys`, all of stripe
    /// `bucket`, thaws: the candidates of each key that is neither in the slab
    /// nor tombstoned, found under the stripe read lock and read with no lock
    /// held. `decode` is the resolver's
    /// [`needs_value_bytes`](crate::store::ConflictResolver::needs_value_bytes);
    /// without it a record is kept with no value bytes. Blocking.
    pub(super) fn prefetch_cold<'a>(
        &self,
        bucket: usize,
        keys: impl IntoIterator<Item = (u64, &'a [u8])>,
        decode: bool,
    ) -> ColdReads {
        if !self.is_cold_layout() {
            return ColdReads::new();
        }
        let mut hits = Vec::new();
        {
            let stripe = self.stripes[bucket].read();
            for (hash, key_bytes) in keys {
                if !holds_in_ram(&stripe, key_bytes, hash) {
                    hits.extend(
                        self.cold_candidates(&stripe, hash, 0)
                            .into_iter()
                            .map(|c| c.0),
                    );
                }
            }
        }
        hits.sort_unstable_by_key(|hit| (hit.loc.region, hit.loc.offset));
        hits.dedup_by_key(|hit| hit.loc);
        hits.into_iter()
            .map(|hit| {
                let mut read = self.read_for(&hit, decode);
                // Only a resolver that reads stored values takes the bytes.
                if !decode && let ColdRead::Record { encoded, .. } = &mut read {
                    *encoded = None;
                }
                (hit.loc, read)
            })
            .collect()
    }

    /// [`Engine::prefetch_cold`] for keys of any stripe, for an async caller
    /// to run on a blocking thread and lend to the writes that follow.
    pub(crate) fn read_ahead(&self, keys: &[(u64, Bytes)], decode: bool) -> ColdReads {
        let mut reads = ColdReads::new();
        for (hash, key_bytes) in keys {
            reads.extend(self.prefetch_cold(
                stripe_index_from_hash(*hash),
                [(*hash, key_bytes.as_ref())],
                decode,
            ));
        }
        reads
    }

    /// Runs `f` with `reads`, records read off any lock, standing in for the
    /// disk reads of this engine on the calling thread. A record is immutable
    /// at its place, so one read before `f` is the record there.
    pub(crate) fn with_reads_ahead<T>(&self, reads: &mut ColdReads, f: impl FnOnce() -> T) -> T {
        /// Takes the lent records back, on unwind too.
        struct Return<'a>(&'a mut ColdReads, Option<(usize, ColdReads)>);
        impl Drop for Return<'_> {
            fn drop(&mut self) {
                if let Some((_, reads)) = READ_AHEAD.replace(self.1.take()) {
                    *self.0 = reads;
                }
            }
        }
        if reads.is_empty() {
            return f();
        }
        let engine = std::ptr::from_ref(self).addr();
        let outer = READ_AHEAD.replace(Some((engine, std::mem::take(reads))));
        let _lent = Return(reads, outer);
        f()
    }

    /// Whether a peer's arrival that cannot read a stored record drops it.
    pub(super) fn cold_drops_on_peer_failure(&self) -> bool {
        self.cold
            .get()
            .is_some_and(|cold| cold.policy().drops_on_peer_failure)
    }

    /// Makes the cold row that stands for `key_bytes`, hashed `hash`, a slab
    /// entry, for a mutation under the write lock of stripe `bucket`. A record
    /// missing from `reads` is read here. A damaged record drops its row and
    /// marks its part damaged. A row lapsed at `now_ms`, as
    /// [`Engine::row_lapsed`] judges it, whose record is damaged or cannot be
    /// read is removed as a sweep removes it, with no damaged mark. With no record holding the key and a live one that
    /// cannot be read, `on_failed` keeps the rows and refuses the write, or
    /// drops the unreadable ones. Returns how many rows it dropped, whose
    /// spill gauge departures the caller counts.
    #[allow(
        clippy::too_many_arguments,
        reason = "the lock hold, the key, the reads made off it and the two rules of a failed one"
    )]
    pub(super) fn thaw(
        &self,
        stripe: &mut Stripe<K, V>,
        bucket: usize,
        hash: u64,
        key_bytes: &[u8],
        reads: &ColdReads,
        decode: bool,
        on_failed: OnFailedRead,
        now_ms: u64,
    ) -> (Thaw, usize) {
        let Some(cold) = self.cold.get() else {
            return (Thaw::NotCold, 0);
        };
        if holds_in_ram(stripe, key_bytes, hash) {
            return (Thaw::NotCold, 0);
        }
        let mut candidates: Vec<(ColdRef, ColdHit)> = self
            .cold_refs(stripe, hash)
            .into_iter()
            .map(|r| (r, cold.hit(r)))
            .collect();
        candidates.sort_unstable_by_key(|(_, hit)| (hit.loc.region, hit.loc.offset));
        let mut failed = Vec::new();
        let mut dropped = 0;
        for (r, hit) in candidates {
            // A live row's region is not reclaimed while this lock is held,
            // so a record lent as rotated is read again.
            let read = match reads.get(&hit.loc) {
                Some(ColdRead::Rotated) | None => self.read_for(&hit, decode),
                Some(read) => read.clone(),
            };
            match judge_candidate(read, key_bytes) {
                Candidate::Match(ver, encoded) => {
                    let thawed = self.insert_thawed(stripe, hash, key_bytes, ver, r, &hit);
                    return (Thaw::Thawed(thawed, encoded), dropped);
                }
                Candidate::Collision => {}
                Candidate::Damaged(why) => {
                    let live = !self.row_lapsed(r, &hit, now_ms);
                    if self.drop_row(stripe, bucket, r, live) {
                        dropped += 1;
                        if let Some(tier) = self.spill() {
                            tier.log_unreadable_drop(key_bytes.len(), why);
                        }
                    }
                }
                Candidate::Failed | Candidate::Rotated if self.row_lapsed(r, &hit, now_ms) => {
                    if self.drop_row(stripe, bucket, r, false) {
                        dropped += 1;
                    }
                }
                Candidate::Failed | Candidate::Rotated => failed.push(r),
            }
        }
        if failed.is_empty() {
            return (Thaw::NotCold, dropped);
        }
        match on_failed {
            OnFailedRead::Refuse => (Thaw::Refused, dropped),
            OnFailedRead::DropRow => {
                for r in failed {
                    if self.drop_row(stripe, bucket, r, true) {
                        dropped += 1;
                        tracing::warn!(
                            key_len = key_bytes.len(),
                            "sundog spill: a stored record cannot be read; the entry is dropped"
                        );
                    }
                }
                (Thaw::NotCold, dropped)
            }
        }
    }

    /// Inserts the slab entry that stands for the row `r`, copied as `hit`,
    /// while the row stays filed.
    fn insert_thawed(
        &self,
        stripe: &mut Stripe<K, V>,
        hash: u64,
        key_bytes: &[u8],
        ver: Hlc,
        r: ColdRef,
        hit: &ColdHit,
    ) -> Thawed {
        let last_access = self.cold.get().map_or(0, |cold| cold.last_access(r));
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
        Thawed { r, loc: hit.loc }
    }

    /// [`Engine::thaw`] for an apply under `resolver`: counts the rows it
    /// drops as gone from the spill gauge, and where `resolver` reads stored
    /// bytes adds the thawed value to `prefetched`, which the apply reads its
    /// stored side from. A [`Thaw::Thawed`] carries no bytes of its own.
    #[allow(
        clippy::too_many_arguments,
        reason = "Engine::thaw's arguments and the bytes it adds to"
    )]
    pub(super) fn thaw_for_apply(
        &self,
        stripe: &mut Stripe<K, V>,
        bucket: usize,
        hash: u64,
        key_bytes: &[u8],
        reads: &ColdReads,
        resolver: &dyn ConflictResolver,
        on_failed: OnFailedRead,
        now_ms: u64,
        prefetched: &mut HashMap<SpillLoc, Bytes>,
    ) -> Thaw {
        let decode = resolver.needs_value_bytes();
        let (thaw, dropped) = self.thaw(
            stripe, bucket, hash, key_bytes, reads, decode, on_failed, now_ms,
        );
        self.note_spill_departures(dropped);
        match thaw {
            Thaw::Thawed(thawed, encoded) => {
                if let Some(encoded) = encoded.filter(|_| decode) {
                    prefetched.insert(thawed.loc, encoded);
                }
                Thaw::Thawed(thawed, None)
            }
            other => other,
        }
    }

    /// Holds `stripe` for the step between a thaw and its settle, in which
    /// user code can run. `thawed` is the entry [`Engine::thaw`] made of
    /// `key_bytes`, hashed `hash`, and its bytes, if it made one.
    pub(super) fn thawing<'a>(
        &'a self,
        stripe: &'a mut Stripe<K, V>,
        hash: u64,
        thawed: Option<(Thawed, Bytes)>,
    ) -> Thawing<'a, K, V> {
        let pending = thawed.map(|(thawed, key_bytes)| {
            let slot = digest_slot(stripe_index_from_hash(hash), part_index_from_hash(hash));
            Pending {
                thawed,
                hash,
                key_bytes,
                slot,
                digest: self.digest[slot].load(Ordering::Relaxed),
            }
        });
        Thawing {
            engine: self,
            stripe,
            pending,
        }
    }

    /// Marks every run of `runs` that folds from a vacant seed, over a key a
    /// cold row can hold, as left to sequential application: the fold would
    /// otherwise start from nothing over a stored value.
    pub(super) fn leave_cold_runs_sequential(
        &self,
        stripe: &Stripe<K, V>,
        entries: &[BatchEntry<K, V>],
        runs: &[Vec<usize>],
        seeds: &mut HashMap<Bytes, PrefoldSeed>,
    ) {
        if !self.is_cold_layout() {
            return;
        }
        for run in runs {
            let (hash, _, key_bytes, ..) = &entries[run[0]];
            if let Some(seed) = seeds.get_mut(key_bytes)
                && *seed == PrefoldSeed::Vacant
                && !self.cold_refs(stripe, *hash).is_empty()
            {
                *seed = PrefoldSeed::Sequential;
            }
        }
    }

    /// Whether the row `r`, copied as `hit`, is past its expiry, or idle for
    /// `tti_ms`, at `now_ms`.
    pub(super) fn row_lapsed(&self, r: ColdRef, hit: &ColdHit, now_ms: u64) -> bool {
        let idle = self.tti_ms.is_some_and(|tti| {
            self.cold
                .get()
                .is_some_and(|cold| idle_elapsed_ms(now_ms, cold.last_access(r)) >= tti)
        });
        cold_row_lapsed(hit.expires_at_ms, idle, now_ms)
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
        Some(self.insert_thawed(stripe, hash, key_bytes, ver, r, &hit))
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
    /// drops its row; one that cannot be read leaves it. Where either is a row
    /// a read returns and no other row holds the key, the answer is
    /// [`Probe::Unreadable`].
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
            let round = self.read_round(key_bytes, &hits);
            self.run_probe_hook(false);
            let again = look(&held.read());
            self.drop_damaged_rows(key_bytes, hash, &round.damaged);
            match again {
                Ok(again) if again == hits && !round.rotated => {
                    return cold_answer(&hits, &round);
                }
                Ok(_) => {}
                // A look with nothing to read is a whole lookup of its own,
                // so its answer stands.
                Err(answer) => return answer,
            }
        }
        let stripe = held.read();
        let hits = match look(&stripe) {
            Ok(hits) => hits,
            Err(answer) => return answer,
        };
        let round = self.read_round(key_bytes, &hits);
        self.run_probe_hook(true);
        drop(stripe);
        self.drop_damaged_rows(key_bytes, hash, &round.damaged);
        cold_answer(&hits, &round)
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

/// A thawed entry waiting for its settle, with the digest of its part as the
/// thaw left it.
struct Pending {
    thawed: Thawed,
    hash: u64,
    key_bytes: Bytes,
    slot: usize,
    digest: u64,
}

/// A stripe under its write lock, holding at most one thawed entry, which
/// [`Thawing::settle`] resolves. Dropped unsettled, as an unwind out of a
/// resolver or weigher drops it, it leaves the key as the thaw found it: the
/// row filed, no slab entry, and the part digest unchanged.
pub(super) struct Thawing<'a, K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    engine: &'a Engine<K, V>,
    stripe: &'a mut Stripe<K, V>,
    pending: Option<Pending>,
}

impl<K, V> Thawing<'_, K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// [`Engine::settle`] for the thawed entry, if there is one.
    pub(super) fn settle(mut self) {
        if let Some(pending) = self.pending.take() {
            self.engine.settle(
                self.stripe,
                pending.hash,
                &pending.key_bytes,
                pending.thawed,
            );
        }
    }
}

impl<K, V> Deref for Thawing<'_, K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    type Target = Stripe<K, V>;

    fn deref(&self) -> &Stripe<K, V> {
        self.stripe
    }
}

impl<K, V> DerefMut for Thawing<'_, K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn deref_mut(&mut self) -> &mut Stripe<K, V> {
        self.stripe
    }
}

impl<K, V> Drop for Thawing<'_, K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn drop(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.engine.digest[pending.slot].store(pending.digest, Ordering::Relaxed);
            self.engine.settle(
                self.stripe,
                pending.hash,
                &pending.key_bytes,
                pending.thawed,
            );
        }
    }
}

/// Whether `stripe`'s slab or tombstones answer for `key_bytes`.
fn holds_in_ram<K, V>(stripe: &Stripe<K, V>, key_bytes: &[u8], hash: u64) -> bool {
    stripe.tombstones.contains_key(key_bytes)
        || stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)
            .is_some()
}

/// What a round that read `hits` and was not overtaken answers.
fn cold_answer<T>(hits: &[(ColdHit, bool)], round: &RoundReads) -> Probe<T> {
    let none = if round.unread || round.rotated {
        Probe::Unreadable
    } else {
        Probe::Absent
    };
    round.found.map_or(none, |(hit, ver)| Probe::Cold {
        hit,
        ver,
        lapsed: hits.iter().any(|&(held, lapsed)| held == hit && lapsed),
    })
}
