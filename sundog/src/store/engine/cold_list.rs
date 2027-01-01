//! Listing what the fingerprint layout holds. A listing collects a stripe's
//! slab entries, tombstones and cold rows under one read lock, then reads the
//! records behind the rows with no lock held, since only a record names a cold
//! row's key.
//!
//! A record that rotates out before its read answers nothing: every slab entry
//! and cold row with its hash is looked up again, so a key held throughout is
//! listed. After [`SPILL_READ_ROUNDS`] such rounds the next one reads under
//! the stripe read lock, where a live row is neither killed nor rotated away.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
use std::io;
use std::time::Instant;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::hlc::Hlc;
use crate::store::shard_spill::SPILL_READ_ROUNDS;
use crate::store::spill::{SpillLoc, Unreadable};
use crate::store::{BUCKET_COUNT, BucketPart, KeyVersion};
use crate::wire::WireRecord;

use super::checkpoint::{InSlab, spilled_pointer};
use super::cold::ColdHit;
use super::cold_read::{Candidate, ColdRead, judge_candidate};
use super::expiry::{Lapsed, decode_expiry};
use super::keys::{hash_key_bytes, part_index_from_hash, stripe_index_from_hash};
use super::record::{decode_key, record_key, record_key_bytes, record_value_bytes};
use super::serve::{part_slots, parts_by_bucket};
use super::{Engine, EntryState, SpilledPointer, Stripe};

/// One entry the engine holds for a key hash.
#[derive(Debug, Clone)]
pub(crate) enum Resolved {
    /// A resident slab entry.
    Hot(WireRecord),
    /// A spilled slab entry, which keeps its key and version in RAM.
    Keyed(SpilledPointer),
    /// A cold row, whose key only its record names.
    Cold(ColdHit),
}

/// What a listing takes of one entry: its key, version, deadline and, where
/// the listing has them at hand, its value bytes.
pub(crate) type Listed<'a> = dyn FnMut(Bytes, Hlc, Option<u64>, Option<Bytes>) + 'a;

/// How a pass over listed rows reads their records.
pub(crate) struct Reading<'a> {
    /// The pass hands values on: a record whose value does not decode as `V`
    /// is damaged, and a keyed entry found while looking a moved hash up is
    /// handed back to be read rather than listed.
    pub(crate) values: bool,
    /// Told of each record read: what it found and when it started.
    pub(crate) observe: &'a dyn Fn(&ColdRead, Instant),
}

/// The observer of a read nothing counts.
fn unobserved(_: &ColdRead, _: Instant) {}

impl Reading<'static> {
    /// A read for keys and versions alone, which no metric counts.
    pub(crate) fn keys() -> Self {
        Self {
            values: false,
            observe: &unobserved,
        }
    }
}

/// What [`Engine::cold_lookups`] found for a batch of keys.
#[derive(Debug, Default)]
pub(crate) struct ColdLookups {
    /// The keys RAM answers: resident entries and tombstones.
    pub(crate) records: Vec<WireRecord>,
    /// The keys a keyed spilled entry holds.
    pub(crate) keyed: Vec<SpilledPointer>,
    /// The keys only a cold row can hold, each with its candidate rows.
    pub(crate) cold: Vec<(Bytes, Vec<ColdHit>)>,
}

/// One candidate record read under the stripe read lock.
#[derive(Debug)]
pub(crate) struct LockedCandidate {
    /// The row read.
    pub(crate) hit: ColdHit,
    /// When the read started.
    pub(crate) started: Instant,
    /// What it found.
    pub(crate) read: ColdRead,
    /// The I/O error of a failed one.
    pub(crate) error: Option<io::Error>,
}

/// What [`Engine::read_record_locked`] found for a key.
#[derive(Debug)]
pub(crate) enum LockedRecord {
    /// RAM answers: a resident entry or a tombstone, or `None` for nothing.
    Ram(Option<WireRecord>),
    /// A keyed spilled entry holds the key.
    Keyed(SpilledPointer),
    /// The candidate rows, read in turn up to the first that holds the key.
    Cold(Vec<LockedCandidate>),
}

/// The listed entries whose records could not be read.
#[derive(Debug, Default)]
pub(crate) struct Unread {
    /// The key hash of each live cold row that could not be read, by where its
    /// record is, so a row looked up and read again counts once.
    rows: HashMap<SpillLoc, u64>,
    /// The rows among them whose read failed with an I/O error.
    failed: HashSet<SpillLoc>,
    /// The first I/O error.
    first: Option<io::Error>,
}

impl Unread {
    /// Counts the row `hit`, whose record could not be read, for `err` where
    /// the read reported one.
    pub(crate) fn note(&mut self, hit: &ColdHit, err: Option<io::Error>) {
        self.rows.insert(hit.loc, hit.hash);
        if let Some(err) = err {
            self.failed.insert(hit.loc);
            self.first.get_or_insert(err);
        }
    }

    /// Takes in what `other` counted.
    pub(crate) fn add(&mut self, other: Self) {
        self.rows.extend(other.rows);
        self.failed.extend(other.failed);
        self.first = self.first.take().or(other.first);
    }

    /// How many rows could not be read.
    pub(crate) fn keys(&self) -> u64 {
        self.rows.len() as u64
    }

    /// The key hash of each row that could not be read.
    pub(crate) fn hashes(&self) -> Vec<u64> {
        self.rows.values().copied().collect()
    }

    /// Logs one warning for the reads that failed with an I/O error while
    /// serving records, and none with no such read.
    pub(crate) fn warn_failed_reads(&self, cache: &str) {
        let Some(error) = &self.first else {
            return;
        };
        tracing::warn!(
            %cache,
            keys = self.failed.len(),
            %error,
            "sundog spill: anti-entropy/snapshot read failed"
        );
    }

    /// Logs one warning for every entry counted, and none with no entry.
    pub(crate) fn warn(&self, cache: &str) {
        if self.rows.is_empty() {
            return;
        }
        tracing::warn!(
            %cache,
            keys = self.keys(),
            error = self.first.as_ref().map(tracing::field::display),
            "sundog spill: stored records cannot be read; their keys are not listed"
        );
    }
}

/// What one pass over listed rows did not hand over.
#[derive(Debug, Default)]
pub(crate) struct ListedPass {
    /// The hashes whose rows moved before their read or before a damaged one
    /// was dropped, to be looked up again.
    pub(crate) moved: Vec<u64>,
    /// The rows that stay and cannot be read.
    pub(crate) unread: Unread,
    /// The keyed entries found while looking a moved hash up, left to be read
    /// by a pass that hands values on.
    pub(crate) keyed: Vec<SpilledPointer>,
    /// How many damaged records the pass read. Each counts, including one
    /// whose row another read or a write removed first: the pass cannot vouch
    /// for the key behind it.
    pub(crate) dropped: usize,
}

impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// The rows of `stripe` that are not lapsed at `now_ms`.
    pub(super) fn stripe_cold_hits(&self, stripe: &Stripe<K, V>, now_ms: u64) -> Vec<ColdHit> {
        let (Some(cold), Some(index)) = (self.cold.get(), stripe.cold.as_ref()) else {
            return Vec::new();
        };
        index
            .iter()
            .filter_map(|&r| {
                let hit = cold.hit(r);
                (!self.row_lapsed(r, &hit, now_ms)).then_some(hit)
            })
            .collect()
    }

    /// Every slab entry of `stripe` present at `now_ms` and every live cold
    /// row whose key hashes to `hash`.
    fn resolve_in(&self, stripe: &Stripe<K, V>, hash: u64, now_ms: u64) -> Vec<Resolved> {
        let mut out: Vec<Resolved> = stripe
            .live
            .iter_hash(hash)
            .filter(|live| {
                let key_bytes = record_key(&live.record);
                hash_key_bytes(key_bytes) == hash
                    && !self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms)
            })
            .map(|live| {
                let key = record_key_bytes(&live.record);
                let expires_at_ms = decode_expiry(
                    live.wall_ms,
                    live.expiry,
                    record_key(&live.record),
                    &stripe.long_ttl,
                );
                match live.state {
                    EntryState::Spilled(loc) => {
                        Resolved::Keyed((key, live.ver(), expires_at_ms, loc))
                    }
                    EntryState::Resident => Resolved::Hot(WireRecord {
                        key,
                        value: Some(record_value_bytes(&live.record)),
                        ver: live.ver(),
                        expires_at_ms,
                    }),
                }
            })
            .collect();
        out.extend(
            self.live_cold_hits(stripe, hash, now_ms)
                .into_iter()
                .map(Resolved::Cold),
        );
        out
    }

    /// Every slab entry and cold candidate with `hash`, at `now_ms`.
    pub(crate) fn resolve_cold(&self, hash: u64, now_ms: u64) -> Vec<Resolved> {
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        self.resolve_in(&stripe, hash, now_ms)
    }

    /// Looks each of `hashes` up again, once however often it is named: a slab
    /// entry goes to `found` as RAM holds it, a keyed one goes to `keyed`
    /// instead where `values` asks for its value, and the rows are returned
    /// for their records to be read.
    pub(crate) fn resolve_moved(
        &self,
        hashes: &[u64],
        now_ms: u64,
        values: bool,
        keyed: &mut Vec<SpilledPointer>,
        found: &mut Listed<'_>,
    ) -> Vec<ColdHit> {
        let mut seen = HashSet::new();
        let mut rows = Vec::new();
        for &hash in hashes {
            if !seen.insert(hash) {
                continue;
            }
            for resolved in self.resolve_cold(hash, now_ms) {
                match resolved {
                    Resolved::Hot(rec) => found(rec.key, rec.ver, rec.expires_at_ms, rec.value),
                    Resolved::Keyed(pointer) if values => keyed.push(pointer),
                    Resolved::Keyed((key, ver, expires_at_ms, _)) => {
                        found(key, ver, expires_at_ms, None);
                    }
                    Resolved::Cold(hit) => rows.push(hit),
                }
            }
        }
        rows
    }

    /// The pass of a value read with no permit to read under: what RAM holds
    /// for `hashes` goes to `found`, the keyed entries are left to the caller,
    /// and the rows count as unread.
    pub(crate) fn skip_listed(
        &self,
        hashes: &[u64],
        now_ms: u64,
        found: &mut Listed<'_>,
    ) -> ListedPass {
        let mut pass = ListedPass::default();
        for hit in self.resolve_moved(hashes, now_ms, true, &mut pass.keyed, found) {
            pass.unread.note(&hit, None);
        }
        pass
    }

    /// Whether the row of `hash` pointing at `loc` is still filed.
    fn row_stays(&self, hit: &ColdHit) -> bool {
        let Some(cold) = self.cold.get() else {
            return false;
        };
        let stripe = self.stripes[stripe_index_from_hash(hit.hash)].read();
        self.cold_refs(&stripe, hit.hash)
            .into_iter()
            .any(|r| cold.hit(r).loc == hit.loc)
    }

    /// Reads the record of each of `hits` with no stripe lock held and hands
    /// each to `found`, holding one record at a time. A record that cannot be
    /// used drops its row. Blocking.
    pub(crate) fn read_listed_pass(
        &self,
        hits: &[ColdHit],
        reading: &Reading<'_>,
        found: &mut Listed<'_>,
    ) -> ListedPass {
        let mut pass = ListedPass::default();
        let mut damaged = Vec::new();
        for hit in hits {
            match self.read_observed(hit, reading) {
                (ColdRead::Record { key, ver, encoded }, _) => {
                    found(key, ver, hit.expires_at_ms, encoded);
                }
                (ColdRead::Damaged(why), _) => damaged.push((*hit, why)),
                (ColdRead::Rotated, _) => pass.moved.push(hit.hash),
                (ColdRead::Failed, err) => {
                    if self.row_stays(hit) {
                        pass.unread.note(hit, err);
                    } else {
                        pass.moved.push(hit.hash);
                    }
                }
            }
        }
        let replaced = self.drop_listed_damaged(&damaged);
        pass.dropped += damaged.len();
        pass.moved.extend(replaced);
        pass
    }

    /// The read of the record of `hit` that `reading` asks for, reported to
    /// its observer. Blocking.
    fn read_observed(&self, hit: &ColdHit, reading: &Reading<'_>) -> (ColdRead, Option<io::Error>) {
        let started = Instant::now();
        let (read, err) = self.read_record_for(hit, reading.values);
        (reading.observe)(&read, started);
        (read, err)
    }

    /// The round that ends a listing which keeps losing: looks each of
    /// `hashes` up and reads its rows while holding its stripe read lock,
    /// where a live row is neither killed nor rotated away. A record that
    /// still reports rotated counts as unread. A record that cannot be used
    /// drops its row once the lock is released, and its hash is read again if
    /// a write replaces the row first. Blocking.
    pub(crate) fn read_listed_locked(
        &self,
        hashes: &[u64],
        now_ms: u64,
        reading: &Reading<'_>,
        found: &mut Listed<'_>,
    ) -> ListedPass {
        let mut pass = ListedPass::default();
        let mut seen = HashSet::new();
        for &hash in hashes {
            if !seen.insert(hash) {
                continue;
            }
            loop {
                let damaged = self.read_hash_locked(hash, now_ms, reading, found, &mut pass);
                let replaced = self.drop_listed_damaged(&damaged);
                pass.dropped += damaged.len();
                if replaced.is_empty() {
                    break;
                }
            }
        }
        pass
    }

    /// Hands every entry of `hash` to `found`, reading its rows under the
    /// stripe read lock. Counts the unreadable rows in `pass`, leaves it the
    /// keyed entries a value read has yet to read, and returns the rows whose
    /// records cannot be used.
    fn read_hash_locked(
        &self,
        hash: u64,
        now_ms: u64,
        reading: &Reading<'_>,
        found: &mut Listed<'_>,
        pass: &mut ListedPass,
    ) -> Vec<(ColdHit, Unreadable)> {
        let mut damaged = Vec::new();
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        for resolved in self.resolve_in(&stripe, hash, now_ms) {
            let hit = match resolved {
                Resolved::Hot(rec) => {
                    found(rec.key, rec.ver, rec.expires_at_ms, rec.value);
                    continue;
                }
                Resolved::Keyed(pointer) if reading.values => {
                    pass.keyed.push(pointer);
                    continue;
                }
                Resolved::Keyed((key, ver, expires_at_ms, _)) => {
                    found(key, ver, expires_at_ms, None);
                    continue;
                }
                Resolved::Cold(hit) => hit,
            };
            match self.read_observed(&hit, reading) {
                (ColdRead::Record { key, ver, encoded }, _) => {
                    found(key, ver, hit.expires_at_ms, encoded);
                }
                (ColdRead::Damaged(why), _) => damaged.push((hit, why)),
                (ColdRead::Rotated, _) => pass.unread.note(&hit, None),
                (ColdRead::Failed, err) => pass.unread.note(&hit, err),
            }
            self.run_probe_hook(true);
        }
        damaged
    }

    /// Drops each row of `damaged`, and returns the hashes of those a write
    /// or another read took first, whose keys may be held elsewhere. No
    /// stripe lock is held.
    pub(super) fn drop_listed_damaged(&self, damaged: &[(ColdHit, Unreadable)]) -> Vec<u64> {
        damaged
            .iter()
            .filter(|&&(hit, why)| {
                // The record names no key, so none matches a keyed entry.
                !self.drop_unreadable_spilled(&[], hit.hash, hit.loc, why)
            })
            .map(|(hit, _)| hit.hash)
            .collect()
    }

    /// Looks each of `keys` up under one hold of its stripe read lock, under
    /// the record view `lapsed`: what RAM holds for it, or the candidate rows
    /// its record is in.
    pub(crate) fn cold_lookups(&self, keys: &[Bytes], now_ms: u64, lapsed: Lapsed) -> ColdLookups {
        let mut out = ColdLookups::default();
        for key in keys {
            let hash = hash_key_bytes(key);
            let stripe = self.stripes[stripe_index_from_hash(hash)].read();
            match self.slab_lookup(&stripe, key, hash, now_ms, lapsed) {
                InSlab::Record(record) => out.records.push(record),
                InSlab::Spilled(pointer) => out.keyed.push(pointer),
                InSlab::Gone => {}
                InSlab::Missing => {
                    let hits = self.live_cold_hits(&stripe, hash, now_ms);
                    if !hits.is_empty() {
                        out.cold.push((key.clone(), hits));
                    }
                }
            }
        }
        out
    }

    /// The round that ends a record read which keeps losing: looks `key` up
    /// and reads its candidate rows, those `wanted` asks for, while holding
    /// the stripe read lock, where a live row is neither killed nor rotated
    /// away. Blocking.
    pub(crate) fn read_record_locked(
        &self,
        key: &Bytes,
        now_ms: u64,
        lapsed: Lapsed,
        wanted: impl Fn(&ColdHit) -> bool,
    ) -> LockedRecord {
        let hash = hash_key_bytes(key);
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        match self.slab_lookup(&stripe, key, hash, now_ms, lapsed) {
            InSlab::Record(record) => LockedRecord::Ram(Some(record)),
            InSlab::Spilled(pointer) => LockedRecord::Keyed(pointer),
            InSlab::Gone => LockedRecord::Ram(None),
            InSlab::Missing => {
                let mut reads = Vec::new();
                for hit in self.live_cold_hits(&stripe, hash, now_ms) {
                    if !wanted(&hit) {
                        continue;
                    }
                    let started = Instant::now();
                    let (read, error) = self.read_record_for(&hit, false);
                    let found = matches!(judge_candidate(read.clone(), key), Candidate::Match(..));
                    reads.push(LockedCandidate {
                        hit,
                        started,
                        read,
                        error,
                    });
                    self.run_probe_hook(true);
                    if found {
                        break;
                    }
                }
                LockedRecord::Cold(reads)
            }
        }
    }

    /// What the stripe of `bucket` holds for the key hashes in `wanted`, under
    /// one read lock: tombstones and resident entries as records, keyed
    /// spilled entries, and live cold rows. A bucket at or past
    /// [`BUCKET_COUNT`] holds nothing.
    pub(crate) fn hits_for_hashes(
        &self,
        bucket: u16,
        wanted: &HashSet<u64>,
        now_ms: u64,
    ) -> (Vec<WireRecord>, Vec<SpilledPointer>, Vec<ColdHit>) {
        let (mut records, mut keyed, mut rows) = (Vec::new(), Vec::new(), Vec::new());
        if usize::from(bucket) >= BUCKET_COUNT {
            return (records, keyed, rows);
        }
        let stripe = self.stripes[usize::from(bucket)].read();
        records.extend(
            stripe
                .tombstones
                .iter()
                .filter(|(key, _)| wanted.contains(&hash_key_bytes(key)))
                .map(|(key, t)| WireRecord {
                    key: key.clone(),
                    value: None,
                    ver: t.ver,
                    expires_at_ms: t.expired_at_ms,
                }),
        );
        for &hash in wanted {
            for resolved in self.resolve_in(&stripe, hash, now_ms) {
                match resolved {
                    Resolved::Hot(record) => records.push(record),
                    Resolved::Keyed(pointer) => keyed.push(pointer),
                    Resolved::Cold(hit) => rows.push(hit),
                }
            }
        }
        (records, keyed, rows)
    }

    /// Everything a state transfer sends: every resident entry and tombstone
    /// as a record, every keyed spilled entry and every live cold row, for the
    /// caller to read off-lock. One read lock per stripe covers all three, so
    /// each live entry is listed once whatever moves between RAM and disk
    /// while the pass runs.
    pub(crate) fn snapshot_records_and_cold(
        &self,
        now_ms: u64,
    ) -> (Vec<WireRecord>, Vec<SpilledPointer>, Vec<ColdHit>) {
        let (mut records, mut keyed, mut rows) = (Vec::new(), Vec::new(), Vec::new());
        for stripe_lock in &self.stripes {
            let stripe = stripe_lock.read();
            self.snapshot_stripe(
                &stripe,
                now_ms,
                &mut |live, stripe| keyed.extend(spilled_pointer(live, stripe)),
                &mut records,
            );
            rows.extend(self.stripe_cold_hits(&stripe, now_ms));
        }
        (records, keyed, rows)
    }

    /// Reads the keys behind `hits` on the calling thread, appending each to
    /// `out` once. Returns the rows it could not read, whether any row moved,
    /// so that `out` can name a key the caller already holds, and how many
    /// damaged records the reads met.
    fn read_listed_keys(
        &self,
        hits: Vec<ColdHit>,
        now_ms: u64,
        out: &mut Vec<K>,
    ) -> (Unread, bool, usize) {
        let mut seen: HashSet<Bytes> = HashSet::new();
        let mut found = |key: Bytes, _: Hlc, _: Option<u64>, _: Option<Bytes>| {
            if !seen.contains(&key) {
                out.push(decode_key(&key));
                seen.insert(key);
            }
        };
        let mut unread = Unread::default();
        let mut moved = false;
        let mut dropped = 0;
        let mut pending = hits;
        let reading = Reading::keys();
        for round in 1..=SPILL_READ_ROUNDS {
            let pass = self.read_listed_pass(&pending, &reading, &mut found);
            unread.add(pass.unread);
            dropped += pass.dropped;
            if pass.moved.is_empty() {
                break;
            }
            moved = true;
            if round < SPILL_READ_ROUNDS {
                let mut keyed = Vec::new();
                pending = self.resolve_moved(&pass.moved, now_ms, false, &mut keyed, &mut found);
            } else {
                let last = self.read_listed_locked(&pass.moved, now_ms, &reading, &mut found);
                unread.add(last.unread);
                dropped += last.dropped;
            }
        }
        (unread, moved, dropped)
    }

    /// The keys of the slab entries of stripe `idx` present at `now_ms`, and
    /// its live cold rows, under one read lock.
    fn stripe_keys(&self, idx: usize, now_ms: u64) -> (Vec<K>, Vec<ColdHit>) {
        let stripe = self.stripes[idx].read();
        let keys = stripe
            .live
            .iter()
            .filter(|live| {
                !self.is_absent(live, record_key(&live.record), &stripe.long_ttl, now_ms)
            })
            .map(|live| decode_key(record_key(&live.record)))
            .collect();
        (keys, self.stripe_cold_hits(&stripe, now_ms))
    }

    /// Hands the keys of one stripe after another to `each`, with no lock held
    /// while it runs, reading cold keys on the calling thread. Logs one
    /// warning for the rows it cannot read. Returns how many rows it could not
    /// read and how many damaged records it read: together, the entries it
    /// cannot vouch for.
    pub(super) fn for_each_stripe_keys(
        &self,
        now_ms: u64,
        mut each: impl FnMut(Vec<K>),
    ) -> (u64, u64) {
        let mut unread = Unread::default();
        let mut dropped = 0;
        for idx in 0..self.stripes.len() {
            let (mut keys, hits) = self.stripe_keys(idx, now_ms);
            if !hits.is_empty() {
                let mut cold = Vec::with_capacity(hits.len());
                let (missed, moved, damaged) = self.read_listed_keys(hits, now_ms, &mut cold);
                unread.add(missed);
                dropped += damaged as u64;
                if moved {
                    cold.retain(|key| !keys.contains(key));
                }
                keys.append(&mut cold);
            }
            each(keys);
        }
        unread.warn(self.spill().map_or("", |tier| tier.cache_name()));
        (unread.keys(), dropped)
    }

    /// Every live, unexpired, non-idle key, cold ones read off disk on the
    /// calling thread, and how many entries it cannot vouch for: cold
    /// rows that could not be read, and damaged records the reads met.
    pub(crate) fn keys_counting(&self, now_ms: u64) -> (Vec<K>, u64) {
        let mut out = Vec::new();
        let (unread, dropped) = self.for_each_stripe_keys(now_ms, |mut keys| out.append(&mut keys));
        (out, unread + dropped)
    }

    /// Each of the `wanted` buckets with its slab and tombstone listing and
    /// its live cold rows, one stripe read lock per bucket. A bucket at or
    /// past [`BUCKET_COUNT`] yields nothing.
    pub(crate) fn collect_buckets_cold(
        &self,
        wanted: &[u16],
        now_ms: u64,
    ) -> Vec<(u16, Vec<KeyVersion>, Vec<ColdHit>)> {
        wanted
            .iter()
            .filter(|&&bucket| usize::from(bucket) < BUCKET_COUNT)
            .map(|&bucket| {
                let stripe = self.stripes[usize::from(bucket)].read();
                (
                    bucket,
                    self.stripe_listing(&stripe, now_ms),
                    self.stripe_cold_hits(&stripe, now_ms),
                )
            })
            .collect()
    }

    /// [`Engine::collect_buckets_cold`] at part granularity, one stripe read
    /// lock per distinct bucket in `wanted`.
    pub(crate) fn collect_parts_cold(
        &self,
        wanted: &[BucketPart],
        now_ms: u64,
    ) -> Vec<(BucketPart, Vec<KeyVersion>, Vec<ColdHit>)> {
        let mut out = Vec::new();
        for (bucket, parts) in parts_by_bucket(wanted) {
            let (listed, hits) = {
                let stripe = self.stripes[usize::from(bucket)].read();
                (
                    self.stripe_part_listing(&stripe, &parts, now_ms),
                    self.stripe_cold_hits(&stripe, now_ms),
                )
            };
            let slot_of_part = part_slots(&parts);
            let mut per_part: BTreeMap<usize, Vec<ColdHit>> = BTreeMap::new();
            for hit in hits {
                let slot = slot_of_part[part_index_from_hash(hit.hash)];
                if slot != usize::MAX {
                    per_part.entry(slot).or_default().push(hit);
                }
            }
            out.extend(
                parts
                    .into_iter()
                    .zip(listed)
                    .enumerate()
                    .map(|(slot, (part, entries))| {
                        let hits = per_part.remove(&slot).unwrap_or_default();
                        (BucketPart { bucket, part }, entries, hits)
                    }),
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loc(offset: u32) -> SpillLoc {
        SpillLoc {
            region: 0,
            offset,
            len: 1,
            generation: 0,
        }
    }

    #[test]
    fn unread_counts_each_row_once_and_keeps_the_first_error() {
        let row = |offset| ColdHit {
            hash: u64::from(offset) + 7,
            fingerprint: 0,
            expires_at_ms: None,
            loc: loc(offset),
        };
        let mut unread = Unread::default();
        unread.note(&row(0), Some(io::Error::other("first")));
        unread.note(&row(0), None);
        let mut other = Unread::default();
        other.note(&row(0), Some(io::Error::other("second")));
        other.note(&row(1), Some(io::Error::other("third")));
        other.note(&row(2), None);

        unread.add(other);

        assert_eq!(unread.keys(), 3);
        assert_eq!(unread.failed.len(), 2, "a rotated row is no failed read");
        let mut hashes = unread.hashes();
        hashes.sort_unstable();
        assert_eq!(hashes, [7, 8, 9]);
        assert_eq!(
            unread.first.map(|err| err.to_string()).as_deref(),
            Some("first")
        );
    }

    #[test]
    fn a_reading_for_keys_asks_for_no_value() {
        let reading = Reading::keys();
        assert!(!reading.values);
        (reading.observe)(&ColdRead::Rotated, Instant::now());
    }
}
