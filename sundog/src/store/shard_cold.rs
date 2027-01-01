//! The spill tier's fingerprint layout on a [`Shard`]: reading a key that
//! only cold rows can hold, off the stripe lock behind the tier's read
//! semaphore, and the existence check that needs the disk.
//!
//! A read accepts what it read off-lock only if a second look under the
//! stripe lock finds the same candidate rows and no slab entry or tombstone.
//! After [`SPILL_READ_ROUNDS`](super::shard_spill::SPILL_READ_ROUNDS) lost
//! rounds, [`Shard::read_cold_locked`] reads under the stripe read lock.
//!
//! A listing names the keys behind many rows at once: [`read_cold`] reads them
//! on blocking threads, in batches of at most [`COLD_READ_BATCH_BYTES`]. A
//! state transfer ([`cold_snapshot`]) and a pull by hash read their rows the
//! same way, keeping the values. An answer to named keys
//! ([`Shard::cold_records`]) reads in the same batches and looks each key up
//! again, as a point read does.

use std::collections::HashSet;
use std::hash::Hash;
use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::task::JoinError;

use super::engine::{
    Candidate, ColdHit, ColdRead, Engine, Lapsed, ListedPass, LockedRead, LockedRecord, Reading,
    SpilledLookup, SpilledPointer, Unread, judge_candidate, read_cold_blocking,
};
use super::shard_serve::{keys_without_record, read_for_snapshot, read_spilled_batch};
use super::shard_spill::{SPILL_READ_ROUNDS, SpilledRead};
use super::spill::{SpillTier, Unreadable};
use super::{BucketPart, KeyVersion, Origin, PartId, Shard, SpillRead, encode_key, engine};
use crate::hlc::Hlc;
use crate::ownership::{OwnershipView, ResidencySet};
use crate::wire::WireRecord;

/// One candidate row's read, its value decoded, counted.
enum ColdAt<V> {
    /// The record holds the key: its version, value and value bytes.
    Match(Hlc, V, Bytes),
    /// The record holds another key with the same hash.
    Collision,
    /// The record cannot be used.
    Damaged(Unreadable),
    /// The read failed.
    Failed,
    /// The record rotated out before the read.
    Rotated,
}

impl<V> ColdAt<V> {
    /// The same outcome with no decoded value, for a caller that sends the
    /// value bytes.
    fn without_value(self) -> ColdAt<()> {
        match self {
            Self::Match(ver, _, encoded) => ColdAt::Match(ver, (), encoded),
            Self::Collision => ColdAt::Collision,
            Self::Damaged(why) => ColdAt::Damaged(why),
            Self::Failed => ColdAt::Failed,
            Self::Rotated => ColdAt::Rotated,
        }
    }
}

/// What the reads of one round of candidate rows found.
struct ColdRound<V> {
    /// The row holding the key, with its version, value and value bytes.
    found: Option<(ColdHit, Hlc, V, Bytes)>,
    /// The rows whose records cannot be used.
    damaged: Vec<(ColdHit, Unreadable)>,
    /// Whether a read failed.
    failed: bool,
    /// Whether a record rotated out before its read.
    rotated: bool,
}

impl<V> ColdRound<V> {
    /// A round that has read nothing.
    fn new() -> Self {
        Self {
            found: None,
            damaged: Vec::new(),
            failed: false,
            rotated: false,
        }
    }

    /// Takes `hit`'s read in, and says whether it ends the round: the key is
    /// found, or a rotation loses the round.
    fn note(&mut self, hit: ColdHit, at: ColdAt<V>) -> bool {
        match at {
            ColdAt::Match(ver, value, encoded) => {
                self.found = Some((hit, ver, value, encoded));
                true
            }
            ColdAt::Damaged(why) => {
                self.damaged.push((hit, why));
                false
            }
            ColdAt::Failed => {
                self.failed = true;
                false
            }
            ColdAt::Rotated => {
                self.rotated = true;
                true
            }
            ColdAt::Collision => false,
        }
    }
}

impl<K, V> Shard<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Logs a write refused because the stored record of its key cannot be
    /// read: the first one at `warn`, every later one at `debug`.
    pub(super) fn log_unreadable_refusal(&self, origin: &Origin) {
        if self.unreadable_warned.swap(true, Ordering::Relaxed) {
            tracing::debug!(
                cache = %self.name,
                ?origin,
                "sundog spill: a write is not stored: the stored record cannot be read"
            );
        } else {
            tracing::warn!(
                cache = %self.name,
                ?origin,
                "sundog spill: a write is not stored because the record of the stored value \
                 cannot be read, so the two cannot be ordered. A sender that keeps the record \
                 sends it again"
            );
        }
    }

    /// The bucket listings of `listed` with their cold keys read in, and the
    /// buckets with a row that cannot be read ([`list_cold`]).
    pub(super) async fn list_cold_buckets(
        &self,
        listed: Vec<(u16, Vec<KeyVersion>, Vec<ColdHit>)>,
        now_ms: u64,
        usage: ColdUse,
    ) -> (Vec<(u16, Vec<KeyVersion>)>, Vec<u16>) {
        list_cold(
            Arc::clone(&self.engine),
            self.spill_read.get().cloned(),
            &self.name,
            listed,
            now_ms,
            usage,
            |hash| PartId::from_hash(hash).bucket(),
        )
        .await
    }

    /// [`Shard::list_cold_buckets`] at part granularity.
    pub(super) async fn list_cold_parts(
        &self,
        listed: Vec<(BucketPart, Vec<KeyVersion>, Vec<ColdHit>)>,
        now_ms: u64,
        usage: ColdUse,
    ) -> (Vec<(BucketPart, Vec<KeyVersion>)>, Vec<BucketPart>) {
        list_cold(
            Arc::clone(&self.engine),
            self.spill_read.get().cloned(),
            &self.name,
            listed,
            now_ms,
            usage,
            |hash| {
                let part = PartId::from_hash(hash);
                BucketPart {
                    bucket: part.bucket(),
                    part: part.part(),
                }
            },
        )
        .await
    }

    /// [`Shard::contains_key`] in the fingerprint layout: what RAM settles is
    /// answered at once, and a key only a cold row can hold has its record
    /// read on a blocking thread. `None` in the classic layout and for a key
    /// that does not encode, so the caller asks the engine itself.
    pub(super) async fn contains_cold_key(&self, key: &K) -> Option<bool> {
        if !self.engine.is_cold_layout() {
            return None;
        }
        let key_bytes = encode_key(key).ok()?;
        let hash = engine::hash_key_bytes(key_bytes.as_ref());
        let now_ms = self.now_ms();
        if let Some(found) = self
            .engine
            .contains_key_in_ram(key_bytes.as_ref(), hash, now_ms)
        {
            return Some(found);
        }
        let engine = Arc::clone(&self.engine);
        let key = key.clone();
        Some(
            tokio::task::spawn_blocking(move || engine.contains_key(&key, now_ms))
                .await
                .unwrap_or(false),
        )
    }

    /// Reads `hits`, the candidate rows a lookup of `key_bytes` found, one at
    /// a time behind the tier's read semaphore, and looks the key up again.
    /// `None` when that second look differs or a record rotated out, so the
    /// reads answer nothing and the caller starts over. A record that cannot
    /// be used drops its row.
    pub(super) async fn read_cold_hits(
        &self,
        spill_read: &SpillRead,
        tier: &Arc<SpillTier>,
        key_bytes: &[u8],
        hash: u64,
        hits: Vec<ColdHit>,
    ) -> Option<SpilledRead<V>> {
        let mut round = ColdRound::new();
        for &hit in &hits {
            let at = self.read_cold_at(spill_read, tier, key_bytes, hit).await;
            if round.note(hit, at) {
                break;
            }
        }
        self.engine.run_probe_hook(false);
        let again = self.engine.spilled_loc(key_bytes, hash, self.now_ms());
        let current = !round.rotated && again == SpilledLookup::Cold(hits);
        self.drop_damaged_rows(key_bytes, hash, &round.damaged);
        current.then(|| self.answer_cold(hash, round))
    }

    /// One disk read of the record of `hit` behind the tier's read semaphore,
    /// counted in the spill read metrics unless it holds another key.
    async fn read_cold_at(
        &self,
        spill_read: &SpillRead,
        tier: &Arc<SpillTier>,
        key_bytes: &[u8],
        hit: ColdHit,
    ) -> ColdAt<V> {
        let tier = Arc::clone(tier);
        let started = std::time::Instant::now();
        let Ok(permit) = Arc::clone(&spill_read.semaphore).acquire_owned().await else {
            return ColdAt::Failed;
        };
        #[cfg(test)]
        let engine = Arc::clone(&self.engine);
        let read = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            #[cfg(test)]
            engine.debug_note_read_thread();
            read_cold_blocking::<V>(&tier, &hit, false)
        })
        .await
        .unwrap_or(ColdRead::Failed);
        count_cold_read(spill_read, started, judge_candidate(read, key_bytes))
    }

    /// The round that ends a read which keeps losing: the records are read on
    /// a blocking thread holding the stripe read lock, where a live row is
    /// neither killed nor rotated away.
    pub(super) async fn read_cold_locked(
        &self,
        spill_read: &SpillRead,
        tier: &Arc<SpillTier>,
        key_bytes: &[u8],
        hash: u64,
    ) -> SpilledRead<V> {
        let Ok(permit) = Arc::clone(&spill_read.semaphore).acquire_owned().await else {
            return SpilledRead::Unreadable;
        };
        let started = std::time::Instant::now();
        let engine = Arc::clone(&self.engine);
        let tier = Arc::clone(tier);
        let key = Bytes::copy_from_slice(key_bytes);
        let now_ms = self.now_ms();
        let read = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            engine.read_spilled_locked(&tier, &key, hash, now_ms)
        })
        .await;
        let reads = match read {
            Ok(LockedRead::Read(reads)) => reads,
            Ok(LockedRead::Resident) => return SpilledRead::Resident,
            Ok(LockedRead::Absent) => return SpilledRead::Absent,
            Err(_join_err) => return SpilledRead::Unreadable,
        };
        let mut round = ColdRound::new();
        for (hit, read) in reads {
            let at = count_cold_read(spill_read, started, judge_candidate(read, key_bytes));
            let _ = round.note(hit, at);
        }
        self.drop_damaged_rows(key_bytes, hash, &round.damaged);
        if round.rotated {
            return SpilledRead::Unreadable;
        }
        self.answer_cold(hash, round)
    }

    /// Drops each row of `damaged`, or the keyed entry at its place, found
    /// while reading `key_bytes`.
    fn drop_damaged_rows(&self, key_bytes: &[u8], hash: u64, damaged: &[(ColdHit, Unreadable)]) {
        for &(hit, why) in damaged {
            self.engine
                .drop_unreadable_spilled(key_bytes, hash, hit.loc, why);
        }
    }

    /// What a round no write or rotation overtook answers: the value of the
    /// row that holds the key, whose idle clock restarts;
    /// [`SpilledRead::Unreadable`] with no match and a candidate that could
    /// not be read; [`SpilledRead::Absent`] when every candidate holds
    /// another key.
    fn answer_cold(&self, hash: u64, round: ColdRound<V>) -> SpilledRead<V> {
        match round.found {
            Some((hit, ver, value, encoded)) => {
                self.engine.touch_row(hit.loc, hash, self.now_ms());
                SpilledRead::Read(ver, value, encoded)
            }
            None if round.failed || !round.damaged.is_empty() => SpilledRead::Unreadable,
            None => SpilledRead::Absent,
        }
    }
}

/// What one key's candidate reads found, with the rows the lookup found.
struct KeyRead {
    key: Bytes,
    hits: Vec<ColdHit>,
    round: ColdRound<()>,
    /// The I/O error of a failed read.
    error: Option<io::Error>,
}

/// The record a matching candidate answers its key with.
fn record_of(key: Bytes, found: (ColdHit, Hlc, (), Bytes)) -> WireRecord {
    let (hit, ver, (), encoded) = found;
    WireRecord {
        key,
        value: Some(encoded),
        ver,
        expires_at_ms: hit.expires_at_ms,
    }
}

/// The keys an answer to named keys could not read, and the I/O errors among
/// them.
#[derive(Default)]
struct UnreadKeys {
    keys: Vec<Bytes>,
    failed: usize,
    first: Option<io::Error>,
}

impl UnreadKeys {
    /// Keeps `key`, whose candidates no read could answer for, with the error
    /// of its failed read.
    fn note(&mut self, key: Bytes, error: Option<io::Error>) {
        self.keys.push(key);
        if let Some(error) = error {
            self.failed += 1;
            self.first.get_or_insert(error);
        }
    }

    /// Logs one warning for the failed reads, and none with no such read.
    fn warn(&self, cache: &str) {
        if let Some(error) = &self.first {
            tracing::warn!(
                %cache,
                keys = self.failed,
                %error,
                "sundog spill: anti-entropy/snapshot read failed"
            );
        }
    }
}

impl<K, V> Shard<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// The records of `keys` in the fingerprint layout, and the keys among
    /// them it could not read. `view` is the record view RAM entries are read
    /// under, and `wanted` says by its deadline whether a spilled entry's
    /// value is read. Nothing here promotes or counts as an access.
    ///
    /// Each key's candidate rows are read on a blocking thread and the key
    /// looked up again, as [`Shard::read_cold_hits`] does, and a key that
    /// keeps moving is read under its stripe read lock. A key is unreadable
    /// when no candidate holds it and one could not be read.
    pub(super) async fn cold_records(
        &self,
        keys: Vec<Bytes>,
        now_ms: u64,
        view: Lapsed,
        wanted: impl Fn(Option<u64>) -> bool + Copy + Send + 'static,
    ) -> (Vec<WireRecord>, Vec<Bytes>) {
        let mut records = Vec::new();
        let mut keyed = Vec::new();
        let mut unread = UnreadKeys::default();
        let mut pending = keys;
        for _ in 0..SPILL_READ_ROUNDS {
            if pending.is_empty() {
                break;
            }
            let mut looked = self.engine.cold_lookups(&pending, now_ms, view);
            records.append(&mut looked.records);
            keyed.append(&mut looked.keyed);
            looked
                .cold
                .retain(|(_, hits)| hits.iter().any(|hit| wanted(hit.expires_at_ms)));
            pending = Vec::new();
            for batch in key_batches(looked.cold) {
                let asked: Vec<Bytes> = batch.iter().map(|(key, _)| key.clone()).collect();
                let Some(reads) = self.read_keys(batch, wanted).await else {
                    for key in asked {
                        unread.note(key, None);
                    }
                    continue;
                };
                for read in reads {
                    self.settle_key_read(read, now_ms, &mut records, &mut pending, &mut unread);
                }
            }
        }
        for key in pending {
            self.read_key_locked(
                key,
                now_ms,
                view,
                wanted,
                &mut records,
                &mut keyed,
                &mut unread,
            )
            .await;
        }
        unread.warn(&self.name);
        let mut unreadable = unread.keys;
        keyed.retain(|pointer| wanted(pointer.2));
        if !keyed.is_empty() {
            let mut asked: Vec<Bytes> = keyed.iter().map(|pointer| pointer.0.clone()).collect();
            records = self.with_spilled_reads(records, keyed).await;
            keys_without_record(&mut asked, &records);
            unreadable.append(&mut asked);
        }
        (records, unreadable)
    }

    /// Reads the candidate rows of each key of `batch`, up to the first that
    /// holds it, behind one permit on a blocking thread, each read counted in
    /// the spill read metrics unless it holds another key. `None` with no
    /// tier, or no permit.
    async fn read_keys(
        &self,
        batch: Vec<(Bytes, Vec<ColdHit>)>,
        wanted: impl Fn(Option<u64>) -> bool + Send + 'static,
    ) -> Option<Vec<KeyRead>> {
        let spill_read = self.spill_read.get()?.clone();
        let permit = Arc::clone(&spill_read.semaphore)
            .acquire_owned()
            .await
            .ok()?;
        let engine = Arc::clone(&self.engine);
        finished(
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                batch
                    .into_iter()
                    .map(|(key, hits)| {
                        let mut round = ColdRound::new();
                        let mut error = None;
                        for &hit in hits.iter().filter(|hit| wanted(hit.expires_at_ms)) {
                            let started = Instant::now();
                            let (read, failed) = engine.read_record_for(&hit, false);
                            error = error.or(failed);
                            let at = count_cold_read::<V>(
                                &spill_read,
                                started,
                                judge_candidate(read, &key),
                            );
                            if round.note(hit, at.without_value()) {
                                break;
                            }
                        }
                        KeyRead {
                            key,
                            hits,
                            round,
                            error,
                        }
                    })
                    .collect()
            })
            .await,
        )
    }

    /// Looks the key of `read` up again. An unchanged lookup answers: with the
    /// record found, or as unreadable where a candidate could not be read. A
    /// changed one, or a rotated record, puts the key back in `pending`.
    fn settle_key_read(
        &self,
        read: KeyRead,
        now_ms: u64,
        records: &mut Vec<WireRecord>,
        pending: &mut Vec<Bytes>,
        unread: &mut UnreadKeys,
    ) {
        let KeyRead {
            key,
            hits,
            round,
            error,
        } = read;
        let hash = engine::hash_key_bytes(&key);
        self.engine.run_probe_hook(false);
        let current = !round.rotated
            && self.engine.spilled_loc(&key, hash, now_ms) == SpilledLookup::Cold(hits);
        self.drop_damaged_rows(&key, hash, &round.damaged);
        if !current {
            pending.push(key);
        } else if let Some(found) = round.found {
            records.push(record_of(key, found));
        } else if round.failed || !round.damaged.is_empty() {
            unread.note(key, error);
        }
    }

    /// The round that ends an answer which keeps losing for `key`: looks it up
    /// and reads its rows on a blocking thread holding the stripe read lock,
    /// where a live row is neither killed nor rotated away.
    #[allow(
        clippy::too_many_arguments,
        reason = "the key, how it is read and the three places its answer can go"
    )]
    async fn read_key_locked(
        &self,
        key: Bytes,
        now_ms: u64,
        view: Lapsed,
        wanted: impl Fn(Option<u64>) -> bool + Send + 'static,
        records: &mut Vec<WireRecord>,
        keyed: &mut Vec<SpilledPointer>,
        unread: &mut UnreadKeys,
    ) {
        let Some(spill_read) = self.spill_read.get() else {
            return unread.note(key, None);
        };
        let Ok(permit) = Arc::clone(&spill_read.semaphore).acquire_owned().await else {
            return unread.note(key, None);
        };
        let engine = Arc::clone(&self.engine);
        let asked = key.clone();
        let looked = finished(
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                engine.read_record_locked(&asked, now_ms, view, |hit| wanted(hit.expires_at_ms))
            })
            .await,
        );
        match looked {
            None => unread.note(key, None),
            Some(LockedRecord::Ram(record)) => records.extend(record),
            Some(LockedRecord::Keyed(pointer)) => keyed.push(pointer),
            Some(LockedRecord::Cold(reads)) => {
                let hash = engine::hash_key_bytes(&key);
                let mut round = ColdRound::new();
                let mut error = None;
                for read in reads {
                    error = error.or(read.error);
                    let at = count_cold_read::<V>(
                        spill_read,
                        read.started,
                        judge_candidate(read.read, &key),
                    );
                    let _ = round.note(read.hit, at.without_value());
                }
                self.drop_damaged_rows(&key, hash, &round.damaged);
                if let Some(found) = round.found {
                    records.push(record_of(key, found));
                } else if round.failed || round.rotated || !round.damaged.is_empty() {
                    unread.note(key, error);
                }
            }
        }
    }

    /// The records a peer pulling the entries of `bucket` by the hashes in
    /// `wanted` is sent in the fingerprint layout: the tombstones and resident
    /// entries, the keyed spilled entries and every cold row with such a hash,
    /// read and verified. An entry that cannot be read is left out.
    pub(super) async fn cold_records_for_hashes(
        &self,
        bucket: u16,
        wanted: HashSet<u64>,
        now_ms: u64,
    ) -> Vec<WireRecord> {
        let (mut records, mut keyed, rows) = self.engine.hits_for_hashes(bucket, &wanted, now_ms);
        let served = read_cold(
            Arc::clone(&self.engine),
            self.spill_read.get().cloned(),
            rows,
            now_ms,
            ColdUse::Serve,
            value_record,
        )
        .await;
        served.unread.warn_failed_reads(&self.name);
        keyed.extend(served.keyed);
        let mut seen: HashSet<Bytes> = records.iter().map(|record| record.key.clone()).collect();
        extend_unseen(&mut records, &mut seen, served.items.into_iter().flatten());
        keyed.retain(|pointer| seen.insert(pointer.0.clone()));
        self.with_spilled_reads(records, keyed).await
    }
}

/// The record of an entry read with its value, `None` for a read that has no
/// value bytes to send.
fn value_record(
    key: &Bytes,
    ver: Hlc,
    expires_at_ms: Option<u64>,
    value: Option<&Bytes>,
) -> Option<WireRecord> {
    value.map(|value| WireRecord {
        key: key.clone(),
        value: Some(value.clone()),
        ver,
        expires_at_ms,
    })
}

/// Appends each of `more` to `records` whose key is not in `seen`, and notes
/// its key there.
fn extend_unseen(
    records: &mut Vec<WireRecord>,
    seen: &mut HashSet<Bytes>,
    more: impl IntoIterator<Item = WireRecord>,
) {
    records.extend(
        more.into_iter()
            .filter(|record| seen.insert(record.key.clone())),
    );
}

/// What a state transfer of the fingerprint layout sends, and how many entries
/// it does not vouch for: rows a read found damaged, plus entries still held
/// after two reads. `residency` filters the entries before any is read, as it
/// filters the records sent.
///
/// A row the first read cannot read has its hash looked up again, and what is
/// held there is read once more. A keyed entry is read as `read_for_snapshot`
/// reads one.
pub(super) async fn cold_snapshot<K, V>(
    engine: Arc<Engine<K, V>>,
    reader: Option<SpillRead>,
    cache: &str,
    residency: Option<&(Arc<OwnershipView>, Arc<ResidencySet>)>,
    now_ms: u64,
) -> (Vec<WireRecord>, usize)
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let (mut records, mut keyed, mut rows) = engine.snapshot_records_and_cold(now_ms);
    if let Some(residency) = residency {
        keyed.retain(|pointer| {
            Shard::<K, V>::is_resident_part(residency, PartId::of_key(pointer.0.as_ref()))
        });
        rows.retain(|hit| Shard::<K, V>::is_resident_part(residency, PartId::from_hash(hit.hash)));
    }
    let mut seen: HashSet<Bytes> = records.iter().map(|record| record.key.clone()).collect();
    let first = read_cold(
        Arc::clone(&engine),
        reader.clone(),
        rows,
        now_ms,
        ColdUse::Serve,
        value_record,
    )
    .await;
    first.unread.warn_failed_reads(cache);
    keyed.extend(first.keyed);
    extend_unseen(&mut records, &mut seen, first.items.into_iter().flatten());
    let mut gap = first.dropped;
    let again = first.unread.hashes();
    if !again.is_empty() {
        let mut resident = Vec::new();
        let rows = engine.resolve_moved(
            &again,
            now_ms,
            true,
            &mut keyed,
            &mut |key, ver, expires, value| {
                resident.extend(value_record(&key, ver, expires, value.as_ref()));
            },
        );
        extend_unseen(&mut records, &mut seen, resident);
        let second = read_cold(
            Arc::clone(&engine),
            reader.clone(),
            rows,
            now_ms,
            ColdUse::Serve,
            value_record,
        )
        .await;
        second.unread.warn_failed_reads(cache);
        keyed.extend(second.keyed);
        extend_unseen(&mut records, &mut seen, second.items.into_iter().flatten());
        gap += second.dropped;
        gap += usize::try_from(second.unread.keys()).unwrap_or(usize::MAX);
    }
    keyed.retain(|pointer| seen.insert(pointer.0.clone()));
    if !keyed.is_empty() {
        let engine = engine.as_ref();
        let reader = reader.as_ref();
        let (read, unanswered) = read_for_snapshot(
            keyed,
            |pointer: &SpilledPointer| pointer.0.clone(),
            |keys| engine.records_for_or_spilled(keys, now_ms),
            move |pointers| read_spilled_batch(engine, reader, cache, pointers),
        )
        .await;
        records.extend(read);
        gap += unanswered;
    }
    (records, gap)
}

/// Decodes a matching record's value and counts the read's outcome in
/// `sundog_spill_reads_total`. A read of another key is not counted.
fn count_cold_read<V: DeserializeOwned>(
    spill_read: &SpillRead,
    started: std::time::Instant,
    candidate: Candidate,
) -> ColdAt<V> {
    match candidate {
        Candidate::Match(ver, Some(encoded)) => {
            if let Ok(value) = postcard::from_bytes::<V>(&encoded) {
                spill_read.finish(&spill_read.reads_hit, started);
                ColdAt::Match(ver, value, encoded)
            } else {
                spill_read.finish(&spill_read.reads_corrupt, started);
                ColdAt::Damaged(Unreadable::Undecodable)
            }
        }
        // A record with no value bytes has nothing to answer a value read.
        Candidate::Match(_, None) | Candidate::Failed => {
            spill_read.finish(&spill_read.reads_io_error, started);
            ColdAt::Failed
        }
        Candidate::Collision => ColdAt::Collision,
        Candidate::Damaged(why) => {
            spill_read.finish(&spill_read.reads_corrupt, started);
            ColdAt::Damaged(why)
        }
        Candidate::Rotated => {
            spill_read.finish(&spill_read.reads_stale, started);
            ColdAt::Rotated
        }
    }
}

/// Counts in `sundog_spill_reads_total` one read of a row's record that names
/// its own key, as a state transfer's and a pull by hash's do.
fn count_outcome(spill_read: &SpillRead, read: &ColdRead, started: Instant) {
    let outcome = match read {
        ColdRead::Record { .. } => &spill_read.reads_hit,
        ColdRead::Damaged(_) => &spill_read.reads_corrupt,
        ColdRead::Failed => &spill_read.reads_io_error,
        ColdRead::Rotated => &spill_read.reads_stale,
    };
    spill_read.finish(outcome, started);
}

/// What a [`read_cold`] reads its rows for, which decides whether it takes
/// the values and which of its reads `sundog_spill_reads_total` counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ColdUse {
    /// The values are sent on, and each read counts.
    Serve,
    /// Keys and versions alone, for an anti-entropy listing: no read counts.
    Listing,
    /// Keys and versions alone, for the listing a state transfer's donor
    /// serves from. The read of a value that follows counts each key listed,
    /// so only a read that yields no record counts here. A row such a listing
    /// cannot read is looked up and read once more, as the value read does.
    DonorListing,
}

impl ColdUse {
    /// Whether the values are read.
    const fn values(self) -> bool {
        matches!(self, Self::Serve)
    }

    /// Whether a read that found `read` counts. Pure; unit tested directly.
    const fn counts(self, read: &ColdRead) -> bool {
        match self {
            Self::Serve => true,
            Self::Listing => false,
            Self::DonorListing => !matches!(read, ColdRead::Record { .. }),
        }
    }
}

/// The observer of a pass of [`read_cold`]: counts in `reader`'s metrics each
/// read that `usage` counts, and none with no reader.
fn observer(reader: Option<&SpillRead>, usage: ColdUse) -> impl Fn(&ColdRead, Instant) + '_ {
    move |read, started| {
        if let Some(reader) = reader
            && usage.counts(read)
        {
            count_outcome(reader, read, started);
        }
    }
}

/// The record bytes ([`SpillLoc::len`](super::spill::SpillLoc)) one batch of
/// cold reads takes at most; a batch holds at least one row, or one key.
const COLD_READ_BATCH_BYTES: u64 = 1 << 20;

/// `items` in the order `place` gives their records on disk, cut into batches
/// of at most [`COLD_READ_BATCH_BYTES`] of records, as `len` counts them, and
/// at least one item. Pure; unit tested directly.
fn batched<T>(
    mut items: Vec<T>,
    place: impl Fn(&T) -> (u32, u32),
    len: impl Fn(&T) -> u64,
) -> Vec<Vec<T>> {
    items.sort_unstable_by_key(place);
    let mut batches: Vec<Vec<T>> = Vec::new();
    let mut bytes = 0;
    for item in items {
        let len = len(&item);
        match batches.last_mut() {
            Some(batch) if bytes + len <= COLD_READ_BATCH_BYTES => {
                batch.push(item);
                bytes += len;
            }
            _ => {
                batches.push(vec![item]);
                bytes = len;
            }
        }
    }
    batches
}

/// [`batched`] over candidate rows.
fn cold_batches(hits: Vec<ColdHit>) -> Vec<Vec<ColdHit>> {
    batched(
        hits,
        |hit| (hit.loc.region, hit.loc.offset),
        |hit| u64::from(hit.loc.len),
    )
}

/// [`batched`] over keys with their candidate rows, placed by the first.
fn key_batches(lookups: Vec<(Bytes, Vec<ColdHit>)>) -> Vec<Vec<(Bytes, Vec<ColdHit>)>> {
    batched(
        lookups,
        |(_, hits)| {
            hits.first()
                .map_or((0, 0), |hit| (hit.loc.region, hit.loc.offset))
        },
        |(_, hits)| hits.iter().map(|hit| u64::from(hit.loc.len)).sum(),
    )
}

/// What [`read_cold`] has taken so far: one `T` per key.
struct Taken<T> {
    seen: HashSet<Bytes>,
    out: Vec<T>,
}

impl<T> Taken<T> {
    /// Keeps `item` for `key` unless one is kept for it already.
    fn take(&mut self, key: Bytes, item: T) {
        if self.seen.insert(key) {
            self.out.push(item);
        }
    }
}

/// What [`read_cold`] made of the rows it was given.
pub(super) struct ColdServed<T> {
    /// What `project` made of each key, once per key.
    pub(super) items: Vec<T>,
    /// The keyed entries found while looking a moved hash up, which a value
    /// read leaves to the caller.
    pub(super) keyed: Vec<SpilledPointer>,
    /// The rows that stay and could not be read.
    pub(super) unread: Unread,
    /// How many damaged rows the reads dropped.
    pub(super) dropped: usize,
}

/// Reads the records behind `hits` on blocking threads and returns what
/// `project` makes of each key. `project` is given the key, version, deadline
/// and, where the read has them, value bytes, and copies what it keeps, so
/// each record's bytes are dropped as the next is read. One permit of
/// `reader`'s semaphore covers each batch.
///
/// Under [`ColdUse::Serve`] the caller sends what it reads: a value that does
/// not decode as `V` is damaged, a keyed entry is handed back to be read, and
/// nothing is read without a permit. `usage` says which reads are counted in
/// the spill read metrics.
///
/// A record that cannot be used drops its row. A row that rotated out before
/// its read has its hash looked up again, and after [`SPILL_READ_ROUNDS`] such
/// rounds the last one reads under the stripe read lock. The rows that cannot
/// be read are the caller's to report.
pub(super) async fn read_cold<K, V, T>(
    engine: Arc<Engine<K, V>>,
    reader: Option<SpillRead>,
    hits: Vec<ColdHit>,
    now_ms: u64,
    usage: ColdUse,
    project: impl Fn(&Bytes, Hlc, Option<u64>, Option<&Bytes>) -> T + Send + Sync + 'static,
) -> ColdServed<T>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    T: Send + 'static,
{
    let values = usage.values();
    let project = Arc::new(project);
    let mut taken = Taken {
        seen: HashSet::new(),
        out: Vec::with_capacity(hits.len()),
    };
    let mut keyed = Vec::new();
    let mut unread = Unread::default();
    let mut dropped = 0;
    let mut pending = hits;
    for round in 1..=SPILL_READ_ROUNDS {
        let mut moved = Vec::new();
        for batch in cold_batches(std::mem::take(&mut pending)) {
            let engine = Arc::clone(&engine);
            let project = Arc::clone(&project);
            let counter = reader.clone();
            let pass = read_batch(reader.as_ref(), taken, move |taken, permitted| {
                if values && !permitted {
                    let mut pass = ListedPass::default();
                    for hit in &batch {
                        pass.unread.note(hit, None);
                    }
                    return pass;
                }
                let observe = observer(counter.as_ref(), usage);
                let reading = Reading {
                    values,
                    observe: &observe,
                };
                engine.read_listed_pass(&batch, &reading, &mut |key, ver, expires, value| {
                    let item = project(&key, ver, expires, value.as_ref());
                    taken.take(key, item);
                })
            });
            let (kept, pass) = pass.await;
            taken = kept;
            moved.extend(pass.moved);
            unread.add(pass.unread);
            keyed.extend(pass.keyed);
            dropped += pass.dropped;
        }
        if moved.is_empty() {
            break;
        }
        if round < SPILL_READ_ROUNDS {
            pending = engine.resolve_moved(
                &moved,
                now_ms,
                values,
                &mut keyed,
                &mut |key, ver, expires, value| {
                    let item = project(&key, ver, expires, value.as_ref());
                    taken.take(key, item);
                },
            );
        } else {
            let engine = Arc::clone(&engine);
            let project = Arc::clone(&project);
            let counter = reader.clone();
            let (kept, pass) = read_batch(reader.as_ref(), taken, move |taken, permitted| {
                if values && !permitted {
                    return engine.skip_listed(&moved, now_ms, &mut |key, ver, expires, value| {
                        let item = project(&key, ver, expires, value.as_ref());
                        taken.take(key, item);
                    });
                }
                let observe = observer(counter.as_ref(), usage);
                let reading = Reading {
                    values,
                    observe: &observe,
                };
                engine.read_listed_locked(
                    &moved,
                    now_ms,
                    &reading,
                    &mut |key, ver, expires, value| {
                        let item = project(&key, ver, expires, value.as_ref());
                        taken.take(key, item);
                    },
                )
            })
            .await;
            taken = kept;
            unread.add(pass.unread);
            keyed.extend(pass.keyed);
            dropped += pass.dropped;
        }
    }
    ColdServed {
        items: taken.out,
        keyed,
        unread,
        dropped,
    }
}

/// What a blocking task returned, or `None` where the runtime cancelled it as
/// it shut down. A panic of the task is resumed on the caller.
fn finished<T>(joined: Result<T, JoinError>) -> Option<T> {
    match joined {
        Ok(done) => Some(done),
        Err(err) => match err.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_cancelled) => None,
        },
    }
}

/// Runs `read` over `taken` on a blocking thread, behind one permit of
/// `reader`'s semaphore, and tells it whether it has the permit, which a
/// closed semaphore refuses. A panic in `read` is resumed on the caller. A batch
/// the runtime cancels as it shuts down yields nothing, and what was taken
/// before it is dropped with it.
async fn read_batch<T: Send + 'static>(
    reader: Option<&SpillRead>,
    mut taken: Taken<T>,
    read: impl FnOnce(&mut Taken<T>, bool) -> ListedPass + Send + 'static,
) -> (Taken<T>, ListedPass) {
    let permit = match reader {
        Some(reader) => Arc::clone(&reader.semaphore).acquire_owned().await.ok(),
        None => None,
    };
    let permitted = reader.is_none() || permit.is_some();
    let joined = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let pass = read(&mut taken, permitted);
        (taken, pass)
    })
    .await;
    finished(joined).unwrap_or_else(|| {
        let nothing = Taken {
            seen: HashSet::new(),
            out: Vec::new(),
        };
        (nothing, ListedPass::default())
    })
}

/// The listing of each group of `listed` with the keys behind its cold rows
/// read in, and the groups whose listing lacks a key because its row cannot be
/// read, ascending. `group_of` names the group a key hash belongs to, which is
/// where a key read from disk goes.
pub(super) async fn list_cold<K, V, G>(
    engine: Arc<Engine<K, V>>,
    reader: Option<SpillRead>,
    cache: &str,
    listed: Vec<(G, Vec<KeyVersion>, Vec<ColdHit>)>,
    now_ms: u64,
    usage: ColdUse,
    group_of: impl Fn(u64) -> G,
) -> (Vec<(G, Vec<KeyVersion>)>, Vec<G>)
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    G: Copy + Ord,
{
    let mut hits = Vec::new();
    let mut out: Vec<(G, Vec<KeyVersion>)> = listed
        .into_iter()
        .map(|(group, entries, rows)| {
            hits.extend(rows);
            (group, entries)
        })
        .collect();
    if hits.is_empty() {
        return (out, Vec::new());
    }
    let listing = |key: &Bytes, ver: Hlc| KeyVersion {
        key: key.clone(),
        version: ver,
    };
    let project = move |key: &Bytes, ver: Hlc, _, _: Option<&Bytes>| listing(key, ver);
    let mut served = read_cold(
        Arc::clone(&engine),
        reader.clone(),
        hits,
        now_ms,
        usage,
        project,
    )
    .await;
    let again = served.unread.hashes();
    if usage == ColdUse::DonorListing && !again.is_empty() {
        served.unread.warn(cache);
        let rows = engine.resolve_moved(
            &again,
            now_ms,
            false,
            &mut served.keyed,
            &mut |key, ver, _, _| served.items.push(listing(&key, ver)),
        );
        let second = read_cold(engine, reader, rows, now_ms, usage, project).await;
        served.items.extend(second.items);
        served.unread = second.unread;
    }
    served.unread.warn(cache);
    let mut lacking: Vec<G> = served.unread.hashes().into_iter().map(&group_of).collect();
    lacking.sort_unstable();
    lacking.dedup();
    let read = served.items;
    // A row that moved can be listed from RAM already, under another key of
    // its hash, and a second look can find a key the first one read.
    let mut held: HashSet<Bytes> = out
        .iter()
        .flat_map(|(_, entries)| entries.iter().map(|entry| entry.key.clone()))
        .collect();
    out.sort_unstable_by_key(|&(group, _)| group);
    for entry in read {
        if !held.insert(entry.key.clone()) {
            continue;
        }
        let group = group_of(engine::hash_key_bytes(&entry.key));
        if let Ok(at) = out.binary_search_by_key(&group, |&(group, _)| group) {
            out[at].1.push(entry);
        }
    }
    (out, lacking)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::spill::SpillLoc;

    fn hit(region: u32, offset: u32, len: u32) -> ColdHit {
        ColdHit {
            hash: 0,
            fingerprint: 0,
            expires_at_ms: None,
            loc: SpillLoc {
                region,
                offset,
                len,
                generation: 0,
            },
        }
    }

    #[test]
    fn cold_batches_cuts_the_records_in_disk_order_at_the_byte_limit() {
        let half = u32::try_from(COLD_READ_BATCH_BYTES / 2).expect("fits");
        let over = u32::try_from(COLD_READ_BATCH_BYTES + 1).expect("fits");
        let hits = vec![
            hit(1, 0, half),
            hit(0, half, half),
            hit(2, 0, over),
            hit(0, 0, half),
            hit(3, 0, 1),
        ];

        let places: Vec<Vec<(u32, u32)>> = cold_batches(hits)
            .into_iter()
            .map(|batch| {
                batch
                    .into_iter()
                    .map(|hit| (hit.loc.region, hit.loc.offset))
                    .collect()
            })
            .collect();

        assert_eq!(
            places,
            [
                vec![(0, 0), (0, half)],
                vec![(1, 0)],
                vec![(2, 0)],
                vec![(3, 0)],
            ]
        );
        assert_eq!(cold_batches(Vec::new()).len(), 0);
    }

    #[tokio::test]
    async fn finished_answers_nothing_for_a_cancelled_task_and_resumes_a_panic() {
        assert_eq!(finished(tokio::spawn(async { 1 }).await), Some(1));

        let task = tokio::spawn(std::future::pending::<()>());
        task.abort();
        assert_eq!(finished(task.await), None);

        let joined = tokio::spawn(async { panic!("the read panics") }).await;
        let resumed =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || finished(joined)));
        let panic = resumed.expect_err("the panic is resumed");
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"the read panics"));
    }

    #[test]
    fn key_batches_places_each_key_by_its_first_row_and_counts_all_its_rows() {
        let half = u32::try_from(COLD_READ_BATCH_BYTES / 2).expect("fits");
        let lookups = vec![
            (Bytes::from_static(b"b"), vec![hit(1, 0, half)]),
            (
                Bytes::from_static(b"a"),
                vec![hit(0, 0, half), hit(2, 0, half)],
            ),
            (Bytes::from_static(b"c"), vec![hit(1, half, half)]),
        ];

        let batches: Vec<Vec<Bytes>> = key_batches(lookups)
            .into_iter()
            .map(|batch| batch.into_iter().map(|(key, _)| key).collect())
            .collect();

        assert_eq!(batches, [vec!["a"], vec!["b", "c"]]);
    }

    #[test]
    fn a_cold_use_counts_every_served_read_and_only_a_donor_listing_s_failed_ones() {
        let read = || ColdRead::Record {
            key: Bytes::from_static(b"k"),
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: crate::node::NodeId::from(1u64),
            },
            encoded: None,
        };
        let failed = [
            ColdRead::Damaged(Unreadable::Damaged),
            ColdRead::Failed,
            ColdRead::Rotated,
        ];

        assert!(ColdUse::Serve.values());
        assert!(!ColdUse::Listing.values() && !ColdUse::DonorListing.values());
        assert!(ColdUse::Serve.counts(&read()));
        assert!(!ColdUse::Listing.counts(&read()));
        assert!(!ColdUse::DonorListing.counts(&read()));
        for found in &failed {
            assert!(ColdUse::Serve.counts(found));
            assert!(!ColdUse::Listing.counts(found));
            assert!(ColdUse::DonorListing.counts(found));
        }
    }

    #[test]
    fn value_record_sends_only_a_read_with_value_bytes() {
        let key = Bytes::from_static(b"k");
        let ver = Hlc {
            wall_ms: 1,
            logical: 0,
            node: crate::node::NodeId::from(1u64),
        };
        let value = Bytes::from_static(b"v");

        assert_eq!(value_record(&key, ver, Some(9), None), None);
        let record = value_record(&key, ver, Some(9), Some(&value)).expect("a record");
        assert_eq!(record.value, Some(value.clone()));
        assert_eq!(record.expires_at_ms, Some(9));
        let found = (hit(0, 0, 1), ver, (), value.clone());
        assert_eq!(record_of(key.clone(), found).value, Some(value));

        let mut records = vec![record];
        let mut seen = HashSet::from([key.clone()]);
        let other = value_record(&Bytes::from_static(b"o"), ver, None, Some(&records[0].key))
            .expect("a record");
        let again = records[0].clone();
        extend_unseen(&mut records, &mut seen, [again, other.clone()]);
        assert_eq!(records.len(), 2);
        assert_eq!(records[1], other);
    }

    #[test]
    fn unread_keys_counts_only_the_failed_reads_in_its_warning() {
        let mut unread = UnreadKeys::default();
        unread.note(Bytes::from_static(b"a"), None);
        unread.note(Bytes::from_static(b"b"), Some(io::Error::other("first")));
        unread.note(Bytes::from_static(b"c"), Some(io::Error::other("second")));

        assert_eq!(unread.keys.len(), 3);
        assert_eq!(unread.failed, 2);
        assert_eq!(
            unread.first.map(|err| err.to_string()).as_deref(),
            Some("first")
        );
    }

    #[test]
    fn a_read_without_its_value_keeps_its_outcome() {
        let ver = Hlc {
            wall_ms: 1,
            logical: 0,
            node: crate::node::NodeId::from(1u64),
        };
        let found: ColdAt<u8> = ColdAt::Match(ver, 3, Bytes::from_static(b"v"));
        assert!(matches!(found.without_value(), ColdAt::Match(v, (), _) if v == ver));
        let outcomes: [ColdAt<u8>; 4] = [
            ColdAt::Collision,
            ColdAt::Damaged(Unreadable::Damaged),
            ColdAt::Failed,
            ColdAt::Rotated,
        ];
        let outcomes = outcomes.map(ColdAt::without_value);
        assert!(matches!(
            outcomes,
            [
                ColdAt::Collision,
                ColdAt::Damaged(Unreadable::Damaged),
                ColdAt::Failed,
                ColdAt::Rotated
            ]
        ));
    }

    #[test]
    fn taken_keeps_one_item_per_key() {
        let mut taken = Taken {
            seen: HashSet::new(),
            out: Vec::new(),
        };
        taken.take(Bytes::from_static(b"a"), 1);
        taken.take(Bytes::from_static(b"a"), 2);
        taken.take(Bytes::from_static(b"b"), 3);
        assert_eq!(taken.out, [1, 3]);
    }
}
