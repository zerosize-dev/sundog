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
//! on blocking threads, in batches of at most [`COLD_READ_BATCH_BYTES`].

use std::collections::HashSet;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::task::JoinError;

use super::engine::{
    Candidate, ColdHit, ColdRead, Engine, ListedPass, LockedRead, SpilledLookup, Unread,
    judge_candidate, read_cold_blocking,
};
use super::shard_spill::{SPILL_READ_ROUNDS, SpilledRead};
use super::spill::{SpillTier, Unreadable};
use super::{BucketPart, KeyVersion, Origin, PartId, Shard, SpillRead, encode_key, engine};
use crate::hlc::Hlc;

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

    /// The bucket listings of `listed` with their cold keys read in
    /// ([`list_cold`]).
    pub(super) async fn list_cold_buckets(
        &self,
        listed: Vec<(u16, Vec<KeyVersion>, Vec<ColdHit>)>,
        now_ms: u64,
    ) -> Vec<(u16, Vec<KeyVersion>)> {
        list_cold(
            Arc::clone(&self.engine),
            self.spill_read.get().cloned(),
            &self.name,
            listed,
            now_ms,
            |hash| PartId::from_hash(hash).bucket(),
        )
        .await
    }

    /// [`Shard::list_cold_buckets`] at part granularity.
    pub(super) async fn list_cold_parts(
        &self,
        listed: Vec<(BucketPart, Vec<KeyVersion>, Vec<ColdHit>)>,
        now_ms: u64,
    ) -> Vec<(BucketPart, Vec<KeyVersion>)> {
        list_cold(
            Arc::clone(&self.engine),
            self.spill_read.get().cloned(),
            &self.name,
            listed,
            now_ms,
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
        let read = tokio::task::spawn_blocking(move || {
            let _permit = permit;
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

/// The record bytes ([`SpillLoc::len`](super::spill::SpillLoc)) one batch of
/// [`read_cold`] reads at most; a batch holds at least one record.
const COLD_READ_BATCH_BYTES: u64 = 1 << 20;

/// `hits` in the order of their records on disk, cut into batches of at most
/// [`COLD_READ_BATCH_BYTES`] of records and at least one. Pure; unit tested
/// directly.
fn cold_batches(mut hits: Vec<ColdHit>) -> Vec<Vec<ColdHit>> {
    hits.sort_unstable_by_key(|hit| (hit.loc.region, hit.loc.offset));
    let mut batches: Vec<Vec<ColdHit>> = Vec::new();
    let mut bytes = 0;
    for hit in hits {
        let len = u64::from(hit.loc.len);
        match batches.last_mut() {
            Some(batch) if bytes + len <= COLD_READ_BATCH_BYTES => {
                batch.push(hit);
                bytes += len;
            }
            _ => {
                batches.push(vec![hit]);
                bytes = len;
            }
        }
    }
    batches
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

/// Reads the records behind `hits` on blocking threads and returns what
/// `project` makes of each key, once per key. `project` is given the key,
/// version, deadline and, where the read has them, value bytes, and copies
/// what it keeps, so each record's bytes are dropped as the next is read. One
/// permit of `reader`'s semaphore covers each batch.
///
/// A record that cannot be used drops its row. A row that rotated out before
/// its read has its hash looked up again, and after [`SPILL_READ_ROUNDS`] such
/// rounds
/// the last one reads under the stripe read lock. Rows that cannot be read are
/// logged in one warning. None of these reads is counted in the spill read
/// metrics.
pub(super) async fn read_cold<K, V, T>(
    engine: Arc<Engine<K, V>>,
    reader: Option<SpillRead>,
    cache: &str,
    hits: Vec<ColdHit>,
    now_ms: u64,
    project: impl Fn(&Bytes, Hlc, Option<u64>, Option<&Bytes>) -> T + Send + Sync + 'static,
) -> Vec<T>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    T: Send + 'static,
{
    let project = Arc::new(project);
    let mut taken = Taken {
        seen: HashSet::new(),
        out: Vec::with_capacity(hits.len()),
    };
    let mut unread = Unread::default();
    let mut pending = hits;
    for round in 1..=SPILL_READ_ROUNDS {
        let mut moved = Vec::new();
        for batch in cold_batches(std::mem::take(&mut pending)) {
            let engine = Arc::clone(&engine);
            let project = Arc::clone(&project);
            let pass = read_batch(reader.as_ref(), taken, move |taken| {
                engine.read_listed_pass(&batch, &mut |key, ver, expires, value| {
                    let item = project(&key, ver, expires, value.as_ref());
                    taken.take(key, item);
                })
            });
            let (kept, pass) = pass.await;
            taken = kept;
            moved.extend(pass.moved);
            unread.add(pass.unread);
        }
        if moved.is_empty() {
            break;
        }
        if round < SPILL_READ_ROUNDS {
            pending = engine.resolve_moved(&moved, now_ms, &mut |key, ver, expires, value| {
                let item = project(&key, ver, expires, value.as_ref());
                taken.take(key, item);
            });
        } else {
            let engine = Arc::clone(&engine);
            let project = Arc::clone(&project);
            let (kept, pass) = read_batch(reader.as_ref(), taken, move |taken| {
                engine.read_listed_locked(&moved, now_ms, &mut |key, ver, expires, value| {
                    let item = project(&key, ver, expires, value.as_ref());
                    taken.take(key, item);
                })
            })
            .await;
            taken = kept;
            unread.add(pass.unread);
        }
    }
    unread.warn(cache);
    taken.out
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
/// `reader`'s semaphore. A panic in `read` is resumed on the caller. A batch
/// the runtime cancels as it shuts down yields nothing, and what was taken
/// before it is dropped with it.
async fn read_batch<T: Send + 'static>(
    reader: Option<&SpillRead>,
    mut taken: Taken<T>,
    read: impl FnOnce(&mut Taken<T>) -> ListedPass + Send + 'static,
) -> (Taken<T>, ListedPass) {
    let permit = match reader {
        Some(reader) => Arc::clone(&reader.semaphore).acquire_owned().await.ok(),
        None => None,
    };
    let joined = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let pass = read(&mut taken);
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
/// read in. `group_of` names the group a key hash belongs to, which is where
/// a key read from disk goes.
pub(super) async fn list_cold<K, V, G>(
    engine: Arc<Engine<K, V>>,
    reader: Option<SpillRead>,
    cache: &str,
    listed: Vec<(G, Vec<KeyVersion>, Vec<ColdHit>)>,
    now_ms: u64,
    group_of: impl Fn(u64) -> G,
) -> Vec<(G, Vec<KeyVersion>)>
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
        return out;
    }
    let read = read_cold(engine, reader, cache, hits, now_ms, |key, ver, _, _| {
        KeyVersion {
            key: key.clone(),
            version: ver,
        }
    })
    .await;
    // A row that moved can be listed from RAM already, under another key of
    // its hash.
    let held: HashSet<Bytes> = out
        .iter()
        .flat_map(|(_, entries)| entries.iter().map(|entry| entry.key.clone()))
        .collect();
    out.sort_unstable_by_key(|&(group, _)| group);
    for entry in read {
        if held.contains(&entry.key) {
            continue;
        }
        let group = group_of(engine::hash_key_bytes(&entry.key));
        if let Ok(at) = out.binary_search_by_key(&group, |&(group, _)| group) {
            out[at].1.push(entry);
        }
    }
    out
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
