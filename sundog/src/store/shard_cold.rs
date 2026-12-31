//! The spill tier's fingerprint layout on a [`Shard`]: reading a key that
//! only cold rows can hold, off the stripe lock behind the tier's read
//! semaphore, and the existence check that needs the disk.
//!
//! A read accepts what it read off-lock only if a second look under the
//! stripe lock finds the same candidate rows and no slab entry or tombstone.
//! After [`SPILL_READ_ROUNDS`](super::shard_spill::SPILL_READ_ROUNDS) lost
//! rounds, [`Shard::read_cold_locked`] reads under the stripe read lock.

use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::engine::{
    Candidate, ColdHit, ColdRead, LockedRead, SpilledLookup, judge_candidate, read_cold_blocking,
};
use super::shard_spill::SpilledRead;
use super::spill::{SpillTier, Unreadable};
use super::{Origin, Shard, SpillRead, encode_key, engine};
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
