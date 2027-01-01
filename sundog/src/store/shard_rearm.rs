//! Rearming an entry's lifetime: `expire`, `touch`, `persist`, `ttl_of` and the local rearm
//! they share.

use std::hash::Hash;
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

#[cfg(feature = "spill")]
use super::shard_spill::{SPILL_READ_ROUNDS, SpilledRead};
use super::{
    Incoming, Lifetime, LocalRearm, Origin, PartId, Shard, ShardOps, Ttl, encode_key, engine,
    rearmed_version,
};
use crate::error::{CacheError, CodecError};
use crate::explain::{LocalRead, Residency};
use crate::hlc::Hlc;
use crate::verdict::{self, CopyRead};
use crate::wire::WireRecord;

/// What a re-arm answers when this node has no value to work from: a key
/// spilled here that cannot be read (`unreadable`) is
/// [`LocalRearm::Unreadable`] under every residency, and otherwise the
/// [`verdict::local_verdict`] of a miss decides between
/// [`LocalRearm::Absent`] and [`LocalRearm::NotHeld`]. Pure; unit tested
/// directly.
pub(super) const fn rearm_without_base(residency: &Residency, unreadable: bool) -> LocalRearm {
    if unreadable {
        return LocalRearm::Unreadable;
    }
    match verdict::local_verdict(residency, false) {
        LocalRead::Miss => LocalRearm::Absent,
        _ => LocalRearm::NotHeld,
    }
}

#[allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    reason = "most methods here keep async fn even though this backend never awaits"
)]
impl<K, V> Shard<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Gives `key`'s live entry a lifespan of `ttl` from now and keeps its
    /// value. The write re-puts the value this shard holds, stamped as its
    /// successor: a write or remove stamped in a later millisecond than that
    /// value supersedes it. A spilled entry's value is read back from disk
    /// first, with one more look if the read fails. Returns whether a live
    /// entry this shard can read was here: an unreadable one answers `false`.
    /// A `Mode::Distributed` shard also answers `false` for a key in a part it
    /// does not own or does not trust, even if it holds a copy. In these
    /// cases, for a key a cold part does not hold and for an unreadable entry,
    /// `Cache::expire` on a `Mode::Distributed` cache asks the other owners.
    /// Under a merging resolver the resolver sets the re-put record's
    /// expiry: the shipped `crdt` resolvers keep the later of the two
    /// deadlines, so `expire` extends a deadline and never shortens it.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if `key` fails to encode or the stored
    /// value fails to decode.
    pub async fn expire(&self, key: &K, ttl: Duration) -> Result<bool, CacheError> {
        let rearmed = self.rearm_local(key, Lifetime::For(ttl)).await?;
        Ok(rearmed == LocalRearm::Rearmed)
    }

    /// [`Shard::expire`] with the shard's default TTL: the entry's lifespan
    /// restarts from now, and on a shard with no default it stops expiring.
    /// Under a merging resolver the deadline moves only when the new one is
    /// later, as [`Shard::expire`] describes.
    ///
    /// # Errors
    ///
    /// As [`Shard::expire`].
    pub async fn touch(&self, key: &K) -> Result<bool, CacheError> {
        let rearmed = self.rearm_local(key, Lifetime::Default).await?;
        Ok(rearmed == LocalRearm::Rearmed)
    }

    /// [`Shard::expire`] with no lifespan: the entry stops expiring. Under a
    /// merging resolver the deadline stays, as [`Shard::expire`] describes.
    ///
    /// # Errors
    ///
    /// As [`Shard::expire`].
    pub async fn persist(&self, key: &K) -> Result<bool, CacheError> {
        let rearmed = self.rearm_local(key, Lifetime::Unbounded).await?;
        Ok(rearmed == LocalRearm::Rearmed)
    }

    /// The remaining lifetime of `key`'s live entry in this shard, resident
    /// or spilled, with no recency touch and no disk read, except under the
    /// spill tier's fingerprint index, where the record of a key spilled
    /// without one is read on the calling thread, and a record that cannot be
    /// read answers `None`. `None` also when no live entry is here, an entry
    /// idle past `tti` included. The lifetime
    /// is the TTL's alone: a `tti` idle timeout that ends the entry sooner
    /// is not reflected.
    #[must_use]
    pub fn ttl_of(&self, key: &K) -> Option<Ttl> {
        let key_bytes = encode_key(key).ok()?;
        let hash = engine::hash_key_bytes(key_bytes.as_ref());
        self.engine.ttl_of(key_bytes.as_ref(), hash, self.now_ms())
    }

    /// The absolute expiry `lifetime` stamps now on a re-arm of a record
    /// stamped `base_wall_ms`.
    fn deadline_for(&self, base_wall_ms: u64, lifetime: Lifetime) -> Option<u64> {
        match lifetime {
            Lifetime::For(ttl) => self.expiry_for(base_wall_ms, Some(ttl)),
            Lifetime::Default => self.expiry_for(base_wall_ms, None),
            Lifetime::Unbounded => None,
        }
    }

    /// Re-arms `key`'s entry from this shard's own copy: reads the live
    /// value, resident or spilled, and applies it back with `lifetime`'s
    /// deadline at [`rearmed_version`], only while the entry is still at
    /// the version read. An entry that moves on in between has taken a
    /// write stamped after the read, which supersedes the re-arm anyway, so
    /// that still counts as [`LocalRearm::Rearmed`]. A spilled entry whose
    /// read fails is looked at once more, and the second look is judged by
    /// [`verdict::after_unreadable`].
    pub(crate) async fn rearm_local(
        &self,
        key: &K,
        lifetime: Lifetime,
    ) -> Result<LocalRearm, CacheError> {
        let key_bytes = encode_key(key)?;
        let hash = engine::hash_key_bytes(key_bytes.as_ref());
        let part = PartId::of_key(key_bytes.as_ref());
        if !verdict::reads_local(&self.current_residency(part)) {
            return Ok(LocalRearm::NotHeld);
        }
        self.wait_for_fan_out_room().await;
        // Read again past the wait and before the record, so the decision
        // sees ownership as it is now, and a pull landing during the read
        // cannot clear a cold mark the decision then trusts.
        let residency = self.current_residency(part);
        if !verdict::reads_local(&residency) {
            return Ok(LocalRearm::NotHeld);
        }
        let mut read = self.look_for_rearm(key_bytes.as_ref(), hash).await?;
        if matches!(read, CopyRead::Unreadable) {
            let again = self.look_for_rearm(key_bytes.as_ref(), hash).await?;
            read = self.after_unreadable(again, key_bytes.as_ref()).await;
        }
        let (base_ver, value, encoded) = match read {
            CopyRead::Value(found) => found,
            CopyRead::Nothing => {
                // The cold mark is read again after the read that found
                // nothing: an entry can leave the part while it runs.
                let since = verdict::cold_since(residency, ShardOps::is_cold_part(self, part));
                return Ok(rearm_without_base(&since, false));
            }
            CopyRead::Unreadable => return Ok(rearm_without_base(&residency, true)),
        };
        let expires_at_ms = self.deadline_for(base_ver.wall_ms, lifetime);
        let ver = rearmed_version(base_ver, expires_at_ms);
        let mut ahead = self.read_ahead([&key_bytes]).await;
        let applied = self.with_read_ahead(&mut ahead, || {
            self.engine.apply_if_current(
                (
                    hash,
                    key.clone(),
                    key_bytes,
                    ver,
                    Incoming::Put {
                        value,
                        expires_at_ms,
                        encoded,
                    },
                ),
                base_ver,
                self.resolver.as_ref(),
                self.tombstone_ttl_ms,
                self.tombstone_max_ttl_ms,
                self.now_ms(),
            )
        });
        if let Some(outcome) = applied {
            if outcome.is_unreadable() {
                self.handle_apply_outcome(outcome, Origin::Local, true);
                return Ok(rearm_without_base(&residency, true));
            }
            self.observe_derived(ver);
            self.handle_apply_outcome(outcome, Origin::Local, true);
        }
        Ok(LocalRearm::Rearmed)
    }

    /// The key's live value in RAM, with the version and bytes a re-arm
    /// needs. `None` for a key with no resident live entry.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if the stored value fails to decode.
    fn resident_for_rearm(&self, key_bytes: &[u8]) -> Result<Option<(Hlc, V, Bytes)>, CacheError> {
        let Some((ver, encoded)) = self
            .engine
            .record_for(key_bytes, self.now_ms())
            .and_then(|rec| rec.value.map(|encoded| (rec.ver, encoded)))
        else {
            return Ok(None);
        };
        let value: V = postcard::from_bytes(&encoded).map_err(CodecError::from)?;
        Ok(Some((ver, value, encoded)))
    }

    /// One look at what a re-arm works from: the value in RAM, or the spilled
    /// one read back off disk. Promotes nothing and counts no hit or miss. A
    /// key that turns resident between the two is read from RAM on the next
    /// of at most `SPILL_READ_ROUNDS` rounds, and one that stays out of reach
    /// through all of them is [`CopyRead::Unreadable`], since it is present
    /// in each.
    ///
    /// # Errors
    ///
    /// As [`Shard::resident_for_rearm`].
    #[cfg_attr(
        not(feature = "spill"),
        allow(
            clippy::unused_async,
            clippy::unused_self,
            reason = "the spill build reads the value off disk here"
        )
    )]
    async fn look_for_rearm(
        &self,
        key_bytes: &[u8],
        hash: u64,
    ) -> Result<CopyRead<(Hlc, V, Bytes)>, CacheError> {
        #[cfg(feature = "spill")]
        {
            for _ in 0..SPILL_READ_ROUNDS {
                if let Some(found) = self.resident_for_rearm(key_bytes)? {
                    return Ok(CopyRead::Value(found));
                }
                match self.read_spilled_outcome(key_bytes, hash).await {
                    SpilledRead::Read(ver, value, encoded) => {
                        return Ok(CopyRead::Value((ver, value, encoded)));
                    }
                    SpilledRead::Resident => {}
                    SpilledRead::Absent => return Ok(CopyRead::Nothing),
                    SpilledRead::Unreadable => return Ok(CopyRead::Unreadable),
                }
            }
            Ok(CopyRead::Unreadable)
        }
        #[cfg(not(feature = "spill"))]
        {
            let _ = hash;
            Ok(self
                .resident_for_rearm(key_bytes)?
                .map_or(CopyRead::Nothing, CopyRead::Value))
        }
    }

    /// Re-arms `key` from `base`, a record an owner answered with, when
    /// this shard holds no copy it can answer from: the same write
    /// [`Shard::rearm_local`] makes, applied here if this shard owns the
    /// key's part and forwarded to the owners otherwise. Returns `false`
    /// for a tombstone or an expired record, which has nothing to re-arm.
    ///
    /// Under the spill tier's fingerprint index this shard can own the part
    /// and hold an entry, spilled without its key, whose record cannot be
    /// read, so the write cannot be ordered against it. The entry stays as it
    /// is and nothing is stored here. A `Mode::Distributed` shard then
    /// forwards the re-armed record to the part's owners and returns `true`.
    /// That emits no event: the apply that stores the record emits it. The
    /// fan-out applies the record here too, which is refused while the read
    /// fails. The record names no writer, so the forward ledger does not
    /// retain it: anti-entropy repairs an owner that misses it from one that
    /// stored it, and a forward no owner takes is lost. In another mode there
    /// is nobody to forward to, nothing fans out and this returns `false`.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if `key` fails to encode or `base`'s
    /// value fails to decode, and [`CacheError::Closed`] if the shard can no
    /// longer forward.
    pub(crate) async fn forward_rearm(
        &self,
        key: K,
        base: WireRecord,
        lifetime: Lifetime,
    ) -> Result<bool, CacheError> {
        let Some(encoded) = base.value else {
            return Ok(false);
        };
        if base
            .expires_at_ms
            .is_some_and(|deadline| deadline <= self.now_ms())
        {
            return Ok(false);
        }
        let key_bytes = encode_key(&key)?;
        let value: V = postcard::from_bytes(&encoded).map_err(CodecError::from)?;
        let expires_at_ms = self.deadline_for(base.ver.wall_ms, lifetime);
        let ver = rearmed_version(base.ver, expires_at_ms);
        self.wait_for_fan_out_room().await;
        let mut ahead = self.read_ahead([&key_bytes]).await;
        // Kept for the forward only where the apply can refuse the record as
        // unreadable and there are owners to send it to.
        let refused = (self.ownership.is_some() && self.is_cold_layout()).then(|| WireRecord {
            key: key_bytes.clone(),
            value: Some(encoded.clone()),
            ver,
            expires_at_ms,
        });
        let unreadable = self.with_read_ahead(&mut ahead, || {
            self.apply_or_forward_arriving(
                key,
                key_bytes,
                ver,
                Incoming::Put {
                    value,
                    expires_at_ms,
                    encoded,
                },
                engine::Arrival::Rearm,
            )
        })?;
        if !unreadable {
            return Ok(true);
        }
        let Some(rec) = refused else {
            return Ok(false);
        };
        self.queue_forward(rec)?;
        Ok(true)
    }
}
