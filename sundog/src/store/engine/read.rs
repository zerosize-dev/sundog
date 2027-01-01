//! Point reads on `Engine`: lookups by key or key bytes, lifetimes, key enumeration and the local record view.

use std::hash::Hash;
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::explain::LocalRecord;
use crate::hlc::Hlc;
use crate::store::Ttl;
use crate::wire::WireRecord;

#[cfg(all(doc, feature = "spill"))]
use super::EntryState;
#[cfg(feature = "spill")]
use super::cold_read::Probe;
use super::expiry::{decode_expiry, lapse_cause};
use super::keys::{encode_key_for_read, hash_key_bytes, stripe_index_from_hash};
use super::record::{decode_key, decode_value, record_key, record_value, record_value_bytes};
use super::{Engine, Lapsed, Live, Stripe, is_resident, is_spilled};

/// What a value read finds for a key under its stripe's lock.
enum Slot<'a, K, V> {
    /// A live entry with its value in RAM, its recency already touched.
    Resident(&'a Live<K, V>),
    /// A live entry whose value is on disk.
    Spilled,
    /// No entry a read returns.
    Absent,
}

/// [`Engine::read_stripe`]'s answer for one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BatchRead<V> {
    /// The value in RAM and, when the call asked for lifetimes, the entry's
    /// version and absolute expiry, `None` for no expiry.
    Resident(V, Option<(Hlc, Option<u64>)>),
    /// A live entry whose value is on disk. The read leaves its recency as it
    /// was.
    Spilled,
    /// No entry a read returns: never written, deleted, expired or idle.
    Absent,
}

impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Reads `key`: a stripe read lock, a hashbrown lookup by the key's
    /// postcard-encoded bytes, and a value decode. No mutation beyond the
    /// recency touch, when configured.
    pub(crate) fn get(&self, key: &K, now_ms: u64) -> Option<V> {
        let key_buf = encode_key_for_read(key).ok()?;
        let key_bytes = key_buf.as_slice();
        self.get_by_bytes(key_bytes, hash_key_bytes(key_bytes), now_ms)
    }

    /// [`Engine::get`] for a key already encoded and hashed, so a caller that
    /// holds both, as the `get_or_load` loop does, skips re-encoding.
    ///
    /// `None` for a currently-[`EntryState::Spilled`] entry too. A spill-aware
    /// caller, `get`/`get_or_load`, checks [`Engine::spilled_loc`] next; a
    /// spill-blind one, `get_sync`, treats this like a miss, per its
    /// documented contract.
    pub(crate) fn get_by_bytes(&self, key_bytes: &[u8], hash: u64, now_ms: u64) -> Option<V> {
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        match self.read_in(&stripe, key_bytes, hash, now_ms) {
            Slot::Resident(live) => Some(decode_value(record_value(live.record.as_slice()))),
            Slot::Spilled | Slot::Absent => None,
        }
    }

    /// The lookup every value read makes in a stripe it holds: finds the key
    /// by hash and bytes, judges expiry and idleness at `now_ms`, and touches
    /// the recency of a live entry whose value is in RAM.
    #[inline]
    fn read_in<'a>(
        &self,
        stripe: &'a Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Slot<'a, K, V> {
        let Some(live) = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)
        else {
            // A cold row of the key's hash may hold the key, which only its
            // record can say: the caller reads it as a spilled entry.
            #[cfg(feature = "spill")]
            if !self.live_cold_hits(stripe, hash, now_ms).is_empty() {
                return Slot::Spilled;
            }
            return Slot::Absent;
        };
        if self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms) {
            return Slot::Absent;
        }
        if !is_resident(live) {
            return Slot::Spilled;
        }
        self.touch(live, now_ms);
        Slot::Resident(live)
    }

    /// Reads every key of `keys`, encoded and hashed, under one read lock of
    /// `stripe`, the stripe all of their hashes belong to, and replaces the
    /// contents of `out` with one answer per key, in order. Each key reads as
    /// [`Engine::get_by_bytes`] reads it, judged at `now_ms`; `lifetimes`
    /// asks for each resident entry's version and expiry, as
    /// [`Engine::get_with_lifetime`] returns them. The lock is released on
    /// return.
    pub(crate) fn read_stripe<'k>(
        &self,
        stripe: usize,
        keys: impl IntoIterator<Item = (&'k [u8], u64)>,
        lifetimes: bool,
        now_ms: u64,
        out: &mut Vec<BatchRead<V>>,
    ) {
        out.clear();
        let held = self.stripes[stripe].read();
        out.extend(keys.into_iter().map(|(key_bytes, hash)| {
            debug_assert_eq!(stripe_index_from_hash(hash), stripe);
            match self.read_in(&held, key_bytes, hash, now_ms) {
                Slot::Resident(live) => BatchRead::Resident(
                    decode_value(record_value(live.record.as_slice())),
                    lifetimes.then(|| {
                        (
                            live.ver(),
                            decode_expiry(live.wall_ms, live.expiry, key_bytes, &held.long_ttl),
                        )
                    }),
                ),
                Slot::Spilled => BatchRead::Spilled,
                Slot::Absent => BatchRead::Absent,
            }
        }));
    }

    /// [`Engine::get_by_bytes`] that also returns the entry's version and
    /// absolute expiry, `None` for none: what refresh-ahead checks a read
    /// against.
    pub(crate) fn get_with_lifetime(
        &self,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<(V, Hlc, Option<u64>)> {
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        let Slot::Resident(live) = self.read_in(&stripe, key_bytes, hash, now_ms) else {
            return None;
        };
        let deadline = decode_expiry(live.wall_ms, live.expiry, key_bytes, &stripe.long_ttl);
        Some((
            decode_value(record_value(live.record.as_slice())),
            live.ver(),
            deadline,
        ))
    }

    /// The version and absolute expiry of the key's live entry, resident or
    /// spilled, and `None` with no live entry. Not an access. A key only a
    /// cold row can hold is read off disk on the calling thread.
    pub(crate) fn lifetime_of(
        &self,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<(Hlc, Option<u64>)> {
        let hot = |stripe: &Stripe<K, V>| self.slab_lifetime(stripe, key_bytes, hash, now_ms);
        #[cfg(feature = "spill")]
        {
            match self.cold_probe(key_bytes, hash, now_ms, false, hot) {
                Probe::Hot(answer) => answer,
                Probe::Cold { hit, ver, .. } => Some((ver, hit.expires_at_ms)),
                Probe::Unreadable | Probe::Absent => None,
            }
        }
        #[cfg(not(feature = "spill"))]
        {
            hot(&self.stripes[stripe_index_from_hash(hash)].read()).flatten()
        }
    }

    /// The version and expiry of the slab entry of `key_bytes` in `stripe`:
    /// `None` with no slab entry, and `Some(None)` for one that is not live at
    /// `now_ms`.
    #[allow(
        clippy::option_option,
        reason = "the outer `None` says the slab does not answer"
    )]
    fn slab_lifetime(
        &self,
        stripe: &Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<Option<(Hlc, Option<u64>)>> {
        let live = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)?;
        Some(
            (!self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms)).then(|| {
                (
                    live.ver(),
                    decode_expiry(live.wall_ms, live.expiry, key_bytes, &stripe.long_ttl),
                )
            }),
        )
    }

    /// [`Engine::lifetime_of`] with no disk read: `None` when only the record
    /// behind a cold row can answer.
    #[cfg(feature = "spill")]
    #[allow(
        clippy::option_option,
        reason = "the outer `None` says only a record can answer"
    )]
    pub(crate) fn lifetime_in_ram(
        &self,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<Option<(Hlc, Option<u64>)>> {
        let hot = |stripe: &Stripe<K, V>| self.slab_lifetime(stripe, key_bytes, hash, now_ms);
        self.probe_ram(key_bytes, hash, now_ms, false, hot)
            .map(|probe| match probe {
                Probe::Hot(held) => held,
                Probe::Cold { .. } | Probe::Unreadable | Probe::Absent => None,
            })
    }

    /// What this engine stores for `key_bytes` at `now_ms`: a tombstone,
    /// a live entry resident or spilled, an entry a read no longer returns
    /// and a sweep has not reclaimed, or nothing. No recency touch and no
    /// value decode. One stripe read lock and no disk read, except for a key
    /// only a cold row can hold, whose record is read on the calling thread
    /// for its version: where that record cannot be read or used, the answer
    /// is [`LocalRecord::Unreadable`].
    pub(crate) fn inspect(&self, key_bytes: &[u8], now_ms: u64) -> LocalRecord {
        let hash = hash_key_bytes(key_bytes);
        let hot = |stripe: &Stripe<K, V>| self.slab_record(stripe, key_bytes, hash, now_ms);
        #[cfg(feature = "spill")]
        {
            match self.cold_probe(key_bytes, hash, now_ms, true, hot) {
                Probe::Hot(answer) => answer,
                Probe::Cold {
                    hit,
                    ver: version,
                    lapsed,
                } => {
                    let expires_at_ms = hit.expires_at_ms;
                    if lapsed {
                        LocalRecord::Lapsed {
                            version,
                            expires_at_ms,
                            cause: lapse_cause(expires_at_ms, now_ms),
                        }
                    } else {
                        LocalRecord::Live {
                            version,
                            expires_at_ms,
                            spilled: true,
                        }
                    }
                }
                Probe::Unreadable => LocalRecord::Unreadable,
                Probe::Absent => LocalRecord::Absent,
            }
        }
        #[cfg(not(feature = "spill"))]
        {
            hot(&self.stripes[stripe_index_from_hash(hash)].read()).unwrap_or(LocalRecord::Absent)
        }
    }

    /// Whether `key` has a live, unexpired, non-idle entry. A key only a
    /// cold row can hold is read off disk on the calling thread.
    pub(crate) fn contains_key(&self, key: &K, now_ms: u64) -> bool {
        let Ok(key_buf) = encode_key_for_read(key) else {
            return false;
        };
        let key_bytes = key_buf.as_slice();
        let hash = hash_key_bytes(key_bytes);
        let hot = |stripe: &Stripe<K, V>| self.slab_presence(stripe, key_bytes, hash, now_ms);
        #[cfg(feature = "spill")]
        {
            match self.cold_probe(key_bytes, hash, now_ms, false, hot) {
                Probe::Hot(answer) => answer,
                Probe::Cold { hit, .. } => {
                    self.touch_row(hit.loc, hash, now_ms);
                    true
                }
                Probe::Unreadable | Probe::Absent => false,
            }
        }
        #[cfg(not(feature = "spill"))]
        {
            hot(&self.stripes[stripe_index_from_hash(hash)].read()).unwrap_or(false)
        }
    }

    /// What the slab entry or tombstone of `key_bytes` in `stripe` says is
    /// stored at `now_ms`, `None` with neither.
    fn slab_record(
        &self,
        stripe: &Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<LocalRecord> {
        if let Some(t) = stripe.tombstones.get(key_bytes) {
            return Some(LocalRecord::Tombstone { version: t.ver });
        }
        let live = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)?;
        let version = live.ver();
        let expires_at_ms = decode_expiry(live.wall_ms, live.expiry, key_bytes, &stripe.long_ttl);
        Some(
            if self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms) {
                LocalRecord::Lapsed {
                    version,
                    expires_at_ms,
                    cause: lapse_cause(expires_at_ms, now_ms),
                }
            } else {
                LocalRecord::Live {
                    version,
                    expires_at_ms,
                    spilled: is_spilled(live),
                }
            },
        )
    }

    /// Whether the slab entry of `key_bytes` in `stripe` is live at `now_ms`,
    /// `None` with no slab entry. A live one counts as accessed.
    fn slab_presence(
        &self,
        stripe: &Stripe<K, V>,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<bool> {
        let live = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)?;
        if self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms) {
            return Some(false);
        }
        self.touch(live, now_ms);
        Some(true)
    }

    /// [`Engine::inspect`] with no disk read: `None` when only the record
    /// behind a cold row can answer.
    #[cfg(feature = "spill")]
    pub(crate) fn inspect_in_ram(&self, key_bytes: &[u8], now_ms: u64) -> Option<LocalRecord> {
        let hash = hash_key_bytes(key_bytes);
        let hot = |stripe: &Stripe<K, V>| self.slab_record(stripe, key_bytes, hash, now_ms);
        self.probe_ram(key_bytes, hash, now_ms, true, hot)
            .map(|probe| match probe {
                Probe::Hot(record) => record,
                Probe::Cold { .. } | Probe::Unreadable | Probe::Absent => LocalRecord::Absent,
            })
    }

    /// [`Engine::contains_key`] with no disk read: `None` when only the
    /// record behind a cold row can answer.
    #[cfg(feature = "spill")]
    pub(crate) fn contains_key_in_ram(
        &self,
        key_bytes: &[u8],
        hash: u64,
        now_ms: u64,
    ) -> Option<bool> {
        let hot = |stripe: &Stripe<K, V>| self.slab_presence(stripe, key_bytes, hash, now_ms);
        self.probe_ram(key_bytes, hash, now_ms, false, hot)
            .map(|probe| matches!(probe, Probe::Hot(true)))
    }

    /// Every live, unexpired, non-idle key. O(entries): a full pass over every
    /// stripe. In the fingerprint layout the key of each cold row is read off
    /// disk on the calling thread ([`Engine::keys_counting`]).
    pub(crate) fn keys(&self, now_ms: u64) -> Vec<K> {
        #[cfg(feature = "spill")]
        if self.is_cold_layout() {
            return self.keys_counting(now_ms).0;
        }
        let mut out = Vec::new();
        for stripe_lock in &self.stripes {
            let stripe = stripe_lock.read();
            out.extend(
                stripe
                    .live
                    .iter()
                    .filter(|live| {
                        !self.is_absent(live, record_key(&live.record), &stripe.long_ttl, now_ms)
                    })
                    .map(|live| decode_key(record_key(&live.record))),
            );
        }
        out
    }

    /// [`Engine::keys`] one stripe at a time: each stripe's live keys are
    /// cloned under its read lock, then `f` runs on them with no lock held.
    pub(crate) fn for_each_key(&self, now_ms: u64, mut f: impl FnMut(K)) {
        #[cfg(feature = "spill")]
        if self.is_cold_layout() {
            self.for_each_stripe_keys(now_ms, |keys| keys.into_iter().for_each(&mut f));
            return;
        }
        for stripe_lock in &self.stripes {
            let stripe_keys: Vec<K> = {
                let stripe = stripe_lock.read();
                stripe
                    .live
                    .iter()
                    .filter(|live| {
                        !self.is_absent(live, record_key(&live.record), &stripe.long_ttl, now_ms)
                    })
                    .map(|live| decode_key(record_key(&live.record)))
                    .collect()
            };
            for key in stripe_keys {
                f(key);
            }
        }
    }

    /// The full [`WireRecord`] for `key_bytes` as a read sees it, present
    /// entry or tombstone alike. `None` for an entry that reads as absent
    /// (past its expiry or idle) and for a currently-spilled entry, which
    /// holds no value in memory. Anti-entropy replies read the spilled half
    /// through `Engine::records_for_or_spilled`; the fan-out reads the
    /// written view, `Engine::written_record_for`.
    pub(crate) fn record_for(&self, key_bytes: &[u8], now_ms: u64) -> Option<WireRecord> {
        self.record_scoped(key_bytes, now_ms, Lapsed::Hidden)
    }

    /// The record the fan-out sends for a write: [`Engine::record_for`]
    /// except that an entry past its expiry is returned with its past
    /// deadline, so a peer learns the write lapsed instead of keeping the
    /// value it replaced. An idle entry and a spilled one are still `None`.
    /// A `spill` build reads the written view through
    /// `Engine::written_records_or_spilled` instead.
    #[cfg(any(not(feature = "spill"), test))]
    pub(crate) fn written_record_for(&self, key_bytes: &[u8], now_ms: u64) -> Option<WireRecord> {
        self.record_scoped(key_bytes, now_ms, Lapsed::Shown)
    }

    /// [`Engine::record_for`] under a record view.
    fn record_scoped(&self, key_bytes: &[u8], now_ms: u64, lapsed: Lapsed) -> Option<WireRecord> {
        let hash = hash_key_bytes(key_bytes);
        let stripe = self.stripes[stripe_index_from_hash(hash)].read();
        if let Some(t) = stripe.tombstones.get(key_bytes) {
            return Some(WireRecord {
                key: Bytes::copy_from_slice(key_bytes),
                value: None,
                ver: t.ver,
                expires_at_ms: t.expired_at_ms,
            });
        }
        let live = stripe
            .live
            .find(hash, |l| record_key(&l.record) == key_bytes)?;
        if self.is_absent_under(live, key_bytes, &stripe.long_ttl, now_ms, lapsed) {
            return None;
        }
        is_resident(live).then(|| WireRecord {
            key: Bytes::copy_from_slice(key_bytes),
            value: Some(record_value_bytes(&live.record)),
            ver: live.ver(),
            expires_at_ms: decode_expiry(live.wall_ms, live.expiry, key_bytes, &stripe.long_ttl),
        })
    }

    /// The lifetime left at `now_ms` on the key's live entry, resident or
    /// spilled, and `None` with no live entry. Not an access: the recency
    /// stamp stays as it was. A key only a cold row can hold is read off
    /// disk on the calling thread.
    pub(crate) fn ttl_of(&self, key_bytes: &[u8], hash: u64, now_ms: u64) -> Option<Ttl> {
        let left = |expires_at_ms: Option<u64>| match expires_at_ms {
            None => Ttl::Never,
            Some(deadline) => {
                Ttl::Remaining(Duration::from_millis(deadline.saturating_sub(now_ms)))
            }
        };
        let hot = |stripe: &Stripe<K, V>| {
            let live = stripe
                .live
                .find(hash, |l| record_key(&l.record) == key_bytes)?;
            Some(
                (!self.is_absent(live, key_bytes, &stripe.long_ttl, now_ms)).then(|| {
                    left(decode_expiry(
                        live.wall_ms,
                        live.expiry,
                        key_bytes,
                        &stripe.long_ttl,
                    ))
                }),
            )
        };
        #[cfg(feature = "spill")]
        {
            match self.cold_probe(key_bytes, hash, now_ms, false, hot) {
                Probe::Hot(answer) => answer,
                Probe::Cold { hit, .. } => Some(left(hit.expires_at_ms)),
                Probe::Unreadable | Probe::Absent => None,
            }
        }
        #[cfg(not(feature = "spill"))]
        {
            hot(&self.stripes[stripe_index_from_hash(hash)].read()).flatten()
        }
    }
}
