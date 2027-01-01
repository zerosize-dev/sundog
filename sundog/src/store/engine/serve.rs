//! Anti-entropy serving on `Engine`: bucket and part listings, digests and the resident snapshot.

use std::collections::BTreeMap;
use std::hash::Hash;
use std::sync::atomic::Ordering;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::store::{BUCKET_COUNT, BucketEntries, BucketPart, KeyVersion, PART_COUNT, PartEntries};
use crate::wire::WireRecord;

use super::expiry::decode_expiry;
use super::keys::{digest_slot, hash_key_bytes, part_index_from_hash};
use super::record::{record_key, record_key_bytes, record_value_bytes};
use super::{Engine, Live, Stripe, is_resident};

/// What a snapshot does with a live entry whose value is not in RAM, given its
/// stripe.
pub(super) type Elsewhere<'a, K, V> = dyn FnMut(&Live<K, V>, &Stripe<K, V>) + 'a;

/// The parts `wanted` names, gathered by bucket, ascending and each once. An
/// out-of-range bucket ([`BUCKET_COUNT`] or past) or part ([`PART_COUNT`] or
/// past) is left out.
pub(super) fn parts_by_bucket(wanted: &[BucketPart]) -> BTreeMap<u16, Vec<u8>> {
    let mut by_bucket: BTreeMap<u16, Vec<u8>> = BTreeMap::new();
    for &BucketPart { bucket, part } in wanted {
        if usize::from(bucket) >= BUCKET_COUNT || usize::from(part) >= PART_COUNT {
            continue;
        }
        by_bucket.entry(bucket).or_default().push(part);
    }
    for parts in by_bucket.values_mut() {
        parts.sort_unstable();
        parts.dedup();
    }
    by_bucket
}

/// The place of each part in `parts`, indexed by part, `usize::MAX` for one
/// `parts` does not name.
pub(super) fn part_slots(parts: &[u8]) -> [usize; PART_COUNT] {
    let mut slot_of_part = [usize::MAX; PART_COUNT];
    for (slot, &part) in parts.iter().enumerate() {
        slot_of_part[usize::from(part)] = slot;
    }
    slot_of_part
}

impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// [`Engine::record_for`] for every requested bucket, one stripe lock each:
    /// O(bucket size) per bucket, not O(shard size). A bucket at or past
    /// [`BUCKET_COUNT`], which only a misbehaving peer names, yields nothing.
    pub(crate) fn collect_buckets(&self, wanted: &[u16], now_ms: u64) -> BucketEntries {
        wanted
            .iter()
            .filter(|&&bucket| usize::from(bucket) < BUCKET_COUNT)
            .map(|&bucket| {
                let stripe = self.stripes[usize::from(bucket)].read();
                (bucket, self.stripe_listing(&stripe, now_ms))
            })
            .collect()
    }

    /// A [`KeyVersion`] for every slab entry of `stripe` that reads as present
    /// at `now_ms` and for every un-GC'd tombstone.
    pub(super) fn stripe_listing(&self, stripe: &Stripe<K, V>, now_ms: u64) -> Vec<KeyVersion> {
        let mut entries = Vec::with_capacity(stripe.live.len() + stripe.tombstones.len());
        entries.extend(
            stripe
                .live
                .iter()
                .filter(|live| {
                    !self.is_absent(live, record_key(&live.record), &stripe.long_ttl, now_ms)
                })
                .map(|live| KeyVersion {
                    key: record_key_bytes(&live.record),
                    version: live.ver(),
                }),
        );
        entries.extend(stripe.tombstones.iter().map(|(key_bytes, t)| KeyVersion {
            key: key_bytes.clone(),
            version: t.ver,
        }));
        entries
    }

    /// [`Engine::collect_buckets`] at part granularity: a [`KeyVersion`] for
    /// every live entry and un-GC'd tombstone in each requested
    /// [`BucketPart`], one stripe read lock per distinct bucket in `wanted`.
    /// An out-of-range bucket ([`BUCKET_COUNT`] or past) or part
    /// ([`PART_COUNT`] or past) is skipped rather than indexed.
    pub(crate) fn collect_parts(&self, wanted: &[BucketPart], now_ms: u64) -> PartEntries {
        let mut out = Vec::new();
        for (bucket, parts) in parts_by_bucket(wanted) {
            let per_part = {
                let stripe = self.stripes[usize::from(bucket)].read();
                self.stripe_part_listing(&stripe, &parts, now_ms)
            };
            out.extend(
                parts
                    .into_iter()
                    .zip(per_part)
                    .map(|(part, entries)| (BucketPart { bucket, part }, entries)),
            );
        }
        out
    }

    /// [`Engine::stripe_listing`] split into `parts`, ascending and each once,
    /// as one list per part in their order.
    pub(super) fn stripe_part_listing(
        &self,
        stripe: &Stripe<K, V>,
        parts: &[u8],
        now_ms: u64,
    ) -> Vec<Vec<KeyVersion>> {
        // One pass over the stripe, hashing each key once, routing every
        // entry to its part's slot; a bucket's 64 parts cost one listing.
        let slot_of_part = part_slots(parts);
        let mut per_part: Vec<Vec<KeyVersion>> = vec![Vec::new(); parts.len()];
        let live_entries = stripe
            .live
            .iter()
            .filter(|live| {
                !self.is_absent(live, record_key(&live.record), &stripe.long_ttl, now_ms)
            })
            .map(|live| (record_key_bytes(&live.record), live.ver()));
        let tombstone_entries = stripe
            .tombstones
            .iter()
            .map(|(key_bytes, t)| (key_bytes.clone(), t.ver));
        for (key_bytes, ver) in live_entries.chain(tombstone_entries) {
            let slot = slot_of_part[part_index_from_hash(hash_key_bytes(key_bytes.as_ref()))];
            if slot != usize::MAX {
                per_part[slot].push(KeyVersion {
                    key: key_bytes,
                    version: ver,
                });
            }
        }
        per_part
    }

    /// This engine's current per-bucket XOR digests, `(bucket, digest)` for all
    /// buckets. Each bucket digest is the XOR of its [`PART_COUNT`] part
    /// digests, computed on demand.
    pub(crate) fn digests(&self) -> Vec<(u16, u64)> {
        (0..BUCKET_COUNT)
            .map(|bucket| {
                let idx =
                    u16::try_from(bucket).expect("invariant: index < BUCKET_COUNT fits in u16");
                let digest = (0..PART_COUNT).fold(0u64, |acc, part| {
                    acc ^ self.digest[digest_slot(bucket, part)].load(Ordering::Relaxed)
                });
                (idx, digest)
            })
            .collect()
    }

    /// The number of live entries plus un-GC'd tombstones in `bucket`,
    /// without cloning or enumerating any of them: `O(1)` past the stripe's
    /// read lock. A bucket at or past [`BUCKET_COUNT`] yields `0`. Lets an
    /// anti-entropy responder decide the part-digest threshold without
    /// paying to materialize a bucket's full listing first.
    pub(crate) fn bucket_len(&self, bucket: u16) -> usize {
        if usize::from(bucket) >= BUCKET_COUNT {
            return 0;
        }
        let stripe = self.stripes[usize::from(bucket)].read();
        stripe.live.len() + stripe.tombstones.len() + stripe.cold_len()
    }

    /// Every stripe's current `live` arena capacity, in stripe order.
    pub(crate) fn stripe_capacities(&self) -> Vec<usize> {
        self.stripes
            .iter()
            .map(|s| s.read().live.capacity())
            .collect()
    }

    /// This engine's current part digests for `bucket`: [`PART_COUNT`] values,
    /// one per part, in ascending part order. A bucket at or past
    /// [`BUCKET_COUNT`], which only a misbehaving peer names, yields an empty
    /// vec.
    pub(crate) fn part_digests(&self, bucket: u16) -> Vec<u64> {
        if usize::from(bucket) >= BUCKET_COUNT {
            return Vec::new();
        }
        (0..PART_COUNT)
            .map(|part| self.digest[digest_slot(usize::from(bucket), part)].load(Ordering::Relaxed))
            .collect()
    }

    /// Every resident live entry and tombstone as [`WireRecord`]s, the whole
    /// of a snapshot without the `spill` feature, where every live entry is
    /// resident.
    #[cfg(any(test, not(feature = "spill")))]
    pub(crate) fn snapshot_records(&self, now_ms: u64) -> Vec<WireRecord> {
        self.snapshot_resident(now_ms, |_, _| {})
    }

    /// The one pass a snapshot takes over the stripes, each under one read
    /// lock: every resident live entry and tombstone as a [`WireRecord`], and
    /// every other live entry handed to `elsewhere` with its stripe.
    pub(super) fn snapshot_resident(
        &self,
        now_ms: u64,
        mut elsewhere: impl FnMut(&Live<K, V>, &Stripe<K, V>),
    ) -> Vec<WireRecord> {
        let mut out = Vec::new();
        for stripe_lock in &self.stripes {
            let stripe = stripe_lock.read();
            self.snapshot_stripe(&stripe, now_ms, &mut elsewhere, &mut out);
        }
        out
    }

    /// [`Engine::snapshot_resident`]'s share of one stripe, whose read lock the
    /// caller holds, appended to `out`.
    pub(super) fn snapshot_stripe(
        &self,
        stripe: &Stripe<K, V>,
        now_ms: u64,
        elsewhere: &mut Elsewhere<'_, K, V>,
        out: &mut Vec<WireRecord>,
    ) {
        for live in stripe.live.iter().filter(|live| {
            !self.is_absent(live, record_key(&live.record), &stripe.long_ttl, now_ms)
        }) {
            if !is_resident(live) {
                elsewhere(live, stripe);
                continue;
            }
            out.push(WireRecord {
                key: record_key_bytes(&live.record),
                value: Some(record_value_bytes(&live.record)),
                ver: live.ver(),
                expires_at_ms: decode_expiry(
                    live.wall_ms,
                    live.expiry,
                    record_key(&live.record),
                    &stripe.long_ttl,
                ),
            });
        }
        out.extend(stripe.tombstones.iter().map(|(key_bytes, t)| WireRecord {
            key: key_bytes.clone(),
            value: None,
            ver: t.ver,
            expires_at_ms: t.expired_at_ms,
        }));
    }
}
