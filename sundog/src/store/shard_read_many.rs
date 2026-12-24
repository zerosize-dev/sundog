//! The batch read of a [`Shard`]: many keys under one stripe lock per distinct bucket.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::engine::{self, BatchRead};
use super::{Shard, encode_key};
use crate::verdict::CopyRead;

/// How many keys a batch read reads from RAM between two yields to the
/// runtime.
pub(crate) const GET_MANY_YIELD_KEYS: usize = 1024;

/// How many keys [`Shard::get_many`] reads under one hold of a stripe's lock.
/// Each value is decoded under the lock and a waiting writer holds off the
/// stripe's other readers, so a stripe with more of the batch's keys is read
/// in several holds.
const GET_MANY_LOCK_RUN: usize = 64;

/// How many of a batch's spilled keys [`Shard::get_many`] reads at once.
#[cfg(feature = "spill")]
const GET_MANY_SPILL_READS: usize = 8;

/// What [`Shard::read_many`] found.
pub(crate) struct ManyRead<K, V> {
    /// Every key that has a value here.
    pub(crate) found: HashMap<K, V>,
    /// How many distinct keys were asked for.
    pub(crate) asked: usize,
    /// The keys spilled here whose values cannot be read: none of them is in
    /// `found`.
    pub(crate) unreadable: HashSet<K>,
}

/// One `(stripe, position)` pair for each of `hashes`, sorted, so the keys of
/// one stripe are adjacent, stripes ascend and positions ascend within a
/// stripe. Pure; unit tested directly.
fn group_by_stripe(hashes: impl IntoIterator<Item = u64>) -> Vec<(usize, usize)> {
    let mut order: Vec<(usize, usize)> = hashes
        .into_iter()
        .enumerate()
        .map(|(position, hash)| (engine::stripe_index_from_hash(hash), position))
        .collect();
    order.sort_unstable();
    order
}

/// The runs [`Shard::get_many`] reads `order`, the pairs of
/// [`group_by_stripe`], in: each run holds keys of one stripe and at most
/// [`GET_MANY_LOCK_RUN`] of them, and the runs keep `order`'s order. Pure;
/// unit tested directly.
fn lock_runs(order: &[(usize, usize)]) -> impl Iterator<Item = &[(usize, usize)]> {
    order
        .chunk_by(|a, b| a.0 == b.0)
        .flat_map(|stripe| stripe.chunks(GET_MANY_LOCK_RUN))
}

impl<K, V> Shard<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// [`Shard::get`] for many keys: the map holds every key that has a value
    /// here, and a key without one is left out. It does not trigger
    /// read-through.
    ///
    /// Duplicate keys are read once. The keys are read under one stripe read
    /// lock per distinct anti-entropy bucket among them, where a bucket with
    /// more than 64 of the keys is read in holds of 64. Each value is decoded
    /// under the lock, as a [`Shard::get`] decodes it. The call yields to the
    /// runtime, holding no lock, each time the keys read since the last yield
    /// reach 1024. The result is not a snapshot across keys: a write that
    /// runs during the call shows in some keys and not others, and each hold
    /// judges expiry at its own instant. A key that fails to encode is a
    /// miss. A resident entry past its refresh point asks for a reload as a
    /// [`Shard::get`] of it does. On a `feature = "spill"` build, spilled
    /// entries are read from disk after the RAM pass, up to eight at a time,
    /// and promoted as [`Shard::get`] promotes them. No read takes a TTL.
    ///
    /// Counts `sundog_cache_hits_total{cache}` once for each distinct key
    /// returned and `sundog_cache_misses_total{cache}` once for each distinct
    /// key left out. A batch read is not sampled into
    /// `sundog_read_duration_seconds` and does not move the sample stride of
    /// single reads.
    pub async fn get_many(&self, keys: impl IntoIterator<Item = K>) -> HashMap<K, V> {
        let ManyRead { found, asked, .. } = self.read_batch(keys, false).await;
        self.count_batch_reads(found.len() as u64, (asked - found.len()) as u64);
        found
    }

    /// Adds `hits` to `sundog_cache_hits_total{cache}` and `misses` to
    /// `sundog_cache_misses_total{cache}`: the counts of a batch read's
    /// keys.
    pub(crate) fn count_batch_reads(&self, hits: u64, misses: u64) {
        self.hits.increment(hits);
        self.misses.increment(misses);
    }

    /// [`Shard::get_many`] for a fetch, without its hit and miss counts: a
    /// spilled entry that cannot be read is read once more, as
    /// [`Shard::get_for_fetch`] reads it, and reported in
    /// [`ManyRead::unreadable`].
    pub(crate) async fn read_many(&self, keys: impl IntoIterator<Item = K>) -> ManyRead<K, V> {
        self.read_batch(keys, true).await
    }

    /// The body of [`Shard::get_many`] and [`Shard::read_many`]. `for_fetch`
    /// takes the second look at a spilled entry the first cannot read.
    #[cfg_attr(
        not(feature = "spill"),
        allow(unused_variables, reason = "only a spilled entry takes a second look")
    )]
    async fn read_batch(
        &self,
        keys: impl IntoIterator<Item = K>,
        for_fetch: bool,
    ) -> ManyRead<K, V> {
        let distinct: HashSet<K> = keys.into_iter().collect();
        let asked = distinct.len();
        let items: Vec<(K, Bytes, u64)> = distinct
            .into_iter()
            .filter_map(|key| {
                let key_bytes = encode_key(&key).ok()?;
                let hash = engine::hash_key_bytes(key_bytes.as_ref());
                Some((key, key_bytes, hash))
            })
            .collect();
        let order = group_by_stripe(items.iter().map(|&(_, _, hash)| hash));
        let mut values: Vec<CopyRead<V>> = items.iter().map(|_| CopyRead::Nothing).collect();
        let mut reads = Vec::new();
        #[cfg(feature = "spill")]
        let mut spilled = Vec::new();
        let mut since_yield = 0;
        for group in lock_runs(&order) {
            self.read_group(&items, group, &mut reads);
            for (&(_, position), read) in group.iter().zip(reads.drain(..)) {
                match read {
                    BatchRead::Resident(value, _) => values[position] = CopyRead::Value(value),
                    #[cfg(feature = "spill")]
                    BatchRead::Spilled => spilled.push(position),
                    #[cfg(not(feature = "spill"))]
                    BatchRead::Spilled => {}
                    BatchRead::Absent => {}
                }
            }
            since_yield += group.len();
            if since_yield >= GET_MANY_YIELD_KEYS {
                since_yield = 0;
                tokio::task::yield_now().await;
            }
        }
        #[cfg(feature = "spill")]
        {
            use futures::stream::StreamExt as _;

            let mut disk = futures::stream::iter(spilled.into_iter().map(|position| {
                let key = &items[position].0;
                async move {
                    let read = if for_fetch {
                        self.fetch_spilled(key).await
                    } else {
                        self.get_spilled(key)
                            .await
                            .map_or(CopyRead::Nothing, CopyRead::Value)
                    };
                    (position, read)
                }
            }))
            .buffer_unordered(GET_MANY_SPILL_READS);
            while let Some((position, value)) = disk.next().await {
                values[position] = value;
            }
        }
        let mut found = HashMap::new();
        let mut unreadable = HashSet::new();
        for ((key, ..), read) in items.into_iter().zip(values) {
            match read {
                CopyRead::Value(value) => {
                    found.insert(key, value);
                }
                CopyRead::Unreadable => {
                    unreadable.insert(key);
                }
                CopyRead::Nothing => {}
            }
        }
        ManyRead {
            found,
            asked,
            unreadable,
        }
    }

    /// Reads the keys of `group`, one run of [`lock_runs`], into `reads`
    /// under one hold of their stripe's lock, judged at the clock's reading
    /// now, then, with the lock released, asks for a reload of each resident
    /// entry that is due.
    fn read_group(
        &self,
        items: &[(K, Bytes, u64)],
        group: &[(usize, usize)],
        reads: &mut Vec<BatchRead<V>>,
    ) {
        let Some(&(stripe, _)) = group.first() else {
            return;
        };
        let now_ms = self.now_ms();
        self.engine.read_stripe(
            stripe,
            group.iter().map(|&(_, position)| {
                let (_, key_bytes, hash) = &items[position];
                (key_bytes.as_ref(), *hash)
            }),
            self.refresh.is_some(),
            now_ms,
            reads,
        );
        for (&(_, position), read) in group.iter().zip(reads.iter()) {
            if let BatchRead::Resident(_, Some((ver, expires_at_ms))) = *read {
                let (key, key_bytes, hash) = &items[position];
                self.note_read(key, key_bytes, *hash, ver, expires_at_ms, now_ms);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::store::BUCKET_COUNT;

    #[test]
    fn group_by_stripe_covers_every_position_once_in_ascending_stripe_runs() {
        assert_eq!(group_by_stripe([]), Vec::new());
        let buckets = BUCKET_COUNT as u64;
        // Stripes 5, 2, 5, 1023, 2, 0: a hash's stripe is its low bits.
        let hashes = [5, 2, buckets * 7 + 5, buckets - 1, buckets + 2, buckets * 3];
        let order = group_by_stripe(hashes);
        let groups: Vec<(usize, Vec<usize>)> = order
            .chunk_by(|a, b| a.0 == b.0)
            .map(|group| (group[0].0, group.iter().map(|&(_, at)| at).collect()))
            .collect();
        assert_eq!(
            groups,
            vec![
                (0, vec![5]),
                (2, vec![1, 4]),
                (5, vec![0, 2]),
                (1023, vec![3]),
            ]
        );

        let many = group_by_stripe((0..5_000u64).map(|i| engine::hash_key_bytes(&i.to_le_bytes())));
        let positions: BTreeSet<usize> = many.iter().map(|&(_, at)| at).collect();
        assert_eq!((many.len(), positions.len()), (5_000, 5_000));
        let stripes: Vec<usize> = many.chunk_by(|a, b| a.0 == b.0).map(|g| g[0].0).collect();
        assert!(
            stripes.windows(2).all(|pair| pair[0] < pair[1]),
            "each distinct stripe once, ascending"
        );
    }

    #[test]
    fn lock_runs_split_a_stripe_past_64_keys_and_never_mix_stripes() {
        let buckets = BUCKET_COUNT as u64;
        // 150 keys of stripe 3, 64 of stripe 9 and one of stripe 700.
        let hashes = (0..150)
            .map(|i| buckets * i + 3)
            .chain((0..64).map(|i| buckets * i + 9))
            .chain([700]);
        let order = group_by_stripe(hashes);
        let runs: Vec<(usize, usize)> = lock_runs(&order)
            .map(|run| {
                assert!(run.iter().all(|pair| pair.0 == run[0].0), "one stripe");
                (run[0].0, run.len())
            })
            .collect();
        assert_eq!(runs, vec![(3, 64), (3, 64), (3, 22), (9, 64), (700, 1)]);
        let read: Vec<(usize, usize)> = lock_runs(&order).flatten().copied().collect();
        assert_eq!(read, order, "every pair once, in order");
        assert_eq!(lock_runs(&[]).count(), 0);
    }
}
