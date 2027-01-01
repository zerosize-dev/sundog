//! The cold rows of the spill tier's fingerprint layout: the per-region row arrays, the per-stripe index into them, and the engine methods that file, kill, sweep and reclaim a row.
//!
//! A cold row stands for one spilled entry and holds no key bytes and no
//! version: its key's hash, the entry's digest fingerprint, its record's
//! place in the region, its expiry and its access stamp.
//!
//! The stripe lock guards a stripe's [`ColdIndex`] and the right to change any
//! row whose hash maps to that stripe. A region's lock guards its arrays and
//! is a leaf: it is taken after a stripe lock, never held while another lock
//! is taken, and never held across a [`ColdIndex`] call that runs the hasher.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU32, Ordering};

#[cfg(test)]
use bytes::Bytes;
use hashbrown::HashTable;
use parking_lot::RwLock;
use serde::Serialize;
use serde::de::DeserializeOwned;

#[cfg(test)]
use crate::hlc::Hlc;
use crate::store::entry_fingerprint;
use crate::store::spill::SpillLoc;

#[cfg(test)]
use super::cold_read::ColdRead;
use super::expiry::{LONG_TTL, NEVER_EXPIRES, encode_expiry};
use super::keys::{digest_slot, hasher_for, part_index_from_hash, stripe_index_from_hash};
use super::record::record_key;
use super::slab::{SlabEntry, index_hash};
use super::{Engine, Stripe};

/// How many rows one chunk of a region's array holds: 16 KiB of rows.
pub(super) const ROWS_PER_CHUNK: usize = 512;

/// The resident bytes one live cold row is charged: the row, its
/// [`ColdRef`] and the index's control byte.
pub(super) const COLD_ENTRY_OVERHEAD_BYTES: u64 = 32 + 8 + 1;

/// The resident bytes charged on top of [`COLD_ENTRY_OVERHEAD_BYTES`] for a
/// live cold row whose deadline lives in its region's side map.
pub(super) const COLD_LONG_EXPIRY_BYTES: u64 = 17;

/// One cold row, 32 bytes. A `len` of `0` marks a dead row.
struct ColdRow {
    /// The xxh3 of the key bytes.
    hash: u64,
    /// The [`entry_fingerprint`] of the key and version the record holds.
    fingerprint: u64,
    /// The record's offset within its region.
    offset: u32,
    /// The record's length.
    len: AtomicU32,
    /// The deadline, as [`encode_expiry`] encodes it against the region's
    /// base time.
    expiry: u32,
    /// The [`touch_stamp`](super::expiry::touch_stamp) of the entry's last
    /// read.
    last_access_ms: AtomicU32,
}

/// Names one cold row: one entry of a stripe's [`ColdIndex`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ColdRef {
    /// The row's region.
    pub(super) region: u32,
    /// The row's place in that region's array.
    pub(super) row: u32,
}

/// One region's rows. A row never moves and its slot is never reused within a
/// generation.
#[derive(Default)]
struct RegionRows {
    /// The region generation every row's record was written in.
    generation: u32,
    /// The wall-clock time each row's `expiry` is relative to.
    base_ms: u64,
    /// The rows, in chunks of [`ROWS_PER_CHUNK`] that are never reallocated.
    chunks: Vec<Vec<ColdRow>>,
    /// The deadline of every row whose `expiry` holds [`LONG_TTL`].
    long_expiry: HashMap<u32, u64>,
}

impl RegionRows {
    /// How many rows the array holds, dead ones included.
    fn len(&self) -> usize {
        self.chunks.last().map_or(0, |last| {
            (self.chunks.len() - 1) * ROWS_PER_CHUNK + last.len()
        })
    }

    /// The row at `row`, if the array reaches it.
    fn get(&self, row: u32) -> Option<&ColdRow> {
        let row = row as usize;
        self.chunks
            .get(row / ROWS_PER_CHUNK)?
            .get(row % ROWS_PER_CHUNK)
    }

    /// The row `r` names.
    ///
    /// # Panics
    ///
    /// Panics if the array does not reach it: a [`ColdRef`] is only held
    /// while its region's rows are.
    fn row(&self, r: ColdRef) -> &ColdRow {
        self.get(r.row)
            .expect("invariant: a ColdRef names a row of its region's array")
    }
}

/// Everything about the fingerprint layout that the shard decides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ColdPolicy {
    /// Whether the cache leaves a tombstone for an entry that expired, so an
    /// entry with an expiry keeps its key in RAM.
    pub(crate) keeps_ttl_keys: bool,
    /// Whether a peer's arrival that cannot read the stored record drops it,
    /// a write as a delete does: a `Mode::Invalidation` cache.
    pub(crate) drops_on_peer_failure: bool,
}

/// What a live cold row says about its entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ColdHit {
    /// The xxh3 of the key bytes.
    pub(crate) hash: u64,
    /// The [`entry_fingerprint`] of the entry's key and version.
    pub(crate) fingerprint: u64,
    /// The entry's deadline, if it has one.
    pub(crate) expires_at_ms: Option<u64>,
    /// Where the entry's record is.
    pub(crate) loc: SpillLoc,
}

/// A stripe's cold index, probed with [`index_hash`] of each row's hash.
pub(super) type ColdIndex = HashTable<ColdRef>;

/// The fingerprint layout's rows, one array per spill region.
pub(super) struct ColdStore {
    /// One row array per spill region, indexed by [`SpillLoc::region`].
    regions: Box<[RwLock<RegionRows>]>,
    /// The shard's settings. A leaf lock, like a region's.
    policy: RwLock<ColdPolicy>,
    /// What a test runs between a read and its recheck.
    #[cfg(test)]
    probe_hook: parking_lot::Mutex<Option<ProbeHook>>,
    /// Test-only: the records an engine with no tier reads, by place.
    #[cfg(test)]
    records: parking_lot::Mutex<HashMap<SpillLoc, (Bytes, Hlc)>>,
    /// Test-only: the thread of each record read.
    #[cfg(test)]
    read_threads: parking_lot::Mutex<Vec<std::thread::ThreadId>>,
    /// What a test runs before each record read.
    #[cfg(test)]
    read_hook: parking_lot::Mutex<Option<ReadHook>>,
}

/// A test's hook into a cold read, told whether the stripe lock is held.
#[cfg(test)]
pub(super) type ProbeHook = Box<dyn FnMut(bool) + Send>;

/// A test's hook into each record read.
#[cfg(test)]
pub(super) type ReadHook = Box<dyn FnMut() + Send>;

impl ColdStore {
    /// An empty store over `region_count` regions.
    pub(super) fn new(region_count: u32, policy: ColdPolicy) -> Self {
        Self {
            regions: (0..region_count)
                .map(|_| RwLock::new(RegionRows::default()))
                .collect(),
            policy: RwLock::new(policy),
            #[cfg(test)]
            probe_hook: parking_lot::Mutex::new(None),
            #[cfg(test)]
            records: parking_lot::Mutex::default(),
            #[cfg(test)]
            read_threads: parking_lot::Mutex::default(),
            #[cfg(test)]
            read_hook: parking_lot::Mutex::new(None),
        }
    }

    /// The shard's settings.
    pub(super) fn policy(&self) -> ColdPolicy {
        *self.policy.read()
    }

    /// How many regions the store holds row arrays for.
    #[cfg(test)]
    pub(super) fn region_count(&self) -> usize {
        self.regions.len()
    }

    /// Appends the row of the record at `loc` to its region's array and
    /// returns its name. The first row after a reset gives the array its
    /// generation and sets `now_ms` as the base its deadlines are relative
    /// to. `last_access` is the entry's access stamp.
    pub(super) fn push(
        &self,
        hash: u64,
        fingerprint: u64,
        loc: SpillLoc,
        expires_at_ms: Option<u64>,
        last_access: u32,
        now_ms: u64,
    ) -> ColdRef {
        let mut rows = self.regions[loc.region as usize].write();
        if rows.chunks.is_empty() {
            rows.generation = loc.generation;
            rows.base_ms = now_ms;
        }
        debug_assert_eq!(rows.generation, loc.generation, "one generation per array");
        let row = u32::try_from(rows.len()).expect("invariant: a region holds under 2^32 records");
        let (expiry, long) = encode_expiry(rows.base_ms, expires_at_ms);
        if let Some(deadline) = long {
            rows.long_expiry.insert(row, deadline);
        }
        if rows
            .chunks
            .last()
            .is_none_or(|chunk| chunk.len() == ROWS_PER_CHUNK)
        {
            rows.chunks.push(Vec::with_capacity(ROWS_PER_CHUNK));
        }
        if let Some(chunk) = rows.chunks.last_mut() {
            chunk.push(ColdRow {
                hash,
                fingerprint,
                offset: loc.offset,
                len: AtomicU32::new(loc.len),
                expiry,
                last_access_ms: AtomicU32::new(last_access),
            });
        }
        ColdRef {
            region: loc.region,
            row,
        }
    }

    /// A copy of the live row `r` names.
    pub(super) fn hit(&self, r: ColdRef) -> ColdHit {
        let rows = self.regions[r.region as usize].read();
        let row = rows.row(r);
        let expires_at_ms = match row.expiry {
            NEVER_EXPIRES => None,
            LONG_TTL => rows.long_expiry.get(&r.row).copied(),
            delta => Some(rows.base_ms + u64::from(delta)),
        };
        ColdHit {
            hash: row.hash,
            fingerprint: row.fingerprint,
            expires_at_ms,
            loc: SpillLoc {
                region: r.region,
                offset: row.offset,
                len: row.len.load(Ordering::Relaxed),
                generation: rows.generation,
            },
        }
    }

    /// The key hash of the row `r` names.
    pub(super) fn hash_of(&self, r: ColdRef) -> u64 {
        self.regions[r.region as usize].read().row(r).hash
    }

    /// The key hash of the row `r` names, `None` once the row is dead.
    fn live_hash(&self, r: ColdRef) -> Option<u64> {
        let rows = self.regions[r.region as usize].read();
        rows.get(r.row)
            .filter(|row| row.len.load(Ordering::Relaxed) != 0)
            .map(|row| row.hash)
    }

    /// The resident bytes the row `r` names is charged while it lives.
    pub(super) fn charge(&self, r: ColdRef) -> u64 {
        if self.regions[r.region as usize].read().row(r).expiry == LONG_TTL {
            COLD_ENTRY_OVERHEAD_BYTES + COLD_LONG_EXPIRY_BYTES
        } else {
            COLD_ENTRY_OVERHEAD_BYTES
        }
    }

    /// Marks the row `r` names dead. Its slot stays taken until its region is
    /// reset.
    pub(super) fn kill(&self, r: ColdRef) {
        self.regions[r.region as usize]
            .read()
            .row(r)
            .len
            .store(0, Ordering::Relaxed);
    }

    /// Sets the access stamp of the row `r` names.
    pub(super) fn touch(&self, r: ColdRef, stamp: u32) {
        self.regions[r.region as usize]
            .read()
            .row(r)
            .last_access_ms
            .store(stamp, Ordering::Relaxed);
    }

    /// Test-only: files the record `read_for` answers with at `loc` on an
    /// engine with no tier.
    #[cfg(test)]
    pub(super) fn file_record(&self, loc: SpillLoc, key: Bytes, ver: Hlc) {
        self.records.lock().insert(loc, (key, ver));
    }

    /// Test-only: the record [`ColdStore::file_record`] filed at `loc`, with
    /// no value bytes.
    #[cfg(test)]
    pub(super) fn filed_record(&self, loc: SpillLoc) -> Option<ColdRead> {
        self.records
            .lock()
            .get(&loc)
            .map(|(key, ver)| ColdRead::Record {
                key: key.clone(),
                ver: *ver,
                encoded: None,
            })
    }

    /// Test-only: records the thread a record is read on and runs the read
    /// hook.
    #[cfg(test)]
    pub(super) fn note_read(&self) {
        self.read_threads.lock().push(std::thread::current().id());
        let taken = self.read_hook.lock().take();
        if let Some(mut hook) = taken {
            hook();
            self.read_hook.lock().get_or_insert(hook);
        }
    }

    /// Test-only: records the calling thread as one a record is read on,
    /// running no hook.
    #[cfg(test)]
    pub(super) fn note_read_thread(&self) {
        self.read_threads.lock().push(std::thread::current().id());
    }

    /// Test-only: makes `hook` run before each record read.
    #[cfg(test)]
    pub(super) fn set_read_hook(&self, hook: ReadHook) {
        *self.read_hook.lock() = Some(hook);
    }

    /// Test-only: the threads records have been read on since the last call.
    #[cfg(test)]
    pub(super) fn take_read_threads(&self) -> Vec<std::thread::ThreadId> {
        std::mem::take(&mut *self.read_threads.lock())
    }

    /// Test-only: makes `hook` run between each off-lock read of a cold row
    /// and the check that follows it, and inside the lock of a locked read,
    /// where it is passed `true`.
    #[cfg(test)]
    pub(super) fn set_probe_hook(&self, hook: ProbeHook) {
        *self.probe_hook.lock() = Some(hook);
    }

    /// Test-only: runs the hook, which may itself look keys up.
    #[cfg(test)]
    pub(super) fn run_probe_hook(&self, locked: bool) {
        let taken = self.probe_hook.lock().take();
        if let Some(mut hook) = taken {
            hook(locked);
            self.probe_hook.lock().get_or_insert(hook);
        }
    }

    /// The access stamp of the row `r` names.
    pub(super) fn last_access(&self, r: ColdRef) -> u32 {
        self.regions[r.region as usize]
            .read()
            .row(r)
            .last_access_ms
            .load(Ordering::Relaxed)
    }

    /// The bytes one row takes.
    #[cfg(test)]
    pub(super) const fn row_bytes() -> usize {
        size_of::<ColdRow>()
    }

    /// How many rows `region`'s array holds, dead ones included.
    pub(super) fn rows(&self, region: u32) -> u32 {
        let rows = self.regions[region as usize].read().len();
        u32::try_from(rows).expect("invariant: a region holds under 2^32 records")
    }

    /// The generation of `region`'s rows, `None` while it holds none.
    pub(super) fn generation(&self, region: u32) -> Option<u32> {
        let rows = self.regions[region as usize].read();
        (!rows.chunks.is_empty()).then_some(rows.generation)
    }

    /// Drops every row of `region`. No [`ColdRef`] into it may be held
    /// afterwards.
    pub(super) fn reset(&self, region: u32) {
        *self.regions[region as usize].write() = RegionRows::default();
    }
}

/// Whether the fingerprint layout drops the key of a spilled entry expiring
/// at `expires_at_ms`: not where the cache leaves a tombstone for an expired
/// entry (`keeps_ttl_keys`) and the entry has a deadline, since that
/// tombstone is built from the key in RAM. Pure; unit tested directly.
pub(super) fn freezes(expires_at_ms: Option<u64>, keeps_ttl_keys: bool) -> bool {
    !(keeps_ttl_keys && expires_at_ms.is_some())
}

/// Whether a cold row no longer reads at `now_ms`: its deadline has passed,
/// or it is `idle`. The sweep removes such a row and leaves no tombstone.
/// Pure; unit tested directly.
pub(super) fn cold_row_lapsed(expires_at_ms: Option<u64>, idle: bool, now_ms: u64) -> bool {
    idle || expires_at_ms.is_some_and(|deadline| now_ms >= deadline)
}

impl<K, V> Engine<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Selects the fingerprint layout, with rows for `region_count` regions.
    /// The first call decides the layout for the life of the engine; a later
    /// one changes nothing.
    pub(crate) fn init_cold(&self, region_count: u32, policy: ColdPolicy) {
        self.cold
            .get_or_init(|| ColdStore::new(region_count, policy));
    }

    /// Sets [`ColdPolicy::keeps_ttl_keys`], which each install that follows
    /// reads. A no-op in the classic layout.
    pub(crate) fn set_keeps_ttl_keys(&self, keeps_ttl_keys: bool) {
        if let Some(cold) = self.cold.get() {
            cold.policy.write().keeps_ttl_keys = keeps_ttl_keys;
        }
    }

    /// Whether [`Engine::init_cold`] has run.
    pub(crate) fn is_cold_layout(&self) -> bool {
        self.cold.get().is_some()
    }

    /// Moves the entry of `key_bytes`, hashed `hash`, out of the slab into a
    /// cold row pointing at `loc`. The entry stays counted and stays in its
    /// part digest. A no-op in the classic layout or with no such entry.
    pub(super) fn freeze(
        &self,
        stripe: &mut Stripe<K, V>,
        hash: u64,
        key_bytes: &[u8],
        loc: SpillLoc,
        now_ms: u64,
    ) {
        if !self.is_cold_layout() {
            return;
        }
        let SlabEntry::Occupied(occ) =
            stripe
                .live
                .entry(hash, |l| record_key(&l.record) == key_bytes, hasher_for)
        else {
            return;
        };
        let (entry, _vacant) = occ.remove();
        let expires_at_ms = super::expiry::decode_expiry(
            entry.wall_ms,
            entry.expiry,
            record_key(&entry.record),
            &stripe.long_ttl,
        );
        stripe.long_ttl.remove(key_bytes);
        self.file_row(
            stripe,
            hash,
            entry_fingerprint(key_bytes, entry.ver()),
            loc,
            expires_at_ms,
            entry.last_access_ms.load(Ordering::Relaxed),
            now_ms,
        );
    }

    /// Appends a row for the record at `loc`, indexes it in `stripe`, lowers
    /// the stripe's next expiry to the row's deadline and charges the row's
    /// resident bytes. Counts and digests are the caller's. A no-op in the
    /// classic layout.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn file_row(
        &self,
        stripe: &mut Stripe<K, V>,
        hash: u64,
        fingerprint: u64,
        loc: SpillLoc,
        expires_at_ms: Option<u64>,
        last_access: u32,
        now_ms: u64,
    ) {
        let Some(cold) = self.cold.get() else {
            return;
        };
        let r = cold.push(hash, fingerprint, loc, expires_at_ms, last_access, now_ms);
        stripe
            .cold
            .get_or_insert_default()
            .insert_unique(index_hash(hash), r, |&held| index_hash(cold.hash_of(held)));
        if let Some(deadline) = expires_at_ms {
            stripe.next_expiry_ms = stripe.next_expiry_ms.min(deadline);
        }
        if let Some(total) = self.resident_bytes.as_deref() {
            total.fetch_add(cold.charge(r), Ordering::Relaxed);
        }
    }

    /// Takes the row `r` out of `stripe`'s index, marks it dead and returns
    /// its resident bytes. `false`, changing nothing, if the stripe does not
    /// index it.
    pub(super) fn kill_row(&self, stripe: &mut Stripe<K, V>, r: ColdRef) -> bool {
        let Some(cold) = self.cold.get() else {
            return false;
        };
        let Some(index) = stripe.cold.as_mut() else {
            return false;
        };
        let Ok(entry) = index.find_entry(index_hash(cold.hash_of(r)), |&held| held == r) else {
            return false;
        };
        entry.remove();
        if let Some(total) = self.resident_bytes.as_deref() {
            total.fetch_sub(cold.charge(r), Ordering::Relaxed);
        }
        cold.kill(r);
        true
    }

    /// Removes the entry behind the row `r` of stripe `bucket`: kills the
    /// row, XORs its fingerprint out of its part digest and takes it out of
    /// the live count, leaving no tombstone. `damaged` marks the key's part
    /// damaged where a residency set is attached, as a drop of an unreadable
    /// record does. The spill gauge is the caller's, which counts its
    /// departures once. Returns whether the stripe held the row.
    pub(super) fn drop_row(
        &self,
        stripe: &mut Stripe<K, V>,
        bucket: usize,
        r: ColdRef,
        damaged: bool,
    ) -> bool {
        let Some(cold) = self.cold.get() else {
            return false;
        };
        let hit = cold.hit(r);
        if !self.kill_row(stripe, r) {
            return false;
        }
        self.digest[digest_slot(bucket, part_index_from_hash(hit.hash))]
            .fetch_xor(hit.fingerprint, Ordering::Relaxed);
        self.live_count.fetch_sub(1, Ordering::Relaxed);
        if damaged && let Some(residency) = self.residency.get() {
            residency.mark_damaged(crate::store::PartId::from_hash(hit.hash));
        }
        true
    }

    /// The rows of `stripe` whose key hashes to `hash`. Allocates nothing when
    /// there is none.
    pub(super) fn cold_refs(&self, stripe: &Stripe<K, V>, hash: u64) -> Vec<ColdRef> {
        let (Some(cold), Some(index)) = (self.cold.get(), stripe.cold.as_ref()) else {
            return Vec::new();
        };
        index
            .iter_hash(index_hash(hash))
            .copied()
            .filter(|&r| cold.hash_of(r) == hash)
            .collect()
    }

    /// The key hash of every row `stripe` indexes.
    pub(super) fn cold_hashes<'a>(
        &'a self,
        stripe: &'a Stripe<K, V>,
    ) -> impl Iterator<Item = u64> + 'a {
        self.cold
            .get()
            .zip(stripe.cold.as_deref())
            .into_iter()
            .flat_map(|(cold, index)| index.iter().map(|&r| cold.hash_of(r)))
    }

    /// Kills every row of `stripe` whose key hash `released` picks, and
    /// returns how many. Digests, the live count and the spill gauge are the
    /// caller's.
    pub(super) fn release_cold(
        &self,
        stripe: &mut Stripe<K, V>,
        released: impl Fn(u64) -> bool,
    ) -> usize {
        let (Some(cold), Some(index)) = (self.cold.get(), stripe.cold.as_ref()) else {
            return 0;
        };
        let refs: Vec<ColdRef> = index
            .iter()
            .copied()
            .filter(|&r| released(cold.hash_of(r)))
            .collect();
        refs.into_iter()
            .filter(|&r| self.kill_row(stripe, r))
            .count()
    }

    /// Removes the entry of every row of stripe `idx` that is lapsed at
    /// `now_ms` ([`cold_row_lapsed`]), lowers `next` to the earliest deadline
    /// among the rows that stay, and returns how many entries it removed.
    /// Reads no disk and leaves no tombstone: a row has no key or version to
    /// build one from. The spill gauge is the caller's.
    pub(super) fn sweep_cold_locked(
        &self,
        stripe: &mut Stripe<K, V>,
        idx: usize,
        now_ms: u64,
        next: &mut u64,
    ) -> usize {
        let (Some(cold), Some(index)) = (self.cold.get(), stripe.cold.as_ref()) else {
            return 0;
        };
        let mut lapsed = Vec::new();
        for &r in index.iter() {
            let hit = cold.hit(r);
            if self.row_lapsed(r, &hit, now_ms) {
                lapsed.push(r);
            } else if let Some(deadline) = hit.expires_at_ms {
                *next = (*next).min(deadline);
            }
        }
        lapsed
            .into_iter()
            .filter(|&r| self.drop_row(stripe, idx, r, false))
            .count()
    }

    /// Gives back the capacity of a sparse cold index, and the whole index
    /// once it is empty.
    pub(super) fn shrink_cold(&self, stripe: &mut Stripe<K, V>) {
        let (Some(cold), Some(index)) = (self.cold.get(), stripe.cold.as_mut()) else {
            return;
        };
        if index.is_empty() {
            stripe.cold = None;
        } else if super::housekeeping::should_shrink_stripe(index.len(), index.capacity()) {
            index.shrink_to_fit(|&r| index_hash(cold.hash_of(r)));
        }
    }

    /// Removes the entry of every live row in `region`, whose rows were
    /// written in `generation`, and then drops the region's array. Reads no
    /// disk. Rows of another generation are left as they are. Returns how
    /// many entries it removed; the spill gauge is the caller's.
    ///
    /// Only the flusher, or a checkpoint after joining it, appends a row, so
    /// none lands in the region while this runs.
    pub(super) fn reclaim_cold(&self, region: u32, generation: u32) -> usize {
        let Some(cold) = self.cold.get() else {
            return 0;
        };
        if cold.generation(region) != Some(generation) {
            return 0;
        }
        let mut removed = 0usize;
        for row in 0..cold.rows(region) {
            let r = ColdRef { region, row };
            let Some(hash) = cold.live_hash(r) else {
                continue;
            };
            let bucket = stripe_index_from_hash(hash);
            let mut stripe = self.stripes[bucket].write();
            if self.drop_row(&mut stripe, bucket, r, false) {
                removed += 1;
            }
        }
        cold.reset(region);
        removed
    }
}
