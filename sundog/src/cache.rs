//! The typed cache handle and its builder. `Cache<K, V>` wraps
//! `Arc<Shard<K, V>>`; a local read decodes its own stored record under the stripe's read lock.
//!
//! [`CacheBuilder::open`] checks the requested [`Mode`] against what live
//! peers advertise for the same name before registering the shard, and
//! advertises its own choice on success.
//!
//! [`Cache::merge`] folds a value into the configured
//! [`ConflictResolver`] without a read; [`CacheBuilder::merge_coalesce_window`]
//! coalesces consecutive `merge`, `merge_with_ttl`, `merge_sequenced` and
//! `merge_sequenced_with_ttl` calls to one key into a single record per window
//! instead of one per call.

// The owner read path: asking the owners of a key and decoding their answers.
mod fetch;
// The owner read path for many keys: batched requests to each owner.
mod fetch_many;
// Load routing: choosing the node a miss loads on, and the refresh-ahead task.
mod load;
// The checks and setup `CacheBuilder::open` runs before it spawns the loops.
mod open;
// Warm-reopen reconciliation of spill-reloaded buckets against their peers.
mod reconcile;
// The background loops a cache runs: fan-out, merge coalescing, warm-up, rebalancing.
mod tasks;

use std::collections::HashMap;
use std::hash::Hash;
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use smol_str::SmolStr;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::cluster::Cluster;
#[cfg(doc)]
use crate::config::ClusterConfig;
use crate::error::CacheError;
use crate::explain::{DistributedRead, ReadExplanation, ReadSource};
use crate::node::NodeId;
use crate::store::crdt::WriterId;
#[cfg(feature = "spill")]
use crate::store::spill::SpillConfig;
use crate::store::{
    ConflictResolver, Event, Lifetime, Loader, LocalRearm, LwwResolver, Mode, PartId, Shard,
    ShardOps, Ttl, Weigher, encode_key,
};
use crate::verdict;

use fetch::{LocalCopy, OwnerAnswer, other_owners};
use load::routes_loads;
#[cfg(feature = "spill")]
use open::attach_spill_and_record_warm;
use open::{
    LoadConfig, OpenGuard, attach_ownership, await_first_gossip_round, await_initial_peers,
    mode_mismatch, reserve_name, tear_down, tti_clamped_to_ms, validate_limits,
    validate_load_config, validate_merge_window, validate_mode,
};
use tasks::spawn_cache_tasks;

/// Builds a [`Cache`]: own-and-return, per house style.
#[must_use]
pub struct CacheBuilder<K, V> {
    cluster: Cluster,
    name: SmolStr,
    mode: Mode,
    max_capacity: u64,
    max_resident_bytes: u64,
    ttl: Option<Duration>,
    tti: Option<Duration>,
    capacity_hint: Option<u64>,
    resolver: Arc<dyn ConflictResolver>,
    weigher: Option<Weigher<K, V>>,
    #[cfg(feature = "spill")]
    spill: Option<SpillConfig>,
    merge_coalesce_window: Duration,
    prefold_enabled: bool,
    loader: Option<Loader<K, V>>,
    batch_window: Option<(Duration, usize)>,
    refresh_ahead: Option<f64>,
    /// The clock this cache's shard reads, in place of the system clock.
    #[cfg(test)]
    clock: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    marker: PhantomData<fn() -> (K, V)>,
}

impl<K, V> CacheBuilder<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub(crate) fn new(cluster: Cluster, name: SmolStr) -> Self {
        Self {
            cluster,
            name,
            mode: Mode::Invalidation,
            max_capacity: u64::MAX,
            max_resident_bytes: u64::MAX,
            ttl: None,
            tti: None,
            capacity_hint: None,
            resolver: Arc::new(LwwResolver),
            weigher: None,
            #[cfg(feature = "spill")]
            spill: None,
            merge_coalesce_window: Duration::ZERO,
            prefold_enabled: true,
            loader: None,
            batch_window: None,
            refresh_ahead: None,
            #[cfg(test)]
            clock: None,
            marker: PhantomData,
        }
    }

    /// Reads time from `clock` instead of the system clock, so a test moves
    /// every node's notion of time at once. A test cluster gives every node
    /// the same clock. Absent from the `sim` build, which compiles no
    /// loopback-cluster tests.
    #[cfg(all(test, not(feature = "sim")))]
    pub(crate) fn clock(mut self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Sets the cache's clustering mode. Default: [`Mode::Invalidation`].
    pub fn mode(mut self, mode: Mode) -> Self {
        self.mode = mode;
        self
    }

    /// Bounds local entry count. Default: unbounded. A write that takes
    /// the cache past it evicts the least recently used of a sample of the
    /// other entries, and its own entry only when nothing else is left.
    pub fn max_capacity(mut self, max_capacity: u64) -> Self {
        self.max_capacity = max_capacity;
        self
    }

    /// Sets a soft memory ceiling on this node's copy of the cache, in the
    /// bytes [`Cache::resident_bytes`] reports. A local write that finds the
    /// ceiling reached fails with [`CacheError::OverMemoryCeiling`] instead
    /// of growing memory, and a [`Cache::get_or_load`] fill returns its
    /// value without storing it. Removals and writes arriving from peers
    /// are always accepted, so replicas keep identical contents in every
    /// mode, and resident bytes can pass the ceiling by what peers send.
    /// Unlike [`CacheBuilder::max_capacity`], nothing is evicted, so this is
    /// allowed in [`Mode::Replicated`] and [`Mode::Distributed`] without a
    /// spill tier. Default: no ceiling, and then no byte counting either:
    /// [`Cache::resident_bytes`] is `None` and writes skip the check.
    pub fn max_resident_bytes(mut self, bytes: u64) -> Self {
        self.max_resident_bytes = bytes;
        self
    }

    /// Hints this shard's expected local entry count so each stripe's arena
    /// and index preallocate instead of growing one insert at a time. Pass
    /// this node's own expected resident share, never the cluster-wide total
    /// in `Mode::Distributed`. Clamped to [`CacheBuilder::max_capacity`] at
    /// [`CacheBuilder::open`] unless [`CacheBuilder::weigher`] is set, since a
    /// weigher turns `max_capacity` into a weight budget, not an entry count.
    /// Each stripe presizes for at most 1024 entries, so a hint above 1 Mi
    /// entries presizes that much and the stripes grow past it as usual.
    /// The presize is a floor: the background shrink, the expiry sweep and
    /// the compaction pass shrink a sparse stripe to its live count or to
    /// its presize, whichever is larger, and never below it.
    pub fn capacity_hint(mut self, entries: u64) -> Self {
        self.capacity_hint = Some(entries);
        self
    }

    /// Sets the cache's default lifespan (TTL): every write is stamped with
    /// an absolute `expires_at_ms` that replicates with the record, so an
    /// entry expires at the same instant everywhere. Default: no expiry.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Sets a local-only max-idle (TTI), not cluster-replicated. Capped at
    /// about 48.7 days: a longer `tti` opens with the cap as its effective
    /// value and logs one warning that names both. A `tti` under one
    /// millisecond is rejected at [`CacheBuilder::open`]. Default: no idle
    /// expiry.
    pub fn tti(mut self, tti: Duration) -> Self {
        self.tti = Some(tti);
        self
    }

    /// Overrides the [`ConflictResolver`] that decides which of two
    /// differently-versioned records for the same key wins. Default:
    /// [`LwwResolver`], last-write-wins by [`crate::Hlc`].
    ///
    /// A merging resolver, such as [`crate::crdt::PnCounterResolver`] or
    /// [`crate::crdt::OrSetResolver`], folds both records into one value
    /// instead, in every mode. It fits a count or a set of members that
    /// several nodes update at once and that the cache itself owns; a copy
    /// of data that lives elsewhere keeps the default. Nodes compare a
    /// cache's mode when it opens, not its resolver, so open the cache with
    /// the same resolver on every node. The book's
    /// [Choosing a resolver](https://zerosize-dev.github.io/sundog/resolvers.html)
    /// page says when a merging resolver fits and how its values expire.
    pub fn resolver(mut self, resolver: Arc<dyn ConflictResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    /// Sets the window [`Cache::merge`], [`Cache::merge_with_ttl`],
    /// [`Cache::merge_sequenced`] and [`Cache::merge_sequenced_with_ttl`]
    /// coalesce consecutive calls to one key within: instead of each call
    /// applying (and replicating) on its own, they fold in memory through
    /// the configured [`CacheBuilder::resolver`], each call carrying its own
    /// deadline, and apply once, when the window that opened at the first of
    /// those calls elapses. Default: zero, so every `Cache::merge` call
    /// applies at once, equivalent to [`Cache::insert`] under a merging
    /// resolver.
    ///
    /// A fold waits at most one window, and [`Cache::close`] or
    /// [`Cluster::shutdown`] applies and sends every fold still waiting. A
    /// node that crashes loses the folds pending in its windows, up to one
    /// window of merges per key.
    ///
    /// With a nonzero window the cache exports `sundog_merge_pending{cache}`,
    /// the folds waiting, and `sundog_merge_flushed_total{cache}`, the folds
    /// that left their window to be applied or forwarded.
    ///
    /// [`CacheBuilder::open`] returns
    /// [`CacheError::MergeWindowRequiresMergingResolver`] for a nonzero
    /// window combined with a resolver whose [`ConflictResolver::merges`]
    /// is `false`: a resolver that only ever picks a side would make
    /// coalescing silently drop every fold but the one that looks newest,
    /// not what [`Cache::merge`]'s docs promise.
    pub fn merge_coalesce_window(mut self, window: Duration) -> Self {
        self.merge_coalesce_window = window;
        self
    }

    /// Flips `engine::Engine::apply_many`'s pre-fold on or off for this
    /// cache's shard, `true` (pre-folding on) by default. `#[doc(hidden)]`:
    /// the real engine-level toggle, reachable from an integration-test
    /// binary outside this crate through
    /// [`crate::store::Shard::with_prefold_enabled`]; a benchmark
    /// measuring pre-fold's own effect is the only caller that ever needs
    /// it off, to compare against the unfolded per-record path
    /// `apply_many` otherwise always takes. Never call this outside a
    /// benchmark or test.
    #[doc(hidden)]
    pub fn prefold_enabled(mut self, enabled: bool) -> Self {
        self.prefold_enabled = enabled;
        self
    }

    /// Sets a custom per-entry weigher for size-bounded eviction:
    /// `max_capacity` becomes a weight budget rather than an entry count.
    ///
    /// Every entry weighs at least `1`: a weigher that returns `0` is
    /// treated as returning `1`, so an entry always counts against
    /// `max_capacity` and stays evictable.
    pub fn weigher<W>(mut self, weigher: W) -> Self
    where
        W: Fn(&K, &V) -> u32 + Send + Sync + 'static,
    {
        self.weigher = Some(Box::new(weigher));
        self
    }

    /// Registers the loader [`Cache::load`] and [`Cache::load_many`] answer
    /// a miss through, one that reads many keys in one call, such as one
    /// `SELECT … WHERE id IN (…)`. A key missing from the returned map is
    /// one the source does not hold. Replaces any loader set before.
    pub fn batch_loader<F, Fut, E>(mut self, load: F) -> Self
    where
        F: Fn(Vec<K>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<HashMap<K, V>, E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        self.loader = Some(Loader::batch(load));
        self
    }

    /// [`CacheBuilder::batch_loader`] for a source read one key at a time:
    /// `None` for a key it does not hold. The keys of one batch load
    /// concurrently. Replaces any loader set before.
    pub fn loader<F, Fut, E>(mut self, load: F) -> Self
    where
        F: Fn(K) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Option<V>, E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        self.loader = Some(Loader::single(load));
        self
    }

    /// Collects the keys this node misses within `window` of the first into
    /// one loader call of at most `max_keys` keys; a larger batch splits
    /// into concurrent calls. Default: a zero window, so each call loads
    /// the keys it misses at once, at most
    /// [`crate::store::DEFAULT_MAX_BATCH_KEYS`] a call. Needs a loader.
    pub fn batch_window(mut self, window: Duration, max_keys: usize) -> Self {
        self.batch_window = Some((window, max_keys));
        self
    }

    /// Reloads an entry before it expires: a read that finds the entry in
    /// its last `1 - fraction` of the cache's [`CacheBuilder::ttl`], `0.8`
    /// for the last fifth, answers with it and asks for one reload through
    /// the loader. Every read asks: `get`, `get_sync`, `load`, `load_many`,
    /// `get_or_load` and `get_or_insert_with` alike, the last two reloading
    /// through the cache's loader, not the one the call passes.
    ///
    /// The window is judged from the entry's expiry alone: an entry is due
    /// once the time left before it expires is at most `1 - fraction` of
    /// the default TTL. [`Cache::touch`], [`Cache::expire`] and a leading
    /// clock move the expiry and nothing else, so they never shift the
    /// point inside the lifetime. An entry written with a TTL other than
    /// the default, by `insert_with_ttl` or `expire`, is due in the same
    /// last stretch of the default TTL: one with a longer lifetime waits
    /// for it, and one whose whole lifetime is no longer than it is due
    /// from its first read. An entry that never expires is never due.
    ///
    /// One node reloads each key, the one its loads gather on, and its new
    /// value replaces the entry like any write, so a hot key never expires
    /// and its source sees one load per lifetime. In `Replicated` and
    /// `Distributed` caches that node must itself have `refresh_ahead` on:
    /// a peer picks among the nodes that advertise it, and reloads the key
    /// itself when none does. A write, removal, [`Cache::touch`],
    /// [`Cache::expire`] or [`Cache::persist`] that lands while the loader
    /// runs wins, and the reloaded value is discarded. A reload the source
    /// fails keeps the entry until it expires; one that finds the key gone
    /// leaves it to expire. [`Cache::close`] and [`Cluster::shutdown`]
    /// drop a reload still waiting on the loader.
    /// Needs a loader and a [`CacheBuilder::ttl`], and works in every
    /// [`Mode`] but [`Mode::Invalidation`]; `fraction` must lie strictly
    /// between 0 and 1.
    pub fn refresh_ahead(mut self, fraction: f64) -> Self {
        self.refresh_ahead = Some(fraction);
        self
    }

    /// Configures the local SSD/NVMe spill tier: once `max_capacity` is
    /// exceeded, eviction demotes the coldest entries onto disk instead of
    /// discarding them, extending capacity beyond RAM. A value on its way to
    /// disk stays in RAM, on top of `max_capacity`, until the flusher writes
    /// it. Off by default.
    #[cfg(feature = "spill")]
    pub fn spill(mut self, cfg: SpillConfig) -> Self {
        self.spill = Some(cfg);
        self
    }

    /// Opens the cache: builds the local shard, registers it in the
    /// cluster's shard registry, and, unless `mode` is [`Mode::Local`],
    /// starts fanning local writes out to the mesh per `mode`.
    ///
    /// For [`Mode::Replicated`], also runs state transfer before
    /// returning: a full snapshot from the lowest-node-id live peer, then
    /// one anti-entropy round against that donor, bounded by
    /// `ClusterConfig::state_transfer_budget`; a cache too large to finish
    /// opens with a partial copy anti-entropy tops up. For
    /// [`Mode::Distributed`], the same open()-time transfer instead pulls
    /// only this node's own parts, per its freshly computed ownership
    /// view; a transfer that lands, finds nothing to pull, or times out
    /// repeatedly all still open the cache warm.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::AlreadyOpen`] if a cache named `name` is
    /// already open in this process; [`CacheError::TooFewOwners`] if
    /// `mode` is [`Mode::Distributed`] with an `owners` count under 2;
    /// [`CacheError::TombstoneTtlInsideReleaseWindow`] or
    /// [`CacheError::ZeroStateTransferBudget`] if `mode` is
    /// [`Mode::Distributed`] under a `tombstone_ttl` shorter than the bucket
    /// release window or a zero `state_transfer_budget`;
    /// [`CacheError::InvalidConfig`] if `max_capacity` is zero or `tti` is
    /// under one millisecond;
    /// [`CacheError::ReplicatedWithLocalEviction`] if `mode` is
    /// [`Mode::Replicated`] or [`Mode::Distributed`] with `tti` set, or
    /// `max_capacity` set with no `spill` tier configured (`tti` is
    /// rejected unconditionally, spill or not, since it is local-only by
    /// design); `CacheError::InvalidSpillConfig`, with the `spill` feature
    /// compiled in, for an invalid `spill` config or a cache `name` that is
    /// not a single path component (empty, `.`, `..`, containing `/`, `\\` or
    /// NUL, or absolute) when a `spill` tier is set; and
    /// [`CacheError::ModeMismatch`], best-effort, if a live peer already
    /// advertises `name` under a different [`Mode`]: the check covers the
    /// advertisements this node has received, once before the open builds
    /// the cache and again just before it advertises its own mode. A node
    /// with seeds and no known peer first waits for its first gossip round,
    /// five gossip intervals at most and never over two seconds, and a
    /// `Mode::Distributed` open waits under `state_transfer_budget`. A
    /// conflict that arrives later is logged at `error`, not returned.
    ///
    /// # Cancel safety
    ///
    /// The future is cancel-safe. Dropping it before it returns, as
    /// `tokio::time::timeout` or a `select!` branch does, closes the cache it
    /// registered the way [`Cache::close`] does: the background tasks stop,
    /// the spill tier closes (with the checkpoint `SpillConfig::warm_reopen`
    /// asks for, when a runtime runs the close), and the name leaves the
    /// cluster with its gossiped mode and loader. A drop that finds no runtime
    /// to run the close on, or whose close the runtime drops before it ends,
    /// frees the name and closes the spill tier without the checkpoint, so the
    /// next open of a `warm_reopen` cache starts cold. An `open` of the same
    /// name that starts meanwhile waits for that close and then proceeds, so a
    /// retry after a timeout is not refused with [`CacheError::AlreadyOpen`].
    /// [`Cluster::shutdown`] waits for a close that is running.
    ///
    /// # Panics
    ///
    /// Panics if the shard registry lock is poisoned.
    #[expect(
        clippy::too_many_lines,
        reason = "one builder's whole open sequence -- validate, seed ownership, register, \
                  attach spill, advertise, spawn tasks -- reads best kept together rather than \
                  fragmented across helpers that would each need most of the same state passed in"
    )]
    pub async fn open(self) -> Result<Cache<K, V>, CacheError> {
        let Self {
            cluster,
            name,
            mode,
            max_capacity,
            max_resident_bytes,
            ttl,
            tti,
            capacity_hint,
            resolver,
            weigher,
            #[cfg(feature = "spill")]
            spill,
            merge_coalesce_window,
            prefold_enabled,
            loader,
            batch_window,
            refresh_ahead,
            #[cfg(test)]
            clock,
            marker: _,
        } = self;

        #[cfg(feature = "spill")]
        let spill_configured = spill.is_some();
        #[cfg(not(feature = "spill"))]
        let spill_configured = false;

        let local_eviction = tti.is_some() || (max_capacity != u64::MAX && !spill_configured);
        validate_mode(&name, mode, local_eviction, cluster.config())?;

        if let Err(reason) = validate_limits(max_capacity, tti) {
            return Err(CacheError::InvalidConfig {
                cache: name,
                reason,
            });
        }
        if let Some(effective_ms) = tti_clamped_to_ms(tti) {
            tracing::warn!(
                cache = %name,
                requested_tti = ?tti,
                effective_tti_ms = effective_ms,
                "tti exceeds the idle-stamp range; entries idle out at the effective tti"
            );
        }

        if !validate_merge_window(merge_coalesce_window, resolver.merges()) {
            return Err(CacheError::MergeWindowRequiresMergingResolver { cache: name });
        }

        let refresh_permille = match validate_load_config(LoadConfig {
            has_loader: loader.is_some(),
            has_batch_window: batch_window.is_some(),
            refresh_ahead,
            has_ttl: ttl.is_some(),
            mode,
        }) {
            Ok(permille) => permille,
            Err(reason) => {
                return Err(CacheError::InvalidLoadConfig {
                    cache: name,
                    reason,
                });
            }
        };
        let loader = match (loader, batch_window) {
            (Some(loader), Some((window, max_keys))) => Some(loader.with_window(window, max_keys)),
            (loader, _) => loader,
        };

        #[cfg(feature = "spill")]
        if let Some(cfg) = &spill
            && let Err(reason) = cfg
                .validate()
                .and_then(|()| crate::store::spill::validate_cache_name(&name))
        {
            return Err(CacheError::InvalidSpillConfig {
                cache: name,
                reason,
            });
        }

        // A `Distributed` open waits for its first peer below, once it holds
        // the shard; the other clustered modes wait here, so the check sees
        // the modes that peer gossips. `Local` talks to no peer.
        if matches!(mode, Mode::Invalidation | Mode::Replicated) {
            await_first_gossip_round(&cluster).await;
        }
        if let Some(error) = mode_mismatch(&cluster, &name, mode) {
            return Err(error);
        }

        let mut shard = Shard::<K, V>::new(
            name.clone(),
            mode,
            cluster.node_id(),
            max_capacity,
            ttl,
            tti,
        )
        .with_cluster_config(cluster.config())
        .with_resolver(resolver)
        .with_merge_seq_counter(cluster.merge_seq_counter(&name))
        .with_merge_coalesce_window(merge_coalesce_window)
        .with_prefold_enabled(prefold_enabled)
        .with_max_resident_bytes(max_resident_bytes);
        #[cfg(test)]
        if let Some(clock) = clock {
            shard = shard.with_clock(clock);
        }
        // `with_capacity_hint`/`with_weigher` each carry the other's setting
        // forward, so order is free. Skips the clamp when a weigher is set.
        if let Some(hint) = capacity_hint {
            let hint = if weigher.is_some() {
                hint
            } else {
                hint.min(max_capacity)
            };
            shard = shard.with_capacity_hint(hint);
        }
        if let Some(weigher) = weigher {
            shard = shard.with_weigher(move |key: &K, value: &V| weigher(key, value));
        }
        let has_loader = loader.is_some();
        if let Some(loader) = loader {
            shard = shard.with_loader(loader);
        }
        if let Some(permille) = refresh_permille {
            shard = shard.with_refresh_ahead(permille);
        }
        // Bounded wait for a first known peer, `Mode::Distributed` only,
        // before `attach_ownership` computes the first view; see
        // `should_await_first_peer` for when this waits. Runs even
        // for a cold open, since a view computed once a peer shows up beats
        // one computed alone. `membership_settled` records whether the wait
        // landed a peer; `distributed_warm_and_rebalance` uses it to gate the
        // sole-owner shortcut for a part this open's spill tier replayed.
        let membership_settled = if matches!(mode, Mode::Distributed { .. }) {
            await_initial_peers(&cluster).await
        } else {
            true
        };
        let (shard, distributed) = attach_ownership(shard, &cluster, &name, mode);
        let shard = Arc::new(shard);

        let cancel = cluster.cancel_token().child_token();
        let tasks = TaskTracker::new();
        // Registered, the shard receives its peers' record batches before its
        // spill tier runs; it drops them until `attach_spill` returns.
        #[cfg(feature = "spill")]
        if spill.is_some() {
            shard.hold_inbound_until_attached();
        }
        reserve_name(&cluster, &name, &shard).await?;
        let guard = OpenGuard::new(&cluster, &shard, &cancel, &tasks);

        // Only the `open()` that won the reservation above ever attaches a
        // spill tier. `Shard::attach_spill` runs through `&self`; its
        // `Engine`/`SpillRead` fields are `OnceLock`s, so it runs on a
        // shard already `Arc`-shared in the registry. A failure here rolls
        // the reservation back through the guard: nothing has advertised or
        // scheduled tasks for this name yet, so releasing it is enough. A
        // success threads whether the tier landed a warm reopen into
        // `distributed`, so `distributed_warm_and_rebalance` knows which owned
        // parts get eager reconciliation instead of an ordinary cold pull.
        #[cfg(feature = "spill")]
        let mut distributed = distributed;
        #[cfg(feature = "spill")]
        if let Err(source) = attach_spill_and_record_warm(&shard, spill.as_ref(), &mut distributed)
        {
            guard.abort();
            return Err(CacheError::SpillUnavailable {
                cache: name.clone(),
                source,
            });
        }

        // The last check before the mode is gossiped: it sees the modes of
        // the peers the waits above landed and of any gossip that arrived
        // while the shard was built.
        if let Some(error) = mode_mismatch(&cluster, &name, mode) {
            guard.abort();
            return Err(error);
        }
        cluster.advertise_cache_mode(&name, mode);
        if has_loader {
            cluster.advertise_loader(&name);
        }
        if refresh_permille.is_some() {
            cluster.advertise_refresh(&name);
        }
        // `Replicated` and `Distributed` both have something to receive
        // before they can donate; every other mode is warm the moment it
        // opens.
        if matches!(mode, Mode::Local | Mode::Invalidation) {
            cluster.mark_warm(&name);
        }

        spawn_cache_tasks(
            &cluster,
            &shard,
            &name,
            mode,
            &cancel,
            &tasks,
            distributed,
            membership_settled,
        )
        .await;
        guard.disarm();

        Ok(Cache {
            shard,
            cluster,
            cancel,
            tasks,
        })
    }
}

/// A typed handle to one named, possibly-clustered cache. Cheap to
/// `Clone`; every clone shares the same underlying [`Shard`] and the same
/// background tasks.
#[derive(Clone)]
pub struct Cache<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    shard: Arc<Shard<K, V>>,
    cluster: Cluster,
    cancel: CancellationToken,
    tasks: TaskTracker,
}

impl<K, V> std::fmt::Debug for Cache<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cache")
            .field("name", &self.shard.name())
            .field("mode", &self.shard.mode())
            .finish_non_exhaustive()
    }
}

impl<K, V> Cache<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// This cache's name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.shard.name()
    }

    /// Per-stripe `live` arena capacities; see [`crate::store::Shard::stripe_capacities`].
    /// `#[doc(hidden)]` test accessor reaching the private `shard` field. Test/benchmark only.
    #[doc(hidden)]
    #[must_use]
    pub fn stripe_capacities(&self) -> Vec<usize> {
        self.shard.stripe_capacities()
    }

    /// This node's current [`WriterId`]: its own [`Cluster::node_id`] paired
    /// with the cluster's current membership incarnation. Every caller of
    /// a merging cache's [`Cache::merge`], including the CRDT types' own
    /// `local_delta`/`add` constructors, should build its writer identity
    /// from this rather than a bare [`NodeId`], so a restart writes from
    /// a fresh slot the
    /// compaction sweep has never seen, instead of resuming (or colliding
    /// with) whatever this node wrote under its previous incarnation.
    /// Stable for the process's lifetime; every clone of this `Cache`
    /// returns the same value, since they share one underlying cluster
    /// membership.
    #[must_use]
    pub fn writer_id(&self) -> WriterId {
        WriterId::new(self.cluster.node_id(), self.cluster.local_incarnation())
    }

    /// Reads `key`, without triggering read-through.
    pub async fn get(&self, key: &K) -> Option<V> {
        self.shard.get(key).await
    }

    /// [`Cache::get`] without an async runtime.
    #[must_use]
    pub fn get_sync(&self, key: &K) -> Option<V> {
        self.shard.get_sync(key)
    }

    /// [`Cache::get`] for many keys: the map holds every key this node has a
    /// value for, and a key without one is left out. It reads this node's
    /// copy only, without triggering read-through and without asking any
    /// other node.
    ///
    /// Duplicate keys are read once. The keys are read under one stripe lock
    /// per distinct anti-entropy bucket among them, where a bucket with more
    /// than 64 of the keys is read in holds of 64, and the call yields to the
    /// runtime each time it has read 1024 keys. Each value is decoded under
    /// the lock, as [`Cache::get`] decodes it. The result is not a snapshot
    /// across keys: a write that runs during the call shows in some keys and
    /// not others. A key that fails to encode is a miss. A spilled entry is
    /// read from disk and promoted as [`Cache::get`] does. No read takes a
    /// TTL.
    ///
    /// Counts `sundog_cache_hits_total{cache}` once for each distinct key
    /// returned and `sundog_cache_misses_total{cache}` once for each distinct
    /// key left out. A batch read is not sampled into
    /// `sundog_read_duration_seconds`.
    pub async fn get_many(&self, keys: impl IntoIterator<Item = K>) -> HashMap<K, V> {
        self.shard.get_many(keys).await
    }

    /// Reads `key`: local if this node owns its part (no network,
    /// counted `sundog_fetch_total{outcome="local"}`), otherwise one request
    /// to a live owner, tried in rendezvous-score order until one answers.
    /// Never promotes the fetched value into the local store; [`Cache::get`]
    /// for the same key immediately afterward is still a miss on this node.
    /// A part this node owns but has not yet pulled from a co-owner is
    /// cold: a local miss there asks the other owners, and when none of
    /// them answers from a warm copy it returns
    /// [`CacheError::FetchUnavailable`] rather than a miss it cannot vouch
    /// for, since the part's previous owner can still hold the record
    /// through its disown grace. A part this node owns alone because the
    /// failure detector dropped its other owners stays cold the same way,
    /// for up to [`ClusterConfig::state_transfer_budget`], since an owner
    /// dropped that way can be stalled or across a partition and still hold
    /// the key. A part that dropped a damaged spilled record is cold too,
    /// until a pull of it from a co-owner lands, or, with no other owner,
    /// until this node serves what it holds. While ownership moves, a hit can
    /// be stale:
    /// a node this node's view still lists as an owner may already have
    /// given the part up, and its copy lacks the writes and deletes made
    /// since. Once the views agree the key reads its current value.
    ///
    /// On a [`Mode::Distributed`] cache, an entry spilled to this node's disk
    /// that cannot be read, because the read fails or the record is damaged
    /// or does not decode, never answers a fetch: after one more look at it
    /// the key's other owners are asked, as for a cold miss, and the fetch
    /// returns their record or their miss, or
    /// [`CacheError::FetchUnavailable`] when none of them can answer. A
    /// damaged or undecodable entry is dropped by the read that finds it, and
    /// the key's part counts as cold until it is pulled again. [`Cache::get`]
    /// reads an entry it cannot read as a miss.
    ///
    /// On a cache that isn't [`Mode::Distributed`] this
    /// is [`Cache::get`] wrapped in `Ok`, counted `outcome="local"`
    /// unconditionally, so callers don't need to branch on mode.
    ///
    /// A fetch that asks an owner records its duration in
    /// `sundog_fetch_duration_seconds{cache,outcome}` under its outcome:
    /// `remote`, `miss`, `error`, or `local` when a changed ownership view
    /// hands the key back to this node after an owner was asked. A fetch
    /// that asks no owner is not timed. Each fetch runs in a debug-level
    /// `sundog.fetch` span carrying the cache, the last owner asked (this
    /// node for a local answer), the outcome (none for a key that fails to
    /// encode) and the number of owner requests.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if `key` fails to encode, and
    /// [`CacheError::FetchUnavailable`] if every owner is unreachable,
    /// times out (`crate::config::ClusterConfig::fetch_timeout` per
    /// attempt) or declines while this node's own copy cannot answer (cold,
    /// distrusted or unreadable), distinct from a genuine miss, which
    /// returns `Ok(None)`.
    /// An owner whose ownership view differs from this node's is retried
    /// with a short jittered backoff before the next owner is tried.
    /// [`Cache::explain`] shows how a fetch of a key decides, without
    /// fetching it.
    pub async fn fetch(&self, key: &K) -> Result<Option<V>, CacheError> {
        let span = tracing::debug_span!(
            "sundog.fetch",
            cache = %self.shard.name(),
            owner = tracing::field::Empty,
            outcome = tracing::field::Empty,
            attempts = 0u32,
        );
        let fetch = self.fetch_in(key, &span);
        tracing::Instrument::instrument(fetch, span.clone()).await
    }

    /// [`Cache::fetch`] for many keys: the map holds every key that has a
    /// value, and a key without one is left out. Each key is answered as
    /// [`Cache::fetch`] answers it: from this node's own copy where that copy
    /// can answer, and otherwise by the key's owners in rendezvous order.
    ///
    /// The call is all or nothing. On `Ok`, a left-out key is a miss that an
    /// owner vouches for, what [`Cache::fetch`] returning `Ok(None)` means.
    /// When any key has no owner that can answer, the call still reads every
    /// other key and then fails, so split a very large batch. The result is
    /// not a snapshot: keys are read at different instants. Duplicate keys
    /// are read once. Nothing fetched is stored in the local store. No read
    /// takes a TTL. On a [`Mode::Distributed`] cache, a spilled entry this
    /// node cannot read from disk is asked of the key's other owners, as
    /// [`Cache::fetch`] asks them, while [`Cache::get_many`] leaves its key
    /// out.
    ///
    /// Each owner gets its keys in one request, split at
    /// [`crate::wire::FETCH_MANY_KEYS`] keys and
    /// [`crate::wire::FETCH_MANY_KEY_BYTES`] of key bytes, and asked again
    /// for the keys a reply leaves out, because the reply is full or the
    /// owner's next run of keys would end past its reading time, half of
    /// `fetch_timeout`. An owner that speaks a protocol older than
    /// [`crate::wire::PROTOCOL_FETCH_MANY`] gets one request per key, a few
    /// at a time. Each request is bounded by
    /// `ClusterConfig::fetch_timeout`. On a cache that isn't
    /// [`Mode::Distributed`] this is [`Cache::get_many`] wrapped in `Ok`.
    ///
    /// Each distinct key counts in `sundog_fetch_total{cache,outcome}` as a
    /// [`Cache::fetch`] of it does: `local`, `remote`, `miss` or `error`. A
    /// key queued for an owner records one sample of
    /// `sundog_fetch_duration_seconds{cache,outcome}`, the time from the start
    /// of the call to the moment the key ended: an owner's reply, or this
    /// node's own read or decision. Each key read from this node's copy also
    /// counts in `sundog_cache_hits_total{cache}` or
    /// `sundog_cache_misses_total{cache}`. Each call runs in a debug-level
    /// `sundog.fetch_many` span carrying the cache, the distinct key count
    /// and the owner requests sent.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] on a [`Mode::Distributed`] cache if a
    /// key fails to encode, before any read; on any other cache such a key is
    /// a miss. Returns [`CacheError::FetchUnavailable`] if any key has no
    /// owner that can answer: every owner unreachable, timed out, declining,
    /// or stale for a whole `fetch_timeout`, or a key too large to fit a
    /// request frame.
    pub async fn fetch_many(
        &self,
        keys: impl IntoIterator<Item = K>,
    ) -> Result<HashMap<K, V>, CacheError> {
        let span = tracing::debug_span!(
            "sundog.fetch_many",
            cache = %self.shard.name(),
            keys = tracing::field::Empty,
            requests = 0u64,
        );
        let fetch = self.fetch_many_in(keys, &span);
        tracing::Instrument::instrument(fetch, span.clone()).await
    }

    /// The live owners of `key`'s part, in rendezvous score order.
    /// `vec![self.cluster.node_id()]` on a cache that isn't
    /// [`Mode::Distributed`].
    #[must_use]
    pub fn owners_of(&self, key: &K) -> Vec<NodeId> {
        let Some(view) = self.shard.ownership_view() else {
            return vec![self.cluster.node_id()];
        };
        let Ok(key_bytes) = encode_key(key) else {
            return Vec::new();
        };
        view.owners_of(PartId::of_key(&key_bytes)).to_vec()
    }

    /// Why a read of `key` answers what it answers on this node: what this
    /// node stores for the key and, on a [`Mode::Distributed`] cache, this
    /// node's residency marks for the key's part, what its own copy makes
    /// of a [`Cache::fetch`], what it answers a peer's fetch, what each
    /// other owner answers, and where a fetch takes its answer.
    ///
    /// It is not a read. It calls no get, fetch or loader, counts no hit,
    /// miss, fetch or loader metric, opens no `sundog.fetch` span, touches
    /// no idle timer of this node's copy, takes no TTL, starts no refresh
    /// and promotes no spilled entry. A spilled entry is reported from its
    /// pointer, without a disk read. Under the spill tier's fingerprint
    /// index, the record of a key spilled without one is read for its
    /// version: a record that cannot be used drops its row, and one that
    /// cannot be read is [`LocalRecord::Unreadable`](crate::explain::LocalRecord::Unreadable),
    /// so [`DistributedRead::local_read`] and
    /// [`DistributedRead::serves_peers`] say what a fetch here and a peer's
    /// fetch make of it. An entry past its expiry or idle whose record cannot
    /// be read is [`LocalRecord::Absent`](crate::explain::LocalRecord::Absent).
    ///
    /// The explanation is a snapshot taken in order: the ownership view,
    /// the residency marks, the local record, then the other owners. Each
    /// other owner is asked at once with the fetch a [`Cache::fetch`]
    /// sends, under the same view hash, each bounded by
    /// `ClusterConfig::fetch_timeout` and never retried, so the call
    /// returns within about one `fetch_timeout`. Each probe costs a request,
    /// may dial a connection and counts as wire traffic on both nodes; an
    /// owner holding the key spilled reads it from disk to answer. [`DistributedRead::view_moved_to`] reports a
    /// view that changed during the probes.
    ///
    /// [`ReadExplanation::source`] predicts a fetch from these answers: a
    /// fetch also retries an owner with a stale view, and its owners can
    /// change their state between the probe and the fetch. An entry spilled
    /// here under its key that cannot be read shows as a live local copy,
    /// since no disk read is made for it: `source` can name this node where a
    /// fetch asks the other owners, and [`DistributedRead::serves_peers`] can
    /// show an answer where a peer's fetch is declined. A
    /// [`ProbeAnswer::Declined`](crate::explain::ProbeAnswer::Declined)
    /// covers every reason an owner declines, and an owner's
    /// [`ProbeAnswer::Held`](crate::explain::ProbeAnswer::Held) record does
    /// not show its part is warm.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if `key` fails to encode. An owner that
    /// declines or gives no answer is part of the explanation, not an
    /// error.
    pub async fn explain(&self, key: &K) -> Result<ReadExplanation, CacheError> {
        let key_bytes = encode_key(key)?;
        let part = PartId::of_key(&key_bytes);
        let node = self.cluster.node_id();
        let view = self.shard.ownership_view();
        let residency = view
            .as_ref()
            .map(|view| self.shard.residency_of(view, part));
        let (at_ms, local) = self.shard.local_record_off_thread(&key_bytes).await;
        let mut explanation = ReadExplanation {
            cache: SmolStr::new(self.shard.name()),
            node,
            mode: self.shard.mode(),
            part,
            at_ms,
            local,
            source: ReadSource::Local {
                hit: local.is_live(),
            },
            distributed: None,
        };
        let (Some(view), Some(residency)) = (view, residency) else {
            return Ok(explanation);
        };
        let local_read = verdict::local_read_of(&residency, &local);
        let view_hash = view.view_hash();
        let probes = futures::future::join_all(
            other_owners(&view, part, node)
                .into_iter()
                .map(|owner| self.probe_owner(owner, &key_bytes, view_hash, at_ms)),
        )
        .await;
        explanation.source = verdict::read_source(local_read, &probes);
        explanation.distributed = Some(DistributedRead {
            view_hash,
            view_moved_to: self
                .shard
                .ownership_view_hash()
                .filter(|hash| *hash != view_hash),
            owners: view.owners_of(part).to_vec(),
            residency,
            local_read,
            serves_peers: verdict::serves_peers(&residency, &local),
            probes,
        });
        Ok(explanation)
    }

    /// Reads whether `key` has a live entry, honoring expiry, without cloning
    /// it.
    pub async fn contains_key(&self, key: &K) -> bool {
        self.shard.contains_key(key).await
    }

    /// [`Cache::contains_key`] without an async runtime. Under the spill
    /// tier's fingerprint index, the record of a key spilled without one is
    /// read on the calling thread, and a record that cannot be read answers
    /// `false`.
    #[must_use]
    pub fn contains_key_sync(&self, key: &K) -> bool {
        self.shard.contains_key_sync(key)
    }

    /// The number of live entries in this node's local copy; nodes may
    /// legitimately hold different subsets or briefly disagree under lag.
    /// Sweeps expired entries first; in a `Replicated` or `Distributed`
    /// cache whose resolver does not merge each leaves a tombstone, which is
    /// not counted.
    pub async fn entry_count(&self) -> u64 {
        self.shard.entry_count().await
    }

    /// Bytes this node's live entries hold in memory, counted only when
    /// [`CacheBuilder::max_resident_bytes`] sets a ceiling and `None`
    /// without one: a fixed per-entry overhead plus each entry's heap-held
    /// key and value bytes, a spilled entry counting only its key. One that
    /// the spill tier's fingerprint index holds without its key counts 41
    /// bytes, or 58 where its deadline is too far off for its row, as with a
    /// TTL longer than about 49.7 days. The figure the ceiling is checked
    /// against, and a lower bound on the process memory the entries occupy.
    #[must_use]
    pub fn resident_bytes(&self) -> Option<u64> {
        self.shard.resident_bytes()
    }

    /// A weakly consistent snapshot of this node's local live keys, not a
    /// cluster view. O(entries). Under the spill tier's fingerprint index,
    /// the record of each key spilled without one is read on the calling
    /// thread, and a key whose record cannot be read is left out, with one
    /// warning that counts them.
    #[must_use]
    pub fn keys(&self) -> Vec<K> {
        self.shard.keys()
    }

    /// [`Cache::keys`] as a visitor: `f` runs once per local live key, never
    /// under a lock, and no `Vec` of every key is built. Reads the disk and
    /// leaves keys out as [`Cache::keys`] does.
    pub fn for_each_key(&self, f: impl FnMut(K)) {
        self.shard.for_each_key(f);
    }

    /// Reads `key`, invoking `loader` on a miss; concurrent misses collapse
    /// into one `loader` call.
    ///
    /// An invalidation for `key` that lands while `loader` runs means the
    /// loader may have read the source before the change it announces: the
    /// call returns the loaded value without storing it, and the next read
    /// loads afresh.
    ///
    /// In [`Mode::Distributed`] a node that does not own the key's part
    /// keeps no copy of what it reads through. It asks the key's owners
    /// first, as [`Cache::fetch`] does, and an owner's value answers the
    /// call without running `loader`. Only when the owners hold no value
    /// for the key, or none can answer (every owner is unreachable, times
    /// out or declines), does `loader` run, and its value answers the call
    /// and is stored nowhere. Concurrent calls for one key on this node
    /// share one owner fetch and at most one `loader` call. A key no owner
    /// stores therefore runs `loader` on every such call, until an owner
    /// stores it: through its own read-through, [`Cache::load`], which
    /// runs the load on an owner that has a loader and is the way to read
    /// through with one source query per key, or a write. A node that
    /// still holds the key answers from its own copy and asks nobody.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Loader`] if `loader` fails, or
    /// [`CacheError::Codec`] if `key` fails to postcard-encode. A fill that
    /// finishes at the [`CacheBuilder::max_resident_bytes`] ceiling returns
    /// its value without storing it.
    pub async fn get_or_load<F, E>(&self, key: &K, loader: F) -> Result<V, CacheError>
    where
        F: AsyncFnOnce(&K) -> Result<V, E>,
        E: std::error::Error + Send + Sync + 'static,
    {
        self.read_through(key, loader).await
    }

    /// [`Cache::get_or_load`] for a loader that never fails; `Result` remains
    /// only for [`CacheError::Codec`]. A [`Mode::Distributed`] non-owner
    /// asks the key's owners before it calls `make`. `make` runs only when
    /// they hold no value for the key or none can answer; its value answers
    /// the call and is stored nowhere, as `get_or_load` does.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if `key` fails to postcard-encode.
    pub async fn get_or_insert_with(
        &self,
        key: &K,
        make: impl AsyncFnOnce(&K) -> V,
    ) -> Result<V, CacheError> {
        self.read_through(key, async move |key: &K| {
            Ok::<V, std::convert::Infallible>(make(key).await)
        })
        .await
    }

    /// Reads `key` through the loader registered with
    /// [`CacheBuilder::batch_loader`] or [`CacheBuilder::loader`]: the
    /// cached value on a hit, otherwise what the loader returns, `None` when
    /// the source does not hold the key. Concurrent misses on one key
    /// collapse into one load, and keys missing within the
    /// [`CacheBuilder::batch_window`] share one loader call. A value this
    /// node's loader produces is written under the cache's default TTL and
    /// fans out per [`Mode`] like a [`Cache::get_or_load`] fill; a key the
    /// source lacks is not cached, so the next read asks again. In
    /// [`Mode::Distributed`] the load runs on the first owner of the key's
    /// part that has a loader and is warm for it. An owner that declines or
    /// cannot be reached passes the key to the next owner with a loader, and
    /// only a key no owner takes loads on this node. A node that owns nothing
    /// of the part answers with the value and keeps no copy; an owner that
    /// loads stores it and fans it out to the other owners. An owner that
    /// declines never ran its loader. A request that failed after the owner
    /// received it can have run it, so such a key can load on that owner and
    /// again on the next node. In [`Mode::Invalidation`] a value this node copies from
    /// the node the key's loads gather on keeps that node's expiry: the copy
    /// ends at the instant the source entry does, has no deadline when the
    /// source entry has none, and answers the caller without being stored
    /// when the source entry has already expired.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::NoLoader`] if no loader is registered,
    /// [`CacheError::Loader`] if the loader fails, and
    /// [`CacheError::Codec`] if `key` fails to encode.
    pub async fn load(&self, key: &K) -> Result<Option<V>, CacheError> {
        if routes_loads(self.shard.mode()) {
            self.shard
                .load_from(key, &|keys| Box::pin(self.route_load(keys)))
                .await
        } else {
            self.shard.load(key).await
        }
    }

    /// [`Cache::load`] for many keys: the keys missing here go to the loader
    /// together. The map holds every key the cache or the source holds.
    ///
    /// # Errors
    ///
    /// As [`Cache::load`]; a loader failure for any key fails the call.
    pub async fn load_many(
        &self,
        keys: impl IntoIterator<Item = K>,
    ) -> Result<HashMap<K, V>, CacheError> {
        if routes_loads(self.shard.mode()) {
            self.shard
                .load_many_from(keys, &|keys| Box::pin(self.route_load(keys)))
                .await
        } else {
            self.shard.load_many(keys).await
        }
    }

    /// Writes `key` = `value`: stamps an HLC version, applies locally, and
    /// fans out per [`Mode`]. Gets the cache's default TTL, if configured.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::ValueTooLarge`] if the encoded value exceeds
    /// the frame cap, or, under a merging resolver, where the write merges
    /// into the stored value, if the merged value would pass the cap and be
    /// larger than the stored one,
    /// [`CacheError::OverMemoryCeiling`] if this node is at
    /// its [`CacheBuilder::max_resident_bytes`] ceiling, or
    /// [`CacheError::Codec`] if `key` fails to encode.
    pub async fn insert(&self, key: K, value: V) -> Result<(), CacheError> {
        self.shard.insert(key, value).await
    }

    /// [`Cache::insert`] without an async runtime: same fan-out and events.
    ///
    /// # Errors
    ///
    /// As [`Cache::insert`].
    pub fn insert_sync(&self, key: K, value: V) -> Result<(), CacheError> {
        self.shard.insert_sync(key, value)
    }

    /// [`Cache::insert`] with a lifespan for this entry alone; `ttl`
    /// overrides the cache's default and travels with the record.
    ///
    /// # Errors
    ///
    /// As [`Cache::insert`].
    pub async fn insert_with_ttl(&self, key: K, value: V, ttl: Duration) -> Result<(), CacheError> {
        self.shard.insert_with_ttl(key, value, ttl).await
    }

    /// Writes many entries under one acquisition of the store's apply lock,
    /// emitting one [`Event`] per entry as [`Cache::insert`] would. **Not a
    /// transaction**: an entry that fails partway through still leaves the
    /// entries before it applied. An entry that merges past the frame limit
    /// into a stored value is refused and the entries after it apply as well;
    /// the error returned is the first such refusal in the order given. An
    /// entry whose own value exceeds the frame cap ends the call at that
    /// entry, and its error is returned instead.
    ///
    /// # Errors
    ///
    /// As [`Cache::insert`], for any entry. A batch that starts at the
    /// memory ceiling applies nothing; one that starts under it applies
    /// whole.
    pub async fn insert_many(
        &self,
        entries: impl IntoIterator<Item = (K, V)>,
    ) -> Result<(), CacheError> {
        self.shard.insert_many(entries).await
    }

    /// Folds `value` into `key` through the configured
    /// [`CacheBuilder::resolver`] without a read. With
    /// [`CacheBuilder::merge_coalesce_window`] left at its default zero,
    /// every call applies (and replicates) at once, equivalent to
    /// [`Cache::insert`] under a merging resolver. With a nonzero window,
    /// consecutive calls to the same key fold in memory instead, and the
    /// fold applies exactly once, when the window that opened at the first
    /// of those calls elapses: replication and every [`Event`] this key
    /// gets during the window see one record, not one per call.
    /// [`Cache::close`] and [`Cluster::shutdown`] flush whatever is still
    /// pending regardless of the window. A graceful close or shutdown sends
    /// those folds to the peers as it applies them; a crash loses them.
    /// Dropping the last handle flushes nothing: the cache stays open until
    /// `close` or `shutdown`, and a pending fold applies at its window
    /// deadline.
    ///
    /// [`Cache::get`] never consults a pending fold: a value folded in but
    /// not yet flushed is invisible to a read for as long as it stays
    /// pending, up to one whole window from the call that opened it.
    ///
    /// A pending fold orders against other writes as its last call did: the
    /// flushed record carries that call's version, so an insert, remove or
    /// tombstone stamped after the call outranks it. [`Cache::remove`],
    /// [`Cache::remove_sync`], [`Cache::remove_many`] and [`Cache::clear`]
    /// discard a fold still pending for the key, a merge after the remove
    /// opens a fresh fold, and a newer tombstone from a peer discards it too.
    ///
    /// The folded record carries the cache's default TTL, if any; a
    /// merging resolver keeps the later deadline of the two sides.
    ///
    /// A merged value stays within one frame, the cluster's
    /// [`ClusterConfig::max_frame`](crate::config::ClusterConfig::max_frame),
    /// 4 MiB by default. A merge whose result would pass it and be larger
    /// than the value it replaces fails with [`CacheError::ValueTooLarge`]
    /// and changes nothing. A merge whose result is `value` itself, over a
    /// stored value that has lapsed or under a resolver that keeps `value`,
    /// is counted as a replicate frame like `value`, so a call whose value
    /// fits is stored. A merge whose own value fits a frame and that leaves
    /// the stored value no larger succeeds, so a merge can shrink a value
    /// that already passes the limit. The remove an
    /// [`OrSet`](crate::crdt::OrSet) builds carries the remaining tags of
    /// every writer it touches, so against a set one writer filled it is
    /// nearly as large as the set, and a set past the limit cannot be shrunk
    /// with it: delete the key with [`Cache::remove`]. A merge that reaches
    /// this node from a peer follows the same
    /// rule: it is refused, counted in `sundog_merge_refused_total` and
    /// logged, and the contribution is lost. With a window, the call that
    /// would leave its own pending fold past the limit gets the error; a
    /// fold that would push the stored value past it when the window closes
    /// is refused at that flush, where no caller waits. A `Distributed` call
    /// for a key this node does not own returns before its owners apply it,
    /// so an owner's refusal is counted and logged there. A set that keeps
    /// growing, such as an [`OrSet`](crate::crdt::OrSet) that is only added
    /// to, reaches the limit; see the resolver guide.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::ValueTooLarge`] if `value`'s own frame exceeds
    /// the limit, or if the merge would leave the stored value, or with a
    /// window the pending fold, past the limit and larger than it was.
    /// Returns [`CacheError::Codec`] for a call folded into a pending value
    /// within the window when the resolver's bytes do not decode as `V`; the
    /// pending value stays as it is. Other errors are [`Cache::insert`]'s.
    pub async fn merge(&self, key: K, value: V) -> Result<(), CacheError> {
        self.shard.merge(key, value).await
    }

    /// [`Cache::merge`] with a lifespan for this contribution alone; `ttl`
    /// overrides the cache's default and travels with the record. The
    /// folded record's deadline is the resolver's merge of the two sides'
    /// deadlines: the shipped resolvers keep the later one, so a stored
    /// value that outlives `ttl` keeps its own deadline.
    ///
    /// # Errors
    ///
    /// As [`Cache::merge`].
    pub async fn merge_with_ttl(&self, key: K, value: V, ttl: Duration) -> Result<(), CacheError> {
        self.shard.merge_with_ttl(key, value, ttl).await
    }

    /// Folds into `key` the value `make` builds from this cache's
    /// [`Cache::writer_id`] and the next of its sequence numbers, as
    /// [`Cache::merge`] folds a value it is given. The numbers start at 1 for
    /// each cache name when the cluster starts, rise by one per call, and
    /// none repeats: a cache that closes and opens again under its name, and
    /// a clone kept past the close, carry on the count. A call
    /// that fails after it drew its number, for a value over the frame cap,
    /// does not give the number back, so the next number skips it.
    ///
    /// The number is drawn and `make` runs under the lock that orders the
    /// merges of `key` on this node, so the numbers drawn for one key apply,
    /// or fold into a [`CacheBuilder::merge_coalesce_window`], in the order
    /// they were drawn. A [`crate::crdt::OrSet`] needs that order: a remove
    /// that observed a writer's number 2 and not its number 1 takes number 1
    /// out wherever it arrives later. Build every add with this method, as in
    /// `cache.merge_sequenced(key, |writer, seq| OrSet::add(writer, seq,
    /// element))`.
    ///
    /// The order holds past this node. A peer of a `Replicated` or
    /// `Invalidation` cache receives the stored value, which holds every
    /// number applied before the one it carries. In `Mode::Distributed`, a
    /// call for a key this node does not own forwards its contribution to the
    /// owners in the order the numbers were drawn, over one ordered link per
    /// owner. Five cases put a higher number on a replica ahead of a lower
    /// one, and a remove built from a read of that replica then covers the
    /// lower number when it arrives:
    ///
    /// - an ownership change while forwards are in flight, which can send two
    ///   forwards of one writer to different owners, or one of them through a
    ///   node that re-forwards it;
    /// - a forward this node sends again because an owner has not answered,
    ///   which can apply after a later one;
    /// - a forward an owner holds for clock skew, which a later forward of the
    ///   writer overtakes as the owner's clock crosses the bound, and which
    ///   the owner drops when its hold is full or the stamp is past the
    ///   hold's horizon;
    /// - an entry that this node evicts or lets expire between two calls,
    ///   which the next call starts again without the lower numbers;
    /// - a copy that has not caught up: a new owner that has not finished
    ///   pulling its part, or an owner that missed a forward while its link to
    ///   the writer was down.
    ///
    /// `make` runs once, with the lock held. Keep it cheap, and do not call
    /// into this cache from it: a merge, insert, remove or clear from `make`
    /// can wait on the lock `make` holds. Code that calls [`OrSet::add`] with
    /// a counter of its own must apply its adds in the order it drew the
    /// numbers, with one task per writer for example; two tasks that share a
    /// counter and call [`Cache::merge`] can apply out of order.
    ///
    /// # Errors
    ///
    /// As [`Cache::merge`], for the value `make` returns.
    ///
    /// [`OrSet`]: crate::crdt::OrSet
    /// [`OrSet::add`]: crate::crdt::OrSet::add
    pub async fn merge_sequenced(
        &self,
        key: K,
        make: impl FnOnce(WriterId, u64) -> V,
    ) -> Result<(), CacheError> {
        self.shard
            .merge_sequenced(key, self.writer_id(), make)
            .await
    }

    /// [`Cache::merge_sequenced`] with a lifespan for this contribution
    /// alone; `ttl` overrides the cache's default and travels with the
    /// record, as [`Cache::merge_with_ttl`] does for [`Cache::merge`].
    ///
    /// # Errors
    ///
    /// As [`Cache::merge_sequenced`].
    pub async fn merge_sequenced_with_ttl(
        &self,
        key: K,
        make: impl FnOnce(WriterId, u64) -> V,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.shard
            .merge_sequenced_with_ttl(key, self.writer_id(), make, ttl)
            .await
    }

    /// [`Cache::insert_many`] with one lifespan applied to every entry,
    /// overriding the cache's default.
    ///
    /// # Errors
    ///
    /// As [`Cache::insert_many`].
    pub async fn insert_many_with_ttl(
        &self,
        entries: impl IntoIterator<Item = (K, V)>,
        ttl: Duration,
    ) -> Result<(), CacheError> {
        self.shard.insert_many_with_ttl(entries, ttl).await
    }

    /// Gives `key`'s live entry a lifespan of `ttl` from now and keeps its
    /// value, replicating like [`Cache::insert_with_ttl`]. Returns whether
    /// the key was live.
    ///
    /// The write re-puts the value this node reads, or an owner answers with,
    /// stamped as that value's successor. A write or remove stamped after the
    /// value supersedes it, so `expire` never brings back a key removed, or a
    /// value replaced, in a later millisecond on any node. A value whose only
    /// copy is a damaged spilled record is lost, and a new lifetime then takes
    /// the older value an owner holds. In `Mode::Distributed`, a node that does
    /// not own or trust the key's part, does not hold the key in a part it owns
    /// cold, or cannot read the copy it spilled to disk, asks the other owners
    /// for the record, as [`Cache::fetch`] does, and writes it to the owners.
    /// An entry kept here after an I/O error supersedes a re-arm made from an
    /// older record, as any later write does: the call returns `true` and the
    /// entry is as it was. Under the spill tier's fingerprint index, an entry
    /// spilled without its key has no version in memory to compare, so a node
    /// that owns the part and cannot read such an entry stores nothing,
    /// forwards the re-armed record to the part's owners and returns `true`:
    /// the entry here keeps its lifetime until it takes the record from the
    /// forward or from anti-entropy once the disk reads again, and an entry
    /// newer than that record supersedes it. Other modes have no owner to ask
    /// and return `false` for an entry spilled here that cannot be read. Under a
    /// merging [`CacheBuilder::resolver`], the resolver sets the merged
    /// record's expiry: the `crate::crdt` resolvers keep the later of the two
    /// deadlines, an unset side deferring to the other, so `expire` extends a
    /// deadline and never shortens it, [`Cache::touch`] moves it to the
    /// default TTL from now when that is later, and [`Cache::persist`] leaves
    /// it. With the fingerprint index off, an entry this node cannot read is
    /// not merged with the re-armed record, so this node takes the re-arm's
    /// deadline, a shorter or an unset one included, until it merges another
    /// owner's copy of the key. With it on, the record is merged with such an
    /// entry once the entry can be read.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Codec`] if `key` fails to encode, and
    /// [`CacheError::FetchUnavailable`] if this node needs an owner's copy
    /// and no owner answers.
    pub async fn expire(&self, key: &K, ttl: Duration) -> Result<bool, CacheError> {
        self.rearm(key, Lifetime::For(ttl)).await
    }

    /// [`Cache::expire`] with the cache's default TTL: the entry's lifespan
    /// restarts from now, and on a cache with no [`CacheBuilder::ttl`] it
    /// stops expiring. Under a merging resolver the deadline moves only when
    /// the new one is later, as [`Cache::expire`] describes.
    ///
    /// # Errors
    ///
    /// As [`Cache::expire`].
    pub async fn touch(&self, key: &K) -> Result<bool, CacheError> {
        self.rearm(key, Lifetime::Default).await
    }

    /// [`Cache::expire`] with no lifespan: the entry stops expiring. Under a
    /// merging resolver the deadline stays, as [`Cache::expire`] describes.
    ///
    /// # Errors
    ///
    /// As [`Cache::expire`].
    pub async fn persist(&self, key: &K) -> Result<bool, CacheError> {
        self.rearm(key, Lifetime::Unbounded).await
    }

    /// The remaining lifetime of `key`'s live entry in this node's copy,
    /// read like [`Cache::get_sync`]: `None` when this node holds no live
    /// entry, and no disk read. Under the spill tier's fingerprint index, the
    /// record of a key spilled without one is read on the calling thread, and
    /// a record that cannot be read answers `None`. Takes no TTL and extends
    /// none.
    #[must_use]
    pub fn ttl_of(&self, key: &K) -> Option<Ttl> {
        self.shard.ttl_of(key)
    }

    /// [`Cache::expire`]'s body for any `lifetime`: this node's own copy
    /// when it can answer for the key, an owner's record otherwise, by
    /// [`rearm_next`] and, after an ask this node's copy answered, by
    /// [`rearm_after_local`]. The owners are asked at most twice.
    async fn rearm(&self, key: &K, lifetime: Lifetime) -> Result<bool, CacheError> {
        let mut local = match rearm_next(self.shard.rearm_local(key, lifetime).await?) {
            ControlFlow::Break(done) => return Ok(done),
            ControlFlow::Continue(local) => local,
        };
        let key_bytes = encode_key(key)?;
        loop {
            let Some(view) = self.shard.ownership_view() else {
                return Ok(false);
            };
            let answer = self
                .owner_answer(key, &key_bytes, view, &tracing::Span::none(), local, &mut 0)
                .await?;
            match answer {
                // This node's copy answers under a view that moved meanwhile.
                OwnerAnswer::Local(_) => {
                    match rearm_after_local(self.shard.rearm_local(key, lifetime).await?) {
                        ControlFlow::Break(done) => return Ok(done),
                        // This copy cannot be read: only another owner's answers.
                        ControlFlow::Continue(()) => local = LocalCopy::Skip,
                    }
                }
                OwnerAnswer::Remote(None) => return Ok(false),
                OwnerAnswer::Remote(Some(base)) => {
                    return self.shard.forward_rearm(key.clone(), base, lifetime).await;
                }
            }
        }
    }

    /// Removes `key`: writes a tombstone and fans it out per [`Mode`]. A
    /// [`Cache::merge`] fold still pending in its coalesce window is
    /// discarded with the key.
    ///
    /// The tombstone counts `tombstone_ttl` from the delete's version stamp.
    /// A replica that is not deferring ignores it when it arrives after that,
    /// and keeps an older value of the key; this node's own removal is stored
    /// however late it applies.
    ///
    /// # Errors
    ///
    /// Returns a [`CacheError`] if the removal cannot apply or fan out.
    pub async fn remove(&self, key: &K) -> Result<(), CacheError> {
        self.shard.remove(key).await
    }

    /// [`Cache::remove`] without an async runtime: same fan-out and events.
    ///
    /// # Errors
    ///
    /// As [`Cache::remove`].
    pub fn remove_sync(&self, key: &K) -> Result<(), CacheError> {
        self.shard.remove_sync(key)
    }

    /// [`Cache::remove`] for many keys at once, the tombstone counterpart of
    /// [`Cache::insert_many`]. **Not a transaction**: if a key partway through
    /// fails to encode, the keys before it are still tombstoned and the call
    /// returns that key's error.
    ///
    /// # Errors
    ///
    /// Returns a [`CacheError`] if any key fails to encode for the wire, after
    /// tombstoning the keys before it.
    pub async fn remove_many(&self, keys: impl IntoIterator<Item = K>) -> Result<(), CacheError> {
        self.shard.remove_many(keys).await
    }

    /// Tombstones every key this node currently holds, not a coordinated
    /// cluster-wide reset: an entry never reached from a peer, or a
    /// concurrent write outracing the tombstone's HLC, survives. A key whose
    /// [`Cache::merge`] fold is still pending in its coalesce window counts
    /// as held: the fold is discarded and the key tombstoned, including a
    /// fold a flush is applying as the clear begins. In a
    /// [`Mode::Distributed`] cache a key this node does not own and holds
    /// only as a pending fold is not held: the fold is applied, which
    /// forwards it to the owners, and no tombstone is written, so a
    /// non-owner's `clear` never deletes a value at the owners. A disown-grace
    /// copy of such a key that this node still stores is held, and is
    /// tombstoned.
    ///
    /// # Errors
    ///
    /// As [`Cache::remove_many`]. With the spill tier's fingerprint index on,
    /// also `CacheError::SpillUnreadable` when the records naming some spilled
    /// keys cannot be read or are damaged: every key that can be read is
    /// tombstoned. An entry whose record cannot be read stays, and a later
    /// `clear` removes it once the record reads. An entry whose record is
    /// damaged is gone from this node and is not tombstoned, since its key
    /// cannot be proven: it can return from another owner's copy, and a later
    /// `clear` removes what returned.
    pub async fn clear(&self) -> Result<(), CacheError> {
        self.shard.clear().await
    }

    /// Drops the local copy of `key` without writing a tombstone or fanning
    /// out. The entry may reappear on the next anti-entropy round.
    pub async fn invalidate_local(&self, key: &K) {
        self.shard.invalidate_local(key).await;
    }

    /// Subscribes to this cache's change events, each tagged with its
    /// [`crate::store::Origin`].
    ///
    /// The stream is a bounded [`tokio::sync::broadcast`] channel of 1024
    /// events, and the returned receiver sees events sent after this call.
    /// A receiver that falls more than 1024 events behind gets
    /// [`broadcast::error::RecvError::Lagged`] from its next `recv`, which
    /// carries the number of events it missed, and then continues from the
    /// oldest event still held. Writers never wait for a slow receiver. A
    /// subscriber that mirrors the cache treats `Lagged` as a signal to
    /// resync: re-read [`Cache::keys`] or the affected entries.
    #[must_use]
    pub fn events(&self) -> broadcast::Receiver<Event<K, V>> {
        self.shard.events()
    }

    /// Closes this cache: applies the folds still pending in a
    /// [`CacheBuilder::merge_coalesce_window`] and sends them with the
    /// writes already queued, stops its background tasks and waits for them,
    /// closes its spill tier if one is configured, drops it from the
    /// cluster's shard registry, and clears its gossiped mode, so peers
    /// stop seeing it advertised and this node stops serving or applying
    /// replication traffic for it. The name is free to `open()` again
    /// when this returns. Closing the spill tier lets its flusher thread
    /// drain its queue and exit on its own.
    ///
    /// A `Mode::Distributed` close also hands the forwards held for clock
    /// skew to the other owners of their parts. It can wait, for up to the
    /// shorter of [`ClusterConfig::fan_out_stall_timeout`] and 10 s, for an
    /// owner that its view names and that is missing from the peer table. A
    /// held forward it can hand to no owner counts in
    /// `sundog_fan_out_lost_writes_total{cache}`, an upper bound on the loss
    /// since an owner that received the same forward from the writer holds
    /// its own copy.
    ///
    /// A `Mode::Distributed` close waits up to 1 s for the forwarded writes its
    /// fan-out has not taken yet and for the owners' answers to records it has
    /// sent for the first time and not heard of. It does not wait for a record
    /// sent longer ago, such as one an owner holds for clock skew. The records
    /// still retained then are given up, counted in
    /// `sundog_forward_unconfirmed_total{cache, reason="closed"}`.
    ///
    /// Closing is idempotent: a close from another clone, or from
    /// [`Cluster::shutdown`], waits for the first close to finish and then
    /// does nothing, and a close that comes after the name was reopened
    /// leaves the reopened cache registered, advertised and checkpointable.
    /// A clone kept past `close` keeps working as a local, detached cache:
    /// its reads and writes reach the same in-memory [`Shard`], and nothing
    /// replicates. The one exception is a
    /// `Mode::Distributed` write for a bucket this node does not own, which
    /// has no local copy to land in: it fails with [`CacheError::Closed`]
    /// rather than being accepted and never sent. A cache never explicitly closed
    /// still has its spill tier closed by `Cluster::shutdown`.
    pub async fn close(self) {
        tear_down(&self.cluster, &self.shard, &self.cancel, &self.tasks).await;
    }
}

/// Where a re-arm goes after this node's own copy came to `found`:
/// `Break` with the call's answer, or `Continue` to the key's owners,
/// reading this node's copy under `Consult` only. Pure; unit tested
/// directly.
fn rearm_next(found: LocalRearm) -> ControlFlow<bool, LocalCopy> {
    match found {
        LocalRearm::Rearmed => ControlFlow::Break(true),
        LocalRearm::Absent => ControlFlow::Break(false),
        LocalRearm::NotHeld => ControlFlow::Continue(LocalCopy::Consult),
        LocalRearm::Unreadable => ControlFlow::Continue(LocalCopy::Skip),
    }
}

/// Where a re-arm goes after an owner ask that this node's own copy
/// answered, once the re-arm of that copy came to `found`: `Break` with the
/// call's answer, `false` for a copy that answers no more by then, or
/// `Continue` to the key's other owners for a copy that cannot be read.
/// Pure; unit tested directly.
fn rearm_after_local(found: LocalRearm) -> ControlFlow<bool> {
    match found {
        LocalRearm::Rearmed => ControlFlow::Break(true),
        LocalRearm::Absent | LocalRearm::NotHeld => ControlFlow::Break(false),
        LocalRearm::Unreadable => ControlFlow::Continue(()),
    }
}

// These tests dial real loopback sockets, which the `sim` transport cannot serve.
#[cfg(all(test, not(feature = "sim")))]
mod tests;
