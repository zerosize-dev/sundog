//! The fan-out queue a shard pushes its local writes onto, and the item type
//! and pure predicates around it.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex as StdMutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use smol_str::SmolStr;

use super::Mode;
use crate::hlc::Hlc;
use crate::wire::WireRecord;

#[cfg(doc)]
use super::Shard;
#[cfg(doc)]
use crate::error::CacheError;

/// Keys this node wrote locally, each with the version it was written at, and
/// not yet fanned out to `cluster::fan_out_task`. A write appends its key; a
/// drain takes the whole backlog at once, so no channel ever drops a write.
/// Holds keys and versions, not values: `Shard::fan_out_records` re-fetches
/// fresh wire bytes, and a write whose entry is gone by then is still
/// identified by its version. A queue nothing drains, a `Mode::Local`
/// shard's or a closed cache's, accepts nothing.
pub(crate) struct FanOutQueue<K> {
    /// This cache's name, used as the `cache` label on the fan-out metrics.
    name: SmolStr,
    pending: StdMutex<Vec<K>>,
    notify: tokio::sync::Notify,
    /// Notified when a take or a close empties a backlog, so
    /// [`FanOutQueue::wait_for_room`] waiters recheck instead of polling.
    drained: tokio::sync::Notify,
    /// Whether a push lands in `pending` at all: `false` for a
    /// `Mode::Local` shard, whose writes never fan out and are not errors.
    accepting: AtomicBool,
    /// Whether the queue has published `sundog_fan_out_backlog{cache}`:
    /// [`FanOutQueue::close`] zeroes only a gauge that exists, so a cache
    /// that never queued a key gets no series.
    published: AtomicBool,
    /// Set by [`FanOutQueue::seal`] and [`FanOutQueue::close`]: the cache is
    /// closing, and a write from here on is refused with
    /// [`CacheError::Closed`] rather than accepted and never sent. Read and
    /// written under `pending`'s lock, so a push and a seal never
    /// interleave: every push that returns `true` lands before the seal's
    /// final drain.
    closed: StdMutex<bool>,
    /// How many items are in hand: taken off `pending` through
    /// [`FanOutQueue::take_backlog`] and not yet given up by their
    /// [`Backlog`]. Written under `pending`'s lock.
    in_hand: AtomicUsize,
}

/// A backlog taken off a [`FanOutQueue`] by [`FanOutQueue::take_backlog`].
/// While one that holds any item is alive, the queue counts as not idle
/// ([`FanOutQueue::is_idle`]) and `sundog_fan_out_backlog{cache}` counts its
/// items. Dropping it publishes the gauge without them, unless the queue has
/// been closed.
pub(crate) struct Backlog<'a, K> {
    queue: &'a FanOutQueue<K>,
    items: Vec<K>,
    /// How many items were taken, which `items` does not say once
    /// [`Backlog::into_items`] has emptied it.
    taken: usize,
}

impl<K> Backlog<'_, K> {
    /// The items taken, in queue order.
    pub(crate) fn items(&self) -> &[K] {
        &self.items
    }

    /// The items taken, ending the queue's wait for this backlog.
    pub(crate) fn into_items(mut self) -> Vec<K> {
        std::mem::take(&mut self.items)
    }
}

impl<K> Drop for Backlog<'_, K> {
    fn drop(&mut self) {
        let queue = self.queue;
        let pending = queue.pending.lock().unwrap_or_else(PoisonError::into_inner);
        queue.in_hand.fetch_sub(self.taken, Ordering::Release);
        // Only `close` clears `accepting`: it has published the last reading,
        // and a cache reopened under the same name owns the series. A sealed
        // queue still publishes.
        if queue.accepting.load(Ordering::Acquire) {
            queue.publish_backlog(queue.backlog(pending.len()));
        }
    }
}

impl<K> FanOutQueue<K> {
    pub(super) fn new(name: SmolStr, accepting: bool) -> Self {
        Self {
            name,
            pending: StdMutex::new(Vec::new()),
            notify: tokio::sync::Notify::new(),
            drained: tokio::sync::Notify::new(),
            accepting: AtomicBool::new(accepting),
            published: AtomicBool::new(false),
            closed: StdMutex::new(false),
            in_hand: AtomicUsize::new(0),
        }
    }

    /// The backlog with `pending_len` items pending: those, and the items in
    /// hand. Read under `pending`'s lock.
    fn backlog(&self, pending_len: usize) -> usize {
        pending_len + self.in_hand.load(Ordering::Acquire)
    }

    /// Sets `sundog_fan_out_backlog{cache}` to `len`, the one place the gauge
    /// is set. Every caller holds `pending`'s lock and passes
    /// [`FanOutQueue::backlog`], except [`FanOutQueue::close`], which passes
    /// zero.
    fn publish_backlog(&self, len: usize) {
        self.published.store(true, Ordering::Relaxed);
        metrics::gauge!("sundog_fan_out_backlog", "cache" => self.name.to_string())
            .set(fan_out_backlog_gauge_value(len));
    }

    /// Stops accepting writes but keeps the backlog for the fan-out task's
    /// final drain, and wakes that task: the first step of a close or a
    /// cluster shutdown, before the task is cancelled.
    pub(crate) fn seal(&self) {
        let _pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        *self.closed.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.notify.notify_one();
    }

    /// Stops accepting keys and drops the backlog: nothing drains this queue
    /// any more.
    pub(crate) fn close(&self) {
        self.accepting.store(false, Ordering::Release);
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        *self.closed.lock().unwrap_or_else(PoisonError::into_inner) = true;
        pending.clear();
        if self.published.load(Ordering::Relaxed) {
            self.publish_backlog(0);
        }
        self.drained.notify_waiters();
    }

    /// Whether a write may still be accepted: `false` once sealed or
    /// closed.
    pub(super) fn is_open(&self) -> bool {
        !*self.closed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `key`, or returns `false` once the queue is sealed or closed.
    /// A `Mode::Local` shard's queue accepts nothing and returns `true`.
    #[must_use]
    pub(super) fn push(&self, key: K) -> bool {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.is_open() {
            return false;
        }
        if !self.accepting.load(Ordering::Acquire) {
            return true;
        }
        pending.push(key);
        self.publish_backlog(self.backlog(pending.len()));
        self.notify.notify_one();
        true
    }

    /// [`FanOutQueue::push`] for many keys at once. With no keys it queues
    /// and publishes nothing.
    #[must_use]
    pub(super) fn extend(&self, keys: impl IntoIterator<Item = K>) -> bool {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.is_open() {
            return false;
        }
        if !self.accepting.load(Ordering::Acquire) {
            return true;
        }
        let before = pending.len();
        pending.extend(keys);
        if pending.len() > before {
            self.publish_backlog(self.backlog(pending.len()));
            self.notify.notify_one();
        }
        true
    }

    /// Takes every pending key and wakes [`FanOutQueue::wait_for_room`]'s waiters.
    #[cfg(any(test, feature = "sim"))]
    pub(crate) fn drain(&self) -> Vec<K> {
        self.empty(self.pending.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Takes every pending key, for a taker that has more to do with them
    /// before they count as out of the queue: until the returned [`Backlog`]
    /// drops they are in hand, so the queue is not idle and the backlog gauge
    /// counts them. [`FanOutQueue::len`] does not, and
    /// [`FanOutQueue::wait_for_room`]'s waiters are woken here.
    pub(crate) fn take_backlog(&self) -> Backlog<'_, K> {
        let pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let taken = pending.len();
        self.in_hand.fetch_add(taken, Ordering::Release);
        let items = self.empty(pending);
        Backlog {
            queue: self,
            items,
            taken,
        }
    }

    /// Takes the items out of the locked `pending`, publishes the backlog
    /// left, which is the items in hand, and wakes the writers waiting for
    /// room. The gauge is set under the lock, as a push sets it, so a push
    /// that follows is the later reading.
    fn empty(&self, mut pending: MutexGuard<'_, Vec<K>>) -> Vec<K> {
        let items = std::mem::take(&mut *pending);
        self.publish_backlog(self.backlog(pending.len()));
        drop(pending);
        if !items.is_empty() {
            self.drained.notify_waiters();
        }
        items
    }

    /// Whether nothing is pending and no item is in hand.
    pub(super) fn is_idle(&self) -> bool {
        let pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        self.backlog(pending.len()) == 0
    }

    /// Runs `f` over the pending items, which stay queued. `f` runs under the
    /// queue's lock, so it takes no lock that sits above it.
    pub(super) fn with_pending(&self, f: impl FnOnce(&[K])) {
        f(&self.pending.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// Resolves once the queue holds at least one key. A push that lands before
    /// the wait stores a permit, so nothing is ever missed.
    pub(crate) async fn wait_nonempty(&self) {
        loop {
            if !self
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
            {
                return;
            }
            self.notify.notified().await;
        }
    }

    /// Waits up to `timeout` for the backlog to fall under `capacity`, giving
    /// an async write path a way to apply its own backpressure. The write
    /// proceeds either way; on timeout,
    /// `sundog_fan_out_wait_timeouts_total{cache}` counts it. The synchronous
    /// write chain has no runtime to await on and never calls this.
    pub(crate) async fn wait_for_room(&self, capacity: usize, timeout: Duration) {
        if !fan_out_over_capacity(self.len(), capacity) {
            return;
        }
        let waited = tokio::time::timeout(timeout, async {
            loop {
                // Armed before the recheck so a take landing between the
                // check and the `.await` is never missed.
                let notified = self.drained.notified();
                if !fan_out_over_capacity(self.len(), capacity) {
                    return;
                }
                notified.await;
            }
        })
        .await;
        if waited.is_err() {
            metrics::counter!(
                "sundog_fan_out_wait_timeouts_total",
                "cache" => self.name.to_string()
            )
            .increment(1);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// Whether [`FanOutQueue::wait_for_room`] keeps waiting: `true` while
/// `pending_len` is at or above `capacity`.
pub(super) fn fan_out_over_capacity(pending_len: usize, capacity: usize) -> bool {
    pending_len >= capacity
}

/// `len` as `sundog_fan_out_backlog`'s gauge value.
#[expect(
    clippy::cast_precision_loss,
    reason = "a gauge only needs f64's exact-integer range, up to 2^53, which comfortably \
              covers any realistic fan-out backlog"
)]
fn fan_out_backlog_gauge_value(len: usize) -> f64 {
    len as f64
}

/// One entry in a shard's fan-out queue. `Applied` is every write this
/// shard holds, with the version it was stored at: every mode's own local
/// write, and an owner's write under `Mode::Distributed`.
/// `cluster::fan_out_batch` re-fetches the current record of each such write
/// some peer takes, through `Shard::fan_out_records`, which reports a write
/// whose entry is gone as departed. `Forward` is a `Mode::Distributed` non-owner write: the record
/// is never applied, so there is nothing to re-fetch, and the fully built
/// [`WireRecord`] travels with the queue entry itself. `Relay` is a record
/// another node forwarded here, or one this node held, for a part this node
/// does not own: it is sent on as a `Forward` is, and is never retained.
/// `Resend` is a retained forward sent again because an owner has not
/// answered for it. `HandOff` is a forward
/// the skew hold of a closing node handed off, with the instant it did: the
/// closing node discards what it holds, so the drain waits for an owner of it that is
/// missing from the peer table. One queue, one drain,
/// for every mode: this generalizes [`FanOutQueue`]'s item type rather than
/// adding a second queue and a second task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FanOutItem<K> {
    Applied(K, Hlc),
    Forward(WireRecord),
    Relay(WireRecord),
    Resend(WireRecord),
    HandOff(WireRecord, tokio::time::Instant),
}

/// What a drained burst of applied writes sends: the `records` still stored
/// at (or past) the version written, and the `departed` writes whose entry
/// no longer carries that version.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FanOutRecords {
    /// Records to replicate, forward or fold per mode.
    pub(crate) records: Vec<WireRecord>,
    /// One value-less carrier per departed write, holding the key and the
    /// version written. Only ever sent as an invalidation: never
    /// replicated, forwarded or folded.
    pub(crate) departed: Vec<WireRecord>,
}

/// A drained backlog with its `Applied` writes collapsed by
/// [`newest_per_key`], followed by its `Forward`, `Relay`, `Resend` and
/// `HandOff` records in queue order: the
/// dedupe one fan-out batch runs over the whole backlog, so a backlog sent in
/// turns sends what one batch of it would. Pure; unit tested directly.
pub(crate) fn newest_per_backlog<K: Hash + Eq + Clone>(
    items: Vec<FanOutItem<K>>,
) -> Vec<FanOutItem<K>> {
    let mut applied = Vec::new();
    let mut forwarded = Vec::new();
    for item in items {
        match item {
            FanOutItem::Applied(key, ver) => applied.push((key, ver)),
            item @ (FanOutItem::Forward(_)
            | FanOutItem::Relay(_)
            | FanOutItem::Resend(_)
            | FanOutItem::HandOff(..)) => {
                forwarded.push(item);
            }
        }
    }
    newest_per_key(applied)
        .into_iter()
        .map(|(key, ver)| FanOutItem::Applied(key, ver))
        .chain(forwarded)
        .collect()
}

/// `items` with one entry per key, in first-seen order, holding the highest
/// version queued for it. A burst that writes a key twice fans out its
/// newest write once. Pure; unit tested directly.
pub(crate) fn newest_per_key<K: Hash + Eq + Clone>(items: Vec<(K, Hlc)>) -> Vec<(K, Hlc)> {
    let mut slot: HashMap<K, usize> = HashMap::with_capacity(items.len());
    let mut out: Vec<(K, Hlc)> = Vec::new();
    for (key, ver) in items {
        if let Some(&at) = slot.get(&key) {
            out[at].1 = out[at].1.max(ver);
        } else {
            slot.insert(key.clone(), out.len());
            out.push((key, ver));
        }
    }
    out
}

/// Splits what the written view returned for a burst of `writes` into the
/// records to send and the writes that departed. A write departs when no
/// record came back for its key, or, for a `version_ordered` resolver, when
/// the one that did is older than the version written: the entry was
/// evicted, swept, disowned or went idle, or an older copy refilled the key.
/// A departed write's older record is left out of `records`, so the peers
/// receive only the invalidation and never reinstall, in either arrival
/// order, the value it dropped. A record newer than the write stays: it
/// carries a later write's value. A resolver that is not `version_ordered`
/// (one that reads values) may keep a record at a lower version than the
/// write, because that record is its winner, not an old refill: it is sent
/// as a record and the key does not depart. Pure; unit tested directly.
pub(crate) fn partition_writes(
    writes: &[(Bytes, Hlc)],
    fetched: Vec<WireRecord>,
    version_ordered: bool,
) -> FanOutRecords {
    let mut written: HashMap<&Bytes, Hlc> = HashMap::with_capacity(writes.len());
    for (key, ver) in writes {
        written
            .entry(key)
            .and_modify(|queued| *queued = (*queued).max(*ver))
            .or_insert(*ver);
    }
    let mut covered: HashMap<Bytes, Hlc> = HashMap::with_capacity(fetched.len());
    let mut records = Vec::with_capacity(fetched.len());
    for rec in fetched {
        if version_ordered
            && written
                .get(&rec.key)
                .is_some_and(|queued| rec.ver < *queued)
        {
            continue;
        }
        covered.insert(rec.key.clone(), rec.ver);
        records.push(rec);
    }
    let mut departed = Vec::new();
    let mut seen: HashSet<&Bytes> = HashSet::with_capacity(writes.len());
    for (key, _) in writes {
        if covered.contains_key(key) || !seen.insert(key) {
            continue;
        }
        departed.push(WireRecord {
            key: key.clone(),
            value: None,
            ver: written[key],
            expires_at_ms: None,
        });
    }
    FanOutRecords { records, departed }
}

/// Sim-only mirror of [`FanOutItem`], reachable from `tests/sim/` under
/// the `sim` feature since `FanOutItem` itself is not; see
/// [`Shard::drain_fan_out_for_sim`].
#[cfg(feature = "sim")]
#[doc(hidden)]
pub enum SimFanOut<K> {
    /// Mirrors [`FanOutItem::Applied`], without the version.
    Applied(K),
    /// Mirrors [`FanOutItem::Forward`], and the items that travel as one.
    Forward(WireRecord),
}

/// Whether a [`Shard::get_or_load`] fill goes out to peers. A fill copies
/// data from its source and changes nothing there. Only a fill the shard
/// stores goes out ([`fill_route`]); in `Replicated` and `Distributed` it is
/// sent so a peer holding the key skips its own loader call. `Invalidation`
/// sends nothing: an invalidation would drop every peer's copy of the same
/// data, and two nodes reading one key would evict each other on every
/// fill. Pure; unit tested directly.
pub(super) const fn fill_fans_out(mode: Mode) -> bool {
    !matches!(mode, Mode::Invalidation)
}

/// What a read-through fill does with its value once the loader returns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FillRoute {
    /// The shard stores the value, subject to the fill guards, and fans it
    /// out per [`fill_fans_out`].
    Install,
    /// The value answers the caller and every joined waiter and is stored
    /// nowhere; `counts_refusal` is whether the memory ceiling refused it.
    Uncached { counts_refusal: bool },
}

/// Where a fill whose loader returned goes. A shard stores only what it owns:
/// a `Mode::Distributed` node that owns nothing of the key's part keeps no
/// copy and sends nothing, since no write or removal of that key would ever
/// reach a copy it held. An owner at the memory ceiling answers uncached and
/// counts the refusal; a non-owner stores nothing, so it refuses nothing.
/// Pure; unit tested directly.
pub(super) const fn fill_route(owns: bool, at_ceiling: bool) -> FillRoute {
    if !owns {
        FillRoute::Uncached {
            counts_refusal: false,
        }
    } else if at_ceiling {
        FillRoute::Uncached {
            counts_refusal: true,
        }
    } else {
        FillRoute::Install
    }
}

/// Where a read-through of a key looks before it runs a loader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadThroughRoute {
    /// The loader runs on a miss here.
    Local,
    /// The key's owners are asked first, and the loader runs only when
    /// they hold no value for the key or cannot be reached.
    OwnersFirst,
}

/// Where a read-through of a key in `mode` looks on a node that `owns`
/// the key's part or not. Only a `Mode::Distributed` node that does not own
/// the part asks its owners first: it stores no fill (see [`fill_route`]),
/// so a loader it ran would repeat work an owner may already have done.
/// Every owner, and every other mode, loads on a miss. Pure; unit tested
/// directly.
pub(super) const fn read_through_route(mode: Mode, owns: bool) -> ReadThroughRoute {
    if matches!(mode, Mode::Distributed { .. }) && !owns {
        ReadThroughRoute::OwnersFirst
    } else {
        ReadThroughRoute::Local
    }
}

/// Whether the records a drain sends carry values: every mode but an
/// `Invalidation` cache whose resolver does not merge, which sends peers a
/// bare invalidation. Pure; unit tested directly.
pub(super) const fn fan_out_ships_values(mode: Mode, merges: bool) -> bool {
    merges || !matches!(mode, Mode::Invalidation)
}

/// Whether a spilled entry in the fan-out's written view is read off disk:
/// only when the cache sends values (`ships_values`) and the entry has not
/// lapsed by `now_ms`. Any other spilled entry is reported departed from its
/// pointer alone and invalidates the peers' copy, which a value could not
/// improve on: a non-merging `Invalidation` cache sends no value, and a
/// lapsed value is dead. Pure; unit tested directly.
#[cfg(any(feature = "spill", test))]
pub(super) fn spilled_needs_read(
    ships_values: bool,
    expires_at_ms: Option<u64>,
    now_ms: u64,
) -> bool {
    ships_values && expires_at_ms.is_none_or(|expires| now_ms < expires)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn queue<K>() -> FanOutQueue<K> {
        FanOutQueue::new(SmolStr::new("test"), true)
    }

    #[test]
    fn a_taken_backlog_keeps_the_queue_busy_until_it_drops() {
        let queue = queue::<u32>();
        assert!(queue.is_idle());
        assert!(queue.extend([1, 2]));
        assert!(!queue.is_idle(), "keys are pending");

        let backlog = queue.take_backlog();
        assert_eq!(backlog.items(), [1, 2]);
        assert_eq!(queue.len(), 0);
        assert!(!queue.is_idle(), "the taker is not done");
        drop(backlog);
        assert!(queue.is_idle());

        assert!(queue.push(3));
        assert_eq!(queue.take_backlog().into_items(), [3]);
        assert!(queue.is_idle(), "giving the items out ends the wait");
    }

    #[test]
    fn a_push_during_a_take_is_pending_and_keeps_the_queue_not_idle() {
        let queue = queue::<u32>();
        assert!(queue.push(1));
        let backlog = queue.take_backlog();
        assert!(queue.push(2));
        drop(backlog);
        assert!(!queue.is_idle());
        assert_eq!(queue.drain(), [2]);
        assert!(queue.is_idle());
    }

    /// Each value `sundog_fan_out_backlog` is set to, with whether `pending`
    /// was locked at that moment.
    struct LockProbe {
        queue: Arc<FanOutQueue<u32>>,
        sets: StdMutex<Vec<(f64, bool)>>,
    }

    impl metrics::GaugeFn for LockProbe {
        fn increment(&self, _: f64) {}

        fn decrement(&self, _: f64) {}

        fn set(&self, value: f64) {
            let locked = self.queue.pending.try_lock().is_err();
            self.sets.lock().expect("lock").push((value, locked));
        }
    }

    /// A recorder whose every gauge is one [`LockProbe`].
    struct ProbeRecorder(Arc<LockProbe>);

    impl metrics::Recorder for ProbeRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            metrics::Counter::noop()
        }

        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::from_arc(Arc::clone(&self.0) as _)
        }

        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// A queue of its own with the probe that records every value its backlog
    /// gauge is set to.
    fn probed() -> Arc<LockProbe> {
        Arc::new(LockProbe {
            queue: Arc::new(queue::<u32>()),
            sets: StdMutex::new(Vec::new()),
        })
    }

    /// Runs `f` on the probe's queue with every gauge set recorded.
    fn recording(probe: &Arc<LockProbe>, f: impl FnOnce(&FanOutQueue<u32>)) {
        metrics::with_local_recorder(&ProbeRecorder(Arc::clone(probe)), || f(&probe.queue));
    }

    /// The values the gauge was set to, in order.
    fn published(probe: &LockProbe) -> Vec<f64> {
        let sets = probe.sets.lock().expect("lock");
        sets.iter().map(|&(value, _)| value).collect()
    }

    /// The gauge counts the items taken for as long as their backlog lives, the
    /// readings of a drain, a push and an extend among them, and lets them go at
    /// the drop.
    #[test]
    fn a_taken_backlog_counts_in_the_gauge_until_it_drops() {
        let probe = probed();
        recording(&probe, |queue| {
            assert!(queue.extend([1, 2]));
            let backlog = queue.take_backlog();
            assert!(queue.push(3));
            assert_eq!(queue.drain(), [3]);
            assert!(queue.push(4));
            assert!(queue.extend([5, 6]));
            drop(backlog);
        });
        assert_eq!(published(&probe), [2.0, 2.0, 3.0, 2.0, 3.0, 5.0, 3.0]);
    }

    /// An extend with no keys sets no gauge, so the items in hand stay
    /// counted.
    #[test]
    fn an_empty_extend_leaves_a_taken_backlog_in_the_gauge() {
        let probe = probed();
        recording(&probe, |queue| {
            assert!(queue.extend([1, 2]));
            let backlog = queue.take_backlog();
            assert!(queue.extend(std::iter::empty()));
            assert_eq!(published(&probe), [2.0, 2.0], "nothing is published");
            drop(backlog);
        });
        assert_eq!(published(&probe), [2.0, 2.0, 0.0]);
    }

    /// A take and the drop of its backlog set the gauge while they hold
    /// `pending`, so neither overwrites the reading of a push that lands after
    /// it.
    #[test]
    fn a_dropped_backlog_publishes_under_the_queue_lock() {
        let probe = probed();
        recording(&probe, |queue| {
            assert!(queue.push(1));
            drop(queue.take_backlog());
            assert!(queue.push(2));
            assert_eq!(queue.drain(), [2]);
        });
        assert_eq!(
            *probe.sets.lock().expect("lock"),
            [
                (1.0, true),
                (1.0, true),
                (0.0, true),
                (1.0, true),
                (0.0, true)
            ]
        );
    }

    /// A closed queue has published its last reading: the drop of a backlog
    /// sets no gauge, and the queue is idle.
    #[test]
    fn a_backlog_dropped_after_close_publishes_nothing() {
        let probe = probed();
        recording(&probe, |queue| {
            assert!(queue.push(1));
            let backlog = queue.take_backlog();
            queue.close();
            assert_eq!(published(&probe), [1.0, 1.0, 0.0]);
            drop(backlog);
            assert!(queue.is_idle());
        });
        assert_eq!(published(&probe), [1.0, 1.0, 0.0]);
    }

    /// A sealed queue is still the owner of its gauge: the drop of the backlog
    /// its final drain took publishes.
    #[test]
    fn a_backlog_dropped_after_seal_publishes() {
        let probe = probed();
        recording(&probe, |queue| {
            assert!(queue.push(1));
            queue.seal();
            drop(queue.take_backlog());
        });
        assert_eq!(published(&probe), [1.0, 1.0, 0.0]);
    }

    #[tokio::test]
    async fn taking_a_backlog_wakes_a_writer_waiting_for_room() {
        let queue = queue::<u32>();
        assert!(queue.push(1));
        let timeout = Duration::from_secs(60);
        let waiting = queue.wait_for_room(1, timeout);
        let take = async {
            tokio::task::yield_now().await;
            queue.take_backlog().into_items()
        };
        let started = tokio::time::Instant::now();
        let ((), items) = tokio::join!(waiting, take);
        assert_eq!(items, [1]);
        assert!(started.elapsed() < timeout, "woken, not timed out");
    }

    #[test]
    fn with_pending_sees_the_items_and_removes_none() {
        let queue = queue::<u32>();
        assert!(queue.extend([4, 5]));
        let mut seen = Vec::new();
        queue.with_pending(|items| seen.extend_from_slice(items));
        assert_eq!(seen, [4, 5]);
        assert_eq!(queue.drain(), [4, 5]);
    }

    #[test]
    fn newest_per_backlog_keeps_a_relay_in_queue_order() {
        let record = |key: &'static [u8]| WireRecord {
            key: Bytes::from_static(key),
            value: None,
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: crate::node::NodeId::from(1),
            },
            expires_at_ms: None,
        };
        let items: Vec<FanOutItem<u32>> = vec![
            FanOutItem::Forward(record(b"a")),
            FanOutItem::Relay(record(b"b")),
            FanOutItem::Relay(record(b"b")),
            FanOutItem::Forward(record(b"c")),
        ];
        assert_eq!(newest_per_backlog(items.clone()), items);
    }
}
