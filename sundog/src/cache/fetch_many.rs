//! The owner read path for many keys: reads what this node can answer itself, asks each owner
//! for the rest in bounded requests, and records how each key ended.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::StreamExt as _;
use serde::Serialize;
use serde::de::DeserializeOwned;
use smol_str::SmolStr;
use tokio::time::Instant;

use super::Cache;
use super::fetch::{decode_live_value, fetch_retry_backoff, other_owners};
use crate::error::{CacheError, CodecError};
use crate::explain::Residency;
use crate::net::{FetchManyAnswer, FetchManyOutcome, FetchOutcome};
use crate::node::NodeId;
use crate::ownership::OwnershipView;
use crate::store::{GET_MANY_YIELD_KEYS, PartId, ShardOps, encode_key, hash_key_bytes, now_ms};
use crate::verdict::{self, CopyRead};
use crate::wire::{self, Msg, WireRecord};

/// How many keys the local step reads between two readings of their parts'
/// residency.
pub(super) const LOCAL_CHUNK: usize = 256;

/// How many single-key fetches are in flight at once against an owner that
/// does not speak [`wire::PROTOCOL_FETCH_MANY`].
pub(super) const SINGLE_IN_FLIGHT: usize = 4;

/// What one owner says of one requested key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum KeyAnswer {
    /// The owner's record, a tombstone or lapsed record included. Final.
    Found(WireRecord),
    /// A definitive miss. Final.
    Missed,
    /// No record, while the two ownership views differ.
    Stale,
    /// The owner cannot vouch for the key.
    Declined,
    /// The reply does not cover the key: it is asked again.
    Deferred,
    /// The owner did not answer for the key, or was not sent it.
    Unanswered,
}

/// What asking one owner for some keys came to.
pub(super) enum ReplyBody {
    /// The owner did not answer.
    Silent,
    /// A batch reply, not yet validated.
    Batch(FetchManyAnswer),
    /// One answer per key, in request order, with the instant it arrived.
    Singles(Vec<(KeyAnswer, Instant)>),
}

/// One owner request and the requests it took on the wire.
pub(super) struct OwnerReply {
    /// How many requests were sent to the owner.
    pub(super) sent: u32,
    /// What came back.
    pub(super) body: ReplyBody,
}

/// How an owner is asked for keys: the owner, the keys' encodings and this
/// node's view hash in, the reply out. [`Cache::fetch_many`] sends it over
/// the mesh.
pub(super) type AskFetch<'a> =
    dyn Fn(NodeId, Vec<Bytes>, u64) -> BoxFuture<'a, OwnerReply> + Send + Sync + 'a;

/// How one key is fetched from an owner that answers one key at a time:
/// `None` for a request that timed out.
pub(super) type AskOne<'a> =
    dyn Fn(Bytes) -> BoxFuture<'a, Option<Result<FetchOutcome, CodecError>>> + Send + Sync + 'a;

/// What a batch reply says of each of the `keys` it answers, in their order,
/// or `None` when the owner did not answer: a reply that covers no key of a
/// non-empty request, or more keys than it holds. A key past `answered` is
/// [`KeyAnswer::Deferred`], and a record or position for it is ignored. For a
/// covered key, a record for its bytes wins, the highest version among
/// duplicates; then a position listed only in `missed` is a miss, one listed
/// only in `stale` is stale, and a position in neither or in both is
/// declined. Pure; unit tested directly.
pub(super) fn classify_reply(keys: &[Bytes], answer: FetchManyAnswer) -> Option<Vec<KeyAnswer>> {
    let answered = usize::try_from(answer.answered).ok()?;
    if answered > keys.len() || (answered == 0 && !keys.is_empty()) {
        return None;
    }
    let mut records: HashMap<Bytes, WireRecord> = HashMap::with_capacity(answer.found.len());
    for rec in answer.found {
        match records.get(&rec.key) {
            Some(held) if held.ver >= rec.ver => {}
            _ => {
                records.insert(rec.key.clone(), rec);
            }
        }
    }
    let positions = |listed: Vec<u32>| -> HashSet<usize> {
        listed
            .into_iter()
            .filter_map(|position| usize::try_from(position).ok())
            .collect()
    };
    let (missed, stale) = (positions(answer.missed), positions(answer.stale));
    Some(
        keys.iter()
            .enumerate()
            .map(|(position, key)| {
                if position >= answered {
                    KeyAnswer::Deferred
                } else if let Some(rec) = records.get(key) {
                    KeyAnswer::Found(rec.clone())
                } else {
                    match (missed.contains(&position), stale.contains(&position)) {
                        (true, false) => KeyAnswer::Missed,
                        (false, true) => KeyAnswer::Stale,
                        _ => KeyAnswer::Declined,
                    }
                }
            })
            .collect(),
    )
}

/// How long an owner may spend reading for one batch request: half of
/// `fetch_timeout`, which leaves the other half for the reply to travel.
/// Pure; unit tested directly.
pub(super) fn request_budget(fetch_timeout: Duration) -> Duration {
    fetch_timeout / 2
}

/// Whether a [`Msg::FetchMany`] of `cache` holding `key` alone encodes
/// within [`wire::MAX_FRAME`]. A key that does not is never sent. Pure; unit
/// tested directly.
pub(super) fn lone_key_frames(
    cache: &SmolStr,
    key: &Bytes,
    view_hash: u64,
    budget_ms: u32,
) -> bool {
    // The frame kind, the variant tag, the lengths and the two integers at
    // their widest come to less than this.
    const OVERHEAD: usize = 64;
    if key.len() + cache.len() + OVERHEAD <= wire::MAX_FRAME {
        return true;
    }
    wire::encode(&Msg::FetchMany {
        cache: cache.clone(),
        keys: vec![key.clone()],
        view_hash,
        budget_ms,
    })
    .is_ok()
}

/// How many keys from the front of a queue, whose encoded lengths are
/// `key_lens`, the next request holds: at most `cap` and
/// [`wire::FETCH_MANY_KEYS`], with at most [`wire::FETCH_MANY_KEY_BYTES`] of
/// key bytes, and at least one for a non-empty queue, so a key over the byte
/// budget travels alone. Pure; unit tested directly.
pub(super) fn next_chunk(key_lens: impl IntoIterator<Item = usize>, cap: usize) -> usize {
    let cap = cap.clamp(1, wire::FETCH_MANY_KEYS);
    let mut bytes = 0usize;
    let mut held = 0usize;
    for len in key_lens.into_iter().take(cap) {
        bytes = bytes.saturating_add(len);
        if held > 0 && bytes > wire::FETCH_MANY_KEY_BYTES {
            break;
        }
        held += 1;
    }
    held
}

/// The most keys the request after a reply that deferred keys holds, when
/// that reply answered `answered` of them: twice as many, at least one. Pure;
/// unit tested directly.
pub(super) fn follow_up_cap(answered: usize) -> usize {
    answered.saturating_mul(2).clamp(1, wire::FETCH_MANY_KEYS)
}

/// The keys of `asks`, `(key, owner)` pairs, gathered by owner: owners in the
/// order they first appear, each one's keys in the order given. Pure; unit
/// tested directly.
pub(super) fn group_by_owner(
    asks: impl IntoIterator<Item = (usize, NodeId)>,
) -> Vec<(NodeId, Vec<usize>)> {
    let mut slots: HashMap<NodeId, usize> = HashMap::new();
    let mut groups: Vec<(NodeId, Vec<usize>)> = Vec::new();
    for (key, owner) in asks {
        let slot = *slots.entry(owner).or_insert_with(|| {
            groups.push((owner, Vec::new()));
            groups.len() - 1
        });
        groups[slot].1.push(key);
    }
    groups
}

/// Where a key stands among its owners.
#[derive(Debug, Clone, Default)]
pub(super) struct Route {
    /// The owners of the key's part other than this node, in rendezvous order.
    pub(super) owners: Vec<NodeId>,
    /// The owner to ask next.
    pub(super) owner_idx: usize,
    /// When the current owner first answered stale with this node's view
    /// unchanged: its retry window runs from here.
    pub(super) stale_since: Option<Instant>,
}

/// What a key does after an owner's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Transition {
    /// The answer stands. No other owner is asked.
    Final,
    /// The same owner is asked again, with no backoff.
    Again,
    /// The same owner is asked again after the backoff, inside the stale
    /// window that opened at `since`.
    Retry {
        /// When the window opened.
        since: Instant,
    },
    /// The owner at this index is asked next.
    Next(usize),
    /// No owner is left: the key is unavailable.
    Exhausted,
    /// The view moved under a stale answer: the key starts again under the
    /// fresh view.
    Restart,
}

/// What a key does after `answer` arrives at `now`, given where it stands in
/// `route` and whether this node's view moved since the request was sent. A
/// stale owner is retried for `window` from its first stale answer. A
/// declined or unanswered key moves to its next owner. Pure; unit tested
/// directly.
pub(super) fn transition(
    answer: &KeyAnswer,
    route: &Route,
    now: Instant,
    window: Duration,
    view_moved: bool,
) -> Transition {
    let next = || {
        let idx = route.owner_idx + 1;
        if idx < route.owners.len() {
            Transition::Next(idx)
        } else {
            Transition::Exhausted
        }
    };
    match answer {
        KeyAnswer::Found(_) | KeyAnswer::Missed => Transition::Final,
        KeyAnswer::Deferred => Transition::Again,
        KeyAnswer::Declined | KeyAnswer::Unanswered => next(),
        KeyAnswer::Stale if view_moved => Transition::Restart,
        KeyAnswer::Stale => {
            let since = route.stale_since.unwrap_or(now);
            if now.duration_since(since) >= window {
                next()
            } else {
                Transition::Retry { since }
            }
        }
    }
}

/// Whether a key starts again at its first owner under a fresh view: it
/// answered stale in the round that found the view moved, or its owners
/// differ. Pure; unit tested directly.
pub(super) fn restarts(answered_stale: bool, old: &[NodeId], fresh: &[NodeId]) -> bool {
    answered_stale || old != fresh
}

/// Whether a request that failed with `err` is sent once more: a transport
/// failure other than a timeout, as a pooled connection the peer closed.
/// Pure; unit tested directly.
pub(super) fn retries_after(err: &CodecError) -> bool {
    matches!(err, CodecError::Io(io) if io.kind() != std::io::ErrorKind::TimedOut)
}

/// What a single-key [`FetchOutcome`] says of its key. Pure; unit tested
/// directly.
pub(super) fn single_answer(outcome: FetchOutcome) -> KeyAnswer {
    match outcome {
        FetchOutcome::Found(Some(rec)) => KeyAnswer::Found(rec),
        FetchOutcome::Found(None) => KeyAnswer::Missed,
        FetchOutcome::Stale { .. } => KeyAnswer::Stale,
        FetchOutcome::Declined => KeyAnswer::Declined,
    }
}

/// Sends one batch request through `send`, `None` standing for a timeout,
/// and once more when it fails as [`retries_after`] names. A request the
/// owner declines as a whole, or does not answer, is [`ReplyBody::Silent`].
pub(super) async fn ask_batch<F>(send: impl Fn() -> F) -> OwnerReply
where
    F: Future<Output = Option<Result<FetchManyOutcome, CodecError>>>,
{
    let mut attempts = 0;
    let body = loop {
        attempts += 1;
        match send().await {
            Some(Ok(FetchManyOutcome::Answered(answer))) => break ReplyBody::Batch(answer),
            Some(Err(err)) if attempts == 1 && retries_after(&err) => {}
            _ => break ReplyBody::Silent,
        }
    };
    OwnerReply {
        sent: attempts,
        body,
    }
}

/// Asks for `keys` one request each, at most [`SINGLE_IN_FLIGHT`] at once,
/// through `fetch_one`. A request that fails as [`retries_after`] names is
/// sent once more. A key that still fails, or times out, leaves the owner
/// not answering: the keys not yet sent are [`KeyAnswer::Unanswered`].
pub(super) async fn ask_each(keys: Vec<Bytes>, fetch_one: &AskOne<'_>) -> OwnerReply {
    let stopped = AtomicBool::new(false);
    let sent = AtomicU32::new(0);
    let asks: Vec<_> = keys
        .into_iter()
        .enumerate()
        .map(|(position, key)| {
            let (stopped, sent) = (&stopped, &sent);
            async move {
                if !stopped.load(Ordering::Relaxed) {
                    for attempt in 0..2 {
                        sent.fetch_add(1, Ordering::Relaxed);
                        match fetch_one(key.clone()).await {
                            Some(Ok(outcome)) => {
                                return (position, single_answer(outcome), Instant::now());
                            }
                            Some(Err(err)) if attempt == 0 && retries_after(&err) => {}
                            _ => break,
                        }
                    }
                    stopped.store(true, Ordering::Relaxed);
                }
                (position, KeyAnswer::Unanswered, Instant::now())
            }
        })
        .collect();
    let mut answers: Vec<_> = futures::stream::iter(asks)
        .buffer_unordered(SINGLE_IN_FLIGHT)
        .collect()
        .await;
    answers.sort_unstable_by_key(|&(position, ..)| position);
    OwnerReply {
        sent: sent.load(Ordering::Relaxed),
        body: ReplyBody::Singles(
            answers
                .into_iter()
                .map(|(_, answer, at)| (answer, at))
                .collect(),
        ),
    }
}

/// Sends `queue`, `(key index, encoded key)` pairs, to `owner` in requests
/// bounded by [`next_chunk`], one after another. Deferred keys go back to the
/// front of the queue. Once the owner fails to answer, the rest of the queue
/// is not sent. Returns each key's answer, with the instant it arrived, and
/// the requests sent.
async fn ask_queue(
    owner: NodeId,
    queue: Vec<(usize, Bytes)>,
    view_hash: u64,
    ask: &AskFetch<'_>,
) -> (Vec<(usize, KeyAnswer, Instant)>, u32) {
    let mut queue = VecDeque::from(queue);
    let mut answers = Vec::with_capacity(queue.len());
    let mut sent = 0u32;
    let mut cap = wire::FETCH_MANY_KEYS;
    while !queue.is_empty() {
        let held = next_chunk(queue.iter().map(|(_, key)| key.len()), cap);
        let chunk: Vec<(usize, Bytes)> = queue.drain(..held).collect();
        let keys: Vec<Bytes> = chunk.iter().map(|(_, key)| key.clone()).collect();
        let reply = ask(owner, keys.clone(), view_hash).await;
        let arrived = Instant::now();
        sent = sent.saturating_add(reply.sent);
        let replies = match reply.body {
            ReplyBody::Silent => None,
            ReplyBody::Batch(answer) => classify_reply(&keys, answer)
                .map(|answers| answers.into_iter().map(|a| (a, arrived)).collect()),
            ReplyBody::Singles(answers) => Some(answers),
        };
        // A reply that answers nothing would be asked for again for ever.
        let replies = replies.filter(|replies: &Vec<(KeyAnswer, Instant)>| {
            replies.len() == chunk.len() && replies.iter().any(|(a, _)| *a != KeyAnswer::Deferred)
        });
        let mut silent = replies.is_none();
        let mut deferred = Vec::new();
        let mut answered = 0usize;
        match replies {
            None => answers.extend(
                chunk
                    .into_iter()
                    .map(|(index, _)| (index, KeyAnswer::Unanswered, arrived)),
            ),
            Some(replies) => {
                for ((index, key), (answer, at)) in chunk.into_iter().zip(replies) {
                    match answer {
                        KeyAnswer::Deferred => deferred.push((index, key)),
                        answer => {
                            silent |= answer == KeyAnswer::Unanswered;
                            answered += 1;
                            answers.push((index, answer, at));
                        }
                    }
                }
            }
        }
        if silent {
            let now = Instant::now();
            answers.extend(
                deferred
                    .into_iter()
                    .chain(queue.drain(..))
                    .map(|(index, _)| (index, KeyAnswer::Unanswered, now)),
            );
            break;
        }
        cap = if deferred.is_empty() {
            wire::FETCH_MANY_KEYS
        } else {
            follow_up_cap(answered)
        };
        for held_back in deferred.into_iter().rev() {
            queue.push_front(held_back);
        }
    }
    (answers, sent)
}

/// How one key of a [`Cache::fetch_many`] ended, as
/// `sundog_fetch_total{outcome}` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Outcome {
    /// This node's own copy answered.
    Local,
    /// An owner's record held a value.
    Remote,
    /// An owner vouched for no value.
    Miss,
    /// No owner could answer.
    Error,
}

impl Outcome {
    const ALL: [Self; 4] = [Self::Local, Self::Remote, Self::Miss, Self::Error];

    /// The `outcome` label.
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
            Self::Miss => "miss",
            Self::Error => "error",
        }
    }
}

/// Counts each of `ends` in `sundog_fetch_total{cache,outcome}` and records
/// each timed one in `sundog_fetch_duration_seconds{cache,outcome}`, with one
/// metric handle per outcome.
pub(super) fn record_batch_outcomes(cache: &str, ends: &[(Outcome, Option<Duration>)]) {
    for outcome in Outcome::ALL {
        let mut count = 0u64;
        let mut histogram = None;
        for (_, took) in ends.iter().filter(|(end, _)| *end == outcome) {
            count += 1;
            if let Some(took) = took {
                histogram
                    .get_or_insert_with(|| {
                        metrics::histogram!(
                            "sundog_fetch_duration_seconds",
                            "cache" => cache.to_string(),
                            "outcome" => outcome.label()
                        )
                    })
                    .record(*took);
            }
        }
        if count > 0 {
            metrics::counter!(
                "sundog_fetch_total",
                "cache" => cache.to_string(),
                "outcome" => outcome.label()
            )
            .increment(count);
        }
    }
}

/// One distinct key of a batch.
struct Entry<K, V> {
    key: K,
    bytes: Bytes,
    route: Route,
    /// Whether the key was queued for an owner in any round: what its
    /// duration sample hangs on.
    queued: bool,
    /// Whether a read of this node's copy could not read the key, kept for
    /// the batch's later reads of it.
    unreadable: bool,
    /// How the key ended, and when.
    end: Option<(Outcome, Instant)>,
    value: Option<V>,
}

/// A key this node's own copy answered, with its value and when it was read.
type LocalAnswer<V> = (usize, Option<V>, Instant);

impl<K, V> Cache<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// [`Cache::fetch_many`] inside its `sundog.fetch_many` span, asking
    /// owners over the mesh.
    pub(super) async fn fetch_many_in(
        &self,
        keys: impl IntoIterator<Item = K>,
        span: &tracing::Span,
    ) -> Result<HashMap<K, V>, CacheError> {
        let cache_name = SmolStr::new(self.shard.name());
        self.fetch_many_via(keys, span, &|owner, keys, view_hash| {
            Box::pin(self.ask_owner(owner, cache_name.clone(), keys, view_hash))
        })
        .await
    }

    /// Asks `owner` for `keys` over the mesh: one batch request when its
    /// gossiped protocol has it, one request per key when it speaks only the
    /// single-key fetch, and nothing when this node does not know it. Each
    /// request is bounded by `fetch_timeout`.
    pub(super) async fn ask_owner(
        &self,
        owner: NodeId,
        cache: SmolStr,
        keys: Vec<Bytes>,
        view_hash: u64,
    ) -> OwnerReply {
        let mesh = self.cluster.mesh();
        let timeout = self.cluster.config().fetch_timeout;
        let protocol = mesh.peer_protocol(owner);
        if wire::peer_supports(protocol, wire::PROTOCOL_FETCH_MANY) {
            ask_batch(|| {
                let request = mesh.fetch_many(
                    owner,
                    cache.clone(),
                    keys.clone(),
                    view_hash,
                    request_budget(timeout),
                );
                async move { tokio::time::timeout(timeout, request).await.ok() }
            })
            .await
        } else if wire::peer_supports(protocol, wire::PROTOCOL_DISTRIBUTED) {
            ask_each(keys, &|key| {
                let request = mesh.fetch(owner, cache.clone(), key, view_hash);
                Box::pin(async move { tokio::time::timeout(timeout, request).await.ok() })
            })
            .await
        } else {
            OwnerReply {
                sent: 0,
                body: ReplyBody::Silent,
            }
        }
    }

    /// [`Cache::fetch_many`] with the owners asked through `ask`.
    pub(super) async fn fetch_many_via(
        &self,
        keys: impl IntoIterator<Item = K>,
        span: &tracing::Span,
        ask: &AskFetch<'_>,
    ) -> Result<HashMap<K, V>, CacheError> {
        let started = Instant::now();
        let distinct: HashSet<K> = keys.into_iter().collect();
        span.record("keys", distinct.len() as u64);
        let Some(view) = self.shard.ownership_view() else {
            let ends = vec![(Outcome::Local, None); distinct.len()];
            let found = self.shard.get_many(distinct).await;
            record_batch_outcomes(self.shard.name(), &ends);
            return Ok(found);
        };
        let mut entries = Vec::with_capacity(distinct.len());
        for key in distinct {
            entries.push(Entry {
                bytes: encode_key(&key)?,
                key,
                route: Route::default(),
                queued: false,
                unreadable: false,
                end: None,
                value: None,
            });
        }
        let requests = self.resolve(&mut entries, view, ask).await;
        span.record("requests", requests);

        let ends: Vec<(Outcome, Option<Duration>)> = entries
            .iter()
            .filter_map(|entry| {
                let (outcome, at) = entry.end?;
                Some((outcome, entry.queued.then(|| at.duration_since(started))))
            })
            .collect();
        record_batch_outcomes(self.shard.name(), &ends);
        if ends.iter().any(|(outcome, _)| *outcome == Outcome::Error) {
            return Err(CacheError::FetchUnavailable {
                cache: SmolStr::new(self.shard.name()),
            });
        }
        Ok(entries
            .into_iter()
            .filter_map(|entry| Some((entry.key, entry.value?)))
            .collect())
    }

    /// Ends every one of `entries`, starting under `view`: from this node's
    /// copy, or else in rounds that ask each key's current owner. Returns the
    /// owner requests sent.
    async fn resolve(
        &self,
        entries: &mut [Entry<K, V>],
        mut view: Arc<OwnershipView>,
        ask: &AskFetch<'_>,
    ) -> u64 {
        let window = self.cluster.config().fetch_timeout;
        let budget_ms = u32::try_from(request_budget(window).as_millis()).unwrap_or(u32::MAX);
        let cache_name = SmolStr::new(self.shard.name());
        let self_node = self.cluster.node_id();
        let mut requests = 0u64;

        let all = (0..entries.len()).collect();
        let (local, remote) = self.local_step(&mut view, entries, all).await;
        settle_local(entries, local);
        for index in remote {
            let entry = &mut entries[index];
            entry.route.owners = other_owners(&view, PartId::of_key(&entry.bytes), self_node);
            if entry.route.owners.is_empty() {
                entry.end = Some((Outcome::Error, Instant::now()));
            }
        }

        loop {
            let view_hash = view.view_hash();
            let mut asks = Vec::new();
            for (index, entry) in entries.iter_mut().enumerate() {
                if entry.end.is_some() {
                    continue;
                }
                entry.queued = true;
                if lone_key_frames(&cache_name, &entry.bytes, view_hash, budget_ms) {
                    asks.push((index, entry.route.owners[entry.route.owner_idx]));
                } else {
                    entry.end = Some((Outcome::Error, Instant::now()));
                }
            }
            if asks.is_empty() {
                return requests;
            }
            let queues = group_by_owner(asks).into_iter().map(|(owner, indexes)| {
                let queue = indexes
                    .into_iter()
                    .map(|index| (index, entries[index].bytes.clone()))
                    .collect();
                ask_queue(owner, queue, view_hash, ask)
            });
            let round = futures::future::join_all(queues).await;
            let stale = round
                .iter()
                .flat_map(|(answers, _)| answers)
                .any(|(_, answer, _)| *answer == KeyAnswer::Stale);
            let fresh = stale
                .then(|| self.shard.ownership_view())
                .flatten()
                .filter(|fresh| fresh.view_hash() != view_hash);

            let mut backoff = false;
            let mut restarting = HashSet::new();
            for (answers, sent) in round {
                requests += u64::from(sent);
                for (index, answer, at) in answers {
                    let entry = &mut entries[index];
                    match transition(&answer, &entry.route, at, window, fresh.is_some()) {
                        Transition::Final => self.settle_remote(entry, &answer, at),
                        Transition::Again => {}
                        Transition::Retry { since } => {
                            entry.route.stale_since = Some(since);
                            backoff = true;
                        }
                        Transition::Next(owner_idx) => {
                            entry.route.owner_idx = owner_idx;
                            entry.route.stale_since = None;
                        }
                        Transition::Exhausted => entry.end = Some((Outcome::Error, at)),
                        Transition::Restart => {
                            restarting.insert(index);
                        }
                    }
                }
            }

            if let Some(fresh) = fresh {
                view = fresh;
                let unresolved = (0..entries.len())
                    .filter(|&index| entries[index].end.is_none())
                    .collect();
                let (local, remote) = self.local_step(&mut view, entries, unresolved).await;
                settle_local(entries, local);
                for index in remote {
                    let entry = &mut entries[index];
                    let owners = other_owners(&view, PartId::of_key(&entry.bytes), self_node);
                    if restarts(restarting.contains(&index), &entry.route.owners, &owners) {
                        entry.route.owner_idx = 0;
                        entry.route.stale_since = None;
                    }
                    entry.route.owners = owners;
                    if entry.route.owner_idx >= entry.route.owners.len() {
                        entry.end = Some((Outcome::Error, Instant::now()));
                    }
                }
            } else if backoff {
                tokio::time::sleep(fetch_retry_backoff()).await;
            }
        }
    }

    /// Reads from this node's copy what it can answer of `pending`, in chunks
    /// of [`LOCAL_CHUNK`] keys, by [`verdict::copy_answers`] with each
    /// chunk's residency read before its records. A key the read finds
    /// nothing for is judged by its part's cold mark read again after it, by
    /// [`verdict::cold_since`]. An entry spilled here that cannot be read
    /// never answers: it is marked, and what the read that reports it and
    /// every later read of the batch find for it is judged by
    /// [`verdict::after_unreadable`]. A chunk during whose read the view
    /// moved is planned again under the fresh view, left in `view`, and only
    /// the read that stands counts its keys' hits and misses. The call yields
    /// to the runtime before a chunk once the keys read since the last yield
    /// reach [`GET_MANY_YIELD_KEYS`].
    /// Returns the answers and the keys only other owners can answer.
    async fn local_step(
        &self,
        view: &mut Arc<OwnershipView>,
        entries: &mut [Entry<K, V>],
        pending: Vec<usize>,
    ) -> (Vec<LocalAnswer<V>>, Vec<usize>) {
        let mut answers = Vec::new();
        let mut remote = Vec::new();
        let mut since_yield = 0;
        for chunk in pending.chunks(LOCAL_CHUNK) {
            if since_yield >= GET_MANY_YIELD_KEYS {
                since_yield = 0;
                tokio::task::yield_now().await;
            }
            since_yield += chunk.len();
            loop {
                let mut marks: HashMap<PartId, Residency> = HashMap::new();
                let residencies: Vec<Residency> = chunk
                    .iter()
                    .map(|&index| {
                        let part = PartId::of_key(&entries[index].bytes);
                        *marks
                            .entry(part)
                            .or_insert_with(|| self.shard.residency_of(view, part))
                    })
                    .collect();
                let local: Vec<K> = chunk
                    .iter()
                    .zip(&residencies)
                    .filter(|(_, residency)| verdict::reads_local(residency))
                    .map(|(&index, _)| entries[index].key.clone())
                    .collect();
                let (mut hits, asked) = if local.is_empty() {
                    (HashMap::new(), 0)
                } else {
                    let read = self.shard.read_many(local).await;
                    // Marked before the view check: a read that drops a
                    // damaged entry leaves a repeat of it nothing to find.
                    for &index in chunk {
                        let entry = &mut entries[index];
                        entry.unreadable |= read.unreadable.contains(&entry.key);
                    }
                    (read.found, read.asked)
                };
                if let Some(fresh) = self.shard.ownership_view()
                    && fresh.view_hash() != view.view_hash()
                {
                    *view = fresh;
                    continue;
                }
                self.shard
                    .count_batch_reads(hits.len() as u64, (asked - hits.len()) as u64);
                let read_at = Instant::now();
                for (&index, residency) in chunk.iter().zip(&residencies) {
                    if !verdict::reads_local(residency) {
                        remote.push(index);
                        continue;
                    }
                    let entry = &entries[index];
                    let mut read = hits
                        .remove(&entry.key)
                        .map_or(CopyRead::Nothing, CopyRead::Value);
                    if entry.unreadable {
                        read = verdict::after_unreadable(
                            read,
                            &self.shard.local_record(&entry.bytes).1,
                        );
                    }
                    let judged = if matches!(read, CopyRead::Nothing) {
                        let part = PartId::of_key(&entry.bytes);
                        verdict::cold_since(*residency, ShardOps::is_cold_part(&*self.shard, part))
                    } else {
                        *residency
                    };
                    if verdict::copy_answers(&judged, &read) {
                        answers.push((index, read.into_value(), read_at));
                    } else {
                        remote.push(index);
                    }
                }
                break;
            }
        }
        (answers, remote)
    }

    /// Ends `entry` with an owner's final answer: a record that holds a value
    /// counts as a read of it, and a tombstone, lapsed or undecodable record
    /// is a miss. Nothing is stored on this node.
    fn settle_remote(&self, entry: &mut Entry<K, V>, answer: &KeyAnswer, at: Instant) {
        if let KeyAnswer::Found(rec) = answer {
            if rec.value.is_some() {
                self.shard.note_read(
                    &entry.key,
                    &rec.key,
                    hash_key_bytes(&rec.key),
                    rec.ver,
                    rec.expires_at_ms,
                    now_ms(),
                );
            }
            entry.value = decode_live_value::<V>(rec);
        }
        let outcome = if entry.value.is_some() {
            Outcome::Remote
        } else {
            Outcome::Miss
        };
        entry.end = Some((outcome, at));
    }
}

/// Ends each entry this node's own copy answered.
fn settle_local<K, V>(entries: &mut [Entry<K, V>], answers: Vec<LocalAnswer<V>>) {
    for (index, value, at) in answers {
        entries[index].value = value;
        entries[index].end = Some((Outcome::Local, at));
    }
}
