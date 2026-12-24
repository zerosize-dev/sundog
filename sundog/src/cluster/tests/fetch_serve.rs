//! Tests for the fetch responder's runs and the batch reply: the order a run
//! reads in, each key's verdict, the byte and time budgets and the served
//! batch.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;

use super::*;
use crate::cluster::fetch_serve::{
    KeyAnswer, ReplyAssembly, key_answer, run_sizes, serve_many, serve_run, starts_run,
};
use crate::cluster::handler::ClusterRequestHandler;
use crate::explain::ServeVerdict;
use crate::hlc::Hlc;
use crate::net::{FetchManyAnswer, FetchManyServe, FetchServe};
use crate::store::{BucketDigest, BucketLen, BucketPart, BucketPartDigests, KeyVersion};
use crate::wire::{self, Msg, WireRecord};

const VIEW: u64 = 7;

/// What a [`ScriptedShard`] was asked, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    ViewHash,
    Unverified(PartId),
    Cold(PartId),
    Read(Vec<Bytes>),
}

/// A shard whose view hashes, marks and records are scripted.
#[derive(Default)]
struct ScriptedShard {
    /// The view hashes to report, in order; [`VIEW`] once they run out.
    hashes: Mutex<VecDeque<Option<u64>>>,
    distrusted: HashSet<PartId>,
    cold: HashSet<PartId>,
    held: HashMap<Bytes, WireRecord>,
    unreadable: HashSet<Bytes>,
    /// Every part reads as cold once a record read has run.
    cold_after_read: bool,
    log: Mutex<Vec<Event>>,
}

impl ScriptedShard {
    fn log(&self, event: Event) {
        self.log.lock().expect("unpoisoned").push(event);
    }

    fn events(&self) -> Vec<Event> {
        self.log.lock().expect("unpoisoned").clone()
    }

    /// The keys of every record read, one list per read.
    fn reads(&self) -> Vec<Vec<Bytes>> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Read(keys) => Some(keys),
                _ => None,
            })
            .collect()
    }

    fn hold(mut self, key: &Bytes, value: usize) -> Self {
        self.held.insert(key.clone(), record(key, value));
        self
    }

    fn hashes(self, hashes: &[Option<u64>]) -> Self {
        self.hashes.lock().expect("unpoisoned").extend(hashes);
        self
    }
}

impl ShardOps for ScriptedShard {
    fn apply_remote(&self, _rec: WireRecord) -> BoxFuture<'_, ()> {
        unimplemented!("a fetch never applies")
    }

    fn apply_remote_batch(&self, _recs: Vec<WireRecord>) -> BoxFuture<'_, ()> {
        unimplemented!("a fetch never applies")
    }

    fn invalidate(&self, _key: Bytes, _ver: Hlc) -> BoxFuture<'_, ()> {
        unimplemented!("a fetch never invalidates")
    }

    fn digests(&self) -> BoxFuture<'_, Vec<BucketDigest>> {
        unimplemented!("a fetch never reads digests")
    }

    fn bucket_entries(&self, _bucket: u16) -> BoxFuture<'_, Vec<KeyVersion>> {
        unimplemented!("a fetch never lists")
    }

    fn entries_for_buckets(
        &self,
        _buckets: Vec<u16>,
    ) -> BoxFuture<'_, crate::store::BucketEntries> {
        unimplemented!("a fetch never lists")
    }

    fn bucket_lens(&self, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketLen>> {
        unimplemented!("a fetch never counts")
    }

    fn part_digests(&self, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketPartDigests>> {
        unimplemented!("a fetch never reads digests")
    }

    fn entries_for_parts(
        &self,
        _parts: Vec<BucketPart>,
    ) -> BoxFuture<'_, crate::store::PartEntries> {
        unimplemented!("a fetch never lists")
    }

    fn records_for(&self, _keys: Vec<Bytes>) -> BoxFuture<'_, Vec<WireRecord>> {
        unimplemented!("a fetch reads through records_for_fetch")
    }

    fn records_for_fetch(&self, keys: Vec<Bytes>) -> BoxFuture<'_, (Vec<WireRecord>, Vec<Bytes>)> {
        self.log(Event::Read(keys.clone()));
        let records = keys
            .iter()
            .filter_map(|key| self.held.get(key).cloned())
            .collect();
        let unreadable = keys
            .into_iter()
            .filter(|key| self.unreadable.contains(key))
            .collect();
        Box::pin(async move { (records, unreadable) })
    }

    fn snapshot_chunks(&self) -> BoxStream<'static, Vec<WireRecord>> {
        unimplemented!("a fetch never snapshots")
    }

    fn gc_tombstones(&self, _defer: bool) -> BoxFuture<'_, ()> {
        unimplemented!("a fetch never collects")
    }

    fn run_pending_tasks(&self) -> BoxFuture<'_, ()> {
        unimplemented!("a fetch never sweeps")
    }

    fn ownership_view_hash(&self) -> Option<u64> {
        self.log(Event::ViewHash);
        let next = self.hashes.lock().expect("unpoisoned").pop_front();
        next.unwrap_or(Some(VIEW))
    }

    fn is_cold_part(&self, part: PartId) -> bool {
        self.log(Event::Cold(part));
        self.cold.contains(&part) || (self.cold_after_read && !self.reads().is_empty())
    }

    fn is_unverified_part(&self, part: PartId) -> bool {
        self.log(Event::Unverified(part));
        self.distrusted.contains(&part)
    }
}

/// `n` keys in `n` different parts, so a mark set on one marks no other.
fn keys_in_distinct_parts(n: usize) -> Vec<Bytes> {
    let mut parts = HashSet::new();
    (0u32..)
        .map(|i| Bytes::copy_from_slice(&i.to_be_bytes()))
        .filter(|key| parts.insert(PartId::of_key(key)))
        .take(n)
        .collect()
}

fn keys(n: usize) -> Vec<Bytes> {
    (0..n)
        .map(|i| Bytes::from(format!("key-{i}").into_bytes()))
        .collect()
}

fn record(key: &Bytes, value: usize) -> WireRecord {
    WireRecord {
        key: key.clone(),
        value: Some(Bytes::from(vec![3u8; value])),
        ver: Hlc {
            wall_ms: 1,
            logical: 0,
            node: NodeId::from(1),
        },
        expires_at_ms: None,
    }
}

async fn answer(shard: &ScriptedShard, keys: &[Bytes], view_hash: u64) -> FetchManyAnswer {
    serve_many(shard, keys, view_hash, Duration::from_secs(1), || {
        Duration::ZERO
    })
    .await
}

fn handler(name: &SmolStr, shard: Arc<dyn ShardOps>) -> ClusterRequestHandler {
    ClusterRequestHandler {
        shards: Arc::new(RwLock::new(HashMap::from([(name.clone(), shard)]))),
        warmth: Arc::new(Warmth::default()),
        ae_part_min_bucket: ClusterConfig::default().ae_part_min_bucket,
        ae_sketch_min_bucket: ClusterConfig::default().ae_sketch_min_bucket,
        ae_sketch_cells: ClusterConfig::default().ae_sketch_cells,
        rebalance_chunk_bytes: ClusterConfig::default().rebalance_chunk_bytes_value(),
    }
}

/// One key of each kind: a trusted hit, a cold part's miss, a distrusted
/// part's hit, a warm miss and a held key that cannot be read.
fn one_of_each() -> (Vec<Bytes>, ScriptedShard) {
    let keys = keys_in_distinct_parts(5);
    let mut shard = ScriptedShard::default().hold(&keys[0], 1).hold(&keys[2], 1);
    shard.cold.insert(PartId::of_key(&keys[1]));
    shard.distrusted.insert(PartId::of_key(&keys[2]));
    shard.unreadable.insert(keys[4].clone());
    (keys, shard)
}

#[tokio::test]
async fn a_batch_on_equal_views_misses_only_warm_readable_keys() {
    let (keys, shard) = one_of_each();
    let reply = answer(&shard, &keys, VIEW).await;
    assert_eq!(
        reply,
        FetchManyAnswer {
            found: vec![record(&keys[0], 1)],
            missed: vec![3],
            stale: Vec::new(),
            answered: 5,
        }
    );
    let read: Vec<Bytes> = [0, 1, 3, 4].map(|i: usize| keys[i].clone()).to_vec();
    assert_eq!(shard.reads(), [read], "a distrusted key is never read");
}

/// A held record is served whatever the views say; a miss on differing views
/// is stale, and an unreadable key is still in no list.
#[tokio::test]
async fn a_batch_on_differing_views_serves_hits_and_misses_nothing() {
    let (keys, shard) = one_of_each();
    let reply = answer(&shard, &keys, VIEW + 1).await;
    assert_eq!(
        reply,
        FetchManyAnswer {
            found: vec![record(&keys[0], 1)],
            missed: Vec::new(),
            stale: vec![1, 3],
            answered: 5,
        }
    );
}

#[tokio::test]
async fn a_run_reads_the_view_hash_then_the_marks_then_the_records_then_the_hash() {
    let keys = keys_in_distinct_parts(2);
    let shard = ScriptedShard::default();
    let run = serve_run(&shard, &keys, VIEW).await.expect("a view");
    assert_eq!(run.local_hash, VIEW);
    let (first, second) = (PartId::of_key(&keys[0]), PartId::of_key(&keys[1]));
    assert_eq!(
        shard.events(),
        [
            Event::ViewHash,
            Event::Unverified(first),
            Event::Cold(first),
            Event::Unverified(second),
            Event::Cold(second),
            Event::Read(keys.clone()),
            Event::ViewHash,
            Event::Cold(first),
            Event::Cold(second),
        ]
    );
}

/// A part marked cold while the records are read misses no key the shard
/// holds nothing for, and serves a key it holds.
#[tokio::test]
async fn a_part_marked_cold_during_the_read_is_declined_not_missed() {
    let keys = keys_in_distinct_parts(2);
    let shard = || {
        let mut shard = ScriptedShard::default().hold(&keys[0], 1);
        shard.cold_after_read = true;
        shard
    };
    let reply = answer(&shard(), &keys, VIEW).await;
    assert_eq!(
        reply,
        FetchManyAnswer {
            found: vec![record(&keys[0], 1)],
            answered: 2,
            ..FetchManyAnswer::default()
        }
    );
    let run = serve_run(&shard(), &keys, VIEW).await.expect("a view");
    assert_eq!(
        run.answers,
        [
            Some((ServeVerdict::Serve, Some(record(&keys[0], 1)))),
            Some((ServeVerdict::DeclineCold, None)),
        ]
    );
}

/// A view that moves during a run, in either direction, turns no key into a
/// miss.
#[tokio::test]
async fn a_view_that_moves_during_a_run_misses_nothing() {
    let keys = keys(2);
    for (hashes, asked) in [
        ([Some(VIEW), Some(VIEW + 1)], VIEW),
        ([Some(VIEW + 1), Some(VIEW)], VIEW),
    ] {
        let shard = ScriptedShard::default().hold(&keys[0], 1).hashes(&hashes);
        let reply = answer(&shard, &keys, asked).await;
        assert_eq!(reply.found, [record(&keys[0], 1)]);
        assert_eq!(reply.missed, Vec::<u32>::new(), "{hashes:?}");
        assert_eq!(reply.stale, [1], "{hashes:?}");
    }
}

/// A run with no view hash to read leaves its keys unlisted.
#[tokio::test]
async fn a_run_without_a_view_hash_lists_nothing() {
    let keys = keys(2);
    for hashes in [[None, None], [Some(VIEW), None]] {
        let shard = ScriptedShard::default().hold(&keys[0], 1).hashes(&hashes);
        let reply = answer(&shard, &keys, VIEW).await;
        assert_eq!(
            reply,
            FetchManyAnswer {
                answered: 2,
                ..FetchManyAnswer::default()
            },
            "{hashes:?}"
        );
    }
}

#[tokio::test]
async fn a_single_fetch_reads_a_run_of_one_and_declines_an_unreadable_key() {
    let name = SmolStr::new("scripted");
    let key = Bytes::from_static(b"k");
    let fetch = async |shard: ScriptedShard, view_hash| {
        handler(&name, Arc::new(shard))
            .fetch(name.clone(), key.clone(), view_hash)
            .await
    };
    for view_hash in [VIEW, VIEW + 1] {
        let mut shard = ScriptedShard::default();
        shard.unreadable.insert(key.clone());
        assert!(
            matches!(fetch(shard, view_hash).await, FetchServe::Unavailable),
            "a held key is never a miss"
        );
    }
    let moved = ScriptedShard::default().hashes(&[Some(VIEW), Some(VIEW + 1)]);
    assert!(matches!(
        fetch(moved, VIEW).await,
        FetchServe::Stale { responder_view_hash } if responder_view_hash == VIEW + 1
    ));
    assert!(matches!(
        fetch(ScriptedShard::default(), VIEW).await,
        FetchServe::Found(None)
    ));
}

#[test]
fn run_sizes_double_from_8_to_256() {
    assert_eq!(
        run_sizes().take(8).collect::<Vec<_>>(),
        [8, 16, 32, 64, 128, 256, 256, 256]
    );
}

#[tokio::test]
async fn a_batch_reads_in_doubling_runs() {
    let keys = keys(600);
    let shard = ScriptedShard::default();
    let reply = answer(&shard, &keys, VIEW).await;
    assert_eq!(reply.answered, 600);
    assert_eq!(reply.missed, (0..600).collect::<Vec<u32>>());
    assert_eq!(
        shard.reads().iter().map(Vec::len).collect::<Vec<_>>(),
        [8, 16, 32, 64, 128, 256, 96]
    );
    assert_eq!(shard.reads().concat(), keys);
}

#[test]
fn a_run_starts_first_and_then_only_when_it_ends_within_the_budget() {
    let ms = Duration::from_millis;
    let budget = ms(10);
    // The first run is read whatever the time.
    assert!(starts_run(0, 8, budget * 2, budget));
    assert!(starts_run(0, 8, Duration::ZERO, Duration::ZERO));
    // 8 keys in 2 ms: 32 more end at 10 ms, the bound.
    assert!(starts_run(8, 32, ms(2), budget));
    assert!(!starts_run(8, 33, ms(2), budget));
    assert!(!starts_run(8, 32, ms(2) + Duration::from_nanos(1), budget));
    // A small answered count against a large next run.
    assert!(!starts_run(1, 256, ms(1), budget));
    assert!(starts_run(1, 256, Duration::from_micros(38), budget));
    // No time is left for any run.
    assert!(!starts_run(8, 0, budget, budget));
    assert!(!starts_run(8, 1, budget * 2, budget));
    assert!(!starts_run(1, usize::MAX, Duration::MAX / 2, Duration::MAX));
    assert!(starts_run(u32::MAX, 1, ms(1), Duration::MAX));
}

/// The clock advances one millisecond per reading, one reading per run.
#[tokio::test]
async fn a_batch_past_its_time_budget_stops_between_runs() {
    let keys = keys(600);
    for (budget_ms, answered) in [(0, 8), (1, 8), (2, 8), (3, 24), (5, 56)] {
        let clock = AtomicU64::new(0);
        let reply = serve_many(
            &ScriptedShard::default(),
            &keys,
            VIEW,
            Duration::from_millis(budget_ms),
            || Duration::from_millis(clock.fetch_add(1, Ordering::Relaxed)),
        )
        .await;
        assert_eq!(reply.answered, answered, "budget {budget_ms} ms");
    }
}

#[tokio::test]
async fn a_request_past_the_key_cap_is_covered_only_up_to_it() {
    let keys = keys(wire::FETCH_MANY_KEYS + 1);
    let shard = ScriptedShard::default();
    let reply = answer(&shard, &keys, VIEW).await;
    assert_eq!(reply.answered as usize, wire::FETCH_MANY_KEYS);
    assert_eq!(shard.reads().concat(), keys[..wire::FETCH_MANY_KEYS]);
}

#[tokio::test]
async fn a_full_reply_reads_no_further_run() {
    let keys = keys(100);
    let value = wire::FETCH_MANY_REPLY_BUDGET / 3;
    let shard = keys.iter().fold(ScriptedShard::default(), |shard, key| {
        shard.hold(key, value)
    });
    let reply = answer(&shard, &keys, VIEW).await;
    assert_eq!(reply.answered, 2);
    assert_eq!(reply.found.len(), 2);
    assert_eq!(shard.reads().len(), 1);
}

#[test]
fn key_answer_maps_each_verdict() {
    let rec = record(&Bytes::from_static(b"k"), 1);
    let cases = [
        (
            Some((ServeVerdict::Serve, Some(rec.clone()))),
            KeyAnswer::Found(rec.clone()),
        ),
        (Some((ServeVerdict::Serve, None)), KeyAnswer::Unlisted),
        (Some((ServeVerdict::Miss, None)), KeyAnswer::Missed),
        (Some((ServeVerdict::Stale, None)), KeyAnswer::Stale),
        (
            Some((ServeVerdict::DeclineDistrusted, None)),
            KeyAnswer::Unlisted,
        ),
        (Some((ServeVerdict::DeclineCold, None)), KeyAnswer::Unlisted),
        (None, KeyAnswer::Unlisted),
    ];
    for (classified, expected) in cases {
        assert_eq!(key_answer(classified.clone()), expected, "{classified:?}");
    }
}

fn assemble(budget: usize, answers: impl IntoIterator<Item = KeyAnswer>) -> FetchManyAnswer {
    let mut reply = ReplyAssembly::new(budget);
    for answer in answers {
        reply.offer(answer);
    }
    reply.finish()
}

fn found(value: usize) -> KeyAnswer {
    KeyAnswer::Found(record(&Bytes::from_static(b"k"), value))
}

fn encoded_len(reply: FetchManyAnswer) -> usize {
    wire::encode(&Msg::FetchManyReply {
        found: reply.found,
        missed: reply.missed,
        stale: reply.stale,
        answered: reply.answered,
    })
    .expect("the reply fits a frame")
    .len()
}

/// What one record of a one-byte key and `value` bytes is charged.
fn cost(value: usize) -> usize {
    1 + value + wire::FETCH_MANY_RECORD_MAX_WIRE_LEN
}

#[test]
fn a_reply_charges_every_record_and_position_and_stops_before_passing_its_budget() {
    let position = wire::FETCH_MANY_POSITION_MAX_WIRE_LEN;
    let budget = 2 * position + cost(10);
    let exact = [KeyAnswer::Missed, KeyAnswer::Stale, found(10)];
    let reply = assemble(budget, exact.clone());
    assert_eq!((reply.answered, reply.found.len()), (3, 1));
    assert_eq!((reply.missed, reply.stale), (vec![0], vec![1]));

    // One byte less and the record is left for the next request.
    let reply = assemble(budget - 1, exact);
    assert_eq!((reply.answered, reply.found.len()), (2, 0));

    // A tombstone is charged, and nothing is taken once the reply is full.
    let tombstone = KeyAnswer::Found(WireRecord {
        value: None,
        ..record(&Bytes::from_static(b"k"), 0)
    });
    let reply = assemble(
        position,
        [KeyAnswer::Missed, tombstone, KeyAnswer::Unlisted],
    );
    assert_eq!(reply.answered, 1);

    // An unlisted key costs nothing and is covered.
    let reply = assemble(
        position,
        [KeyAnswer::Unlisted, KeyAnswer::Missed, KeyAnswer::Stale],
    );
    assert_eq!((reply.answered, reply.missed), (2, vec![1]));
}

#[test]
fn a_reply_answers_at_least_the_first_key_whatever_the_budget() {
    for first in [KeyAnswer::Missed, KeyAnswer::Stale, KeyAnswer::Unlisted] {
        assert_eq!(assemble(0, [first.clone()]).answered, 1, "{first:?}");
    }
    assert_eq!(assemble(0, [found(1)]).answered, 1);
}

/// A record over the budget goes out only as the first key of a reply with
/// nothing else.
#[test]
fn an_over_budget_record_travels_alone_and_only_first() {
    let big = found(1000);
    let mut reply = ReplyAssembly::new(100);
    reply.offer(big.clone());
    assert!(reply.is_full());
    reply.offer(KeyAnswer::Missed);
    assert_eq!(reply.answered(), 1);
    let reply = reply.finish();
    assert_eq!((reply.found.len(), reply.missed.len()), (1, 0));

    for before in [KeyAnswer::Missed, KeyAnswer::Stale, KeyAnswer::Unlisted] {
        let reply = assemble(100, [before.clone(), big.clone()]);
        assert_eq!((reply.answered, reply.found.len()), (1, 0), "{before:?}");
    }
}

/// Misses followed by a record at the size cap of a write: the record is
/// left for a request of its own, where the reply holding it fits a frame.
#[test]
fn a_record_at_the_write_cap_after_misses_travels_in_its_own_reply() {
    let cap = wire::MAX_FRAME - wire::forward_frame_len("cache".len(), 1, 0);
    let budget = wire::FETCH_MANY_REPLY_BUDGET;
    let misses = std::iter::repeat_n(KeyAnswer::Missed, 1000);
    let reply = assemble(budget, misses.chain([found(cap)]));
    assert_eq!((reply.answered, reply.found.len()), (1000, 0));
    assert!(encoded_len(reply) <= budget);

    let reply = assemble(budget, [found(cap)]);
    assert_eq!((reply.answered, reply.found.len()), (1, 1));
    assert!(encoded_len(reply) <= wire::MAX_FRAME);
}

/// A record no frame can carry is covered and unlisted, and the reply goes
/// on past it.
#[test]
fn a_record_over_a_frame_is_left_unlisted() {
    for value in [wire::MAX_FRAME - 10, wire::MAX_FRAME + 1] {
        let reply = assemble(
            wire::FETCH_MANY_REPLY_BUDGET,
            [found(value), KeyAnswer::Missed, found(value)],
        );
        assert_eq!(
            reply,
            FetchManyAnswer {
                missed: vec![1],
                answered: 2,
                ..FetchManyAnswer::default()
            },
            "{value} bytes"
        );
    }
}

#[tokio::test]
async fn the_handler_serves_a_batch_of_a_distributed_cache_and_declines_the_rest() {
    let cluster = solo_cluster("cluster-it-fetch-many").await;
    let cache = cluster
        .cache::<u32, String>("prices")
        .mode(Mode::Distributed {
            owners: std::num::NonZeroU8::new(2).expect("nonzero"),
        })
        .open()
        .await
        .expect("open");
    let _replicated = cluster
        .cache::<u32, String>("users")
        .mode(Mode::Replicated)
        .open()
        .await
        .expect("open");
    cache.insert(1, "one".to_string()).await.expect("insert");
    let handler = ClusterRequestHandler {
        shards: cluster.shards(),
        warmth: Arc::clone(&cluster.inner.warmth),
        ae_part_min_bucket: cluster.config().ae_part_min_bucket,
        ae_sketch_min_bucket: cluster.config().ae_sketch_min_bucket,
        ae_sketch_cells: cluster.config().ae_sketch_cells,
        rebalance_chunk_bytes: cluster.config().rebalance_chunk_bytes_value(),
    };
    let name = SmolStr::new("prices");
    let view_hash = handler
        .ownership_view_hash(name.clone())
        .expect("a view hash");
    let keys: Vec<Bytes> = [1u32, 2]
        .iter()
        .map(|k| Bytes::from(postcard::to_stdvec(k).expect("encodes")))
        .collect();

    let served = handler
        .fetch_many(name, keys.clone(), view_hash, Duration::from_secs(1))
        .await;
    let FetchManyServe::Answered(reply) = served else {
        panic!("expected an answer, got {served:?}");
    };
    assert_eq!(reply.found.len(), 1);
    assert_eq!(reply.found[0].key, keys[0]);
    assert_eq!((reply.missed, reply.answered), (vec![1], 2));

    for other in ["users", "unopened"] {
        let served = handler
            .fetch_many(
                SmolStr::new(other),
                keys.clone(),
                view_hash,
                Duration::from_secs(1),
            )
            .await;
        assert_eq!(served, FetchManyServe::Unavailable, "{other}");
    }
    cluster.shutdown().await;
}

/// A warm owner on equal views whose spilled record cannot be read declines
/// the key, to a single fetch and to a batch, and never calls it a miss.
#[cfg(feature = "spill")]
#[tokio::test]
async fn an_unreadable_spilled_record_is_never_served_as_a_miss() {
    use crate::store::spill::SpillConfig;

    for batch in [false, true] {
        let name = SmolStr::new("spilled");
        let owners = std::num::NonZeroU8::new(2).expect("nonzero");
        let node = NodeId::from(1u64);
        let (tracker, tx) =
            crate::ownership::OwnershipTracker::seed(node, &[], &HashMap::new(), &name, owners);
        let view = Arc::new(OwnershipView::compute(node, vec![node], owners));
        tx.send(Arc::clone(&view)).expect("receiver alive");
        let dir = std::env::temp_dir().join(format!(
            "sundog-fetch-unreadable-{}-{batch}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let shard = Arc::new(
            Shard::<u32, String>::new(
                name.clone(),
                Mode::Distributed { owners },
                node,
                1,
                None,
                None,
            )
            .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()))
            .with_spill(&SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
            .expect("tier opens"),
        );
        shard.insert(1, "one".to_string()).await.expect("insert");
        shard.insert(2, "two".to_string()).await.expect("insert");
        let mut spilled = None;
        wait_until(Duration::from_secs(5), "one key spills", async || {
            spilled = [1u32, 2].into_iter().find(|k| shard.get_sync(k).is_none());
            spilled.is_some()
        })
        .await;
        let key = Bytes::from(postcard::to_stdvec(&spilled.expect("set")).expect("encodes"));
        // Cut every region short, so the read finds no record.
        let mut dirs = vec![dir.clone()];
        while let Some(path) = dirs.pop() {
            for entry in std::fs::read_dir(path).expect("read dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|ext| ext == "reg") {
                    std::fs::File::options()
                        .write(true)
                        .open(path)
                        .expect("open region")
                        .set_len(0)
                        .expect("truncate");
                }
            }
        }

        let handler = handler(&name, shard);
        if batch {
            let served = handler
                .fetch_many(
                    name.clone(),
                    vec![key],
                    view.view_hash(),
                    Duration::from_secs(1),
                )
                .await;
            assert_eq!(
                served,
                FetchManyServe::Answered(FetchManyAnswer {
                    answered: 1,
                    ..FetchManyAnswer::default()
                })
            );
        } else {
            assert!(matches!(
                handler.fetch(name.clone(), key, view.view_hash()).await,
                FetchServe::Unavailable
            ));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
