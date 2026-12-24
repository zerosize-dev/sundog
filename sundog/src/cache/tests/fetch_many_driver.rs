//! Tests of the batch read's rounds over a scripted transport: no peers, no requests.

use std::sync::Mutex;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use tokio::time::Instant;

use super::*;
use crate::cache::fetch_many::{OwnerReply, ReplyBody};
use crate::net::FetchManyAnswer;
use crate::ownership::OwnershipView;

const NAME: &str = "fetch-many-driver";

/// What a scripted owner says of one key.
#[derive(Clone, Copy)]
enum Say {
    Value(&'static str),
    Tombstone,
    Miss,
    Stale,
    Decline,
}

fn node(n: u64) -> NodeId {
    NodeId::from(n)
}

fn record(key: u32, value: Option<&str>, owner: NodeId) -> WireRecord {
    WireRecord {
        key: encode_key(&key).expect("u32 encodes"),
        value: value.map(|value| {
            bytes::Bytes::from(postcard::to_stdvec(&value.to_string()).expect("string encodes"))
        }),
        ver: crate::hlc::Hlc {
            wall_ms: 1,
            logical: 0,
            node: owner,
        },
        expires_at_ms: None,
    }
}

/// A batch reply covering the first `answered` of `keys`, saying `say` of each.
fn reply(owner: NodeId, keys: &[u32], answered: usize, say: impl Fn(u32) -> Say) -> OwnerReply {
    let mut answer = FetchManyAnswer {
        answered: u32::try_from(answered).expect("small"),
        ..FetchManyAnswer::default()
    };
    for (position, &key) in keys.iter().take(answered).enumerate() {
        let position = u32::try_from(position).expect("small");
        match say(key) {
            Say::Value(value) => answer.found.push(record(key, Some(value), owner)),
            Say::Tombstone => answer.found.push(record(key, None, owner)),
            Say::Miss => answer.missed.push(position),
            Say::Stale => answer.stale.push(position),
            Say::Decline => {}
        }
    }
    OwnerReply {
        sent: 1,
        body: ReplyBody::Batch(answer),
    }
}

/// A batch reply covering all of `keys`.
fn all(owner: NodeId, keys: &[u32], say: impl Fn(u32) -> Say) -> OwnerReply {
    reply(owner, keys, keys.len(), say)
}

fn silent() -> OwnerReply {
    OwnerReply {
        sent: 1,
        body: ReplyBody::Silent,
    }
}

/// A view over this node and the nodes of `ids`, `owners` per part.
fn view_of(me: NodeId, ids: &[u64], owners: u8) -> Arc<OwnershipView> {
    let mut members = vec![me];
    members.extend(ids.iter().copied().map(node));
    Arc::new(OwnershipView::compute(
        me,
        members,
        NonZeroU8::new(owners).expect("nonzero"),
    ))
}

/// The first `n` keys whose part `view` gives exactly the owners `owners`, in
/// that order, and, under `also`, the same.
fn keys_owned(view: &OwnershipView, owners: &[NodeId], n: usize) -> Vec<u32> {
    let keys: Vec<u32> = (0..2_000_000u32)
        .filter(|&key| view.owners_of(part_of(key)) == owners)
        .take(n)
        .collect();
    assert_eq!(keys.len(), n, "enough keys with these owners");
    keys
}

struct Rig {
    cluster: Cluster,
    cache: Cache<u32, String>,
    residency: Arc<crate::ownership::ResidencySet>,
    views: watch::Sender<Arc<OwnershipView>>,
}

/// A solo node whose cache decides under a view over itself and `others`.
/// The clock is paused once the node is up.
async fn rig(others: &[u64], owners: u8) -> (Rig, Arc<OwnershipView>) {
    let cluster = Cluster::builder(NAME)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node builds");
    let view = view_of(cluster.node_id(), others, owners);
    let (cache, residency, views) = cache_publishing_views(&cluster, NAME, &view);
    tokio::time::pause();
    (
        Rig {
            cluster,
            cache,
            residency,
            views,
        },
        view,
    )
}

/// Every request made, in order: the owner and the keys.
type Calls = Vec<(NodeId, Vec<u32>)>;

impl Rig {
    /// Runs the batch read of `keys` with each request answered by `script`,
    /// given the owner, the keys and the number of requests before it.
    async fn run(
        &self,
        keys: impl IntoIterator<Item = u32>,
        script: impl Fn(NodeId, &[u32], usize) -> OwnerReply + Send + Sync,
    ) -> (Result<HashMap<u32, String>, CacheError>, Calls) {
        let calls = Mutex::new(Calls::new());
        let ask = |owner: NodeId, keys: Vec<bytes::Bytes>, _view_hash: u64| {
            let keys: Vec<u32> = keys
                .iter()
                .map(|key| postcard::from_bytes(key).expect("u32 decodes"))
                .collect();
            let before = {
                let mut calls = calls.lock().expect("lock");
                calls.push((owner, keys.clone()));
                calls.len() - 1
            };
            let reply = script(owner, &keys, before);
            Box::pin(async move { reply }) as futures::future::BoxFuture<'_, _>
        };
        let got = self
            .cache
            .fetch_many_via(keys, &tracing::Span::none(), &ask)
            .await;
        (got, calls.into_inner().expect("lock"))
    }

    async fn down(self) {
        tokio::time::resume();
        self.cluster.shutdown().await;
    }
}

fn values(pairs: &[(u32, &str)]) -> HashMap<u32, String> {
    pairs
        .iter()
        .map(|&(key, value)| (key, value.to_string()))
        .collect()
}

fn unavailable(got: &Result<HashMap<u32, String>, CacheError>) -> bool {
    matches!(got, Err(CacheError::FetchUnavailable { cache }) if cache == NAME)
}

/// The keys of `calls` asked of `owner`, one list per request.
fn asked_of(calls: &Calls, owner: NodeId) -> Vec<Vec<u32>> {
    calls
        .iter()
        .filter(|(to, _)| *to == owner)
        .map(|(_, keys)| {
            let mut keys = keys.clone();
            keys.sort_unstable();
            keys
        })
        .collect()
}

fn sorted(mut keys: Vec<u32>) -> Vec<u32> {
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn a_declined_key_moves_to_its_next_owner() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let keys = keys_owned(&view, &[b, c], 2);
    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |key| {
                if owner == b && key == keys[0] {
                    Say::Decline
                } else {
                    Say::Value("v")
                }
            })
        })
        .await;
    assert_eq!(
        got.expect("answered"),
        values(&[(keys[0], "v"), (keys[1], "v")])
    );
    assert_eq!(asked_of(&calls, b), vec![sorted(keys.clone())]);
    assert_eq!(asked_of(&calls, c), vec![vec![keys[0]]]);
    rig.down().await;
}

#[tokio::test]
async fn a_deferred_key_is_asked_again_of_the_same_owner_in_a_request_sized_by_twice_the_answer() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let keys = keys_owned(&view, &[b, c], 12);
    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, before| {
            let answered = if before == 0 { 3 } else { asked.len() };
            reply(owner, asked, answered, |_| Say::Value("v"))
        })
        .await;
    assert_eq!(got.expect("answered").len(), 12);
    let sizes: Vec<usize> = calls.iter().map(|(_, keys)| keys.len()).collect();
    assert_eq!(sizes, vec![12, 6, 3]);
    assert!(
        calls.iter().all(|(owner, _)| *owner == b),
        "no owner advance"
    );
    let first = &calls[0].1;
    assert_eq!(&calls[1].1[..], &first[3..9], "deferred keys go first");
    rig.down().await;
}

#[tokio::test]
async fn a_reply_that_covers_nothing_is_no_answer_and_cannot_loop() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let keys = keys_owned(&view, &[b, c], 3);
    for answered in [0, 4] {
        let (got, calls) = rig
            .run(keys.clone(), |owner, asked, _| {
                if owner == b {
                    let mut reply = all(owner, asked, |_| Say::Value("lies"));
                    let ReplyBody::Batch(answer) = &mut reply.body else {
                        unreachable!()
                    };
                    answer.answered = answered;
                    reply
                } else {
                    all(owner, asked, |_| Say::Miss)
                }
            })
            .await;
        assert_eq!(got.expect("c answers"), HashMap::new());
        assert_eq!(asked_of(&calls, b).len(), 1);
        assert_eq!(asked_of(&calls, c).len(), 1);
    }
    rig.down().await;
}

#[tokio::test]
async fn a_stale_owner_is_retried_after_the_backoff_for_one_window_then_left() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let keys = keys_owned(&view, &[b, c], 2);
    let window = rig.cluster.config().fetch_timeout;
    let started = Instant::now();
    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |_| Say::Stale)
        })
        .await;
    let elapsed = started.elapsed();
    assert!(unavailable(&got), "{got:?}");
    assert!(elapsed >= window * 2, "a window per owner: {elapsed:?}");
    assert!(elapsed < window * 3, "{elapsed:?}");
    let to_b = asked_of(&calls, b).len();
    assert!(to_b > 1 && to_b <= 76, "a backoff of at least 10ms: {to_b}");
    assert!(asked_of(&calls, c).len() > 1);
    let first_c = calls.iter().position(|(owner, _)| *owner == c).expect("c");
    assert!(calls[first_c..].iter().all(|(owner, _)| *owner == c));
    rig.down().await;
}

#[tokio::test]
async fn a_moved_view_restarts_stale_and_moved_keys_and_keeps_the_others_progress() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let fresh = view_of(rig.cluster.node_id(), &[0xb, 0xc, 0xd], 2);
    let same: Vec<u32> = keys_owned(&view, &[b, c], 2_000)
        .into_iter()
        .filter(|&key| fresh.owners_of(part_of(key)) == [b, c])
        .take(2)
        .collect();
    let moved = keys_owned(&view, &[b, c], 2_000)
        .into_iter()
        .find(|&key| {
            let owners = fresh.owners_of(part_of(key));
            owners != [b, c] && !owners.contains(&rig.cluster.node_id())
        })
        .expect("d takes a part");
    let [stale, declined] = same[..] else {
        panic!("two keys keep their owners");
    };
    let (got, calls) = rig
        .run([stale, declined, moved], |owner, asked, before| {
            if before == 0 {
                rig.views.send(Arc::clone(&fresh)).expect("receiver alive");
                all(owner, asked, |key| {
                    if key == stale {
                        Say::Stale
                    } else {
                        Say::Decline
                    }
                })
            } else {
                all(owner, asked, |_| Say::Value("v"))
            }
        })
        .await;
    assert_eq!(got.expect("answered").len(), 3);
    let later: Calls = calls[1..].to_vec();
    let asked = |key: u32| -> Vec<NodeId> {
        later
            .iter()
            .filter(|(_, keys)| keys.contains(&key))
            .map(|(owner, _)| *owner)
            .collect()
    };
    assert_eq!(
        asked(stale),
        vec![b],
        "a stale key starts at its first owner"
    );
    assert_eq!(asked(declined), vec![c], "the others keep their place");
    assert_eq!(
        asked(moved),
        vec![fresh.owners_of(part_of(moved))[0]],
        "a key whose owners changed starts at the first"
    );
    rig.down().await;
}

#[tokio::test]
async fn an_exhausted_key_is_not_revived_by_a_later_view() {
    let (rig, view) = rig(&[0xb], 1).await;
    let b = node(0xb);
    let keys = keys_owned(&view, &[b], 2);
    let fresh = view_of(rig.cluster.node_id(), &[0xb, 0xc], 1);
    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, before| {
            if before == 0 {
                rig.views.send(Arc::clone(&fresh)).expect("receiver alive");
                all(owner, asked, |key| {
                    if key == keys[0] {
                        Say::Decline
                    } else {
                        Say::Stale
                    }
                })
            } else {
                all(owner, asked, |_| Say::Miss)
            }
        })
        .await;
    assert!(unavailable(&got), "{got:?}");
    assert!(
        calls[1..]
            .iter()
            .all(|(_, asked)| !asked.contains(&keys[0])),
        "{calls:?}"
    );
    rig.down().await;
}

#[tokio::test]
async fn a_final_answer_is_never_followed_by_another_request_for_its_key() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let keys = keys_owned(&view, &[b, c], 3);
    let (deleted, absent, declined) = (keys[0], keys[1], keys[2]);
    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            all(owner, asked, |key| {
                if owner == c {
                    Say::Value("an older live copy")
                } else if key == deleted {
                    Say::Tombstone
                } else if key == absent {
                    Say::Miss
                } else {
                    Say::Decline
                }
            })
        })
        .await;
    assert_eq!(
        got.expect("answered"),
        values(&[(declined, "an older live copy")])
    );
    assert_eq!(asked_of(&calls, c), vec![vec![declined]]);
    rig.down().await;
}

#[tokio::test]
async fn an_owner_that_fails_a_request_gets_no_more_of_its_queue_that_round() {
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let keys = keys_owned(&view, &[b, c], crate::wire::FETCH_MANY_KEYS + 100);
    let (got, calls) = rig
        .run(keys.clone(), |owner, asked, _| {
            if owner == b {
                silent()
            } else {
                all(owner, asked, |_| Say::Miss)
            }
        })
        .await;
    assert_eq!(got.expect("c answers"), HashMap::new());
    assert_eq!(asked_of(&calls, b).len(), 1);
    let sizes: Vec<usize> = asked_of(&calls, c).iter().map(Vec::len).collect();
    assert_eq!(sizes, vec![crate::wire::FETCH_MANY_KEYS, 100]);
    rig.down().await;
}

/// Each `(name, outcome)` series of `NAME`: a counter's total, or a
/// histogram's sample count.
fn series(snapshotter: &Snapshotter) -> HashMap<(String, String), u64> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name().starts_with("sundog_fetch"))
        .map(|(key, _, _, value)| {
            let outcome = key
                .key()
                .labels()
                .find(|label| label.key() == "outcome")
                .map(|label| label.value().to_owned())
                .expect("labelled");
            let count = match value {
                DebugValue::Counter(n) => n,
                DebugValue::Histogram(samples) => samples.len() as u64,
                DebugValue::Gauge(_) => panic!("no gauge"),
            };
            ((key.key().name().to_owned(), outcome), count)
        })
        .collect()
}

fn total(outcome: &str, n: u64) -> ((String, String), u64) {
    (("sundog_fetch_total".to_owned(), outcome.to_owned()), n)
}

fn timed(outcome: &str, n: u64) -> ((String, String), u64) {
    (
        (
            "sundog_fetch_duration_seconds".to_owned(),
            outcome.to_owned(),
        ),
        n,
    )
}

#[tokio::test]
async fn each_distinct_key_counts_its_own_outcome_and_times_it_when_queued() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let remote = keys_owned(&view, &[b, c], 3);
    let local = (0..10_000u32)
        .find(|&key| view.owns(part_of(key)))
        .expect("a owns a part");
    series(&snapshotter);
    let batch = remote.iter().copied().chain([local, local, remote[0]]);
    let (got, _) = rig
        .run(batch, |owner, asked, _| {
            all(owner, asked, |key| {
                if key == remote[0] {
                    Say::Value("v")
                } else if key == remote[1] {
                    Say::Tombstone
                } else {
                    Say::Decline
                }
            })
        })
        .await;
    assert!(unavailable(&got), "{got:?}");
    assert_eq!(
        series(&snapshotter),
        HashMap::from([
            total("local", 1),
            total("remote", 1),
            total("miss", 1),
            total("error", 1),
            timed("remote", 1),
            timed("miss", 1),
            timed("error", 1),
        ])
    );
    rig.down().await;
}

#[tokio::test]
async fn keys_queued_behind_a_failed_request_are_timed_as_errors() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (rig, view) = rig(&[0xb, 0xc], 2).await;
    let (b, c) = (node(0xb), node(0xc));
    let n = crate::wire::FETCH_MANY_KEYS + 100;
    let keys = keys_owned(&view, &[b, c], n);
    series(&snapshotter);
    let (got, calls) = rig.run(keys, |_, _, _| silent()).await;
    assert!(unavailable(&got), "{got:?}");
    assert_eq!(calls.len(), 2, "one request per owner");
    let n = n as u64;
    assert_eq!(
        series(&snapshotter),
        HashMap::from([total("error", n), timed("error", n)])
    );
    rig.down().await;
}

#[tokio::test]
async fn a_key_no_frame_holds_is_unavailable_unsent_and_stops_no_queue() {
    let cluster = Cluster::builder(NAME)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node builds");
    let view = view_of(cluster.node_id(), &[0xb], 1);
    let (tracker, views) = crate::ownership::OwnershipTracker::seed(
        cluster.node_id(),
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(NAME),
        NonZeroU8::MIN,
    );
    views.send(Arc::clone(&view)).expect("receiver alive");
    let shard = Shard::<String, String>::new(
        SmolStr::new(NAME),
        Mode::distributed(),
        cluster.node_id(),
        u64::MAX,
        None,
        None,
    )
    .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()));
    let cache = Cache {
        shard: Arc::new(shard),
        cluster: cluster.clone(),
        cancel: CancellationToken::new(),
        tasks: TaskTracker::new(),
    };
    let part = |key: &String| PartId::of_key(&encode_key(key).expect("string encodes"));
    let huge = (0u8..=255)
        .map(|fill| {
            char::from(fill % 26 + b'a')
                .to_string()
                .repeat(crate::wire::MAX_FRAME)
        })
        .find(|key| !view.owns(part(key)))
        .expect("b owns some such key");
    let small = (0..10_000u32)
        .map(|n| n.to_string())
        .find(|key| !view.owns(part(key)))
        .expect("b owns some part");
    let sent = Mutex::new(Vec::new());
    let ask = |_: NodeId, keys: Vec<bytes::Bytes>, _: u64| {
        sent.lock().expect("lock").push(keys.len());
        let answer = FetchManyAnswer {
            missed: vec![0],
            answered: 1,
            ..FetchManyAnswer::default()
        };
        Box::pin(async move {
            OwnerReply {
                sent: 1,
                body: ReplyBody::Batch(answer),
            }
        }) as futures::future::BoxFuture<'_, _>
    };
    let got = cache
        .fetch_many_via([huge, small], &tracing::Span::none(), &ask)
        .await;
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "never a miss"
    );
    assert_eq!(*sent.lock().expect("lock"), vec![1], "only the small key");
    cluster.shutdown().await;
}

#[tokio::test]
async fn the_local_step_answers_warm_parts_and_sends_a_cold_miss_to_the_other_owners() {
    let (rig, view) = rig(&[0xb], 2).await;
    let mut owned = (0..10_000u32).filter(|&key| view.owns(part_of(key)));
    let [warm, cold, distrusted] = [0; 3].map(|_| owned.next().expect("a owns every part"));
    rig.residency.mark_cold(&[part_of(cold)]);
    rig.residency.mark_stale(&[part_of(distrusted)]);
    let (got, calls) = rig
        .run([warm, cold, distrusted], |owner, asked, _| {
            all(owner, asked, |_| Say::Value("b's"))
        })
        .await;
    assert_eq!(
        got.expect("answered"),
        values(&[(cold, "b's"), (distrusted, "b's")])
    );
    assert_eq!(
        asked_of(&calls, node(0xb)),
        vec![sorted(vec![cold, distrusted])]
    );
    rig.down().await;
}

/// A value whose decoding publishes the view `MOVE` holds, so a view moves
/// while the local step reads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct MovesView(u32);

/// A view to publish, and the sender to publish it through.
type PendingView = (watch::Sender<Arc<OwnershipView>>, Arc<OwnershipView>);

thread_local! {
    static MOVE: std::cell::RefCell<Option<PendingView>> = const { std::cell::RefCell::new(None) };
}

impl<'de> serde::Deserialize<'de> for MovesView {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = u32::deserialize(deserializer)?;
        if let Some((views, fresh)) = MOVE.take() {
            views.send(fresh).expect("receiver alive");
        }
        Ok(Self(value))
    }
}

#[tokio::test]
async fn a_view_that_moves_during_the_local_read_plans_the_chunk_again() {
    let cluster = Cluster::builder(NAME)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node builds");
    let me = cluster.node_id();
    let old = view_of(me, &[], 1);
    let fresh = view_of(me, &[0xb], 1);
    let key = (0..10_000u32)
        .find(|&key| !fresh.owns(part_of(key)))
        .expect("b takes a part");
    let (tracker, views) = crate::ownership::OwnershipTracker::seed(
        me,
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(NAME),
        NonZeroU8::MIN,
    );
    views.send(Arc::clone(&old)).expect("receiver alive");
    let shard = Shard::<u32, MovesView>::new(
        SmolStr::new(NAME),
        Mode::distributed(),
        me,
        u64::MAX,
        None,
        None,
    )
    .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()));
    shard.insert(key, MovesView(1)).await.expect("insert");
    let cache = Cache {
        shard: Arc::new(shard),
        cluster: cluster.clone(),
        cancel: CancellationToken::new(),
        tasks: TaskTracker::new(),
    };
    MOVE.set(Some((views, fresh)));
    let ask = |owner: NodeId, keys: Vec<bytes::Bytes>, _: u64| {
        assert_eq!((owner, keys.len()), (node(0xb), 1));
        let answer = FetchManyAnswer {
            missed: vec![0],
            answered: 1,
            ..FetchManyAnswer::default()
        };
        Box::pin(async move {
            OwnerReply {
                sent: 1,
                body: ReplyBody::Batch(answer),
            }
        }) as futures::future::BoxFuture<'_, _>
    };
    let got = cache
        .fetch_many_via([key], &tracing::Span::none(), &ask)
        .await
        .expect("b answers");
    assert!(
        got.is_empty(),
        "the copy read under the old view is dropped"
    );
    cluster.shutdown().await;
}

#[tokio::test]
async fn an_owner_this_node_does_not_know_is_not_asked() {
    let (rig, _) = rig(&[0xb], 1).await;
    let reply = rig
        .cache
        .ask_owner(
            node(0xb),
            SmolStr::new(NAME),
            vec![encode_key(&1u32).expect("u32 encodes")],
            0,
        )
        .await;
    assert_eq!(reply.sent, 0);
    assert!(matches!(reply.body, ReplyBody::Silent));
    rig.down().await;
}
