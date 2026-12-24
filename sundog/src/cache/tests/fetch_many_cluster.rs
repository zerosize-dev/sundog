//! Tests of the batch read against real clusters.

use super::observability::FetchSpans;
use super::*;

type Node = (Cluster, Cache<u32, String>);

/// The first `n` keys `cache`'s node does not own.
fn unowned(cluster: &Cluster, cache: &Cache<u32, String>, n: usize) -> Vec<u32> {
    let keys: Vec<u32> = (0..100_000u32)
        .filter(|key| !cache.owners_of(key).contains(&cluster.node_id()))
        .take(n)
        .collect();
    assert_eq!(keys.len(), n);
    keys
}

fn owned(cluster: &Cluster, cache: &Cache<u32, String>, n: usize) -> Vec<u32> {
    let keys: Vec<u32> = (0..100_000u32)
        .filter(|key| cache.owners_of(key).contains(&cluster.node_id()))
        .take(n)
        .collect();
    assert_eq!(keys.len(), n);
    keys
}

/// Waits until every owner of each of `keys` holds its part warm.
async fn warm(nodes: &[Node], keys: &[u32]) {
    for &key in keys {
        wait_for_warm_owners(nodes, key).await;
    }
}

/// Waits until every owner of each key of `expected` holds it as given.
async fn held(nodes: &[Node], expected: &[(u32, Option<&str>)]) {
    for &(key, value) in expected {
        let owners = nodes[0].1.owners_of(&key);
        wait_until(CONVERGE, "every owner holds the write", async || {
            for owner in &owners {
                if cache_of(nodes, *owner).get(&key).await.as_deref() != value {
                    return false;
                }
            }
            true
        })
        .await;
    }
}

fn values(pairs: &[(u32, &str)]) -> HashMap<u32, String> {
    pairs
        .iter()
        .map(|&(key, value)| (key, value.to_string()))
        .collect()
}

async fn three(name: &'static str) -> Vec<Node> {
    let ((a, cache_a), (b, cache_b), (c, cache_c), _) =
        three_node_distributed_on(name, name, patient_config(), patient_config()).await;
    vec![(a, cache_a), (b, cache_b), (c, cache_c)]
}

/// The batch read of remote and local keys: values from both, a key never
/// written and a deleted one left out, and nothing stored here.
#[tokio::test]
async fn fetch_many_reads_local_and_remote_keys_and_promotes_nothing() {
    let nodes = three("cache-it-fetch-many-remote").await;
    let (a, cache_a) = &nodes[0];
    let remote = unowned(a, cache_a, 4);
    let local = owned(a, cache_a, 2);
    let all: Vec<u32> = remote.iter().chain(&local).copied().collect();
    warm(&nodes, &all).await;
    for &key in &[remote[0], remote[1], remote[3], local[0]] {
        cache_a
            .insert(key, format!("v{key}"))
            .await
            .expect("insert");
    }
    held(
        &nodes,
        &[
            (remote[0], Some(&format!("v{}", remote[0]))),
            (remote[1], Some(&format!("v{}", remote[1]))),
            (remote[3], Some(&format!("v{}", remote[3]))),
            (local[0], Some(&format!("v{}", local[0]))),
        ],
    )
    .await;
    cache_a.remove(&remote[3]).await.expect("remove");
    held(&nodes, &[(remote[3], None)]).await;

    let keys = all.iter().copied().chain(all.iter().copied());
    let got = cache_a.fetch_many(keys).await.expect("every key answered");
    let expected: HashMap<u32, String> = [remote[0], remote[1], local[0]]
        .into_iter()
        .map(|key| (key, format!("v{key}")))
        .collect();
    assert_eq!(got, expected);
    for key in remote {
        assert_eq!(cache_a.get(&key).await, None, "nothing is promoted");
    }
    assert_eq!(cache_a.fetch_many([]).await.expect("empty"), HashMap::new());
    shut_down_all(nodes).await;
}

/// The future is `Send`, the span carries the cache, the distinct key count
/// and the requests, and a batch over two owners' keys costs one each.
#[tokio::test]
async fn a_fetch_many_span_names_its_keys_and_requests_and_the_future_is_send() {
    use tracing_subscriber::layer::SubscriberExt as _;
    let spans = FetchSpans::default();
    let _guard = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(spans.clone()),
    );
    let name = "cache-it-fetch-many-span";
    let nodes = three(name).await;
    let (a, cache_a) = &nodes[0];
    let remote = unowned(a, cache_a, 6);
    warm(&nodes, &remote).await;
    let owners: HashSet<NodeId> = remote.iter().map(|key| cache_a.owners_of(key)[0]).collect();
    let fields = |keys: usize, requests: usize| {
        vec![
            ("cache", name.to_owned()),
            ("keys", keys.to_string()),
            ("requests", requests.to_string()),
        ]
    };
    let got = cache_a
        .fetch_many(remote.iter().chain(&remote).copied())
        .await
        .expect("answered");
    assert!(got.is_empty());
    assert_eq!(
        spans.last_named("sundog.fetch_many"),
        Some(fields(6, owners.len()))
    );

    let spawned = tokio::spawn({
        let cache_a = Cache {
            shard: Arc::clone(&cache_a.shard),
            cluster: a.clone(),
            cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
        };
        let keys = remote.clone();
        async move { cache_a.fetch_many(keys).await }
    });
    assert!(spawned.await.expect("joins").expect("answered").is_empty());
    shut_down_all(nodes).await;
}

/// An owner this node records as protocol 9 is asked one key at a time, and
/// the values still come back.
#[tokio::test]
async fn fetch_many_asks_an_owner_on_the_previous_protocol_one_key_at_a_time() {
    use tracing_subscriber::layer::SubscriberExt as _;
    let spans = FetchSpans::default();
    let _guard = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(spans.clone()),
    );
    let nodes = three("cache-it-fetch-many-old").await;
    let (a, cache_a) = &nodes[0];
    let remote = unowned(a, cache_a, 6);
    warm(&nodes, &remote).await;
    for &key in &remote[..4] {
        cache_a
            .insert(key, "old".to_string())
            .await
            .expect("insert");
    }
    let written: Vec<(u32, Option<&str>)> =
        remote[..4].iter().map(|&key| (key, Some("old"))).collect();
    held(&nodes, &written).await;
    let peers = nodes[1..]
        .iter()
        .map(|(cluster, _)| {
            let mut peer = cluster.local_peer();
            peer.protocol = 9;
            peer
        })
        .collect();
    feed_mesh_by_hand(a, peers).await;
    for (cluster, _) in &nodes[1..] {
        assert_eq!(a.mesh().peer_protocol(cluster.node_id()), 9);
    }

    let got = cache_a
        .fetch_many(remote.clone())
        .await
        .expect("single fetches answer");
    let expected: Vec<(u32, &str)> = remote[..4].iter().map(|&key| (key, "old")).collect();
    assert_eq!(got, values(&expected));
    let fields = spans
        .last_named("sundog.fetch_many")
        .expect("a span closed");
    assert!(
        fields.contains(&("requests", "6".to_owned())),
        "one request per key: {fields:?}"
    );
    shut_down_all(nodes).await;
}

#[tokio::test]
async fn fetch_many_is_unavailable_when_every_owner_of_a_key_is_down() {
    let a_config = patient_config().with(|c| c.phi_threshold = 1_000.0);
    let ((a, cache_a), (b, cache_b), (c, _cache_c), unowned_key) = three_node_distributed_on(
        "cache-it-fetch-many-unavailable",
        "prices",
        a_config,
        steady_config(),
    )
    .await;
    let local = owned(&a, &cache_a, 1)[0];
    cache_b
        .insert(unowned_key, "value".to_string())
        .await
        .expect("insert");
    wait_until(CONVERGE, "the value reaches a real owner", async || {
        matches!(
            cache_a.fetch_many([unowned_key]).await,
            Ok(got) if got.get(&unowned_key).is_some_and(|value| value == "value")
        )
    })
    .await;

    b.crash().await;
    c.crash().await;

    let got = cache_a.fetch_many([local, unowned_key]).await;
    assert!(
        matches!(&got, Err(CacheError::FetchUnavailable { cache }) if cache == "prices"),
        "got {got:?}"
    );
    a.shutdown().await;
}

/// Two nodes owning every part, with repair off: each part's warm owners
/// hold the key, and the steps below mark parts cold or stale by hand.
async fn two(name: &'static str) -> (Node, Node) {
    let mut config = patient_config();
    config.ae_interval = Duration::from_secs(3600);
    config.tombstone_ttl = config.bucket_release_window();
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(config.clone())
        .build()
        .await
        .expect("node a builds");
    let cache_a = a
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("a opens alone");
    let b = Cluster::builder(name)
        .seeds([a.local_gossip_addr()])
        .config(config)
        .build()
        .await
        .expect("node b builds");
    wait_for_peer_count(&b, 1).await;
    let cache_b = b
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("b opens");
    wait_for_peer_count(&a, 1).await;
    wait_until(CONVERGE, "both warm and both views full", async || {
        a.is_warm(&SmolStr::new(name))
            && b.is_warm(&SmolStr::new(name))
            && cache_a.owners_of(&7).len() == 2
            && cache_b.owners_of(&7).len() == 2
    })
    .await;
    ((a, cache_a), (b, cache_b))
}

#[tokio::test]
async fn fetch_many_reads_a_cold_parts_keys_from_the_other_owner_and_is_unavailable_when_all_are_cold()
 {
    let ((a, cache_a), (b, cache_b)) = two("cache-it-fetch-many-cold").await;
    cache_b
        .insert(7, "seven".to_string())
        .await
        .expect("insert");
    wait_until(CONVERGE, "the write reaches a", async || {
        cache_a.get(&7).await.is_some()
    })
    .await;
    let part = part_of(7);
    let residency_a = cache_a.shard.residency().expect("distributed");
    let residency_b = cache_b.shard.residency().expect("distributed");

    cache_a.invalidate_local(&7).await;
    residency_a.mark_cold(&[part]);
    assert_eq!(
        cache_a.fetch_many([7]).await.expect("b answers"),
        values(&[(7, "seven")])
    );
    assert_eq!(cache_a.get(&7).await, None, "never promoted");

    cache_b.invalidate_local(&7).await;
    residency_b.mark_cold(&[part]);
    assert!(matches!(
        cache_a.fetch_many([7]).await,
        Err(CacheError::FetchUnavailable { .. })
    ));

    residency_a.clear_cold(&[part]);
    assert_eq!(
        cache_a.fetch_many([7]).await.expect("local"),
        HashMap::new()
    );

    a.shutdown().await;
    b.shutdown().await;
}

/// A copy in a part that is stale, or unverified, predates a delete: only
/// the other owner's tombstone answers.
#[tokio::test]
async fn fetch_many_never_serves_a_distrusted_copy() {
    let ((a, cache_a), (b, cache_b)) = two("cache-it-fetch-many-distrusted").await;
    let residency = cache_a.shard.residency().expect("distributed");
    let ops: Arc<dyn ShardOps> = Arc::clone(&cache_a.shard) as _;
    // The unverified mark exists only on a build with the spill tier.
    let cases: &[(u32, bool)] = if cfg!(feature = "spill") {
        &[(1, true), (2, false)]
    } else {
        &[(2, false)]
    };
    for &(key, unverified) in cases {
        cache_b.insert(key, "v1".to_string()).await.expect("insert");
        cache_b.remove(&key).await.expect("delete");
        wait_until(CONVERGE, "the delete reaches a", async || {
            cache_a.get(&key).await.is_none()
        })
        .await;
        cache_a.invalidate_local(&key).await;
        ops.apply_remote_batch(vec![test_record(key, "stale", a.node_id())])
            .await;
        #[cfg(feature = "spill")]
        if unverified {
            residency.mark_unverified(&[part_of(key)]);
        }
        if !unverified {
            residency.mark_stale(&[part_of(key)]);
        }
        assert_eq!(cache_a.get(&key).await.as_deref(), Some("stale"));
        assert_eq!(
            cache_a.fetch_many([key]).await.expect("b answers"),
            HashMap::new(),
            "unverified: {unverified}"
        );
    }
    a.shutdown().await;
    b.shutdown().await;
}

/// A stale owner that never agrees is retried for a whole `fetch_timeout`.
#[tokio::test]
async fn fetch_many_retries_a_stale_owner_for_one_fetch_timeout_before_giving_up() {
    let name = "cache-it-fetch-many-stale";
    let mut config = loopback_config();
    config.fetch_timeout = Duration::from_millis(300);
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(config)
        .build()
        .await
        .expect("node a builds");
    let b = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node b builds");
    let _cache_b = b
        .cache::<u32, String>(name)
        .mode(Mode::distributed())
        .open()
        .await
        .expect("b opens alone");
    let peer_b = b.local_peer();
    feed_mesh_by_hand(&a, vec![peer_b.clone()]).await;
    let view = Arc::new(crate::ownership::OwnershipView::compute(
        a.node_id(),
        vec![a.node_id(), peer_b.node],
        NonZeroU8::MIN,
    ));
    let (cache_a, _residency) = cache_under_view(&a, name, &view);
    let keys: Vec<u32> = (0..10_000u32)
        .filter(|&key| !view.owns(part_of(key)))
        .take(3)
        .collect();
    let started = tokio::time::Instant::now();
    let got = cache_a.fetch_many(keys).await;
    let elapsed = started.elapsed();
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "{got:?}"
    );
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    a.shutdown().await;
    b.shutdown().await;
}

/// A batch read whose only other owner accepts connections and never
/// answers, speaking `protocol`, ends at `fetch_timeout`.
async fn a_silent_owner_bounds_the_batch(name: &'static str, protocol: u16) {
    use crate::net::test_support::peer_at;
    let fetch_timeout = Duration::from_millis(300);
    let mut config = loopback_config();
    config.fetch_timeout = fetch_timeout;
    let a = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(config)
        .build()
        .await
        .expect("node builds");
    let silent = NodeId::from(u64::MAX);
    let mut peer = peer_at(silent, silent_peer_addr().await);
    peer.protocol = protocol;
    feed_mesh_by_hand(&a, vec![peer]).await;
    assert_eq!(a.mesh().peer_protocol(silent), protocol);
    let view = Arc::new(crate::ownership::OwnershipView::compute(
        a.node_id(),
        vec![a.node_id(), silent],
        NonZeroU8::MIN,
    ));
    let (cache_a, _residency) = cache_under_view(&a, name, &view);
    let key = (0..10_000u32)
        .find(|&key| !view.owns(part_of(key)))
        .expect("the silent peer owns some part");

    let started = tokio::time::Instant::now();
    let got = cache_a.fetch_many([key]).await;
    let elapsed = started.elapsed();
    assert!(
        matches!(got, Err(CacheError::FetchUnavailable { .. })),
        "{got:?}"
    );
    assert!(elapsed >= fetch_timeout, "{elapsed:?}");
    // The mesh's own request timeout is 10s.
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    a.shutdown().await;
}

#[tokio::test]
async fn a_batch_request_to_a_silent_owner_ends_at_the_fetch_timeout() {
    a_silent_owner_bounds_the_batch(
        "cache-it-fetch-many-silent",
        crate::wire::PROTOCOL_FETCH_MANY,
    )
    .await;
}

#[tokio::test]
async fn a_single_key_request_to_a_silent_older_owner_ends_at_the_fetch_timeout() {
    a_silent_owner_bounds_the_batch("cache-it-fetch-many-silent-old", 9).await;
}

/// A key type whose encoding fails for `0`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Deserialize)]
struct Refuses(u32);

impl serde::Serialize for Refuses {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0 == 0 {
            return Err(serde::ser::Error::custom("zero does not encode"));
        }
        serializer.serialize_u32(self.0)
    }
}

#[tokio::test]
async fn a_key_that_fails_to_encode_is_an_error_only_on_a_distributed_cache() {
    use metrics_util::debugging::DebuggingRecorder;
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let cluster = Cluster::builder("cache-it-fetch-many-encode")
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("node builds");
    let distributed = cluster
        .cache::<Refuses, String>("distributed")
        .mode(Mode::distributed())
        .open()
        .await
        .expect("opens");
    let local = cluster
        .cache::<Refuses, String>("local")
        .mode(Mode::Local)
        .open()
        .await
        .expect("opens");
    for cache in [&distributed, &local] {
        cache
            .insert(Refuses(1), "one".to_string())
            .await
            .expect("insert");
    }
    let fetch_series = |snapshotter: &metrics_util::debugging::Snapshotter| {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name().starts_with("sundog_fetch"))
            .map(|(key, _, _, value)| {
                let labels: Vec<_> = key.key().labels().map(|l| l.value().to_owned()).collect();
                (labels, value)
            })
            .collect::<Vec<_>>()
    };
    assert!(matches!(
        distributed.fetch_many([Refuses(1), Refuses(0)]).await,
        Err(CacheError::Codec(_))
    ));
    assert!(fetch_series(&snapshotter).is_empty(), "before any metric");

    let got = local
        .fetch_many([Refuses(1), Refuses(0), Refuses(1)])
        .await
        .expect("a miss, not an error");
    assert_eq!(got, HashMap::from([(Refuses(1), "one".to_string())]));
    assert_eq!(
        fetch_series(&snapshotter),
        vec![(
            vec!["local".to_owned(), "local".to_owned()],
            metrics_util::debugging::DebugValue::Counter(2)
        )],
        "once per distinct key, and no duration"
    );
    cluster.shutdown().await;
}
