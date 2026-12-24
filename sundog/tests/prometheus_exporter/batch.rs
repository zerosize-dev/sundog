//! Pins the series the batch reads move.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use sundog::{Cache, Cluster, Mode};

use crate::common;
use crate::support::{node_config, scrape_metrics, scraped_metric_value};

/// The value of `metric` for `labels`, 0 while the series does not exist.
async fn value(metrics_addr: SocketAddr, metric: &str, labels: &[(&str, &str)]) -> f64 {
    let body = scrape_metrics(metrics_addr)
        .await
        .expect("the endpoint answers");
    scraped_metric_value(&body, metric, labels).unwrap_or(0.0)
}

/// `get_many` counts one hit or miss per distinct key, and `fetch_many` on a
/// cache that is not distributed counts one local fetch per distinct key and
/// times none.
async fn local_batch_pin_metrics(cluster: &Cluster, metrics_addr: SocketAddr) {
    for name in ["batch-get", "batch-local"] {
        let cache = cluster
            .cache::<u32, String>(name)
            .mode(Mode::Local)
            .open()
            .await
            .expect("cache opens");
        cache
            .insert_many((1..=3u32).map(|k| (k, k.to_string())))
            .await
            .expect("insert");
        let keys = [1, 2, 3, 4, 5, 1, 4];
        if name == "batch-get" {
            assert_eq!(cache.get_many(keys).await.len(), 3);
        } else {
            assert_eq!(cache.fetch_many(keys).await.expect("local").len(), 3);
        }
    }
    let hits = |name| {
        let labels = [("cache", name)];
        async move { value(metrics_addr, "sundog_cache_hits_total", &labels).await }
    };
    assert_eq!(hits("batch-get").await, 3.0);
    assert_eq!(
        value(
            metrics_addr,
            "sundog_cache_misses_total",
            &[("cache", "batch-get")]
        )
        .await,
        2.0
    );
    let local = [("cache", "batch-local"), ("outcome", "local")];
    assert_eq!(value(metrics_addr, "sundog_fetch_total", &local).await, 5.0);
    let body = scrape_metrics(metrics_addr)
        .await
        .expect("the endpoint answers");
    assert_eq!(
        scraped_metric_value(&body, "sundog_fetch_duration_seconds_count", &local),
        None,
        "a fetch that asked no owner is not timed"
    );
}

const OUTCOMES: [&str; 4] = ["local", "remote", "miss", "error"];

/// `sundog_fetch_total` of `batch-fetch`, by [`OUTCOMES`].
async fn fetch_totals(metrics_addr: SocketAddr) -> [f64; 4] {
    let mut totals = [0.0; 4];
    for (total, outcome) in totals.iter_mut().zip(OUTCOMES) {
        let labels = [("cache", "batch-fetch"), ("outcome", outcome)];
        *total = value(metrics_addr, "sundog_fetch_total", &labels).await;
    }
    totals
}

/// The hit and miss counters of `batch-fetch`, in that order.
async fn hits_and_misses(metrics_addr: SocketAddr) -> [f64; 2] {
    let labels = [("cache", "batch-fetch")];
    [
        value(metrics_addr, "sundog_cache_hits_total", &labels).await,
        value(metrics_addr, "sundog_cache_misses_total", &labels).await,
    ]
}

/// How far each of `now` has moved from `was`.
fn moved<const N: usize>(now: [f64; N], was: [f64; N]) -> [f64; N] {
    std::array::from_fn(|i| now[i] - was[i])
}

/// The first `n` keys from `from` whose owners `node` is among, or is not.
fn keys_where(
    cache: &Cache<u32, String>,
    node: &Cluster,
    owns: bool,
    from: u32,
    n: usize,
) -> Vec<u32> {
    (from..from + 10_000)
        .filter(|key| cache.owners_of(key).contains(&node.node_id()) == owns)
        .take(n)
        .collect()
}

/// `fetch_many` counts each distinct key's own outcome: two keys this node
/// owns, three the other nodes hold, two no node ever held, and then, with
/// the other nodes crashed, four with no owner left.
async fn distributed_batch_pin_metrics(metrics_addr: SocketAddr) {
    // Three nodes of their own, two owners per part, so each node owns some
    // parts and not others. Their failure detectors never drop a node, so a
    // crashed owner stays in the view.
    let config = || {
        let mut config = node_config(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        config.phi_threshold = 1_000.0;
        config.fetch_timeout = Duration::from_secs(5);
        config
    };
    let a = Cluster::builder("it-prometheus-batch")
        .seeds(std::iter::empty())
        .config(config())
        .build()
        .await
        .expect("a builds");
    let seed = a.local_gossip_addr();
    let mut others = Vec::new();
    for _ in 0..2 {
        let node = Cluster::builder("it-prometheus-batch")
            .seeds([seed])
            .config(config())
            .build()
            .await
            .expect("node builds");
        others.push(node);
    }
    for node in std::iter::once(&a).chain(&others) {
        common::wait_for_peer_count(node, 2, Duration::from_secs(15)).await;
    }
    let mut caches = Vec::new();
    for node in std::iter::once(&a).chain(&others) {
        let cache = node
            .cache::<u32, String>("batch-fetch")
            .mode(Mode::distributed())
            .open()
            .await
            .expect("opens");
        caches.push(cache);
    }
    let (cache_a, cache_b) = (&caches[0], &caches[1]);
    common::eventually(Duration::from_secs(30), || async {
        (0..200u32).all(|key| {
            let owners = cache_a.owners_of(&key);
            caches.iter().all(|cache| cache.owners_of(&key) == owners)
        }) && !keys_where(cache_a, &a, false, 0, 1).is_empty()
    })
    .await;

    let local = keys_where(cache_a, &a, true, 0, 2);
    let remote = keys_where(cache_a, &a, false, 0, 3);
    let absent = keys_where(cache_a, &a, false, 20_000, 2);
    let lost = keys_where(cache_a, &a, false, 40_000, 4);
    for &key in &local {
        cache_a.insert(key, "a".into()).await.expect("insert");
    }
    for &key in &remote {
        cache_b.insert(key, "b".into()).await.expect("insert");
    }
    let asked: Vec<u32> = [&local, &remote, &absent]
        .into_iter()
        .flatten()
        .copied()
        .collect();
    common::eventually(Duration::from_secs(30), || async {
        cache_a
            .fetch_many(asked.iter().copied())
            .await
            .is_ok_and(|got| got.len() == 5)
    })
    .await;

    let before = fetch_totals(metrics_addr).await;
    let read_before = hits_and_misses(metrics_addr).await;
    let got = cache_a
        .fetch_many(asked.iter().chain(&asked).copied())
        .await
        .expect("every key answered");
    assert_eq!(got.len(), 5);
    let read = hits_and_misses(metrics_addr).await;
    let warm = fetch_totals(metrics_addr).await;
    assert_eq!(moved(warm, before), [2.0, 3.0, 2.0, 0.0], "{OUTCOMES:?}");
    // Only the keys this node reads from its copy are hits or misses.
    assert_eq!(moved(read, read_before), [2.0, 0.0]);

    for node in others {
        node.crash().await;
    }
    assert!(cache_a.fetch_many(lost.iter().copied()).await.is_err());
    let after = fetch_totals(metrics_addr).await;
    assert_eq!(moved(after, warm), [0.0, 0.0, 0.0, 4.0], "{OUTCOMES:?}");

    for outcome in ["remote", "miss", "error"] {
        let labels = [("cache", "batch-fetch"), ("outcome", outcome)];
        assert_eq!(
            value(metrics_addr, "sundog_fetch_duration_seconds_count", &labels).await,
            value(metrics_addr, "sundog_fetch_total", &labels).await,
            "every {outcome} key that was queued for an owner is timed"
        );
    }
    a.crash().await;
}

/// Every batch read pin.
pub(crate) async fn batch_read_pin_metrics(cluster: &Cluster, metrics_addr: SocketAddr) {
    local_batch_pin_metrics(cluster, metrics_addr).await;
    distributed_batch_pin_metrics(metrics_addr).await;
}
