//! Scripted forwards whose exact `sundog_forward_*` values the exporter test
//! pins. Each scenario opens nodes of its own under a cache name of its own,
//! reads its series itself and shuts its nodes down before it returns.

use crate::common;
use crate::pins::ConcatResolver;
use crate::support::{node_config, reserve_tcp_addr, scrape_metrics, scraped_metric_value};
use serde::Serialize;
use serde::de::DeserializeOwned;
use smol_str::SmolStr;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU8;
use std::sync::Arc;
use std::time::Duration;
use sundog::{Cache, Cluster, ClusterConfig, ConflictResolver, Mode, NodeId};

/// Bytes the forward ledger charges a record beyond its key and value.
const RECORD_OVERHEAD: usize = 128;

/// The most key, value and overhead bytes one shard's ledger retains.
const LEDGER_MAX_BYTES: usize = 32 * 1024 * 1024;

/// How long a scenario waits for a series to reach its value.
const BOUND: Duration = Duration::from_secs(30);

/// The mode every scenario's cache opens in.
fn distributed() -> Mode {
    Mode::Distributed {
        owners: NonZeroU8::new(2).expect("nonzero"),
    }
}

/// A node config with a tombstone retention that keeps a resent record fresh.
fn forward_config() -> ClusterConfig {
    node_config(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .with(|c| c.tombstone_ttl = Duration::from_secs(600))
}

/// Scrapes until `metric{labels}` reads a value `done` accepts, and returns it
/// with the body it was read from. Panics after [`BOUND`].
async fn await_value(
    metrics_addr: SocketAddr,
    metric: &str,
    labels: &[(&str, &str)],
    done: impl Fn(f64) -> bool,
) -> (f64, String) {
    let deadline = tokio::time::Instant::now() + BOUND;
    loop {
        let body = scrape_metrics(metrics_addr).await.unwrap_or_default();
        let value = scraped_metric_value(&body, metric, labels);
        if let Some(value) = value.filter(|&value| done(value)) {
            return (value, body);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{metric}{labels:?} never reached its value, last {value:?}; body:\n{body}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A count or byte total as a scraped value reads.
fn as_value(count: usize) -> f64 {
    f64::from(u32::try_from(count).expect("a pinned value fits in u32"))
}

/// The bytes the ledger charges for a record of `key` and `value`.
fn charged(key: u32, value: &impl Serialize) -> usize {
    postcard::to_stdvec(&key).expect("key encodes").len()
        + postcard::to_stdvec(value).expect("value encodes").len()
        + RECORD_OVERHEAD
}

/// A writer and two nodes that own, between them, the keys the writer does not.
pub(crate) struct ForwardRig<V>
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    writer: Cluster,
    pub(crate) writer_cache: Cache<u32, V>,
    owners: Vec<Cluster>,
    owner_caches: Vec<Cache<u32, V>>,
}

impl<V> ForwardRig<V>
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Opens `name` on three nodes of `config`. `writer_config` is what the
    /// writer alone changes.
    pub(crate) async fn open(
        name: &'static str,
        config: ClusterConfig,
        writer_config: impl FnOnce(&mut ClusterConfig),
        resolver: Option<Arc<dyn ConflictResolver>>,
    ) -> Self {
        let cluster_name = format!("it-{name}");
        let writer = Cluster::builder(&cluster_name)
            .seeds(std::iter::empty())
            .config(config.clone().with(writer_config))
            .build()
            .await
            .expect("the writer builds");
        let mut owners = Vec::new();
        for _ in 0..2 {
            owners.push(
                Cluster::builder(&cluster_name)
                    .seeds([writer.local_gossip_addr()])
                    .config(config.clone())
                    .build()
                    .await
                    .expect("an owner builds"),
            );
        }
        for node in std::iter::once(&writer).chain(&owners) {
            common::wait_for_peer_count(node, 2, BOUND).await;
        }
        let open = async |node: &Cluster| {
            let mut builder = node.cache::<u32, V>(name).mode(distributed());
            if let Some(resolver) = &resolver {
                builder = builder.resolver(Arc::clone(resolver));
            }
            builder.open().await.expect("the cache opens")
        };
        let writer_cache = open(&writer).await;
        let mut owner_caches = Vec::new();
        for owner in &owners {
            owner_caches.push(open(owner).await);
        }
        Self {
            writer,
            writer_cache,
            owners,
            owner_caches,
        }
    }

    /// The first `count` keys the two owners hold and the writer does not,
    /// once all three nodes name the same owners for a sample of keys, so no
    /// owner passes a forward on.
    pub(crate) async fn keys_the_writer_does_not_own(&self, count: usize) -> Vec<u32> {
        let sorted = |mut ids: Vec<NodeId>| {
            ids.sort_unstable();
            ids
        };
        let owner_ids = sorted(self.owners.iter().map(Cluster::node_id).collect());
        common::eventually(BOUND, || async {
            (0..256u32).all(|key| {
                let seen = sorted(self.writer_cache.owners_of(&key));
                self.owner_caches
                    .iter()
                    .all(|cache| sorted(cache.owners_of(&key)) == seen)
            })
        })
        .await;
        let keys: Vec<u32> = (0..100_000u32)
            .filter(|key| sorted(self.writer_cache.owners_of(key)) == owner_ids)
            .take(count)
            .collect();
        assert_eq!(keys.len(), count, "enough keys the writer does not own");
        keys
    }

    /// Crashes both owners, which the writer's view keeps naming when its
    /// failure detector never drops them.
    pub(crate) async fn crash_owners(&mut self) {
        self.owner_caches.clear();
        for owner in self.owners.drain(..) {
            owner.crash().await;
        }
    }

    /// Shuts every node left down.
    pub(crate) async fn shut_down(self) {
        drop(self.owner_caches);
        for node in std::iter::once(self.writer).chain(self.owners) {
            tokio::time::timeout(Duration::from_secs(60), node.shutdown())
                .await
                .expect("a node shuts down");
        }
    }
}

/// A writer's config for a scenario whose owners crash: its failure detector
/// never drops them, and a batch to them, like the reconciliation its shutdown
/// runs with them, is given up on quickly.
pub(crate) fn outlives_its_owners(config: &mut ClusterConfig) {
    config.phi_threshold = 1_000.0;
    config.fan_out_stall_timeout = Duration::from_millis(300);
    config.state_transfer_budget = Duration::from_secs(1);
}

/// Opens `name` with both owners crashed once the writer's view names them,
/// and returns the rig with `count` keys for it to forward.
pub(crate) async fn rig_with_crashed_owners(
    name: &'static str,
    count: usize,
) -> (ForwardRig<String>, Vec<u32>) {
    let mut rig = ForwardRig::open(name, forward_config(), outlives_its_owners, None).await;
    let keys = rig.keys_the_writer_does_not_own(count).await;
    rig.crash_owners().await;
    (rig, keys)
}

/// Live owners answer three forwarded inserts: `acked_total` reads three and
/// the ledger holds nothing.
pub(crate) async fn forward_ack_pin(metrics_addr: SocketAddr) {
    const NAME: &str = "forward-ack-pin";
    let rig = ForwardRig::<String>::open(NAME, forward_config(), |_| {}, None).await;
    for key in rig.keys_the_writer_does_not_own(3).await {
        rig.writer_cache
            .insert(key, "forwarded".to_string())
            .await
            .expect("the write is taken");
    }
    let labels = [("cache", NAME)];
    await_value(metrics_addr, "sundog_forward_acked_total", &labels, |v| {
        v >= 3.0
    })
    .await;
    let (_, body) = await_value(metrics_addr, "sundog_forward_retained", &labels, |v| {
        v == 0.0
    })
    .await;
    assert_eq!(
        scraped_metric_value(&body, "sundog_forward_acked_total", &labels),
        Some(3.0),
        "body:\n{body}"
    );
    assert_eq!(
        scraped_metric_value(&body, "sundog_forward_retained_bytes", &labels),
        Some(0.0),
        "body:\n{body}"
    );
    rig.shut_down().await;
}

/// Both owners of three forwarded records crash: the gauges count the records
/// and their bytes, the first resend counts all three, and the close counts
/// them unconfirmed.
pub(crate) async fn forward_crash_pin(metrics_addr: SocketAddr) {
    const NAME: &str = "forward-crash-pin";
    let (rig, keys) = rig_with_crashed_owners(NAME, 3).await;
    let value = "unanswered".to_string();
    rig.writer_cache
        .insert_many(keys.iter().map(|&key| (key, value.clone())))
        .await
        .expect("the batch is taken");
    let labels = [("cache", NAME)];
    let (_, body) = await_value(metrics_addr, "sundog_forward_retained", &labels, |v| {
        v >= 3.0
    })
    .await;
    assert_eq!(
        scraped_metric_value(&body, "sundog_forward_retained", &labels),
        Some(3.0),
        "body:\n{body}"
    );
    let bytes: usize = keys.iter().map(|&key| charged(key, &value)).sum();
    assert_eq!(
        scraped_metric_value(&body, "sundog_forward_retained_bytes", &labels),
        Some(as_value(bytes)),
        "body:\n{body}"
    );

    // The pass after this one is four seconds further on.
    let (resends, _) = await_value(metrics_addr, "sundog_forward_resends_total", &labels, |v| {
        v >= 3.0
    })
    .await;
    assert!(
        (resends - 3.0).abs() < f64::EPSILON,
        "one pass sends each record once, got {resends}"
    );

    rig.writer_cache.clone().close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert_eq!(
        scraped_metric_value(
            &body,
            "sundog_forward_unconfirmed_total",
            &[("cache", NAME), ("reason", "closed")]
        ),
        Some(3.0),
        "body:\n{body}"
    );
    for metric in ["sundog_forward_retained", "sundog_forward_retained_bytes"] {
        assert_eq!(
            scraped_metric_value(&body, metric, &labels),
            Some(0.0),
            "{metric} reads 0 once the cache is closed; body:\n{body}"
        );
    }
    rig.shut_down().await;
}

/// A merge that passes the frame cap on both owners is refused by both: it
/// leaves as unconfirmed, and the contribution before it as acknowledged.
pub(crate) async fn forward_refused_pin(metrics_addr: SocketAddr) {
    const NAME: &str = "forward-refused-pin";
    let config = forward_config().with(|c| c.max_frame = 64 * 1024);
    let rig =
        ForwardRig::<Vec<u8>>::open(NAME, config, |_| {}, Some(Arc::new(ConcatResolver))).await;
    let key = rig.keys_the_writer_does_not_own(1).await[0];
    let labels = [("cache", NAME)];
    rig.writer_cache
        .merge(key, vec![1; 40 * 1024])
        .await
        .expect("the first contribution fits");
    await_value(metrics_addr, "sundog_forward_acked_total", &labels, |v| {
        v >= 1.0
    })
    .await;
    rig.writer_cache
        .merge(key, vec![2; 40 * 1024])
        .await
        .expect("the writer's own frame fits");
    let refused = [("cache", NAME), ("reason", "refused")];
    await_value(
        metrics_addr,
        "sundog_forward_unconfirmed_total",
        &refused,
        |v| v >= 1.0,
    )
    .await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    for (metric, labels, want) in [
        ("sundog_forward_unconfirmed_total", &refused[..], 1.0),
        ("sundog_forward_acked_total", &labels[..], 1.0),
        ("sundog_forward_retained", &labels[..], 0.0),
    ] {
        assert_eq!(
            scraped_metric_value(&body, metric, labels),
            Some(want),
            "{metric}; body:\n{body}"
        );
    }
    rig.shut_down().await;
}

/// Forty values of 1 MiB for crashed owners: the ledger takes as many as its
/// byte cap holds, and the rest count as unretained.
pub(crate) async fn forward_full_pin(metrics_addr: SocketAddr) {
    const NAME: &str = "forward-full-pin";
    const WRITES: usize = 40;
    let (rig, keys) = rig_with_crashed_owners(NAME, WRITES).await;
    let value = "v".repeat(1 << 20);
    let mut retained = 0;
    let mut bytes = 0;
    for &key in &keys {
        rig.writer_cache
            .insert(key, value.clone())
            .await
            .expect("a write is taken whether or not the ledger holds it");
        let size = charged(key, &value);
        if bytes + size <= LEDGER_MAX_BYTES {
            retained += 1;
            bytes += size;
        }
    }
    assert!(retained < WRITES, "the cap refuses some of the writes");
    let labels = [("cache", NAME)];
    // Every write the ledger does not hold counts, so the count reaches its
    // value once the fan-out has taken them all.
    let unretained = as_value(WRITES - retained);
    let (_, body) = await_value(
        metrics_addr,
        "sundog_forward_unretained_total",
        &labels,
        |v| v >= unretained,
    )
    .await;
    for (metric, want) in [
        ("sundog_forward_unretained_total", WRITES - retained),
        ("sundog_forward_retained", retained),
        ("sundog_forward_retained_bytes", bytes),
    ] {
        assert_eq!(
            scraped_metric_value(&body, metric, &labels),
            Some(as_value(want)),
            "{metric}; body:\n{body}"
        );
    }
    rig.shut_down().await;
}

/// A record no owner answers leaves at its deadline, two seconds with a
/// one-second tombstone retention, and counts as expired.
pub(crate) async fn forward_expired_pin(metrics_addr: SocketAddr) {
    const NAME: &str = "forward-expired-pin";
    let config = node_config(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).with(|c| {
        c.ae_interval = Duration::from_millis(300);
        c.tombstone_ttl = Duration::from_secs(1);
        c.tombstone_max_ttl = Duration::from_secs(1);
        c.distributed_disown_grace_rounds = 0;
    });
    let mut rig = ForwardRig::<String>::open(NAME, config, outlives_its_owners, None).await;
    let key = rig.keys_the_writer_does_not_own(1).await[0];
    rig.crash_owners().await;
    rig.writer_cache
        .insert(key, "expiring".to_string())
        .await
        .expect("the write is taken");
    let expired = [("cache", NAME), ("reason", "expired")];
    let (count, body) = await_value(
        metrics_addr,
        "sundog_forward_unconfirmed_total",
        &expired,
        |v| v >= 1.0,
    )
    .await;
    assert!((count - 1.0).abs() < f64::EPSILON, "body:\n{body}");
    assert_eq!(
        scraped_metric_value(&body, "sundog_forward_retained", &[("cache", NAME)]),
        Some(0.0),
        "body:\n{body}"
    );
    rig.shut_down().await;
}

/// A resend stamped an hour back reaches an owner from a raw data-plane peer:
/// it is dropped as stale, counted once and not stored.
pub(crate) async fn forward_stale_pin(metrics_addr: SocketAddr) {
    use sundog::wire::{self, Msg, WireRecord};
    use tokio::io::AsyncWriteExt;

    const NAME: &str = "forward-stale-pin";
    let data_addr = reserve_tcp_addr().await;
    let node = Cluster::builder("it-forward-stale")
        .seeds(std::iter::empty())
        .config(
            node_config(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .with(|c| c.data_bind_addr = data_addr),
        )
        .build()
        .await
        .expect("node builds");
    let cache = node
        .cache::<u32, String>(NAME)
        .mode(distributed())
        .open()
        .await
        .expect("cache opens");

    let writer = NodeId::from(0x5eed_0002);
    let hour_ago = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is past the epoch")
        .saturating_sub(Duration::from_secs(3600));
    let record = WireRecord {
        key: bytes::Bytes::from(postcard::to_stdvec(&1u32).expect("key encodes")),
        value: Some(bytes::Bytes::from(
            postcard::to_stdvec(&"old".to_string()).expect("value encodes"),
        )),
        ver: sundog::Hlc {
            wall_ms: u64::try_from(hour_ago.as_millis()).expect("milliseconds fit in u64"),
            logical: 0,
            node: writer,
        },
        expires_at_ms: None,
    };
    let mut stream = tokio::net::TcpStream::connect(data_addr)
        .await
        .expect("the node's data port accepts");
    for msg in [
        Msg::Hello {
            node: writer,
            incarnation: 1,
            protocol: wire::PROTOCOL_VERSION,
            cluster: wire::UNNAMED_CLUSTER,
        },
        Msg::ForwardResend {
            cache: SmolStr::new(NAME),
            view_hash: 0,
            hops: 0,
            recs: vec![record],
        },
    ] {
        let frame = wire::encode(&msg).expect("encodes");
        let len = u32::try_from(frame.len()).expect("a frame fits u32");
        stream
            .write_all(&len.to_be_bytes())
            .await
            .expect("length sent");
        stream.write_all(&frame).await.expect("frame sent");
    }

    let labels = [("cache", NAME)];
    let (count, body) = await_value(
        metrics_addr,
        "sundog_forward_stale_dropped_total",
        &labels,
        |v| v >= 1.0,
    )
    .await;
    assert!((count - 1.0).abs() < f64::EPSILON, "body:\n{body}");
    assert_eq!(cache.get(&1).await, None, "a stale resend is not stored");
    node.shutdown().await;
}
