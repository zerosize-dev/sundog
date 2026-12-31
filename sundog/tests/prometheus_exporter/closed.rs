//! The gauges of a closed cache and of a shut-down cluster read 0.

use crate::forward_ack::rig_with_crashed_owners;
use crate::pins::{ConcatResolver, SKEW_HOLD_PIN_CAPACITY};
use crate::support::{scrape_metrics, scraped_metric_value, scraped_unlabelled_value};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use sundog::{Cache, Cluster, Mode};

/// Scrapes until `metric{cache}` reads `want`, panicking after `bound`.
async fn await_cache_gauge(
    metrics_addr: SocketAddr,
    metric: &str,
    cache: &str,
    want: f64,
    bound: Duration,
) {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let body = scrape_metrics(metrics_addr).await.unwrap_or_default();
        let value = scraped_metric_value(&body, metric, &[("cache", cache)]);
        if value == Some(want) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{metric}{{cache=\"{cache}\"}} never read {want}, last {value:?}; body:\n{body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Closes a capped `Local` cache and a `Distributed` one on `cluster`, and
/// pins that each per-cache gauge (`sundog_cache_entries`,
/// `sundog_tombstones`, `sundog_cache_bytes`, `sundog_owned_parts`,
/// `sundog_owned_buckets`) reads 0 afterwards, and that a cache reopened
/// under the same name reports its own entries again.
pub(crate) async fn closed_cache_gauge_pins(cluster: &Cluster, metrics_addr: SocketAddr) {
    // The entry gauges refresh every five seconds.
    let refresh = Duration::from_secs(15);
    let open_local = async || {
        cluster
            .cache::<u32, String>("closed-gauge-pin")
            .mode(Mode::Local)
            .max_resident_bytes(1 << 30)
            .open()
            .await
            .expect("cache opens")
    };
    let local = open_local().await;
    for key in 0..3 {
        local.insert(key, "value".into()).await.expect("insert");
    }
    await_cache_gauge(
        metrics_addr,
        "sundog_cache_entries",
        "closed-gauge-pin",
        3.0,
        refresh,
    )
    .await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert!(
        scraped_metric_value(
            &body,
            "sundog_cache_bytes",
            &[("cache", "closed-gauge-pin")]
        )
        .is_some_and(|bytes| bytes > 0.0),
        "an open capped cache counts its bytes; body:\n{body}"
    );

    let distributed = cluster
        .cache::<u32, String>("closed-gauge-owned")
        .mode(Mode::distributed())
        .open()
        .await
        .expect("distributed cache opens");
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert!(
        scraped_metric_value(
            &body,
            "sundog_owned_parts",
            &[("cache", "closed-gauge-owned")]
        )
        .is_some_and(|parts| parts > 0.0),
        "an open distributed cache owns parts; body:\n{body}"
    );

    local.close().await;
    distributed.close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    for (metric, cache) in [
        ("sundog_cache_entries", "closed-gauge-pin"),
        ("sundog_tombstones", "closed-gauge-pin"),
        ("sundog_cache_bytes", "closed-gauge-pin"),
        ("sundog_cache_entries", "closed-gauge-owned"),
        ("sundog_owned_parts", "closed-gauge-owned"),
        ("sundog_owned_buckets", "closed-gauge-owned"),
    ] {
        assert_eq!(
            scraped_metric_value(&body, metric, &[("cache", cache)]),
            Some(0.0),
            "{metric}{{cache=\"{cache}\"}} reads 0 once the cache is closed; body:\n{body}"
        );
    }

    closed_fan_out_gauge_pins(cluster, metrics_addr, &body).await;
    merge_window_metric_pins(cluster, metrics_addr).await;
    #[cfg(feature = "spill")]
    closed_spill_gauge_pins(cluster, metrics_addr).await;

    let reopened = open_local().await;
    reopened.insert(7, "value".into()).await.expect("insert");
    await_cache_gauge(
        metrics_addr,
        "sundog_cache_entries",
        "closed-gauge-pin",
        1.0,
        refresh,
    )
    .await;
    reopened.close().await;
}

/// Closes a cache whose ledger holds a forwarded record and pins both ledger
/// gauges at 0, and that `closed-gauge-pin`, a cache that never retained a
/// record, exports no forward series.
pub(crate) async fn closed_cache_reports_no_forward_ledger_gauges(metrics_addr: SocketAddr) {
    const NAME: &str = "closed-gauge-forward";
    let (rig, keys) = rig_with_crashed_owners(NAME, 1).await;
    rig.writer_cache
        .insert(keys[0], "unanswered".to_string())
        .await
        .expect("the write is taken");
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert_eq!(
        scraped_metric_value(&body, "sundog_forward_retained", &[("cache", NAME)]),
        Some(1.0),
        "the ledger holds the record; body:\n{body}"
    );
    rig.writer_cache.clone().close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    for metric in ["sundog_forward_retained", "sundog_forward_retained_bytes"] {
        assert_eq!(
            scraped_metric_value(&body, metric, &[("cache", NAME)]),
            Some(0.0),
            "{metric} reads 0 once the cache is closed; body:\n{body}"
        );
        assert_eq!(
            scraped_metric_value(&body, metric, &[("cache", "closed-gauge-pin")]),
            None,
            "a cache that retains nothing exports no {metric}; body:\n{body}"
        );
    }
    rig.shut_down().await;
}

/// After every node of this test has shut down, the cluster gauges read 0.
pub(crate) async fn shut_down_cluster_gauge_pins(metrics_addr: SocketAddr) {
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    for metric in ["sundog_open_caches", "sundog_live_peers"] {
        assert_eq!(
            scraped_unlabelled_value(&body, metric),
            Some(0.0),
            "{metric} reads 0 after shutdown; body:\n{body}"
        );
    }
}

/// Closes a `Replicated` cache that queued writes for its peer, and pins
/// `sundog_fan_out_backlog` at 0 for it. `local_body`, scraped after the
/// `Local` cache `closed-gauge-pin` closed, pins that a cache that never
/// queued a key for a peer has no series to zero.
///
/// The caches of this file's pins carry names no other node of the test
/// opens: a gauge is one series for every cache of that name in the process,
/// so a second live cache of the name would hold it off the zero.
async fn closed_fan_out_gauge_pins(cluster: &Cluster, metrics_addr: SocketAddr, local_body: &str) {
    assert_eq!(
        scraped_metric_value(
            local_body,
            "sundog_fan_out_backlog",
            &[("cache", "closed-gauge-pin")]
        ),
        None,
        "a Local cache queues nothing for a peer and exports no backlog series; body:\n{local_body}"
    );
    let replicated = cluster
        .cache::<u32, String>("closed-gauge-fan-out")
        .mode(Mode::Replicated)
        .open()
        .await
        .expect("replicated cache opens");
    for key in 0..8 {
        replicated
            .insert(key, "value".into())
            .await
            .expect("insert");
    }
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert!(
        scraped_metric_value(
            &body,
            "sundog_fan_out_backlog",
            &[("cache", "closed-gauge-fan-out")]
        )
        .is_some(),
        "a cache that queued writes for its peer publishes a backlog; body:\n{body}"
    );
    replicated.close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert_eq!(
        scraped_metric_value(
            &body,
            "sundog_fan_out_backlog",
            &[("cache", "closed-gauge-fan-out")]
        ),
        Some(0.0),
        "sundog_fan_out_backlog reads 0 once the cache is closed; body:\n{body}"
    );
}

/// Pins `sundog_merge_pending` and `sundog_merge_flushed_total` for a `Local`
/// cache with an hour-long window, so no fold flushes before the close, and
/// pins that the windowless `closed-gauge-pin` exports neither. Both handles
/// move in the calling task, so one scrape reads each step.
async fn merge_window_metric_pins(cluster: &Cluster, metrics_addr: SocketAddr) {
    let cache = cluster
        .cache::<u32, Vec<u8>>("merge-window-pin")
        .mode(Mode::Local)
        .resolver(Arc::new(ConcatResolver))
        .merge_coalesce_window(Duration::from_secs(3600))
        .open()
        .await
        .expect("coalescing cache opens");
    for key in [0, 1, 2, 0] {
        cache.merge(key, vec![1]).await.expect("merge");
    }
    cache.remove(&2).await.expect("remove");
    let read = |body: &str, metric: &str, cache: &str| {
        scraped_metric_value(body, metric, &[("cache", cache)])
    };

    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert_eq!(
        read(&body, "sundog_merge_pending", "merge-window-pin"),
        Some(2.0),
        "one fold for each key, and none for the removed one; body:\n{body}"
    );
    assert_eq!(
        read(&body, "sundog_merge_flushed_total", "merge-window-pin"),
        Some(0.0),
        "nothing has flushed; body:\n{body}"
    );

    cache.close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    assert_eq!(
        read(&body, "sundog_merge_pending", "merge-window-pin"),
        Some(0.0),
        "the close flushed every fold; body:\n{body}"
    );
    assert_eq!(
        read(&body, "sundog_merge_flushed_total", "merge-window-pin"),
        Some(2.0),
        "the removed fold was discarded, not flushed; body:\n{body}"
    );
    for metric in ["sundog_merge_pending", "sundog_merge_flushed_total"] {
        assert_eq!(
            read(&body, metric, "closed-gauge-pin"),
            None,
            "a cache with no window exports no {metric}; body:\n{body}"
        );
    }
}

/// Closes a spill cache that holds spilled entries and pins
/// `sundog_spill_entries` and `sundog_spill_bytes_used` at 0, and that a
/// cache reopened under the name counts its own entries from there.
#[cfg(feature = "spill")]
async fn closed_spill_gauge_pins(cluster: &Cluster, metrics_addr: SocketAddr) {
    let dir = crate::spill::fresh_spill_dir("closed-gauges");
    let name = "closed-gauge-spill";
    let open = async || {
        cluster
            .cache::<u32, String>(name)
            .mode(Mode::Local)
            .max_capacity(3)
            .spill(sundog::SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
            .open()
            .await
            .expect("spill cache opens")
    };
    let cache = open().await;
    for key in 0..20 {
        cache.insert(key, "value".into()).await.expect("insert");
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let body = scrape_metrics(metrics_addr).await.unwrap_or_default();
        let entries = scraped_metric_value(&body, "sundog_spill_entries", &[("cache", name)]);
        let bytes = scraped_metric_value(&body, "sundog_spill_bytes_used", &[("cache", name)]);
        if entries.is_some_and(|n| n > 0.0) && bytes.is_some_and(|n| n > 0.0) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "entries spill; last {entries:?} entries, {bytes:?} bytes"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cache.close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    for metric in ["sundog_spill_entries", "sundog_spill_bytes_used"] {
        assert_eq!(
            scraped_metric_value(&body, metric, &[("cache", name)]),
            Some(0.0),
            "{metric} reads 0 once the cache is closed; body:\n{body}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Closes the cache holding the skew hold's records and pins the hold's
/// gauges at 0. Its node owns every part alone, so the hand-off has no owner
/// to reach and each held record counts in
/// `sundog_fan_out_lost_writes_total`.
pub(crate) async fn closed_skew_hold_gauge_pins(
    cache: Cache<u32, String>,
    metrics_addr: SocketAddr,
) {
    cache.close().await;
    let body = scrape_metrics(metrics_addr).await.expect("scrape");
    for metric in ["sundog_clock_skew_held", "sundog_clock_skew_held_bytes"] {
        assert_eq!(
            scraped_metric_value(&body, metric, &[("cache", "skew-hold-pin")]),
            Some(0.0),
            "{metric} reads 0 once the cache is closed; body:\n{body}"
        );
    }
    assert_eq!(
        scraped_metric_value(
            &body,
            "sundog_fan_out_lost_writes_total",
            &[("cache", "skew-hold-pin")]
        ),
        Some(f64::from(SKEW_HOLD_PIN_CAPACITY)),
        "every held record a sole owner closes over counts; body:\n{body}"
    );
}
