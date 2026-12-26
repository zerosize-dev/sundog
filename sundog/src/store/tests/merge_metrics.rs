//! `sundog_merge_pending` and `sundog_merge_flushed_total` follow every way a fold opens and leaves its coalesce window.

use super::merging::SumResolver;
use super::pending_merge::{distributed_coalescing_shard, tombstone_record};
use super::*;
use crate::store::test_support::Gauges;

const WINDOW: Duration = Duration::from_secs(60);

/// `(pending, flushed)` of the `test` cache, `None` for an unregistered or,
/// for the gauge, never moved series.
fn read(metrics: &Gauges) -> (Option<f64>, Option<f64>) {
    (
        metrics.get("sundog_merge_pending", Some("test")),
        metrics.get("sundog_merge_flushed_total", Some("test")),
    )
}

fn counts(pending: u32, flushed: u32) -> (Option<f64>, Option<f64>) {
    (Some(f64::from(pending)), Some(f64::from(flushed)))
}

#[tokio::test]
async fn the_pending_gauge_and_flushed_counter_follow_every_way_a_fold_leaves() {
    let metrics = Gauges::default();
    let _recorder = metrics::set_default_local_recorder(&metrics);
    let s = shard::<u32, u32>(1)
        .with_resolver(Arc::new(SumResolver))
        .with_merge_coalesce_window(WINDOW);
    assert_eq!(
        read(&metrics),
        (None, Some(0.0)),
        "the counter is registered with the window"
    );

    for key in 1..=5 {
        s.merge(key, 1).await.expect("merge");
    }
    s.merge(1, 1).await.expect("merge into the fold of the key");
    assert_eq!(read(&metrics), counts(5, 0), "one fold for each key");

    s.remove(&1).await.expect("remove");
    assert_eq!(read(&metrics), counts(4, 0), "a remove discards");

    ShardOps::apply_remote(&s, tombstone_record(2, hlc(ahead_ms(), 2))).await;
    assert_eq!(read(&metrics), counts(3, 0), "a newer tombstone discards");

    ShardOps::invalidate(&s, key_bytes(&3u32), hlc(ahead_ms() + 1_000, 2)).await;
    assert_eq!(
        read(&metrics),
        counts(2, 1),
        "a peer's newer invalidation applies the fold first"
    );

    s.flush_due_pending_merges(u64::MAX);
    assert_eq!(read(&metrics), counts(0, 3), "the windows elapse");

    for key in [1, 2] {
        s.merge(key, 1).await.expect("merge");
    }
    s.clear().await.expect("clear");
    assert_eq!(read(&metrics), counts(0, 3), "a clear discards");

    s.merge(1, 1).await.expect("merge");
    assert_eq!(read(&metrics), counts(1, 3));
    s.seal_for_close();
    assert_eq!(read(&metrics), counts(0, 4), "a close flushes");
}

#[tokio::test]
async fn a_clear_on_a_non_owner_counts_the_fold_it_forwards() {
    let metrics = Gauges::default();
    let _recorder = metrics::set_default_local_recorder(&metrics);
    let (s, owned, unowned) = distributed_coalescing_shard();
    s.merge(owned, 1).await.expect("merge");
    s.merge(unowned, 1).await.expect("merge");
    assert_eq!(read(&metrics), counts(2, 0));

    s.clear().await.expect("clear");

    assert_eq!(
        read(&metrics),
        counts(0, 1),
        "the unowned fold is forwarded, the owned one discarded"
    );
}

#[tokio::test]
async fn a_shard_with_no_window_registers_no_merge_metrics() {
    let metrics = Gauges::default();
    let _recorder = metrics::set_default_local_recorder(&metrics);
    let s = shard::<u32, u32>(1)
        .with_resolver(Arc::new(SumResolver))
        .with_merge_coalesce_window(Duration::ZERO);

    s.merge(1, 1).await.expect("merge");
    s.flush_all_pending_merges();

    assert!(s.merge_metrics.is_none());
    assert_eq!(read(&metrics), (None, None));
}
