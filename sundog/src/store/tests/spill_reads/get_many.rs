//! [`Shard::get_many`] over spilled entries.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::*;

#[tokio::test]
async fn get_many_reads_spilled_values_counts_them_as_hits_and_promotes_them() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, spilled_key, spilled_value, resident_key, resident_value, dir) =
        shard_with_one_spilled_entry("get-many").await;
    let counted = || {
        let (mut hits, mut misses, mut disk, mut promoted) = (0, 0, 0, 0);
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            match (key.key().name(), value) {
                ("sundog_cache_hits_total", DebugValue::Counter(n)) => hits += n,
                ("sundog_cache_misses_total", DebugValue::Counter(n)) => misses += n,
                ("sundog_spill_reads_total", DebugValue::Counter(n)) => disk += n,
                ("sundog_spill_promotions_total", DebugValue::Counter(n)) => promoted += n,
                _ => {}
            }
        }
        (hits, misses, disk, promoted)
    };
    counted();

    let found = shard
        .get_many([spilled_key, resident_key, spilled_key, 99])
        .await;
    assert_eq!(
        found,
        HashMap::from([
            (spilled_key, spilled_value.clone()),
            (resident_key, resident_value),
        ])
    );
    assert_eq!(counted(), (2, 1, 1, 1), "one disk read, one promotion");
    assert_eq!(
        shard.get_sync(&spilled_key),
        Some(spilled_value),
        "the batch read promoted the key back to residency"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn get_many_reads_more_spilled_keys_than_it_reads_at_once() {
    let (shard, dir) = spill_shard("get-many-wide", 20);
    let shard = Arc::new(shard);
    for key in 0..60 {
        shard.insert(key, format!("v{key}")).await.expect("insert");
    }
    assert!(
        poll_until(POLL_TIMEOUT, || shard.engine.debug_pending_spill_weight()
            == 0)
        .await,
        "hand-offs settle"
    );
    assert!(shard.engine.debug_spill_entries_count() > 8);

    // Spawned, so the future with its concurrent disk reads is `Send`.
    let reader = Arc::clone(&shard);
    let found = tokio::spawn(async move { reader.get_many(0..60).await })
        .await
        .expect("joins");
    assert_eq!(found, (0..60).map(|key| (key, format!("v{key}"))).collect());
    let _ = std::fs::remove_dir_all(&dir);
}
