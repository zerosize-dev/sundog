//! `keys`, `for_each_key` and `clear` over a spill tier that keeps no key for
//! a spilled entry.

use super::fetch_unreadable::corrupt_on_disk;
use super::*;

/// A cache holding one entry in RAM over a fingerprint tier in `dir`, with
/// keys 1 to 3 written and two of them spilled.
async fn spilled_cache(name: &str, dir: &std::path::Path) -> (Cluster, Cache<u32, String>) {
    let cluster = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("build succeeds");
    let cache = cluster
        .cache::<u32, String>("sessions")
        .max_capacity(1)
        .spill(
            SpillConfig::new(dir, 1 << 20)
                .region_bytes(4096)
                .fingerprint_index(true),
        )
        .open()
        .await
        .expect("open succeeds");
    for key in 1..=3 {
        cache
            .insert(key, format!("value-{key}"))
            .await
            .expect("insert");
    }
    // A one-entry cap spills all but one key; `get_sync` never reads the disk.
    wait_until(Duration::from_secs(10), "two keys spill", async || {
        (1..=3).filter(|key| cache.get_sync(key).is_none()).count() == 2
    })
    .await;
    (cluster, cache)
}

fn dir(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "sundog-cache-spill-keys-{label}-{}-{}",
        std::process::id(),
        now_ms()
    ))
}

fn sorted_keys(cache: &Cache<u32, String>) -> Vec<u32> {
    let mut keys = cache.keys();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn keys_and_for_each_key_return_cold_keys() {
    let dir = dir("list");
    let (cluster, cache) = spilled_cache("cache-it-spill-keys", &dir).await;

    assert_eq!(sorted_keys(&cache), [1, 2, 3]);
    let mut visited = Vec::new();
    cache.for_each_key(|key| visited.push(key));
    visited.sort_unstable();
    assert_eq!(visited, [1, 2, 3]);

    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_tombstones_cold_keys() {
    let dir = dir("clear");
    let (cluster, cache) = spilled_cache("cache-it-spill-clear", &dir).await;

    cache.clear().await.expect("clear");

    assert_eq!(sorted_keys(&cache), Vec::<u32>::new());
    for key in 1..=3 {
        assert_eq!(cache.get(&key).await, None, "key {key}");
    }
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_reports_spill_unreadable_and_keeps_the_row() {
    let dir = dir("unreadable");
    let (cluster, cache) = spilled_cache("cache-it-spill-clear-unreadable", &dir).await;
    cache.shard.debug_fail_spill_reads(true);
    let err = cache.clear().await.expect_err("two keys cannot be read");
    assert!(
        matches!(&err, CacheError::SpillUnreadable { cache, keys: 2 }
            if cache.as_str() == "sessions"),
        "{err:?}"
    );
    cache.shard.debug_fail_spill_reads(false);

    assert_eq!(sorted_keys(&cache).len(), 2, "the unread entries stay");
    cache.clear().await.expect("clear");
    assert_eq!(sorted_keys(&cache), Vec::<u32>::new());
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_counts_a_damaged_entry_another_read_drops_first() {
    let dir = dir("dropped-first");
    let (cluster, cache) = spilled_cache("cache-it-spill-clear-dropped-first", &dir).await;
    let damaged = (1..=3)
        .find(|key| cache.get_sync(key).is_none())
        .expect("two keys spill");
    corrupt_on_disk(&dir, &format!("value-{damaged}"));
    cache.shard.debug_drop_row_before_reads(&damaged);

    let err = cache.clear().await.expect_err("one key is not tombstoned");

    assert!(
        matches!(&err, CacheError::SpillUnreadable { keys: 1, .. }),
        "{err:?}"
    );
    assert_eq!(sorted_keys(&cache), Vec::<u32>::new());
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn clear_counts_a_damaged_entry_and_removes_every_other_key() {
    let dir = dir("damaged");
    let (cluster, cache) = spilled_cache("cache-it-spill-clear-damaged", &dir).await;
    let damaged = (1..=3)
        .find(|key| cache.get_sync(key).is_none())
        .expect("two keys spill");
    corrupt_on_disk(&dir, &format!("value-{damaged}"));

    let err = cache.clear().await.expect_err("one key is not tombstoned");

    assert!(
        matches!(&err, CacheError::SpillUnreadable { keys: 1, .. }),
        "{err:?}"
    );
    assert_eq!(sorted_keys(&cache), Vec::<u32>::new());
    cache.clear().await.expect("nothing is left to lose");
    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
