//! [`Cache::get_many`] on a real cache.

use super::*;

#[tokio::test]
async fn get_many_returns_the_values_held_and_leaves_out_removed_and_unwritten_keys() {
    let cluster = Cluster::builder("cache-it-get-many")
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("build succeeds");
    let cache = cluster
        .cache::<u32, String>("prices")
        .mode(Mode::Local)
        .open()
        .await
        .expect("open succeeds");
    for key in 0..4 {
        cache.insert(key, format!("v{key}")).await.expect("insert");
    }
    cache.remove(&2).await.expect("remove");

    assert_eq!(
        cache.get_many([0, 1, 2, 3, 3, 7]).await,
        HashMap::from([
            (0, "v0".to_string()),
            (1, "v1".to_string()),
            (3, "v3".to_string()),
        ])
    );

    // The read is `Send`, so a caller can spawn it.
    let spawned = cache.clone();
    let task = tokio::spawn(async move { spawned.get_many([1, 2]).await });
    assert_eq!(
        task.await.expect("joins"),
        HashMap::from([(1, "v1".to_string())])
    );

    cluster.shutdown().await;
}
