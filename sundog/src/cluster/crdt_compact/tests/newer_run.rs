//! A writer that belongs to a newer run of its node than the one membership
//! last saw: the node restarted, and its writes arrive before gossip shows
//! the restart. The sweep must not take it for a dead one.

use super::*;
use crate::store::crdt::{OrSet, OrSetResolver};

/// Two clusters that see each other, the first with `counters` open, and the
/// writer the second would have after a restart gossip has not shown yet.
async fn a_peer_about_to_show_a_restart(name: &str) -> (Cluster, Cluster, crdt::WriterId) {
    let config = crdt_loopback_config(Duration::from_secs(3600));
    let here = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(config.clone())
        .build()
        .await
        .expect("the sweeping node builds");
    let peer = Cluster::builder(name)
        .seeds([here.local_gossip_addr()])
        .config(config)
        .build()
        .await
        .expect("the peer builds");
    wait_for_peer_count(&here, 1).await;
    let next_run = crdt::WriterId::new(peer.node_id(), peer.local_incarnation() + 1);
    (here, peer, next_run)
}

/// Runs one tick over `cache` that folds a writer two `fold_after` past its
/// retirement, and answers the writers it retired. Receipts and departures
/// are kept for a minute, so a slow run of the test forgets neither.
async fn tick(
    cluster: &Cluster,
    cache: &str,
    absence: &absence::AbsenceTracker,
    unseen: &UnseenWriters,
    fold_after: Duration,
) -> Vec<crdt::WriterId> {
    let name = SmolStr::new(cache);
    let shard = registered_shard(cluster, &name);
    let bounds = CompactionBounds {
        receipt_ttl_ms: 60_000,
        ..three_bounds(fold_after)
    };
    crdt_compact_tick(shard.as_ref(), &name, cluster, absence, unseen, bounds)
        .await
        .0
}

/// A fold bound short enough to wait out.
const SOON: Duration = Duration::from_millis(20);

/// A counter keeps every increment of the new run. Retired by mistake, the
/// writer is folded two bounds later, and the fold's receipt drops whatever
/// the running node adds from then on.
#[tokio::test]
async fn a_restarted_peers_counter_keeps_counting_before_gossip_shows_the_restart() {
    let (here, peer, next_run) = a_peer_about_to_show_a_restart("cluster-it-crdt-newer-run").await;
    let cache = open_counters_cache(&here, "counters").await;
    let last_run = crdt::WriterId::new(peer.node_id(), peer.local_incarnation() - 1);
    for (writer, total) in [(last_run, 100), (next_run, 3)] {
        cache
            .insert(1, PnCounter::local_delta(writer, total))
            .await
            .expect("the write applies");
    }
    let (absence, unseen) = (absence::AbsenceTracker::default(), UnseenWriters::default());

    let retired = tick(&here, "counters", &absence, &unseen, SOON).await;
    tokio::time::sleep(3 * SOON).await;
    tick(&here, "counters", &absence, &unseen, SOON).await;

    cache
        .insert(1, PnCounter::local_delta(next_run, 10))
        .await
        .expect("the running node increments again");
    assert_eq!(cache.get(&1).await.map(|c| c.value()), Some(110));
    assert!(!retired.contains(&next_run), "the run may be live");
    here.shutdown().await;
    peer.shutdown().await;
}

/// A set keeps every add of the new run. A retired set writer adds nothing
/// new, so a mistake here loses the very next add.
#[tokio::test]
async fn a_restarted_peers_set_keeps_growing_before_gossip_shows_the_restart() {
    let (here, peer, next_run) = a_peer_about_to_show_a_restart("cluster-it-crdt-newer-set").await;
    let cache: Cache<u32, OrSet<String>> = here
        .cache::<u32, OrSet<String>>("sets")
        .mode(Mode::Replicated)
        .resolver(Arc::new(OrSetResolver::<String>::new()))
        .open()
        .await
        .expect("open succeeds");
    let add = |seq: u64, element: &str| {
        let add = OrSet::add(next_run, seq, element.to_string());
        let cache = &cache;
        async move { cache.insert(1, add).await.expect("the add applies") }
    };
    let (absence, unseen) = (absence::AbsenceTracker::default(), UnseenWriters::default());

    add(1, "first").await;
    let retired = tick(&here, "sets", &absence, &unseen, SOON).await;
    add(2, "second").await;
    let set = cache.get(&1).await.expect("the set is resident");
    assert!(set.contains(&"first".to_string()));
    assert!(set.contains(&"second".to_string()), "the next add is kept");
    assert!(!retired.contains(&next_run), "the run may be live");
    here.shutdown().await;
    peer.shutdown().await;
}

/// A node gone for longer than the bound comes back: the time it was gone
/// says nothing about the run it came back with.
#[tokio::test]
async fn a_returning_nodes_new_writer_is_not_judged_by_how_long_the_node_was_gone() {
    let retire_after = Duration::from_millis(150);
    let cluster = Cluster::builder("cluster-it-crdt-newer-return")
        .seeds(std::iter::empty())
        .config(crdt_loopback_config(retire_after))
        .build()
        .await
        .expect("build succeeds");
    let cache = open_counters_cache(&cluster, "counters").await;
    let (gone, returned) = (writer(999, 5), writer(999, 6));
    let absence = absence::AbsenceTracker::default();
    let unseen = UnseenWriters::default();
    absence.observe(&live_run(gone));
    absence.observe(&HashMap::new());
    tokio::time::sleep(retire_after + Duration::from_millis(50)).await;
    for (writer, total) in [(gone, 5), (returned, 1)] {
        cache
            .insert(1, PnCounter::local_delta(writer, total))
            .await
            .expect("the write applies");
    }

    let retired = tick(&cluster, "counters", &absence, &unseen, retire_after).await;
    assert_eq!(
        retired,
        vec![gone],
        "the run that left has been gone for the bound"
    );

    // Never shown live, the newer run counts as gone from its first sight,
    // so a clock set back across a restart keeps no slot for good.
    tokio::time::sleep(retire_after + Duration::from_millis(50)).await;
    let retired = tick(&cluster, "counters", &absence, &unseen, retire_after).await;
    assert_eq!(retired, vec![returned], "a bound after the first sight");
    assert_eq!(cache.get(&1).await.map(|c| c.value()), Some(6));
    cluster.shutdown().await;
}
