//! A cluster and an observer gossip on a thread of their own. It stops with
//! them, however they end, so a process that builds and tears down clusters
//! keeps no thread per cycle and no gossip outlives its node.
#![cfg(all(target_os = "linux", not(feature = "sim")))]

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use futures::StreamExt as _;
use sundog::membership::Membership;
use sundog::observe::Observer;
use sundog::{Cluster, ClusterConfig, NodeId};

const CLUSTER_NAME: &str = "it-gossip-thread";

async fn cluster_on(config: ClusterConfig) -> Cluster {
    Cluster::builder(CLUSTER_NAME)
        .seeds(std::iter::empty())
        .config(config)
        .build()
        .await
        .expect("the cluster builds")
}

/// How many of this process's threads run gossip.
fn gossip_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("/proc/self/task lists this process's threads")
        .flatten()
        .filter(|task| {
            std::fs::read_to_string(task.path().join("comm"))
                .is_ok_and(|comm| comm.trim_end() == "sundog-gossip")
        })
        .count()
}

/// Waits up to ten seconds for `gossip_threads()` to equal `expected`.
fn wait_for_gossip_threads(expected: usize, what: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let now = gossip_threads();
        if now == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{what}: {now} gossip threads, expected {expected}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The only test in this binary: it counts the process's threads, and rebinds
/// a port another test could take.
#[test]
fn every_way_a_node_ends_ends_its_gossip_thread_and_frees_its_port() {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime builds")
    };
    let rt = runtime();
    let build = || rt.block_on(cluster_on(common::fast_config()));
    assert_eq!(gossip_threads(), 0);

    let cluster = build();
    assert_eq!(gossip_threads(), 1, "one thread for one node");
    rt.block_on(cluster.shutdown());
    wait_for_gossip_threads(0, "after a shutdown");

    let cluster = build();
    rt.block_on(cluster.crash());
    wait_for_gossip_threads(0, "after a crash");

    let observer = rt.block_on(async {
        Observer::builder(CLUSTER_NAME)
            .seeds(std::iter::empty())
            .config(common::fast_config())
            .build()
            .await
            .expect("the observer builds")
    });
    assert_eq!(gossip_threads(), 1, "one thread for one observer");
    rt.block_on(observer.clone().shutdown());
    wait_for_gossip_threads(0, "after an observer's shutdown");

    let observer = rt.block_on(async {
        Observer::builder(CLUSTER_NAME)
            .seeds(std::iter::empty())
            .config(common::fast_config())
            .build()
            .await
            .expect("the observer builds")
    });
    drop(observer);
    wait_for_gossip_threads(0, "after an observer's last handle was dropped");

    let membership = rt.block_on(async {
        Membership::spawn(
            CLUSTER_NAME.into(),
            NodeId::from(1),
            "host",
            SocketAddr::from(([127, 0, 0, 1], 1)),
            &common::fast_config(),
            futures::stream::pending().boxed(),
        )
        .await
        .expect("membership starts")
    });
    assert_eq!(gossip_threads(), 1, "one thread for one membership");
    drop(membership);
    wait_for_gossip_threads(0, "after a membership's last handle was dropped");

    let taken = build();
    let in_use = taken.local_gossip_addr();
    rt.block_on(async {
        Cluster::builder(CLUSTER_NAME)
            .seeds(std::iter::empty())
            .config(common::fast_config().with(|c| c.gossip_bind_addr = in_use))
            .build()
            .await
            .expect_err("the gossip port is taken");
    });
    wait_for_gossip_threads(1, "after a build that failed next to a live node");
    rt.block_on(taken.shutdown());
    wait_for_gossip_threads(0, "after the live node's shutdown");

    // The runtime goes while handles to the node and the observer stay.
    let doomed = runtime();
    let (cluster, observer) = doomed.block_on(async {
        let cluster = cluster_on(common::fast_config()).await;
        let observer = Observer::builder(CLUSTER_NAME)
            .seeds([cluster.local_gossip_addr()])
            .config(common::fast_config())
            .build()
            .await
            .expect("the observer builds");
        (cluster, observer)
    });
    assert_eq!(gossip_threads(), 2);
    doomed.shutdown_background();
    wait_for_gossip_threads(0, "after the runtime was dropped");
    drop((cluster, observer));

    // `shutdown` and `crash` return once the gossip socket is closed: the
    // next node binds the same port at once, every time.
    let first = build();
    let port = first.local_gossip_addr();
    let same_port = || {
        let config = common::fast_config().with(|c| c.gossip_bind_addr = port);
        rt.block_on(cluster_on(config))
    };
    rt.block_on(first.shutdown());
    for _ in 0..10 {
        let cluster = same_port();
        rt.block_on(cluster.crash());
        let cluster = same_port();
        rt.block_on(cluster.shutdown());
    }
}
