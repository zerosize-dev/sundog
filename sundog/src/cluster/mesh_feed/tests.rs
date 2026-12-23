//! The feed's order before and after the mesh exists, the runtime its lanes
//! run on, and the order a reader of `Cluster::peers` relies on.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use smol_str::SmolStr;
use tokio::sync::mpsc;

use super::*;
use crate::cluster::Cluster;
use crate::cluster::test_support::loopback_config;
use crate::hlc::Hlc;
use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};
use crate::net::{InboundMsg, MsgClass};
use crate::node::NodeId;
use crate::wire::Msg;

async fn mesh(node: u64) -> (Mesh, mpsc::Receiver<InboundMsg>) {
    spawn_mesh(NodeId::from(node), Arc::new(BucketPullHandler::default())).await
}

/// Whether `mesh` has a lane to `peer`: only a peer with one keeps a mark.
fn has_lane(mesh: &Mesh, peer: NodeId) -> bool {
    mesh.mark_dirty(peer);
    mesh.take_dirty_peers().contains(&peer)
}

#[tokio::test]
async fn live_sets_that_arrive_before_the_mesh_leave_it_the_newest_one() {
    let (local, _inbound) = mesh(1).await;
    let (left, stayed) = (NodeId::from(2), NodeId::from(3));
    let feed = MeshFeed::new();
    feed.publish(&[peer_at(left, local.local_addr())]);
    feed.publish(&[peer_at(stayed, local.local_addr())]);

    feed.attach(local.clone());
    assert!(has_lane(&local, stayed));
    assert!(!has_lane(&local, left), "an older live set is not replayed");

    feed.publish(&[]);
    assert!(!has_lane(&local, stayed), "a peer that left has no lane");
    local.shutdown().await;
}

/// The gossip thread publishes from its own runtime, which ends with
/// membership. The lane is there when the publish returns, and its writer
/// runs on the feed's runtime, so it still sends once the other is gone.
#[tokio::test]
async fn a_lane_opened_from_another_runtime_runs_on_the_feeds_own() {
    let (local, _local_inbound) = mesh(1).await;
    let (remote, mut remote_inbound) = mesh(2).await;
    let peer = NodeId::from(2);
    let feed = Arc::new(MeshFeed::new());
    feed.attach(local.clone());

    let (publisher, live) = (Arc::clone(&feed), [peer_at(peer, remote.local_addr())]);
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime builds")
            .block_on(async { publisher.publish(&live) });
    })
    .join()
    .expect("the publishing thread ends");
    assert!(has_lane(&local, peer));

    local.send(
        peer,
        MsgClass::Invalidate,
        Msg::Invalidate {
            cache: SmolStr::new("fed"),
            key: Bytes::from_static(b"key"),
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: NodeId::from(1),
            },
        },
    );
    let received = tokio::time::timeout(Duration::from_secs(10), remote_inbound.recv())
        .await
        .expect("the lane sends within the bound");
    assert!(received.is_some());
    local.shutdown().await;
    remote.shutdown().await;
}

/// A thread that reads a new peer off [`Cluster::peers`] the moment it
/// appears can already send to it.
#[tokio::test]
async fn a_peer_anyone_can_see_already_has_a_lane() {
    let name = "cluster-it-lane-before-peer";
    let first = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("the first node builds");
    let watched = first.clone();
    let reader = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while std::time::Instant::now() < deadline {
            if let Some(peer) = watched.peers().first() {
                return Some((peer.node, has_lane(watched.mesh(), peer.node)));
            }
            std::hint::spin_loop();
        }
        None
    });
    let second = Cluster::builder(name)
        .seeds([first.local_gossip_addr()])
        .config(loopback_config())
        .build()
        .await
        .expect("the second node builds");
    let seen = tokio::task::spawn_blocking(move || reader.join().expect("the reader ends"))
        .await
        .expect("the join runs");
    assert_eq!(seen, Some((second.node_id(), true)));
    first.shutdown().await;
    second.shutdown().await;
}
