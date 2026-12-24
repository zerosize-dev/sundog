//! A joiner whose warm-up pulls time out under an hour-long `ae_interval`
//! warms once its donor answers: the pause between pulls follows
//! `state_transfer_budget`.
//!
//! Each node runs on its own runtime, as it would in its own process. The
//! donor's runtime has one worker, and a task blocking that worker stops its
//! data plane, so every pull from it times out whatever the machine's speed.
//! The warm-up gives up only two `ae_interval`s after the first miss, so
//! within a test only a pull that lands warms the joiner.

#![cfg(not(feature = "sim"))]

mod common;

use std::net::SocketAddr;
use std::num::NonZeroU8;
use std::time::Duration;

use common::{freeze, node_runtime};
use sundog::{Cache, Cluster, ClusterConfig, Mode};

const CLUSTER_NAME: &str = "it-warm-up-retry";
const CACHE_NAME: &str = "warm-up-retry";
const KEYS: u32 = 50;

/// Anti-entropy effectively off, so neither it nor the warm-up's give-up
/// brings the joiner anything within a test.
fn config(state_transfer_budget: Duration) -> ClusterConfig {
    let mut config = common::fast_config().with(|c| {
        c.ae_interval = Duration::from_hours(1);
        c.state_transfer_budget = state_transfer_budget;
        // The donor stays live in the joiner's view while it is stalled.
        c.phi_threshold = 1_000.0;
        c.runtime_stall_timeout = Duration::from_secs(120);
    });
    config.tombstone_ttl = config.bucket_release_window();
    config
}

/// A node on `rt` that seeds from `seeds`.
fn build(rt: &tokio::runtime::Runtime, seeds: &[SocketAddr], config: ClusterConfig) -> Cluster {
    rt.block_on(async {
        Cluster::builder(CLUSTER_NAME)
            .seeds(seeds.to_vec())
            .config(config)
            .build()
            .await
            .expect("node builds")
    })
}

async fn open(cluster: &Cluster, mode: Mode) -> Cache<String, String> {
    cluster
        .cache::<String, String>(CACHE_NAME)
        .mode(mode)
        .open()
        .await
        .expect("cache opens")
}

fn key(i: u32) -> String {
    format!("key-{i:03}")
}

/// Whether `cluster`'s cache reads as warm.
fn warm(cluster: &Cluster) -> bool {
    cluster
        .health()
        .caches
        .iter()
        .any(|cache| cache.name == CACHE_NAME && cache.warm)
}

/// A joiner opens a `mode` cache against a stalled donor, so its open-time
/// pull and at least one warm-up pull run out `budget`. Once the donor runs
/// again the joiner is warm, holding every key, within `bound`.
fn a_joiner_warms_after_timed_out_pulls(mode: Mode, budget: Duration, bound: Duration) {
    let donor_rt = node_runtime(1);
    let joiner_rt = node_runtime(2);
    let donor = build(&donor_rt, &[], config(budget));
    let donor_cache = donor_rt.block_on(open(&donor, mode));
    donor_rt.block_on(async {
        for i in 0..KEYS {
            donor_cache
                .insert(key(i), format!("v-{i}"))
                .await
                .expect("insert succeeds");
        }
    });
    let joiner = build(&joiner_rt, &[donor.local_gossip_addr()], config(budget));
    for (rt, cluster) in [(&donor_rt, &donor), (&joiner_rt, &joiner)] {
        rt.block_on(common::wait_for_peer_count(
            cluster,
            1,
            Duration::from_secs(30),
        ));
    }

    let thaw = freeze(&donor_rt);
    let joiner_cache = joiner_rt.block_on(open(&joiner, mode));
    // Past the budget of the warm-up's first pull.
    std::thread::sleep(budget + Duration::from_secs(2));
    assert!(!warm(&joiner), "no pull can land from a stalled donor");
    thaw.send(()).expect("the donor's blocked task is waiting");

    joiner_rt.block_on(common::eventually(bound, || async {
        if !warm(&joiner) {
            return false;
        }
        for i in 0..KEYS {
            if joiner_cache.get(&key(i)).await != Some(format!("v-{i}")) {
                return false;
            }
        }
        true
    }));

    joiner_rt.block_on(joiner.shutdown());
    donor_rt.block_on(donor.shutdown());
}

#[test]
fn a_distributed_joiner_whose_pulls_time_out_warms_without_waiting_an_ae_interval() {
    a_joiner_warms_after_timed_out_pulls(
        Mode::Distributed {
            owners: NonZeroU8::new(2).expect("nonzero"),
        },
        Duration::from_secs(15),
        Duration::from_secs(120),
    );
}

#[test]
fn a_replicated_joiner_whose_transfers_time_out_warms_without_waiting_an_ae_interval() {
    a_joiner_warms_after_timed_out_pulls(
        Mode::Replicated,
        Duration::from_secs(3),
        Duration::from_secs(60),
    );
}
