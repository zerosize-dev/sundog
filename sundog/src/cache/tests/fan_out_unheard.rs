//! The fan-out reads back only the writes some peer takes, so a spilled write with no recipient
//! costs no disk read.

use super::*;
use crate::cluster::fan_out::Audience;
use crate::wire;

/// A node on [`loopback_config`] that no other node knows.
async fn lone(name: &'static str) -> Cluster {
    Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("cluster builds")
}

/// A `Mode::Distributed` tracker of `cluster`'s node that sees no peer, and
/// the sender to publish a further view through.
fn sole_tracker(
    cluster: &Cluster,
    name: &str,
) -> (
    crate::ownership::OwnershipTracker,
    watch::Sender<Arc<OwnershipView>>,
) {
    crate::ownership::OwnershipTracker::seed(
        cluster.node_id(),
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(name),
        NonZeroU8::new(2).expect("nonzero"),
    )
}

#[test]
fn an_audience_takes_a_write_only_where_a_peer_would_receive_it() {
    let me = NodeId::from(1);
    let other = NodeId::from(2);
    let view = |members: Vec<NodeId>, k: u8| {
        Arc::new(OwnershipView::compute(
            me,
            members,
            NonZeroU8::new(k).expect("nonzero"),
        ))
    };
    let part = part_of(0);

    assert!(!Audience::Nobody.takes(me, || Some(part)));
    assert!(!Audience::Peers(Vec::new()).takes(me, || Some(part)));
    assert!(
        Audience::Peers(vec![(other, wire::PROTOCOL_VERSION)])
            .takes(me, || panic!("a peer audience asks for no part"))
    );
    assert!(!Audience::Owners(None).takes(me, || Some(part)));
    assert!(!Audience::Owners(Some(view(vec![me], 2))).takes(me, || Some(part)));
    assert!(Audience::Owners(Some(view(vec![me, other], 2))).takes(me, || Some(part)));
    assert!(!Audience::Owners(Some(view(vec![me, other], 2))).takes(me, || None));

    let single = view(vec![me, other], 1);
    let part_owned_by = |node: NodeId| {
        (0..100_000u32)
            .map(part_of)
            .find(|&part| single.owners_of(part) == [node])
            .expect("each node owns some part")
    };
    let (mine, theirs) = (part_owned_by(me), part_owned_by(other));
    let audience = Audience::Owners(Some(Arc::clone(&single)));
    assert!(!audience.takes(me, || Some(mine)));
    assert!(audience.takes(me, || Some(theirs)));
}

#[tokio::test]
async fn an_audience_is_taken_from_the_membership_or_the_view_the_mode_sends_under() {
    let name = "cache-it-audience-current";
    let a = lone(name).await;
    let b = Cluster::builder(name)
        .seeds([a.local_gossip_addr()])
        .config(loopback_config())
        .build()
        .await
        .expect("b builds");
    wait_for_peer_count(&a, 1).await;
    let shard = |mode: Mode| {
        Shard::<u32, String>::new(SmolStr::new(name), mode, a.node_id(), u64::MAX, None, None)
    };

    let local = shard(Mode::Local);
    assert!(matches!(
        Audience::current(&local, &a, Mode::Local),
        Audience::Nobody
    ));
    for mode in [Mode::Invalidation, Mode::Replicated] {
        let Audience::Peers(peers) = Audience::current(&shard(mode), &a, mode) else {
            panic!("{mode:?} sends to the live peers");
        };
        assert_eq!(peers, [(b.node_id(), wire::PROTOCOL_VERSION)]);
    }

    let viewless = shard(Mode::distributed());
    assert!(matches!(
        Audience::current(&viewless, &a, Mode::distributed()),
        Audience::Owners(None)
    ));
    let (tracker, _tx) = sole_tracker(&a, name);
    let viewed = shard(Mode::distributed())
        .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()));
    let Audience::Owners(Some(view)) = Audience::current(&viewed, &a, Mode::distributed()) else {
        panic!("a tracked shard sends under its view");
    };
    assert!(Arc::ptr_eq(
        &view,
        &viewed.ownership_view().expect("a tracked shard has a view")
    ));

    b.shutdown().await;
    a.shutdown().await;
}

#[cfg(feature = "spill")]
mod spilled {
    use std::path::Path;

    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use serde::Serialize;
    use serde::de::DeserializeOwned;

    use super::super::fetch_unreadable::{hold_spilled, spill_dir, spilling_shard, value_of};
    use super::*;
    use crate::cluster::fan_out::{fan_out_batch, read_heard};
    use crate::cluster::test_support::quiet_config;
    use crate::hlc::Hlc;
    use crate::store::FanOutItem;

    /// `sundog_spill_reads_total` over every outcome since the last call: a
    /// snapshot drains it.
    fn disk_reads(snapshotter: &Snapshotter) -> u64 {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "sundog_spill_reads_total")
            .map(|(_, _, _, value)| match value {
                DebugValue::Counter(n) => n,
                _ => 0,
            })
            .sum()
    }

    fn is_spilled<V>(shard: &Shard<u32, V>, key: u32) -> bool
    where
        V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let key_bytes = encode_key(&key).expect("u32 encodes");
        matches!(
            shard.local_record(&key_bytes).1,
            LocalRecord::Live { spilled: true, .. }
        )
    }

    /// The version `shard` stores `key` at, read with no disk read.
    fn version_of<V>(shard: &Shard<u32, V>, key: u32) -> Hlc
    where
        V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let key_bytes = encode_key(&key).expect("u32 encodes");
        match shard.local_record(&key_bytes).1 {
            LocalRecord::Live { version, .. } => version,
            other => panic!("key {key} is stored: {other:?}"),
        }
    }

    /// Waits until `shard`, holding one of keys 1 and 2 in RAM, has no
    /// hand-off in flight and the other spilled, and answers that one.
    async fn the_spilled_one<V>(shard: &Shard<u32, V>) -> u32
    where
        V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        wait_until(CONVERGE, "one of the two keys spills", async || {
            shard.debug_pending_spill_weight() == 0
                && [1, 2].iter().any(|&key| is_spilled(shard, key))
        })
        .await;
        [1, 2]
            .into_iter()
            .find(|&key| is_spilled(shard, key))
            .expect("one spilled")
    }

    /// Fans out `shard`'s stored write of `key` and answers the disk reads
    /// that took.
    async fn reads_to_fan_out<V>(
        shard: &Shard<u32, V>,
        cluster: &Cluster,
        mode: Mode,
        key: u32,
        snapshotter: &Snapshotter,
    ) -> u64
    where
        V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let item = FanOutItem::Applied(key, version_of(shard, key));
        let name = SmolStr::new(shard.name());
        let _ = disk_reads(snapshotter);
        fan_out_batch(shard, cluster, &name, mode, vec![item]).await;
        disk_reads(snapshotter)
    }

    fn spill_config(dir: &Path) -> SpillConfig {
        SpillConfig::new(dir, 1 << 20).region_bytes(4096)
    }

    /// Writes keys 1 and 2 to a lone node's `mode` cache named `name` under
    /// `config`, and asserts that fanning out the spilled one reads no disk.
    async fn a_lone_cache_reads_nothing(name: &'static str, mode: Mode, config: ClusterConfig) {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let dir = spill_dir(name);
        let cluster = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config)
            .build()
            .await
            .expect("cluster builds");
        let cache = cluster
            .cache::<u32, String>(name)
            .mode(mode)
            .max_capacity(1)
            .spill(spill_config(&dir))
            .open()
            .await
            .expect("opens");
        for key in [1, 2] {
            cache.insert(key, value_of(key)).await.expect("insert");
        }
        let key = the_spilled_one(&cache.shard).await;

        let reads = reads_to_fan_out(&cache.shard, &cluster, mode, key, &snapshotter).await;

        assert_eq!(reads, 0);
        cache.close().await;
        cluster.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_peerless_replicated_cache_reads_no_disk_to_fan_out_a_spilled_write() {
        a_lone_cache_reads_nothing(
            "cache-it-unheard-replicated",
            Mode::Replicated,
            quiet_config(),
        )
        .await;
    }

    #[tokio::test]
    async fn a_sole_owner_cache_reads_no_disk_to_fan_out_a_spilled_write() {
        a_lone_cache_reads_nothing(
            "cache-it-unheard-sole-owner",
            Mode::distributed(),
            without_repair(steady_config()),
        )
        .await;
    }

    #[tokio::test]
    async fn a_peerless_merging_invalidation_cache_reads_no_disk_to_fan_out_a_spilled_write() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let name = "cache-it-unheard-merging";
        let dir = spill_dir(name);
        let cluster = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(quiet_config())
            .build()
            .await
            .expect("cluster builds");
        let cache = cluster
            .cache::<u32, PnCounter>(name)
            .mode(Mode::Invalidation)
            .resolver(Arc::new(PnCounterResolver))
            .max_capacity(1)
            .spill(spill_config(&dir))
            .open()
            .await
            .expect("opens");
        // This run's own writer: the compaction sweep retires a past run's and
        // rewrites its record, which can overtake a hand-off in flight and
        // leave both entries in RAM.
        let writer = cache.writer_id();
        for key in [1, 2] {
            cache
                .merge(key, PnCounter::local_delta(writer, 5))
                .await
                .expect("merge");
        }
        let key = the_spilled_one(&cache.shard).await;

        let reads = reads_to_fan_out(
            &cache.shard,
            &cluster,
            Mode::Invalidation,
            key,
            &snapshotter,
        )
        .await;

        assert_eq!(reads, 0);
        cache.close().await;
        cluster.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_sole_owner_shard_reads_no_disk_to_fan_out_a_spilled_write() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let name = "cache-it-unheard-sole-shard";
        let dir = spill_dir(name);
        let cluster = lone(name).await;
        let (tracker, _tx) = sole_tracker(&cluster, name);
        let shard = spilling_shard(name, cluster.node_id(), &dir)
            .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()));
        for key in [1, 2] {
            shard.insert(key, value_of(key)).await.expect("insert");
        }
        let key = the_spilled_one(&shard).await;

        let reads =
            reads_to_fan_out(&shard, &cluster, Mode::distributed(), key, &snapshotter).await;

        assert_eq!(reads, 0);
        cluster.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two nodes with `name` open under `mode`, the first holding one entry
    /// in RAM and spilling the rest under `dir`. Returns once each sees the
    /// other and, under `Mode::Distributed`, both are warm and rank two
    /// owners for keys 1 and 2.
    async fn spilling_pair(
        name: &'static str,
        mode: Mode,
        config: ClusterConfig,
        dir: &Path,
    ) -> ((Cluster, Cache<u32, String>), (Cluster, Cache<u32, String>)) {
        let a = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config.clone())
            .build()
            .await
            .expect("a builds");
        let cache_a = a
            .cache::<u32, String>(name)
            .mode(mode)
            .max_capacity(1)
            .spill(spill_config(dir))
            .open()
            .await
            .expect("a opens");
        let b = Cluster::builder(name)
            .seeds([a.local_gossip_addr()])
            .config(config)
            .build()
            .await
            .expect("b builds");
        wait_for_peer_count(&b, 1).await;
        let cache_b = b
            .cache::<u32, String>(name)
            .mode(mode)
            .open()
            .await
            .expect("b opens");
        wait_for_peer_count(&a, 1).await;
        if matches!(mode, Mode::Distributed { .. }) {
            wait_until(
                CONVERGE,
                "both nodes warm up and rank two owners",
                async || {
                    a.is_warm(&SmolStr::new(name))
                        && b.is_warm(&SmolStr::new(name))
                        && [1, 2].iter().all(|key| {
                            cache_a.owners_of(key).len() == 2 && cache_b.owners_of(key).len() == 2
                        })
                },
            )
            .await;
        }
        ((a, cache_a), (b, cache_b))
    }

    /// The first node of a [`spilling_pair`] takes keys 1 and 2 as remote
    /// records, which queue no fan-out, and fans out the spilled one: the
    /// other node has no other way to it.
    async fn a_spilled_write_is_read_and_delivered(
        name: &'static str,
        mode: Mode,
        config: ClusterConfig,
    ) {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let dir = spill_dir(name);
        let ((a, cache_a), (b, cache_b)) = spilling_pair(name, mode, config, &dir).await;
        let key = hold_spilled(&cache_a, a.node_id(), &[1, 2]).await[0];
        assert_eq!(cache_b.get(&key).await, None, "nothing has sent it");

        let reads = reads_to_fan_out(&cache_a.shard, &a, mode, key, &snapshotter).await;

        assert_eq!(reads, 1);
        wait_until(CONVERGE, "b takes the value", async || {
            cache_b.get(&key).await == Some(value_of(key))
        })
        .await;
        cache_b.close().await;
        cache_a.close().await;
        b.shutdown().await;
        a.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_spilled_write_with_a_replica_ships_its_value() {
        a_spilled_write_is_read_and_delivered(
            "cache-it-heard-replicated",
            Mode::Replicated,
            quiet_config(),
        )
        .await;
    }

    #[tokio::test]
    async fn a_spilled_write_with_a_co_owner_ships_its_value() {
        a_spilled_write_is_read_and_delivered(
            "cache-it-heard-distributed",
            Mode::distributed(),
            without_repair(steady_config()),
        )
        .await;
    }

    #[tokio::test]
    async fn a_write_that_gains_a_co_owner_during_a_read_is_read_and_sent() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let name = "cache-it-unheard-gains-co-owner";
        let dir = spill_dir(name);
        let cluster = lone(name).await;
        let me = cluster.node_id();
        let (second, third) = (NodeId::from(2), NodeId::from(3));
        let view =
            |members: Vec<NodeId>| Arc::new(OwnershipView::compute(me, members, NonZeroU8::MIN));
        let two = view(vec![me, second]);
        let three = view(vec![me, second, third]);
        let find = |wanted: &dyn Fn(u32) -> bool| {
            (0..100_000u32)
                .find(|&key| wanted(key))
                .expect("such a key")
        };
        // `heard` is owned by another node under `two`, `gained` only under
        // `three`.
        let heard = find(&|key| two.owners_of(part_of(key)) == [second]);
        let gained = find(&|key| {
            two.owners_of(part_of(key)) == [me] && three.owners_of(part_of(key)) == [third]
        });
        let resident = find(&|key| key != heard && key != gained);

        let (tracker, views) = sole_tracker(&cluster, name);
        views.send(view(vec![me])).expect("receiver alive");
        let shard = spilling_shard(name, me, &dir)
            .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()));
        for key in [heard, gained, resident] {
            shard.insert(key, value_of(key)).await.expect("insert");
        }
        wait_until(CONVERGE, "the key read is the one in RAM", async || {
            shard.get(&resident).await == Some(value_of(resident))
                && shard.debug_pending_spill_weight() == 0
                && !is_spilled(&shard, resident)
                && is_spilled(&shard, heard)
                && is_spilled(&shard, gained)
        })
        .await;
        let mut unheard: Vec<(u32, Hlc)> = [heard, gained]
            .into_iter()
            .map(|key| (key, version_of(&shard, key)))
            .collect();
        views.send(two).expect("receiver alive");
        let mode = Mode::distributed();
        let _ = disk_reads(&snapshotter);

        let (read, audience) = {
            let held = shard.debug_hold_spill_reads().await;
            let mut reading = std::pin::pin!(read_heard(&shard, &cluster, mode, &mut unheard));
            assert!(
                futures::poll!(reading.as_mut()).is_pending(),
                "the disk read waits for a permit"
            );
            views.send(Arc::clone(&three)).expect("receiver alive");
            drop(held);
            reading.await
        };

        let mut keys: Vec<u32> = read
            .records
            .iter()
            .map(|rec| postcard::from_bytes(&rec.key).expect("u32 decodes"))
            .collect();
        keys.sort_unstable();
        let mut expected = vec![heard, gained];
        expected.sort_unstable();
        assert_eq!(keys, expected);
        assert!(read.departed.is_empty(), "nothing departed");
        assert!(unheard.is_empty(), "nothing left unread");
        assert!(
            matches!(audience, Audience::Owners(Some(sent)) if Arc::ptr_eq(&sent, &three)),
            "the send goes under the latest view"
        );
        assert_eq!(disk_reads(&snapshotter), 2);
        cluster.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
