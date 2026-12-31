//! The fan-out's pure rules and its sends over real meshes. The grouping logic
//! is pure and mesh-free; its test stands for `fan_out_to_owners`'s routing.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::*;
use crate::hlc::Hlc;
use crate::ownership::OwnershipView;
use crate::store::crdt::{PnCounter, PnCounterResolver, WriterId};

/// Mirrors `store::bucket_of`'s formula so a test can compute which
/// anti-entropy bucket a key lands in without that private function.
fn bucket_of_u32(key: u32) -> u16 {
    let bytes = postcard::to_stdvec(&key).expect("a u32 key always postcard-encodes");
    let bucket = xxhash_rust::xxh3::xxh3_64(&bytes) & (crate::store::BUCKET_COUNT as u64 - 1);
    u16::try_from(bucket).expect("masked to BUCKET_COUNT - 1, always fits in u16")
}

/// A `WireRecord` for `key`, its own postcard-encoded bytes as `key`.
fn wire_record_for_u32(key: u32) -> WireRecord {
    WireRecord {
        key: postcard::to_stdvec(&key)
            .expect("a u32 key always postcard-encodes")
            .into(),
        value: Some(Bytes::from_static(b"\x01v")),
        ver: Hlc {
            wall_ms: 1,
            logical: 0,
            node: NodeId::from(1),
        },
        expires_at_ms: None,
    }
}

/// `group_by_owner_set`'s grouping is a pure function of an
/// `OwnershipView` and a record list, with no `Mesh` or live cluster
/// involved: this is `fan_out_to_owners`'s own test, and the
/// pinned guarantee that an owner's write fans out only to the
/// bucket's other owners, never to every live peer.
#[test]
fn insert_on_an_owner_fans_out_only_to_the_bucket_other_owners_not_every_live_peer() {
    let self_node = NodeId::from(1);
    let eligible: Vec<NodeId> = (1..=5u64).map(NodeId::from).collect();
    let k = std::num::NonZeroU8::new(2).expect("nonzero");
    let view = OwnershipView::compute(self_node, eligible.clone(), k);

    // Two keys in different buckets, so their owner sets can differ.
    let key_a = 0u32;
    let key_b = (1u32..100_000)
        .find(|&k| bucket_of_u32(k) != bucket_of_u32(key_a))
        .expect("a second, distinct bucket is found quickly");

    let groups = group_by_owner_set(
        &view,
        self_node,
        vec![wire_record_for_u32(key_a), wire_record_for_u32(key_b)],
    );

    let mut total = 0usize;
    for OwnerGroup { owners, records } in &groups {
        assert!(
            !owners.contains(&self_node),
            "self is never its own fan-out target"
        );
        assert!(
            owners.len() < eligible.len(),
            "a group's peer set is never every eligible/live node, only a bucket's other \
             owners: {owners:?}"
        );
        for rec in records {
            let part = PartId::of_key(&rec.key);
            let mut expected: Vec<NodeId> = view
                .owners_of(part)
                .iter()
                .copied()
                .filter(|&n| n != self_node)
                .collect();
            expected.sort_unstable();
            assert_eq!(
                owners, &expected,
                "a record's group is exactly its bucket's live owners minus self"
            );
        }
        total += records.len();
    }
    assert_eq!(total, 2, "every record lands in exactly one group");
}

#[test]
fn group_by_owner_set_coalesces_records_sharing_the_same_owner_set() {
    let self_node = NodeId::from(1);
    // A single eligible peer besides self, so every bucket's owner set
    // minus self is either empty (self is sole owner) or exactly that
    // one peer: every non-empty group is the same peer set.
    let eligible = vec![self_node, NodeId::from(2)];
    let k = std::num::NonZeroU8::new(1).expect("nonzero");
    let view = OwnershipView::compute(self_node, eligible, k);

    let records: Vec<WireRecord> = (0u32..50).map(wire_record_for_u32).collect();
    let groups = group_by_owner_set(&view, self_node, records.clone());

    let non_empty_groups: Vec<_> = groups.iter().filter(|g| !g.owners.is_empty()).collect();
    assert!(
        non_empty_groups.len() <= 1,
        "with only one other eligible node, every non-empty group is the same one peer set: \
         {non_empty_groups:?}"
    );
    let total: usize = groups.iter().map(|g| g.records.len()).sum();
    assert_eq!(
        total,
        records.len(),
        "no record is lost or duplicated by grouping"
    );
}

#[test]
fn a_merging_cache_ships_values_only_to_a_peer_that_folds_them() {
    assert!(invalidation_ships_values(
        true,
        wire::PROTOCOL_INVALIDATION_FOLD
    ));
    assert!(invalidation_ships_values(true, wire::PROTOCOL_VERSION));
    assert!(
        !invalidation_ships_values(true, wire::PROTOCOL_INVALIDATION_FOLD - 1),
        "a peer older than the fold protocol gets an invalidation"
    );
    assert!(!invalidation_ships_values(true, wire::MIN_PROTOCOL_VERSION));
    assert!(!invalidation_ships_values(true, 0));
}

#[test]
fn a_cache_whose_resolver_does_not_merge_ships_no_value_to_any_peer() {
    for protocol in [
        0,
        wire::MIN_PROTOCOL_VERSION,
        wire::PROTOCOL_INVALIDATION_FOLD - 1,
        wire::PROTOCOL_INVALIDATION_FOLD,
        wire::PROTOCOL_VERSION,
        wire::PROTOCOL_VERSION + 1,
    ] {
        assert!(
            !invalidation_ships_values(false, protocol),
            "protocol {protocol}"
        );
    }
}

#[test]
fn a_peer_newer_than_this_build_still_folds() {
    assert!(invalidation_ships_values(true, wire::PROTOCOL_VERSION + 1));
}

#[test]
fn a_folding_peer_gets_live_records_as_replicates_and_tombstones_as_invalidations() {
    let live_one = wire_record_for_u32(1);
    let live_two = wire_record_for_u32(2);
    let removed = WireRecord {
        value: None,
        ..wire_record_for_u32(3)
    };
    let cache = SmolStr::new("c");

    let msgs = fold_msgs(
        &cache,
        vec![live_one.clone(), removed.clone(), live_two.clone()],
    );

    assert_eq!(
        msgs,
        vec![
            Msg::ReplicateBatch {
                cache: cache.clone(),
                recs: vec![live_one, live_two],
            },
            Msg::Invalidate {
                cache,
                key: removed.key,
                ver: removed.ver,
            },
        ]
    );
}

#[test]
fn a_lone_live_record_travels_as_a_plain_replicate() {
    let rec = wire_record_for_u32(1);
    let cache = SmolStr::new("c");
    assert_eq!(
        fold_msgs(&cache, vec![rec.clone()]),
        vec![Msg::Replicate { cache, rec }]
    );
}

/// A record whose frame would pass `MAX_FRAME` cannot encode, and no
/// anti-entropy repairs an `Invalidation` cache, so it travels as an
/// invalidation that drops the holder's stale copy.
#[test]
fn a_record_too_large_for_a_frame_travels_as_an_invalidation() {
    let cache = SmolStr::new("c");
    let sized = |key: u32, over: usize| {
        let rec = wire_record_for_u32(key);
        let base = wire::replicate_frame_len(cache.len(), rec.key.len(), 0);
        WireRecord {
            value: Some(Bytes::from(vec![0u8; wire::MAX_FRAME - base + over])),
            ..rec
        }
    };
    let fits = sized(1, 0);
    let too_large = sized(2, 1);

    let msgs = fold_msgs(&cache, vec![fits.clone(), too_large.clone()]);

    assert_eq!(
        msgs,
        vec![
            Msg::Replicate {
                cache: cache.clone(),
                rec: fits,
            },
            Msg::Invalidate {
                cache,
                key: too_large.key,
                ver: too_large.ver,
            },
        ]
    );
    assert_eq!(
        encode_frames(msgs.clone()).0.len(),
        msgs.len(),
        "every message encodes, so none is dropped"
    );
}

fn sends_for(
    merges: bool,
    peers: &[(u64, u16)],
    records: Vec<WireRecord>,
) -> Vec<InvalidationSend> {
    let peers: Vec<(NodeId, u16)> = peers
        .iter()
        .map(|&(node, protocol)| (NodeId::from(node), protocol))
        .collect();
    invalidation_sends(merges, &peers, &SmolStr::new("c"), records)
}

#[test]
fn a_merging_cache_sends_an_older_peer_invalidations_and_a_current_peer_its_records() {
    let live = wire_record_for_u32(1);
    let removed = WireRecord {
        value: None,
        ..wire_record_for_u32(2)
    };
    let records = vec![live.clone(), removed.clone()];
    let cache = SmolStr::new("c");
    let old = wire::PROTOCOL_INVALIDATION_FOLD - 1;
    let current = wire::PROTOCOL_INVALIDATION_FOLD;

    let sends = sends_for(true, &[(1, old), (2, current), (3, old)], records.clone());

    assert_eq!(
        sends,
        vec![
            InvalidationSend {
                peers: vec![NodeId::from(2)],
                msgs: fold_msgs(&cache, records.clone()),
            },
            InvalidationSend {
                peers: vec![NodeId::from(1), NodeId::from(3)],
                msgs: invalidations(&cache, records),
            },
        ]
    );
    assert!(
        matches!(&sends[0].msgs[0], Msg::Replicate { rec, .. } if *rec == live),
        "the current peer receives the live record's value"
    );
    assert!(
        sends[1]
            .msgs
            .iter()
            .all(|msg| matches!(msg, Msg::Invalidate { .. })),
        "the older peer receives no value, a live record included"
    );
    assert!(matches!(&sends[1].msgs[1], Msg::Invalidate { key, .. } if *key == removed.key));
}

#[test]
fn a_cache_whose_resolver_does_not_merge_sends_every_peer_invalidations() {
    let records: Vec<WireRecord> = (0u32..2).map(wire_record_for_u32).collect();
    let cache = SmolStr::new("c");
    let sends = sends_for(
        false,
        &[
            (1, wire::PROTOCOL_INVALIDATION_FOLD - 1),
            (2, wire::PROTOCOL_VERSION),
        ],
        records.clone(),
    );
    assert_eq!(
        sends,
        vec![InvalidationSend {
            peers: vec![NodeId::from(1), NodeId::from(2)],
            msgs: invalidations(&cache, records),
        }]
    );
}

#[test]
fn a_send_set_with_no_peer_is_left_out() {
    let records = vec![wire_record_for_u32(1)];
    assert_eq!(sends_for(true, &[], records.clone()), Vec::new());
    let only_current = sends_for(true, &[(1, wire::PROTOCOL_VERSION)], records);
    assert_eq!(only_current.len(), 1);
    assert_eq!(only_current[0].peers, vec![NodeId::from(1)]);
}

#[test]
fn invalidations_name_each_records_key_and_version() {
    let recs: Vec<WireRecord> = (0u32..3).map(wire_record_for_u32).collect();
    let msgs = invalidations(&SmolStr::new("c"), recs.clone());
    assert_eq!(msgs.len(), recs.len());
    for (msg, rec) in msgs.iter().zip(&recs) {
        assert_eq!(
            msg,
            &Msg::Invalidate {
                cache: SmolStr::new("c"),
                key: rec.key.clone(),
                ver: rec.ver,
            }
        );
    }
}

fn departed_for(keys: impl IntoIterator<Item = u32>) -> Vec<WireRecord> {
    keys.into_iter()
        .map(|key| WireRecord {
            value: None,
            ..wire_record_for_u32(key)
        })
        .collect()
}

fn nodes(ids: &[u64]) -> Vec<NodeId> {
    ids.iter().copied().map(NodeId::from).collect()
}

#[test]
fn departed_frames_encode_one_invalidate_per_departed_record() {
    let departed = departed_for(0..3);
    let msgs = invalidations(&SmolStr::new("c"), departed.clone());
    let frames = encode_frames(msgs.clone()).0;
    assert_eq!(frames.len(), departed.len(), "every departed write encodes");
    for (msg, rec) in msgs.iter().zip(&departed) {
        assert!(matches!(
            msg,
            Msg::Invalidate { key, ver, .. } if *key == rec.key && *ver == rec.ver
        ));
    }
}

#[test]
fn an_invalidation_or_replicated_cache_invalidates_every_peer_drop_oldest() {
    let departed = departed_for(0..2);
    for mode in [Mode::Invalidation, Mode::Replicated] {
        assert_eq!(
            plan_departed_sends(
                mode,
                &nodes(&[2, 3]),
                None,
                NodeId::from(1),
                false,
                departed.clone()
            ),
            vec![DepartedSend {
                targets: nodes(&[2, 3]),
                records: departed.clone(),
            }],
            "{mode:?}"
        );
    }
}

#[test]
fn nothing_departed_or_nobody_to_tell_plans_no_send() {
    for mode in [Mode::Invalidation, Mode::Replicated, Mode::Local] {
        assert!(
            plan_departed_sends(mode, &nodes(&[2]), None, NodeId::from(1), false, Vec::new())
                .is_empty(),
            "{mode:?}: no departed write"
        );
        assert!(
            plan_departed_sends(mode, &[], None, NodeId::from(1), false, departed_for(0..1))
                .is_empty(),
            "{mode:?}: no peer"
        );
    }
    assert!(
        plan_departed_sends(
            Mode::Local,
            &nodes(&[2]),
            None,
            NodeId::from(1),
            false,
            departed_for(0..1)
        )
        .is_empty(),
        "a local cache has no peers to invalidate"
    );
}

#[test]
fn distributed_departed_writes_group_by_the_part_other_owners_and_await() {
    let self_node = NodeId::from(1);
    let eligible: Vec<NodeId> = (1..=5u64).map(NodeId::from).collect();
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let view = OwnershipView::compute(self_node, eligible, owners);
    let departed = departed_for(0..40);

    let plan = plan_departed_sends(
        Mode::Distributed { owners },
        &[],
        Some(&view),
        self_node,
        false,
        departed.clone(),
    );

    let expected: Vec<OwnerGroup> = group_by_owner_set(&view, self_node, departed.clone())
        .into_iter()
        .filter(|group| !group.owners.is_empty())
        .collect();
    assert!(!expected.is_empty(), "some part has another owner");
    assert_eq!(plan.len(), expected.len());
    for (send, group) in plan.iter().zip(&expected) {
        assert_eq!(send.targets, group.owners);
        assert_eq!(send.records, group.records);
        assert!(!send.targets.contains(&self_node));
    }
    let sent: usize = plan.iter().map(|send| send.records.len()).sum();
    let sole_owned = departed
        .iter()
        .filter(|rec| {
            view.owners_of(PartId::of_key(&rec.key))
                .iter()
                .all(|&n| n == self_node)
        })
        .count();
    assert_eq!(
        sent + sole_owned,
        departed.len(),
        "a part this node solely owns has nobody to tell"
    );
}

#[test]
fn distributed_departed_writes_without_a_view_plan_no_send() {
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let plan = plan_departed_sends(
        Mode::Distributed { owners },
        &nodes(&[2]),
        None,
        NodeId::from(1),
        false,
        departed_for(0..3),
    );
    assert_eq!(plan, Vec::new(), "no view names no owner");
}

#[test]
fn a_merging_cache_plans_no_departed_send_in_any_mode() {
    let self_node = NodeId::from(1);
    let eligible: Vec<NodeId> = (1..=5u64).map(NodeId::from).collect();
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let view = OwnershipView::compute(self_node, eligible, owners);
    for mode in [
        Mode::Local,
        Mode::Invalidation,
        Mode::Replicated,
        Mode::Distributed { owners },
    ] {
        for merges in [false, true] {
            let plan =
                plan_departed_sends(mode, &nodes(&[2, 3]), Some(&view), self_node, merges, {
                    departed_for(0..40)
                });
            assert_eq!(
                plan.is_empty(),
                merges || matches!(mode, Mode::Local),
                "{mode:?}, merges = {merges}: a merging resolver's peers keep their merged copy"
            );
        }
    }
}

/// A counter shard in `mode` on the clock `clock` reads.
fn counter_shard(
    mode: Mode,
    node: u64,
    max_capacity: u64,
    clock: &Arc<AtomicU64>,
) -> Shard<u32, PnCounter> {
    let reader = Arc::clone(clock);
    Shard::<u32, PnCounter>::new(
        SmolStr::new("c"),
        mode,
        NodeId::from(node),
        max_capacity,
        None,
        None,
    )
    .with_resolver(Arc::new(PnCounterResolver))
    .with_clock(Arc::new(move || reader.load(Ordering::SeqCst)))
}

fn delta(node: u64, by: u64) -> PnCounter {
    PnCounter::local_delta(WriterId::new(NodeId::from(node), 1), by)
}

/// The writes `shard` queued, newest per key, as `fan_out_batch` drains them.
fn queued_writes(shard: &Shard<u32, PnCounter>) -> Vec<(u32, Hlc)> {
    newest_per_key(
        shard
            .fan_out_queue()
            .drain()
            .into_iter()
            .map(|item| match item {
                FanOutItem::Applied(key, ver) => (key, ver),
                FanOutItem::Forward(_)
                | FanOutItem::Relay(_)
                | FanOutItem::Resend(_)
                | FanOutItem::HandOff(..) => {
                    unreachable!("a local write queues as applied")
                }
            })
            .collect(),
    )
}

/// Seeds `peer` with counters for keys 1 and 2, written by node 2, then
/// moves the clock on, so a later write at the writer is the newer version.
async fn peer_holds_counters(peer: &Shard<u32, PnCounter>, clock: &Arc<AtomicU64>) {
    for key in [1, 2] {
        peer.merge(key, delta(2, 1_000)).await.expect("merge");
    }
    let _ = peer.fan_out_queue().drain();
    clock.fetch_add(10, Ordering::SeqCst);
}

/// Delivers `plan` to `peer` as the mesh would, on the receive path.
async fn deliver(plan: &[DepartedSend], peer: &Shard<u32, PnCounter>) {
    for send in plan {
        for rec in &send.records {
            ShardOps::invalidate(peer, rec.key.clone(), rec.ver).await;
        }
    }
}

/// How many of keys 1 and 2 `peer` still reads as a counter at 1,000.
async fn counters_kept(peer: &Shard<u32, PnCounter>) -> usize {
    let mut kept = 0;
    for key in [1, 2] {
        kept += usize::from(peer.get(&key).await.map(|c| c.value()) == Some(1_000));
    }
    kept
}

/// Departs a write of `writer` (the `departed` carriers), plans it in
/// `mode` for the merging resolver and delivers the plan to `peer`: the
/// peer keeps both counters. The same carriers planned for a resolver
/// that does not merge drop the peer's copy of the departed key.
async fn assert_departed_spares_peer(
    mode: Mode,
    writer: &Shard<u32, PnCounter>,
    peer: &Shard<u32, PnCounter>,
    departed: Vec<WireRecord>,
) {
    assert!(!departed.is_empty(), "the scenario departs a write");
    assert!(writer.merges());
    let plan = plan_departed_sends(
        mode,
        &nodes(&[2]),
        None,
        NodeId::from(1),
        writer.merges(),
        departed.clone(),
    );
    assert!(plan.is_empty(), "{mode:?}: nothing is sent");
    deliver(&plan, peer).await;
    assert_eq!(counters_kept(peer).await, 2, "{mode:?}");

    let lww = plan_departed_sends(mode, &nodes(&[2]), None, NodeId::from(1), false, departed);
    deliver(&lww, peer).await;
    assert!(
        counters_kept(peer).await < 2,
        "{mode:?}: the same carrier drops a peer's copy where the resolver does not merge"
    );
}

#[tokio::test]
async fn an_evicted_merging_write_leaves_the_peers_counter_alone_in_invalidation() {
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let writer = counter_shard(Mode::Invalidation, 1, 1, &clock);
    let peer = counter_shard(Mode::Invalidation, 2, u64::MAX, &clock);
    peer_holds_counters(&peer, &clock).await;
    writer.merge(1, delta(1, 5)).await.expect("merge");
    writer.merge(2, delta(1, 5)).await.expect("merge");
    assert_eq!(writer.entry_count().await, 1, "one counter fits");

    let fan = writer.fan_out_records(&queued_writes(&writer)).await;

    assert_departed_spares_peer(Mode::Invalidation, &writer, &peer, fan.departed).await;
}

#[tokio::test]
async fn a_swept_merging_write_leaves_the_peers_counter_alone_in_replicated() {
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let writer = counter_shard(Mode::Replicated, 1, u64::MAX, &clock);
    let peer = counter_shard(Mode::Replicated, 2, u64::MAX, &clock);
    peer_holds_counters(&peer, &clock).await;
    for key in [1, 2] {
        writer
            .merge_with_ttl(key, delta(1, 5), Duration::from_millis(50))
            .await
            .expect("merge");
    }
    let queued = queued_writes(&writer);
    clock.fetch_add(100, Ordering::SeqCst);
    ShardOps::run_pending_tasks(&writer).await;

    let fan = writer.fan_out_records(&queued).await;

    assert!(
        fan.records.is_empty(),
        "a merging sweep keeps no tombstone, so both writes depart"
    );
    assert_departed_spares_peer(Mode::Replicated, &writer, &peer, fan.departed).await;
}

#[tokio::test]
async fn a_released_merging_write_leaves_the_owners_counter_alone_in_distributed() {
    let self_node = NodeId::from(1);
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let view = OwnershipView::compute(self_node, (1..=3u64).map(NodeId::from).collect(), owners);
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let peer = counter_shard(Mode::Replicated, 2, u64::MAX, &clock);
    peer_holds_counters(&peer, &clock).await;
    let departed = |keys: [u32; 2]| -> Vec<WireRecord> {
        keys.into_iter()
            .map(|key| WireRecord {
                key: encode_key(&key).expect("key"),
                value: None,
                ver: Hlc {
                    wall_ms: 1_000_100,
                    logical: 0,
                    node: self_node,
                },
                expires_at_ms: None,
            })
            .collect()
    };
    let carriers = departed([1, 2]);

    let merging = plan_departed_sends(
        Mode::Distributed { owners },
        &[],
        Some(&view),
        self_node,
        true,
        carriers.clone(),
    );
    assert!(
        merging.is_empty(),
        "a part's other owners keep their counter"
    );
    deliver(&merging, &peer).await;
    assert_eq!(counters_kept(&peer).await, 2);

    let lww = plan_departed_sends(
        Mode::Distributed { owners },
        &[],
        Some(&view),
        self_node,
        false,
        carriers,
    );
    assert!(
        !lww.is_empty(),
        "the same carriers go out where the resolver does not merge"
    );
}

/// `encode_frames_for` at every send site, against a real mesh whose
/// peers never connect: a message that does not encode reaches none of
/// the peers it was for, so each is marked dirty and the drop counted.
#[cfg(not(feature = "sim"))]
mod encode_failures {
    use super::*;
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};
    use crate::wire::{MAX_FRAME, PROTOCOL_VERSION};

    const SELF: u64 = 1;
    const PEER: u64 = 2;
    const OTHER: u64 = 3;

    /// A mesh on node 1 with peers 2 and 3 in its table, neither
    /// reachable.
    async fn mesh_with_peers() -> Mesh {
        let (mesh, _inbound) =
            spawn_mesh(NodeId::from(SELF), Arc::new(BucketPullHandler::default())).await;
        let unreachable = "127.0.0.1:1".parse().expect("valid addr");
        mesh.update_peers(vec![
            peer_at(NodeId::from(PEER), unreachable),
            peer_at(NodeId::from(OTHER), unreachable),
        ]);
        mesh
    }

    /// The value of `sundog_backlog_dropped_total` per peer. A snapshot
    /// reads the counters out, so a test takes one.
    fn backlog_dropped(
        snapshotter: &metrics_util::debugging::Snapshotter,
    ) -> std::collections::HashMap<NodeId, u64> {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "sundog_backlog_dropped_total")
            .filter_map(|(key, _, _, value)| {
                let peer = key
                    .key()
                    .labels()
                    .find(|label| label.key() == "peer")
                    .map(|label| label.value().to_owned())?;
                let peer = [PEER, OTHER]
                    .into_iter()
                    .map(NodeId::from)
                    .find(|node| node.to_string() == peer)?;
                match value {
                    metrics_util::debugging::DebugValue::Counter(n) => Some((peer, n)),
                    _ => None,
                }
            })
            .collect()
    }

    /// A record whose value cannot fit a frame.
    fn too_large_value(key: u32) -> WireRecord {
        WireRecord {
            value: Some(Bytes::from(vec![0u8; MAX_FRAME + 1])),
            ..wire_record_for_u32(key)
        }
    }

    /// A tombstone whose key cannot fit a frame, so its invalidation
    /// does not encode.
    fn too_large_key(key: u32) -> WireRecord {
        WireRecord {
            key: Bytes::from(vec![0u8; MAX_FRAME + 1]),
            value: None,
            ..wire_record_for_u32(key)
        }
    }

    fn assert_peer_marked_and_counted(
        mesh: &Mesh,
        snapshotter: &metrics_util::debugging::Snapshotter,
        peer: u64,
        dropped: u64,
    ) {
        assert_eq!(mesh.take_dirty_peers(), vec![NodeId::from(peer)]);
        assert_eq!(
            backlog_dropped(snapshotter),
            std::collections::HashMap::from([(NodeId::from(peer), dropped)])
        );
    }

    #[tokio::test]
    async fn encode_frames_for_drops_an_unencodable_message_and_marks_every_target_dirty() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_peers().await;
        let peers = [NodeId::from(PEER), NodeId::from(OTHER)];
        let msgs = batch_replicate(
            &SmolStr::new("c"),
            vec![
                too_large_value(1),
                wire_record_for_u32(2),
                too_large_value(3),
            ],
        );
        let sent = msgs.len();

        let frames = encode_frames_for(&mesh, &peers, msgs);

        assert_eq!(sent, 3, "the three records travel as three messages");
        assert_eq!(frames.len(), 1, "only the message that fits is framed");
        let mut dirty = mesh.take_dirty_peers();
        dirty.sort();
        assert_eq!(dirty, peers.to_vec(), "every target is marked");
        assert_eq!(
            backlog_dropped(&snapshotter),
            std::collections::HashMap::from([(NodeId::from(PEER), 2), (NodeId::from(OTHER), 2)]),
            "each target counts both unencodable messages"
        );
    }

    #[tokio::test]
    async fn encode_frames_for_marks_and_counts_nothing_when_every_message_encodes() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_peers().await;

        let frames = encode_frames_for(
            &mesh,
            &[NodeId::from(PEER)],
            batch_replicate(&SmolStr::new("c"), vec![wire_record_for_u32(1)]),
        );

        assert_eq!(frames.len(), 1);
        assert_eq!(mesh.take_dirty_peers(), Vec::<NodeId>::new());
        assert!(backlog_dropped(&snapshotter).is_empty());
    }

    #[tokio::test]
    async fn a_distributed_fan_out_marks_the_owner_when_a_forwarded_record_does_not_encode() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_peers().await;
        let self_node = NodeId::from(SELF);
        let view = OwnershipView::compute(
            self_node,
            vec![self_node, NodeId::from(PEER)],
            std::num::NonZeroU8::new(2).expect("nonzero"),
        );

        fan_out_to_owners(
            &mesh,
            &SmolStr::new("c"),
            &view,
            self_node,
            Outgoing {
                records: vec![too_large_value(1)],
                ..Outgoing::default()
            },
            SendBudget::Idle(Duration::from_secs(10)),
        )
        .await;

        assert_peer_marked_and_counted(&mesh, &snapshotter, PEER, 1);
    }

    #[tokio::test]
    async fn an_invalidation_broadcast_marks_the_peer_when_an_invalidation_does_not_encode() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_peers().await;

        broadcast_invalidation(
            &mesh,
            &[(NodeId::from(PEER), PROTOCOL_VERSION)],
            false,
            &SmolStr::new("c"),
            vec![too_large_key(1)],
        );

        assert_peer_marked_and_counted(&mesh, &snapshotter, PEER, 1);
    }

    #[tokio::test]
    async fn a_replicate_broadcast_marks_every_live_peer_when_a_record_does_not_encode() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_peers().await;

        broadcast_replicate(
            &mesh,
            &[NodeId::from(PEER), NodeId::from(OTHER)],
            &SmolStr::new("c"),
            vec![too_large_value(1)],
        );

        let mut dirty = mesh.take_dirty_peers();
        dirty.sort();
        assert_eq!(dirty, vec![NodeId::from(PEER), NodeId::from(OTHER)]);
        assert_eq!(
            backlog_dropped(&snapshotter),
            std::collections::HashMap::from([(NodeId::from(PEER), 1), (NodeId::from(OTHER), 1)])
        );
    }

    #[tokio::test]
    async fn a_departed_send_marks_its_targets_when_an_invalidation_does_not_encode() {
        for awaiting in [false, true] {
            let recorder = metrics_util::debugging::DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            let _guard = metrics::set_default_local_recorder(&recorder);
            let mesh = mesh_with_peers().await;
            let plan = vec![DepartedSend {
                targets: vec![NodeId::from(PEER)],
                records: vec![too_large_key(1)],
            }];

            if awaiting {
                let self_node = NodeId::from(SELF);
                let view = OwnershipView::compute(
                    self_node,
                    vec![self_node, NodeId::from(PEER)],
                    std::num::NonZeroU8::new(2).expect("nonzero"),
                );
                fan_out_to_owners(
                    &mesh,
                    &SmolStr::new("c"),
                    &view,
                    self_node,
                    Outgoing {
                        departed: plan,
                        ..Outgoing::default()
                    },
                    SendBudget::Idle(Duration::from_secs(10)),
                )
                .await;
            } else {
                send_departed(&mesh, &SmolStr::new("c"), plan);
            }

            assert_peer_marked_and_counted(&mesh, &snapshotter, PEER, 1);
        }
    }
}

/// Owners that stay live in the peer table but take no frame, under
/// `fan_out_stall_timeout`. Real loopback meshes, which the `sim`
/// transport cannot serve.
#[cfg(not(feature = "sim"))]
mod stalls {
    use super::*;
    use crate::config::ClusterConfig;
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};
    use crate::net::{InboundMsg, Mesh};
    use tokio::sync::mpsc;

    const SELF: u64 = 1;
    // The highest id, so an owner-at-a-time send would reach it last.
    const HEALTHY: u64 = 4;
    const STALLED: u64 = 2;
    const ALSO_STALLED: u64 = 3;

    /// Each counter's total over its series. A snapshot reads the
    /// counters out, so a test takes one.
    fn counter_totals(
        snapshotter: &metrics_util::debugging::Snapshotter,
    ) -> std::collections::HashMap<String, u64> {
        let mut totals = std::collections::HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            if let metrics_util::debugging::DebugValue::Counter(n) = value {
                *totals.entry(key.key().name().to_string()).or_default() += n;
            }
        }
        totals
    }

    /// A record whose part `view` hands exactly `owners`.
    fn owned_by(view: &OwnershipView, owners: &[u64]) -> WireRecord {
        let mut wanted: Vec<NodeId> = owners.iter().copied().map(NodeId::from).collect();
        wanted.sort_unstable();
        (0u32..100_000)
            .map(wire_record_for_u32)
            .find(|rec| {
                let mut got = view.owners_of(PartId::of_key(&rec.key)).to_vec();
                got.sort_unstable();
                got == wanted
            })
            .expect("every owner pair holds some part")
    }

    /// The four-node view every test here decides under: two owners per
    /// part.
    fn four_node_view() -> OwnershipView {
        OwnershipView::compute(
            NodeId::from(SELF),
            (SELF..=HEALTHY).map(NodeId::from).collect(),
            std::num::NonZeroU8::new(2).expect("nonzero"),
        )
    }

    /// A one-slot-outbox mesh on node 1 whose peer 4 reads and whose
    /// peers 2 and 3 never take a frame, their one slot already taken;
    /// with peer 4's mesh and its inbound queue.
    async fn mesh_with_two_stalled_owners() -> (Mesh, Mesh, mpsc::Receiver<InboundMsg>) {
        let handler = || Arc::new(BucketPullHandler::default());
        let (healthy, healthy_inbound) = spawn_mesh(NodeId::from(HEALTHY), handler()).await;
        let config = ClusterConfig {
            outbox_capacity: 1,
            ..ClusterConfig::default()
        };
        let addr = "127.0.0.1:0".parse().expect("valid loopback addr");
        let (mesh, _inbound) = Mesh::spawn(addr, NodeId::from(SELF), 1, &config, handler())
            .await
            .expect("bind loopback");
        let unreachable = "127.0.0.1:1".parse().expect("valid addr");
        mesh.update_peers(vec![
            peer_at(NodeId::from(HEALTHY), healthy.local_addr()),
            peer_at(NodeId::from(STALLED), unreachable),
            peer_at(NodeId::from(ALSO_STALLED), unreachable),
        ]);
        for peer in [STALLED, ALSO_STALLED, HEALTHY] {
            mesh.send(
                NodeId::from(peer),
                MsgClass::Replicate,
                Msg::Replicate {
                    cache: SmolStr::new("c"),
                    rec: wire_record_for_u32(0),
                },
            );
        }
        // The healthy owner's link is up before any test times a send.
        let mut healthy_inbound = healthy_inbound;
        next_matching(&mut healthy_inbound, |msg| {
            matches!(msg, Msg::Replicate { .. })
        })
        .await;
        (mesh, healthy, healthy_inbound)
    }

    /// The first message from `inbound` that `wanted` accepts, within
    /// five seconds.
    async fn next_matching(
        inbound: &mut mpsc::Receiver<InboundMsg>,
        wanted: impl Fn(&Msg) -> bool,
    ) -> Msg {
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), inbound.recv())
                .await
                .expect("the healthy owner hears within five seconds")
                .expect("the healthy owner's inbound stays open")
                .msg;
            if wanted(&msg) {
                return msg;
            }
        }
    }

    /// Pins the fan-out bound end to end at the owner layer: the healthy
    /// owner's frames go out while the stalled owners hold theirs, the
    /// batch ends at its stall timeout, and only the forwarded write
    /// that reached no owner and that this node does not store is lost.
    #[tokio::test]
    async fn a_stalled_owner_holds_neither_a_healthy_owner_nor_the_batch_past_its_timeout() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let (mesh, healthy, mut healthy_inbound) = mesh_with_two_stalled_owners().await;
        let view = four_node_view();
        // Forwarded to both stalled owners: lost.
        let lost = owned_by(&view, &[STALLED, ALSO_STALLED]);
        // Stored here, so their stalled co-owners are repaired later.
        let stored = owned_by(&view, &[SELF, STALLED]);
        let also_stored = owned_by(&view, &[SELF, ALSO_STALLED]);
        // Forwarded, and one of its owners takes it.
        let reached = owned_by(&view, &[HEALTHY, STALLED]);
        let stall_timeout = Duration::from_secs(1);

        let cache = SmolStr::new("c");
        let started = tokio::time::Instant::now();
        let reached_key = reached.key.clone();
        let (sent, healthy_got_it) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(5),
                fan_out_to_owners(
                    &mesh,
                    &cache,
                    &view,
                    NodeId::from(SELF),
                    Outgoing {
                        records: vec![lost, stored, also_stored, reached],
                        ..Outgoing::default()
                    },
                    SendBudget::Idle(stall_timeout),
                ),
            ),
            async {
                next_matching(&mut healthy_inbound, |msg| {
                    matches!(msg, Msg::ForwardBatch { recs, .. }
                        if recs.iter().any(|rec| rec.key == reached_key))
                })
                .await;
                started.elapsed()
            },
        );
        let took = started.elapsed();
        sent.expect("the batch ends at its stall timeout, not never");
        assert!(
            healthy_got_it < stall_timeout,
            "the healthy owner's frame goes out while the stalled owners wait: \
             {healthy_got_it:?}"
        );
        assert!(
            took >= stall_timeout && took < stall_timeout + Duration::from_secs(3),
            "the batch ends at its stall timeout: {took:?}"
        );
        let totals = counter_totals(&snapshotter);
        assert_eq!(
            totals.get("sundog_fan_out_lost_writes_total"),
            Some(&1),
            "only the write forwarded to two stalled owners is lost, not the two stored here"
        );
        assert_eq!(
            totals.get("sundog_fan_out_stalls_total"),
            Some(&2),
            "each stalled owner latches once"
        );
        let mut dirty = mesh.take_dirty_peers();
        dirty.sort();
        assert_eq!(
            dirty,
            vec![NodeId::from(STALLED), NodeId::from(ALSO_STALLED)],
            "each stalled owner is marked for anti-entropy; the healthy one is not"
        );
        healthy.shutdown().await;
    }

    /// A batch's records and its departed writes' invalidations go to
    /// each owner in one send, every owner at once, so two owners that
    /// take nothing hold the batch for one stall timeout, not one each.
    /// An invalidation an owner missed is a lost write: that owner keeps
    /// the older value, and anti-entropy hands it back.
    #[tokio::test]
    async fn records_and_departed_writes_wait_on_every_stalled_owner_at_once() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let (mesh, healthy, mut healthy_inbound) = mesh_with_two_stalled_owners().await;
        let view = four_node_view();
        let stored = owned_by(&view, &[SELF, STALLED]);
        let shared = owned_by(&view, &[SELF, HEALTHY]);
        let departed = vec![
            DepartedSend {
                targets: vec![NodeId::from(ALSO_STALLED), NodeId::from(HEALTHY)],
                records: vec![wire_record_for_u32(5)],
            },
            DepartedSend {
                targets: vec![NodeId::from(STALLED)],
                records: vec![wire_record_for_u32(6)],
            },
        ];
        // Two stalled owners in sequence would take twice this.
        let stall_timeout = Duration::from_secs(2);

        let started = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(5),
            fan_out_to_owners(
                &mesh,
                &SmolStr::new("c"),
                &view,
                NodeId::from(SELF),
                Outgoing {
                    records: vec![stored, shared.clone()],
                    departed,
                    ..Outgoing::default()
                },
                SendBudget::Idle(stall_timeout),
            ),
        )
        .await
        .expect("the batch ends at its stall timeout, not never");
        let took = started.elapsed();
        assert!(
            took >= stall_timeout && took < stall_timeout * 3 / 2,
            "both stalled owners are waited on at once: {took:?}"
        );
        let first = next_matching(&mut healthy_inbound, |msg| {
            matches!(msg, Msg::ForwardBatch { .. } | Msg::Invalidate { .. })
        })
        .await;
        assert!(
            matches!(&first, Msg::ForwardBatch { recs, .. } if recs[0].key == shared.key),
            "an owner gets the batch's records before its invalidations: {first:?}"
        );
        let invalidated = next_matching(&mut healthy_inbound, |msg| {
            matches!(msg, Msg::Invalidate { .. })
        })
        .await;
        assert!(
            matches!(invalidated, Msg::Invalidate { key, .. } if key == wire_record_for_u32(5).key),
            "the healthy co-owner gets its invalidation"
        );
        let totals = counter_totals(&snapshotter);
        assert_eq!(
            totals.get("sundog_fan_out_lost_writes_total"),
            Some(&2),
            "both departed writes missed a stalled co-owner; the stored record is not lost"
        );
        let mut dirty = mesh.take_dirty_peers();
        dirty.sort();
        assert_eq!(
            dirty,
            vec![NodeId::from(STALLED), NodeId::from(ALSO_STALLED)]
        );
        healthy.shutdown().await;
    }
}

/// What a fan-out leaves a forwarding writer waiting for. Real loopback
/// meshes, which the `sim` transport cannot serve.
#[cfg(not(feature = "sim"))]
mod acknowledging {
    use std::num::NonZeroU8;

    use super::*;
    use crate::cluster::test_support::{loopback_config, register_shard, wait_for_peer_count};
    use crate::net::InboundMsg;
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};
    use crate::ownership::{OwnershipTracker, ResidencySet};

    /// The next message `inbound` receives.
    async fn next_message(inbound: &mut tokio::sync::mpsc::Receiver<InboundMsg>) -> Msg {
        tokio::time::timeout(Duration::from_secs(10), inbound.recv())
            .await
            .expect("a message arrives")
            .expect("the mesh is up")
            .msg
    }

    /// The owners of a two-owner view of nodes 1 to 3: node 2 speaks a
    /// protocol without acknowledgements, node 3 this build's.
    #[tokio::test]
    async fn a_fan_out_reports_what_each_forwarded_and_handed_record_waits_for() {
        let (me, old, new) = (NodeId::from(1), NodeId::from(2), NodeId::from(3));
        let (mesh, _inbound) = spawn_mesh(me, Arc::new(BucketPullHandler::default())).await;
        let unreachable = "127.0.0.1:1".parse().expect("valid addr");
        let mut old_peer = peer_at(old, unreachable);
        old_peer.protocol = wire::PROTOCOL_FORWARD_ACK - 1;
        mesh.update_peers(vec![old_peer, peer_at(new, unreachable)]);
        let view =
            OwnershipView::compute(me, vec![me, old, new], NonZeroU8::new(2).expect("nonzero"));
        let key_owned_by = |owners: [NodeId; 2]| {
            (0u32..100_000)
                .map(wire_record_for_u32)
                .find(|rec| {
                    let part = view.owners_of(PartId::of_key(&rec.key));
                    owners.iter().all(|node| part.contains(node))
                })
                .expect("a key with those owners")
        };
        let versioned = |mut rec: WireRecord, wall_ms: u64| {
            rec.ver.wall_ms = wall_ms;
            rec
        };
        let applied = versioned(key_owned_by([old, new]), 1);
        let mixed = versioned(key_owned_by([old, new]), 2);
        let all_old = versioned(key_owned_by([me, old]), 3);
        let handed = versioned(key_owned_by([me, new]), 4);

        let mut awaited = fan_out_to_owners(
            &mesh,
            &SmolStr::new("c"),
            &view,
            me,
            Outgoing {
                records: vec![applied],
                forwards: vec![mixed.clone(), all_old.clone()],
                hand_off: Some(HandOff {
                    records: vec![handed.clone()],
                    wait_until: tokio::time::Instant::now(),
                }),
                ..Outgoing::default()
            },
            SendBudget::Idle(Duration::from_millis(100)),
        )
        .await;
        awaited.sort_unstable_by_key(|(ver, _)| *ver);

        assert_eq!(
            awaited,
            vec![
                (mixed.ver, Awaited::Owners(vec![new])),
                (all_old.ver, Awaited::Owners(vec![me])),
                (handed.ver, Awaited::Owners(vec![new, me])),
            ],
            "an applied record is nobody's to wait for"
        );
        mesh.shutdown().await;
    }

    /// A forward drained once this node is the sole owner of its part is
    /// applied here, answered by this node, and leaves the ledger.
    #[tokio::test]
    async fn a_forward_drained_by_its_new_owner_is_answered_by_this_node() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let name = SmolStr::new("cluster-it-fan-out-self-answer");
        let cluster = Cluster::builder(name.as_str())
            .seeds(std::iter::empty())
            .config(loopback_config())
            .build()
            .await
            .expect("cluster builds");
        let me = cluster.node_id();
        let k = NonZeroU8::new(2).expect("nonzero");
        let (tracker, view_tx) =
            OwnershipTracker::seed(me, &[], &std::collections::HashMap::new(), &name, k);
        let wide = Arc::new(OwnershipView::compute(
            me,
            vec![me, NodeId::from(77), NodeId::from(78)],
            k,
        ));
        view_tx.send(Arc::clone(&wide)).expect("receiver alive");
        let shard =
            Shard::<u32, String>::new(name.clone(), Mode::distributed(), me, u64::MAX, None, None)
                .with_max_clock_skew(Some(Duration::from_secs(1)))
                .with_ownership(tracker, Arc::new(ResidencySet::new()));
        let key = (0u32..100_000)
            .find(|key| !wide.owns(PartId::of_key(&encode_key(key).expect("encodes"))))
            .expect("a key this node does not own");
        shard.insert(key, "v".into()).await.expect("forwarded");
        let items = shard.take_and_retain_for_test();
        assert_eq!(shard.forwards_retained().0, 1);
        view_tx
            .send(Arc::new(OwnershipView::compute(me, vec![me], k)))
            .expect("receiver alive");

        fan_out_batch(&shard, &cluster, &name, Mode::distributed(), items).await;

        assert_eq!(shard.get(&key).await.as_deref(), Some("v"));
        assert_eq!(shard.forwards_retained(), (0, 0));
        let acked: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "sundog_forward_acked_total")
            .map(|(.., value)| match value {
                metrics_util::debugging::DebugValue::Counter(n) => n,
                other => panic!("a counter, got {other:?}"),
            })
            .sum();
        assert_eq!(acked, 1);
        cluster.shutdown().await;
    }

    /// A forward still queued when the task is cancelled is retained by the
    /// final drain before it is sent.
    #[tokio::test]
    async fn the_final_drain_retains_the_forwards_it_takes() {
        let name = SmolStr::new("cluster-it-fan-out-final-drain");
        let cluster = Cluster::builder(name.as_str())
            .seeds(std::iter::empty())
            .config(loopback_config())
            .build()
            .await
            .expect("cluster builds");
        let me = cluster.node_id();
        let k = NonZeroU8::new(2).expect("nonzero");
        let (tracker, view_tx) =
            OwnershipTracker::seed(me, &[], &std::collections::HashMap::new(), &name, k);
        let view = Arc::new(OwnershipView::compute(
            me,
            vec![me, NodeId::from(77), NodeId::from(78)],
            k,
        ));
        view_tx.send(Arc::clone(&view)).expect("receiver alive");
        let shard = Arc::new(
            Shard::<u32, String>::new(name.clone(), Mode::distributed(), me, u64::MAX, None, None)
                .with_max_clock_skew(Some(Duration::from_secs(1)))
                .with_ownership(tracker, Arc::new(ResidencySet::new())),
        );
        let keys = (0u32..100_000)
            .filter(|key| !view.owns(PartId::of_key(&encode_key(key).expect("encodes"))))
            .take(3);
        for key in keys {
            shard.insert(key, "v".into()).await.expect("forwarded");
        }
        assert_eq!(shard.forwards_retained().0, 0, "nothing has taken them");
        let cancel = CancellationToken::new();
        cancel.cancel();

        fan_out_task(
            Arc::clone(&shard),
            cluster.clone(),
            shard.fan_out_queue(),
            name,
            Mode::distributed(),
            cancel,
        )
        .await;

        assert_eq!(shard.fan_out_queue().len(), 0);
        assert_eq!(shard.forwards_retained().0, 3);
        cluster.shutdown().await;
    }

    /// A resend frame goes only to the owners that take one, and each is
    /// still awaited; an owner the peer table does not know gets none.
    #[tokio::test]
    async fn an_old_owner_is_never_sent_a_resend() {
        let (me, old, new) = (NodeId::from(1), NodeId::from(2), NodeId::from(3));
        let (mesh, _inbound) = spawn_mesh(me, Arc::new(BucketPullHandler::default())).await;
        let (old_mesh, mut old_inbound) =
            spawn_mesh(old, Arc::new(BucketPullHandler::default())).await;
        let (new_mesh, mut new_inbound) =
            spawn_mesh(new, Arc::new(BucketPullHandler::default())).await;
        let mut old_peer = peer_at(old, old_mesh.local_addr());
        old_peer.protocol = wire::PROTOCOL_FORWARD_ACK - 1;
        mesh.update_peers(vec![old_peer.clone(), peer_at(new, new_mesh.local_addr())]);
        let view =
            OwnershipView::compute(me, vec![me, old, new], NonZeroU8::new(2).expect("nonzero"));
        let rec = (0u32..100_000)
            .map(wire_record_for_u32)
            .find(|rec| {
                let owners = view.owners_of(PartId::of_key(&rec.key));
                owners.contains(&old) && owners.contains(&new)
            })
            .expect("a key both peers own");
        let send = async |outgoing| {
            fan_out_to_owners(
                &mesh,
                &SmolStr::new("c"),
                &view,
                me,
                outgoing,
                SendBudget::Idle(Duration::from_secs(10)),
            )
            .await
        };

        let awaited = send(Outgoing {
            resends: vec![rec.clone()],
            ..Outgoing::default()
        })
        .await;
        assert_eq!(awaited, vec![(rec.ver, Awaited::Owners(vec![new]))]);
        let resent = next_message(&mut new_inbound).await;
        assert!(
            matches!(&resent, Msg::ForwardResend { view_hash, recs, .. }
                if *view_hash == view.view_hash() && recs == std::slice::from_ref(&rec)),
            "{resent:?}"
        );
        // The old owner's first frame is the forward sent after the resend.
        send(Outgoing {
            forwards: vec![rec.clone()],
            ..Outgoing::default()
        })
        .await;
        let first = next_message(&mut old_inbound).await;
        assert!(matches!(first, Msg::ForwardBatch { .. }), "{first:?}");

        mesh.update_peers(vec![old_peer]);
        let awaited = send(Outgoing {
            resends: vec![rec.clone()],
            ..Outgoing::default()
        })
        .await;
        assert_eq!(
            awaited,
            vec![(rec.ver, Awaited::Owners(vec![new]))],
            "an owner this node does not know stays awaited"
        );
        mesh.shutdown().await;
        old_mesh.shutdown().await;
        new_mesh.shutdown().await;
    }

    /// The forward counters above zero, each keyed by its name and `cache`
    /// label.
    fn forward_counters_by_cache(
        snapshotter: &metrics_util::debugging::Snapshotter,
    ) -> std::collections::BTreeMap<String, u64> {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name().starts_with("sundog_forward_"))
            .filter_map(|(key, _, _, value)| match value {
                metrics_util::debugging::DebugValue::Counter(n) if n > 0 => {
                    let cache = key
                        .key()
                        .labels()
                        .find(|label| label.key() == "cache")?
                        .value()
                        .to_owned();
                    Some((format!("{} {cache}", key.key().name()), n))
                }
                _ => None,
            })
            .collect()
    }

    /// A `Mode::Distributed` shard of `node` with a `max_clock_skew` of a
    /// second.
    fn skewed_shard(name: &SmolStr, node: NodeId, tombstone_ttl: Duration) -> Shard<u32, String> {
        Shard::<u32, String>::new(
            name.clone(),
            Mode::distributed(),
            node,
            u64::MAX,
            None,
            None,
        )
        .with_tombstone_ttl(tombstone_ttl)
        .with_max_clock_skew(Some(Duration::from_secs(1)))
    }

    /// A resend drained once this node owns its part is applied here while it
    /// is fresh, and refused by this node once it is too old; either way the
    /// sole owner's answer releases it.
    #[tokio::test]
    async fn a_resend_drained_by_its_new_owner_is_applied_only_while_fresh() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let cluster = Cluster::builder("cluster-it-fan-out-self-resend")
            .seeds(std::iter::empty())
            .config(loopback_config())
            .build()
            .await
            .expect("cluster builds");
        let me = cluster.node_id();
        let k = NonZeroU8::new(2).expect("nonzero");
        for (cache, tombstone_ttl, fresh) in [
            ("self-resend-fresh", Duration::from_secs(600), true),
            ("self-resend-stale", Duration::from_secs(1), false),
        ] {
            let name = SmolStr::new(cache);
            let (tracker, view_tx) =
                OwnershipTracker::seed(me, &[], &std::collections::HashMap::new(), &name, k);
            let wide = Arc::new(OwnershipView::compute(
                me,
                vec![me, NodeId::from(77), NodeId::from(78)],
                k,
            ));
            view_tx.send(Arc::clone(&wide)).expect("receiver alive");
            let shard = skewed_shard(&name, me, tombstone_ttl)
                .with_ownership(tracker, Arc::new(ResidencySet::new()));
            let key = (0u32..100_000)
                .find(|key| !wide.owns(PartId::of_key(&encode_key(key).expect("encodes"))))
                .expect("a key this node does not own");
            shard.insert(key, "v".into()).await.expect("forwarded");
            let resends: Vec<FanOutItem<u32>> = shard
                .take_and_retain_for_test()
                .into_iter()
                .map(|item| match item {
                    FanOutItem::Forward(rec) => FanOutItem::Resend(rec),
                    other => panic!("a forward, got {other:?}"),
                })
                .collect();
            view_tx
                .send(Arc::new(OwnershipView::compute(me, vec![me], k)))
                .expect("receiver alive");

            fan_out_batch(&shard, &cluster, &name, Mode::distributed(), resends).await;

            assert_eq!(shard.get(&key).await.is_some(), fresh, "{cache}");
            assert_eq!(shard.forwards_retained(), (0, 0), "{cache}");
        }
        let counted = forward_counters_by_cache(&snapshotter);
        assert_eq!(
            counted,
            std::collections::BTreeMap::from([
                ("sundog_forward_acked_total self-resend-fresh".to_owned(), 1),
                (
                    "sundog_forward_stale_dropped_total self-resend-stale".to_owned(),
                    1
                ),
                (
                    "sundog_forward_unconfirmed_total self-resend-stale".to_owned(),
                    1
                ),
            ])
        );
        cluster.shutdown().await;
    }

    /// A resend of a record its writer owns by the time it drains reaches the
    /// co-owner whether or not the writer's clock finds it fresh, and the
    /// writer's own answer, settled or refused, releases it only together with
    /// the co-owner's: not with the answers the earlier send awaited.
    #[tokio::test]
    async fn an_owned_resend_reaches_its_co_owner_and_waits_for_it() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let config = || loopback_config().with(|c| c.phi_threshold = 1_000.0);
        let writer = Cluster::builder("cluster-it-fan-out-owned-resend")
            .seeds(std::iter::empty())
            .config(config())
            .build()
            .await
            .expect("the writer builds");
        let other = Cluster::builder("cluster-it-fan-out-owned-resend")
            .seeds([writer.local_gossip_addr()])
            .config(config())
            .build()
            .await
            .expect("the co-owner builds");
        wait_for_peer_count(&writer, 1).await;
        let (me, co_owner, gone) = (writer.node_id(), other.node_id(), NodeId::from(77));
        let k = NonZeroU8::new(2).expect("nonzero");
        for (cache, tombstone_ttl, fresh) in [
            ("owned-resend-fresh", Duration::from_secs(600), true),
            ("owned-resend-stale", Duration::from_secs(1), false),
        ] {
            let name = SmolStr::new(cache);
            let receiver = Arc::new(skewed_shard(&name, co_owner, Duration::from_secs(600)));
            register_shard(&other, &name, Arc::clone(&receiver) as _);
            let (tracker, view_tx) =
                OwnershipTracker::seed(me, &[], &std::collections::HashMap::new(), &name, k);
            let wide = Arc::new(OwnershipView::compute(
                me,
                vec![me, gone, NodeId::from(78)],
                k,
            ));
            view_tx.send(Arc::clone(&wide)).expect("receiver alive");
            let shard = skewed_shard(&name, me, tombstone_ttl)
                .with_ownership(tracker, Arc::new(ResidencySet::new()));
            let key = (0u32..100_000)
                .find(|key| !wide.owns(PartId::of_key(&encode_key(key).expect("encodes"))))
                .expect("a key this node does not own");
            shard.insert(key, "v".into()).await.expect("forwarded");
            let ver = match shard.take_and_retain_for_test().as_slice() {
                [FanOutItem::Forward(rec)] => rec.ver,
                other => panic!("one forward, got {other:?}"),
            };
            // The first send awaits this node and one other, which answers.
            shard.mark_forwards_sent(
                vec![(ver, Awaited::Owners(vec![gone, me]))],
                wide.view_hash(),
            );
            let settled = || ForwardAnswers {
                settled: vec![ver],
                ..ForwardAnswers::default()
            };
            shard.forward_answered(gone, settled());
            view_tx
                .send(Arc::new(OwnershipView::compute(me, vec![me, co_owner], k)))
                .expect("receiver alive");
            // Past the spacing of a resend for a changed view.
            tokio::time::sleep(Duration::from_millis(1_100)).await;
            shard.resend_due_forwards();
            let resends = shard.fan_out_queue().drain();
            assert!(
                matches!(resends.as_slice(), [FanOutItem::Resend(_)]),
                "{cache}: {resends:?}"
            );

            fan_out_batch(&shard, &writer, &name, Mode::distributed(), resends).await;

            assert_eq!(shard.forwards_retained().0, 1, "{cache}");
            assert_eq!(shard.get(&key).await.is_some(), fresh, "{cache}");
            crate::cluster::test_support::wait_until(
                Duration::from_secs(10),
                "the co-owner applies the resend",
                async || receiver.get(&key).await.as_deref() == Some("v"),
            )
            .await;
            shard.forward_answered(co_owner, settled());
            assert_eq!(shard.forwards_retained(), (0, 0), "{cache}");
        }
        let counted = forward_counters_by_cache(&snapshotter);
        let expected = [
            "sundog_forward_acked_total owned-resend-fresh",
            "sundog_forward_resends_total owned-resend-fresh",
            "sundog_forward_resends_total owned-resend-stale",
            "sundog_forward_stale_dropped_total owned-resend-stale",
            "sundog_forward_unconfirmed_total owned-resend-stale",
        ];
        assert_eq!(counted, expected.map(|name| (name.to_owned(), 1)).into());
        other.shutdown().await;
        writer.shutdown().await;
    }
}
