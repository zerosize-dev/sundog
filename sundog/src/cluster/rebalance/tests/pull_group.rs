//! Tests for cold rounds, group settling and the per-group pull across donors.

use super::*;

/// [`empty_shard`] planning against `ownership`, so a part-scoped
/// anti-entropy round has a view to send.
fn owned_shard(ownership: &OwnershipTracker, residency: &Arc<ResidencySet>) -> Arc<dyn ShardOps> {
    Arc::new(
        crate::store::Shard::<u32, u32>::new(
            SmolStr::new("prices"),
            crate::store::Mode::Distributed {
                owners: NonZeroU8::new(2).expect("nonzero"),
            },
            crate::node::NodeId::random(),
            1024,
            None,
            None,
        )
        .with_ownership(ownership.clone(), Arc::clone(residency)),
    ) as Arc<dyn ShardOps>
}

#[test]
fn cold_round_settles_nothing_on_a_round_that_never_reached_the_donor() {
    let (a, b) = (PartId::from_raw(1), PartId::from_raw(2));
    let round = |failed: bool, matched: &[PartId]| anti_entropy::PartRoundOutcome {
        matched: matched.iter().copied().collect(),
        still_diverged: HashSet::new(),
        bytes_moved: 0,
        failed,
        unreached: false,
    };

    let mut diverging = vec![a, b];
    assert_eq!(
        cold_round(None, &mut diverging),
        ColdRound::Unreached,
        "a round that ran out of time"
    );
    assert_eq!(
        cold_round(Some(round(true, &[])), &mut diverging),
        ColdRound::Unreached,
        "a failed or stale round"
    );
    assert_eq!(diverging, vec![a, b], "an unreached round compares nothing");

    assert_eq!(
        cold_round(Some(round(false, &[a])), &mut diverging),
        ColdRound::Diverging
    );
    assert_eq!(diverging, vec![b]);
    assert_eq!(
        cold_round(Some(round(false, &[b])), &mut diverging),
        ColdRound::Matched
    );
    assert!(diverging.is_empty(), "{diverging:?}");
}

#[test]
fn settle_all_cold_serves_cold_parts_and_holds_back_unverified_ones() {
    let parts = [
        PartId::from_raw(1),
        PartId::from_raw(2),
        PartId::from_raw(3),
    ];
    let (settled, pull) = settle_all_cold(&parts, |part| part == PartId::from_raw(2));
    assert_eq!(settled, vec![PartId::from_raw(1), PartId::from_raw(3)]);
    assert_eq!(pull, GroupPull::Unverified);
    let (settled, pull) = settle_all_cold(&parts, |_| false);
    assert_eq!(settled, parts.to_vec());
    assert_eq!(pull, GroupPull::Landed(0));
}

/// The warm-reopen race: this node replayed part `a` from disk, the only
/// donor is still cold on it, and the part that donor could not give is
/// the one whose replay may lack keys. Serving it would answer a wrong
/// miss, so it stays cold and unverified while plain cold `b` serves.
#[cfg(feature = "spill")]
#[tokio::test]
async fn pull_one_group_keeps_an_unverified_part_waiting_when_every_donor_is_cold() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(111), NodeId::from(112));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        cold: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, donor_handler).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let (a, b) = (PartId::new(3, 0), PartId::new(3, 1));
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&[a, b]);
    residency.mark_unverified(&[a]);

    let pull = pull_one_group(
        &owned_shard(&ownership, &residency),
        &requester,
        &cache,
        &ownership,
        &residency.open_pull(),
        vec![donor_node],
        vec![a, b],
        (Granularity::Part, view_hash),
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(pull, GroupPull::Unverified);
    assert!(
        residency.is_cold(a) && residency.is_unverified(a),
        "the unverified replay keeps both marks, so reads ask the other owners"
    );
    assert!(
        !residency.is_cold(b),
        "the plain cold part serves what landed"
    );

    donor.shutdown().await;
    requester.shutdown().await;
}

/// Two owners that both regained a part hold only stale copies, and
/// each is the other's cold donor. Once they converge, no copy anywhere
/// is more complete, so the stale part serves like a plain cold one
/// instead of waiting for a warm donor that never comes.
#[tokio::test]
async fn pull_one_group_serves_a_stale_part_once_every_donor_is_cold() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(121), NodeId::from(122));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        cold: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, donor_handler).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let part = PartId::new(3, 0);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&[part]);
    residency.mark_stale(&[part]);

    let pull = pull_one_group(
        &owned_shard(&ownership, &residency),
        &requester,
        &cache,
        &ownership,
        &residency.open_pull(),
        vec![donor_node],
        vec![part],
        (Granularity::Part, view_hash),
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(pull, GroupPull::Landed(0));
    assert!(
        !residency.is_cold(part) && !residency.is_unverified(part),
        "the stale part serves once converged with every cold donor"
    );

    donor.shutdown().await;
    requester.shutdown().await;
}

/// Every donor of the planned view is cold, but a newer view is published
/// before the group settles: it can name an owner this pull never asked, so
/// the group serves nothing and the pull is replanned.
#[tokio::test]
async fn pull_one_group_settles_nothing_under_a_view_a_publish_moved_past() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(151), NodeId::from(152));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        cold: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, donor_handler).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let part = PartId::new(3, 0);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&[part]);
    let ticket = residency.open_pull();
    let newer = view(requester_node, vec![requester_node, donor_node], 2);
    residency.record_published(&ownership.current(), &newer);

    let pull = pull_one_group(
        &owned_shard(&ownership, &residency),
        &requester,
        &cache,
        &ownership,
        &ticket,
        vec![donor_node],
        vec![part],
        (Granularity::Part, view_hash),
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(pull, GroupPull::Superseded);
    assert!(
        residency.is_cold(part),
        "reads keep asking the other owners"
    );

    donor.shutdown().await;
    requester.shutdown().await;
}

/// A donor that declines a group as cold can still hold the group's
/// keys, so a group whose converge never reaches it keeps its parts
/// cold rather than serving what landed here.
#[tokio::test]
async fn pull_one_group_keeps_a_cold_group_cold_while_its_donor_answers_anti_entropy_stale() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(131), NodeId::from(132));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        cold: true,
        ae_stale: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, donor_handler).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let part = PartId::new(3, 0);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&[part]);

    let pull = tokio::time::timeout(
        Duration::from_secs(2),
        pull_one_group(
            &owned_shard(&ownership, &residency),
            &requester,
            &cache,
            &ownership,
            &residency.open_pull(),
            vec![donor_node],
            vec![part],
            (Granularity::Part, view_hash),
            Duration::from_millis(500),
        ),
    )
    .await;
    assert!(
        pull.is_err(),
        "the group keeps retrying instead of settling: {pull:?}"
    );
    assert!(
        residency.is_cold(part),
        "reads keep asking the other owners"
    );

    donor.shutdown().await;
    requester.shutdown().await;
}

#[tokio::test]
async fn pull_one_group_clears_cold_per_bucket_as_each_done_arrives_before_the_group_finishes() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let view_hash = 42;
    let donor_node = NodeId::from(101);
    let requester_node = NodeId::from(102);

    // Bucket 0 completes; bucket 1's chunk lands but the donor then
    // stalls, a stand-in for a mid-group connection drop.
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        chunks: vec![
            (0u16, vec![sample_wire_record(1)]),
            (1u16, vec![sample_wire_record(2)]),
        ],
        stall_after: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, donor_handler).await;
    let requester_handler = Arc::new(BucketPullHandler {
        view_hash: 0,
        chunks: Vec::new(),
        stall_after: false,
        ..Default::default()
    });
    let (requester, _requester_inbound) = spawn_mesh(requester_node, requester_handler).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&two_buckets());
    let shard = empty_shard();
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);

    let outcome = tokio::time::timeout(
        Duration::from_millis(500),
        pull_one_group(
            &shard,
            &requester,
            &cache,
            &ownership,
            &residency.open_pull(),
            vec![donor_node],
            two_buckets(),
            (Granularity::Bucket, view_hash),
            Duration::from_secs(5),
        ),
    )
    .await;
    assert!(
        outcome.is_err(),
        "the donor stalls after bucket 1's chunk, so the group never finishes within the \
         test's patience"
    );
    assert!(
        PartId::of_bucket(0).all(|p| !residency.is_cold(p)),
        "bucket 0's BucketDone landed and cleared its cold mark before the group finished"
    );
    assert!(
        PartId::of_bucket(1).all(|p| residency.is_cold(p)),
        "bucket 1's BucketDone never arrived, so it stays cold"
    );

    donor.shutdown().await;
    requester.shutdown().await;
}

/// A donor that stalls after finishing bucket 0 leaves bucket 1 for the
/// next donor, which is asked for bucket 1 alone.
#[tokio::test]
async fn pull_one_group_asks_a_later_donor_only_for_the_parts_no_earlier_attempt_finished() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let view_hash = 42;
    let (first_node, second_node, requester_node) =
        (NodeId::from(301), NodeId::from(302), NodeId::from(303));
    let first_handler = Arc::new(BucketPullHandler {
        view_hash,
        chunks: vec![
            (0u16, vec![sample_wire_record(1)]),
            (1u16, vec![sample_wire_record(2)]),
        ],
        stall_after: true,
        ..Default::default()
    });
    let second_handler = Arc::new(BucketPullHandler {
        view_hash,
        chunks: vec![(1u16, vec![sample_wire_record(2)])],
        stall_after: false,
        ..Default::default()
    });
    let (first, _first_inbound) = spawn_mesh(first_node, Arc::clone(&first_handler) as _).await;
    let (second, _second_inbound) = spawn_mesh(second_node, Arc::clone(&second_handler) as _).await;
    let (requester, _requester_inbound) = spawn_mesh(
        requester_node,
        Arc::new(BucketPullHandler {
            view_hash: 0,
            chunks: Vec::new(),
            stall_after: false,
            ..Default::default()
        }),
    )
    .await;
    requester.update_peers(vec![
        peer_at(first_node, first.local_addr()),
        peer_at(second_node, second.local_addr()),
    ]);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&two_buckets());
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);

    let landed = pull_one_group(
        &empty_shard(),
        &requester,
        &cache,
        &ownership,
        &residency.open_pull(),
        vec![first_node, second_node],
        two_buckets(),
        (Granularity::Bucket, view_hash),
        Duration::from_millis(300),
    )
    .await;
    assert_eq!(
        landed,
        GroupPull::Landed(2 * crate::store::PART_COUNT as u64)
    );
    assert_eq!(
        *second_handler.requested.lock().expect("fixture mutex"),
        vec![vec![1u16]],
        "the second donor is asked only for the bucket the first never finished"
    );
    assert!(
        two_buckets()
            .into_iter()
            .all(|part| !residency.is_cold(part))
    );

    first.shutdown().await;
    second.shutdown().await;
    requester.shutdown().await;
}

/// A part-granular pull of thousands of parts, most of them empty,
/// finishes every part, and the donor records an ack for every one:
/// done frames and acks both cross their batch sizes.
#[tokio::test]
async fn a_pull_of_thousands_of_parts_finishes_and_acks_every_part() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    const PARTS: usize = 3_000;
    let cache = SmolStr::new("prices");
    let view_hash = 42;
    let (donor_node, requester_node) = (NodeId::from(401), NodeId::from(402));
    let parts: Vec<PartId> = PartId::all().step_by(7).take(PARTS).collect();
    let first = parts[0];
    let (donor, _donor_inbound) = spawn_mesh(
        donor_node,
        Arc::new(BucketPullHandler {
            view_hash,
            chunks: vec![(first.raw(), vec![sample_wire_record(1)])],
            stall_after: false,
            ..Default::default()
        }),
    )
    .await;
    let (requester, _requester_inbound) = spawn_mesh(
        requester_node,
        Arc::new(BucketPullHandler {
            view_hash: 0,
            chunks: Vec::new(),
            stall_after: false,
            ..Default::default()
        }),
    )
    .await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);
    donor.update_peers(vec![peer_at(requester_node, requester.local_addr())]);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&parts);
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);

    let landed = pull_one_group(
        &empty_shard(),
        &requester,
        &cache,
        &ownership,
        &residency.open_pull(),
        vec![donor_node],
        parts.clone(),
        (Granularity::Part, view_hash),
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(landed, GroupPull::Landed(PARTS as u64));
    assert!(parts.iter().all(|&part| !residency.is_cold(part)));

    let ids: Vec<u16> = parts.iter().map(|part| part.raw()).collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let acked = donor.acked_owners(&cache, &ids, Duration::from_secs(60), view_hash);
        if acked.len() == PARTS {
            assert!(
                acked
                    .values()
                    .all(|owners| owners.contains(&requester_node))
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "only {} of {PARTS} parts acked",
            acked.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    donor.shutdown().await;
    requester.shutdown().await;
}

/// Pins that `credited`, threaded across two donor calls the way
/// `pull_one_group` does, counts bucket 0 once even though the first
/// donor stalls after landing it and the second donor re-sends it:
/// guards the regression where a donor retry double-counted a bucket.
#[tokio::test]
async fn try_donor_parts_shares_credited_parts_across_repeated_calls_for_one_group() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let view_hash = 42;
    let first_donor_node = NodeId::from(201);
    let second_donor_node = NodeId::from(202);
    let requester_node = NodeId::from(203);

    let first_donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        chunks: vec![
            (0u16, vec![sample_wire_record(1)]),
            (1u16, vec![sample_wire_record(2)]),
        ],
        stall_after: true,
        ..Default::default()
    });
    let (first_donor, _first_donor_inbound) =
        spawn_mesh(first_donor_node, first_donor_handler).await;
    let second_donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        chunks: vec![
            (0u16, vec![sample_wire_record(1)]),
            (1u16, vec![sample_wire_record(2)]),
        ],
        stall_after: false,
        ..Default::default()
    });
    let (second_donor, _second_donor_inbound) =
        spawn_mesh(second_donor_node, second_donor_handler).await;
    let requester_handler = Arc::new(BucketPullHandler {
        view_hash: 0,
        chunks: Vec::new(),
        stall_after: false,
        ..Default::default()
    });
    let (requester, _requester_inbound) = spawn_mesh(requester_node, requester_handler).await;
    requester.update_peers(vec![
        peer_at(first_donor_node, first_donor.local_addr()),
        peer_at(second_donor_node, second_donor.local_addr()),
    ]);

    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&two_buckets());
    let shard = empty_shard();
    let mut credited: HashSet<PartId> = HashSet::new();

    // Mirrors pull_one_group's per-donor timeout; the first donor
    // stalls after bucket 1's chunk.
    let first_call = tokio::time::timeout(
        Duration::from_millis(200),
        try_donor_parts(
            &shard,
            &requester,
            &cache,
            &residency.open_pull(),
            first_donor_node,
            &two_buckets(),
            (Granularity::Bucket, view_hash),
            &mut credited,
        ),
    )
    .await;
    assert!(
        first_call.is_err(),
        "the first donor stalls after bucket 1's chunk, so its own call never resolves \
         within the timeout, mirroring a dropped connection mid-group"
    );
    assert_eq!(
        credited,
        PartId::of_bucket(0).collect::<HashSet<_>>(),
        "bucket 0's BucketDone landed (flushed once bucket 1's chunk proved bucket 0 is \
         behind it) and was credited before the stall; bucket 1's own BucketDone never \
         arrived"
    );

    let (result_second, count_second, cold_second) = try_donor_parts(
        &shard,
        &requester,
        &cache,
        &residency.open_pull(),
        second_donor_node,
        &two_buckets(),
        (Granularity::Bucket, view_hash),
        &mut credited,
    )
    .await;
    assert_eq!(
        result_second,
        DonorResult::Done,
        "the second donor completes the whole group"
    );
    assert_eq!(
        count_second, 2,
        "the second donor redelivers bucket 0 and lands bucket 1"
    );
    assert!(!cold_second);
    assert_eq!(
        credited,
        two_buckets().into_iter().collect::<HashSet<_>>(),
        "bucket 0 stays credited exactly once even though the second donor redelivered its \
         BucketDone; only bucket 1 is newly credited"
    );

    first_donor.shutdown().await;
    second_donor.shutdown().await;
    requester.shutdown().await;
}

/// Every part of buckets 0 and 1: what a bucket-mode view's pull of
/// those two buckets covers.
fn two_buckets() -> Vec<PartId> {
    PartId::of_bucket(0).chain(PartId::of_bucket(1)).collect()
}

/// A responder that never opened the cache declines every anti-entropy
/// exchange; the requester must not read that as "every digest matches": no
/// part counts as matched, and the owner is not unreached either, so a
/// release holds back like it does for an owner whose digests differ.
#[tokio::test]
async fn an_unavailable_responder_matches_no_part_and_is_not_unreached() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(141), NodeId::from(142));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    tx.send(Arc::new(view(
        requester_node,
        vec![requester_node, donor_node],
        2,
    )))
    .expect("tracker keeps the channel");
    let donor_handler = Arc::new(BucketPullHandler {
        ae_unavailable: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, donor_handler).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let residency = Arc::new(ResidencySet::new());
    let shard = owned_shard(&ownership, &residency);
    let part = PartId::new(3, 0);
    assert!(ownership.current().owners_of(part).contains(&donor_node));

    let parts_round =
        anti_entropy::run_round_for_parts(&requester, &shard, &cache, donor_node, &[part]).await;
    let against = anti_entropy::run_round_against(&requester, &shard, &cache, donor_node).await;
    donor.shutdown().await;
    requester.shutdown().await;

    assert!(parts_round.matched.is_empty(), "{parts_round:?}");
    assert_eq!(
        parts_round.still_diverged,
        HashSet::from([part]),
        "the part is still unconfirmed"
    );
    assert!(
        !parts_round.unreached,
        "an owner that answered unavailable is not unreached, so it holds the release \
         until the overdue bound rather than dropping out of the owners to wait for"
    );
    assert_eq!(against, anti_entropy::RoundOutcome::Stale);
}

#[test]
fn group_retry_delay_doubles_from_the_backoff_up_to_its_cap() {
    let ms = Duration::from_millis;
    assert_eq!(group_retry_delay(0), GROUP_RETRY_BACKOFF);
    assert_eq!(group_retry_delay(1), ms(200));
    assert_eq!(group_retry_delay(2), ms(400));
    assert_eq!(group_retry_delay(3), ms(800));
    assert_eq!(group_retry_delay(4), GROUP_RETRY_BACKOFF_MAX);
    assert_eq!(group_retry_delay(31), GROUP_RETRY_BACKOFF_MAX);
    assert_eq!(group_retry_delay(32), GROUP_RETRY_BACKOFF_MAX);
    assert_eq!(group_retry_delay(u32::MAX), GROUP_RETRY_BACKOFF_MAX);
}

#[test]
fn fruitless_after_counts_the_failed_passes_in_a_row_that_credit_nothing() {
    assert_eq!(fruitless_after(0, true, false), 1);
    assert_eq!(fruitless_after(3, true, false), 4);
    assert_eq!(fruitless_after(u32::MAX, true, false), u32::MAX);
    assert_eq!(fruitless_after(3, true, true), 0, "a credited part");
    assert_eq!(fruitless_after(3, false, false), 0, "every donor declined");
    assert_eq!(fruitless_after(3, false, true), 0);
}

/// A donor that holds every id back fails each pass, and no part is
/// credited: the passes come further apart each time. The waits after the
/// second request are 400 ms and 800 ms, so one more request arrives within
/// a second of it where [`GROUP_RETRY_BACKOFF`] alone gives about ten. The
/// bound of three leaves room for a test task that wakes late.
#[tokio::test]
async fn pull_one_group_waits_longer_between_passes_a_failing_donor_keeps_fruitless() {
    use crate::cluster::test_support::wait_until;
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(161), NodeId::from(162));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        holds_back: true,
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, Arc::clone(&donor_handler) as _).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let part = PartId::new(3, 0);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&[part]);
    let requests = || donor_handler.requested.lock().expect("fixture mutex").len();

    let pull = tokio::spawn({
        let (requester, cache, ownership) = (requester.clone(), cache.clone(), ownership.clone());
        let shard = owned_shard(&ownership, &residency);
        let ticket = residency.open_pull();
        async move {
            pull_one_group(
                &shard,
                &requester,
                &cache,
                &ownership,
                &ticket,
                vec![donor_node],
                vec![part],
                (Granularity::Part, view_hash),
                Duration::from_secs(5),
            )
            .await
        }
    });
    wait_until(
        Duration::from_secs(30),
        "the donor is asked a second time",
        async || requests() >= 2,
    )
    .await;
    let asked = requests();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let more = requests() - asked;
    pull.abort();

    assert!(more <= 3, "{more} more requests within a second");
    assert!(residency.is_cold(part), "no part is credited");

    donor.shutdown().await;
    requester.shutdown().await;
}

/// A donor that finishes one id of each request and holds the rest back
/// fails every pass but the last, and each pass credits a part: the passes
/// stay [`GROUP_RETRY_BACKOFF`] apart. Were such a pass counted fruitless,
/// every wait from the third on would be 800 ms or more, so no gap after the
/// second would be under 400 ms. Here a gap is that long only when the
/// runner stalls, and all of them only when it stalls throughout.
#[tokio::test]
async fn pull_one_group_keeps_the_short_wait_while_each_failed_pass_credits_a_part() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(163), NodeId::from(164));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let asked_at = Arc::new(std::sync::Mutex::new(Vec::new()));
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        holds_back_but_first: true,
        on_request: Some(Box::new({
            let asked_at = Arc::clone(&asked_at);
            move |_| {
                asked_at
                    .lock()
                    .expect("fixture mutex")
                    .push(std::time::Instant::now());
            }
        })),
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, Arc::clone(&donor_handler) as _).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let parts: Vec<PartId> = (0..8).map(|bucket| PartId::new(bucket, 0)).collect();
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&parts);
    let ticket = residency.open_pull();

    let pull = pull_one_group(
        &owned_shard(&ownership, &residency),
        &requester,
        &cache,
        &ownership,
        &ticket,
        vec![donor_node],
        parts.clone(),
        (Granularity::Part, view_hash),
        Duration::from_secs(5),
    )
    .await;

    assert_eq!(pull, GroupPull::Landed(8));
    assert!(parts.iter().all(|&part| !residency.is_cold(part)));
    let asked: Vec<usize> = donor_handler
        .requested
        .lock()
        .expect("fixture mutex")
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(
        asked,
        vec![8, 7, 6, 5, 4, 3, 2, 1],
        "each pass credits the one id the donor finishes"
    );
    let asked_at = asked_at.lock().expect("fixture mutex").clone();
    let shortest = asked_at
        .windows(2)
        .skip(2)
        .map(|pair| pair[1].duration_since(pair[0]))
        .min()
        .expect("eight requests leave five gaps after the second");
    assert!(
        shortest < Duration::from_millis(400),
        "the shortest gap after the second is {shortest:?}"
    );

    donor.shutdown().await;
    requester.shutdown().await;
}

#[tokio::test]
async fn view_moves_within_runs_the_whole_wait_under_the_planned_view() {
    let cache = SmolStr::new("prices");
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, _tx) = OwnershipTracker::seed(NodeId::from(171), &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let wait = Duration::from_millis(50);

    let started = tokio::time::Instant::now();
    assert!(!view_moves_within(&ownership, view_hash, wait).await);
    assert!(started.elapsed() >= wait);
}

#[tokio::test]
async fn view_moves_within_answers_at_once_for_a_view_already_moved() {
    let cache = SmolStr::new("prices");
    let me = NodeId::from(172);
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, tx) = OwnershipTracker::seed(me, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    tx.send(Arc::new(view(me, vec![me, NodeId::from(173)], 2)))
        .expect("tracker keeps the channel");

    let moved = tokio::time::timeout(
        Duration::from_secs(30),
        view_moves_within(&ownership, view_hash, Duration::from_secs(3600)),
    )
    .await
    .expect("a view already moved ends the wait");
    assert!(moved);
}

#[tokio::test]
async fn view_moves_within_ends_its_wait_when_a_view_is_published() {
    let cache = SmolStr::new("prices");
    let me = NodeId::from(174);
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, tx) = OwnershipTracker::seed(me, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let (entered, waiting) = tokio::sync::oneshot::channel::<()>();
    let wait = tokio::spawn({
        let ownership = ownership.clone();
        async move {
            let _ = entered.send(());
            view_moves_within(&ownership, view_hash, Duration::from_secs(3600)).await
        }
    });
    waiting.await.expect("the wait starts");
    // Re-publishing the planned view wakes the wait and does not end it.
    tx.send(ownership.current())
        .expect("tracker keeps the channel");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!wait.is_finished(), "the planned view is still published");

    tx.send(Arc::new(view(me, vec![me, NodeId::from(175)], 2)))
        .expect("tracker keeps the channel");
    let moved = tokio::time::timeout(Duration::from_secs(30), wait)
        .await
        .expect("a published view ends the wait")
        .expect("the wait does not panic");
    assert!(moved);
}

#[tokio::test]
async fn view_moves_within_runs_the_whole_wait_once_the_publisher_is_gone() {
    let cache = SmolStr::new("prices");
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, tx) = OwnershipTracker::seed(NodeId::from(176), &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    drop(tx);
    let wait = Duration::from_millis(50);

    let started = tokio::time::Instant::now();
    assert!(!view_moves_within(&ownership, view_hash, wait).await);
    assert!(started.elapsed() >= wait);
}

/// A view published while the pull waits between passes ends the pull
/// without another pass. The donor's third request schedules the publish
/// 300 ms on, inside the 800 ms wait that follows the pass. The pull and the
/// publisher are each a task of their own, and the publisher's timer has the
/// earlier deadline, so a runner that wakes after both deadlines still runs
/// the publisher first. A pass that outlasts the 300 ms meets the view as
/// its wait starts, and still asks no more.
#[tokio::test]
async fn pull_one_group_ends_on_a_view_published_during_its_wait() {
    use crate::net::test_support::{BucketPullHandler, peer_at, spawn_mesh};

    let cache = SmolStr::new("prices");
    let (donor_node, requester_node) = (NodeId::from(165), NodeId::from(166));
    let modes: crate::membership::CacheModes = std::collections::HashMap::new();
    let k = NonZeroU8::new(2).expect("nonzero");
    let (ownership, tx) = OwnershipTracker::seed(requester_node, &[], &modes, &cache, k);
    let view_hash = ownership.current().view_hash();
    let tx = Arc::new(tx);
    let newer = Arc::new(view(requester_node, vec![requester_node, donor_node], 2));
    let donor_handler = Arc::new(BucketPullHandler {
        view_hash,
        holds_back: true,
        on_request: Some(Box::new({
            let (tx, newer) = (Arc::clone(&tx), Arc::clone(&newer));
            move |asked| {
                if asked == 3 {
                    let (tx, newer) = (Arc::clone(&tx), Arc::clone(&newer));
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        let _ = tx.send(newer);
                    });
                }
            }
        })),
        ..Default::default()
    });
    let (donor, _donor_inbound) = spawn_mesh(donor_node, Arc::clone(&donor_handler) as _).await;
    let (requester, _requester_inbound) =
        spawn_mesh(requester_node, Arc::new(BucketPullHandler::default())).await;
    requester.update_peers(vec![peer_at(donor_node, donor.local_addr())]);

    let part = PartId::new(3, 0);
    let residency = Arc::new(ResidencySet::new());
    residency.mark_cold(&[part]);

    let pull = tokio::spawn({
        let (requester, cache, ownership) = (requester.clone(), cache.clone(), ownership.clone());
        let shard = owned_shard(&ownership, &residency);
        let ticket = residency.open_pull();
        async move {
            pull_one_group(
                &shard,
                &requester,
                &cache,
                &ownership,
                &ticket,
                vec![donor_node],
                vec![part],
                (Granularity::Part, view_hash),
                Duration::from_secs(5),
            )
            .await
        }
    });
    let pull = tokio::time::timeout(Duration::from_secs(30), pull)
        .await
        .expect("the published view ends the pull")
        .expect("the pull does not panic");

    assert_eq!(pull, GroupPull::Superseded);
    assert_eq!(
        donor_handler.requested.lock().expect("fixture mutex").len(),
        3,
        "no pass follows the publish"
    );
    assert!(residency.is_cold(part));

    donor.shutdown().await;
    requester.shutdown().await;
}
