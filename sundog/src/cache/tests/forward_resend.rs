//! The resends of the writes a `Mode::Distributed` non-owner retains, across
//! crashes, membership changes and closes.

use std::collections::BTreeMap;

use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::forward_ack::{forward_counters, ledger_empties, settled_counters};
use super::forwarding_skew::{LEAD_MS, LONG_TTL, SkewRig};
use super::*;
use crate::cache::tasks::forward_ledger_task;
use crate::cluster::forward_ack::FORWARD_CLOSE_LINGER;
use crate::cluster::test_support::{register_shard, unregister_shard};
use crate::ownership::{OwnershipTracker, ResidencySet};
use crate::store::{Awaited, FanOutItem};

/// How long a test waits for a resend to reach a node: past the crash
/// detection, the resend backoff and the refusal window.
const RESEND_BUDGET: Duration = Duration::from_secs(40);

/// A two-owner view of a node `me` and nodes 77 and 78, and a
/// non-owner shard of `name` that retains what it forwards.
fn lone_writer(me: NodeId, name: &str) -> (Arc<Shard<u32, String>>, u32) {
    let name = SmolStr::new(name);
    let k = NonZeroU8::new(2).expect("nonzero");
    let (tracker, view_tx) =
        OwnershipTracker::seed(me, &[], &std::collections::HashMap::new(), &name, k);
    let wide = Arc::new(OwnershipView::compute(
        me,
        vec![me, NodeId::from(77), NodeId::from(78)],
        k,
    ));
    view_tx.send(Arc::clone(&wide)).expect("receiver alive");
    let shard = Shard::<u32, String>::new(name, Mode::distributed(), me, u64::MAX, None, None)
        .with_max_clock_skew(Some(Duration::from_secs(1)))
        .with_ownership(tracker, Arc::new(ResidencySet::new()));
    let key = (0u32..100_000)
        .find(|key| !wide.owns(PartId::of_key(&encode_key(key).expect("encodes"))))
        .expect("a key the node does not own");
    (Arc::new(shard), key)
}

/// A write the only owner that holds it loses with its crash still reaches
/// the owner that never got it: the writer retains it and sends it again.
#[tokio::test]
async fn a_held_forward_survives_its_holders_crash() {
    let name = "cache-it-resend-crash-insert";
    let rig = SkewRig::open_crashable(name, [0, 0, LEAD_MS]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let silent = unregister_shard(&rig.nodes[1], &SmolStr::new(name)).expect("b is open");

    rig.writer
        .insert(key, "skewed".into())
        .await
        .expect("insert returns Ok");
    wait_until(Duration::from_secs(10), "a holds the write", async || {
        rig.owners[0].shard.skew_held().0 == 1
    })
    .await;
    assert_eq!(rig.writer.shard.forwards_retained().0, 1);
    assert_eq!(rig.owners[1].shard.skew_held(), (0, 0), "b never got it");
    assert_eq!(rig.owners[1].get(&key).await, None);

    let SkewRig {
        nodes: [a, b, c],
        owners: [cache_a, cache_b],
        writer,
    } = rig;
    a.crash().await;
    drop(cache_a);
    register_shard(&b, &SmolStr::new(name), silent);

    wait_until(RESEND_BUDGET, "the surviving owner reads it", async || {
        cache_b.get(&key).await.as_deref() == Some("skewed")
    })
    .await;
    ledger_empties(&writer.shard).await;
    writer.close().await;
    cache_b.close().await;
    c.shutdown().await;
    b.shutdown().await;
}

/// A remove its holder loses with its crash still deletes on the owner that
/// never got it.
#[tokio::test]
async fn a_held_forwarded_remove_survives_its_holders_crash() {
    let name = "cache-it-resend-crash-remove";
    let rig = SkewRig::open_crashable(name, [0, 0, LEAD_MS]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    rig.owners[0]
        .insert(key, "seeded".into())
        .await
        .expect("an owner inserts");
    rig.owners_converge_on(key, Some("seeded")).await;
    let silent = unregister_shard(&rig.nodes[1], &SmolStr::new(name)).expect("b is open");

    rig.writer.remove(&key).await.expect("remove returns Ok");
    wait_until(Duration::from_secs(10), "a holds the remove", async || {
        rig.owners[0].shard.skew_held().0 == 1
    })
    .await;
    assert_eq!(rig.owners[1].get(&key).await.as_deref(), Some("seeded"));

    let SkewRig {
        nodes: [a, b, c],
        owners: [cache_a, cache_b],
        writer,
    } = rig;
    a.crash().await;
    drop(cache_a);
    register_shard(&b, &SmolStr::new(name), silent);

    wait_until(
        RESEND_BUDGET,
        "the delete reaches the survivors",
        async || cache_b.get(&key).await.is_none() && writer.get(&key).await.is_none(),
    )
    .await;
    ledger_empties(&writer.shard).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(cache_b.get(&key).await, None, "the key stays deleted");
    writer.close().await;
    cache_b.close().await;
    c.shutdown().await;
    b.shutdown().await;
}

/// A merge contribution its holder loses with its crash still arrives, and
/// counts once however often it is sent.
#[tokio::test]
async fn a_held_merge_contribution_survives_a_crash_and_counts_once() {
    let name = "cache-it-resend-crash-merge";
    let rig: SkewRig<PnCounter> = SkewRig::open_on(
        name,
        [0, 0, LEAD_MS],
        loopback_config(),
        LONG_TTL,
        Some(Arc::new(PnCounterResolver)),
    )
    .await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let silent = unregister_shard(&rig.nodes[1], &SmolStr::new(name)).expect("b is open");

    rig.writer
        .merge(key, PnCounter::local_delta(rig.writer.writer_id(), 7))
        .await
        .expect("merge returns Ok");
    wait_until(
        Duration::from_secs(10),
        "a holds the contribution",
        async || rig.owners[0].shard.skew_held().0 == 1,
    )
    .await;

    let SkewRig {
        nodes: [a, b, c],
        owners: [cache_a, cache_b],
        writer,
    } = rig;
    a.crash().await;
    drop(cache_a);
    register_shard(&b, &SmolStr::new(name), silent);

    let counts = async |cache: &Cache<u32, PnCounter>| cache.get(&key).await.map(|c| c.value());
    wait_until(
        RESEND_BUDGET,
        "the survivors count the contribution",
        async || counts(&cache_b).await == Some(7) && counts(&writer).await == Some(7),
    )
    .await;
    ledger_empties(&writer.shard).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(counts(&cache_b).await, Some(7));
    assert_eq!(counts(&writer).await, Some(7));
    writer.close().await;
    cache_b.close().await;
    c.shutdown().await;
    b.shutdown().await;
}

/// The failure-detector threshold of a test that needs a live owner to stay
/// in the view while a crashed one leaves it: seconds of silence, more than a
/// busy runner leaves a live node unheard, and well inside [`RESEND_BUDGET`]
/// for the crashed one.
const PATIENT_PHI: f64 = 30.0;

/// A writer that becomes an owner of a retained record's part applies it on
/// a resend, and keeps it until the other owner answers too.
#[tokio::test]
async fn a_resend_after_the_writer_became_an_owner_applies_locally_and_waits_for_co_owners() {
    let name = "cache-it-resend-writer-owns";
    let config = loopback_config().with(|c| c.phi_threshold = PATIENT_PHI);
    let rig: SkewRig = SkewRig::open_on(name, [0, 0, 0], config, LONG_TTL, None).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let cache_name = SmolStr::new(name);
    let silent_a = unregister_shard(&rig.nodes[0], &cache_name).expect("a is open");
    let silent_b = unregister_shard(&rig.nodes[1], &cache_name).expect("b is open");

    rig.writer
        .insert(key, "kept".into())
        .await
        .expect("insert returns Ok");
    wait_until(
        Duration::from_secs(10),
        "the writer retains it",
        async || rig.writer.shard.forwards_retained().0 == 1,
    )
    .await;
    assert_eq!(rig.writer.get(&key).await, None, "a non-owner stores none");

    let SkewRig {
        nodes: [a, b, c],
        owners: [cache_a, cache_b],
        writer,
    } = rig;
    drop(silent_a);
    a.crash().await;
    drop(cache_a);
    wait_until(RESEND_BUDGET, "the writer applies its record", async || {
        writer.get(&key).await.as_deref() == Some("kept")
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        writer.shard.forwards_retained().0,
        1,
        "the other owner has not answered"
    );

    register_shard(&b, &cache_name, silent_b);
    ledger_empties(&writer.shard).await;
    wait_until(RESEND_BUDGET, "the other owner reads it", async || {
        cache_b.get(&key).await.as_deref() == Some("kept")
    })
    .await;
    writer.close().await;
    cache_b.close().await;
    c.shutdown().await;
    b.shutdown().await;
}

/// A close waits for the answers to the records it has just sent, and not for
/// a record an owner holds, however long the record has waited.
#[tokio::test]
async fn close_waits_for_acks_in_flight_and_not_for_held_records() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);

    let name = "cache-it-resend-close-in-flight";
    let rig = SkewRig::open_leading(name, [0, 0, 0]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    rig.writer
        .insert(key, "in-flight".into())
        .await
        .expect("insert returns Ok");
    let SkewRig {
        nodes,
        owners,
        writer,
    } = rig;
    writer.close().await;
    assert_eq!(
        forward_counters(&snapshotter, name),
        BTreeMap::from([("sundog_forward_acked_total".to_owned(), 1)])
    );
    for cache in owners {
        cache.close().await;
    }
    for node in nodes {
        node.shutdown().await;
    }

    let name = "cache-it-resend-close-held";
    let rig = SkewRig::open_leading(name, [0, 0, LEAD_MS]).await;
    let keys = rig.keys_the_writer_does_not_own(2);
    rig.writer
        .insert(keys[0], "held".into())
        .await
        .expect("insert returns Ok");
    wait_until(Duration::from_secs(10), "both owners hold it", async || {
        rig.owners.iter().all(|c| c.shard.skew_held().0 == 1)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let shard = Arc::clone(&rig.writer.shard);
    assert_eq!(shard.forwards_retained().0, 1);
    assert!(
        !ShardOps::forwards_unacked_in_flight(shard.as_ref()),
        "a held record sent long ago is not waited for"
    );
    let cache_name = SmolStr::new(name);
    let _silent = [
        unregister_shard(&rig.nodes[0], &cache_name),
        unregister_shard(&rig.nodes[1], &cache_name),
    ];
    rig.writer
        .insert(keys[1], "silent".into())
        .await
        .expect("insert returns Ok");

    let SkewRig {
        nodes,
        owners,
        writer,
    } = rig;
    let started = tokio::time::Instant::now();
    // The held record's first backoff passes during this close.
    writer.close().await;
    assert!(
        started.elapsed() >= FORWARD_CLOSE_LINGER.mul_f64(0.9),
        "the close waits for the record just sent: {:?}",
        started.elapsed()
    );
    assert_eq!(shard.forwards_retained(), (0, 0));
    // The held record's backoff can pass before the close starts, which
    // counts a resend.
    assert_eq!(
        settled_counters(&snapshotter, name),
        BTreeMap::from([("sundog_forward_unconfirmed_total".to_owned(), 2)])
    );
    for cache in owners {
        cache.close().await;
    }
    for node in nodes {
        node.shutdown().await;
    }
}

/// A shutdown waits one linger for all its caches together, not one each.
#[tokio::test]
async fn a_shutdown_waits_once_for_all_caches() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-resend-shutdown-once";
    let cluster = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("cluster builds");
    // Neither record is ever sent, so each would take the whole linger alone.
    let shards: Vec<_> = ["resend-once-a", "resend-once-b"]
        .into_iter()
        .map(|cache| {
            let (shard, key) = lone_writer(cluster.node_id(), cache);
            register_shard(&cluster, &SmolStr::new(cache), Arc::clone(&shard) as _);
            (shard, key)
        })
        .collect();
    for (shard, key) in &shards {
        shard.insert(*key, "v".into()).await.expect("forwarded");
        shard.take_and_retain_for_test();
        assert_eq!(shard.forwards_retained().0, 1);
    }

    let started = tokio::time::Instant::now();
    cluster.shutdown().await;
    let took = started.elapsed();
    assert!(
        took >= FORWARD_CLOSE_LINGER && took < FORWARD_CLOSE_LINGER * 19 / 10,
        "one linger for both caches: {took:?}"
    );
    for (shard, _) in &shards {
        assert_eq!(shard.forwards_retained(), (0, 0));
    }
    // One snapshot, since a reading takes the counters of every cache out.
    let mut closed: Vec<(String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == "sundog_forward_unconfirmed_total")
        .map(|(key, .., value)| {
            let cache = key
                .key()
                .labels()
                .find(|label| label.key() == "cache")
                .map(|label| label.value().to_owned())
                .expect("a cache label");
            match value {
                DebugValue::Counter(n) => (cache, n),
                other => panic!("a counter, got {other:?}"),
            }
        })
        .collect();
    closed.sort_unstable();
    assert_eq!(
        closed,
        [
            ("resend-once-a".to_owned(), 1),
            ("resend-once-b".to_owned(), 1)
        ]
    );
}

/// The resend task wakes for the first retained record, queues a resend of
/// one left unanswered, and ends when its token is cancelled, parked or not.
#[tokio::test]
async fn the_ledger_task_ends_on_cancel() {
    let (shard, key) = lone_writer(NodeId::from(1), "cache-it-resend-task");
    let cancel = CancellationToken::new();
    let task = tokio::spawn(forward_ledger_task(Arc::clone(&shard), cancel.clone()));
    // The task parks on an empty ledger before the record enters it.
    tokio::time::sleep(Duration::from_millis(50)).await;
    shard.insert(key, "v".into()).await.expect("forwarded");
    let forwards = shard.take_and_retain_for_test();
    let sent: Vec<_> = forwards
        .iter()
        .map(|item| match item {
            FanOutItem::Forward(rec) => (rec.ver, Awaited::Owners(vec![NodeId::from(77)])),
            other => panic!("a forward, got {other:?}"),
        })
        .collect();
    shard.mark_forwards_sent(sent, 0);

    wait_until(Duration::from_secs(10), "the task resends", async || {
        shard
            .fan_out_queue()
            .drain()
            .iter()
            .any(|item| matches!(item, FanOutItem::Resend(_)))
    })
    .await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("the task ends on cancel")
        .expect("the task does not panic");

    let parked = CancellationToken::new();
    let (empty, _) = lone_writer(NodeId::from(1), "cache-it-resend-task-parked");
    let task = tokio::spawn(forward_ledger_task(empty, parked.clone()));
    tokio::time::sleep(Duration::from_millis(50)).await;
    parked.cancel();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("a parked task ends on cancel")
        .expect("the task does not panic");
}
