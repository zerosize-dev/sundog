//! A `Mode::Distributed` non-owner's writes and the owners' acks that release
//! the copies it retains.

use std::collections::BTreeMap;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::forwarding_skew::{LEAD_MS, SkewRig};
use super::*;
use crate::cluster::fan_out::fan_out_batch;
use crate::cluster::test_support::feed_mesh_by_hand;
use crate::store::FanOutItem;

/// Every `sundog_forward_` counter of `cache` that counted something, summed
/// by name. A snapshot reads the counters out, so each reading holds what was
/// counted since the one before.
pub(super) fn forward_counters(snapshotter: &Snapshotter, cache: &str) -> BTreeMap<String, u64> {
    let mut counted = BTreeMap::new();
    for (key, .., value) in snapshotter.snapshot().into_vec() {
        let name = key.key().name();
        let of_cache = key
            .key()
            .labels()
            .any(|label| label.key() == "cache" && label.value() == cache);
        if let DebugValue::Counter(n) = value
            && of_cache
            && n > 0
            && name.starts_with("sundog_forward_")
        {
            *counted.entry(name.to_owned()).or_default() += n;
        }
    }
    counted
}

/// [`forward_counters`] without the resends, which a record left unanswered
/// past its backoff counts however slow the answer.
pub(super) fn settled_counters(snapshotter: &Snapshotter, cache: &str) -> BTreeMap<String, u64> {
    let mut counted = forward_counters(snapshotter, cache);
    counted.remove("sundog_forward_resends_total");
    counted
}

/// Waits until `cache` has counted `records` acked, and answers every
/// `sundog_forward_` counter it counted by then except the resends. A record
/// counts as acked only if it was retained, so an empty ledger after this is
/// one the records have left.
pub(super) async fn acked_reaches(
    snapshotter: &Snapshotter,
    cache: &str,
    records: u64,
) -> BTreeMap<String, u64> {
    let mut counted = BTreeMap::new();
    wait_until(
        Duration::from_secs(30),
        "the records are acked",
        async || {
            for (name, n) in settled_counters(snapshotter, cache) {
                *counted.entry(name).or_default() += n;
            }
            counted.get("sundog_forward_acked_total") >= Some(&records)
        },
    )
    .await;
    counted
}

/// The last value of `cache`'s `sundog_forward_retained` gauge, `None` for a
/// series that does not exist, after checking that nothing was counted since
/// the reading before.
fn retained_gauge(snapshotter: &Snapshotter, cache: &str) -> Option<f64> {
    let mut retained = None;
    for (key, .., value) in snapshotter.snapshot().into_vec() {
        let name = key.key().name();
        let of_cache = key
            .key()
            .labels()
            .any(|label| label.key() == "cache" && label.value() == cache);
        if !of_cache || !name.starts_with("sundog_forward_") {
            continue;
        }
        match value {
            DebugValue::Counter(n) => assert_eq!(n, 0, "{name} counted"),
            DebugValue::Gauge(v) if name == "sundog_forward_retained" => {
                retained = Some(v.into_inner());
            }
            DebugValue::Gauge(_) | DebugValue::Histogram(_) => {}
        }
    }
    retained
}

/// Waits until `shard` retains no forwarded record.
pub(super) async fn ledger_empties<V>(shard: &Arc<Shard<u32, V>>)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    wait_until(
        Duration::from_secs(30),
        "every awaited owner answers",
        async || shard.forwards_retained() == (0, 0),
    )
    .await;
}

/// Every record of a batch leaves the writer's ledger, counted as acked, once
/// both its owners have applied it.
#[tokio::test]
async fn both_owners_answering_empties_the_writers_ledger() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-ack-both";
    let rig = SkewRig::open_leading(name, [0, 0, 0]).await;
    let keys = rig.keys_the_writer_does_not_own(3);

    rig.writer
        .insert_many(keys.iter().map(|&key| (key, format!("v{key}"))))
        .await
        .expect("insert_many returns Ok");
    let counted = acked_reaches(&snapshotter, name, 3).await;
    ledger_empties(&rig.writer.shard).await;

    for &key in &keys {
        rig.owners_converge_on(key, Some(&format!("v{key}"))).await;
    }
    assert_eq!(
        counted,
        BTreeMap::from([("sundog_forward_acked_total".to_owned(), 3)])
    );
    assert_eq!(settled_counters(&snapshotter, name), BTreeMap::new());
    rig.shutdown().await;
}

/// One owner's clock runs with the writer's, so it applies the write at once
/// and answers; the other holds it. The writer keeps its copy until the holder
/// answers too.
#[tokio::test]
async fn one_owners_answer_does_not_release_a_record_the_other_holds() {
    let name = "cache-it-forward-ack-one";
    let rig = SkewRig::open_leading(name, [LEAD_MS, 0, LEAD_MS]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];

    rig.writer
        .insert(key, "skewed".into())
        .await
        .expect("insert returns Ok");
    wait_until(
        Duration::from_secs(10),
        "one owner applies the write and the other holds it",
        async || rig.owners[0].get(&key).await.is_some() && rig.owners[1].shard.skew_held().0 == 1,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.writer.shard.forwards_retained().0, 1);

    ledger_empties(&rig.writer.shard).await;
    assert_eq!(rig.owners[1].get(&key).await.as_deref(), Some("skewed"));
    rig.shutdown().await;
}

/// Owners that hold a write for clock skew answer nothing until they apply
/// it, and the writer keeps its copy until then.
#[tokio::test]
async fn a_held_forward_is_answered_only_once_it_applies() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-ack-held";
    let rig = SkewRig::open_leading(name, [0, 0, LEAD_MS]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];

    rig.writer
        .insert(key, "skewed".into())
        .await
        .expect("insert returns Ok");
    wait_until(
        Duration::from_secs(10),
        "both owners hold the write",
        async || {
            rig.owners
                .iter()
                .all(|cache| cache.shard.skew_held().0 == 1)
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.writer.shard.forwards_retained().0, 1);
    assert_eq!(settled_counters(&snapshotter, name), BTreeMap::new());

    ledger_empties(&rig.writer.shard).await;
    rig.owners_converge_on(key, Some("skewed")).await;
    assert_eq!(
        settled_counters(&snapshotter, name),
        BTreeMap::from([("sundog_forward_acked_total".to_owned(), 1)])
    );
    rig.shutdown().await;
}

/// The fan-out task takes a write from the queue, retains it and sends it, so
/// an owner's answer finds it: the ledger empties and each record counts as
/// acked, one at a time and in a batch.
#[tokio::test]
async fn an_ack_finds_the_record_the_fan_out_took() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-ack-found";
    let rig = SkewRig::open_leading(name, [0, 0, 0]).await;
    let keys = rig.keys_the_writer_does_not_own(4);

    rig.writer
        .insert(keys[0], "one".into())
        .await
        .expect("insert returns Ok");
    assert_eq!(
        acked_reaches(&snapshotter, name, 1).await,
        BTreeMap::from([("sundog_forward_acked_total".to_owned(), 1)])
    );
    ledger_empties(&rig.writer.shard).await;

    rig.writer
        .insert_many(keys[1..].iter().map(|&key| (key, "more".to_string())))
        .await
        .expect("insert_many returns Ok");
    assert_eq!(
        acked_reaches(&snapshotter, name, 3).await,
        BTreeMap::from([("sundog_forward_acked_total".to_owned(), 3)])
    );
    ledger_empties(&rig.writer.shard).await;
    assert_eq!(settled_counters(&snapshotter, name), BTreeMap::new());
    rig.shutdown().await;
}

/// A record relayed for another node travels to the owners as a forward does,
/// and the relaying node keeps no copy of it, one it stamped itself included.
#[tokio::test]
async fn a_relayed_record_is_sent_and_not_retained() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-ack-relay";
    let rig = SkewRig::open_leading(name, [0, 0, 0]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let rec = crate::wire::WireRecord {
        key: encode_key(&key).expect("u32 encodes"),
        value: Some(
            postcard::to_stdvec(&"relayed".to_string())
                .expect("encodes")
                .into(),
        ),
        ver: crate::hlc::Hlc {
            wall_ms: now_ms(),
            logical: 0,
            node: rig.nodes[2].node_id(),
        },
        expires_at_ms: None,
    };

    fan_out_batch(
        &rig.writer.shard,
        &rig.nodes[2],
        &SmolStr::new(name),
        Mode::distributed(),
        vec![FanOutItem::Relay(rec)],
    )
    .await;

    rig.owners_converge_on(key, Some("relayed")).await;
    assert_eq!(rig.writer.shard.forwards_retained(), (0, 0));
    assert_eq!(forward_counters(&snapshotter, name), BTreeMap::new());
    rig.shutdown().await;
}

/// Owners that speak no protocol with acknowledgements never answer, so the
/// writer releases the record once its frames are out, counted nowhere.
#[tokio::test]
async fn a_record_whose_owners_all_speak_protocol_10_is_released_uncounted() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-ack-old-owners";
    let rig = SkewRig::open_leading(name, [0, 0, LEAD_MS]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let mut peers = rig.nodes[2].peers();
    for peer in &mut peers {
        peer.protocol = crate::wire::PROTOCOL_FORWARD_ACK - 1;
    }
    feed_mesh_by_hand(&rig.nodes[2], peers).await;

    rig.writer
        .insert(key, "skewed".into())
        .await
        .expect("insert returns Ok");
    wait_until(
        Duration::from_secs(30),
        "the writer releases the record it sent",
        async || retained_gauge(&snapshotter, name) == Some(0.0),
    )
    .await;
    assert_eq!(rig.writer.shard.forwards_retained(), (0, 0));

    assert!(
        rig.owners
            .iter()
            .all(|cache| cache.shard.forwards_retained() == (0, 0))
    );
    rig.owners_converge_on(key, Some("skewed")).await;
    assert_eq!(forward_counters(&snapshotter, name), BTreeMap::new());
    rig.shutdown().await;
}
