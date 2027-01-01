//! The acknowledged forwards at the shard: what a non-owner retains of a write,
//! what an owner answers, and what a resend pass and a close do with the
//! retained records.

use futures::future::BoxFuture;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::merge_cap::ConcatResolver;
use super::merging::SumResolver;
use super::skew_hold::{TestClock, forward, owned_key, skew_shard};
use super::*;
use crate::store::crdt::{PnCounter, PnCounterResolver, WriterId};
use crate::store::forward_ledger::{
    Awaited, FORWARD_RECORD_OVERHEAD, RESEND_POLL, forward_deadline,
};
use crate::store::shard_forward::{sort_group_answers, unread_entries};
use crate::store::test_support::Gauges;
use crate::wire;

/// The wall clock a test starts at.
const START_MS: u64 = 1_000_000;

/// The non-owner's tombstone TTL.
const TOMBSTONE_TTL: Duration = Duration::from_secs(600);

/// A merge-coalesce window no test waits out.
const WINDOW: Duration = Duration::from_secs(60);

/// The first `n` keys node 1 does not own under `view`.
fn unowned_keys(view: &OwnershipView, n: usize) -> Vec<u32> {
    (0..1_000_000u32)
        .filter(|key| !view.owns(PartId::of_key(&key_bytes(key))))
        .take(n)
        .collect()
}

/// The bytes the ledger counts for a record of `key` holding `value`, `None`
/// for a tombstone.
fn retained_bytes(key: u32, value: Option<&str>) -> usize {
    let value_len = value.map_or(0, |v| {
        postcard::to_stdvec(&v.to_string()).expect("encodes").len()
    });
    key_bytes(&key).len() + value_len + FORWARD_RECORD_OVERHEAD
}

/// The records a shard queued, forwards and resends apart, after it retains the
/// forwards as its fan-out task would.
fn queued<V>(s: &Shard<u32, V>) -> (Vec<WireRecord>, Vec<WireRecord>)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let mut forwards = Vec::new();
    let mut resends = Vec::new();
    for item in s.take_and_retain_for_test() {
        match item {
            FanOutItem::Forward(rec) => forwards.push(rec),
            FanOutItem::Resend(rec) => resends.push(rec),
            FanOutItem::Applied(..) | FanOutItem::Relay(_) | FanOutItem::HandOff(..) => {}
        }
    }
    (forwards, resends)
}

/// `vers` in version order.
fn sorted(mut vers: Vec<Hlc>) -> Vec<Hlc> {
    vers.sort_unstable();
    vers
}

/// The answers naming `settled` and `refused`.
fn answers(settled: &[Hlc], refused: &[Hlc]) -> ForwardAnswers {
    ForwardAnswers {
        settled: settled.to_vec(),
        refused: refused.to_vec(),
    }
}

/// Node 1's Distributed shard at `clock`, with a ten-minute tombstone TTL, its
/// view and the view's sender.
fn non_owner(
    clock: &Arc<TestClock>,
) -> (
    Shard<u32, String>,
    Arc<OwnershipView>,
    watch::Sender<Arc<OwnershipView>>,
) {
    let (s, view, tx, _residency) = skew_shard::<String>(clock);
    (s.with_tombstone_ttl(TOMBSTONE_TTL), view, tx)
}

/// Every counter's name, `reason` label and count.
type Counted = Vec<(String, Option<String>, u64)>;

/// One snapshot's counters, and the last value of each forward ledger gauge,
/// `(records, bytes)`. A snapshot resets the counters it reads, so a test that
/// asserts several readings takes one.
fn readings(recorder: &DebuggingRecorder) -> (Counted, (Option<f64>, Option<f64>)) {
    let mut counted = Counted::new();
    let mut gauges = (None, None);
    for (key, .., value) in recorder.snapshotter().snapshot().into_vec() {
        let name = key.key().name();
        match value {
            DebugValue::Counter(n) => {
                let reason = key
                    .key()
                    .labels()
                    .find(|label| label.key() == "reason")
                    .map(|label| label.value().to_owned());
                counted.push((name.to_owned(), reason, n));
            }
            DebugValue::Gauge(v) if name == "sundog_forward_retained" => {
                gauges.0 = Some(v.into_inner());
            }
            DebugValue::Gauge(v) if name == "sundog_forward_retained_bytes" => {
                gauges.1 = Some(v.into_inner());
            }
            DebugValue::Gauge(_) | DebugValue::Histogram(_) => {}
        }
    }
    (counted, gauges)
}

/// The counters of one snapshot; see [`readings`].
fn counters(recorder: &DebuggingRecorder) -> Counted {
    readings(recorder).0
}

/// The count of `name` under `reason` in `counted`, `0` if it was never
/// counted.
fn counted(counted: &[(String, Option<String>, u64)], name: &str, reason: Option<&str>) -> u64 {
    counted
        .iter()
        .filter(|(n, r, _)| n == name && r.as_deref() == reason)
        .map(|&(.., count)| count)
        .sum()
}

#[tokio::test]
async fn a_non_owner_insert_remove_and_their_batches_retain_each_record() {
    let gauges = Gauges::default();
    let _guard = metrics::set_default_local_recorder(&gauges);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 6);

    s.insert(keys[0], "one".into()).await.expect("insert");
    s.remove(&keys[1]).await.expect("remove");
    s.insert_many([(keys[2], "two".to_string()), (keys[3], "three".to_string())])
        .await
        .expect("insert_many");
    s.remove_many([keys[4], keys[5]])
        .await
        .expect("remove_many");
    let (forwards, resends) = queued(&s);

    let bytes = retained_bytes(keys[0], Some("one"))
        + retained_bytes(keys[1], None)
        + retained_bytes(keys[2], Some("two"))
        + retained_bytes(keys[3], Some("three"))
        + retained_bytes(keys[4], None)
        + retained_bytes(keys[5], None);
    assert_eq!(s.forwards_retained(), (6, bytes));
    assert_eq!((forwards.len(), resends.len()), (6, 0));
    assert_eq!(
        gauges.get("sundog_forward_retained", Some("test")),
        Some(6.0)
    );
    assert_eq!(
        gauges.get("sundog_forward_retained_bytes", Some("test")),
        Some(f64::from(u32::try_from(bytes).expect("small")))
    );
}

#[tokio::test]
async fn an_owner_write_retains_nothing() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = owned_key(&view);
    s.insert(key, "mine".into()).await.expect("insert");
    s.insert_many([(key, "again".to_string())])
        .await
        .expect("insert_many");
    s.remove(&key).await.expect("remove");
    s.remove_many([key]).await.expect("remove_many");
    assert_eq!(
        queued(&s).0,
        Vec::<WireRecord>::new(),
        "nothing is forwarded"
    );
    assert_eq!(s.forwards_retained(), (0, 0));
}

/// A re-arm's version carries a merge-derived node id, which no owner can
/// answer, so the forward goes out unretained.
#[tokio::test]
async fn a_non_owners_rearm_is_forwarded_and_not_retained() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    let base = forward(key, "theirs", 0);

    let lifetime = Lifetime::For(Duration::from_secs(60));
    assert!(s.forward_rearm(key, base, lifetime).await.expect("forward"));

    assert_eq!(queued(&s).0.len(), 1);
    assert_eq!(s.forwards_retained(), (0, 0));
}

/// The sim's drain reports a resend and a relay as the forward they travel as.
#[cfg(feature = "sim")]
#[test]
fn the_sim_drain_reports_a_resend_as_a_forward() {
    let clock = TestClock::at(START_MS);
    let (s, ..) = non_owner(&clock);
    let rec = forward(1, "again", 0);
    assert!(s.fan_out_queue().push(FanOutItem::Resend(rec.clone())));
    let drained = s.drain_fan_out_for_sim();
    assert!(matches!(drained.as_slice(), [SimFanOut::Forward(got)] if *got == rec));
    assert!(s.fan_out_queue().push(FanOutItem::Relay(rec.clone())));
    let drained = s.drain_fan_out_for_sim();
    assert!(matches!(drained.as_slice(), [SimFanOut::Forward(got)] if *got == rec));
}

#[tokio::test]
async fn a_writer_without_max_clock_skew_retains_nothing() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let s = s.with_max_clock_skew(None);
    let keys = unowned_keys(&view, 3);
    s.insert(keys[0], "one".into()).await.expect("insert");
    s.insert_many([(keys[1], "two".to_string())])
        .await
        .expect("insert_many");
    s.remove(&keys[2]).await.expect("remove");
    assert_eq!(queued(&s).0.len(), 3, "the writes are still forwarded");
    assert_eq!(s.forwards_retained(), (0, 0));
}

#[tokio::test]
async fn a_sealed_queue_retains_nothing_new_and_keeps_older_records() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 2);
    s.insert(keys[0], "kept".into()).await.expect("insert");
    assert_eq!(queued(&s).0.len(), 1);
    let retained = (1, retained_bytes(keys[0], Some("kept")));
    s.fan_out_queue().seal();

    let closed = |result: Result<(), CacheError>| matches!(result, Err(CacheError::Closed { .. }));
    assert!(closed(s.insert(keys[0], "later".into()).await));
    assert!(closed(s.remove(&keys[0]).await));
    assert!(closed(
        s.insert_many([(keys[0], "later".to_string()), (keys[1], "new".to_string())])
            .await
    ));
    assert!(closed(s.remove_many([keys[0]]).await));
    assert_eq!(queued(&s).0, Vec::<WireRecord>::new(), "nothing was queued");
    assert_eq!(s.forwards_retained(), retained);
}

#[tokio::test]
async fn a_later_write_of_a_key_supersedes_only_when_versions_settle_it() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, "a".into()).await.expect("insert");
    s.insert(key, "bb".into()).await.expect("insert");
    assert_eq!(queued(&s).0.len(), 2);
    assert_eq!(s.forwards_retained(), (1, retained_bytes(key, Some("bb"))));

    let (s, view, _tx, _residency) = skew_shard::<u32>(&clock);
    let s = s.with_resolver(Arc::new(SumResolver));
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, 1).await.expect("insert");
    s.insert(key, 2).await.expect("insert");
    queued(&s);
    assert_eq!(s.forwards_retained().0, 2, "both contributions count");
    s.remove(&key).await.expect("remove");
    queued(&s);
    assert_eq!(s.forwards_retained().0, 1, "a tombstone beats both");
}

#[tokio::test]
async fn a_full_ledger_forwards_unretained_and_counts_it() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 3);
    s.set_forward_ledger_caps(1, 1024);
    s.insert(keys[0], "a".into()).await.expect("insert");
    s.insert_many([(keys[1], "b".to_string()), (keys[2], "c".to_string())])
        .await
        .expect("insert_many");
    assert_eq!(queued(&s).0.len(), 3);
    assert_eq!(s.forwards_retained().0, 1);
    assert_eq!(
        counted(
            &counters(&recorder),
            "sundog_forward_unretained_total",
            None
        ),
        2
    );
}

#[tokio::test]
async fn a_forward_run_settles_applied_and_losing_records_and_not_held_or_dropped_ones() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let mut owned = (0..1_000_000u32).filter(|key| view.owns(PartId::of_key(&key_bytes(key))));
    let mut next = || owned.next().expect("an owned key");
    let (key, lapsed_key, skewed_key, kept_key) = (next(), next(), next(), next());
    let unowned = unowned_keys(&view, 1)[0];

    let stored = forward(key, "stored", 0);
    let losing = wire_record(key, "older", hlc(START_MS - 10, 99));
    let lapsed = WireRecord {
        value: None,
        ver: hlc(START_MS - 700_000, 99),
        ..forward(lapsed_key, "", 0)
    };
    let skewed = forward(skewed_key, "ahead", 10_000);
    let elsewhere = forward(unowned, "elsewhere", 0);
    let kept = forward(kept_key, "kept", 0);

    let held = vec![
        stored.clone(),
        losing.clone(),
        lapsed.clone(),
        skewed,
        elsewhere,
    ];
    let said = ShardOps::apply_forward_run_settling(&s, held, vec![kept]).await;
    assert_eq!(said.refused, Vec::<Hlc>::new());
    assert_eq!(
        sorted(said.settled),
        sorted(vec![stored.ver, losing.ver, lapsed.ver])
    );
    assert_eq!(s.skew_held().0, 1, "the skewed record is held, unanswered");
    assert_eq!(s.get(&kept_key).await.as_deref(), Some("kept"));

    let said = ShardOps::apply_forward_run_settling(&s, vec![stored.clone()], Vec::new()).await;
    assert_eq!(said, answers(&[stored.ver], &[]), "an equal version");
}

/// A resolver that merges any two sides into bytes no value decodes from.
#[derive(Debug, Clone, Copy, Default)]
struct GarbageResolver;

impl ConflictResolver for GarbageResolver {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.ver >= b.ver { Winner::A } else { Winner::B }
    }

    fn merges(&self) -> bool {
        true
    }

    fn merge(&self, _key: &[u8], _a: RecordView<'_>, _b: RecordView<'_>) -> Option<Merged> {
        Some(Merged {
            value: Bytes::from_static(&[9]),
            expires_at_ms: None,
        })
    }
}

/// A record of `value` for `key` at `lead_ms` past [`START_MS`].
fn vec_record(key: u32, value: &[u8], lead_ms: u64) -> WireRecord {
    WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(
            postcard::to_stdvec(&value.to_vec()).expect("encodes"),
        )),
        ver: hlc(START_MS + lead_ms, 99),
        expires_at_ms: None,
    }
}

#[tokio::test]
async fn a_refused_merge_or_undecodable_record_is_answered_refused() {
    let clock = TestClock::at(START_MS);
    let capped = || {
        let (s, view, tx, residency) = skew_shard::<Vec<u8>>(&clock);
        let s = s
            .with_resolver(Arc::new(ConcatResolver))
            .with_max_frame(wire::forward_frame_len("test".len(), 1, 8));
        (s, view, tx, residency)
    };

    // Too large for the merge against the stored value.
    let (s, view, ..) = capped();
    let key = owned_key(&view);
    let first = vec_record(key, &[1; 4], 0);
    let said = ShardOps::apply_forward_run_settling(&s, vec![first.clone()], Vec::new()).await;
    assert_eq!(said, answers(&[first.ver], &[]));
    let second = vec_record(key, &[2; 4], 1);
    let said = ShardOps::apply_forward_run_settling(&s, vec![second.clone()], Vec::new()).await;
    assert_eq!(said, answers(&[], &[second.ver]));

    // Too large while the two fold in one batch: every record of the key.
    let (s, view, ..) = capped();
    let key = owned_key(&view);
    let (a, b) = (vec_record(key, &[1; 4], 0), vec_record(key, &[2; 4], 1));
    let said =
        ShardOps::apply_forward_run_settling(&s, vec![a.clone(), b.clone()], Vec::new()).await;
    assert_eq!(said.settled, Vec::<Hlc>::new());
    assert_eq!(sorted(said.refused), vec![a.ver, b.ver]);

    // Merged bytes that are not the value type.
    let (s, view, ..) = skew_shard::<Vec<u8>>(&clock);
    let s = s.with_resolver(Arc::new(GarbageResolver));
    let key = owned_key(&view);
    let (a, b) = (vec_record(key, &[1], 0), vec_record(key, &[2], 1));
    ShardOps::apply_forward_run_settling(&s, vec![a], Vec::new()).await;
    let said = ShardOps::apply_forward_run_settling(&s, vec![b.clone()], Vec::new()).await;
    assert_eq!(said, answers(&[], &[b.ver]));

    // Value bytes and key bytes that do not decode.
    let bad_value = WireRecord {
        value: Some(Bytes::from_static(&[9])),
        ..vec_record(key, &[], 2)
    };
    let bad_key = (1..64usize)
        .map(|n| Bytes::from(vec![0x80_u8; n]))
        .find(|bytes| view.owns(PartId::of_key(bytes)))
        .expect("some truncated varint is owned");
    let bad_key = WireRecord {
        key: bad_key,
        ..vec_record(0, &[1], 3)
    };
    let said = ShardOps::apply_forward_run_settling(
        &s,
        vec![bad_value.clone(), bad_key.clone()],
        Vec::new(),
    )
    .await;
    assert_eq!(said, answers(&[], &[bad_value.ver, bad_key.ver]));
}

#[test]
fn a_refused_entry_refuses_every_answered_record_of_its_key_only() {
    let noted = vec![
        (hlc(1, 9), Bytes::from_static(b"a"), true),
        (hlc(2, 9), Bytes::from_static(b"b"), true),
        (hlc(3, 9), Bytes::from_static(b"a"), false),
        (hlc(4, 9), Bytes::from_static(b"b"), false),
    ];
    let mut said = ForwardAnswers::default();
    sort_group_answers(&noted, &[false, false, true, false], &mut said);
    assert_eq!(said, answers(&[hlc(2, 9)], &[hlc(1, 9)]));
}

#[tokio::test]
async fn a_sealed_owner_answers_nothing() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = owned_key(&view);
    s.fan_out_queue().seal();
    let said =
        ShardOps::apply_forward_run_settling(&s, vec![forward(key, "late", 0)], Vec::new()).await;
    assert_eq!(said, ForwardAnswers::default());
    assert_eq!(s.get(&key).await.as_deref(), Some("late"), "it applied");
}

#[tokio::test]
async fn a_resend_of_an_applied_contribution_counts_it_once_and_settles_again() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx, _residency) = skew_shard::<PnCounter>(&clock);
    let s = s
        .with_resolver(Arc::new(PnCounterResolver))
        .with_tombstone_ttl(TOMBSTONE_TTL);
    let key = owned_key(&view);
    let writer = WriterId::new(NodeId::from(99), 1);
    let rec = WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(
            postcard::to_stdvec(&PnCounter::local_delta(writer, 5)).expect("encodes"),
        )),
        ver: hlc(START_MS, 99),
        expires_at_ms: None,
    };
    for _ in 0..2 {
        let (fresh, stale) = ShardOps::fresh_resends(&s, vec![rec.clone()]);
        assert_eq!(stale, Vec::<Hlc>::new());
        let said = ShardOps::apply_forward_run_settling(&s, fresh, Vec::new()).await;
        assert_eq!(said, answers(&[rec.ver], &[]));
        assert_eq!(s.get(&key).await.map(|c| c.value()), Some(5));
    }
}

#[tokio::test]
async fn a_released_held_record_is_reported_settled() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = owned_key(&view);
    let rec = forward(key, "skewed", 10_000);
    let said = ShardOps::apply_forward_run_settling(&s, vec![rec.clone()], Vec::new()).await;
    assert_eq!(said, ForwardAnswers::default());
    assert_eq!(s.release_due_skewed().await, ForwardAnswers::default());
    clock.set(START_MS + 20_000);
    assert_eq!(s.release_due_skewed().await, answers(&[rec.ver], &[]));
}

/// A view of nodes 1 to 6, two owners per part, whose hash differs from the
/// five-node view of [`skew_shard`].
fn wider_view() -> Arc<OwnershipView> {
    Arc::new(OwnershipView::compute(
        NodeId::from(1),
        (1..=6u64).map(NodeId::from).collect(),
        NonZeroU8::new(2).expect("nonzero"),
    ))
}

#[tokio::test(start_paused = true)]
async fn resend_due_forwards_queues_a_resend_after_the_view_changes() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, "one".into()).await.expect("insert");
    let ver = queued(&s).0[0].ver;
    s.mark_forwards_sent(
        vec![(ver, Awaited::Owners(vec![NodeId::from(2)]))],
        view.view_hash(),
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    s.resend_due_forwards();
    assert_eq!(queued(&s), (Vec::new(), Vec::new()), "nothing is due");

    let wider = wider_view();
    assert_ne!(wider.view_hash(), view.view_hash());
    tx.send(wider).expect("receiver alive");
    s.resend_due_forwards();
    let (forwards, resends) = queued(&s);
    assert_eq!(forwards, Vec::<WireRecord>::new());
    assert_eq!(resends.len(), 1);
    assert_eq!(resends[0].ver, ver);
    s.resend_due_forwards();
    assert_eq!(queued(&s).1.len(), 0, "a queued record is not queued twice");
    assert_eq!(
        counted(&counters(&recorder), "sundog_forward_resends_total", None),
        1
    );

    tokio::time::advance(forward_deadline(
        600_000,
        Duration::from_secs(600)
            .as_millis()
            .try_into()
            .expect("fits"),
    ))
    .await;
    s.resend_due_forwards();
    assert_eq!(s.forwards_retained(), (0, 0));
    let (totals, gauges) = readings(&recorder);
    assert_eq!(gauges, (Some(0.0), Some(0.0)), "expiry lowers the gauges");
    assert_eq!(
        counted(&totals, "sundog_forward_unconfirmed_total", Some("expired")),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn resend_due_forwards_waits_while_the_backlog_is_over_capacity() {
    let clock = TestClock::at(START_MS);
    let (mut s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, "one".into()).await.expect("insert");
    let ver = queued(&s).0[0].ver;
    s.mark_forwards_sent(
        vec![(ver, Awaited::Owners(vec![NodeId::from(2)]))],
        view.view_hash(),
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    s.fan_out_backlog_capacity = 0;
    assert!(s.fan_out_queue().push(FanOutItem::Applied(key, ver)));
    s.resend_due_forwards();
    assert_eq!(queued(&s).1.len(), 0);
    s.resend_due_forwards();
    assert_eq!(queued(&s).1.len(), 1, "the backlog has drained");
}

#[tokio::test(start_paused = true)]
async fn resend_due_forwards_does_nothing_once_the_queue_is_sealed() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, "one".into()).await.expect("insert");
    let ver = queued(&s).0[0].ver;
    s.mark_forwards_sent(
        vec![(ver, Awaited::Owners(vec![NodeId::from(2)]))],
        view.view_hash(),
    );
    s.fan_out_queue().seal();
    tokio::time::advance(Duration::from_secs(5)).await;
    s.resend_due_forwards();
    assert_eq!(queued(&s).1.len(), 0);
    assert_eq!(s.forwards_retained().0, 1);
}

#[tokio::test]
async fn the_forward_wait_and_wake_follow_the_ledger() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 2);
    assert_eq!(s.next_forward_wait(), None);
    s.insert(keys[0], "one".into()).await.expect("insert");
    queued(&s);
    tokio::time::timeout(Duration::from_secs(1), s.forward_wake_notified())
        .await
        .expect("the first record wakes the waiter");
    assert_eq!(s.next_forward_wait(), Some(RESEND_POLL));
    s.insert(keys[1], "two".into()).await.expect("insert");
    queued(&s);
    let second = tokio::time::timeout(Duration::from_millis(20), s.forward_wake_notified()).await;
    assert!(second.is_err(), "a ledger that holds a record wakes nobody");
}

#[tokio::test]
async fn fresh_resends_drops_a_stale_record_and_counts_it() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = owned_key(&view);
    let fresh = forward(key, "fresh", 0);
    let stale = wire_record(key, "stale", hlc(START_MS - 600_000, 99));
    let (kept, refused) = ShardOps::fresh_resends(&s, vec![fresh.clone(), stale.clone()]);
    assert_eq!(kept, vec![fresh]);
    assert_eq!(refused, vec![stale.ver]);
    assert_eq!(
        counted(
            &counters(&recorder),
            "sundog_forward_stale_dropped_total",
            None
        ),
        1
    );
}

#[tokio::test]
async fn a_receiver_without_max_clock_skew_refuses_every_resend() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let s = s.with_max_clock_skew(None);
    let key = owned_key(&view);
    let recs = vec![forward(key, "now", 0), forward(key, "future", 10_000)];
    let vers: Vec<Hlc> = recs.iter().map(|rec| rec.ver).collect();
    let (fresh, stale) = ShardOps::fresh_resends(&s, recs);
    assert_eq!(fresh, Vec::<WireRecord>::new());
    assert_eq!(stale, vers);
}

#[tokio::test]
async fn a_coalesced_merge_fold_is_retained_once() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx, _residency) = skew_shard::<u32>(&clock);
    let s = s
        .with_resolver(Arc::new(SumResolver))
        .with_merge_coalesce_window(WINDOW);
    let key = unowned_keys(&view, 1)[0];
    s.merge(key, 1).await.expect("merge");
    s.merge(key, 2).await.expect("merge");
    assert_eq!(s.forwards_retained(), (0, 0), "the fold is pending");
    s.flush_all_pending_merges();
    assert_eq!(queued(&s).0.len(), 1);
    assert_eq!(s.forwards_retained().0, 1);
}

/// A resolver whose merged value is a slice of a buffer it keeps.
#[derive(Debug)]
struct SlicingResolver {
    buffer: Bytes,
}

impl ConflictResolver for SlicingResolver {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.ver >= b.ver { Winner::A } else { Winner::B }
    }

    fn merges(&self) -> bool {
        true
    }

    fn merge(&self, _key: &[u8], _a: RecordView<'_>, _b: RecordView<'_>) -> Option<Merged> {
        Some(Merged {
            value: self.buffer.slice(..1),
            expires_at_ms: None,
        })
    }
}

#[tokio::test]
async fn a_forwarded_fold_keeps_no_slice_of_a_resolvers_buffer() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx, _residency) = skew_shard::<u32>(&clock);
    let buffer = Bytes::from(vec![7_u8; 4096]);
    let s = s
        .with_resolver(Arc::new(SlicingResolver {
            buffer: buffer.clone(),
        }))
        .with_merge_coalesce_window(WINDOW);
    let key = unowned_keys(&view, 1)[0];
    s.merge(key, 1).await.expect("merge");
    s.merge(key, 2).await.expect("merge");
    s.flush_all_pending_merges();
    let value = queued(&s).0[0].value.clone().expect("a put");
    assert_eq!(value.as_ref(), [7]);
    assert!(!buffer.as_ptr_range().contains(&value.as_ptr()));
}

#[tokio::test]
async fn closing_the_ledger_counts_what_is_left_once() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 3);
    s.insert_many([(keys[0], "a".to_string()), (keys[1], "b".to_string())])
        .await
        .expect("insert_many");
    ShardOps::close_forward_ledger(&s);
    ShardOps::close_forward_ledger(&s);
    assert_eq!(s.forwards_retained(), (0, 0));
    assert_eq!(
        counted(
            &counters(&recorder),
            "sundog_forward_unconfirmed_total",
            Some("closed")
        ),
        2
    );
    s.insert(keys[2], "c".into()).await.expect("insert");
    queued(&s);
    assert_eq!(s.forwards_retained(), (0, 0), "a closed ledger takes none");
}

#[tokio::test]
async fn dropping_an_old_handle_leaves_a_reopened_caches_gauges() {
    let gauges = Gauges::default();
    let _guard = metrics::set_default_local_recorder(&gauges);
    let clock = TestClock::at(START_MS);
    let (old, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 2);
    old.insert(keys[0], "a".into()).await.expect("insert");
    ShardOps::close_forward_ledger(&old);
    assert_eq!(
        gauges.get("sundog_forward_retained", Some("test")),
        Some(0.0)
    );

    let (reopened, ..) = non_owner(&clock);
    reopened.insert(keys[1], "b".into()).await.expect("insert");
    queued(&reopened);
    drop(old);
    assert_eq!(
        gauges.get("sundog_forward_retained", Some("test")),
        Some(1.0)
    );
    assert_eq!(
        gauges.get("sundog_forward_unconfirmed_total", Some("test")),
        Some(1.0)
    );
    drop(reopened);
    assert_eq!(
        gauges.get("sundog_forward_retained", Some("test")),
        Some(0.0),
        "a handle that was never closed closes its ledger as it drops"
    );
    assert_eq!(
        gauges.get("sundog_forward_unconfirmed_total", Some("test")),
        Some(2.0)
    );
}

#[tokio::test]
async fn answer_forwards_counts_each_record_once() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 2);
    s.insert_many([(keys[0], "a".to_string()), (keys[1], "b".to_string())])
        .await
        .expect("insert_many");
    let vers: Vec<Hlc> = queued(&s).0.iter().map(|rec| rec.ver).collect();
    let (two, three) = (NodeId::from(2), NodeId::from(3));
    // An answer that arrives before the send returns is kept.
    ShardOps::forward_answered(&s, two, answers(&vers, &[]));
    let awaited = || Awaited::Owners(vec![two, three]);
    s.mark_forwards_sent(vec![(vers[0], awaited()), (vers[1], awaited())], 1);
    assert_eq!(s.forwards_retained().0, 2);
    let from_three = answers(&vers[..1], &vers[1..]);
    s.answer_forwards(three, from_three.clone());
    s.answer_forwards(three, from_three);
    s.answer_forwards(two, answers(&vers, &[]));
    assert_eq!(s.forwards_retained(), (0, 0));
    let (totals, gauges) = readings(&recorder);
    assert_eq!(gauges, (Some(0.0), Some(0.0)), "answers lower the gauges");
    assert_eq!(counted(&totals, "sundog_forward_acked_total", None), 1);
    assert_eq!(
        counted(&totals, "sundog_forward_unconfirmed_total", Some("refused")),
        1
    );
}

#[tokio::test]
async fn a_send_that_no_owner_answers_releases_uncounted() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, "a".into()).await.expect("insert");
    assert!(ShardOps::forwards_unacked_in_flight(&s));
    let ver = queued(&s).0[0].ver;
    s.mark_forwards_sent(vec![(ver, Awaited::Release)], 1);
    assert_eq!(s.forwards_retained(), (0, 0));
    assert!(!ShardOps::forwards_unacked_in_flight(&s));
    let (totals, gauges) = readings(&recorder);
    assert_eq!(
        gauges,
        (Some(0.0), Some(0.0)),
        "a release lowers the gauges"
    );
    assert_eq!(counted(&totals, "sundog_forward_acked_total", None), 0);
    assert_eq!(
        counted(&totals, "sundog_forward_unconfirmed_total", None),
        0
    );
}

/// A shard that implements only what `ShardOps` requires, counting the batches
/// its forward run applies.
#[derive(Default)]
struct BareShard {
    applied: std::sync::atomic::AtomicUsize,
}

impl ShardOps for BareShard {
    fn apply_remote(&self, _rec: WireRecord) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn apply_remote_batch(&self, recs: Vec<WireRecord>) -> BoxFuture<'_, ()> {
        self.applied.fetch_add(recs.len(), Ordering::SeqCst);
        Box::pin(async {})
    }

    fn invalidate(&self, _key: Bytes, _ver: Hlc) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn digests(&self) -> BoxFuture<'_, Vec<BucketDigest>> {
        Box::pin(async { Vec::new() })
    }

    fn bucket_entries(&self, _bucket: u16) -> BoxFuture<'_, Vec<KeyVersion>> {
        Box::pin(async { Vec::new() })
    }

    fn entries_for_buckets(&self, _buckets: Vec<u16>) -> BoxFuture<'_, BucketEntries> {
        Box::pin(async { Vec::new() })
    }

    fn bucket_lens(&self, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketLen>> {
        Box::pin(async { Vec::new() })
    }

    fn part_digests(&self, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketPartDigests>> {
        Box::pin(async { Vec::new() })
    }

    fn entries_for_parts(&self, _parts: Vec<BucketPart>) -> BoxFuture<'_, PartEntries> {
        Box::pin(async { Vec::new() })
    }

    fn records_for(&self, _keys: Vec<Bytes>) -> BoxFuture<'_, Vec<WireRecord>> {
        Box::pin(async { Vec::new() })
    }

    fn snapshot_chunks(&self) -> futures::stream::BoxStream<'static, Vec<WireRecord>> {
        Box::pin(futures::stream::empty())
    }

    fn gc_tombstones(&self, _defer: bool) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn run_pending_tasks(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn the_default_forward_methods_of_shard_ops_answer_nothing() {
    let bare = BareShard::default();
    let rec = forward(1, "a", 0);
    let said = bare
        .apply_forward_run_settling(vec![rec.clone()], vec![rec.clone()])
        .await;
    assert_eq!(said, ForwardAnswers::default());
    assert_eq!(bare.applied.load(Ordering::SeqCst), 2);
    assert_eq!(
        bare.fresh_resends(vec![rec.clone()]),
        (vec![rec.clone()], Vec::new())
    );
    bare.forward_answered(NodeId::from(2), answers(&[rec.ver], &[]));
    assert!(!bare.forwards_unacked_in_flight());
    bare.close_forward_ledger();
}

#[test]
fn a_resend_survives_the_backlog_dedupe() {
    let rec = forward(1, "a", 0);
    let items: Vec<FanOutItem<u32>> = vec![
        FanOutItem::Applied(2, hlc(1, 1)),
        FanOutItem::Resend(rec.clone()),
        FanOutItem::Applied(2, hlc(2, 1)),
        FanOutItem::Resend(rec.clone()),
    ];
    assert_eq!(
        newest_per_backlog(items),
        vec![
            FanOutItem::Applied(2, hlc(2, 1)),
            FanOutItem::Resend(rec.clone()),
            FanOutItem::Resend(rec),
        ]
    );
}

/// The gauges and the acked counter reach the handles registered at the first
/// retain: a later retain or answer looks nothing up in the registry, whatever
/// recorder is installed by then.
#[tokio::test]
async fn the_ledger_registers_its_metrics_once() {
    let first = DebuggingRecorder::new();
    let later = DebuggingRecorder::new();
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 2);
    let guard = metrics::set_default_local_recorder(&first);
    s.insert(keys[0], "a".into()).await.expect("insert");
    let mut vers: Vec<Hlc> = queued(&s).0.iter().map(|rec| rec.ver).collect();
    drop(guard);

    let guard = metrics::set_default_local_recorder(&later);
    s.insert(keys[1], "b".into()).await.expect("insert");
    vers.extend(queued(&s).0.iter().map(|rec| rec.ver));
    let two = NodeId::from(2);
    s.mark_forwards_sent(vec![(vers[0], Awaited::Owners(vec![two]))], 1);
    ShardOps::forward_answered(&s, two, answers(&vers[..1], &[]));
    drop(guard);

    let (totals, gauges) = readings(&first);
    assert_eq!(counted(&totals, "sundog_forward_acked_total", None), 1);
    assert_eq!(gauges.0, Some(1.0));
    assert_eq!(
        readings(&later).1,
        (None, None),
        "nothing is registered again"
    );
}

/// A shard that never retains a record registers no forward ledger series.
#[tokio::test]
async fn a_shard_that_retains_nothing_has_no_forward_series() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    s.insert(owned_key(&view), "a".into())
        .await
        .expect("insert");
    queued(&s);
    s.mark_forwards_sent(Vec::new(), 1);
    ShardOps::close_forward_ledger(&s);
    let series: Vec<String> = recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, ..)| key.key().name().to_owned())
        .filter(|name| name.starts_with("sundog_forward_"))
        .collect();
    assert_eq!(series, Vec::<String>::new());
}

/// Runs `work` while another thread holds `s`'s ledger lock, and panics if it
/// does not return until the lock is free.
fn returns_while_the_ledger_is_held<V>(s: &Shard<u32, V>, work: impl FnOnce() + Send)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let _ledger = s.hold_forward_ledger();
            locked_tx.send(()).expect("the test waits");
            let _ = release_rx.recv();
        });
        locked_rx.recv().expect("the lock is taken");
        scope.spawn(move || {
            work();
            let _ = done_tx.send(());
        });
        let returned = done_rx.recv_timeout(Duration::from_secs(10));
        drop(release_tx);
        returned.expect("the work returns with the ledger lock held");
    });
}

#[test]
fn a_forwarded_write_takes_no_ledger_lock() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 4);
    returns_while_the_ledger_is_held(&s, || {
        s.insert_sync(keys[0], "a".into()).expect("insert");
        s.remove_sync(&keys[1]).expect("remove");
        futures::executor::block_on(
            s.insert_many([(keys[2], "b".to_string()), (keys[3], "c".to_string())]),
        )
        .expect("insert_many");
    });
    assert_eq!(queued(&s).0.len(), 4);
    assert_eq!(s.forwards_retained().0, 4);
}

#[test]
fn retain_forwards_retains_only_what_this_node_stamped() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 6);
    let own = |key: u32| wire_record(key, "v", hlc(START_MS + u64::from(key % 7), 1));
    let rearm = WireRecord {
        ver: Hlc {
            node: NodeId::merge_derived(1),
            ..own(keys[1]).ver
        },
        ..own(keys[1])
    };
    let items: Vec<FanOutItem<u32>> = vec![
        FanOutItem::Forward(own(keys[0])),
        FanOutItem::Forward(rearm),
        FanOutItem::Forward(wire_record(keys[2], "v", hlc(START_MS, 99))),
        FanOutItem::Relay(own(keys[3])),
        FanOutItem::Resend(own(keys[4])),
        FanOutItem::HandOff(own(keys[5]), tokio::time::Instant::now()),
        FanOutItem::Applied(keys[0], hlc(START_MS, 1)),
    ];
    s.retain_forwards(&items);
    assert_eq!(
        s.forwards_retained(),
        (1, retained_bytes(keys[0], Some("v")))
    );

    let unbounded = non_owner(&clock).0.with_max_clock_skew(None);
    let replicated = Shard::<u32, String>::new(
        SmolStr::new("test"),
        Mode::Replicated,
        NodeId::from(1),
        u64::MAX,
        None,
        None,
    )
    .with_max_clock_skew(Some(Duration::from_secs(1)));
    for none in [&unbounded, &replicated] {
        returns_while_the_ledger_is_held(none, || none.retain_forwards(&items));
        assert_eq!(none.forwards_retained(), (0, 0));
    }
}

#[tokio::test]
async fn retain_forwards_leaves_a_version_already_held_alone() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    let rec = wire_record(key, "first", hlc(START_MS, 1));
    let two = NodeId::from(2);
    s.retain_forwards(&[FanOutItem::Forward(rec.clone())]);
    ShardOps::forward_answered(&s, two, answers(&[rec.ver], &[]));
    assert_eq!(s.forwards_retained().0, 1, "not sent yet");

    let again = wire_record(key, "a longer value", rec.ver);
    s.retain_forwards(&[FanOutItem::Forward(again)]);
    assert_eq!(
        s.forwards_retained(),
        (1, retained_bytes(key, Some("first")))
    );
    s.mark_forwards_sent(vec![(rec.ver, Awaited::Owners(vec![two]))], 1);
    assert_eq!(s.forwards_retained(), (0, 0), "the answer stands");
}

#[tokio::test]
async fn a_relayed_record_is_never_retained() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    let rec = wire_record(key, "mine", hlc(START_MS, 1));
    s.redirect_to_owners(vec![rec.clone()], "a test");
    assert_eq!(
        s.take_and_retain_for_test(),
        vec![FanOutItem::Relay(rec.clone())]
    );
    assert_eq!(s.forwards_retained(), (0, 0));

    s.retain_forwards(&[FanOutItem::Forward(rec.clone())]);
    assert_eq!(s.forwards_retained().0, 1);
    s.mark_forwards_sent(vec![(rec.ver, Awaited::Release)], 1);
    s.redirect_to_owners(vec![rec], "a test");
    assert_eq!(s.take_and_retain_for_test().len(), 1);
    assert_eq!(s.forwards_retained(), (0, 0), "released, and relayed");
}

#[tokio::test]
async fn two_writes_of_a_key_in_one_backlog_retain_the_newer() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, "a".into()).await.expect("insert");
    s.insert(key, "newer".into()).await.expect("insert");
    let (forwards, _) = queued(&s);
    assert_eq!(forwards.len(), 2, "both are sent");
    assert_eq!(
        s.forwards_retained(),
        (1, retained_bytes(key, Some("newer")))
    );
    s.mark_forwards_sent(vec![(forwards[1].ver, Awaited::Release)], 1);
    assert_eq!(s.forwards_retained(), (0, 0), "the newer one was held");

    let (s, view, _tx, _residency) = skew_shard::<u32>(&clock);
    let s = s.with_resolver(Arc::new(SumResolver));
    let key = unowned_keys(&view, 1)[0];
    s.insert(key, 1).await.expect("insert");
    s.insert(key, 2).await.expect("insert");
    assert_eq!(queued(&s).0.len(), 2);
    assert_eq!(s.forwards_retained().0, 2, "a merge needs both");
}

#[tokio::test]
async fn the_linger_waits_for_a_backlog_the_fan_out_has_not_retained() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = unowned_keys(&view, 1)[0];
    let unacked = ShardOps::forwards_unacked_in_flight;
    assert!(!unacked(&s));
    s.insert(key, "queued".into()).await.expect("insert");
    assert!(unacked(&s), "the queue holds a forward");

    let queue = s.fan_out_queue();
    let backlog = queue.take_backlog();
    assert_eq!(s.forwards_retained(), (0, 0));
    assert!(unacked(&s), "a taken backlog is not retained yet");
    s.retain_forwards(backlog.items());
    let items = backlog.into_items();
    assert!(unacked(&s), "the ledger awaits a first answer");
    let [FanOutItem::Forward(rec)] = items.as_slice() else {
        panic!("one forward: {items:?}");
    };
    let two = NodeId::from(2);
    s.mark_forwards_sent(vec![(rec.ver, Awaited::Owners(vec![two]))], 1);
    ShardOps::forward_answered(&s, two, answers(&[rec.ver], &[]));
    assert!(!unacked(&s), "answered");

    let unbounded = non_owner(&clock).0.with_max_clock_skew(None);
    unbounded
        .insert(key, "queued".into())
        .await
        .expect("insert");
    assert!(!unbounded.fan_out_queue().is_idle());
    assert!(!unacked(&unbounded), "nothing is retained to wait for");
}

#[tokio::test]
async fn a_forward_still_queued_at_close_counts_as_the_fan_out_would() {
    let recorder = DebuggingRecorder::new();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 4);
    for &key in &keys {
        s.insert(key, "v".into()).await.expect("insert");
    }
    s.insert(keys[3], "newer".into()).await.expect("insert");
    ShardOps::close_forward_ledger(&s);
    assert_eq!(s.forwards_retained(), (0, 0));
    let totals = counters(&recorder);
    assert_eq!(
        counted(&totals, "sundog_forward_unconfirmed_total", Some("closed")),
        4
    );
    assert_eq!(counted(&totals, "sundog_forward_unretained_total", None), 0);
    assert_eq!(queued(&s).0.len(), 5, "the queue keeps its items");

    let (s, view, _tx) = non_owner(&clock);
    let keys = unowned_keys(&view, 3);
    s.set_forward_ledger_caps(2, 1024);
    for &key in &keys {
        s.insert(key, "v".into()).await.expect("insert");
    }
    ShardOps::close_forward_ledger(&s);
    let totals = counters(&recorder);
    assert_eq!(
        counted(&totals, "sundog_forward_unconfirmed_total", Some("closed")),
        2
    );
    assert_eq!(counted(&totals, "sundog_forward_unretained_total", None), 1);
}

/// A record of node 99's `value` for `key`, a counter contribution stamped
/// `lead_ms` past [`START_MS`].
fn contribution(key: u32, value: &PnCounter, lead_ms: u64) -> WireRecord {
    WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(postcard::to_stdvec(value).expect("encodes"))),
        ver: hlc(START_MS + lead_ms, 99),
        expires_at_ms: None,
    }
}

/// Applies `rec` as an owner applies a resend, and answers what it says of it.
async fn resent<V>(s: &Shard<u32, V>, rec: &WireRecord) -> ForwardAnswers
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let (fresh, stale) = ShardOps::fresh_resends(s, vec![rec.clone()]);
    assert_eq!(stale, Vec::<Hlc>::new(), "within the freshness window");
    ShardOps::apply_forward_run_settling(s, fresh, Vec::new()).await
}

/// Sweeps `s` with `clock` past `deadline_ms`, which leaves `key` absent.
async fn expire_and_sweep<V>(s: &Shard<u32, V>, clock: &TestClock, key: u32, deadline_ms: u64)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    clock.set(deadline_ms + 100);
    ShardOps::run_pending_tasks(s).await;
    assert!(s.get(&key).await.is_none(), "the entry expired");
}

/// A merging cache keeps no tombstone for an expired entry, so a resent
/// contribution finds nothing stored and starts a value again, with the resent
/// record's own expiry.
#[tokio::test]
async fn a_resent_contribution_starts_a_value_again_once_its_entry_has_expired() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx, _residency) = skew_shard::<PnCounter>(&clock);
    let s = s
        .with_resolver(Arc::new(PnCounterResolver))
        .with_tombstone_ttl(TOMBSTONE_TTL);
    let key = owned_key(&view);
    let five = contribution(
        key,
        &PnCounter::local_delta(WriterId::new(NodeId::from(99), 1), 5),
        0,
    );
    ShardOps::apply_forward_run_settling(&s, vec![five.clone()], Vec::new()).await;
    let one = WireRecord {
        expires_at_ms: Some(START_MS + 100),
        ..contribution(
            key,
            &PnCounter::local_delta(WriterId::new(NodeId::from(98), 1), 1),
            1,
        )
    };
    ShardOps::apply_forward_run_settling(&s, vec![one], Vec::new()).await;
    assert_eq!(s.get(&key).await.map(|c| c.value()), Some(6));

    expire_and_sweep(&s, &clock, key, START_MS + 100).await;
    assert_eq!(s.tombstone_count(), 0);

    assert_eq!(resent(&s, &five).await, answers(&[five.ver], &[]));
    assert_eq!(s.get(&key).await.map(|c| c.value()), Some(5));
    assert_eq!(s.ttl_of(&key), Some(Ttl::Never));
}

/// Under a resolver that orders by version alone, the expiry tombstone carries
/// the newer put's version, so the older resent put loses to it and is
/// answered settled.
#[tokio::test]
async fn a_resent_put_stays_out_once_its_key_has_expired() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let key = owned_key(&view);
    let first = forward(key, "first", 0);
    let newer = WireRecord {
        expires_at_ms: Some(START_MS + 100),
        ..forward(key, "newer", 10)
    };
    ShardOps::apply_forward_run_settling(&s, vec![first.clone()], Vec::new()).await;
    ShardOps::apply_forward_run_settling(&s, vec![newer], Vec::new()).await;

    expire_and_sweep(&s, &clock, key, START_MS + 100).await;
    assert_eq!(s.tombstone_count(), 1, "the expiry tombstone");

    assert_eq!(resent(&s, &first).await, answers(&[first.ver], &[]));
    assert_eq!(s.get(&key).await, None);
}

/// A resolver that reads values: the greater value bytes win, whatever the
/// versions.
#[derive(Debug, Clone, Copy, Default)]
struct GreaterValueResolver;

impl ConflictResolver for GreaterValueResolver {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.value >= b.value {
            Winner::A
        } else {
            Winner::B
        }
    }
}

/// Under a resolver that reads values, the expired winner can carry a lower
/// version than a record it outranked, and that record resent is newer than
/// the expiry tombstone, so it is stored.
#[tokio::test]
async fn a_resent_put_above_an_expired_winners_version_is_stored_again() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx) = non_owner(&clock);
    let s = s.with_resolver(Arc::new(GreaterValueResolver));
    let key = owned_key(&view);
    let winner = WireRecord {
        expires_at_ms: Some(START_MS + 100),
        ..forward(key, "zz", 0)
    };
    let outranked = forward(key, "aa", 10);
    ShardOps::apply_forward_run_settling(&s, vec![winner], Vec::new()).await;
    ShardOps::apply_forward_run_settling(&s, vec![outranked.clone()], Vec::new()).await;
    assert_eq!(s.get(&key).await.as_deref(), Some("zz"));

    expire_and_sweep(&s, &clock, key, START_MS + 100).await;
    assert_eq!(s.tombstone_count(), 1, "the expiry tombstone");

    assert_eq!(resent(&s, &outranked).await, answers(&[outranked.ver], &[]));
    assert_eq!(s.get(&key).await.as_deref(), Some("aa"));
}

/// An owner applies a resend into a part it has not finished pulling, and
/// serves it until the delete made since arrives, which then outranks it.
#[tokio::test]
async fn a_resend_into_a_part_still_pulling_is_stored_until_its_delete_arrives() {
    let clock = TestClock::at(START_MS);
    let (s, view, _tx, residency) = skew_shard::<String>(&clock);
    let s = s.with_tombstone_ttl(TOMBSTONE_TTL);
    let key = owned_key(&view);
    let part = PartId::of_key(&key_bytes(&key));
    residency.mark_cold(&[part]);
    assert!(ShardOps::is_cold_part(&s, part));

    let put = forward(key, "resent", 0);
    assert_eq!(resent(&s, &put).await, answers(&[put.ver], &[]));
    assert_eq!(s.get(&key).await.as_deref(), Some("resent"));

    let delete = WireRecord {
        value: None,
        ..forward(key, "", 10)
    };
    ShardOps::apply_remote(&s, delete).await;
    assert_eq!(s.get(&key).await, None);
    assert_eq!(resent(&s, &put).await, answers(&[put.ver], &[]));
    assert_eq!(s.get(&key).await, None, "the delete outranks the resend");
}

#[test]
fn a_put_shares_its_keys_unread_mark_and_a_delete_stands_alone() {
    let entry =
        |key: &'static str, wall_ms| (hlc(wall_ms, 1), Bytes::from_static(key.as_bytes()), true);
    let noted = [entry("a", 1), entry("b", 2), entry("a", 3)];
    let puts = [false; 3];
    assert_eq!(
        unread_entries(&noted, &puts, &[false, false, true]),
        [true, false, true]
    );
    assert_eq!(unread_entries(&noted, &puts, &[false; 3]), [false; 3]);
    // A put, then a delete of its key: the refused put counts, the delete
    // does not.
    assert_eq!(
        unread_entries(&noted, &[false, false, true], &[true, false, false]),
        [true, false, false]
    );
    // A delete, then a put of its key: neither borrows the other's mark.
    assert_eq!(
        unread_entries(&noted, &[true, false, false], &[false; 3]),
        [false; 3]
    );
    assert_eq!(
        unread_entries(&noted, &[true, false, false], &[false, false, true]),
        [false, false, true]
    );
    // A put after the delete is outside the run the leading put stands for.
    let noted = [entry("a", 1), entry("a", 2), entry("a", 3)];
    assert_eq!(
        unread_entries(&noted, &[false, true, false], &[true, false, false]),
        [true, false, false]
    );
    assert_eq!(
        unread_entries(&noted, &[false, true, false], &[false, false, true]),
        [false, false, true]
    );
}
