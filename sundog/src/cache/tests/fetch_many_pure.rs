//! Tests of the pure rules of the batch read and of its two ways of asking an owner.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tokio::time::Instant;

use super::*;
use crate::cache::fetch_many::{
    KeyAnswer, LOCAL_CHUNK, Outcome, ReplyBody, Route, SINGLE_IN_FLIGHT, Transition, ask_batch,
    ask_each, classify_reply, follow_up_cap, group_by_owner, lone_key_frames, next_chunk,
    record_batch_outcomes, request_budget, restarts, retries_after, single_answer, transition,
};
use crate::error::CodecError;
use crate::net::{FetchManyAnswer, FetchManyOutcome, FetchOutcome};
use crate::wire;

fn keys(n: u32) -> Vec<bytes::Bytes> {
    (0..n)
        .map(|key| encode_key(&key).expect("u32 encodes"))
        .collect()
}

fn record(key: &bytes::Bytes, wall_ms: u64) -> WireRecord {
    WireRecord {
        key: key.clone(),
        value: Some(bytes::Bytes::from_static(b"v")),
        ver: crate::hlc::Hlc {
            wall_ms,
            logical: 0,
            node: NodeId::from(2),
        },
        expires_at_ms: None,
    }
}

fn answer(answered: u32, found: Vec<WireRecord>, missed: &[u32], stale: &[u32]) -> FetchManyAnswer {
    FetchManyAnswer {
        found,
        missed: missed.to_vec(),
        stale: stale.to_vec(),
        answered,
    }
}

fn io(kind: std::io::ErrorKind) -> CodecError {
    CodecError::Io(std::io::Error::new(kind, "boom"))
}

#[test]
fn classify_reply_treats_no_progress_and_overlong_replies_as_no_answer() {
    let keys = keys(3);
    assert_eq!(classify_reply(&keys, answer(0, vec![], &[], &[])), None);
    assert_eq!(classify_reply(&keys, answer(4, vec![], &[], &[])), None);
    assert_eq!(
        classify_reply(&keys, answer(u32::MAX, vec![], &[], &[])),
        None
    );
    assert_eq!(
        classify_reply(&[], answer(0, vec![], &[], &[])),
        Some(vec![]),
        "an empty request is answered by covering nothing"
    );
}

#[test]
fn classify_reply_ignores_what_it_says_of_keys_past_answered() {
    let keys = keys(3);
    let got = classify_reply(
        &keys,
        answer(1, vec![record(&keys[2], 1)], &[1, 2, 9], &[1]),
    )
    .expect("answered");
    assert_eq!(
        got,
        vec![
            KeyAnswer::Declined,
            KeyAnswer::Deferred,
            KeyAnswer::Deferred
        ]
    );
}

#[test]
fn classify_reply_reads_each_covered_position_by_the_record_and_the_lists() {
    let keys = keys(5);
    let stranger = encode_key(&99u32).expect("u32 encodes");
    let got = classify_reply(
        &keys,
        // 0 has a record and is listed missed and stale; 1 missed only; 2
        // stale only; 3 both; 4 neither.
        answer(
            5,
            vec![record(&keys[0], 1), record(&stranger, 1)],
            &[0, 1, 3],
            &[0, 2, 3],
        ),
    )
    .expect("answered");
    assert_eq!(
        got,
        vec![
            KeyAnswer::Found(record(&keys[0], 1)),
            KeyAnswer::Missed,
            KeyAnswer::Stale,
            KeyAnswer::Declined,
            KeyAnswer::Declined,
        ]
    );
}

#[test]
fn classify_reply_takes_the_highest_version_among_duplicate_records() {
    let keys = keys(1);
    for order in [[1, 3, 2], [3, 1, 2], [2, 1, 3]] {
        let found = order.iter().map(|&v| record(&keys[0], v)).collect();
        assert_eq!(
            classify_reply(&keys, answer(1, found, &[], &[])),
            Some(vec![KeyAnswer::Found(record(&keys[0], 3))]),
            "{order:?}"
        );
    }
}

#[test]
fn classify_reply_gives_equal_key_bytes_the_same_record() {
    let one = encode_key(&1u32).expect("u32 encodes");
    let keys = vec![one.clone(), one.clone()];
    assert_eq!(
        classify_reply(&keys, answer(2, vec![record(&one, 1)], &[], &[])),
        Some(vec![KeyAnswer::Found(record(&one, 1)); 2])
    );
}

#[test]
fn next_chunk_holds_the_key_and_byte_limits_at_their_edges() {
    assert_eq!(next_chunk([], 10), 0);
    assert_eq!(
        next_chunk(
            std::iter::repeat_n(1, wire::FETCH_MANY_KEYS + 1),
            usize::MAX
        ),
        wire::FETCH_MANY_KEYS
    );
    let half = wire::FETCH_MANY_KEY_BYTES / 2;
    assert_eq!(next_chunk([half, half, 1], usize::MAX), 2, "exactly full");
    assert_eq!(next_chunk([half, half + 1], usize::MAX), 1);
    assert_eq!(
        next_chunk([wire::FETCH_MANY_KEY_BYTES + 1, 1], usize::MAX),
        1,
        "an oversized key travels alone"
    );
    assert_eq!(
        next_chunk([1, wire::FETCH_MANY_KEY_BYTES + 1], usize::MAX),
        1
    );
    assert_eq!(next_chunk([1, 1, 1], 2), 2);
    assert_eq!(next_chunk([1, 1], 0), 1, "a queue always moves");
}

#[test]
fn follow_up_cap_is_twice_the_last_answer_and_at_least_one() {
    assert_eq!(follow_up_cap(0), 1);
    assert_eq!(follow_up_cap(1), 2);
    assert_eq!(follow_up_cap(100), 200);
    assert_eq!(follow_up_cap(wire::FETCH_MANY_KEYS), wire::FETCH_MANY_KEYS);
    assert_eq!(follow_up_cap(usize::MAX), wire::FETCH_MANY_KEYS);
}

#[test]
fn lone_key_frames_refuses_only_a_key_no_request_frame_holds() {
    let cache = SmolStr::new("frames");
    let sized = |len| bytes::Bytes::from(vec![0u8; len]);
    assert!(lone_key_frames(&cache, &sized(16), u64::MAX, u32::MAX));
    assert!(lone_key_frames(&cache, &sized(wire::MAX_FRAME - 64), 1, 1));
    assert!(!lone_key_frames(&cache, &sized(wire::MAX_FRAME), 1, 1));
    // The widest key that fits, found by encoding, is the widest accepted.
    let fits = |len: usize| {
        wire::encode(&wire::Msg::FetchMany {
            cache: cache.clone(),
            keys: vec![sized(len)],
            view_hash: u64::MAX,
            budget_ms: 375,
        })
        .is_ok()
    };
    let widest = (wire::MAX_FRAME - 80..=wire::MAX_FRAME)
        .rev()
        .find(|&len| fits(len))
        .expect("a key this long fits");
    assert!(lone_key_frames(&cache, &sized(widest), u64::MAX, 375));
    assert!(!lone_key_frames(&cache, &sized(widest + 1), u64::MAX, 375));
}

#[test]
fn group_by_owner_keeps_first_appearance_and_key_order() {
    let (b, c) = (NodeId::from(2), NodeId::from(3));
    assert_eq!(group_by_owner([]), vec![]);
    assert_eq!(
        group_by_owner([(0, c), (1, b), (2, c), (3, b), (4, c)]),
        vec![(c, vec![0, 2, 4]), (b, vec![1, 3])]
    );
}

#[tokio::test]
async fn transition_is_final_next_exhausted_or_a_stale_retry_within_its_window() {
    let (b, c) = (NodeId::from(2), NodeId::from(3));
    let window = Duration::from_millis(100);
    let now = Instant::now();
    let mut route = Route {
        owners: vec![b, c],
        owner_idx: 0,
        stale_since: None,
    };
    let next = |route: &Route, answer: KeyAnswer| transition(&answer, route, now, window, false);
    let held = keys(1);
    assert_eq!(
        next(&route, KeyAnswer::Found(record(&held[0], 1))),
        Transition::Final
    );
    assert_eq!(next(&route, KeyAnswer::Missed), Transition::Final);
    assert_eq!(next(&route, KeyAnswer::Deferred), Transition::Again);
    assert_eq!(next(&route, KeyAnswer::Declined), Transition::Next(1));
    assert_eq!(next(&route, KeyAnswer::Unanswered), Transition::Next(1));
    assert_eq!(
        next(&route, KeyAnswer::Stale),
        Transition::Retry { since: now },
        "the window opens at the first stale answer"
    );
    assert_eq!(
        transition(&KeyAnswer::Stale, &route, now, window, true),
        Transition::Restart
    );

    route.stale_since = Some(now);
    let inside = now + window - Duration::from_millis(1);
    assert_eq!(
        transition(&KeyAnswer::Stale, &route, inside, window, false),
        Transition::Retry { since: now }
    );
    assert_eq!(
        transition(&KeyAnswer::Stale, &route, now + window, window, false),
        Transition::Next(1)
    );

    route.owner_idx = 1;
    assert_eq!(next(&route, KeyAnswer::Declined), Transition::Exhausted);
    assert_eq!(
        transition(&KeyAnswer::Stale, &route, now + window, window, false),
        Transition::Exhausted
    );
    assert_eq!(
        transition(&KeyAnswer::Stale, &route, now + window, window, true),
        Transition::Restart,
        "a moved view outranks a lapsed window"
    );
}

#[test]
fn restarts_is_true_for_a_stale_answer_or_changed_owners() {
    let (b, c) = (NodeId::from(2), NodeId::from(3));
    assert!(!restarts(false, &[b, c], &[b, c]));
    assert!(restarts(true, &[b, c], &[b, c]));
    assert!(restarts(false, &[b, c], &[c, b]));
    assert!(restarts(false, &[b, c], &[b]));
}

#[test]
fn retries_after_a_transport_failure_but_not_a_timeout() {
    assert!(retries_after(&io(std::io::ErrorKind::ConnectionReset)));
    assert!(retries_after(&io(std::io::ErrorKind::UnexpectedEof)));
    assert!(!retries_after(&io(std::io::ErrorKind::TimedOut)));
    assert!(!retries_after(&CodecError::MalformedFrame("bad")));
}

#[test]
fn single_answer_maps_every_fetch_outcome() {
    let held = record(&keys(1)[0], 1);
    assert_eq!(
        single_answer(FetchOutcome::Found(Some(held.clone()))),
        KeyAnswer::Found(held)
    );
    assert_eq!(single_answer(FetchOutcome::Found(None)), KeyAnswer::Missed);
    assert_eq!(
        single_answer(FetchOutcome::Stale {
            responder_view_hash: 1
        }),
        KeyAnswer::Stale
    );
    assert_eq!(single_answer(FetchOutcome::Declined), KeyAnswer::Declined);
}

/// One scripted batch request: `None` for a timeout.
type Sent = Option<fn() -> Result<FetchManyOutcome, CodecError>>;

/// `ask_batch` against `replies`, the last repeating: the requests sent and
/// whether a batch came back.
async fn batched(replies: Vec<Sent>) -> (u32, bool) {
    let at = AtomicUsize::new(0);
    let reply = ask_batch(|| {
        let at = at.fetch_add(1, Ordering::Relaxed).min(replies.len() - 1);
        let reply = replies[at].map(|reply| reply());
        async move { reply }
    })
    .await;
    (reply.sent, matches!(reply.body, ReplyBody::Batch(_)))
}

#[tokio::test]
async fn ask_batch_retries_once_after_a_transport_error_other_than_a_timeout() {
    let ok = || Ok(FetchManyOutcome::Answered(FetchManyAnswer::default()));
    let reset = || Err(io(std::io::ErrorKind::ConnectionReset));
    let timed_out = || Err(io(std::io::ErrorKind::TimedOut));
    let declined = || Ok(FetchManyOutcome::Declined);
    assert_eq!(batched(vec![Some(ok)]).await, (1, true));
    assert_eq!(batched(vec![Some(reset), Some(ok)]).await, (2, true));
    assert_eq!(batched(vec![Some(reset)]).await, (2, false));
    assert_eq!(batched(vec![Some(timed_out)]).await, (1, false));
    assert_eq!(batched(vec![None]).await, (1, false));
    assert_eq!(batched(vec![Some(declined)]).await, (1, false));
}

/// What the scripted single-key fetch of `key` answers on its `attempt`-th
/// request.
type Script = fn(u32, usize) -> Option<Result<FetchOutcome, CodecError>>;

/// `ask_each` over keys `0..n` answering by `script`: the reply's answers,
/// the requests sent per key and the most in flight at once.
async fn one_by_one(n: u32, script: Script) -> (Vec<KeyAnswer>, Vec<(u32, usize)>, usize, u32) {
    let asked: std::sync::Mutex<HashMap<u32, usize>> = std::sync::Mutex::default();
    let (flying, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let reply = {
        let fetch_one = |key: bytes::Bytes| -> BoxFuture<'_, _> {
            let key: u32 = postcard::from_bytes(&key).expect("u32 decodes");
            let attempt = {
                let mut asked = asked.lock().expect("lock");
                let seen = asked.entry(key).or_insert(0);
                *seen += 1;
                *seen
            };
            let (flying, most) = (&flying, &most);
            Box::pin(async move {
                most.fetch_max(flying.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                flying.fetch_sub(1, Ordering::SeqCst);
                script(key, attempt)
            })
        };
        ask_each(keys(n), &fetch_one).await
    };
    let ReplyBody::Singles(answers) = reply.body else {
        panic!("singles answer per key");
    };
    let mut asked: Vec<_> = asked.into_inner().expect("lock").into_iter().collect();
    asked.sort_unstable();
    (
        answers.into_iter().map(|(answer, _)| answer).collect(),
        asked,
        most.load(Ordering::SeqCst),
        reply.sent,
    )
}

#[tokio::test]
async fn ask_each_keeps_at_most_four_in_flight_and_goes_on_past_declined_and_stale() {
    let (answers, asked, most, sent) = one_by_one(20, |key, _| {
        Some(Ok(match key % 3 {
            0 => FetchOutcome::Declined,
            1 => FetchOutcome::Stale {
                responder_view_hash: 9,
            },
            _ => FetchOutcome::Found(None),
        }))
    })
    .await;
    assert_eq!(answers.len(), 20);
    for (key, answer) in answers.iter().enumerate() {
        let expected = [KeyAnswer::Declined, KeyAnswer::Stale, KeyAnswer::Missed];
        assert_eq!(*answer, expected[key % 3], "key {key}");
    }
    assert_eq!(asked.len(), 20);
    assert_eq!(sent, 20);
    assert_eq!(most, SINGLE_IN_FLIGHT);
}

#[tokio::test]
async fn ask_each_retries_a_transport_error_once_for_its_key() {
    let (answers, asked, _, sent) = one_by_one(3, |key, attempt| {
        Some(if key == 1 && attempt == 1 {
            Err(io(std::io::ErrorKind::ConnectionReset))
        } else {
            Ok(FetchOutcome::Found(None))
        })
    })
    .await;
    assert_eq!(answers, vec![KeyAnswer::Missed; 3]);
    assert_eq!(asked, vec![(0, 1), (1, 2), (2, 1)]);
    assert_eq!(sent, 4);
}

#[tokio::test]
async fn ask_each_stops_the_queue_after_a_second_failure() {
    let (answers, asked, _, _) = one_by_one(20, |key, _| {
        Some(if key == 0 {
            Err(io(std::io::ErrorKind::ConnectionReset))
        } else {
            Ok(FetchOutcome::Found(None))
        })
    })
    .await;
    assert_eq!(answers[0], KeyAnswer::Unanswered);
    assert_eq!(answers[19], KeyAnswer::Unanswered, "never sent");
    assert_eq!(asked[0], (0, 2));
    assert!(
        asked.len() < 20,
        "the rest of the queue is not sent: {asked:?}"
    );
}

#[tokio::test]
async fn ask_each_stops_the_queue_at_a_timeout_without_a_retry() {
    let (answers, asked, _, _) = one_by_one(20, |key, _| {
        (key != 0).then_some(Ok(FetchOutcome::Found(None)))
    })
    .await;
    assert_eq!(answers[0], KeyAnswer::Unanswered);
    assert_eq!(answers[19], KeyAnswer::Unanswered);
    assert_eq!(asked[0], (0, 1));
}

#[test]
fn outcome_labels_are_the_fetch_total_values() {
    assert_eq!(
        [
            Outcome::Local,
            Outcome::Remote,
            Outcome::Miss,
            Outcome::Error
        ]
        .map(Outcome::label),
        ["local", "remote", "miss", "error"]
    );
    assert_eq!(LOCAL_CHUNK, 256);
}

#[test]
fn record_batch_outcomes_counts_every_key_and_times_only_the_timed() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let second = Some(Duration::from_secs(1));
    record_batch_outcomes(
        "batch",
        &[
            (Outcome::Local, None),
            (Outcome::Remote, second),
            (Outcome::Remote, second),
            (Outcome::Error, second),
        ],
    );
    let mut got: Vec<(String, String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let outcome = key
                .key()
                .labels()
                .find(|label| label.key() == "outcome")
                .map(|label| label.value().to_owned())
                .expect("labelled");
            let count = match value {
                DebugValue::Counter(n) => n,
                DebugValue::Histogram(samples) => samples.len() as u64,
                DebugValue::Gauge(_) => panic!("no gauge"),
            };
            (key.key().name().to_owned(), outcome, count)
        })
        .collect();
    got.sort();
    let series = |name: &str, outcome: &str, n| (name.to_owned(), outcome.to_owned(), n);
    assert_eq!(
        got,
        vec![
            series("sundog_fetch_duration_seconds", "error", 1),
            series("sundog_fetch_duration_seconds", "remote", 2),
            series("sundog_fetch_total", "error", 1),
            series("sundog_fetch_total", "local", 1),
            series("sundog_fetch_total", "remote", 2),
        ],
        "no series for an outcome no key had"
    );
}

#[test]
fn request_budget_is_half_the_fetch_timeout() {
    use std::time::Duration;
    assert_eq!(
        request_budget(Duration::from_millis(750)),
        Duration::from_millis(375)
    );
    assert_eq!(request_budget(Duration::ZERO), Duration::ZERO);
    assert_eq!(request_budget(Duration::MAX), Duration::MAX / 2);
}
