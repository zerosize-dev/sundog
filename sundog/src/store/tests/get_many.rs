//! [`Shard::get_many`]: the same answers as per-key [`Shard::get`], counted per
//! distinct key, cooperative on a large batch.

use std::future::Future as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use proptest::prelude::*;
use serde::{Deserialize, Serialize};

use super::*;
use crate::verdict::CopyRead;

const T0: u64 = 1_000_000;

/// A `Mode::Local` shard on a clock the test sets, with a `tti` of 500ms.
fn clocked(clock: &Arc<AtomicU64>) -> Shard<u32, String> {
    let reader = Arc::clone(clock);
    Shard::new(
        SmolStr::new("get-many"),
        Mode::Local,
        NodeId::from(1),
        10_000,
        None,
        Some(Duration::from_millis(500)),
    )
    .with_clock(Arc::new(move || reader.load(Ordering::SeqCst)))
}

/// What per-key [`Shard::get`] answers for `keys`, as a map.
async fn one_by_one<K, V>(s: &Shard<K, V>, keys: &[K]) -> HashMap<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let mut found = HashMap::new();
    for key in keys {
        if let Some(value) = s.get(key).await {
            found.insert(key.clone(), value);
        }
    }
    found
}

/// Hits, misses and timed reads counted since the last call: a snapshot
/// drains them.
fn reads(snapshotter: &Snapshotter) -> (u64, u64, usize) {
    let (mut hits, mut misses, mut timed) = (0, 0, 0);
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        match (key.key().name(), value) {
            ("sundog_cache_hits_total", DebugValue::Counter(n)) => hits += n,
            ("sundog_cache_misses_total", DebugValue::Counter(n)) => misses += n,
            ("sundog_read_duration_seconds", DebugValue::Histogram(v)) => timed += v.len(),
            _ => {}
        }
    }
    (hits, misses, timed)
}

#[tokio::test]
async fn get_many_returns_what_get_returns_for_live_lapsed_deleted_and_absent_keys() {
    let clock = Arc::new(AtomicU64::new(T0));
    let s = clocked(&clock);
    s.insert(4, "idle".into()).await.expect("insert");
    clock.store(T0 + 400, Ordering::SeqCst);
    s.insert(1, "live".into()).await.expect("insert");
    s.insert_with_ttl(2, "ttl".into(), Duration::from_secs(60))
        .await
        .expect("insert");
    s.insert_with_ttl(3, "expired".into(), Duration::from_millis(100))
        .await
        .expect("insert");
    s.insert(5, "deleted".into()).await.expect("insert");
    s.remove(&5).await.expect("remove");
    clock.store(T0 + 600, Ordering::SeqCst);

    let asked = [1, 2, 3, 4, 5, 6, 1, 1, 5];
    let batch = s.get_many(asked).await;
    assert_eq!(
        batch,
        HashMap::from([(1, "live".to_string()), (2, "ttl".to_string())])
    );
    assert_eq!(batch, one_by_one(&s, &asked).await);
    assert!(s.get_many([]).await.is_empty());
}

#[tokio::test]
async fn get_many_counts_one_hit_or_miss_per_distinct_key_and_times_nothing() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let s = shard::<u32, String>(1);
    s.insert(1, "one".into()).await.expect("insert");
    s.insert(2, "two".into()).await.expect("insert");
    reads(&snapshotter);

    assert_eq!(s.get_many([1, 1, 1, 2, 9, 9]).await.len(), 2);
    let (hits, misses, _) = reads(&snapshotter);
    assert_eq!((hits, misses), (2, 1));

    // Past several strides of the single-read sampler.
    for _ in 0..2_000 {
        s.get_many([1, 9]).await;
    }
    assert_eq!(reads(&snapshotter), (2_000, 2_000, 0), "no read is timed");
    for _ in 0..2_000 {
        s.get(&1).await;
    }
    assert!(reads(&snapshotter).2 > 0, "single reads are sampled");
}

#[tokio::test]
async fn read_many_returns_get_manys_map_and_counts_nothing() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let s = shard::<u32, String>(1);
    s.insert(1, "one".into()).await.expect("insert");
    s.insert(2, "two".into()).await.expect("insert");
    reads(&snapshotter);

    let read = s.read_many([1, 1, 2, 9, 9]).await;
    assert_eq!(read.asked, 3, "distinct keys");
    assert!(read.unreadable.is_empty(), "nothing in RAM is unreadable");
    assert_eq!(reads(&snapshotter), (0, 0, 0));
    assert_eq!(read.found, s.get_many([1, 1, 2, 9, 9]).await);
}

#[tokio::test]
async fn get_for_fetch_reads_a_value_or_nothing_and_counts_one_of_them() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let s = shard::<u32, String>(1);
    s.insert(1, "one".into()).await.expect("insert");
    s.insert(2, "two".into()).await.expect("insert");
    s.remove(&2).await.expect("remove");
    reads(&snapshotter);

    assert_eq!(
        s.get_for_fetch(&1).await,
        CopyRead::Value("one".to_string())
    );
    let (hits, misses, _) = reads(&snapshotter);
    assert_eq!((hits, misses), (1, 0));
    for absent in [2, 9] {
        assert_eq!(s.get_for_fetch(&absent).await, CopyRead::Nothing);
        let (hits, misses, _) = reads(&snapshotter);
        assert_eq!((hits, misses), (0, 1), "key {absent}");
    }
}

#[test]
fn count_batch_reads_adds_the_given_hits_and_misses() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let s = shard::<u32, String>(1);
    reads(&snapshotter);

    s.count_batch_reads(5, 2);
    s.count_batch_reads(1, 0);
    assert_eq!(reads(&snapshotter), (6, 2, 0));
}

/// A key whose encoding fails for `0`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize)]
struct Refuses(u32);

impl Serialize for Refuses {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.0 == 0 {
            return Err(serde::ser::Error::custom("zero does not encode"));
        }
        serializer.serialize_u32(self.0)
    }
}

#[tokio::test]
async fn get_many_counts_a_key_that_fails_to_encode_as_a_miss() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let s = shard::<Refuses, String>(1);
    s.insert(Refuses(1), "one".into()).await.expect("insert");
    reads(&snapshotter);

    let batch = s.get_many([Refuses(0), Refuses(1)]).await;
    assert_eq!(batch, HashMap::from([(Refuses(1), "one".to_string())]));
    let (hits, misses, _) = reads(&snapshotter);
    assert_eq!((hits, misses), (1, 1));
}

#[tokio::test]
async fn get_many_asks_for_one_reload_of_each_due_key() {
    let clock = Arc::new(AtomicU64::new(T0));
    let reader = Arc::clone(&clock);
    let s = Shard::<u32, String>::new(
        SmolStr::new("get-many-refresh"),
        Mode::Local,
        NodeId::from(1),
        10_000,
        Some(Duration::from_secs(10)),
        None,
    )
    .with_clock(Arc::new(move || reader.load(Ordering::SeqCst)))
    .with_refresh_ahead(800);
    let mut requests = s.take_refresh_requests().expect("refresh-ahead is on");
    for key in 0..20 {
        s.insert(key, key.to_string()).await.expect("insert");
    }

    clock.store(T0 + 7_999, Ordering::SeqCst);
    assert_eq!(s.get_many(0..20).await.len(), 20);
    assert!(requests.try_recv().is_err(), "not due before 80% of 10s");

    clock.store(T0 + 8_000, Ordering::SeqCst);
    assert_eq!(s.get_many((0..20).chain(0..20)).await.len(), 20);
    assert_eq!(s.get_many(0..20).await.len(), 20);
    let mut asked: Vec<u32> = std::iter::from_fn(|| requests.try_recv().ok())
        .map(|request| request.key)
        .collect();
    asked.sort_unstable();
    assert_eq!(asked, (0..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn get_many_yields_between_stripes_of_a_batch_past_1024_keys() {
    let s = shard::<u32, u32>(1);
    for key in 0..3_000 {
        s.insert(key, key + 1).await.expect("insert");
    }
    let mut cx = Context::from_waker(std::task::Waker::noop());

    let mut small = std::pin::pin!(s.get_many(0..1_023));
    assert!(
        matches!(small.as_mut().poll(&mut cx), Poll::Ready(found) if found.len() == 1_023),
        "under 1024 keys the batch completes on its first poll"
    );

    let mut large = std::pin::pin!(s.get_many(0..3_000));
    let mut yields = 0;
    let found = loop {
        match large.as_mut().poll(&mut cx) {
            Poll::Ready(found) => break found,
            Poll::Pending => yields += 1,
        }
        assert!(yields < 10, "the batch makes progress between yields");
    };
    assert_eq!(yields, 2);
    assert_eq!(found, (0..3_000).map(|key| (key, key + 1)).collect());
}

#[tokio::test]
async fn get_many_leaves_out_an_entry_that_expires_while_the_batch_is_suspended() {
    let clock = Arc::new(AtomicU64::new(T0));
    let reader = Arc::clone(&clock);
    let s = Shard::<u32, u32>::new(
        SmolStr::new("get-many-expiry"),
        Mode::Local,
        NodeId::from(1),
        10_000,
        Some(Duration::from_millis(100)),
        None,
    )
    .with_clock(Arc::new(move || reader.load(Ordering::SeqCst)));
    for key in 0..3_000 {
        s.insert(key, key).await.expect("insert");
    }
    let mut cx = Context::from_waker(std::task::Waker::noop());

    let mut batch = std::pin::pin!(s.get_many(0..3_000));
    assert!(batch.as_mut().poll(&mut cx).is_pending(), "the first yield");
    // Every entry expires while the batch waits to be polled again.
    clock.store(T0 + 100, Ordering::SeqCst);
    let found = loop {
        if let Poll::Ready(found) = batch.as_mut().poll(&mut cx) {
            break found;
        }
    };
    assert!(
        (1_024..1_024 + 64).contains(&found.len()),
        "only the keys read before the first yield, {} of 3000",
        found.len()
    );
    assert!(found.iter().all(|(key, value)| key == value));
}

#[test]
fn get_many_past_1024_keys_completes_on_an_executor_that_is_not_tokio() {
    futures::executor::block_on(async {
        let s = shard::<u32, u32>(1);
        for key in 0..2_500 {
            s.insert(key, key + 1).await.expect("insert");
        }
        let found = s.get_many(0..5_000).await;
        assert_eq!(found, (0..2_500).map(|key| (key, key + 1)).collect());
    });
}

#[tokio::test]
async fn get_many_runs_on_a_spawned_task() {
    let s = Arc::new(shard::<u32, String>(1));
    s.insert(1, "one".into()).await.expect("insert");
    let task = tokio::spawn(async move { s.get_many([1, 2]).await });
    assert_eq!(
        task.await.expect("joins"),
        HashMap::from([(1, "one".to_string())])
    );
}

/// One step of the workload [`get_many_equals_per_key_get`] builds a shard
/// with.
#[derive(Debug, Clone)]
enum Step {
    Insert(u8, u16),
    InsertTtl(u8, u16, u16),
    Remove(u8),
    Advance(u16),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        (0..24u8, any::<u16>()).prop_map(|(k, v)| Step::Insert(k, v)),
        (0..24u8, any::<u16>(), 1..600u16).prop_map(|(k, v, ttl)| Step::InsertTtl(k, v, ttl)),
        (0..24u8).prop_map(Step::Remove),
        (0..300u16).prop_map(Step::Advance),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// After any inserts, removes and passing time, `get_many` of any keys
    /// equals the map built from `get` of each.
    #[test]
    fn get_many_equals_per_key_get(
        steps in proptest::collection::vec(step(), 0..80),
        asked in proptest::collection::vec(0..32u8, 0..48),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let clock = Arc::new(AtomicU64::new(T0));
            let reader = Arc::clone(&clock);
            let s = Shard::<u8, u16>::new(
                SmolStr::new("get-many-prop"),
                Mode::Local,
                NodeId::from(1),
                10_000,
                None,
                Some(Duration::from_millis(500)),
            )
            .with_clock(Arc::new(move || reader.load(Ordering::SeqCst)));
            for step in steps {
                match step {
                    Step::Insert(k, v) => s.insert(k, v).await.expect("insert"),
                    Step::InsertTtl(k, v, ttl) => s
                        .insert_with_ttl(k, v, Duration::from_millis(ttl.into()))
                        .await
                        .expect("insert"),
                    Step::Remove(k) => s.remove(&k).await.expect("remove"),
                    Step::Advance(ms) => {
                        clock.fetch_add(ms.into(), Ordering::SeqCst);
                    }
                }
            }
            let batch = s.get_many(asked.iter().copied()).await;
            prop_assert_eq!(batch, one_by_one(&s, &asked).await);
            Ok(())
        })?;
    }
}
