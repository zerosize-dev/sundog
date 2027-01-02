//! What a cold row that cannot be read does to the write, invalidation or fill
//! that meets it, what a panic in user code leaves behind, and the thread a
//! value read runs on.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::cold::{assert_counts, cold_shard_in, hash, row, settled, spill_all, value};
use super::unreadable::corrupt_on_disk;
use super::*;
use crate::store::engine::ColdHit;
use crate::wire::WireRecord;

/// The tier under `shard`.
fn tier<V>(shard: &Shard<u32, V>) -> Arc<SpillTier>
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    Arc::clone(shard.engine.spill().expect("a tier"))
}

/// A peer's put of `value` for `key` at `ver`.
fn peer_put<V: Serialize>(key: u32, value: &V, ver: Hlc) -> WireRecord {
    WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(
            postcard::to_stdvec(value).expect("test value encodes"),
        )),
        ver,
        expires_at_ms: None,
    }
}

/// A clock a test moves by hand, starting at the system clock.
#[derive(Clone)]
struct TestClock(Arc<AtomicU64>);

impl TestClock {
    fn new() -> Self {
        Self(Arc::new(AtomicU64::new(now_ms())))
    }

    fn advance(&self, by: Duration) {
        let by = u64::try_from(by.as_millis()).expect("fits");
        self.0.fetch_add(by, Ordering::Relaxed);
    }

    /// A version past everything stamped before the call.
    fn version(&self) -> Hlc {
        hlc(self.0.load(Ordering::Relaxed) + 1, 2)
    }

    fn source(&self) -> Arc<dyn Fn() -> u64 + Send + Sync> {
        let at = Arc::clone(&self.0);
        Arc::new(move || at.load(Ordering::Relaxed))
    }
}

const IDLE: Duration = Duration::from_secs(60);

/// What a shard over a fingerprint tier that keeps nothing resident is built
/// with.
struct Build {
    mode: Mode,
    clock: TestClock,
    tti: Option<Duration>,
    residency: Option<Arc<ResidencySet>>,
}

impl Build {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            clock: TestClock::new(),
            tti: None,
            residency: None,
        }
    }

    fn open<V>(
        &self,
        label: &str,
        shape: impl FnOnce(Shard<u32, V>) -> Shard<u32, V>,
    ) -> (Arc<Shard<u32, V>>, PathBuf)
    where
        V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let dir = temp_dir(label);
        let cfg = SpillConfig::new(&dir, 1 << 20)
            .region_bytes(4096)
            .fingerprint_index(true);
        let me = NodeId::from(1u64);
        let mut shard = Shard::<u32, V>::new(SmolStr::new(label), self.mode, me, 0, None, self.tti)
            .with_clock(self.clock.source());
        if let Mode::Distributed { owners } = self.mode {
            let other = NodeId::from(2u64);
            let (tracker, views) =
                OwnershipTracker::seed(me, &[], &HashMap::new(), &SmolStr::new(label), owners);
            views
                .send(Arc::new(OwnershipView::compute(
                    me,
                    vec![me, other],
                    owners,
                )))
                .expect("the tracker holds a receiver");
            let residency = self.residency.clone().expect("a residency set");
            shard = shard.with_ownership(tracker, residency);
        }
        let shard = shape(shard).with_spill(&cfg).expect("tier opens");
        (Arc::new(shard), dir)
    }
}

fn distributed() -> (Build, Arc<ResidencySet>) {
    let mut build = Build::new(Mode::Distributed {
        owners: NonZeroU8::new(2).expect("nonzero"),
    });
    let residency = Arc::new(ResidencySet::new());
    build.residency = Some(Arc::clone(&residency));
    (build, residency)
}

/// Writes `key` and waits for its cold row.
async fn spill_value<V>(shard: &Shard<u32, V>, key: u32, value: V) -> ColdHit
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    shard.insert(key, value).await.expect("insert");
    spilled_row(shard, key).await
}

/// Waits for `key`'s hand-off to leave a cold row.
async fn spilled_row<V>(shard: &Shard<u32, V>, key: u32) -> ColdHit
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_pending_spill_weight() == 0
                && !shard.engine.debug_cold_rows(hash(key)).is_empty()
        })
        .await,
        "key {key} has a cold row"
    );
    shard.engine.debug_cold_rows(hash(key))[0]
}

fn marked(residency: &ResidencySet, key: u32) -> bool {
    residency
        .damaged_parts()
        .contains(PartId::of_key(&key_bytes(&key)))
}

#[tokio::test]
async fn a_peer_invalidation_with_a_failing_read_marks_the_part_damaged() {
    let (build, residency) = distributed();
    let (shard, dir) = build.open::<String>("drop-inval-dist", |shard| shard);
    let _ = spill_value(&shard, 1, value(1)).await;
    tier(&shard).fail_next_reads(1);

    ShardOps::invalidate(&*shard, key_bytes(&1u32), build.clock.version()).await;

    assert_eq!(row(&shard, 1), None);
    assert!(marked(&residency, 1), "another owner restores it");
    assert_eq!(shard.engine.live_entry_count(), 0);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_load_held_across_a_peer_invalidation_whose_read_fails_stores_nothing() {
    let (shard, dir) = cold_shard_in("drop-inval-load", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    // The lookup cannot read the record, so the loader runs.
    tier(&shard).fail_next_reads(1);
    let load = tokio::spawn({
        let shard = Arc::clone(&shard);
        async move {
            shard
                .get_or_load(&1, async |_| {
                    let _ = entered_tx.send(());
                    let _ = release_rx.await;
                    Ok::<_, std::io::Error>("loaded".to_string())
                })
                .await
        }
    });
    entered_rx.await.expect("the loader runs");

    tier(&shard).fail_next_reads(1);
    ShardOps::invalidate(&*shard, key_bytes(&1u32), hlc(now_ms(), 2)).await;
    assert_eq!(row(&shard, 1), None);
    release_tx.send(()).expect("the loader waits");

    assert_eq!(load.await.expect("joins").expect("loads"), "loaded");
    settled(&shard).await;
    assert_eq!(row(&shard, 1), None);
    assert_eq!(shard.get(&1).await, None, "the loaded value is not stored");
    assert_counts(&shard, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_put_lands_over_an_idle_row_that_cannot_be_read() {
    let mut build = Build::new(Mode::Replicated);
    build.tti = Some(IDLE);
    let (shard, dir) = build.open::<String>("drop-lapsed-idle", |shard| shard);
    let _ = spill_value(&shard, 1, value(1)).await;
    build.clock.advance(IDLE * 2);
    tier(&shard).fail_next_reads(1);

    let record = peer_put(1, &"peer".to_string(), build.clock.version());
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![record]).await;

    assert_eq!((applied.accepted, applied.unreadable), (1, 0));
    assert_eq!(shard.get(&1).await.as_deref(), Some("peer"));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_put_lands_over_an_expired_row_that_cannot_be_read() {
    // A merging cache keeps no key for an expiring entry: it leaves no
    // expiry tombstone.
    let build = Build::new(Mode::Replicated);
    let (shard, dir) = build.open::<u32>("drop-lapsed-expired", |shard| {
        shard.with_resolver(Arc::new(PanickingSum::default()))
    });
    shard.insert_with_ttl(1, 5, IDLE).await.expect("insert");
    let _ = spilled_row(&shard, 1).await;
    build.clock.advance(IDLE * 2);
    tier(&shard).fail_next_reads(1);

    let record = peer_put(1, &7u32, build.clock.version());
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![record]).await;

    assert_eq!((applied.accepted, applied.unreadable), (1, 0));
    assert_eq!(shard.get(&1).await, Some(7), "nothing folds into the dead");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_loader_fill_is_stored_over_an_idle_row_that_cannot_be_read() {
    let mut build = Build::new(Mode::Replicated);
    build.tti = Some(IDLE);
    let (shard, dir) = build.open::<String>("drop-lapsed-fill", |shard| shard);
    let _ = spill_value(&shard, 1, value(1)).await;
    build.clock.advance(IDLE * 2);
    tier(&shard).fail_reads(true);

    let got = shard
        .get_or_load(&1, async |_| Ok::<_, std::io::Error>("loaded".to_string()))
        .await
        .expect("loads");
    tier(&shard).fail_reads(false);

    assert_eq!(got, "loaded");
    assert_eq!(shard.get(&1).await.as_deref(), Some("loaded"));
    assert_counts(&shard, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_write_or_invalidation_over_an_idle_row_of_no_use_marks_no_part_damaged() {
    for (label, damaged) in [
        ("write", false),
        ("invalidate", false),
        ("invalidate-local", false),
        ("peer-delete", false),
        ("write", true),
        ("invalidate", true),
        ("invalidate-local", true),
        ("peer-delete", true),
    ] {
        let (mut build, residency) = distributed();
        build.tti = Some(IDLE);
        let name = format!("drop-lapsed-{label}-{damaged}");
        let (shard, dir) = build.open::<String>(&name, |shard| shard);
        let _ = spill_value(&shard, 1, value(1)).await;
        build.clock.advance(IDLE * 2);
        if damaged {
            corrupt_on_disk(&dir, &value(1));
        } else {
            tier(&shard).fail_next_reads(1);
        }

        match label {
            "write" => shard.insert(1, "own".to_string()).await.expect("insert"),
            "invalidate" => {
                ShardOps::invalidate(&*shard, key_bytes(&1u32), build.clock.version()).await;
            }
            "peer-delete" => {
                let delete = WireRecord {
                    key: key_bytes(&1u32),
                    value: None,
                    ver: build.clock.version(),
                    expires_at_ms: None,
                };
                let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![delete]).await;
                assert_eq!((applied.accepted, applied.unreadable), (1, 0), "{name}");
            }
            _ => shard.invalidate_local(&1).await,
        }

        assert!(!marked(&residency, 1), "{name}: the entry was dead");
        // A write's own entry spills to a row; a removal leaves none.
        if label != "write" {
            assert_eq!(shard.engine.debug_cold_rows(hash(1)).len(), 0, "{name}");
        }
        let live = u64::from(label == "write");
        assert_eq!(shard.engine.live_entry_count(), live, "{name}");
        assert_eq!(shard.engine.recompute_live_entry_count(), live, "{name}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn an_ignored_tombstone_of_an_unread_key_counts_once() {
    let (shard, dir) = cold_shard_in("drop-ignored-unread", Mode::Replicated, 0);
    spill_all(&shard, [1]).await;
    let held = row(&shard, 1).expect("a row");
    tier(&shard).fail_reads(true);

    let lapsed = WireRecord {
        key: key_bytes(&1u32),
        value: None,
        ver: hlc(1, 2),
        expires_at_ms: None,
    };
    let batch = vec![
        lapsed,
        peer_put(1, &"newer".to_string(), hlc(ahead_ms(), 2)),
        peer_put(2, &value(2), hlc(ahead_ms(), 2)),
    ];
    let applied = ShardOps::apply_remote_batch_counted(&*shard, batch).await;
    tier(&shard).fail_reads(false);

    assert_eq!((applied.accepted, applied.unreadable), (1, 1));
    assert_eq!(row(&shard, 1), Some(held));
    assert_eq!(shard.get(&2).await, Some(value(2)));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A merging resolver over `u32` that sums, and panics while armed.
#[derive(Debug, Default)]
struct PanickingSum {
    armed: Arc<AtomicBool>,
}

impl ConflictResolver for PanickingSum {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.ver >= b.ver { Winner::A } else { Winner::B }
    }

    fn merges(&self) -> bool {
        true
    }

    fn merge(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Option<Merged> {
        assert!(!self.armed.load(Ordering::Relaxed), "the resolver panics");
        let x: u32 = postcard::from_bytes(a.value?).ok()?;
        let y: u32 = postcard::from_bytes(b.value?).ok()?;
        Some(Merged {
            value: Bytes::from(postcard::to_stdvec(&(x + y)).expect("u32 encodes")),
            expires_at_ms: None,
        })
    }
}

/// Runs `write` on a task and asserts it panics, leaving key 1's row, the
/// digests and the counts as they were.
async fn assert_panic_leaves<V, F>(shard: &Arc<Shard<u32, V>>, label: &str, write: F)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let held = shard.engine.debug_cold_rows(hash(1));
    let digests = shard.engine.digests();
    let live = shard.engine.live_entry_count();
    let gauge = shard.engine.debug_spill_entries_count();

    let outcome = tokio::spawn(write).await;

    assert!(outcome.is_err_and(|err| err.is_panic()), "{label} panics");
    assert_eq!(shard.engine.debug_cold_rows(hash(1)), held, "{label}");
    assert_eq!(shard.engine.debug_spilled_slab_entries(), 0, "{label}");
    assert_eq!(shard.engine.digests(), digests, "{label}");
    assert_eq!(shard.engine.live_entry_count(), live, "{label}");
    assert_eq!(shard.engine.debug_spill_entries_count(), gauge, "{label}");
}

#[tokio::test]
async fn a_panicking_merge_over_a_cold_key_leaves_it_as_it_was() {
    let build = Build::new(Mode::Replicated);
    let armed = Arc::new(AtomicBool::new(false));
    let resolver = Arc::new(PanickingSum {
        armed: Arc::clone(&armed),
    });
    let (shard, dir) = build.open::<u32>("drop-panic-merge", |shard| shard.with_resolver(resolver));
    let _ = spill_value(&shard, 1, 5).await;
    armed.store(true, Ordering::Relaxed);

    let s = Arc::clone(&shard);
    assert_panic_leaves(&shard, "insert", async move {
        let _ = s.insert(1, 2).await;
    })
    .await;
    let s = Arc::clone(&shard);
    assert_panic_leaves(&shard, "merge", async move {
        let _ = s.merge(1, 2).await;
    })
    .await;
    let record = peer_put(1, &2u32, build.clock.version());
    let s = Arc::clone(&shard);
    assert_panic_leaves(&shard, "a peer's put", async move {
        let _ = ShardOps::apply_remote_batch_counted(&*s, vec![record]).await;
    })
    .await;

    armed.store(false, Ordering::Relaxed);
    assert_eq!(shard.get(&1).await, Some(5));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_panicking_weigher_over_a_cold_key_leaves_it_as_it_was() {
    let build = Build::new(Mode::Replicated);
    let armed = Arc::new(AtomicBool::new(false));
    let weighs = Arc::clone(&armed);
    let (shard, dir) = build.open::<u32>("drop-panic-weigh", |shard| {
        shard.with_weigher(move |_: &u32, _: &u32| {
            assert!(!weighs.load(Ordering::Relaxed), "the weigher panics");
            1
        })
    });
    let _ = spill_value(&shard, 1, 5).await;
    armed.store(true, Ordering::Relaxed);

    let s = Arc::clone(&shard);
    assert_panic_leaves(&shard, "insert", async move {
        let _ = s.insert(1, 2).await;
    })
    .await;
    // The lookup cannot read the record, so the loader runs and its fill
    // meets the row.
    tier(&shard).fail_next_reads(1);
    let s = Arc::clone(&shard);
    assert_panic_leaves(&shard, "a fill", async move {
        let _ = s
            .get_or_load(&1, async |_| Ok::<_, std::io::Error>(9))
            .await;
    })
    .await;

    armed.store(false, Ordering::Relaxed);
    assert_eq!(shard.get(&1).await, Some(5));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn point_batch_load_and_fetch_reads_of_a_cold_key_run_off_the_runtime_thread() {
    let (shard, dir) = cold_shard_in("drop-read-threads", Mode::Replicated, 0);
    spill_all(&shard, 1..=4).await;
    let here = std::thread::current().id();
    let _ = shard.engine.debug_take_read_threads();
    let assert_elsewhere = |label: &str| {
        let reads = shard.engine.debug_take_read_threads();
        assert!(!reads.is_empty(), "{label} reads the record");
        assert!(
            !reads.contains(&here),
            "{label}: a record is read on the runtime thread"
        );
    };

    assert_eq!(shard.get(&1).await, Some(value(1)));
    assert_elsewhere("get");
    assert_eq!(shard.get_many([2]).await.get(&2), Some(&value(2)));
    assert_elsewhere("get_many");
    let got = shard
        .get_or_load(&3, async |_| Ok::<_, std::io::Error>(String::new()))
        .await
        .expect("loads");
    assert_eq!(got, value(3));
    assert_elsewhere("get_or_load");
    assert!(matches!(
        shard.get_for_fetch(&4).await,
        crate::verdict::CopyRead::Value(_)
    ));
    assert_elsewhere("the fetch read");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_delete_with_a_failing_read_marks_the_part_damaged_and_holds() {
    let (build, residency) = distributed();
    let (shard, dir) = build.open::<String>("drop-peer-delete-dist", |shard| shard);
    let _ = spill_value(&shard, 1, value(1)).await;
    tier(&shard).fail_reads(true);

    let put = peer_put(1, &"theirs".to_string(), build.clock.version());
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![put]).await;
    assert_eq!((applied.accepted, applied.unreadable), (0, 1));
    assert!(!marked(&residency, 1), "a refused put drops nothing");

    let delete = WireRecord {
        key: key_bytes(&1u32),
        value: None,
        ver: build.clock.version(),
        expires_at_ms: None,
    };
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![delete.clone()]).await;
    tier(&shard).fail_reads(false);

    assert_eq!((applied.accepted, applied.unreadable), (1, 0));
    assert_eq!(row(&shard, 1), None);
    assert!(
        marked(&residency, 1),
        "another owner restores a newer value"
    );
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(shard.engine.live_entry_count(), 0);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_eq!(shard.get(&1).await, None);
    assert_eq!(
        ShardOps::records_for(&*shard, vec![key_bytes(&1u32)]).await,
        [delete]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_delete_of_a_rotated_record_drops_the_row() {
    let (build, residency) = distributed();
    let (shard, dir) = build.open::<String>("drop-peer-delete-rotated", |shard| shard);
    let _ = spill_value(&shard, 1, value(1)).await;
    let delete = WireRecord {
        key: key_bytes(&1u32),
        value: None,
        ver: build.clock.version(),
        expires_at_ms: None,
    };

    tier(&shard).rotate_reads(true);
    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![delete.clone()]).await;
    tier(&shard).rotate_reads(false);

    assert_eq!((applied.accepted, applied.unreadable), (1, 0));
    assert_eq!(row(&shard, 1), None);
    assert!(marked(&residency, 1));
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(shard.engine.debug_spill_entries_count(), 0);
    assert_eq!(shard.get(&1).await, None);
    assert_eq!(
        ShardOps::records_for(&*shard, vec![key_bytes(&1u32)]).await,
        [delete]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_expiry_tombstone_of_an_unreadable_record_is_accepted_while_it_is_retained() {
    for (label, retained) in [
        ("drop-peer-expiry-retained", true),
        ("drop-peer-expiry-lapsed", false),
    ] {
        let (build, residency) = distributed();
        let (shard, dir) = build.open::<String>(label, |shard| shard);
        let _ = spill_value(&shard, 1, value(1)).await;
        let held = row(&shard, 1);
        let version = build.clock.version();
        // An expiry tombstone's retention runs from the expiry.
        let lapses_now = shard.now_ms() - shard.tombstone_ttl_ms;
        let tombstone = WireRecord {
            key: key_bytes(&1u32),
            value: None,
            ver: version,
            expires_at_ms: Some(lapses_now + u64::from(retained)),
        };
        tier(&shard).fail_reads(true);

        let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![tombstone.clone()]).await;
        tier(&shard).fail_reads(false);

        assert_eq!(
            (applied.accepted, applied.unreadable),
            (usize::from(retained), 0),
            "{label}"
        );
        assert_eq!(marked(&residency, 1), retained, "{label}");
        assert_eq!(
            shard.engine.tombstone_count(),
            u64::from(retained),
            "{label}"
        );
        if retained {
            assert_eq!(row(&shard, 1), None, "{label}");
            assert_eq!(shard.engine.live_entry_count(), 0, "{label}");
            assert_eq!(shard.get(&1).await, None, "{label}");
            assert_eq!(
                ShardOps::records_for(&*shard, vec![key_bytes(&1u32)]).await,
                [tombstone],
                "{label}"
            );
        } else {
            assert_eq!(row(&shard, 1), held, "{label}");
            assert_eq!(shard.get(&1).await, Some(value(1)), "{label}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn a_peer_put_with_a_deadline_over_an_unreadable_counter_is_counted_as_unreadable() {
    let (build, residency) = distributed();
    let (shard, dir) = build.open::<PnCounter>("drop-peer-merging-put", |shard| {
        shard.with_resolver(Arc::new(PnCounterResolver))
    });
    let own = PnCounter::local_delta(WriterId::new(NodeId::from(1u64), 0), 5);
    let _ = spill_value(&shard, 1, own).await;
    let held = shard.engine.debug_cold_rows(hash(1));
    assert_eq!(held.len(), 1);
    let theirs = PnCounter::local_delta(WriterId::new(NodeId::from(2u64), 0), 7);
    let mut put = peer_put(1, &theirs, build.clock.version());
    put.expires_at_ms = Some(shard.now_ms() + 60_000);
    tier(&shard).fail_reads(true);

    let applied = ShardOps::apply_remote_batch_counted(&*shard, vec![put]).await;
    tier(&shard).fail_reads(false);

    assert_eq!((applied.accepted, applied.unreadable), (0, 1));
    assert_eq!(shard.engine.debug_cold_rows(hash(1)), held);
    assert_eq!(held[0].expires_at_ms, None);
    assert_eq!(shard.get(&1).await.map(|counter| counter.value()), Some(5));
    assert!(!marked(&residency, 1), "a refused put drops nothing");
    assert_eq!(shard.engine.live_entry_count(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
