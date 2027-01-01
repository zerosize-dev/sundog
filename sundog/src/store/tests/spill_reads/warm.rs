//! A checkpointed close and warm reopen in the fingerprint layout.

use std::sync::atomic::AtomicU64;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::*;
use crate::store::spill::REOPEN_FAIL_READS;

/// How far ahead of the real clock a first life stamps.
const LEAD_MS: u64 = 60_000;

/// A tier config for a warm reopen in `dir`, in the layout `fingerprint_index`
/// selects.
fn warm(dir: &std::path::Path, fingerprint_index: bool) -> SpillConfig {
    SpillConfig::new(dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(fingerprint_index)
}

/// A `mode` shard named `label`, holding at most `capacity` entries in RAM and
/// counting its resident bytes, with no tier yet.
fn shard(label: &str, mode: Mode, capacity: u64) -> Shard<u32, String> {
    Shard::<u32, String>::new(
        SmolStr::new(label),
        mode,
        NodeId::from(1u64),
        capacity,
        None,
        None,
    )
    .with_max_resident_bytes(1 << 40)
}

fn text(key: u32) -> String {
    format!("value-{key}")
}

/// Waits until `count` entries of `shard` are spilled and no hand-off is in
/// flight.
async fn spilled(shard: &Shard<u32, String>, count: i64) {
    assert!(
        poll_until(POLL_TIMEOUT, || shard.engine.debug_pending_spill_weight()
            == 0
            && shard.engine.debug_spill_entries_count() == count)
        .await,
        "{count} entries spill"
    );
}

/// Everything rule-bound a reopen restores.
#[derive(Debug, PartialEq)]
struct State {
    live_count: u64,
    entry_count: u64,
    digests: Vec<(u16, u64)>,
    part_digests: Vec<u64>,
    spill_entries: i64,
    resident_bytes: Option<u64>,
    used_bytes: u64,
    regions: Vec<(u32, u32, u64)>,
    keyed: usize,
}

async fn state(shard: &Shard<u32, String>) -> State {
    let tier = shard.engine.spill().expect("a tier");
    State {
        live_count: shard.engine.debug_totals().0,
        entry_count: shard.entry_count().await,
        digests: shard.engine.digests(),
        part_digests: shard.engine.recompute_digests(),
        spill_entries: shard.engine.debug_spill_entries_count(),
        resident_bytes: shard.resident_bytes(),
        used_bytes: tier.bytes_used(),
        regions: tier.region_states(),
        keyed: shard.engine.debug_spilled_slab_entries(),
    }
}

/// `sundog_spill_reopen_total`'s increments since the last call, as
/// `(outcome, reason, count)`.
fn reopens(snapshotter: &Snapshotter) -> Vec<(String, String, u64)> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == "sundog_spill_reopen_total")
        .filter_map(|(key, _, _, value)| {
            let label = |name: &str| {
                key.key()
                    .labels()
                    .find(|label| label.key() == name)
                    .map(|label| label.value().to_string())
                    .unwrap_or_default()
            };
            match value {
                DebugValue::Counter(n) if n > 0 => Some((label("outcome"), label("reason"), n)),
                _ => None,
            }
        })
        .collect()
}

#[tokio::test]
async fn a_warm_reopen_restores_cold_rows_keyed_entries_digest_and_clock() {
    let dir = temp_dir("warm-restores");
    let cfg = warm(&dir, true);
    let clock = Arc::new(AtomicU64::new(crate::store::now_ms() + LEAD_MS));
    let ahead = Arc::clone(&clock);
    let first = shard("warm-restores", Mode::Replicated, 0)
        .with_clock(Arc::new(move || ahead.load(Ordering::Relaxed)));
    first.attach_spill(&cfg).expect("cold open");
    for key in 1..=20 {
        first.insert(key, text(key)).await.expect("insert");
    }
    for key in 21..=25 {
        first
            .insert_with_ttl(key, text(key), Duration::from_secs(3_600))
            .await
            .expect("insert");
    }
    spilled(&first, 25).await;
    let before = state(&first).await;
    assert_eq!(before.live_count, 25);
    assert_eq!(
        before.keyed, 5,
        "setup: the expiring entries keep their keys"
    );
    let replayed = ShardOps::records_for(&first, vec![key_bytes(&1u32)]).await[0].ver;
    first.close_spill_checkpointed().await;
    drop(first);

    let second = shard("warm-restores", Mode::Replicated, 0);
    let outcome = second.attach_spill(&cfg).expect("reopens");

    assert_eq!(
        outcome.warm_parts,
        (1u32..=25)
            .map(|key| PartId::of_key(&key_bytes(&key)))
            .collect::<HashSet<_>>()
    );
    assert_eq!(state(&second).await, before);
    for key in 1..=25 {
        assert_eq!(second.get(&key).await, Some(text(key)), "key {key}");
    }
    assert!(matches!(second.ttl_of(&21), Some(Ttl::Remaining(_))));
    assert_eq!(second.ttl_of(&1), Some(Ttl::Never));
    second.insert(1, "new".to_string()).await.expect("insert");
    let stamped = ShardOps::records_for(&second, vec![key_bytes(&1u32)]).await[0].ver;
    assert!(stamped > replayed, "{stamped:?} passes {replayed:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_checkpointed_close_writes_resident_entries_as_rows_and_keyed_entries() {
    let dir = temp_dir("warm-resident");
    let cfg = warm(&dir, true);
    let first = shard("warm-resident", Mode::Replicated, 1 << 20);
    first.attach_spill(&cfg).expect("cold open");
    first.insert(1, text(1)).await.expect("insert");
    first
        .insert_with_ttl(2, text(2), Duration::from_secs(3_600))
        .await
        .expect("insert");
    first.close_spill_checkpointed().await;
    assert_eq!(first.engine.debug_spilled_slab_entries(), 1, "key 2's");
    assert_eq!(first.engine.debug_cold_rows(cold::hash(1)).len(), 1);
    assert_eq!(
        first.resident_bytes(),
        Some(first.engine.recount_resident_bytes())
    );

    let second = shard("warm-resident", Mode::Replicated, 1 << 20);
    second.attach_spill(&cfg).expect("reopens");

    assert_eq!(second.engine.debug_cold_rows(cold::hash(1)).len(), 1);
    assert_eq!(second.engine.debug_spilled_slab_entries(), 1);
    assert_eq!(second.get(&1).await, Some(text(1)));
    assert_eq!(second.get(&2).await, Some(text(2)));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_deleted_cold_key_never_resurrects_across_a_checkpointed_reopen() {
    let dir = temp_dir("warm-deleted");
    let cfg = warm(&dir, true);
    let first = shard("warm-deleted", Mode::Local, 0);
    first.attach_spill(&cfg).expect("cold open");
    for key in 1..=5 {
        first.insert(key, text(key)).await.expect("insert");
    }
    spilled(&first, 5).await;
    assert_eq!(first.engine.debug_cold_rows(cold::hash(2)).len(), 1);
    first.remove(&2).await.expect("remove");
    first.close_spill_checkpointed().await;
    drop(first);

    let second = shard("warm-deleted", Mode::Local, 0);
    second.attach_spill(&cfg).expect("reopens");

    assert_eq!(second.get(&2).await, None);
    assert!(!second.contains_key(&2).await);
    let mut keys = second.keys();
    keys.sort_unstable();
    assert_eq!(keys, [1, 3, 4, 5]);
    assert_eq!(second.engine.debug_totals().0, 4);
    drop(second);

    // The snapshot is consumed at the open: one with no close since has none.
    let third = shard("warm-deleted", Mode::Local, 0);
    let outcome = third.attach_spill(&cfg).expect("opens cold");
    assert!(outcome.warm_parts.is_empty());
    assert_eq!(third.engine.debug_totals().0, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_layout_change_between_close_and_reopen_opens_cold() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let stale = vec![("cold_fallback".to_string(), "stale_snapshot".to_string(), 1)];
    for (from, to) in [(false, true), (true, false)] {
        let label = format!("warm-layout-{from}");
        let dir = temp_dir(&label);
        let first = shard(&label, Mode::Local, 0);
        first.attach_spill(&warm(&dir, from)).expect("cold open");
        first.insert(1, text(1)).await.expect("insert");
        spilled(&first, 1).await;
        first.close_spill_checkpointed().await;
        drop(first);
        let _ = reopens(&snapshotter);

        let second = shard(&label, Mode::Local, 0);
        let outcome = second.attach_spill(&warm(&dir, to)).expect("opens");

        assert_eq!(reopens(&snapshotter), stale, "from {from}");
        assert!(outcome.warm_parts.is_empty());
        assert_eq!(second.get(&1).await, None);
        assert_eq!(second.engine.debug_totals().0, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn a_pass_two_read_failure_leaves_its_part_cold() {
    // Two keys of one part, and one of a later bucket, which the reopen reads
    // after them.
    let part = |key: u32| PartId::of_key(&key_bytes(&key));
    let mut seen = HashMap::new();
    let (first_key, second_key) = (0..10_000_000u32)
        .find_map(|key| {
            seen.insert(part(key), key)
                .filter(|_| part(key).bucket() < 512)
                .map(|other| (other, key))
        })
        .expect("two keys of one part");
    let later = (0..10_000_000u32)
        .find(|&key| part(key).bucket() > part(first_key).bucket())
        .expect("a key of a later bucket");
    let dir = temp_dir("warm-pass-two");
    let cfg = warm(&dir, true);
    let first = shard("warm-pass-two", Mode::Local, 0);
    first.attach_spill(&cfg).expect("cold open");
    for key in [first_key, second_key, later] {
        first.insert(key, text(key)).await.expect("insert");
    }
    spilled(&first, 3).await;
    first.close_spill_checkpointed().await;
    drop(first);

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let second = shard("warm-pass-two", Mode::Local, 0);
    REOPEN_FAIL_READS.set(1);
    let outcome = second.attach_spill(&cfg).expect("reopens");

    assert_eq!(
        outcome.warm_parts,
        HashSet::from([part(later)]),
        "the part with an unread entry stays cold, though its other entry installed"
    );
    assert_eq!(
        outcome.replayed_parts,
        HashSet::from([part(first_key), part(later)]),
        "the part's installed entry is a replayed one all the same"
    );
    let dropped = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            let dropped = key.key().name() == "sundog_spill_reopen_entries_total"
                && key
                    .key()
                    .labels()
                    .any(|label| label.value() == "dropped_bad");
            match value {
                DebugValue::Counter(n) if dropped => Some(n),
                _ => None,
            }
        });
    assert_eq!(dropped, Some(1), "the unread entry is counted");
    assert_eq!(second.engine.debug_totals().0, 2);
    assert_eq!(second.engine.debug_spill_entries_count(), 2);
    let found = [
        second.get(&first_key).await.is_some(),
        second.get(&second_key).await.is_some(),
    ];
    assert_eq!(found.iter().filter(|&&found| found).count(), 1, "{found:?}");
    assert_eq!(second.get(&later).await, Some(text(later)));
    let _ = std::fs::remove_dir_all(&dir);
}
