//! Tests for a spilled entry whose record a read cannot use: one that fails its checksum, lies past the end of its region file or no longer decodes is dropped, so the node stops counting and advertising it, and one behind any other I/O error is kept for the next read.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Mutex};

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use tracing_subscriber::layer::SubscriberExt as _;

use super::*;
use crate::store::shard_serve::{keys_without_record, read_for_snapshot};
use crate::store::spill::SpillReadAt;
use crate::verdict::CopyRead;

/// A `Mode::Replicated` shard over a fresh tier, holding `1 => "one"` and
/// `2 => "two"` with exactly one of them spilled, and the spilled one.
async fn replicated_with_one_spilled(label: &str) -> (Shard<u32, String>, u32, String, PathBuf) {
    let (shard, dir) = spill_shard_in(label, "unreadable", Mode::Replicated, 1);
    let (shard, key, value) = with_one_spilled(shard).await;
    (shard, key, value, dir)
}

/// [`replicated_with_one_spilled`] with the fingerprint index off.
async fn classic_replicated_with_one_spilled(
    label: &str,
) -> (Shard<u32, String>, u32, String, PathBuf) {
    let (shard, dir) = classic_spill_shard_in(label, "unreadable", Mode::Replicated, 1);
    let (shard, key, value) = with_one_spilled(shard).await;
    (shard, key, value, dir)
}

/// [`replicated_with_one_spilled`] with the fingerprint index on.
async fn cold_replicated_with_one_spilled(
    label: &str,
) -> (Shard<u32, String>, u32, String, PathBuf) {
    let (shard, dir) = cold_spill_shard_in(label, Mode::Replicated);
    let (shard, key, value) = with_one_spilled(shard).await;
    (shard, key, value, dir)
}

/// A shard over a fresh tier with the fingerprint index on, holding one entry
/// in RAM.
fn cold_spill_shard_in(label: &str, mode: Mode) -> (Shard<u32, String>, PathBuf) {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    spill_shard_over(&cfg, "unreadable", mode, 1, dir)
}

/// `shard`, a spilling shard that holds one entry in RAM, holding `1 =>
/// "one"` and `2 => "two"` with exactly one of them spilled, and the spilled
/// one.
async fn with_one_spilled(shard: Shard<u32, String>) -> (Shard<u32, String>, u32, String) {
    shard.insert(1, "one".to_string()).await.expect("insert 1");
    shard.insert(2, "two".to_string()).await.expect("insert 2");
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_pending_spill_weight() == 0
                && shard
                    .engine
                    .spill()
                    .is_some_and(|tier| tier.bytes_used() > 0)
        })
        .await,
        "one key spills"
    );
    if shard.get_sync(&1).is_none() {
        (shard, 1, "one".to_string())
    } else {
        (shard, 2, "two".to_string())
    }
}

/// A `Mode::Distributed` shard with two owners over a fresh tier, its view
/// over this node and one other, so every part is owned with a co-owner. It
/// holds `1 => "one"` and `2 => "two"` with exactly one of them spilled.
struct Distributed {
    shard: Shard<u32, String>,
    residency: Arc<ResidencySet>,
    key: u32,
    value: String,
    dir: PathBuf,
    /// The tracker's sender, held so the view channel stays open.
    views: tokio::sync::watch::Sender<Arc<OwnershipView>>,
}

impl Distributed {
    /// The part of the spilled key.
    fn part(&self) -> PartId {
        PartId::of_key(&key_bytes(&self.key))
    }

    /// The key that stays in RAM.
    fn resident(&self) -> u32 {
        3 - self.key
    }

    /// Asserts that the key's part is cold and awaits a pull.
    fn assert_damaged(&self) {
        assert!(self.shard.is_cold_part(self.part()), "the part is cold");
        assert!(self.residency.damaged_parts().contains(self.part()));
    }
}

/// `shard`, attached to a two-node view at two owners.
fn attach_two_owners(
    shard: Shard<u32, String>,
) -> (
    Shard<u32, String>,
    Arc<ResidencySet>,
    tokio::sync::watch::Sender<Arc<OwnershipView>>,
) {
    let me = NodeId::from(1u64);
    let owners = NonZeroU8::new(2).expect("nonzero");
    let (tracker, views) = OwnershipTracker::seed(
        me,
        &[],
        &HashMap::new(),
        &SmolStr::new("unreadable"),
        owners,
    );
    views
        .send(Arc::new(OwnershipView::compute(
            me,
            vec![me, NodeId::from(2u64)],
            owners,
        )))
        .expect("the tracker holds a receiver");
    let residency = Arc::new(ResidencySet::new());
    let shard = shard.with_ownership(tracker, Arc::clone(&residency));
    (shard, residency, views)
}

async fn distributed_with_one_spilled(label: &str) -> Distributed {
    let (shard, dir) = spill_shard_in(label, "unreadable", Mode::distributed(), 1);
    distributed_over(shard, dir).await
}

/// [`distributed_with_one_spilled`] with the fingerprint index off.
async fn classic_distributed_with_one_spilled(label: &str) -> Distributed {
    let (shard, dir) = classic_spill_shard_in(label, "unreadable", Mode::distributed(), 1);
    distributed_over(shard, dir).await
}

/// The rig of [`distributed_with_one_spilled`] over `shard`, whose tier is in
/// `dir`.
async fn distributed_over(shard: Shard<u32, String>, dir: PathBuf) -> Distributed {
    let (shard, residency, views) = attach_two_owners(shard);
    let (shard, key, value) = with_one_spilled(shard).await;
    let rig = Distributed {
        shard,
        residency,
        key,
        value,
        dir,
        views,
    };
    assert!(
        !rig.shard.is_cold_part(rig.part()),
        "warm before the damage"
    );
    rig
}

/// Every region file under `dir`.
fn region_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(path) = stack.pop() {
        for entry in std::fs::read_dir(&path).expect("read dir").flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|ext| ext == "reg") {
                files.push(p);
            }
        }
    }
    files
}

/// Flips one byte of `value`'s encoding in the only region file under `dir`
/// that holds it, leaving every length field intact, so the record still
/// frames and only its checksum fails.
pub(super) fn corrupt_on_disk(dir: &Path, value: &str) {
    let needle = value.as_bytes();
    let mut flipped = 0;
    for path in region_files(dir) {
        let mut bytes = std::fs::read(&path).expect("read region");
        if let Some(at) = bytes.windows(needle.len()).position(|w| w == needle) {
            bytes[at] ^= 0x01;
            std::fs::write(&path, &bytes).expect("write region");
            flipped += 1;
        }
    }
    assert_eq!(
        flipped, 1,
        "exactly one region file holds the spilled value"
    );
}

/// `sundog_spill_reads_total` by `outcome` since the last snapshot, from one
/// snapshot: taking one resets every counter.
pub(super) fn reads(snapshotter: &Snapshotter) -> HashMap<String, u64> {
    let mut by_outcome = HashMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if key.key().name() != "sundog_spill_reads_total" {
            continue;
        }
        let DebugValue::Counter(n) = value else {
            panic!("a counter, not {value:?}");
        };
        let outcome = key
            .key()
            .labels()
            .find(|label| label.key() == "outcome")
            .map(|label| label.value().to_string())
            .expect("every read has an outcome");
        *by_outcome.entry(outcome).or_insert(0) += n;
    }
    by_outcome.retain(|_, n| *n > 0);
    by_outcome
}

/// `outcome => count` pairs, for comparing with [`reads`].
pub(super) fn counts(pairs: &[(&str, u64)]) -> HashMap<String, u64> {
    pairs
        .iter()
        .map(|&(outcome, n)| (outcome.to_string(), n))
        .collect()
}

#[tokio::test]
async fn a_get_of_a_spilled_record_that_fails_its_checksum_drops_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = replicated_with_one_spilled("checksum-get").await;
    let resident = if key == 1 { 2 } else { 1 };
    corrupt_on_disk(&dir, &value);
    let digests_before = shard.engine.digests();
    let (count_before, _) = shard.engine.debug_totals();
    let _ = snapshotter.snapshot();

    assert_eq!(shard.get(&key).await, None, "a corrupt record is a miss");
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    assert!(
        !shard.contains_key(&key).await,
        "the node no longer counts the key it cannot serve"
    );
    assert!(
        !shard.is_cold_part(PartId::of_key(&key_bytes(&key))),
        "a Replicated shard has no owner to pull the part from"
    );
    assert_eq!(shard.engine.debug_totals().0, count_before - 1);
    assert_ne!(
        shard.engine.digests(),
        digests_before,
        "nor advertises it, so a peer's copy no longer compares equal"
    );
    assert_eq!(
        shard.engine.tombstone_count(),
        0,
        "and no tombstone deletes that copy"
    );
    assert_eq!(shard.get(&key).await, None);
    assert!(
        reads(&snapshotter).is_empty(),
        "a later get reads nothing off disk"
    );
    assert!(
        shard.get(&resident).await.is_some(),
        "the other key is untouched"
    );

    shard
        .insert(key, "again".to_string())
        .await
        .expect("insert");
    assert_eq!(
        shard.get(&key).await,
        Some("again".to_string()),
        "the key takes a write as any absent key does"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_batch_read_of_a_record_that_fails_its_checksum_leaves_it_out_and_drops_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = replicated_with_one_spilled("checksum-batch").await;
    corrupt_on_disk(&dir, &value);
    let (count_before, _) = shard.engine.debug_totals();
    let _ = snapshotter.snapshot();

    // The state-transfer donor path reads spilled records in one batch, as
    // anti-entropy replies and fetch answers do.
    let records: Vec<WireRecord> = ShardOps::snapshot_chunks(&shard)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect();
    let key_bytes = encode_key(&key).expect("key encodes");
    assert!(
        records.iter().all(|r| r.key.as_ref() != key_bytes.as_ref()),
        "the unreadable record is not sent"
    );
    assert_eq!(records.len(), 1, "the readable one is");
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    assert!(!shard.contains_key(&key).await, "the entry is dropped");
    assert_eq!(shard.engine.debug_totals().0, count_before - 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_spilled_record_past_the_end_of_a_region_cut_short_drops_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, _value, dir) = replicated_with_one_spilled("cut-short").await;
    for path in region_files(&dir) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open region")
            .set_len(0)
            .expect("truncate region");
    }
    let _ = snapshotter.snapshot();

    assert_eq!(shard.get(&key).await, None, "the record is not there");
    assert_eq!(
        reads(&snapshotter),
        counts(&[("corrupt", 1)]),
        "a later read would not find it either, so it is corrupt, not an I/O error"
    );
    assert!(!shard.contains_key(&key).await, "the entry is dropped");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The fields of each warning this thread logs, one string an event.
#[derive(Clone, Default)]
pub(super) struct Warnings(pub(super) Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        let mut fields = String::new();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                write!(fields, "{}={value:?};", field.name()).expect("a string takes a write");
            },
        );
        self.0.lock().expect("lock").push(fields);
    }
}

#[tokio::test]
async fn a_batch_of_failed_reads_logs_one_warning_with_its_count() {
    let warnings = Warnings::default();
    let _guard = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(warnings.clone()),
    );
    let (shard, dir) = spill_shard_in("one-warning", "unreadable", Mode::Replicated, 1);
    let keys: Vec<u32> = (1..=4).collect();
    for &key in &keys {
        shard.insert(key, format!("v{key}")).await.expect("insert");
    }
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_pending_spill_weight() == 0
                && keys
                    .iter()
                    .filter(|key| shard.get_sync(key).is_none())
                    .count()
                    == 3
        })
        .await,
        "three keys spill"
    );
    shard.engine.spill().expect("a tier").fail_reads(true);
    warnings.0.lock().expect("lock").clear();

    let wanted: Vec<Bytes> = keys.iter().map(key_bytes).collect();
    let records = shard.records_for(wanted).await;

    assert_eq!(records.len(), 1, "only the resident key answers");
    let seen = warnings.0.lock().expect("lock").clone();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].contains("read failed"), "{seen:?}");
    assert!(seen[0].contains("keys=3;"), "{seen:?}");
    assert!(seen[0].contains("error="), "{seen:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_spilled_record_behind_an_io_error_is_kept_for_the_next_read() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("io-error").await;
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);
    let digests_before = shard.engine.digests();
    let _ = snapshotter.snapshot();

    assert_eq!(shard.get(&key).await, None, "a failed read is a miss");
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1)]));
    assert!(
        shard.contains_key(&key).await,
        "an I/O error may pass, so the entry stays for the next read"
    );
    assert_eq!(shard.engine.digests(), digests_before);

    tier.fail_reads(false);
    assert_eq!(
        shard.get(&key).await,
        Some(value),
        "and the next read finds it"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tier config for a warm reopen in a fresh directory, and the directory.
fn warm_config(label: &str) -> (SpillConfig, PathBuf) {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true);
    (cfg, dir)
}

/// The shard `name` reopened warm as `Shard<u32, String>` over `cfg` after a
/// clean close as `Shard<u32, Vec<u8>>` holding `keys`, each with bytes that
/// are a fine `Vec<u8>` and not valid UTF-8, so not a `String`.
async fn reopened_across_a_value_type_change(
    cfg: &SpillConfig,
    name: &str,
    keys: &[u32],
) -> Shard<u32, String> {
    let node = NodeId::from(41u64);
    let before = Shard::<u32, Vec<u8>>::new(
        SmolStr::new(name),
        Mode::Replicated,
        node,
        1 << 20,
        None,
        None,
    );
    before
        .attach_spill(cfg)
        .expect("a brand-new directory opens cold");
    for &key in keys {
        before.insert(key, vec![0xFF, 0xFE]).await.expect("insert");
    }
    before.close_spill_checkpointed().await;
    let after = Shard::<u32, String>::new(
        SmolStr::new(name),
        Mode::Replicated,
        node,
        1 << 20,
        None,
        None,
    );
    after
        .attach_spill(cfg)
        .expect("the checkpoint reopens warm");
    for key in keys {
        assert!(
            after.contains_key(key).await,
            "the replayed entry is counted"
        );
    }
    after
}

#[tokio::test]
async fn a_get_after_a_warm_reopen_across_a_value_type_change_drops_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (cfg, dir) = warm_config("value-type-get");
    let after = reopened_across_a_value_type_change(&cfg, "type-change-get", &[5]).await;
    let _ = snapshotter.snapshot();

    assert_eq!(
        after.get(&5).await,
        None,
        "its value does not decode as a String"
    );
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    assert!(
        !after.contains_key(&5).await,
        "the entry is dropped, so a peer's copy of the new type can replace it"
    );
    assert_eq!(after.engine.debug_totals().0, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_batch_read_after_a_warm_reopen_across_a_value_type_change_drops_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (cfg, dir) = warm_config("value-type-batch");
    let after = reopened_across_a_value_type_change(&cfg, "type-change-batch", &[5]).await;
    let _ = snapshotter.snapshot();

    let records: Vec<WireRecord> = ShardOps::snapshot_chunks(&after)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect();
    assert!(
        records.is_empty(),
        "a peer is not sent bytes it cannot decode"
    );
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    assert!(!after.contains_key(&5).await, "the entry is dropped");
    let _ = std::fs::remove_dir_all(&dir);
}

/// One logged event: its level and its fields, `message` among them.
#[derive(Debug)]
struct Logged {
    level: tracing::Level,
    fields: HashMap<String, String>,
}

/// A tracing layer that keeps every event it sees.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<Logged>>>);

/// Collects every field of one event, formatted.
struct Fields(HashMap<String, String>);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Log {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut fields = Fields(HashMap::new());
        event.record(&mut fields);
        self.0.lock().expect("lock").push(Logged {
            level: *event.metadata().level(),
            fields: fields.0,
        });
    }
}

#[tokio::test]
async fn the_first_unreadable_drop_in_a_cache_warns_and_later_ones_log_at_debug() {
    let log = Log::default();
    let _subscriber = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(log.clone()),
    );
    let (cfg, dir) = warm_config("unreadable-log");
    let keys = [5u32, 6];
    let after = reopened_across_a_value_type_change(&cfg, "unreadable-log", &keys).await;
    log.0.lock().expect("lock").clear();

    for key in keys {
        assert_eq!(after.get(&key).await, None);
    }
    assert_eq!(after.get(&5).await, None, "a dropped key is not read again");
    let drops: Vec<Logged> = std::mem::take(&mut *log.0.lock().expect("lock"))
        .into_iter()
        .filter(|event| {
            event
                .fields
                .get("message")
                .is_some_and(|message| message.contains("spilled entry"))
        })
        .collect();
    let levels: Vec<tracing::Level> = drops.iter().map(|event| event.level).collect();
    assert_eq!(
        levels,
        [tracing::Level::WARN, tracing::Level::DEBUG],
        "one warning for the cache, then debug lines: {drops:?}"
    );
    let key_len = encode_key(&5u32).expect("key encodes").len().to_string();
    for event in &drops {
        assert_eq!(
            event.fields.get("key_len"),
            Some(&key_len),
            "each names the key's length"
        );
        assert!(
            !event.fields.contains_key("key"),
            "and never the key: {event:?}"
        );
        assert_eq!(
            event.fields.get("why"),
            Some(&format!(
                "{:?}",
                "does not decode as the cache's value type"
            )),
            "and the reason"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A resolver that reads both records' values, as a value-aware one does,
/// and keeps the greater version, so a conflict resolution reads a spilled
/// stored side off disk.
struct ReadsValues;

impl ConflictResolver for ReadsValues {
    fn winner(&self, _key: &[u8], a: RecordView<'_>, b: RecordView<'_>) -> Winner {
        if a.ver >= b.ver { Winner::A } else { Winner::B }
    }
}

/// `key`'s version on `shard`, where it is spilled.
fn spilled_ver<V>(shard: &Shard<u32, V>, key: u32) -> Hlc
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let kb = key_bytes(&key);
    let hash = engine::hash_key_bytes(&kb);
    match shard.engine.spilled_loc(kb.as_ref(), hash, shard.now_ms()) {
        engine::SpilledLookup::Spilled(ver, _) => ver,
        // Under the fingerprint index the version is in the record alone.
        engine::SpilledLookup::Cold(hits) => {
            let tier = shard.engine.spill().expect("a tier");
            match tier.read_record(hits[0].loc).expect("the record reads") {
                SpillReadAt::Found(record) => record.ver,
                other => panic!("no record at the row: {other:?}"),
            }
        }
        other => panic!("the key is spilled: {other:?}"),
    }
}

/// Asserts that `key` is still spilled at `ver`, with no disk read: by the
/// version in RAM, or under the fingerprint index by the row's fingerprint.
fn assert_still_spilled_at<V>(shard: &Shard<u32, V>, key: u32, ver: Hlc)
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let kb = key_bytes(&key);
    let hash = engine::hash_key_bytes(&kb);
    let rows = shard.engine.debug_cold_rows(hash);
    if rows.is_empty() {
        assert_eq!(spilled_ver(shard, key), ver, "the entry is as it was");
    } else {
        let fingerprint = crate::store::entry_fingerprint(&kb, ver);
        assert!(
            rows.iter().any(|row| row.fingerprint == fingerprint),
            "the entry is as it was"
        );
    }
}

/// A peer's record of `key` holding `value`, one millisecond older than
/// `ver`.
fn older_record(key: u32, value: &str, ver: Hlc) -> WireRecord {
    WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(postcard::to_stdvec(value).expect("encodes"))),
        ver: Hlc {
            wall_ms: ver.wall_ms - 1,
            ..ver
        },
        expires_at_ms: None,
    }
}

/// The reason, the `why` field, of each `warn` event in `log` that reports a
/// dropped spilled entry.
fn drop_warnings(log: &Log) -> Vec<String> {
    log.0
        .lock()
        .expect("lock")
        .iter()
        .filter(|event| {
            event.level == tracing::Level::WARN
                && event
                    .fields
                    .get("message")
                    .is_some_and(|message| message.contains("spilled entry"))
        })
        .map(|event| event.fields.get("why").cloned().unwrap_or_default())
        .collect()
}

#[tokio::test]
async fn a_peer_write_below_a_spilled_record_that_fails_its_checksum_drops_it_and_lands() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let log = Log::default();
    let _subscriber = crate::cluster::test_support::scoped_subscriber(
        tracing_subscriber::registry().with(log.clone()),
    );
    let (shard, dir) = spill_shard_in("checksum-conflict", "unreadable", Mode::Replicated, 1);
    let (shard, key, value) = with_one_spilled(shard.with_resolver(Arc::new(ReadsValues))).await;
    let ver = spilled_ver(&shard, key);
    corrupt_on_disk(&dir, &value);
    let _ = snapshotter.snapshot();

    ShardOps::apply_remote_batch(&shard, vec![older_record(key, "older", ver)]).await;
    assert_eq!(
        reads(&snapshotter),
        HashMap::new(),
        "a conflict resolution's read is not counted"
    );
    assert_eq!(
        drop_warnings(&log),
        [format!("{:?}", "is damaged or cut short on disk")],
        "the drop is logged once, with its reason"
    );
    assert_eq!(
        shard.get(&key).await,
        Some("older".to_string()),
        "the peer's write lands, where the record no read can use would win"
    );
    assert_eq!(shard.engine.debug_totals().0, 2, "each key counts once");
    assert_digest_matches_full_recompute(&shard).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_peer_write_below_a_spilled_record_of_another_value_type_drops_it_and_lands() {
    let (cfg, dir) = warm_config("value-type-conflict");
    let after = reopened_across_a_value_type_change(&cfg, "type-change-conflict", &[5])
        .await
        .with_resolver(Arc::new(ReadsValues));
    let ver = spilled_ver(&after, 5);

    ShardOps::apply_remote_batch(&after, vec![older_record(5, "older", ver)]).await;
    assert_eq!(
        after.get(&5).await,
        Some("older".to_string()),
        "the peer's write lands, where the record of the old type would win"
    );
    assert_eq!(after.engine.debug_totals().0, 1);
    assert_eq!(
        after.engine.debug_spill_entries_count(),
        0,
        "the spill gauge counts the dropped entry out"
    );
    assert_digest_matches_full_recompute(&after).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A key that every round of a read finds spilled, with its record rotated
/// out each time, cannot be read: a fetch is told so, and the entry stays.
#[tokio::test]
async fn get_for_fetch_finds_a_key_whose_record_rotates_out_on_every_round_unreadable() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("rotates-every-round").await;
    let key_bytes = encode_key(&key).expect("key encodes");
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    let one_look = u64::from(crate::store::shard_spill::SPILL_READ_ROUNDS);
    tier.rotate_reads(true);
    let _ = snapshotter.snapshot();

    let before = tier.read_calls();
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Unreadable);
    assert_eq!(tier.read_calls() - before, 2 * one_look, "two looks");
    assert_eq!(reads(&snapshotter), counts(&[("stale", 2 * one_look)]));
    assert!(shard.contains_key(&key).await, "the entry is kept");
    assert!(matches!(
        shard.local_record(key_bytes.as_ref()).1,
        LocalRecord::Live { spilled: true, .. }
    ));

    let before = tier.read_calls();
    assert_eq!(shard.get(&key).await, None);
    assert_eq!(tier.read_calls() - before, one_look, "one look");

    let before = tier.read_calls();
    let read = shard.read_many([key]).await;
    assert_eq!(read.unreadable, std::collections::HashSet::from([key]));
    assert!(read.found.is_empty());
    assert_eq!(tier.read_calls() - before, 2 * one_look, "two looks");

    tier.rotate_reads(false);
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Value(value));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A fetch's read names the spilled key whose read failed, which
/// `records_for` leaves out, and names nothing once the read works.
#[tokio::test]
async fn records_for_fetch_reports_a_spilled_key_it_cannot_read() {
    let (shard, key, _value, dir) = replicated_with_one_spilled("fetch-read").await;
    let resident = if key == 1 { 2 } else { 1 };
    let keys: Vec<Bytes> = [key, resident, 3]
        .iter()
        .map(|k| Bytes::from(postcard::to_stdvec(k).expect("encodes")))
        .collect();
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);

    let (records, unreadable) = ShardOps::records_for_fetch(&shard, keys.clone()).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, keys[1]);
    assert_eq!(unreadable, [keys[0].clone()]);
    assert_eq!(ShardOps::records_for(&shard, keys.clone()).await, records);

    tier.fail_reads(false);
    let (records, unreadable) = ShardOps::records_for_fetch(&shard, keys.clone()).await;
    assert_eq!(records.len(), 2);
    assert_eq!(unreadable, Vec::<Bytes>::new());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A read that fails once is tried again: the fetch's read takes a second
/// look at the key and returns its record.
#[tokio::test]
async fn records_for_fetch_takes_a_second_look_at_a_key_its_first_read_failed() {
    let (shard, key, value, dir) = replicated_with_one_spilled("fetch-second-look").await;
    let key_bytes = Bytes::from(postcard::to_stdvec(&key).expect("encodes"));
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));

    tier.fail_next_reads(1);
    let (records, unreadable) = ShardOps::records_for_fetch(&shard, vec![key_bytes.clone()]).await;
    assert_eq!(unreadable, Vec::<Bytes>::new());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, key_bytes);
    assert_eq!(
        records[0].value.as_deref(),
        Some(postcard::to_stdvec(&value).expect("encodes").as_slice())
    );

    // Two failures in a row are the two looks: the key is held, not read.
    tier.fail_next_reads(2);
    let (records, unreadable) = ShardOps::records_for_fetch(&shard, vec![key_bytes.clone()]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(unreadable, [key_bytes]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Cache hits and misses counted since the last call: a snapshot drains
/// them.
fn hits_and_misses(snapshotter: &Snapshotter) -> (u64, u64) {
    let (mut hits, mut misses) = (0, 0);
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        match (key.key().name(), value) {
            ("sundog_cache_hits_total", DebugValue::Counter(n)) => hits += n,
            ("sundog_cache_misses_total", DebugValue::Counter(n)) => misses += n,
            _ => {}
        }
    }
    (hits, misses)
}

#[tokio::test]
async fn get_for_fetch_reads_resident_absent_and_spilled_keys_as_get_does() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = replicated_with_one_spilled("fetch-states").await;
    let resident = if key == 1 { 2 } else { 1 };
    let resident_value = shard.get_sync(&resident).expect("resident");
    hits_and_misses(&snapshotter);

    assert_eq!(
        shard.get_for_fetch(&resident).await,
        CopyRead::Value(resident_value)
    );
    assert_eq!(hits_and_misses(&snapshotter), (1, 0));
    assert_eq!(shard.get_for_fetch(&9).await, CopyRead::Nothing);
    assert_eq!(hits_and_misses(&snapshotter), (0, 1));
    assert_eq!(
        shard.get_for_fetch(&key).await,
        CopyRead::Value(value.clone())
    );
    assert_eq!(hits_and_misses(&snapshotter), (1, 0));
    assert_eq!(
        shard.get_sync(&key),
        Some(value),
        "promoted, as a get promotes"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn get_for_fetch_takes_a_second_look_where_get_takes_one() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = replicated_with_one_spilled("fetch-twice").await;
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    let _ = snapshotter.snapshot();

    tier.fail_next_reads(1);
    assert_eq!(shard.get(&key).await, None);
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1)]));

    tier.fail_next_reads(1);
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Value(value));
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1), ("hit", 1)]));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn get_for_fetch_reports_a_key_it_keeps_failing_to_read_and_keeps_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("fetch-failing").await;
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);
    let _ = snapshotter.snapshot();

    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Unreadable);
    assert_eq!(hits_and_misses(&snapshotter), (0, 1), "one miss, two looks");
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Unreadable);
    let _ = snapshotter.snapshot();
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Unreadable);
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 2)]));
    assert_eq!(shard.get(&key).await, None, "a get reads it as a miss");
    assert!(shard.contains_key(&key).await, "the entry is kept");

    tier.fail_reads(false);
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Value(value));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn get_for_fetch_reports_a_damaged_record_to_the_read_that_finds_it() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = replicated_with_one_spilled("fetch-damaged").await;
    corrupt_on_disk(&dir, &value);
    let _ = snapshotter.snapshot();

    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Unreadable);
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    assert!(
        !shard.contains_key(&key).await,
        "the first look drops the entry"
    );
    assert_eq!(shard.get_for_fetch(&key).await, CopyRead::Nothing);
    assert_eq!(shard.get(&key).await, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn get_for_fetch_reads_nothing_for_deleted_expired_and_unwritten_keys_on_a_failing_disk() {
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000_000));
    let reader = Arc::clone(&clock);
    let (shard, dir) = spill_shard_in("fetch-gone", "unreadable", Mode::Replicated, 1);
    let shard = shard.with_clock(Arc::new(move || {
        reader.load(std::sync::atomic::Ordering::SeqCst)
    }));
    for key in [1, 2] {
        shard
            .insert_with_ttl(key, format!("v{key}"), Duration::from_secs(1))
            .await
            .expect("insert");
    }
    shard.insert(3, "v3".to_string()).await.expect("insert");
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_spill_entries_count() == 2
        })
        .await,
        "two keys spill"
    );
    shard.engine.spill().expect("a tier").fail_reads(true);
    clock.store(1_001_000, std::sync::atomic::Ordering::SeqCst);
    shard.remove(&3).await.expect("remove");

    for key in [1, 2, 3, 4] {
        assert_eq!(
            shard.get_for_fetch(&key).await,
            CopyRead::Nothing,
            "key {key}"
        );
    }
    assert!(shard.read_many([1, 2, 3, 4]).await.unreadable.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A shard holding three keys under a cap of one, with the two spilled ones.
async fn with_two_spilled(label: &str) -> (Shard<u32, String>, [u32; 2], u32, PathBuf) {
    let (shard, dir) = spill_shard_in(label, "unreadable", Mode::Replicated, 1);
    for key in [1, 2, 3] {
        shard
            .insert(key, format!("the value of {key}"))
            .await
            .expect("insert");
    }
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_pending_spill_weight() == 0
                && [1, 2, 3]
                    .iter()
                    .filter(|key| shard.get_sync(key).is_none())
                    .count()
                    == 2
        })
        .await,
        "two keys spill"
    );
    let spilled: Vec<u32> = [1, 2, 3]
        .into_iter()
        .filter(|key| shard.get_sync(key).is_none())
        .collect();
    let resident = 6 - spilled[0] - spilled[1];
    (shard, [spilled[0], spilled[1]], resident, dir)
}

#[tokio::test]
async fn read_many_reports_the_damaged_key_among_readable_and_absent_ones() {
    let (shard, [good, bad], resident, dir) = with_two_spilled("many-damaged").await;
    corrupt_on_disk(&dir, &format!("the value of {bad}"));

    let read = shard.read_many([resident, good, bad, 9]).await;
    assert_eq!(read.asked, 4);
    assert_eq!(read.unreadable, std::collections::HashSet::from([bad]));
    assert_eq!(
        read.found,
        HashMap::from([
            (resident, format!("the value of {resident}")),
            (good, format!("the value of {good}")),
        ])
    );
    let again = shard.read_many([resident, good, bad, 9]).await;
    assert!(again.unreadable.is_empty(), "the damaged entry is dropped");
    assert_eq!(again.found, read.found);
    assert_eq!(shard.get_many([resident, good, bad, 9]).await, read.found);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn read_many_takes_a_second_look_where_get_many_takes_one() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("many-twice").await;
    let resident = if key == 1 { 2 } else { 1 };
    let resident_value = shard.get_sync(&resident).expect("resident");
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    let only_resident = HashMap::from([(resident, resident_value.clone())]);
    let _ = snapshotter.snapshot();

    tier.fail_next_reads(1);
    assert_eq!(shard.get_many([key, resident]).await, only_resident);
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1)]));

    tier.fail_reads(true);
    let read = shard.read_many([key, resident]).await;
    assert_eq!(read.found, only_resident);
    assert_eq!(read.unreadable, std::collections::HashSet::from([key]));
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 2)]));
    assert_eq!(shard.get_many([key, resident]).await, only_resident);
    assert!(shard.contains_key(&key).await, "the entry is kept");

    tier.fail_reads(false);
    tier.fail_next_reads(1);
    let read = shard.read_many([key, resident]).await;
    assert!(read.unreadable.is_empty());
    assert_eq!(
        read.found,
        HashMap::from([(key, value), (resident, resident_value)])
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// An entry can leave a part while a re-arm reads it: a part marked cold
/// during a read that finds nothing is left to its owners.
#[tokio::test]
async fn a_rearm_in_a_part_that_turns_cold_while_it_reads_is_not_held_here() {
    let (tracker, views) = OwnershipTracker::seed(
        NodeId::from(1u64),
        &[],
        &HashMap::new(),
        &SmolStr::new("unreadable"),
        NonZeroU8::MIN,
    );
    let residency = Arc::new(ResidencySet::new());
    let (shard, dir) = spill_shard_in("rearm-turns-cold", "unreadable", Mode::distributed(), 1);
    let shard = shard.with_ownership(tracker, Arc::clone(&residency));
    views
        .send(Arc::new(OwnershipView::compute(
            NodeId::from(1u64),
            vec![NodeId::from(1u64)],
            NonZeroU8::MIN,
        )))
        .expect("the tracker holds a receiver");
    let (shard, key, _value) = with_one_spilled(shard).await;
    shard.debug_fail_spill_reads(true);

    let held = shard.debug_hold_spill_reads().await;
    let mut rearm = std::pin::pin!(shard.rearm_local(&key, Lifetime::Unbounded));
    assert!(
        futures::poll!(rearm.as_mut()).is_pending(),
        "the disk read waits for a permit"
    );
    shard.remove(&key).await.expect("remove");
    residency.mark_cold(&[PartId::of_key(&key_bytes(&key))]);
    drop(held);

    assert_eq!(rearm.await.expect("rearm"), LocalRearm::NotHeld);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_get_that_drops_a_damaged_record_leaves_the_part_cold() {
    let rig = distributed_with_one_spilled("damaged-get").await;
    let resident = rig.resident();
    let kept = rig.shard.get_sync(&resident).expect("resident");
    corrupt_on_disk(&rig.dir, &rig.value);

    assert_eq!(rig.shard.get(&rig.key).await, None);
    rig.assert_damaged();
    assert!(!rig.shard.contains_key(&rig.key).await);
    assert_eq!(rig.shard.get(&resident).await, Some(kept));
    let asked = vec![key_bytes(&rig.key)];
    let (records, unreadable) = ShardOps::records_for_fetch(&rig.shard, asked).await;
    assert!(records.is_empty() && unreadable.is_empty());
    assert!(
        rig.shard.is_cold_part(rig.part()),
        "so a peer's miss there is declined"
    );
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_rearm_that_drops_a_damaged_record_reports_it_unreadable_then_not_held() {
    let rig = distributed_with_one_spilled("damaged-rearm").await;
    corrupt_on_disk(&rig.dir, &rig.value);

    for (call, expected) in [
        ("the finding call", LocalRearm::Unreadable),
        ("a later call", LocalRearm::NotHeld),
    ] {
        assert_eq!(
            rig.shard
                .rearm_local(&rig.key, Lifetime::Unbounded)
                .await
                .expect("rearm"),
            expected,
            "{call}"
        );
        rig.assert_damaged();
    }
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_batch_read_that_drops_a_damaged_record_marks_the_part() {
    let rig = distributed_with_one_spilled("damaged-batch").await;
    corrupt_on_disk(&rig.dir, &rig.value);

    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    rig.assert_damaged();
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_conflict_read_that_drops_a_damaged_record_marks_the_part() {
    let (shard, dir) = spill_shard_in("damaged-conflict", "unreadable", Mode::distributed(), 1);
    let (shard, residency, _views) = attach_two_owners(shard.with_resolver(Arc::new(ReadsValues)));
    let (shard, key, value) = with_one_spilled(shard).await;
    let part = PartId::of_key(&key_bytes(&key));
    let ver = spilled_ver(&shard, key);
    corrupt_on_disk(&dir, &value);

    ShardOps::apply_remote_batch(&shard, vec![older_record(key, "older", ver)]).await;
    assert!(shard.is_cold_part(part));
    assert!(residency.damaged_parts().contains(part));
    assert_eq!(shard.get(&key).await, Some("older".to_string()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_landed_pull_lets_a_damaged_part_answer_again() {
    let rig = distributed_with_one_spilled("damaged-pulled").await;
    let ver = spilled_ver(&rig.shard, rig.key);
    corrupt_on_disk(&rig.dir, &rig.value);
    assert_eq!(rig.shard.get(&rig.key).await, None);
    rig.assert_damaged();

    let record = WireRecord {
        ver,
        ..older_record(rig.key, &rig.value, ver)
    };
    ShardOps::apply_remote_batch(&rig.shard, vec![record]).await;
    rig.residency.open_pull().mark_serving(&[rig.part()]);

    assert_eq!(rig.shard.get(&rig.key).await, Some(rig.value.clone()));
    assert!(!rig.shard.is_cold_part(rig.part()));
    assert!(rig.residency.damaged_parts().is_empty());
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_damage_watch_holds_a_part_a_batch_read_dropped_from_past_its_pull() {
    let rig = distributed_with_one_spilled("damaged-watched").await;
    let watch = ShardOps::watch_damage(&rig.shard).expect("a distributed shard watches");
    assert!(!watch.saw(rig.part()));
    corrupt_on_disk(&rig.dir, &rig.value);

    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert!(watch.saw(rig.part()));

    rig.residency.open_pull().mark_serving(&[rig.part()]);
    assert!(!rig.shard.is_cold_part(rig.part()));
    assert!(
        watch.saw(rig.part()),
        "the batch read the part without the key"
    );
    let _ = std::fs::remove_dir_all(&rig.dir);
}

/// The assertions a batch read that reached no record leaves true of `rig`:
/// the entry is held spilled and its part is neither cold, damaged nor on
/// `watch`.
fn assert_kept_and_unmarked(rig: &Distributed, watch: &crate::ownership::DamageWatch) {
    assert!(
        matches!(
            rig.shard.local_record(&key_bytes(&rig.key)).1,
            LocalRecord::Live { spilled: true, .. }
        ),
        "the entry is held, still spilled"
    );
    assert!(!rig.shard.is_cold_part(rig.part()));
    assert!(!watch.saw(rig.part()));
    assert!(!rig.residency.damaged_parts().contains(rig.part()));
}

#[tokio::test]
async fn a_batch_read_behind_an_io_error_leaves_the_key_out_keeps_the_entry_and_marks_no_part() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let rig = classic_distributed_with_one_spilled("batch-io-error").await;
    let watch = ShardOps::watch_damage(&rig.shard).expect("a distributed shard watches");
    let tier = Arc::clone(rig.shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);
    let _ = snapshotter.snapshot();

    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1)]), "one look");
    assert_kept_and_unmarked(&rig, &watch);

    tier.fail_reads(false);
    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, key_bytes(&rig.key));
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_batch_read_of_a_record_that_rotated_out_leaves_the_key_out_keeps_the_entry_and_marks_no_part()
 {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let rig = classic_distributed_with_one_spilled("batch-rotated").await;
    let watch = ShardOps::watch_damage(&rig.shard).expect("a distributed shard watches");
    let tier = Arc::clone(rig.shard.engine.spill().expect("a tier"));
    tier.rotate_reads(true);
    let _ = snapshotter.snapshot();

    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(reads(&snapshotter), counts(&[("stale", 1)]), "one look");
    assert_kept_and_unmarked(&rig, &watch);

    tier.rotate_reads(false);
    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, key_bytes(&rig.key));
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_batch_read_of_a_cold_key_behind_an_io_error_keeps_the_row_and_marks_no_part() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_spill_shard_in("batch-io-error-cold", Mode::distributed());
    let rig = distributed_over(shard, dir).await;
    let watch = ShardOps::watch_damage(&rig.shard).expect("a distributed shard watches");
    let tier = Arc::clone(rig.shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);
    let _ = snapshotter.snapshot();

    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 1)]), "one look");

    tier.fail_reads(false);
    assert_kept_and_unmarked(&rig, &watch);
    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, key_bytes(&rig.key));
    let _ = std::fs::remove_dir_all(&rig.dir);
}

/// A record that reports rotated while its row stays is looked up again, and
/// read a last time under the stripe lock, before the key is left out.
#[tokio::test]
async fn a_batch_read_of_a_cold_record_that_keeps_rotating_reads_every_round_and_keeps_the_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, dir) = cold_spill_shard_in("batch-rotated-cold", Mode::distributed());
    let rig = distributed_over(shard, dir).await;
    let watch = ShardOps::watch_damage(&rig.shard).expect("a distributed shard watches");
    let tier = Arc::clone(rig.shard.engine.spill().expect("a tier"));
    tier.rotate_reads(true);
    let _ = snapshotter.snapshot();

    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records, Vec::<WireRecord>::new());
    let looks = u64::from(crate::store::shard_spill::SPILL_READ_ROUNDS) + 1;
    assert_eq!(reads(&snapshotter), counts(&[("stale", looks)]));

    tier.rotate_reads(false);
    assert_kept_and_unmarked(&rig, &watch);
    let records = ShardOps::records_for(&rig.shard, vec![key_bytes(&rig.key)]).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, key_bytes(&rig.key));
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn a_rebuilt_engine_still_marks_a_damaged_drop() {
    let dir = temp_dir("damaged-rebuilt");
    let shard = Shard::<u32, String>::new(
        SmolStr::new("unreadable"),
        Mode::distributed(),
        NodeId::from(1u64),
        1,
        None,
        None,
    );
    let (shard, residency, _views) = attach_two_owners(shard);
    let shard = shard
        .with_capacity_hint(1)
        .with_spill(&SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
        .expect("tier opens");
    let (shard, key, value) = with_one_spilled(shard).await;
    let part = PartId::of_key(&key_bytes(&key));
    corrupt_on_disk(&dir, &value);

    assert_eq!(shard.get(&key).await, None);
    assert!(shard.is_cold_part(part));
    assert!(residency.damaged_parts().contains(part));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The three `Shard` re-arm methods on `key`, each as whether it found a
/// live entry it can read.
async fn every_rearm(shard: &Shard<u32, String>, key: u32) -> [bool; 3] {
    [
        shard
            .expire(&key, Duration::from_secs(60))
            .await
            .expect("expire"),
        shard.touch(&key).await.expect("touch"),
        shard.persist(&key).await.expect("persist"),
    ]
}

#[tokio::test]
async fn a_rearm_of_a_spilled_entry_behind_an_io_error_is_unreadable_and_writes_nothing() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("rearm-io-error").await;
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    let ver = spilled_ver(&shard, key);
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);
    let _ = snapshotter.snapshot();

    assert_eq!(
        shard
            .rearm_local(&key, Lifetime::Unbounded)
            .await
            .expect("rearm"),
        LocalRearm::Unreadable
    );
    assert_eq!(reads(&snapshotter), counts(&[("io_error", 2)]), "two looks");
    assert_eq!(hits_and_misses(&snapshotter), (0, 0));
    assert_eq!(every_rearm(&shard, key).await, [false; 3]);
    assert_still_spilled_at(&shard, key, ver);
    assert_eq!(queue.len(), 0, "nothing fans out");
    assert_eq!(shard.ttl_of(&key), Some(Ttl::Never));

    tier.fail_reads(false);
    assert_eq!(shard.get(&key).await, Some(value));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_takes_a_second_look_at_a_spilled_entry() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let lifetimes = [
        Lifetime::For(Duration::from_secs(60)),
        Lifetime::Default,
        Lifetime::Unbounded,
    ];
    for (method, lifetime) in lifetimes.into_iter().enumerate() {
        let (shard, key, value, dir) =
            replicated_with_one_spilled(&format!("rearm-twice-{method}")).await;
        let tier = Arc::clone(shard.engine.spill().expect("a tier"));
        tier.fail_next_reads(1);
        let _ = snapshotter.snapshot();

        let found = match lifetime {
            Lifetime::For(ttl) => shard.expire(&key, ttl).await,
            Lifetime::Default => shard.touch(&key).await,
            Lifetime::Unbounded => shard.persist(&key).await,
        };
        assert!(found.expect("rearm"), "{lifetime:?}");
        assert_eq!(
            reads(&snapshotter),
            counts(&[("io_error", 1), ("hit", 1)]),
            "{lifetime:?}"
        );
        match lifetime {
            Lifetime::For(_) => {
                assert!(matches!(shard.ttl_of(&key), Some(Ttl::Remaining(_))));
            }
            _ => assert_eq!(shard.ttl_of(&key), Some(Ttl::Never)),
        }
        assert_eq!(shard.get(&key).await, Some(value));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn a_rearm_that_drops_a_damaged_entry_reports_it_unreadable() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (shard, key, value, dir) = replicated_with_one_spilled("rearm-damaged").await;
    corrupt_on_disk(&dir, &value);
    let (count_before, _) = shard.engine.debug_totals();
    let _ = snapshotter.snapshot();

    assert_eq!(
        shard
            .rearm_local(&key, Lifetime::Unbounded)
            .await
            .expect("rearm"),
        LocalRearm::Unreadable
    );
    assert_eq!(reads(&snapshotter), counts(&[("corrupt", 1)]));
    assert_eq!(shard.engine.debug_totals().0, count_before - 1);
    assert_eq!(shard.engine.tombstone_count(), 0);
    assert_eq!(
        shard
            .rearm_local(&key, Lifetime::Unbounded)
            .await
            .expect("rearm"),
        LocalRearm::Absent,
        "a Replicated shard holds nothing for the key once it is dropped"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_of_a_key_removed_between_its_two_looks_is_absent_and_stays_removed() {
    let (shard, key, _value, dir) = replicated_with_one_spilled("rearm-removed").await;
    let queue = shard.fan_out_queue();
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));

    let held = shard.debug_hold_spill_reads().await;
    let mut rearm = std::pin::pin!(shard.rearm_local(&key, Lifetime::For(Duration::from_secs(60))));
    assert!(
        futures::poll!(rearm.as_mut()).is_pending(),
        "the disk read waits for a permit"
    );
    shard.remove(&key).await.expect("remove");
    let _ = queue.drain();
    tier.fail_next_reads(1);
    drop(held);

    assert_eq!(rearm.await.expect("rearm"), LocalRearm::Absent);
    assert_eq!(queue.len(), 0, "no put follows the removal");
    assert_eq!(shard.get(&key).await, None);
    assert_eq!(shard.engine.tombstone_count(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_of_a_key_that_lapses_between_its_two_looks_is_absent() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let (shard, dir) = spill_shard_in("rearm-lapses", "unreadable", Mode::Replicated, 1);
    let shard = shard.with_clock(Arc::new({
        let clock = Arc::clone(&clock);
        move || clock.load(Ordering::SeqCst)
    }));
    for key in [1, 2] {
        shard
            .insert_with_ttl(key, format!("value {key}"), Duration::from_secs(10))
            .await
            .expect("insert");
    }
    assert!(
        poll_until(POLL_TIMEOUT, || {
            shard.engine.debug_pending_spill_weight() == 0
                && shard
                    .engine
                    .spill()
                    .is_some_and(|tier| tier.bytes_used() > 0)
        })
        .await,
        "one key spills"
    );
    let key = if shard.get_sync(&1).is_none() { 1 } else { 2 };
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    let _ = snapshotter.snapshot();

    let held = shard.debug_hold_spill_reads().await;
    let mut rearm = std::pin::pin!(shard.rearm_local(&key, Lifetime::For(Duration::from_secs(60))));
    assert!(
        futures::poll!(rearm.as_mut()).is_pending(),
        "the disk read waits for a permit"
    );
    clock.store(1_020_000, Ordering::SeqCst);
    tier.fail_next_reads(1);
    drop(held);

    assert_eq!(rearm.await.expect("rearm"), LocalRearm::Absent);
    assert_eq!(
        reads(&snapshotter),
        counts(&[("io_error", 1)]),
        "the first look finds the entry unreadable"
    );
    assert_eq!(queue.len(), 0, "nothing fans out");
    assert_eq!(shard.get(&key).await, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_whose_record_rotates_out_every_round_is_unreadable() {
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("rearm-rotates").await;
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.rotate_reads(true);

    assert_eq!(
        shard
            .rearm_local(&key, Lifetime::Unbounded)
            .await
            .expect("rearm"),
        LocalRearm::Unreadable
    );
    assert!(shard.contains_key(&key).await, "the entry is kept");

    tier.rotate_reads(false);
    assert_eq!(shard.get(&key).await, Some(value));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_reads_ram_when_the_key_turns_resident_mid_read() {
    let (shard, key, _value, dir) = replicated_with_one_spilled("rearm-turns-resident").await;
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    shard.debug_pause_spill_flusher();

    let held = shard.debug_hold_spill_reads().await;
    let mut rearm = std::pin::pin!(shard.rearm_local(&key, Lifetime::For(Duration::from_secs(60))));
    assert!(
        futures::poll!(rearm.as_mut()).is_pending(),
        "the disk read waits for a permit"
    );
    shard.insert(key, "new".to_string()).await.expect("insert");
    tier.rotate_reads(true);
    drop(held);

    assert_eq!(rearm.await.expect("rearm"), LocalRearm::Rearmed);
    assert_eq!(shard.get_sync(&key), Some("new".to_string()));
    assert!(matches!(shard.ttl_of(&key), Some(Ttl::Remaining(_))));
    shard.debug_resume_spill_flusher();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A key that each round finds with no live value in RAM and then resident
/// is present in all of them, so it cannot be read rather than being
/// absent. A clock that alternates between the far side of the entry's
/// deadline and the near side of it makes every round see that.
#[tokio::test]
async fn a_rearm_that_finds_the_key_resident_on_every_round_is_unreadable() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let skewing = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicU64::new(0));
    let clock = {
        let (skewing, calls) = (Arc::clone(&skewing), Arc::clone(&calls));
        move || {
            let late =
                skewing.load(Ordering::SeqCst) && calls.fetch_add(1, Ordering::SeqCst) % 2 == 0;
            if late { 1_020_000 } else { 1_000_000 }
        }
    };
    let (shard, dir) = spill_shard_in(
        "rearm-always-resident",
        "unreadable",
        Mode::Replicated,
        u64::MAX,
    );
    let shard = shard.with_clock(Arc::new(clock));
    shard
        .insert_with_ttl(1, "one".to_string(), Duration::from_secs(10))
        .await
        .expect("insert");

    skewing.store(true, Ordering::SeqCst);
    assert_eq!(
        shard
            .rearm_local(&1, Lifetime::Unbounded)
            .await
            .expect("rearm"),
        LocalRearm::Unreadable
    );

    skewing.store(false, Ordering::SeqCst);
    assert_eq!(
        shard
            .rearm_local(&1, Lifetime::Unbounded)
            .await
            .expect("rearm"),
        LocalRearm::Rearmed
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_rearm_from_an_older_record_writes_nothing_over_an_unreadable_entry_or_a_tombstone() {
    let (shard, key, value, dir) = classic_replicated_with_one_spilled("rearm-older").await;
    let queue = shard.fan_out_queue();
    let _ = queue.drain();
    let ver = spilled_ver(&shard, key);
    let older = older_record(key, "old", ver);
    let lifetime = Lifetime::For(Duration::from_secs(60));
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);

    assert!(
        shard
            .forward_rearm(key, older.clone(), lifetime)
            .await
            .expect("rearm"),
        "the newer entry supersedes the re-arm"
    );
    assert_still_spilled_at(&shard, key, ver);
    assert_eq!(queue.len(), 0);
    tier.fail_reads(false);
    assert_eq!(shard.get(&key).await, Some(value));
    assert_eq!(shard.ttl_of(&key), Some(Ttl::Never));

    shard.remove(&key).await.expect("remove");
    let _ = queue.drain();
    assert!(
        shard
            .forward_rearm(key, older, lifetime)
            .await
            .expect("rearm")
    );
    assert_eq!(shard.get(&key).await, None);
    assert_eq!(shard.engine.tombstone_count(), 1);
    assert_eq!(queue.len(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// What a state transfer reads off `shard`: the records it sends and how many
/// entries it does not vouch for.
async fn snapshot_noting(shard: &Shard<u32, String>) -> (Vec<WireRecord>, usize) {
    let unread = Arc::new(AtomicUsize::new(0));
    let records = ShardOps::snapshot_chunks_noting(shard, Arc::clone(&unread))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect();
    (records, unread.load(Ordering::Relaxed))
}

#[tokio::test]
async fn a_snapshot_counts_a_spilled_key_it_cannot_read() {
    let (shard, key, _value, dir) = classic_replicated_with_one_spilled("snapshot-io-error").await;
    let resident = key_bytes(&(3 - key));
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);

    let (records, unread) = snapshot_noting(&shard).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, resident);
    assert_eq!(unread, 1);
    assert!(shard.contains_key(&key).await, "the entry is kept");

    tier.fail_reads(false);
    let (records, unread) = snapshot_noting(&shard).await;
    assert_eq!(records.len(), 2);
    assert_eq!(unread, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A record that cannot be read proves no key, so the row is asked about once
/// the disk reads.
#[tokio::test]
async fn a_snapshot_counts_a_cold_row_it_cannot_read_and_keeps_it() {
    let (shard, key, _value, dir) =
        cold_replicated_with_one_spilled("snapshot-cold-unreadable").await;
    let resident = key_bytes(&(3 - key));
    let tier = Arc::clone(shard.engine.spill().expect("a tier"));

    for rotated in [false, true] {
        tier.fail_reads(!rotated);
        tier.rotate_reads(rotated);
        let (records, unread) = snapshot_noting(&shard).await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, resident);
        assert_eq!(unread, 1, "rotated: {rotated}");
        assert!(!shard.contains_key(&key).await, "no read proves the key");

        tier.fail_reads(false);
        tier.rotate_reads(false);
        assert!(shard.contains_key(&key).await, "the row is kept");
        let (records, unread) = snapshot_noting(&shard).await;
        assert_eq!(records.len(), 2);
        assert_eq!(unread, 0);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_snapshot_takes_a_second_look_before_it_counts_a_key() {
    let (shard, _key, _value, dir) = replicated_with_one_spilled("snapshot-second-look").await;
    shard.engine.spill().expect("a tier").fail_next_reads(1);

    let (records, unread) = snapshot_noting(&shard).await;
    assert_eq!(records.len(), 2);
    assert_eq!(unread, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_snapshot_counts_a_held_key_whose_reads_report_rotated() {
    let (shard, key, _value, dir) = classic_replicated_with_one_spilled("snapshot-rotated").await;
    shard.engine.spill().expect("a tier").rotate_reads(true);

    let (records, unread) = snapshot_noting(&shard).await;
    assert_eq!(records.len(), 1);
    assert_eq!(unread, 1);
    assert!(shard.contains_key(&key).await, "the entry is kept");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_snapshot_counts_a_damaged_record_once_then_completes() {
    let (shard, key, value, dir) = replicated_with_one_spilled("snapshot-damaged").await;
    corrupt_on_disk(&dir, &value);

    let (records, unread) = snapshot_noting(&shard).await;
    assert_eq!(records.len(), 1);
    assert_eq!(unread, 1);
    assert!(!shard.contains_key(&key).await, "the entry is dropped");

    let (records, unread) = snapshot_noting(&shard).await;
    assert_eq!(records.len(), 1);
    assert_eq!(unread, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_snapshot_does_not_count_a_key_removed_while_its_read_waits() {
    let (shard, key, _value, dir) = replicated_with_one_spilled("snapshot-removed").await;
    let held = hold_spill_reads(&shard).await;
    shard.engine.spill().expect("a tier").fail_reads(true);

    let unread = Arc::new(AtomicUsize::new(0));
    let mut stream = ShardOps::snapshot_chunks_noting(&shard, Arc::clone(&unread));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        stream.poll_next_unpin(&mut context).is_pending(),
        "the snapshot has listed the key and waits for a read permit"
    );
    shard.invalidate_local(&key).await;
    drop(held);

    let records: Vec<WireRecord> = stream.collect::<Vec<_>>().await.concat();
    assert_eq!(records.len(), 1, "the resident key alone");
    assert_eq!(unread.load(Ordering::Relaxed), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The residency filter runs before the reads: a spilled entry of a part the
/// shard does not serve is neither read nor counted.
#[tokio::test]
async fn a_snapshot_neither_reads_nor_counts_a_key_it_does_not_serve() {
    let rig = distributed_with_one_spilled("snapshot-unserved").await;
    // A one-owner view in which a peer, not this node, owns the spilled
    // key's part.
    let me = NodeId::from(1u64);
    let elsewhere = (2..100u64)
        .map(|peer| OwnershipView::compute(me, vec![me, NodeId::from(peer)], NonZeroU8::MIN))
        .find(|view| !view.owns(rig.part()))
        .expect("some peer outranks this node for the part");
    rig.views
        .send(Arc::new(elsewhere))
        .expect("the tracker holds a receiver");
    let tier = Arc::clone(rig.shard.engine.spill().expect("a tier"));
    tier.fail_reads(true);
    let before = tier.read_calls();

    let (records, unread) = snapshot_noting(&rig.shard).await;
    let unserved = key_bytes(&rig.key);
    assert!(records.iter().all(|rec| rec.key != unserved));
    assert_eq!(unread, 0);
    assert_eq!(tier.read_calls(), before);
    let _ = std::fs::remove_dir_all(&rig.dir);
}

/// One look's answer for the key `1`, or one read's for its pointer.
#[derive(Debug, Clone, Copy)]
enum Answer {
    /// A live record.
    Record,
    /// A tombstone.
    Tombstone,
    /// Neither a record nor a pointer: a failed read, or a look at a key that
    /// is gone.
    Nothing,
    /// A read that finds the record damaged.
    Damaged,
    /// A look that finds the key spilled.
    Spilled,
}

/// [`read_for_snapshot`] over one spilled key, with each look and read
/// answering the next of `looks` and `reads`: the values of the records it
/// returns, its count, and how many looks and reads it took.
async fn scripted_snapshot(reads: &[Answer], looks: &[Answer]) -> (Vec<bool>, usize, usize, usize) {
    let record = |answer: Answer| match answer {
        Answer::Record | Answer::Tombstone => Some(WireRecord {
            key: key_bytes(&1u32),
            value: matches!(answer, Answer::Record).then(|| Bytes::from_static(b"v")),
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: NodeId::from(1u64),
            },
            expires_at_ms: None,
        }),
        Answer::Nothing | Answer::Damaged | Answer::Spilled => None,
    };
    let looked = AtomicUsize::new(0);
    let read = AtomicUsize::new(0);
    let (records, counted) = read_for_snapshot(
        vec![key_bytes(&1u32)],
        Bytes::clone,
        |keys| {
            assert_eq!(keys, [key_bytes(&1u32)]);
            let answer = looks[looked.fetch_add(1, Ordering::Relaxed)];
            let spilled = matches!(answer, Answer::Spilled).then(|| keys[0].clone());
            (
                record(answer).into_iter().collect(),
                spilled.into_iter().collect(),
            )
        },
        |pointers| {
            assert_eq!(pointers, [key_bytes(&1u32)]);
            let answer = reads[read.fetch_add(1, Ordering::Relaxed)];
            std::future::ready((
                record(answer).into_iter().collect(),
                usize::from(matches!(answer, Answer::Damaged)),
            ))
        },
    )
    .await;
    (
        records.iter().map(|rec| rec.value.is_some()).collect(),
        counted,
        looked.into_inner(),
        read.into_inner(),
    )
}

/// A scripted [`read_for_snapshot`] case: the reads' and the looks' answers,
/// then whether each record sent holds a value, and the count.
type SnapshotCase = (&'static [Answer], &'static [Answer], &'static [bool], usize);

#[tokio::test]
async fn read_for_snapshot_counts_only_what_is_still_held() {
    use Answer::{Damaged, Nothing, Record, Spilled, Tombstone};

    // Every scripted answer is taken, and no more.
    let cases: [SnapshotCase; 10] = [
        (&[Record], &[], &[true], 0),
        (&[Nothing], &[Record], &[true], 0),
        (&[Nothing], &[Tombstone], &[false], 0),
        (&[Nothing], &[Nothing], &[], 0),
        (&[Nothing, Record], &[Spilled], &[true], 0),
        (&[Nothing, Nothing], &[Spilled, Spilled], &[], 1),
        (&[Nothing, Nothing], &[Spilled, Nothing], &[], 0),
        (&[Nothing, Nothing], &[Spilled, Record], &[true], 0),
        (&[Damaged], &[Nothing], &[], 1),
        (&[Nothing, Damaged], &[Spilled, Nothing], &[], 1),
    ];
    for (reads, looks, sent, counted) in cases {
        assert_eq!(
            scripted_snapshot(reads, looks).await,
            (sent.to_vec(), counted, looks.len(), reads.len()),
            "reads {reads:?}, looks {looks:?}"
        );
    }
}

#[test]
fn keys_without_record_keeps_the_keys_no_record_names() {
    let record = |key: &'static str, value: Option<&'static str>| WireRecord {
        key: Bytes::from_static(key.as_bytes()),
        value: value.map(|v| Bytes::from_static(v.as_bytes())),
        ver: Hlc {
            wall_ms: 1,
            logical: 0,
            node: NodeId::from(1u64),
        },
        expires_at_ms: None,
    };
    let cases: [(&[&str], Vec<WireRecord>, &[&str]); 5] = [
        (&[], vec![record("a", Some("v"))], &[]),
        (&["a", "b"], vec![], &["a", "b"]),
        (&["a", "b", "c"], vec![record("b", Some("v"))], &["a", "c"]),
        (&["a"], vec![record("a", None)], &[]),
        (&["a"], vec![record("z", Some("v"))], &["a"]),
    ];
    for (keys, records, kept) in cases {
        let mut missing: Vec<Bytes> = keys.iter().map(|&k| Bytes::from(k)).collect();
        keys_without_record(&mut missing, &records);
        assert_eq!(missing, kept, "{keys:?} against {records:?}");
    }
}
