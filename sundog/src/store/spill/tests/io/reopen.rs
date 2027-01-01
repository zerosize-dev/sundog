//! Tests for snapshot serialization, `install_new` and warm `reopen`.

use super::*;
use crate::store::engine::{ColdHit, hash_key_bytes};
use crate::store::entry_fingerprint;
use crate::store::spill::open::ReopenOutcome;
use crate::store::spill::open::max_snapshot_version;

// --- Checkpoint snapshot serialization, no fsync ---

#[test]
fn snapshot_bytes_round_trip_through_parse_snapshot() {
    let loc_a = SpillLoc {
        region: 1,
        offset: 0,
        len: 40,
        generation: 0,
    };
    let loc_b = SpillLoc {
        region: 2,
        offset: 40,
        len: 41,
        generation: 3,
    };
    let entries = vec![
        (Bytes::from_static(b"a"), hlc(1, 0), Some(999), loc_a),
        (Bytes::from_static(b"bb"), hlc(2, 5), None, loc_b),
    ];

    let bytes = build_snapshot_bytes(&entries, 1 << 20, 7, 123_456);
    let (header, parsed) = parse_snapshot(&bytes).expect("a freshly built snapshot parses");
    let parsed = parsed.keyed().expect("a version 1 snapshot names its keys");

    assert_eq!(header.region_bytes, 1 << 20);
    assert_eq!(header.region_count, 7);
    assert_eq!(header.closed_at_ms, 123_456);
    assert_eq!(header.format_version, SNAPSHOT_FORMAT_VERSION);
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].key.as_ref(), b"a");
    assert_eq!(parsed[0].ver, hlc(1, 0));
    assert_eq!(parsed[0].expires_at_ms, Some(999));
    assert_eq!(parsed[0].loc, loc_a);
    assert_eq!(parsed[1].key.as_ref(), b"bb");
    assert_eq!(parsed[1].ver, hlc(2, 5));
    assert_eq!(parsed[1].expires_at_ms, None);
    assert_eq!(parsed[1].loc, loc_b);
}

#[test]
fn write_snapshot_atomic_then_snapshot_eligibility_round_trips() {
    let dir = temp_dir("snapshot-roundtrip");
    fs::create_dir_all(&dir).unwrap();

    let bytes = build_snapshot_bytes(&[], 4096, 3, 1_000);
    write_snapshot_atomic(&dir, &bytes);

    assert!(
        !snapshot_tmp_path(&dir).exists(),
        "the temporary file is renamed away, never left behind on success"
    );
    let (header, entries) = snapshot_eligibility(
        &dir,
        4096,
        3,
        1_500,
        600_000,
        60_000,
        SNAPSHOT_FORMAT_VERSION,
    )
    .expect("a freshly written snapshot within tombstone_ttl is eligible");
    assert_eq!(header.closed_at_ms, 1_000);
    assert!(entries.is_empty(), "{entries:?}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_truncated_snapshot_falls_back_to_open_cleanly() {
    // root plays SpillConfig::dir; open() computes the same
    // root.join(cache_name) this test writes into.
    let root = temp_dir("snapshot-truncated");
    let cache_name = "cache-a";
    let cache_dir = root.join(cache_name);
    fs::create_dir_all(&cache_dir).unwrap();
    let bytes = build_snapshot_bytes(&[], 4096, 3, 123_456);
    write_snapshot_atomic(&cache_dir, &bytes[..bytes.len() / 2]);

    assert!(
        parse_snapshot(&fs::read(snapshot_path(&cache_dir)).unwrap()).is_none(),
        "a truncated snapshot is never trusted"
    );

    // open() never reads the snapshot, so a corrupt one can't
    // block it.
    let cfg = SpillConfig::new(&root, 1 << 20).region_bytes(4096);
    assert!(SpillTier::open(&cfg, cache_name).is_ok());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_snapshot_with_a_flipped_checksum_bit_reads_as_none() {
    let dir = temp_dir("snapshot-corrupt");
    fs::create_dir_all(&dir).unwrap();
    let bytes = build_snapshot_bytes(&[], 1 << 20, 7, 123_456);
    write_snapshot_atomic(&dir, &bytes);

    let path = snapshot_path(&dir);
    let mut bytes = fs::read(&path).unwrap();
    // Flips a bit past the checksum field, so only it catches this.
    let flip_at = size_of::<u64>();
    bytes[flip_at] ^= 0x01;
    fs::write(&path, &bytes).unwrap();

    assert!(
        parse_snapshot(&bytes).is_none(),
        "a bit-flipped snapshot fails its checksum"
    );

    let _ = fs::remove_dir_all(&dir);
}

// --- SpillSink::install_new ---

#[test]
fn install_new_inserts_a_fresh_key_into_the_sinks_live_map() {
    let sink = RecordingSink::default();
    let kb = Bytes::from_static(b"fresh-key");
    let ver = hlc(1, 0);
    let loc = SpillLoc {
        region: 0,
        offset: 0,
        len: 16,
        generation: 0,
    };

    let inserted = sink.install_new(0, &kb, 0, ver, Some(999), loc, 1, 0);

    assert!(inserted);
    assert_eq!(sink.install_new_count(), 1);
    assert_eq!(sink.live.lock().unwrap().get(&kb), Some(&(ver, loc)));
}

#[test]
fn install_new_never_overwrites_an_already_present_key() {
    let sink = RecordingSink::default();
    let kb = Bytes::from_static(b"already-there");
    let first_ver = hlc(1, 0);
    let loc = SpillLoc {
        region: 0,
        offset: 0,
        len: 16,
        generation: 0,
    };
    assert!(sink.install_new(0, &kb, 0, first_ver, None, loc, 1, 0));

    let second_ver = hlc(2, 0);
    let second_loc = SpillLoc {
        region: 1,
        offset: 0,
        len: 16,
        generation: 0,
    };
    let inserted = sink.install_new(0, &kb, 0, second_ver, None, second_loc, 1, 0);

    assert!(
        !inserted,
        "install_new never overwrites a key that is already present"
    );
    assert_eq!(sink.install_new_count(), 1);
    assert_eq!(
        sink.live.lock().unwrap().get(&kb),
        Some(&(first_ver, loc)),
        "the original entry is untouched"
    );
}

// --- SpillTier::reopen ---

/// Builds a checkpoint snapshot on disk from `sink`'s recorded
/// live entries, mirroring what a real checkpoint writes.
fn write_snapshot_for_test(
    cache_dir: &Path,
    sink: &RecordingSink,
    region_bytes: u64,
    region_count: u32,
    closed_at_ms: u64,
    expires_at_ms: Option<u64>,
) {
    let entries: Vec<(Bytes, Hlc, Option<u64>, SpillLoc)> = sink
        .live
        .lock()
        .unwrap()
        .iter()
        .map(|(key, (ver, loc))| (key.clone(), *ver, expires_at_ms, *loc))
        .collect();
    let bytes = build_snapshot_bytes(&entries, region_bytes, region_count, closed_at_ms);
    write_snapshot_atomic(cache_dir, &bytes);
}

#[test]
fn reopen_warm_reload_recovers_a_record_written_before_a_clean_close() {
    let dir = temp_dir("reopen-warm-basic");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    let ver = hlc(1, 0);
    flush_batch(&tier.inner, &*sink, vec![job("hello", b"world", ver)]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, None);

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert!(
        outcome.warm,
        "a valid snapshot within tombstone_ttl reopens warm"
    );
    assert_eq!(outcome.reason, None);
    assert_eq!(outcome.records_installed, 1);
    assert_eq!(
        outcome.warm_parts,
        HashSet::from([crate::store::PartId::of_key(b"hello")]),
        "warm_parts names exactly the one part a record was actually replayed for"
    );
    assert_eq!(fresh_sink.install_new_count(), 1);
    let (recovered_ver, loc) = *fresh_sink
        .live
        .lock()
        .unwrap()
        .get(&Bytes::from_static(b"hello"))
        .expect("the record replayed");
    assert_eq!(recovered_ver, ver);
    let SpillReadAt::Found(bytes) = outcome.tier.read_record(loc).unwrap() else {
        panic!("the reopened tier still serves the record's original on-disk bytes");
    };
    assert_eq!(bytes.encoded.as_ref(), b"world");
    assert!(
        !snapshot_path(&cache_dir).exists(),
        "a successful warm reopen deletes the snapshot it just replayed"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_fingerprint_tier_checkpoints_and_refuses_a_keyed_snapshot() {
    let dir = temp_dir("reopen-fingerprint");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(true);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    assert!(tier.warm_reopen_value(), "a close takes a checkpoint");
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    assert_eq!(
        tier.reverse_index_len(0),
        1,
        "a sink that keeps every key has each install listed for reclaim"
    );
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, None);

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopens cold");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("stale_snapshot"));
    assert_eq!(fresh_sink.install_new_count(), 0);
    assert!(!snapshot_path(&cache_dir).exists());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_falls_back_cold_when_a_snapshot_entrys_record_fails_to_decode() {
    let dir = temp_dir("reopen-bad-record");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("a", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999));

    // Corrupts the pointed-at record; the flip must land inside
    // its bytes, not the zero-filled padding.
    let record_len = HEADER_LEN + 1 + 1;
    let region_path = cache_dir.join(region_file_name(0));
    let mut bytes = fs::read(&region_path).unwrap();
    bytes[record_len - 1] ^= 0x01;
    fs::write(&region_path, &bytes).unwrap();

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(
        !outcome.warm,
        "one bad entry falls the whole reopen back cold, conservatively"
    );
    assert_eq!(outcome.reason, Some("bad_region"));
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_falls_back_cold_when_a_snapshot_entry_points_past_its_region() {
    let dir = temp_dir("reopen-past-region");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let _tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let region_count = region_count_for(1 << 20, 4096);
    let bogus_loc = SpillLoc {
        region: 0,
        offset: 4090,
        len: 16,
        generation: 0,
    };
    let entries = vec![(Bytes::from_static(b"k"), hlc(1, 0), Some(999), bogus_loc)];
    let bytes = build_snapshot_bytes(&entries, 4096, region_count, 1_000);
    write_snapshot_atomic(&cache_dir, &bytes);

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("bad_region"));
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_falls_back_cold_when_the_snapshot_checksum_is_corrupt() {
    let dir = temp_dir("reopen-corrupt-checksum");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999));

    let path = snapshot_path(&cache_dir);
    let mut bytes = fs::read(&path).unwrap();
    let flip_at = size_of::<u64>();
    bytes[flip_at] ^= 0x01;
    fs::write(&path, &bytes).unwrap();

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(
        outcome.reason,
        Some("no_snapshot"),
        "a checksum failure collapses to the same \"nothing to trust\" outcome a \
         missing snapshot gets"
    );
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_with_no_snapshot_falls_back_to_open_with_reason_no_snapshot() {
    // A crash: region files exist but nothing ever closed cleanly,
    // so no snapshot was written.
    let dir = temp_dir("reopen-no-snapshot");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true);
    let _tier = SpillTier::open(&cfg, "cache-a").unwrap();

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("no_snapshot"));
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_refuses_past_tombstone_ttl_and_falls_back_to_open() {
    let dir = temp_dir("reopen-ttl-exceeded");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    // A deterministic closed_at_ms so the tombstone_ttl comparison
    // is exact, independent of test timing.
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999));

    let fresh_sink = RecordingSink::default();
    let tombstone_ttl_ms = 600_000;
    let now_ms = 1_000 + tombstone_ttl_ms + 1;
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        now_ms,
        ReopenGate::new(tombstone_ttl_ms),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("downtime_exceeded"));
    assert_eq!(outcome.records_installed, 0);
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_refuses_on_a_stale_snapshot_format_version_and_falls_back_to_open() {
    let dir = temp_dir("reopen-stale-snapshot");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true);
    let _tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");

    // Everything but format_version checks out.
    let region_count = region_count_for(1 << 20, 4096);
    write_stale_snapshot_for_test(&cache_dir, 4096, region_count, 1_000);

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_000,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("stale_snapshot"));
    assert_eq!(outcome.records_installed, 0);
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_refuses_on_a_region_bytes_or_region_count_mismatch_and_falls_back_to_open() {
    let dir = temp_dir("reopen-config-mismatch");
    let region_len = HEADER_LEN as u64 + 1 + 1;
    let cfg = SpillConfig::new(&dir, 2 * region_len)
        .region_bytes(region_len)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(2 * region_len, region_len).max(2);
    write_snapshot_for_test(
        &cache_dir,
        &sink,
        region_len,
        region_count,
        1_000,
        Some(999),
    );

    // A different region_bytes than the snapshot was written under.
    let resized_cfg = SpillConfig::new(&dir, 4 * region_len)
        .region_bytes(2 * region_len)
        .warm_reopen(true)
        .fingerprint_index(false);
    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &resized_cfg,
        "cache-a",
        &fresh_sink,
        1_000,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("config_mismatch"));
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_is_disabled_by_default_even_against_an_otherwise_eligible_snapshot() {
    let dir = temp_dir("reopen-disabled");
    // `warm_reopen` left at its default, `false`.
    let cfg = SpillConfig::new(&dir, 1 << 20).region_bytes(4096);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999));

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("disabled"));
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_falls_back_to_open_when_a_region_file_is_missing() {
    let dir = temp_dir("reopen-missing-region");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999));

    // The snapshot names this dir eligible, but a region file is gone.
    fs::remove_file(cache_dir.join(region_file_name(1))).unwrap();

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("bad_region"));
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_filters_out_a_bucket_this_node_no_longer_owns() {
    let dir = temp_dir("reopen-owned-filter");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, None);

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| false,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert!(outcome.warm, "the tier itself still reopens warm");
    assert_eq!(
        outcome.records_installed, 0,
        "every record is filtered out by an owned-bucket predicate that owns nothing"
    );
    assert!(
        outcome.warm_parts.is_empty(),
        "no bucket was actually replayed into, so warm_parts names none"
    );
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_warm_buckets_names_only_the_buckets_a_record_survived_the_owned_filter_for() {
    // Two keys in different buckets; only one passes the owned
    // predicate, so warm_parts must name only that one.
    let dir = temp_dir("reopen-owned-filter-partial");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(
        &tier.inner,
        &*sink,
        vec![job("k", b"1", hlc(1, 0)), job("a", b"2", hlc(1, 0))],
    );
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, None);

    let kept_bucket = crate::store::PartId::of_key(b"k");
    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |p| p == kept_bucket,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert!(outcome.warm);
    assert_eq!(
        outcome.warm_parts,
        HashSet::from([kept_bucket]),
        "only the owned part's key survives the filter and lands in warm_parts"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_drops_an_already_expired_record() {
    let dir = temp_dir("reopen-expired");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    // `now_ms` past this expiry when reopen runs, below.
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999));

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert!(outcome.warm);
    assert_eq!(
        outcome.records_installed, 0,
        "an already-expired record is dropped"
    );
    assert_eq!(fresh_sink.install_new_count(), 0);

    let _ = fs::remove_dir_all(&dir);
}

// --- The greatest replayed version ---

fn snapshot_entry_at(ver: Hlc) -> SnapshotEntry {
    SnapshotEntry {
        key: Bytes::from_static(b"k"),
        ver,
        expires_at_ms: None,
        loc: SpillLoc {
            region: 0,
            offset: 0,
            len: 16,
            generation: 0,
        },
    }
}

#[test]
fn max_snapshot_version_is_the_greatest_stamp_by_wall_logical_then_node() {
    assert_eq!(max_snapshot_version(&[]), None, "no entries");
    let only = hlc(5, 3);
    assert_eq!(
        max_snapshot_version(&[snapshot_entry_at(only)]),
        Some(only),
        "a single entry"
    );

    let by_wall = [hlc(9, 0), hlc(5, u32::MAX)];
    assert_eq!(
        max_snapshot_version(&by_wall.map(snapshot_entry_at)),
        Some(hlc(9, 0)),
        "wall time dominates the logical counter"
    );
    let by_logical = [hlc(5, 2), hlc(5, 7), hlc(5, 4)];
    assert_eq!(
        max_snapshot_version(&by_logical.map(snapshot_entry_at)),
        Some(hlc(5, 7)),
        "the logical counter breaks a wall tie"
    );
    let low_node = Hlc {
        node: NodeId::from(1u64),
        ..hlc(5, 7)
    };
    let high_node = Hlc {
        node: NodeId::from(9u64),
        ..hlc(5, 7)
    };
    assert_eq!(
        max_snapshot_version(&[low_node, high_node].map(snapshot_entry_at)),
        Some(high_node),
        "the node breaks a wall and logical tie"
    );
    assert_eq!(
        max_snapshot_version(&[high_node, low_node].map(snapshot_entry_at)),
        Some(high_node),
        "the order of the entries does not matter"
    );
}

/// Flushes the records `(key, ver)` and writes a snapshot of them with
/// `expires_at_ms`, returning the config to reopen against.
fn closed_tier_with(
    tag: &str,
    records: &[(&'static str, Hlc)],
    expires_at_ms: Option<u64>,
) -> (SpillConfig, PathBuf) {
    let dir = temp_dir(tag);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(
        &tier.inner,
        &*sink,
        records
            .iter()
            .map(|(key, ver)| job(key, b"1", *ver))
            .collect(),
    );
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, expires_at_ms);
    (cfg, dir)
}

#[test]
fn reopen_reports_the_greatest_replayed_version() {
    let (cfg, dir) = closed_tier_with(
        "reopen-max-ver",
        &[("a", hlc(1, 0)), ("b", hlc(9, 2))],
        None,
    );

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert!(outcome.warm);
    assert_eq!(outcome.max_ver, Some(hlc(9, 2)));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_reports_the_version_of_a_record_it_drops_as_expired() {
    let (cfg, dir) = closed_tier_with("reopen-max-ver-expired", &[("k", hlc(7, 1))], Some(999));

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert_eq!(outcome.records_installed, 0, "the record is dropped");
    assert_eq!(
        outcome.max_ver,
        Some(hlc(7, 1)),
        "its stamp is still this node's history"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn reopen_reports_the_version_of_a_record_it_drops_as_unowned() {
    let (cfg, dir) = closed_tier_with("reopen-max-ver-unowned", &[("k", hlc(7, 1))], None);

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| false,
    )
    .expect("reopen against a cleanly closed tier succeeds");

    assert_eq!(outcome.records_installed, 0, "the record is dropped");
    assert_eq!(outcome.max_ver, Some(hlc(7, 1)));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_cold_fallback_reports_no_replayed_version() {
    let dir = temp_dir("reopen-max-ver-cold");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true);
    let _tier = SpillTier::open(&cfg, "cache-a").unwrap();

    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");

    assert!(!outcome.warm);
    assert_eq!(outcome.max_ver, None, "no_snapshot");
    let _ = fs::remove_dir_all(&dir);

    let disabled_dir = temp_dir("reopen-max-ver-disabled");
    let disabled = SpillConfig::new(&disabled_dir, 1 << 20).region_bytes(4096);
    let _tier = SpillTier::open(&disabled, "cache-a").unwrap();
    let outcome = SpillTier::reopen(
        &disabled,
        "cache-a",
        &fresh_sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("the cold fallback still succeeds");
    assert_eq!(outcome.reason, Some("disabled"));
    assert_eq!(outcome.max_ver, None, "disabled");
    let _ = fs::remove_dir_all(&disabled_dir);
}

/// Writes a one-record tier closed at `closed_at_ms` and reopens it at
/// `now_ms` under `gate`.
fn reopen_snapshot_closed_at(
    label: &str,
    closed_at_ms: u64,
    now_ms: u64,
    gate: ReopenGate,
) -> ReopenOutcome {
    let dir = temp_dir(label);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(&tier.inner, &*sink, vec![job("k", b"1", hlc(1, 0))]);
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(
        &cache_dir,
        &sink,
        4096,
        region_count,
        closed_at_ms,
        Some(999_999_999),
    );
    let fresh_sink = RecordingSink::default();
    let outcome = SpillTier::reopen(&cfg, "cache-a", &fresh_sink, now_ms, gate, |_| true)
        .expect("the cold fallback still succeeds");
    let _ = fs::remove_dir_all(&dir);
    outcome
}

#[test]
fn a_snapshot_stamped_ahead_of_the_reopen_clock_opens_cold() {
    let gate = ReopenGate {
        tombstone_ttl_ms: 600_000,
        clock_slack_ms: 1_000,
        mode_allows_warm: true,
    };
    let outcome = reopen_snapshot_closed_at("reopen-future-snapshot", 10_000_000, 1_000, gate);
    assert!(
        !outcome.warm,
        "a snapshot stamped in the future was replayed warm"
    );
    assert_eq!(outcome.reason, Some("clock_behind_snapshot"));
    assert_eq!(outcome.records_installed, 0);
}

#[test]
fn a_snapshot_stamped_within_the_clock_slack_is_replayed_warm() {
    let gate = ReopenGate {
        tombstone_ttl_ms: 600_000,
        clock_slack_ms: 1_000,
        mode_allows_warm: true,
    };
    let at_slack = reopen_snapshot_closed_at("reopen-slack-edge", 100_000 + 1_000, 100_000, gate);
    assert!(at_slack.warm, "exactly the slack ahead is accepted");
    let ahead = reopen_snapshot_closed_at("reopen-slack-over", 100_000 + 1_001, 100_000, gate);
    assert_eq!(ahead.reason, Some("clock_behind_snapshot"));
}

#[test]
fn a_mode_that_never_replays_opens_cold_with_reason_mode() {
    let gate = ReopenGate {
        mode_allows_warm: false,
        ..ReopenGate::new(600_000)
    };
    let outcome = reopen_snapshot_closed_at("reopen-mode-gate", 1_000, 1_500, gate);
    assert!(!outcome.warm);
    assert_eq!(outcome.reason, Some("mode"));
    assert_eq!(outcome.records_installed, 0);
}

#[test]
fn reopen_drops_entries_whose_key_does_not_round_trip_and_counts_them() {
    struct PickySink(RecordingSink);
    impl SpillSink for PickySink {
        fn install(
            &self,
            stripe: usize,
            key: &Bytes,
            hash: u64,
            ver: Hlc,
            loc: SpillLoc,
            weight: u32,
        ) -> bool {
            self.0.install(stripe, key, hash, ver, loc, weight)
        }
        #[allow(clippy::too_many_arguments)]
        fn install_new(
            &self,
            stripe: usize,
            key: &Bytes,
            hash: u64,
            ver: Hlc,
            expires_at_ms: Option<u64>,
            loc: SpillLoc,
            weight: u32,
            now_ms: u64,
        ) -> bool {
            self.0
                .install_new(stripe, key, hash, ver, expires_at_ms, loc, weight, now_ms)
        }
        fn key_round_trips(&self, key_bytes: &[u8]) -> bool {
            key_bytes != b"bad"
        }
        fn reclaim(&self, region: u32, generation: u32, rows: &[ReclaimRef]) -> usize {
            self.0.reclaim(region, generation, rows)
        }
        fn abandon(&self, stripe: usize, key: &Bytes, hash: u64, ver: Hlc, weight: u32) {
            self.0.abandon(stripe, key, hash, ver, weight);
        }
    }
    let dir = temp_dir("reopen-key-mismatch");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(false);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let cache_dir = dir.join("cache-a");
    let sink = Arc::new(RecordingSink::default());
    flush_batch(
        &tier.inner,
        &*sink,
        vec![job("bad", b"1", hlc(1, 0)), job("good", b"2", hlc(2, 0))],
    );
    tier.close();
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_for_test(&cache_dir, &sink, 4096, region_count, 1_000, Some(999_999));

    let fresh = PickySink(RecordingSink::default());
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &fresh,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopens");
    assert!(outcome.warm);
    assert_eq!(outcome.dropped_key_mismatch, 1);
    assert_eq!(outcome.records_installed, 1);
    assert_eq!(fresh.0.install_new_count(), 1);
    let _ = fs::remove_dir_all(&dir);
}

// --- Keyless snapshots, the fingerprint layout's ---

/// The entry a keyless snapshot records for `key` at `ver`, stored at `loc`.
fn keyless_hit(key: &[u8], ver: Hlc, expires_at_ms: Option<u64>, loc: SpillLoc) -> ColdHit {
    ColdHit {
        hash: hash_key_bytes(key),
        fingerprint: entry_fingerprint(key, ver),
        expires_at_ms,
        loc,
    }
}

#[test]
fn keyless_snapshot_round_trips() {
    let hits = vec![
        keyless_hit(
            b"a",
            hlc(1, 0),
            Some(999),
            SpillLoc {
                region: 1,
                offset: 0,
                len: 40,
                generation: 0,
            },
        ),
        keyless_hit(
            b"bb",
            hlc(2, 5),
            None,
            SpillLoc {
                region: 2,
                offset: 40,
                len: 41,
                generation: 3,
            },
        ),
    ];

    let bytes = build_keyless_snapshot_bytes(&hits, 1 << 20, 7, 123_456);
    assert_eq!(bytes.len(), 44 + 2 * 40, "a header and two fixed entries");
    let (header, parsed) = parse_snapshot(&bytes).expect("a freshly built snapshot parses");

    assert_eq!(header.format_version, SNAPSHOT_FORMAT_KEYLESS);
    assert_eq!(header.region_bytes, 1 << 20);
    assert_eq!(header.region_count, 7);
    assert_eq!(header.closed_at_ms, 123_456);
    assert_eq!(parsed.len(), 2);
    assert!(!parsed.is_empty());
    let SnapshotEntries::Keyless(parsed) = parsed else {
        panic!("a version 2 snapshot parses as keyless");
    };
    assert_eq!(parsed, hits);

    let (_, empty) = parse_snapshot(&build_keyless_snapshot_bytes(&[], 4096, 2, 1))
        .expect("an empty snapshot parses");
    assert!(empty.is_empty());
    assert!(empty.keyed().is_none(), "and names no key");
}

#[test]
fn keyless_snapshot_rejects_truncation_and_bad_checksum() {
    let hit = keyless_hit(
        b"a",
        hlc(1, 0),
        None,
        SpillLoc {
            region: 0,
            offset: 0,
            len: 40,
            generation: 0,
        },
    );
    let bytes = build_keyless_snapshot_bytes(&[hit, hit], 4096, 3, 123_456);

    for len in 0..bytes.len() {
        assert!(
            parse_snapshot(&bytes[..len]).is_none(),
            "cut to {len} bytes"
        );
    }
    for flip_at in [0, 12, 44, bytes.len() - 1] {
        let mut flipped = bytes.clone();
        flipped[flip_at] ^= 0x01;
        assert!(parse_snapshot(&flipped).is_none(), "byte {flip_at} flipped");
    }
    // A count past the entries present is a truncation too, checksum and all.
    let mut overcounted = bytes.clone();
    overcounted[36..44].copy_from_slice(&3u64.to_le_bytes());
    let checksum = xxhash_rust::xxh3::xxh3_64(&overcounted[8..]);
    overcounted[..8].copy_from_slice(&checksum.to_le_bytes());
    assert!(parse_snapshot(&overcounted).is_none());
}

/// The version 1 format, byte for byte: a snapshot of two entries, written
/// out here field by field.
#[test]
fn a_classic_snapshot_matches_the_golden_version_1_bytes() {
    #[rustfmt::skip]
    let golden: &[u8] = &[
        // checksum
        0x43, 0xB1, 0xCD, 0x42, 0x1C, 0x25, 0x09, 0x5F,
        // magic "SPLS", format version 1
        b'S', b'P', b'L', b'S', 1, 0, 0, 0,
        // region_bytes 1 MiB, region_count 7
        0, 0, 0x10, 0, 0, 0, 0, 0, 7, 0, 0, 0,
        // closed_at_ms 123_456, entry_count 2
        0x40, 0xE2, 1, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0,
        // entry 1: wall_ms 1, logical 2, node 7, expires_at_ms 999
        1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0xE7, 3, 0, 0, 0, 0, 0, 0,
        // region 1, offset 0, len 40, generation 0, key_len 1, key "a"
        1, 0, 0, 0, 0, 0, 0, 0, 40, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, b'a',
        // entry 2: wall_ms 3, logical 4, node 7, no expiry
        3, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0,
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        // region 2, offset 40, len 41, generation 3, key_len 2, key "bb"
        2, 0, 0, 0, 40, 0, 0, 0, 41, 0, 0, 0, 3, 0, 0, 0, 2, 0, 0, 0, b'b', b'b',
    ];

    let first = SpillLoc {
        region: 1,
        offset: 0,
        len: 40,
        generation: 0,
    };
    let second = SpillLoc {
        region: 2,
        offset: 40,
        len: 41,
        generation: 3,
    };
    let entries = vec![
        (Bytes::from_static(b"a"), hlc(1, 2), Some(999), first),
        (Bytes::from_static(b"bb"), hlc(3, 4), None, second),
    ];
    assert_eq!(
        build_snapshot_bytes(&entries, 1 << 20, 7, 123_456),
        golden,
        "built"
    );

    let (header, parsed) = parse_snapshot(golden).expect("the golden bytes parse");
    assert_eq!(header.format_version, 1);
    assert_eq!(header.region_bytes, 1 << 20);
    assert_eq!(header.region_count, 7);
    assert_eq!(header.closed_at_ms, 123_456);
    let parsed = parsed.keyed().expect("a version 1 snapshot names its keys");
    let parsed: Vec<(Bytes, Hlc, Option<u64>, SpillLoc)> = parsed
        .into_iter()
        .map(|entry| (entry.key, entry.ver, entry.expires_at_ms, entry.loc))
        .collect();
    assert_eq!(parsed, entries, "parsed");
}

/// A reader of version 1 alone, which applies its entry rules whatever the
/// header's version and then checks that version, refuses a keyless snapshot
/// and so opens cold.
#[test]
fn the_version_1_rules_reject_a_keyless_snapshot() {
    let hits: Vec<ColdHit> = (0..200u32)
        .map(|i| {
            keyless_hit(
                &i.to_le_bytes(),
                hlc(u64::from(i) + 1, 0),
                None,
                SpillLoc {
                    region: 0,
                    offset: i * 40,
                    len: 40,
                    generation: 0,
                },
            )
        })
        .collect();
    let dir = temp_dir("v1-rules");
    fs::create_dir_all(&dir).unwrap();
    for count in [0, 1, hits.len()] {
        let bytes = build_keyless_snapshot_bytes(&hits[..count], 4096, 3, 1_000);
        let (header, entry_count) = parse_header(&bytes).expect("the header is version 1's");
        assert_eq!(header.format_version, SNAPSHOT_FORMAT_KEYLESS);
        // A keyless entry is shorter than a version 1 entry's fixed part, so
        // the version 1 entry rules run past the end of any that is not empty.
        assert_eq!(
            parse_keyed_entries(&bytes[44..], entry_count).map(|entries| entries.len()),
            (count == 0).then_some(0),
            "{count} entries"
        );

        write_snapshot_atomic(&dir, &bytes);
        let refused = snapshot_eligibility(
            &dir,
            4096,
            3,
            1_500,
            600_000,
            60_000,
            SNAPSHOT_FORMAT_VERSION,
        )
        .err();
        assert_eq!(refused, Some("stale_snapshot"), "{count} entries");
    }
    let _ = fs::remove_dir_all(&dir);
}

/// A closed fingerprint tier holding `records`, each flushed to disk, and the
/// entries a keyless snapshot records of them in the order given.
fn closed_keyless_tier(
    tag: &str,
    records: &[(&'static str, Hlc)],
) -> (SpillConfig, PathBuf, Vec<ColdHit>) {
    let dir = temp_dir(tag);
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(true);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let sink = RecordingSink::default();
    flush_batch(
        &tier.inner,
        &sink,
        records
            .iter()
            .map(|&(key, ver)| job(key, b"value", ver))
            .collect(),
    );
    tier.close();
    let live = sink.live.lock().unwrap();
    let hits = records
        .iter()
        .map(|&(key, _)| {
            let (ver, loc) = live[key.as_bytes()];
            keyless_hit(key.as_bytes(), ver, None, loc)
        })
        .collect();
    let cache_dir = dir.join("cache-a");
    (cfg, cache_dir, hits)
}

/// Writes `hits` as the keyless snapshot of `cache_dir`, closed at
/// `closed_at_ms`, and reopens `cfg` at `now_ms` into `sink`.
fn reopen_keyless(
    cfg: &SpillConfig,
    cache_dir: &Path,
    hits: &[ColdHit],
    sink: &RecordingSink,
    (closed_at_ms, now_ms): (u64, u64),
    owned: impl Fn(crate::store::PartId) -> bool,
) -> ReopenOutcome {
    let region_count = region_count_for(1 << 20, 4096);
    let bytes = build_keyless_snapshot_bytes(hits, 4096, region_count, closed_at_ms);
    write_snapshot_atomic(cache_dir, &bytes);
    SpillTier::reopen(
        cfg,
        "cache-a",
        sink,
        now_ms,
        ReopenGate::new(600_000),
        owned,
    )
    .expect("reopens")
}

#[test]
fn keyless_reopen_opens_cold_on_one_bad_record() {
    // Each case spoils one entry of three.
    type Spoil = fn(&Path, &mut ColdHit);
    let cases: [(&str, Spoil); 5] = [
        ("hash", |_, hit| hit.hash ^= 1),
        ("damaged", |cache_dir, hit| {
            let path = cache_dir.join(region_file_name(hit.loc.region));
            let file = OpenOptions::new().write(true).open(path).unwrap();
            pwrite_all(&file, b"!!!!", u64::from(hit.loc.offset + hit.loc.len - 4)).unwrap();
        }),
        ("fingerprint", |_, hit| hit.fingerprint ^= 1),
        ("generation", |_, hit| hit.loc.generation += 1),
        ("out-of-region", |_, hit| hit.loc.offset = 4_090),
    ];
    for (tag, spoil) in cases {
        let (cfg, cache_dir, mut hits) = closed_keyless_tier(
            &format!("keyless-bad-{tag}"),
            &[("a", hlc(1, 0)), ("b", hlc(2, 0)), ("c", hlc(3, 0))],
        );
        spoil(&cache_dir, &mut hits[1]);
        let sink = RecordingSink::default();
        let outcome = reopen_keyless(&cfg, &cache_dir, &hits, &sink, (1_000, 1_500), |_| true);

        assert!(!outcome.warm, "{tag}");
        assert_eq!(outcome.reason, Some("bad_region"), "{tag}");
        assert_eq!(outcome.entries_read, 3, "{tag}");
        assert_eq!(outcome.dropped_bad, 1, "{tag}");
        assert_eq!(sink.install_new_count(), 0, "{tag}");
        assert!(outcome.warm_parts.is_empty(), "{tag}");
        assert!(!snapshot_path(&cache_dir).exists(), "{tag}");
    }
}

#[test]
fn a_keyless_reopen_replays_the_keys_its_records_name_and_consumes_the_snapshot() {
    let (cfg, cache_dir, mut hits) = closed_keyless_tier(
        "keyless-replay",
        &[("a", hlc(9, 0)), ("b", hlc(2, 0)), ("c", hlc(3, 0))],
    );
    // One entry is expired and one belongs to a part the node does not own; the
    // greatest version is the expired one's.
    hits[0].expires_at_ms = Some(1_200);
    let unowned = crate::store::PartId::from_hash(hits[1].hash);
    let sink = RecordingSink::default();
    let outcome = reopen_keyless(&cfg, &cache_dir, &hits, &sink, (1_000, 1_500), |part| {
        part != unowned
    });

    assert!(outcome.warm, "{:?}", outcome.reason);
    assert_eq!(outcome.entries_read, 3);
    assert_eq!(outcome.dropped_expired, 1);
    assert_eq!(outcome.dropped_unowned, 1);
    assert_eq!(outcome.dropped_bad, 0);
    assert_eq!(outcome.records_installed, 1);
    assert_eq!(outcome.max_ver, Some(hlc(9, 0)));
    assert_eq!(
        outcome.warm_parts,
        HashSet::from([crate::store::PartId::from_hash(hits[2].hash)])
    );
    assert_eq!(
        sink.install_news.lock().unwrap()[0].1.as_ref(),
        b"c",
        "installed under the key its record names"
    );
    let loc = hits[2].loc;
    assert_eq!(
        outcome.tier.region_states()[loc.region as usize].2,
        u64::from(loc.len),
        "the region counts the installed record alone"
    );
    assert_eq!(outcome.tier.bytes_used(), u64::from(loc.len));
    assert!(
        !snapshot_path(&cache_dir).exists(),
        "the snapshot is consumed"
    );
    let _ = fs::remove_dir_all(cache_dir.parent().unwrap());
}

#[test]
fn a_keyless_snapshot_too_old_or_ahead_of_the_clock_opens_cold() {
    for (tag, clock, reason) in [
        ("keyless-old", (1_000, 700_000), "downtime_exceeded"),
        ("keyless-ahead", (700_000, 1_000), "clock_behind_snapshot"),
    ] {
        let (cfg, cache_dir, hits) = closed_keyless_tier(tag, &[("a", hlc(1, 0))]);
        let sink = RecordingSink::default();
        let outcome = reopen_keyless(&cfg, &cache_dir, &hits, &sink, clock, |_| true);
        assert!(!outcome.warm, "{tag}");
        assert_eq!(outcome.reason, Some(reason), "{tag}");
        assert_eq!(sink.install_new_count(), 0, "{tag}");
    }
}

#[test]
fn write_cold_snapshot_names_the_tiers_regions() {
    let dir = temp_dir("write-cold-snapshot");
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let tier = SpillTier::open(&cfg, "cache-a").unwrap();
    let hit = keyless_hit(
        b"a",
        hlc(1, 0),
        None,
        SpillLoc {
            region: 0,
            offset: 0,
            len: 40,
            generation: 0,
        },
    );
    tier.write_cold_snapshot(&[hit], 5_000);

    let bytes = fs::read(snapshot_path(&dir.join("cache-a"))).unwrap();
    assert_eq!(
        bytes,
        build_keyless_snapshot_bytes(&[hit], 4096, region_count_for(1 << 20, 4096), 5_000)
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_keyless_reopen_refuses_a_resized_tier_or_a_missing_region() {
    let (cfg, cache_dir, hits) = closed_keyless_tier("keyless-resized", &[("a", hlc(1, 0))]);
    let sink = RecordingSink::default();
    let resized = cfg.clone().region_bytes(8192);
    let region_count = region_count_for(1 << 20, 4096);
    write_snapshot_atomic(
        &cache_dir,
        &build_keyless_snapshot_bytes(&hits, 4096, region_count, 1_000),
    );
    let outcome = SpillTier::reopen(
        &resized,
        "cache-a",
        &sink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopens");
    assert_eq!(outcome.reason, Some("config_mismatch"));

    let (cfg, cache_dir, hits) = closed_keyless_tier("keyless-missing", &[("a", hlc(1, 0))]);
    fs::remove_file(cache_dir.join(region_file_name(0))).unwrap();
    let outcome = reopen_keyless(&cfg, &cache_dir, &hits, &sink, (1_000, 1_500), |_| true);
    assert_eq!(outcome.reason, Some("bad_region"));
    assert_eq!(sink.install_new_count(), 0);
}

#[test]
fn a_keyless_reopen_replays_within_the_clock_slack_and_reads_its_record() {
    let (cfg, cache_dir, hits) = closed_keyless_tier("keyless-slack", &[("hello", hlc(4, 0))]);
    let sink = RecordingSink::default();
    let closed_ahead = 100_000 + ReopenGate::DEFAULT_CLOCK_SLACK_MS;
    let outcome = reopen_keyless(
        &cfg,
        &cache_dir,
        &hits,
        &sink,
        (closed_ahead, 100_000),
        |_| true,
    );

    assert!(outcome.warm, "{:?}", outcome.reason);
    let (ver, loc) = sink.live.lock().unwrap()[&Bytes::from_static(b"hello")];
    assert_eq!((ver, loc), (hlc(4, 0), hits[0].loc));
    assert!(matches!(
        outcome.tier.read_record(loc),
        Ok(SpillReadAt::Found(record)) if record.encoded.as_ref() == b"value"
    ));
    assert_eq!(outcome.tier.reverse_index_len(loc.region), 1);
}

#[test]
fn a_keyless_reopen_drops_keys_that_do_not_round_trip_and_still_reports_their_versions() {
    struct NoKeySink;
    impl SpillSink for NoKeySink {
        fn install(&self, _: usize, _: &Bytes, _: u64, _: Hlc, _: SpillLoc, _: u32) -> bool {
            false
        }
        #[allow(clippy::too_many_arguments)]
        fn install_new(
            &self,
            _: usize,
            _: &Bytes,
            _: u64,
            _: Hlc,
            _: Option<u64>,
            _: SpillLoc,
            _: u32,
            _: u64,
        ) -> bool {
            false
        }
        fn key_round_trips(&self, key_bytes: &[u8]) -> bool {
            key_bytes != b"bad"
        }
        fn reclaim(&self, _: u32, _: u32, _: &[ReclaimRef]) -> usize {
            0
        }
        fn abandon(&self, _: usize, _: &Bytes, _: u64, _: Hlc, _: u32) {}
    }
    let (cfg, cache_dir, hits) = closed_keyless_tier(
        "keyless-mismatch",
        &[("bad", hlc(8, 0)), ("good", hlc(2, 0))],
    );
    write_snapshot_atomic(
        &cache_dir,
        &build_keyless_snapshot_bytes(&hits, 4096, region_count_for(1 << 20, 4096), 1_000),
    );
    let outcome = SpillTier::reopen(
        &cfg,
        "cache-a",
        &NoKeySink,
        1_500,
        ReopenGate::new(600_000),
        |_| true,
    )
    .expect("reopens");

    assert!(outcome.warm);
    assert_eq!(outcome.dropped_key_mismatch, 1);
    assert_eq!(outcome.refused_present, 1, "the sink refuses the other");
    assert_eq!(outcome.records_installed, 0);
    assert_eq!(outcome.max_ver, Some(hlc(8, 0)));
    assert!(outcome.warm_parts.is_empty());
}
