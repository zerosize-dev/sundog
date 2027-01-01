//! Tests for the point reads: `inspect`, `ttl_of`, `get_by_bytes` and `Arc`-valued entries.

use super::*;

/// One engine holding each kind of record [`Engine::inspect`] tells
/// apart at `now`: key 1 live with no TTL, 2 live with a TTL, 3 live
/// past the inline deadline range, 4 expired and not swept, 5 a
/// tombstone; 6 is never written.
fn engine_with_every_record(now: u64) -> (Engine<u32, String>, u64) {
    let engine = engine_u32_string(u64::MAX, None);
    let far = 1_000 + u64::from(u32::MAX) * 2;
    for (key, expires_at_ms) in [
        (1, None),
        (2, Some(7_000)),
        (3, Some(far)),
        (4, Some(1_500)),
    ] {
        put(
            &engine,
            key,
            key_bytes(key),
            format!("v{key}"),
            hlc(1_000, 1),
            expires_at_ms,
            now,
        );
    }
    tombstone(&engine, 5u32, key_bytes(5), hlc(1_200, 2), now);
    (engine, far)
}

#[test]
fn inspect_reports_absent_tombstone_live_and_lapsed() {
    let now = 2_000;
    let (engine, far) = engine_with_every_record(now);
    let inspect = |key: u32, at: u64| engine.inspect(key_bytes(key).as_ref(), at);
    let live = |expires_at_ms| LocalRecord::Live {
        version: hlc(1_000, 1),
        expires_at_ms,
        spilled: false,
    };
    assert_eq!(inspect(1, now), live(None));
    assert_eq!(inspect(2, now), live(Some(7_000)));
    assert_eq!(
        inspect(3, now),
        live(Some(far)),
        "a deadline past the inline range is read from the long-TTL table"
    );
    assert_eq!(
        inspect(4, now),
        LocalRecord::Lapsed {
            version: hlc(1_000, 1),
            expires_at_ms: Some(1_500),
            cause: Lapse::Expired,
        }
    );
    assert_eq!(
        inspect(5, now),
        LocalRecord::Tombstone {
            version: hlc(1_200, 2)
        }
    );
    assert_eq!(inspect(6, now), LocalRecord::Absent);
    assert_eq!(
        inspect(2, 7_000),
        LocalRecord::Lapsed {
            version: hlc(1_000, 1),
            expires_at_ms: Some(7_000),
            cause: Lapse::Expired,
        },
        "an expiry equal to now has passed"
    );

    engine.sweep(now, None);
    assert_eq!(
        inspect(4, now),
        LocalRecord::Absent,
        "a swept expired entry is gone"
    );
    assert_eq!(inspect(1, now), live(None), "the sweep keeps a live entry");
}

#[test]
fn inspect_agrees_with_record_for_and_lifetime_of() {
    let now = 2_000;
    let (engine, _) = engine_with_every_record(now);
    for key in 1..=6 {
        let kb = key_bytes(key);
        let hash = hash_key_bytes(kb.as_ref());
        let inspected = engine.inspect(kb.as_ref(), now);
        let record = engine.record_for(kb.as_ref(), now);
        assert_eq!(inspected.is_held(), record.is_some(), "key {key}");
        let lifetime = engine.lifetime_of(kb.as_ref(), hash, now);
        assert_eq!(inspected.is_live(), lifetime.is_some(), "key {key}");
        match inspected {
            LocalRecord::Live {
                version,
                expires_at_ms,
                ..
            } => {
                assert_eq!(lifetime, Some((version, expires_at_ms)), "key {key}");
                let record = record.expect("a live entry has a record");
                assert_eq!(
                    (record.ver, record.expires_at_ms),
                    (version, expires_at_ms),
                    "key {key}"
                );
            }
            LocalRecord::Tombstone { version } => {
                assert_eq!(record.map(|r| r.ver), Some(version), "key {key}");
            }
            LocalRecord::Absent | LocalRecord::Unreadable | LocalRecord::Lapsed { .. } => {}
        }
    }
}

#[test]
fn inspect_reports_an_idle_entry_lapsed_and_never_resets_the_idle_clock() {
    let engine = engine_u32_string(10, Some(Duration::from_millis(100)));
    put(
        &engine,
        1u32,
        key_bytes(1),
        "idle".to_string(),
        hlc(0, 1),
        None,
        0,
    );
    put(
        &engine,
        2u32,
        key_bytes(2),
        "both".to_string(),
        hlc(0, 1),
        Some(120),
        0,
    );
    let inspect = |key: u32, at: u64| engine.inspect(key_bytes(key).as_ref(), at);
    assert!(inspect(1, 90).is_live());
    assert_eq!(last_access(&engine, 1), 0, "an inspect is no access");
    assert_eq!(
        engine.get(&1, 140),
        None,
        "idle since the write at 0, not the inspect at 90"
    );
    assert_eq!(
        inspect(1, 140),
        LocalRecord::Lapsed {
            version: hlc(0, 1),
            expires_at_ms: None,
            cause: Lapse::Idle,
        }
    );
    assert_eq!(
        inspect(2, 140),
        LocalRecord::Lapsed {
            version: hlc(0, 1),
            expires_at_ms: Some(120),
            cause: Lapse::Expired,
        },
        "an entry both idle and expired reads expired"
    );
    assert_eq!(last_access(&engine, 2), 0);
}

#[test]
fn ttl_of_reads_each_kind_of_deadline_and_nothing_for_an_absent_key() {
    let engine = engine_u32_string(u64::MAX, None);
    let now = 2_000;
    let deadline = |key: u32| {
        let kb = key_bytes(key);
        engine.ttl_of(kb.as_ref(), hash_key_bytes(kb.as_ref()), now)
    };
    put(
        &engine,
        1u32,
        key_bytes(1),
        "never".to_string(),
        hlc(1_000, 1),
        None,
        now,
    );
    put(
        &engine,
        2u32,
        key_bytes(2),
        "soon".to_string(),
        hlc(1_000, 1),
        Some(7_000),
        now,
    );
    let far = 1_000 + u64::from(u32::MAX) * 2;
    put(
        &engine,
        3u32,
        key_bytes(3),
        "far".to_string(),
        hlc(1_000, 1),
        Some(far),
        now,
    );
    put(
        &engine,
        4u32,
        key_bytes(4),
        "gone".to_string(),
        hlc(1_000, 1),
        Some(1_500),
        now,
    );

    assert_eq!(
        deadline(1),
        Some(Ttl::Never),
        "an entry with no TTL never expires"
    );
    assert_eq!(deadline(2), Some(remaining(5_000)));
    assert_eq!(
        deadline(3),
        Some(remaining(far - now)),
        "a deadline past the inline range"
    );
    assert_eq!(
        deadline(4),
        None,
        "an expired entry has no deadline to read"
    );
    assert_eq!(deadline(5), None, "nor does a key never written");
}

#[test]
fn get_by_bytes_reads_what_get_reads() {
    let engine = engine_u32_string(u64::MAX, None);
    let kb = key_bytes(7);
    let hash = hash_key_bytes(kb.as_ref());
    assert_eq!(engine.get_by_bytes(kb.as_ref(), hash, 0), None);
    let _ = put(
        &engine,
        7,
        kb.clone(),
        "seven".into(),
        hlc(1, 1),
        Some(50),
        0,
    );
    assert_eq!(
        engine.get_by_bytes(kb.as_ref(), hash, 0),
        Some("seven".to_string())
    );
    assert_eq!(engine.get_by_bytes(kb.as_ref(), hash, 0), engine.get(&7, 0));
    assert_eq!(
        engine.get_by_bytes(kb.as_ref(), hash, 100),
        None,
        "an expired entry reads as absent by bytes too"
    );
}

#[test]
fn engine_reads_back_an_arc_string_value_serialized_via_serdes_rc_feature() {
    let engine = Engine::<u32, Arc<String>>::new(u64::MAX, None, None, None);
    let value = Arc::new("shared".to_string());
    let _ = put(
        &engine,
        1,
        key_bytes(1),
        Arc::clone(&value),
        hlc(1, 1),
        None,
        0,
    );
    assert_eq!(
        engine.get(&1, 0),
        Some(value),
        "an Arc<String> value round-trips through postcard's serde `rc` support"
    );
}

#[test]
fn written_record_for_returns_a_lapsed_entry_that_record_for_hides() {
    let now = 2_000;
    let (engine, _) = engine_with_every_record(now);
    let kb = key_bytes(4);

    assert_eq!(
        engine.record_for(kb.as_ref(), now),
        None,
        "the readable view hides an entry past its expiry"
    );
    let written = engine
        .written_record_for(kb.as_ref(), now)
        .expect("the written view returns it");
    assert_eq!(written.expires_at_ms, Some(1_500), "with its past deadline");
    assert_eq!(written.ver, hlc(1_000, 1));
    assert!(written.value.is_some());

    assert_eq!(
        engine.written_record_for(key_bytes(2).as_ref(), now),
        engine.record_for(key_bytes(2).as_ref(), now),
        "a live entry reads the same in both views"
    );
    assert_eq!(
        engine.written_record_for(key_bytes(5).as_ref(), now),
        engine.record_for(key_bytes(5).as_ref(), now),
        "a tombstone reads the same in both views"
    );
    assert_eq!(engine.written_record_for(key_bytes(6).as_ref(), now), None);
}

#[test]
fn written_record_for_returns_nothing_once_a_sweep_has_reclaimed_the_entry() {
    let now = 2_000;
    let (engine, _) = engine_with_every_record(now);
    engine.sweep(now, None);
    assert_eq!(engine.written_record_for(key_bytes(4).as_ref(), now), None);
}

#[test]
fn written_record_for_hides_an_idle_entry_because_idleness_does_not_travel() {
    let engine = engine_u32_string(u64::MAX, Some(Duration::from_millis(1_000)));
    let kb = key_bytes(1);
    let _ = put(
        &engine,
        1,
        kb.clone(),
        "a".into(),
        hlc(1_000, 1),
        None,
        1_000,
    );

    assert!(engine.written_record_for(kb.as_ref(), 1_500).is_some());
    assert_eq!(
        engine.written_record_for(kb.as_ref(), 2_500),
        None,
        "idle for the whole time-to-idle"
    );
}

/// [`Engine::read_stripe`] over every key of one stripe answers each as
/// [`Engine::get_by_bytes`] and [`Engine::get_with_lifetime`] do: live,
/// expired, idle, deleted and never written.
#[test]
fn read_stripe_agrees_with_single_reads_on_every_kind_of_key() {
    let engine = engine_u32_string(u64::MAX, Some(Duration::from_millis(500)));
    let stripe = stripe_index_from_hash(hash_key_bytes(key_bytes(0).as_ref()));
    let keys: Vec<u32> = (0..u32::MAX)
        .filter(|&key| stripe_index_from_hash(hash_key_bytes(key_bytes(key).as_ref())) == stripe)
        .take(6)
        .collect();
    let [live, ttl, expired, idle, deleted, never] = keys[..] else {
        panic!("six keys of one stripe");
    };
    for (key, expires_at_ms, written_at) in [
        (live, None, 2_000),
        (ttl, Some(7_000), 2_000),
        (expired, Some(2_100), 2_000),
        (idle, None, 1_000),
    ] {
        put(
            &engine,
            key,
            key_bytes(key),
            format!("v{key}"),
            hlc(1_000, 1),
            expires_at_ms,
            written_at,
        );
    }
    tombstone(&engine, deleted, key_bytes(deleted), hlc(1_200, 2), 2_000);
    let now = 2_100;
    let encoded: Vec<(Bytes, u64)> = [live, ttl, expired, idle, deleted, never]
        .iter()
        .map(|&key| {
            let bytes = key_bytes(key);
            let hash = hash_key_bytes(bytes.as_ref());
            (bytes, hash)
        })
        .collect();
    let batch = |lifetimes, at| {
        let mut out = vec![BatchRead::Spilled];
        engine.read_stripe(
            stripe,
            encoded.iter().map(|(bytes, hash)| (bytes.as_ref(), *hash)),
            lifetimes,
            at,
            &mut out,
        );
        out
    };

    let resident = |key: u32, expires_at_ms| {
        BatchRead::Resident(format!("v{key}"), Some((hlc(1_000, 1), expires_at_ms)))
    };
    assert_eq!(
        batch(true, now),
        vec![
            resident(live, None),
            resident(ttl, Some(7_000)),
            BatchRead::Absent,
            BatchRead::Absent,
            BatchRead::Absent,
            BatchRead::Absent,
        ],
        "the earlier contents of `out` are replaced"
    );
    let plain = batch(false, now);
    for ((bytes, hash), read) in encoded.iter().zip(plain) {
        let single = engine.get_by_bytes(bytes.as_ref(), *hash, now);
        let with_lifetime = engine.get_with_lifetime(bytes.as_ref(), *hash, now);
        assert_eq!(single, with_lifetime.map(|(value, ..)| value));
        assert_eq!(
            read,
            single.map_or(BatchRead::Absent, |value| BatchRead::Resident(value, None))
        );
    }

    // A batch read is an access: it restarts the idle clock.
    batch(false, 2_400);
    assert!(
        engine
            .get_by_bytes(encoded[0].0.as_ref(), encoded[0].1, 2_800)
            .is_some(),
        "idle only since the batch read at 2400"
    );
}
