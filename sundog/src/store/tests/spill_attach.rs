//! A shard that attaches its spill tier after it is registered: inbound batches wait for the
//! tier, and the tier is published only once its flusher runs.

use super::*;
use crate::crdt::PnCounterResolver;

fn spill_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "sundog-shard-spill-attach-{tag}-{}-{:?}",
        std::process::id(),
        std::thread::current().id(),
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn replicated(name: &str, capacity: u64) -> Shard<u32, String> {
    Shard::<u32, String>::new(
        SmolStr::new(name),
        Mode::Replicated,
        NodeId::from(1),
        capacity,
        None,
        None,
    )
}

fn puts(keys: std::ops::Range<u32>, value: &str, ver: Hlc) -> Vec<WireRecord> {
    keys.map(|key| WireRecord {
        key: key_bytes(&key),
        value: Some(Bytes::from(
            postcard::to_stdvec(&value.to_string()).expect("value encodes"),
        )),
        ver,
        expires_at_ms: None,
    })
    .collect()
}

#[tokio::test]
async fn a_shard_applies_inbound_batches_unless_its_open_holds_them() {
    let s = replicated("test-spill-attach-unheld", 64);
    assert!(!s.inbound_held(), "a shard starts unheld");

    ShardOps::apply_remote_batch(&s, puts(0..4, "v", hlc(10, 2))).await;

    assert_eq!(s.get(&3).await.as_deref(), Some("v"));
}

#[tokio::test]
async fn a_shard_held_for_its_spill_attach_drops_inbound_batches_until_the_tier_runs() {
    let dir = spill_dir("held");
    let cfg = spill::SpillConfig::new(&dir, 1 << 20).region_bytes(4096);
    let s = replicated("test-spill-attach-held", 4);
    s.hold_inbound_until_attached();
    assert!(s.inbound_held());

    ShardOps::apply_remote_batch(&s, puts(0..16, "early", hlc(10, 2))).await;
    assert_eq!(
        s.entry_count().await,
        0,
        "a held shard applies nothing, so nothing evicts before the tier runs"
    );

    s.attach_spill(&cfg).expect("the tier attaches");
    assert!(!s.inbound_held(), "the hold ends once the tier runs");
    ShardOps::apply_remote_batch(&s, puts(0..16, "late", hlc(20, 2))).await;

    assert_eq!(
        s.entry_count().await,
        16,
        "past the capacity of 4, the batch evicts into the tier"
    );
    assert_eq!(s.get(&0).await.as_deref(), Some("late"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_published_spill_tier_already_has_its_flusher() {
    let dir = spill_dir("publish-order");
    let cfg = spill::SpillConfig::new(&dir, 1 << 20).region_bytes(4096);
    let s = Arc::new(replicated("test-spill-attach-order", 4));
    let attaching = {
        let s = Arc::clone(&s);
        std::thread::spawn(move || {
            // Stretches the step between spawning the flusher and the tier
            // holding its sender, so the watcher below sees any publication
            // made inside it.
            spill::ATTACH_PAUSE.with(|pause| pause.set(Some(Duration::from_millis(300))));
            s.attach_spill(&cfg).expect("the tier attaches");
        })
    };

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let tier = loop {
        if let Some(tier) = s.engine.spill() {
            break Arc::clone(tier);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the attach publishes the tier"
        );
        std::hint::spin_loop();
    };

    assert!(
        tier.has_flusher(),
        "an eviction that finds the published tier finds a flusher to take its job"
    );
    attaching.join().expect("the attach does not panic");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn attaching_a_fingerprint_tier_selects_the_layout_by_mode() {
    let layout = |mode: Mode, enabled: bool, tag: &str| {
        let dir = spill_dir(tag);
        let cfg = spill::SpillConfig::new(&dir, 1 << 20)
            .region_bytes(4096)
            .fingerprint_index(enabled);
        let shard =
            Shard::<u32, String>::new(SmolStr::new(tag), mode, NodeId::from(1), 4, None, None);
        shard.attach_spill(&cfg).expect("the tier attaches");
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(
            shard.engine.debug_cold_regions(),
            enabled.then_some(256),
            "one row array per region of the tier"
        );
        shard.engine.debug_cold_policy()
    };

    assert_eq!(layout(Mode::Replicated, false, "layout-classic"), None);
    assert_eq!(
        layout(Mode::Replicated, true, "layout-replicated"),
        Some(engine::ColdPolicy {
            keeps_ttl_keys: true,
            drops_on_peer_failure: false,
        })
    );
    assert_eq!(
        layout(Mode::Invalidation, true, "layout-invalidation"),
        Some(engine::ColdPolicy {
            keeps_ttl_keys: false,
            drops_on_peer_failure: true,
        })
    );
}

#[test]
fn an_invalid_fingerprint_config_selects_no_layout() {
    let dir = spill_dir("layout-invalid");
    let cfg = spill::SpillConfig::new(&dir, 1 << 20)
        .region_bytes(0)
        .fingerprint_index(true);
    let shard = replicated("test-spill-attach-invalid", 4);

    assert!(shard.attach_spill(&cfg).is_err());
    assert_eq!(shard.engine.debug_cold_policy(), None);
}

#[test]
fn with_resolver_after_the_attach_updates_which_entries_keep_their_key() {
    for (enabled, tag) in [(false, "resolver-classic"), (true, "resolver-cold")] {
        let dir = spill_dir(tag);
        let cfg = spill::SpillConfig::new(&dir, 1 << 20)
            .region_bytes(4096)
            .fingerprint_index(enabled);
        let keeps = |shard: &Shard<u32, String>| {
            shard
                .engine
                .debug_cold_policy()
                .map(|policy| policy.keeps_ttl_keys)
        };

        let shard = replicated(tag, 4).with_resolver(Arc::new(PnCounterResolver));
        shard.attach_spill(&cfg).expect("the tier attaches");
        assert_eq!(keeps(&shard), enabled.then_some(false));

        let shard = shard.with_resolver(Arc::new(LwwResolver));
        assert_eq!(keeps(&shard), enabled.then_some(true));

        let shard = shard.with_resolver(Arc::new(PnCounterResolver));
        assert_eq!(keeps(&shard), enabled.then_some(false));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `Shard::with_spill` under `SpillConfig::fingerprint_index` opens a shard
/// that keeps a row and no key for each spilled entry, and reads them back.
#[tokio::test]
async fn with_spill_attaches_a_cold_engine() {
    let dir = spill_dir("with-spill-cold");
    let cfg = spill::SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let shard = replicated("test-spill-attach-cold", 1)
        .with_spill(&cfg)
        .expect("the tier opens");
    assert!(shard.engine.debug_cold_policy().is_some());

    ShardOps::apply_remote_batch(&shard, puts(0..8, "v", hlc(10, 2))).await;
    let rows = || -> usize {
        (0..8u32)
            .map(|key| {
                let hash = engine::hash_key_bytes(&key_bytes(&key));
                shard.engine.debug_cold_rows(hash).len()
            })
            .sum()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while shard.engine.debug_pending_spill_weight() != 0 || rows() != 7 {
        assert!(
            std::time::Instant::now() < deadline,
            "every eviction lands in a row: {} rows",
            rows()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    for key in 0..8u32 {
        assert_eq!(shard.get(&key).await.as_deref(), Some("v"), "key {key}");
    }
    assert_eq!(shard.entry_count().await, 8);
    shard.close_spill();
    let _ = std::fs::remove_dir_all(&dir);
}
