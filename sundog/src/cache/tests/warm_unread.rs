//! A warm reopen that cannot read every replayed entry back, as a
//! `Mode::Distributed` open records it.

use super::*;
use crate::cache::open::{attach_ownership, attach_spill_and_record_warm};
use crate::store::spill::REOPEN_FAIL_READS;

/// A `mode` shard over `name`'s tier, holding no entry in RAM.
fn shard(name: &SmolStr, mode: Mode, node: NodeId) -> Shard<u32, String> {
    Shard::new(name.clone(), mode, node, 0, None, None)
}

#[tokio::test]
async fn a_part_with_an_unread_entry_is_unverified_and_not_reconciled() {
    let cluster = Cluster::builder("cache-it-warm-unread")
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("build succeeds");
    // Two keys of one part, and one of a later bucket, which the reopen reads
    // after them.
    let part = |key: u32| PartId::of_key(&postcard::to_allocvec(&key).expect("encodes"));
    let mut seen = std::collections::HashMap::new();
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
    let dir = std::env::temp_dir().join(format!(
        "sundog-cache-warm-unread-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let cfg = SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .warm_reopen(true)
        .fingerprint_index(true);
    let name = SmolStr::new("scratch");
    let first = shard(&name, Mode::Local, cluster.node_id());
    first.attach_spill(&cfg).expect("cold open");
    for key in [first_key, second_key, later] {
        first
            .insert(key, format!("value-{key}"))
            .await
            .expect("insert");
    }
    first.close_spill_checkpointed().await;
    drop(first);

    let second = shard(&name, Mode::distributed(), cluster.node_id());
    let (second, mut distributed) = attach_ownership(second, &cluster, &name, Mode::distributed());
    REOPEN_FAIL_READS.set(1);
    attach_spill_and_record_warm(&second, Some(&cfg), &mut distributed).expect("reopens");
    let distributed = distributed.expect("Mode::distributed always attaches a context");

    assert_eq!(
        distributed.warm_reloaded_parts,
        HashSet::from([part(later)]),
        "the part with an unread entry is left to the ordinary pull"
    );
    assert_eq!(distributed.replayed_parts, 2);
    for key in [first_key, later] {
        assert!(
            distributed.residency.is_replayed(part(key)),
            "the entry replayed for {key}'s part is not trusted"
        );
    }

    cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
