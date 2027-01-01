//! Tests for the cluster request handler: fetch, state-transfer and anti-entropy serving.

use super::*;
use crate::cluster::handler::{
    ClusterRequestHandler, UnreadIds, holds_back, holds_back_snapshot, serve_reply,
};
use crate::explain::ServeVerdict;
use crate::hlc::Hlc;
use crate::net::{AeServeOutcome, FetchServe, SnapshotServe, StServe};
use crate::ownership::Granularity;
use crate::store::{BucketDigest, BucketLen, BucketPart, BucketPartDigests, KeyVersion, PartMask};
use crate::verdict;
use crate::wire::WireRecord;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt as _};

#[tokio::test]
async fn records_for_hashes_answers_exactly_the_records_whose_hash_matches() {
    let cluster = solo_cluster("cluster-it-records-for-hashes").await;
    let cache = cluster
        .cache::<u32, String>("users")
        .mode(Mode::Replicated)
        .open()
        .await
        .expect("open succeeds");
    cache
        .insert_many([
            (1, "one".to_string()),
            (2, "two".into()),
            (3, "three".into()),
        ])
        .await
        .expect("insert");

    // Constructed the way `ClusterBuilder::build` constructs the handler
    // it hands to `Mesh::spawn`, against this single-node cluster's own
    // registry.
    let handler = ClusterRequestHandler {
        shards: cluster.shards(),
        warmth: Arc::clone(&cluster.inner.warmth),
        ae_part_min_bucket: cluster.config().ae_part_min_bucket,
        ae_sketch_min_bucket: cluster.config().ae_sketch_min_bucket,
        ae_sketch_cells: cluster.config().ae_sketch_cells,
        rebalance_chunk_bytes: cluster.config().rebalance_chunk_bytes_value(),
    };
    let name = SmolStr::new("users");
    let key_one = Bytes::from(postcard::to_stdvec(&1u32).expect("test key encodes"));
    let bucket = bucket_of_u32(1);
    let hash_one = xxhash_rust::xxh3::xxh3_64(&key_one);

    let records = handler
        .records_for_hashes(name.clone(), bucket, vec![hash_one])
        .await;
    assert_eq!(records.len(), 1, "exactly the one matching hash comes back");
    assert_eq!(records[0].key, key_one);

    let none = handler
        .records_for_hashes(name, bucket, vec![hash_one.wrapping_add(1)])
        .await;
    assert!(none.is_empty(), "a hash matching nothing yields nothing");

    cluster.shutdown().await;
}

#[tokio::test]
async fn cluster_request_handler_degrades_gracefully_for_an_unregistered_cache() {
    // An unregistered cache name answers every distribution-mode method
    // with its `Unavailable` shape, the same "unknown cache degrades
    // gracefully" convention every other method on this trait already
    // has.
    let handler = ClusterRequestHandler {
        shards: Arc::new(RwLock::new(HashMap::new())),
        warmth: Arc::new(Warmth::default()),
        ae_part_min_bucket: ClusterConfig::default().ae_part_min_bucket,
        ae_sketch_min_bucket: ClusterConfig::default().ae_sketch_min_bucket,
        ae_sketch_cells: ClusterConfig::default().ae_sketch_cells,
        rebalance_chunk_bytes: ClusterConfig::default().rebalance_chunk_bytes_value(),
    };
    let name = SmolStr::new("users");

    assert_eq!(handler.ownership_view_hash(name.clone()), None);
    assert!(matches!(
        handler
            .fetch(name.clone(), Bytes::from_static(b"k1"), 1)
            .await,
        FetchServe::Unavailable
    ));
    assert!(matches!(
        handler.ae_digest_scoped(name.clone(), 1, Vec::new()).await,
        AeServeOutcome::Unavailable
    ));
    assert!(matches!(
        handler.ae_digest_masked(name.clone(), 1, Vec::new()).await,
        AeServeOutcome::Unavailable
    ));
    assert!(!handler.st_buckets_available(name.clone(), 1).await);
    let mut chunks = handler.st_bucket_chunks(name, vec![0]);
    assert!(
        chunks.next().await.is_none(),
        "an unregistered cache's chunk stream is immediately empty"
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines, reason = "one handler walk-through per RPC")]
async fn cluster_request_handler_serves_a_distributed_cache_by_view_hash() {
    let cluster = solo_cluster("cluster-it-request-handler-distributed").await;
    let cache = cluster
        .cache::<u32, String>("prices")
        .mode(Mode::Distributed {
            owners: std::num::NonZeroU8::new(2).expect("nonzero"),
        })
        .open()
        .await
        .expect("a solo node opens a distributed cache, owning every bucket");
    cache.insert(1, "one".to_string()).await.expect("insert");
    let other_key = (2..1_000u32)
        .find(|k| bucket_of_u32(*k) != bucket_of_u32(1))
        .expect("a key in another bucket is found within a generous scan range");
    let part_one = part_of_u32(1);
    let part_other = part_of_u32(other_key);
    cache
        .insert(other_key, "other".to_string())
        .await
        .expect("insert");

    let handler = ClusterRequestHandler {
        shards: cluster.shards(),
        warmth: Arc::clone(&cluster.inner.warmth),
        ae_part_min_bucket: cluster.config().ae_part_min_bucket,
        ae_sketch_min_bucket: cluster.config().ae_sketch_min_bucket,
        ae_sketch_cells: cluster.config().ae_sketch_cells,
        rebalance_chunk_bytes: cluster.config().rebalance_chunk_bytes_value(),
    };
    let name = SmolStr::new("prices");
    let view_hash = handler
        .ownership_view_hash(name.clone())
        .expect("a distributed cache reports a view hash");
    let key_one = Bytes::from(postcard::to_stdvec(&1u32).expect("test key encodes"));

    let FetchServe::Found(Some(rec)) = handler
        .fetch(name.clone(), key_one.clone(), view_hash)
        .await
    else {
        panic!("expected a found record for a key this sole owner holds");
    };
    assert_eq!(rec.key, key_one);
    // A held record answers even against a mismatched view hash; only
    // a miss is declined as stale.
    assert!(matches!(
        handler
            .fetch(name.clone(), key_one.clone(), view_hash.wrapping_add(1))
            .await,
        FetchServe::Found(Some(rec)) if rec.key == key_one
    ));
    let key_absent = Bytes::from(postcard::to_stdvec(&999_999u32).expect("test key encodes"));
    assert!(matches!(
        handler
            .fetch(name.clone(), key_absent.clone(), view_hash.wrapping_add(1))
            .await,
        FetchServe::Stale { responder_view_hash } if responder_view_hash == view_hash
    ));
    assert!(matches!(
        handler.fetch(name.clone(), key_absent, view_hash).await,
        FetchServe::Found(None)
    ));

    // Every eligible node speaks part ownership, so the view is
    // part-granular and rounds arrive masked.
    let masked = |part: PartId, digest| {
        let mask: PartMask = [part.part()].into_iter().collect();
        (part.bucket(), mask.bits(), digest)
    };
    let AeServeOutcome::Digests(mismatched) = handler
        .ae_digest_masked(
            name.clone(),
            view_hash,
            vec![masked(part_one, 0), masked(part_other, 0)],
        )
        .await
    else {
        panic!("expected the owner's part digests when the view hash matches");
    };
    let by_bucket: HashMap<u16, Vec<u64>> = mismatched
        .into_iter()
        .map(|bpd| (bpd.bucket, bpd.digests))
        .collect();
    for part in [part_one, part_other] {
        let digest = by_bucket[&part.bucket()][usize::from(part.part())];
        assert_ne!(digest, 0, "each requested part holds a record");
        let AeServeOutcome::Digests(settled) = handler
            .ae_digest_masked(name.clone(), view_hash, vec![masked(part, digest)])
            .await
        else {
            panic!("the view hash still matches");
        };
        assert!(settled.is_empty(), "a matching fold draws no reply");
    }
    assert!(matches!(
        handler
            .ae_digest_masked(name.clone(), view_hash.wrapping_add(1), Vec::new())
            .await,
        AeServeOutcome::Stale { responder_view_hash } if responder_view_hash == view_hash
    ));
    assert!(matches!(
        handler
            .ae_digest_scoped(name.clone(), view_hash.wrapping_add(1), Vec::new())
            .await,
        AeServeOutcome::Stale { responder_view_hash } if responder_view_hash == view_hash
    ));

    assert!(handler.st_buckets_available(name.clone(), view_hash).await);
    assert!(
        !handler
            .st_buckets_cold(name.clone(), vec![part_one.raw()])
            .await,
        "a warm owner is a source for its part"
    );
    assert!(matches!(
        handler
            .st_serve(name.clone(), vec![part_one.raw()], view_hash.wrapping_add(1))
            .await,
        StServe::Stale { responder_view_hash } if responder_view_hash == view_hash
    ));
    let StServe::Stream {
        mut chunks, parts, ..
    } = handler
        .st_serve(
            name.clone(),
            vec![part_one.raw(), part_other.raw()],
            view_hash,
        )
        .await
    else {
        panic!("a warm owner at the requester's view hash donates");
    };
    assert_eq!(parts, 2, "two part ids cover two parts");
    let mut served: Vec<u16> = Vec::new();
    while let Some((id, _)) = chunks.next().await {
        served.push(id);
    }
    assert_eq!(served, vec![part_one.raw(), part_other.raw()]);
    assert!(
        !handler
            .st_buckets_available(name.clone(), view_hash.wrapping_add(1))
            .await
    );

    let owned_part = part_one.raw();
    let mut chunks = handler.st_bucket_chunks(name.clone(), vec![owned_part]);
    let mut got_key = false;
    while let Some((id, chunk)) = chunks.next().await {
        assert_eq!(
            id, owned_part,
            "every chunk is tagged with the requested part"
        );
        if chunk.iter().any(|r| r.key == key_one) {
            got_key = true;
        }
    }
    assert!(
        got_key,
        "bucket_chunks streams the requested owned part's contents"
    );

    // A multi-part pull streams one part at a time, bucket by bucket
    // whatever the request order, each chunk tagged with its part.
    let key_other = Bytes::from(postcard::to_stdvec(&other_key).expect("test key encodes"));
    let mut chunks = handler.st_bucket_chunks(name, vec![part_other.raw(), owned_part]);
    let mut order: Vec<Bytes> = Vec::new();
    while let Some((id, chunk)) = chunks.next().await {
        assert!(
            chunk.iter().all(|r| PartId::of_key(&r.key).raw() == id),
            "a chunk never spans two parts, and its tag matches its records"
        );
        order.extend(chunk.into_iter().map(|r| r.key));
    }
    let expected = if part_one.bucket() < part_other.bucket() {
        vec![key_one, key_other]
    } else {
        vec![key_other, key_one]
    };
    assert_eq!(
        order, expected,
        "parts stream in bucket order, one at a time"
    );

    cluster.shutdown().await;
}

#[test]
fn serve_reply_maps_each_verdict() {
    let rec = WireRecord {
        key: Bytes::from_static(b"k"),
        value: None,
        ver: Hlc {
            wall_ms: 1,
            logical: 0,
            node: NodeId::from(1u64),
        },
        expires_at_ms: None,
    };
    assert!(matches!(
        serve_reply(ServeVerdict::Serve, Some(rec.clone()), 7),
        FetchServe::Found(Some(served)) if served == rec
    ));
    assert!(matches!(
        serve_reply(ServeVerdict::Miss, None, 7),
        FetchServe::Found(None)
    ));
    assert!(matches!(
        serve_reply(ServeVerdict::Stale, None, 7),
        FetchServe::Stale {
            responder_view_hash: 7
        }
    ));
    for declined in [ServeVerdict::DeclineDistrusted, ServeVerdict::DeclineCold] {
        assert!(matches!(
            serve_reply(declined, Some(rec.clone()), 7),
            FetchServe::Unavailable
        ));
    }
}

/// A responder with `shard` registered under `name`, and nothing else.
fn handler_for(name: &SmolStr, shard: Arc<dyn ShardOps>) -> ClusterRequestHandler {
    let shards: ShardRegistry = Arc::new(RwLock::new(HashMap::from([(name.clone(), shard)])));
    ClusterRequestHandler {
        shards,
        warmth: Arc::new(Warmth::default()),
        ae_part_min_bucket: ClusterConfig::default().ae_part_min_bucket,
        ae_sketch_min_bucket: ClusterConfig::default().ae_sketch_min_bucket,
        ae_sketch_cells: ClusterConfig::default().ae_sketch_cells,
        rebalance_chunk_bytes: ClusterConfig::default().rebalance_chunk_bytes_value(),
    }
}

/// The responder over every residency state a read tells apart, on an
/// equal and an unequal view hash, against its serve rule written out
/// longhand: distrust declines even a held record, a held
/// record in a resident part is served whatever the views say, a view
/// mismatch then answers stale, a cold part declines, and only a warm
/// part's miss is definitive.
#[tokio::test]
async fn the_fetch_responder_follows_its_serve_rule_over_every_residency_state() {
    use crate::store::read_cases::{case_shard, every_read_case};
    let name = SmolStr::new("serve-cases");
    for case in every_read_case() {
        let built = case_shard(&name, &case).await;
        let local_hash = built.view.view_hash();
        let handler = handler_for(&name, Arc::new(built.shard));
        for views_match in [true, false] {
            let asked_hash = if views_match {
                local_hash
            } else {
                local_hash ^ 1
            };
            let reply = handler
                .fetch(name.clone(), built.key_bytes.clone(), asked_hash)
                .await;
            let expected = if case.distrusted() {
                "unavailable"
            } else if case.served() {
                "found"
            } else if !views_match {
                "stale"
            } else if case.cold() {
                "unavailable"
            } else {
                "miss"
            };
            let got = match &reply {
                FetchServe::Unavailable => "unavailable",
                FetchServe::Found(Some(rec)) => {
                    assert_eq!(rec.key, built.key_bytes, "{case:?}");
                    assert_eq!(
                        rec.value.is_some(),
                        case.live(),
                        "the held record is served as held: {case:?}"
                    );
                    "found"
                }
                FetchServe::Found(None) => "miss",
                FetchServe::Stale {
                    responder_view_hash,
                } => {
                    assert_eq!(*responder_view_hash, local_hash, "{case:?}");
                    "stale"
                }
            };
            assert_eq!(got, expected, "{case:?} views_match={views_match}");
        }
    }
}

/// A shard whose `records_for` lets a pull land right after its read:
/// once the inner shard's records are read, the pull's record is
/// applied and `part` marked serving, as a pull applies its records and
/// then clears the part's cold mark. Every other method the fetch
/// responder does not call panics.
struct PullDuringRead {
    inner: Arc<Shard<u32, String>>,
    residency: Arc<crate::ownership::ResidencySet>,
    part: PartId,
    pulled: WireRecord,
}

impl ShardOps for PullDuringRead {
    fn apply_remote(&self, _rec: WireRecord) -> BoxFuture<'_, ()> {
        unimplemented!("the fetch responder never applies")
    }

    fn apply_remote_batch(&self, _recs: Vec<WireRecord>) -> BoxFuture<'_, ()> {
        unimplemented!("the fetch responder never applies")
    }

    fn invalidate(&self, _key: Bytes, _ver: Hlc) -> BoxFuture<'_, ()> {
        unimplemented!("the fetch responder never invalidates")
    }

    fn digests(&self) -> BoxFuture<'_, Vec<BucketDigest>> {
        unimplemented!("the fetch responder never reads digests")
    }

    fn bucket_entries(&self, _bucket: u16) -> BoxFuture<'_, Vec<KeyVersion>> {
        unimplemented!("the fetch responder never lists a bucket")
    }

    fn entries_for_buckets(
        &self,
        _buckets: Vec<u16>,
    ) -> BoxFuture<'_, crate::store::BucketEntries> {
        unimplemented!("the fetch responder never lists a bucket")
    }

    fn bucket_lens(&self, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketLen>> {
        unimplemented!("the fetch responder never counts a bucket")
    }

    fn part_digests(&self, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketPartDigests>> {
        unimplemented!("the fetch responder never reads digests")
    }

    fn entries_for_parts(
        &self,
        _parts: Vec<BucketPart>,
    ) -> BoxFuture<'_, crate::store::PartEntries> {
        unimplemented!("the fetch responder never lists a part")
    }

    fn records_for(&self, keys: Vec<Bytes>) -> BoxFuture<'_, Vec<WireRecord>> {
        Box::pin(async move {
            let read = ShardOps::records_for(self.inner.as_ref(), keys).await;
            ShardOps::apply_remote_batch(self.inner.as_ref(), vec![self.pulled.clone()]).await;
            self.residency.mark_serving(&[self.part]);
            read
        })
    }

    fn snapshot_chunks(&self) -> BoxStream<'static, Vec<WireRecord>> {
        self.inner.snapshot_chunks()
    }

    fn gc_tombstones(&self, _any_member_absent: bool) -> BoxFuture<'_, ()> {
        unimplemented!("the fetch responder never collects tombstones")
    }

    fn run_pending_tasks(&self) -> BoxFuture<'_, ()> {
        unimplemented!("the fetch responder never sweeps")
    }

    fn ownership_view_hash(&self) -> Option<u64> {
        ShardOps::ownership_view_hash(self.inner.as_ref())
    }

    fn is_cold_part(&self, part: PartId) -> bool {
        ShardOps::is_cold_part(self.inner.as_ref(), part)
    }

    fn is_unverified_part(&self, part: PartId) -> bool {
        ShardOps::is_unverified_part(self.inner.as_ref(), part)
    }
}

/// The responder reads a part's marks before its record: a pull that
/// lands its record and clears the part's cold mark after the
/// responder read a miss leaves that miss undefinitive, so the responder
/// declines, and a fetch after the pull is served the pulled record.
#[tokio::test]
async fn the_fetch_responder_reads_the_cold_mark_before_the_record() {
    use crate::store::read_cases::{Held, ReadCase, case_shard};
    let name = SmolStr::new("serve-pull-during-read");
    let built = case_shard(
        &name,
        &ReadCase {
            owns: true,
            cold_marked: true,
            unsettled: false,
            stale: false,
            unverified: false,
            releasing: false,
            held: Held::Nothing,
        },
    )
    .await;
    let pulled = WireRecord {
        key: built.key_bytes.clone(),
        value: Some(Bytes::from(
            postcard::to_stdvec(&"pulled".to_string()).expect("a string encodes"),
        )),
        ver: Hlc {
            wall_ms: crate::store::now_ms(),
            logical: 1,
            node: NodeId::from(2u64),
        },
        expires_at_ms: None,
    };
    let inner = Arc::new(built.shard);
    let handler = handler_for(
        &name,
        Arc::new(PullDuringRead {
            inner: Arc::clone(&inner),
            residency: Arc::clone(&built.residency),
            part: built.part,
            pulled: pulled.clone(),
        }),
    );
    let hash = built.view.view_hash();

    let reply = handler
        .fetch(name.clone(), built.key_bytes.clone(), hash)
        .await;
    assert!(
        matches!(reply, FetchServe::Unavailable),
        "a miss read while the part was cold is no answer"
    );
    assert!(!ShardOps::is_cold_part(inner.as_ref(), built.part));

    let reply = handler_for(&name, inner)
        .fetch(name.clone(), built.key_bytes.clone(), hash)
        .await;
    assert!(
        matches!(reply, FetchServe::Found(Some(ref rec)) if *rec == pulled),
        "the pulled record is served once it landed"
    );
}

/// `verdict::serves_peers`, what `Cache::explain` reports this node
/// answers a peer, over every residency state a read tells apart: the
/// responder's reply to a fetch sent with an equal view hash.
#[tokio::test]
async fn serves_peers_is_the_responders_answer_on_an_equal_view_hash() {
    use crate::explain::ServeVerdict;
    use crate::store::read_cases::{case_shard, every_read_case};
    let name = SmolStr::new("serves-peers-cases");
    for case in every_read_case() {
        let built = case_shard(&name, &case).await;
        let shard = Arc::new(built.shard);
        let predicted = verdict::serves_peers(
            &shard.residency_of(&built.view, built.part),
            &shard.local_record(&built.key_bytes).1,
        );
        let handler = handler_for(&name, Arc::clone(&shard) as Arc<dyn ShardOps>);
        let reply = handler
            .fetch(
                name.clone(),
                built.key_bytes.clone(),
                built.view.view_hash(),
            )
            .await;
        let answered = match reply {
            FetchServe::Found(Some(_)) => ServeVerdict::Serve,
            FetchServe::Found(None) => ServeVerdict::Miss,
            FetchServe::Stale { .. } => ServeVerdict::Stale,
            FetchServe::Unavailable => match predicted {
                ServeVerdict::DeclineDistrusted | ServeVerdict::DeclineCold => predicted,
                _ => panic!("declined where explain predicts {predicted:?}: {case:?}"),
            },
        };
        assert_eq!(answered, predicted, "{case:?}");
    }
}

/// A hit in an unverified bucket answers `Unavailable`, never the
/// record itself, as if this responder held nothing at all.
#[cfg(feature = "spill")]
#[tokio::test]
async fn cluster_request_handler_answers_unavailable_for_a_hit_in_an_unverified_bucket() {
    let name = SmolStr::new("prices");
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let node = NodeId::from(1u64);
    let (tracker, tx) =
        crate::ownership::OwnershipTracker::seed(node, &[], &HashMap::new(), &name, owners);
    let view = Arc::new(OwnershipView::compute(node, vec![node], owners));
    tx.send(Arc::clone(&view)).expect("receiver alive");
    let residency = Arc::new(crate::ownership::ResidencySet::new());
    let shard = Shard::<u32, String>::new(
        name.clone(),
        Mode::Distributed { owners },
        node,
        u64::MAX,
        None,
        None,
    )
    .with_ownership(tracker, Arc::clone(&residency));
    let shard_ops: Arc<dyn ShardOps> = Arc::new(shard);

    let key = 1u32;
    let key_bytes = Bytes::from(postcard::to_stdvec(&key).expect("test key encodes"));
    let record = WireRecord {
        key: key_bytes.clone(),
        value: Some(Bytes::from(
            postcard::to_stdvec(&"one".to_string()).expect("test value encodes"),
        )),
        ver: Hlc {
            wall_ms: 1,
            logical: 0,
            node,
        },
        expires_at_ms: None,
    };
    shard_ops.apply_remote_batch(vec![record]).await;

    let shards: ShardRegistry = Arc::new(RwLock::new(HashMap::from([(
        name.clone(),
        Arc::clone(&shard_ops),
    )])));
    let handler = ClusterRequestHandler {
        shards,
        warmth: Arc::new(Warmth::default()),
        ae_part_min_bucket: ClusterConfig::default().ae_part_min_bucket,
        ae_sketch_min_bucket: ClusterConfig::default().ae_sketch_min_bucket,
        ae_sketch_cells: ClusterConfig::default().ae_sketch_cells,
        rebalance_chunk_bytes: ClusterConfig::default().rebalance_chunk_bytes_value(),
    };
    let view_hash = handler
        .ownership_view_hash(name.clone())
        .expect("a registered distributed cache reports a view hash");

    let part = PartId::of_key(&key_bytes);
    residency.mark_cold(&[part]);
    residency.mark_unverified(&[part]);

    assert!(
        matches!(
            handler
                .fetch(name.clone(), key_bytes.clone(), view_hash)
                .await,
            FetchServe::Unavailable
        ),
        "a hit in an unverified bucket answers Unavailable, never the record itself"
    );

    residency.clear_cold(&[part]);
    residency.clear_unverified(&[part]);
    let FetchServe::Found(Some(rec)) = handler
        .fetch(name.clone(), key_bytes.clone(), view_hash)
        .await
    else {
        panic!("expected the record again once the bucket is no longer unverified");
    };
    assert_eq!(rec.key, key_bytes);
}

/// `st_serve` reads the requester's ids at the matching view's
/// granularity for the cold check too: a cold part declines the pull,
/// a warm one in the same bucket does not.
#[tokio::test]
async fn cluster_request_handler_st_serve_declines_a_pull_naming_a_cold_part() {
    let name = SmolStr::new("prices");
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let node = NodeId::from(1u64);
    let (tracker, _tx) =
        crate::ownership::OwnershipTracker::seed(node, &[], &HashMap::new(), &name, owners);
    let view = tracker.current();
    assert_eq!(
        view.granularity(),
        Granularity::Part,
        "a lone current node ranks parts"
    );
    let residency = Arc::new(crate::ownership::ResidencySet::new());
    let shard_ops: Arc<dyn ShardOps> = Arc::new(
        Shard::<u32, String>::new(
            name.clone(),
            Mode::Distributed { owners },
            node,
            u64::MAX,
            None,
            None,
        )
        .with_ownership(tracker, Arc::clone(&residency)),
    );
    let shards: ShardRegistry = Arc::new(RwLock::new(HashMap::from([(name.clone(), shard_ops)])));
    let handler = ClusterRequestHandler {
        shards,
        warmth: Arc::new(Warmth::default()),
        ae_part_min_bucket: ClusterConfig::default().ae_part_min_bucket,
        ae_sketch_min_bucket: ClusterConfig::default().ae_sketch_min_bucket,
        ae_sketch_cells: ClusterConfig::default().ae_sketch_cells,
        rebalance_chunk_bytes: ClusterConfig::default().rebalance_chunk_bytes_value(),
    };
    let cold = PartId::new(9, 1);
    let warm = PartId::new(9, 2);
    residency.mark_cold(&[cold]);
    assert!(matches!(
        handler
            .st_serve(name.clone(), vec![warm.raw(), cold.raw()], view.view_hash())
            .await,
        StServe::Cold
    ));
    let StServe::Stream { order, parts, .. } = handler
        .st_serve(name.clone(), vec![warm.raw()], view.view_hash())
        .await
    else {
        panic!("a warm part donates");
    };
    assert_eq!((order, parts), (vec![warm.raw()], 1));
    assert!(matches!(
        handler
            .st_serve(SmolStr::new("unknown"), vec![warm.raw()], view.view_hash())
            .await,
        StServe::Stale {
            responder_view_hash: 0
        }
    ));
}

/// A lone `Mode::Distributed` owner of every part at `granularity`: its
/// shard, residency set and view hash.
fn lone_donor(
    name: &SmolStr,
    granularity: Granularity,
) -> (Arc<dyn ShardOps>, Arc<crate::ownership::ResidencySet>, u64) {
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let node = NodeId::from(1u64);
    let (tracker, tx) =
        crate::ownership::OwnershipTracker::seed(node, &[], &HashMap::new(), name, owners);
    let view = Arc::new(crate::ownership::OwnershipView::compute_at(
        node,
        vec![node],
        owners,
        granularity,
    ));
    tx.send(Arc::clone(&view)).expect("receiver alive");
    let residency = Arc::new(crate::ownership::ResidencySet::new());
    let shard: Arc<dyn ShardOps> = Arc::new(
        Shard::<u32, String>::new(
            name.clone(),
            Mode::Distributed { owners },
            node,
            u64::MAX,
            None,
            None,
        )
        .with_ownership(tracker, Arc::clone(&residency)),
    );
    (shard, residency, view.view_hash())
}

/// One part and, per granularity, the wire id holding it and another id.
fn a_part_and_two_ids() -> (PartId, [(Granularity, [u16; 2]); 2]) {
    let part = PartId::new(9, 1);
    (
        part,
        [
            (Granularity::Part, [part.raw(), PartId::new(9, 2).raw()]),
            (Granularity::Bucket, [9, 10]),
        ],
    )
}

/// The stream's `holds_back` reads the residency set at the time of each
/// call, at the granularity the stream is decided at: a part that turns cold
/// after the answer is built names its own id, and no other.
#[tokio::test]
async fn cluster_request_handler_st_serve_reports_an_id_that_turns_cold_after_the_answer() {
    let name = SmolStr::new("prices");
    let (turns, cases) = a_part_and_two_ids();
    for (granularity, ids) in cases {
        let (shard, residency, view_hash) = lone_donor(&name, granularity);
        let StServe::Stream { holds_back, .. } = handler_for(&name, shard)
            .st_serve(name.clone(), ids.to_vec(), view_hash)
            .await
        else {
            panic!("warm parts donate at {granularity:?}");
        };
        assert_eq!(ids.map(&holds_back), [false, false], "{granularity:?}");

        residency.mark_cold(&[turns]);
        assert_eq!(ids.map(&holds_back), [true, false], "{granularity:?}");
    }
}

/// A part that drops a damaged record after the answer is built stays named
/// once a pull has cleared its cold mark: the stream can have read the part
/// without the dropped key. A drop pulled back ahead of the answer names
/// nothing.
#[cfg(feature = "spill")]
#[tokio::test]
async fn cluster_request_handler_st_serve_reports_an_id_that_dropped_a_damaged_record_and_pulled_it_back()
 {
    let name = SmolStr::new("prices");
    let (drops, cases) = a_part_and_two_ids();
    for (granularity, ids) in cases {
        let (shard, residency, view_hash) = lone_donor(&name, granularity);
        residency.mark_damaged(drops);
        residency.mark_serving(&[drops]);
        let StServe::Stream { holds_back, .. } = handler_for(&name, Arc::clone(&shard))
            .st_serve(name.clone(), ids.to_vec(), view_hash)
            .await
        else {
            panic!("a part pulled back donates at {granularity:?}");
        };
        assert_eq!(ids.map(&holds_back), [false, false], "{granularity:?}");

        residency.mark_damaged(drops);
        residency.mark_serving(&[drops]);
        assert!(!shard.is_cold_part(drops), "the pull cleared the cold mark");
        assert_eq!(ids.map(&holds_back), [true, false], "{granularity:?}");

        let StServe::Stream { holds_back, .. } = handler_for(&name, shard)
            .st_serve(name.clone(), ids.to_vec(), view_hash)
            .await
        else {
            panic!("a stream built after the pull donates at {granularity:?}");
        };
        assert_eq!(ids.map(&holds_back), [false, false], "{granularity:?}");
    }
}

/// A spilled key the donor cannot read is left out of the stream and its id
/// is held back, and no other id is. The entry stays spilled and its part
/// warm, and a stream after the disk reads again carries the key and holds
/// nothing back.
#[cfg(all(feature = "spill", not(feature = "sim")))]
#[tokio::test]
#[allow(clippy::too_many_lines, reason = "one walk-through per granularity")]
async fn cluster_request_handler_st_serve_holds_back_a_spilled_key_it_cannot_read() {
    use crate::SpillConfig;
    use crate::explain::LocalRecord;

    let name = SmolStr::new("prices");
    let owners = std::num::NonZeroU8::new(2).expect("nonzero");
    let node = NodeId::from(1u64);
    let key_bytes = |key: u32| Bytes::from(postcard::to_stdvec(&key).expect("test key encodes"));
    for (granularity, keyless) in [
        (Granularity::Part, false),
        (Granularity::Bucket, false),
        (Granularity::Part, true),
        (Granularity::Bucket, true),
    ] {
        let dir = std::env::temp_dir().join(format!(
            "sundog-cluster-st-serve-unreadable-{granularity:?}-{keyless}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let (tracker, tx) =
            crate::ownership::OwnershipTracker::seed(node, &[], &HashMap::new(), &name, owners);
        let view = Arc::new(crate::ownership::OwnershipView::compute_at(
            node,
            vec![node],
            owners,
            granularity,
        ));
        tx.send(Arc::clone(&view)).expect("receiver alive");
        let shard = Arc::new(
            Shard::<u32, String>::new(
                name.clone(),
                Mode::Distributed { owners },
                node,
                1,
                None,
                None,
            )
            .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new()))
            .with_spill(
                &SpillConfig::new(&dir, 1 << 20)
                    .region_bytes(4096)
                    .fingerprint_index(keyless),
            )
            .expect("tier opens"),
        );
        let keys = [1u32, 2];
        for key in keys {
            shard
                .insert(key, format!("value {key}"))
                .await
                .expect("insert");
        }
        let held_spilled = |key: u32| {
            matches!(
                shard.local_record(&key_bytes(key)).1,
                LocalRecord::Live { spilled: true, .. }
            )
        };
        wait_until(
            std::time::Duration::from_secs(10),
            "one key spills and no hand-off is pending",
            async || {
                shard.debug_pending_spill_weight() == 0
                    && keys.into_iter().filter(|&key| held_spilled(key)).count() == 1
            },
        )
        .await;
        let spilled = if held_spilled(1) { 1 } else { 2 };
        let resident = 3 - spilled;
        let spilled_part = PartId::of_key(&key_bytes(spilled));
        let ids: Vec<u16> = keys
            .iter()
            .map(|&key| {
                let part = PartId::of_key(&key_bytes(key));
                match granularity {
                    Granularity::Part => part.raw(),
                    Granularity::Bucket => part.bucket(),
                }
            })
            .collect();
        let unread_id = match granularity {
            Granularity::Part => spilled_part.raw(),
            Granularity::Bucket => spilled_part.bucket(),
        };
        let handler = handler_for(&name, Arc::clone(&shard) as Arc<dyn ShardOps>);

        shard.debug_fail_spill_reads(true);
        let StServe::Stream {
            chunks,
            order,
            holds_back,
            ..
        } = handler
            .st_serve(name.clone(), ids.clone(), view.view_hash())
            .await
        else {
            panic!("a warm owner donates at {granularity:?}");
        };
        let streamed: Vec<Bytes> = chunks
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flat_map(|(_, records)| records)
            .map(|rec| rec.key)
            .collect();
        assert_eq!(streamed, vec![key_bytes(resident)], "{granularity:?}");
        for &id in &order {
            assert_eq!(
                holds_back(id),
                id == unread_id,
                "id {id} at {granularity:?}"
            );
        }
        // With no key in memory, only a read that works names the key.
        assert_eq!(held_spilled(spilled), !keyless, "{granularity:?}");
        assert!(!shard.is_cold_part(spilled_part), "{granularity:?}");

        shard.debug_fail_spill_reads(false);
        assert!(held_spilled(spilled), "{granularity:?}");
        let StServe::Stream {
            chunks, holds_back, ..
        } = handler.st_serve(name.clone(), ids, view.view_hash()).await
        else {
            panic!("a warm owner donates at {granularity:?}");
        };
        let mut streamed: Vec<Bytes> = chunks
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flat_map(|(_, records)| records)
            .map(|rec| rec.key)
            .collect();
        streamed.sort();
        assert_eq!(streamed, keys.map(key_bytes).to_vec(), "{granularity:?}");
        for &id in &order {
            assert!(!holds_back(id), "id {id} at {granularity:?}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// An id is held back when a read of it left a key unread, or one of its
/// parts has turned cold.
#[test]
fn holds_back_names_an_unread_id_or_one_with_a_turned_cold_part() {
    let [first, second] = [PartId::new(9, 1), PartId::new(9, 2)];
    let never = |_: PartId| false;
    assert!(!holds_back(false, [first, second], never));
    assert!(holds_back(true, [first, second], never));
    assert!(holds_back(true, [], never));
    assert!(holds_back(false, [first, second], |part| part == second));
    assert!(!holds_back(false, [first], |part| part == second));
    assert!(!holds_back(false, [], |_| true));
}

#[test]
fn unread_ids_holds_only_ids_noted_with_a_key_and_clones_share_them() {
    let ids = UnreadIds::default();
    let shared = ids.clone();
    assert!(!ids.note(7, &[]));
    assert!(!ids.contains(7));
    assert!(ids.note(7, &[Bytes::from_static(b"key")]));
    assert!(shared.contains(7));
    assert!(!shared.contains(8));
    assert!(!shared.note(7, &[]));
    assert!(ids.contains(7), "an empty read takes no id back");
}

#[test]
fn unread_ids_marks_the_ids_whose_listing_lacks_a_key() {
    let ids = UnreadIds::default();
    let shared = ids.clone();
    ids.mark([]);
    assert!(!ids.contains(3));
    shared.mark([3, 4]);
    assert!(ids.contains(3));
    assert!(ids.contains(4));
    assert!(!ids.contains(5));
}

/// `records_for_fetch`'s default body is `records_for` with no unreadable
/// keys.
#[tokio::test]
async fn records_for_fetch_defaults_to_records_for() {
    use crate::store::read_cases::{Held, ReadCase, case_shard};
    let built = case_shard(
        "default-fetch-read",
        &ReadCase {
            owns: true,
            cold_marked: false,
            unsettled: false,
            stale: false,
            unverified: false,
            releasing: false,
            held: Held::Live,
        },
    )
    .await;
    let inner = Arc::new(built.shard);
    let wrapper = PullDuringRead {
        inner: Arc::clone(&inner),
        residency: built.residency,
        part: built.part,
        pulled: WireRecord {
            key: Bytes::from_static(b"other"),
            value: None,
            ver: Hlc {
                wall_ms: crate::store::now_ms(),
                logical: 0,
                node: NodeId::from(2u64),
            },
            expires_at_ms: None,
        },
    };
    let (records, unreadable) = wrapper
        .records_for_fetch(vec![built.key_bytes.clone()])
        .await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, built.key_bytes);
    assert_eq!(unreadable, Vec::<Bytes>::new());
}

#[tokio::test]
async fn the_handler_passes_a_batch_requests_budget_to_the_read() {
    let cluster = solo_cluster("cluster-it-fetch-many-budget").await;
    let cache = cluster
        .cache::<u32, String>("users")
        .mode(Mode::distributed())
        .open()
        .await
        .expect("open succeeds");
    cache
        .insert_many((0..20).map(|key| (key, key.to_string())))
        .await
        .expect("insert");
    let handler = ClusterRequestHandler {
        shards: cluster.shards(),
        warmth: Arc::clone(&cluster.inner.warmth),
        ae_part_min_bucket: cluster.config().ae_part_min_bucket,
        ae_sketch_min_bucket: cluster.config().ae_sketch_min_bucket,
        ae_sketch_cells: cluster.config().ae_sketch_cells,
        rebalance_chunk_bytes: cluster.config().rebalance_chunk_bytes_value(),
    };
    let name = SmolStr::new("users");
    let view_hash = handler
        .ownership_view_hash(name.clone())
        .expect("a distributed cache has a view");
    let keys: Vec<Bytes> = (0..20u32)
        .map(|key| Bytes::from(postcard::to_stdvec(&key).expect("test key encodes")))
        .collect();

    let served = handler
        .fetch_many(name, keys, view_hash, std::time::Duration::ZERO)
        .await;
    let crate::net::FetchManyServe::Answered(reply) = served else {
        panic!("the cache is open: {served:?}");
    };
    assert_eq!(reply.answered, 8, "no time past the first run");
    assert_eq!(reply.found.len(), 8);

    cluster.shutdown().await;
}

#[test]
fn holds_back_snapshot_names_any_unread_key() {
    assert!(!holds_back_snapshot(0));
    assert!(holds_back_snapshot(1));
    assert!(holds_back_snapshot(usize::MAX));
}

/// The record count a snapshot serve streams, and whether it is held back.
async fn drain_snapshot(handler: &ClusterRequestHandler, cache: &SmolStr) -> (usize, bool) {
    let SnapshotServe { chunks, holds_back } = handler.snapshot_serve(cache.clone());
    let records = chunks.map(|chunk| chunk.len()).collect::<Vec<_>>().await;
    (records.iter().sum(), holds_back())
}

/// A shard that keeps `ShardOps::snapshot_chunks_noting` at its default
/// streams what `snapshot_chunks` does and leaves the count untouched, so its
/// snapshot is never held back.
#[tokio::test]
async fn a_shard_on_the_default_snapshot_noting_is_never_held_back() {
    let name = SmolStr::new("default-noting");
    let inner = Arc::new(Shard::<u32, String>::new(
        name.clone(),
        Mode::Replicated,
        NodeId::from(1),
        u64::MAX,
        None,
        None,
    ));
    inner.insert(1, "one".to_string()).await.expect("insert");
    let shard = PullDuringRead {
        inner,
        residency: Arc::new(crate::ownership::ResidencySet::new()),
        part: part_of_u32(1),
        pulled: WireRecord {
            key: Bytes::from_static(b"unused"),
            value: None,
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: NodeId::from(1),
            },
            expires_at_ms: None,
        },
    };
    let unread = Arc::new(std::sync::atomic::AtomicUsize::new(7));
    let chunks: Vec<Vec<WireRecord>> = shard
        .snapshot_chunks_noting(Arc::clone(&unread))
        .collect()
        .await;
    assert_eq!(chunks.iter().map(Vec::len).sum::<usize>(), 1);
    assert_eq!(unread.load(std::sync::atomic::Ordering::Relaxed), 7);

    let handler = handler_for(&name, Arc::new(shard));
    assert_eq!(drain_snapshot(&handler, &name).await, (1, false));
}

#[cfg(all(feature = "spill", not(feature = "sim")))]
#[tokio::test]
async fn the_snapshot_handler_holds_back_for_a_spilled_key_it_cannot_read() {
    use crate::SpillConfig;

    let name = SmolStr::new("snapshot-unread");
    let dir = std::env::temp_dir().join(format!(
        "sundog-handler-snapshot-unread-{}-{}",
        std::process::id(),
        crate::store::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let shard = Arc::new(
        Shard::<u32, String>::new(
            name.clone(),
            Mode::Replicated,
            NodeId::from(1),
            1,
            None,
            None,
        )
        .with_spill(&SpillConfig::new(&dir, 1 << 20).region_bytes(4096))
        .expect("tier opens"),
    );
    for key in [1, 2] {
        shard
            .insert(key, format!("value {key}"))
            .await
            .expect("insert");
    }
    wait_until(
        Duration::from_secs(10),
        "one of the two keys spills",
        async || {
            shard.debug_pending_spill_weight() == 0
                && [1u32, 2]
                    .iter()
                    .filter(|&&key| shard.get_sync(&key).is_none())
                    .count()
                    == 1
        },
    )
    .await;
    let handler = handler_for(&name, Arc::clone(&shard) as Arc<dyn ShardOps>);

    shard.debug_fail_spill_reads(true);
    assert_eq!(drain_snapshot(&handler, &name).await, (1, true));

    shard.debug_fail_spill_reads(false);
    assert_eq!(drain_snapshot(&handler, &name).await, (2, false));

    assert_eq!(
        drain_snapshot(&handler, &SmolStr::new("unknown")).await,
        (0, false)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(all(feature = "spill", not(feature = "sim")))]
#[tokio::test]
async fn records_for_hashes_reaches_a_shard_that_reads_the_record_off_disk() {
    let dir = std::env::temp_dir().join(format!("sundog-hashes-cold-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = crate::SpillConfig::new(&dir, 1 << 20)
        .region_bytes(4096)
        .fingerprint_index(true);
    let name = SmolStr::new("hashes-cold");
    let shard = crate::store::Shard::<u32, String>::new(
        name.clone(),
        Mode::Replicated,
        NodeId::from(1u64),
        0,
        None,
        None,
    )
    .with_spill(&cfg)
    .expect("tier opens");
    let shard = Arc::new(shard);
    // Two keys of one bucket, both on disk: an answer made by listing the
    // bucket reads the other key's record too.
    let bucket = bucket_of_u32(1);
    let other = (2..u32::MAX)
        .find(|&key| bucket_of_u32(key) == bucket)
        .expect("a second key of the bucket");
    for stored in [1, other] {
        shard
            .insert(stored, format!("value {stored}"))
            .await
            .expect("insert");
    }
    let key = Bytes::from(postcard::to_stdvec(&1u32).expect("test key encodes"));
    let hash = xxhash_rust::xxh3::xxh3_64(&key);
    tokio::time::timeout(Duration::from_secs(10), async {
        while shard.debug_pending_spill_weight() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the keys spill");
    assert_eq!(shard.get_sync(&1), None, "no value in RAM");
    assert_eq!(shard.get_sync(&other), None, "no value in RAM");
    let handler = handler_for(&name, Arc::clone(&shard) as Arc<dyn ShardOps>);
    let before = shard.debug_spill_read_calls();

    let records = handler
        .records_for_hashes(name.clone(), bucket, vec![hash])
        .await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key, key);
    assert_eq!(
        shard.debug_spill_read_calls() - before,
        1,
        "one row is read"
    );
    let unknown = handler
        .records_for_hashes(SmolStr::new("nowhere"), bucket, vec![hash])
        .await;
    assert_eq!(unknown, Vec::<WireRecord>::new());
    let _ = std::fs::remove_dir_all(&dir);
}
