//! A `Mode::Distributed` write a non-owner forwards and the owners refuse for clock skew.

use super::*;

/// How far the writer's clock runs ahead of the owners'. The window an owner
/// refuses a stamp in, `LEAD_MS - SKEW_MS`, is ten seconds, so a forward that
/// a loaded runner delivers seconds late still arrives inside it and is held
/// rather than applied at once.
pub(super) const LEAD_MS: u64 = 11_000;

/// The owners' `max_clock_skew`: a stamp `LEAD_MS` ahead is `LEAD_MS - SKEW_MS`
/// past the bound.
const SKEW_MS: u64 = 1_000;

/// How long a test waits for the owners to apply a write they refused at
/// first: past the refusal window, with room for a late delivery.
const CONVERGE_BUDGET: Duration = Duration::from_secs(30);

/// Three `Mode::Distributed` nodes whose `max_clock_skew` is `SKEW_MS`, the
/// first two owners of every key the third, the writer, does not own. Each
/// node's clock runs a set number of milliseconds ahead of the system's.
pub(super) struct SkewRig<V = String>
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub(super) nodes: [Cluster; 3],
    /// The first two nodes' caches, the owners of every key `writer` does not own.
    pub(super) owners: [Cache<u32, V>; 2],
    /// The third node's cache, the writer.
    pub(super) writer: Cache<u32, V>,
}

impl SkewRig {
    /// The writer's clock `LEAD_MS` ahead of the owners', and a writer that
    /// retains nothing it forwards, so no resend delivers what a hold is
    /// there to deliver.
    ///
    /// Its views are steady ([`steady_config`]): a test that sends one
    /// forward, or closes one owner, loses it when a peer the failure detector
    /// marks down for a moment leaves the sender's peer table or the
    /// receiver's view.
    pub(super) async fn open(name: &'static str) -> Self {
        let rig = Self::open_on(
            name,
            [0, 0, LEAD_MS],
            steady_config(),
            steady_config().tombstone_ttl,
            None,
        )
        .await;
        rig.writer.shard.set_forward_ledger_caps(0, 0);
        rig
    }

    /// Each node's clock `leads` milliseconds ahead of the system's, in node
    /// order, and a tombstone TTL that outlives every test, so no record ages
    /// out under one. The views are steady, as [`SkewRig::open`]'s are.
    pub(super) async fn open_leading(name: &'static str, leads: [u64; 3]) -> Self {
        Self::open_on(name, leads, steady_config(), LONG_TTL, None).await
    }

    /// [`SkewRig::open_leading`] whose failure detector marks a crashed node
    /// down within seconds.
    pub(super) async fn open_crashable(name: &'static str, leads: [u64; 3]) -> Self {
        Self::open_on(name, leads, loopback_config(), LONG_TTL, None).await
    }
}

/// A tombstone TTL that outlives every test.
pub(super) const LONG_TTL: Duration = Duration::from_secs(600);

impl<V> SkewRig<V>
where
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Opens the three nodes on `base`, with `tombstone_ttl`, `resolver` if
    /// one is named, and each node's clock `leads` milliseconds ahead.
    pub(super) async fn open_on(
        name: &'static str,
        leads: [u64; 3],
        base: ClusterConfig,
        tombstone_ttl: Duration,
        resolver: Option<Arc<dyn ConflictResolver>>,
    ) -> Self {
        let config = || {
            base.clone().with(|c| {
                c.max_clock_skew = Some(Duration::from_millis(SKEW_MS));
                c.tombstone_ttl = tombstone_ttl;
            })
        };
        let with_rule = |builder: CacheBuilder<u32, V>| match &resolver {
            Some(resolver) => builder.resolver(Arc::clone(resolver)),
            None => builder,
        };
        let clock =
            |lead: u64| -> Arc<dyn Fn() -> u64 + Send + Sync> { Arc::new(move || now_ms() + lead) };
        let a = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(config())
            .build()
            .await
            .expect("a builds");
        let cache_a = with_rule(a.cache::<u32, V>(name).mode(Mode::distributed()))
            .clock(clock(leads[0]))
            .open()
            .await
            .expect("a opens");
        let b = Cluster::builder(name)
            .seeds([a.local_gossip_addr()])
            .config(config())
            .build()
            .await
            .expect("b builds");
        wait_for_peer_count(&b, 1).await;
        let cache_b = with_rule(b.cache::<u32, V>(name).mode(Mode::distributed()))
            .clock(clock(leads[1]))
            .open()
            .await
            .expect("b opens");
        let c = Cluster::builder(name)
            .seeds([a.local_gossip_addr()])
            .config(config())
            .build()
            .await
            .expect("c builds");
        wait_for_peer_count(&c, 2).await;
        let cache_c = with_rule(c.cache::<u32, V>(name).mode(Mode::distributed()))
            .clock(clock(leads[2]))
            .open()
            .await
            .expect("c opens");
        wait_for_peer_count(&a, 2).await;
        wait_for_peer_count(&b, 2).await;
        wait_until(
            Duration::from_secs(30),
            "every node's ownership view ranks all three nodes",
            async || {
                [&cache_a, &cache_b, &cache_c].iter().all(|cache| {
                    cache
                        .shard
                        .ownership_view()
                        .is_none_or(|view| view.eligible().len() == 3)
                })
            },
        )
        .await;
        Self {
            nodes: [a, b, c],
            owners: [cache_a, cache_b],
            writer: cache_c,
        }
    }

    /// `count` keys the writer does not own, each owned by the other two nodes.
    pub(super) fn keys_the_writer_does_not_own(&self, count: usize) -> Vec<u32> {
        let writer = self.nodes[2].node_id();
        let keys: Vec<u32> = (0..10_000u32)
            .filter(|key| !self.writer.owners_of(key).contains(&writer))
            .take(count)
            .collect();
        assert_eq!(keys.len(), count, "enough keys the writer does not own");
        keys
    }

    pub(super) async fn shutdown(self) {
        let Self {
            nodes: [a, b, c],
            owners: [cache_a, cache_b],
            writer,
        } = self;
        writer.close().await;
        cache_b.close().await;
        cache_a.close().await;
        c.shutdown().await;
        b.shutdown().await;
        a.shutdown().await;
    }
}

impl SkewRig {
    async fn owners_read(&self, key: u32) -> [Option<String>; 2] {
        [
            self.owners[0].get(&key).await,
            self.owners[1].get(&key).await,
        ]
    }

    /// Waits until both owners read `expected` for `key`, a wait that may
    /// span the whole refusal window.
    pub(super) async fn owners_converge_on(&self, key: u32, expected: Option<&str>) {
        wait_until(
            CONVERGE_BUDGET,
            "both owners read the forwarded write once their clocks are within the bound",
            async || {
                self.owners_read(key)
                    .await
                    .iter()
                    .all(|read| read.as_deref() == expected)
            },
        )
        .await;
    }
}

/// The writer stores none of a forward, so an owner that refuses its stamp
/// for skew holds the record and applies it once its clock is within the
/// bound, about `LEAD_MS - SKEW_MS` after the write.
#[tokio::test]
async fn a_forwarded_write_refused_for_clock_skew_reaches_its_owners_once_their_clocks_come_within_the_bound()
 {
    let rig = SkewRig::open("cache-it-forward-skew-insert").await;
    let key = rig.keys_the_writer_does_not_own(1)[0];

    rig.writer
        .insert(key, "skewed".into())
        .await
        .expect("insert returns Ok");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        rig.owners_read(key).await,
        [None, None],
        "the owners refuse the stamp while it is past their bound"
    );
    rig.owners_converge_on(key, Some("skewed")).await;
    rig.shutdown().await;
}

/// A remove the owners refuse for skew is held and applied: the key stays
/// readable until the owners' clocks come within the bound, then goes, and
/// does not come back.
#[tokio::test]
async fn a_forwarded_remove_refused_for_clock_skew_still_deletes_on_the_owners() {
    let rig = SkewRig::open("cache-it-forward-skew-remove").await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    rig.owners[0]
        .insert(key, "seeded".into())
        .await
        .expect("an owner inserts");
    rig.owners_converge_on(key, Some("seeded")).await;

    rig.writer.remove(&key).await.expect("remove returns Ok");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        rig.owners_read(key).await,
        [Some("seeded".into()), Some("seeded".into())],
        "the delete waits for the owners' clocks"
    );
    rig.owners_converge_on(key, None).await;
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(
        rig.owners_read(key).await,
        [None, None],
        "the deleted key stays deleted"
    );
    rig.shutdown().await;
}

/// The batch paths forward through `forward_prepared`; every key of an
/// `insert_many`, then of a `remove_many`, lands on both owners.
#[tokio::test]
async fn forwarded_batches_refused_for_clock_skew_reach_their_owners() {
    let rig = SkewRig::open("cache-it-forward-skew-batch").await;
    let keys = rig.keys_the_writer_does_not_own(20);

    rig.writer
        .insert_many(keys.iter().map(|&key| (key, format!("v{key}"))))
        .await
        .expect("insert_many returns Ok");
    for &key in &keys {
        rig.owners_converge_on(key, Some(&format!("v{key}"))).await;
    }

    // The batch's tombstones are stamped after the inserts, so they win.
    rig.writer
        .remove_many(keys.iter().copied())
        .await
        .expect("remove_many returns Ok");
    for &key in &keys {
        rig.owners_converge_on(key, None).await;
    }
    rig.shutdown().await;
}

/// A resend drained from the queue goes to the key's owners as a forward does.
/// The writer stores none of it, so nothing but that send delivers it.
#[tokio::test]
async fn a_resend_drained_by_the_fan_out_reaches_the_owners() {
    use crate::cluster::fan_out::fan_out_batch;
    use crate::store::FanOutItem;

    let name = "cache-it-forward-skew-resend";
    let rig = SkewRig::open_leading(name, [0, 0, 0]).await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let mut rec = test_record(key, "resent", rig.nodes[2].node_id());
    rec.ver.wall_ms = now_ms();

    fan_out_batch(
        &rig.writer.shard,
        &rig.nodes[2],
        &SmolStr::new(name),
        Mode::distributed(),
        vec![FanOutItem::Resend(rec)],
    )
    .await;

    rig.owners_converge_on(key, Some("resent")).await;
    rig.shutdown().await;
}

/// A forward queued before this node owned its part, and drained after, is
/// applied here by the fan-out. Its stamp is the writer's, so this node's
/// clock can refuse it: it is held, like one that arrives in a frame.
#[tokio::test]
async fn a_forward_drained_by_its_new_owner_is_held_when_its_stamp_is_refused() {
    use crate::cluster::fan_out::fan_out_batch;
    use crate::ownership::{OwnershipTracker, ResidencySet};
    use crate::store::FanOutItem;

    let name = "cache-it-forward-skew-drain";
    let cluster = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("cluster builds");
    let (tracker, _tx) = OwnershipTracker::seed(
        cluster.node_id(),
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(name),
        NonZeroU8::new(2).expect("nonzero"),
    );
    let shard = Shard::<u32, String>::new(
        SmolStr::new(name),
        Mode::distributed(),
        cluster.node_id(),
        u64::MAX,
        None,
        None,
    )
    .with_max_clock_skew(Some(Duration::from_millis(SKEW_MS)))
    .with_ownership(tracker, Arc::new(ResidencySet::new()));
    let mut rec = test_record(1, "drained", NodeId::from(77));
    rec.ver.wall_ms = now_ms() + 3_600_000;

    fan_out_batch(
        &shard,
        &cluster,
        &SmolStr::new(name),
        Mode::distributed(),
        vec![FanOutItem::Forward(rec)],
    )
    .await;

    assert_eq!(shard.get(&1).await, None, "the stamp is past the bound");
    assert_eq!(shard.skew_held().0, 1, "held, not dropped");
    cluster.shutdown().await;
}

/// A forward drained with a local write of the same key still applies on the
/// node that now owns the part: the local write is in its engine, the
/// forward is not, and the co-owners take both as records this node kept.
/// Here the forward's stamp is refused, so it is held.
#[tokio::test]
async fn a_forward_drained_with_a_local_write_of_its_key_applies_too() {
    use crate::cluster::fan_out::fan_out_batch;
    use crate::ownership::{OwnershipTracker, ResidencySet};
    use crate::store::FanOutItem;

    let name = "cache-it-forward-skew-drain-same-key";
    let cluster = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("cluster builds");
    let (tracker, _tx) = OwnershipTracker::seed(
        cluster.node_id(),
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(name),
        NonZeroU8::new(2).expect("nonzero"),
    );
    let shard = Shard::<u32, String>::new(
        SmolStr::new(name),
        Mode::distributed(),
        cluster.node_id(),
        u64::MAX,
        None,
        None,
    )
    .with_max_clock_skew(Some(Duration::from_millis(SKEW_MS)))
    .with_ownership(tracker, Arc::new(ResidencySet::new()));
    shard
        .insert(1, "local".into())
        .await
        .expect("the owner writes");
    let mut items = shard.fan_out_queue().drain();
    assert!(matches!(items.as_slice(), [FanOutItem::Applied(1, _)]));
    let mut rec = test_record(1, "forwarded", NodeId::from(77));
    rec.ver.wall_ms = now_ms() + 3_600_000;
    items.push(FanOutItem::Forward(rec));

    fan_out_batch(
        &shard,
        &cluster,
        &SmolStr::new(name),
        Mode::distributed(),
        items,
    )
    .await;

    assert_eq!(shard.get(&1).await.as_deref(), Some("local"));
    assert_eq!(
        shard.skew_held().0,
        1,
        "the forward applied here, and its refused stamp is held"
    );
    cluster.shutdown().await;
}

/// An owner's own write reaches its co-owners as a `ForwardBatch` too. A
/// co-owner that refuses its stamp for skew does not hold it: the owner kept
/// the record, and anti-entropy offers it again until the clocks agree.
#[tokio::test]
async fn an_owners_write_refused_for_clock_skew_is_not_held_and_anti_entropy_delivers_it() {
    let rig = SkewRig::open("cache-it-forward-skew-owner-write").await;
    let writer = rig.nodes[2].node_id();
    let key = (0..10_000u32)
        .find(|key| rig.writer.owners_of(key).contains(&writer))
        .expect("some key is owned by the fast node");
    let co_owners: Vec<&Cache<u32, String>> = [0, 1]
        .into_iter()
        .filter(|&n| rig.writer.owners_of(&key).contains(&rig.nodes[n].node_id()))
        .map(|n| &rig.owners[n])
        .collect();
    assert!(!co_owners.is_empty(), "the fast node has a co-owner");

    rig.writer
        .insert(key, "owner-write".into())
        .await
        .expect("the fast owner inserts");
    tokio::time::sleep(Duration::from_millis(500)).await;
    for cache in &co_owners {
        assert_eq!(cache.get(&key).await, None, "refused for skew");
        assert_eq!(
            cache.shard.skew_held(),
            (0, 0),
            "the writer is an owner, so nothing is held for it"
        );
    }
    wait_until(
        CONVERGE_BUDGET,
        "anti-entropy delivers the owner's write once the clocks are within the bound",
        async || {
            let mut all = true;
            for cache in &co_owners {
                all &= cache.get(&key).await.as_deref() == Some("owner-write");
            }
            all
        },
    )
    .await;
    rig.shutdown().await;
}

impl SkewRig {
    /// Sends the writer's `ForwardBatch` of one skewed record for `key` to
    /// owner `to` (0 or 1), under `view_hash`, at `hops`.
    async fn send_skewed_forward(
        &self,
        to: usize,
        key: u32,
        value: &str,
        view_hash: u64,
        hops: u8,
    ) {
        self.relay_skewed_forward(2, to, key, value, view_hash, hops)
            .await;
    }

    /// Sends from node `from` a `ForwardBatch` of one record for `key` the
    /// writer stamped skewed, to owner `to` (0 or 1), under `view_hash`, at
    /// `hops`.
    async fn relay_skewed_forward(
        &self,
        from: usize,
        to: usize,
        key: u32,
        value: &str,
        view_hash: u64,
        hops: u8,
    ) {
        use crate::net::OutFrame;
        use crate::wire::Msg;

        let writer = self.nodes[2].node_id();
        let mut rec = test_record(key, value, writer);
        rec.ver.wall_ms = now_ms() + LEAD_MS;
        let frame = OutFrame::new(Msg::ForwardBatch {
            cache: SmolStr::new(self.writer.shard.name()),
            view_hash,
            hops,
            recs: vec![rec],
        })
        .expect("encodes");
        self.nodes[from]
            .mesh()
            .clone()
            .send_frames_awaiting(self.nodes[to].node_id(), vec![frame])
            .await;
    }

    /// A key owned by the writer and owner `owner` (0 or 1).
    fn key_the_writer_owns_with(&self, owner: usize) -> u32 {
        let (writer, owner) = (self.nodes[2].node_id(), self.nodes[owner].node_id());
        (0..10_000u32)
            .find(|key| {
                let owners = self.writer.owners_of(key);
                owners.contains(&writer) && owners.contains(&owner)
            })
            .expect("a key the writer owns with the owner")
    }

    async fn wait_held(&self, owner: usize, held: usize) {
        wait_until(
            Duration::from_secs(10),
            "the owner holds the skewed forward",
            async || self.owners[owner].shard.skew_held().0 == held,
        )
        .await;
    }
}

/// Closing an owner hands what it holds to the other owner, which holds it
/// in turn and applies it when its own clock allows. The record reached only
/// the closing owner, so without the hand-off it is gone.
#[tokio::test]
async fn closing_an_owner_hands_its_held_forwards_to_the_other_owner() {
    let rig = SkewRig::open("cache-it-forward-skew-close").await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let hash = rig.owners[0]
        .shard
        .ownership_view_hash()
        .expect("distributed");
    rig.send_skewed_forward(0, key, "handed", hash, 0).await;
    rig.wait_held(0, 1).await;
    assert_eq!(rig.owners[1].shard.skew_held(), (0, 0), "b never saw it");

    let SkewRig {
        nodes: [a, b, c],
        owners: [cache_a, cache_b],
        writer,
    } = rig;
    cache_a.close().await;
    // The hand-off goes to the owners under the closing node's view. A view
    // that dropped the other owner for a moment sends it to the writer
    // instead, now an owner there, and the other owner then takes it through
    // anti-entropy once its clock is within the bound.
    wait_until(
        CONVERGE_BUDGET,
        "the other owner takes the hand-off",
        async || cache_b.shard.skew_held().0 == 1 || cache_b.get(&key).await.is_some(),
    )
    .await;
    wait_until(
        CONVERGE_BUDGET,
        "the other owner applies it once its clock is within the bound",
        async || cache_b.get(&key).await.as_deref() == Some("handed"),
    )
    .await;
    writer.close().await;
    cache_b.close().await;
    c.shutdown().await;
    b.shutdown().await;
    a.shutdown().await;
}

/// A skewed forward routed under a stale view reaches the owner its writer
/// missed through the first receiver's re-forward, and that last hop holds
/// it too: the stamp's writer is still the non-owner after the relay.
#[tokio::test]
async fn a_skewed_forward_re_forwarded_under_a_stale_view_is_held_at_the_final_owner() {
    let rig = SkewRig::open("cache-it-forward-skew-relay").await;
    let key = rig.keys_the_writer_does_not_own(1)[0];
    let stale = rig.owners[1]
        .shard
        .ownership_view_hash()
        .expect("distributed")
        ^ 1;
    rig.send_skewed_forward(1, key, "relayed", stale, 0).await;

    rig.wait_held(1, 1).await;
    rig.wait_held(0, 1).await;
    rig.owners_converge_on(key, Some("relayed")).await;
    rig.shutdown().await;
}

/// A skewed forward relayed by a node that did not write it is held even
/// when its writer owns the part under the receiver's view: a closing
/// owner's hand-off, a releasing owner's redirect or a stale-view re-forward
/// carries a record whose writer may have owned nothing when it wrote, and
/// kept nothing. Here the writer never stored the record.
#[tokio::test]
async fn a_skewed_forward_relayed_by_another_node_is_held_though_its_writer_owns_the_part() {
    let rig = SkewRig::open("cache-it-forward-skew-relayed-owner").await;
    let key = rig.key_the_writer_owns_with(1);
    let hash = rig.owners[1]
        .shard
        .ownership_view_hash()
        .expect("distributed");
    rig.relay_skewed_forward(0, 1, key, "relayed", hash, 0)
        .await;

    rig.wait_held(1, 1).await;
    wait_until(
        CONVERGE_BUDGET,
        "the owner applies it once its clock is within the bound",
        async || rig.owners[1].get(&key).await.as_deref() == Some("relayed"),
    )
    .await;
    rig.shutdown().await;
}

/// A skewed forward its writer sent under a view other than the receiver's
/// is held even when the writer owns the part under the receiver's view:
/// what the writer kept follows the view it sent under, which the receiver
/// does not hold. A writer whose view lags a membership change, or that
/// dropped a peer from its view under load, sends so.
#[tokio::test]
async fn a_skewed_forward_its_writer_sent_under_another_view_is_held() {
    let rig = SkewRig::open("cache-it-forward-skew-other-view").await;
    let key = rig.key_the_writer_owns_with(1);
    let other = rig.owners[1]
        .shard
        .ownership_view_hash()
        .expect("distributed")
        ^ 1;
    rig.send_skewed_forward(1, key, "other-view", other, 0)
        .await;

    rig.wait_held(1, 1).await;
    wait_until(
        CONVERGE_BUDGET,
        "the owner applies it once its clock is within the bound",
        async || rig.owners[1].get(&key).await.as_deref() == Some("other-view"),
    )
    .await;
    rig.shutdown().await;
}

/// The release task applies a held record when it comes due and ends when
/// the cache's token is cancelled, with a record still held.
#[tokio::test]
async fn the_release_task_applies_a_record_when_it_comes_due_and_ends_on_cancel() {
    use crate::cache::tasks::skew_hold_task;
    use crate::ownership::{OwnershipTracker, ResidencySet};

    let name = "cache-it-forward-skew-task";
    let (tracker, _tx) = OwnershipTracker::seed(
        NodeId::from(1),
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(name),
        NonZeroU8::new(2).expect("nonzero"),
    );
    let shard = Arc::new(
        Shard::<u32, String>::new(
            SmolStr::new(name),
            Mode::distributed(),
            NodeId::from(1),
            u64::MAX,
            None,
            None,
        )
        .with_max_clock_skew(Some(Duration::from_millis(SKEW_MS)))
        .with_ownership(tracker, Arc::new(ResidencySet::new())),
    );
    assert!(shard.holds_skewed_forwards());
    let cancel = CancellationToken::new();
    let answered = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&answered);
    let task = tokio::spawn(skew_hold_task(
        Arc::clone(&shard),
        move |answers| seen.lock().expect("lock").extend(answers.settled),
        cancel.clone(),
    ));

    // Due once the refusal window passes; a second record due in an hour
    // stays held.
    let mut soon = test_record(1, "soon", NodeId::from(77));
    soon.ver.wall_ms = now_ms() + LEAD_MS;
    let mut later = test_record(2, "later", NodeId::from(77));
    later.ver.wall_ms = now_ms() + SKEW_MS + 3_600_000;
    let soon_ver = soon.ver;
    ShardOps::apply_forwarded_batch(shard.as_ref(), vec![soon, later]).await;
    assert_eq!(shard.get(&1).await, None);

    wait_until(
        CONVERGE_BUDGET,
        "the task applies the record once its clock is within the bound",
        async || shard.get(&1).await.as_deref() == Some("soon"),
    )
    .await;
    assert_eq!(
        shard.skew_held().0,
        1,
        "the record due in an hour stays held"
    );
    wait_until(
        CONVERGE_BUDGET,
        "the task hands on the release's answers",
        async || *answered.lock().expect("lock") == [soon_ver],
    )
    .await;

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("the task ends on cancel with a record held")
        .expect("the task does not panic");
}

/// A forward drained after its hand-off applies here when this node owns the
/// part: a due record is stored, and one still ahead of this node's clock
/// keeps nothing, the hold being closed. A sole owner has nobody to hand
/// either to, so each counts once in `sundog_fan_out_lost_writes_total`.
#[tokio::test]
async fn a_handed_forward_drained_by_its_owner_applies_and_counts_once() {
    use crate::cluster::fan_out::fan_out_batch;
    use crate::ownership::{OwnershipTracker, ResidencySet};
    use crate::store::FanOutItem;

    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-skew-drain-handed";
    let cluster = Cluster::builder(name)
        .seeds(std::iter::empty())
        .config(loopback_config())
        .build()
        .await
        .expect("cluster builds");
    let (tracker, _tx) = OwnershipTracker::seed(
        cluster.node_id(),
        &[],
        &std::collections::HashMap::new(),
        &SmolStr::new(name),
        NonZeroU8::new(2).expect("nonzero"),
    );
    let shard = Shard::<u32, String>::new(
        SmolStr::new(name),
        Mode::distributed(),
        cluster.node_id(),
        u64::MAX,
        None,
        None,
    )
    .with_max_clock_skew(Some(Duration::from_millis(SKEW_MS)))
    .with_ownership(tracker, Arc::new(ResidencySet::new()));
    shard.seal_for_close();
    let due = test_record(1, "due", NodeId::from(77));
    let mut skewed = test_record(2, "skewed", NodeId::from(77));
    skewed.ver.wall_ms = now_ms() + 3_600_000;
    let at = tokio::time::Instant::now();

    for (record, lost) in [(skewed, 1), (due, 1)] {
        fan_out_batch(
            &shard,
            &cluster,
            &SmolStr::new(name),
            Mode::distributed(),
            vec![FanOutItem::HandOff(record, at)],
        )
        .await;
        assert_eq!(lost_writes_of(&snapshotter, name), lost);
    }

    assert_eq!(shard.get(&1).await.as_deref(), Some("due"));
    assert_eq!(shard.get(&2).await, None);
    assert_eq!(shard.skew_held().0, 0);
    cluster.shutdown().await;
}

/// `sundog_fan_out_lost_writes_total{cache}` as counted since the last call:
/// a snapshot reads the counter out.
fn lost_writes_of(snapshotter: &metrics_util::debugging::Snapshotter, cache: &str) -> u64 {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == "sundog_fan_out_lost_writes_total"
                && key
                    .key()
                    .labels()
                    .any(|label| label.key() == "cache" && label.value() == cache)
        })
        .map(|(_, _, _, value)| match value {
            metrics_util::debugging::DebugValue::Counter(n) => n,
            other => panic!("a counter: {other:?}"),
        })
        .sum()
}

/// Two `Mode::Distributed` nodes that both own every part, `a` about to
/// close with one forward in its skew hold that never reached `b`.
struct ClosingPair {
    a: Cluster,
    cache_a: Cache<u32, String>,
    b: Cluster,
    cache_b: Cache<u32, String>,
}

impl ClosingPair {
    /// The pair on `config`, with `a`'s `fan_out_stall_timeout` set to
    /// `stall`, once `a` holds the record.
    async fn open(
        name: &'static str,
        config: fn() -> ClusterConfig,
        stall: Option<Duration>,
    ) -> Self {
        let skewed = || config().with(|c| c.max_clock_skew = Some(Duration::from_millis(SKEW_MS)));
        let a = Cluster::builder(name)
            .seeds(std::iter::empty())
            .config(skewed().with(|c| {
                c.fan_out_stall_timeout = stall.unwrap_or(c.fan_out_stall_timeout);
            }))
            .build()
            .await
            .expect("a builds");
        let cache_a = a
            .cache::<u32, String>(name)
            .mode(Mode::distributed())
            .open()
            .await
            .expect("a opens");
        let b = Cluster::builder(name)
            .seeds([a.local_gossip_addr()])
            .config(skewed())
            .build()
            .await
            .expect("b builds");
        wait_for_peer_count(&b, 1).await;
        let cache_b = b
            .cache::<u32, String>(name)
            .mode(Mode::distributed())
            .open()
            .await
            .expect("b opens");
        wait_until(
            Duration::from_secs(30),
            "both views rank both nodes",
            async || {
                [&cache_a, &cache_b].iter().all(|cache| {
                    cache
                        .shard
                        .ownership_view()
                        .is_some_and(|view| view.eligible().len() == 2)
                })
            },
        )
        .await;

        // Ten minutes ahead, so it does not come due while a test runs.
        let mut rec = test_record(1, "handed", NodeId::from(77));
        rec.ver.wall_ms = now_ms() + 600_000;
        ShardOps::apply_forwarded_batch(cache_a.shard.as_ref(), vec![rec]).await;
        assert_eq!(cache_a.shard.skew_held().0, 1, "a holds it");
        assert_eq!(cache_b.shard.skew_held().0, 0, "b never saw it");
        Self {
            a,
            cache_a,
            b,
            cache_b,
        }
    }

    /// Stops `a`'s gossip and takes `b` out of its peer table, as a failure
    /// detector that marks `b` down does, with `a`'s view still naming it.
    /// Answers the peers to put back.
    async fn take_b_out_of_the_table(&self) -> Vec<crate::membership::Peer> {
        let saved = self.a.peers();
        feed_mesh_by_hand(&self.a, Vec::new()).await;
        assert_eq!(saved.len(), 1, "a knows b");
        assert_eq!(
            self.cache_a
                .shard
                .ownership_view()
                .expect("distributed")
                .eligible()
                .len(),
            2,
            "a's view still names b"
        );
        saved
    }
}

/// Waits until the fan-out of `cache` has taken the hand-off off its queue.
async fn hand_off_drained(cache: &Arc<Shard<u32, String>>) {
    wait_until(
        Duration::from_secs(30),
        "the fan-out takes the hand-off",
        async || cache.skew_held().0 == 0 && cache.fan_out_queue().len() == 0,
    )
    .await;
}

/// A close hands its held forward to an owner the peer table is missing for a
/// moment: the close waits for it, and delivers once it is back.
#[tokio::test]
async fn a_close_delivers_a_held_forward_to_an_owner_briefly_missing_from_the_peer_table() {
    let pair = ClosingPair::open("cache-it-forward-skew-close-absent", steady_config, None).await;
    let saved = pair.take_b_out_of_the_table().await;
    let ClosingPair {
        a,
        cache_a,
        b,
        cache_b,
    } = pair;
    let shard_a = Arc::clone(&cache_a.shard);
    let close = tokio::spawn(cache_a.close());

    hand_off_drained(&shard_a).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!close.is_finished(), "the close waits for b");
    a.mesh().update_peers(saved);

    tokio::time::timeout(Duration::from_secs(30), close)
        .await
        .expect("the close ends")
        .expect("the close does not panic");
    wait_until(CONVERGE_BUDGET, "b takes the hand-off", async || {
        cache_b.shard.skew_held().0 == 1
    })
    .await;
    cache_b.close().await;
    b.shutdown().await;
    a.shutdown().await;
}

/// The wait for an absent owner runs from the hand-off, not from the send: a
/// drain that reaches a held forward after the wait has passed sends nothing
/// and counts it at once.
#[tokio::test]
async fn a_hand_off_older_than_the_wait_is_not_waited_for_again() {
    use crate::cluster::fan_out::fan_out_batch;
    use crate::store::FanOutItem;

    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-skew-close-late";
    let pair = ClosingPair::open(name, steady_config, None).await;
    let saved = pair.take_b_out_of_the_table().await;
    // The wait is ten seconds here, the default stall timeout.
    let at = tokio::time::Instant::now()
        .checked_sub(Duration::from_secs(20))
        .expect("a recent instant");

    let started = tokio::time::Instant::now();
    fan_out_batch(
        pair.cache_a.shard.as_ref(),
        &pair.a,
        &SmolStr::new(name),
        Mode::distributed(),
        vec![FanOutItem::HandOff(
            test_record(2, "late", NodeId::from(77)),
            at,
        )],
    )
    .await;

    // The wait it rules out is 10 s.
    assert!(
        started.elapsed() < Duration::from_secs(9),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(lost_writes_of(&snapshotter, name), 1);
    // With b back, the close below hands off its own held record at once.
    pair.a.mesh().update_peers(saved);
    pair.cache_a.close().await;
    pair.cache_b.close().await;
    pair.b.shutdown().await;
    pair.a.shutdown().await;
}

/// An owner that stays out of the peer table is waited for no longer than the
/// stall timeout, and the held forward counts as lost.
#[tokio::test]
async fn a_close_counts_a_held_forward_whose_owner_stays_out_of_the_peer_table() {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-skew-close-gone";
    let stall = Duration::from_secs(1);
    let pair = ClosingPair::open(name, steady_config, Some(stall)).await;
    pair.take_b_out_of_the_table().await;
    let ClosingPair {
        a,
        cache_a,
        b,
        cache_b,
    } = pair;

    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(30), cache_a.close())
        .await
        .expect("the wait is bounded");

    assert!(started.elapsed() >= stall, "{:?}", started.elapsed());
    assert_eq!(lost_writes_of(&snapshotter, name), 1);
    cache_b.close().await;
    b.shutdown().await;
    a.shutdown().await;
}

/// Once the failure detector has dropped the only other owner from the
/// closing node's view, its held forward has nobody to go to and counts.
#[tokio::test]
async fn a_close_counts_a_held_forward_once_the_detector_has_dropped_the_only_other_owner() {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let name = "cache-it-forward-skew-close-crashed";
    let pair = ClosingPair::open(name, loopback_config, None).await;
    let ClosingPair {
        a,
        cache_a,
        b,
        cache_b,
    } = pair;
    b.crash().await;
    drop(cache_b);
    wait_until(
        Duration::from_secs(30),
        "a's detector drops b and its view follows",
        async || {
            a.peers().is_empty()
                && cache_a
                    .shard
                    .ownership_view()
                    .is_some_and(|view| view.eligible().len() == 1)
        },
    )
    .await;
    assert_eq!(cache_a.shard.skew_held().0, 1);

    tokio::time::timeout(Duration::from_secs(30), cache_a.close())
        .await
        .expect("nobody is waited for");

    assert_eq!(lost_writes_of(&snapshotter, name), 1);
    a.shutdown().await;
}

/// A cluster shutdown hands off the same way: it waits for an owner missing
/// from the peer table and delivers once it is back.
#[tokio::test]
async fn a_shutdown_delivers_a_held_forward_to_an_owner_briefly_missing_from_the_peer_table() {
    let pair =
        ClosingPair::open("cache-it-forward-skew-shutdown-absent", steady_config, None).await;
    let saved = pair.take_b_out_of_the_table().await;
    let ClosingPair {
        a,
        cache_a,
        b,
        cache_b,
    } = pair;
    let shard_a = Arc::clone(&cache_a.shard);
    let mesh_a = a.mesh().clone();
    let shutdown = tokio::spawn(a.shutdown());

    hand_off_drained(&shard_a).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!shutdown.is_finished(), "the shutdown waits for b");
    mesh_a.update_peers(saved);

    tokio::time::timeout(Duration::from_secs(30), shutdown)
        .await
        .expect("the shutdown ends")
        .expect("the shutdown does not panic");
    wait_until(CONVERGE_BUDGET, "b takes the hand-off", async || {
        cache_b.shard.skew_held().0 == 1
    })
    .await;
    drop(cache_a);
    cache_b.close().await;
    b.shutdown().await;
}

/// Closing a cache, and shutting its cluster down, close the ledger of the
/// writes it forwarded and no owner has answered for.
#[tokio::test]
async fn closing_a_cache_or_shutting_down_closes_its_forward_ledger() {
    for shutdown in [false, true] {
        let name = if shutdown {
            "cache-it-forward-skew-ledger-shutdown"
        } else {
            "cache-it-forward-skew-ledger-close"
        };
        let rig = SkewRig::open_leading(name, [0, 0, LEAD_MS]).await;
        let key = rig.keys_the_writer_does_not_own(1)[0];
        rig.writer
            .insert(key, "forwarded".into())
            .await
            .expect("the writer forwards");
        let shard = Arc::clone(&rig.writer.shard);
        wait_until(
            Duration::from_secs(10),
            "the writer retains it",
            async || shard.forwards_retained().0 == 1,
        )
        .await;

        let SkewRig {
            nodes,
            owners,
            writer,
        } = rig;
        if shutdown {
            nodes[2].clone().shutdown().await;
        } else {
            writer.close().await;
        }
        assert_eq!(shard.forwards_retained(), (0, 0));

        for cache in owners {
            cache.close().await;
        }
        for node in nodes {
            node.shutdown().await;
        }
    }
}
