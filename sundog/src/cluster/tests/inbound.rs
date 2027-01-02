//! The inbound loop: a wedged peer stalls neither it nor shutdown, and the re-forward lanes behind it.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::SinkExt as _;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use super::background::wire_record_for_u32;
use super::inbound_acks::{freeze_clock, settle, spin_until};
use super::turns::spawn_probe;
use super::*;
use crate::cluster::inbound::inbound_loop;
use crate::cluster::turns::TURN_RECORDS;
use crate::hlc::Hlc;
use crate::net::test_support::{BucketPullHandler, peer_at};
use crate::store::{Awaited, FanOutItem, ForwardAnswers, Mode, PartId, Shard, encode_key};
use crate::wire::{FORWARD_ACK_BATCH, ForwardAckId, Msg, WireRecord};
use bytes::Bytes;

/// One apply call a [`ViewShard`] received, with its record count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Applied {
    /// `apply_remote_batch`: replication, anti-entropy, state transfer.
    Replicated(usize),
    /// `apply_forwarded_batch`: the records of `ForwardBatch` messages.
    Forwarded(usize),
}

/// A [`ShardOps`] double with an ownership view that records every
/// invalidation and apply call it receives, and the value of `ticks` at each.
/// Everything else panics if called.
struct ViewShard {
    view: Arc<OwnershipView>,
    invalidated: Arc<Mutex<Vec<Bytes>>>,
    applied: Arc<Mutex<Vec<Applied>>>,
    ticks: Arc<AtomicUsize>,
    ticks_seen: Arc<Mutex<Vec<usize>>>,
    /// Answers forwards and records its own answers, if set.
    probe: Option<Arc<AckProbe>>,
}

/// What makes a [`ViewShard`] answer every forwarded record as settled.
pub(super) struct AckProbe {
    /// The answers the shard is given for records of its own node.
    pub(super) answered: Mutex<Vec<(NodeId, ForwardAnswers)>>,
    /// Where `next` goes, one message per apply.
    pub(super) tx: mpsc::Sender<InboundMsg>,
    /// The messages still to send. Each apply moves the paused clock on by
    /// `step` and queues the next, so the channel holds a message whenever the
    /// loop looks at it.
    pub(super) next: Mutex<VecDeque<InboundMsg>>,
    /// How far each apply moves the paused clock.
    pub(super) step: Duration,
}

impl ViewShard {
    fn note_tick(&self) {
        self.ticks_seen
            .lock()
            .expect("fixture mutex is never poisoned")
            .push(self.ticks.load(Ordering::Relaxed));
    }
}

impl ShardOps for ViewShard {
    fn apply_remote(&self, _rec: WireRecord) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    fn apply_remote_batch(&self, recs: Vec<WireRecord>) -> futures::future::BoxFuture<'_, ()> {
        self.note_tick();
        self.applied
            .lock()
            .expect("fixture mutex is never poisoned")
            .push(Applied::Replicated(recs.len()));
        Box::pin(async {})
    }
    fn apply_forwarded_batch(&self, recs: Vec<WireRecord>) -> futures::future::BoxFuture<'_, ()> {
        self.note_tick();
        self.applied
            .lock()
            .expect("fixture mutex is never poisoned")
            .push(Applied::Forwarded(recs.len()));
        Box::pin(async {})
    }
    fn fresh_resends(&self, recs: Vec<WireRecord>) -> (Vec<WireRecord>, Vec<Hlc>) {
        (Vec::new(), recs.into_iter().map(|rec| rec.ver).collect())
    }
    fn apply_forward_run_settling(
        &self,
        held: Vec<WireRecord>,
        kept: Vec<WireRecord>,
    ) -> futures::future::BoxFuture<'_, ForwardAnswers> {
        Box::pin(async move {
            let Some(probe) = &self.probe else {
                self.apply_forward_run(held, kept).await;
                return ForwardAnswers::default();
            };
            if !probe.step.is_zero() {
                tokio::time::advance(probe.step).await;
            }
            if let Some(next) = probe.next.lock().expect("lock").pop_front() {
                probe.tx.try_send(next).expect("room for one message");
            }
            ForwardAnswers {
                settled: held.iter().chain(&kept).map(|rec| rec.ver).collect(),
                ..ForwardAnswers::default()
            }
        })
    }
    fn forward_answered(&self, from: NodeId, answers: ForwardAnswers) {
        if let Some(probe) = &self.probe {
            probe.answered.lock().expect("lock").push((from, answers));
        }
    }
    fn invalidate(&self, key: Bytes, _ver: Hlc) -> futures::future::BoxFuture<'_, ()> {
        self.note_tick();
        self.invalidated
            .lock()
            .expect("fixture mutex is never poisoned")
            .push(key);
        Box::pin(async {})
    }
    fn refresh_hint(&self, _key: Bytes, _ver: Hlc) -> futures::future::BoxFuture<'_, ()> {
        self.note_tick();
        Box::pin(async {})
    }
    fn ownership_view(&self) -> Option<Arc<OwnershipView>> {
        Some(Arc::clone(&self.view))
    }
    fn ownership_view_hash(&self) -> Option<u64> {
        Some(self.view.view_hash())
    }
    fn digests(&self) -> futures::future::BoxFuture<'_, Vec<crate::store::BucketDigest>> {
        unimplemented!()
    }
    fn bucket_entries(
        &self,
        _bucket: u16,
    ) -> futures::future::BoxFuture<'_, Vec<crate::store::KeyVersion>> {
        unimplemented!()
    }
    fn entries_for_buckets(
        &self,
        _buckets: Vec<u16>,
    ) -> futures::future::BoxFuture<'_, crate::store::BucketEntries> {
        unimplemented!()
    }
    fn bucket_lens(
        &self,
        _buckets: Vec<u16>,
    ) -> futures::future::BoxFuture<'_, Vec<crate::store::BucketLen>> {
        unimplemented!()
    }
    fn part_digests(
        &self,
        _buckets: Vec<u16>,
    ) -> futures::future::BoxFuture<'_, Vec<crate::store::BucketPartDigests>> {
        unimplemented!()
    }
    fn entries_for_parts(
        &self,
        _parts: Vec<crate::store::BucketPart>,
    ) -> futures::future::BoxFuture<'_, crate::store::PartEntries> {
        unimplemented!()
    }
    fn records_for(&self, _keys: Vec<Bytes>) -> futures::future::BoxFuture<'_, Vec<WireRecord>> {
        unimplemented!()
    }
    fn snapshot_chunks(&self) -> futures::stream::BoxStream<'static, Vec<WireRecord>> {
        unimplemented!()
    }
    fn gc_tombstones(&self, _any_member_absent: bool) -> futures::future::BoxFuture<'_, ()> {
        unimplemented!()
    }
    fn run_pending_tasks(&self) -> futures::future::BoxFuture<'_, ()> {
        unimplemented!()
    }
    fn close_spill(&self) {}
    fn held_buckets(&self) -> futures::future::BoxFuture<'_, Vec<u16>> {
        unimplemented!()
    }
}

/// An unreachable address: a peer there is live in the table while its
/// writer never connects, so its outbox never drains.
fn wedged_addr() -> SocketAddr {
    "127.0.0.1:1".parse().expect("valid addr")
}

fn shard_registry(view: &Arc<OwnershipView>) -> (ShardRegistry, Arc<Mutex<Vec<Bytes>>>) {
    let (shards, invalidated, _applied) = recording_registry(view);
    (shards, invalidated)
}

/// A registry holding a [`ViewShard`], with the keys it was invalidated
/// for and the apply calls it received.
type RecordingRegistry = (
    ShardRegistry,
    Arc<Mutex<Vec<Bytes>>>,
    Arc<Mutex<Vec<Applied>>>,
);

/// [`shard_registry`] plus the log of apply calls the shard receives.
fn recording_registry(view: &Arc<OwnershipView>) -> RecordingRegistry {
    let (shards, invalidated, applied, _ticks_seen) =
        probed_registry(view, &Arc::new(AtomicUsize::new(0)));
    (shards, invalidated, applied)
}

/// A [`RecordingRegistry`] plus the value of the probe's tick counter at each
/// apply and invalidation the shard received.
type ProbedRegistry = (
    ShardRegistry,
    Arc<Mutex<Vec<Bytes>>>,
    Arc<Mutex<Vec<Applied>>>,
    Arc<Mutex<Vec<usize>>>,
);

/// [`recording_registry`] whose shard also logs the value of `ticks` at each
/// apply and invalidation it receives, returned last.
fn probed_registry(view: &Arc<OwnershipView>, ticks: &Arc<AtomicUsize>) -> ProbedRegistry {
    let invalidated = Arc::new(Mutex::new(Vec::new()));
    let applied = Arc::new(Mutex::new(Vec::new()));
    let ticks_seen = Arc::new(Mutex::new(Vec::new()));
    let shard: Arc<dyn ShardOps> = Arc::new(ViewShard {
        view: Arc::clone(view),
        invalidated: Arc::clone(&invalidated),
        applied: Arc::clone(&applied),
        ticks: Arc::clone(ticks),
        ticks_seen: Arc::clone(&ticks_seen),
        probe: None,
    });
    let shards: ShardRegistry = Arc::new(RwLock::new(HashMap::new()));
    shards
        .write()
        .expect("lock")
        .insert(SmolStr::new("users"), shard);
    (shards, invalidated, applied, ticks_seen)
}

/// A registry holding a [`ViewShard`] over `view` that answers through
/// `probe`.
pub(super) fn answering_registry(view: &Arc<OwnershipView>, probe: Arc<AckProbe>) -> ShardRegistry {
    let shard: Arc<dyn ShardOps> = Arc::new(ViewShard {
        view: Arc::clone(view),
        invalidated: Arc::default(),
        applied: Arc::default(),
        ticks: Arc::default(),
        ticks_seen: Arc::default(),
        probe: Some(probe),
    });
    let shards: ShardRegistry = Arc::new(RwLock::new(HashMap::new()));
    shards
        .write()
        .expect("lock")
        .insert(SmolStr::new("users"), shard);
    shards
}

fn small_outbox() -> ClusterConfig {
    ClusterConfig {
        outbox_capacity: 2,
        ..ClusterConfig::default()
    }
}

/// A `ForwardBatch` of `records` stamped with a view hash other than `view`'s.
fn stale_batch(view: &OwnershipView, from: NodeId, records: Vec<WireRecord>) -> InboundMsg {
    InboundMsg {
        from,
        msg: Msg::ForwardBatch {
            cache: SmolStr::new("users"),
            view_hash: view.view_hash() ^ 1,
            hops: 0,
            recs: records,
        },
    }
}

fn invalidate_of(from: NodeId, key: &'static [u8]) -> InboundMsg {
    InboundMsg {
        from,
        msg: Msg::Invalidate {
            cache: SmolStr::new("users"),
            key: Bytes::from_static(key),
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: from,
            },
        },
    }
}

/// Whether `key` shows up in `invalidated` within `within`.
async fn applied_within(
    invalidated: &Arc<Mutex<Vec<Bytes>>>,
    key: &'static [u8],
    within: Duration,
) -> bool {
    let key = Bytes::from_static(key);
    tokio::time::timeout(within, async {
        loop {
            if invalidated.lock().expect("lock").contains(&key) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok()
}

/// An inbound loop on node 1 of a three-node view whose peer 3 is live and
/// wedged, fed through `tx`.
struct WedgedLoop {
    tx: mpsc::Sender<InboundMsg>,
    invalidated: Arc<Mutex<Vec<Bytes>>>,
    view: Arc<OwnershipView>,
    mesh: Mesh,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl WedgedLoop {
    const SELF: u64 = 1;
    const SENDER: u64 = 2;
    const WEDGED: u64 = 3;

    async fn start() -> Self {
        let view = Arc::new(OwnershipView::compute(
            NodeId::from(Self::SELF),
            vec![
                NodeId::from(Self::SELF),
                NodeId::from(Self::SENDER),
                NodeId::from(Self::WEDGED),
            ],
            std::num::NonZeroU8::new(2).expect("nonzero"),
        ));
        let (shards, invalidated) = shard_registry(&view);
        let (mesh, _unused_inbound) = Mesh::spawn(
            "127.0.0.1:0".parse().expect("valid loopback addr"),
            NodeId::from(Self::SELF),
            1,
            &small_outbox(),
            Arc::new(BucketPullHandler::default()),
        )
        .await
        .expect("bind loopback");
        mesh.update_peers(vec![peer_at(NodeId::from(Self::WEDGED), wedged_addr())]);
        let (tx, rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let task = tokio::spawn(inbound_loop(
            shards,
            Arc::new(InboundActivity::default()),
            mesh.clone(),
            NodeId::from(Self::SELF),
            rx,
            cancel.clone(),
        ));
        Self {
            tx,
            invalidated,
            view,
            mesh,
            cancel,
            task,
        }
    }

    /// Sends `count` stale batches of 200 records from the sender.
    async fn flood(&self, count: usize) {
        let records: Vec<WireRecord> = (0u32..200).map(wire_record_for_u32).collect();
        for _ in 0..count {
            self.tx
                .send(stale_batch(
                    &self.view,
                    NodeId::from(Self::SENDER),
                    records.clone(),
                ))
                .await
                .expect("inbound open");
        }
    }
}

/// One live peer whose outbox is full must not stop the single inbound
/// consumer from applying other traffic: an unrelated `Invalidate` queued
/// behind stale-view `ForwardBatch`es is applied promptly.
#[tokio::test]
async fn a_wedged_live_peer_does_not_stall_the_inbound_loop_on_a_stale_view_reforward() {
    let rig = WedgedLoop::start().await;
    rig.flood(8).await;
    rig.tx
        .send(invalidate_of(
            NodeId::from(WedgedLoop::SENDER),
            b"unrelated",
        ))
        .await
        .expect("inbound open");

    let applied = applied_within(&rig.invalidated, b"unrelated", Duration::from_secs(1)).await;

    rig.cancel.cancel();
    rig.task.abort();
    assert!(
        applied,
        "an Invalidate for another key is applied within 1s while one live peer's outbox is full"
    );
}

/// A cancel ends the loop at once while a live peer is wedged, so
/// `Cluster::shutdown` does not wait for the failure detector to remove the
/// peer.
#[tokio::test]
async fn the_inbound_loop_returns_promptly_on_cancel_with_a_wedged_live_peer() {
    let rig = WedgedLoop::start().await;
    rig.flood(8).await;
    rig.tx
        .send(invalidate_of(
            NodeId::from(WedgedLoop::SENDER),
            b"unrelated",
        ))
        .await
        .expect("inbound open");
    assert!(
        applied_within(&rig.invalidated, b"unrelated", Duration::from_secs(1)).await,
        "the loop has taken the whole burst"
    );

    rig.cancel.cancel();

    tokio::time::timeout(Duration::from_secs(2), rig.task)
        .await
        .expect("the loop exits within the lane drain deadline, not at the failure detector")
        .expect("the loop did not panic");
}

/// A raw peer connection into `mesh`'s data port, past `Hello`.
async fn raw_peer(addr: SocketAddr, node: NodeId) -> Framed<TcpStream, LengthDelimitedCodec> {
    let stream = TcpStream::connect(addr).await.expect("connect");
    let mut conn = LengthDelimitedCodec::builder()
        .max_frame_length(crate::wire::MAX_FRAME)
        .new_framed(stream);
    let hello = Msg::Hello {
        node,
        incarnation: 1,
        protocol: crate::wire::PROTOCOL_VERSION,
        cluster: crate::wire::UNNAMED_CLUSTER,
    };
    conn.send(crate::wire::encode(&hello).expect("encodes"))
        .await
        .expect("hello sent");
    conn
}

/// A record with a `len`-byte value, so a few batches fill the sockets.
fn fat_record(key: u32, len: usize) -> WireRecord {
    WireRecord {
        value: Some(Bytes::from(vec![7u8; len])),
        ..wire_record_for_u32(key)
    }
}

/// Two nodes that each re-forward to the other, over real meshes with tiny
/// outboxes and inbound channels: each keeps applying what reaches it.
/// Waiting on the other's outbox from the inbound loop made the two a
/// circular wait.
#[tokio::test]
async fn two_nodes_re_forwarding_at_each_other_keep_applying_inbound_traffic() {
    let (node_a, node_b, writer) = (NodeId::from(1), NodeId::from(2), NodeId::from(3));
    let eligible = vec![node_a, node_b, writer];
    let k = std::num::NonZeroU8::new(2).expect("nonzero");
    let mut nodes = Vec::new();
    for node in [node_a, node_b] {
        let view = Arc::new(OwnershipView::compute(node, eligible.clone(), k));
        let (shards, invalidated) = shard_registry(&view);
        let (mesh, inbound) = Mesh::spawn(
            "127.0.0.1:0".parse().expect("valid loopback addr"),
            node,
            1,
            &small_outbox(),
            Arc::new(BucketPullHandler::default()),
        )
        .await
        .expect("bind loopback");
        nodes.push((node, view, shards, invalidated, mesh, inbound));
    }
    let addr_of = |index: usize| nodes[index].4.local_addr();
    let (addr_a, addr_b) = (addr_of(0), addr_of(1));
    nodes[0].4.update_peers(vec![peer_at(node_b, addr_b)]);
    nodes[1].4.update_peers(vec![peer_at(node_a, addr_a)]);

    let cancel = CancellationToken::new();
    let mut loops = Vec::new();
    let mut seen = Vec::new();
    let mut views = Vec::new();
    for (node, view, shards, invalidated, mesh, inbound) in nodes {
        loops.push(tokio::spawn(inbound_loop(
            shards,
            Arc::new(InboundActivity::default()),
            mesh,
            node,
            inbound,
            cancel.clone(),
        )));
        seen.push(invalidated);
        views.push(view);
    }

    // The writer floods each node with batches routed under a stale view.
    let mut floods = Vec::new();
    for (addr, view) in [
        (addr_a, Arc::clone(&views[0])),
        (addr_b, Arc::clone(&views[1])),
    ] {
        floods.push(tokio::spawn(async move {
            let mut conn = raw_peer(addr, writer).await;
            let records: Vec<WireRecord> =
                (0u32..40).map(|key| fat_record(key, 32 * 1024)).collect();
            for _ in 0..12 {
                let batch = stale_batch(&view, writer, records.clone());
                conn.send(crate::wire::encode(&batch.msg).expect("encodes"))
                    .await
                    .expect("batch sent");
            }
            let marker = invalidate_of(writer, b"marker");
            conn.send(crate::wire::encode(&marker.msg).expect("encodes"))
                .await
                .expect("marker sent");
            conn
        }));
    }

    let mut conns = Vec::new();
    for flood in floods {
        conns.push(flood.await.expect("flood task ran"));
    }
    for invalidated in &seen {
        assert!(
            applied_within(invalidated, b"marker", Duration::from_secs(20)).await,
            "a node whose inbound loop waited on the other's outbox never applies the marker"
        );
    }
    drop(conns);
    cancel.cancel();
    for task in loops {
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("the loop exits on cancel")
            .expect("the loop did not panic");
    }
}

mod reforwarder {
    //! The per-peer lanes the loop re-forwards through.

    use tokio::time::Instant;

    use super::*;
    use crate::cluster::inbound::{
        REFORWARD_LANE_BYTES, Reforwarder, lane_admits, lane_retired, warn_due,
    };
    use crate::net::{MsgClass, OutFrame};

    const SELF: u64 = 1;
    const WEDGED: u64 = 3;
    const HEALTHY: u64 = 4;

    /// A one-record `ForwardBatch` frame for `key`, as a re-forward sends.
    fn forward_frame(key: u32) -> OutFrame {
        OutFrame::new(Msg::ForwardBatch {
            cache: SmolStr::new("users"),
            view_hash: 7,
            hops: 1,
            recs: vec![wire_record_for_u32(key)],
        })
        .expect("encodes")
    }

    /// A mesh on node 1 with outboxes of two frames and the wedged peer 3 in
    /// its table, that peer's outbox already full.
    async fn mesh_with_a_full_wedged_peer() -> Mesh {
        let (mesh, _inbound) = Mesh::spawn(
            "127.0.0.1:0".parse().expect("valid loopback addr"),
            NodeId::from(SELF),
            1,
            &small_outbox(),
            Arc::new(BucketPullHandler::default()),
        )
        .await
        .expect("bind loopback");
        mesh.update_peers(vec![peer_at(NodeId::from(WEDGED), wedged_addr())]);
        for key in 0..2u8 {
            mesh.send(
                NodeId::from(WEDGED),
                MsgClass::Replicate,
                Msg::Replicate {
                    cache: SmolStr::new("users"),
                    rec: wire_record_for_u32(u32::from(key)),
                },
            );
        }
        mesh
    }

    /// The value of `sundog_backlog_dropped_total{peer}`.
    fn backlog_dropped(snapshotter: &metrics_util::debugging::Snapshotter, peer: u64) -> u64 {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                key.key().name() == "sundog_backlog_dropped_total"
                    && key.key().labels().any(|label| {
                        label.key() == "peer" && label.value() == NodeId::from(peer).to_string()
                    })
            })
            .map(|(_, _, _, value)| match value {
                metrics_util::debugging::DebugValue::Counter(n) => n,
                _ => 0,
            })
            .sum()
    }

    #[test]
    fn a_lane_admits_a_batch_that_fits_or_any_batch_when_empty() {
        assert!(
            lane_admits(0, 10, 4),
            "an empty lane takes a batch past the bound"
        );
        assert!(lane_admits(6, 4, 10), "up to the bound");
        assert!(!lane_admits(7, 4, 10), "past the bound");
        assert!(!lane_admits(usize::MAX, 4, 10), "no overflow wrap");
        const { assert!(REFORWARD_LANE_BYTES >= 64 * 1024 * 1024) };
    }

    #[test]
    fn a_lane_is_retired_when_the_peer_left_or_the_worker_ended() {
        assert!(!lane_retired(true, false));
        assert!(lane_retired(false, false));
        assert!(lane_retired(true, true));
        assert!(lane_retired(false, true));
    }

    #[test]
    fn a_lane_warns_at_most_once_per_spacing() {
        let start = Instant::now();
        assert!(warn_due(None, start));
        assert!(!warn_due(Some(start), start + Duration::from_secs(4)));
        assert!(warn_due(Some(start), start + Duration::from_secs(5)));
    }

    /// A stale-view batch whose one record cannot be framed is dropped at the
    /// re-forward: the owner it was for is marked dirty and the drop counted.
    #[tokio::test]
    async fn a_re_forwarded_record_that_does_not_encode_marks_its_owner_dirty_and_is_counted() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let rig = WedgedLoop::start().await;
        let sender = NodeId::from(WedgedLoop::SENDER);
        let wedged = NodeId::from(WedgedLoop::WEDGED);
        // A key the wedged peer owns, so the re-forward targets it.
        let key = (0u32..10_000)
            .find(|&key| {
                let record = wire_record_for_u32(key);
                crate::cluster::inbound::reforward_groups(
                    &rig.view,
                    NodeId::from(WedgedLoop::SELF),
                    sender,
                    rig.view.view_hash() ^ 1,
                    0,
                    &[record],
                )
                .is_some_and(|groups| groups.iter().any(|group| group.owners == vec![wedged]))
            })
            .expect("some key is owned by the third node");
        let too_large = WireRecord {
            value: Some(Bytes::from(vec![0u8; crate::wire::MAX_FRAME + 1])),
            ..wire_record_for_u32(key)
        };
        rig.tx
            .send(stale_batch(&rig.view, sender, vec![too_large]))
            .await
            .expect("inbound open");

        let mut dirty = Vec::new();
        for _ in 0..100 {
            dirty = rig.mesh.take_dirty_peers();
            if !dirty.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        rig.cancel.cancel();
        rig.task.abort();
        assert_eq!(dirty, vec![wedged]);
        assert_eq!(backlog_dropped(&snapshotter, WedgedLoop::WEDGED), 1);
    }

    #[tokio::test]
    async fn dispatch_to_a_peer_outside_the_table_opens_no_lane_and_counts_no_drop() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_a_full_wedged_peer().await;
        let mut reforwarder = Reforwarder::with_lane_bytes(mesh.clone(), 1);

        reforwarder.dispatch(NodeId::from(99), vec![forward_frame(1)]);
        reforwarder.dispatch(NodeId::from(WEDGED), Vec::new());

        assert_eq!(
            reforwarder.lane_count(),
            0,
            "nothing could be sent to either"
        );
        assert_eq!(reforwarder.worker_count(), 0);
        assert_eq!(backlog_dropped(&snapshotter, 99), 0);
        assert_eq!(mesh.take_dirty_peers(), Vec::<NodeId>::new());
    }

    #[tokio::test]
    async fn a_lane_over_its_byte_bound_drops_counts_and_marks_the_peer_dirty() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let mesh = mesh_with_a_full_wedged_peer().await;
        let wedged = NodeId::from(WEDGED);
        let one = vec![forward_frame(1)];
        let batch_bytes: usize = one.iter().map(OutFrame::resident_bytes).sum();
        let mut reforwarder = Reforwarder::with_lane_bytes(mesh.clone(), 3 * batch_bytes);

        for _ in 0..3 {
            reforwarder.dispatch(wedged, one.clone());
        }
        assert_eq!(reforwarder.queued_bytes(wedged), 3 * batch_bytes);
        assert_eq!(
            mesh.take_dirty_peers(),
            Vec::<NodeId>::new(),
            "a lane with room drops nothing"
        );
        assert_eq!(backlog_dropped(&snapshotter, WEDGED), 0);

        reforwarder.dispatch(wedged, one.clone());

        assert_eq!(
            reforwarder.queued_bytes(wedged),
            3 * batch_bytes,
            "the batch past the bound is not queued"
        );
        assert_eq!(mesh.take_dirty_peers(), vec![wedged]);
        assert_eq!(
            backlog_dropped(&snapshotter, WEDGED),
            1,
            "one frame dropped"
        );
    }

    #[tokio::test]
    async fn a_wedged_peer_does_not_hold_back_re_forwards_to_a_healthy_peer_and_each_lane_keeps_order()
     {
        let mesh = mesh_with_a_full_wedged_peer().await;
        let (healthy_mesh, mut arrivals) = crate::net::test_support::spawn_mesh(
            NodeId::from(HEALTHY),
            Arc::new(BucketPullHandler::default()),
        )
        .await;
        mesh.update_peers(vec![
            peer_at(NodeId::from(WEDGED), wedged_addr()),
            peer_at(NodeId::from(HEALTHY), healthy_mesh.local_addr()),
        ]);
        let mut reforwarder = Reforwarder::new(mesh.clone());

        for key in 0..5 {
            reforwarder.dispatch(NodeId::from(WEDGED), vec![forward_frame(key)]);
            reforwarder.dispatch(NodeId::from(HEALTHY), vec![forward_frame(key)]);
        }

        let mut keys = Vec::new();
        let got = tokio::time::timeout(Duration::from_secs(5), async {
            while keys.len() < 5 {
                let InboundMsg { from, msg } = arrivals.recv().await.expect("receiver open");
                assert_eq!(from, NodeId::from(SELF));
                let Msg::ForwardBatch { recs, hops, .. } = msg else {
                    panic!("only ForwardBatch frames are queued: {msg:?}");
                };
                assert_eq!(hops, 1);
                keys.extend(recs.into_iter().map(|rec| rec.key));
            }
        })
        .await;
        assert!(
            got.is_ok(),
            "the healthy peer receives while the wedged lane is full"
        );
        let expected: Vec<Bytes> = (0..5).map(|key| wire_record_for_u32(key).key).collect();
        assert_eq!(
            keys, expected,
            "frames reach a peer in the order dispatched"
        );
    }

    #[tokio::test]
    async fn retire_departed_drops_the_lane_of_a_peer_that_left_and_a_rejoin_opens_a_new_one() {
        let mesh = mesh_with_a_full_wedged_peer().await;
        let wedged = NodeId::from(WEDGED);
        let mut reforwarder = Reforwarder::new(mesh.clone());
        reforwarder.dispatch(wedged, vec![forward_frame(1)]);
        assert_eq!(reforwarder.lane_count(), 1);
        reforwarder.retire_departed();
        assert_eq!(reforwarder.lane_count(), 1, "a live peer keeps its lane");

        mesh.update_peers(Vec::new());
        reforwarder.retire_departed();
        assert_eq!(
            reforwarder.lane_count(),
            0,
            "the departed peer's lane is dropped"
        );
        let reaped = tokio::time::timeout(Duration::from_secs(5), async {
            while reforwarder.worker_count() > 0 {
                reforwarder.retire_departed();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(reaped.is_ok(), "the worker ends once its peer is gone");

        mesh.update_peers(vec![peer_at(wedged, wedged_addr())]);
        reforwarder.dispatch(wedged, vec![forward_frame(2)]);
        assert_eq!(
            reforwarder.lane_count(),
            1,
            "the rejoined peer gets a fresh lane"
        );
    }

    #[tokio::test]
    async fn shutdown_hands_a_healthy_lane_to_the_mesh_and_leaves_a_wedged_one_behind() {
        let mesh = mesh_with_a_full_wedged_peer().await;
        let (healthy_mesh, mut arrivals) = crate::net::test_support::spawn_mesh(
            NodeId::from(HEALTHY),
            Arc::new(BucketPullHandler::default()),
        )
        .await;
        mesh.update_peers(vec![
            peer_at(NodeId::from(WEDGED), wedged_addr()),
            peer_at(NodeId::from(HEALTHY), healthy_mesh.local_addr()),
        ]);
        let mut reforwarder = Reforwarder::new(mesh.clone());
        reforwarder.dispatch(NodeId::from(WEDGED), vec![forward_frame(9)]);
        for key in 0..3 {
            reforwarder.dispatch(NodeId::from(HEALTHY), vec![forward_frame(key)]);
        }
        let started = Instant::now();

        reforwarder.shutdown().await;

        assert!(
            started.elapsed() < Duration::from_secs(2),
            "a wedged lane costs the drain deadline, not the failure detector: {:?}",
            started.elapsed()
        );
        let mut count = 0;
        let got = tokio::time::timeout(Duration::from_secs(5), async {
            while count < 3 {
                arrivals.recv().await.expect("receiver open");
                count += 1;
            }
        })
        .await;
        assert!(
            got.is_ok(),
            "the healthy lane's batches were handed to the mesh before shutdown returned"
        );
    }
}

/// An inbound loop on node 1 that is handed `messages` in one burst, then
/// drained and cancelled: the apply calls its shard received, in order.
async fn applied_from_one_burst(messages: Vec<InboundMsg>) -> Vec<Applied> {
    probed_burst(messages, &Arc::new(AtomicUsize::new(0)))
        .await
        .0
}

/// [`applied_from_one_burst`], also answering the value of `ticks` at each
/// apply and invalidation the shard received.
async fn probed_burst(
    messages: Vec<InboundMsg>,
    ticks: &Arc<AtomicUsize>,
) -> (Vec<Applied>, Vec<usize>) {
    let view = Arc::new(OwnershipView::compute(
        NodeId::from(1),
        vec![NodeId::from(1), NodeId::from(2)],
        std::num::NonZeroU8::new(2).expect("nonzero"),
    ));
    let (shards, _invalidated, applied, ticks_seen) = probed_registry(&view, ticks);
    let (mesh, _unused_inbound) = Mesh::spawn(
        "127.0.0.1:0".parse().expect("valid loopback addr"),
        NodeId::from(1),
        1,
        &ClusterConfig::default(),
        Arc::new(BucketPullHandler::default()),
    )
    .await
    .expect("bind loopback");
    let (tx, rx) = mpsc::channel(messages.len().max(1));
    for message in messages {
        tx.send(message).await.expect("inbound open");
    }
    drop(tx);
    // The channel closes once the burst is drained, which ends the loop.
    inbound_loop(
        shards,
        Arc::new(InboundActivity::default()),
        mesh,
        NodeId::from(1),
        rx,
        CancellationToken::new(),
    )
    .await;
    let applied = applied.lock().expect("lock").clone();
    let ticks_seen = ticks_seen.lock().expect("lock").clone();
    (applied, ticks_seen)
}

/// A message of `count` records for the `users` cache: a `ForwardBatch`
/// under the receiver's own view hash (so nothing re-forwards) at `hops`, or
/// a `ReplicateBatch`.
fn burst_message(forwarded_at_hops: Option<u8>, count: usize) -> InboundMsg {
    let recs: Vec<WireRecord> = (0..count)
        .map(|n| wire_record_for_u32(u32::try_from(n).expect("small")))
        .collect();
    let cache = SmolStr::new("users");
    let msg = match forwarded_at_hops {
        Some(hops) => Msg::ForwardBatch {
            cache,
            view_hash: OwnershipView::compute(
                NodeId::from(1),
                vec![NodeId::from(1), NodeId::from(2)],
                std::num::NonZeroU8::new(2).expect("nonzero"),
            )
            .view_hash(),
            hops,
            recs,
        },
        None => Msg::ReplicateBatch { cache, recs },
    };
    InboundMsg {
        from: NodeId::from(2),
        msg,
    }
}

/// Consecutive `ForwardBatch`es share one `apply_forwarded_batch` call, a
/// `Replicate` between two of them splits the run, and the replicate takes
/// `apply_remote_batch`: a shard holds a forward it refuses for clock skew
/// and drops a replicate it refuses.
#[tokio::test]
async fn forward_batches_apply_as_forwards_and_never_share_a_call_with_replicates() {
    let applied = applied_from_one_burst(vec![
        burst_message(Some(0), 1),
        burst_message(Some(0), 2),
        burst_message(None, 1),
        burst_message(None, 3),
        burst_message(Some(0), 1),
    ])
    .await;
    assert_eq!(
        applied,
        [
            Applied::Forwarded(3),
            Applied::Replicated(4),
            Applied::Forwarded(1)
        ]
    );
}

/// A run applies once it holds a turn's records, before the burst ends, and
/// what follows starts a new run.
#[tokio::test]
async fn a_run_that_fills_a_turn_is_applied_before_the_burst_ends() {
    let over_half = TURN_RECORDS / 2 + 1;
    let applied = applied_from_one_burst(vec![
        burst_message(None, over_half),
        burst_message(None, over_half),
        burst_message(None, over_half),
    ])
    .await;
    assert_eq!(
        applied,
        [
            Applied::Replicated(2 * over_half),
            Applied::Replicated(over_half)
        ]
    );
}

/// Each message of a burst fills a turn, so each applies on its own and the
/// loop yields after it: on the current-thread runtime the probe ticks
/// between every two applies.
#[tokio::test]
async fn the_inbound_loop_yields_between_the_turns_of_one_burst() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let probe = spawn_probe(&ticks);
    let (applied, seen) = probed_burst(
        (0..3).map(|_| burst_message(None, TURN_RECORDS)).collect(),
        &ticks,
    )
    .await;
    probe.abort();
    assert_eq!(applied, [Applied::Replicated(TURN_RECORDS); 3]);
    assert!(seen.windows(2).all(|pair| pair[0] < pair[1]), "{seen:?}");
}

/// An `Invalidate` for `cache`, or a `RefreshHint` with `hint`, of key `k{n}`.
fn keyed_message(cache: &str, n: usize, hint: bool) -> InboundMsg {
    let cache = SmolStr::new(cache);
    let key = Bytes::from(format!("k{n}"));
    let ver = Hlc {
        wall_ms: 1,
        logical: 0,
        node: NodeId::from(2),
    };
    InboundMsg {
        from: NodeId::from(2),
        msg: if hint {
            Msg::RefreshHint { cache, key, ver }
        } else {
            Msg::Invalidate { cache, key, ver }
        },
    }
}

/// A turn and one more of invalidations, or of refresh hints: each counts
/// one record toward the turn, so the first turn's run back to back and the
/// loop yields once they are handled.
async fn assert_one_yield_after_a_turn_of(hint: bool) {
    let ticks = Arc::new(AtomicUsize::new(0));
    let probe = spawn_probe(&ticks);
    let messages = (0..=TURN_RECORDS)
        .map(|n| keyed_message("users", n, hint))
        .collect();
    let (_, seen) = probed_burst(messages, &ticks).await;
    probe.abort();
    assert_eq!(seen.len(), TURN_RECORDS + 1);
    assert!(
        seen[..TURN_RECORDS].iter().all(|&tick| tick == seen[0]),
        "a yield inside the turn"
    );
    assert!(
        seen[TURN_RECORDS] > seen[TURN_RECORDS - 1],
        "no yield once the turn was spent"
    );
}

#[tokio::test]
async fn invalidations_count_toward_a_turn() {
    assert_one_yield_after_a_turn_of(false).await;
}

#[tokio::test]
async fn refresh_hints_count_toward_a_turn() {
    assert_one_yield_after_a_turn_of(true).await;
}

/// Messages for a cache not open here count toward the turn too: a turn of
/// them between two invalidations of the open cache puts a yield between
/// the two.
#[tokio::test]
async fn messages_for_an_unknown_cache_count_toward_a_turn() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let probe = spawn_probe(&ticks);
    let mut messages = vec![keyed_message("users", 0, false)];
    messages.extend((0..TURN_RECORDS).map(|n| keyed_message("gone", n, n % 2 == 0)));
    messages.push(keyed_message("users", 1, false));
    let (_, seen) = probed_burst(messages, &ticks).await;
    probe.abort();
    assert_eq!(seen.len(), 2);
    assert!(
        seen[1] > seen[0],
        "no yield across a turn of unknown-cache messages"
    );
}

/// The records of a resend that are too stale to apply count toward the turn:
/// a turn of them between two invalidations puts a yield between the two.
#[tokio::test]
async fn stale_resent_records_count_toward_a_turn() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let probe = spawn_probe(&ticks);
    let resend = InboundMsg {
        from: NodeId::from(2),
        msg: Msg::ForwardResend {
            cache: SmolStr::new("users"),
            view_hash: 0,
            hops: 1,
            recs: (0..TURN_RECORDS)
                .map(|n| wire_record_for_u32(u32::try_from(n).expect("small")))
                .collect(),
        },
    };
    let messages = vec![
        keyed_message("users", 0, false),
        resend,
        keyed_message("users", 1, false),
    ];
    let (_, seen) = probed_burst(messages, &ticks).await;
    probe.abort();
    assert_eq!(seen.len(), 2);
    assert!(
        seen[1] > seen[0],
        "no yield across a turn of stale resent records"
    );
}

/// A forward run counts the records their writer kept as well as the held
/// ones: half of each fill a turn, so the run applies before the next
/// forward joins it. Node 2 owns every part of the two-node view, so a
/// record node 2 wrote is kept and one node 1 wrote is held.
#[tokio::test]
async fn a_forward_run_counts_its_kept_records_toward_a_turn() {
    let view_hash = OwnershipView::compute(
        NodeId::from(1),
        vec![NodeId::from(1), NodeId::from(2)],
        std::num::NonZeroU8::new(2).expect("nonzero"),
    )
    .view_hash();
    let half = u32::try_from(TURN_RECORDS / 2).expect("a turn fits a u32");
    let writes: Vec<(u32, u64)> = (0..2 * half)
        .map(|key| (key, if key < half { 2 } else { 1 }))
        .collect();
    let applied = applied_from_one_burst(vec![
        forward_from_two(view_hash, &writes),
        forward_from_two(view_hash, &[(2 * half, 2)]),
    ])
    .await;
    let half = TURN_RECORDS / 2;
    assert_eq!(
        applied,
        [
            Applied::Replicated(half),
            Applied::Forwarded(half),
            Applied::Replicated(1)
        ]
    );
}

/// A forward already re-forwarded once (`hops` at the cap) is the last copy
/// the final owner receives, and applies as a forward too.
#[tokio::test]
async fn a_re_forwarded_batch_at_the_hop_cap_applies_as_a_forward() {
    let applied = applied_from_one_burst(vec![burst_message(
        Some(crate::cluster::inbound::MAX_FORWARD_HOPS),
        2,
    )])
    .await;
    assert_eq!(applied, [Applied::Forwarded(2)]);
}

/// A `ForwardBatch` from node 2 under `view_hash`, a record for each
/// `(key, writer)` of `writes`.
fn forward_from_two(view_hash: u64, writes: &[(u32, u64)]) -> InboundMsg {
    InboundMsg {
        from: NodeId::from(2),
        msg: Msg::ForwardBatch {
            cache: SmolStr::new("users"),
            view_hash,
            hops: 0,
            recs: writes
                .iter()
                .map(|&(key, writer)| WireRecord {
                    ver: Hlc {
                        wall_ms: 1,
                        logical: 0,
                        node: NodeId::from(writer),
                    },
                    ..wire_record_for_u32(key)
                })
                .collect(),
        },
    }
}

/// A run of forwards applies the records their writer kept (sent by the
/// writer itself, under this node's view, for a part it owns there) through
/// `apply_remote_batch`, where a refusal for clock skew drops them, and the
/// rest through `apply_forwarded_batch`, which holds them: a record node 2
/// relays for node 1, and one node 2 wrote but sent under another view.
#[tokio::test]
async fn a_forward_run_applies_the_records_their_writer_kept_as_replicates() {
    let view_hash = OwnershipView::compute(
        NodeId::from(1),
        vec![NodeId::from(1), NodeId::from(2)],
        std::num::NonZeroU8::new(2).expect("nonzero"),
    )
    .view_hash();
    let applied = applied_from_one_burst(vec![
        forward_from_two(view_hash, &[(0, 2), (1, 2)]),
        forward_from_two(view_hash, &[(2, 1), (3, 2)]),
        forward_from_two(view_hash ^ 1, &[(4, 2)]),
    ])
    .await;
    assert_eq!(
        applied,
        [Applied::Replicated(3), Applied::Forwarded(2)],
        "keys 0, 1 and 3 kept; key 2 relayed and key 4 under another view held"
    );
}

/// The writer kept a forwarded record only when it sent it itself, under
/// the receiver's view, and owns the record's part there.
#[test]
fn writer_kept_needs_the_writer_as_sender_an_equal_view_and_ownership() {
    use crate::cluster::inbound::writer_kept;
    use crate::store::PartId;

    let view = OwnershipView::compute(
        NodeId::from(1),
        (1..=3u64).map(NodeId::from).collect(),
        std::num::NonZeroU8::new(2).expect("nonzero"),
    );
    let key = (0..10_000u32)
        .find(|key| {
            let part = PartId::of_key(&postcard::to_stdvec(key).expect("encodes"));
            !view.owners_of(part).contains(&NodeId::from(1))
        })
        .expect("a part nodes 2 and 3 own");
    let written_by = |writer: u64| WireRecord {
        ver: Hlc {
            wall_ms: 1,
            logical: 0,
            node: NodeId::from(writer),
        },
        ..wire_record_for_u32(key)
    };
    let hash = view.view_hash();
    let (owner, co_owner, outsider) = (NodeId::from(2), NodeId::from(3), NodeId::from(1));

    assert!(writer_kept(&view, owner, hash, &written_by(2)));
    assert!(
        !writer_kept(&view, owner, hash ^ 1, &written_by(2)),
        "sent under a view this node does not hold"
    );
    assert!(
        !writer_kept(&view, co_owner, hash, &written_by(2)),
        "relayed by another node"
    );
    assert!(
        !writer_kept(&view, outsider, hash, &written_by(1)),
        "written by a node that owns nothing of the part"
    );
}

#[test]
fn same_run_joins_only_the_same_cache_and_the_same_kind() {
    use crate::cluster::inbound::same_run;

    let users = SmolStr::new("users");
    let orders = SmolStr::new("orders");
    assert!(same_run(Some((&users, true)), &users, true));
    assert!(same_run(Some((&users, false)), &users, false));
    assert!(
        !same_run(Some((&users, true)), &users, false),
        "a replicate does not join a forward run"
    );
    assert!(
        !same_run(Some((&users, false)), &users, true),
        "a forward does not join a replicate run"
    );
    assert!(!same_run(Some((&users, true)), &orders, true));
    assert!(
        !same_run(None, &users, true),
        "nothing pending, nothing to join"
    );
}

/// Node 1's real Distributed shard over a three-node, two-owner view, its
/// inbound loop, and node 2's mesh, which receives what node 1 sends it.
pub(super) struct AckRig {
    pub(super) shard: Arc<Shard<u32, String>>,
    pub(super) view: Arc<OwnershipView>,
    pub(super) tx: mpsc::Sender<InboundMsg>,
    pub(super) peer_rx: mpsc::Receiver<InboundMsg>,
    pub(super) mesh: Mesh,
    pub(super) peer_mesh: Mesh,
    activity: Arc<InboundActivity>,
    pub(super) cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl AckRig {
    /// The node the inbound loop runs on.
    pub(super) const SELF: u64 = 1;
    /// The node that sends it frames and receives its acks.
    pub(super) const PEER: u64 = 2;

    /// The shard, both meshes and the running loop.
    pub(super) async fn start() -> Self {
        Self::start_with(Duration::from_secs(600)).await
    }

    /// [`AckRig::start`] with a shard that keeps a delete for
    /// `tombstone_ttl`.
    async fn start_with(tombstone_ttl: Duration) -> Self {
        let (node, peer) = (NodeId::from(Self::SELF), NodeId::from(Self::PEER));
        let view = Arc::new(OwnershipView::compute(
            node,
            vec![node, peer, NodeId::from(3)],
            std::num::NonZeroU8::new(2).expect("nonzero"),
        ));
        let (tracker, view_tx) = crate::ownership::OwnershipTracker::seed(
            node,
            &[],
            &HashMap::new(),
            &SmolStr::new("users"),
            std::num::NonZeroU8::new(2).expect("nonzero"),
        );
        view_tx.send(Arc::clone(&view)).expect("receiver alive");
        let shard = Arc::new(
            Shard::<u32, String>::new(
                SmolStr::new("users"),
                Mode::distributed(),
                node,
                u64::MAX,
                None,
                None,
            )
            .with_tombstone_ttl(tombstone_ttl)
            .with_max_clock_skew(Some(Duration::from_secs(1)))
            .with_ownership(tracker, Arc::new(crate::ownership::ResidencySet::new())),
        );
        let shards: ShardRegistry = Arc::new(RwLock::new(HashMap::new()));
        shards.write().expect("lock").insert(
            SmolStr::new("users"),
            Arc::clone(&shard) as Arc<dyn ShardOps>,
        );
        let (mesh, _unused) = Self::mesh(node).await;
        let (peer_mesh, peer_rx) = Self::mesh(peer).await;
        mesh.update_peers(vec![peer_at(peer, peer_mesh.local_addr())]);
        let (tx, rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let activity = Arc::new(InboundActivity::default());
        let task = tokio::spawn(inbound_loop(
            shards,
            Arc::clone(&activity),
            mesh.clone(),
            node,
            rx,
            cancel.clone(),
        ));
        Self {
            shard,
            view,
            tx,
            peer_rx,
            mesh,
            peer_mesh,
            activity,
            cancel,
            task,
        }
    }

    /// A loopback mesh for `node` and the messages it receives.
    pub(super) async fn mesh(node: NodeId) -> (Mesh, mpsc::Receiver<InboundMsg>) {
        Mesh::spawn(
            "127.0.0.1:0".parse().expect("valid loopback addr"),
            node,
            1,
            &ClusterConfig::default(),
            Arc::new(BucketPullHandler::default()),
        )
        .await
        .expect("bind loopback")
    }

    /// A key node 1 owns, with node 2 as its other owner or not.
    pub(super) fn key(&self, peer_owns: bool) -> u32 {
        (0..1_000_000u32)
            .find(|key| {
                let part = PartId::of_key(&encode_key(key).expect("encodes"));
                self.view.owns(part)
                    && self
                        .view
                        .owners_of(part)
                        .contains(&NodeId::from(Self::PEER))
                        == peer_owns
            })
            .expect("a key with that owner set")
    }

    /// Hands the loop `msg` as node 2's.
    pub(super) async fn send(&self, msg: Msg) {
        self.tx
            .send(InboundMsg {
                from: NodeId::from(Self::PEER),
                msg,
            })
            .await
            .expect("inbound open");
    }

    /// The next `ForwardAck` node 2 receives, as its two lists.
    async fn next_ack(&mut self) -> (Vec<ForwardAckId>, Vec<ForwardAckId>) {
        let received = tokio::time::timeout(Duration::from_secs(10), self.peer_rx.recv())
            .await
            .expect("an ack arrives")
            .expect("the mesh is up");
        match received.msg {
            Msg::ForwardAck {
                cache,
                acks,
                refused,
            } => {
                assert_eq!(cache, "users");
                (acks, refused)
            }
            other => panic!("expected a forward ack, got {other:?}"),
        }
    }

    /// Ends the loop and both meshes.
    pub(super) async fn stop(self) {
        self.cancel.cancel();
        self.task.await.expect("the loop did not panic");
        self.mesh.shutdown().await;
        self.peer_mesh.shutdown().await;
    }
}

/// A record of `key` that node 2 wrote `age` ago.
pub(super) fn written_by_peer(key: u32, age: Duration) -> WireRecord {
    let age = u64::try_from(age.as_millis()).expect("fits");
    WireRecord {
        key: encode_key(&key).expect("encodes"),
        value: Some(Bytes::from(
            postcard::to_stdvec("v").expect("a str encodes"),
        )),
        ver: Hlc {
            wall_ms: crate::store::now_ms() - age,
            logical: key,
            node: NodeId::from(AckRig::PEER),
        },
        expires_at_ms: None,
    }
}

/// The id an ack carries for `rec`.
pub(super) fn ack_id(rec: &WireRecord) -> ForwardAckId {
    ForwardAckId {
        wall_ms: rec.ver.wall_ms,
        logical: rec.ver.logical,
    }
}

/// Of a run of forwards, only the records whose writer may have kept no copy
/// are answered: a record its writer sent under this view while owning its
/// part is kept by the writer, and gets no ack.
#[tokio::test]
async fn a_forward_run_acks_the_writer_for_held_records_only() {
    let mut rig = AckRig::start().await;
    let kept = written_by_peer(rig.key(true), Duration::ZERO);
    let held = written_by_peer(rig.key(false), Duration::ZERO);
    rig.send(Msg::ForwardBatch {
        cache: SmolStr::new("users"),
        view_hash: rig.view.view_hash(),
        hops: 0,
        recs: vec![kept.clone(), held.clone()],
    })
    .await;

    assert_eq!(rig.next_ack().await, (vec![ack_id(&held)], Vec::new()));
    assert_eq!(rig.shard.get(&rig.key(true)).await.as_deref(), Some("v"));
    rig.stop().await;
}

/// Every record of a resend is answered, the one its writer owns included,
/// and one too old to apply is answered as refused, in the same frame as the
/// records settled.
#[tokio::test]
async fn a_resend_is_answered_in_one_frame_whether_or_not_the_writer_kept_it() {
    let mut rig = AckRig::start().await;
    let owned_by_writer = written_by_peer(rig.key(true), Duration::ZERO);
    let other = written_by_peer(rig.key(false), Duration::ZERO);
    let stale = written_by_peer(rig.key(false) + 1_000_000, Duration::from_hours(1));
    rig.send(Msg::ForwardResend {
        cache: SmolStr::new("users"),
        view_hash: rig.view.view_hash(),
        hops: 0,
        recs: vec![owned_by_writer.clone(), stale.clone(), other.clone()],
    })
    .await;

    let (mut acks, refused) = rig.next_ack().await;
    acks.sort_unstable_by_key(|id| id.logical);
    let mut expected = vec![ack_id(&owned_by_writer), ack_id(&other)];
    expected.sort_unstable_by_key(|id| id.logical);
    assert_eq!((acks, refused), (expected, vec![ack_id(&stale)]));
    assert!(
        rig.activity
            .recent(NodeId::from(AckRig::PEER), Duration::from_secs(60)),
        "a resend counts as its sender streaming records here"
    );
    rig.stop().await;
}

/// A resend of a write its owner removed, and whose delete it has collected,
/// is refused as stale and leaves the key absent. The same record in a plain
/// forward, which makes no such check, brings the key back.
#[tokio::test]
async fn a_resend_never_revives_a_key_removed_and_collected() {
    let tombstone_ttl = Duration::from_secs(4);
    let mut rig = AckRig::start_with(tombstone_ttl).await;
    let key = rig.key(false);
    let rec = written_by_peer(key, Duration::ZERO);
    let forward = |view_hash| Msg::ForwardBatch {
        cache: SmolStr::new("users"),
        view_hash,
        hops: 0,
        recs: vec![rec.clone()],
    };
    rig.send(forward(rig.view.view_hash())).await;
    assert_eq!(rig.next_ack().await, (vec![ack_id(&rec)], Vec::new()));
    rig.shard.remove(&key).await.expect("the owner removes");
    assert_eq!(rig.shard.tombstone_count(), 1);
    tokio::time::sleep(tombstone_ttl + Duration::from_millis(500)).await;
    ShardOps::gc_tombstones(rig.shard.as_ref(), false).await;
    assert_eq!(rig.shard.tombstone_count(), 0, "the delete is collected");

    rig.send(Msg::ForwardResend {
        cache: SmolStr::new("users"),
        view_hash: rig.view.view_hash(),
        hops: 0,
        recs: vec![rec.clone()],
    })
    .await;
    assert_eq!(rig.next_ack().await, (Vec::new(), vec![ack_id(&rec)]));
    assert_eq!(rig.shard.get(&key).await, None);

    rig.send(forward(rig.view.view_hash())).await;
    wait_until(Duration::from_secs(10), "the forward applies", async || {
        rig.shard.get(&key).await.is_some()
    })
    .await;
    rig.stop().await;
}

/// A writer that speaks no protocol with acknowledgements when a frame of its
/// answers would leave is sent none.
#[tokio::test]
async fn a_writer_on_an_older_protocol_gets_no_ack() {
    let mut rig = AckRig::start().await;
    let addr = rig.peer_mesh.local_addr();
    let mut old = peer_at(NodeId::from(AckRig::PEER), addr);
    old.protocol = crate::wire::PROTOCOL_FORWARD_ACK - 1;
    rig.mesh.update_peers(vec![old]);
    let batch = |rec: WireRecord, view_hash| Msg::ForwardBatch {
        cache: SmolStr::new("users"),
        view_hash,
        hops: 0,
        recs: vec![rec],
    };
    let first = written_by_peer(rig.key(false), Duration::from_secs(1));
    let clock = freeze_clock();
    rig.send(batch(first, rig.view.view_hash())).await;
    spin_until("the first applies", async || {
        rig.shard.get(&rig.key(false)).await.is_some()
    })
    .await;
    settle().await;
    // The first record's answer is due, and is not sent.
    tokio::time::advance(Duration::from_millis(10)).await;
    settle().await;
    drop(clock);

    rig.mesh
        .update_peers(vec![peer_at(NodeId::from(AckRig::PEER), addr)]);
    let second = written_by_peer(rig.key(false), Duration::ZERO);
    rig.send(batch(second.clone(), rig.view.view_hash())).await;

    assert_eq!(
        rig.next_ack().await,
        (vec![ack_id(&second)], Vec::new()),
        "the first ack the writer gets is the second record's"
    );
    rig.stop().await;
}

/// A frame of more ids than [`FORWARD_ACK_BATCH`], `acks` and `refused`
/// together, answers for none of the records it names, and a frame of exactly
/// that many is taken.
#[tokio::test]
async fn an_oversized_forward_ack_answers_nothing() {
    let mut rig = AckRig::start().await;
    let key = (0..1_000_000u32)
        .find(|key| {
            !rig.view
                .owns(PartId::of_key(&encode_key(key).expect("encodes")))
        })
        .expect("a key node 1 does not own");
    let id = forwarded_to_peer(&rig, key).await;
    // The record's id settled, and `others` ids naming nothing as refused.
    let ack = |others: usize| Msg::ForwardAck {
        cache: SmolStr::new("users"),
        acks: vec![id],
        refused: (0..u32::try_from(others).expect("fits"))
            .map(|logical| ForwardAckId {
                wall_ms: 1,
                logical,
            })
            .collect(),
    };

    rig.send(ack(FORWARD_ACK_BATCH)).await;
    let marker = written_by_peer(rig.key(false), Duration::ZERO);
    rig.send(Msg::ForwardBatch {
        cache: SmolStr::new("users"),
        view_hash: rig.view.view_hash(),
        hops: 0,
        recs: vec![marker.clone()],
    })
    .await;
    assert_eq!(rig.next_ack().await, (vec![ack_id(&marker)], Vec::new()));
    assert_eq!(
        rig.shard.forwards_retained().0,
        1,
        "the oversized frame answered nothing"
    );

    rig.send(ack(FORWARD_ACK_BATCH - 1)).await;
    wait_until(Duration::from_secs(10), "the record leaves", async || {
        rig.shard.forwards_retained().0 == 0
    })
    .await;
    rig.stop().await;
}

/// Every `sundog_forward_acked_total` and `sundog_forward_unconfirmed_total`
/// series that counted something since the last snapshot, by name and
/// `reason` label.
fn forwards_left(snapshotter: &Snapshotter) -> Vec<(String, Option<String>, u64)> {
    let mut left: Vec<_> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, .., value)| {
            let name = key.key().name();
            let counted = matches!(
                name,
                "sundog_forward_acked_total" | "sundog_forward_unconfirmed_total"
            );
            let reason = key
                .key()
                .labels()
                .find(|label| label.key() == "reason")
                .map(|label| label.value().to_owned());
            match value {
                DebugValue::Counter(n) if counted && n > 0 => Some((name.to_owned(), reason, n)),
                _ => None,
            }
        })
        .collect();
    left.sort_unstable();
    left
}

/// Has node 1 forward a write of `key`, marks it sent to node 2, and answers
/// the record's id.
async fn forwarded_to_peer(rig: &AckRig, key: u32) -> ForwardAckId {
    rig.shard.insert(key, "w".into()).await.expect("forwarded");
    let ver = rig
        .shard
        .take_and_retain_for_test()
        .into_iter()
        .find_map(|item| match item {
            FanOutItem::Forward(rec) => Some(rec.ver),
            _ => None,
        })
        .expect("a forward is queued");
    rig.shard.mark_forwards_sent(
        vec![(ver, Awaited::Owners(vec![NodeId::from(AckRig::PEER)]))],
        rig.view.view_hash(),
    );
    ForwardAckId {
        wall_ms: ver.wall_ms,
        logical: ver.logical,
    }
}

/// An ack releases a record this node retains once its sender is the owner
/// awaited, and an ack from another node does not. A record settled counts as
/// acked, and one refused as unconfirmed.
#[tokio::test]
async fn an_ack_answers_for_its_sender() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let rig = AckRig::start().await;
    let key = (0..1_000_000u32)
        .find(|key| {
            !rig.view
                .owns(PartId::of_key(&encode_key(key).expect("encodes")))
        })
        .expect("a key node 1 does not own");
    let id = forwarded_to_peer(&rig, key).await;
    let ack = || Msg::ForwardAck {
        cache: SmolStr::new("users"),
        acks: vec![id],
        refused: Vec::new(),
    };

    rig.tx
        .send(InboundMsg {
            from: NodeId::from(3),
            msg: ack(),
        })
        .await
        .expect("inbound open");
    rig.tx
        .send(invalidate_of(NodeId::from(3), b"marker"))
        .await
        .expect("inbound open");
    wait_until(Duration::from_secs(10), "the loop drains", async || {
        rig.tx.capacity() == rig.tx.max_capacity()
    })
    .await;
    assert_eq!(rig.shard.forwards_retained().0, 1, "node 3 is not awaited");

    rig.send(ack()).await;
    wait_until(Duration::from_secs(10), "the record leaves", async || {
        rig.shard.forwards_retained().0 == 0
    })
    .await;
    assert_eq!(
        forwards_left(&snapshotter),
        vec![("sundog_forward_acked_total".to_owned(), None, 1)]
    );

    let refused = forwarded_to_peer(&rig, key).await;
    rig.send(Msg::ForwardAck {
        cache: SmolStr::new("users"),
        acks: Vec::new(),
        refused: vec![refused],
    })
    .await;
    wait_until(
        Duration::from_secs(10),
        "the refused record leaves",
        async || rig.shard.forwards_retained().0 == 0,
    )
    .await;
    assert_eq!(
        forwards_left(&snapshotter),
        vec![(
            "sundog_forward_unconfirmed_total".to_owned(),
            Some("refused".to_owned()),
            1
        )]
    );
    rig.stop().await;
}
