//! The inbound loop gathers the answers it owes writers into fewer frames.
//!
//! The clock is paused and held ([`freeze_clock`]) while real sockets carry
//! the frames, so it moves only when a test moves it.

use std::collections::VecDeque;
use std::sync::Mutex;

use super::inbound::{AckProbe, AckRig, ack_id, answering_registry, written_by_peer};
use super::*;
use crate::cluster::inbound::inbound_loop;
use crate::net::test_support::peer_at;
use crate::store::ForwardAnswers;
use crate::wire::{FORWARD_ACK_BATCH, ForwardAckId, Msg, WireRecord};

/// Holds the paused clock still until dropped, which also resumes it, so that
/// the shutdowns that follow have their timers.
pub(super) struct FrozenClock {
    /// Dropped to end the blocking task that keeps the clock from moving.
    _release: std::sync::mpsc::Sender<()>,
}

impl Drop for FrozenClock {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}

/// Pauses the clock and stops the runtime moving it on while idle, which it
/// does not do while a blocking task runs.
pub(super) fn freeze_clock() -> FrozenClock {
    tokio::time::pause();
    let (release, held) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || {
        let _ = held.recv();
    });
    FrozenClock { _release: release }
}

/// Lets the loop and both meshes do all they can without the clock moving.
pub(super) async fn settle() {
    for _ in 0..30 {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Runs the runtime until `done`, without the clock moving, for at most ten
/// seconds of real time.
pub(super) async fn spin_until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let started = std::time::Instant::now();
    while !done().await {
        assert!(started.elapsed() < Duration::from_secs(10), "{what}");
        tokio::task::yield_now().await;
    }
}

/// The two lists of the next `ForwardAck` on `rx`, without the clock moving.
async fn next_frame(rx: &mut mpsc::Receiver<InboundMsg>) -> (Vec<ForwardAckId>, Vec<ForwardAckId>) {
    let mut received = None;
    spin_until("an ack arrives", async || {
        received = rx.try_recv().ok();
        received.is_some()
    })
    .await;
    match received.expect("received").msg {
        Msg::ForwardAck { acks, refused, .. } => (acks, refused),
        other => panic!("expected a forward ack, got {other:?}"),
    }
}

/// Asserts no frame has reached `rx`, once everything runnable has run.
async fn assert_no_frame(rx: &mut mpsc::Receiver<InboundMsg>) {
    settle().await;
    let received = rx.try_recv().ok().map(|received| received.msg);
    assert!(received.is_none(), "unexpected frame: {received:?}");
}

/// A rig whose connection toward the peer is up, then its clock frozen.
async fn frozen_rig() -> (AckRig, FrozenClock) {
    let mut rig = AckRig::start().await;
    warm_up(&rig.mesh, &mut rig.peer_rx).await;
    (rig, freeze_clock())
}

/// Sends an empty ack from `mesh` to the peer and waits for it on `rx`.
async fn warm_up(mesh: &Mesh, rx: &mut mpsc::Receiver<InboundMsg>) {
    assert!(mesh.send_if_spare(
        NodeId::from(AckRig::PEER),
        Msg::ForwardAck {
            cache: SmolStr::new("users"),
            acks: Vec::new(),
            refused: Vec::new(),
        },
    ));
    tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("the connection comes up")
        .expect("the mesh is up");
}

/// A `ForwardBatch` of `rec` under `view_hash`.
fn forward(view_hash: u64, rec: &WireRecord) -> Msg {
    Msg::ForwardBatch {
        cache: SmolStr::new("users"),
        view_hash,
        hops: 0,
        recs: vec![rec.clone()],
    }
}

/// Hands the rig's loop a forward of `rec` under its own view and waits until
/// the loop has applied it and gathered its answer.
async fn forwarded(rig: &AckRig, key: u32, rec: &WireRecord) {
    rig.send(forward(rig.view.view_hash(), rec)).await;
    spin_until("the forward applies", async || {
        rig.shard.get(&key).await.is_some()
    })
    .await;
    settle().await;
}

/// Two distinct keys node 1 owns and node 2 does not.
fn two_keys(rig: &AckRig) -> (u32, u32) {
    let first = rig.key(false);
    (first, first + 1_000_000)
}

/// Two forwards of one writer that arrive in separate drains inside the
/// linger are answered by one frame naming both records.
#[tokio::test]
async fn forwards_of_two_drains_are_answered_by_one_frame() {
    let (mut rig, clock) = frozen_rig().await;
    let (first_key, second_key) = two_keys(&rig);
    let first = written_by_peer(first_key, Duration::ZERO);
    let second = written_by_peer(second_key, Duration::ZERO);
    forwarded(&rig, first_key, &first).await;
    tokio::time::advance(Duration::from_millis(2)).await;
    rig.send(forward(rig.view.view_hash(), &second)).await;
    assert_no_frame(&mut rig.peer_rx).await;

    tokio::time::advance(Duration::from_millis(4)).await;
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&first), ack_id(&second)], Vec::new())
    );
    assert_no_frame(&mut rig.peer_rx).await;
    drop(clock);
    rig.stop().await;
}

/// With no further frame, an answer leaves once the linger has passed and not
/// before.
#[tokio::test]
async fn a_quiet_loop_sends_its_answer_when_the_linger_ends() {
    let (mut rig, clock) = frozen_rig().await;
    let key = rig.key(false);
    let rec = written_by_peer(key, Duration::ZERO);
    forwarded(&rig, key, &rec).await;
    assert_no_frame(&mut rig.peer_rx).await;
    tokio::time::advance(Duration::from_millis(3)).await;
    assert_no_frame(&mut rig.peer_rx).await;

    tokio::time::advance(Duration::from_millis(3)).await;
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&rec)], Vec::new())
    );
    drop(clock);
    rig.stop().await;
}

/// A refusal of a stale resend leaves in the frame that settles an earlier
/// forward of the same writer.
#[tokio::test]
async fn a_stale_refusal_is_gathered_with_settled_answers() {
    let (mut rig, clock) = frozen_rig().await;
    let (first_key, second_key) = two_keys(&rig);
    let settled = written_by_peer(first_key, Duration::ZERO);
    let stale = written_by_peer(second_key, Duration::from_hours(1));
    forwarded(&rig, first_key, &settled).await;
    rig.send(Msg::ForwardResend {
        cache: SmolStr::new("users"),
        view_hash: rig.view.view_hash(),
        hops: 0,
        recs: vec![stale.clone()],
    })
    .await;
    assert_no_frame(&mut rig.peer_rx).await;

    tokio::time::advance(Duration::from_millis(6)).await;
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&settled)], vec![ack_id(&stale)])
    );
    drop(clock);
    rig.stop().await;
}

/// A cancelled loop sends the answers it has gathered before it returns.
#[tokio::test]
async fn a_cancelled_loop_sends_its_gathered_answers() {
    let (mut rig, clock) = frozen_rig().await;
    let key = rig.key(false);
    let rec = written_by_peer(key, Duration::ZERO);
    forwarded(&rig, key, &rec).await;
    assert_no_frame(&mut rig.peer_rx).await;

    rig.cancel.cancel();
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&rec)], Vec::new())
    );
    drop(clock);
    rig.stop().await;
}

/// A loop whose channel closes sends the answers it has gathered.
#[tokio::test]
async fn a_closed_channel_sends_the_gathered_answers() {
    let (mut rig, clock) = frozen_rig().await;
    let key = rig.key(false);
    let rec = written_by_peer(key, Duration::ZERO);
    forwarded(&rig, key, &rec).await;
    assert_no_frame(&mut rig.peer_rx).await;

    drop(std::mem::replace(&mut rig.tx, mpsc::channel(1).0));
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&rec)], Vec::new())
    );
    drop(clock);
    rig.stop().await;
}

/// A loop over a shard double that answers every forward, with the peer's
/// mesh to receive the frames.
struct ProbedLoop {
    probe: Arc<AckProbe>,
    view: Arc<OwnershipView>,
    peer_rx: mpsc::Receiver<InboundMsg>,
    mesh: Mesh,
    peer_mesh: Mesh,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl ProbedLoop {
    /// The loop on node 1, its clock frozen, sending `next` to itself one
    /// message per apply and moving the clock on by `step` at each.
    async fn start(next: Vec<InboundMsg>, step: Duration) -> (Self, FrozenClock) {
        let (node, peer) = (NodeId::from(AckRig::SELF), NodeId::from(AckRig::PEER));
        let view = Arc::new(OwnershipView::compute(
            node,
            vec![node, peer],
            std::num::NonZeroU8::new(2).expect("nonzero"),
        ));
        let (mesh, _unused) = AckRig::mesh(node).await;
        let (peer_mesh, mut peer_rx) = AckRig::mesh(peer).await;
        mesh.update_peers(vec![peer_at(peer, peer_mesh.local_addr())]);
        warm_up(&mesh, &mut peer_rx).await;
        let (tx, rx) = mpsc::channel(16);
        let probe = Arc::new(AckProbe {
            answered: Mutex::default(),
            tx,
            next: Mutex::new(VecDeque::from(next)),
            step,
        });
        let clock = freeze_clock();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(inbound_loop(
            answering_registry(&view, Arc::clone(&probe)),
            Arc::new(InboundActivity::default()),
            mesh.clone(),
            node,
            rx,
            cancel.clone(),
        ));
        let rig = Self {
            probe,
            view,
            peer_rx,
            mesh,
            peer_mesh,
            cancel,
            task,
        };
        (rig, clock)
    }

    /// Ends the loop and both meshes.
    async fn stop(self) {
        self.cancel.cancel();
        self.task.await.expect("the loop did not panic");
        self.mesh.shutdown().await;
        self.peer_mesh.shutdown().await;
    }
}

/// A message from node 2.
fn from_peer(msg: Msg) -> InboundMsg {
    InboundMsg {
        from: NodeId::from(AckRig::PEER),
        msg,
    }
}

/// While frames keep arriving, so that the timer is never waited on, an answer
/// still leaves once the linger has passed.
#[tokio::test]
async fn answers_leave_on_time_while_frames_keep_arriving() {
    let recs: Vec<WireRecord> = (0..20)
        .map(|key| written_by_peer(key, Duration::ZERO))
        .collect();
    // Each apply takes a millisecond, and the next frame is queued by then.
    let view_hash = OwnershipView::compute(
        NodeId::from(AckRig::SELF),
        vec![NodeId::from(AckRig::SELF), NodeId::from(AckRig::PEER)],
        std::num::NonZeroU8::new(2).expect("nonzero"),
    )
    .view_hash();
    let next = recs[1..]
        .iter()
        .map(|rec| from_peer(forward(view_hash, rec)))
        .collect();
    let (mut rig, clock) = ProbedLoop::start(next, Duration::from_millis(1)).await;
    assert_eq!(rig.view.view_hash(), view_hash);
    rig.probe
        .tx
        .send(from_peer(forward(view_hash, &recs[0])))
        .await
        .expect("inbound open");

    let (first, _) = next_frame(&mut rig.peer_rx).await;
    // The first answer is gathered at the end of the first millisecond, and
    // the batch that ends five later sends it with the five after it.
    assert_eq!(first, recs[..6].iter().map(ack_id).collect::<Vec<_>>());
    drop(clock);
    rig.stop().await;
}

/// An answer that falls due in the middle of a drained batch leaves before the
/// batch ends.
#[tokio::test]
async fn answers_leave_on_time_inside_a_drained_batch() {
    let recs: Vec<WireRecord> = (0..4)
        .map(|key| written_by_peer(key, Duration::ZERO))
        .collect();
    // Each apply takes three milliseconds.
    let (mut rig, clock) = ProbedLoop::start(Vec::new(), Duration::from_millis(3)).await;
    // All queued before the loop runs, so one drain takes them. Each
    // invalidation ends the run of the forward before it.
    for rec in &recs {
        for msg in [
            forward(rig.view.view_hash(), rec),
            Msg::Invalidate {
                cache: SmolStr::new("users"),
                key: rec.key.clone(),
                ver: rec.ver,
            },
        ] {
            rig.probe.tx.try_send(from_peer(msg)).expect("inbound room");
        }
    }

    // The first answer is gathered after three milliseconds and is due five
    // later, during the third run.
    let (first, _) = next_frame(&mut rig.peer_rx).await;
    assert_eq!(first, recs[..3].iter().map(ack_id).collect::<Vec<_>>());
    assert_no_frame(&mut rig.peer_rx).await;

    tokio::time::advance(Duration::from_millis(6)).await;
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&recs[3])], Vec::new())
    );
    drop(clock);
    rig.stop().await;
}

/// A writer owed a full frame of answers is sent it at once, and the rest once
/// the linger has passed.
#[tokio::test]
async fn a_full_frame_leaves_without_waiting() {
    let batch = u32::try_from(FORWARD_ACK_BATCH).expect("fits");
    let recs: Vec<WireRecord> = (0..=batch)
        .map(|key| written_by_peer(key, Duration::ZERO))
        .collect();
    let (mut rig, clock) = ProbedLoop::start(Vec::new(), Duration::ZERO).await;
    rig.probe
        .tx
        .send(from_peer(Msg::ForwardBatch {
            cache: SmolStr::new("users"),
            view_hash: rig.view.view_hash(),
            hops: 0,
            recs: recs.clone(),
        }))
        .await
        .expect("inbound open");

    let (full, refused) = next_frame(&mut rig.peer_rx).await;
    let expected: Vec<ForwardAckId> = recs.iter().map(ack_id).collect();
    assert_eq!(full, expected[..FORWARD_ACK_BATCH]);
    assert_eq!(refused, Vec::new());
    assert_no_frame(&mut rig.peer_rx).await;

    tokio::time::advance(Duration::from_millis(6)).await;
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (expected[FORWARD_ACK_BATCH..].to_vec(), Vec::new())
    );
    drop(clock);
    rig.stop().await;
}

/// This node's own records are answered to the shard at once, with no frame,
/// while a peer's answer from the same run waits.
#[tokio::test]
async fn this_nodes_own_records_are_answered_at_once() {
    let (mut rig, clock) = ProbedLoop::start(Vec::new(), Duration::ZERO).await;
    let theirs = written_by_peer(1, Duration::ZERO);
    let mut mine = written_by_peer(2, Duration::ZERO);
    mine.ver.node = NodeId::from(AckRig::SELF);
    rig.probe
        .tx
        .send(from_peer(Msg::ForwardBatch {
            cache: SmolStr::new("users"),
            view_hash: rig.view.view_hash(),
            hops: 0,
            recs: vec![mine.clone(), theirs.clone()],
        }))
        .await
        .expect("inbound open");
    spin_until("the shard is answered", async || {
        !rig.probe.answered.lock().expect("lock").is_empty()
    })
    .await;
    assert_eq!(
        *rig.probe.answered.lock().expect("lock"),
        vec![(
            NodeId::from(AckRig::SELF),
            ForwardAnswers {
                settled: vec![mine.ver],
                refused: Vec::new(),
            }
        )]
    );
    assert_no_frame(&mut rig.peer_rx).await;

    tokio::time::advance(Duration::from_millis(6)).await;
    assert_eq!(
        next_frame(&mut rig.peer_rx).await,
        (vec![ack_id(&theirs)], Vec::new())
    );
    drop(clock);
    rig.stop().await;
}
