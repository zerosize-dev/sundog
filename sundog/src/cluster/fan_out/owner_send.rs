//! The send of one fan-out batch's frames to their owners: what each frame
//! carries, how many writes a batch lost, and the wait for an owner a
//! closing node's held forwards are bound for.

use std::collections::BTreeMap;
use std::time::Duration;

use tokio::time::Instant;

use crate::net::{Mesh, OutFrame, SendBudget};
use crate::node::NodeId;
use crate::wire::{Msg, WireRecord};

/// The longest a closing node waits, from the hand-off, for an owner missing
/// from the peer table.
const HAND_OFF_PEER_WAIT: Duration = Duration::from_secs(10);

/// How often the wait for an absent owner looks at the peer table.
const HAND_OFF_POLL: Duration = Duration::from_millis(50);

/// What a frame carries, which decides how a miss counts in [`lost_writes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FrameKind {
    /// Records of writes and forwards.
    Records,
    /// Records the skew hold of a closing node handed off.
    HandOff,
    /// The invalidation of one departed write.
    Invalidation,
    /// Records a writer sends again, retained until answered.
    Resend,
}

/// One frame of a fan-out batch and the owners it goes to. A
/// [`FrameKind::HandOff`] frame with no owner is sent nowhere and counts as
/// taken by none.
pub(super) struct OwnerFrame {
    pub(super) frame: OutFrame,
    pub(super) targets: Vec<NodeId>,
    pub(super) kind: FrameKind,
}

/// Each owner `frames` targets, with the indices of its frames in order.
/// Pure; unit tested directly.
pub(super) fn frames_by_owner(frames: &[OwnerFrame]) -> Vec<(NodeId, Vec<usize>)> {
    let mut by_owner: BTreeMap<NodeId, Vec<usize>> = BTreeMap::new();
    for (i, frame) in frames.iter().enumerate() {
        for &owner in &frame.targets {
            by_owner.entry(owner).or_default().push(i);
        }
    }
    by_owner.into_iter().collect()
}

/// How many writes `frames` lost, given how many of its targets took each
/// frame (`delivered`):
///
/// - the records of a record frame no target took that this node does not
///   store (`!stored`). No owner's outbox took the first send; a retained
///   record is sent again. A record this node stores is not lost: the owners
///   it missed are marked dirty and anti-entropy carries it;
/// - every record of a hand-off frame no target took, a frame with no target
///   included, whatever `stored` answers: the closing node discards what it
///   holds, and its own re-apply of a still skewed record keeps nothing. An
///   owner that received the same forward from the writer holds its own copy,
///   so this is an upper bound on the loss;
/// - the write of an invalidation frame some target missed.
///
/// A resend frame counts nothing: its records stay retained whether or not a
/// target takes it.
///
/// Pure; unit tested directly.
pub(super) fn lost_writes(
    frames: &[OwnerFrame],
    delivered: &[usize],
    stored: impl Fn(&WireRecord) -> bool,
) -> u64 {
    frames
        .iter()
        .zip(delivered)
        .map(|(frame, &took)| match (frame.kind, &frame.frame.msg) {
            (FrameKind::Invalidation, Msg::Invalidate { .. }) if took < frame.targets.len() => 1,
            (FrameKind::Records, Msg::ForwardBatch { recs, .. }) if took == 0 => {
                recs.iter().filter(|rec| !stored(rec)).count()
            }
            (FrameKind::HandOff, Msg::ForwardBatch { recs, .. }) if took == 0 => recs.len(),
            _ => 0,
        })
        .map(|n| u64::try_from(n).unwrap_or(u64::MAX))
        .sum()
}

/// How long after the hand-off an owner missing from the peer table is waited
/// for: `stall_timeout`, capped at [`HAND_OFF_PEER_WAIT`]. The wait is
/// measured from the hand-off, not from the send, so a drain that reaches its
/// held forwards after it has passed does not wait. Pure; unit tested
/// directly.
pub(super) fn hand_off_wait(stall_timeout: Duration) -> Duration {
    stall_timeout.min(HAND_OFF_PEER_WAIT)
}

/// When the send of one owner's frames, those of `frames` at `ids`, waits for
/// an owner missing from the peer table: until `wait_until` if a held forward
/// is among them, which has no other copy here, and not at all otherwise.
/// Pure; unit tested directly.
pub(super) fn owner_wait(
    frames: &[OwnerFrame],
    ids: &[usize],
    wait_until: Option<Instant>,
) -> Option<Instant> {
    wait_until.filter(|_| ids.iter().any(|&i| frames[i].kind == FrameKind::HandOff))
}

/// What one send to an owner of held forwards left behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LastSend {
    /// Every frame is in the owner's outbox.
    all_placed: bool,
    /// The handle the send used is still the owner's in the peer table once
    /// the send returns.
    handle_kept: bool,
}

/// What [`send_to_owner`] does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerSendStep {
    /// Send the frames not yet placed.
    Send,
    /// Look at the peer table again after this long.
    Wait(Duration),
    /// Send no more.
    Stop,
}

/// Whether to send to an owner of held forwards now, look again, or stop,
/// given what the `last` send left (`None` before the first), whether the
/// owner is in the peer table (`peer_live`), and the `deadline` of the wait.
/// A send that placed everything, or whose handle is still the owner's in the
/// table, is the last: an owner that took nothing through a handle it keeps is
/// stalled, and gets no second one. An owner absent from the table is waited
/// for until `deadline`, one whose handle was replaced is sent to again before
/// it, and one that is there for the first send is sent to even past it.
/// Pure; unit tested directly.
fn owner_send_step(
    last: Option<LastSend>,
    peer_live: bool,
    now: Instant,
    deadline: Instant,
) -> OwnerSendStep {
    if last.is_some_and(|sent| sent.all_placed || sent.handle_kept) {
        return OwnerSendStep::Stop;
    }
    let left = deadline.saturating_duration_since(now);
    if peer_live && (last.is_none() || !left.is_zero()) {
        OwnerSendStep::Send
    } else if !peer_live && !left.is_zero() {
        OwnerSendStep::Wait(HAND_OFF_POLL.min(left))
    } else {
        OwnerSendStep::Stop
    }
}

/// Places `frames` in `peer`'s outbox and answers how many, from the front,
/// went in. With `wait_until` unset this is [`Mesh::send_frames_within`]. With
/// it set the frames include held forwards of a closing node, which discards
/// them once sent: an owner missing from the peer table is waited for until then
/// ([`owner_send_step`]), and every frame for that owner, record and
/// invalidation frames included, waits with them, in order. The loop cannot
/// spin, since a repeated send needs the table's entry to differ from the one
/// the last send used, and a kept handle with a closed outbox ends it.
pub(super) async fn send_to_owner(
    mesh: &Mesh,
    peer: NodeId,
    frames: Vec<OutFrame>,
    budget: SendBudget,
    wait_until: Option<Instant>,
) -> usize {
    let Some(deadline) = wait_until else {
        return mesh.send_frames_within(peer, frames, budget).await;
    };
    let mut placed = 0;
    let mut last = None;
    let mut waiting = false;
    loop {
        match owner_send_step(last, mesh.peer_is_live(peer), Instant::now(), deadline) {
            OwnerSendStep::Send => {
                let (took, handle_kept) = mesh
                    .send_frames_reporting_handle(peer, frames[placed..].to_vec(), budget)
                    .await;
                placed += took;
                last = Some(LastSend {
                    all_placed: placed == frames.len(),
                    handle_kept,
                });
            }
            OwnerSendStep::Wait(pause) => {
                if !waiting {
                    waiting = true;
                    tracing::debug!(
                        %peer,
                        "waiting for an owner of held forwards to return to the peer table"
                    );
                }
                tokio::time::sleep(pause).await;
            }
            OwnerSendStep::Stop => return placed,
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use smol_str::SmolStr;

    use super::*;
    use crate::hlc::Hlc;
    use crate::net::{batch_forward, batch_resend};

    fn record(key: u32) -> WireRecord {
        WireRecord {
            key: postcard::to_stdvec(&key)
                .expect("a u32 key always postcard-encodes")
                .into(),
            value: Some(Bytes::from_static(b"\x01v")),
            ver: Hlc {
                wall_ms: 1,
                logical: 0,
                node: NodeId::from(1),
            },
            expires_at_ms: None,
        }
    }

    /// An [`OwnerFrame`] for `msg`, sent to `targets`.
    fn owner_frame(msg: Msg, targets: &[u64], kind: FrameKind) -> OwnerFrame {
        OwnerFrame {
            frame: OutFrame::new(msg).expect("encodes"),
            targets: targets.iter().copied().map(NodeId::from).collect(),
            kind,
        }
    }

    /// A `ForwardBatch` of one record for each of `keys`.
    fn forward_of(keys: &[u32]) -> Msg {
        let records = keys.iter().copied().map(record).collect();
        batch_forward(&SmolStr::new("c"), 7, 0, records).remove(0)
    }

    /// An invalidation of `key`.
    fn invalidation_of(key: u32) -> Msg {
        let rec = record(key);
        Msg::Invalidate {
            cache: SmolStr::new("c"),
            key: rec.key,
            ver: rec.ver,
        }
    }

    #[test]
    fn frames_by_owner_lists_each_owner_s_frames_in_batch_order() {
        let frames = [
            owner_frame(forward_of(&[1]), &[2, 3], FrameKind::Records),
            owner_frame(forward_of(&[2]), &[3], FrameKind::HandOff),
            owner_frame(invalidation_of(3), &[2], FrameKind::Invalidation),
            owner_frame(invalidation_of(4), &[3, 4], FrameKind::Invalidation),
        ];
        assert_eq!(
            frames_by_owner(&frames),
            vec![
                (NodeId::from(2), vec![0, 2]),
                (NodeId::from(3), vec![0, 1, 3]),
                (NodeId::from(4), vec![3]),
            ],
            "an owner's records come before its invalidations, in the order they were built"
        );
        assert_eq!(frames_by_owner(&[]), Vec::new());
    }

    #[test]
    fn lost_writes_counts_unstored_records_no_owner_took_and_invalidations_an_owner_missed() {
        let stored_even = |rec: &WireRecord| {
            let key: u32 = postcard::from_bytes(&rec.key).expect("a u32 key");
            key.is_multiple_of(2)
        };
        let frames = [
            owner_frame(forward_of(&[1]), &[2, 3], FrameKind::Records),
            owner_frame(forward_of(&[2]), &[2, 3], FrameKind::Records),
            owner_frame(invalidation_of(3), &[2, 3], FrameKind::Invalidation),
        ];
        // (how many targets took each frame, writes lost)
        let table: [([usize; 3], u64); 6] = [
            ([2, 2, 2], 0),
            ([1, 1, 2], 0),
            ([0, 2, 2], 1),
            ([0, 0, 2], 1),
            ([2, 2, 1], 1),
            ([0, 0, 0], 2),
        ];
        for (delivered, lost) in table {
            assert_eq!(
                lost_writes(&frames, &delivered, stored_even),
                lost,
                "delivered {delivered:?}"
            );
        }
        assert_eq!(
            lost_writes(&frames[..2], &[0, 0], |_| false),
            2,
            "a non-owner stores none of what it forwards"
        );
    }

    #[test]
    fn lost_writes_counts_every_handed_record_no_owner_took() {
        let frames = [
            owner_frame(forward_of(&[1, 2]), &[2, 3], FrameKind::HandOff),
            owner_frame(forward_of(&[3]), &[], FrameKind::HandOff),
            owner_frame(forward_of(&[4]), &[2, 3], FrameKind::Records),
        ];
        let stored = |_: &WireRecord| true;
        assert_eq!(
            lost_writes(&frames, &[0, 0, 0], stored),
            3,
            "a handed record counts though this node stores it, with or without an owner"
        );
        assert_eq!(
            lost_writes(&frames, &[1, 0, 0], stored),
            1,
            "one owner taking a frame keeps its records"
        );
    }

    #[test]
    fn lost_writes_ignores_resend_frames() {
        let resend = batch_resend(&SmolStr::new("c"), 7, vec![record(1)]).remove(0);
        let frames = [owner_frame(resend, &[2, 3], FrameKind::Resend)];
        for delivered in [0, 1, 2] {
            assert_eq!(
                lost_writes(&frames, &[delivered], |_| false),
                0,
                "{delivered} targets took it"
            );
        }
    }

    #[test]
    fn only_an_owner_of_held_forwards_is_waited_for() {
        let frames = [
            owner_frame(forward_of(&[1]), &[2, 4], FrameKind::HandOff),
            owner_frame(forward_of(&[2]), &[3, 4], FrameKind::Records),
            owner_frame(invalidation_of(3), &[3, 4], FrameKind::Invalidation),
        ];
        let deadline = Instant::now() + Duration::from_secs(1);
        let by_owner = frames_by_owner(&frames);
        for (wait_until, expected) in [
            (Some(deadline), [Some(deadline), None, Some(deadline)]),
            (None, [None; 3]),
        ] {
            let waits: Vec<Option<Instant>> = by_owner
                .iter()
                .map(|(_, ids)| owner_wait(&frames, ids, wait_until))
                .collect();
            assert_eq!(waits, expected, "owners 2, 3 and 4, {wait_until:?}");
        }
    }

    #[test]
    fn the_hand_off_wait_is_the_stall_timeout_capped_at_ten_seconds() {
        for (stall, wait) in [
            (Duration::from_secs(1), Duration::from_secs(1)),
            (Duration::from_secs(10), Duration::from_secs(10)),
            (Duration::from_hours(1), Duration::from_secs(10)),
            (Duration::MAX, Duration::from_secs(10)),
        ] {
            assert_eq!(hand_off_wait(stall), wait, "stall timeout {stall:?}");
        }
    }

    #[test]
    fn a_hand_off_send_waits_for_an_absent_owner_until_the_deadline() {
        let now = Instant::now();
        let ahead = now + Duration::from_secs(1);
        let near = now + Duration::from_millis(20);
        let past = now
            .checked_sub(Duration::from_millis(1))
            .expect("a recent instant");
        let sent = |all_placed, handle_kept| {
            Some(LastSend {
                all_placed,
                handle_kept,
            })
        };
        // (last send, peer live now, deadline, step)
        let table = [
            // The first send.
            (None, true, ahead, OwnerSendStep::Send),
            (None, true, past, OwnerSendStep::Send),
            (None, false, ahead, OwnerSendStep::Wait(HAND_OFF_POLL)),
            (
                None,
                false,
                near,
                OwnerSendStep::Wait(Duration::from_millis(20)),
            ),
            (None, false, now, OwnerSendStep::Stop),
            (None, false, past, OwnerSendStep::Stop),
            // Everything placed.
            (sent(true, true), true, ahead, OwnerSendStep::Stop),
            (sent(true, false), false, ahead, OwnerSendStep::Stop),
            // An owner that keeps its handle and took nothing, or only part.
            (sent(false, true), true, ahead, OwnerSendStep::Stop),
            (sent(false, true), false, ahead, OwnerSendStep::Stop),
            // An owner whose handle was removed or replaced mid-send.
            (
                sent(false, false),
                false,
                ahead,
                OwnerSendStep::Wait(HAND_OFF_POLL),
            ),
            (sent(false, false), true, ahead, OwnerSendStep::Send),
            (sent(false, false), true, past, OwnerSendStep::Stop),
            (sent(false, false), false, past, OwnerSendStep::Stop),
        ];
        for (last, peer_live, deadline, step) in table {
            assert_eq!(
                owner_send_step(last, peer_live, now, deadline),
                step,
                "last {last:?}, live {peer_live}, left {:?}",
                deadline.saturating_duration_since(now)
            );
        }
    }

    /// Real loopback meshes, which the `sim` transport cannot serve.
    #[cfg(not(feature = "sim"))]
    mod meshes {
        use std::sync::Arc;

        use super::*;
        use crate::net::test_support::{
            BucketPullHandler, end_writer, outbox_queued, peer_at, spawn_mesh,
        };

        const SENDER: u64 = 1;
        const OWNER: u64 = 2;
        const BUDGET: SendBudget = SendBudget::Idle(Duration::from_secs(10));

        fn frames() -> Vec<OutFrame> {
            [forward_of(&[1]), forward_of(&[2])]
                .into_iter()
                .map(|msg| OutFrame::new(msg).expect("encodes"))
                .collect()
        }

        /// The sending mesh, its replicate outboxes one frame each.
        async fn one_slot_sender() -> Mesh {
            let config = crate::config::ClusterConfig {
                outbox_capacity: 1,
                ..crate::config::ClusterConfig::default()
            };
            let addr = "127.0.0.1:0".parse().expect("valid loopback addr");
            let (sender, _inbound) = Mesh::spawn(
                addr,
                NodeId::from(SENDER),
                1,
                &config,
                Arc::new(BucketPullHandler::default()),
            )
            .await
            .expect("bind loopback");
            sender
        }

        #[tokio::test]
        async fn send_to_owner_places_frames_once_the_peer_returns_to_the_table() {
            let handler = || Arc::new(BucketPullHandler::default());
            let (sender, _inbound) = spawn_mesh(NodeId::from(SENDER), handler()).await;
            let (owner, mut owner_inbound) = spawn_mesh(NodeId::from(OWNER), handler()).await;
            let deadline = Instant::now() + Duration::from_secs(60);
            let task = tokio::spawn({
                let sender = sender.clone();
                async move {
                    send_to_owner(
                        &sender,
                        NodeId::from(OWNER),
                        frames(),
                        BUDGET,
                        Some(deadline),
                    )
                    .await
                }
            });

            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!task.is_finished(), "an absent owner is waited for");
            sender.update_peers(vec![peer_at(NodeId::from(OWNER), owner.local_addr())]);

            let placed = tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .expect("the send ends once the owner is back")
                .expect("the send does not panic");
            assert_eq!(placed, 2);
            for _ in 0..2 {
                let msg = tokio::time::timeout(Duration::from_secs(10), owner_inbound.recv())
                    .await
                    .expect("the owner hears within the bound")
                    .expect("the owner's inbound stays open")
                    .msg;
                assert!(matches!(msg, Msg::ForwardBatch { .. }), "{msg:?}");
            }
            sender.shutdown().await;
            owner.shutdown().await;
        }

        #[tokio::test]
        async fn send_to_owner_gives_up_on_an_owner_that_never_returns() {
            let (sender, _inbound) =
                spawn_mesh(NodeId::from(SENDER), Arc::new(BucketPullHandler::default())).await;
            let started = Instant::now();
            let deadline = started + Duration::from_millis(200);

            let placed = tokio::time::timeout(
                Duration::from_secs(10),
                send_to_owner(
                    &sender,
                    NodeId::from(OWNER),
                    frames(),
                    BUDGET,
                    Some(deadline),
                ),
            )
            .await
            .expect("the wait ends at its deadline");

            assert_eq!(placed, 0);
            assert!(started.elapsed() >= Duration::from_millis(200));
            sender.shutdown().await;
        }

        /// An owner removed from the table mid-send is waited for, and once
        /// back is sent the frames its first outbox did not take, no others.
        #[tokio::test]
        async fn send_to_owner_sends_the_rest_to_an_owner_removed_mid_send() {
            let sender = one_slot_sender().await;
            let (owner, mut owner_inbound) =
                spawn_mesh(NodeId::from(OWNER), Arc::new(BucketPullHandler::default())).await;
            let unreachable = "127.0.0.1:1".parse().expect("valid addr");
            sender.update_peers(vec![peer_at(NodeId::from(OWNER), unreachable)]);
            let keys: Vec<u32> = (0..8).collect();
            let many: Vec<OutFrame> = keys
                .iter()
                .map(|&key| OutFrame::new(forward_of(&[key])).expect("encodes"))
                .collect();
            let deadline = Instant::now() + Duration::from_secs(60);
            let task = tokio::spawn({
                let sender = sender.clone();
                async move {
                    send_to_owner(
                        &sender,
                        NodeId::from(OWNER),
                        many,
                        SendBudget::Idle(Duration::from_secs(60)),
                        Some(deadline),
                    )
                    .await
                }
            });

            // On this current-thread runtime the send runs until its outbox
            // is full before this sleep ends.
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!task.is_finished(), "the send waits for outbox room");
            sender.update_peers(Vec::new());
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(!task.is_finished(), "a removed owner is waited for");
            sender.update_peers(vec![peer_at(NodeId::from(OWNER), owner.local_addr())]);

            let placed = tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .expect("the send ends once the owner is back")
                .expect("the send does not panic");
            assert_eq!(placed, keys.len(), "each frame is placed once");
            let mut heard: Vec<u32> = Vec::new();
            while heard.last() != keys.last() {
                let msg = tokio::time::timeout(Duration::from_secs(10), owner_inbound.recv())
                    .await
                    .expect("the owner hears within the bound")
                    .expect("the owner's inbound stays open")
                    .msg;
                let Msg::ForwardBatch { recs, .. } = msg else {
                    panic!("a forward batch: {msg:?}");
                };
                heard.extend(
                    recs.iter()
                        .map(|rec| postcard::from_bytes::<u32>(&rec.key).expect("a u32 key")),
                );
            }
            assert!(
                heard.len() < keys.len(),
                "the frames placed before the removal are not sent again: {heard:?}"
            );
            assert_eq!(heard, keys[keys.len() - heard.len()..]);
            sender.shutdown().await;
            owner.shutdown().await;
        }

        /// One [`Mesh::update_peers`] that moves the owner to another address
        /// replaces its handle mid-send, and the frames the first handle did
        /// not take go to the second.
        #[tokio::test]
        async fn send_to_owner_sends_the_rest_to_an_owner_that_changes_address_mid_send() {
            let sender = one_slot_sender().await;
            let (owner, mut owner_inbound) =
                spawn_mesh(NodeId::from(OWNER), Arc::new(BucketPullHandler::default())).await;
            let unreachable = "127.0.0.1:1".parse().expect("valid addr");
            sender.update_peers(vec![peer_at(NodeId::from(OWNER), unreachable)]);
            let keys: Vec<u32> = (0..8).collect();
            let many: Vec<OutFrame> = keys
                .iter()
                .map(|&key| OutFrame::new(forward_of(&[key])).expect("encodes"))
                .collect();
            let deadline = Instant::now() + Duration::from_secs(60);
            let task = tokio::spawn({
                let sender = sender.clone();
                async move {
                    send_to_owner(
                        &sender,
                        NodeId::from(OWNER),
                        many,
                        SendBudget::Idle(Duration::from_secs(60)),
                        Some(deadline),
                    )
                    .await
                }
            });
            tokio::time::timeout(Duration::from_secs(30), async {
                while outbox_queued(&sender, NodeId::from(OWNER)) == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the send fills the owner's one slot");

            sender.update_peers(vec![peer_at(NodeId::from(OWNER), owner.local_addr())]);

            let placed = tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .expect("the send ends once the new handle takes the rest")
                .expect("the send does not panic");
            assert_eq!(placed, keys.len(), "each frame is placed once");
            let mut heard: Vec<u32> = Vec::new();
            while heard.last() != keys.last() {
                let msg = tokio::time::timeout(Duration::from_secs(30), owner_inbound.recv())
                    .await
                    .expect("the owner hears within the bound")
                    .expect("the owner's inbound stays open")
                    .msg;
                let Msg::ForwardBatch { recs, .. } = msg else {
                    panic!("a forward batch: {msg:?}");
                };
                heard.extend(
                    recs.iter()
                        .map(|rec| postcard::from_bytes::<u32>(&rec.key).expect("a u32 key")),
                );
            }
            assert!(
                heard.len() < keys.len(),
                "the frame the first handle took is not sent again: {heard:?}"
            );
            assert_eq!(heard, keys[keys.len() - heard.len()..]);
            sender.shutdown().await;
            owner.shutdown().await;
        }

        /// A handle that stays in the table with its outbox closed gets one
        /// send, whatever is left of the wait.
        #[tokio::test]
        async fn send_to_owner_sends_once_through_a_kept_handle_with_a_closed_outbox() {
            let recorder = metrics_util::debugging::DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            let _guard = metrics::set_default_local_recorder(&recorder);
            let sender = one_slot_sender().await;
            let unreachable = "127.0.0.1:1".parse().expect("valid addr");
            sender.update_peers(vec![peer_at(NodeId::from(OWNER), unreachable)]);
            end_writer(&sender, NodeId::from(OWNER)).await;
            let deadline = Instant::now() + Duration::from_secs(5);

            let placed = tokio::time::timeout(
                Duration::from_secs(30),
                send_to_owner(
                    &sender,
                    NodeId::from(OWNER),
                    frames(),
                    BUDGET,
                    Some(deadline),
                ),
            )
            .await
            .expect("a closed outbox ends the send");

            assert_eq!(placed, 0);
            let dropped: u64 = snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| key.key().name() == "sundog_backlog_dropped_total")
                .map(|(_, _, _, value)| match value {
                    metrics_util::debugging::DebugValue::Counter(count) => count,
                    other => panic!("a counter: {other:?}"),
                })
                .sum();
            assert_eq!(dropped, 2, "one send drops each frame once");
            sender.shutdown().await;
        }

        /// A live owner that takes nothing gets one send: the wait is for an
        /// absent owner, so a long deadline does not hold a stalled one.
        #[tokio::test]
        async fn send_to_owner_gives_a_stalled_live_owner_no_second_send() {
            let sender = one_slot_sender().await;
            let unreachable = "127.0.0.1:1".parse().expect("valid addr");
            sender.update_peers(vec![peer_at(NodeId::from(OWNER), unreachable)]);
            let many: Vec<OutFrame> = std::iter::repeat_with(frames).take(4).flatten().collect();
            let sent = many.len();
            let started = Instant::now();
            let deadline = started + Duration::from_secs(60);

            let placed = tokio::time::timeout(
                Duration::from_secs(10),
                send_to_owner(
                    &sender,
                    NodeId::from(OWNER),
                    many,
                    SendBudget::Idle(Duration::from_millis(300)),
                    Some(deadline),
                ),
            )
            .await
            .expect("a stalled live owner ends the send");

            assert!(placed < sent, "the owner stalls: {placed} of {sent}");
            // A send that loops on a stalled owner never yields, so the
            // timeout above cannot cut it short: the time taken shows it.
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "well inside the deadline: {:?}",
                started.elapsed()
            );
            sender.shutdown().await;
        }
    }
}
