//! The cluster side of acknowledged forwards: the frames an owner's answers
//! for forwarded records travel back in, the buffer the inbound loop gathers
//! those answers in so that one frame carries many of them ([`AckBuffer`]),
//! and the owners a writer waits for after it sends a record.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use smol_str::SmolStr;
use tokio::time::Instant;

use crate::hlc::Hlc;
use crate::net::Mesh;
use crate::node::NodeId;
use crate::store::{Awaited, ForwardAnswers, ShardOps};
use crate::wire::{self, FORWARD_ACK_BATCH, ForwardAckId, Msg};

/// The longest a closing cache or cluster waits for the forwarded writes its
/// fan-out has not taken yet and for the answers to first sends.
pub(crate) const FORWARD_CLOSE_LINGER: Duration = Duration::from_secs(1);

/// How often the wait for those answers looks at the shards.
const LINGER_POLL: Duration = Duration::from_millis(20);

/// How long an answer the inbound loop owes a writer is gathered before it is
/// due. The loop sends a due answer between two messages of a batch, or from a
/// timer while no frame arrives. A longer wait delays the writer's release of
/// its copy; a shorter one puts fewer records in each frame, down to one frame
/// per record. It is far below the writer's first resend backoff and
/// [`FORWARD_CLOSE_LINGER`].
pub(super) const FORWARD_ACK_LINGER: Duration = Duration::from_millis(5);

/// The ids of one [`Msg::ForwardAck`] toward one writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WriterAcks {
    /// The node the answered records name.
    pub(super) writer: NodeId,
    /// The records settled.
    pub(super) acks: Vec<ForwardAckId>,
    /// The records refused.
    pub(super) refused: Vec<ForwardAckId>,
}

/// `answers` grouped by the writer each record's version names, in writer
/// order, each group holding at most [`FORWARD_ACK_BATCH`] ids, `acks` and
/// `refused` together. Pure; unit tested directly.
pub(super) fn acks_by_writer(answers: &ForwardAnswers) -> Vec<WriterAcks> {
    let mut by_writer: BTreeMap<NodeId, Vec<(ForwardAckId, bool)>> = BTreeMap::new();
    let settled = answers.settled.iter().map(|ver| (ver, false));
    let refused = answers.refused.iter().map(|ver| (ver, true));
    for (ver, refused) in settled.chain(refused) {
        let id = ForwardAckId {
            wall_ms: ver.wall_ms,
            logical: ver.logical,
        };
        by_writer.entry(ver.node).or_default().push((id, refused));
    }
    let mut groups = Vec::new();
    for (writer, ids) in by_writer {
        for chunk in ids.chunks(FORWARD_ACK_BATCH) {
            let (refused, acks): (Vec<_>, Vec<_>) =
                chunk.iter().partition(|&&(_, refused)| refused);
            groups.push(WriterAcks {
                writer,
                acks: acks.into_iter().map(|(id, _)| id).collect(),
                refused: refused.into_iter().map(|(id, _)| id).collect(),
            });
        }
    }
    groups
}

/// The answers one writer is owed for one cache, not yet sent.
#[derive(Debug, Default)]
struct OwedAcks {
    /// The records settled.
    acks: Vec<ForwardAckId>,
    /// The records refused.
    refused: Vec<ForwardAckId>,
}

impl OwedAcks {
    /// Takes a frame's worth of ids out toward `writer`: at most
    /// [`FORWARD_ACK_BATCH`], the settled ones first, so that a record in both
    /// lists is never refused in a frame that leaves ahead of the one settling
    /// it.
    fn take_frame(&mut self, writer: NodeId) -> WriterAcks {
        let settled = self.acks.len().min(FORWARD_ACK_BATCH);
        let refused = self.refused.len().min(FORWARD_ACK_BATCH - settled);
        WriterAcks {
            writer,
            acks: self.acks.drain(..settled).collect(),
            refused: self.refused.drain(..refused).collect(),
        }
    }

    /// The ids held, both lists together.
    fn len(&self) -> usize {
        self.acks.len() + self.refused.len()
    }
}

/// The answers an owner has gathered for remote writers, per cache and writer.
/// It does no I/O and reads no clock: the caller passes the instants.
#[derive(Debug, Default)]
pub(super) struct AckBuffer {
    /// The answers owed, by cache and writer. No entry is empty, and each
    /// holds fewer than [`FORWARD_ACK_BATCH`] ids.
    owed: BTreeMap<(SmolStr, NodeId), OwedAcks>,
    /// When the oldest gathered answer entered, `None` while nothing is
    /// gathered.
    oldest: Option<Instant>,
}

impl AckBuffer {
    /// Gathers `answers`, given at `now` for records of `cache`, and returns
    /// the groups to deliver at once: those of `self_node`, whose records take
    /// no frame, and a full frame for each writer that reaches
    /// [`FORWARD_ACK_BATCH`] ids.
    pub(super) fn add(
        &mut self,
        cache: &SmolStr,
        self_node: NodeId,
        answers: &ForwardAnswers,
        now: Instant,
    ) -> Vec<WriterAcks> {
        let mut leaving = Vec::new();
        for group in acks_by_writer(answers) {
            if group.writer == self_node {
                leaving.push(group);
                continue;
            }
            let key = (cache.clone(), group.writer);
            let owed = self.owed.entry(key.clone()).or_default();
            owed.acks.extend(group.acks);
            owed.refused.extend(group.refused);
            while owed.len() >= FORWARD_ACK_BATCH {
                leaving.push(owed.take_frame(key.1));
            }
            if owed.len() == 0 {
                self.owed.remove(&key);
            }
        }
        if self.owed.is_empty() {
            self.oldest = None;
        } else {
            self.oldest.get_or_insert(now);
        }
        leaving
    }

    /// When the oldest gathered answer must leave, `None` while nothing is
    /// gathered. A later answer never moves it.
    pub(super) fn due(&self) -> Option<Instant> {
        self.oldest.map(|oldest| oldest + FORWARD_ACK_LINGER)
    }

    /// Takes everything gathered as frames of at most [`FORWARD_ACK_BATCH`]
    /// ids, ordered by cache and then writer.
    pub(super) fn take(&mut self) -> Vec<(SmolStr, WriterAcks)> {
        self.oldest = None;
        std::mem::take(&mut self.owed)
            .into_iter()
            .map(|((cache, writer), mut owed)| (cache, owed.take_frame(writer)))
            .collect()
    }
}

/// Whether answers that must leave by `due` leave at `now`; never with no
/// deadline. Pure; unit tested directly.
pub(super) fn flush_due(due: Option<Instant>, now: Instant) -> bool {
    due.is_some_and(|due| now >= due)
}

/// Whether a [`Msg::ForwardAck`] of `acks` settled ids and `refused` refused
/// ones holds at most [`FORWARD_ACK_BATCH`] ids, the most a receiver takes.
/// Pure; unit tested directly.
pub(super) const fn ack_frame_fits(acks: usize, refused: usize) -> bool {
    acks.saturating_add(refused) <= FORWARD_ACK_BATCH
}

/// The answers a [`Msg::ForwardAck`] of `acks` and `refused` gives for the
/// records `writer` stamped. Pure; unit tested directly.
pub(super) fn answers_of(
    writer: NodeId,
    acks: &[ForwardAckId],
    refused: &[ForwardAckId],
) -> ForwardAnswers {
    let versions = |ids: &[ForwardAckId]| {
        ids.iter()
            .map(|id| Hlc {
                wall_ms: id.wall_ms,
                logical: id.logical,
                node: writer,
            })
            .collect()
    };
    ForwardAnswers {
        settled: versions(acks),
        refused: versions(refused),
    }
}

/// Whether a writer speaking `protocol` takes a [`Msg::ForwardAck`]. Pure;
/// unit tested directly.
pub(super) const fn sends_acks_to(protocol: u16) -> bool {
    wire::peer_supports(protocol, wire::PROTOCOL_FORWARD_ACK)
}

/// Whether an owner speaking `protocol` takes a [`Msg::ForwardResend`]. An
/// owner this node does not know (`0`) takes none. Pure; unit tested directly.
pub(super) const fn takes_resends(protocol: u16) -> bool {
    wire::peer_supports(protocol, wire::PROTOCOL_FORWARD_ACK)
}

/// What a send of a record leaves its writer waiting for, given `others`, the
/// other owners of the record's part with the protocol each speaks (`0` for
/// an owner this node does not know), and `this_node` if it owns the part
/// too. Owners known to speak a protocol without acknowledgements never
/// answer, so they are not waited for; an unknown one is. A record whose
/// owners all never answer is released, and one with no owner at all is kept.
/// Pure; unit tested directly.
pub(super) fn awaited_owners(others: &[(NodeId, u16)], this_node: Option<NodeId>) -> Awaited {
    let awaited: Vec<NodeId> = others
        .iter()
        .filter(|&&(_, protocol)| protocol == 0 || sends_acks_to(protocol))
        .map(|&(node, _)| node)
        .chain(this_node)
        .collect();
    if awaited.is_empty() && !others.is_empty() {
        Awaited::Release
    } else {
        Awaited::Owners(awaited)
    }
}

/// Sends `writer` its group of answers for records of `cache`, if it is known
/// to take acknowledgements, as a [`Msg::ForwardAck`] on spare outbox room
/// ([`Mesh::send_if_spare`]), without waiting. A frame that does not get
/// through leaves its writer waiting.
pub(super) fn send_ack(mesh: &Mesh, cache: &SmolStr, group: WriterAcks) {
    let WriterAcks {
        writer,
        acks,
        refused,
    } = group;
    if sends_acks_to(mesh.peer_protocol(writer)) {
        mesh.send_if_spare(
            writer,
            Msg::ForwardAck {
                cache: cache.clone(),
                acks,
                refused,
            },
        );
    }
}

/// Gives one writer its group of answers for records of `cache` at once: this
/// node's own to `shard` directly, any other's in a frame ([`send_ack`]).
pub(super) fn deliver_acks(
    mesh: &Mesh,
    self_node: NodeId,
    cache: &SmolStr,
    shard: &dyn ShardOps,
    group: WriterAcks,
) {
    if group.writer == self_node {
        let answers = answers_of(self_node, &group.acks, &group.refused);
        shard.forward_answered(self_node, answers);
    } else {
        send_ack(mesh, cache, group);
    }
}

/// Gives each writer this owner's `answers` for the records of `cache` it
/// forwarded, without gathering them ([`deliver_acks`]).
pub(crate) fn acknowledge(
    mesh: &Mesh,
    self_node: NodeId,
    cache: &SmolStr,
    shard: &dyn ShardOps,
    answers: &ForwardAnswers,
) {
    for group in acks_by_writer(answers) {
        deliver_acks(mesh, self_node, cache, shard, group);
    }
}

/// Waits while any of `shards` has forwarded writes its fan-out has not taken
/// yet or expects the answer to a first send
/// ([`ShardOps::forwards_unacked_in_flight`]), at most `budget` over all of
/// them together.
pub(crate) async fn linger_for_acks(shards: &[Arc<dyn ShardOps>], budget: Duration) {
    let deadline = Instant::now() + budget;
    while shards
        .iter()
        .any(|shard| shard.forwards_unacked_in_flight())
    {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        tokio::time::sleep(LINGER_POLL.min(left)).await;
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU8;

    use super::*;
    use crate::ownership::{OwnershipTracker, OwnershipView, ResidencySet};
    use crate::store::{FanOutItem, Mode, PartId, Shard, encode_key};

    /// A version `node` stamped at `wall_ms`.
    fn ver(wall_ms: u64, node: u64) -> Hlc {
        Hlc {
            wall_ms,
            logical: 7,
            node: NodeId::from(node),
        }
    }

    /// The id a frame carries for [`ver`] at `wall_ms`.
    fn id(wall_ms: u64) -> ForwardAckId {
        ForwardAckId {
            wall_ms,
            logical: 7,
        }
    }

    /// Answers go out per writer, settled and refused apart, in frames of
    /// bounded size.
    #[test]
    fn acks_by_writer_groups_and_chunks() {
        let answers = ForwardAnswers {
            settled: vec![ver(1, 3), ver(2, 2)],
            refused: vec![ver(3, 3)],
        };
        assert_eq!(
            acks_by_writer(&answers),
            vec![
                WriterAcks {
                    writer: NodeId::from(2),
                    acks: vec![id(2)],
                    refused: Vec::new(),
                },
                WriterAcks {
                    writer: NodeId::from(3),
                    acks: vec![id(1)],
                    refused: vec![id(3)],
                },
            ]
        );
        assert_eq!(acks_by_writer(&ForwardAnswers::default()), Vec::new());

        let batch = u64::try_from(FORWARD_ACK_BATCH).expect("fits");
        let many = ForwardAnswers {
            settled: (0..batch).map(|n| ver(n, 2)).collect(),
            refused: (batch..batch + 3).map(|n| ver(n, 2)).collect(),
        };
        let groups = acks_by_writer(&many);
        assert_eq!(
            groups
                .iter()
                .map(|g| (g.acks.len(), g.refused.len()))
                .collect::<Vec<_>>(),
            vec![(FORWARD_ACK_BATCH, 0), (0, 3)],
            "a frame holds at most FORWARD_ACK_BATCH ids of both lists"
        );
    }

    /// A frame fits while its two lists together hold at most the batch bound,
    /// and a sum past `usize::MAX` does not wrap into range.
    #[test]
    fn an_ack_frame_fits_up_to_the_batch_bound() {
        assert!(ack_frame_fits(0, 0));
        assert!(ack_frame_fits(FORWARD_ACK_BATCH, 0));
        assert!(ack_frame_fits(0, FORWARD_ACK_BATCH));
        assert!(ack_frame_fits(FORWARD_ACK_BATCH - 1, 1));
        assert!(!ack_frame_fits(FORWARD_ACK_BATCH, 1));
        assert!(!ack_frame_fits(1, FORWARD_ACK_BATCH));
        assert!(!ack_frame_fits(FORWARD_ACK_BATCH + 1, 0));
        assert!(!ack_frame_fits(0, FORWARD_ACK_BATCH + 1));
        assert!(!ack_frame_fits(usize::MAX, 1));
        assert!(!ack_frame_fits(1, usize::MAX));
    }

    /// The ids of a frame name versions the writer stamped, each list kept
    /// apart.
    #[test]
    fn answers_of_names_the_writers_versions() {
        assert_eq!(
            answers_of(NodeId::from(4), &[id(1)], &[id(2)]),
            ForwardAnswers {
                settled: vec![ver(1, 4)],
                refused: vec![ver(2, 4)],
            }
        );
    }

    /// An owner that is unknown or speaks an older protocol takes no resend.
    #[test]
    fn resends_go_only_to_protocol_eleven() {
        assert!(!takes_resends(0), "an unknown owner");
        assert!(!takes_resends(wire::PROTOCOL_FORWARD_ACK - 1));
        assert!(takes_resends(wire::PROTOCOL_FORWARD_ACK));
        assert!(takes_resends(wire::PROTOCOL_FORWARD_ACK + 1));
    }

    /// A non-owner shard of node 1 and `count` keys it does not own.
    fn non_owner(count: usize) -> (Arc<Shard<u32, String>>, Vec<u32>) {
        let me = NodeId::from(1);
        let name = SmolStr::new("linger");
        let k = NonZeroU8::new(2).expect("nonzero");
        let (tracker, view_tx) =
            OwnershipTracker::seed(me, &[], &std::collections::HashMap::new(), &name, k);
        let view = Arc::new(OwnershipView::compute(
            me,
            vec![me, NodeId::from(77), NodeId::from(78)],
            k,
        ));
        view_tx.send(Arc::clone(&view)).expect("receiver alive");
        let shard = Shard::<u32, String>::new(name, Mode::distributed(), me, u64::MAX, None, None)
            .with_max_clock_skew(Some(Duration::from_secs(1)))
            .with_ownership(tracker, Arc::new(ResidencySet::new()));
        let keys = (0u32..100_000)
            .filter(|key| !view.owns(PartId::of_key(&encode_key(key).expect("encodes"))))
            .take(count)
            .collect();
        (Arc::new(shard), keys)
    }

    /// The versions of the forwards `shard` has queued, retained as its fan-out
    /// task would retain them.
    fn queued(shard: &Shard<u32, String>) -> Vec<Hlc> {
        shard
            .take_and_retain_for_test()
            .iter()
            .filter_map(|item| match item {
                FanOutItem::Forward(rec) => Some(rec.ver),
                _ => None,
            })
            .collect()
    }

    /// How long a wait of at most `budget` over `shards` takes.
    async fn lingered(shards: &[Arc<dyn ShardOps>], budget: Duration) -> Duration {
        let started = Instant::now();
        linger_for_acks(shards, budget).await;
        started.elapsed()
    }

    /// The wait ends once no answer to a first send is expected: at once with
    /// nothing retained or a record sent long ago, when the answer arrives,
    /// when the record's first second has passed, and otherwise at the
    /// budget, which all shards share.
    #[tokio::test(start_paused = true)]
    async fn the_linger_is_bounded_once_over_all_shards() {
        let (first, keys) = non_owner(2);
        let (second, other_keys) = non_owner(1);
        let both: [Arc<dyn ShardOps>; 2] = [Arc::clone(&first) as _, Arc::clone(&second) as _];
        assert_eq!(lingered(&both, FORWARD_CLOSE_LINGER).await, Duration::ZERO);

        first.insert(keys[0], "v".into()).await.expect("forwarded");
        second
            .insert(other_keys[0], "v".into())
            .await
            .expect("forwarded");
        assert_eq!(
            lingered(&both, FORWARD_CLOSE_LINGER).await,
            FORWARD_CLOSE_LINGER,
            "records never sent are waited for, once"
        );

        let owners = || Awaited::Owners(vec![NodeId::from(77)]);
        let sent_first = queued(&first);
        first.mark_forwards_sent(vec![(sent_first[0], owners())], 0);
        second.mark_forwards_sent(vec![(queued(&second)[0], owners())], 0);
        assert_eq!(
            lingered(&both, Duration::from_secs(10)).await,
            Duration::from_secs(1),
            "a record is waited for a second from its first send"
        );
        assert_eq!(lingered(&both, FORWARD_CLOSE_LINGER).await, Duration::ZERO);

        first.insert(keys[1], "v".into()).await.expect("forwarded");
        let ver = queued(&first)[0];
        first.mark_forwards_sent(vec![(ver, owners())], 0);
        let answering = Arc::clone(&first);
        let answer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let answers = ForwardAnswers {
                settled: vec![ver],
                ..ForwardAnswers::default()
            };
            ShardOps::forward_answered(answering.as_ref(), NodeId::from(77), answers);
        });
        let took = lingered(&both, FORWARD_CLOSE_LINGER).await;
        assert!(
            (Duration::from_millis(300)..=Duration::from_millis(300) + LINGER_POLL).contains(&took),
            "the wait ends at the poll that follows the answer: {took:?}"
        );
        answer.await.expect("the answer is given");
    }

    /// A writer that is unknown or speaks an older protocol is sent no ack.
    #[test]
    fn acks_go_only_to_protocol_eleven() {
        assert!(!sends_acks_to(0), "an unknown writer");
        assert!(!sends_acks_to(1));
        assert!(!sends_acks_to(wire::PROTOCOL_FORWARD_ACK - 1));
        assert!(sends_acks_to(wire::PROTOCOL_FORWARD_ACK));
        assert!(sends_acks_to(wire::PROTOCOL_FORWARD_ACK + 1));
    }

    /// A writer waits for the owners that can answer, and for none of a group
    /// that never does.
    #[test]
    fn awaited_owners_drop_old_protocols_and_release_an_all_old_group() {
        let (old, new, unknown, me) = (
            (NodeId::from(2), wire::PROTOCOL_FORWARD_ACK - 1),
            (NodeId::from(3), wire::PROTOCOL_FORWARD_ACK),
            (NodeId::from(4), 0),
            NodeId::from(1),
        );
        assert_eq!(
            awaited_owners(&[old, new], None),
            Awaited::Owners(vec![new.0]),
            "a mixed group keeps the owner that answers"
        );
        assert_eq!(
            awaited_owners(&[old, unknown], None),
            Awaited::Owners(vec![unknown.0]),
            "an unknown owner stays awaited"
        );
        assert_eq!(awaited_owners(&[old], None), Awaited::Release);
        assert_eq!(
            awaited_owners(&[(NodeId::from(2), 1), old], None),
            Awaited::Release
        );
        assert_eq!(
            awaited_owners(&[old], Some(me)),
            Awaited::Owners(vec![me]),
            "this node answers for a part it owns"
        );
        assert_eq!(
            awaited_owners(&[new], Some(me)),
            Awaited::Owners(vec![new.0, me])
        );
        assert_eq!(
            awaited_owners(&[], None),
            Awaited::Owners(Vec::new()),
            "a part with no owner keeps the record"
        );
    }

    /// Settled and refused answers of records node `writer` stamped.
    fn answers(writer: u64, settled: &[u64], refused: &[u64]) -> ForwardAnswers {
        ForwardAnswers {
            settled: settled.iter().map(|&ms| ver(ms, writer)).collect(),
            refused: refused.iter().map(|&ms| ver(ms, writer)).collect(),
        }
    }

    /// The group a frame toward node `writer` carries.
    fn group(writer: u64, acks: &[u64], refused: &[u64]) -> WriterAcks {
        WriterAcks {
            writer: NodeId::from(writer),
            acks: acks.iter().map(|&ms| id(ms)).collect(),
            refused: refused.iter().map(|&ms| id(ms)).collect(),
        }
    }

    /// The node that gathers in the buffer tests.
    const ME: u64 = 1;

    /// The answers of two runs toward one writer of one cache leave as one
    /// frame, settled and refused apart, and this node's own are handed back
    /// at once.
    #[test]
    fn the_buffer_gathers_runs_into_one_frame_per_writer() {
        let (me, users) = (NodeId::from(ME), SmolStr::new("users"));
        let mut buffer = AckBuffer::default();
        let now = Instant::now();
        assert_eq!(
            buffer.add(&users, me, &answers(2, &[1], &[2]), now),
            Vec::new()
        );
        let own = ForwardAnswers {
            settled: vec![ver(9, ME), ver(3, 2)],
            refused: vec![ver(4, 2)],
        };
        assert_eq!(
            buffer.add(&users, me, &own, now),
            vec![group(ME, &[9], &[])]
        );
        assert_eq!(buffer.take(), vec![(users, group(2, &[1, 3], &[2, 4]))]);
        assert_eq!(buffer.take(), Vec::new(), "taking empties the buffer");
    }

    /// Writers and caches stay apart, in cache and then writer order.
    #[test]
    fn the_buffer_keeps_writers_and_caches_apart_in_order() {
        let me = NodeId::from(ME);
        let (orders, users) = (SmolStr::new("orders"), SmolStr::new("users"));
        let mut buffer = AckBuffer::default();
        let now = Instant::now();
        buffer.add(&users, me, &answers(3, &[1], &[]), now);
        buffer.add(&users, me, &answers(2, &[2], &[]), now);
        buffer.add(&orders, me, &answers(3, &[], &[3]), now);
        assert_eq!(
            buffer.take(),
            vec![
                (orders, group(3, &[], &[3])),
                (users.clone(), group(2, &[2], &[])),
                (users, group(3, &[1], &[])),
            ]
        );
    }

    /// A writer whose ids reach the batch bound is sent a full frame at once,
    /// the rest stays, and no frame is over the bound.
    #[test]
    fn a_full_batch_leaves_at_once_and_the_rest_stays() {
        let (me, users) = (NodeId::from(ME), SmolStr::new("users"));
        let batch = u64::try_from(FORWARD_ACK_BATCH).expect("fits");
        let mut buffer = AckBuffer::default();
        let now = Instant::now();
        let most: Vec<u64> = (0..batch - 1).collect();
        assert_eq!(
            buffer.add(&users, me, &answers(2, &most, &[]), now),
            Vec::new()
        );
        let full = buffer.add(&users, me, &answers(2, &[batch], &[batch + 1]), now);
        let [frame] = full.as_slice() else {
            panic!("one full frame, not {}", full.len());
        };
        assert_eq!(
            (frame.acks.len(), frame.refused.len()),
            (FORWARD_ACK_BATCH, 0)
        );
        assert!(ack_frame_fits(frame.acks.len(), frame.refused.len()));
        assert_eq!(
            buffer.due(),
            Some(now + FORWARD_ACK_LINGER),
            "the rest keeps the deadline"
        );
        assert_eq!(
            buffer.take(),
            vec![(users.clone(), group(2, &[], &[batch + 1]))]
        );

        let exact: Vec<u64> = (0..2 * batch).collect();
        let full = buffer.add(&users, me, &answers(2, &exact, &[]), now);
        assert_eq!(
            full.iter()
                .map(|frame| (frame.acks.len(), frame.refused.len()))
                .collect::<Vec<_>>(),
            vec![(FORWARD_ACK_BATCH, 0); 2]
        );
        assert_eq!(buffer.due(), None, "nothing is left");
        assert_eq!(buffer.take(), Vec::new());
    }

    /// The deadline is the first answer's instant plus the linger, whatever
    /// joins after it, and taking everything clears it.
    #[test]
    fn the_first_answer_sets_the_deadline() {
        let (me, users) = (NodeId::from(ME), SmolStr::new("users"));
        let mut buffer = AckBuffer::default();
        let first = Instant::now();
        assert_eq!(buffer.due(), None);
        buffer.add(&users, me, &answers(ME, &[1], &[]), first);
        buffer.add(&users, me, &ForwardAnswers::default(), first);
        assert_eq!(buffer.due(), None, "nothing is owed to a remote writer");

        buffer.add(&users, me, &answers(2, &[1], &[]), first);
        let later = first + Duration::from_millis(3);
        buffer.add(&users, me, &answers(2, &[2], &[]), later);
        buffer.add(&users, me, &answers(3, &[3], &[]), later);
        assert_eq!(buffer.due(), Some(first + FORWARD_ACK_LINGER));

        buffer.take();
        assert_eq!(buffer.due(), None);
        buffer.add(&users, me, &answers(2, &[4], &[]), later);
        assert_eq!(buffer.due(), Some(later + FORWARD_ACK_LINGER));
    }

    /// A flush is due from the deadline on, and never without one.
    #[test]
    fn a_flush_is_due_from_the_deadline_on() {
        let due = Instant::now() + FORWARD_ACK_LINGER;
        let tick = Duration::from_millis(1);
        assert!(!flush_due(Some(due), due - tick));
        assert!(flush_due(Some(due), due));
        assert!(flush_due(Some(due), due + tick));
        assert!(!flush_due(None, due));
    }
}
