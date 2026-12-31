//! Fans a cache's locally applied and forwarded writes out over the mesh,
//! per [`Mode`]: broadcast for `Invalidation`/`Replicated`, grouped by exact
//! target-peer set for `Distributed`. `Shard` holds no handle to `net::Mesh`,
//! so this is the one place a write's mode decides who hears about it.
//!
//! The queue holds keys and the version each was written at. The drain reads
//! the written view back: a write still stored travels as a record, a lapsed
//! one with its past deadline, and a write whose entry is gone travels as an
//! invalidation of the version written, so a peer that receives it stops
//! serving the value the write replaced.
//!
//! Only a write some peer takes is read back ([`Audience`]). A write of a
//! node with no live peer, or of a part this node solely owns, is left
//! unread, so it costs no disk read when its value is spilled.

mod owner_send;

use std::collections::HashSet;
use std::hash::Hash;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::join_all;
use serde::Serialize;
use serde::de::DeserializeOwned;
use smol_str::SmolStr;
use tokio_util::sync::CancellationToken;

use self::owner_send::{
    FrameKind, OwnerFrame, frames_by_owner, hand_off_wait, lost_writes, owner_wait, send_to_owner,
};
use super::forward_ack::{acknowledge, awaited_owners, takes_resends};
use super::turns::{TURN_RECORDS, in_turns};
use super::{Cluster, group_in_order};
use crate::hlc::Hlc;
use crate::net::{
    Mesh, MsgClass, OutFrame, SendBudget, batch_forward, batch_replicate, batch_resend,
};
use crate::node::NodeId;
use crate::ownership::OwnershipView;
use crate::store::{
    Awaited, Backlog, FanOutItem, FanOutQueue, FanOutRecords, ForwardAnswers, Mode, PartId, Shard,
    ShardOps, encode_key, newest_per_backlog, newest_per_key,
};
use crate::wire::{self, Msg, WireRecord};

/// Drains one opened cache's queue of locally written keys and fans them out
/// over the mesh per [`Mode`]; `Shard` holds no handle to `net::Mesh`. A
/// `get_or_load` read-through fill fans out too, letting other
/// `Replicated`-mode peers skip their own loader call.
///
/// Each iteration takes the whole backlog at once, collapses each key's
/// writes to its newest ([`newest_per_backlog`]) and sends it in turns of up
/// to [`TURN_RECORDS`] writes, yielding to the runtime between turns, so a
/// burst of writes costs one round of per-peer sends per turn, not one per
/// write, and leaves other tasks a worker however long the burst runs (see
/// [`turns`](super::turns)). See [`FanOutQueue`] for why nothing drops for
/// arriving too fast.
///
/// Before any of a backlog is sent, its forwards are retained
/// ([`retain_backlog`]), so no owner answers for a record the ledger has not
/// seen.
pub(crate) async fn fan_out_task<K, V>(
    shard: Arc<Shard<K, V>>,
    cluster: Cluster,
    queue: Arc<FanOutQueue<FanOutItem<K>>>,
    cache_name: SmolStr,
    mode: Mode,
    cancel: CancellationToken,
) where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    loop {
        // A drained backlog in flight is never raced against `cancel`: a
        // write already acknowledged to the caller goes out, or is
        // forwarded, before this task ends. Cancellation is observed between
        // backlogs, and one last drain covers what arrived after the final
        // wake-up.
        let backlog = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = queue.wait_nonempty() => queue.take_backlog(),
        };
        let items = retain_backlog(&shard, backlog).await;
        in_turns(newest_per_backlog(items), |turn| {
            fan_out_batch(&shard, &cluster, &cache_name, mode, turn)
        })
        .await;
    }
    let items = retain_backlog(&shard, queue.take_backlog()).await;
    in_turns(newest_per_backlog(items), |turn| {
        fan_out_batch(&shard, &cluster, &cache_name, mode, turn)
    })
    .await;
}

/// Retains the forwards of a whole taken backlog
/// ([`Shard::retain_forwards`]) before any of it is sent, [`TURN_RECORDS`]
/// items per hold of the ledger lock with a yield between holds, then gives
/// the items out. The queue is not idle until the last of them is retained.
async fn retain_backlog<K, V>(
    shard: &Shard<K, V>,
    backlog: Backlog<'_, FanOutItem<K>>,
) -> Vec<FanOutItem<K>>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    for (i, chunk) in backlog.items().chunks(TURN_RECORDS).enumerate() {
        if i > 0 {
            tokio::task::yield_now().await;
        }
        shard.retain_forwards(chunk);
    }
    backlog.into_items()
}

/// One [`group_by_owner_set`] group: `records`, all sharing `owners` as
/// their bucket's exact target-peer set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OwnerGroup {
    pub(super) owners: Vec<NodeId>,
    pub(super) records: Vec<WireRecord>,
}

/// Groups `records` by the exact target-peer set each replicates to: its
/// part's live owners under `view`, self excluded. Pure and mesh-free, so
/// [`fan_out_to_owners`] and its unit tests build on it directly.
/// Records whose parts share an owner set land in the same group, so
/// replicating them costs one round trip per group, not one per record.
pub(super) fn group_by_owner_set(
    view: &OwnershipView,
    self_node: NodeId,
    records: Vec<WireRecord>,
) -> Vec<OwnerGroup> {
    group_in_order(records.into_iter().map(|rec| {
        let mut owners: Vec<NodeId> = view
            .owners_of(PartId::of_key(&rec.key))
            .iter()
            .copied()
            .filter(|&n| n != self_node)
            .collect();
        owners.sort_unstable();
        (owners, [rec])
    }))
    .into_iter()
    .map(|(owners, records)| OwnerGroup { owners, records })
    .collect()
}

/// Whether a `Mode::Invalidation` write travels to a peer speaking
/// `peer_protocol` as the writer's merged record instead of a bare
/// [`Msg::Invalidate`]: the cache's resolver merges, and the peer speaks
/// [`wire::PROTOCOL_INVALIDATION_FOLD`], so it folds the record into a key it
/// holds and ignores it otherwise. Any other peer, and any cache whose
/// resolver does not merge, gets the invalidation. Pure; unit tested
/// directly.
pub(super) const fn invalidation_ships_values(merges: bool, peer_protocol: u16) -> bool {
    merges && wire::peer_supports(peer_protocol, wire::PROTOCOL_INVALIDATION_FOLD)
}

/// One [`Msg::Invalidate`] per record in `records`.
fn invalidations(cache_name: &SmolStr, records: Vec<WireRecord>) -> Vec<Msg> {
    records
        .into_iter()
        .map(|rec| Msg::Invalidate {
            cache: cache_name.clone(),
            key: rec.key,
            ver: rec.ver,
        })
        .collect()
}

/// What a peer that folds receives for `records`: each live record as a
/// replicate frame, batched, and each tombstone as an invalidation. A live
/// record whose frame would pass [`wire::MAX_FRAME`] cannot encode, and an
/// `Invalidation` cache runs no anti-entropy to repair a record that never
/// arrives, so it travels as an invalidation too and the peer drops its stale
/// copy. Pure; unit tested directly.
fn fold_msgs(cache_name: &SmolStr, records: Vec<WireRecord>) -> Vec<Msg> {
    let (shipped, invalidated): (Vec<_>, Vec<_>) = records.into_iter().partition(|rec| {
        !rec.is_tombstone()
            && wire::replicate_frame_len(
                cache_name.len(),
                rec.key.len(),
                rec.value.as_ref().map_or(0, Bytes::len),
            ) <= wire::MAX_FRAME
    });
    let mut msgs = batch_replicate(cache_name, shipped);
    msgs.extend(invalidations(cache_name, invalidated));
    msgs
}

/// The peers that receive one set of messages from a `Mode::Invalidation`
/// write.
#[derive(Debug, Clone, PartialEq, Eq)]
struct InvalidationSend {
    peers: Vec<NodeId>,
    msgs: Vec<Msg>,
}

/// What a `Mode::Invalidation` write of `records` sends each of `peers`, each
/// a node with the protocol it speaks: the sends, one per distinct message
/// set, in the order folding peers then older peers. A peer for which
/// [`invalidation_ships_values`] holds receives [`fold_msgs`], every other
/// peer [`invalidations`]; a set with no peer is left out. Pure; unit tested
/// directly.
fn invalidation_sends(
    merges: bool,
    peers: &[(NodeId, u16)],
    cache_name: &SmolStr,
    records: Vec<WireRecord>,
) -> Vec<InvalidationSend> {
    let (folding, dropping): (Vec<_>, Vec<_>) = peers
        .iter()
        .partition(|(_, protocol)| invalidation_ships_values(merges, *protocol));
    let nodes = |group: Vec<&(NodeId, u16)>| group.into_iter().map(|&(node, _)| node).collect();
    let mut sends = Vec::new();
    if !folding.is_empty() {
        sends.push(InvalidationSend {
            peers: nodes(folding),
            msgs: fold_msgs(cache_name, records.clone()),
        });
    }
    if !dropping.is_empty() {
        sends.push(InvalidationSend {
            peers: nodes(dropping),
            msgs: invalidations(cache_name, records),
        });
    }
    sends
}

/// Encodes each of `msgs` into an [`OutFrame`], dropping (and logging) any
/// that fails to encode, and answers how many did: the one fan-out encoding
/// policy every send site in this module shares.
fn encode_frames(msgs: Vec<Msg>) -> (Vec<OutFrame>, usize) {
    let mut unencoded = 0;
    let frames = msgs
        .into_iter()
        .filter_map(|msg| match OutFrame::new(msg) {
            Ok(frame) => Some(frame),
            Err(error) => {
                tracing::warn!(%error, "failed to encode outbound message; dropped");
                unencoded += 1;
                None
            }
        })
        .collect();
    (frames, unencoded)
}

/// [`encode_frames`] for a send to `peers`: a message that does not encode
/// reaches none of them, so each is marked dirty and the drop counted
/// ([`Mesh::note_unsent`]), and anti-entropy covers the write where it can.
pub(super) fn encode_frames_for(mesh: &Mesh, peers: &[NodeId], msgs: Vec<Msg>) -> Vec<OutFrame> {
    let (frames, unencoded) = encode_frames(msgs);
    for &peer in peers {
        mesh.note_unsent(peer, unencoded);
    }
    frames
}

/// What one `Mode::Distributed` batch sends to owners.
#[derive(Default)]
struct Outgoing {
    /// The records of writes this node applied.
    records: Vec<WireRecord>,
    /// The forwarded records, which this node's writer waits to hear about.
    forwards: Vec<WireRecord>,
    /// The forwarded records this node's writer sends again for want of an
    /// answer.
    resends: Vec<WireRecord>,
    /// The invalidations of departed writes.
    departed: Vec<DepartedSend>,
    /// The forwards the skew hold of a closing node handed off.
    hand_off: Option<HandOff>,
}

/// Held forwards of a closing node and how long an owner of theirs that is
/// missing from the peer table is waited for ([`send_to_owner`]).
struct HandOff {
    records: Vec<WireRecord>,
    wait_until: tokio::time::Instant,
}

/// Adds to `awaited` what the send of each of `records` to `owners`, its
/// part's other owners under `view`, leaves its writer waiting for
/// ([`awaited_owners`]).
fn note_awaited<'a>(
    mesh: &Mesh,
    view: &OwnershipView,
    self_node: NodeId,
    owners: &[NodeId],
    records: impl Iterator<Item = &'a WireRecord>,
    awaited: &mut Vec<(Hlc, Awaited)>,
) {
    let mut records = records.peekable();
    if records.peek().is_none() {
        return;
    }
    let others: Vec<(NodeId, u16)> = owners
        .iter()
        .map(|&node| (node, mesh.peer_protocol(node)))
        .collect();
    awaited.extend(records.map(|rec| {
        let this_node = view
            .owns(PartId::of_key(rec.key.as_ref()))
            .then_some(self_node);
        (rec.ver, awaited_owners(&others, this_node))
    }));
}

/// Groups `outgoing`'s records and forwards by the exact target-peer set each
/// replicates to, its part's live owners under `view`, self excluded, as
/// `ForwardBatch` frames stamped with `view`'s hash: first those, then the handed
/// forwards in frames of their own, then the resends as `ForwardResend` frames
/// to the owners that take them ([`takes_resends`]), then an invalidation per
/// departed write for that write's other owners. Each owner then gets one send of its frames
/// in that order ([`frames_by_owner`], [`send_to_owner`]), every owner at once
/// under `budget`: a send waits for outbox space rather than dropping on
/// overflow, since this node does not store a forwarded write, and ends once
/// the owner's outbox takes nothing for the budget's idle time. Its frames
/// left then are dropped and the owner marked dirty, which anti-entropy
/// repairs for a record this node stores; a forwarded write no owner took,
/// which is sent again if its writer retains it, and a departed write's
/// invalidation an owner missed are counted in
/// `sundog_fan_out_lost_writes_total{cache}` ([`lost_writes`]). That counter
/// includes each handed forward no owner took, one whose part has no other
/// owner under `view` among them, an upper bound on the loss since an owner
/// that received the same forward from the writer holds its own copy. An owner
/// of handed forwards that is missing from the peer table is waited for until
/// [`HandOff::wait_until`], and every other frame for that owner waits with
/// them. The single function both an owner's normal fan-out and a non-owner's
/// forwarded writes route through: "group by owner set instead of broadcast"
/// has one implementation, not two. Resend frames count nowhere in
/// [`lost_writes`], since their records stay retained. Answers, for every
/// forwarded, resent and handed record, the nodes its writer waits to hear from
/// after this send.
async fn fan_out_to_owners(
    mesh: &Mesh,
    cache_name: &SmolStr,
    view: &OwnershipView,
    self_node: NodeId,
    outgoing: Outgoing,
    budget: SendBudget,
) -> Vec<(Hlc, Awaited)> {
    let Outgoing {
        mut records,
        forwards,
        resends,
        departed,
        hand_off,
    } = outgoing;
    let mut frames: Vec<OwnerFrame> = Vec::new();
    let mut push = |targets: &[NodeId], msgs: Vec<Msg>, kind: FrameKind| {
        for frame in encode_frames_for(mesh, targets, msgs) {
            frames.push(OwnerFrame {
                frame,
                targets: targets.to_vec(),
                kind,
            });
        }
    };
    let forward_frames = |records| batch_forward(cache_name, view.view_hash(), 0, records);
    let mut awaited = Vec::new();
    let forwarded: HashSet<Hlc> = forwards.iter().map(|rec| rec.ver).collect();
    records.extend(forwards);
    for OwnerGroup { owners, records } in group_by_owner_set(view, self_node, records) {
        let sent = records.iter().filter(|rec| forwarded.contains(&rec.ver));
        note_awaited(mesh, view, self_node, &owners, sent, &mut awaited);
        if !owners.is_empty() {
            push(&owners, forward_frames(records), FrameKind::Records);
        }
    }
    let mut wait_until = None;
    if let Some(hand_off) = hand_off {
        wait_until = Some(hand_off.wait_until);
        // A group with no owner stays, as a frame nobody takes, so it counts.
        for OwnerGroup { owners, records } in group_by_owner_set(view, self_node, hand_off.records)
        {
            note_awaited(mesh, view, self_node, &owners, records.iter(), &mut awaited);
            push(&owners, forward_frames(records), FrameKind::HandOff);
        }
    }
    for OwnerGroup { owners, records } in group_by_owner_set(view, self_node, resends) {
        note_awaited(mesh, view, self_node, &owners, records.iter(), &mut awaited);
        let targets: Vec<NodeId> = owners
            .into_iter()
            .filter(|&node| takes_resends(mesh.peer_protocol(node)))
            .collect();
        if !targets.is_empty() {
            let msgs = batch_resend(cache_name, view.view_hash(), records);
            push(&targets, msgs, FrameKind::Resend);
        }
    }
    for DepartedSend { targets, records } in departed {
        push(
            &targets,
            invalidations(cache_name, records),
            FrameKind::Invalidation,
        );
    }
    let by_owner = frames_by_owner(&frames);
    let placed = join_all(by_owner.iter().map(|(peer, ids)| {
        let owner_frames = ids.iter().map(|&i| frames[i].frame.clone()).collect();
        send_to_owner(
            mesh,
            *peer,
            owner_frames,
            budget,
            owner_wait(&frames, ids, wait_until),
        )
    }))
    .await;
    let mut delivered = vec![0usize; frames.len()];
    for ((_, ids), placed) in by_owner.iter().zip(placed) {
        for &i in ids.iter().take(placed) {
            delivered[i] += 1;
        }
    }
    let lost = lost_writes(&frames, &delivered, |rec| {
        view.owns(PartId::of_key(rec.key.as_ref()))
    });
    if lost > 0 {
        metrics::counter!("sundog_fan_out_lost_writes_total", "cache" => cache_name.to_string())
            .increment(lost);
        tracing::warn!(
            cache = %cache_name,
            lost,
            "fan-out frames missed their owners; the writes this node does not store are \
             counted as lost, and a retained record is sent again"
        );
    }
    awaited
}

/// The peers that hear of one set of departed writes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DepartedSend {
    targets: Vec<NodeId>,
    records: Vec<WireRecord>,
}

/// Who hears of each departed write in `mode`: every peer in `peers` for
/// `Invalidation` and `Replicated`, which [`send_departed`] sends
/// drop-oldest, where a lost invalidation is the same loss any invalidation
/// has; the other owners of a write's part under `view` for `Distributed`,
/// which [`fan_out_to_owners`] sends after the batch's records and waits
/// for, so a co-owner does not keep the older value that anti-entropy would
/// push back onto this node; a part this node solely owns is left out.
/// `Local` sends nothing, and `Distributed` without a view has no owners to
/// name. A `merges` resolver sends nothing in any mode: a peer's merged copy
/// is the best one left, and a bare invalidation cannot say which
/// contributions the writer's gone copy lacked. Pure; unit tested directly.
fn plan_departed_sends(
    mode: Mode,
    peers: &[NodeId],
    view: Option<&OwnershipView>,
    self_node: NodeId,
    merges: bool,
    departed: Vec<WireRecord>,
) -> Vec<DepartedSend> {
    if departed.is_empty() || merges {
        return Vec::new();
    }
    match mode {
        Mode::Local => Vec::new(),
        Mode::Invalidation | Mode::Replicated => {
            if peers.is_empty() {
                return Vec::new();
            }
            vec![DepartedSend {
                targets: peers.to_vec(),
                records: departed,
            }]
        }
        Mode::Distributed { .. } => view.map_or_else(Vec::new, |view| {
            group_by_owner_set(view, self_node, departed)
                .into_iter()
                .filter(|group| !group.owners.is_empty())
                .map(|OwnerGroup { owners, records }| DepartedSend {
                    targets: owners,
                    records,
                })
                .collect()
        }),
    }
}

/// Sends each of `plan`'s departed writes as [`Msg::Invalidate`] through
/// the drop-oldest invalidate outboxes ([`MsgClass::Invalidate`]).
fn send_departed(mesh: &Mesh, cache_name: &SmolStr, plan: Vec<DepartedSend>) {
    for DepartedSend { targets, records } in plan {
        let frames = encode_frames_for(mesh, &targets, invalidations(cache_name, records));
        for peer in targets {
            mesh.send_frames(peer, MsgClass::Invalidate, frames.iter().cloned());
        }
    }
}

/// Sends a `Mode::Invalidation` write of `records` to `peers` (each a node
/// with the protocol it speaks) per [`invalidation_sends`].
fn broadcast_invalidation(
    mesh: &Mesh,
    peers: &[(NodeId, u16)],
    merges: bool,
    cache_name: &SmolStr,
    records: Vec<WireRecord>,
) {
    for InvalidationSend { peers, msgs } in invalidation_sends(merges, peers, cache_name, records) {
        let frames = encode_frames_for(mesh, &peers, msgs);
        for peer in peers {
            mesh.send_frames(peer, MsgClass::Invalidate, frames.iter().cloned());
        }
    }
}

/// Sends a `Mode::Replicated` write of `records` to every one of `live` as
/// batched replicate frames.
fn broadcast_replicate(
    mesh: &Mesh,
    live: &[NodeId],
    cache_name: &SmolStr,
    records: Vec<WireRecord>,
) {
    let frames = encode_frames_for(mesh, live, batch_replicate(cache_name, records));
    for &peer in live {
        mesh.send_frames(peer, MsgClass::Replicate, frames.iter().cloned());
    }
}

/// Who can hear of the writes one drain applied, as of one look at the
/// membership or the ownership view. A drain reads the writes this names a
/// recipient for, and sends under the same value.
pub(crate) enum Audience {
    /// `Mode::Local`.
    Nobody,
    /// `Invalidation` and `Replicated`: every live peer and its protocol.
    Peers(Vec<(NodeId, u16)>),
    /// `Distributed`: the other owners of a write's part, `None` while the
    /// shard has no ownership view.
    Owners(Option<Arc<OwnershipView>>),
}

impl Audience {
    /// The audience of a `mode` cache's writes at this moment.
    pub(crate) fn current<K, V>(shard: &Shard<K, V>, cluster: &Cluster, mode: Mode) -> Self
    where
        K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
        V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    {
        match mode {
            Mode::Local => Self::Nobody,
            Mode::Invalidation | Mode::Replicated => Self::Peers(
                cluster
                    .peers()
                    .into_iter()
                    .map(|peer| (peer.node, peer.protocol))
                    .collect(),
            ),
            Mode::Distributed { .. } => Self::Owners(shard.ownership_view()),
        }
    }

    /// Whether some node other than `self_node` hears of a write. `part`
    /// answers the write's part, `None` for a key that does not encode, and
    /// is asked only for [`Audience::Owners`] with a view. Pure; unit tested
    /// directly.
    pub(crate) fn takes(&self, self_node: NodeId, part: impl FnOnce() -> Option<PartId>) -> bool {
        match self {
            Self::Nobody | Self::Owners(None) => false,
            Self::Peers(peers) => !peers.is_empty(),
            Self::Owners(Some(view)) => {
                part().is_some_and(|part| view.owners_of(part).iter().any(|&n| n != self_node))
            }
        }
    }
}

/// Reads back the writes of `unheard` that some peer takes, and leaves the
/// others in it, unread. Answers what was read and the audience to send it
/// under.
///
/// A read awaits, and a peer or co-owner can appear meanwhile, so the
/// audience is taken again after each read. The one that names no further
/// write is the one answered, with no await after it is taken. A write left
/// unread is neither a record nor departed: the recipients of a departed
/// write are a subset of the recipients of its record.
pub(crate) async fn read_heard<K, V>(
    shard: &Shard<K, V>,
    cluster: &Cluster,
    mode: Mode,
    unheard: &mut Vec<(K, Hlc)>,
) -> (FanOutRecords, Audience)
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    let mut read = FanOutRecords::default();
    loop {
        let audience = Audience::current(shard, cluster, mode);
        let (heard, rest): (Vec<_>, Vec<_>) =
            std::mem::take(unheard).into_iter().partition(|(key, _)| {
                audience.takes(cluster.node_id(), || {
                    encode_key(key).ok().map(|bytes| PartId::of_key(&bytes))
                })
            });
        *unheard = rest;
        if heard.is_empty() {
            return (read, audience);
        }
        let fan = shard.fan_out_records(&heard).await;
        read.records.extend(fan.records);
        read.departed.extend(fan.departed);
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one arm per audience, each with its own send path"
)]
pub(crate) async fn fan_out_batch<K, V>(
    shard: &Shard<K, V>,
    cluster: &Cluster,
    cache_name: &SmolStr,
    mode: Mode,
    notified: Vec<FanOutItem<K>>,
) where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    // The queue carries local writes (every mode) and, under
    // `Mode::Distributed`, forwarded non-owner writes and their resends. A
    // burst that wrote a key twice fans out its newest write once; a
    // forwarded record is used as-is, with nothing to re-fetch.
    let mut applied: Vec<(K, Hlc)> = Vec::new();
    let mut forwarded: Vec<WireRecord> = Vec::new();
    let mut resent: Vec<WireRecord> = Vec::new();
    // The forwards a closing node's skew hold handed off, and when the first
    // of them was.
    let mut handed: Vec<WireRecord> = Vec::new();
    let mut handed_at: Option<tokio::time::Instant> = None;
    for item in notified {
        match item {
            FanOutItem::Applied(key, ver) => applied.push((key, ver)),
            FanOutItem::Forward(rec) | FanOutItem::Relay(rec) => forwarded.push(rec),
            FanOutItem::Resend(rec) => resent.push(rec),
            FanOutItem::HandOff(rec, at) => {
                handed.push(rec);
                handed_at = Some(handed_at.map_or(at, |first| first.min(at)));
            }
        }
    }
    let mut unheard = newest_per_key(applied);
    if unheard.is_empty() && forwarded.is_empty() && resent.is_empty() && handed.is_empty() {
        return;
    }

    // Reads the written view back rather than carrying wire bytes on the
    // queue. A write with no entry left at its version (evicted, swept,
    // disowned, idle, or unreadable on disk) is departed: no later write
    // and no anti-entropy round covers it, so its version is sent to the
    // peers as an invalidation, after the records. A forwarded record never
    // applies locally, so it travels exactly as built.
    let (read, audience) = read_heard(shard, cluster, mode, &mut unheard).await;
    let FanOutRecords {
        mut records,
        departed,
    } = read;
    if matches!(audience, Audience::Owners(None)) && !unheard.is_empty() {
        tracing::debug!(
            cache = %cache_name,
            unsent = unheard.len(),
            "no ownership view; writes not sent"
        );
    }
    if records.is_empty()
        && forwarded.is_empty()
        && resent.is_empty()
        && departed.is_empty()
        && handed.is_empty()
    {
        return;
    }

    match audience {
        Audience::Nobody => {}
        // Nothing goes out without a view. A forwarded record still counts as
        // sent, with nobody to hear from, so its writer keeps it.
        Audience::Owners(None) => {
            let unsent = forwarded
                .iter()
                .chain(&resent)
                .chain(&handed)
                .map(|rec| (rec.ver, Awaited::Owners(Vec::new())))
                .collect();
            shard.mark_forwards_sent(unsent, 0);
        }
        Audience::Owners(Some(view)) => {
            // A write forwarded before this node owned its part, but owned
            // by the time the queue drains, lands here too: sending it only
            // to the other owners (or nobody, if this node is the sole
            // owner) would lose the one copy that exists. It applies as a
            // forward, so a stamp this node's clock refuses is held rather
            // than dropped. A local write of the same key in the drain does
            // not stand in for it: the co-owners take the record as one this
            // node kept.
            let owned = |rec: &&WireRecord| view.owns(PartId::of_key(rec.key.as_ref()));
            let mut mine: Vec<WireRecord> = forwarded
                .iter()
                .chain(&handed)
                .filter(owned)
                .cloned()
                .collect();
            // A resend is applied here only while fresh by this node's clock;
            // a stale one this node refuses, and the co-owners judge it by
            // their own.
            let owned_resends: Vec<WireRecord> = resent.iter().filter(owned).cloned().collect();
            if !owned_resends.is_empty() {
                let (fresh, stale) = shard.fresh_resends(owned_resends);
                mine.extend(fresh);
                if !stale.is_empty() {
                    let answers = ForwardAnswers {
                        refused: stale,
                        ..ForwardAnswers::default()
                    };
                    shard.forward_answered(cluster.node_id(), answers);
                }
            }
            if !mine.is_empty() {
                let answers = shard.apply_forward_run_settling(mine, Vec::new()).await;
                acknowledge(
                    cluster.mesh(),
                    cluster.node_id(),
                    cache_name,
                    shard,
                    &answers,
                );
            }
            let plan = plan_departed_sends(
                mode,
                &[],
                Some(&view),
                cluster.node_id(),
                shard.merges(),
                departed,
            );
            let stall_timeout = cluster.config().fan_out_stall_timeout;
            let outgoing = Outgoing {
                records,
                forwards: forwarded,
                resends: resent,
                departed: plan,
                hand_off: handed_at.map(|at| HandOff {
                    records: handed,
                    wait_until: at + hand_off_wait(stall_timeout),
                }),
            };
            let sent = fan_out_to_owners(
                cluster.mesh(),
                cache_name,
                &view,
                cluster.node_id(),
                outgoing,
                SendBudget::Idle(stall_timeout),
            )
            .await;
            shard.mark_forwards_sent(sent, view.view_hash());
        }
        Audience::Peers(peers) => {
            records.extend(forwarded);
            records.extend(resent);
            let ids: Vec<NodeId> = peers.iter().map(|&(node, _)| node).collect();
            if matches!(mode, Mode::Invalidation) {
                // A peer that folds gets each live record as a replicate
                // frame and each tombstone as an invalidation; every other
                // peer gets an invalidation per record, which carries no
                // value for a low-protocol peer to misdecode.
                broadcast_invalidation(cluster.mesh(), &peers, shard.merges(), cache_name, records);
            } else {
                // Pre-batched by the same budget/count rules `net::conn`'s
                // writer uses for coalescing, so a drained burst can't flood
                // the outbox into drop-newest. The writer-side coalescer
                // still catches trickle writes arriving one drained event at
                // a time.
                broadcast_replicate(cluster.mesh(), &ids, cache_name, records);
            }
            let plan = plan_departed_sends(
                mode,
                &ids,
                None,
                cluster.node_id(),
                shard.merges(),
                departed,
            );
            send_departed(cluster.mesh(), cache_name, plan);
        }
    }
}

#[cfg(test)]
mod tests;
