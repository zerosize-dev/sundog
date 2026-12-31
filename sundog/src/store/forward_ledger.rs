//! The copy a `Mode::Distributed` non-owner keeps of a write it forwards,
//! until the part's owners answer for it.
//!
//! An owner answers a forwarded record as settled (it takes no further copy
//! of it) or refused (it never stores it, however often it is sent). A record
//! leaves the ledger once every owner it awaits has answered, and is sent
//! again while one stays silent.
//!
//! Everything in this file is pure: the data structure and the rules that
//! decide what it takes, when a record is due again and when it leaves.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::skew_hold::skew_hold_horizon_ms;
use crate::hlc::Hlc;
use crate::node::NodeId;
use crate::wire::WireRecord;

/// The most records one shard retains for forwarded writes.
pub(super) const FORWARD_LEDGER_MAX_RECORDS: usize = 65_536;

/// The most bytes (keys, values and a fixed overhead per record) one shard
/// retains for forwarded writes.
pub(super) const FORWARD_LEDGER_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Bytes a retained record costs beyond its key and value.
pub(super) const FORWARD_RECORD_OVERHEAD: usize = 128;

/// How long after a send an unanswered record is first sent again.
pub(super) const RESEND_FIRST_BACKOFF: Duration = Duration::from_secs(2);

/// The longest wait between two sends of an unanswered record.
pub(super) const RESEND_MAX_BACKOFF: Duration = Duration::from_secs(60);

/// The shortest wait between two sends of a record that a change of the
/// ownership view brings on.
pub(super) const RESEND_VIEW_SPACING: Duration = Duration::from_secs(1);

/// The most records one pass sends again.
pub(super) const RESEND_PASS: usize = 4096;

/// How long the resend task sleeps between passes over a ledger that holds a
/// record.
pub(super) const RESEND_POLL: Duration = Duration::from_millis(500);

/// How long after its first send a record counts as having an answer on the
/// way, which a closing cache waits for.
pub(super) const FIRST_ANSWER_GRACE: Duration = Duration::from_secs(1);

/// When a record was last sent, and under which ownership view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Sent {
    /// When the send returned.
    pub(super) at: Instant,
    /// The hash of the view the send went by.
    pub(super) view_hash: u64,
}

/// What a resend pass does with one retained record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResendStep {
    /// Leaves the record as it is.
    Wait,
    /// Sends the record again.
    Resend,
    /// Releases the record unconfirmed.
    Expire,
}

/// What to do at `now` with a record retained at `retained_at`, last sent as
/// `sent` and sent again `attempts` times, with `view_hash` the current view.
/// A record past `deadline` expires, sent or not. A record with no send time
/// is queued and waits for it. A sent record is due when the view differs and
/// [`RESEND_VIEW_SPACING`] has passed, or when its backoff has.
pub(super) fn resend_step(
    sent: Option<Sent>,
    attempts: u32,
    retained_at: Instant,
    now: Instant,
    view_hash: u64,
    deadline: Duration,
) -> ResendStep {
    if now.saturating_duration_since(retained_at) >= deadline {
        return ResendStep::Expire;
    }
    let Some(sent) = sent else {
        return ResendStep::Wait;
    };
    let since = now.saturating_duration_since(sent.at);
    let view_changed = view_hash != sent.view_hash && since >= RESEND_VIEW_SPACING;
    if view_changed || since >= resend_backoff(attempts) {
        ResendStep::Resend
    } else {
        ResendStep::Wait
    }
}

/// The wait after a send of a record sent again `attempts` times:
/// [`RESEND_FIRST_BACKOFF`], doubling with each attempt, at most
/// [`RESEND_MAX_BACKOFF`].
pub(super) fn resend_backoff(attempts: u32) -> Duration {
    let factor = 1_u32.checked_shl(attempts).unwrap_or(u32::MAX);
    RESEND_FIRST_BACKOFF
        .saturating_mul(factor)
        .min(RESEND_MAX_BACKOFF)
}

/// How long a record is retained: the longest an owner holds it for clock
/// skew, plus the tombstone lifetime.
pub(super) fn forward_deadline(tombstone_ttl_ms: u64, tombstone_max_ttl_ms: u64) -> Duration {
    Duration::from_millis(
        skew_hold_horizon_ms(tombstone_max_ttl_ms).saturating_add(tombstone_ttl_ms),
    )
}

/// Whether a resent record stamped `wall_ms` is safe to apply at `now_ms`:
/// no tombstone newer than it can have been collected yet, which holds while
/// `now_ms + 2 * skew_ms < wall_ms + tombstone_ttl_ms`. With no bound on
/// clock skew, no record is fresh.
pub(super) fn resend_is_fresh(
    now_ms: u64,
    wall_ms: u64,
    tombstone_ttl_ms: u64,
    skew_ms: Option<u64>,
) -> bool {
    skew_ms.is_some_and(|skew_ms| {
        now_ms.saturating_add(skew_ms.saturating_mul(2)) < wall_ms.saturating_add(tombstone_ttl_ms)
    })
}

/// How long the resend task sleeps with `len` records retained: `None` with
/// nothing retained, so the task parks on its wake-up alone.
pub(super) fn ledger_wait(len: usize) -> Option<Duration> {
    (len > 0).then_some(RESEND_POLL)
}

/// One retained record and what is known about its sends and answers.
struct Entry {
    /// The record as it was forwarded.
    rec: WireRecord,
    /// The last send; `None` while the record is queued.
    sent: Option<Sent>,
    /// When the first send returned.
    first_sent: Option<Instant>,
    /// How many times the record has been queued to be sent again.
    attempts: u32,
    /// When the ledger took the record.
    retained_at: Instant,
    /// The nodes whose answers release the record. Empty while the record is
    /// queued, until its send names them.
    awaited: Vec<NodeId>,
    /// The answers so far, `true` for a refusal, at most one per node.
    answered: Vec<(NodeId, bool)>,
}

impl Entry {
    /// `None` while an awaited node has not answered, or with none awaited.
    /// Otherwise whether any awaited node refused the record.
    fn answers(&self) -> Option<bool> {
        if self.awaited.is_empty() {
            return None;
        }
        self.awaited.iter().try_fold(false, |refused, node| {
            self.answered
                .iter()
                .find(|(from, _)| from == node)
                .map(|&(_, refusal)| refused || refusal)
        })
    }
}

/// What [`ForwardLedger::retain`] did with a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Retain {
    /// The record is retained.
    Held {
        /// Whether the ledger held nothing before this record.
        was_empty: bool,
    },
    /// Retaining the record would pass the record or byte cap.
    Full,
    /// The ledger was closed by [`ForwardLedger::close`].
    Closed,
}

/// What one send of a forwarded record leaves its writer waiting for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Awaited {
    /// No node ever answers for the record, so it leaves the ledger.
    Release,
    /// The record stays until every one of these nodes has answered.
    Owners(Vec<NodeId>),
}

/// The records that left the ledger because every awaited node answered.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct Left {
    /// Records every awaited node settled.
    pub(super) acked: usize,
    /// Records at least one awaited node refused.
    pub(super) refused: usize,
}

/// The forwarded records one shard retains, oldest stamp first.
pub(super) struct ForwardLedger {
    /// The retained records by version.
    entries: BTreeMap<Hlc, Entry>,
    /// The versions retained per key. A merging resolver retains many
    /// versions of one key.
    by_key: HashMap<Bytes, BTreeSet<Hlc>>,
    /// What the retained records cost the byte cap.
    bytes: usize,
    /// The most records retained at once.
    max_records: usize,
    /// The most bytes retained at once.
    max_bytes: usize,
    /// Whether [`ForwardLedger::close`] has run.
    closed: bool,
}

/// What `rec` costs the byte cap.
fn retained_size(rec: &WireRecord) -> usize {
    rec.key.len() + rec.value.as_ref().map_or(0, Bytes::len) + FORWARD_RECORD_OVERHEAD
}

impl ForwardLedger {
    /// An empty ledger that retains at most `max_records` records costing at
    /// most `max_bytes`.
    pub(super) fn new(max_records: usize, max_bytes: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            by_key: HashMap::new(),
            bytes: 0,
            max_records,
            max_bytes,
            closed: false,
        }
    }

    /// Retains `rec`, queued, as of `now`. With `supersede_older`, older
    /// versions of its key leave the ledger as `rec` enters it, and their
    /// room counts towards its own. A record that does not fit changes
    /// nothing, and neither does a version the ledger holds already. Nothing
    /// is evicted to make room.
    pub(super) fn retain(
        &mut self,
        rec: WireRecord,
        supersede_older: bool,
        now: Instant,
    ) -> Retain {
        if self.closed {
            return Retain::Closed;
        }
        if self.entries.contains_key(&rec.ver) {
            return Retain::Held { was_empty: false };
        }
        let was_empty = self.entries.is_empty();
        let older: Vec<Hlc> = match self.by_key.get(&rec.key) {
            Some(versions) if supersede_older => versions.range(..rec.ver).copied().collect(),
            _ => Vec::new(),
        };
        let freed: usize = older
            .iter()
            .filter_map(|ver| self.entries.get(ver))
            .map(|entry| retained_size(&entry.rec))
            .sum();
        let size = retained_size(&rec);
        if self.entries.len() - older.len() >= self.max_records
            || self.bytes - freed + size > self.max_bytes
        {
            return Retain::Full;
        }
        for ver in older {
            self.remove(ver);
        }
        self.bytes += size;
        self.by_key
            .entry(rec.key.clone())
            .or_default()
            .insert(rec.ver);
        self.entries.insert(
            rec.ver,
            Entry {
                rec,
                sent: None,
                first_sent: None,
                attempts: 0,
                retained_at: now,
                awaited: Vec::new(),
                answered: Vec::new(),
            },
        );
        Retain::Held { was_empty }
    }

    /// Records that `from` answered for the record at `ver`, and releases it
    /// if that was the last answer it awaited. A node's settled answer stands
    /// against a later refusal from it.
    pub(super) fn answer(&mut self, ver: Hlc, from: NodeId, refused: bool) -> Left {
        let Some(entry) = self.entries.get_mut(&ver) else {
            return Left::default();
        };
        match entry.answered.iter_mut().find(|(node, _)| *node == from) {
            Some((_, refusal)) => *refusal &= refused,
            None => entry.answered.push((from, refused)),
        }
        self.leave_if_answered(ver)
    }

    /// Records that the record at `ver` was sent at `now` under `view_hash`,
    /// to be answered by `awaited`, which replaces the nodes of any earlier
    /// send. Answers already in stand, so a record every node of `awaited`
    /// has answered leaves at once. An empty `awaited` keeps the record.
    pub(super) fn mark_sent(
        &mut self,
        ver: Hlc,
        awaited: &[NodeId],
        view_hash: u64,
        now: Instant,
    ) -> Left {
        let Some(entry) = self.entries.get_mut(&ver) else {
            return Left::default();
        };
        entry.sent = Some(Sent { at: now, view_hash });
        entry.first_sent.get_or_insert(now);
        entry.awaited.clear();
        entry.awaited.extend_from_slice(awaited);
        self.leave_if_answered(ver)
    }

    /// Takes the record at `ver` out, counted nowhere.
    pub(super) fn release(&mut self, ver: Hlc) {
        self.remove(ver);
    }

    /// One pass at `now`: releases every record past `deadline`, and hands
    /// `push` up to `max` records due again, oldest stamp first. A record is
    /// queued again only if `push` returns `true`. A queued record awaits
    /// nobody, so an answer that arrives before its send returns is kept and
    /// measured against the nodes that send names. `push` is not called with
    /// nothing due. Returns how many records were queued and how many
    /// expired.
    pub(super) fn take_due(
        &mut self,
        now: Instant,
        view_hash: u64,
        deadline: Duration,
        max: usize,
        push: impl FnOnce(Vec<WireRecord>) -> bool,
    ) -> (usize, usize) {
        let mut expired = Vec::new();
        let mut due = Vec::new();
        for (&ver, entry) in &self.entries {
            match resend_step(
                entry.sent,
                entry.attempts,
                entry.retained_at,
                now,
                view_hash,
                deadline,
            ) {
                ResendStep::Expire => expired.push(ver),
                ResendStep::Resend if due.len() < max => due.push(ver),
                ResendStep::Resend | ResendStep::Wait => {}
            }
        }
        for &ver in &expired {
            self.remove(ver);
        }
        if due.is_empty() {
            return (0, expired.len());
        }
        let records = due
            .iter()
            .filter_map(|ver| self.entries.get(ver))
            .map(|entry| entry.rec.clone())
            .collect();
        if !push(records) {
            return (0, expired.len());
        }
        for ver in &due {
            if let Some(entry) = self.entries.get_mut(ver) {
                entry.sent = None;
                entry.awaited.clear();
                entry.attempts = entry.attempts.saturating_add(1);
            }
        }
        (due.len(), expired.len())
    }

    /// Whether an answer to a first send is still to be expected at `now`:
    /// some record has never been sent, or was first sent less than
    /// [`FIRST_ANSWER_GRACE`] ago.
    pub(super) fn awaiting_first_ack(&self, now: Instant) -> bool {
        self.entries.values().any(|entry| {
            entry
                .first_sent
                .is_none_or(|at| now.saturating_duration_since(at) < FIRST_ANSWER_GRACE)
        })
    }

    /// Closes the ledger, which drops every record and takes none from then
    /// on. Returns how many records it held, or `None` if it was closed
    /// already.
    pub(super) fn close(&mut self) -> Option<usize> {
        if self.closed {
            return None;
        }
        self.closed = true;
        self.by_key.clear();
        self.bytes = 0;
        Some(std::mem::take(&mut self.entries).len())
    }

    /// How many records are retained.
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    /// What the retained records cost the byte cap.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Takes the record at `ver` out of both indexes.
    fn remove(&mut self, ver: Hlc) -> Option<Entry> {
        let entry = self.entries.remove(&ver)?;
        self.bytes -= retained_size(&entry.rec);
        if let Some(versions) = self.by_key.get_mut(&entry.rec.key) {
            versions.remove(&ver);
            if versions.is_empty() {
                self.by_key.remove(&entry.rec.key);
            }
        }
        Some(entry)
    }

    /// Releases the record at `ver` if every node it awaits has answered.
    fn leave_if_answered(&mut self, ver: Hlc) -> Left {
        let Some(refused) = self.entries.get(&ver).and_then(Entry::answers) else {
            return Left::default();
        };
        self.remove(ver);
        Left {
            acked: usize::from(!refused),
            refused: usize::from(refused),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEADLINE: Duration = Duration::from_secs(3_600);
    const ACKED: Left = Left {
        acked: 1,
        refused: 0,
    };
    const REFUSED: Left = Left {
        acked: 0,
        refused: 1,
    };
    const NONE_LEFT: Left = Left {
        acked: 0,
        refused: 0,
    };

    fn node(n: u64) -> NodeId {
        NodeId::from(n)
    }

    fn ver(wall_ms: u64) -> Hlc {
        Hlc {
            wall_ms,
            logical: 0,
            node: node(9),
        }
    }

    fn rec(key: u8, wall_ms: u64, value: usize) -> WireRecord {
        WireRecord {
            key: Bytes::from(vec![key]),
            value: Some(Bytes::from(vec![0_u8; value])),
            ver: ver(wall_ms),
            expires_at_ms: None,
        }
    }

    fn ledger() -> ForwardLedger {
        ForwardLedger::new(FORWARD_LEDGER_MAX_RECORDS, FORWARD_LEDGER_MAX_BYTES)
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// Runs one pass and returns the versions it pushed with its counts.
    fn pass(
        ledger: &mut ForwardLedger,
        now: Instant,
        view_hash: u64,
        max: usize,
        accept: bool,
    ) -> (Vec<u64>, (usize, usize)) {
        let mut pushed = Vec::new();
        let counts = ledger.take_due(now, view_hash, DEADLINE, max, |records| {
            pushed = records.iter().map(|r| r.ver.wall_ms).collect();
            accept
        });
        (pushed, counts)
    }

    #[test]
    fn a_record_leaves_only_once_every_awaited_owner_answered() {
        let now = Instant::now();
        let mut ledger = ledger();
        assert_eq!(
            ledger.retain(rec(1, 10, 4), false, now),
            Retain::Held { was_empty: true }
        );
        assert_eq!(
            ledger.retain(rec(2, 11, 4), false, now),
            Retain::Held { was_empty: false }
        );
        assert_eq!(
            ledger.mark_sent(ver(10), &[node(1), node(2)], 7, now),
            NONE_LEFT
        );
        assert_eq!(ledger.answer(ver(10), node(1), false), NONE_LEFT);
        assert_eq!(ledger.answer(ver(10), node(3), false), NONE_LEFT);
        assert_eq!(ledger.len(), 2);
        assert_eq!(ledger.answer(ver(10), node(2), false), ACKED);
        assert_eq!(ledger.len(), 1);
        assert_eq!(ledger.bytes(), 1 + 4 + FORWARD_RECORD_OVERHEAD);
        assert_eq!(ledger.answer(ver(10), node(2), false), NONE_LEFT);
        assert_eq!(ledger.mark_sent(ver(10), &[node(1)], 7, now), NONE_LEFT);
    }

    #[test]
    fn an_answer_before_the_send_returns_is_kept() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        assert_eq!(ledger.answer(ver(10), node(1), false), NONE_LEFT);
        assert_eq!(ledger.answer(ver(10), node(2), false), NONE_LEFT);
        assert_eq!(
            ledger.mark_sent(ver(10), &[node(1), node(2)], 7, now),
            ACKED
        );
        assert_eq!((ledger.len(), ledger.bytes()), (0, 0));
    }

    #[test]
    fn a_new_view_replaces_the_awaited_owners_and_keeps_their_answers() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        ledger.mark_sent(ver(10), &[node(1), node(2)], 7, now);
        ledger.answer(ver(10), node(1), false);
        let later = now + secs(1);
        assert_eq!(pass(&mut ledger, later, 8, 8, true).1, (1, 0));
        assert_eq!(
            ledger.mark_sent(ver(10), &[node(1), node(3)], 8, later),
            NONE_LEFT
        );
        // Node 2 is no longer awaited, and node 1's answer stands.
        assert_eq!(ledger.answer(ver(10), node(3), false), ACKED);
    }

    #[test]
    fn a_queued_resend_is_released_only_by_its_own_send() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        ledger.mark_sent(ver(10), &[node(1), node(2)], 7, now);
        ledger.answer(ver(10), node(1), false);
        let later = now + secs(1);
        assert_eq!(pass(&mut ledger, later, 8, 8, true).1, (1, 0));
        // Node 2 completes the earlier send's nodes, ahead of this send.
        assert_eq!(ledger.answer(ver(10), node(2), false), NONE_LEFT);
        assert_eq!(
            ledger.mark_sent(ver(10), &[node(2), node(3)], 8, later),
            NONE_LEFT
        );
        assert_eq!(ledger.answer(ver(10), node(3), false), ACKED);
    }

    #[test]
    fn a_settled_answer_is_not_downgraded_and_a_refused_one_is_counted() {
        let now = Instant::now();
        let mut ledger = ledger();
        for wall in [10, 11, 12, 13] {
            ledger.retain(rec(1, wall, 1), false, now);
            ledger.mark_sent(ver(wall), &[node(1), node(2)], 7, now);
        }
        ledger.answer(ver(10), node(1), false);
        ledger.answer(ver(10), node(1), true);
        assert_eq!(ledger.answer(ver(10), node(2), false), ACKED);

        ledger.answer(ver(11), node(1), true);
        assert_eq!(ledger.answer(ver(11), node(2), false), REFUSED);

        // A settled answer replaces an earlier refusal.
        ledger.answer(ver(12), node(1), true);
        ledger.answer(ver(12), node(1), false);
        assert_eq!(ledger.answer(ver(12), node(2), false), ACKED);

        // A refusal from a node that is not awaited counts for nothing.
        ledger.answer(ver(13), node(3), true);
        ledger.answer(ver(13), node(1), false);
        assert_eq!(ledger.answer(ver(13), node(2), false), ACKED);
    }

    #[test]
    fn an_empty_awaited_set_keeps_the_record() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        assert_eq!(ledger.mark_sent(ver(10), &[], 0, now), NONE_LEFT);
        assert_eq!(ledger.answer(ver(10), node(1), false), NONE_LEFT);
        assert_eq!(ledger.len(), 1);
        ledger.release(ver(10));
        assert_eq!((ledger.len(), ledger.bytes()), (0, 0));
        assert!(ledger.by_key.is_empty());
        ledger.release(ver(10));
    }

    #[test]
    fn a_full_ledger_refuses_without_changing() {
        assert_eq!(FORWARD_LEDGER_MAX_RECORDS, 65_536);
        assert_eq!(FORWARD_LEDGER_MAX_BYTES, 32 * 1024 * 1024);
        assert_eq!(FORWARD_RECORD_OVERHEAD, 128);
        let now = Instant::now();
        let size = 1 + 4 + FORWARD_RECORD_OVERHEAD;

        let mut by_count = ForwardLedger::new(2, usize::MAX);
        by_count.retain(rec(1, 10, 4), false, now);
        by_count.retain(rec(2, 11, 4), false, now);
        assert_eq!(by_count.retain(rec(3, 12, 4), false, now), Retain::Full);
        assert_eq!((by_count.len(), by_count.bytes()), (2, 2 * size));
        assert!(!by_count.by_key.contains_key(&Bytes::from(vec![3_u8])));

        let mut by_bytes = ForwardLedger::new(usize::MAX, 2 * size);
        by_bytes.retain(rec(1, 10, 4), false, now);
        assert_eq!(by_bytes.retain(rec(2, 11, 5), false, now), Retain::Full);
        assert_eq!((by_bytes.len(), by_bytes.bytes()), (1, size));
        assert_eq!(
            by_bytes.retain(rec(2, 12, 4), false, now),
            Retain::Held { was_empty: false }
        );
        assert_eq!(by_bytes.bytes(), 2 * size);

        let mut none = ForwardLedger::new(0, 0);
        assert_eq!(none.retain(rec(1, 10, 4), true, now), Retain::Full);
    }

    #[test]
    fn a_superseding_record_drops_older_versions_of_its_key_only() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        ledger.retain(rec(1, 11, 1), false, now);
        ledger.retain(rec(2, 12, 1), false, now);
        ledger.retain(rec(1, 30, 1), false, now);
        assert_eq!(
            ledger.retain(rec(1, 20, 3), true, now),
            Retain::Held { was_empty: false }
        );
        let kept: Vec<u64> = ledger.entries.keys().map(|v| v.wall_ms).collect();
        assert_eq!(kept, [12, 20, 30]);
        assert_eq!(ledger.bytes(), 2 + 4 + 2 + 3 * FORWARD_RECORD_OVERHEAD);
        // Its only older record going is no reason to report an empty ledger.
        let mut one = self::ledger();
        one.retain(rec(1, 10, 1), true, now);
        assert_eq!(
            one.retain(rec(1, 11, 1), true, now),
            Retain::Held { was_empty: false }
        );
        assert_eq!(one.len(), 1);
    }

    #[test]
    fn a_record_that_does_not_fit_supersedes_nothing() {
        let now = Instant::now();
        let size = 1 + 4 + FORWARD_RECORD_OVERHEAD;
        let mut ledger = ForwardLedger::new(2, 2 * size);
        ledger.retain(rec(1, 10, 4), true, now);
        ledger.retain(rec(2, 11, 4), true, now);
        assert_eq!(ledger.retain(rec(1, 12, 5), true, now), Retain::Full);
        assert_eq!((ledger.len(), ledger.bytes()), (2, 2 * size));
        assert!(ledger.entries.contains_key(&ver(10)));
        // The room an older version frees counts towards the new one.
        assert_eq!(
            ledger.retain(rec(1, 13, 4), true, now),
            Retain::Held { was_empty: false }
        );
        assert!(!ledger.entries.contains_key(&ver(10)));
        assert_eq!((ledger.len(), ledger.bytes()), (2, 2 * size));
        // A version held already is taken once.
        assert_eq!(
            ledger.retain(rec(1, 13, 4), true, now),
            Retain::Held { was_empty: false }
        );
        assert_eq!((ledger.len(), ledger.bytes()), (2, 2 * size));
    }

    #[test]
    fn a_queued_record_is_never_due_before_it_expires() {
        let now = Instant::now();
        let just_short = now + DEADLINE.checked_sub(secs(1)).expect("over a second");
        assert_eq!(
            resend_step(None, 0, now, just_short, 8, DEADLINE),
            ResendStep::Wait
        );
        assert_eq!(
            resend_step(None, 0, now, now + DEADLINE, 8, DEADLINE),
            ResendStep::Expire
        );
        // A sent record that is also due expires rather than being sent.
        let sent = Some(Sent {
            at: now,
            view_hash: 7,
        });
        assert_eq!(
            resend_step(sent, 0, now, now + DEADLINE, 8, DEADLINE),
            ResendStep::Expire
        );

        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        assert_eq!(pass(&mut ledger, just_short, 8, 8, true), (vec![], (0, 0)));
        assert_eq!(
            pass(&mut ledger, now + DEADLINE, 8, 8, true),
            (vec![], (0, 1))
        );
        assert_eq!((ledger.len(), ledger.bytes()), (0, 0));
    }

    #[test]
    fn a_refused_resend_push_leaves_the_record_sent() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        ledger.mark_sent(ver(10), &[node(1)], 7, now);
        let due = now + RESEND_FIRST_BACKOFF;
        assert_eq!(pass(&mut ledger, due, 7, 8, false), (vec![10], (0, 0)));
        let entry = &ledger.entries[&ver(10)];
        assert_eq!(
            entry.sent,
            Some(Sent {
                at: now,
                view_hash: 7
            })
        );
        assert_eq!(entry.attempts, 0);
        assert_eq!(pass(&mut ledger, due, 7, 8, true), (vec![10], (1, 0)));
        let entry = &ledger.entries[&ver(10)];
        assert_eq!((entry.sent, entry.attempts), (None, 1));
        assert_eq!(pass(&mut ledger, due + secs(100), 7, 8, true).1, (0, 0));
        // The next send sets the doubled wait.
        ledger.mark_sent(ver(10), &[node(1)], 7, due);
        assert_eq!(pass(&mut ledger, due + secs(3), 7, 8, true).1, (0, 0));
        assert_eq!(pass(&mut ledger, due + secs(4), 7, 8, true).1, (1, 0));
    }

    #[test]
    fn a_view_change_resends_after_the_spacing() {
        assert_eq!(RESEND_VIEW_SPACING, secs(1));
        let now = Instant::now();
        let sent = Some(Sent {
            at: now,
            view_hash: 7,
        });
        let soon = now + Duration::from_millis(999);
        let spaced = now + RESEND_VIEW_SPACING;
        assert_eq!(
            resend_step(sent, 0, now, soon, 8, DEADLINE),
            ResendStep::Wait
        );
        assert_eq!(
            resend_step(sent, 0, now, spaced, 8, DEADLINE),
            ResendStep::Resend
        );
        assert_eq!(
            resend_step(sent, 0, now, spaced, 7, DEADLINE),
            ResendStep::Wait
        );
        // The spacing holds whatever the backoff has grown to.
        assert_eq!(
            resend_step(sent, 10, now, spaced, 8, DEADLINE),
            ResendStep::Resend
        );
    }

    #[test]
    fn the_backoff_doubles_from_two_seconds_to_a_minute() {
        assert_eq!(RESEND_FIRST_BACKOFF, secs(2));
        assert_eq!(RESEND_MAX_BACKOFF, secs(60));
        let waits: Vec<u64> = (0..7).map(|n| resend_backoff(n).as_secs()).collect();
        assert_eq!(waits, [2, 4, 8, 16, 32, 60, 60]);
        assert_eq!(resend_backoff(31), secs(60));
        assert_eq!(resend_backoff(32), secs(60));
        assert_eq!(resend_backoff(u32::MAX), secs(60));

        let now = Instant::now();
        let sent = Some(Sent {
            at: now,
            view_hash: 7,
        });
        assert_eq!(
            resend_step(
                sent,
                2,
                now,
                now + Duration::from_millis(7_999),
                7,
                DEADLINE
            ),
            ResendStep::Wait
        );
        assert_eq!(
            resend_step(sent, 2, now, now + secs(8), 7, DEADLINE),
            ResendStep::Resend
        );
    }

    #[test]
    fn take_due_returns_oldest_first_and_bounds_a_pass() {
        assert_eq!(RESEND_PASS, 4096);
        let now = Instant::now();
        let mut ledger = ledger();
        for wall in [30, 10, 20] {
            ledger.retain(rec(1, wall, 1), false, now);
            ledger.mark_sent(ver(wall), &[node(1)], 7, now);
        }
        let due = now + RESEND_FIRST_BACKOFF;
        assert_eq!(pass(&mut ledger, due, 7, 2, true), (vec![10, 20], (2, 0)));
        assert_eq!(pass(&mut ledger, due, 7, 2, true), (vec![30], (1, 0)));
        assert_eq!(pass(&mut ledger, due, 7, 2, true), (vec![], (0, 0)));
        // Expiry is not bounded by the pass, and runs even if the push fails.
        ledger.retain(rec(2, 40, 1), false, due);
        ledger.mark_sent(ver(40), &[node(1)], 7, due);
        assert_eq!(
            pass(&mut ledger, now + DEADLINE, 7, 1, false),
            (vec![40], (0, 3))
        );
        assert_eq!(ledger.len(), 1);
    }

    #[test]
    fn the_deadline_is_the_hold_horizon_plus_the_tombstone_ttl() {
        assert_eq!(forward_deadline(600_000, 3_600_000), secs(4_200));
        let day = 24 * 60 * 60;
        assert_eq!(forward_deadline(600_000, u64::MAX), secs(day + 600));
        assert_eq!(
            forward_deadline(u64::MAX, 1_000),
            Duration::from_millis(u64::MAX)
        );
    }

    #[test]
    fn a_resend_is_fresh_only_inside_the_tombstone_ttl_less_twice_the_skew() {
        let skew = Some(60_000);
        // A 600 s lifetime less twice 60 s leaves 480 s.
        assert!(resend_is_fresh(1_479_999, 1_000_000, 600_000, skew));
        assert!(!resend_is_fresh(1_480_000, 1_000_000, 600_000, skew));
        // A stamp ahead of the clock is fresh.
        assert!(resend_is_fresh(1_000_000, 2_000_000, 1_000, skew));
        // A lifetime no longer than twice the skew leaves only future stamps.
        assert!(!resend_is_fresh(1_000_000, 1_000_000, 120_000, skew));
        assert!(resend_is_fresh(1_000_000, 1_000_001, 120_000, skew));
        // Saturation.
        assert!(resend_is_fresh(1_000, u64::MAX, 600_000, skew));
        assert!(!resend_is_fresh(u64::MAX, u64::MAX, 600_000, skew));
        assert!(!resend_is_fresh(0, 1_000, 600_000, Some(u64::MAX)));
        // No bound, never fresh.
        assert!(!resend_is_fresh(1_000, u64::MAX, u64::MAX, None));
    }

    #[test]
    fn the_close_wait_ignores_records_resent_or_long_sent() {
        assert_eq!(FIRST_ANSWER_GRACE, secs(1));
        let now = Instant::now();
        let mut ledger = ledger();
        assert!(!ledger.awaiting_first_ack(now));
        ledger.retain(rec(1, 10, 1), false, now);
        // Never sent: waited for however old.
        assert!(ledger.awaiting_first_ack(now + secs(100)));
        ledger.mark_sent(ver(10), &[node(1)], 7, now);
        assert!(ledger.awaiting_first_ack(now + Duration::from_millis(999)));
        assert!(!ledger.awaiting_first_ack(now + FIRST_ANSWER_GRACE));
        // Queued again, and sent again: the first send stays long past.
        let due = now + RESEND_FIRST_BACKOFF;
        assert_eq!(pass(&mut ledger, due, 7, 8, true).1, (1, 0));
        assert!(!ledger.awaiting_first_ack(due));
        ledger.mark_sent(ver(10), &[node(1)], 7, due);
        assert!(!ledger.awaiting_first_ack(due));
        // One fresh record is waited for beside a long-sent one.
        ledger.retain(rec(2, 11, 1), false, due);
        assert!(ledger.awaiting_first_ack(due));
        ledger.mark_sent(ver(11), &[node(1)], 7, due);
        assert!(ledger.awaiting_first_ack(due));
        assert!(!ledger.awaiting_first_ack(due + FIRST_ANSWER_GRACE));
        assert_eq!(ledger.len(), 2);
    }

    #[test]
    fn ledger_wait_is_none_only_when_empty() {
        assert_eq!(RESEND_POLL, Duration::from_millis(500));
        assert_eq!(ledger_wait(0), None);
        assert_eq!(ledger_wait(1), Some(RESEND_POLL));
        assert_eq!(ledger_wait(usize::MAX), Some(RESEND_POLL));
    }

    #[test]
    fn a_closed_ledger_takes_nothing_and_a_second_close_reports_nothing() {
        let now = Instant::now();
        let mut ledger = ledger();
        ledger.retain(rec(1, 10, 1), false, now);
        ledger.retain(rec(2, 11, 1), false, now);
        assert_eq!(ledger.close(), Some(2));
        assert_eq!((ledger.len(), ledger.bytes()), (0, 0));
        assert_eq!(ledger.retain(rec(3, 12, 1), false, now), Retain::Closed);
        assert_eq!(ledger.answer(ver(10), node(1), false), NONE_LEFT);
        assert_eq!(ledger.mark_sent(ver(11), &[node(1)], 7, now), NONE_LEFT);
        assert_eq!(
            pass(&mut ledger, now + DEADLINE, 7, 8, true),
            (vec![], (0, 0))
        );
        assert_eq!(ledger.len(), 0);
        assert_eq!(ledger.close(), None);
        assert_eq!(self::ledger().close(), Some(0));
    }
}
