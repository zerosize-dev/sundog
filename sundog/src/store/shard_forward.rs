//! The acknowledged forwards of a [`Shard`]: the copy a `Mode::Distributed`
//! non-owner keeps of each write it stamps and forwards, the owners' answers
//! that release it, the resends of the ones left unanswered, and the check a receiver makes
//! before it applies a resend. The data structure and the rules it decides by
//! live in `forward_ledger.rs`.
//!
//! A shard with no `max_clock_skew` retains and resends nothing: no stamp is
//! bounded, so no receiver can tell a resend from a record whose delete it has
//! already collected.
//!
//! Only a record stamped with this node's id is retained. An owner addresses
//! its answer to the node in the record's version, and a re-arm forwards under
//! a merge-derived id that names no member.
//!
//! The ledger lock sits above the fan-out queue's locks. A push made under it
//! takes them, and nothing under the queue takes the ledger.

use std::collections::HashSet;
use std::future::Future;
use std::hash::Hash;
use std::sync::atomic::Ordering;
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use super::forward_ledger::{
    Awaited, ForwardLedger, Left, RESEND_PASS, Retain, forward_deadline, ledger_wait,
    resend_is_fresh,
};
use super::shard_skew::gauge_value;
use super::{FanOutItem, ForwardAnswers, Shard};
use crate::hlc::Hlc;
use crate::node::NodeId;
use crate::wire::WireRecord;

/// Sorts the holdable records of one stripe group into `answers`. `noted`
/// holds, per entry of the group, its version, its key bytes and whether its
/// writer is answered; `refused` says, per entry, whether the engine refused to
/// store it. A refusal stands for every record of its key in the group, since a
/// pre-folded group reports the contributions its survivor absorbed as lost.
/// Pure; unit tested directly.
pub(super) fn sort_group_answers(
    noted: &[(Hlc, Bytes, bool)],
    refused: &[bool],
    answers: &mut ForwardAnswers,
) {
    let refused_keys: HashSet<&Bytes> = noted
        .iter()
        .zip(refused)
        .filter(|&(_, &refused)| refused)
        .map(|((_, key, _), _)| key)
        .collect();
    for (ver, key, answered) in noted {
        if !answered {
            continue;
        }
        if refused_keys.contains(key) {
            answers.refused.push(*ver);
        } else {
            answers.settled.push(*ver);
        }
    }
}

impl<K, V> Shard<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Queues `rec` for the fan-out as a forward and, if an owner's answer can
    /// name it ([`Shard::retains`]), retains a copy of it until its owners
    /// answer. `false` once the queue is sealed or closed, with the ledger
    /// unchanged. The copy shares `rec`'s key and value buffers, which are
    /// allocations of their own.
    pub(super) fn queue_forward(&self, rec: WireRecord) -> bool {
        if !self.retains(&rec) {
            return self.fan_out.push(FanOutItem::Forward(rec));
        }
        let kept = rec.clone();
        // The push and the retain are one step under this lock: a drain that
        // takes the item at once finds the record retained.
        let mut ledger = self.lock_forward_ledger();
        if !self.fan_out.push(FanOutItem::Forward(rec)) {
            return false;
        }
        self.retain_forwarded(&mut ledger, [kept]);
        true
    }

    /// [`Shard::queue_forward`] for many records, queued in one step.
    pub(super) fn queue_forwards(&self, recs: Vec<WireRecord>) -> bool {
        let kept: Vec<WireRecord> = recs
            .iter()
            .filter(|rec| self.retains(rec))
            .cloned()
            .collect();
        let items = recs.into_iter().map(FanOutItem::Forward);
        if kept.is_empty() {
            return self.fan_out.extend(items);
        }
        let mut ledger = self.lock_forward_ledger();
        if !self.fan_out.extend(items) {
            return false;
        }
        self.retain_forwarded(&mut ledger, kept);
        true
    }

    /// Whether the ledger takes `rec`: this shard bounds clock skew, and the
    /// record's version names this node.
    fn retains(&self, rec: &WireRecord) -> bool {
        self.max_clock_skew_ms.is_some() && rec.ver.node == self.node
    }

    /// Retains each of `recs` in `ledger`. A record that does not fit goes out
    /// unretained and counts in `sundog_forward_unretained_total{cache}`.
    fn retain_forwarded(
        &self,
        ledger: &mut ForwardLedger,
        recs: impl IntoIterator<Item = WireRecord>,
    ) {
        let version_ordered = !self.resolver.merges() && !self.resolver.needs_value_bytes();
        let now = Instant::now();
        let mut held = false;
        let mut was_empty = false;
        let mut unretained = 0u64;
        for rec in recs {
            // An older record of the key loses to a tombstone anywhere, and
            // to any record under a resolver that orders by version alone.
            let supersede_older = rec.is_tombstone() || version_ordered;
            match ledger.retain(rec, supersede_older, now) {
                Retain::Held { was_empty: first } => {
                    held = true;
                    was_empty |= first;
                }
                Retain::Full => unretained += 1,
                Retain::Closed => {}
            }
        }
        if held {
            self.publish_forward_ledger(ledger);
        }
        if was_empty {
            self.forward_wake.notify_one();
        }
        if unretained > 0 {
            metrics::counter!("sundog_forward_unretained_total", "cache" => self.name.to_string())
                .increment(unretained);
        }
    }

    /// Takes `from`'s answers for retained records, releasing each record
    /// whose last awaited answer this is.
    pub(super) fn answer_forwards(&self, from: NodeId, answers: ForwardAnswers) {
        let ForwardAnswers { settled, refused } = answers;
        let mut left = Left::default();
        {
            let mut ledger = self.lock_forward_ledger();
            let answers = settled
                .into_iter()
                .map(|ver| (ver, false))
                .chain(refused.into_iter().map(|ver| (ver, true)));
            for (ver, refused) in answers {
                let gone = ledger.answer(ver, from, refused);
                left.acked += gone.acked;
                left.refused += gone.refused;
            }
            if left != Left::default() {
                self.publish_forward_ledger(&ledger);
            }
        }
        self.count_forwards_left(left);
    }

    /// Records that each record of `sent` went out under `view_hash`, to be
    /// answered by the nodes named beside it. An [`Awaited::Release`] record
    /// leaves at once, uncounted.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "only the unit tests report a send")
    )]
    pub(crate) fn mark_forwards_sent(&self, sent: Vec<(Hlc, Awaited)>, view_hash: u64) {
        let now = Instant::now();
        let mut left = Left::default();
        {
            let mut ledger = self.lock_forward_ledger();
            let before = ledger.len();
            for (ver, awaited) in sent {
                match awaited {
                    Awaited::Release => ledger.release(ver),
                    Awaited::Owners(owners) => {
                        let gone = ledger.mark_sent(ver, &owners, view_hash, now);
                        left.acked += gone.acked;
                        left.refused += gone.refused;
                    }
                }
            }
            if ledger.len() != before {
                self.publish_forward_ledger(&ledger);
            }
        }
        self.count_forwards_left(left);
    }

    /// One resend pass: releases the records past their deadline and queues
    /// those due again as [`FanOutItem::Resend`]. Does nothing while the
    /// fan-out queue is not open or its backlog is over capacity, and with no
    /// ownership view.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "only the unit tests run a resend pass")
    )]
    pub(crate) fn resend_due_forwards(&self) {
        if !self.fan_out.is_open() || self.fan_out.len() > self.fan_out_backlog_capacity {
            return;
        }
        let Some(view_hash) = self.ownership.as_ref().map(|t| t.current().view_hash()) else {
            return;
        };
        let deadline = forward_deadline(self.tombstone_ttl_ms, self.tombstone_max_ttl_ms);
        let (resent, expired) = {
            let mut ledger = self.lock_forward_ledger();
            let counts = ledger.take_due(
                Instant::now(),
                view_hash,
                deadline,
                RESEND_PASS,
                |records| {
                    self.fan_out
                        .extend(records.into_iter().map(FanOutItem::Resend))
                },
            );
            if counts.1 > 0 {
                self.publish_forward_ledger(&ledger);
            }
            counts
        };
        if resent > 0 {
            metrics::counter!("sundog_forward_resends_total", "cache" => self.name.to_string())
                .increment(u64::try_from(resent).unwrap_or(u64::MAX));
        }
        self.count_unconfirmed("expired", expired);
    }

    /// How long the resend task sleeps before its next pass; `None` with
    /// nothing retained. See [`ledger_wait`].
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "only the unit tests read the resend wait")
    )]
    pub(crate) fn next_forward_wait(&self) -> Option<Duration> {
        ledger_wait(self.lock_forward_ledger().len())
    }

    /// Resolves when a record enters an empty ledger.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "only the unit tests wait on the ledger")
    )]
    pub(crate) fn forward_wake_notified(&self) -> impl Future<Output = ()> + '_ {
        self.forward_wake.notified()
    }

    /// Splits resent records into those this node may apply and the versions
    /// of those it refuses: a record is fresh while no tombstone newer than it
    /// can have been collected ([`resend_is_fresh`]). The refused ones count
    /// in `sundog_forward_stale_dropped_total{cache}`.
    pub(super) fn retain_fresh(&self, recs: Vec<WireRecord>) -> (Vec<WireRecord>, Vec<Hlc>) {
        let now = self.now_ms();
        let (fresh, stale): (Vec<_>, Vec<_>) = recs.into_iter().partition(|rec| {
            resend_is_fresh(
                now,
                rec.ver.wall_ms,
                self.tombstone_ttl_ms,
                self.max_clock_skew_ms,
            )
        });
        if !stale.is_empty() {
            metrics::counter!(
                "sundog_forward_stale_dropped_total",
                "cache" => self.name.to_string()
            )
            .increment(u64::try_from(stale.len()).unwrap_or(u64::MAX));
        }
        (fresh, stale.into_iter().map(|rec| rec.ver).collect())
    }

    /// Whether an answer to a first send is still on its way.
    pub(super) fn forwards_awaiting_first_ack(&self) -> bool {
        self.lock_forward_ledger()
            .awaiting_first_ack(Instant::now())
    }

    /// Closes the ledger. The first close counts every record left as
    /// `sundog_forward_unconfirmed_total{reason="closed"}` and zeroes the
    /// gauges; a later one does nothing, so the drop of an old handle leaves a
    /// reopened cache's gauges alone.
    pub(super) fn close_forward_ledger_inner(&self) {
        let left = {
            let mut ledger = self.lock_forward_ledger();
            let Some(left) = ledger.close() else {
                return;
            };
            if self.forward_published.load(Ordering::Relaxed) {
                self.publish_forward_ledger(&ledger);
            }
            left
        };
        self.count_unconfirmed("closed", left);
    }

    /// The ledger, locked. Never held across an `.await`.
    fn lock_forward_ledger(&self) -> MutexGuard<'_, ForwardLedger> {
        self.forward_ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Publishes `sundog_forward_retained{cache}` and
    /// `sundog_forward_retained_bytes{cache}` from `ledger`.
    fn publish_forward_ledger(&self, ledger: &ForwardLedger) {
        self.forward_published.store(true, Ordering::Relaxed);
        metrics::gauge!("sundog_forward_retained", "cache" => self.name.to_string())
            .set(gauge_value(ledger.len()));
        metrics::gauge!("sundog_forward_retained_bytes", "cache" => self.name.to_string())
            .set(gauge_value(ledger.bytes()));
    }

    /// Counts the records that left because every awaited node answered.
    fn count_forwards_left(&self, left: Left) {
        if left.acked > 0 {
            metrics::counter!("sundog_forward_acked_total", "cache" => self.name.to_string())
                .increment(u64::try_from(left.acked).unwrap_or(u64::MAX));
        }
        self.count_unconfirmed("refused", left.refused);
    }

    /// Counts `records` that left unconfirmed for `reason`.
    fn count_unconfirmed(&self, reason: &'static str, records: usize) {
        if records > 0 {
            metrics::counter!(
                "sundog_forward_unconfirmed_total",
                "cache" => self.name.to_string(),
                "reason" => reason
            )
            .increment(u64::try_from(records).unwrap_or(u64::MAX));
        }
    }

    /// Test-only: how many records and bytes the ledger retains.
    #[cfg(test)]
    pub(crate) fn forwards_retained(&self) -> (usize, usize) {
        let ledger = self.lock_forward_ledger();
        (ledger.len(), ledger.bytes())
    }

    /// Test-only: replaces the ledger with an empty one of these caps.
    #[cfg(test)]
    pub(crate) fn set_forward_ledger_caps(&self, records: usize, bytes: usize) {
        *self.lock_forward_ledger() = ForwardLedger::new(records, bytes);
    }
}
