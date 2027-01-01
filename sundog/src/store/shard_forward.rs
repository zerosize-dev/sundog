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
//! A local write takes no ledger lock: it queues the record for the fan-out,
//! which retains it when it takes it from the queue, before it sends it
//! ([`Shard::retain_forwards`]). A [`FanOutItem::Relay`] is another node's
//! record, or one already retained, and is never retained.
//!
//! The ledger lock sits above the fan-out queue's locks. A resend push and a
//! close's read of the pending items, both made under it, take them, and
//! nothing under the queue takes the ledger.

use std::collections::HashSet;
use std::future::Future;
use std::hash::Hash;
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
use super::{FanOutItem, ForwardAnswers, ForwardMetrics, Shard};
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

/// Which entries of a stripe group, noted as [`sort_group_answers`] takes them,
/// count as unread, given which of them `unread` says could not be ordered
/// against the stored record and which `tombstones` says are deletes. Every
/// entry so marked counts. A put that precedes its key's first delete also
/// counts where any such put of the key is marked, a pre-folded group's
/// absorbed contributions among them. A delete, and every entry of its key
/// after it, is decided by its own mark alone. Pure; unit tested directly.
pub(super) fn unread_entries(
    noted: &[(Hlc, Bytes, bool)],
    tombstones: &[bool],
    unread: &[bool],
) -> Vec<bool> {
    let mut deleted: HashSet<&Bytes> = HashSet::new();
    let leading: Vec<bool> = noted
        .iter()
        .zip(tombstones)
        .map(|((_, key, _), &tombstone)| {
            if tombstone {
                deleted.insert(key);
            }
            !deleted.contains(key)
        })
        .collect();
    let keys: HashSet<&Bytes> = noted
        .iter()
        .zip(&leading)
        .zip(unread)
        .filter(|&((_, &leading), &unread)| leading && unread)
        .map(|(((_, key, _), _), _)| key)
        .collect();
    noted
        .iter()
        .zip(leading)
        .zip(unread)
        .map(|(((_, key, _), leading), &unread)| unread || (leading && keys.contains(key)))
        .collect()
}

impl<K, V> Shard<K, V>
where
    K: Hash + Eq + Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Retains a copy of each [`FanOutItem::Forward`] record of `items` an
    /// owner's answer can name ([`Shard::retains`]), under one hold of the
    /// ledger lock, until its owners answer. The fan-out calls this on what it
    /// takes from the queue before it sends any of it. A shard that retains
    /// nothing takes no lock. Each copy shares its record's key and value
    /// buffers, which are allocations of their own.
    pub(crate) fn retain_forwards(&self, items: &[FanOutItem<K>]) {
        let mut forwards = self.retained_forwards(items).peekable();
        if forwards.peek().is_none() {
            return;
        }
        let mut ledger = self.lock_forward_ledger();
        self.retain_forwarded(&mut ledger, forwards);
    }

    /// The copies the ledger takes of `items`.
    fn retained_forwards<'a>(
        &'a self,
        items: &'a [FanOutItem<K>],
    ) -> impl Iterator<Item = WireRecord> + 'a {
        items.iter().filter_map(|item| match item {
            FanOutItem::Forward(rec) if self.retains(rec) => Some(rec.clone()),
            _ => None,
        })
    }

    /// Whether this shard retains forwards at all: it is `Mode::Distributed`,
    /// so it tracks ownership, and it bounds clock skew.
    pub(super) fn retains_forwards(&self) -> bool {
        self.ownership.is_some() && self.max_clock_skew_ms.is_some()
    }

    /// Whether the ledger takes `rec`: this shard retains forwards, and the
    /// record's version names this node.
    fn retains(&self, rec: &WireRecord) -> bool {
        self.retains_forwards() && rec.ver.node == self.node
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
    pub(crate) fn mark_forwards_sent(&self, sent: Vec<(Hlc, Awaited)>, view_hash: u64) {
        if sent.is_empty() {
            return;
        }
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
    pub(crate) fn next_forward_wait(&self) -> Option<Duration> {
        ledger_wait(self.lock_forward_ledger().len())
    }

    /// Resolves when a record enters an empty ledger.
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

    /// Closes the ledger, after it takes the forwards still queued for the
    /// fan-out as [`Shard::retain_forwards`] would, so each counts as the
    /// fan-out would have counted it. A caller that also closes the fan-out
    /// queue, which drops them, calls this first. The first close counts every
    /// record left as
    /// `sundog_forward_unconfirmed_total{reason="closed"}` and zeroes the
    /// gauges; a later one does nothing, so the drop of an old handle leaves a
    /// reopened cache's gauges alone.
    pub(super) fn close_forward_ledger_inner(&self) {
        let left = {
            let mut ledger = self.lock_forward_ledger();
            if self.retains_forwards() {
                self.fan_out.with_pending(|items| {
                    self.retain_forwarded(&mut ledger, self.retained_forwards(items));
                });
            }
            let Some(left) = ledger.close() else {
                return;
            };
            if self.forward_metrics.get().is_some() {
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

    /// The ledger's metric handles, registered on first use.
    fn forward_metrics(&self) -> &ForwardMetrics {
        self.forward_metrics
            .get_or_init(|| ForwardMetrics::new(&self.name))
    }

    /// Publishes `sundog_forward_retained{cache}` and
    /// `sundog_forward_retained_bytes{cache}` from `ledger`.
    fn publish_forward_ledger(&self, ledger: &ForwardLedger) {
        let metrics = self.forward_metrics();
        metrics.retained.set(gauge_value(ledger.len()));
        metrics.retained_bytes.set(gauge_value(ledger.bytes()));
    }

    /// Counts the records that left because every awaited node answered.
    fn count_forwards_left(&self, left: Left) {
        if left.acked > 0 {
            self.forward_metrics()
                .acked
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

    /// Test-only: what the fan-out task does with a backlog before it sends
    /// any of it, for a shard no such task drains: takes the queued items,
    /// retains the forwards among them and returns them all.
    #[cfg(test)]
    pub(crate) fn take_and_retain_for_test(&self) -> Vec<FanOutItem<K>> {
        let items = self.fan_out.drain();
        self.retain_forwards(&items);
        items
    }

    /// Test-only: holds the ledger lock until the returned guard drops.
    #[cfg(test)]
    pub(super) fn hold_forward_ledger(&self) -> impl Drop + '_ {
        self.lock_forward_ledger()
    }

    /// Test-only: replaces the ledger with an empty one of these caps.
    #[cfg(test)]
    pub(crate) fn set_forward_ledger_caps(&self, records: usize, bytes: usize) {
        *self.lock_forward_ledger() = ForwardLedger::new(records, bytes);
    }
}
