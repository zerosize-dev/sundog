//! What a node answers a peer's distribution-mode read: the keys of one
//! request are served in runs, each reading its parts' marks before its
//! records between two readings of the view hash, and the batch reply is
//! assembled under a byte budget and a time budget. A single-key fetch is a
//! run of one.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use bytes::Bytes;

use crate::explain::ServeVerdict;
use crate::net::FetchManyAnswer;
use crate::store::{PartId, ShardOps};
use crate::verdict;
use crate::wire::{self, Msg, WireRecord};

/// The keys of a batch's first run; each later run doubles.
const FIRST_RUN: usize = 8;
/// The most keys one run reads.
const LARGEST_RUN: usize = 256;

/// The key counts of a batch's successive runs, before the request's end
/// cuts the last one short: 8, 16, 32 and so on up to 256. Pure; unit
/// tested directly.
pub(super) fn run_sizes() -> impl Iterator<Item = usize> {
    std::iter::successors(Some(FIRST_RUN), |len| Some((len * 2).min(LARGEST_RUN)))
}

/// Whether a batch that has covered `answered` keys in `elapsed` reads a
/// run of `next_len` more within `budget`. The first run is always read. A
/// later run is read only while `elapsed` is under `budget` and the run, at
/// the pace of the keys so far, ends at `budget` or before. Pure; unit
/// tested directly.
pub(super) fn starts_run(
    answered: u32,
    next_len: usize,
    elapsed: Duration,
    budget: Duration,
) -> bool {
    if answered == 0 {
        return true;
    }
    let (elapsed, budget) = (elapsed.as_nanos(), budget.as_nanos());
    // `elapsed * next_len / answered <= budget - elapsed`, without the
    // division. A product past `u128` is past any budget.
    elapsed < budget
        && elapsed.saturating_mul(next_len as u128) <= (budget - elapsed) * u128::from(answered)
}

/// What a run makes of one key: the serve verdict and the record read for
/// it, or `None` for a key the shard holds and could not read, which is
/// declined whatever the verdict would be.
pub(super) type Classified = Option<(ServeVerdict, Option<WireRecord>)>;

/// One run's answers, in key order.
pub(super) struct ServedRun {
    pub(super) answers: Vec<Classified>,
    /// The view hash read after the records.
    pub(super) local_hash: u64,
}

/// Serves `keys` against `shard` for a requester at `view_hash`: reads this
/// node's view hash, then every key's distrust and cold marks, then the
/// records of the trusted keys, then the view hash again. A trusted key the
/// records hold nothing for, in a part warm on the first reading, has its
/// cold mark read once more, so a part marked during the run turns no key of
/// it into a miss. The views match
/// only if both readings equal `view_hash`, so a view that moves during the
/// run turns no key into a miss. A distrusted key is not read. `None` when
/// the shard has no view hash.
pub(super) async fn serve_run(
    shard: &dyn ShardOps,
    keys: &[Bytes],
    view_hash: u64,
) -> Option<ServedRun> {
    let before = shard.ownership_view_hash()?;
    // Both marks are read before any record, so a pull landing during the
    // read cannot clear a cold mark an answer then trusts. A key found
    // nowhere reads the cold mark after the records too, since an entry can
    // leave a part while they are read.
    let marks: Vec<(bool, bool)> = keys
        .iter()
        .map(|key| {
            let part = PartId::of_key(key);
            (shard.is_unverified_part(part), shard.is_cold_part(part))
        })
        .collect();
    let trusted: Vec<Bytes> = keys
        .iter()
        .zip(&marks)
        .filter(|(_, (distrusted, _))| !distrusted)
        .map(|(key, _)| key.clone())
        .collect();
    let (records, unreadable) = if trusted.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        shard.records_for_fetch(trusted).await
    };
    let local_hash = shard.ownership_view_hash()?;
    let views_match = before == view_hash && local_hash == view_hash;
    let records: HashMap<Bytes, WireRecord> = records
        .into_iter()
        .map(|rec| (rec.key.clone(), rec))
        .collect();
    let unreadable: HashSet<Bytes> = unreadable.into_iter().collect();
    let answers = keys
        .iter()
        .zip(marks)
        .map(|(key, (distrusted, cold))| {
            let rec = if distrusted { None } else { records.get(key) };
            if rec.is_none() && unreadable.contains(key) {
                return None;
            }
            let verdict = verdict::fetch_serve_verdict(verdict::ServeInputs {
                distrusted,
                served: rec.is_some(),
                views_match,
                cold: cold
                    || (!distrusted && rec.is_none() && shard.is_cold_part(PartId::of_key(key))),
            });
            Some((verdict, rec.cloned()))
        })
        .collect();
    Some(ServedRun {
        answers,
        local_hash,
    })
}

/// What a batch reply says about one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum KeyAnswer {
    /// The record held for the key.
    Found(WireRecord),
    /// A definitive miss.
    Missed,
    /// No record, and the views differ.
    Stale,
    /// The key is in no list: this node cannot vouch for it.
    Unlisted,
}

/// The batch form of a run's answer for one key. Pure; unit tested directly.
pub(super) fn key_answer(classified: Classified) -> KeyAnswer {
    match classified {
        Some((ServeVerdict::Serve, Some(rec))) => KeyAnswer::Found(rec),
        Some((ServeVerdict::Miss, _)) => KeyAnswer::Missed,
        Some((ServeVerdict::Stale, _)) => KeyAnswer::Stale,
        Some((
            ServeVerdict::Serve
            | ServeVerdict::DeclineDistrusted
            | ServeVerdict::DeclineCold
            | ServeVerdict::DeclineUnreadable,
            _,
        ))
        | None => KeyAnswer::Unlisted,
    }
}

/// Whether a reply holding `rec` and nothing else fits one frame, checked by
/// encoding it.
fn fits_alone(rec: &WireRecord) -> bool {
    // A record past a frame by its bytes alone is not worth encoding.
    let bytes = rec.key.len() + rec.value.as_ref().map_or(0, Bytes::len);
    bytes < wire::MAX_FRAME
        && wire::encode(&Msg::FetchManyReply {
            found: vec![rec.clone()],
            missed: Vec::new(),
            stale: Vec::new(),
            answered: 1,
        })
        .is_ok()
}

/// A batch reply under construction: keys are offered in request order until
/// one would pass the byte budget.
///
/// Every record and every listed position is charged, and the first entry
/// that would pass the budget ends the reply. A record larger than the budget
/// is taken only as the request's first key, alone, when that reply fits a
/// frame; one that fits no frame is left unlisted and covered. So a
/// non-empty request always has at least its first key answered.
#[derive(Debug)]
pub(super) struct ReplyAssembly {
    budget: usize,
    used: usize,
    full: bool,
    answer: FetchManyAnswer,
}

impl ReplyAssembly {
    pub(super) fn new(budget: usize) -> Self {
        Self {
            budget,
            used: 0,
            full: false,
            answer: FetchManyAnswer::default(),
        }
    }

    /// Whether the reply takes no further key.
    pub(super) fn is_full(&self) -> bool {
        self.full
    }

    /// How many keys the reply covers.
    pub(super) fn answered(&self) -> u32 {
        self.answer.answered
    }

    /// Takes the next key's answer, or ends the reply before it.
    pub(super) fn offer(&mut self, answer: KeyAnswer) {
        if self.full {
            return;
        }
        let position = self.answer.answered;
        let first = position == 0;
        let cost = match &answer {
            KeyAnswer::Found(rec) => {
                rec.key.len()
                    + rec.value.as_ref().map_or(0, Bytes::len)
                    + wire::FETCH_MANY_RECORD_MAX_WIRE_LEN
            }
            KeyAnswer::Missed | KeyAnswer::Stale => wire::FETCH_MANY_POSITION_MAX_WIRE_LEN,
            KeyAnswer::Unlisted => 0,
        };
        let fits = self.used.saturating_add(cost) <= self.budget;
        match answer {
            KeyAnswer::Found(rec) if fits => self.answer.found.push(rec),
            KeyAnswer::Found(rec) if first => {
                if !fits_alone(&rec) {
                    // Covered, in no list, and charged nothing.
                    self.answer.answered = 1;
                    return;
                }
                self.answer.found.push(rec);
                self.full = true;
            }
            KeyAnswer::Missed if fits || first => self.answer.missed.push(position),
            KeyAnswer::Stale if fits || first => self.answer.stale.push(position),
            KeyAnswer::Unlisted => {}
            KeyAnswer::Found(_) | KeyAnswer::Missed | KeyAnswer::Stale => {
                self.full = true;
                return;
            }
        }
        self.used = self.used.saturating_add(cost);
        self.answer.answered = position + 1;
    }

    pub(super) fn finish(self) -> FetchManyAnswer {
        self.answer
    }
}

/// Answers a batch of `keys` for a requester at `view_hash`, run by run,
/// until the keys end, the reply is full or [`starts_run`] refuses the next
/// run on `elapsed`, the time since the request arrived on a monotonic
/// clock, and `budget`. Only the first [`wire::FETCH_MANY_KEYS`] keys are
/// served: the reply does not cover the rest. A run whose view hash cannot
/// be read leaves its keys unlisted.
pub(super) async fn serve_many(
    shard: &dyn ShardOps,
    keys: &[Bytes],
    view_hash: u64,
    budget: Duration,
    elapsed: impl Fn() -> Duration + Send,
) -> FetchManyAnswer {
    let mut reply = ReplyAssembly::new(wire::FETCH_MANY_REPLY_BUDGET);
    let mut rest = &keys[..keys.len().min(wire::FETCH_MANY_KEYS)];
    for len in run_sizes() {
        let len = len.min(rest.len());
        if len == 0 || reply.is_full() || !starts_run(reply.answered(), len, elapsed(), budget) {
            break;
        }
        let (run, tail) = rest.split_at(len);
        rest = tail;
        match serve_run(shard, run, view_hash).await {
            Some(served) => {
                for classified in served.answers {
                    reply.offer(key_answer(classified));
                }
            }
            None => {
                for _ in run {
                    reply.offer(KeyAnswer::Unlisted);
                }
            }
        }
    }
    reply.finish()
}
