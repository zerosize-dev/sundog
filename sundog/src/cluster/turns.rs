//! Cooperative turns for the loops that drain a backlog: the inbound
//! dispatch and each cache's fan-out. Every await inside such a loop resolves
//! at once while its backlog lasts, so without a yield it keeps a runtime
//! worker for the whole burst. Gossip shares that runtime, and a peer whose
//! heartbeats stop arriving for long enough is declared dead by the failure
//! detector, which drops the frames queued for it. Each loop handles at most
//! [`TURN_RECORDS`] records per turn and yields between turns.

use std::future::Future;

/// The records a backlog loop handles between two yields to the runtime.
pub(super) const TURN_RECORDS: usize = 1024;

/// The work a backlog loop has done since it last yielded, in records.
#[derive(Debug)]
pub(super) struct TurnBudget {
    left: usize,
}

impl TurnBudget {
    /// A budget with a full turn of [`TURN_RECORDS`] ahead.
    pub(super) const fn new() -> Self {
        Self { left: TURN_RECORDS }
    }

    /// Charges `records` handled to the current turn and answers whether the
    /// turn is spent, starting a full one when it is. Pure; unit tested
    /// directly.
    pub(super) const fn charge(&mut self, records: usize) -> bool {
        if records >= self.left {
            self.left = TURN_RECORDS;
            true
        } else {
            self.left -= records;
            false
        }
    }

    /// Charges `records` and yields to the runtime once the turn is spent.
    pub(super) async fn spend(&mut self, records: usize) {
        if self.charge(records) {
            tokio::task::yield_now().await;
        }
    }
}

/// Whether a run of `records` waiting to be applied as one call fills a turn,
/// so the loop applies it before taking more. Pure; unit tested directly.
pub(super) const fn run_fills_turn(records: usize) -> bool {
    records >= TURN_RECORDS
}

/// Hands `items` to `handle` in order, at most [`TURN_RECORDS`] at a time,
/// and yields to the runtime between two calls. An empty `items` makes no
/// call.
pub(super) async fn in_turns<T, F, Fut>(items: Vec<T>, mut handle: F)
where
    F: FnMut(Vec<T>) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut items = items.into_iter();
    while !items.as_slice().is_empty() {
        handle(items.by_ref().take(TURN_RECORDS).collect()).await;
        if !items.as_slice().is_empty() {
            tokio::task::yield_now().await;
        }
    }
}
