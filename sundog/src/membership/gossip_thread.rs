//! Gossip's own thread. chitchat and the loop that reads it run on a
//! single-threaded runtime on a thread named [`THREAD_NAME`], so a runtime
//! the application or sundog keeps busy delays no heartbeat, and no live
//! peer looks dead for it.
//!
//! chitchat keeps its state behind a fair mutex, which hands the lock to its
//! next waiter before that waiter is polled. A waiter on a stalled runtime
//! would hold the lock, and gossip with it, for as long as the stall lasts.
//! So only this thread locks that state: the rest of the crate reads watches
//! and sends commands.
//!
//! A node that gossips is one its peers send to and read from, so gossip must
//! not outlive the runtime that serves them. A task on that runtime stamps a
//! [`RuntimePulse`], and the gossip loop goes quiet once the runtime has run
//! nothing for [`ClusterConfig::stall_limit`], which lets the peers' failure
//! detectors drop the node. It gossips again at the next stamp, and stops for
//! good when the runtime is gone.
//!
//! [`ClusterConfig::stall_limit`]: crate::ClusterConfig::stall_limit

use std::error::Error;
use std::future::Future;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::stream::BoxStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time;

use crate::error::JoinError;

/// The gossip thread's name, one per cluster node or observer in the process.
const THREAD_NAME: &str = "sundog-gossip";

/// The longest time between two pulses of a runtime that keeps up.
const MAX_PULSE_INTERVAL: Duration = Duration::from_secs(1);

/// Discovered addresses waiting for the gossip loop: a seed stream that is
/// always ready waits here instead of growing a queue.
const SEED_QUEUE: usize = 16;

/// What drives a gossip loop from outside its thread, `C` being the commands
/// its handle sends.
pub(crate) struct Inputs<C> {
    /// Addresses discovery finds after the initial window; see
    /// [`forward_seeds`].
    pub(crate) seeds: mpsc::Receiver<SocketAddr>,
    pub(crate) commands: mpsc::UnboundedReceiver<C>,
    /// Whether the runtime the loop was started from still works.
    pub(crate) pulse: RuntimePulse,
}

/// Runs `session` on a new gossip thread and waits for what it sends on the
/// sender it is given: the outcome of starting gossip. The session runs until
/// its future ends. Its runtime is dropped then, which closes the gossip
/// socket, and only after that is the sender the session returned answered.
///
/// Events the session logs go to the subscriber that is the default where
/// `start` is called.
///
/// # Errors
///
/// Returns the session's own error, or [`JoinError::Membership`] if the
/// thread or its runtime does not start.
pub(crate) async fn start<T, S, F>(session: S) -> Result<T, JoinError>
where
    T: Send + 'static,
    S: FnOnce(oneshot::Sender<Result<T, JoinError>>) -> F + Send + 'static,
    F: Future<Output = Option<oneshot::Sender<()>>>,
{
    let (started, outcome) = oneshot::channel();
    let body = move || {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = started.send(Err(failed(error)));
                return;
            }
        };
        let reply = runtime.block_on(session(started));
        drop(runtime);
        if let Some(reply) = reply {
            let _ = reply.send(());
        }
    };
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    // With no subscriber yet, the thread keeps none of its own, so one the
    // application installs later still sees its events.
    let scoped = !dispatch.is::<tracing::subscriber::NoSubscriber>();
    thread::Builder::new()
        .name(THREAD_NAME.to_string())
        .spawn(move || {
            if scoped {
                tracing::dispatcher::with_default(&dispatch, body);
            } else {
                body();
            }
        })
        .map_err(failed)?;
    outcome
        .await
        .unwrap_or_else(|_| Err(failed("the gossip thread ended before gossip started")))
}

fn failed(error: impl Into<Box<dyn Error + Send + Sync>>) -> JoinError {
    JoinError::Membership(Box::new(std::io::Error::other(error)))
}

/// What a [`RuntimePulse`] tells the gossip loop about the runtime that
/// started it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeState {
    /// It ran the pulse task.
    Running,
    /// It has not run it for the whole limit.
    Stalled,
    /// It was dropped, and every task on it with it.
    Gone,
}

/// The gossip thread's view of the runtime the rest of the node runs on.
pub(crate) struct RuntimePulse {
    stamps: watch::Receiver<Instant>,
    limit: Duration,
}

impl RuntimePulse {
    /// Starts stamping on the current runtime, which counts as stalled after
    /// `limit` without a stamp; never with [`Duration::MAX`].
    pub(crate) fn start(limit: Duration) -> Self {
        let (tx, stamps) = watch::channel(Instant::now());
        tokio::spawn(stamp(tx, pulse_interval(limit)));
        Self { stamps, limit }
    }

    /// How long the runtime can go without a stamp before it counts as
    /// stalled.
    pub(crate) const fn limit(&self) -> Duration {
        self.limit
    }

    /// Waits for the next stamp, the end of the runtime, or, unless `stalled`
    /// says the stall is already known, for the limit to pass. Cancel safe.
    pub(crate) async fn next(&mut self, stalled: bool) -> RuntimeState {
        let deadline = if stalled {
            None
        } else {
            stalled_at(*self.stamps.borrow(), self.limit)
        };
        let limit_passes = async {
            match deadline {
                Some(at) => time::sleep_until(at.into()).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            // A stamp that landed while this thread was not running wins
            // over the deadline it missed.
            biased;
            changed = self.stamps.changed() => {
                if changed.is_ok() { RuntimeState::Running } else { RuntimeState::Gone }
            }
            () = limit_passes => RuntimeState::Stalled,
        }
    }
}

/// How often a runtime stamps its pulse when it counts as stalled after
/// `limit`: ten times per limit, and at least once per
/// [`MAX_PULSE_INTERVAL`]. Pure; unit tested directly.
fn pulse_interval(limit: Duration) -> Duration {
    (limit / 10).clamp(Duration::from_millis(1), MAX_PULSE_INTERVAL)
}

/// When a runtime last stamped at `last` counts as stalled under `limit`;
/// `None` for a limit past the clock's range, such as [`Duration::MAX`].
/// Pure; unit tested directly.
fn stalled_at(last: Instant, limit: Duration) -> Option<Instant> {
    last.checked_add(limit)
}

/// Stamps `stamps` with the current time every `every`, until the gossip loop
/// reading them ends.
async fn stamp(stamps: watch::Sender<Instant>, every: Duration) {
    let mut ticks = time::interval(every);
    ticks.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stamps.closed() => return,
            _ = ticks.tick() => {
                stamps.send_replace(Instant::now());
            }
        }
    }
}

/// Polls `seeds` on the current runtime and hands each address to the gossip
/// loop through the returned receiver. A discovery source is application
/// code, so it never runs on the gossip thread. The stream lives until the
/// loop drops the receiver, even after it ends, because it can hold the
/// source's own mechanism, such as the mDNS daemon.
pub(crate) fn forward_seeds(
    mut seeds: BoxStream<'static, SocketAddr>,
) -> mpsc::Receiver<SocketAddr> {
    let (tx, rx) = mpsc::channel(SEED_QUEUE);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = tx.closed() => return,
                addr = seeds.next() => {
                    let Some(addr) = addr else { break };
                    if tx.send(addr).await.is_err() {
                        return;
                    }
                }
            }
        }
        tx.closed().await;
    });
    rx
}

#[cfg(test)]
mod tests;
