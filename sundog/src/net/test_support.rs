//! Shared real-transport test helpers for other modules' tests that need a
//! live [`Mesh`] pair, notably `cluster::rebalance`'s bucket-pull tests:
//! `net::tests` builds a richer `FixtureHandler` for its own use, but that
//! module is private to `net`, so a cross-module test gets its
//! own minimal fixture here instead of duplicating `net`'s.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use smol_str::SmolStr;
use tokio::sync::mpsc;

use super::{AeServeOutcome, InboundMsg, Mesh, OutboxFull, RequestHandler, StServe};
use crate::config::ClusterConfig;
use crate::membership::Peer;
use crate::node::{NodeId, NodeName};
use crate::store::{
    BucketDigest, BucketEntries, BucketLen, BucketPart, BucketPartDigests, KeyVersion, PartEntries,
};
use crate::wire::{self, WireRecord};

/// Binds a `Mesh` on loopback with `handler` answering requests: the donor
/// or requester side of a real two-mesh test, mirroring the private
/// `spawn_mesh` test helper in `net::tests`.
pub(crate) async fn spawn_mesh(
    node: NodeId,
    handler: Arc<dyn RequestHandler>,
) -> (Mesh, mpsc::Receiver<InboundMsg>) {
    let addr: SocketAddr = "127.0.0.1:0".parse().expect("valid loopback addr");
    Mesh::spawn(addr, node, 1, &ClusterConfig::default(), handler)
        .await
        .expect("bind loopback")
}

/// A `Peer` entry for `node` at `addr`, speaking the current build's
/// protocol: for `Mesh::update_peers` in a real two-mesh test.
pub(crate) fn peer_at(node: NodeId, addr: SocketAddr) -> Peer {
    Peer {
        node,
        name: NodeName::new("test", node),
        gossip_addr: addr,
        data_addr: addr,
        incarnation: 1,
        protocol: wire::PROTOCOL_VERSION,
    }
}

/// The frames queued or reserved in `peer`'s replicate outbox in `mesh`.
pub(crate) fn outbox_queued(mesh: &Mesh, peer: NodeId) -> usize {
    let table = mesh.inner.peers.read().expect("lock");
    table
        .get(&peer)
        .expect("peer registered")
        .replicate_tx
        .queued()
}

/// Ends the writer of `peer`'s handle in `mesh` and waits for its replicate
/// outbox to close. The handle stays in the peer table.
pub(crate) async fn end_writer(mesh: &Mesh, peer: NodeId) {
    let tx = {
        let table = mesh.inner.peers.read().expect("lock");
        let handle = table.get(&peer).expect("peer registered");
        handle.cancel.cancel();
        handle.replicate_tx.clone()
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while !matches!(tx.try_reserve(0), Err(OutboxFull::Closed)) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a cancelled writer closes its outbox");
}

/// Stops tokio's clock until [`FrozenClock::thaw`], for a step over real
/// sockets whose outcome depends on how long it takes by
/// [`tokio::time::Instant`]. No tokio timer fires until the thaw, so every
/// wait under it is bounded with [`within_wall`]. It needs the current-thread
/// runtime.
pub(crate) struct FrozenClock {
    release: Sender<()>,
    held: tokio::task::JoinHandle<()>,
}

impl FrozenClock {
    /// Pauses the clock and keeps a blocking task running, which stops the
    /// paused clock from advancing to the next timer.
    pub(crate) fn freeze() -> Self {
        tokio::time::pause();
        let (release, released) = channel::<()>();
        // Ends once `release` drops, with the guard or in `thaw`.
        let held = tokio::task::spawn_blocking(move || {
            let _ = released.recv();
        });
        Self { release, held }
    }

    /// Ends the blocking task and resumes the clock.
    pub(crate) async fn thaw(self) {
        drop(self.release);
        self.held.await.expect("the blocking task does not panic");
        tokio::time::resume();
    }
}

/// `fut`'s output, or `None` once `limit` of wall-clock time has passed. It
/// uses no tokio timer, so it bounds a wait while the clock is frozen.
pub(crate) async fn within_wall<T>(limit: Duration, fut: impl Future<Output = T>) -> Option<T> {
    let (done, waiting) = channel::<()>();
    // Returns at `limit`, or as soon as `done` drops with this call.
    let expired = tokio::task::spawn_blocking(move || {
        let _ = waiting.recv_timeout(limit);
    });
    let out = tokio::select! {
        biased;
        out = fut => Some(out),
        _ = expired => None,
    };
    drop(done);
    out
}

/// A [`RequestHandler`] that serves an `StBuckets` pull deterministically:
/// `st_buckets_available` answers `view_hash == self.view_hash`, and
/// `st_bucket_chunks` replays `chunks` (already bucket-tagged) verbatim,
/// optionally stalling forever afterward. A part-scoped anti-entropy
/// digest exchange at `view_hash` finds nothing differing, as a donor with
/// nothing more to give answers, unless `ae_stale` or `ae_unavailable`
/// declines it. Every
/// other lookup answers empty, never exercised by a bucket-pull test. Used by `cluster::rebalance`'s
/// tests, which need to control exactly which bucket a chunk belongs to and
/// whether a bucket's stream ever completes, without reimplementing the
/// rest of `RequestHandler`'s surface at that call site.
#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag scripts one independent donor behavior for a test"
)]
pub(crate) struct BucketPullHandler {
    pub(crate) view_hash: u64,
    pub(crate) chunks: Vec<(u16, Vec<WireRecord>)>,
    /// When `true`, the stream hangs forever once `chunks` is exhausted
    /// instead of ending: a donor stalled mid-group, for a partial-group
    /// test.
    pub(crate) stall_after: bool,
    /// Every id list `st_bucket_chunks` was asked for, in call order.
    pub(crate) requested: std::sync::Mutex<Vec<Vec<u16>>>,
    /// When `true`, every requested id is owned here but not yet pulled: a
    /// cold donor that declines every pull.
    pub(crate) cold: bool,
    /// When `true`, every anti-entropy digest exchange answers `Stale`, as
    /// a donor whose view has moved on since it declined the pull does.
    pub(crate) ae_stale: bool,
    /// When `true`, every anti-entropy digest exchange is declined as
    /// `Unavailable`, as a node that never opened the cache answers.
    pub(crate) ae_unavailable: bool,
    /// When `true`, the donor holds every requested id back: each stream
    /// ends unfinished, as one does whose donor cannot read a key.
    pub(crate) holds_back: bool,
    /// When `true`, the donor finishes the lowest requested id and holds the
    /// rest back: each stream that asks for more than one id credits one and
    /// ends unfinished.
    pub(crate) holds_back_but_first: bool,
    /// Called from `st_bucket_chunks` with the number of requests so far,
    /// this one included.
    pub(crate) on_request: Option<Box<dyn Fn(usize) + Send + Sync>>,
}

impl BucketPullHandler {
    /// `Digests(empty)` at this donor's view hash, `Stale` at another one
    /// or whenever `ae_stale` is set.
    fn ae_answer<T: Default>(&self, view_hash: u64) -> AeServeOutcome<T> {
        if self.ae_unavailable {
            return AeServeOutcome::Unavailable;
        }
        if view_hash == self.view_hash && !self.ae_stale {
            AeServeOutcome::Digests(T::default())
        } else {
            AeServeOutcome::Stale {
                responder_view_hash: self.view_hash ^ 1,
            }
        }
    }
}

impl RequestHandler for BucketPullHandler {
    fn snapshot_chunks(&self, _cache: SmolStr) -> BoxStream<'static, Vec<WireRecord>> {
        let chunks: Vec<Vec<WireRecord>> =
            self.chunks.iter().map(|(_, recs)| recs.clone()).collect();
        Box::pin(futures::stream::iter(chunks))
    }

    fn digests(&self, _cache: SmolStr) -> BoxFuture<'_, Vec<BucketDigest>> {
        Box::pin(async { Vec::new() })
    }

    fn bucket_entries(&self, _cache: SmolStr, _bucket: u16) -> BoxFuture<'_, Vec<KeyVersion>> {
        Box::pin(async { Vec::new() })
    }

    fn entries_for_buckets(
        &self,
        _cache: SmolStr,
        _buckets: Vec<u16>,
    ) -> BoxFuture<'_, BucketEntries> {
        Box::pin(async { Vec::new() })
    }

    fn records_for(&self, _cache: SmolStr, _keys: Vec<Bytes>) -> BoxFuture<'_, Vec<WireRecord>> {
        Box::pin(async { Vec::new() })
    }

    fn bucket_lens(&self, _cache: SmolStr, _buckets: Vec<u16>) -> BoxFuture<'_, Vec<BucketLen>> {
        Box::pin(async { Vec::new() })
    }

    fn part_digests(
        &self,
        _cache: SmolStr,
        _buckets: Vec<u16>,
    ) -> BoxFuture<'_, Vec<BucketPartDigests>> {
        Box::pin(async { Vec::new() })
    }

    fn entries_for_parts(
        &self,
        _cache: SmolStr,
        _parts: Vec<BucketPart>,
    ) -> BoxFuture<'_, PartEntries> {
        Box::pin(async { Vec::new() })
    }

    fn ae_digest_scoped(
        &self,
        _cache: SmolStr,
        view_hash: u64,
        _buckets: Vec<BucketDigest>,
    ) -> BoxFuture<'_, AeServeOutcome<Vec<BucketDigest>>> {
        let answer = self.ae_answer(view_hash);
        Box::pin(async move { answer })
    }

    fn ae_digest_masked(
        &self,
        _cache: SmolStr,
        view_hash: u64,
        _buckets: Vec<(u16, u64, u64)>,
    ) -> BoxFuture<'_, AeServeOutcome<Vec<BucketPartDigests>>> {
        let answer = self.ae_answer(view_hash);
        Box::pin(async move { answer })
    }

    fn st_buckets_available(&self, _cache: SmolStr, view_hash: u64) -> BoxFuture<'_, bool> {
        let available = view_hash == self.view_hash;
        Box::pin(async move { available })
    }

    fn st_buckets_cold(&self, _cache: SmolStr, _buckets: Vec<u16>) -> BoxFuture<'_, bool> {
        let cold = self.cold;
        Box::pin(async move { cold })
    }

    /// The trait's default, with the stream's `holds_back` answering this
    /// handler's flags: every id under `holds_back`, every id but the lowest
    /// under `holds_back_but_first`.
    #[allow(private_interfaces, reason = "see RequestHandler::fetch's doc comment")]
    fn st_serve(&self, cache: SmolStr, ids: Vec<u16>, view_hash: u64) -> BoxFuture<'_, StServe> {
        let (every, but_first) = (self.holds_back, self.holds_back_but_first);
        let first = ids.iter().copied().min();
        Box::pin(async move {
            if !self.st_buckets_available(cache.clone(), view_hash).await {
                return StServe::Stale {
                    responder_view_hash: self.ownership_view_hash(cache).unwrap_or(0),
                };
            }
            if self.st_buckets_cold(cache.clone(), ids.clone()).await {
                return StServe::Cold;
            }
            let parts = (ids.len() as u64).saturating_mul(crate::store::PART_COUNT as u64);
            StServe::Stream {
                chunks: self.st_bucket_chunks(cache, ids.clone()),
                order: ids,
                parts,
                holds_back: Box::new(move |id| every || (but_first && Some(id) != first)),
            }
        })
    }

    fn st_bucket_chunks(
        &self,
        _cache: SmolStr,
        buckets: Vec<u16>,
    ) -> BoxStream<'static, (u16, Vec<WireRecord>)> {
        let asked = {
            let mut requested = self
                .requested
                .lock()
                .expect("invariant: fixture mutex is never poisoned");
            requested.push(buckets);
            requested.len()
        };
        if let Some(on_request) = &self.on_request {
            on_request(asked);
        }
        let chunks = futures::stream::iter(self.chunks.clone());
        if self.stall_after {
            Box::pin(chunks.chain(futures::stream::pending()))
        } else {
            Box::pin(chunks)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frozen_clock_holds_time_still_until_the_thaw() {
        let clock = FrozenClock::freeze();
        let started = tokio::time::Instant::now();
        let sleeper = tokio::spawn(tokio::time::sleep(Duration::from_millis(10)));
        let wall = std::time::Instant::now();

        // A wait that starts no blocking task of its own, so only the guard
        // keeps the paused clock from jumping to the sleeper's timer.
        let (wake, woken) = tokio::sync::oneshot::channel::<()>();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(60));
            let _ = wake.send(());
        });
        woken.await.expect("the thread wakes the test");

        assert!(wall.elapsed() >= Duration::from_millis(50));
        assert_eq!(tokio::time::Instant::now(), started);
        assert!(!sleeper.is_finished(), "no timer fires under the freeze");
        clock.thaw().await;
        within_wall(Duration::from_secs(10), sleeper)
            .await
            .expect("the sleep fires after the thaw")
            .expect("the sleeper does not panic");
    }

    #[tokio::test]
    async fn within_wall_answers_the_output_or_none_at_the_limit_under_a_frozen_clock() {
        let clock = FrozenClock::freeze();

        let done = within_wall(Duration::from_secs(10), async {
            tokio::task::yield_now().await;
            7
        })
        .await;
        assert_eq!(done, Some(7));

        let wall = std::time::Instant::now();
        let never = within_wall(Duration::from_millis(100), std::future::pending::<()>()).await;
        let waited = wall.elapsed();
        assert_eq!(never, None);
        assert!(waited >= Duration::from_millis(100), "{waited:?}");
        assert!(waited < Duration::from_secs(5), "{waited:?}");
        clock.thaw().await;
    }

    #[tokio::test]
    async fn bucket_pull_handler_replays_its_chunks_then_stalls_when_asked() {
        let rec = WireRecord {
            key: Bytes::from_static(b"k"),
            value: Some(Bytes::from_static(b"v")),
            ver: crate::hlc::Hlc {
                wall_ms: 1,
                logical: 0,
                node: NodeId::from(1),
            },
            expires_at_ms: None,
        };
        let handler = BucketPullHandler {
            view_hash: 7,
            chunks: vec![(0, vec![rec.clone()])],
            stall_after: true,
            ..Default::default()
        };
        assert!(handler.st_buckets_available(SmolStr::new("c"), 7).await);
        assert!(!handler.st_buckets_available(SmolStr::new("c"), 8).await);

        let mut stream = handler.st_bucket_chunks(SmolStr::new("c"), vec![0]);
        assert_eq!(stream.next().await, Some((0u16, vec![rec])));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), stream.next())
                .await
                .is_err(),
            "stall_after keeps the stream pending once chunks is exhausted"
        );
    }

    #[tokio::test]
    async fn spawn_mesh_and_peer_at_produce_a_dialable_pair() {
        let handler: Arc<dyn RequestHandler> = Arc::new(BucketPullHandler {
            view_hash: 0,
            chunks: Vec::new(),
            stall_after: false,
            ..Default::default()
        });
        let (mesh_a, _inbound_a) = spawn_mesh(NodeId::from(1), Arc::clone(&handler)).await;
        let (mesh_b, _inbound_b) = spawn_mesh(NodeId::from(2), handler).await;
        mesh_b.update_peers(vec![peer_at(NodeId::from(1), mesh_a.local_addr())]);
        mesh_a.shutdown().await;
        mesh_b.shutdown().await;
    }
}
