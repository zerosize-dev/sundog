//! A donor does not report an id done that holds a cold part by the time the
//! stream would vouch for it, and it closes the unfinished stream so the
//! requester reads every frame written.

use super::super::serve::{DrainRead, drain_reads_on, vouched};

#[test]
fn vouched_holds_back_the_cold_ids_and_keeps_the_order_of_the_rest() {
    let cold = |id: u16| id % 2 == 1;
    assert_eq!(vouched(Vec::new(), cold), (Vec::new(), 0));
    assert_eq!(vouched(vec![8, 2, 6], cold), (vec![8, 2, 6], 0));
    assert_eq!(vouched(vec![8, 3, 2, 5, 6], cold), (vec![8, 2, 6], 2));
    assert_eq!(vouched(vec![7, 1, 3], cold), (Vec::new(), 3));
}

#[test]
fn drain_reads_on_after_a_frame_and_after_nothing_else() {
    assert!(drain_reads_on(DrainRead::Frame));
    assert!(!drain_reads_on(DrainRead::Eof));
    assert!(!drain_reads_on(DrainRead::Broken));
    assert!(!drain_reads_on(DrainRead::TimedOut));
    assert!(!drain_reads_on(DrainRead::Cancelled));
}

#[cfg(not(feature = "sim"))]
mod over_a_socket {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use futures::stream::BoxStream;
    use futures::{SinkExt as _, StreamExt as _};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use smol_str::SmolStr;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    use super::super::super::framing::{PeerFramed, new_framed, recv_msg, send_msg};
    use super::super::super::serve::{DrainRead, close_unfinished, serve_st_buckets};
    use super::super::{as_mesh_stream, bucket_wire_record, no_tls};
    use crate::net::{MeshInner, MeshStream, RequestHandler, StServe};
    use crate::node::NodeId;
    use crate::store::{
        BucketDigest, BucketEntries, BucketLen, BucketPart, BucketPartDigests, KeyVersion,
        PartEntries,
    };
    use crate::wire::{self, Msg, WireRecord};

    /// Streams one chunk each for ids 0, 1 and 2. The id `turns_cold` is
    /// cold from the moment the stream produces its chunk; an id past 2
    /// leaves every streamed id warm.
    struct DropsMidStream {
        turns_cold: u16,
    }

    impl RequestHandler for DropsMidStream {
        fn snapshot_chunks(&self, _cache: SmolStr) -> BoxStream<'static, Vec<WireRecord>> {
            Box::pin(futures::stream::empty())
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
        fn records_for(
            &self,
            _cache: SmolStr,
            _keys: Vec<Bytes>,
        ) -> BoxFuture<'_, Vec<WireRecord>> {
            Box::pin(async { Vec::new() })
        }
        fn bucket_lens(
            &self,
            _cache: SmolStr,
            _buckets: Vec<u16>,
        ) -> BoxFuture<'_, Vec<BucketLen>> {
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
        #[allow(private_interfaces, reason = "StServe is crate-private")]
        fn st_serve(
            &self,
            _cache: SmolStr,
            ids: Vec<u16>,
            _view_hash: u64,
        ) -> BoxFuture<'_, StServe> {
            let dropped = Arc::new(AtomicBool::new(false));
            let drops = Arc::clone(&dropped);
            let turns_cold = self.turns_cold;
            let chunks = futures::stream::iter(0u8..3).map(move |n| {
                let id = u16::from(n);
                if id == turns_cold {
                    drops.store(true, Ordering::SeqCst);
                }
                (id, vec![bucket_wire_record(n)])
            });
            Box::pin(async move {
                StServe::Stream {
                    chunks: chunks.boxed(),
                    parts: ids.len() as u64,
                    order: ids,
                    turned_cold: Box::new(move |id| {
                        id == turns_cold && dropped.load(Ordering::SeqCst)
                    }),
                }
            })
        }
    }

    /// One frame of a transfer, reduced to what these tests compare.
    #[derive(Debug, PartialEq, Eq)]
    enum Seen {
        Chunk { records: usize, done: bool },
        Done(u16),
    }

    /// How many parts `sundog_rebalance_parts_total` counts as served.
    fn parts_served(snapshotter: &Snapshotter) -> u64 {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                key.key().name() == "sundog_rebalance_parts_total"
                    && key
                        .key()
                        .labels()
                        .any(|label| label.key() == "direction" && label.value() == "served")
            })
            .map(|(.., value)| match value {
                DebugValue::Counter(n) => n,
                other => panic!("a counter, not {other:?}"),
            })
            .sum()
    }

    /// `msg` as a [`Seen`].
    fn seen_of(msg: Msg) -> Seen {
        match msg {
            Msg::StBucketChunk { recs, done, .. } => Seen::Chunk {
                records: recs.len(),
                done,
            },
            Msg::StBucketDone { bucket, .. } => Seen::Done(bucket),
            other => panic!("unexpected frame {other:?}"),
        }
    }

    /// A loopback connection whose far end runs [`serve_st_buckets`] over
    /// [`DropsMidStream`].
    struct Serving {
        /// The requester's end of the connection.
        client: PeerFramed,
        /// The task serving the pull, and what it answers.
        served: JoinHandle<bool>,
        /// The donor's mesh, where it records acks.
        mesh: Arc<MeshInner>,
        /// The served connection's token.
        cancel: CancellationToken,
    }

    /// The two ends of a loopback connection: the dialed one, then the
    /// accepted one.
    async fn loopback() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let accept = tokio::spawn(async move { listener.accept().await.expect("accept").0 });
        let dialed = TcpStream::connect(addr).await.expect("connect");
        (dialed, accept.await.expect("connection accepted"))
    }

    /// Starts a donor that serves a requester speaking `peer_protocol`, over
    /// the streams `dial` and `accept` yield for the two ends.
    async fn serve_over(
        dial: impl Future<Output = MeshStream>,
        accept: impl Future<Output = MeshStream> + Send + 'static,
        peer_protocol: u16,
        turns_cold: u16,
    ) -> Serving {
        let cancel = CancellationToken::new();
        let mesh = MeshInner::for_tests(no_tls(), cancel.clone());
        let served = tokio::spawn({
            let mesh = Arc::clone(&mesh);
            let cancel = cancel.clone();
            async move {
                let mut server = new_framed(accept.await);
                serve_st_buckets(
                    &mut server,
                    SmolStr::new("users"),
                    vec![0, 1, 2],
                    42,
                    &DropsMidStream { turns_cold },
                    mesh.as_ref(),
                    NodeId::from(9),
                    peer_protocol,
                    &cancel,
                )
                .await
            }
        });
        Serving {
            client: new_framed(dial.await),
            served,
            mesh,
            cancel,
        }
    }

    /// [`serve_over`] a plaintext loopback connection.
    async fn serve(peer_protocol: u16, turns_cold: u16) -> Serving {
        let (dialed, accepted) = loopback().await;
        serve_over(
            std::future::ready(as_mesh_stream(dialed)),
            std::future::ready(as_mesh_stream(accepted)),
            peer_protocol,
            turns_cold,
        )
        .await
    }

    /// Every frame `client` receives before the donor's end of stream.
    async fn read_to_close(client: &mut PeerFramed) -> Vec<Seen> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut seen = Vec::new();
            while let Some(msg) = recv_msg(client).await {
                seen.push(seen_of(msg.expect("decodes")));
            }
            seen
        })
        .await
        .expect("the stream ends")
    }

    /// What the serving task answers, within `guard`.
    async fn answer(served: JoinHandle<bool>, guard: Duration) -> bool {
        tokio::time::timeout(guard, served)
            .await
            .expect("serve_st_buckets ends")
            .expect("serve_st_buckets does not panic")
    }

    /// Serves a requester speaking `peer_protocol` that reads to the end of
    /// the stream and closes. Returns every frame it receives and what
    /// [`serve_st_buckets`] answers.
    async fn transfer(peer_protocol: u16, turns_cold: u16) -> (Vec<Seen>, bool) {
        let Serving {
            mut client, served, ..
        } = serve(peer_protocol, turns_cold).await;
        let seen = read_to_close(&mut client).await;
        drop(client);
        let ended = answer(served, Duration::from_secs(30)).await;
        (seen, ended)
    }

    const CHUNK: Seen = Seen::Chunk {
        records: 1,
        done: false,
    };

    /// Every case runs on the current-thread runtime, so the local recorder
    /// sees what the serving task counts.
    #[tokio::test]
    async fn serve_st_buckets_reports_no_done_for_an_id_that_turns_cold_and_ends_unfinished() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let (seen, ended) = transfer(wire::PROTOCOL_VERSION, 1).await;
        assert_eq!(seen, [CHUNK, Seen::Done(0), CHUNK, CHUNK, Seen::Done(2)]);
        assert!(ended, "the connection is done, with no final chunk");
        assert_eq!(parts_served(&snapshotter), 0);
    }

    /// The last id has no chunk after it, so it is reported, or held back,
    /// once the stream ends.
    #[tokio::test]
    async fn serve_st_buckets_reports_no_done_for_a_last_id_that_turns_cold() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let (seen, ended) = transfer(wire::PROTOCOL_VERSION, 2).await;
        assert_eq!(seen, [CHUNK, Seen::Done(0), CHUNK, Seen::Done(1), CHUNK]);
        assert!(ended, "the connection is done, with no final chunk");
        assert_eq!(parts_served(&snapshotter), 0);
    }

    #[tokio::test]
    async fn serve_st_buckets_counts_the_parts_of_a_stream_with_no_cold_id() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let (seen, ended) = transfer(wire::PROTOCOL_VERSION, 3).await;
        assert_eq!(
            seen,
            [
                CHUNK,
                Seen::Done(0),
                CHUNK,
                Seen::Done(1),
                CHUNK,
                Seen::Done(2),
                Seen::Chunk {
                    records: 0,
                    done: true
                },
            ]
        );
        assert!(!ended, "the connection stays open for the next request");
        assert_eq!(parts_served(&snapshotter), 3);
    }

    #[tokio::test]
    async fn serve_st_buckets_ends_unfinished_for_a_requester_that_takes_no_per_id_done() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let (seen, ended) = transfer(wire::PROTOCOL_ST_BUCKET_DONE_ACK - 1, 1).await;
        assert_eq!(seen, [CHUNK, CHUNK, CHUNK]);
        assert!(ended, "the connection is done, with no final chunk");
        assert_eq!(parts_served(&snapshotter), 0);
    }

    /// The frames of a stream whose id 1 turns cold.
    const UNFINISHED: [Seen; 5] = [CHUNK, Seen::Done(0), CHUNK, CHUNK, Seen::Done(2)];

    /// Reads `serving`'s stream with a delay before each read, acking every
    /// id reported done, and asserts that every frame arrives, the stream
    /// ends cleanly and the donor records the acks. A donor that closes with
    /// acks still on their way fails an ack send and records none.
    async fn assert_slow_acks_lose_nothing(serving: Serving) {
        let Serving {
            mut client,
            served,
            mesh,
            ..
        } = serving;

        let seen = tokio::time::timeout(Duration::from_secs(30), async {
            let mut seen = Vec::new();
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let Some(msg) = recv_msg(&mut client).await else {
                    break;
                };
                let msg = msg.expect("a clean stream, with no reset");
                if let Msg::StBucketDone { cache, bucket } = &msg {
                    let ack = Msg::StBucketAck {
                        cache: cache.clone(),
                        bucket: *bucket,
                        view_hash: 42,
                    };
                    send_msg(&mut client, &ack).await.expect("the ack sends");
                }
                seen.push(seen_of(msg));
            }
            seen
        })
        .await
        .expect("the stream ends");
        drop(client);

        assert_eq!(seen, UNFINISHED);
        assert!(answer(served, Duration::from_secs(30)).await);
        let donor = HashSet::from([NodeId::from(9)]);
        assert_eq!(
            mesh.acked_owners(
                &SmolStr::new("users"),
                &[0, 1, 2],
                Duration::from_mins(1),
                42,
            ),
            HashMap::from([(0, donor.clone()), (2, donor)])
        );
    }

    #[tokio::test]
    async fn serve_st_buckets_loses_no_frame_to_a_requester_that_acks_slowly() {
        assert_slow_acks_lose_nothing(serve(wire::PROTOCOL_VERSION, 1).await).await;
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn serve_st_buckets_loses_no_frame_to_a_slow_acking_requester_over_tls() {
        let (server_tls, client_tls) = crate::net::tls::fixtures::mesh_tls_pair();
        let (dialed, accepted) = loopback().await;
        let serving = serve_over(
            async move { client_tls.connect(dialed).await.expect("dials") },
            async move { server_tls.accept(accepted).await.expect("accepts") },
            wire::PROTOCOL_VERSION,
            1,
        )
        .await;
        assert_slow_acks_lose_nothing(serving).await;
    }

    #[tokio::test]
    async fn serve_st_buckets_cuts_a_silent_requester_once_the_wait_runs_out() {
        let wait = Duration::from_millis(300);
        crate::net::with_request_timeout(wait, async {
            let started = Instant::now();
            let mut serving = serve(wire::PROTOCOL_VERSION, 1).await;
            assert_eq!(read_to_close(&mut serving.client).await, UNFINISHED);

            // `serving.client` stays open and silent. The guard is under the
            // default request timeout, so only the override ends the wait.
            assert!(answer(serving.served, Duration::from_secs(5)).await);
            assert!(started.elapsed() >= wait);
        })
        .await;
    }

    #[tokio::test]
    async fn serve_st_buckets_cuts_a_silent_requester_once_cancelled() {
        let mut serving = serve(wire::PROTOCOL_VERSION, 1).await;
        assert_eq!(read_to_close(&mut serving.client).await, UNFINISHED);

        // The end of stream comes from the write half's shutdown, with the
        // donor still reading.
        assert!(!serving.served.is_finished());

        // Inside the request timeout, so only the token ends the wait.
        serving.cancel.cancel();
        assert!(answer(serving.served, Duration::from_secs(5)).await);
    }

    /// The two ends of a loopback connection, framed: the requester's, then
    /// the donor's.
    async fn framed_pair() -> (PeerFramed, PeerFramed) {
        let (dialed, accepted) = loopback().await;
        (
            new_framed(as_mesh_stream(dialed)),
            new_framed(as_mesh_stream(accepted)),
        )
    }

    /// What [`close_unfinished`] on `donor`, for the `users` cache, ends with.
    async fn close(
        donor: &mut PeerFramed,
        mesh: &MeshInner,
        wait: Duration,
        cancel: &CancellationToken,
    ) -> DrainRead {
        let cache = SmolStr::new("users");
        let closing = close_unfinished(donor, &cache, mesh, NodeId::from(9), wait, cancel);
        tokio::time::timeout(Duration::from_secs(5), closing)
            .await
            .expect("the close ends")
    }

    #[tokio::test]
    async fn close_unfinished_records_its_caches_acks_and_ignores_other_frames() {
        let (mut requester, mut donor) = framed_pair().await;
        let cancel = CancellationToken::new();
        let mesh = MeshInner::for_tests(no_tls(), cancel.clone());
        let users = SmolStr::new("users");
        let other = SmolStr::new("other");
        for msg in [
            Msg::StBucketAck {
                cache: other.clone(),
                bucket: 0,
                view_hash: 42,
            },
            Msg::StUnavailable {
                cache: users.clone(),
            },
            Msg::StBucketAck {
                cache: users.clone(),
                bucket: 2,
                view_hash: 42,
            },
        ] {
            send_msg(&mut requester, &msg).await.expect("sends");
        }
        drop(requester);

        let ended = close(&mut donor, &mesh, Duration::from_secs(30), &cancel).await;

        assert_eq!(ended, DrainRead::Eof);
        let window = Duration::from_mins(1);
        assert_eq!(
            mesh.acked_owners(&users, &[0, 1, 2], window, 42),
            HashMap::from([(2, HashSet::from([NodeId::from(9)]))])
        );
        assert_eq!(
            mesh.acked_owners(&other, &[0, 1, 2], window, 42),
            HashMap::new()
        );
    }

    #[tokio::test]
    async fn close_unfinished_ends_at_a_broken_frame_a_spent_wait_or_a_cancel() {
        let cancel = CancellationToken::new();
        let mesh = MeshInner::for_tests(no_tls(), cancel.clone());
        let long = Duration::from_secs(30);

        let (mut requester, mut donor) = framed_pair().await;
        requester
            .send(Bytes::from_static(&[0xff]))
            .await
            .expect("an unknown frame sends");
        let ended = close(&mut donor, &mesh, long, &cancel).await;
        assert_eq!(ended, DrainRead::Broken);

        let (_requester, mut donor) = framed_pair().await;
        let ended = close(&mut donor, &mesh, Duration::from_millis(50), &cancel).await;
        assert_eq!(ended, DrainRead::TimedOut);

        let (_requester, mut donor) = framed_pair().await;
        cancel.cancel();
        let ended = close(&mut donor, &mesh, long, &cancel).await;
        assert_eq!(ended, DrainRead::Cancelled);
    }
}
