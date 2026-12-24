//! A donor does not report an id done that holds a cold part by the time the
//! stream would vouch for it.

use super::super::serve::vouched;

#[test]
fn vouched_holds_back_the_cold_ids_and_keeps_the_order_of_the_rest() {
    let cold = |id: u16| id % 2 == 1;
    assert_eq!(vouched(Vec::new(), cold), (Vec::new(), 0));
    assert_eq!(vouched(vec![8, 2, 6], cold), (vec![8, 2, 6], 0));
    assert_eq!(vouched(vec![8, 3, 2, 5, 6], cold), (vec![8, 2, 6], 2));
    assert_eq!(vouched(vec![7, 1, 3], cold), (Vec::new(), 3));
}

#[cfg(not(feature = "sim"))]
mod over_a_socket {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::StreamExt as _;
    use futures::future::BoxFuture;
    use futures::stream::BoxStream;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use smol_str::SmolStr;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::sync::CancellationToken;

    use super::super::{as_mesh_stream, bucket_wire_record, no_tls};
    use crate::net::{RequestHandler, StServe};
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

    /// Serves [`DropsMidStream`] to a requester speaking `peer_protocol`.
    /// Returns every frame it receives before the connection closes, and
    /// what [`serve_st_buckets`](super::super::super::serve::serve_st_buckets)
    /// answers.
    async fn transfer(peer_protocol: u16, turns_cold: u16) -> (Vec<Seen>, bool) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("listener has a local addr");
        let accept = tokio::spawn(async move { listener.accept().await.expect("accept").0 });
        let client_stream = TcpStream::connect(addr).await.expect("connect");
        let server_stream = accept.await.expect("connection accepted");
        let mut client = super::super::super::framing::new_framed(as_mesh_stream(client_stream));

        let cancel = CancellationToken::new();
        let mesh = crate::net::MeshInner::for_tests(no_tls(), cancel.clone());
        let served = tokio::spawn(async move {
            let mut server =
                super::super::super::framing::new_framed(as_mesh_stream(server_stream));
            super::super::super::serve::serve_st_buckets(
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
        });

        let seen = tokio::time::timeout(Duration::from_secs(30), async {
            let mut seen = Vec::new();
            while let Some(msg) = super::super::super::framing::recv_msg(&mut client).await {
                seen.push(match msg.expect("decodes") {
                    Msg::StBucketChunk { recs, done, .. } => Seen::Chunk {
                        records: recs.len(),
                        done,
                    },
                    Msg::StBucketDone { bucket, .. } => Seen::Done(bucket),
                    other => panic!("unexpected frame {other:?}"),
                });
            }
            seen
        })
        .await
        .expect("the connection closes");
        let ended = tokio::time::timeout(Duration::from_secs(30), served)
            .await
            .expect("serve_st_buckets ends")
            .expect("serve_st_buckets does not panic");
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
}
