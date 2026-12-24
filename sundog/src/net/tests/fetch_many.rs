//! Batch read tests: `Mesh::fetch_many`, its reply collector and the served
//! `FetchMany`, over real accept loops.

use super::*;
use crate::wire::Msg;

/// What one `fetch_many` call reached a [`BatchHandler`] with.
#[derive(Debug, PartialEq, Eq)]
struct Asked {
    cache: SmolStr,
    keys: Vec<Bytes>,
    view_hash: u64,
    budget: Duration,
}

/// Answers every `FetchMany` with `answer`, recording what it was asked.
/// Every other request finds nothing.
#[derive(Default)]
struct BatchHandler {
    answer: FetchManyAnswer,
    asked: Mutex<Vec<Asked>>,
}

impl RequestHandler for BatchHandler {
    fn fetch_many(
        &self,
        cache: SmolStr,
        keys: Vec<Bytes>,
        view_hash: u64,
        budget: Duration,
    ) -> BoxFuture<'_, FetchManyServe> {
        self.asked.lock().expect("unpoisoned").push(Asked {
            cache,
            keys,
            view_hash,
            budget,
        });
        let answer = self.answer.clone();
        Box::pin(async move { FetchManyServe::Answered(answer) })
    }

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
    ) -> BoxFuture<'_, crate::store::BucketEntries> {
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
    ) -> BoxFuture<'_, crate::store::PartEntries> {
        Box::pin(async { Vec::new() })
    }
}

fn keys() -> Vec<Bytes> {
    vec![Bytes::from_static(b"k1"), Bytes::from_static(b"k2")]
}

fn answer() -> FetchManyAnswer {
    FetchManyAnswer {
        found: vec![sample_record(1)],
        missed: vec![1],
        stale: Vec::new(),
        answered: 2,
    }
}

/// A client knowing the server at `handler` as a peer speaking `protocol`.
async fn pair(handler: Arc<dyn RequestHandler>, protocol: u16) -> (Mesh, Mesh) {
    let (server, _) = spawn_mesh(NodeId::from(1), handler).await;
    let (client, _) = spawn_mesh(NodeId::from(2), empty_handler()).await;
    client.update_peers(vec![peer_at_protocol(
        NodeId::from(1),
        server.local_addr(),
        protocol,
    )]);
    (server, client)
}

async fn ask(client: &Mesh) -> Result<FetchManyOutcome, CodecError> {
    client
        .fetch_many(
            NodeId::from(1),
            SmolStr::new("users"),
            keys(),
            42,
            Duration::from_millis(375),
        )
        .await
}

#[tokio::test]
async fn fetch_many_returns_the_responders_answer_and_passes_the_request_on() {
    let handler = Arc::new(BatchHandler {
        answer: answer(),
        ..BatchHandler::default()
    });
    let (_server, client) = pair(Arc::clone(&handler) as _, wire::PROTOCOL_VERSION).await;

    // Twice, so the second request goes out on the pooled connection.
    for _ in 0..2 {
        assert_eq!(
            ask(&client).await.expect("fetch_many succeeds"),
            FetchManyOutcome::Answered(answer())
        );
    }
    let asked = handler.asked.lock().expect("unpoisoned");
    assert_eq!(asked.len(), 2);
    assert_eq!(
        asked[0],
        Asked {
            cache: SmolStr::new("users"),
            keys: keys(),
            view_hash: 42,
            budget: Duration::from_millis(375),
        }
    );
}

#[tokio::test]
async fn fetch_many_is_declined_by_the_default_handler_body() {
    let (_server, client) = pair(empty_handler(), wire::PROTOCOL_VERSION).await;
    assert_eq!(
        ask(&client).await.expect("the exchange succeeds"),
        FetchManyOutcome::Declined
    );
    assert_eq!(
        empty_handler()
            .fetch_many(SmolStr::new("users"), keys(), 42, Duration::ZERO)
            .await,
        FetchManyServe::Unavailable
    );
}

#[tokio::test]
async fn fetch_many_refuses_a_peer_older_than_protocol_10() {
    let handler = Arc::new(BatchHandler::default());
    let (_server, client) = pair(Arc::clone(&handler) as _, 9).await;

    let err = ask(&client).await.expect_err("an old peer is never asked");
    let CodecError::Io(source) = err else {
        panic!("expected a CodecError::Io, got {err:?}");
    };
    assert_eq!(source.kind(), io::ErrorKind::Unsupported);
    assert!(handler.asked.lock().expect("unpoisoned").is_empty());
}

#[tokio::test]
async fn peer_protocol_is_the_gossiped_one_and_zero_for_a_stranger() {
    let (_server, client) = pair(empty_handler(), 9).await;
    assert_eq!(client.peer_protocol(NodeId::from(1)), 9);
    assert_eq!(client.peer_protocol(NodeId::from(77)), 0);
}

/// A raw dialer of a server's accept loop, its `Hello` naming `protocol`.
struct RawDialer(tokio_util::codec::Framed<TcpStream, LengthDelimitedCodec>);

impl RawDialer {
    async fn dial(addr: SocketAddr, protocol: u16) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect");
        let mut dialer = Self(tokio_util::codec::Framed::new(
            stream,
            LengthDelimitedCodec::new(),
        ));
        dialer
            .send(&Msg::Hello {
                node: NodeId::from(2),
                incarnation: 1,
                protocol,
                cluster: wire::UNNAMED_CLUSTER,
            })
            .await;
        dialer
    }

    async fn send(&mut self, msg: &Msg) {
        self.0
            .send(wire::encode(msg).expect("encodes"))
            .await
            .expect("send");
    }

    /// The next message, or `None` once the server closed the connection.
    async fn recv(&mut self) -> Option<Msg> {
        let frame = tokio::time::timeout(Duration::from_secs(5), self.0.next())
            .await
            .expect("the server answers or closes")?
            .expect("a readable frame");
        Some(wire::decode(&frame.freeze()).expect("decodes"))
    }
}

fn request() -> Msg {
    Msg::FetchMany {
        cache: SmolStr::new("users"),
        keys: keys(),
        view_hash: 42,
        budget_ms: 375,
    }
}

#[tokio::test]
async fn a_dialer_whose_hello_says_protocol_9_is_declined() {
    let handler = Arc::new(BatchHandler {
        answer: answer(),
        ..BatchHandler::default()
    });
    let (server, _) = spawn_mesh(NodeId::from(1), Arc::clone(&handler) as _).await;
    let mut dialer = RawDialer::dial(server.local_addr(), 9).await;

    dialer.send(&request()).await;
    assert_eq!(
        dialer.recv().await,
        Some(Msg::FetchDeclined {
            cache: SmolStr::new("users")
        })
    );
    assert_eq!(dialer.recv().await, Some(Msg::ReqDone));
    assert!(handler.asked.lock().expect("unpoisoned").is_empty());
}

/// A served `FetchMany` counts as a request: the accept loop closes the
/// connection after its request cap, which it does only for the kinds its
/// request list names.
#[tokio::test]
async fn fetch_many_counts_against_a_connections_request_cap() {
    let (server, _) = spawn_mesh(NodeId::from(1), Arc::new(BatchHandler::default())).await;
    let mut dialer = RawDialer::dial(server.local_addr(), wire::PROTOCOL_VERSION).await;

    for _ in 0..crate::net::conn::REQ_CONN_MAX_REQUESTS {
        dialer.send(&request()).await;
        assert!(matches!(
            dialer.recv().await,
            Some(Msg::FetchManyReply { .. })
        ));
        assert_eq!(dialer.recv().await, Some(Msg::ReqDone));
    }
    assert_eq!(dialer.recv().await, None, "the server closed at its cap");
}

/// What `fetch_many` makes of a responder that sends `replies` and
/// `ReqDone`, or closes after `replies` when `done` is false.
async fn collected(replies: Vec<Msg>, done: bool) -> Result<FetchManyOutcome, CodecError> {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut server = RawDialer(tokio_util::codec::Framed::new(
            stream,
            LengthDelimitedCodec::new(),
        ));
        // The hello, then the request.
        server.recv().await;
        server.recv().await;
        for reply in &replies {
            server.send(reply).await;
        }
        if done {
            server.send(&Msg::ReqDone).await;
            server.recv().await;
        }
    });
    let (client, _) = spawn_mesh(NodeId::from(2), empty_handler()).await;
    client.update_peers(vec![peer_at(NodeId::from(1), addr)]);
    ask(&client).await
}

#[tokio::test]
async fn the_fetch_many_collector_takes_one_reply_or_a_whole_decline() {
    let reply = Msg::FetchManyReply {
        found: answer().found,
        missed: answer().missed,
        stale: answer().stale,
        answered: answer().answered,
    };
    let declined = Msg::FetchDeclined {
        cache: SmolStr::new("users"),
    };
    assert_eq!(
        collected(vec![reply.clone()], true).await.expect("a reply"),
        FetchManyOutcome::Answered(answer())
    );
    assert_eq!(
        collected(vec![declined.clone()], true)
            .await
            .expect("a decline"),
        FetchManyOutcome::Declined
    );
    for (replies, done, what) in [
        (Vec::new(), true, "no reply before ReqDone"),
        (Vec::new(), false, "a connection closed with no reply"),
        (vec![reply.clone()], false, "a reply with no ReqDone"),
        (vec![reply.clone(), declined], true, "two replies"),
        (
            vec![Msg::FetchReply { rec: None }],
            true,
            "a single-key reply",
        ),
        (
            vec![Msg::FetchReply { rec: None }, reply],
            true,
            "a stray message before the reply",
        ),
    ] {
        assert!(collected(replies, done).await.is_err(), "{what}");
    }
}
