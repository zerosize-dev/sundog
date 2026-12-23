//! The gossip thread's lifetime, the pulse rules, and that discovery sources
//! stay on the runtime that started them.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};

use futures::stream;
use tokio::runtime::Runtime;

use super::*;

/// Sets its flag when dropped.
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn one_worker_runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime builds")
}

#[test]
fn a_pulse_comes_ten_times_per_limit_and_at_least_once_a_second() {
    assert_eq!(
        pulse_interval(Duration::from_millis(500)),
        Duration::from_millis(50)
    );
    assert_eq!(
        pulse_interval(Duration::from_secs(10)),
        Duration::from_secs(1)
    );
    assert_eq!(pulse_interval(Duration::MAX), Duration::from_secs(1));
    assert_eq!(
        pulse_interval(Duration::from_nanos(1)),
        Duration::from_millis(1),
        "never zero, which an interval refuses"
    );
}

#[test]
fn a_runtime_stalls_one_limit_after_its_last_stamp_and_never_without_a_limit() {
    let last = Instant::now();
    let limit = Duration::from_secs(10);
    assert_eq!(stalled_at(last, limit), Some(last + limit));
    assert_eq!(stalled_at(last, Duration::MAX), None);
}

/// The pulse of a runtime that runs, stops running and runs again, read from
/// another runtime, then the end of that runtime.
#[tokio::test]
async fn a_pulse_follows_its_runtime_through_a_stall_to_its_end() {
    let node = one_worker_runtime();
    let mut pulse = {
        let _on_node = node.enter();
        RuntimePulse::start(Duration::from_millis(300))
    };
    assert_eq!(pulse.next(false).await, RuntimeState::Running);

    let (thaw, frozen) = std_mpsc::channel::<()>();
    node.spawn(async move {
        let _ = frozen.recv();
    });
    // Stamps that landed before the freeze come first.
    while pulse.next(false).await == RuntimeState::Running {}
    assert!(
        time::timeout(Duration::from_millis(600), pulse.next(true))
            .await
            .is_err(),
        "a known stall is not reported again"
    );

    drop(thaw);
    assert_eq!(pulse.next(true).await, RuntimeState::Running);

    node.shutdown_background();
    while pulse.next(false).await == RuntimeState::Running {}
    assert_eq!(pulse.next(false).await, RuntimeState::Gone);
}

#[tokio::test]
async fn a_pulse_without_a_limit_reports_no_stall() {
    let node = one_worker_runtime();
    let mut pulse = {
        let _on_node = node.enter();
        RuntimePulse::start(Duration::MAX)
    };
    assert_eq!(pulse.next(false).await, RuntimeState::Running);
    let (_thaw, frozen) = std_mpsc::channel::<()>();
    node.spawn(async move {
        let _ = frozen.recv();
    });
    let stalled = async { while pulse.next(false).await == RuntimeState::Running {} };
    let reported = time::timeout(Duration::from_secs(2), stalled).await;
    node.shutdown_background();
    assert!(reported.is_err());
}

/// The stamping task ends with the pulse it feeds.
#[tokio::test]
async fn dropping_a_pulse_ends_its_task() {
    let (tx, rx) = watch::channel(Instant::now());
    let task = tokio::spawn(stamp(tx, Duration::from_secs(3600)));
    drop(rx);
    time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the task ends once nothing reads its stamps")
        .expect("the task does not panic");
}

/// A session runs on its own named thread, off the caller's runtime, and is
/// answered only once everything it spawned is gone.
#[tokio::test]
async fn a_session_runs_on_its_own_thread_and_is_answered_after_its_runtime_is_gone() {
    let caller = thread::current().id();
    let spawned_gone = Arc::new(AtomicBool::new(false));
    let (stop, stopped) = oneshot::channel::<()>();
    let (reply, replied) = oneshot::channel();
    let on = {
        let spawned_gone = Arc::clone(&spawned_gone);
        start(async move |started| {
            let held = DropFlag(spawned_gone);
            tokio::spawn(async move {
                let _held = held;
                std::future::pending::<()>().await;
            });
            let here = thread::current();
            let _ = started.send(Ok((here.id(), here.name().map(str::to_owned))));
            let _ = stopped.await;
            Some(reply)
        })
        .await
        .expect("the session starts")
    };
    assert_ne!(on.0, caller);
    assert_eq!(on.1.as_deref(), Some(THREAD_NAME));
    assert!(!spawned_gone.load(Ordering::SeqCst));

    stop.send(()).expect("the session waits for its stop");
    replied.await.expect("the session is answered");
    assert!(
        spawned_gone.load(Ordering::SeqCst),
        "answered while a task of the session was still alive"
    );
}

#[tokio::test]
async fn a_session_that_fails_or_panics_before_it_starts_is_an_error() {
    let refused = start(async |started: oneshot::Sender<Result<(), JoinError>>| {
        let _ = started.send(Err(failed("refused")));
        None
    })
    .await;
    assert!(
        matches!(&refused, Err(JoinError::Membership(source)) if source.to_string() == "refused"),
        "{refused:?}"
    );

    let died = start(
        async |started: oneshot::Sender<Result<(), JoinError>>| -> Option<oneshot::Sender<()>> {
            drop(started);
            panic!("the session dies, as this test means it to");
        },
    )
    .await;
    assert!(matches!(died, Err(JoinError::Membership(_))), "{died:?}");
}

/// A subscriber set for the caller's scope only, as a test or an application
/// embedding sundog sets one, still gets what the gossip thread logs.
#[tokio::test]
async fn a_scoped_subscriber_hears_the_session() {
    #[derive(Clone, Default)]
    struct Written(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Written {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("lock").extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let written = Written::default();
    let sink = written.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .finish();
    let _scope = tracing::subscriber::set_default(subscriber);
    start(async |started| {
        tracing::warn!("said on the gossip thread");
        let _ = started.send(Ok(()));
        None
    })
    .await
    .expect("the session starts");
    let text = String::from_utf8(written.0.lock().expect("lock").clone()).expect("utf-8");
    assert!(text.contains("said on the gossip thread"), "{text}");
}

/// Addresses arrive in order, the source is polled off the gossip thread,
/// and it lives until the loop drops its receiver, even once it has ended.
#[tokio::test]
async fn forwarded_seeds_keep_their_order_and_their_source() {
    let addrs: Vec<SocketAddr> = (1..=40).map(|port| ([127, 0, 0, 1], port).into()).collect();
    let source_gone = Arc::new(AtomicBool::new(false));
    let held = DropFlag(Arc::clone(&source_gone));
    let seeds = stream::iter(addrs.clone()).map(move |addr| {
        let _source = &held;
        addr
    });
    let mut found = forward_seeds(seeds.boxed());
    let mut got = Vec::new();
    while let Some(addr) = time::timeout(Duration::from_secs(5), found.recv())
        .await
        .ok()
        .flatten()
    {
        got.push(addr);
        if got.len() == addrs.len() {
            break;
        }
    }
    assert_eq!(got, addrs);
    time::sleep(Duration::from_millis(100)).await;
    assert!(
        !source_gone.load(Ordering::SeqCst),
        "the source went with the end of its stream"
    );

    drop(found);
    time::timeout(Duration::from_secs(5), async {
        while !source_gone.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the source goes with the receiver");
}

/// A source that always has another address is polled only as fast as the
/// loop reads.
#[tokio::test]
async fn an_endless_source_waits_for_the_loop() {
    let polled = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&polled);
    let seeds = stream::repeat_with(move || {
        count.fetch_add(1, Ordering::SeqCst);
        SocketAddr::from(([127, 0, 0, 1], 1))
    });
    let found = forward_seeds(seeds.boxed());
    time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        polled.load(Ordering::SeqCst),
        SEED_QUEUE + 1,
        "the queue fills, and one address waits for room"
    );
    drop(found);
}
