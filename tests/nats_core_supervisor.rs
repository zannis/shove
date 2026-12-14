#![cfg(feature = "nats-core")]

//! `ConsumerSupervisor<NatsCore>` and `Publisher<NatsCore>` through the
//! generic `Broker<NatsCore>` against a server without JetStream.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use shove::nats_core::{NatsCoreClient, NatsCoreConfig};
use shove::{
    Broker, ConsumerOptions, MessageHandler, MessageMetadata, NatsCore, Outcome, RawBytesCodec,
    SequenceFailure, SequencedTopic, ShoveError, SupervisorOutcome, TopologyBuilder,
    define_sequenced_topic, define_topic,
};
use testcontainers::core::ContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, ImageExt};
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};
#[cfg(feature = "metrics")]
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const TIMEOUT: Duration = Duration::from_secs(30);
const QUIET: Duration = Duration::from_millis(300);
const PROBE: &[u8] = b"probe";

define_topic!(
    Orders,
    Vec<u8>,
    TopologyBuilder::new("core-sup-orders").build(),
    codec = RawBytesCodec
);

define_topic!(
    Restarted,
    Vec<u8>,
    TopologyBuilder::new("core-sup-restart").build(),
    codec = RawBytesCodec
);

define_topic!(
    Drained,
    Vec<u8>,
    TopologyBuilder::new("core-sup-drain").build(),
    codec = RawBytesCodec
);

define_topic!(
    Published,
    Vec<u8>,
    TopologyBuilder::new("core-sup-published").build(),
    codec = RawBytesCodec
);

define_sequenced_topic!(
    Sequenced,
    Vec<u8>,
    |msg: &Vec<u8>| String::from_utf8_lossy(msg).into_owned(),
    TopologyBuilder::new("core-sup-seq")
        .sequenced(SequenceFailure::Skip)
        .allow_message_loss()
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    BboBridge,
    Vec<u8>,
    TopologyBuilder::new("bbo-bridge")
        .nats_subjects(["markets-feed.market.BBO.>"])
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    SplitA,
    Vec<u8>,
    TopologyBuilder::new("q-a")
        .nats_subjects(["split-feed.market.>"])
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    SplitB,
    Vec<u8>,
    TopologyBuilder::new("q-b")
        .nats_subjects(["split-feed.market.>"])
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    WildDead,
    Vec<u8>,
    TopologyBuilder::new("core-sup-wild-dead")
        .nats_subjects(["wild-dead-feed.*"])
        .dlq()
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    BadSubject,
    Vec<u8>,
    TopologyBuilder::new("core-sup-bad-subject")
        .nats_subjects(["a b"])
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    OverlappingDlq,
    Vec<u8>,
    TopologyBuilder::new("core-sup-overlap")
        .nats_subjects(["overlap-feed.>"])
        .dlq_named("overlap-feed.dead")
        .build(),
    codec = RawBytesCodec
);

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener
        .local_addr()
        .expect("read the bound address")
        .port()
}

/// A raw client, retried while a freshly started container's port comes up.
async fn raw_connect(url: &str) -> async_nats::Client {
    let mut attempt = 0u32;
    loop {
        match async_nats::connect(url).await {
            Ok(raw) => return raw,
            Err(_) if attempt < 20 => {
                attempt += 1;
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            Err(e) => panic!("raw connect: {e:?}"),
        }
    }
}

/// A server without JetStream, on a host port Docker picks.
async fn start_server() -> (ContainerAsync<NatsContainer>, String) {
    start_reachable(|| {
        (
            NatsContainer::default().with_cmd(&NatsServerCmd::default()),
            None,
        )
    })
    .await
}

/// A server without JetStream on a fixed host port, so a restart keeps its
/// address.
async fn start_pinned_server() -> (ContainerAsync<NatsContainer>, String) {
    start_reachable(|| {
        let port = free_port();
        let request = NatsContainer::default()
            .with_cmd(&NatsServerCmd::default())
            .with_mapped_port(port, ContainerPort::Tcp(4222));
        (request, Some(port))
    })
    .await
}

const START_ATTEMPTS: u32 = 5;

/// Starts a container from `request`, which names its host port when it pins
/// one, until one's NATS port accepts connections. Under load a picked free
/// port can be taken before Docker binds it, and Docker can publish a port
/// that refuses every connection; both are retried on a new container.
async fn start_reachable(
    mut request: impl FnMut() -> (ContainerRequest<NatsContainer>, Option<u16>),
) -> (ContainerAsync<NatsContainer>, String) {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let (request, pinned) = request();
        let container = match request.start().await {
            Ok(container) => container,
            Err(e) if attempt < START_ATTEMPTS && lost_port_race(&e) => continue,
            Err(e) => panic!("start NATS container: {e:?}"),
        };
        let host = container.get_host().await.expect("get host").to_string();
        let port = match pinned {
            Some(port) => port,
            None => container
                .get_host_port_ipv4(4222)
                .await
                .expect("get NATS port"),
        };
        if accepts_connections(&host, port).await {
            return (container, format!("nats://{host}:{port}"));
        }
        assert!(
            attempt < START_ATTEMPTS,
            "no container's NATS port accepted a connection in {START_ATTEMPTS} starts"
        );
    }
}

fn lost_port_race(e: &testcontainers::TestcontainersError) -> bool {
    let e = format!("{e:?}");
    e.contains("address already in use") || e.contains("port is already allocated")
}

async fn accepts_connections(host: &str, port: u16) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(_)) =
            tokio::time::timeout_at(deadline, tokio::net::TcpStream::connect((host, port))).await
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

async fn broker(url: &str) -> Broker<NatsCore> {
    let client = NatsCoreClient::connect_with_retry(&NatsCoreConfig::new(url), 10)
        .await
        .expect("connect to NATS");
    Broker::<NatsCore>::from_client(client)
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Records each payload; a probe payload only marks the subscription live.
#[derive(Clone, Default)]
struct Recorder {
    probes: Arc<AtomicUsize>,
    payloads: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    reject: bool,
}

impl<T: shove::Topic<Message = Vec<u8>>> MessageHandler<T> for Recorder {
    type Context = ();
    async fn handle(&self, msg: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
        self.record(msg)
    }
}

impl Recorder {
    fn rejecting() -> Self {
        Self {
            reject: true,
            ..Self::default()
        }
    }

    fn record(&self, msg: Vec<u8>) -> Outcome {
        if msg == PROBE {
            self.probes.fetch_add(1, Ordering::SeqCst);
            return Outcome::Ack;
        }
        self.payloads.lock().unwrap().push(msg);
        if self.reject {
            Outcome::Reject
        } else {
            Outcome::Ack
        }
    }

    fn payloads(&self) -> Vec<Vec<u8>> {
        self.payloads.lock().unwrap().clone()
    }
}

/// Publishes probes until the handler sees one: core NATS drops a message
/// published before the subscription reaches the server.
async fn wait_subscribed<T>(publisher: &shove::Publisher<NatsCore>, handler: &Recorder)
where
    T: shove::Topic<Message = Vec<u8>>,
{
    let deadline = Instant::now() + TIMEOUT;
    while handler.probes.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the subscription never went live"
        );
        publisher
            .publish::<T>(&PROBE.to_vec())
            .await
            .expect("publish a probe");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn supervisor_register_consumes_through_the_broker() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let publisher = broker.publisher().await.expect("publisher");
    let handler = Recorder::default();
    let mut supervisor = broker.consumer_supervisor();
    supervisor
        .register::<Orders, _>(handler.clone(), ConsumerOptions::new())
        .expect("register");
    let token = supervisor.cancellation_token();
    let run = tokio::spawn(supervisor.run_until_timeout(std::future::pending(), TIMEOUT));

    wait_subscribed::<Orders>(&publisher, &handler).await;
    publisher
        .publish::<Orders>(&b"order-1".to_vec())
        .await
        .expect("publish");
    wait_until("the order is handled", || !handler.payloads().is_empty()).await;
    assert_eq!(handler.payloads(), vec![b"order-1".to_vec()]);

    token.cancel();
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("the supervisor stops in time")
        .expect("the supervisor task does not panic");
    assert_eq!((outcome.errors, outcome.panics), (0, 0));
    assert!(!outcome.timed_out);
}

#[tokio::test]
async fn supervisor_register_refuses_a_sequenced_topic_without_declare() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let mut supervisor = broker.consumer_supervisor();

    let err = supervisor
        .register::<Sequenced, _>(Recorder::default(), ConsumerOptions::new())
        .expect_err("a sequenced topic is refused");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(msg.contains("core-sup-seq"), "{msg}");
    assert!(msg.contains("NatsCore"), "{msg}");

    let outcome = supervisor
        .run_until_timeout(std::future::ready(()), TIMEOUT)
        .await;
    assert_eq!(
        (outcome.errors, outcome.panics),
        (0, 0),
        "nothing was spawned"
    );
}

#[tokio::test]
async fn supervisor_register_refuses_an_invalid_subject() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let mut supervisor = broker.consumer_supervisor();

    let err = supervisor
        .register::<BadSubject, _>(Recorder::default(), ConsumerOptions::new())
        .expect_err("a subject with whitespace is refused");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(msg.contains("core-sup-bad-subject"), "{msg}");
    assert!(msg.contains("a b"), "{msg}");

    let outcome = supervisor
        .run_until_timeout(std::future::ready(()), TIMEOUT)
        .await;
    assert_eq!(
        (outcome.errors, outcome.panics),
        (0, 0),
        "nothing was spawned"
    );
}

#[tokio::test]
async fn overlapping_dlq_is_refused_at_registration() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let mut supervisor = broker.consumer_supervisor();

    let err = supervisor
        .register::<OverlappingDlq, _>(Recorder::rejecting(), ConsumerOptions::new())
        .expect_err("a DLQ the topic subscribes to is refused");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(msg.contains("core-sup-overlap"), "{msg}");
    assert!(msg.contains("overlap-feed.dead"), "{msg}");
    assert!(msg.contains("would re-deliver dead letters"), "{msg}");

    let outcome = supervisor
        .run_until_timeout(std::future::ready(()), TIMEOUT)
        .await;
    assert_eq!(
        (outcome.errors, outcome.panics),
        (0, 0),
        "nothing was spawned"
    );
}

#[tokio::test]
async fn supervisor_register_refuses_explicit_reconnect_limit_before_spawning() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let mut supervisor = broker.consumer_supervisor();

    let err = supervisor
        .register::<Orders, _>(
            Recorder::default(),
            ConsumerOptions::new().with_max_reconnect_attempts(3),
        )
        .expect_err("an explicit reconnect limit is refused");
    assert!(
        matches!(&err, ShoveError::Topology(msg) if msg.contains("with_max_reconnect_attempts")),
        "{err:?}"
    );
    // The refusal left the topic unregistered, so the default is accepted.
    supervisor
        .register::<Orders, _>(Recorder::default(), ConsumerOptions::new())
        .expect("the default reconnect budget is accepted");

    let token = supervisor.cancellation_token();
    token.cancel();
    let outcome = supervisor
        .run_until_timeout(std::future::pending(), TIMEOUT)
        .await;
    assert_eq!((outcome.errors, outcome.panics), (0, 0));
}

#[tokio::test]
async fn register_fifo_is_refused() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let mut supervisor = broker.consumer_supervisor();

    let err = supervisor
        .register_fifo::<Sequenced, _>(Recorder::default(), ConsumerOptions::new())
        .await
        .expect_err("FIFO consumption is refused");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(msg.contains("NatsCore"), "{msg}");

    let outcome = supervisor
        .run_until_timeout(std::future::ready(()), TIMEOUT)
        .await;
    assert_eq!(
        (outcome.errors, outcome.panics),
        (0, 0),
        "nothing was spawned"
    );
}

#[tokio::test]
async fn consumption_resumes_after_a_server_restart() {
    let (server, url) = start_pinned_server().await;
    let broker = broker(&url).await;
    let publisher = broker.publisher().await.expect("publisher");
    let handler = Recorder::default();
    let mut supervisor = broker.consumer_supervisor();
    supervisor
        .register::<Restarted, _>(handler.clone(), ConsumerOptions::new())
        .expect("register");
    let token = supervisor.cancellation_token();
    let run = tokio::spawn(supervisor.run_until_timeout(std::future::pending(), TIMEOUT));
    wait_subscribed::<Restarted>(&publisher, &handler).await;

    let mut status = broker.connection_status();
    server.stop().await.expect("stop the server");
    tokio::time::timeout(TIMEOUT, status.wait_for(|s| !s.connected))
        .await
        .expect("the disconnect is observed")
        .expect("the status sender is alive");
    server.start().await.expect("start the server again");
    tokio::time::timeout(
        TIMEOUT,
        status.wait_for(|s| s.connected && s.reconnects >= 1),
    )
    .await
    .expect("the reconnect is observed")
    .expect("the status sender is alive");

    publisher
        .publish::<Restarted>(&b"after-restart".to_vec())
        .await
        .expect("publish after the restart");
    wait_until("the message published after the restart is handled", || {
        !handler.payloads().is_empty()
    })
    .await;
    assert_eq!(handler.payloads(), vec![b"after-restart".to_vec()]);
    assert!(broker.connection_status().borrow().reconnects >= 1);

    token.cancel();
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("the supervisor stops in time")
        .expect("the supervisor task does not panic");
    assert_eq!((outcome.errors, outcome.panics), (0, 0));
}

/// Publishes probes on `subject` from a raw client until every handler has
/// seen one.
async fn wait_raw_subscribed(raw: &async_nats::Client, subject: &str, handlers: &[&Recorder]) {
    let deadline = Instant::now() + TIMEOUT;
    while handlers
        .iter()
        .any(|h| h.probes.load(Ordering::SeqCst) == 0)
    {
        assert!(Instant::now() < deadline, "a subscription never went live");
        raw.publish(subject.to_string(), PROBE.to_vec().into())
            .await
            .expect("publish a probe");
        raw.flush().await.expect("flush");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn stop_supervisor(token: CancellationToken, run: JoinHandle<SupervisorOutcome>) {
    token.cancel();
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("the supervisor stops in time")
        .expect("the supervisor task does not panic");
    assert_eq!((outcome.errors, outcome.panics), (0, 0));
}

fn sorted(mut payloads: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    payloads.sort();
    payloads
}

#[tokio::test]
async fn wildcard_subject_topic_receives_every_matching_subject() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;
    let handler = Recorder::default();
    let mut supervisor = broker.consumer_supervisor();
    supervisor
        .register::<BboBridge, _>(handler.clone(), ConsumerOptions::new())
        .expect("a single-subject topic is accepted");
    let token = supervisor.cancellation_token();
    let run = tokio::spawn(supervisor.run_until_timeout(std::future::pending(), TIMEOUT));

    wait_raw_subscribed(&raw, "markets-feed.market.BBO.probe", &[&handler]).await;
    for (subject, payload) in [
        ("markets-feed.market.BBO.m1", "m1"),
        ("markets-feed.market.BBO.m2", "m2"),
        ("bbo-bridge", "queue-name"),
    ] {
        raw.publish(subject, payload.into()).await.expect("publish");
    }
    raw.flush().await.expect("flush");
    wait_until("both market messages are handled", || {
        handler.payloads().len() >= 2
    })
    .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        sorted(handler.payloads()),
        vec![b"m1".to_vec(), b"m2".to_vec()],
        "every matching subject is handled, and the queue name is not subscribed"
    );

    stop_supervisor(token, run).await;
}

#[tokio::test]
async fn wildcard_subject_queue_group_splits_and_a_second_queue_gets_a_full_copy() {
    let (_server, url) = start_server().await;
    let raw = raw_connect(&url).await;
    let (a1, a2, b) = (
        Recorder::default(),
        Recorder::default(),
        Recorder::default(),
    );
    let mut runs = Vec::new();
    // One broker per consumer, as separate replicas would have.
    let mut brokers = Vec::new();
    for (handler, full_copy) in [(&a1, false), (&a2, false), (&b, true)] {
        let broker = broker(&url).await;
        let mut supervisor = broker.consumer_supervisor();
        if full_copy {
            supervisor
                .register::<SplitB, _>(handler.clone(), ConsumerOptions::new())
                .expect("register");
        } else {
            supervisor
                .register::<SplitA, _>(handler.clone(), ConsumerOptions::new())
                .expect("register");
        }
        let token = supervisor.cancellation_token();
        runs.push((
            token,
            tokio::spawn(supervisor.run_until_timeout(std::future::pending(), TIMEOUT)),
        ));
        brokers.push(broker);
    }

    wait_raw_subscribed(&raw, "split-feed.market.probe", &[&a1, &a2, &b]).await;
    let sent: Vec<Vec<u8>> = (0..50).map(|i| format!("m{i:02}").into_bytes()).collect();
    for (i, payload) in sent.iter().enumerate() {
        raw.publish(format!("split-feed.market.{i}"), payload.clone().into())
            .await
            .expect("publish");
    }
    raw.flush().await.expect("flush");
    wait_until("queue A and queue B each handle every message", || {
        a1.payloads().len() + a2.payloads().len() >= sent.len() && b.payloads().len() >= sent.len()
    })
    .await;
    tokio::time::sleep(QUIET).await;

    let mut union = a1.payloads();
    union.extend(a2.payloads());
    assert_eq!(
        sorted(union),
        sent,
        "queue A's two members split the messages with no duplicates"
    );
    assert_eq!(sorted(b.payloads()), sent, "queue B gets a full copy");

    for (token, run) in runs {
        stop_supervisor(token, run).await;
    }
}

#[tokio::test]
async fn wildcard_subject_dead_letters_go_to_the_queue_dlq() {
    assert_eq!(
        <WildDead as shove::Topic>::topology().dlq(),
        Some("core-sup-wild-dead-dlq")
    );
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;
    let mut dlq = raw
        .subscribe("core-sup-wild-dead-dlq")
        .await
        .expect("subscribe to the DLQ");
    raw.flush().await.expect("flush");
    let handler = Recorder::rejecting();
    let mut supervisor = broker.consumer_supervisor();
    supervisor
        .register::<WildDead, _>(handler.clone(), ConsumerOptions::new())
        .expect("register");
    let token = supervisor.cancellation_token();
    let run = tokio::spawn(supervisor.run_until_timeout(std::future::pending(), TIMEOUT));

    wait_raw_subscribed(&raw, "wild-dead-feed.probe", &[&handler]).await;
    raw.publish("wild-dead-feed.m1", "doomed".into())
        .await
        .expect("publish");
    raw.flush().await.expect("flush");

    let dead = tokio::time::timeout(TIMEOUT, dlq.next())
        .await
        .expect("a dead letter arrives in time")
        .expect("the DLQ subscription is open");
    assert_eq!(dead.payload.as_ref(), b"doomed");
    let original_queue = dead
        .headers
        .as_ref()
        .and_then(|h| h.get("Shove-Original-Queue"))
        .map(|v| v.as_str().to_string());
    assert_eq!(original_queue.as_deref(), Some("core-sup-wild-dead"));

    stop_supervisor(token, run).await;
}

#[cfg(feature = "metrics")]
mod metrics {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use metrics_util::CompositeKey;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    use super::*;

    const PREFILL: usize = 300;

    /// Counter totals across reads: the debugging recorder resets a counter
    /// each time a snapshot reads it.
    struct Totals {
        snapshotter: Snapshotter,
        seen: Mutex<HashMap<CompositeKey, u64>>,
    }

    fn install() -> Totals {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder.install().expect("install debugging recorder");
        Totals {
            snapshotter,
            seen: Mutex::default(),
        }
    }

    /// The sum of every `name` counter series whose labels include `labels`.
    fn counter(totals: &Totals, name: &str, labels: &[(&str, &str)]) -> u64 {
        let mut seen = totals.seen.lock().unwrap();
        for (key, .., value) in totals.snapshotter.snapshot().into_vec() {
            if let DebugValue::Counter(n) = value {
                *seen.entry(key).or_default() += n;
            }
        }
        seen.iter()
            .filter(|(key, _)| {
                let key = key.key();
                key.name() == name
                    && labels
                        .iter()
                        .all(|(k, v)| key.labels().any(|l| l.key() == *k && l.value() == *v))
            })
            .map(|(_, n)| n)
            .sum()
    }

    /// Blocks every call on `gate`; counts calls started and completed.
    #[derive(Clone)]
    struct Blocked {
        gate: Arc<Semaphore>,
        started: Arc<AtomicUsize>,
        completed: Arc<AtomicUsize>,
    }

    impl MessageHandler<Drained> for Blocked {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            self.started.fetch_add(1, Ordering::SeqCst);
            let _permit = self.gate.acquire().await;
            self.completed.fetch_add(1, Ordering::SeqCst);
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn supervisor_drain_timeout_abort_counts_buffered_messages() {
        let totals = install();
        let (_server, url) = start_server().await;
        let broker = broker(&url).await;
        let publisher = broker.publisher().await.expect("publisher");
        let handler = Blocked {
            gate: Arc::new(Semaphore::new(0)),
            started: Arc::default(),
            completed: Arc::default(),
        };
        let prefetch = 10;
        let mut supervisor = broker.consumer_supervisor();
        supervisor
            .register::<Drained, _>(
                handler.clone(),
                ConsumerOptions::new().with_prefetch_count(prefetch),
            )
            .expect("register");
        let token = supervisor.cancellation_token();

        // The first message proves the subscription is live; it then holds a slot.
        let ready = Instant::now() + TIMEOUT;
        while handler.started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < ready, "the subscription never went live");
            publisher
                .publish::<Drained>(&b"first".to_vec())
                .await
                .expect("publish");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(QUIET).await;
        let live = handler.started.load(Ordering::SeqCst);
        let batch: Vec<Vec<u8>> = (0..PREFILL - live).map(|i| i.to_string().into()).collect();
        publisher
            .publish_batch::<Drained>(&batch)
            .await
            .expect("prefill");
        wait_until("every slot holds a message", || {
            handler.started.load(Ordering::SeqCst) >= usize::from(prefetch)
        })
        .await;
        tokio::time::sleep(QUIET).await;

        let drain_timeout = Duration::from_millis(100);
        let started = Instant::now();
        token.cancel();
        let outcome = supervisor
            .run_until_timeout(std::future::pending(), drain_timeout)
            .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed <= drain_timeout + Duration::from_secs(2),
            "returned after {elapsed:?}"
        );
        assert!(outcome.timed_out);

        let expected = (PREFILL - handler.completed.load(Ordering::SeqCst)) as u64;
        let discarded = || counter(&totals, "shove_messages_discarded_total", &[]);
        wait_until("every held and buffered message is counted", || {
            discarded() >= expected
        })
        .await;
        tokio::time::sleep(QUIET).await;
        assert_eq!(discarded(), expected);
    }

    #[tokio::test]
    async fn publish_metrics_count_once_per_record_through_the_broker() {
        let totals = install();
        let (_server, url) = start_server().await;
        let broker = broker(&url).await;
        let publisher = broker.publisher().await.expect("publisher");

        publisher
            .publish::<Published>(&b"one".to_vec())
            .await
            .expect("publish");
        publisher
            .publish_batch::<Published>(&[b"a".to_vec(), b"b".to_vec(), b"c".to_vec()])
            .await
            .expect("publish a batch");

        assert_eq!(
            counter(
                &totals,
                "shove_messages_published_total",
                &[("topic", "core-sup-published")]
            ),
            4
        );
    }
}
