#![cfg(feature = "nats-core")]

//! `BroadcastSubscriber<NatsCore>` through the generic `Broker<NatsCore>`
//! against a server without JetStream.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use shove::nats_core::{NatsCoreClient, NatsCoreConfig};
use shove::{
    BatchConsumerOptions, BatchMessageHandler, BroadcastStart, Broker, ConsumerOptions,
    MessageHandler, MessageMetadata, NatsCore, Outcome, RawBytesCodec, ShoveError, TopologyBuilder,
    define_topic,
};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};
use tokio_util::sync::CancellationToken;

const TIMEOUT: Duration = Duration::from_secs(30);
const QUIET: Duration = Duration::from_millis(300);
const PROBE: &[u8] = b"probe";

define_topic!(
    FanOut,
    Vec<u8>,
    TopologyBuilder::new("core-bcast-fanout")
        .broadcast()
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    Retried,
    Vec<u8>,
    TopologyBuilder::new("core-bcast-retry").broadcast().build(),
    codec = RawBytesCodec
);

define_topic!(
    Deferred,
    Vec<u8>,
    TopologyBuilder::new("core-bcast-defer").broadcast().build(),
    codec = RawBytesCodec
);

define_topic!(
    TailOnly,
    Vec<u8>,
    TopologyBuilder::new("core-bcast-tail").broadcast().build(),
    codec = RawBytesCodec
);

define_topic!(
    BroadcastSubject,
    Vec<u8>,
    TopologyBuilder::new("core-bcast-subject")
        .nats_subjects(["core-bcast-subject-feed.>"])
        .broadcast()
        .build(),
    codec = RawBytesCodec
);

define_topic!(
    BatchSubject,
    Vec<u8>,
    TopologyBuilder::new("core-batch-subject")
        .nats_subjects(["core-batch-subject-feed.*"])
        .build(),
    codec = RawBytesCodec
);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(not(feature = "metrics"), allow(dead_code))]
struct Invalidate {
    key: u64,
}

define_topic!(
    Invalidations,
    Invalidate,
    TopologyBuilder::new("core-bcast-pre-handler")
        .broadcast()
        .build()
);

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

async fn start_server() -> (testcontainers::ContainerAsync<NatsContainer>, String) {
    let container = NatsContainer::default()
        .with_cmd(&NatsServerCmd::default())
        .start()
        .await
        .expect("start NATS container");
    let host = container.get_host().await.expect("get host");
    let port = container
        .get_host_port_ipv4(4222)
        .await
        .expect("get NATS port");
    (container, format!("nats://{host}:{port}"))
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

/// Counts probes and real payloads separately; answers with `outcomes` in
/// order, then `Ack`.
#[derive(Clone, Default)]
struct Counting {
    probes: Arc<AtomicUsize>,
    payloads: Arc<AtomicUsize>,
    outcomes: Arc<std::sync::Mutex<Vec<Outcome>>>,
}

impl Counting {
    fn answering(outcomes: Vec<Outcome>) -> Self {
        let mut outcomes = outcomes;
        outcomes.reverse();
        Self {
            outcomes: Arc::new(std::sync::Mutex::new(outcomes)),
            ..Self::default()
        }
    }

    fn handle(&self, msg: &[u8]) -> Outcome {
        if msg == PROBE {
            self.probes.fetch_add(1, Ordering::SeqCst);
            return Outcome::Ack;
        }
        self.payloads.fetch_add(1, Ordering::SeqCst);
        self.outcomes.lock().unwrap().pop().unwrap_or(Outcome::Ack)
    }

    fn payloads(&self) -> usize {
        self.payloads.load(Ordering::SeqCst)
    }
}

macro_rules! counting_handler {
    ($($topic:ty),*) => {$(
        impl MessageHandler<$topic> for Counting {
            type Context = ();
            async fn handle(&self, msg: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
                Counting::handle(self, &msg)
            }
        }
    )*};
}
counting_handler!(FanOut, Retried, Deferred, TailOnly, BroadcastSubject);

impl BatchMessageHandler<BatchSubject> for Counting {
    type Context = ();
    async fn handle_batch(&self, messages: Vec<(Vec<u8>, MessageMetadata)>, _: &()) -> Outcome {
        for (msg, _) in messages {
            Counting::handle(self, &msg);
        }
        Outcome::Ack
    }
}

/// Publishes probes until every handler has seen one: core NATS drops a
/// message published before the subscription reaches the server.
async fn wait_subscribed<T>(broker: &Broker<NatsCore>, handlers: &[&Counting])
where
    T: shove::Topic<Message = Vec<u8>>,
{
    let publisher = broker.publisher().await.expect("publisher");
    let deadline = Instant::now() + TIMEOUT;
    while handlers
        .iter()
        .any(|h| h.probes.load(Ordering::SeqCst) == 0)
    {
        assert!(Instant::now() < deadline, "a subscription never went live");
        publisher
            .publish::<T>(&PROBE.to_vec())
            .await
            .expect("publish a probe");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn every_subscriber_receives_every_message() {
    let (_server, url) = start_server().await;
    let first = broker(&url).await;
    let second = broker(&url).await;
    let (h1, h2) = (Counting::default(), Counting::default());
    let mut s1 = first.broadcast_subscriber();
    s1.subscribe::<FanOut, _>(h1.clone(), ConsumerOptions::new())
        .expect("subscribe");
    let mut s2 = second.broadcast_subscriber();
    s2.subscribe::<FanOut, _>(h2.clone(), ConsumerOptions::new())
        .expect("subscribe");
    let (t1, t2) = (s1.cancellation_token(), s2.cancellation_token());
    let run1 = tokio::spawn(s1.run_until_timeout(std::future::pending(), TIMEOUT));
    let run2 = tokio::spawn(s2.run_until_timeout(std::future::pending(), TIMEOUT));

    wait_subscribed::<FanOut>(&first, &[&h1, &h2]).await;
    let publisher = first.publisher().await.expect("publisher");
    for i in 0..3 {
        publisher
            .publish::<FanOut>(&format!("m{i}").into_bytes())
            .await
            .expect("publish");
    }
    wait_until("both subscribers handle all three", || {
        h1.payloads() == 3 && h2.payloads() == 3
    })
    .await;

    t1.cancel();
    t2.cancel();
    for run in [run1, run2] {
        let outcome = tokio::time::timeout(TIMEOUT, run)
            .await
            .expect("the subscriber stops in time")
            .expect("the subscriber task does not panic");
        assert_eq!((outcome.errors, outcome.panics), (0, 0));
        assert!(!outcome.timed_out);
    }
}

#[tokio::test]
async fn defer_redelivers_once_within_the_subscription() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let handler = Counting::answering(vec![Outcome::Defer]);
    let mut subscriber = broker.broadcast_subscriber();
    subscriber
        .subscribe::<Deferred, _>(handler.clone(), ConsumerOptions::new())
        .expect("subscribe");
    let token = subscriber.cancellation_token();
    let run = tokio::spawn(subscriber.run_until_timeout(std::future::pending(), TIMEOUT));
    wait_subscribed::<Deferred>(&broker, &[&handler]).await;

    broker
        .publisher()
        .await
        .expect("publisher")
        .publish::<Deferred>(&b"once".to_vec())
        .await
        .expect("publish");
    wait_until("the deferred message is redelivered", || {
        handler.payloads() == 2
    })
    .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(handler.payloads(), 2, "redelivered once, then settled");

    token.cancel();
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("the subscriber stops in time")
        .expect("the subscriber task does not panic");
    assert_eq!((outcome.errors, outcome.panics), (0, 0));
}

#[tokio::test]
async fn start_other_than_tail_is_refused() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let mut subscriber = broker.broadcast_subscriber();

    for start in [
        BroadcastStart::Head,
        BroadcastStart::Timestamp(1_700_000_000_000),
    ] {
        let err = subscriber
            .subscribe::<TailOnly, _>(
                Counting::default(),
                ConsumerOptions::new().with_broadcast_start(start),
            )
            .expect_err("a start other than the tail is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("NatsCore")),
            "{err:?}"
        );
    }
    subscriber
        .subscribe::<TailOnly, _>(
            Counting::default(),
            ConsumerOptions::new().with_broadcast_start(BroadcastStart::Tail),
        )
        .expect("the tail is accepted");
}

#[cfg(feature = "audit")]
mod audit {
    use std::sync::atomic::AtomicUsize;

    use shove::audit::{AuditHandler, AuditRecord, Audited};

    use super::*;

    #[derive(Clone, Default)]
    struct Records(Arc<AtomicUsize>);

    impl AuditHandler<FanOut> for Records {
        async fn audit(&self, record: &AuditRecord<Vec<u8>>) -> Result<(), ShoveError> {
            if record.payload != PROBE {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn audited_handler_works_on_broadcast() {
        let (_server, url) = start_server().await;
        let broker = broker(&url).await;
        let inner = Counting::default();
        let records = Records::default();
        let mut subscriber = broker.broadcast_subscriber();
        subscriber
            .subscribe::<FanOut, _>(
                Audited::new(inner.clone(), records.clone()),
                ConsumerOptions::new(),
            )
            .expect("subscribe");
        let token = subscriber.cancellation_token();
        let run = tokio::spawn(subscriber.run_until_timeout(std::future::pending(), TIMEOUT));
        wait_subscribed::<FanOut>(&broker, &[&inner]).await;

        broker
            .publisher()
            .await
            .expect("publisher")
            .publish::<FanOut>(&b"audited".to_vec())
            .await
            .expect("publish");
        wait_until("the message is handled and audited", || {
            inner.payloads() == 1 && records.0.load(Ordering::SeqCst) == 1
        })
        .await;

        token.cancel();
        let outcome = tokio::time::timeout(TIMEOUT, run)
            .await
            .expect("the subscriber stops in time")
            .expect("the subscriber task does not panic");
        assert_eq!((outcome.errors, outcome.panics), (0, 0));
    }
}

#[cfg(feature = "metrics")]
mod metrics {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use metrics_util::CompositeKey;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    use super::*;

    /// Counter totals across reads: the debugging recorder resets a counter
    /// each time a snapshot reads it, so `discarded` returns the running total.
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

    fn discarded(totals: &Totals, topic: &str, reason: &str) -> u64 {
        let mut seen = totals.seen.lock().unwrap();
        for (key, .., value) in totals.snapshotter.snapshot().into_vec() {
            if let DebugValue::Counter(n) = value {
                *seen.entry(key).or_default() += n;
            }
        }
        seen.iter()
            .filter(|(key, _)| {
                let key = key.key();
                key.name() == "shove_messages_discarded_total"
                    && key
                        .labels()
                        .any(|l| l.key() == "topic" && l.value() == topic)
                    && key
                        .labels()
                        .any(|l| l.key() == "reason" && l.value() == reason)
            })
            .map(|(_, n)| n)
            .sum()
    }

    #[tokio::test]
    async fn retry_is_discarded_and_counted() {
        let totals = install();
        let (_server, url) = start_server().await;
        let broker = broker(&url).await;
        let handler = Counting::answering(vec![Outcome::Retry]);
        let mut subscriber = broker.broadcast_subscriber();
        subscriber
            .subscribe::<Retried, _>(handler.clone(), ConsumerOptions::new())
            .expect("subscribe");
        let token = subscriber.cancellation_token();
        let run = tokio::spawn(subscriber.run_until_timeout(std::future::pending(), TIMEOUT));
        wait_subscribed::<Retried>(&broker, &[&handler]).await;

        broker
            .publisher()
            .await
            .expect("publisher")
            .publish::<Retried>(&b"retry-me".to_vec())
            .await
            .expect("publish");
        wait_until("the retry is counted", || {
            discarded(&totals, "core-bcast-retry", "max_retries_exceeded") >= 1
        })
        .await;
        tokio::time::sleep(QUIET).await;
        assert_eq!(handler.payloads(), 1, "a Retry is not redelivered");
        assert_eq!(
            discarded(&totals, "core-bcast-retry", "max_retries_exceeded"),
            1,
            "counted exactly once"
        );

        token.cancel();
        let outcome = tokio::time::timeout(TIMEOUT, run)
            .await
            .expect("the subscriber stops in time")
            .expect("the subscriber task does not panic");
        assert_eq!((outcome.errors, outcome.panics), (0, 0));
        assert_eq!(
            discarded(&totals, "core-bcast-retry", "timeout"),
            0,
            "a settled message is not counted again by its guard"
        );
    }

    #[tokio::test]
    async fn oversized_and_malformed_broadcast_messages_skip_the_handler_and_count_once() {
        let totals = install();
        let (_server, url) = start_server().await;
        let broker = broker(&url).await;
        let seen = Arc::new(Mutex::new(Vec::<u64>::new()));

        #[derive(Clone)]
        struct Keys(Arc<Mutex<Vec<u64>>>);
        impl MessageHandler<Invalidations> for Keys {
            type Context = ();
            async fn handle(&self, msg: Invalidate, _: MessageMetadata, _: &()) -> Outcome {
                self.0.lock().unwrap().push(msg.key);
                Outcome::Ack
            }
        }

        let mut subscriber = broker.broadcast_subscriber();
        subscriber
            .subscribe::<Invalidations, _>(
                Keys(Arc::clone(&seen)),
                ConsumerOptions::new().with_max_message_size(1024),
            )
            .expect("subscribe");
        let token = subscriber.cancellation_token();
        let run = tokio::spawn(subscriber.run_until_timeout(std::future::pending(), TIMEOUT));

        let raw = raw_connect(&url).await;
        let topic = "core-bcast-pre-handler";
        let deadline = Instant::now() + TIMEOUT;
        while seen.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "the subscription never went live"
            );
            raw.publish(topic, br#"{"key":0}"#.to_vec().into())
                .await
                .expect("publish a probe");
            raw.flush().await.expect("flush");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(QUIET).await;
        let handled = seen.lock().unwrap().len();

        let mut oversize = br#"{"key":1}"#.to_vec();
        oversize.resize(2048, b' ');
        raw.publish(topic, oversize.into()).await.expect("publish");
        raw.publish(topic, b"not json".to_vec().into())
            .await
            .expect("publish");
        raw.flush().await.expect("flush");

        wait_until("both discards are counted", || {
            discarded(&totals, topic, "oversize") >= 1
                && discarded(&totals, topic, "deserialize") >= 1
        })
        .await;

        token.cancel();
        let outcome = tokio::time::timeout(TIMEOUT, run)
            .await
            .expect("the subscriber stops in time")
            .expect("the subscriber task does not panic");
        assert_eq!((outcome.errors, outcome.panics), (0, 0));
        tokio::time::sleep(QUIET).await;
        assert_eq!(
            discarded(&totals, topic, "oversize"),
            1,
            "oversize counted once"
        );
        assert_eq!(
            discarded(&totals, topic, "deserialize"),
            1,
            "deserialize counted once"
        );
        assert_eq!(
            discarded(&totals, topic, "timeout"),
            0,
            "a settled message is not counted again by its guard"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            handled,
            "the handler saw neither message"
        );
    }
}

/// Probes `probe_subject` from a raw client until `handler` sees a probe,
/// then publishes one message to `subject` and one to `queue`.
async fn probe_then_publish(
    raw: &async_nats::Client,
    handler: &Counting,
    probe_subject: &'static str,
    subject: &'static str,
    queue: &'static str,
) {
    let deadline = Instant::now() + TIMEOUT;
    while handler.probes.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "{probe_subject} never subscribed"
        );
        raw.publish(probe_subject, PROBE.to_vec().into())
            .await
            .expect("publish a probe");
        raw.flush().await.expect("flush");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    raw.publish(subject, "on-subject".into())
        .await
        .expect("publish");
    raw.publish(queue, "on-queue".into())
        .await
        .expect("publish");
    raw.flush().await.expect("flush");
}

#[tokio::test]
async fn broadcast_and_batch_honour_the_subject() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;

    let broadcast = Counting::default();
    let mut subscriber = broker.broadcast_subscriber();
    subscriber
        .subscribe::<BroadcastSubject, _>(broadcast.clone(), ConsumerOptions::new())
        .expect("subscribe");
    let broadcast_token = subscriber.cancellation_token();
    let broadcast_run = tokio::spawn(subscriber.run_until_timeout(std::future::pending(), TIMEOUT));

    let batch = Counting::default();
    let batch_token = CancellationToken::new();
    let batch_consumer = broker.batch_consumer();
    let options = BatchConsumerOptions::new()
        .with_max_batch_size(10)
        .with_max_batch_age(Duration::from_millis(50))
        .with_shutdown(batch_token.clone());
    let batch_handler = batch.clone();
    let batch_run = tokio::spawn(async move {
        batch_consumer
            .run::<BatchSubject, _>(batch_handler, (), options)
            .await
    });

    probe_then_publish(
        &raw,
        &broadcast,
        "core-bcast-subject-feed.probe",
        "core-bcast-subject-feed.a.b",
        "core-bcast-subject",
    )
    .await;
    probe_then_publish(
        &raw,
        &batch,
        "core-batch-subject-feed.probe",
        "core-batch-subject-feed.a",
        "core-batch-subject",
    )
    .await;
    wait_until("both paths handle the subject's message", || {
        broadcast.payloads() >= 1 && batch.payloads() >= 1
    })
    .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(broadcast.payloads(), 1, "broadcast reads the subject only");
    assert_eq!(batch.payloads(), 1, "batch reads the subject only");

    broadcast_token.cancel();
    let outcome = tokio::time::timeout(TIMEOUT, broadcast_run)
        .await
        .expect("the subscriber stops in time")
        .expect("the subscriber task does not panic");
    assert_eq!((outcome.errors, outcome.panics), (0, 0));
    batch_token.cancel();
    tokio::time::timeout(TIMEOUT, batch_run)
        .await
        .expect("the batch consumer stops in time")
        .expect("the batch task does not panic")
        .expect("the batch consumer stops cleanly");
}
