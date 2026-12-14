#![cfg(feature = "nats-core")]

//! `BatchConsumer<NatsCore>` through the generic `Broker<NatsCore>` against a
//! server without JetStream.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use shove::nats_core::{NatsCoreClient, NatsCoreConfig};
use shove::{
    BatchConsumerOptions, BatchMessageHandler, Broker, MessageMetadata, NatsCore, Outcome,
    RawBytesCodec, ShoveError, Topic, TopologyBuilder, define_topic,
};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const TIMEOUT: Duration = Duration::from_secs(30);
const QUIET: Duration = Duration::from_millis(300);
const PROBE: &[u8] = b"probe";

define_topic!(
    Full,
    Vec<u8>,
    TopologyBuilder::new("core-batch-full").build(),
    codec = RawBytesCodec
);

define_topic!(
    Aged,
    Vec<u8>,
    TopologyBuilder::new("core-batch-aged").build(),
    codec = RawBytesCodec
);

define_topic!(
    Redelivered,
    Vec<u8>,
    TopologyBuilder::new("core-batch-redeliver").build(),
    codec = RawBytesCodec
);

define_topic!(
    Rejected,
    Vec<u8>,
    TopologyBuilder::new("core-batch-reject").dlq().build(),
    codec = RawBytesCodec
);

define_topic!(
    Limited,
    Vec<u8>,
    TopologyBuilder::new("core-batch-limited").build(),
    codec = RawBytesCodec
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

type Batch<M> = Vec<(M, MessageMetadata, Instant)>;

/// Records every batch with real payloads; acks probe-only batches. Answers
/// real batches with `outcomes` in order, then `Ack`.
struct Recorder<M> {
    ready: Arc<std::sync::atomic::AtomicBool>,
    batches: Arc<Mutex<Vec<Batch<M>>>>,
    outcomes: Arc<Mutex<Vec<Outcome>>>,
}

impl<M> Clone for Recorder<M> {
    fn clone(&self) -> Self {
        Self {
            ready: Arc::clone(&self.ready),
            batches: Arc::clone(&self.batches),
            outcomes: Arc::clone(&self.outcomes),
        }
    }
}

impl<M: Clone> Recorder<M> {
    fn answering(mut outcomes: Vec<Outcome>) -> Self {
        outcomes.reverse();
        Self {
            ready: Arc::default(),
            batches: Arc::default(),
            outcomes: Arc::new(Mutex::new(outcomes)),
        }
    }

    fn acking() -> Self {
        Self::answering(Vec::new())
    }

    fn batches(&self) -> Vec<Batch<M>> {
        self.batches.lock().unwrap().clone()
    }

    fn is_ready(&self) -> bool {
        self.ready.load(std::sync::atomic::Ordering::Acquire)
    }

    fn record(
        &self,
        messages: Vec<(M, MessageMetadata)>,
        is_probe: impl Fn(&M) -> bool,
    ) -> Outcome {
        if messages.iter().all(|(m, _)| is_probe(m)) {
            self.ready.store(true, std::sync::atomic::Ordering::Release);
            return Outcome::Ack;
        }
        let now = Instant::now();
        self.batches
            .lock()
            .unwrap()
            .push(messages.into_iter().map(|(m, md)| (m, md, now)).collect());
        self.outcomes.lock().unwrap().pop().unwrap_or(Outcome::Ack)
    }
}

impl<T: Topic<Message = Vec<u8>>> BatchMessageHandler<T> for Recorder<Vec<u8>> {
    type Context = ();

    async fn handle_batch(&self, messages: Vec<(Vec<u8>, MessageMetadata)>, _: &()) -> Outcome {
        self.record(messages, |m| m == PROBE)
    }
}

/// Spawns `BatchConsumer::run` with a fresh shutdown token.
fn spawn_batch<T, H>(
    broker: &Broker<NatsCore>,
    handler: H,
    options: BatchConsumerOptions<NatsCore>,
) -> (CancellationToken, JoinHandle<Result<(), ShoveError>>)
where
    T: shove::NotSequenced,
    H: BatchMessageHandler<T, Context = ()>,
{
    let token = CancellationToken::new();
    let consumer = broker.batch_consumer();
    let options = options.with_shutdown(token.clone());
    let run = tokio::spawn(async move { consumer.run::<T, H>(handler, (), options).await });
    (token, run)
}

async fn stop(token: CancellationToken, run: JoinHandle<Result<(), ShoveError>>) {
    token.cancel();
    tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("the consumer stops in time")
        .expect("the consumer task does not panic")
        .expect("the consumer stops cleanly");
}

/// Publishes `probe` until `ready`, then waits out `age` so no probe is
/// left in a partial batch.
async fn wait_subscribed(
    raw: &async_nats::Client,
    subject: &str,
    probe: &[u8],
    age: Duration,
    ready: impl Fn() -> bool,
) {
    let deadline = Instant::now() + TIMEOUT;
    while !ready() {
        assert!(Instant::now() < deadline, "{subject} never subscribed");
        raw.publish(subject.to_string(), probe.to_vec().into())
            .await
            .expect("publish a probe");
        raw.flush().await.expect("flush");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(age + QUIET).await;
}

async fn publish_all(raw: &async_nats::Client, subject: &str, payloads: &[Vec<u8>]) {
    for payload in payloads {
        raw.publish(subject.to_string(), payload.clone().into())
            .await
            .expect("publish");
    }
    raw.flush().await.expect("flush");
}

fn numbered(count: usize) -> Vec<Vec<u8>> {
    (0..count).map(|i| format!("m{i}").into_bytes()).collect()
}

fn payloads<M: Clone>(batch: &Batch<M>) -> Vec<M> {
    batch.iter().map(|(m, ..)| m.clone()).collect()
}

#[tokio::test]
async fn batch_is_delivered_when_full() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;
    let handler = Recorder::acking();
    let age = Duration::from_secs(2);
    let (token, run) = spawn_batch::<Full, _>(
        &broker,
        handler.clone(),
        BatchConsumerOptions::new()
            .with_max_batch_size(5)
            .with_max_batch_age(age),
    );
    wait_subscribed(&raw, "core-batch-full", PROBE, age, || handler.is_ready()).await;

    let sent = numbered(5);
    let published = Instant::now();
    publish_all(&raw, "core-batch-full", &sent).await;
    wait_until("one batch", || !handler.batches().is_empty()).await;
    tokio::time::sleep(QUIET).await;
    stop(token, run).await;

    let batches = handler.batches();
    assert_eq!(batches.len(), 1, "one call");
    assert_eq!(payloads(&batches[0]), sent);
    let delivered = batches[0][0].2;
    assert!(
        delivered.duration_since(published) < age / 2,
        "a full batch is delivered without waiting for its age"
    );
}

#[tokio::test]
async fn partial_batch_is_delivered_after_max_age() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;
    let handler = Recorder::acking();
    let age = Duration::from_millis(500);
    let (token, run) = spawn_batch::<Aged, _>(
        &broker,
        handler.clone(),
        BatchConsumerOptions::new()
            .with_max_batch_size(100)
            .with_max_batch_age(age),
    );
    wait_subscribed(&raw, "core-batch-aged", PROBE, age, || handler.is_ready()).await;

    let sent = numbered(3);
    let published = Instant::now();
    publish_all(&raw, "core-batch-aged", &sent).await;
    wait_until("one batch", || !handler.batches().is_empty()).await;
    stop(token, run).await;

    let batches = handler.batches();
    assert_eq!(batches.len(), 1, "one call");
    assert_eq!(payloads(&batches[0]), sent);
    let delivered = batches[0][0].2;
    assert!(
        delivered.duration_since(published) >= age - Duration::from_millis(50),
        "a partial batch waits for its age"
    );
}

#[tokio::test]
async fn redeliver_keeps_metadata_stable_across_retry_and_defer() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;
    let handler = Recorder::answering(vec![Outcome::Retry, Outcome::Defer, Outcome::Ack]);
    let age = Duration::from_millis(200);
    let (token, run) = spawn_batch::<Redelivered, _>(
        &broker,
        handler.clone(),
        BatchConsumerOptions::new()
            .with_max_batch_size(3)
            .with_max_batch_age(age),
    );
    wait_subscribed(&raw, "core-batch-redeliver", PROBE, age, || {
        handler.is_ready()
    })
    .await;

    let sent = numbered(3);
    publish_all(&raw, "core-batch-redeliver", &sent).await;
    wait_until("three calls", || handler.batches().len() >= 3).await;
    tokio::time::sleep(QUIET).await;
    stop(token, run).await;

    let batches = handler.batches();
    assert_eq!(batches.len(), 3, "Retry, Defer, then Ack");
    for batch in &batches {
        assert_eq!(payloads(batch), sent, "the same batch each time");
    }
    for i in 0..sent.len() {
        let first = &batches[0][i].1;
        for batch in &batches {
            let metadata = &batch[i].1;
            assert_eq!(metadata.retry_count, 0);
            assert_eq!(metadata.retry_count, first.retry_count);
            assert_eq!(metadata.delivery_id, first.delivery_id);
            assert_eq!(metadata.redelivered, first.redelivered);
            assert_eq!(metadata.delivery_count, first.delivery_count);
        }
    }
}

#[tokio::test]
async fn reject_dead_letters_every_message_in_the_batch() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let raw = raw_connect(&url).await;
    let mut dlq = raw
        .subscribe("core-batch-reject-dlq")
        .await
        .expect("subscribe");
    raw.flush().await.expect("flush");
    let handler = Recorder::answering(vec![Outcome::Reject]);
    let age = Duration::from_millis(200);
    let (token, run) = spawn_batch::<Rejected, _>(
        &broker,
        handler.clone(),
        BatchConsumerOptions::new()
            .with_max_batch_size(4)
            .with_max_batch_age(age),
    );
    wait_subscribed(&raw, "core-batch-reject", PROBE, age, || handler.is_ready()).await;

    let sent = numbered(4);
    publish_all(&raw, "core-batch-reject", &sent).await;
    let mut dead = Vec::new();
    for _ in 0..sent.len() {
        let msg = tokio::time::timeout(TIMEOUT, dlq.next())
            .await
            .expect("a dead letter arrives in time")
            .expect("the DLQ subscription is open");
        let reason = msg
            .headers
            .as_ref()
            .and_then(|h| h.get("Shove-Death-Reason"))
            .map(|v| v.as_str().to_string());
        assert_eq!(reason.as_deref(), Some("rejected"));
        dead.push(msg.payload.to_vec());
    }
    assert!(
        tokio::time::timeout(QUIET, dlq.next()).await.is_err(),
        "no extra dead letter"
    );
    stop(token, run).await;

    dead.sort();
    assert_eq!(dead, sent);
    assert_eq!(
        handler.batches().len(),
        1,
        "a rejected batch is not redelivered"
    );
}

#[tokio::test]
async fn explicit_batch_reconnect_limit_is_refused() {
    let (_server, url) = start_server().await;
    let broker = broker(&url).await;
    let err = broker
        .batch_consumer()
        .run::<Limited, _>(
            Recorder::<Vec<u8>>::acking(),
            (),
            BatchConsumerOptions::new().with_max_reconnect_attempts(3),
        )
        .await
        .expect_err("an explicit reconnect limit is refused");
    assert!(matches!(err, ShoveError::Topology(_)), "{err:?}");
}

#[cfg(feature = "metrics")]
mod metrics {
    use std::collections::HashMap;

    use metrics_util::CompositeKey;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Item {
        key: u64,
    }

    const PROBE_KEY: u64 = u64::MAX;

    define_topic!(
        Partial,
        Vec<u8>,
        TopologyBuilder::new("core-batch-partial").build(),
        codec = RawBytesCodec
    );

    define_topic!(
        MixedDlq,
        Item,
        TopologyBuilder::new("core-batch-mixed-dlq").dlq().build()
    );

    define_topic!(
        MixedBare,
        Item,
        TopologyBuilder::new("core-batch-mixed-bare").build()
    );

    impl<T: Topic<Message = Item>> BatchMessageHandler<T> for Recorder<Item> {
        type Context = ();

        async fn handle_batch(&self, messages: Vec<(Item, MessageMetadata)>, _: &()) -> Outcome {
            self.record(messages, |m| m.key == PROBE_KEY)
        }
    }

    /// Counter and histogram totals across reads: the debugging recorder
    /// resets a series each time a snapshot reads it.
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

    /// The sum of every `name` series whose labels include `labels`: counter
    /// increments, or histogram observations.
    fn total(totals: &Totals, name: &str, labels: &[(&str, &str)]) -> u64 {
        let mut seen = totals.seen.lock().unwrap();
        for (key, .., value) in totals.snapshotter.snapshot().into_vec() {
            let n = match value {
                DebugValue::Counter(n) => n,
                DebugValue::Histogram(values) => values.len() as u64,
                DebugValue::Gauge(_) => continue,
            };
            *seen.entry(key).or_default() += n;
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

    fn discarded(totals: &Totals, topic: &str, reason: Option<&str>) -> u64 {
        let mut labels = vec![("topic", topic)];
        labels.extend(reason.map(|r| ("reason", r)));
        total(totals, "shove_messages_discarded_total", &labels)
    }

    #[tokio::test]
    async fn abort_counts_a_partially_accumulated_batch() {
        let totals = install();
        let (_server, url) = start_server().await;
        let broker = broker(&url).await;
        let raw = raw_connect(&url).await;
        let handler = Recorder::acking();
        let age = Duration::from_secs(2);
        let topic = "core-batch-partial";
        let (_token, run) = spawn_batch::<Partial, _>(
            &broker,
            handler.clone(),
            BatchConsumerOptions::new()
                .with_max_batch_size(100)
                .with_max_batch_age(age),
        );
        wait_subscribed(&raw, topic, PROBE, age, || handler.is_ready()).await;
        let sizes = |t: &Totals| total(t, "shove_message_size_bytes", &[("topic", topic)]);
        let before = sizes(&totals);

        publish_all(&raw, topic, &numbered(3)).await;
        wait_until("three messages accumulate", || sizes(&totals) >= before + 3).await;
        run.abort();
        let ended = tokio::time::timeout(TIMEOUT, run)
            .await
            .expect("the abort completes in time");
        assert!(ended.expect_err("the task was aborted").is_cancelled());
        tokio::time::sleep(QUIET).await;

        assert!(
            handler.batches().is_empty(),
            "the batch never reached the handler"
        );
        assert_eq!(discarded(&totals, topic, Some("timeout")), 3);
        assert_eq!(discarded(&totals, topic, None), 3);
    }

    /// Valid, oversized, malformed, valid: the handler sees the two valid
    /// records, and each reject settles once.
    async fn mixed_records<T>(totals: &Totals, url: &str, topic: &str, dlq: bool)
    where
        T: shove::NotSequenced<Message = Item>,
    {
        let broker = broker(url).await;
        let raw = raw_connect(url).await;
        let dlq_subject = format!("{topic}-dlq");
        let mut dead = raw.subscribe(dlq_subject).await.expect("subscribe");
        raw.flush().await.expect("flush");
        let handler = Recorder::<Item>::acking();
        let age = Duration::from_millis(500);
        let (token, run) = spawn_batch::<T, _>(
            &broker,
            handler.clone(),
            BatchConsumerOptions::new()
                .with_max_batch_size(2)
                .with_max_batch_age(age)
                .with_max_message_size(1024),
        );
        let probe = serde_json::to_vec(&Item { key: PROBE_KEY }).unwrap();
        wait_subscribed(&raw, topic, &probe, age, || handler.is_ready()).await;

        let mut oversize = br#"{"key":1}"#.to_vec();
        oversize.resize(2048, b' ');
        let records = vec![
            serde_json::to_vec(&Item { key: 0 }).unwrap(),
            oversize,
            b"not json".to_vec(),
            serde_json::to_vec(&Item { key: 2 }).unwrap(),
        ];
        publish_all(&raw, topic, &records).await;
        wait_until("the valid records are handled", || {
            !handler.batches().is_empty()
        })
        .await;

        if dlq {
            let mut reasons = Vec::new();
            for _ in 0..2 {
                let msg = tokio::time::timeout(TIMEOUT, dead.next())
                    .await
                    .expect("a dead letter arrives in time")
                    .expect("the DLQ subscription is open");
                reasons.push(
                    msg.headers
                        .as_ref()
                        .and_then(|h| h.get("Shove-Death-Reason"))
                        .map(|v| v.as_str().to_string())
                        .expect("a death reason"),
                );
            }
            reasons.sort();
            assert_eq!(reasons[0], "deserialization_error");
            assert!(reasons[1].contains("max_message_size"), "{reasons:?}");
            assert_eq!(
                discarded(totals, topic, None),
                0,
                "both rejects are in the DLQ"
            );
        } else {
            wait_until("both rejects are counted", || {
                discarded(totals, topic, Some("oversize")) >= 1
                    && discarded(totals, topic, Some("deserialize")) >= 1
            })
            .await;
        }
        tokio::time::sleep(QUIET).await;
        stop(token, run).await;
        tokio::time::sleep(QUIET).await;

        let batches = handler.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            payloads(&batches[0]),
            vec![Item { key: 0 }, Item { key: 2 }]
        );
        assert!(
            tokio::time::timeout(QUIET, dead.next()).await.is_err(),
            "no extra dead letter"
        );
        let (oversize, deserialize) = if dlq { (0, 0) } else { (1, 1) };
        assert_eq!(discarded(totals, topic, Some("oversize")), oversize);
        assert_eq!(discarded(totals, topic, Some("deserialize")), deserialize);
        assert_eq!(
            discarded(totals, topic, Some("timeout")),
            0,
            "a settled record is not counted again by its guard"
        );
        assert_eq!(discarded(totals, topic, None), oversize + deserialize);
    }

    #[tokio::test]
    async fn mixed_valid_oversized_and_malformed_records() {
        let totals = install();
        let (_server, url) = start_server().await;
        mixed_records::<MixedDlq>(&totals, &url, "core-batch-mixed-dlq", true).await;
        mixed_records::<MixedBare>(&totals, &url, "core-batch-mixed-bare", false).await;
    }
}
