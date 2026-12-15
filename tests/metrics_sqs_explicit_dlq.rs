#![cfg(all(feature = "aws-sns-sqs", feature = "metrics"))]
#![allow(clippy::mutable_key_type)] // metrics-util's CompositeKey has interior mutability

//! Integration tests: on a standard SQS queue whose topology declares a DLQ,
//! every terminal reject dead-letters explicitly. The consumer sends the
//! message to the DLQ with its body and attributes, deletes the original, and
//! counts `messages_failed_total` once, instead of resetting its visibility
//! and waiting for the queue's redrive policy (`maxReceiveCount = 10`).
//!
//! Each test installs `metrics-util`'s global `DebuggingRecorder`, which
//! relies on `cargo-nextest` running every test in its own process.
//!
//! The LocalStack fixture reads `LOCALSTACK_AUTH_TOKEN` when set and runs the
//! Community image otherwise, as `tests/sns_sqs_batch.rs` explains.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_sqs::types::{Message, MessageAttributeValue, QueueAttributeName};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::Level;
use tracing::subscriber::set_global_default;

use shove::broker::Broker;
use shove::consumer::ConsumerOptions;
use shove::error::Result;
use shove::handler::{BatchMessageHandler, MessageHandler};
use shove::metadata::MessageMetadata;
use shove::outcome::Outcome;
use shove::publisher::Publisher;
use shove::sns::{SnsClient, SnsConfig, SqsConsumer};
use shove::topic::Topic;
use shove::topology::TopologyBuilder;
use shove::{BatchConsumerOptions, Sqs, define_topic};

use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::localstack::LocalStack;

const TIMEOUT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

async fn wait_for_localstack_ready(endpoint_url: &str) {
    let aws_config = aws_config::from_env()
        .region(aws_config::Region::new("us-east-1"))
        .endpoint_url(endpoint_url)
        .load()
        .await;
    let sns = aws_sdk_sns::Client::new(&aws_config);
    let sqs = aws_sdk_sqs::Client::new(&aws_config);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if sns.list_topics().send().await.is_ok() && sqs.list_queues().send().await.is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "LocalStack services not ready within 30s at {endpoint_url}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

struct Fixture {
    #[allow(dead_code)]
    container: testcontainers::ContainerAsync<LocalStack>,
    client: SnsClient,
    broker: Broker<Sqs>,
    publisher: Publisher<Sqs>,
    sqs: aws_sdk_sqs::Client,
    snapshotter: Snapshotter,
}

impl Fixture {
    async fn start() -> Self {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder.install().expect("install debugging recorder");

        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
            std::env::set_var("AWS_REGION", "us-east-1");
        }
        let container = match std::env::var("LOCALSTACK_AUTH_TOKEN") {
            Ok(token) => {
                LocalStack::default()
                    .with_env_var("LOCALSTACK_AUTH_TOKEN", token)
                    .start()
                    .await
            }
            Err(_) => LocalStack::default().start().await,
        }
        .expect("failed to start LocalStack container");
        let port = container
            .get_host_port_ipv4(4566)
            .await
            .expect("failed to get LocalStack port");
        let endpoint_url = format!("http://localhost:{port}");
        wait_for_localstack_ready(&endpoint_url).await;

        let client = SnsClient::new(&SnsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint_url.clone()),
        })
        .await
        .expect("failed to create SNS client");
        let broker = Broker::<Sqs>::from_client(client.clone());
        let publisher = broker.publisher().await.expect("publisher construction");
        let aws_config = aws_config::from_env()
            .region(aws_config::Region::new("us-east-1"))
            .endpoint_url(&endpoint_url)
            .load()
            .await;
        Self {
            container,
            client,
            broker,
            publisher,
            sqs: aws_sdk_sqs::Client::new(&aws_config),
            snapshotter,
        }
    }

    async fn declare<T: Topic>(&self) {
        self.broker
            .topology()
            .declare::<T>()
            .await
            .expect("topology declaration should succeed");
    }

    async fn url(&self, name: &str) -> String {
        self.client
            .queue_registry()
            .get(name)
            .await
            .unwrap_or_else(|| panic!("no URL registered for {name}"))
    }

    /// Visible plus in-flight messages on a queue.
    async fn depth(&self, url: &str) -> u64 {
        let out = self
            .sqs
            .get_queue_attributes()
            .queue_url(url)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
            .send()
            .await
            .expect("get_queue_attributes");
        let attrs = out.attributes().cloned().unwrap_or_default();
        [
            QueueAttributeName::ApproximateNumberOfMessages,
            QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
        ]
        .iter()
        .map(|k| {
            attrs
                .get(k)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
        })
        .sum()
    }

    /// Receives until `n` messages arrived or [`TIMEOUT`] passed.
    async fn drain(&self, url: &str, n: usize) -> Vec<Message> {
        let deadline = Instant::now() + TIMEOUT;
        let mut got = Vec::new();
        while got.len() < n && Instant::now() < deadline {
            let out = self
                .sqs
                .receive_message()
                .queue_url(url)
                .max_number_of_messages(10)
                .wait_time_seconds(1)
                .message_attribute_names("All")
                .send()
                .await
                .expect("receive_message");
            got.extend(out.messages().iter().cloned());
        }
        got
    }

    /// One snapshot: `DebuggingRecorder` drains what a snapshot reads.
    fn snapshot(&self) -> Snapshot {
        self.snapshotter.snapshot().into_hashmap()
    }
}

type Snapshot = HashMap<
    metrics_util::CompositeKey,
    (
        Option<metrics::Unit>,
        Option<metrics::SharedString>,
        DebugValue,
    ),
>;

fn counter(snapshot: &Snapshot, name: &str, labels: &[(&str, &str)]) -> u64 {
    snapshot
        .iter()
        .filter(|(k, _)| k.key().name() == name)
        .filter(|(k, _)| {
            labels.iter().all(|(key, value)| {
                k.key()
                    .labels()
                    .any(|l| l.key() == *key && l.value() == *value)
            })
        })
        .map(|(_, (_, _, value))| match value {
            DebugValue::Counter(c) => *c,
            other => panic!("{name} is not a counter: {other:?}"),
        })
        .sum()
}

/// Captures every WARN-or-worse log line; once per test process.
fn capture_logs() -> Arc<Mutex<Vec<u8>>> {
    #[derive(Clone)]
    struct Sink(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Sink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("lock").extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = Sink(buf.clone());
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(Level::WARN)
        .with_writer(move || sink.clone())
        .finish();
    set_global_default(subscriber).expect("install log capture");
    buf
}

/// The captured lines that mention `needle`.
fn lines_with(logs: &Mutex<Vec<u8>>, needle: &str) -> Vec<String> {
    String::from_utf8_lossy(&logs.lock().expect("lock"))
        .lines()
        .filter(|l| l.contains(needle))
        .map(str::to_string)
        .collect()
}

async fn wait_until(mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    true
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct Msg {
    seq: u32,
}

const FAILED: &str = "shove_messages_failed_total";
const DISCARDED: &str = "shove_messages_discarded_total";

/// Counts runs and answers every message with one outcome.
#[derive(Clone)]
struct Fixed {
    outcome: Outcome,
    runs: Arc<AtomicU32>,
}

impl Fixed {
    fn new(outcome: Outcome) -> Self {
        Self {
            outcome,
            runs: Arc::new(AtomicU32::new(0)),
        }
    }
    fn runs(&self) -> u32 {
        self.runs.load(Ordering::SeqCst)
    }
}

impl<T: Topic> MessageHandler<T> for Fixed {
    type Context = ();
    async fn handle(&self, _: T::Message, _: MessageMetadata, _: &()) -> Outcome {
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.outcome.clone()
    }
}

fn run_consumer<T: Topic, H: MessageHandler<T, Context = ()>>(
    f: &Fixture,
    handler: H,
    max_retries: u32,
) -> (CancellationToken, JoinHandle<Result<()>>) {
    let shutdown = CancellationToken::new();
    let consumer = SqsConsumer::new(f.client.clone(), f.client.queue_registry().clone());
    let options = ConsumerOptions::<Sqs>::new()
        .with_shutdown(shutdown.clone())
        .with_prefetch_count(1)
        .with_max_retries(max_retries);
    let handle = tokio::spawn(async move { consumer.run::<T, _>(handler, (), options).await });
    (shutdown, handle)
}

// ---------------------------------------------------------------------------
// Handler Reject
// ---------------------------------------------------------------------------

define_topic!(
    RejectTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-reject").dlq().build()
);

#[tokio::test]
async fn a_rejected_message_is_dead_lettered_after_one_receive() {
    let f = Fixture::start().await;
    f.declare::<RejectTopic>().await;
    let headers = HashMap::from([("x-trace-id".to_string(), "trace-1".to_string())]);
    f.publisher
        .publish_with_headers::<RejectTopic>(&Msg { seq: 7 }, headers)
        .await
        .expect("publish");

    let handler = Fixed::new(Outcome::Reject);
    let (shutdown, handle) = run_consumer::<RejectTopic, _>(&f, handler.clone(), 3);

    let dlq = f.url("sqs-xdlq-reject-dlq").await;
    let dead = f.drain(&dlq, 1).await;
    // Room for a redelivery to show up, were the message still on the queue.
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(dead.len(), 1, "the message should be in the DLQ");
    assert_eq!(handler.runs(), 1, "the handler should run once");
    assert_eq!(
        counter(
            &snap,
            FAILED,
            &[("topic", "sqs-xdlq-reject"), ("reason", "rejected")]
        ),
        1
    );
    assert_eq!(
        counter(
            &snap,
            FAILED,
            &[
                ("topic", "sqs-xdlq-reject"),
                ("reason", "max_retries_exceeded")
            ]
        ),
        0
    );
    assert_eq!(
        counter(&snap, DISCARDED, &[("topic", "sqs-xdlq-reject")]),
        0
    );
    assert_eq!(f.depth(&f.url("sqs-xdlq-reject").await).await, 0);

    let body: Msg = serde_json::from_str(dead[0].body().expect("body")).expect("payload intact");
    assert_eq!(body, Msg { seq: 7 });
    let trace = dead[0]
        .message_attributes()
        .and_then(|a| a.get("x-trace-id"))
        .and_then(|v| v.string_value());
    assert_eq!(trace, Some("trace-1"), "attributes should be intact");
}

// ---------------------------------------------------------------------------
// Retry budget exhaustion
// ---------------------------------------------------------------------------

define_topic!(
    ExhaustTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-exhaust")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

#[tokio::test]
async fn an_exhausted_budget_is_dead_lettered_once() {
    let f = Fixture::start().await;
    f.declare::<ExhaustTopic>().await;
    f.publisher
        .publish::<ExhaustTopic>(&Msg { seq: 1 })
        .await
        .expect("publish");

    let handler = Fixed::new(Outcome::Retry);
    let (shutdown, handle) = run_consumer::<ExhaustTopic, _>(&f, handler.clone(), 2);

    let dlq = f.url("sqs-xdlq-exhaust-dlq").await;
    let dead = f.drain(&dlq, 1).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(dead.len(), 1, "the message should be in the DLQ");
    assert_eq!(handler.runs(), 3, "max_retries + 1 runs");
    assert_eq!(
        counter(
            &snap,
            FAILED,
            &[
                ("topic", "sqs-xdlq-exhaust"),
                ("reason", "max_retries_exceeded")
            ]
        ),
        1
    );
    assert_eq!(f.depth(&f.url("sqs-xdlq-exhaust").await).await, 0);
}

define_topic!(
    ExhaustBrokenTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-exhaust-broken")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

#[tokio::test]
async fn an_exhausted_budget_stays_spent_when_the_dlq_refuses_it() {
    let f = Fixture::start().await;
    f.declare::<ExhaustBrokenTopic>().await;
    f.sqs
        .delete_queue()
        .queue_url(f.url("sqs-xdlq-exhaust-broken-dlq").await)
        .send()
        .await
        .expect("delete DLQ");
    f.publisher
        .publish::<ExhaustBrokenTopic>(&Msg { seq: 2 })
        .await
        .expect("publish");

    let handler = Fixed::new(Outcome::Retry);
    let (shutdown, handle) = run_consumer::<ExhaustBrokenTopic, _>(&f, handler.clone(), 1);
    assert!(wait_until(|| handler.runs() >= 2).await);
    // Room for the refused dead letter to come back to the handler.
    tokio::time::sleep(Duration::from_secs(4)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(
        handler.runs(),
        2,
        "max_retries + 1 runs, however the DLQ fares"
    );
    assert!(
        counter(
            &snap,
            "shove_backend_errors_total",
            &[("backend", "sns_sqs"), ("kind", "publish")]
        ) >= 1
    );
    // The copy of the last permitted run is kept, never re-sent past its
    // budget: its count is still the one that run had.
    let kept = f.drain(&f.url("sqs-xdlq-exhaust-broken").await, 1).await;
    let counts: Vec<_> = kept
        .iter()
        .map(|m| {
            m.message_attributes()
                .and_then(|a| a.get("x-retry-count"))
                .and_then(|v| v.string_value())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(counts, [Some("1".to_string())]);
}

define_topic!(
    ExhaustStuckTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-exhaust-stuck")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

/// A decodable body of `len` bytes.
fn padded_body(len: usize) -> String {
    let head = r#"{"seq":5,"pad":""#;
    let tail = r#""}"#;
    let pad = "x".repeat(len - head.len() - tail.len());
    format!("{head}{pad}{tail}")
}

async fn cap_message_size(f: &Fixture, url: &str, bytes: u32) {
    f.sqs
        .set_queue_attributes()
        .queue_url(url)
        .attributes(QueueAttributeName::MaximumMessageSize, bytes.to_string())
        .send()
        .await
        .expect("cap message size");
}

#[tokio::test]
async fn a_spent_copy_whose_resend_keeps_failing_does_not_run_again() {
    let f = Fixture::start().await;
    f.declare::<ExhaustStuckTopic>().await;
    f.sqs
        .delete_queue()
        .queue_url(f.url("sqs-xdlq-exhaust-stuck-dlq").await)
        .send()
        .await
        .expect("delete DLQ");
    // A copy a retry already re-sent, its count frozen at the last permitted
    // run. Lowering the size cap below it makes the re-send past the budget
    // fail for good, while the DLQ is gone.
    let url = f.url("sqs-xdlq-exhaust-stuck").await;
    let attr = MessageAttributeValue::builder()
        .data_type("String")
        .string_value("0")
        .build()
        .expect("attribute");
    f.sqs
        .send_message()
        .queue_url(&url)
        .message_body(padded_body(1100))
        .message_attributes("x-retry-count", attr)
        .send()
        .await
        .expect("send");
    cap_message_size(&f, &url, 1024).await;

    let handler = Fixed::new(Outcome::Retry);
    let (shutdown, handle) = run_consumer::<ExhaustStuckTopic, _>(&f, handler.clone(), 0);
    assert!(wait_until(|| handler.runs() >= 1).await);
    tokio::time::sleep(Duration::from_secs(6)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();

    assert_eq!(
        handler.runs(),
        1,
        "a spent message must not reach the handler again"
    );
    assert_eq!(f.depth(&url).await, 1, "and it is still on the queue");
}

define_topic!(
    FlakyResendTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-flaky-resend")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

/// Always retries. On its second run it lowers the queue's size cap below the
/// message, so that run's re-send fails, and restores it a second later.
#[derive(Clone)]
struct RetryWithFailingResend {
    runs: Arc<AtomicU32>,
    sqs: aws_sdk_sqs::Client,
    url: String,
}

impl MessageHandler<FlakyResendTopic> for RetryWithFailingResend {
    type Context = ();
    async fn handle(&self, _: Msg, _: MessageMetadata, _: &()) -> Outcome {
        if self.runs.fetch_add(1, Ordering::SeqCst) == 1 {
            let set = |bytes: &'static str| {
                self.sqs
                    .set_queue_attributes()
                    .queue_url(&self.url)
                    .attributes(QueueAttributeName::MaximumMessageSize, bytes)
                    .send()
            };
            set("1024").await.expect("cap");
            let restore = set("262144");
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                restore.await.expect("restore");
            });
        }
        Outcome::Retry
    }
}

#[tokio::test]
async fn a_failed_resend_does_not_buy_an_extra_run() {
    let f = Fixture::start().await;
    f.declare::<FlakyResendTopic>().await;
    let url = f.url("sqs-xdlq-flaky-resend").await;
    f.sqs
        .send_message()
        .queue_url(&url)
        .message_body(padded_body(1100))
        .send()
        .await
        .expect("send");

    let handler = RetryWithFailingResend {
        runs: Arc::new(AtomicU32::new(0)),
        sqs: f.sqs.clone(),
        url: url.clone(),
    };
    let (shutdown, handle) = run_consumer::<FlakyResendTopic, _>(&f, handler.clone(), 2);
    // The failed re-send leaves the message to the queue's 30s visibility
    // timeout, so allow two drain windows.
    let dlq = f.url("sqs-xdlq-flaky-resend-dlq").await;
    let mut dead = f.drain(&dlq, 1).await;
    if dead.is_empty() {
        dead = f.drain(&dlq, 1).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();

    let runs = handler.runs.load(Ordering::SeqCst);
    assert_eq!(
        dead.len(),
        1,
        "the message should be dead-lettered, ran {runs}"
    );
    assert_eq!(
        handler.runs.load(Ordering::SeqCst),
        3,
        "max_retries + 1 runs"
    );
}

define_topic!(
    RefusedTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-refused").dlq().build()
);

#[tokio::test]
async fn a_message_the_dlq_can_never_take_is_discarded_and_counted() {
    let f = Fixture::start().await;
    f.declare::<RefusedTopic>().await;
    cap_message_size(&f, &f.url("sqs-xdlq-refused-dlq").await, 1024).await;
    let url = f.url("sqs-xdlq-refused").await;
    f.sqs
        .send_message()
        .queue_url(&url)
        .message_body(padded_body(1100))
        .send()
        .await
        .expect("send");

    let handler = Fixed::new(Outcome::Reject);
    let (shutdown, handle) = run_consumer::<RefusedTopic, _>(&f, handler.clone(), 3);
    assert!(wait_until(|| handler.runs() >= 1).await);
    tokio::time::sleep(Duration::from_secs(3)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(handler.runs(), 1);
    assert_eq!(f.depth(&url).await, 0, "the message is retired");
    let labels = [("topic", "sqs-xdlq-refused"), ("reason", "rejected")];
    assert_eq!(counter(&snap, FAILED, &labels), 1);
    assert_eq!(counter(&snap, DISCARDED, &labels), 1, "and counted as lost");
}

// ---------------------------------------------------------------------------
// Pre-handler drop: an undecodable body
// ---------------------------------------------------------------------------

define_topic!(
    PoisonTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-poison").dlq().build()
);

#[tokio::test]
async fn an_undecodable_message_is_dead_lettered_intact() {
    let logs = capture_logs();
    let f = Fixture::start().await;
    f.declare::<PoisonTopic>().await;
    let url = f.url("sqs-xdlq-poison").await;
    let attr = MessageAttributeValue::builder()
        .data_type("String")
        .string_value("v")
        .build()
        .expect("attribute");
    f.sqs
        .send_message()
        .queue_url(&url)
        .message_body("not json")
        .message_attributes("x-custom", attr)
        .send()
        .await
        .expect("send");

    let handler = Fixed::new(Outcome::Ack);
    let (shutdown, handle) = run_consumer::<PoisonTopic, _>(&f, handler.clone(), 3);

    let dead = f.drain(&f.url("sqs-xdlq-poison-dlq").await, 1).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].body(), Some("not json"));
    assert_eq!(
        dead[0]
            .message_attributes()
            .and_then(|a| a.get("x-custom"))
            .and_then(|v| v.string_value()),
        Some("v")
    );
    let lines = lines_with(&logs, "/sqs-xdlq-poison\"");
    assert_eq!(lines.len(), 1, "one WARN for the dead letter: {lines:?}");
    assert!(
        lines[0].contains("WARN") && lines[0].contains("dead-lettered"),
        "{lines:?}"
    );
    assert!(
        lines[0].contains("expected"),
        "the WARN carries the decode error: {lines:?}"
    );
    assert_eq!(handler.runs(), 0);
    assert_eq!(
        counter(
            &snap,
            FAILED,
            &[("topic", "sqs-xdlq-poison"), ("reason", "deserialize")]
        ),
        1
    );
    assert_eq!(f.depth(&url).await, 0);
}

define_topic!(
    PoisonNoDlqTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-poison-none").build()
);

#[tokio::test]
async fn without_a_dlq_an_undecodable_message_keeps_its_error_line() {
    let logs = capture_logs();
    let f = Fixture::start().await;
    f.declare::<PoisonNoDlqTopic>().await;
    let url = f.url("sqs-xdlq-poison-none").await;
    f.sqs
        .send_message()
        .queue_url(&url)
        .message_body("not json")
        .send()
        .await
        .expect("send");

    let handler = Fixed::new(Outcome::Ack);
    let (shutdown, handle) = run_consumer::<PoisonNoDlqTopic, _>(&f, handler.clone(), 3);
    assert!(wait_until(|| !lines_with(&logs, "no DLQ configured").is_empty()).await);
    shutdown.cancel();
    handle.await.expect("consumer task").ok();

    let lines = lines_with(&logs, "/sqs-xdlq-poison-none\"");
    assert!(
        lines.iter().any(|l| l.contains("ERROR")
            && l.contains("failed to deserialize")
            && l.contains("expected")),
        "the decode error keeps its ERROR line: {lines:?}"
    );
    assert!(
        lines.iter().all(|l| !l.contains("dead-lettered")),
        "{lines:?}"
    );
}

define_topic!(
    PoisonLateDlqTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-poison-late").dlq().build()
);

#[tokio::test]
async fn a_poison_message_keeps_its_cause_when_its_dead_letter_is_retried() {
    let logs = capture_logs();
    let f = Fixture::start().await;
    f.declare::<PoisonLateDlqTopic>().await;
    let dlq = f.url("sqs-xdlq-poison-late-dlq").await;
    f.sqs
        .delete_queue()
        .queue_url(&dlq)
        .send()
        .await
        .expect("delete DLQ");
    let url = f.url("sqs-xdlq-poison-late").await;
    f.sqs
        .send_message()
        .queue_url(&url)
        .message_body("not json")
        .send()
        .await
        .expect("send");

    let handler = Fixed::new(Outcome::Ack);
    let (shutdown, handle) = run_consumer::<PoisonLateDlqTopic, _>(&f, handler.clone(), 0);
    assert!(
        wait_until(|| !lines_with(&logs, "failed to send message to the DLQ").is_empty()).await
    );
    f.sqs
        .create_queue()
        .queue_name("sqs-xdlq-poison-late-dlq")
        .send()
        .await
        .expect("recreate DLQ");
    let dead = f.drain(&dlq, 1).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(dead.len(), 1, "the retried dead letter should land");
    let failed = |reason| {
        counter(
            &snap,
            FAILED,
            &[("topic", "sqs-xdlq-poison-late"), ("reason", reason)],
        )
    };
    assert_eq!(failed("deserialize"), 1);
    assert_eq!(failed("max_retries_exceeded"), 0);
    let lines = lines_with(&logs, "message dead-lettered");
    assert!(
        lines.len() == 1 && lines[0].contains("expected"),
        "{lines:?}"
    );
}

// ---------------------------------------------------------------------------
// The DLQ send fails
// ---------------------------------------------------------------------------

define_topic!(
    BrokenDlqTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-broken").dlq().build()
);

/// Rejects, and stops the consumer on its second run: with the DLQ gone, a
/// longer run would reach the queue's own `maxReceiveCount` redrive.
#[derive(Clone, Default)]
struct RejectThenStop {
    runs: Arc<AtomicU32>,
    stop: Arc<std::sync::OnceLock<CancellationToken>>,
}

impl RejectThenStop {
    fn runs(&self) -> u32 {
        self.runs.load(Ordering::SeqCst)
    }
}

impl MessageHandler<BrokenDlqTopic> for RejectThenStop {
    type Context = ();
    async fn handle(&self, _: Msg, _: MessageMetadata, _: &()) -> Outcome {
        if self.runs.fetch_add(1, Ordering::SeqCst) >= 1
            && let Some(stop) = self.stop.get()
        {
            stop.cancel();
        }
        Outcome::Reject
    }
}

#[tokio::test]
async fn a_failed_dlq_send_keeps_the_original_for_another_try() {
    let f = Fixture::start().await;
    f.declare::<BrokenDlqTopic>().await;
    let dlq = f.url("sqs-xdlq-broken-dlq").await;
    f.sqs
        .delete_queue()
        .queue_url(&dlq)
        .send()
        .await
        .expect("delete DLQ");
    f.publisher
        .publish::<BrokenDlqTopic>(&Msg { seq: 3 })
        .await
        .expect("publish");

    let handler = RejectThenStop::default();
    let (shutdown, handle) = run_consumer::<BrokenDlqTopic, _>(&f, handler.clone(), 5);
    handler.stop.set(shutdown.clone()).expect("stop set once");

    assert!(
        tokio::time::timeout(TIMEOUT, handle).await.is_ok(),
        "the message should be handed back and run again, ran {}",
        handler.runs()
    );
    let snap = f.snapshot();

    let depth = f.depth(&f.url("sqs-xdlq-broken").await).await;
    let failed = counter(&snap, FAILED, &[("topic", "sqs-xdlq-broken")]);
    let publish_errors = counter(
        &snap,
        "shove_backend_errors_total",
        &[("backend", "sns_sqs"), ("kind", "publish")],
    );
    let context = format!(
        "depth {depth}, failed {failed}, publish errors {publish_errors}, runs {}",
        handler.runs()
    );
    assert_eq!(handler.runs(), 2, "{context}");
    assert!(depth >= 1, "{context}");
    assert_eq!(failed, 0, "{context}");
    assert!(publish_errors >= 1, "{context}");
}

// ---------------------------------------------------------------------------
// No DLQ: the visibility-0 path is unchanged
// ---------------------------------------------------------------------------

define_topic!(
    NoDlqTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-none").build()
);

#[tokio::test]
async fn without_a_dlq_a_rejected_message_stays_on_the_queue() {
    let f = Fixture::start().await;
    f.declare::<NoDlqTopic>().await;
    f.publisher
        .publish::<NoDlqTopic>(&Msg { seq: 4 })
        .await
        .expect("publish");

    let handler = Fixed::new(Outcome::Reject);
    let (shutdown, handle) = run_consumer::<NoDlqTopic, _>(&f, handler.clone(), 0);
    assert!(wait_until(|| handler.runs() >= 1).await);
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(f.depth(&f.url("sqs-xdlq-none").await).await, 1);
    assert_eq!(
        counter(
            &snap,
            FAILED,
            &[("topic", "sqs-xdlq-none"), ("reason", "rejected")]
        ),
        1
    );
}

// ---------------------------------------------------------------------------
// Batch DeadLetter
// ---------------------------------------------------------------------------

define_topic!(
    BatchTopic,
    Msg,
    TopologyBuilder::new("sqs-xdlq-batch").dlq().build()
);

/// When a flush started, and the seqs it held.
type Flush = (Instant, Vec<u32>);

/// Rejects the batch holding `seq == 0` once the test releases it, acks every
/// other, and records when each flush started.
#[derive(Clone, Default)]
struct RejectZero {
    flushes: Arc<Mutex<Vec<Flush>>>,
    holding: Arc<Notify>,
    release: Arc<Notify>,
}

impl BatchMessageHandler<BatchTopic> for RejectZero {
    type Context = ();
    async fn handle_batch(&self, messages: Vec<(Msg, MessageMetadata)>, _: &()) -> Outcome {
        let seqs: Vec<u32> = messages.iter().map(|(m, _)| m.seq).collect();
        let reject = seqs.contains(&0);
        self.flushes
            .lock()
            .expect("lock")
            .push((Instant::now(), seqs));
        if reject {
            self.holding.notify_one();
            self.release.notified().await;
            Outcome::Reject
        } else {
            Outcome::Ack
        }
    }
}

#[tokio::test]
async fn a_rejected_batch_is_dead_lettered_once_without_stalling_the_next() {
    let f = Fixture::start().await;
    f.declare::<BatchTopic>().await;
    f.publisher
        .publish::<BatchTopic>(&Msg { seq: 0 })
        .await
        .expect("publish");

    let handler = RejectZero::default();
    let shutdown = CancellationToken::new();
    let consumer = f.broker.batch_consumer();
    let handle = tokio::spawn({
        let handler = handler.clone();
        let options = BatchConsumerOptions::new()
            .with_max_batch_size(1)
            .with_max_batch_age(Duration::from_secs(5))
            .with_shutdown(shutdown.clone());
        async move { consumer.run::<BatchTopic, _>(handler, (), options).await }
    });

    // The healthy message is queued behind the batch being rejected.
    tokio::time::timeout(TIMEOUT, handler.holding.notified())
        .await
        .expect("the rejected batch reached the handler");
    f.publisher
        .publish::<BatchTopic>(&Msg { seq: 1 })
        .await
        .expect("publish");
    let released = Instant::now();
    handler.release.notify_one();

    let dead = f.drain(&f.url("sqs-xdlq-batch-dlq").await, 1).await;
    let flushes = handler.flushes.clone();
    assert!(wait_until(|| flushes.lock().expect("lock").len() >= 2).await);
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    handle.await.expect("consumer task").ok();
    let snap = f.snapshot();

    assert_eq!(dead.len(), 1);
    let body: Msg = serde_json::from_str(dead[0].body().expect("body")).expect("payload intact");
    assert_eq!(body, Msg { seq: 0 });

    let flushes = handler.flushes.lock().expect("lock").clone();
    let seqs: Vec<_> = flushes.iter().map(|(_, s)| s.clone()).collect();
    assert_eq!(
        seqs,
        [vec![0], vec![1]],
        "the rejected message is seen once"
    );
    let gap = flushes[1].0.saturating_duration_since(released);
    assert!(
        gap < Duration::from_millis(450),
        "the healthy message waited {gap:?} behind the rejected batch"
    );
    assert_eq!(
        counter(
            &snap,
            FAILED,
            &[("topic", "sqs-xdlq-batch"), ("reason", "rejected")]
        ),
        1
    );
    assert_eq!(f.depth(&f.url("sqs-xdlq-batch").await).await, 0);
}
