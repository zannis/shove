#![cfg(feature = "aws-sns-sqs")]

//! Integration tests for the SNS/SQS pub-sub backend.
//!
//! Uses `Broker<Sqs>` + `Publisher<Sqs>` + `TopologyDeclarer<Sqs>` +
//! `ConsumerSupervisor<Sqs>`. SQS does **not** implement
//! `HasCoordinatedGroups`, so tests that exercise the SQS-specific
//! `SqsConsumerGroup[Registry]` / `SqsAutoscalerBackend` plumbing use those
//! types directly — they share the same client-owned registries as the
//! broker.
//!
//! All registries are owned by `SnsClient` and reachable via
//! `client.topic_registry()` / `client.queue_registry()`. Publishers,
//! declarers, consumer groups, and tests all read from the same state, so a
//! single `broker.topology().declare::<T>()` call is enough to make ARNs
//! visible everywhere.
//!
//! Each test spins up a fresh LocalStack container via testcontainers, runs
//! the test, and drops the container on completion (automatic cleanup).
//!
//! Run with: `cargo test --features aws-sns-sqs,audit --test sns_sqs_integration`

use aws_sdk_sqs::types::{
    Message, MessageAttributeValue, MessageSystemAttributeName, QueueAttributeName,
};
use shove::Broker;
use shove::Sqs;
use shove::publisher::Publisher as PublisherV2;
use shove::sns::{SqsQueueStatsProviderTrait, *};
use shove::*;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use testcontainers::ImageExt;

use testcontainers::runners::AsyncRunner;
use testcontainers_modules::localstack::LocalStack;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Shared wait-for-count utility
// ---------------------------------------------------------------------------

/// A thread-safe counter with async notification, used by test handlers to
/// signal progress and allow tests to wait for a target count.
#[derive(Clone)]
struct WaitableCounter {
    count: Arc<AtomicU32>,
    signal: Arc<Notify>,
}

impl WaitableCounter {
    fn new() -> Self {
        Self {
            count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(Notify::new()),
        }
    }

    fn increment(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }

    fn get(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }

    async fn wait_for(&self, target: u32, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if self.get() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.get() >= target;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

/// Poll SNS and SQS against the LocalStack endpoint until both respond, or
/// panic after 30s. Eliminates dispatch-failure flakes when the container is
/// booted concurrently with other tests and the services aren't yet routable.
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
        let sns_ok = sns.list_topics().send().await.is_ok();
        let sqs_ok = sqs.list_queues().send().await.is_ok();
        if sns_ok && sqs_ok {
            return;
        }
        if Instant::now() >= deadline {
            panic!("LocalStack services not ready within 30s at {endpoint_url}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

struct TestBroker {
    #[allow(dead_code)]
    container: testcontainers::ContainerAsync<LocalStack>,
    endpoint_url: String,
}

impl TestBroker {
    async fn start() -> Self {
        // Set dummy credentials for LocalStack.
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
            std::env::set_var("AWS_REGION", "us-east-1");
        }

        let auth_token = std::env::var("LOCALSTACK_AUTH_TOKEN")
            .expect("LOCALSTACK_AUTH_TOKEN must be set to run SNS/SQS integration tests");

        let container = LocalStack::default()
            .with_env_var("LOCALSTACK_AUTH_TOKEN", auth_token)
            .start()
            .await
            .expect("failed to start LocalStack container");

        let port = container
            .get_host_port_ipv4(4566)
            .await
            .expect("failed to get LocalStack port");

        let endpoint_url = format!("http://localhost:{port}");

        wait_for_localstack_ready(&endpoint_url).await;

        Self {
            container,
            endpoint_url,
        }
    }

    fn sns_config(&self) -> SnsConfig {
        SnsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(self.endpoint_url.clone()),
        }
    }

    /// Create an SQS client for test verification.
    async fn sqs_client(&self) -> aws_sdk_sqs::Client {
        let aws_config = aws_config::from_env()
            .region(aws_config::Region::new("us-east-1"))
            .endpoint_url(&self.endpoint_url)
            .load()
            .await;
        aws_sdk_sqs::Client::new(&aws_config)
    }

    /// Helper: receive messages from SQS queue with a timeout.
    async fn receive_messages(
        &self,
        sqs_client: &aws_sdk_sqs::Client,
        queue_url: &str,
        expected_count: usize,
        timeout: Duration,
    ) -> Vec<Message> {
        let deadline = Instant::now() + timeout;
        let mut all_messages = Vec::new();

        while all_messages.len() < expected_count && Instant::now() < deadline {
            let result = sqs_client
                .receive_message()
                .queue_url(queue_url)
                .max_number_of_messages(10)
                .wait_time_seconds(1)
                .message_attribute_names("All")
                .send()
                .await
                .expect("failed to receive SQS messages");

            let msgs = result.messages();
            all_messages.extend(msgs.iter().cloned());
        }

        all_messages
    }
}

// ---------------------------------------------------------------------------
// TestSetup — creates a fully wired SNS/SQS setup
// ---------------------------------------------------------------------------
//
// Exposes:
//   - `sns_client` — raw client for bespoke consumer construction; owns the
//     single topic/queue registry shared with every publisher, declarer,
//     and consumer group built from the same client
//   - `broker`     — `Broker<Sqs>::from_client(sns_client.clone())`
//   - `publisher`  — `Publisher<Sqs>` built via `broker.publisher()`
//
// `topic_registry()` / `queue_registry()` accessors forward to the
// client-owned registries so tests can look up ARNs/URLs without maintaining
// a divergent copy.

struct TestSetup {
    sns_client: SnsClient,
    broker: Broker<Sqs>,
    publisher: PublisherV2<Sqs>,
}

impl TestSetup {
    /// Create a fully wired setup sharing an existing broker.
    /// The caller's `broker` must outlive this setup.
    async fn new(broker: &TestBroker) -> Self {
        let sns_client = SnsClient::new(&broker.sns_config())
            .await
            .expect("failed to create SNS client");

        let broker = Broker::<Sqs>::from_client(sns_client.clone());
        let publisher = broker.publisher().await.expect("publisher construction");

        Self {
            sns_client,
            broker,
            publisher,
        }
    }

    fn topic_registry(&self) -> &Arc<TopicRegistry> {
        self.sns_client.topic_registry()
    }

    fn queue_registry(&self) -> &Arc<QueueRegistry> {
        self.sns_client.queue_registry()
    }

    /// Declare the full topology for topic `T` via the broker. SNS/SQS
    /// topology creation is idempotent so this is safe to call repeatedly.
    async fn declare<T: Topic>(&self) {
        self.broker
            .topology()
            .declare::<T>()
            .await
            .expect("broker topology declaration should succeed");
    }
}

// ---------------------------------------------------------------------------
// Message types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct SimpleMessage {
    id: String,
    content: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct OrderMessage {
    order_id: String,
    amount: u64,
}

// ---------------------------------------------------------------------------
// Topic definitions
// ---------------------------------------------------------------------------

define_topic!(
    WorkTopic,
    SimpleMessage,
    TopologyBuilder::new("sqs-work")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .hold_queue(Duration::from_secs(2))
        .build()
);

define_topic!(
    NoDlqTopic,
    SimpleMessage,
    TopologyBuilder::new("sqs-nodlq").build()
);

// Topic with no hold queues — for testing Defer fallback (visibility timeout 0)
define_topic!(
    DeferNoHoldTopic,
    SimpleMessage,
    TopologyBuilder::new("sqs-defer-nohold").dlq().build()
);

define_sequenced_topic!(
    SeqSkipTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-skip")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(2)
        .hold_queue(Duration::from_secs(1))
        .dlq()
        .build()
);

define_sequenced_topic!(
    SeqFailAllTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-failall")
        .sequenced(SequenceFailure::FailAll)
        .routing_shards(2)
        .hold_queue(Duration::from_secs(1))
        .dlq()
        .build()
);

// ---------------------------------------------------------------------------
// Reusable test handlers
// ---------------------------------------------------------------------------

/// Handler that always returns the given outcome.
struct FixedOutcomeHandler(Outcome);

impl MessageHandler<WorkTopic> for FixedOutcomeHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.0.clone()
    }
}

/// Handler that counts invocations and returns Ack.
#[derive(Clone)]
struct CountingHandler {
    counter: WaitableCounter,
}

impl CountingHandler {
    fn new() -> Self {
        Self {
            counter: WaitableCounter::new(),
        }
    }

    fn count(&self) -> u32 {
        self.counter.get()
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        self.counter.wait_for(target, timeout).await
    }
}

impl MessageHandler<WorkTopic> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.counter.increment();
        Outcome::Ack
    }
}

impl MessageHandler<NoDlqTopic> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.counter.increment();
        Outcome::Ack
    }
}

/// Handler that retries the first N calls, then returns Ack.
#[derive(Clone)]
struct RetryThenAckHandler {
    retry_until: u32,
    attempt_counter: WaitableCounter,
}

impl RetryThenAckHandler {
    fn new(retry_until: u32) -> Self {
        Self {
            retry_until,
            attempt_counter: WaitableCounter::new(),
        }
    }
}

impl MessageHandler<WorkTopic> for RetryThenAckHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let attempt = self.attempt_counter.get();
        self.attempt_counter.increment();
        if attempt < self.retry_until {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    }
}

/// Handler that sleeps for a configurable duration, then returns Ack.
#[derive(Clone)]
struct SlowHandler {
    delay: Duration,
    counter: WaitableCounter,
}

impl SlowHandler {
    fn new(delay: Duration) -> Self {
        Self {
            delay,
            counter: WaitableCounter::new(),
        }
    }

    fn wait_for_count(&self, target: u32, timeout: Duration) -> impl Future<Output = bool> + '_ {
        self.counter.wait_for(target, timeout)
    }
}

impl MessageHandler<WorkTopic> for SlowHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.counter.increment();
        Outcome::Ack
    }
}

/// Handler that records (order_id, amount) pairs for verification.
#[derive(Clone)]
struct OrderRecordingHandler {
    records: Arc<Mutex<Vec<(String, u64)>>>,
    counter: WaitableCounter,
}

impl OrderRecordingHandler {
    fn new() -> Self {
        Self {
            records: Arc::new(Mutex::new(Vec::new())),
            counter: WaitableCounter::new(),
        }
    }

    async fn records(&self) -> Vec<(String, u64)> {
        self.records.lock().await.clone()
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        self.counter.wait_for(target, timeout).await
    }
}

impl MessageHandler<SeqSkipTopic> for OrderRecordingHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.records.lock().await.push((msg.order_id, msg.amount));
        self.counter.increment();
        Outcome::Ack
    }
}

impl MessageHandler<SeqFailAllTopic> for OrderRecordingHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.records.lock().await.push((msg.order_id, msg.amount));
        self.counter.increment();
        Outcome::Ack
    }
}

/// Handler that records dead messages for verification.
#[derive(Clone)]
struct DlqRecordingHandler {
    counter: WaitableCounter,
}

impl DlqRecordingHandler {
    fn new() -> Self {
        Self {
            counter: WaitableCounter::new(),
        }
    }

    fn count(&self) -> u32 {
        self.counter.get()
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        self.counter.wait_for(target, timeout).await
    }
}

impl MessageHandler<WorkTopic> for DlqRecordingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }

    async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
        self.counter.increment();
    }
}

// ---------------------------------------------------------------------------
// Client lifecycle
// ---------------------------------------------------------------------------

#[tokio::test]
async fn client_connect_and_shutdown() {
    let tb = TestBroker::start().await;
    let client = SnsClient::new(&tb.sns_config())
        .await
        .expect("client should connect");
    let broker = Broker::<Sqs>::from_client(client.clone());

    assert!(
        !client.shutdown_token().is_cancelled(),
        "shutdown token should not be cancelled before shutdown"
    );

    broker.close().await;

    assert!(
        client.shutdown_token().is_cancelled(),
        "shutdown token should be cancelled after shutdown"
    );
}

#[tokio::test]
async fn client_shutdown_cancels_token() {
    let tb = TestBroker::start().await;
    let client = SnsClient::new(&tb.sns_config())
        .await
        .expect("client should connect");
    let broker = Broker::<Sqs>::from_client(client.clone());

    let token = client.shutdown_token();
    assert!(!token.is_cancelled());

    broker.close().await;
    assert!(token.is_cancelled());
}

// ---------------------------------------------------------------------------
// Topology declaration (with SQS queues)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn topology_declares_standard_queue_and_dlq() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let main_url = setup
        .queue_registry()
        .get("sqs-work")
        .await
        .expect("main queue URL should be registered");
    assert!(!main_url.is_empty());

    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should be registered");
    assert!(!dlq_url.is_empty());

    let arn = setup
        .topic_registry()
        .get("sqs-work")
        .await
        .expect("topic ARN should be registered");
    assert!(arn.contains("sqs-work"));
}

#[tokio::test]
async fn topology_declares_fifo_shard_queues() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    let arn = setup
        .topic_registry()
        .get("sqs-seq-skip")
        .await
        .expect("FIFO topic ARN should be registered");
    assert!(arn.contains("sqs-seq-skip.fifo"));

    for i in 0..2 {
        let shard_name = format!("sqs-seq-skip-seq-{i}");
        let url = setup
            .queue_registry()
            .get(&shard_name)
            .await
            .unwrap_or_else(|| panic!("shard queue '{shard_name}' should be registered"));
        assert!(!url.is_empty());
    }

    let dlq_url = setup
        .queue_registry()
        .get("sqs-seq-skip-dlq")
        .await
        .expect("DLQ for sequenced topic should be registered");
    assert!(!dlq_url.is_empty());
}

#[tokio::test]
async fn topology_idempotent_with_queues() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    setup.declare::<WorkTopic>().await;
    setup.declare::<WorkTopic>().await;

    let url = setup
        .queue_registry()
        .get("sqs-work")
        .await
        .expect("queue should still be registered");
    assert!(!url.is_empty());
}

// ---------------------------------------------------------------------------
// Basic publish & consume tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn publish_and_consume_simple_message() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "test-1".to_string(),
        content: "hello world".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let handler = CountingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown_clone)
                    .with_prefetch_count(1),
            )
            .await
    });

    let reached = handler.wait_for_count(1, Duration::from_secs(15)).await;
    assert!(reached, "handler should have received 1 message");

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert_eq!(handler.count(), 1);
}

#[tokio::test]
async fn publish_and_consume_with_headers() {
    #[derive(Clone)]
    struct HeaderCapture(Arc<Mutex<HashMap<String, String>>>);

    impl MessageHandler<WorkTopic> for HeaderCapture {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, meta: MessageMetadata, _: &()) -> Outcome {
            *self.0.lock().await = (*meta.headers).clone();
            Outcome::Ack
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "header-test".to_string(),
        content: "with headers".to_string(),
    };

    let mut headers = HashMap::new();
    headers.insert("x-trace-id".to_string(), "trace-abc-123".to_string());

    setup
        .publisher
        .publish_with_headers::<WorkTopic>(&msg, headers)
        .await
        .expect("publish_with_headers should succeed");

    let captured = Arc::new(Mutex::new(HashMap::new()));
    let handler = HeaderCapture(captured.clone());

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown_clone)
                    .with_prefetch_count(1),
            )
            .await
    });

    // Wait until headers are captured (non-empty map)
    let timeout_result = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            {
                let map = captured.lock().await;
                if !map.is_empty() {
                    return map.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    let headers_received = timeout_result.expect("should receive headers within timeout");
    assert_eq!(
        headers_received.get("x-trace-id").map(|s| s.as_str()),
        Some("trace-abc-123"),
        "x-trace-id header should be preserved"
    );
}

#[tokio::test]
async fn publish_and_consume_batch() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let messages: Vec<SimpleMessage> = (1..=5)
        .map(|i| SimpleMessage {
            id: format!("batch-{i}"),
            content: format!("message {i}"),
        })
        .collect();

    setup
        .publisher
        .publish_batch::<WorkTopic>(&messages)
        .await
        .expect("publish_batch should succeed");

    let handler = CountingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown_clone)
                    .with_prefetch_count(10),
            )
            .await
    });

    let reached = handler.wait_for_count(5, Duration::from_secs(15)).await;
    assert!(reached, "handler should have received all 5 messages");

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert_eq!(handler.count(), 5);
}

// ---------------------------------------------------------------------------
// Rejection & DLQ tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rejected_message_lands_in_dlq() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "reject-me".to_string(),
        content: "should be rejected".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let handler = FixedOutcomeHandler(Outcome::Reject);

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown_clone)
                    .with_prefetch_count(1)
                    .with_max_retries(1),
            )
            .await
    });

    let sqs_client = broker.sqs_client().await;
    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should exist");

    let dlq_messages = broker
        .receive_messages(&sqs_client, &dlq_url, 1, Duration::from_secs(30))
        .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert!(
        !dlq_messages.is_empty(),
        "at least 1 message should be in the DLQ"
    );
}

#[tokio::test]
async fn dlq_consumer_handles_dead_message() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // Step 1: publish & reject to get a message into the DLQ
    let msg = SimpleMessage {
        id: "dlq-consumer-test".to_string(),
        content: "dead message".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let reject_handler = FixedOutcomeHandler(Outcome::Reject);

    let shutdown1 = CancellationToken::new();
    let shutdown1_clone = shutdown1.clone();

    let consumer1 = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle1 = tokio::spawn(async move {
        consumer1
            .run::<WorkTopic, _>(
                reject_handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown1_clone)
                    .with_prefetch_count(1)
                    .with_max_retries(1),
            )
            .await
    });

    // Wait for message to reach DLQ
    let sqs_client = broker.sqs_client().await;
    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should exist");

    // Poll with visibility_timeout=0 so the message becomes visible again immediately,
    // allowing the DLQ consumer started below to pick it up without delay.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let result = sqs_client
                .receive_message()
                .queue_url(&dlq_url)
                .max_number_of_messages(1)
                .wait_time_seconds(1)
                .visibility_timeout(0)
                .send()
                .await
                .expect("failed to poll DLQ");

            if !result.messages.unwrap_or_default().is_empty() {
                return;
            }
        }
    })
    .await
    .expect("message should arrive in DLQ within 30 seconds");

    shutdown1.cancel();
    handle1
        .await
        .expect("reject consumer task should not panic")
        .ok();

    // Step 2: start a DLQ consumer and verify it receives the dead message
    let dlq_handler = DlqRecordingHandler::new();
    let dlq_handler_clone = dlq_handler.clone();

    let consumer2 = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let h2 = tokio::spawn(async move {
        consumer2
            .run_dlq::<WorkTopic, _>(dlq_handler_clone, ())
            .await
    });

    let reached = dlq_handler.wait_for_count(1, Duration::from_secs(15)).await;

    setup.sns_client.shutdown().await;
    h2.await.expect("DLQ consumer task should not panic").ok();

    assert!(reached, "DLQ handler should have received 1 dead message");
    assert_eq!(dlq_handler.count(), 1);
}

// ---------------------------------------------------------------------------
// Retry Mechanism Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn retry_then_ack_succeeds() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "retry-ack".to_string(),
        content: "retry then ack".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let handler = RetryThenAckHandler::new(1);
    let attempts = handler.attempt_counter.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(5)
                    .with_prefetch_count(1),
            )
            .await
    });

    // Wait for at least 2 calls (1 retry + 1 ack)
    let reached = attempts.wait_for(2, Duration::from_secs(30)).await;
    assert!(
        reached,
        "handler should have been called at least 2 times (1 retry + 1 ack)"
    );

    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");
}

#[tokio::test]
async fn max_retries_sends_to_dlq() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "always-retry".to_string(),
        content: "should exhaust retries and go to DLQ".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let handler = FixedOutcomeHandler(Outcome::Retry);

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(2)
                    .with_prefetch_count(1),
            )
            .await
    });

    let sqs_client = broker.sqs_client().await;
    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should exist");

    let dlq_messages = broker
        .receive_messages(&sqs_client, &dlq_url, 1, Duration::from_secs(30))
        .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert!(
        !dlq_messages.is_empty(),
        "exhausted-retry message should land in DLQ"
    );
}

/// Always returns `Retry` and counts its runs.
#[derive(Clone)]
struct AlwaysRetryCounter(Arc<AtomicU32>);

impl<T: Topic> MessageHandler<T> for AlwaysRetryCounter {
    type Context = ();
    async fn handle(&self, _msg: T::Message, _meta: MessageMetadata, _: &()) -> Outcome {
        self.0.fetch_add(1, Ordering::SeqCst);
        Outcome::Retry
    }
}

/// Publishes one message to [`WorkTopic`], consumes it with an always-`Retry`
/// handler under `max_retries`, and returns the handler runs once the message
/// reached the DLQ, or `None` if it never did.
async fn standard_runs_until_dead_lettered(max_retries: u32) -> Option<u32> {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;
    setup
        .publisher
        .publish::<WorkTopic>(&SimpleMessage {
            id: "budget".into(),
            content: "always retried".into(),
        })
        .await
        .expect("publish should succeed");

    let runs = Arc::new(AtomicU32::new(0));
    let handler = AlwaysRetryCounter(runs.clone());
    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(max_retries)
                    .with_prefetch_count(1),
            )
            .await
    });

    let sqs = broker.sqs_client().await;
    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should exist");
    let dead = broker
        .receive_messages(&sqs, &dlq_url, 1, Duration::from_secs(60))
        .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();
    (!dead.is_empty()).then(|| runs.load(Ordering::SeqCst))
}

/// `max_retries = N` gives the first delivery plus N retries, then dead-letters.
#[tokio::test]
async fn standard_retry_budget_runs_the_handler_max_retries_plus_one_times() {
    assert_eq!(standard_runs_until_dead_lettered(2).await, Some(3));
}

#[tokio::test]
async fn standard_zero_max_retries_runs_the_handler_once() {
    assert_eq!(standard_runs_until_dead_lettered(0).await, Some(1));
}

/// The sequenced counterpart of [`standard_runs_until_dead_lettered`], on
/// [`SeqForgedCountTopic`]'s single shard.
async fn sequenced_runs_until_dead_lettered(max_retries: u32) -> Option<u32> {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqForgedCountTopic>().await;
    setup
        .publisher
        .publish::<SeqForgedCountTopic>(&OrderMessage {
            order_id: "K".into(),
            amount: 1,
        })
        .await
        .expect("publish should succeed");

    let runs = Arc::new(AtomicU32::new(0));
    let handler = AlwaysRetryCounter(runs.clone());
    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqForgedCountTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(max_retries)
                    .with_prefetch_count(10),
            )
            .await
    });

    let sqs = broker.sqs_client().await;
    let dlq_url = setup
        .queue_registry()
        .get("sqs-seq-forged-dlq")
        .await
        .expect("DLQ URL should exist");
    let dead = broker
        .receive_messages(&sqs, &dlq_url, 1, Duration::from_secs(60))
        .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();
    (!dead.is_empty()).then(|| runs.load(Ordering::SeqCst))
}

#[tokio::test]
async fn sequenced_retry_budget_runs_the_handler_max_retries_plus_one_times() {
    assert_eq!(sequenced_runs_until_dead_lettered(2).await, Some(3));
}

#[tokio::test]
async fn sequenced_zero_max_retries_runs_the_handler_once() {
    assert_eq!(sequenced_runs_until_dead_lettered(0).await, Some(1));
}

// ---------------------------------------------------------------------------
// Defer Mechanism Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn defer_redelivers_message() {
    struct DeferThenAck(Arc<AtomicU32>);

    impl MessageHandler<WorkTopic> for DeferThenAck {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            let prev = self.0.fetch_add(1, Ordering::Relaxed);
            if prev == 0 {
                Outcome::Defer
            } else {
                Outcome::Ack
            }
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "defer-test".to_string(),
        content: "defer then ack".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let calls = Arc::new(AtomicU32::new(0));
    let handler = DeferThenAck(calls.clone());

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(5)
                    .with_prefetch_count(1),
            )
            .await
    });

    // Wait for calls >= 2 (1 defer + 1 ack)
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if calls.load(Ordering::Relaxed) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("should receive deferred message redelivery within timeout");

    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "handler should have been called at least 2 times (1 defer + 1 ack)"
    );
}

// ---------------------------------------------------------------------------
// Concurrent Consumption Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_consume_processes_all_messages() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let messages: Vec<SimpleMessage> = (1..=10)
        .map(|i| SimpleMessage {
            id: format!("concurrent-{i}"),
            content: format!("message {i}"),
        })
        .collect();

    setup
        .publisher
        .publish_batch::<WorkTopic>(&messages)
        .await
        .expect("publish_batch should succeed");

    let handler = CountingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10),
            )
            .await
    });

    let reached = handler.wait_for_count(10, Duration::from_secs(30)).await;
    assert!(reached, "handler should have received all 10 messages");

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert_eq!(handler.count(), 10);
}

#[tokio::test]
async fn concurrent_consume_mixed_outcomes_routes_correctly() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "mixed-reject".to_string(),
        content: "should be rejected to DLQ".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let handler = FixedOutcomeHandler(Outcome::Reject);

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(1)
                    .with_prefetch_count(5),
            )
            .await
    });

    let sqs_client = broker.sqs_client().await;
    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should exist");

    let dlq_messages = broker
        .receive_messages(&sqs_client, &dlq_url, 1, Duration::from_secs(30))
        .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert!(
        !dlq_messages.is_empty(),
        "rejected message should arrive in DLQ"
    );
}

#[tokio::test]
async fn concurrent_consume_graceful_shutdown_drains_inflight() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let messages: Vec<SimpleMessage> = (1..=3)
        .map(|i| SimpleMessage {
            id: format!("slow-{i}"),
            content: format!("slow message {i}"),
        })
        .collect();

    setup
        .publisher
        .publish_batch::<WorkTopic>(&messages)
        .await
        .expect("publish_batch should succeed");

    let handler = SlowHandler::new(Duration::from_millis(500));
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(3),
            )
            .await
    });

    // Wait for at least 1 call to ensure messages are inflight
    handler.wait_for_count(1, Duration::from_secs(15)).await;

    // Cancel shutdown token to trigger graceful shutdown
    shutdown.cancel();

    // Verify consumer task completes within 10s (drains inflight)
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("consumer should complete within 10s after shutdown signal")
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");
}

// ---------------------------------------------------------------------------
// Handler Timeout Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn handler_timeout_triggers_retry() {
    // This handler increments count at the START of the call (before sleeping),
    // so we can detect invocations even when the handler is cancelled by a timeout.
    struct InvocationCountingSlowHandler {
        delay: Duration,
        count: Arc<AtomicU32>,
    }

    impl MessageHandler<WorkTopic> for InvocationCountingSlowHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.count.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(self.delay).await;
            Outcome::Ack
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "timeout-test".to_string(),
        content: "handler takes too long".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    // Handler takes 5s but timeout is 200ms — the first call will be cancelled by timeout,
    // then SQS redelivers and the handler is invoked again.
    let calls = Arc::new(AtomicU32::new(0));
    let handler = InvocationCountingSlowHandler {
        delay: Duration::from_secs(5),
        count: calls.clone(),
    };

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_handler_timeout(Duration::from_millis(200))
                    .with_max_retries(5),
            )
            .await
    });

    // Wait for calls >= 2 (timeout cancels first, SQS redelivers)
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if calls.load(Ordering::Relaxed) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("handler should be called at least twice due to timeout-triggered retry");

    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "handler should have been invoked at least 2 times after timeout redelivery"
    );
}

// ---------------------------------------------------------------------------
// Sequenced FIFO Consumption Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sequenced_consume_preserves_order() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    for amount in 1..=5 {
        let msg = OrderMessage {
            order_id: "ORD-A".to_string(),
            amount,
        };
        setup
            .publisher
            .publish::<SeqSkipTopic>(&msg)
            .await
            .expect("publish should succeed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let handler = OrderRecordingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqSkipTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10),
            )
            .await
    });

    let reached = handler.wait_for_count(5, Duration::from_secs(30)).await;
    assert!(reached, "handler should have received all 5 messages");

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    let records = handler.records().await;
    let amounts: Vec<u64> = records.iter().map(|(_, a)| *a).collect();
    assert_eq!(
        amounts,
        vec![1, 2, 3, 4, 5],
        "messages should arrive in order"
    );
}

#[tokio::test]
async fn sequenced_skip_continues_after_rejection() {
    #[derive(Clone)]
    struct SkipRejectHandler {
        records: Arc<Mutex<Vec<u64>>>,
        count: Arc<AtomicU32>,
        signal: Arc<Notify>,
    }

    impl MessageHandler<SeqSkipTopic> for SkipRejectHandler {
        type Context = ();
        async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            if msg.amount == 2 {
                self.count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Reject
            } else {
                self.records.lock().await.push(msg.amount);
                self.count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Ack
            }
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    for amount in [1, 2, 3] {
        let msg = OrderMessage {
            order_id: "ORD-SKIP".to_string(),
            amount,
        };
        setup
            .publisher
            .publish::<SeqSkipTopic>(&msg)
            .await
            .expect("publish should succeed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let records = Arc::new(Mutex::new(Vec::new()));
    let handler = SkipRejectHandler {
        records: records.clone(),
        count: Arc::new(AtomicU32::new(0)),
        signal: Arc::new(Notify::new()),
    };
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqSkipTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10)
                    .with_max_retries(1),
            )
            .await
    });

    // Wait for at least 2 acked records (amounts 1 and 3)
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if records.lock().await.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("should receive at least 2 acked messages within timeout");

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    let recorded = records.lock().await.clone();
    assert!(
        recorded.contains(&1) && recorded.contains(&3),
        "amounts 1 and 3 should be processed, got: {recorded:?}"
    );
    assert!(
        !recorded.contains(&2),
        "amount 2 should have been rejected, not recorded"
    );
}

#[tokio::test]
async fn sequenced_failall_poisons_key() {
    #[derive(Clone)]
    struct FailAllRejectHandler {
        records: Arc<Mutex<Vec<u64>>>,
        count: Arc<AtomicU32>,
        signal: Arc<Notify>,
    }

    impl MessageHandler<SeqFailAllTopic> for FailAllRejectHandler {
        type Context = ();
        async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            if msg.amount == 2 {
                self.count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Reject
            } else {
                self.records.lock().await.push(msg.amount);
                self.count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Ack
            }
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqFailAllTopic>().await;

    for amount in [1, 2, 3] {
        let msg = OrderMessage {
            order_id: "ORD-FAIL".to_string(),
            amount,
        };
        setup
            .publisher
            .publish::<SeqFailAllTopic>(&msg)
            .await
            .expect("publish should succeed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let records = Arc::new(Mutex::new(Vec::new()));
    let handler = FailAllRejectHandler {
        records: records.clone(),
        count: Arc::new(AtomicU32::new(0)),
        signal: Arc::new(Notify::new()),
    };
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqFailAllTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10)
                    .with_max_retries(1),
            )
            .await
    });

    // Wait for message 1 to be processed
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if !records.lock().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("message 1 should be processed within timeout");

    // Wait additional 5s for poisoning to take effect
    tokio::time::sleep(Duration::from_secs(5)).await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    let recorded = records.lock().await.clone();
    assert!(
        recorded.contains(&1),
        "amount 1 should have been processed, got: {recorded:?}"
    );
    assert!(
        !recorded.contains(&3),
        "amount 3 should NOT have been processed (key poisoned by amount 2 rejection), got: {recorded:?}"
    );
}

#[tokio::test]
async fn sequenced_multiple_keys_processed_concurrently() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    for amount in [1, 2, 3] {
        let msg = OrderMessage {
            order_id: "KEY-A".to_string(),
            amount,
        };
        setup
            .publisher
            .publish::<SeqSkipTopic>(&msg)
            .await
            .expect("publish should succeed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    for amount in [1, 2, 3] {
        let msg = OrderMessage {
            order_id: "KEY-B".to_string(),
            amount,
        };
        setup
            .publisher
            .publish::<SeqSkipTopic>(&msg)
            .await
            .expect("publish should succeed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let handler = OrderRecordingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqSkipTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10),
            )
            .await
    });

    let reached = handler.wait_for_count(6, Duration::from_secs(30)).await;
    assert!(reached, "handler should have received all 6 messages");

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    let records = handler.records().await;
    let key_a: Vec<u64> = records
        .iter()
        .filter(|(k, _)| k == "KEY-A")
        .map(|(_, a)| *a)
        .collect();
    let key_b: Vec<u64> = records
        .iter()
        .filter(|(k, _)| k == "KEY-B")
        .map(|(_, a)| *a)
        .collect();

    assert_eq!(key_a, vec![1, 2, 3], "KEY-A messages should be in order");
    assert_eq!(key_b, vec![1, 2, 3], "KEY-B messages should be in order");
}

// ---------------------------------------------------------------------------
// FIFO Deduplication Test
// ---------------------------------------------------------------------------

/// Publishing the same payload twice to a FIFO topic should result in exactly
/// one delivery. shove derives `MessageDeduplicationId` from a stable hash of
/// the serialised payload, so both attempts share the same dedup ID and SNS
/// deduplicates within its 5-minute window.
#[tokio::test]
async fn fifo_topic_deduplicates_identical_payloads() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    let msg = OrderMessage {
        order_id: "DEDUP-ORD".to_string(),
        amount: 100,
    };

    // Publish the same message twice — same payload → same dedup ID.
    setup
        .publisher
        .publish::<SeqSkipTopic>(&msg)
        .await
        .expect("first publish should succeed");
    setup
        .publisher
        .publish::<SeqSkipTopic>(&msg)
        .await
        .expect("second publish should succeed");

    let handler = OrderRecordingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqSkipTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(5),
            )
            .await
    });

    // Wait for at least one delivery.
    let reached = handler.wait_for_count(1, Duration::from_secs(15)).await;
    assert!(reached, "handler should have received at least 1 message");

    // Give extra time for a second delivery to appear (it shouldn't).
    tokio::time::sleep(Duration::from_secs(3)).await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    let records = handler.records().await;
    assert_eq!(
        records.len(),
        1,
        "SNS FIFO should deduplicate identical payloads: expected 1 delivery, got {}",
        records.len()
    );
    assert_eq!(
        records[0].1, 100,
        "the delivered message should have amount=100"
    );
}

/// A buffered-but-never-dispatched sequenced message must come back to the
/// shard queue on graceful shutdown, not be routed as a rejection.
///
/// Two messages share a sequence key, so SQS FIFO hands both back in one
/// `ReceiveMessage` call: the first goes in-flight, the second parks in the
/// consumer's `pending_deliveries` buffer. Shutting down while the handler is
/// still blocked leaves that second message never seen by a handler — it must
/// be released back to the queue for another consumer, and must not land in
/// the DLQ.
///
/// The redelivery window is generous on purpose. LocalStack does not reliably
/// honour a `ChangeMessageVisibility(0)` issued while another message of the
/// same FIFO message group is still in flight — observed in CI, the released
/// message sometimes only reappears when its original 30s visibility timeout
/// expires. That is a LocalStack fidelity gap, not consumer behaviour, so this
/// test asserts *where* the message ends up, not how fast it gets there.
#[tokio::test]
async fn sequenced_shutdown_requeues_never_handled_buffered_message() {
    #[derive(Clone)]
    struct BlockingHandler {
        entered: WaitableCounter,
        release: Arc<Notify>,
        handled: Arc<Mutex<Vec<u64>>>,
    }

    impl MessageHandler<SeqSkipTopic> for BlockingHandler {
        type Context = ();
        async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.handled.lock().await.push(msg.amount);
            self.entered.increment();
            // `notify_one` stores a permit, so releasing before we park here
            // is safe — no lost-wakeup race with the test thread.
            self.release.notified().await;
            Outcome::Ack
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    for amount in 1..=2 {
        setup
            .publisher
            .publish::<SeqSkipTopic>(&OrderMessage {
                order_id: "ORD-DRAIN".to_string(),
                amount,
            })
            .await
            .expect("publish should succeed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let handler = BlockingHandler {
        entered: WaitableCounter::new(),
        release: Arc::new(Notify::new()),
        handled: Arc::new(Mutex::new(Vec::new())),
    };
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqSkipTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10),
            )
            .await
    });

    // Wait until the handler is holding message 1, which is when message 2 is
    // sitting in the pending-deliveries buffer.
    assert!(
        handler.entered.wait_for(1, Duration::from_secs(30)).await,
        "handler should have been entered for the first message"
    );

    shutdown.cancel();
    handler.release.notify_one();
    handle.await.expect("consumer task should not panic").ok();

    let handled = handler.handled.lock().await.clone();
    assert_eq!(
        handled,
        vec![1],
        "only the first message should ever have reached a handler"
    );

    let sqs_client = broker.sqs_client().await;

    // The never-handled message must be back on one of the shard queues. We
    // don't know which one the key hashes to, so poll both concurrently.
    let mut shard_urls = Vec::new();
    for i in 0..2 {
        shard_urls.push(
            setup
                .queue_registry()
                .get(&format!("sqs-seq-skip-seq-{i}"))
                .await
                .expect("shard queue should be registered"),
        );
    }
    // Longer than the queue's 30s visibility timeout — see the note on this
    // test about LocalStack's handling of a visibility change inside a busy
    // FIFO message group.
    let started = Instant::now();
    let deadline = started + Duration::from_secs(45);
    let mut redelivered: Vec<Message> = Vec::new();
    while redelivered.is_empty() && Instant::now() < deadline {
        for url in &shard_urls {
            let out = sqs_client
                .receive_message()
                .queue_url(url)
                .max_number_of_messages(10)
                .wait_time_seconds(1)
                .message_attribute_names("All")
                .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
                .send()
                .await
                .expect("failed to receive SQS messages");
            redelivered.extend(out.messages().iter().cloned());
        }
    }
    let elapsed = started.elapsed();

    assert_eq!(
        redelivered.len(),
        1,
        "exactly the never-handled message should be redelivered, got {} after {elapsed:?}",
        redelivered.len()
    );
    // SNS wraps the payload as an escaped JSON string inside the envelope.
    let body = redelivered[0].body().unwrap_or_default().replace('\\', "");
    assert!(
        body.contains("\"amount\":2"),
        "the redelivered message should be the buffered one (amount=2), body was: {body}"
    );

    // ApproximateReceiveCount proves the drain actually ran: the consumer
    // received this message once (count 1) and released it, so our receive
    // above is count 2. A count of 1 would mean the consumer never buffered
    // it at all and the test never exercised the shutdown drain.
    let receive_count = redelivered[0]
        .attributes()
        .and_then(|a| a.get(&MessageSystemAttributeName::ApproximateReceiveCount))
        .and_then(|v| v.parse::<u32>().ok())
        .expect("ApproximateReceiveCount should be present on the redelivered message");
    assert!(
        receive_count >= 2,
        "the redelivered message should have been received by the consumer and released \
         (ApproximateReceiveCount >= 2), got {receive_count}"
    );

    // ...and must not have been dead-lettered.
    let dlq_url = setup
        .queue_registry()
        .get("sqs-seq-skip-dlq")
        .await
        .expect("DLQ should be registered");
    let dead = broker
        .receive_messages(&sqs_client, &dlq_url, 1, Duration::from_secs(5))
        .await;
    assert!(
        dead.is_empty(),
        "a never-handled buffered message must not be dead-lettered on shutdown, found {}",
        dead.len()
    );
}

// ---------------------------------------------------------------------------
// Queue Stats Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stats_provider_fetches_queue_depth() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // Publish 3 messages without consuming them.
    for i in 1..=3 {
        let msg = SimpleMessage {
            id: format!("stats-{i}"),
            content: format!("message {i}"),
        };
        setup
            .publisher
            .publish::<WorkTopic>(&msg)
            .await
            .expect("publish should succeed");
    }

    // Give SQS time to propagate.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let stats = provider
        .get_queue_stats("sqs-work")
        .await
        .expect("get_queue_stats should succeed");

    assert!(
        stats.messages_ready >= 3,
        "expected at least 3 ready messages, got {}",
        stats.messages_ready
    );
}

#[tokio::test]
async fn stats_provider_missing_queue_errors() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    // Do NOT declare any topology — queue_registry is empty.

    let provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let result = provider.get_queue_stats("nonexistent-queue").await;

    assert!(
        result.is_err(),
        "expected Err for nonexistent queue, got Ok"
    );
}

// ---------------------------------------------------------------------------
// Consumer Group & Registry Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn consumer_group_processes_messages() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // Publish 5 messages.
    for i in 1..=5 {
        let msg = SimpleMessage {
            id: format!("grp-{i}"),
            content: format!("group message {i}"),
        };
        setup
            .publisher
            .publish::<WorkTopic>(&msg)
            .await
            .expect("publish should succeed");
    }

    // Shared state across all consumer instances.
    let template_handler = CountingHandler::new();
    let handler_for_wait = template_handler.clone();

    let config = SqsConsumerGroupConfig::new(2..=4)
        .with_prefetch_count(5)
        .with_max_retries(3);

    let group_token = CancellationToken::new();

    let mut group = SqsConsumerGroup::new::<WorkTopic, CountingHandler>(
        "test-group",
        "sqs-work",
        config,
        setup.sns_client.clone(),
        setup.queue_registry().clone(),
        group_token.clone(),
        move || template_handler.clone(),
        (),
    );

    group.start();
    assert_eq!(
        group.active_consumers(),
        2,
        "group should start with 2 consumers"
    );

    let reached = handler_for_wait
        .wait_for_count(5, Duration::from_secs(30))
        .await;
    assert!(reached, "handler should have processed all 5 messages");

    group.shutdown().await;
}

#[tokio::test]
async fn consumer_group_scales_up_and_down() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let config = SqsConsumerGroupConfig::new(1..=4).with_prefetch_count(1);
    let group_token = CancellationToken::new();

    let mut group = SqsConsumerGroup::new::<WorkTopic, CountingHandler>(
        "scale-test-group",
        "sqs-work",
        config,
        setup.sns_client.clone(),
        setup.queue_registry().clone(),
        group_token.clone(),
        CountingHandler::new,
        (),
    );

    group.start();
    assert_eq!(group.active_consumers(), 1, "should start with 1 consumer");

    assert!(group.scale_up(), "first scale_up should succeed");
    assert_eq!(
        group.active_consumers(),
        2,
        "should have 2 consumers after scale_up"
    );

    assert!(group.scale_up(), "second scale_up should succeed");
    assert_eq!(
        group.active_consumers(),
        3,
        "should have 3 consumers after second scale_up"
    );

    assert!(group.scale_down(), "first scale_down should succeed");
    assert_eq!(
        group.active_consumers(),
        2,
        "should have 2 consumers after scale_down"
    );

    assert!(group.scale_down(), "second scale_down should succeed");
    assert_eq!(
        group.active_consumers(),
        1,
        "should have 1 consumer after second scale_down"
    );

    let at_min = group.scale_down();
    assert!(!at_min, "scale_down should return false when at minimum");
    assert_eq!(
        group.active_consumers(),
        1,
        "should still have 1 consumer at minimum"
    );

    group.shutdown().await;
}

#[tokio::test]
async fn registry_register_declares_topology_and_starts() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    let template_handler = CountingHandler::new();
    let handler_for_wait = template_handler.clone();

    let config = SqsConsumerGroupConfig::new(1..=2).with_prefetch_count(5);

    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());

    registry
        .register::<WorkTopic, CountingHandler>(config, move || template_handler.clone(), ())
        .await
        .expect("register should succeed");

    // Topology should now be declared on the external registries (populated
    // by `SqsConsumerGroupRegistry.register`).
    assert!(
        setup.topic_registry().get("sqs-work").await.is_some(),
        "topic_registry should have 'sqs-work' entry"
    );
    assert!(
        setup.queue_registry().get("sqs-work").await.is_some(),
        "queue_registry should have 'sqs-work' entry"
    );

    // `setup.publisher` (a `Publisher<Sqs>`) resolves ARNs against the
    // client-owned registry, which the registry above did NOT populate.
    // Declare through the broker to populate it — SNS topic creation is
    // idempotent.
    setup
        .broker
        .topology()
        .declare::<WorkTopic>()
        .await
        .expect("broker topology declaration should succeed");

    // Publish 1 message before starting.
    let msg = SimpleMessage {
        id: "reg-1".to_string(),
        content: "registry message".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    registry.start_all();

    let reached = handler_for_wait
        .wait_for_count(1, Duration::from_secs(30))
        .await;
    assert!(
        reached,
        "registry consumer should have processed the message"
    );

    registry.shutdown_all().await;
}

#[tokio::test]
async fn registry_duplicate_registration_fails() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    let config = SqsConsumerGroupConfig::new(1..=2);

    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());

    // First registration should succeed.
    registry
        .register::<WorkTopic, CountingHandler>(config, CountingHandler::new, ())
        .await
        .expect("first registration should succeed");

    // Second registration for the same topic should fail.
    let config2 = SqsConsumerGroupConfig::new(1..=2);
    let result = registry
        .register::<WorkTopic, CountingHandler>(config2, CountingHandler::new, ())
        .await;

    assert!(result.is_err(), "duplicate registration should return Err");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("already registered"),
        "error message should mention 'already registered', got: {err_msg}"
    );

    registry.shutdown_all().await;
}

// ---------------------------------------------------------------------------
// Deserialization Failure Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn deserialization_failure_rejects_to_dlq() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // Send a malformed message directly via SQS (bypasses SNS publisher/serialization).
    let sqs_client = broker.sqs_client().await;
    let queue_url = setup
        .queue_registry()
        .get("sqs-work")
        .await
        .expect("sqs-work queue URL should be registered");

    sqs_client
        .send_message()
        .queue_url(&queue_url)
        .message_body("not valid JSON")
        .send()
        .await
        .expect("sending raw malformed message should succeed");

    let handler = CountingHandler::new();
    let handler_clone = handler.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(1)
                    .with_prefetch_count(1),
            )
            .await
    });

    let dlq_url = setup
        .queue_registry()
        .get("sqs-work-dlq")
        .await
        .expect("DLQ URL should be registered");

    let dlq_messages = broker
        .receive_messages(&sqs_client, &dlq_url, 1, Duration::from_secs(30))
        .await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert!(
        !dlq_messages.is_empty(),
        "malformed message should have been dead-lettered"
    );
    assert_eq!(
        handler.count(),
        0,
        "handler should not have been invoked (deserialization failed before handler)"
    );
}

/// A handler that blocks until a watch signal is set to `true`.
///
/// Unlike `Notify`, a `watch` channel retains its value, so handlers that
/// call `wait_for` after the sender fires `true` will return immediately
/// instead of blocking forever.
#[derive(Clone)]
struct StickyHandler {
    rx: tokio::sync::watch::Receiver<bool>,
}
struct StickySignal(tokio::sync::watch::Sender<bool>);
impl StickyHandler {
    fn new() -> (Self, StickySignal) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (Self { rx }, StickySignal(tx))
    }
}
impl StickySignal {
    fn release(&self) {
        let _ = self.0.send(true);
    }
}
impl<T: Topic> MessageHandler<T> for StickyHandler {
    type Context = ();
    async fn handle(&self, _: T::Message, _: MessageMetadata, _: &()) -> Outcome {
        let mut rx = self.rx.clone();
        rx.wait_for(|&v| v).await.ok();
        Outcome::Ack
    }
}

// ---------------------------------------------------------------------------
// Autoscaler capacity — the permits one member runs with
// ---------------------------------------------------------------------------

/// The per-member capacity the autoscaler reads for a group registered with
/// `config`, from the real SQS queue attributes.
async fn reported_member_permits(config: SqsConsumerGroupConfig) -> u16 {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());
    let (handler, _release) = StickyHandler::new();
    registry
        .register::<WorkTopic, _>(config, move || handler.clone(), ())
        .await
        .expect("register should succeed");
    registry.start_all();
    let registry = Arc::new(Mutex::new(registry));

    let backend = SqsAutoscalerBackend::new(
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone()),
        registry.clone(),
    );
    let metrics = backend
        .fetch_metrics(&"sqs-work".to_string())
        .await
        .expect("fetch_metrics");
    assert_eq!(metrics.active_consumers, 1);

    registry.lock().await.shutdown_all().await;
    metrics.prefetch_count
}

#[tokio::test]
async fn sequential_group_capacity_is_one_per_member() {
    let config = SqsConsumerGroupConfig::new(1..=3).with_prefetch_count(10);
    assert_eq!(reported_member_permits(config).await, 1);
}

#[tokio::test]
async fn concurrent_group_capacity_is_the_prefetch_per_member() {
    let config = SqsConsumerGroupConfig::new(1..=3)
        .with_prefetch_count(10)
        .with_concurrent_processing(true);
    assert_eq!(reported_member_permits(config).await, 10);
}

/// The autoscaler counts a concurrent member with a zero prefetch as one
/// permit, so the member has to run with one: an unclamped zero never
/// dispatches a message.
#[tokio::test]
async fn concurrent_group_with_zero_prefetch_consumes() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();
    registry
        .register::<WorkTopic, _>(
            SqsConsumerGroupConfig::new(1..=1)
                .with_prefetch_count(0)
                .with_concurrent_processing(true),
            move || h.clone(),
            (),
        )
        .await
        .expect("register should succeed");
    registry.start_all();

    for i in 0..3 {
        setup
            .publisher
            .publish::<WorkTopic>(&SimpleMessage {
                id: format!("zero-prefetch-{i}"),
                content: "x".to_string(),
            })
            .await
            .expect("publish should succeed");
    }

    assert!(
        handler.wait_for_count(3, Duration::from_secs(30)).await,
        "the member took {} of 3 messages",
        handler.count()
    );

    registry.shutdown_all().await;
}

// ---------------------------------------------------------------------------
// Autoscaler Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sqs_autoscaler_scales_group_on_load() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // 1. Publish enough messages to trigger a scale-up.
    // Prefetch is 1, min_consumers is 1.
    // We'll publish 5 messages.
    for i in 1..=5 {
        let msg = SimpleMessage {
            id: format!("auto-{i}"),
            content: format!("message {i}"),
        };
        setup
            .publisher
            .publish::<WorkTopic>(&msg)
            .await
            .expect("publish should succeed");
    }

    // Give SQS a moment to reflect the count.
    tokio::time::sleep(Duration::from_secs(5)).await;

    // 2. Setup Registry and Group.
    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());

    let (sticky, sticky_signal) = StickyHandler::new();

    let config = SqsConsumerGroupConfig::new(1..=3).with_prefetch_count(1);

    registry
        .register::<WorkTopic, _>(
            config,
            {
                let h = sticky.clone();
                move || h.clone()
            },
            (),
        )
        .await
        .expect("register should succeed");

    registry.start_all();

    let registry_arc = Arc::new(Mutex::new(registry));

    // 3. Setup Autoscaler.
    let stats_provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());

    let auto_config = AutoscalerConfig {
        poll_interval: Duration::from_millis(100),
        scale_up_multiplier: 0.5,
        scale_down_multiplier: 0.9,
        hysteresis_duration: Duration::ZERO,
        cooldown_duration: Duration::ZERO,
    };

    let mut autoscaler =
        SqsAutoscalerBackend::autoscaler(stats_provider, registry_arc.clone(), auto_config);
    let shutdown = CancellationToken::new();

    // 4. Run autoscaler for a few cycles.
    let s_clone = shutdown.clone();
    let auto_handle = tokio::spawn(async move {
        autoscaler.run(s_clone).await;
    });

    // Wait for scale up.
    let mut scaled_up = false;
    let stats_provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());
    for i in 0..50 {
        let stats = stats_provider.get_queue_stats("sqs-work").await.unwrap();
        let reg = registry_arc.lock().await;
        let group = reg
            .groups()
            .values()
            .next()
            .expect("Registry should have at least one group");
        let active = group.active_consumers();

        if i % 10 == 0 {
            println!(
                "Iteration {i}: Ready={}, InFlight={}, Consumers={}",
                stats.messages_ready, stats.messages_not_visible, active
            );
        }

        if active > 1 {
            scaled_up = true;
            break;
        }
        drop(reg);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert!(scaled_up, "Autoscaler should have increased consumer count");

    // 5. Clear the load and wait for scale down.
    println!("Releasing messages for scale-down test...");
    sticky_signal.release();

    // Give some time for messages to be deleted and for SQS stats to update.
    tokio::time::sleep(Duration::from_secs(5)).await;

    let mut scaled_down = false;
    for i in 0..50 {
        let stats = stats_provider.get_queue_stats("sqs-work").await.unwrap();
        let reg = registry_arc.lock().await;
        let group = reg
            .groups()
            .values()
            .next()
            .expect("Registry should have at least one group");
        let active = group.active_consumers();

        if i % 10 == 0 {
            println!(
                "Iteration {i} (Scale Down): Ready={}, InFlight={}, Consumers={}",
                stats.messages_ready, stats.messages_not_visible, active
            );
        }

        if active == 1 {
            scaled_down = true;
            break;
        }
        drop(reg);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert!(
        scaled_down,
        "Autoscaler should have decreased consumer count back to minimum"
    );

    // Cleanup
    shutdown.cancel();
    let _ = auto_handle.await;
    registry_arc.lock().await.shutdown_all().await;
}

// ---------------------------------------------------------------------------
// Multi-group Autoscaler Tests
// ---------------------------------------------------------------------------

/// Two independent consumer groups are each scaled up by the autoscaler when
/// both queues are under load. This verifies that `poll_and_scale` iterates
/// over all registered groups, not just the first one.
#[tokio::test]
async fn sqs_autoscaler_scales_multiple_groups_independently() {
    define_topic!(
        WorkTopicA,
        SimpleMessage,
        TopologyBuilder::new("sqs-autoscale-a").dlq().build()
    );

    define_topic!(
        WorkTopicB,
        SimpleMessage,
        TopologyBuilder::new("sqs-autoscale-b").dlq().build()
    );

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopicA>().await;
    setup.declare::<WorkTopicB>().await;

    // Publish enough messages to both queues to trigger scale-up.
    for i in 0..5u32 {
        setup
            .publisher
            .publish::<WorkTopicA>(&SimpleMessage {
                id: format!("a-{i}"),
                content: "payload".into(),
            })
            .await
            .expect("publish A should succeed");
        setup
            .publisher
            .publish::<WorkTopicB>(&SimpleMessage {
                id: format!("b-{i}"),
                content: "payload".into(),
            })
            .await
            .expect("publish B should succeed");
    }

    // Give SQS a moment to reflect the counts.
    tokio::time::sleep(Duration::from_secs(5)).await;

    // Build a registry with two groups — one per topic.
    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());

    let (sticky_a, signal_a) = StickyHandler::new();
    let (sticky_b, signal_b) = StickyHandler::new();

    registry
        .register::<WorkTopicA, _>(
            SqsConsumerGroupConfig::new(1..=3).with_prefetch_count(1),
            {
                let h = sticky_a.clone();
                move || h.clone()
            },
            (),
        )
        .await
        .expect("register A should succeed");

    registry
        .register::<WorkTopicB, _>(
            SqsConsumerGroupConfig::new(1..=3).with_prefetch_count(1),
            {
                let h = sticky_b.clone();
                move || h.clone()
            },
            (),
        )
        .await
        .expect("register B should succeed");

    registry.start_all();

    let registry_arc = Arc::new(Mutex::new(registry));

    // Autoscaler with fast polling and no hysteresis/cooldown.
    let stats_provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let auto_config = AutoscalerConfig {
        poll_interval: Duration::from_millis(100),
        scale_up_multiplier: 0.5,
        scale_down_multiplier: 0.9,
        hysteresis_duration: Duration::ZERO,
        cooldown_duration: Duration::ZERO,
    };
    let mut autoscaler =
        SqsAutoscalerBackend::autoscaler(stats_provider, registry_arc.clone(), auto_config);
    let shutdown = CancellationToken::new();

    let s = shutdown.clone();
    let auto_handle = tokio::spawn(async move {
        autoscaler.run(s).await;
    });

    // Wait for both groups to scale above 1 consumer.
    let mut a_scaled = false;
    let mut b_scaled = false;

    for _ in 0..50 {
        let reg = registry_arc.lock().await;
        let a = reg
            .groups()
            .get(WorkTopicA::topology().queue())
            .map(|g| g.active_consumers())
            .unwrap_or(0);
        let b = reg
            .groups()
            .get(WorkTopicB::topology().queue())
            .map(|g| g.active_consumers())
            .unwrap_or(0);
        drop(reg);

        if a > 1 {
            a_scaled = true;
        }
        if b > 1 {
            b_scaled = true;
        }
        if a_scaled && b_scaled {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert!(a_scaled, "autoscaler should have scaled up group A");
    assert!(b_scaled, "autoscaler should have scaled up group B");

    // Unblock sticky handlers so all messages get acked before shutdown.
    signal_a.release();
    signal_b.release();

    shutdown.cancel();
    let _ = auto_handle.await;
    registry_arc.lock().await.shutdown_all().await;
}

// ---------------------------------------------------------------------------
// Error Handling Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn consumer_run_on_undeclared_queue_fails() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    // Do NOT declare topology — queue_registry is empty.

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let result = consumer
        .run::<WorkTopic, _>(
            handler,
            (),
            ConsumerOptions::<Sqs>::new().with_shutdown(shutdown),
        )
        .await;

    assert!(
        result.is_err(),
        "run should return Err for undeclared queue"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("no SQS queue URL registered"),
        "error should mention 'no SQS queue URL registered', got: {err_msg}"
    );
}

#[tokio::test]
async fn run_dlq_on_topic_without_dlq_fails() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<NoDlqTopic>().await;

    let handler = CountingHandler::new();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let result = consumer.run_dlq::<NoDlqTopic, _>(handler, ()).await;

    assert!(
        result.is_err(),
        "run_dlq should return Err for topic without DLQ"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("no DLQ configured") || err_msg.contains("DLQ"),
        "error should mention DLQ, got: {err_msg}"
    );
}

// ---------------------------------------------------------------------------
// Defer — no hold queues (visibility timeout 0 fallback)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn defer_without_hold_queues_redelivers() {
    struct DeferThenAck(Arc<AtomicU32>);

    impl MessageHandler<DeferNoHoldTopic> for DeferThenAck {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            let prev = self.0.fetch_add(1, Ordering::Relaxed);
            if prev == 0 {
                Outcome::Defer
            } else {
                Outcome::Ack
            }
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<DeferNoHoldTopic>().await;

    let msg = SimpleMessage {
        id: "defer-nohold".to_string(),
        content: "defer without hold queues".to_string(),
    };
    setup
        .publisher
        .publish::<DeferNoHoldTopic>(&msg)
        .await
        .expect("publish should succeed");

    let calls = Arc::new(AtomicU32::new(0));
    let handler = DeferThenAck(calls.clone());

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<DeferNoHoldTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(5)
                    .with_prefetch_count(1),
            )
            .await
    });

    // Defer (visibility timeout 0) → immediate redelivery → Ack
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if calls.load(Ordering::Relaxed) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("should receive deferred message redelivery within timeout");

    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "expected at least 2 calls (1 defer + 1 ack)"
    );
}

// ---------------------------------------------------------------------------
// Defer preserves retry count (SNS/SQS)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn defer_preserves_retry_count() {
    struct RetryThenDefer {
        calls: Arc<AtomicU32>,
        retry_counts: Arc<std::sync::Mutex<Vec<u32>>>,
    }

    impl MessageHandler<WorkTopic> for RetryThenDefer {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, meta: MessageMetadata, _: &()) -> Outcome {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            self.retry_counts.lock().unwrap().push(meta.retry_count);
            match call {
                0 => Outcome::Retry, // retry_count=0 → will become 1
                1 => Outcome::Defer, // retry_count=1 → should stay 1
                _ => Outcome::Ack,   // retry_count should still be 1
            }
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    let msg = SimpleMessage {
        id: "retry-defer".to_string(),
        content: "retry then defer".to_string(),
    };
    setup
        .publisher
        .publish::<WorkTopic>(&msg)
        .await
        .expect("publish should succeed");

    let calls = Arc::new(AtomicU32::new(0));
    let retry_counts: Arc<std::sync::Mutex<Vec<u32>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let handler = RetryThenDefer {
        calls: calls.clone(),
        retry_counts: retry_counts.clone(),
    };

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<WorkTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(5)
                    .with_prefetch_count(1),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if calls.load(Ordering::Relaxed) >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("should complete retry→defer→ack cycle within timeout");

    let counts = retry_counts.lock().unwrap().clone();
    assert_eq!(counts.len(), 3, "expected 3 deliveries, got {counts:?}");
    assert_eq!(counts[0], 0, "first delivery should have retry_count=0");
    assert_eq!(counts[1], 1, "after Retry, retry_count should be 1");
    assert_eq!(counts[2], 1, "after Defer, retry_count should still be 1");

    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");
}

// ---------------------------------------------------------------------------
// Sequenced consumer — defer redelivers (SNS/SQS)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sequenced_defer_redelivers() {
    struct SeqDeferThenAck {
        calls: Arc<AtomicU32>,
        acks: WaitableCounter,
    }

    impl MessageHandler<SeqSkipTopic> for SeqDeferThenAck {
        type Context = ();
        async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            let prev = self.calls.fetch_add(1, Ordering::Relaxed);
            if prev == 0 {
                Outcome::Defer
            } else {
                self.acks.increment();
                Outcome::Ack
            }
        }
    }

    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    let msg = OrderMessage {
        order_id: "SEQ-DEFER-1".to_string(),
        amount: 100,
    };
    setup
        .publisher
        .publish::<SeqSkipTopic>(&msg)
        .await
        .expect("publish should succeed");

    let calls = Arc::new(AtomicU32::new(0));
    let acks = WaitableCounter::new();
    let handler = SeqDeferThenAck {
        calls: calls.clone(),
        acks: acks.clone(),
    };

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqSkipTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_max_retries(5)
                    .with_prefetch_count(1),
            )
            .await
    });

    assert!(
        acks.wait_for(1, Duration::from_secs(30)).await,
        "timed out waiting for ack after sequenced defer"
    );

    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "expected at least 2 deliveries (1 defer + 1 ack)"
    );

    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");
}

// ---------------------------------------------------------------------------
// Pluggable Strategy Integration Tests
// ---------------------------------------------------------------------------

/// A custom strategy that scales up by 1 whenever there are any ready messages,
/// regardless of capacity or thresholds.
struct AlwaysScaleUpStrategy;

impl ScalingStrategy for AlwaysScaleUpStrategy {
    fn evaluate(&mut self, _group: &str, metrics: &ScalingMetrics) -> ScalingDecision {
        if metrics.messages_ready > 0 {
            ScalingDecision::ScaleUp(1)
        } else {
            ScalingDecision::Hold
        }
    }
}

/// Tests that a custom (non-Threshold) strategy works with the generic autoscaler.
///
/// We use prefetch=5, min=1, max=4. With 3 messages ready:
/// - `ThresholdStrategy` with default multiplier 2.0 would require >10 messages to scale up
///   (capacity = 1 * 5 = 5, threshold = 5 * 2.0 = 10).
/// - `AlwaysScaleUpStrategy` fires immediately on any ready message.
#[tokio::test]
async fn autoscaler_custom_strategy_with_sqs() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // Publish 8 messages. With prefetch=5 and 1 consumer, the consumer takes 5
    // in-flight, leaving 3 as messages_ready. This is below the default
    // ThresholdStrategy scale-up threshold (capacity=5, threshold=5*2.0=10),
    // but AlwaysScaleUpStrategy fires for any messages_ready > 0.
    for i in 1..=8 {
        setup
            .publisher
            .publish::<WorkTopic>(&SimpleMessage {
                id: format!("custom-{i}"),
                content: format!("message {i}"),
            })
            .await
            .expect("publish should succeed");
    }

    // Give SQS a moment to reflect the count.
    tokio::time::sleep(Duration::from_secs(5)).await;

    // Set up registry with prefetch=5 so threshold would be 10 (3 remaining < 10).
    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());

    let (sticky, sticky_signal) = StickyHandler::new();
    let config = SqsConsumerGroupConfig::new(1..=4).with_prefetch_count(5);

    registry
        .register::<WorkTopic, _>(
            config,
            {
                let h = sticky.clone();
                move || h.clone()
            },
            (),
        )
        .await
        .expect("register should succeed");

    registry.start_all();

    let registry_arc = Arc::new(Mutex::new(registry));

    // Build autoscaler with custom strategy — NO Stabilized wrapper.
    let stats_provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let backend = SqsAutoscalerBackend::new(stats_provider, registry_arc.clone());
    let mut autoscaler =
        Autoscaler::new(backend, AlwaysScaleUpStrategy, Duration::from_millis(200));

    let shutdown = CancellationToken::new();
    let s_clone = shutdown.clone();
    let auto_handle = tokio::spawn(async move {
        autoscaler.run(s_clone).await;
    });

    // Wait up to 20s for scale-up triggered by the custom strategy.
    let mut scaled_up = false;
    for _ in 0..100 {
        let reg = registry_arc.lock().await;
        let active = reg
            .groups()
            .values()
            .next()
            .expect("registry should have at least one group")
            .active_consumers();
        drop(reg);

        if active >= 2 {
            scaled_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert!(
        scaled_up,
        "custom strategy should have scaled up despite low message count"
    );

    // Cleanup
    sticky_signal.release();
    shutdown.cancel();
    let _ = auto_handle.await;
    registry_arc.lock().await.shutdown_all().await;
}

/// A strategy that always requests scale-up by 2 at once when there are ready messages.
struct ScaleByTwoStrategy;

impl ScalingStrategy for ScaleByTwoStrategy {
    fn evaluate(&mut self, _group: &str, metrics: &ScalingMetrics) -> ScalingDecision {
        if metrics.messages_ready > 0 {
            ScalingDecision::ScaleUp(2)
        } else {
            ScalingDecision::Hold
        }
    }
}

/// Tests that `ScaleUp(2)` actually adds 2 consumers at once, so after the
/// first scaling action we go from 1 (initial) to 3 consumers.
#[tokio::test]
async fn autoscaler_scale_magnitude_with_sqs() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<WorkTopic>().await;

    // Publish 10 messages.
    for i in 1..=10 {
        setup
            .publisher
            .publish::<WorkTopic>(&SimpleMessage {
                id: format!("scale2-{i}"),
                content: format!("message {i}"),
            })
            .await
            .expect("publish should succeed");
    }

    // Give SQS a moment to reflect the count.
    tokio::time::sleep(Duration::from_secs(5)).await;

    // Set up registry: min=1, max=5, prefetch=5. Starts with 1 consumer.
    let mut registry = SqsConsumerGroupRegistry::new(setup.sns_client.clone());

    let (sticky, sticky_signal) = StickyHandler::new();
    let config = SqsConsumerGroupConfig::new(1..=5).with_prefetch_count(5);

    registry
        .register::<WorkTopic, _>(
            config,
            {
                let h = sticky.clone();
                move || h.clone()
            },
            (),
        )
        .await
        .expect("register should succeed");

    registry.start_all();

    let registry_arc = Arc::new(Mutex::new(registry));

    // Build autoscaler with ScaleByTwoStrategy — NO Stabilized wrapper.
    let stats_provider =
        SqsQueueStatsProvider::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let backend = SqsAutoscalerBackend::new(stats_provider, registry_arc.clone());
    let mut autoscaler = Autoscaler::new(backend, ScaleByTwoStrategy, Duration::from_millis(200));

    let shutdown = CancellationToken::new();
    let s_clone = shutdown.clone();
    let auto_handle = tokio::spawn(async move {
        autoscaler.run(s_clone).await;
    });

    // Wait up to 20s for 3 active consumers (1 initial + 2 from ScaleUp(2)).
    let mut reached_three = false;
    for _ in 0..100 {
        let reg = registry_arc.lock().await;
        let active = reg
            .groups()
            .values()
            .next()
            .expect("registry should have at least one group")
            .active_consumers();
        drop(reg);

        if active >= 3 {
            reached_three = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert!(
        reached_three,
        "ScaleUp(2) should have brought active consumers from 1 to at least 3"
    );

    // Cleanup
    sticky_signal.release();
    shutdown.cancel();
    let _ = auto_handle.await;
    registry_arc.lock().await.shutdown_all().await;
}

// ---------------------------------------------------------------------------
// Retry exhaustion on the sequenced path
// ---------------------------------------------------------------------------

define_sequenced_topic!(
    SeqForgedCountTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-forged")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(1))
        .dlq()
        .build()
);

define_sequenced_topic!(
    SeqForgedCountFailAllTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-forged-fa")
        .sequenced(SequenceFailure::FailAll)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(1))
        .dlq()
        .build()
);

/// Retries amount 1 forever; acks anything else.
#[derive(Clone)]
struct RetryFirstHandler {
    poison_calls: Arc<AtomicU32>,
    later_handled: Arc<AtomicU32>,
}

impl<T: Topic<Message = OrderMessage>> MessageHandler<T> for RetryFirstHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        if msg.amount == 1 {
            self.poison_calls.fetch_add(1, Ordering::SeqCst);
            Outcome::Retry
        } else {
            self.later_handled.fetch_add(1, Ordering::SeqCst);
            Outcome::Ack
        }
    }
}

/// Sends amount 1 (optionally with a forged `x-retry-count="0"`) and then
/// amount 2 for key "K" straight to the shard queue, runs `max_retries(2)`, and
/// returns `(poison_calls, later_handled, elapsed_until_settled)`.
async fn run_retry_exhaustion<T>(
    shard: &str,
    forged: bool,
    wait_for_later: bool,
) -> (u32, u32, Duration)
where
    T: SequencedTopic + Topic<Message = OrderMessage>,
{
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<T>().await;

    let sqs = broker.sqs_client().await;
    let shard_url = setup
        .queue_registry()
        .get(shard)
        .await
        .expect("shard queue should be registered after declare");

    for (amount, with_attr) in [(1u64, forged), (2, false)] {
        let body = serde_json::to_string(&OrderMessage {
            order_id: "K".into(),
            amount,
        })
        .expect("serialize");
        let mut req = sqs
            .send_message()
            .queue_url(&shard_url)
            .message_body(body)
            .message_group_id("K")
            .message_deduplication_id(format!("exhaust-{amount}"));
        if with_attr {
            req = req.message_attributes(
                "x-retry-count",
                MessageAttributeValue::builder()
                    .data_type("String")
                    .string_value("0")
                    .build()
                    .expect("attribute"),
            );
        }
        req.send().await.expect("send to FIFO shard");
    }

    let handler = RetryFirstHandler {
        poison_calls: Arc::new(AtomicU32::new(0)),
        later_handled: Arc::new(AtomicU32::new(0)),
    };
    let poison_calls = handler.poison_calls.clone();
    let later_handled = handler.later_handled.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let started = Instant::now();
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<T, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10)
                    .with_max_retries(2),
            )
            .await
    });

    let deadline = started + Duration::from_secs(60);
    if wait_for_later {
        while later_handled.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    } else {
        tokio::time::sleep(Duration::from_secs(20)).await;
    }
    let elapsed = started.elapsed();
    // Past the 30 s visibility timeout a duplicate would show up.
    tokio::time::sleep(Duration::from_secs(2)).await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    (
        poison_calls.load(Ordering::SeqCst),
        later_handled.load(Ordering::SeqCst),
        elapsed,
    )
}

/// A sender-supplied `x-retry-count` must not steer the sequenced retry
/// budget, and the message after an exhausted one must be handled once and
/// promptly rather than after its visibility timeout.
#[tokio::test]
async fn sequenced_ignores_forged_retry_count_attribute() {
    let (poison, later, elapsed) =
        run_retry_exhaustion::<SeqForgedCountTopic>("sqs-seq-forged-seq-0", true, true).await;
    assert_eq!(
        poison, 3,
        "max_retries(2) allows exactly three handler attempts"
    );
    assert_eq!(later, 1, "the later message must be handled exactly once");
    assert!(
        elapsed < Duration::from_secs(15),
        "later message took {elapsed:?}; it waited out a visibility timeout"
    );
}

/// Same without forgery: exhausting the retry budget must release the key.
#[tokio::test]
async fn sequenced_exhausted_retry_releases_the_key() {
    let (poison, later, elapsed) =
        run_retry_exhaustion::<SeqForgedCountTopic>("sqs-seq-forged-seq-0", false, true).await;
    assert_eq!(poison, 3);
    assert_eq!(later, 1, "the later message must be handled exactly once");
    assert!(
        elapsed < Duration::from_secs(15),
        "later message took {elapsed:?}; it waited out a visibility timeout"
    );
}

/// FailAll: the exhausted message poisons the key and the later one is
/// cascade-rejected without reaching the handler.
#[tokio::test]
async fn sequenced_failall_exhausted_retry_cascades_to_later_message() {
    let (poison, later, _) =
        run_retry_exhaustion::<SeqForgedCountFailAllTopic>("sqs-seq-forged-fa-seq-0", false, false)
            .await;
    assert_eq!(poison, 3);
    assert_eq!(later, 0, "a poisoned key must not handle later messages");
}

define_sequenced_topic!(
    SeqBufferedRedeliveryTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-bufdup")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

/// Retries amount 1 once, then acks it; acks everything else. Records the
/// order of handler starts and whether two handlers ever overlapped.
#[derive(Clone)]
struct RetryOnceHandler {
    starts: Arc<Mutex<Vec<u64>>>,
    active: Arc<AtomicU32>,
    overlapped: Arc<AtomicU32>,
}

impl MessageHandler<SeqBufferedRedeliveryTopic> for RetryOnceHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        if self.active.fetch_add(1, Ordering::SeqCst) > 0 {
            self.overlapped.fetch_add(1, Ordering::SeqCst);
        }
        let attempt = {
            let mut starts = self.starts.lock().await;
            starts.push(msg.amount);
            starts.iter().filter(|a| **a == msg.amount).count()
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        if msg.amount == 1 && attempt == 1 {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    }
}

/// A message buffered while its key awaits an earlier message's retry has its
/// own visibility expire (here before the first heartbeat) and is redelivered.
/// It must not be mistaken for the
/// returning retry nor buffered twice: every message is handled once (the first
/// twice by design), in order, with no overlap.
#[tokio::test]
async fn sequenced_buffered_redelivery_is_not_mistaken_for_the_retry() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqBufferedRedeliveryTopic>().await;

    let sqs = broker.sqs_client().await;
    let shard_url = setup
        .queue_registry()
        .get("sqs-seq-bufdup-seq-0")
        .await
        .expect("shard queue should be registered after declare");
    let handler = RetryOnceHandler {
        starts: Arc::new(Mutex::new(Vec::new())),
        active: Arc::new(AtomicU32::new(0)),
        overlapped: Arc::new(AtomicU32::new(0)),
    };
    let starts = handler.starts.clone();
    let overlapped = handler.overlapped.clone();

    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqBufferedRedeliveryTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10)
                    .with_max_retries(5),
            )
            .await
    });

    // The consumer has read the queue's 30 s default and heartbeats every 15 s;
    // the shorter timeout takes hold after that, so the buffered message lapses
    // as if a heartbeat had been missed.
    tokio::time::sleep(Duration::from_secs(2)).await;
    set_visibility_timeout(&broker, &setup, "sqs-seq-bufdup-seq-0", 3).await;
    send_to_shard(&sqs, &shard_url, "bufdup", &[1, 2]).await;

    let deadline = Instant::now() + Duration::from_secs(60);
    while starts.lock().await.len() < 3 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Long enough for any stale duplicate to surface.
    tokio::time::sleep(Duration::from_secs(8)).await;

    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();

    assert_eq!(*starts.lock().await, vec![1, 1, 2]);
    assert_eq!(overlapped.load(Ordering::SeqCst), 0, "handlers overlapped");
}

define_sequenced_topic!(
    SeqBufferedHeldTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-bufhold")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(8))
        .dlq()
        .build()
);

async fn send_to_shard(sqs: &aws_sdk_sqs::Client, url: &str, tag: &str, amounts: &[u64]) {
    for amount in amounts {
        let body = serde_json::to_string(&OrderMessage {
            order_id: "K".into(),
            amount: *amount,
        })
        .expect("serialize");
        sqs.send_message()
            .queue_url(url)
            .message_body(body)
            .message_group_id("K")
            .message_deduplication_id(format!("{tag}-{amount}"))
            .send()
            .await
            .expect("send to FIFO shard");
    }
}

/// Receives until a message with `amount` arrives, returning its
/// `ApproximateReceiveCount`. Deletes every other message it gets, which also
/// unlocks the group.
async fn receive_count_of(sqs: &aws_sdk_sqs::Client, url: &str, amount: u64) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let got = sqs
            .receive_message()
            .queue_url(url)
            .max_number_of_messages(10)
            .wait_time_seconds(2)
            .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
            .send()
            .await
            .expect("receive");
        for msg in got.messages() {
            let body: OrderMessage =
                serde_json::from_str(msg.body().expect("body")).expect("deserialize");
            if body.amount == amount {
                return msg
                    .attributes()
                    .and_then(|a| a.get(&MessageSystemAttributeName::ApproximateReceiveCount))
                    .and_then(|v| v.parse().ok())
                    .expect("receive count");
            }
            sqs.delete_message()
                .queue_url(url)
                .receipt_handle(msg.receipt_handle().expect("handle"))
                .send()
                .await
                .expect("delete");
        }
    }
    panic!("message {amount} never came back");
}

/// A message buffered behind a key that waits 8 s for a retry outlasts the
/// queue's 3 s visibility timeout twice over. Nothing may redeliver it while
/// it waits: its receive count stays at the consumer's own receive plus the
/// one this test makes once the consumer has stopped.
#[tokio::test]
async fn sequenced_buffered_message_keeps_its_receive_count_while_its_key_waits() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqBufferedHeldTopic>().await;

    let sqs = broker.sqs_client().await;
    let shard_url = set_visibility_timeout(&broker, &setup, "sqs-seq-bufhold-seq-0", 3).await;
    send_to_shard(&sqs, &shard_url, "bufhold", &[1, 2]).await;

    let handler = RetryFirstHandler {
        poison_calls: Arc::new(AtomicU32::new(0)),
        later_handled: Arc::new(AtomicU32::new(0)),
    };
    let later_handled = handler.later_handled.clone();
    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqBufferedHeldTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10)
                    .with_max_retries(5),
            )
            .await
    });

    // Past two visibility timeouts, before the retry returns at 8 s.
    tokio::time::sleep(Duration::from_secs(7)).await;
    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();
    assert_eq!(
        later_handled.load(Ordering::SeqCst),
        0,
        "the buffered message must wait for its key"
    );

    // LocalStack lets the long poll that shutdown abandoned pick up the
    // released message, which adds one receive. Redelivery while it waited
    // would add two more, one per elapsed timeout.
    let count = receive_count_of(&sqs, &shard_url, 2).await;
    assert!((2..=3).contains(&count), "receive count was {count}");
}

define_sequenced_topic!(
    SeqBufferedReleaseTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-bufrel")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

/// Holds amount 1 until released, then acks; acks everything else at once.
#[derive(Clone)]
struct GateFirstHandler {
    release: Arc<tokio::sync::Semaphore>,
    started: Arc<Notify>,
}

impl MessageHandler<SeqBufferedReleaseTopic> for GateFirstHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        if msg.amount == 1 {
            self.started.notify_one();
            let _ = self.release.acquire().await;
        }
        Outcome::Ack
    }
}

/// Shutdown releases a buffered message that the heartbeat had been extending
/// (a 6 s timeout beats every 3 s), and nothing hides it again afterwards.
#[tokio::test]
async fn sequenced_shutdown_releases_buffered_messages_and_stops_extending() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqBufferedReleaseTopic>().await;

    let sqs = broker.sqs_client().await;
    let shard_url = set_visibility_timeout(&broker, &setup, "sqs-seq-bufrel-seq-0", 6).await;
    send_to_shard(&sqs, &shard_url, "bufrel", &[1, 2]).await;

    let handler = GateFirstHandler {
        release: Arc::new(tokio::sync::Semaphore::new(0)),
        started: Arc::new(Notify::new()),
    };
    let release = handler.release.clone();
    let started = handler.started.clone();
    let shutdown = CancellationToken::new();
    let sc = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run_fifo::<SeqBufferedReleaseTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(sc)
                    .with_prefetch_count(10)
                    .with_max_retries(5),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(30), started.notified())
        .await
        .expect("first message reaches the handler");
    // Past the first heartbeat (3 s), so the buffered message has been extended.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(queue_counts(&sqs, &shard_url).await, (0, 2));

    shutdown.cancel();
    release.add_permits(1);
    handle.await.expect("consumer task should not panic").ok();

    // The first message is acked and the buffered one is released. A long poll
    // abandoned by shutdown can still hide it for one visibility timeout.
    let counts = wait_for_queue_counts(&sqs, &shard_url, Duration::from_secs(15), |v, nv| {
        v == 1 && nv == 0
    })
    .await;
    assert_eq!(counts, (1, 0));
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(queue_counts(&sqs, &shard_url).await, (1, 0));
}

// ---------------------------------------------------------------------------
// run_fifo_until_timeout — drain semantics for sequenced topics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn run_fifo_until_timeout_clean_drain() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    for i in 0..5u64 {
        setup
            .publisher
            .publish::<SeqSkipTopic>(&OrderMessage {
                order_id: "A".into(),
                amount: i,
            })
            .await
            .expect("publish should succeed");
    }

    let counter = WaitableCounter::new();
    let counter_clone = counter.clone();

    #[derive(Clone)]
    struct CountSeqHandler(WaitableCounter);
    impl MessageHandler<SeqSkipTopic> for CountSeqHandler {
        type Context = ();
        async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.0.increment();
            Outcome::Ack
        }
    }

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());

    // Signal fires once all 5 messages have been acked, plus a brief grace
    // period to let the shard finish its ack round trip.
    let signal = async move {
        let _ = counter_clone.wait_for(5, Duration::from_secs(60)).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    let outcome = consumer
        .run_fifo_until_timeout::<SeqSkipTopic, _, _>(
            CountSeqHandler(counter.clone()),
            (),
            ConsumerOptions::<Sqs>::new().with_max_retries(3),
            signal,
            Duration::from_secs(10),
        )
        .await;

    assert!(
        outcome.is_clean(),
        "expected clean outcome, got {outcome:?}"
    );
    assert_eq!(counter.get(), 5);
}

#[tokio::test]
async fn run_fifo_until_timeout_observes_handler_panic() {
    // SQS catches handler panics at the `spawn_handler_keyed` oneshot
    // boundary and maps them to `Outcome::Retry`, matching every other
    // backend. The panic never escapes the consume loop, so the harness
    // sees a clean shutdown when the signal fires: no panics, no errors,
    // no timeout.
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    setup
        .publisher
        .publish::<SeqSkipTopic>(&OrderMessage {
            order_id: "A".into(),
            amount: 0,
        })
        .await
        .expect("publish should succeed");

    #[derive(Clone)]
    struct PanicHandler;
    impl MessageHandler<SeqSkipTopic> for PanicHandler {
        type Context = ();
        async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            panic!("intentional test panic");
        }
    }

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    // Generous signal — give the message time to arrive and trigger the panic.
    let signal = tokio::time::sleep(Duration::from_secs(30));

    let outcome = consumer
        .run_fifo_until_timeout::<SeqSkipTopic, _, _>(
            PanicHandler,
            (),
            ConsumerOptions::<Sqs>::new().with_max_retries(0),
            signal,
            Duration::from_secs(10),
        )
        .await;

    // SQS catches handler panics at the `spawn_handler_keyed` oneshot
    // boundary and maps them to `Outcome::Retry` — the panic never escapes
    // the consume loop. So the harness sees a clean shutdown when the
    // signal fires: no panics, no errors, no timeout.
    assert!(
        !outcome.timed_out,
        "harness must not hang on handler panics; got {outcome:?}"
    );
    assert_eq!(
        outcome.panics, 0,
        "handler panics are absorbed at the shard boundary; got {outcome:?}"
    );
    assert_eq!(
        outcome.errors, 0,
        "handler panics are absorbed at the shard boundary; got {outcome:?}"
    );
}

#[tokio::test]
async fn run_fifo_until_timeout_flags_timeout_when_drain_overruns() {
    // The SQS FIFO consume loop processes messages sequentially: it awaits the
    // handler future for each message before moving to the next. A handler
    // currently in-flight when shutdown fires keeps running until it completes.
    // With a slow handler (60 s sleep) and a short drain budget (500 ms), the
    // timeout fires before the shard finishes, the JoinSet aborts surviving
    // shards, and `timed_out` is set to true.
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqSkipTopic>().await;

    setup
        .publisher
        .publish::<SeqSkipTopic>(&OrderMessage {
            order_id: "A".into(),
            amount: 0,
        })
        .await
        .expect("publish should succeed");

    // Use a counter so the signal only fires once the handler is in-flight,
    // avoiding a race where the signal fires before the message is delivered.
    let started = WaitableCounter::new();
    let started_clone = started.clone();

    #[derive(Clone)]
    struct SlowSeqHandler(WaitableCounter);
    impl MessageHandler<SeqSkipTopic> for SlowSeqHandler {
        type Context = ();
        async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.0.increment();
            // Block well beyond drain timeout.
            tokio::time::sleep(Duration::from_secs(60)).await;
            Outcome::Ack
        }
    }

    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    // Disable handler timeout so the 60 s sleep is not interrupted before the
    // drain budget expires.
    let opts = ConsumerOptions::<Sqs>::new()
        .with_max_retries(1)
        .without_handler_timeout();

    // Signal fires only once the handler is confirmed in-flight; drain budget
    // is much shorter than the handler sleep.
    let signal = async move {
        started_clone.wait_for(1, Duration::from_secs(60)).await;
        // Small gap to ensure the handler is past its counter increment and
        // blocked in the sleep before shutdown fires.
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let drain = Duration::from_millis(500);

    let outcome = consumer
        .run_fifo_until_timeout::<SeqSkipTopic, _, _>(
            SlowSeqHandler(started),
            (),
            opts,
            signal,
            drain,
        )
        .await;

    // STRICT — handler ignores shutdown, drain budget runs out, shard aborted.
    assert!(outcome.timed_out, "expected timed_out, got {outcome:?}");
    assert_eq!(outcome.exit_code(), 3);
}

// ===========================================================================
// SBE codec — string transports refuse binary frames
// ===========================================================================

#[cfg(feature = "sbe")]
mod sbe_codec {
    use super::*;
    use shove::{SbeCodec, SbeFrame, SbeHeader, SbeMessage};

    struct SbeOrder;
    impl SbeMessage for SbeOrder {
        const SCHEMA_ID: u16 = 42;
        const TEMPLATE_ID: u16 = 7;
    }

    define_topic!(
        SbeTopic,
        SbeFrame<SbeOrder>,
        TopologyBuilder::new("sqs-sbe").build(),
        codec = SbeCodec
    );

    /// Every byte of this frame is valid UTF-8, so the rejection below proves
    /// the codec refuses string transports outright rather than relying on
    /// UTF-8 validation.
    fn utf8_valid_frame() -> SbeFrame<SbeOrder> {
        let header = SbeHeader {
            block_length: 16,
            template_id: SbeOrder::TEMPLATE_ID,
            schema_id: SbeOrder::SCHEMA_ID,
            version: 1,
        };
        let mut buf = header.to_bytes(SbeOrder::BYTE_ORDER).to_vec();
        buf.extend_from_slice(&65u64.to_le_bytes());
        buf.extend_from_slice(&66u64.to_le_bytes());
        assert!(std::str::from_utf8(&buf).is_ok());
        SbeFrame::new(buf).expect("valid frame")
    }

    #[tokio::test]
    async fn sbe_publish_is_rejected_on_string_transport() {
        let tb = TestBroker::start().await;
        let setup = TestSetup::new(&tb).await;
        setup.broker.topology().declare::<SbeTopic>().await.unwrap();

        let err = setup
            .publisher
            .publish::<SbeTopic>(&utf8_valid_frame())
            .await
            .expect_err("SBE publish to SNS/SQS must fail");
        match err {
            shove::ShoveError::Codec { codec, .. } => assert_eq!(codec, "sbe"),
            other => panic!("expected Codec error, got {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Receive sizing: a consumer never holds more messages than it can dispatch
// ---------------------------------------------------------------------------

define_topic!(
    FreeSlotsTopic,
    SimpleMessage,
    TopologyBuilder::new("sqs-free-slots").build()
);

/// Records how often each message id is handled, sleeping `delay` per message.
#[derive(Clone)]
struct DeliveryCountingHandler {
    delay: Duration,
    seen: Arc<std::sync::Mutex<HashMap<String, u32>>>,
    handled: WaitableCounter,
}

impl DeliveryCountingHandler {
    fn new(delay: Duration) -> Self {
        Self {
            delay,
            seen: Arc::new(std::sync::Mutex::new(HashMap::new())),
            handled: WaitableCounter::new(),
        }
    }

    fn deliveries(&self) -> HashMap<String, u32> {
        self.seen.lock().unwrap().clone()
    }
}

impl MessageHandler<FreeSlotsTopic> for DeliveryCountingHandler {
    type Context = ();
    async fn handle(&self, msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        *self.seen.lock().unwrap().entry(msg.id).or_insert(0) += 1;
        tokio::time::sleep(self.delay).await;
        self.handled.increment();
        Outcome::Ack
    }
}

async fn publish_free_slots_messages(setup: &TestSetup, n: u32) {
    for i in 0..n {
        let msg = SimpleMessage {
            id: format!("free-slots-{i}"),
            content: "payload".to_string(),
        };
        setup
            .publisher
            .publish::<FreeSlotsTopic>(&msg)
            .await
            .expect("publish should succeed");
    }
}

async fn set_visibility_timeout(
    broker: &TestBroker,
    setup: &TestSetup,
    queue: &str,
    seconds: u32,
) -> String {
    let url = setup
        .queue_registry()
        .get(queue)
        .await
        .expect("queue URL should be registered");
    broker
        .sqs_client()
        .await
        .set_queue_attributes()
        .queue_url(&url)
        .attributes(QueueAttributeName::VisibilityTimeout, seconds.to_string())
        .send()
        .await
        .expect("setting the visibility timeout should succeed");
    url
}

/// Samples `ApproximateNumberOfMessagesNotVisible` until `stop` is cancelled
/// and returns the maximum observed.
fn sample_not_visible(
    sqs: aws_sdk_sqs::Client,
    queue_url: String,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<u32> {
    tokio::spawn(async move {
        let mut max = 0u32;
        while !stop.is_cancelled() {
            let attrs = sqs
                .get_queue_attributes()
                .queue_url(&queue_url)
                .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
                .send()
                .await
                .expect("GetQueueAttributes should succeed");
            let not_visible = attrs
                .attributes()
                .and_then(|a| a.get(&QueueAttributeName::ApproximateNumberOfMessagesNotVisible))
                .and_then(|v| v.parse::<u32>().ok())
                .expect("NotVisible attribute should be a number");
            max = max.max(not_visible);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        max
    })
}

#[tokio::test]
async fn serial_group_handles_each_message_exactly_once_with_short_visibility() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    set_visibility_timeout(&broker, &setup, "sqs-free-slots", 4).await;
    publish_free_slots_messages(&setup, 10).await;

    let handler = DeliveryCountingHandler::new(Duration::from_millis(1500));
    let template = handler.clone();
    let mut group = SqsConsumerGroup::new::<FreeSlotsTopic, DeliveryCountingHandler>(
        "free-slots-group",
        "sqs-free-slots",
        SqsConsumerGroupConfig::new(2..=2),
        setup.sns_client.clone(),
        setup.queue_registry().clone(),
        CancellationToken::new(),
        move || template.clone(),
        (),
    );
    group.start();

    let all_handled = handler.handled.wait_for(10, Duration::from_secs(60)).await;
    // Redeliveries of messages still held by a consumer surface after the visibility timeout.
    tokio::time::sleep(Duration::from_secs(6)).await;
    group.shutdown().await;

    assert!(all_handled, "all 10 messages should be handled");
    let deliveries = handler.deliveries();
    assert_eq!(deliveries.len(), 10, "every message id should be seen");
    let duplicated: Vec<_> = deliveries.iter().filter(|(_, n)| **n != 1).collect();
    assert!(
        duplicated.is_empty(),
        "messages handled more than once: {duplicated:?}"
    );
}

#[tokio::test]
async fn serial_consumer_holds_at_most_one_message() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    let url = set_visibility_timeout(&broker, &setup, "sqs-free-slots", 60).await;
    publish_free_slots_messages(&setup, 10).await;

    let stop = CancellationToken::new();
    let sampler = sample_not_visible(broker.sqs_client().await, url, stop.clone());

    let handler = DeliveryCountingHandler::new(Duration::from_millis(500));
    let handler_clone = handler.clone();
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<FreeSlotsTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown_clone)
                    .with_prefetch_count(1),
            )
            .await
    });

    let all_handled = handler.handled.wait_for(10, Duration::from_secs(60)).await;
    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();
    stop.cancel();
    let max_not_visible = sampler.await.expect("sampler should not panic");

    assert!(all_handled, "all 10 messages should be handled");
    assert!(
        max_not_visible <= 1,
        "a serial consumer held {max_not_visible} messages at once"
    );
}

#[tokio::test]
async fn concurrent_consumer_holds_at_most_prefetch_messages() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    let url = set_visibility_timeout(&broker, &setup, "sqs-free-slots", 60).await;
    publish_free_slots_messages(&setup, 10).await;

    let stop = CancellationToken::new();
    let sampler = sample_not_visible(broker.sqs_client().await, url, stop.clone());

    let handler = DeliveryCountingHandler::new(Duration::from_millis(1500));
    let handler_clone = handler.clone();
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let handle = tokio::spawn(async move {
        consumer
            .run::<FreeSlotsTopic, _>(
                handler_clone,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown_clone)
                    .with_prefetch_count(4),
            )
            .await
    });

    let all_handled = handler.handled.wait_for(10, Duration::from_secs(60)).await;
    shutdown.cancel();
    handle.await.expect("consumer task should not panic").ok();
    stop.cancel();
    let max_not_visible = sampler.await.expect("sampler should not panic");

    assert!(all_handled, "all 10 messages should be handled");
    assert!(
        max_not_visible <= 4,
        "a prefetch-4 consumer held {max_not_visible} messages at once"
    );
}

// ---------------------------------------------------------------------------
// Settlement on completion: a finished handler is settled without waiting for
// handlers that were received before it
// ---------------------------------------------------------------------------

/// The first `block_first` calls wait for a permit from `release`; call index
/// `retry_call` returns `Retry`; every other call returns `Ack` at once.
#[derive(Clone)]
struct GatedHandler {
    block_first: u32,
    retry_call: Option<u32>,
    release: Arc<tokio::sync::Semaphore>,
    calls: Arc<AtomicU32>,
    seen: Arc<std::sync::Mutex<HashMap<String, u32>>>,
    blocked_ids: Arc<std::sync::Mutex<Vec<String>>>,
    /// Incremented when a call returns without having blocked.
    fast_done: WaitableCounter,
}

impl GatedHandler {
    fn new(block_first: u32, retry_call: Option<u32>) -> Self {
        Self {
            block_first,
            retry_call,
            release: Arc::new(tokio::sync::Semaphore::new(0)),
            calls: Arc::new(AtomicU32::new(0)),
            seen: Arc::new(std::sync::Mutex::new(HashMap::new())),
            blocked_ids: Arc::new(std::sync::Mutex::new(Vec::new())),
            fast_done: WaitableCounter::new(),
        }
    }

    fn deliveries(&self) -> HashMap<String, u32> {
        self.seen.lock().unwrap().clone()
    }
}

impl MessageHandler<FreeSlotsTopic> for GatedHandler {
    type Context = ();
    async fn handle(&self, msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        *self.seen.lock().unwrap().entry(msg.id.clone()).or_insert(0) += 1;
        if call < self.block_first {
            self.blocked_ids.lock().unwrap().push(msg.id);
            self.release
                .acquire()
                .await
                .expect("semaphore open")
                .forget();
            return Outcome::Ack;
        }
        let outcome = if self.retry_call == Some(call) {
            Outcome::Retry
        } else {
            Outcome::Ack
        };
        self.fast_done.increment();
        outcome
    }
}

fn spawn_gated_consumer(
    setup: &TestSetup,
    handler: GatedHandler,
    shutdown: CancellationToken,
    prefetch: u16,
) -> tokio::task::JoinHandle<Result<(), ShoveError>> {
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    tokio::spawn(async move {
        consumer
            .run::<FreeSlotsTopic, _>(
                handler,
                (),
                ConsumerOptions::<Sqs>::new()
                    .with_shutdown(shutdown)
                    .with_prefetch_count(prefetch),
            )
            .await
    })
}

/// Returns (visible, not visible) approximate message counts.
async fn queue_counts(sqs: &aws_sdk_sqs::Client, queue_url: &str) -> (u32, u32) {
    let attrs = sqs
        .get_queue_attributes()
        .queue_url(queue_url)
        .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
        .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
        .send()
        .await
        .expect("GetQueueAttributes should succeed");
    let read = |name: QueueAttributeName| {
        attrs
            .attributes()
            .and_then(|a| a.get(&name))
            .and_then(|v| v.parse::<u32>().ok())
            .expect("queue attribute should be a number")
    };
    (
        read(QueueAttributeName::ApproximateNumberOfMessages),
        read(QueueAttributeName::ApproximateNumberOfMessagesNotVisible),
    )
}

/// Polls until `pred(visible, not_visible)` holds or `timeout` elapses.
async fn wait_for_queue_counts(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    timeout: Duration,
    pred: impl Fn(u32, u32) -> bool,
) -> (u32, u32) {
    let deadline = Instant::now() + timeout;
    loop {
        let counts = queue_counts(sqs, queue_url).await;
        if pred(counts.0, counts.1) || Instant::now() >= deadline {
            return counts;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn completed_handler_frees_its_slot_behind_a_blocked_earlier_handler() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    set_visibility_timeout(&broker, &setup, "sqs-free-slots", 60).await;
    publish_free_slots_messages(&setup, 8).await;

    let handler = GatedHandler::new(1, None);
    let shutdown = CancellationToken::new();
    let handle = spawn_gated_consumer(&setup, handler.clone(), shutdown.clone(), 4);

    // 3 fast messages fit beside the blocked one; reaching 7 means slots were reused.
    let progressed = handler.fast_done.wait_for(7, Duration::from_secs(30)).await;
    let calls_while_blocked = handler.calls.load(Ordering::SeqCst);

    handler.release.add_permits(1);
    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    assert!(
        progressed,
        "only {} fast messages handled while the first handler was blocked ({calls_while_blocked} calls)",
        handler.fast_done.get()
    );
}

#[tokio::test]
async fn completed_handler_is_deleted_while_an_earlier_handler_is_blocked() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    let url = set_visibility_timeout(&broker, &setup, "sqs-free-slots", 60).await;
    publish_free_slots_messages(&setup, 4).await;

    let handler = GatedHandler::new(1, None);
    let shutdown = CancellationToken::new();
    let handle = spawn_gated_consumer(&setup, handler.clone(), shutdown.clone(), 4);

    let all_fast_done = handler.fast_done.wait_for(3, Duration::from_secs(30)).await;
    let sqs = broker.sqs_client().await;
    let counts = wait_for_queue_counts(&sqs, &url, Duration::from_secs(10), |_, nv| nv <= 1).await;

    handler.release.add_permits(1);
    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    assert!(all_fast_done, "the 3 fast handlers should complete");
    assert_eq!(
        counts,
        (0, 1),
        "only the blocked message should remain undeleted"
    );
}

#[tokio::test]
async fn completed_handlers_are_not_redelivered_while_an_earlier_handler_outlasts_visibility() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    set_visibility_timeout(&broker, &setup, "sqs-free-slots", 4).await;
    publish_free_slots_messages(&setup, 4).await;

    let handler = GatedHandler::new(1, None);
    let shutdown_a = CancellationToken::new();
    let handle_a = spawn_gated_consumer(&setup, handler.clone(), shutdown_a.clone(), 4);
    let all_fast_done = handler.fast_done.wait_for(3, Duration::from_secs(30)).await;

    // A second consumer receives whatever the first one leaves visible.
    let shutdown_b = CancellationToken::new();
    let handle_b = spawn_gated_consumer(&setup, handler.clone(), shutdown_b.clone(), 4);
    tokio::time::sleep(Duration::from_secs(10)).await;
    let deliveries = handler.deliveries();
    let blocked = handler.blocked_ids.lock().unwrap().clone();

    handler.release.add_permits(1);
    shutdown_a.cancel();
    shutdown_b.cancel();
    handle_a.await.expect("consumer A should not panic").ok();
    handle_b.await.expect("consumer B should not panic").ok();

    assert!(all_fast_done, "the 3 fast handlers should complete");
    let duplicated: Vec<_> = deliveries
        .iter()
        .filter(|(id, n)| !blocked.contains(*id) && **n != 1)
        .collect();
    assert_eq!(deliveries.len(), 4, "every message id should be seen");
    assert!(
        duplicated.is_empty(),
        "handled messages delivered more than once: {duplicated:?}"
    );
}

#[tokio::test]
async fn retry_behind_a_blocked_handler_is_routed_promptly() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    set_visibility_timeout(&broker, &setup, "sqs-free-slots", 60).await;
    publish_free_slots_messages(&setup, 4).await;

    // Call 0 blocks, call 1 returns Retry; the re-sent message is handled again.
    let handler = GatedHandler::new(1, Some(1));
    let shutdown = CancellationToken::new();
    let handle = spawn_gated_consumer(&setup, handler.clone(), shutdown.clone(), 4);

    // 3 fast calls plus the re-delivery of the retried message.
    let redelivered = handler.fast_done.wait_for(4, Duration::from_secs(30)).await;
    let deliveries = handler.deliveries();

    handler.release.add_permits(1);
    shutdown.cancel();
    handle
        .await
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    assert!(
        redelivered && deliveries.values().any(|n| *n >= 2),
        "the retried message was not redelivered while the first handler was blocked: {deliveries:?}"
    );
}

#[tokio::test]
async fn shutdown_settles_completed_and_running_handlers() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<FreeSlotsTopic>().await;
    let url = set_visibility_timeout(&broker, &setup, "sqs-free-slots", 60).await;
    publish_free_slots_messages(&setup, 6).await;

    // Two handlers stay running across the shutdown signal.
    let handler = GatedHandler::new(2, None);
    let shutdown = CancellationToken::new();
    let handle = spawn_gated_consumer(&setup, handler.clone(), shutdown.clone(), 4);

    let fast_done = handler.fast_done.wait_for(4, Duration::from_secs(30)).await;
    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(500)).await;
    handler.release.add_permits(2);
    tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("consumer should drain within 15s")
        .expect("consumer task should not panic")
        .expect("consumer should exit cleanly");

    let sqs = broker.sqs_client().await;
    let counts = wait_for_queue_counts(&sqs, &url, Duration::from_secs(10), |v, nv| {
        v == 0 && nv == 0
    })
    .await;
    assert!(fast_done, "the fast handlers should complete");
    assert_eq!(counts, (0, 0), "every handled message should be deleted");
}

define_sequenced_topic!(
    SeqTwoShardTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("sqs-seq-twoshard")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(2)
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

/// A shard whose queue attributes cannot be read fails the start before any
/// shard begins consuming.
#[tokio::test]
async fn a_failed_shard_start_leaves_no_earlier_shard_running() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SeqTwoShardTopic>().await;

    let sqs = broker.sqs_client().await;
    let first = setup
        .queue_registry()
        .get("sqs-seq-twoshard-seq-0")
        .await
        .expect("shard 0 registered");
    let second = setup
        .queue_registry()
        .get("sqs-seq-twoshard-seq-1")
        .await
        .expect("shard 1 registered");
    sqs.delete_queue()
        .queue_url(&second)
        .send()
        .await
        .expect("delete shard 1");
    send_to_shard(&sqs, &first, "twoshard", &[1]).await;

    let handler = RetryFirstHandler {
        poison_calls: Arc::new(AtomicU32::new(0)),
        later_handled: Arc::new(AtomicU32::new(0)),
    };
    let handled = handler.poison_calls.clone();
    let consumer = SqsConsumer::new(setup.sns_client.clone(), setup.queue_registry().clone());
    let result = consumer
        .run_fifo::<SeqTwoShardTopic, _>(handler, (), ConsumerOptions::<Sqs>::new())
        .await;
    assert!(
        result.is_err(),
        "start must fail when a shard cannot be read"
    );

    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(handled.load(Ordering::SeqCst), 0, "shard 0 consumed anyway");
}
