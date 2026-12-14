#![cfg(feature = "rabbitmq")]

//! Integration tests for the RabbitMQ backend.
//!
//! Migrated to `Broker<RabbitMq>` + `Publisher<B>` + `TopologyDeclarer<B>` +
//! `ConsumerGroup<B>`. Tests that require `run`/`run_fifo`/`run_dlq` (not yet
//! surfaced on the generic wrappers) keep a `RabbitMqConsumer` constructed from
//! the underlying `RabbitMqClient`.
//!
//! Run with: `cargo test --features rabbitmq,audit --test rabbitmq_integration`

use lapin::options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions};
use lapin::types::{AMQPValue, FieldTable};
use shove::broker::Broker;
use shove::consumer::ConsumerOptions;
use shove::handler::MessageHandler;
use shove::markers::RabbitMq as RabbitMqMarker;
use shove::metadata::{DeadMessageMetadata, MessageMetadata};
use shove::outcome::Outcome;
use shove::rabbitmq::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
// Explicit import to disambiguate from shove::consumer_group::ConsumerGroupConfig (the wrapper).
use shove::rabbitmq::RabbitMqConsumerGroupConfig;
use shove::*;

use testcontainers::core::ExecCommand;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::rabbitmq::RabbitMq;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Test harness: shared setup
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Shared-container test context
// ---------------------------------------------------------------------------

struct TestContext {
    amqp_url: String,
    mgmt_url: String,
    vhost: String,
    _container: Option<testcontainers::ContainerAsync<RabbitMq>>,
}

impl TestContext {
    async fn new() -> Self {
        let http = reqwest::Client::new();

        if let Ok(base_amqp) = std::env::var("RABBITMQ_AMQP_URL") {
            // ----------------------------------------------------------------
            // Shared mode — a container was started by the nextest setup script.
            // Create a unique vhost for this test so queue names never collide.
            // ----------------------------------------------------------------
            let mgmt_url = std::env::var("RABBITMQ_MGMT_URL")
                .expect("RABBITMQ_MGMT_URL must be set when RABBITMQ_AMQP_URL is set");

            let vhost = format!("test-{}", uuid::Uuid::new_v4());

            // Create the vhost.
            let status = http
                .put(format!("{mgmt_url}/api/vhosts/{vhost}"))
                .basic_auth("guest", Some("guest"))
                .header("content-type", "application/json")
                .body("{}")
                .send()
                .await
                .expect("failed to create vhost")
                .status();
            assert!(status.is_success(), "create vhost returned {status}");

            // Grant the guest user full permissions on this vhost.
            let status = http
                .put(format!("{mgmt_url}/api/permissions/{vhost}/guest"))
                .basic_auth("guest", Some("guest"))
                .json(&std::collections::HashMap::from([
                    ("configure", ".*"),
                    ("write", ".*"),
                    ("read", ".*"),
                ]))
                .send()
                .await
                .expect("failed to set vhost permissions")
                .status();
            assert!(status.is_success(), "set permissions returned {status}");

            // Append the vhost to the AMQP URL.
            let amqp_url = format!("{base_amqp}/{vhost}");

            Self {
                amqp_url,
                mgmt_url,
                vhost,
                _container: None,
            }
        } else {
            // ----------------------------------------------------------------
            // Standalone mode — no setup script; start our own container.
            // Uses the default vhost "/".
            // ----------------------------------------------------------------
            let container = RabbitMq::default()
                .start()
                .await
                .expect("failed to start RabbitMQ container");

            let host = container.get_host().await.expect("failed to get host");
            let amqp_port = container
                .get_host_port_ipv4(5672)
                .await
                .expect("failed to get AMQP port");
            let mgmt_port = container
                .get_host_port_ipv4(15672)
                .await
                .expect("failed to get mgmt port");

            let amqp_url = format!("amqp://guest:guest@{host}:{amqp_port}");
            let mgmt_url = format!("http://{host}:{mgmt_port}");

            // Enable the consistent-hash exchange plugin.
            let mut result = container
                .exec(ExecCommand::new([
                    "rabbitmq-plugins",
                    "enable",
                    "rabbitmq_consistent_hash_exchange",
                ]))
                .await
                .expect("failed to enable consistent hash plugin");
            let _ = result.stdout_to_vec().await;

            // Give RabbitMQ time to load the plugin and the management API.
            tokio::time::sleep(Duration::from_secs(3)).await;

            Self {
                amqp_url,
                mgmt_url,
                vhost: "/".into(),
                _container: Some(container),
            }
        }
    }

    fn rmq_config(&self) -> RabbitMqConfig {
        RabbitMqConfig::new(self.amqp_url.clone())
    }

    fn mgmt_config(&self) -> ManagementConfig {
        ManagementConfig::new(&self.mgmt_url, "guest", "guest").with_vhost(&self.vhost)
    }

    fn broker_from(&self, client: RabbitMqClient) -> Broker<RabbitMqMarker> {
        Broker::<RabbitMqMarker>::from_client(client)
    }

    /// Build a management API URL for a queue in this test's vhost.
    ///
    /// The default vhost "/" is encoded as "%2F"; UUID-based vhost names are
    /// all ASCII alphanumeric + hyphens and need no encoding.
    fn queue_api_url(&self, queue: &str) -> String {
        let vhost_path = if self.vhost == "/" {
            "%2F".to_string()
        } else {
            self.vhost.clone()
        };
        format!("{}/api/queues/{vhost_path}/{queue}", self.mgmt_url)
    }

    /// Stop only the AMQP broker application (not the container).
    /// Only valid in standalone mode (when the context owns a container).
    /// Existing TCP connections will drop; the container remains alive so
    /// `ctx.cleanup()` can still clean up.
    async fn stop_broker_app(&self) {
        let container = self
            ._container
            .as_ref()
            .expect("stop_broker_app requires a container (standalone mode only)");
        let mut result = container
            .exec(ExecCommand::new(["rabbitmqctl", "stop_app"]))
            .await
            .expect("failed to exec rabbitmqctl stop_app");
        let _ = result.stdout_to_vec().await;
    }

    async fn cleanup(self) {
        match self._container {
            Some(container) => {
                // Standalone mode: stop and remove the container.
                container
                    .stop_with_timeout(Some(0))
                    .await
                    .expect("failed to stop container");
                container.rm().await.expect("failed to remove container");
            }
            None => {
                // Shared mode: delete the vhost (queues and messages inside it
                // are removed automatically by RabbitMQ).
                let http = reqwest::Client::new();
                let status = http
                    .delete(format!("{}/api/vhosts/{}", self.mgmt_url, self.vhost))
                    .basic_auth("guest", Some("guest"))
                    .send()
                    .await
                    .expect("failed to delete vhost")
                    .status();
                assert!(status.is_success(), "delete vhost returned {status}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Test topics and handlers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct SimpleMessage {
    body: String,
}

define_topic!(
    SimpleWork,
    SimpleMessage,
    TopologyBuilder::new("test-simple")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct OrderMessage {
    account: String,
    seq: u32,
}

define_sequenced_topic!(
    OrderTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(2)
        .build()
);

// Topic for autoscaler tests — separate queue name to avoid collisions
define_topic!(
    ScalableWork,
    SimpleMessage,
    TopologyBuilder::new("test-scalable")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for consumer-group autoscaling via enable_autoscaling — no DLQ so
// dropped messages surface immediately in the processed count assertion.
define_topic!(
    ConsumerGroupAutoscalingTopic,
    SimpleMessage,
    TopologyBuilder::new("test-cg-autoscaling").build()
);

// Topic for retry tests
define_topic!(
    RetryWork,
    SimpleMessage,
    TopologyBuilder::new("test-retry")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for defer tests (no hold queue — tests the nack-requeue fallback)
define_topic!(
    DeferNoHold,
    SimpleMessage,
    TopologyBuilder::new("test-defer-nohold").dlq().build()
);

// Topic for sequenced defer with no hold queues (allow_message_loss)
define_sequenced_topic!(
    DeferSeqNoHold,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-defer-seq-nohold")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .allow_message_loss()
        .build()
);

// Topic for defer tests (with hold queue)
define_topic!(
    DeferWithHold,
    SimpleMessage,
    TopologyBuilder::new("test-defer-hold")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for audit tests
define_topic!(
    AuditedWork,
    SimpleMessage,
    TopologyBuilder::new("test-audited")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for handler timeout tests
define_topic!(
    TimeoutWork,
    SimpleMessage,
    TopologyBuilder::new("test-timeout")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for concurrent consumer tests
define_topic!(
    ConcurrentWork,
    SimpleMessage,
    TopologyBuilder::new("test-concurrent")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for concurrent consumer DLQ/reject tests
define_topic!(
    ConcurrentRejectWork,
    SimpleMessage,
    TopologyBuilder::new("test-concurrent-reject")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Sequenced topic with FailAll — rejection poisons the sequence key
define_sequenced_topic!(
    FailAllOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-failall-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::FailAll)
        .routing_shards(2)
        .build()
);

// Sequenced topic with Skip — rejection skips the message, sequence continues
// (reuse OrderTopic which already has Skip, but define a separate one for test isolation)
define_sequenced_topic!(
    SkipOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-skip-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

// Topics for ungraceful shutdown recovery tests
define_topic!(
    UngracefulSeq1,
    SimpleMessage,
    TopologyBuilder::new("test-ungraceful-seq-1")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

define_topic!(
    UngracefulSeq3,
    SimpleMessage,
    TopologyBuilder::new("test-ungraceful-seq-3")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

define_topic!(
    UngracefulConc1,
    SimpleMessage,
    TopologyBuilder::new("test-ungraceful-conc-1")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

define_topic!(
    UngracefulConc3,
    SimpleMessage,
    TopologyBuilder::new("test-ungraceful-conc-3")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for concurrent consumer retry tests
define_topic!(
    ConcurrentRetryWork,
    SimpleMessage,
    TopologyBuilder::new("test-concurrent-retry")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for concurrent consumer max-retry / DLQ tests
define_topic!(
    ConcurrentMaxRetry,
    SimpleMessage,
    TopologyBuilder::new("test-concurrent-maxretry")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for publisher pool concurrency tests
define_topic!(
    PublisherConcurrencyTopic,
    SimpleMessage,
    TopologyBuilder::new("test-publisher-concurrency").build()
);

// Message type and topic for deserialization-failure DLQ tests
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct StrictMessage {
    value: u64,
}

define_topic!(
    StrictWork,
    StrictMessage,
    TopologyBuilder::new("test-strict")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

// Topic for sequenced consumer retry waiting in place
define_sequenced_topic!(
    RetrySeqOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-retry-seq-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

// Topic for the foreign-producer ordering test; a 2 s delay leaves room to
// publish while the retry is still waiting.
define_sequenced_topic!(
    ForeignRetrySeqOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-foreign-retry-seq-orders")
        .dlq()
        .hold_queue(Duration::from_secs(2))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

// Topic for the retry-limit test on a sequenced key.
define_sequenced_topic!(
    LimitSeqOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-limit-seq-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

// Topic for the defer-at-shutdown test.
define_sequenced_topic!(
    ShutdownDeferSeqOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-shutdown-defer-seq-orders")
        .dlq()
        .hold_queue(Duration::from_secs(3))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

// Topic for sequenced consumer defer waiting in place
define_sequenced_topic!(
    DeferSeqOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-defer-seq-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

// Topic for the sequenced handler-timeout-outcome test. Same shape as the
// other sequenced fixtures; a separate topic so its hold queue and DLQ are not
// shared with a test that puts messages in them for other reasons.
define_sequenced_topic!(
    TimeoutSeqOrders,
    OrderMessage,
    |msg: &OrderMessage| msg.account.clone(),
    TopologyBuilder::new("test-timeout-seq-orders")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .sequenced(SequenceFailure::Skip)
        .routing_shards(1)
        .build()
);

/// Handler that counts messages and optionally stores them.
#[derive(Clone)]
struct CountingHandler {
    count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl CountingHandler {
    fn new() -> Self {
        Self {
            count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<SimpleWork> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<OrderTopic> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<ScalableWork> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<AuditedWork> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<SkipOrders> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<FailAllOrders> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

/// Handler that simulates slow work with configurable latency.
/// Records completion timestamps to verify in-order acking.
#[derive(Clone)]
struct SlowCountingHandler {
    count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
    delay: Duration,
}

impl SlowCountingHandler {
    fn new(delay: Duration) -> Self {
        Self {
            count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
            delay,
        }
    }

    fn count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<ConcurrentWork> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<SimpleWork> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulSeq1> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulSeq3> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulConc1> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulConc3> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<SkipOrders> for SlowCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(self.delay).await;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

/// Handler for concurrent consumer tests that returns mixed outcomes.
/// Messages with body "reject-N" are rejected, others are acked.
#[derive(Clone)]
struct ConcurrentMixedHandler {
    ack_count: Arc<AtomicU32>,
    reject_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl ConcurrentMixedHandler {
    fn new() -> Self {
        Self {
            ack_count: Arc::new(AtomicU32::new(0)),
            reject_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }

    fn reject_count(&self) -> u32 {
        self.reject_count.load(Ordering::Relaxed)
    }

    fn total(&self) -> u32 {
        self.ack_count() + self.reject_count()
    }

    async fn wait_for_total(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.total() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.total() >= target;
                }
            }
        }
    }
}

impl MessageHandler<ConcurrentRejectWork> for ConcurrentMixedHandler {
    type Context = ();
    async fn handle(&self, msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        // Simulate some work
        tokio::time::sleep(Duration::from_millis(10)).await;
        if msg.body.starts_with("reject") {
            self.reject_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Reject
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

impl MessageHandler<ConcurrentWork> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulSeq1> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulSeq3> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulConc1> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<UngracefulConc3> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<ConcurrentRejectWork> for DlqCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }

    async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

/// Handler that sleeps longer than the timeout on first delivery, then acks on retry.
/// Tracks total delivery count to verify the message was retried.
#[derive(Clone)]
struct TimeoutThenAckHandler {
    delivery_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
    slow_duration: Duration,
}

impl TimeoutThenAckHandler {
    fn new(slow_duration: Duration) -> Self {
        Self {
            delivery_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
            slow_duration,
        }
    }

    fn delivery_count(&self) -> u32 {
        self.delivery_count.load(Ordering::Relaxed)
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.delivery_count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.delivery_count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<TimeoutWork> for TimeoutThenAckHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let attempt = self.delivery_count.fetch_add(1, Ordering::Relaxed) + 1;
        self.signal.notify_waiters();
        if attempt == 1 {
            // First delivery: sleep longer than the handler_timeout.
            // The consumer will cancel this future and route to Retry.
            tokio::time::sleep(self.slow_duration).await;
        }
        // Second+ delivery: return immediately with Ack.
        Outcome::Ack
    }
}

/// Handler that rejects messages with a specific seq number, acks the rest.
/// Used to test Skip vs FailAll sequencing behavior.
#[derive(Clone)]
struct RejectSeqHandler {
    reject_seq: u32,
    ack_count: Arc<AtomicU32>,
    reject_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl RejectSeqHandler {
    fn new(reject_seq: u32) -> Self {
        Self {
            reject_seq,
            ack_count: Arc::new(AtomicU32::new(0)),
            reject_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }

    fn reject_count(&self) -> u32 {
        self.reject_count.load(Ordering::Relaxed)
    }

    async fn wait_for_total(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let total = self.ack_count() + self.reject_count();
            if total >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return (self.ack_count() + self.reject_count()) >= target;
                }
            }
        }
    }
}

impl MessageHandler<SkipOrders> for RejectSeqHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        if msg.seq == self.reject_seq {
            self.reject_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Reject
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

impl MessageHandler<FailAllOrders> for RejectSeqHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        if msg.seq == self.reject_seq {
            self.reject_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Reject
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

/// DLQ handler for OrderMessage topics — counts dead-lettered messages.
#[derive(Clone)]
struct OrderDlqHandler {
    count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl OrderDlqHandler {
    fn new() -> Self {
        Self {
            count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<SkipOrders> for OrderDlqHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
    async fn handle_dead(&self, _msg: OrderMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

impl MessageHandler<FailAllOrders> for OrderDlqHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
    async fn handle_dead(&self, _msg: OrderMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

impl MessageHandler<TimeoutSeqOrders> for OrderDlqHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
    async fn handle_dead(&self, _msg: OrderMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

/// Handler that always rejects (for testing DLQ routing).
struct RejectHandler;

impl MessageHandler<SimpleWork> for RejectHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Reject
    }
}

/// DLQ handler that counts dead messages.
#[derive(Clone)]
struct DlqCountingHandler {
    count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl DlqCountingHandler {
    fn new() -> Self {
        Self {
            count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }

    async fn wait_for_count(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<SimpleWork> for DlqCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }

    async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

/// Handler that returns Retry for the first N messages, then Ack.
#[derive(Clone)]
struct RetryThenAckHandler {
    retry_until: u32,
    attempt_count: Arc<AtomicU32>,
    ack_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl RetryThenAckHandler {
    fn new(retry_until: u32) -> Self {
        Self {
            retry_until,
            attempt_count: Arc::new(AtomicU32::new(0)),
            ack_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }
}

impl MessageHandler<RetryWork> for RetryThenAckHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let attempt = self.attempt_count.fetch_add(1, Ordering::Relaxed);
        if attempt < self.retry_until {
            Outcome::Retry
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

impl MessageHandler<ConcurrentRetryWork> for RetryThenAckHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let attempt = self.attempt_count.fetch_add(1, Ordering::Relaxed);
        if attempt < self.retry_until {
            Outcome::Retry
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

/// Handler that returns Defer on the first call, then Ack on subsequent calls.
#[derive(Clone)]
struct DeferOnceHandler {
    call_count: Arc<AtomicU32>,
    ack_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl DeferOnceHandler {
    fn new() -> Self {
        Self {
            call_count: Arc::new(AtomicU32::new(0)),
            ack_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }
}

impl MessageHandler<DeferNoHold> for DeferOnceHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let call = self.call_count.fetch_add(1, Ordering::Relaxed);
        if call == 0 {
            Outcome::Defer
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

impl MessageHandler<DeferWithHold> for DeferOnceHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let call = self.call_count.fetch_add(1, Ordering::Relaxed);
        if call == 0 {
            Outcome::Defer
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

/// Handler that always returns Retry — used to exhaust max_retries and send to DLQ.
#[derive(Clone)]
struct AlwaysRetryHandler {
    attempt_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl AlwaysRetryHandler {
    fn new() -> Self {
        Self {
            attempt_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn attempt_count(&self) -> u32 {
        self.attempt_count.load(Ordering::Relaxed)
    }
}

impl MessageHandler<ConcurrentMaxRetry> for AlwaysRetryHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.attempt_count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Retry
    }
}

impl MessageHandler<RetryWork> for AlwaysRetryHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.attempt_count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Retry
    }
}

impl MessageHandler<ConcurrentMaxRetry> for DlqCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
    async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

impl MessageHandler<RetryWork> for DlqCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
    async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

impl MessageHandler<StrictWork> for CountingHandler {
    type Context = ();
    async fn handle(&self, _msg: StrictMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
        Outcome::Ack
    }
}

impl MessageHandler<StrictWork> for DlqCountingHandler {
    type Context = ();
    async fn handle(&self, _msg: StrictMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
    async fn handle_dead(&self, _msg: StrictMessage, _meta: DeadMessageMetadata, _: &()) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.signal.notify_waiters();
    }
}

impl MessageHandler<ConcurrentWork> for TimeoutThenAckHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let attempt = self.delivery_count.fetch_add(1, Ordering::Relaxed) + 1;
        self.signal.notify_waiters();
        if attempt == 1 {
            tokio::time::sleep(self.slow_duration).await;
        }
        Outcome::Ack
    }
}

/// Handler that returns Retry on first delivery, then Ack.
#[derive(Clone)]
struct SeqRetryHandler {
    ack_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl SeqRetryHandler {
    fn new() -> Self {
        Self {
            ack_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }

    async fn wait_for_ack(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.ack_count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.ack_count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<RetrySeqOrders> for SeqRetryHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, meta: MessageMetadata, _: &()) -> Outcome {
        if meta.retry_count == 0 {
            Outcome::Retry
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

/// Records the `seq` of every handled message; `seq == 1` retries once.
#[derive(Clone)]
struct SeqOrderRecorder {
    order: Arc<std::sync::Mutex<Vec<u32>>>,
}

impl MessageHandler<ForeignRetrySeqOrders> for SeqOrderRecorder {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, meta: MessageMetadata, _: &()) -> Outcome {
        self.order.lock().unwrap().push(msg.seq);
        if msg.seq == 1 && meta.retry_count == 0 {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    }
}

/// Records the `seq` of every handled message and counts dead letters;
/// `seq == 1` always retries.
#[derive(Clone)]
struct SeqLimitHandler {
    order: Arc<std::sync::Mutex<Vec<u32>>>,
    dead: Arc<AtomicU32>,
}

impl MessageHandler<LimitSeqOrders> for SeqLimitHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.order.lock().unwrap().push(msg.seq);
        if msg.seq == 1 {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    }
    async fn handle_dead(&self, _msg: OrderMessage, _meta: DeadMessageMetadata, _: &()) {
        self.dead.fetch_add(1, Ordering::Relaxed);
    }
}

/// `seq == 1` defers once after a short delay; `seq == 2` is slow. Tracks peak
/// concurrency for the (single) key.
#[derive(Clone)]
struct SeqShutdownDeferHandler {
    deferred: Arc<std::sync::atomic::AtomicBool>,
    order: Arc<std::sync::Mutex<Vec<u32>>>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl MessageHandler<ShutdownDeferSeqOrders> for SeqShutdownDeferHandler {
    type Context = ();
    async fn handle(&self, msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        self.order.lock().unwrap().push(msg.seq);
        let outcome = if msg.seq == 1 && !self.deferred.swap(true, Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(800)).await;
            Outcome::Defer
        } else {
            if msg.seq == 2 {
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
            Outcome::Ack
        };
        self.active.fetch_sub(1, Ordering::SeqCst);
        outcome
    }
}

/// Handler that returns Defer on first delivery, then Ack.
#[derive(Clone)]
struct SeqDeferHandler {
    call_count: Arc<AtomicU32>,
    ack_count: Arc<AtomicU32>,
    signal: Arc<tokio::sync::Notify>,
}

impl SeqDeferHandler {
    fn new() -> Self {
        Self {
            call_count: Arc::new(AtomicU32::new(0)),
            ack_count: Arc::new(AtomicU32::new(0)),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }

    async fn wait_for_ack(&self, target: u32, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.ack_count() >= target {
                return true;
            }
            tokio::select! {
                _ = self.signal.notified() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return self.ack_count() >= target;
                }
            }
        }
    }
}

impl MessageHandler<DeferSeqOrders> for SeqDeferHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let call = self.call_count.fetch_add(1, Ordering::Relaxed);
        if call == 0 {
            Outcome::Defer
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

impl MessageHandler<DeferSeqNoHold> for SeqDeferHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        let call = self.call_count.fetch_add(1, Ordering::Relaxed);
        if call == 0 {
            Outcome::Defer
        } else {
            self.ack_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }
}

/// Handler that Retries once, then Defers once, then Acks — recording the
/// retry_count seen on each delivery to verify Defer does not increment it.
#[derive(Clone)]
struct RetryThenDeferHandler {
    call_count: Arc<AtomicU32>,
    ack_count: Arc<AtomicU32>,
    retry_counts: Arc<std::sync::Mutex<Vec<u32>>>,
    signal: Arc<tokio::sync::Notify>,
}

impl RetryThenDeferHandler {
    fn new() -> Self {
        Self {
            call_count: Arc::new(AtomicU32::new(0)),
            ack_count: Arc::new(AtomicU32::new(0)),
            retry_counts: Arc::new(std::sync::Mutex::new(Vec::new())),
            signal: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn ack_count(&self) -> u32 {
        self.ack_count.load(Ordering::Relaxed)
    }

    fn retry_counts(&self) -> Vec<u32> {
        self.retry_counts.lock().unwrap().clone()
    }
}

impl MessageHandler<DeferWithHold> for RetryThenDeferHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, meta: MessageMetadata, _: &()) -> Outcome {
        let call = self.call_count.fetch_add(1, Ordering::Relaxed);
        self.retry_counts.lock().unwrap().push(meta.retry_count);
        match call {
            0 => Outcome::Retry, // retry_count=0 → will become 1
            1 => Outcome::Defer, // retry_count=1 → should stay 1
            _ => {
                self.ack_count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Ack // retry_count should still be 1
            }
        }
    }
}

// ===========================================================================
// Tests
// ===========================================================================

// --- Client ---

#[tokio::test]
async fn client_connect_and_create_channel() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();

    assert!(client.is_connected());

    let _channel = client.create_channel().await.unwrap();
    let _confirm_channel = client.create_confirm_channel().await.unwrap();

    client.shutdown().await;
    // After shutdown the connection is closed
    ctx.cleanup().await;
}

#[tokio::test]
async fn client_shutdown_cancels_token() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let token = client.shutdown_token();

    assert!(!token.is_cancelled());
    client.shutdown().await;
    assert!(token.is_cancelled());
    ctx.cleanup().await;
}

// --- Topology ---

#[tokio::test]
async fn topology_declare_creates_queues() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    // Verify by checking management API
    let mgmt = ctx.mgmt_config();
    let stats_client = reqwest::Client::new();

    // Main queue should exist
    let resp = stats_client
        .get(ctx.queue_api_url("test-simple"))
        .basic_auth(&mgmt.username, Some(&mgmt.password))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "main queue should exist");

    // DLQ should exist
    let resp = stats_client
        .get(ctx.queue_api_url("test-simple-dlq"))
        .basic_auth(&mgmt.username, Some(&mgmt.password))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "DLQ should exist");

    // Hold queue should exist
    let resp = stats_client
        .get(ctx.queue_api_url("test-simple-hold-1s"))
        .basic_auth(&mgmt.username, Some(&mgmt.password))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "hold queue should exist");

    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn topology_declare_sequenced_creates_sub_queues() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let stats_client = reqwest::Client::new();

    // Sub-queues should exist (2 shards)
    for i in 0..2 {
        let resp = stats_client
            .get(ctx.queue_api_url(&format!("test-orders-seq-{i}")))
            .basic_auth("guest", Some("guest"))
            .send()
            .await
            .unwrap();
        assert!(
            resp.status().is_success(),
            "sub-queue test-orders-seq-{i} should exist"
        );
    }

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Publisher ---

#[tokio::test]
async fn publish_and_consume_simple_message() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    // Publish
    let publisher = b.publisher().await.unwrap();
    let msg = SimpleMessage {
        body: "hello".into(),
    };
    publisher.publish::<SimpleWork>(&msg).await.unwrap();

    // Consume
    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer.run::<SimpleWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(1, Duration::from_secs(10)).await);
    assert_eq!(handler.count(), 1);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn publish_with_headers() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let msg = SimpleMessage {
        body: "with-headers".into(),
    };
    let mut headers = HashMap::new();
    headers.insert("x-trace-id".into(), "trace-123".into());
    publisher
        .publish_with_headers::<SimpleWork>(&msg, headers)
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer.run::<SimpleWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(1, Duration::from_secs(10)).await);
    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn publish_batch() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("batch-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<SimpleWork>(&messages)
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(10);
        consumer.run::<SimpleWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(5, Duration::from_secs(10)).await);
    assert_eq!(handler.count(), 5);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Reject → DLQ ---

#[tokio::test]
async fn rejected_message_lands_in_dlq() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    // Publish one message
    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<SimpleWork>(&SimpleMessage {
            body: "reject-me".into(),
        })
        .await
        .unwrap();

    // Consumer that rejects everything
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let s = shutdown.clone();
    let reject_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer.run::<SimpleWork, _>(RejectHandler, (), opts).await
    });

    // Give it time to reject
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    reject_handle.await.unwrap().unwrap();

    // Now consume from DLQ
    let dlq_handler = DlqCountingHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle = tokio::spawn(async move { consumer2.run_dlq::<SimpleWork, _>(dh, ()).await });

    assert!(dlq_handler.wait_for_count(1, Duration::from_secs(10)).await);
    assert_eq!(dlq_handler.count(), 1);

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Management API ---

#[tokio::test]
async fn management_client_fetches_queue_stats() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    // Publish some messages
    let publisher = b.publisher().await.unwrap();
    for i in 0..3 {
        publisher
            .publish::<SimpleWork>(&SimpleMessage {
                body: format!("stats-{i}"),
            })
            .await
            .unwrap();
    }

    // Management API stats update interval can be slow — poll until ready
    let mgmt_config = ctx.mgmt_config();
    let http = reqwest::Client::new();
    let mut stats: Option<QueueStats> = None;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let resp = http
            .get(ctx.queue_api_url("test-simple"))
            .basic_auth(&mgmt_config.username, Some(&mgmt_config.password))
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());
        let s: QueueStats = resp.json().await.unwrap();
        if s.messages_ready == 3 {
            stats = Some(s);
            break;
        }
    }
    assert_eq!(
        stats
            .expect("stats never reached expected count")
            .messages_ready,
        3
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Consumer Group + Registry ---

#[tokio::test]
async fn registry_register_declares_topology_and_starts() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();

    // register auto-declares topology
    registry
        .register::<SimpleWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=3),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();

    registry.start_all();

    // Publish a message — the consumer group should pick it up
    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<SimpleWork>(&SimpleMessage {
            body: "registry-test".into(),
        })
        .await
        .unwrap();

    assert!(handler.wait_for_count(1, Duration::from_secs(10)).await);
    assert_eq!(handler.count(), 1);

    registry.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer ---

#[tokio::test]
async fn sequenced_consume_preserves_order() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = b.publisher().await.unwrap();

    // Publish 5 messages for the same account
    for i in 0..5 {
        publisher
            .publish::<OrderTopic>(&OrderMessage {
                account: "ACC-A".into(),
                seq: i,
            })
            .await
            .unwrap();
    }

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<OrderTopic, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(5, Duration::from_secs(15)).await);
    assert_eq!(handler.count(), 5);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Retry via hold queue ---

#[tokio::test]
async fn retry_via_hold_queue_then_ack() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<RetryWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<RetryWork>(&SimpleMessage {
            body: "retry-me".into(),
        })
        .await
        .unwrap();

    // retry_until=2: attempt 0 → Retry, attempt 1 → Retry, attempt 2 → Ack
    let handler = RetryThenAckHandler::new(2);
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5)
            .with_prefetch_count(1);
        consumer.run::<RetryWork, _>(h, (), opts).await
    });

    // Wait up to 30s for the message to be eventually acked after 2 retries
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.ack_count() >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for ack after retries");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
    assert_eq!(handler.ack_count(), 1);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Defer with hold queue ---

#[tokio::test]
async fn defer_with_hold_queue_redelivers() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<DeferWithHold>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<DeferWithHold>(&SimpleMessage {
            body: "defer-me".into(),
        })
        .await
        .unwrap();

    let handler = DeferOnceHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5)
            .with_prefetch_count(1);
        consumer.run::<DeferWithHold, _>(h, (), opts).await
    });

    // Wait up to 30s: first delivery → Defer → hold queue → redeliver → Ack
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.ack_count() >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for ack after defer with hold queue");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
    assert_eq!(handler.ack_count(), 1);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Defer without hold queue (nack+requeue fallback) ---

#[tokio::test]
async fn defer_without_hold_queue_requeues() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<DeferNoHold>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<DeferNoHold>(&SimpleMessage {
            body: "defer-nohold".into(),
        })
        .await
        .unwrap();

    let handler = DeferOnceHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5)
            .with_prefetch_count(1);
        consumer.run::<DeferNoHold, _>(h, (), opts).await
    });

    // Wait up to 30s: first delivery → Defer (nack+requeue) → redelivered → Ack
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.ack_count() >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for ack after defer without hold queue");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
    assert_eq!(handler.ack_count(), 1);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Autoscaler capacity: the permits one member runs with ---

/// The per-member capacity the autoscaler reads for a group registered with
/// `config`, from the real management API. The API answers once the broker has
/// published the queue's first stats, so the read is retried until it does.
async fn reported_member_permits(config: RabbitMqConsumerGroupConfig) -> u16 {
    use shove::AutoscalerBackend as _;
    use tokio::sync::Mutex;

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    registry
        .register::<ScalableWork, _>(config, move || handler.clone(), ())
        .await
        .unwrap();
    registry.start_all();
    let registry = Arc::new(Mutex::new(registry));

    let backend = RabbitMqAutoscalerBackend::new(&ctx.mgmt_config(), registry.clone()).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let metrics = loop {
        match backend.fetch_metrics(&"test-scalable".to_string()).await {
            Ok(metrics) => break metrics,
            Err(e) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the management API never reported the queue: {e}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    assert_eq!(metrics.active_consumers, 1);

    registry.lock().await.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
    metrics.prefetch_count
}

#[tokio::test]
async fn sequential_group_capacity_is_one_per_member() {
    let config = RabbitMqConsumerGroupConfig::new(1..=3).with_prefetch_count(10);
    assert_eq!(reported_member_permits(config).await, 1);
}

#[tokio::test]
async fn concurrent_group_capacity_is_the_prefetch_per_member() {
    let config = RabbitMqConsumerGroupConfig::new(1..=3)
        .with_prefetch_count(10)
        .with_concurrent_processing(true);
    assert_eq!(reported_member_permits(config).await, 10);
}

/// The autoscaler counts a concurrent member with a zero prefetch as one
/// permit, so the member has to run with one: an unclamped zero admits no
/// message at all.
#[tokio::test]
async fn concurrent_group_with_zero_prefetch_consumes() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();
    registry
        .register::<ScalableWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=1)
                .with_prefetch_count(0)
                .with_concurrent_processing(true),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();
    registry.start_all();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..3)
        .map(|i| SimpleMessage {
            body: format!("zero-prefetch-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ScalableWork>(&messages)
        .await
        .unwrap();

    assert!(
        handler.wait_for_count(3, Duration::from_secs(20)).await,
        "the member took {} of 3 messages",
        handler.count()
    );

    registry.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Autoscaler scales up under load ---

#[tokio::test]
async fn autoscaler_scales_up_under_load() {
    use tokio::sync::Mutex;

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    // Use min_consumers=0 so start_all spawns no consumers, letting messages
    // accumulate in the queue so the autoscaler sees the load and scales up.
    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();
    registry
        .register::<ScalableWork, _>(
            RabbitMqConsumerGroupConfig::new(0..=4).with_prefetch_count(5),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();
    registry.start_all(); // starts 0 consumers

    // Publish 100 messages — above scale_up threshold (5 * 1 * 2.0 = 10)
    // even after the first scale-up event adds one consumer.
    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..100)
        .map(|i| SimpleMessage {
            body: format!("load-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ScalableWork>(&messages)
        .await
        .unwrap();

    // Give management API time to reflect the queued messages
    tokio::time::sleep(Duration::from_secs(2)).await;

    let registry = Arc::new(Mutex::new(registry));
    let autoscaler_token = CancellationToken::new();
    let token_clone = autoscaler_token.clone();
    let mgmt_config = ctx.mgmt_config();
    let autoscaler_handle = tokio::spawn({
        let registry = registry.clone();
        async move {
            let mut autoscaler = RabbitMqAutoscalerBackend::autoscaler(
                &mgmt_config,
                registry,
                AutoscalerConfig {
                    poll_interval: Duration::from_secs(1),
                    hysteresis_duration: Duration::from_secs(1),
                    cooldown_duration: Duration::from_secs(1),
                    ..AutoscalerConfig::default()
                },
            )
            .unwrap();
            autoscaler.run(token_clone).await;
        }
    });

    // Wait up to 30s for at least one scale-up to occur
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let active = {
            let reg = registry.lock().await;
            reg.groups()["test-scalable"].active_consumers()
        };
        if active >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out: autoscaler did not scale up (active_consumers={})",
                active
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let active = {
        let reg = registry.lock().await;
        reg.groups()["test-scalable"].active_consumers()
    };
    assert!(
        active >= 1,
        "expected at least 1 consumer after scale-up, got {active}"
    );

    autoscaler_token.cancel();
    autoscaler_handle.await.unwrap();

    let mut reg = registry.lock().await;
    reg.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Autoscaler scales down when idle ---

#[tokio::test]
async fn autoscaler_scales_down_when_idle() {
    use tokio::sync::Mutex;

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();
    registry
        .register::<ScalableWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=4).with_prefetch_count(5),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();
    registry.start_all();

    // Manually scale up to 3 consumers
    {
        let group = registry.groups_mut().get_mut("test-scalable").unwrap();
        group.scale_up();
        group.scale_up();
    }
    assert_eq!(
        registry.groups()["test-scalable"].active_consumers(),
        3,
        "should have 3 consumers after manual scale-up"
    );

    // No messages published — queue is empty → scale_down_threshold = 5 * 3 * 0.5 = 7.5, ready=0 < 7.5
    let registry = Arc::new(Mutex::new(registry));
    let autoscaler_token = CancellationToken::new();
    let token_clone = autoscaler_token.clone();
    let mgmt_config = ctx.mgmt_config();
    let autoscaler_handle = tokio::spawn({
        let registry = registry.clone();
        async move {
            let mut autoscaler = RabbitMqAutoscalerBackend::autoscaler(
                &mgmt_config,
                registry,
                AutoscalerConfig {
                    poll_interval: Duration::from_secs(1),
                    hysteresis_duration: Duration::from_secs(1),
                    cooldown_duration: Duration::from_secs(1),
                    ..AutoscalerConfig::default()
                },
            )
            .unwrap();
            autoscaler.run(token_clone).await;
        }
    });

    // Wait up to 20s for scale-down below 3
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let active = {
            let reg = registry.lock().await;
            reg.groups()["test-scalable"].active_consumers()
        };
        if active < 3 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out: autoscaler did not scale down (active_consumers={})",
                active
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let active = {
        let reg = registry.lock().await;
        reg.groups()["test-scalable"].active_consumers()
    };
    assert!(
        active < 3,
        "expected fewer than 3 consumers after scale-down, got {active}"
    );

    autoscaler_token.cancel();
    autoscaler_handle.await.unwrap();

    let mut reg = registry.lock().await;
    reg.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Autoscaler custom strategy (pluggable) ---

/// Slow handler that takes 2s per message, keeping messages queued long enough
/// for the autoscaler to observe them.
#[derive(Clone)]
struct SlowScalableHandler;

impl MessageHandler<ScalableWork> for SlowScalableHandler {
    type Context = ();
    async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        tokio::time::sleep(Duration::from_secs(2)).await;
        Outcome::Ack
    }
}

#[tokio::test]
async fn autoscaler_custom_strategy_pluggable() {
    use tokio::sync::Mutex;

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

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    registry
        .register::<ScalableWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=4).with_prefetch_count(5),
            || SlowScalableHandler,
            (),
        )
        .await
        .unwrap();
    registry.start_all();

    // Publish 20 messages. With a 2s handler and prefetch=5, one consumer
    // can only process ~2.5 msg/s — plenty stay queued for the autoscaler.
    // 5 messages would be below the default ThresholdStrategy scale-up
    // threshold (capacity=5, threshold=10), but AlwaysScaleUpStrategy fires
    // for any messages_ready > 0.
    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..20)
        .map(|i| SimpleMessage {
            body: format!("custom-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ScalableWork>(&messages)
        .await
        .unwrap();

    // Give management API time to reflect the queued messages
    tokio::time::sleep(Duration::from_secs(2)).await;

    let registry = Arc::new(Mutex::new(registry));
    let mgmt_config = ctx.mgmt_config();
    let backend = RabbitMqAutoscalerBackend::new(&mgmt_config, registry.clone()).unwrap();
    let mut autoscaler =
        Autoscaler::new(backend, AlwaysScaleUpStrategy, Duration::from_millis(500));

    let autoscaler_token = CancellationToken::new();
    let token_clone = autoscaler_token.clone();
    let autoscaler_handle = tokio::spawn(async move {
        autoscaler.run(token_clone).await;
    });

    // Wait up to 30s for at least 2 active consumers (1 initial + 1 from custom strategy)
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let active = {
            let reg = registry.lock().await;
            reg.groups()["test-scalable"].active_consumers()
        };
        if active >= 2 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out: custom strategy did not trigger scale-up (active_consumers={})",
                active
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let active = {
        let reg = registry.lock().await;
        reg.groups()["test-scalable"].active_consumers()
    };
    assert!(
        active >= 2,
        "expected at least 2 consumers after custom strategy scale-up, got {active}"
    );

    autoscaler_token.cancel();
    autoscaler_handle.await.unwrap();

    let mut reg = registry.lock().await;
    reg.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Autoscaler without Stabilized scales immediately ---

#[tokio::test]
async fn autoscaler_without_stabilization_scales_immediately() {
    use tokio::sync::Mutex;

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();
    registry
        .register::<ScalableWork, _>(
            RabbitMqConsumerGroupConfig::new(0..=4).with_prefetch_count(5),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();
    registry.start_all(); // starts 0 consumers

    // Publish 100 messages to ensure the threshold is crossed on every poll
    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..100)
        .map(|i| SimpleMessage {
            body: format!("no-stab-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ScalableWork>(&messages)
        .await
        .unwrap();

    // Give management API time to reflect the queued messages
    tokio::time::sleep(Duration::from_secs(2)).await;

    let registry = Arc::new(Mutex::new(registry));
    let mgmt_config = ctx.mgmt_config();
    let backend = RabbitMqAutoscalerBackend::new(&mgmt_config, registry.clone()).unwrap();
    // Raw ThresholdStrategy with no Stabilized wrapper — no hysteresis/cooldown delay
    let mut autoscaler = Autoscaler::new(
        backend,
        ThresholdStrategy::default(),
        Duration::from_millis(500),
    );

    let autoscaler_token = CancellationToken::new();
    let token_clone = autoscaler_token.clone();
    let autoscaler_handle = tokio::spawn(async move {
        autoscaler.run(token_clone).await;
    });

    // Wait up to 10s for >= 2 active consumers
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let active = {
            let reg = registry.lock().await;
            reg.groups()["test-scalable"].active_consumers()
        };
        if active >= 2 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out: unstabilized autoscaler did not scale up (active_consumers={})",
                active
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let active = {
        let reg = registry.lock().await;
        reg.groups()["test-scalable"].active_consumers()
    };
    assert!(
        active >= 2,
        "expected at least 2 consumers with no stabilization, got {active}"
    );

    autoscaler_token.cancel();
    autoscaler_handle.await.unwrap();

    let mut reg = registry.lock().await;
    reg.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Autoscaler ScaleUp magnitude > 1 ---

#[tokio::test]
async fn autoscaler_scale_up_magnitude() {
    use tokio::sync::Mutex;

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

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    // Use SlowScalableHandler (2s per message) so the queue stays deep.
    let mut registry = ConsumerGroupRegistry::new(client.clone());
    registry
        .register::<ScalableWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=5).with_prefetch_count(5),
            || SlowScalableHandler,
            (),
        )
        .await
        .unwrap();
    registry.start_all(); // starts 1 consumer

    // Publish 50 messages — with 2s handler, they stay queued for many poll cycles.
    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..50)
        .map(|i| SimpleMessage {
            body: format!("mag-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ScalableWork>(&messages)
        .await
        .unwrap();

    // Give management API time to reflect the queued messages
    tokio::time::sleep(Duration::from_secs(2)).await;

    let registry = Arc::new(Mutex::new(registry));
    let mgmt_config = ctx.mgmt_config();
    let backend = RabbitMqAutoscalerBackend::new(&mgmt_config, registry.clone()).unwrap();
    let mut autoscaler = Autoscaler::new(backend, ScaleByTwoStrategy, Duration::from_millis(500));

    let autoscaler_token = CancellationToken::new();
    let token_clone = autoscaler_token.clone();
    let autoscaler_handle = tokio::spawn(async move {
        autoscaler.run(token_clone).await;
    });

    // Wait up to 30s for >= 3 consumers (1 initial + 2 from single ScaleUp(2))
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let active = {
            let reg = registry.lock().await;
            reg.groups()["test-scalable"].active_consumers()
        };
        if active >= 3 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out: ScaleUp(2) did not add 2 consumers (active_consumers={})",
                active
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let active = {
        let reg = registry.lock().await;
        reg.groups()["test-scalable"].active_consumers()
    };
    assert!(
        active >= 3,
        "expected at least 3 consumers after ScaleUp(2), got {active}"
    );

    autoscaler_token.cancel();
    autoscaler_handle.await.unwrap();

    let mut reg = registry.lock().await;
    reg.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Audit wrapper captures records ---

#[tokio::test]
async fn audited_handler_captures_audit_records() {
    use shove::{AuditHandler, AuditRecord, Audited};

    #[derive(Clone)]
    struct CollectingAuditHandler {
        records: Arc<std::sync::Mutex<Vec<AuditRecord<SimpleMessage>>>>,
        signal: Arc<tokio::sync::Notify>,
    }

    impl CollectingAuditHandler {
        fn new() -> Self {
            Self {
                records: Arc::new(std::sync::Mutex::new(Vec::new())),
                signal: Arc::new(tokio::sync::Notify::new()),
            }
        }

        fn record_count(&self) -> usize {
            self.records.lock().unwrap().len()
        }
    }

    impl AuditHandler<AuditedWork> for CollectingAuditHandler {
        async fn audit(&self, record: &AuditRecord<SimpleMessage>) -> error::Result<()> {
            self.records.lock().unwrap().push(record.clone());
            self.signal.notify_waiters();
            Ok(())
        }
    }

    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<AuditedWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    for i in 0..3 {
        publisher
            .publish::<AuditedWork>(&SimpleMessage {
                body: format!("audit-{i}"),
            })
            .await
            .unwrap();
    }

    let inner_handler = CountingHandler::new();
    let audit_handler = CollectingAuditHandler::new();
    let audited = Audited::new(inner_handler.clone(), audit_handler.clone());

    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(10);
        consumer.run::<AuditedWork, _>(audited, (), opts).await
    });

    // Wait for 3 audit records
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if audit_handler.record_count() >= 3 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out waiting for audit records (got {})",
                audit_handler.record_count()
            );
        }
        tokio::select! {
            _ = audit_handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }

    let records = audit_handler.records.lock().unwrap().clone();
    assert_eq!(records.len(), 3);
    for record in &records {
        assert_eq!(record.topic, "test-audited");
        assert!(matches!(record.outcome, Outcome::Ack));
        assert!(!record.trace_id.is_empty());
    }

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced: Skip mode ---

/// With SequenceFailure::Skip, rejecting one message should NOT affect
/// subsequent messages for the same sequence key. All non-rejected messages
/// should be acked, and only the rejected one lands in the DLQ.
#[tokio::test]
async fn sequenced_skip_continues_after_rejection() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SkipOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();

    // Publish 5 messages for the same account: seq 0,1,2,3,4
    // Handler will reject seq=2
    for i in 0..5u32 {
        publisher
            .publish::<SkipOrders>(&OrderMessage {
                account: "ACC-SKIP".into(),
                seq: i,
            })
            .await
            .unwrap();
    }

    let handler = RejectSeqHandler::new(2);
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<SkipOrders, _>(h, (), opts).await
    });

    // With Skip: 4 messages should be acked (0,1,3,4), 1 rejected (2)
    assert!(
        handler.wait_for_total(5, Duration::from_secs(15)).await,
        "timed out: ack={} reject={}",
        handler.ack_count(),
        handler.reject_count()
    );
    assert_eq!(
        handler.ack_count(),
        4,
        "should ack 4 messages (skip rejected)"
    );
    assert_eq!(handler.reject_count(), 1, "should reject 1 message");

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    // Verify the rejected message landed in DLQ
    let dlq_handler = OrderDlqHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle = tokio::spawn(async move { consumer2.run_dlq::<SkipOrders, _>(dh, ()).await });

    assert!(
        dlq_handler.wait_for_count(1, Duration::from_secs(10)).await,
        "expected 1 DLQ message"
    );
    assert_eq!(dlq_handler.count(), 1);

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Sequenced: FailAll mode ---

/// With SequenceFailure::FailAll, rejecting one message should "poison" the
/// sequence key — all subsequent messages for that key are auto-rejected to DLQ.
/// Messages for OTHER keys should be unaffected.
#[tokio::test]
async fn sequenced_failall_poisons_key_after_rejection() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<FailAllOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();

    // Publish 5 messages for ACC-FAIL: seq 0,10,20,30,40
    // Handler rejects seq=10 → key gets poisoned → seq 20,30,40 auto-DLQ'd
    for i in 0..5u32 {
        publisher
            .publish::<FailAllOrders>(&OrderMessage {
                account: "ACC-FAIL".into(),
                seq: i * 10,
            })
            .await
            .unwrap();
    }

    // Also publish 3 messages for ACC-OK (different key, uses seq 1,2,3 — none match reject_seq=10)
    for i in 1..=3u32 {
        publisher
            .publish::<FailAllOrders>(&OrderMessage {
                account: "ACC-OK".into(),
                seq: i,
            })
            .await
            .unwrap();
    }

    let handler = RejectSeqHandler::new(10); // rejects seq=10 (only ACC-FAIL has this)
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<FailAllOrders, _>(h, (), opts).await
    });

    // Wait for the handler to process messages.
    // ACC-FAIL: seq 0 → Ack, seq 10 → Reject (poisons key), seq 20,30,40 → auto-DLQ (never reach handler)
    // ACC-OK: seq 1,2,3 → Ack (different key, none match reject_seq=10)
    // Handler sees: 1 ack (seq 0) + 1 reject (seq 10) + 3 acks (ACC-OK) = 5 total
    assert!(
        handler.wait_for_total(5, Duration::from_secs(15)).await,
        "timed out: ack={} reject={}",
        handler.ack_count(),
        handler.reject_count()
    );

    let total_ack = handler.ack_count();
    let total_reject = handler.reject_count();
    assert_eq!(
        total_ack, 4,
        "expected 4 acks (1 ACC-FAIL seq 0 + 3 ACC-OK)"
    );
    assert_eq!(total_reject, 1, "expected 1 reject (ACC-FAIL seq 10)");

    // Give the consumer time to auto-reject the poisoned messages (seq 20,30,40)
    // These don't reach the handler — they're rejected at the consumer level.
    tokio::time::sleep(Duration::from_secs(3)).await;

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    // Now check DLQ: should have at least 4 messages
    // - 1 from the explicit Reject (seq 10)
    // - 3 from poisoned key auto-rejection (seq 20,30,40)
    let dlq_handler = OrderDlqHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle =
        tokio::spawn(async move { consumer2.run_dlq::<FailAllOrders, _>(dh, ()).await });

    assert!(
        dlq_handler.wait_for_count(4, Duration::from_secs(10)).await,
        "expected at least 4 DLQ messages, got {}",
        dlq_handler.count()
    );

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// ===========================================================================
// Concurrent consumer tests
// ===========================================================================

/// Basic concurrent consumption: all messages are processed and acked.
#[tokio::test]
async fn concurrent_consume_processes_all_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..20)
        .map(|i| SimpleMessage {
            body: format!("msg-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ConcurrentWork>(&messages)
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(10);
        consumer.run::<ConcurrentWork, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_count(20, Duration::from_secs(15)).await,
        "timed out: processed {} / 20",
        handler.count()
    );
    assert_eq!(handler.count(), 20);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Concurrent consumption with slow handlers is faster than sequential.
#[tokio::test]
async fn concurrent_consume_slow_handler_faster_than_sequential() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let msg_count = 10u32;
    let handler_delay = Duration::from_millis(100);

    let messages: Vec<SimpleMessage> = (0..msg_count)
        .map(|i| SimpleMessage {
            body: format!("slow-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<SimpleWork>(&messages)
        .await
        .unwrap();

    let handler = SlowCountingHandler::new(handler_delay);
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();

    let start = Instant::now();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(msg_count as u16); // all in-flight at once
        consumer.run::<SimpleWork, _>(h, (), opts).await
    });

    assert!(
        handler
            .wait_for_count(msg_count, Duration::from_secs(15))
            .await,
        "timed out: processed {} / {msg_count}",
        handler.count()
    );
    let concurrent_duration = start.elapsed();

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    // Sequential would take at least msg_count * handler_delay = 1000ms.
    // Concurrent should finish significantly faster (all 10 overlap).
    let sequential_min = handler_delay * msg_count;
    assert!(
        concurrent_duration < sequential_min,
        "concurrent ({concurrent_duration:?}) should be faster than sequential minimum ({sequential_min:?})"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

/// Concurrent consumption with prefetch_count=1 behaves like sequential.
#[tokio::test]
async fn concurrent_consume_prefetch_one_is_sequential() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("seq-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ConcurrentWork>(&messages)
        .await
        .unwrap();

    let handler = SlowCountingHandler::new(Duration::from_millis(50));
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();

    let start = Instant::now();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(1); // forces sequential
        consumer.run::<ConcurrentWork, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_count(5, Duration::from_secs(15)).await,
        "timed out: processed {} / 5",
        handler.count()
    );
    let duration = start.elapsed();

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    // With prefetch=1, it should be sequential: at least 5 * 50ms = 250ms
    assert!(
        duration >= Duration::from_millis(200),
        "prefetch=1 should be sequential, took only {duration:?}"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

/// Concurrent consumption correctly routes rejected messages to DLQ.
#[tokio::test]
async fn concurrent_consume_mixed_outcomes_routes_correctly() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<ConcurrentRejectWork>()
        .await
        .unwrap();

    let publisher = b.publisher().await.unwrap();
    // 7 ack, 3 reject
    let mut messages = Vec::new();
    for i in 0..10 {
        let body = if i % 3 == 0 && i > 0 {
            format!("reject-{i}")
        } else {
            format!("ok-{i}")
        };
        messages.push(SimpleMessage { body });
    }
    publisher
        .publish_batch::<ConcurrentRejectWork>(&messages)
        .await
        .unwrap();

    let handler = ConcurrentMixedHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(10);
        consumer.run::<ConcurrentRejectWork, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_total(10, Duration::from_secs(15)).await,
        "timed out: total {} / 10",
        handler.total()
    );
    assert_eq!(handler.ack_count(), 7, "expected 7 acks");
    assert_eq!(handler.reject_count(), 3, "expected 3 rejects");

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    // Verify rejected messages are in DLQ
    let dlq_handler = DlqCountingHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle =
        tokio::spawn(async move { consumer2.run_dlq::<ConcurrentRejectWork, _>(dh, ()).await });

    assert!(
        dlq_handler.wait_for_count(3, Duration::from_secs(10)).await,
        "expected 3 DLQ messages, got {}",
        dlq_handler.count()
    );

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

/// Concurrent consumption via consumer group with concurrent_processing enabled.
#[tokio::test]
async fn consumer_group_concurrent_processing() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();

    registry
        .register::<ConcurrentWork, _>(
            RabbitMqConsumerGroupConfig::new(2..=2)
                .with_prefetch_count(10)
                .with_concurrent_processing(true),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();

    registry.start_all();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..30)
        .map(|i| SimpleMessage {
            body: format!("group-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ConcurrentWork>(&messages)
        .await
        .unwrap();

    assert!(
        handler.wait_for_count(30, Duration::from_secs(15)).await,
        "timed out: processed {} / 30",
        handler.count()
    );
    assert_eq!(handler.count(), 30);

    registry.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Concurrent consumption gracefully drains in-flight messages on shutdown.
#[tokio::test]
async fn concurrent_consume_graceful_shutdown_drains() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("drain-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<ConcurrentWork>(&messages)
        .await
        .unwrap();

    // Handler with 200ms delay — messages will be in-flight when we cancel
    let handler = SlowCountingHandler::new(Duration::from_millis(200));
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(5);
        consumer.run::<ConcurrentWork, _>(h, (), opts).await
    });

    // Wait briefly for messages to be dispatched to handler tasks
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Cancel while handlers are still in-flight
    shutdown.cancel();

    // Consumer should drain all in-flight before returning
    let result = tokio::time::timeout(Duration::from_secs(5), consume_handle).await;
    assert!(result.is_ok(), "consumer should complete after draining");
    result.unwrap().unwrap().unwrap();

    // All 5 messages should have been processed (drained on shutdown)
    assert_eq!(
        handler.count(),
        5,
        "all in-flight messages should be drained"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Handler timeout ---

/// When a handler exceeds handler_timeout, the message should be automatically
/// retried via the hold queue. On the second delivery the handler returns Ack.
#[tokio::test]
async fn handler_timeout_triggers_retry() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<TimeoutWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<TimeoutWork>(&SimpleMessage {
            body: "timeout-test".into(),
        })
        .await
        .unwrap();

    // Handler sleeps 500ms on first attempt; timeout is 100ms → Retry.
    // On second attempt (after hold queue delay) it acks immediately.
    let handler = TimeoutThenAckHandler::new(Duration::from_millis(500));
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(1)
            .with_handler_timeout(Duration::from_millis(100));
        consumer.run::<TimeoutWork, _>(h, (), opts).await
    });

    // Wait for at least 2 deliveries: first times out, second acks.
    // Hold queue has a 1s delay, so allow plenty of time.
    assert!(
        handler.wait_for_count(2, Duration::from_secs(15)).await,
        "expected 2 deliveries (timeout + retry), got {}",
        handler.delivery_count()
    );

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Registry default handler timeout reaches a registered handler when the
/// per-group config does NOT call `with_handler_timeout`. Mirrors the raw
/// `handler_timeout_triggers_retry` test but exercises the registry
/// pre-resolution path.
#[tokio::test]
async fn registry_default_handler_timeout_triggers_retry() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<TimeoutWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<TimeoutWork>(&SimpleMessage {
            body: "default-timeout-test".into(),
        })
        .await
        .unwrap();

    let handler = TimeoutThenAckHandler::new(Duration::from_millis(500));
    let factory_handler = handler.clone();

    let mut group = b
        .consumer_group()
        .with_default_handler_timeout(Duration::from_millis(100));
    group
        .register::<TimeoutWork, _>(
            #[allow(clippy::absolute_paths)]
            shove::consumer_group::ConsumerGroupConfig::new(
                RabbitMqConsumerGroupConfig::new(1..=1)
                    .with_prefetch_count(1)
                    .with_max_retries(3),
            ),
            move || factory_handler.clone(),
        )
        .await
        .unwrap();

    let token = group.cancellation_token();
    let cancel = token.clone();
    let observer_handler = handler.clone();
    let observer = tokio::spawn(async move {
        if observer_handler
            .wait_for_count(2, Duration::from_secs(15))
            .await
        {
            cancel.cancel();
        }
    });

    let outcome = group
        .run_until_timeout(token.cancelled_owned(), Duration::from_secs(10))
        .await;
    observer.await.unwrap();
    assert!(outcome.is_clean(), "outcome: {outcome:?}");
    assert!(
        handler.delivery_count() >= 2,
        "expected >=2 deliveries (timeout+retry) via registry default, got {}",
        handler.delivery_count()
    );
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Ungraceful shutdown recovery ---

/// When a sequential consumer (prefetch=1) is aborted mid-flight, unacked
/// messages are returned to the queue and a new consumer picks them all up.
#[tokio::test]
async fn ungraceful_shutdown_sequential_prefetch_1_recovers_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<UngracefulSeq1>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("msg-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<UngracefulSeq1>(&messages)
        .await
        .unwrap();

    // Start a slow consumer — 500ms per message, so none will complete before abort
    let slow_handler = SlowCountingHandler::new(Duration::from_millis(500));
    let shutdown1 = CancellationToken::new();
    let consumer1 = RabbitMqConsumer::new(client.clone());
    let h1 = slow_handler.clone();
    let s1 = shutdown1.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s1)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer1.run::<UngracefulSeq1, _>(h1, (), opts).await
    });

    // Let the consumer pick up messages
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Abort the consumer task (ungraceful shutdown — messages not acked)
    consume_handle.abort();
    let _ = consume_handle.await;

    // No messages should have completed (500ms handler vs 100ms wait)
    assert_eq!(slow_handler.count(), 0);

    // Close the first connection so RabbitMQ releases unacked messages.
    client.shutdown().await;

    // Create a fresh client and consumer for recovery.
    let client2 = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let handler = CountingHandler::new();
    let shutdown2 = CancellationToken::new();
    let consumer2 = RabbitMqConsumer::new(client2.clone());
    let h2 = handler.clone();
    let s2 = shutdown2.clone();
    let consume_handle2 = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s2)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer2.run::<UngracefulSeq1, _>(h2, (), opts).await
    });

    assert!(
        handler.wait_for_count(5, Duration::from_secs(10)).await,
        "expected 5 recovered messages, got {}",
        handler.count()
    );
    assert_eq!(handler.count(), 5);

    shutdown2.cancel();
    consume_handle2.await.unwrap().unwrap();
    client2.shutdown().await;
    ctx.cleanup().await;
}

/// When a sequential consumer (prefetch=3) is aborted mid-flight, up to 3
/// unacked messages are returned to the queue and all 5 are recovered.
#[tokio::test]
async fn ungraceful_shutdown_sequential_prefetch_3_recovers_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<UngracefulSeq3>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("msg-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<UngracefulSeq3>(&messages)
        .await
        .unwrap();

    let slow_handler = SlowCountingHandler::new(Duration::from_millis(500));
    let shutdown1 = CancellationToken::new();
    let consumer1 = RabbitMqConsumer::new(client.clone());
    let h1 = slow_handler.clone();
    let s1 = shutdown1.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s1)
            .with_max_retries(3)
            .with_prefetch_count(3);
        consumer1.run::<UngracefulSeq3, _>(h1, (), opts).await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    consume_handle.abort();
    let _ = consume_handle.await;

    assert_eq!(slow_handler.count(), 0);

    // Close first connection so RabbitMQ releases unacked messages.
    client.shutdown().await;

    let client2 = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let handler = CountingHandler::new();
    let shutdown2 = CancellationToken::new();
    let consumer2 = RabbitMqConsumer::new(client2.clone());
    let h2 = handler.clone();
    let s2 = shutdown2.clone();
    let consume_handle2 = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s2)
            .with_max_retries(3)
            .with_prefetch_count(3);
        consumer2.run::<UngracefulSeq3, _>(h2, (), opts).await
    });

    assert!(
        handler.wait_for_count(5, Duration::from_secs(10)).await,
        "expected 5 recovered messages, got {}",
        handler.count()
    );
    assert_eq!(handler.count(), 5);

    shutdown2.cancel();
    consume_handle2.await.unwrap().unwrap();
    client2.shutdown().await;
    ctx.cleanup().await;
}

/// When a concurrent consumer (prefetch=1) is aborted mid-flight, unacked
/// messages are returned to the queue and a new consumer picks them all up.
#[tokio::test]
async fn ungraceful_shutdown_concurrent_prefetch_1_recovers_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<UngracefulConc1>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("msg-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<UngracefulConc1>(&messages)
        .await
        .unwrap();

    let slow_handler = SlowCountingHandler::new(Duration::from_millis(500));
    let shutdown1 = CancellationToken::new();
    let consumer1 = RabbitMqConsumer::new(client.clone());
    let h1 = slow_handler.clone();
    let s1 = shutdown1.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s1)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer1.run::<UngracefulConc1, _>(h1, (), opts).await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    consume_handle.abort();
    let _ = consume_handle.await;

    assert_eq!(slow_handler.count(), 0);

    // Close first connection so RabbitMQ releases unacked messages.
    client.shutdown().await;

    let client2 = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let handler = CountingHandler::new();
    let shutdown2 = CancellationToken::new();
    let consumer2 = RabbitMqConsumer::new(client2.clone());
    let h2 = handler.clone();
    let s2 = shutdown2.clone();
    let consume_handle2 = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s2)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer2.run::<UngracefulConc1, _>(h2, (), opts).await
    });

    assert!(
        handler.wait_for_count(5, Duration::from_secs(10)).await,
        "expected 5 recovered messages, got {}",
        handler.count()
    );
    assert_eq!(handler.count(), 5);

    shutdown2.cancel();
    consume_handle2.await.unwrap().unwrap();
    client2.shutdown().await;
}

/// When a concurrent consumer (prefetch=3) is aborted mid-flight, up to 3
/// unacked messages are returned to the queue and all 5 are recovered.
#[tokio::test]
async fn ungraceful_shutdown_concurrent_prefetch_3_recovers_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<UngracefulConc3>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            body: format!("msg-{i}"),
        })
        .collect();
    publisher
        .publish_batch::<UngracefulConc3>(&messages)
        .await
        .unwrap();

    let slow_handler = SlowCountingHandler::new(Duration::from_millis(500));
    let shutdown1 = CancellationToken::new();
    let consumer1 = RabbitMqConsumer::new(client.clone());
    let h1 = slow_handler.clone();
    let s1 = shutdown1.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s1)
            .with_max_retries(3)
            .with_prefetch_count(3);
        consumer1.run::<UngracefulConc3, _>(h1, (), opts).await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    consume_handle.abort();
    let _ = consume_handle.await;

    assert_eq!(slow_handler.count(), 0);

    // Close first connection so RabbitMQ releases unacked messages.
    client.shutdown().await;

    let client2 = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let handler = CountingHandler::new();
    let shutdown2 = CancellationToken::new();
    let consumer2 = RabbitMqConsumer::new(client2.clone());
    let h2 = handler.clone();
    let s2 = shutdown2.clone();
    let consume_handle2 = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s2)
            .with_max_retries(3)
            .with_prefetch_count(3);
        consumer2.run::<UngracefulConc3, _>(h2, (), opts).await
    });

    assert!(
        handler.wait_for_count(5, Duration::from_secs(10)).await,
        "expected 5 recovered messages, got {}",
        handler.count()
    );
    assert_eq!(handler.count(), 5);

    shutdown2.cancel();
    consume_handle2.await.unwrap().unwrap();
    client2.shutdown().await;
}

/// Concurrent consumer: message that retries twice then acks.
#[tokio::test]
async fn concurrent_consumer_retry_then_ack() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentRetryWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<ConcurrentRetryWork>(&SimpleMessage {
            body: "retry-conc".into(),
        })
        .await
        .unwrap();

    let handler = RetryThenAckHandler::new(2);
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5)
            .with_prefetch_count(4);
        consumer.run::<ConcurrentRetryWork, _>(h, (), opts).await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.ack_count() >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for ack after retries in concurrent consumer");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
    assert_eq!(handler.ack_count(), 1);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Concurrent consumer — max retries sends to DLQ ---

#[tokio::test]
async fn concurrent_consumer_max_retries_sends_to_dlq() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentMaxRetry>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<ConcurrentMaxRetry>(&SimpleMessage {
            body: "always-retry".into(),
        })
        .await
        .unwrap();

    let handler = AlwaysRetryHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(2)
            .with_prefetch_count(4);
        consumer.run::<ConcurrentMaxRetry, _>(h, (), opts).await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.attempt_count() >= 2 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for retry attempts");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }

    tokio::time::sleep(Duration::from_secs(3)).await;
    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    let dlq_handler = DlqCountingHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle =
        tokio::spawn(async move { consumer2.run_dlq::<ConcurrentMaxRetry, _>(dh, ()).await });

    assert!(dlq_handler.wait_for_count(1, Duration::from_secs(10)).await);
    assert_eq!(dlq_handler.count(), 1);

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Concurrent consumer — graceful shutdown drains in-flight ---

#[tokio::test]
async fn concurrent_consumer_graceful_shutdown_drains_inflight() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    for i in 0..4 {
        publisher
            .publish::<ConcurrentWork>(&SimpleMessage {
                body: format!("drain-{i}"),
            })
            .await
            .unwrap();
    }

    let handler = SlowCountingHandler::new(Duration::from_millis(500));
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(4);
        consumer.run::<ConcurrentWork, _>(h, (), opts).await
    });

    tokio::time::sleep(Duration::from_millis(200)).await;
    shutdown.cancel();

    consume_handle.await.unwrap().unwrap();

    assert_eq!(
        handler.count(),
        4,
        "shutdown should drain all in-flight messages"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Deserialization failure rejects to DLQ ---

#[tokio::test]
async fn deserialization_failure_rejects_to_dlq() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<StrictWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<StrictWork>(&StrictMessage { value: 42 })
        .await
        .unwrap();

    let raw_channel = client.create_confirm_channel().await.unwrap();
    let confirm = raw_channel
        .basic_publish(
            "".into(),
            "test-strict".into(),
            BasicPublishOptions::default(),
            b"{\"wrong_field\": \"not a number\"}",
            lapin::BasicProperties::default()
                .with_delivery_mode(2)
                .with_content_type("application/json".into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!confirm.is_nack());

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(4);
        consumer.run::<StrictWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(1, Duration::from_secs(10)).await);
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    assert_eq!(handler.count(), 1);

    // Verify the malformed message landed in the DLQ via the management API.
    // We can't use run_dlq here because the DLQ consumer also can't deserialize the malformed
    // message — it logs and acks without calling handle_dead.
    let http = reqwest::Client::new();
    let mgmt = ctx.mgmt_config();
    let mut dlq_ready = 0u64;
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let resp = http
            .get(ctx.queue_api_url("test-strict-dlq"))
            .basic_auth(&mgmt.username, Some(&mgmt.password))
            .send()
            .await
            .unwrap();
        let stats: QueueStats = resp.json().await.unwrap();
        dlq_ready = stats.messages_ready;
        if dlq_ready >= 1 {
            break;
        }
    }
    assert!(
        dlq_ready >= 1,
        "expected at least 1 message in DLQ, got {dlq_ready}"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Concurrent consumer — mixed outcomes routes correctly ---

#[tokio::test]
async fn concurrent_consumer_mixed_outcomes_routes_correctly() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<ConcurrentRejectWork>()
        .await
        .unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages = vec![
        SimpleMessage {
            body: "ok-1".into(),
        },
        SimpleMessage {
            body: "reject-1".into(),
        },
        SimpleMessage {
            body: "ok-2".into(),
        },
        SimpleMessage {
            body: "reject-2".into(),
        },
        SimpleMessage {
            body: "ok-3".into(),
        },
    ];
    publisher
        .publish_batch::<ConcurrentRejectWork>(&messages)
        .await
        .unwrap();

    let handler = ConcurrentMixedHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(8);
        consumer.run::<ConcurrentRejectWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_total(5, Duration::from_secs(15)).await);
    assert_eq!(handler.ack_count(), 3);
    assert_eq!(handler.reject_count(), 2);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    let dlq_handler = DlqCountingHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle =
        tokio::spawn(async move { consumer2.run_dlq::<ConcurrentRejectWork, _>(dh, ()).await });

    assert!(dlq_handler.wait_for_count(2, Duration::from_secs(10)).await);
    assert_eq!(dlq_handler.count(), 2);

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Sequential consumer — max retries to DLQ ---

#[tokio::test]
async fn sequential_consumer_max_retries_sends_to_dlq() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<RetryWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<RetryWork>(&SimpleMessage {
            body: "exhaust-retries".into(),
        })
        .await
        .unwrap();

    let handler = AlwaysRetryHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(2)
            .with_prefetch_count(1);
        consumer.run::<RetryWork, _>(h, (), opts).await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.attempt_count() >= 2 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for retry attempts");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }

    tokio::time::sleep(Duration::from_secs(3)).await;
    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    let dlq_handler = DlqCountingHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle = tokio::spawn(async move { consumer2.run_dlq::<RetryWork, _>(dh, ()).await });

    assert!(dlq_handler.wait_for_count(1, Duration::from_secs(10)).await);
    assert_eq!(dlq_handler.count(), 1);

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Concurrent consumer — handler timeout triggers retry ---

#[tokio::test]
async fn concurrent_consumer_handler_timeout_triggers_retry() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<ConcurrentWork>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<ConcurrentWork>(&SimpleMessage {
            body: "timeout-conc".into(),
        })
        .await
        .unwrap();

    let handler = TimeoutThenAckHandler::new(Duration::from_secs(5));
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5)
            .with_prefetch_count(4)
            .with_handler_timeout(Duration::from_millis(200));
        consumer.run::<ConcurrentWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(2, Duration::from_secs(30)).await);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer — retry waits in place ---

#[tokio::test]
async fn sequenced_consumer_retry_waits_in_place() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<RetrySeqOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<RetrySeqOrders>(&OrderMessage {
            account: "ACC-RETRY".into(),
            seq: 1,
        })
        .await
        .unwrap();

    let handler = SeqRetryHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5);
        consumer.run_fifo::<RetrySeqOrders, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_ack(1, Duration::from_secs(30)).await,
        "timed out waiting for ack after sequenced retry"
    );

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer — a retry that exhausts its budget must release the key ---

#[tokio::test]
async fn sequenced_retry_at_the_limit_releases_the_key() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<LimitSeqOrders>().await.unwrap();

    let handler = SeqLimitHandler {
        order: Arc::new(std::sync::Mutex::new(Vec::new())),
        dead: Arc::new(AtomicU32::new(0)),
    };
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(2);
        consumer.run_fifo::<LimitSeqOrders, _>(h, (), opts).await
    });
    let dlq_consumer = RabbitMqConsumer::new(client.clone());
    let dh = handler.clone();
    let dlq_handle =
        tokio::spawn(async move { dlq_consumer.run_dlq::<LimitSeqOrders, _>(dh, ()).await });

    let publisher = b.publisher().await.unwrap();
    for seq in [1, 2] {
        publisher
            .publish::<LimitSeqOrders>(&OrderMessage {
                account: "ACC-LIMIT".into(),
                seq,
            })
            .await
            .unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    while handler.order.lock().unwrap().len() < 4 || handler.dead.load(Ordering::Relaxed) < 1 {
        assert!(
            Instant::now() < deadline,
            "key stayed blocked: handled {:?}, dead {}",
            handler.order.lock().unwrap(),
            handler.dead.load(Ordering::Relaxed)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(*handler.order.lock().unwrap(), vec![1, 1, 1, 2]);
    assert_eq!(handler.dead.load(Ordering::Relaxed), 1);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    dlq_handle.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer — a message deferred at shutdown is requeued ahead of later ones ---

#[tokio::test]
async fn sequenced_defer_at_shutdown_is_requeued_ahead_of_later_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<ShutdownDeferSeqOrders>()
        .await
        .unwrap();

    let handler = SeqShutdownDeferHandler {
        deferred: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        order: Arc::new(std::sync::Mutex::new(Vec::new())),
        active: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
    };
    let spawn_consumer = |shutdown: CancellationToken| {
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(shutdown)
                .with_max_retries(5);
            consumer
                .run_fifo::<ShutdownDeferSeqOrders, _>(h, (), opts)
                .await
        })
    };

    let publisher = b.publisher().await.unwrap();
    let first_shutdown = CancellationToken::new();
    let first = spawn_consumer(first_shutdown.clone());
    publisher
        .publish::<ShutdownDeferSeqOrders>(&OrderMessage {
            account: "ACC-SHUTDOWN".into(),
            seq: 1,
        })
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while handler.order.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "first attempt never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Still inside the handler: shutdown drains it and defers at that point.
    first_shutdown.cancel();
    first.await.unwrap().unwrap();

    let second_shutdown = CancellationToken::new();
    let second = spawn_consumer(second_shutdown.clone());
    publisher
        .publish::<ShutdownDeferSeqOrders>(&OrderMessage {
            account: "ACC-SHUTDOWN".into(),
            seq: 2,
        })
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(40);
    while handler.order.lock().unwrap().len() < 3 {
        assert!(
            Instant::now() < deadline,
            "timed out: handled {:?}",
            handler.order.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        handler.peak.load(Ordering::SeqCst),
        1,
        "the deferred message ran concurrently with a message for its own key"
    );
    assert_eq!(*handler.order.lock().unwrap(), vec![1, 1, 2]);

    second_shutdown.cancel();
    second.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer — foreign messages queue behind the waiting retry ---

#[tokio::test]
async fn sequenced_foreign_retry_count_message_does_not_jump_the_waiting_retry() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<ForeignRetrySeqOrders>()
        .await
        .unwrap();

    let handler = SeqOrderRecorder {
        order: Arc::new(std::sync::Mutex::new(Vec::new())),
    };
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5);
        consumer
            .run_fifo::<ForeignRetrySeqOrders, _>(h, (), opts)
            .await
    });

    let publisher = b.publisher().await.unwrap();
    let raw_channel = client.create_confirm_channel().await.unwrap();
    let exchange = ForeignRetrySeqOrders::topology()
        .sequencing()
        .unwrap()
        .exchange()
        .to_string();
    let raw_publish_to =
        |routing_key: &'static str, payload: &'static [u8], headers: FieldTable| {
            let raw_channel = raw_channel.clone();
            let exchange = exchange.clone();
            async move {
                raw_channel
                    .basic_publish(
                        exchange.as_str().into(),
                        routing_key.into(),
                        BasicPublishOptions::default(),
                        payload,
                        lapin::BasicProperties::default()
                            .with_delivery_mode(2)
                            .with_content_type("application/json".into())
                            .with_headers(headers),
                    )
                    .await
                    .unwrap()
                    .await
                    .unwrap();
            }
        };
    let raw_publish = |payload: &'static [u8], headers: FieldTable| {
        raw_publish_to("ACC-FOREIGN", payload, headers)
    };
    let mut original_headers = FieldTable::default();
    original_headers.insert(
        "x-message-id".into(),
        AMQPValue::LongString("original-id".into()),
    );
    raw_publish(br#"{"account":"ACC-FOREIGN","seq":1}"#, original_headers).await;

    let deadline = Instant::now() + Duration::from_secs(30);
    while handler.order.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "first attempt never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The retry is now waiting in place through its 2 s delay.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut headers = FieldTable::default();
    headers.insert("x-retry-count".into(), AMQPValue::LongUInt(1));
    raw_publish(br#"{"account":"ACC-FOREIGN","seq":99}"#, headers).await;
    let mut copied = FieldTable::default();
    copied.insert(
        "x-message-id".into(),
        AMQPValue::LongString("original-id".into()),
    );
    raw_publish(br#"{"account":"ACC-FOREIGN","seq":98}"#, copied).await;
    // Normal exchange, routing key = the shard queue's name, forged death marker
    // and key header naming the awaiting key: it must not be filed under that key.
    let mut attack = FieldTable::default();
    attack.insert(
        "shove-sequence-key".into(),
        AMQPValue::LongString("ACC-FOREIGN".into()),
    );
    attack.insert(
        "x-death".into(),
        AMQPValue::FieldArray(vec![AMQPValue::FieldTable(FieldTable::default())].into()),
    );
    raw_publish_to(
        "test-foreign-retry-seq-orders-seq-0",
        br#"{"account":"ACC-FOREIGN","seq":96}"#,
        attack,
    )
    .await;
    let mut forged = FieldTable::default();
    forged.insert(
        "shove-sequence-key".into(),
        AMQPValue::LongString("ACC-OTHER".into()),
    );
    raw_publish(br#"{"account":"ACC-FOREIGN","seq":97}"#, forged).await;
    publisher
        .publish::<ForeignRetrySeqOrders>(&OrderMessage {
            account: "ACC-FOREIGN".into(),
            seq: 2,
        })
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(30);
    while handler.order.lock().unwrap().len() < 7 {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for 7 handlings: {:?}",
            handler.order.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let order = handler.order.lock().unwrap().clone();
    assert_eq!(
        order,
        vec![1, 96, 1, 99, 98, 97, 2],
        "the waiting retry must precede later messages for its key"
    );

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer — handler timeout outcome ---

/// A handler that never returns, so the deadline is always what settles the
/// delivery. Counts how many times it was entered.
#[derive(Clone)]
struct SeqHangHandler {
    calls: Arc<AtomicUsize>,
}

impl SeqHangHandler {
    fn new() -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

impl MessageHandler<TimeoutSeqOrders> for SeqHangHandler {
    type Context = ();
    async fn handle(&self, _msg: OrderMessage, _meta: MessageMetadata, _: &()) -> Outcome {
        self.calls.fetch_add(1, Ordering::Relaxed);
        // Far longer than the handler timeout, and than the test.
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Outcome::Ack
    }
}

/// `with_handler_timeout_outcome(Reject)` must reach the sequenced consumer.
///
/// The FIFO path builds each shard's options from the caller's, and a
/// hand-copied allowlist of fields silently dropped this one — so a configured
/// `Reject` fell back to the default `Retry` and the message went round the
/// hold queue until its budget ran out instead of being dead-lettered at once.
/// The call count is what separates the two: `Reject` is terminal, so the
/// handler is entered exactly once.
#[tokio::test]
async fn sequenced_handler_timeout_outcome_reject_dead_letters_without_retrying() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<TimeoutSeqOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<TimeoutSeqOrders>(&OrderMessage {
            account: "ACC-TIMEOUT".into(),
            seq: 1,
        })
        .await
        .unwrap();

    let dlq_handler = OrderDlqHandler::new();
    let dlq_consumer = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle =
        tokio::spawn(async move { dlq_consumer.run_dlq::<TimeoutSeqOrders, _>(dh, ()).await });

    let handler = SeqHangHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            // A budget the default `Retry` would visibly spend, so falling back
            // to it cannot look the same as honouring `Reject`.
            .with_max_retries(5)
            .with_handler_timeout(Duration::from_millis(300))
            .with_handler_timeout_outcome(Outcome::Reject);
        consumer.run_fifo::<TimeoutSeqOrders, _>(h, (), opts).await
    });

    assert!(
        dlq_handler.wait_for_count(1, Duration::from_secs(20)).await,
        "the timed-out message never reached the DLQ"
    );
    assert_eq!(
        handler.calls(),
        1,
        "Reject is terminal, so the handler runs once; {} calls means the \
         timeout resolved to Retry instead",
        handler.calls()
    );

    shutdown.cancel();
    let _ = consume_handle.await;
    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Sequenced consumer — defer waits in place ---

#[tokio::test]
async fn sequenced_consumer_defer_waits_in_place() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<DeferSeqOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<DeferSeqOrders>(&OrderMessage {
            account: "ACC-DEFER".into(),
            seq: 1,
        })
        .await
        .unwrap();

    let handler = SeqDeferHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5);
        consumer.run_fifo::<DeferSeqOrders, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_ack(1, Duration::from_secs(30)).await,
        "timed out waiting for ack after sequenced defer"
    );

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced FailAll — max retries poisons key ---

#[tokio::test]
async fn sequenced_failall_max_retries_poisons_key() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<FailAllOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();

    for i in 0..3u32 {
        publisher
            .publish::<FailAllOrders>(&OrderMessage {
                account: "ACC-POISON".into(),
                seq: i,
            })
            .await
            .unwrap();
    }
    for i in 0..2u32 {
        publisher
            .publish::<FailAllOrders>(&OrderMessage {
                account: "ACC-SAFE".into(),
                seq: 100 + i,
            })
            .await
            .unwrap();
    }

    let handler = RejectSeqHandler::new(0);
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<FailAllOrders, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_total(3, Duration::from_secs(15)).await,
        "timed out: ack={} reject={}",
        handler.ack_count(),
        handler.reject_count()
    );

    tokio::time::sleep(Duration::from_secs(3)).await;
    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();

    let dlq_handler = OrderDlqHandler::new();
    let consumer2 = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle =
        tokio::spawn(async move { consumer2.run_dlq::<FailAllOrders, _>(dh, ()).await });

    assert!(
        dlq_handler.wait_for_count(3, Duration::from_secs(10)).await,
        "expected 3 DLQ messages, got {}",
        dlq_handler.count()
    );

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Sequenced consumer — graceful shutdown drain ---

#[tokio::test]
async fn sequenced_consumer_graceful_shutdown_drains_inflight() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SkipOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    for i in 0..3u32 {
        publisher
            .publish::<SkipOrders>(&OrderMessage {
                account: "ACC-DRAIN".into(),
                seq: i,
            })
            .await
            .unwrap();
    }

    let handler = SlowCountingHandler::new(Duration::from_millis(300));
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<SkipOrders, _>(h, (), opts).await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown.cancel();

    consume_handle.await.unwrap().unwrap();

    assert!(
        handler.count() >= 1,
        "expected at least 1 message processed during shutdown drain, got {}",
        handler.count()
    );

    // Pick up remaining messages with a fresh consumer
    let remaining = 3 - handler.count();
    if remaining > 0 {
        let handler2 = CountingHandler::new();
        let shutdown2 = CancellationToken::new();
        let consumer2 = RabbitMqConsumer::new(client.clone());
        let h2 = handler2.clone();
        let s2 = shutdown2.clone();
        let consume_handle2 = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s2)
                .with_max_retries(3);
            consumer2.run_fifo::<SkipOrders, _>(h2, (), opts).await
        });

        assert!(
            handler2
                .wait_for_count(remaining, Duration::from_secs(15))
                .await,
            "expected {} requeued messages, got {}",
            remaining,
            handler2.count()
        );

        shutdown2.cancel();
        consume_handle2.await.unwrap().unwrap();
    }

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Publisher — sequenced batch via exchange ---

#[tokio::test]
async fn sequenced_publish_batch_routes_via_exchange() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let messages: Vec<OrderMessage> = (0..10)
        .map(|i| OrderMessage {
            account: format!("ACC-{}", i % 3),
            seq: i,
        })
        .collect();
    publisher
        .publish_batch::<OrderTopic>(&messages)
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<OrderTopic, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(10, Duration::from_secs(15)).await);
    assert_eq!(handler.count(), 10);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Publisher — sequenced publish with headers ---

#[tokio::test]
async fn sequenced_publish_with_headers() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    let mut headers = HashMap::new();
    headers.insert("x-trace-id".to_string(), "seq-trace-123".to_string());
    publisher
        .publish_with_headers::<OrderTopic>(
            &OrderMessage {
                account: "ACC-HDR".into(),
                seq: 1,
            },
            headers,
        )
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<OrderTopic, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(1, Duration::from_secs(15)).await);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- DLQ consumer — deserialization failure acked ---

#[tokio::test]
async fn dlq_consumer_handles_deserialization_failure() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let raw_channel = client.create_confirm_channel().await.unwrap();
    let confirm = raw_channel
        .basic_publish(
            "".into(),
            "test-simple-dlq".into(),
            BasicPublishOptions::default(),
            b"not valid json at all {{{",
            lapin::BasicProperties::default()
                .with_delivery_mode(2)
                .with_content_type("application/json".into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!confirm.is_nack());

    let confirm = raw_channel
        .basic_publish(
            "".into(),
            "test-simple-dlq".into(),
            BasicPublishOptions::default(),
            b"{\"body\": \"valid-dlq-msg\"}",
            lapin::BasicProperties::default()
                .with_delivery_mode(2)
                .with_content_type("application/json".into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!confirm.is_nack());

    let dlq_handler = DlqCountingHandler::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let dh = dlq_handler.clone();
    let dlq_handle = tokio::spawn(async move { consumer.run_dlq::<SimpleWork, _>(dh, ()).await });

    assert!(dlq_handler.wait_for_count(1, Duration::from_secs(10)).await);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(dlq_handler.count(), 1);

    client.shutdown().await;
    dlq_handle.abort();
    ctx.cleanup().await;
}

// --- Client shutdown guard ---

/// Creating channels after shutdown returns an error.
#[tokio::test]
async fn client_create_channel_fails_after_shutdown() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();

    client.shutdown().await;

    let result = client.create_channel().await;
    assert!(result.is_err(), "create_channel should fail after shutdown");

    let result = client.create_confirm_channel().await;
    assert!(
        result.is_err(),
        "create_confirm_channel should fail after shutdown"
    );

    ctx.cleanup().await;
}

// --- Publisher channel pool ---

/// Publisher with custom channel count still publishes correctly.
#[tokio::test]
async fn publisher_with_channel_count_publishes() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let publisher = RabbitMqPublisher::with_channel_count(client.clone(), 2)
        .await
        .unwrap();

    for i in 0..6 {
        publisher
            .publish::<SimpleWork>(&SimpleMessage {
                body: format!("pool-{i}"),
            })
            .await
            .unwrap();
    }

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(10);
        consumer.run::<SimpleWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(6, Duration::from_secs(10)).await);
    assert_eq!(handler.count(), 6);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Publisher with channel_count=0 clamps to 1 and works.
#[tokio::test]
async fn publisher_with_zero_channels_clamps_to_one() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let publisher = RabbitMqPublisher::with_channel_count(client.clone(), 0)
        .await
        .unwrap();
    publisher
        .publish::<SimpleWork>(&SimpleMessage {
            body: "clamped".into(),
        })
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3)
            .with_prefetch_count(1);
        consumer.run::<SimpleWork, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(1, Duration::from_secs(10)).await);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced batch with channel pool ---

/// Batch publish on sequenced topic with channel pool.
#[tokio::test]
async fn sequenced_batch_publish_with_pool() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = RabbitMqPublisher::with_channel_count(client.clone(), 2)
        .await
        .unwrap();
    let messages: Vec<OrderMessage> = (0..20)
        .map(|i| OrderMessage {
            account: format!("ACC-BATCH-{}", i % 5),
            seq: i,
        })
        .collect();
    publisher
        .publish_batch::<OrderTopic>(&messages)
        .await
        .unwrap();

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<OrderTopic, _>(h, (), opts).await
    });

    assert!(handler.wait_for_count(20, Duration::from_secs(20)).await);
    assert_eq!(handler.count(), 20);

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Consumer group concurrent processing ---

/// Consumer group with concurrent_processing=true processes messages.
#[tokio::test]
async fn registry_concurrent_processing_consumes_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();

    registry
        .register::<SimpleWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=3)
                .with_concurrent_processing(true)
                .with_prefetch_count(5),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();

    registry.start_all();

    let publisher = b.publisher().await.unwrap();
    for i in 0..5 {
        publisher
            .publish::<SimpleWork>(&SimpleMessage {
                body: format!("conc-group-{i}"),
            })
            .await
            .unwrap();
    }

    assert!(handler.wait_for_count(5, Duration::from_secs(15)).await);
    assert_eq!(handler.count(), 5);

    registry.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Duplicate registration error ---

/// Registering the same topic twice returns an error.
#[tokio::test]
async fn registry_duplicate_registration_fails() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();

    registry
        .register::<SimpleWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=2),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();

    let handler2 = CountingHandler::new();
    let h2 = handler2.clone();
    let result = registry
        .register::<SimpleWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=2),
            move || h2.clone(),
            (),
        )
        .await;

    assert!(result.is_err(), "duplicate registration should fail");

    registry.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Consumer group concurrent + handler timeout ---

/// Consumer group with concurrent + handler timeout processes messages correctly.
#[tokio::test]
async fn registry_concurrent_with_timeout_processes_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let handler = CountingHandler::new();
    let h = handler.clone();

    registry
        .register::<SimpleWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=2)
                .with_concurrent_processing(true)
                .with_prefetch_count(5)
                .with_handler_timeout(Duration::from_secs(10)),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();

    registry.start_all();

    let publisher = b.publisher().await.unwrap();
    for i in 0..3 {
        publisher
            .publish::<SimpleWork>(&SimpleMessage {
                body: format!("timeout-group-{i}"),
            })
            .await
            .unwrap();
    }

    assert!(handler.wait_for_count(3, Duration::from_secs(15)).await);
    assert_eq!(handler.count(), 3);

    registry.shutdown_all().await;
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced consumer — multiple keys concurrent ---

#[tokio::test]
async fn sequenced_consumer_multiple_keys_concurrent() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SkipOrders>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    for account_idx in 0..5u32 {
        for seq in 0..3u32 {
            publisher
                .publish::<SkipOrders>(&OrderMessage {
                    account: format!("ACC-MULTI-{account_idx}"),
                    seq: account_idx * 100 + seq,
                })
                .await
                .unwrap();
        }
    }

    let handler = CountingHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(3);
        consumer.run_fifo::<SkipOrders, _>(h, (), opts).await
    });

    assert!(
        handler.wait_for_count(15, Duration::from_secs(15)).await,
        "expected 15 messages, got {}",
        handler.count()
    );

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// ===========================================================================
// Exactly-once delivery (AMQP transactions)
// ===========================================================================
//
// These tests verify that consumers using `with_exactly_once()` produce the
// same observable behavior as the default confirm-mode consumers (ack, retry,
// reject/DLQ) while using AMQP transaction mode under the hood.
//
// Run with: `cargo test --features rabbitmq-transactional --test rabbitmq_integration`

#[cfg(feature = "rabbitmq-transactional")]
mod exactly_once {
    use super::*;

    // ── Topics ──────────────────────────────────────────────────────────────

    define_topic!(
        ExactlyOnceWork,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    define_topic!(
        ExactlyOnceRetry,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once-retry")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    define_topic!(
        ExactlyOnceReject,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once-reject")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    // ── Handler impls ────────────────────────────────────────────────────────

    impl MessageHandler<ExactlyOnceWork> for CountingHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }

    impl MessageHandler<ExactlyOnceRetry> for RetryThenAckHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            let attempt = self.attempt_count.fetch_add(1, Ordering::Relaxed);
            if attempt < self.retry_until {
                Outcome::Retry
            } else {
                self.ack_count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Ack
            }
        }
    }

    impl MessageHandler<ExactlyOnceReject> for DlqCountingHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            Outcome::Reject
        }
        async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
        }
    }

    // ── Tests ────────────────────────────────────────────────────────────────

    /// `create_tx_channel` succeeds and returns a usable channel.
    #[tokio::test]
    async fn client_create_tx_channel() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();

        let _channel = client.create_tx_channel().await.unwrap();

        client.shutdown().await;
        ctx.cleanup().await;
    }

    /// A consumer with exactly-once enabled processes messages and acks them
    /// exactly once — same observable result as the default confirm-mode path.
    #[tokio::test]
    async fn exactly_once_consumer_basic_ack() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology().declare::<ExactlyOnceWork>().await.unwrap();

        let publisher = b.publisher().await.unwrap();
        for i in 0..5 {
            publisher
                .publish::<ExactlyOnceWork>(&SimpleMessage {
                    body: format!("msg-{i}"),
                })
                .await
                .unwrap();
        }

        let handler = CountingHandler::new();
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        let s = shutdown.clone();
        let consume_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_exactly_once();
            consumer.run::<ExactlyOnceWork, _>(h, (), opts).await
        });

        assert!(
            handler.wait_for_count(5, Duration::from_secs(15)).await,
            "expected 5 messages processed, got {}",
            handler.count()
        );
        // Brief settle period — verify no duplicate deliveries.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(handler.count(), 5, "unexpected extra deliveries");

        shutdown.cancel();
        consume_handle.await.unwrap().unwrap();
        client.shutdown().await;
        ctx.cleanup().await;
    }

    /// Retry-then-ack works correctly under exactly-once: the message visits the
    /// hold queue the expected number of times and is ultimately acked once.
    #[tokio::test]
    async fn exactly_once_consumer_retry_then_ack() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology().declare::<ExactlyOnceRetry>().await.unwrap();

        let publisher = b.publisher().await.unwrap();
        publisher
            .publish::<ExactlyOnceRetry>(&SimpleMessage {
                body: "retry-me".into(),
            })
            .await
            .unwrap();

        // Handler retries twice (attempts 0 and 1), then acks on attempt 2.
        let handler = RetryThenAckHandler::new(2);
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        let s = shutdown.clone();
        let consume_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_max_retries(5)
                .with_exactly_once();
            consumer.run::<ExactlyOnceRetry, _>(h, (), opts).await
        });

        // Hold queue TTL is 1 s per retry; allow generous timeout.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if handler.ack_count() >= 1 {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!(
                    "timed out waiting for ack; ack_count={}",
                    handler.ack_count()
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Exactly one final ack, no duplicates.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(handler.ack_count(), 1, "unexpected extra acks");

        shutdown.cancel();
        consume_handle.await.unwrap().unwrap();
        client.shutdown().await;
        ctx.cleanup().await;
    }

    define_topic!(
        ExactlyOnceDefer,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once-defer")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    define_topic!(
        ExactlyOnceMaxRetries,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once-max-retries")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    define_topic!(
        ExactlyOnceShutdown,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once-shutdown")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    define_topic!(
        ExactlyOnceConcurrent,
        SimpleMessage,
        TopologyBuilder::new("test-exactly-once-concurrent")
            .dlq()
            .hold_queue(Duration::from_secs(1))
            .build()
    );

    impl MessageHandler<ExactlyOnceDefer> for DeferOnceHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            let call = self.call_count.fetch_add(1, Ordering::Relaxed);
            if call == 0 {
                Outcome::Defer
            } else {
                self.ack_count.fetch_add(1, Ordering::Relaxed);
                self.signal.notify_waiters();
                Outcome::Ack
            }
        }
    }

    impl MessageHandler<ExactlyOnceMaxRetries> for AlwaysRetryHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.attempt_count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Retry
        }
    }

    impl MessageHandler<ExactlyOnceMaxRetries> for DlqCountingHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
        async fn handle_dead(&self, _msg: SimpleMessage, _meta: DeadMessageMetadata, _: &()) {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
        }
    }

    impl MessageHandler<ExactlyOnceShutdown> for SlowCountingHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            tokio::time::sleep(self.delay).await;
            self.count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }

    impl MessageHandler<ExactlyOnceConcurrent> for CountingHandler {
        type Context = ();
        async fn handle(&self, _msg: SimpleMessage, _meta: MessageMetadata, _: &()) -> Outcome {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.signal.notify_waiters();
            Outcome::Ack
        }
    }

    // ── Tests (continued) ───────────────────────────────────────────────────

    /// Defer outcome under exactly-once: message visits the hold queue exactly
    /// once and is acked on redelivery — no duplicates from the tx path.
    #[tokio::test]
    async fn exactly_once_consumer_defer() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology().declare::<ExactlyOnceDefer>().await.unwrap();

        let publisher = b.publisher().await.unwrap();
        publisher
            .publish::<ExactlyOnceDefer>(&SimpleMessage {
                body: "defer-me".into(),
            })
            .await
            .unwrap();

        let handler = DeferOnceHandler::new();
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        let s = shutdown.clone();
        let consume_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_exactly_once();
            consumer.run::<ExactlyOnceDefer, _>(h, (), opts).await
        });

        // Hold queue TTL is 1 s; allow generous timeout for both deliveries.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if handler.ack_count() >= 1 {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!(
                    "timed out waiting for ack; ack_count={}",
                    handler.ack_count()
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Exactly one final ack, no duplicate deliveries.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(handler.ack_count(), 1, "message must be acked exactly once");

        shutdown.cancel();
        consume_handle.await.unwrap().unwrap();
        client.shutdown().await;
        ctx.cleanup().await;
    }

    /// When max_retries is exhausted under exactly-once the message lands in
    /// the DLQ exactly once — no duplicate DLQ entries from the tx path.
    #[tokio::test]
    async fn exactly_once_consumer_max_retries_to_dlq() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology()
            .declare::<ExactlyOnceMaxRetries>()
            .await
            .unwrap();

        let publisher = b.publisher().await.unwrap();
        publisher
            .publish::<ExactlyOnceMaxRetries>(&SimpleMessage {
                body: "exhaust-me".into(),
            })
            .await
            .unwrap();

        let retry_handler = AlwaysRetryHandler::new();
        let dlq_handler = DlqCountingHandler::new();
        let shutdown = CancellationToken::new();

        // Main consumer — always retries.
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = retry_handler.clone();
        let s = shutdown.clone();
        let main_handle = tokio::spawn(async move {
            // max_retries=2 so only 3 total attempts before DLQ.
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_max_retries(2)
                .with_exactly_once();
            consumer.run::<ExactlyOnceMaxRetries, _>(h, (), opts).await
        });

        // DLQ consumer.
        let dlq_consumer = RabbitMqConsumer::new(client.clone());
        let dlq_h = dlq_handler.clone();
        let dlq_s = shutdown.clone();
        let dlq_handle = tokio::spawn(async move {
            let _s = dlq_s;
            dlq_consumer
                .run_dlq::<ExactlyOnceMaxRetries, _>(dlq_h, ())
                .await
        });

        assert!(
            dlq_handler.wait_for_count(1, Duration::from_secs(20)).await,
            "message must reach the DLQ, got {}",
            dlq_handler.count()
        );
        // Brief settle — verify no duplicates in DLQ.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            dlq_handler.count(),
            1,
            "DLQ must receive message exactly once"
        );

        shutdown.cancel();
        main_handle.await.unwrap().unwrap();
        dlq_handle.abort();
        client.shutdown().await;
        ctx.cleanup().await;
    }

    /// Graceful shutdown drains in-flight messages under exactly-once mode —
    /// every in-progress message is committed before the consumer exits.
    #[tokio::test]
    async fn exactly_once_consumer_graceful_shutdown() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology().declare::<ExactlyOnceShutdown>().await.unwrap();

        let publisher = b.publisher().await.unwrap();
        for i in 0..5 {
            publisher
                .publish::<ExactlyOnceShutdown>(&SimpleMessage {
                    body: format!("msg-{i}"),
                })
                .await
                .unwrap();
        }

        // Slow handler so some messages will be in-flight when we cancel.
        let handler = SlowCountingHandler::new(Duration::from_millis(300));
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        let s = shutdown.clone();
        let consume_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_exactly_once()
                .with_prefetch_count(1);
            consumer.run::<ExactlyOnceShutdown, _>(h, (), opts).await
        });

        // Wait until at least one message is processed, then cancel.
        assert!(
            handler.wait_for_count(1, Duration::from_secs(10)).await,
            "at least one message should process before shutdown"
        );
        shutdown.cancel();

        // Consumer must exit cleanly (no panic, no error).
        consume_handle.await.unwrap().unwrap();
        client.shutdown().await;
        ctx.cleanup().await;
    }

    /// Concurrent prefetch > 1 under exactly-once: multiple messages in-flight
    /// per consumer must all be committed without duplicates.
    #[tokio::test]
    async fn exactly_once_consumer_concurrent_prefetch() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology()
            .declare::<ExactlyOnceConcurrent>()
            .await
            .unwrap();

        let publisher = b.publisher().await.unwrap();
        let n: u32 = 10;
        for i in 0..n {
            publisher
                .publish::<ExactlyOnceConcurrent>(&SimpleMessage {
                    body: format!("msg-{i}"),
                })
                .await
                .unwrap();
        }

        let handler = CountingHandler::new();
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        let s = shutdown.clone();
        let consume_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_exactly_once()
                .with_prefetch_count(3);
            consumer.run::<ExactlyOnceConcurrent, _>(h, (), opts).await
        });

        assert!(
            handler.wait_for_count(n, Duration::from_secs(15)).await,
            "expected {n} messages processed, got {}",
            handler.count()
        );
        // Brief settle — no duplicate deliveries.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(handler.count(), n, "unexpected extra deliveries");

        shutdown.cancel();
        consume_handle.await.unwrap().unwrap();
        client.shutdown().await;
        ctx.cleanup().await;
    }

    /// Messages rejected by the handler are routed to the DLQ exactly once
    /// under exactly-once mode — no duplicate DLQ entries.
    #[tokio::test]
    async fn exactly_once_consumer_reject_to_dlq() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology().declare::<ExactlyOnceReject>().await.unwrap();

        let publisher = b.publisher().await.unwrap();
        for i in 0..3 {
            publisher
                .publish::<ExactlyOnceReject>(&SimpleMessage {
                    body: format!("reject-{i}"),
                })
                .await
                .unwrap();
        }

        let dlq_handler = DlqCountingHandler::new();
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let dlq_consumer = RabbitMqConsumer::new(client.clone());

        // Main consumer — rejects everything to DLQ.
        let main_h = dlq_handler.clone();
        let main_s = shutdown.clone();
        let main_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(main_s)
                .with_exactly_once();
            consumer.run::<ExactlyOnceReject, _>(main_h, (), opts).await
        });

        // DLQ consumer — counts dead messages.
        let dlq_h = dlq_handler.clone();
        let dlq_s = shutdown.clone();
        let dlq_handle = tokio::spawn(async move {
            let _s = dlq_s;
            dlq_consumer
                .run_dlq::<ExactlyOnceReject, _>(dlq_h, ())
                .await
        });

        assert!(
            dlq_handler.wait_for_count(3, Duration::from_secs(15)).await,
            "expected 3 DLQ messages, got {}",
            dlq_handler.count()
        );
        // Brief settle — verify no duplicates in DLQ.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(dlq_handler.count(), 3, "unexpected extra DLQ messages");

        shutdown.cancel();
        main_handle.await.unwrap().unwrap();
        dlq_handle.abort();
        client.shutdown().await;
        ctx.cleanup().await;
    }
}

// --- Defer preserves retry count ---

#[tokio::test]
async fn defer_preserves_retry_count() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<DeferWithHold>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<DeferWithHold>(&SimpleMessage {
            body: "retry-then-defer".into(),
        })
        .await
        .unwrap();

    let handler = RetryThenDeferHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5)
            .with_prefetch_count(1);
        consumer.run::<DeferWithHold, _>(h, (), opts).await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if handler.ack_count() >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for ack after retry-then-defer");
        }
        tokio::select! {
            _ = handler.signal.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }

    // Delivery 0: retry_count=0 → Retry (increments to 1)
    // Delivery 1: retry_count=1 → Defer (should NOT increment)
    // Delivery 2: retry_count=1 → Ack
    let counts = handler.retry_counts();
    assert_eq!(counts.len(), 3, "expected 3 deliveries, got {counts:?}");
    assert_eq!(counts[0], 0, "first delivery should have retry_count=0");
    assert_eq!(counts[1], 1, "after Retry, retry_count should be 1");
    assert_eq!(counts[2], 1, "after Defer, retry_count should still be 1");

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// --- Sequenced defer without hold queues waits the fixed 1 s in place ---

#[tokio::test]
async fn sequenced_defer_without_hold_queue_waits_in_place() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<DeferSeqNoHold>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<DeferSeqNoHold>(&OrderMessage {
            account: "ACC-DEFER-NOHOLD".into(),
            seq: 1,
        })
        .await
        .unwrap();

    let handler = SeqDeferHandler::new();
    let shutdown = CancellationToken::new();
    let consumer = RabbitMqConsumer::new(client.clone());
    let h = handler.clone();
    let s = shutdown.clone();
    let consume_handle = tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(s)
            .with_max_retries(5);
        consumer.run_fifo::<DeferSeqNoHold, _>(h, (), opts).await
    });

    // Defer waits 1 s in place → handled again → Ack
    assert!(
        handler.wait_for_ack(1, Duration::from_secs(30)).await,
        "timed out waiting for ack after sequenced defer without hold queue"
    );

    shutdown.cancel();
    consume_handle.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

// ---------------------------------------------------------------------------
// run_fifo_until_timeout — drain semantics for sequenced topics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn run_fifo_until_timeout_clean_drain() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    // Publish a small batch.
    let publisher = b.publisher().await.unwrap();
    for seq in 0..5u32 {
        publisher
            .publish::<OrderTopic>(&OrderMessage {
                account: "A".into(),
                seq,
            })
            .await
            .unwrap();
    }

    let handler = CountingHandler::new();
    let consumer = RabbitMqConsumer::new(client.clone());

    // Wait until the handler has acked all 5, then send the signal.
    let counter = handler.clone();
    let signal = async move {
        let _ = counter.wait_for_count(5, Duration::from_secs(15)).await;
        // Brief grace period to let the shard finish its ack round trip.
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let opts = ConsumerOptions::<RabbitMqMarker>::new()
        .with_max_retries(3)
        .with_prefetch_count(1);

    let outcome = consumer
        .run_fifo_until_timeout::<OrderTopic, _, _>(
            handler.clone(),
            (),
            opts,
            signal,
            Duration::from_secs(10),
        )
        .await;

    assert!(
        outcome.is_clean(),
        "expected clean outcome, got {outcome:?}"
    );
    assert_eq!(handler.count(), 5);

    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn run_fifo_until_timeout_observes_handler_panic() {
    // Shard-level panic boundary: the RabbitMQ concurrent-sequenced consume
    // loop spawns each handler via `spawn_handler_keyed`, which sends the
    // outcome through a oneshot channel. When the handler panics, the task
    // panics before sending, the receiver closes, and the consume loop treats
    // `TryRecvError::Closed` as `Outcome::Retry`. The panic never escapes
    // `run_internal_concurrent_sequenced` — it always returns `Ok(())`.
    // As a result, `outcome.panics` and `outcome.errors` will both be zero.
    // This test documents and verifies that contract: the harness does not
    // crash or deadlock when handlers panic, and the outcome is clean.
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<OrderTopic>(&OrderMessage {
            account: "A".into(),
            seq: 0,
        })
        .await
        .unwrap();

    #[derive(Clone)]
    struct PanicHandler;
    impl MessageHandler<OrderTopic> for PanicHandler {
        type Context = ();
        async fn handle(&self, _: OrderMessage, _: MessageMetadata, _: &()) -> Outcome {
            panic!("intentional test panic");
        }
    }

    let consumer = RabbitMqConsumer::new(client.clone());
    // max_retries=1 so the message is dispatched once (retry_count 0 < 1),
    // panics (Retry), then redelivered with retry_count=1 >= max_retries -> DLQ.
    let opts = ConsumerOptions::<RabbitMqMarker>::new()
        .with_max_retries(1)
        .with_prefetch_count(1);

    // Generous signal — give the shard time to pull the message, panic, and DLQ it.
    let signal = tokio::time::sleep(Duration::from_secs(10));

    let outcome = consumer
        .run_fifo_until_timeout::<OrderTopic, _, _>(
            PanicHandler,
            (),
            opts,
            signal,
            Duration::from_secs(10),
        )
        .await;

    // The shard absorbs handler panics at the oneshot channel level (see above),
    // so neither panics nor errors are incremented. The harness returns cleanly.
    assert!(
        !outcome.timed_out,
        "harness must not hang on handler panics; got {outcome:?}"
    );
    assert_eq!(
        outcome.panics, 0,
        "RabbitMQ shards absorb handler panics internally; got {outcome:?}"
    );
    assert_eq!(
        outcome.errors, 0,
        "RabbitMQ shards absorb handler panics as Retry; got {outcome:?}"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn run_fifo_until_timeout_flags_timeout_when_drain_overruns() {
    // RabbitMQ's consume loop drains in-flight handlers on shutdown by awaiting
    // their oneshot receiver (see consume_loop_concurrent_sequenced shutdown arm).
    // A handler currently in-flight when shutdown fires keeps running until it
    // completes. With a slow handler (60 s sleep) and a short drain budget
    // (500 ms), the timeout fires before the shard finishes, the JoinSet
    // abort_all's the handles, and timed_out is set to true.
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    publisher
        .publish::<OrderTopic>(&OrderMessage {
            account: "A".into(),
            seq: 0,
        })
        .await
        .unwrap();

    #[derive(Clone)]
    struct SlowHandler;
    impl MessageHandler<OrderTopic> for SlowHandler {
        type Context = ();
        async fn handle(&self, _: OrderMessage, _: MessageMetadata, _: &()) -> Outcome {
            // Block beyond drain timeout.
            tokio::time::sleep(Duration::from_secs(60)).await;
            Outcome::Ack
        }
    }

    let consumer = RabbitMqConsumer::new(client.clone());
    // max_retries=1 so the initial delivery (retry_count=0) passes the
    // max-retries check and the handler is actually dispatched.
    let opts = ConsumerOptions::<RabbitMqMarker>::new()
        .with_max_retries(1)
        .with_prefetch_count(1);

    // Signal fires after handler is in-flight; drain budget << handler sleep.
    let signal = tokio::time::sleep(Duration::from_secs(2));
    let drain = Duration::from_millis(500);

    let outcome = consumer
        .run_fifo_until_timeout::<OrderTopic, _, _>(SlowHandler, (), opts, signal, drain)
        .await;

    // STRICT — handler ignores shutdown, drain budget runs out, shards aborted.
    assert!(outcome.timed_out, "expected timed_out, got {outcome:?}");
    assert_eq!(outcome.exit_code(), 3);

    client.shutdown().await;
    ctx.cleanup().await;
}

/// Consumer group `register_fifo` drains all messages via `run_until_timeout`.
#[tokio::test]
async fn consumer_group_register_fifo_drains_via_run_until_timeout() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let publisher = b.publisher().await.unwrap();
    for seq in 0..5u32 {
        publisher
            .publish::<OrderTopic>(&OrderMessage {
                account: "A".into(),
                seq,
            })
            .await
            .unwrap();
    }

    let handler = CountingHandler::new();
    let mut group = b.consumer_group();
    group
        .register_fifo::<OrderTopic, _>(
            #[allow(clippy::absolute_paths)]
            shove::consumer_group::ConsumerGroupConfig::new(RabbitMqConsumerGroupConfig::default()),
            {
                let h = handler.clone();
                move || h.clone()
            },
        )
        .await
        .unwrap();

    let counter = handler.clone();
    let signal = async move {
        let _ = counter.wait_for_count(5, Duration::from_secs(15)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let outcome = group
        .run_until_timeout(signal, Duration::from_secs(10))
        .await;
    assert!(outcome.is_clean(), "outcome was {outcome:?}");
    assert_eq!(handler.count(), 5);

    client.shutdown().await;
    ctx.cleanup().await;
}

/// `register_fifo` refuses an explicitly-set `concurrent_processing(true)`
/// rather than discarding it, which is what it used to do.
///
/// The refusal matches the serial-FIFO backends, but its *reason* does not: a
/// RabbitMQ FIFO shard already dispatches distinct sequence keys concurrently
/// and serialises each key. So this message has to point at `prefetch_count`,
/// the knob that actually governs that concurrency, rather than claim ordering
/// would break — which would be false here. The last assertion pins that.
#[tokio::test]
async fn consumer_group_register_fifo_rejects_concurrent_processing() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<OrderTopic>().await.unwrap();

    let mut group = b.consumer_group();
    let result = group
        .register_fifo::<OrderTopic, _>(
            #[allow(clippy::absolute_paths)]
            shove::consumer_group::ConsumerGroupConfig::new(
                RabbitMqConsumerGroupConfig::default().with_concurrent_processing(true),
            ),
            CountingHandler::new,
        )
        .await;

    match result {
        Err(shove::ShoveError::Topology(msg)) => {
            assert!(
                msg.contains("test-orders"),
                "message must name the offending topic: {msg}"
            );
            assert!(
                msg.contains("Drop `with_concurrent_processing(true)`")
                    && msg.contains("with_prefetch_count(n)"),
                "message must name prefetch_count as the knob that works: {msg}"
            );
            assert!(
                !msg.contains("break per-key ordering"),
                "a RabbitMQ FIFO shard is concurrent across keys, so the serial \
                 backends' ordering wording would be false here: {msg}"
            );
        }
        other => panic!("expected Topology error, got {other:?}"),
    }

    // A refused registration must still leave the group drainable.
    let outcome = group
        .run_until_timeout(std::future::ready(()), Duration::from_millis(200))
        .await;
    assert!(outcome.is_clean(), "outcome was {outcome:?}");

    client.shutdown().await;
    ctx.cleanup().await;
}

// --- max_reconnect_attempts ---

/// Verify that a consumer configured with `max_reconnect_attempts(N)` exits
/// with a `ShoveError::Connection` after N failed reconnect attempts instead
/// of spinning indefinitely.
///
/// Requires standalone mode: the test stops the broker application mid-run to
/// force reconnect failures. In shared mode (`RABBITMQ_AMQP_URL` is set by the
/// nextest setup script) `stop_broker_app` is unavailable and the test is
/// skipped to protect the shared container used by the rest of the suite.
#[tokio::test]
async fn consumer_exits_after_max_reconnect_attempts_exhausted() {
    if std::env::var("RABBITMQ_AMQP_URL").is_ok() {
        // Cannot stop the shared broker app without disrupting all other tests.
        return;
    }
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<SimpleWork>().await.unwrap();

    let consumer = RabbitMqConsumer::new(client.clone());
    let opts = ConsumerOptions::<RabbitMqMarker>::new().with_max_reconnect_attempts(2);

    let consume_handle = tokio::spawn(async move {
        consumer
            .run::<SimpleWork, _>(CountingHandler::new(), (), opts)
            .await
    });

    // Kill the broker app so all reconnect attempts fail.
    ctx.stop_broker_app().await;

    // Consumer should exit with an error after 2 reconnect attempts (not spin
    // forever). Allow up to 45 s: connection-drop detection (~1–5 s) +
    // backoff delays (1 s + jitter each) + two reconnect attempts.
    let timeout = Duration::from_secs(45);
    let result = tokio::time::timeout(timeout, consume_handle)
        .await
        .unwrap_or_else(|_| panic!("consumer did not exit within {timeout:?}"))
        .expect("consumer task panicked");

    assert!(
        result.is_err(),
        "expected consumer to return an error after exhausting reconnect attempts, got Ok"
    );

    client.shutdown().await;
    ctx.cleanup().await;
}

// ---------------------------------------------------------------------------
// RabbitMqConfig::with_management — Broker<RabbitMq>::queue_stats_provider()
// returns real backlog when management is wired through RabbitMqConfig.
// ---------------------------------------------------------------------------

define_topic!(
    StatsTopic,
    String,
    TopologyBuilder::new("rabbitmq-int-stats").dlq().build()
);

#[tokio::test]
async fn broker_queue_stats_provider_returns_real_management_stats() {
    let ctx = TestContext::new().await;
    let cfg = ctx.rmq_config().with_management(ctx.mgmt_config());

    let shove_broker = Broker::<RabbitMqMarker>::new(cfg)
        .await
        .expect("connect with management");
    shove_broker
        .topology()
        .declare::<StatsTopic>()
        .await
        .expect("declare");

    // Publish 4 messages directly via the broker's publisher so the management
    // API has something to report.
    let publisher = shove_broker.publisher().await.expect("publisher");
    for i in 0..4u32 {
        publisher
            .publish::<StatsTopic>(&format!("msg-{i}"))
            .await
            .expect("publish");
    }

    // The management API's stats interval is non-deterministic; poll until
    // the bridge's stats reflect what we just published.
    let stats_provider = shove_broker.queue_stats_provider();
    let mut last_seen = 0u64;
    for _ in 0..15 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let stats = stats_provider
            .get_queue_stats(StatsTopic::topology().queue())
            .await
            .expect("get_queue_stats");
        last_seen = stats.messages_ready;
        if last_seen >= 4 {
            break;
        }
    }

    assert!(
        last_seen >= 4,
        "management API never reported the published backlog; last_seen={last_seen}"
    );

    ctx.cleanup().await;
}

#[tokio::test]
async fn broker_queue_stats_provider_without_management_errors() {
    let ctx = TestContext::new().await;
    // Deliberately omit .with_management(...) — the bridge should error rather
    // than silently returning zero or stale data.
    let shove_broker = Broker::<RabbitMqMarker>::new(ctx.rmq_config())
        .await
        .expect("connect without management");

    let stats_provider = shove_broker.queue_stats_provider();
    let err = stats_provider
        .get_queue_stats("any-queue")
        .await
        .expect_err("bridge must refuse to produce stats without management");

    assert!(
        matches!(err, ShoveError::Topology(_)),
        "expected Topology error, got {err:?}"
    );
    assert!(
        err.to_string().contains("with_management"),
        "error must direct the caller at RabbitMqConfig::with_management; got: {err}"
    );

    ctx.cleanup().await;
}

// ---------------------------------------------------------------------------
// Connection pool verification
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PoolTestMessage {
    id: u32,
}

define_topic!(
    PoolTestTopic,
    PoolTestMessage,
    TopologyBuilder::new("shove-pool-test").build()
);

#[derive(Clone)]
struct PoolTestHandler {
    count: Arc<AtomicU32>,
}

impl MessageHandler<PoolTestTopic> for PoolTestHandler {
    type Context = ();
    async fn handle(&self, _: PoolTestMessage, _: MessageMetadata, _: &()) -> Outcome {
        self.count.fetch_add(1, Ordering::Relaxed);
        Outcome::Ack
    }
}

/// At `max_consumers = 120` the connection pool should hold
/// `ceil(120 / 50) = 3` AMQP connections, and messages published to the
/// topic must flow through consumers spread across that pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pool_spans_three_connections_and_routes_traffic() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config())
        .await
        .expect("connect");

    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<PoolTestTopic>()
        .await
        .expect("declare");
    let publisher = b.publisher().await.expect("publisher");

    let count = Arc::new(AtomicU32::new(0));
    let count_for_factory = count.clone();
    let mut registry = ConsumerGroupRegistry::new(client);
    let config = RabbitMqConsumerGroupConfig::new(120..=120).with_prefetch_count(10);
    registry
        .register::<PoolTestTopic, _>(
            config,
            move || PoolTestHandler {
                count: count_for_factory.clone(),
            },
            (),
        )
        .await
        .expect("register");

    {
        let group = registry
            .groups()
            .get(PoolTestTopic::topology().queue())
            .expect("group present");
        assert_eq!(
            group.pool_len(),
            3,
            "max_consumers=120 should produce 3 AMQP connections"
        );
    }

    // Publish 300 messages — small enough to keep the test fast, large enough
    // that with 120 round-robined consumers we exercise every pool slot.
    let messages: Vec<PoolTestMessage> = (0..300).map(|id| PoolTestMessage { id }).collect();
    publisher
        .publish_batch::<PoolTestTopic>(&messages)
        .await
        .expect("publish_batch");

    registry.start_all();

    // Wait up to 30 s for all 300 messages to be consumed. Polling rather
    // than relying on a Notify avoids embedding consumer-internal state in
    // the test.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut consumed = 0u32;
    while Instant::now() < deadline {
        consumed = count.load(Ordering::Relaxed);
        if consumed >= 300 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        consumed, 300,
        "expected 300 messages consumed across the 3-connection pool, got {consumed}"
    );

    registry.shutdown_all().await;
    ctx.cleanup().await;
}

// ---------------------------------------------------------------------------
// Publisher pool concurrency: mutex must not be held during confirm await
// ---------------------------------------------------------------------------

/// With a single-channel pool, N concurrent publishes must NOT serialize
/// through the `Mutex<Channel>` for the full publish-confirm round-trip.
///
/// The fix releases the mutex after cloning the channel and before any
/// network I/O.  Observable effect: N concurrent publishes complete in
/// roughly the same wall-clock time as 1 sequential publish (all confirms
/// arrive together), whereas under the unfixed code they serialize to
/// ~N × RTT.
///
/// Test strategy:
/// 1. Measure sequential time for N publishes (establishes per-publish RTT).
/// 2. Measure concurrent time for the same N publishes on the same
///    single-channel publisher.
/// 3. Assert concurrent < sequential / 2 — if the mutex were still held
///    during the confirm wait both durations would be equal and the
///    assertion would fail.
#[tokio::test]
async fn publisher_single_channel_pool_does_not_serialize_concurrent_publishes() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config())
        .await
        .expect("connect");

    ctx.broker_from(client.clone())
        .topology()
        .declare::<PublisherConcurrencyTopic>()
        .await
        .expect("declare topology");

    // One channel slot — every concurrent publish targets the same Mutex<Channel>.
    let publisher = Arc::new(
        RabbitMqPublisher::with_channel_count(client, 1)
            .await
            .expect("publisher"),
    );

    let msg = SimpleMessage {
        body: "ping".into(),
    };
    const N: usize = 4;

    // --- Sequential baseline: establishes per-publish RTT ---
    let seq_start = Instant::now();
    for _ in 0..N {
        publisher
            .publish::<PublisherConcurrencyTopic>(&msg)
            .await
            .expect("sequential publish");
    }
    let seq_elapsed = seq_start.elapsed();

    // --- Concurrent: all N publishes fire at the same time ---
    let conc_start = Instant::now();
    let handles: Vec<_> = (0..N)
        .map(|_| {
            let p = Arc::clone(&publisher);
            let m = msg.clone();
            tokio::spawn(async move {
                p.publish::<PublisherConcurrencyTopic>(&m)
                    .await
                    .expect("concurrent publish")
            })
        })
        .collect();
    for h in handles {
        h.await.expect("task panicked");
    }
    let conc_elapsed = conc_start.elapsed();

    // Concurrent must be at least 2× faster than sequential.
    // If the mutex is held during the confirm await the two durations are
    // nearly identical (both serialized), failing the assertion.
    assert!(
        conc_elapsed * 2 < seq_elapsed,
        "concurrent ({conc_elapsed:?}) must be >2× faster than sequential ({seq_elapsed:?}); \
         if durations are similar the Mutex<Channel> is still held during the confirm await"
    );

    ctx.cleanup().await;
}

// ===========================================================================
// Consumer-group autoscaling via `enable_autoscaling` + `spawn_autoscaler`
// ===========================================================================

/// Autoscaling lifecycle via the generic `ConsumerGroup::enable_autoscaling` API.
///
/// Exercises:
/// - `HasCoordinatedGroups::spawn_autoscaler` for RabbitMQ (infallible bridge
///   path) and its scale-up decision over real management-API stats
/// - Clean drain: every published message handled (distinct-body count
///   reaches 20) with a bounded redelivery allowance; DLQ contents are not
///   inspected here
///
/// Scale-down is not reached here at all: the management API's stats refresh
/// lag — the reason for the pre-run sleep below — makes any bounded
/// post-drain wait for ScaleDown load-sensitive, which is the defect class
/// this test was rewritten to remove. The retiring bookkeeping it would
/// drive is pinned by this backend's `scale_down_*` unit tests; real-broker
/// scale-down coverage is tracked separately.
#[tokio::test]
async fn consumer_group_autoscaling_scales_up_and_drains_clean() {
    use std::collections::HashSet;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::AtomicBool;

    let ctx = TestContext::new().await;

    // Connect with management config so spawn_autoscaler can poll queue stats.
    let config = ctx.rmq_config().with_management(ctx.mgmt_config());
    let broker = Broker::<RabbitMqMarker>::new(config).await.unwrap();

    broker
        .topology()
        .declare::<ConsumerGroupAutoscalingTopic>()
        .await
        .unwrap();

    // AMQP is at-least-once (a consumer cancelled by scale-down requeues its
    // unacked in-flight delivery), so gate on distinct message bodies rather
    // than deliveries: a raw delivery counter could both overshoot 20 and
    // trip the shutdown signal on 20 - K distinct + K duplicate deliveries.
    // The raw count is still recorded to bound redelivery below.
    let seen = Arc::new(StdMutex::new(HashSet::new()));
    let deliveries = Arc::new(AtomicU32::new(0));

    let mut group = broker.consumer_group();
    {
        let seen = seen.clone();
        let deliveries = deliveries.clone();
        group
            .register::<ConsumerGroupAutoscalingTopic, _>(
                ConsumerGroupConfig::new(
                    RabbitMqConsumerGroupConfig::new(1..=4).with_prefetch_count(1),
                ),
                move || {
                    #[derive(Clone)]
                    struct SlowHandler {
                        seen: Arc<StdMutex<HashSet<String>>>,
                        deliveries: Arc<AtomicU32>,
                    }
                    impl MessageHandler<ConsumerGroupAutoscalingTopic> for SlowHandler {
                        type Context = ();
                        async fn handle(
                            &self,
                            msg: SimpleMessage,
                            _: MessageMetadata,
                            _: &(),
                        ) -> Outcome {
                            // Count the delivery before the slow part, so a
                            // redelivery cancelled mid-handle still counts.
                            self.deliveries.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            self.seen.lock().unwrap().insert(msg.body);
                            Outcome::Ack
                        }
                    }
                    SlowHandler {
                        seen: seen.clone(),
                        deliveries: deliveries.clone(),
                    }
                },
            )
            .await
            .unwrap();
    }

    // Publish a burst large enough to build a sustained backlog.
    let publisher = broker.publisher().await.unwrap();
    for i in 0..20u32 {
        publisher
            .publish::<ConsumerGroupAutoscalingTopic>(&SimpleMessage {
                body: format!("cg-as-{i}"),
            })
            .await
            .unwrap();
    }

    // Give management API time to reflect the queued messages before the
    // autoscaler's first poll fires.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let cfg = AutoscalerConfig {
        poll_interval: Duration::from_millis(300),
        scale_up_multiplier: 1.5,
        scale_down_multiplier: 0.3,
        hysteresis_duration: Duration::from_millis(300),
        cooldown_duration: Duration::from_millis(500),
    };

    // Shut down on the observable — all 20 distinct messages handled — not on
    // a fixed wall-clock window: on a loaded runner, connection setup plus the
    // management-API lag the pre-sleep above absorbs can outlast any
    // "reasonable" fixed budget (the Kafka twin flaked in CI exactly this
    // way). The 60 s ceiling is a failure bound, not the expected duration.
    let reached_in_time = Arc::new(AtomicBool::new(false));
    let signal = {
        let seen = seen.clone();
        let reached_in_time = reached_in_time.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            loop {
                if seen.lock().unwrap().len() >= 20 {
                    reached_in_time.store(true, Ordering::SeqCst);
                    return;
                }
                if tokio::time::Instant::now() >= deadline {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    // The 30 s drain budget is also a failure bound: shutdown now fires at
    // peak activity (4 consumers mid-handle) rather than after an idle tail.
    let outcome = group
        .enable_autoscaling(cfg)
        .run_until_timeout(signal, Duration::from_secs(30))
        .await;

    // Count first, cleanliness second: on the no-delivery failure path the
    // handled count is the diagnostic and an unclean shutdown in that same
    // state must not mask it (the outcome rides along in the message).
    let handled = seen.lock().unwrap().len();
    assert!(
        reached_in_time.load(Ordering::SeqCst),
        "all 20 published messages must be handled within the 60 s ceiling \
         (distinct handled after the shutdown drain: {handled}/20; \
         0 = the group never started consuming, 1-19 = the drain stalled, \
         20 = handled only after the ceiling elapsed or the shutdown signal \
         was cancelled early; outcome: {outcome:?})"
    );
    assert!(
        outcome.is_clean(),
        "autoscaling group must drain cleanly (handled {handled}/20); outcome: {outcome:?}"
    );
    // Guard against unbounded systematic redelivery (e.g. acks silently
    // dropped so every delivery requeues), which the old exact-count assert
    // caught. Legitimate requeue replay — the un-acked in-flight delivery per
    // cancelled consumer — stays far below 3x.
    let total = deliveries.load(Ordering::Relaxed);
    assert!(
        total <= 60,
        "{total} deliveries for 20 published messages — at-least-once \
         tolerates bounded requeue replay, not systematic redelivery"
    );

    broker.close().await;
    ctx.cleanup().await;
}

// ===========================================================================
// SBE codec — binary frames over a real broker
// ===========================================================================

#[cfg(feature = "sbe")]
mod sbe_codec {
    use super::*;
    use shove::{SbeCodec, SbeFrame, SbeHeader, SbeMessage};
    use std::sync::Mutex as StdMutex;

    struct SbeOrder;
    impl SbeMessage for SbeOrder {
        const SCHEMA_ID: u16 = 42;
        const TEMPLATE_ID: u16 = 7;
    }

    shove::define_topic!(
        SbeTopic,
        SbeFrame<SbeOrder>,
        TopologyBuilder::new("rmq-sbe").dlq().build(),
        codec = SbeCodec
    );

    fn encode_frame(price: u64, quantity: u64) -> SbeFrame<SbeOrder> {
        let header = SbeHeader {
            block_length: 16,
            template_id: SbeOrder::TEMPLATE_ID,
            schema_id: SbeOrder::SCHEMA_ID,
            version: 1,
        };
        let mut buf = header.to_bytes(SbeOrder::BYTE_ORDER).to_vec();
        buf.extend_from_slice(&price.to_le_bytes());
        buf.extend_from_slice(&quantity.to_le_bytes());
        SbeFrame::new(buf).expect("valid frame")
    }

    fn decode_fields(frame: &SbeFrame<SbeOrder>) -> (u64, u64) {
        let field = |offset: usize| {
            frame.body()[offset..offset + 8]
                .try_into()
                .map(u64::from_le_bytes)
                .expect("body holds two u64 fields")
        };
        (field(0), field(8))
    }

    #[derive(Clone, Default)]
    struct SbeCapture {
        seen: Arc<StdMutex<Vec<(u64, u64, u16)>>>,
    }

    impl SbeCapture {
        async fn wait_for(&self, target: usize, timeout: Duration) -> bool {
            let deadline = std::time::Instant::now() + timeout;
            loop {
                if self.seen.lock().unwrap().len() >= target {
                    return true;
                }
                if std::time::Instant::now() >= deadline {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    impl MessageHandler<SbeTopic> for SbeCapture {
        type Context = ();
        async fn handle(&self, msg: SbeFrame<SbeOrder>, _: MessageMetadata, _: &()) -> Outcome {
            let (price, quantity) = decode_fields(&msg);
            self.seen
                .lock()
                .unwrap()
                .push((price, quantity, msg.header().version));
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn sbe_frame_round_trips_through_broker() {
        let ctx = TestContext::new().await;
        let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
        let b = ctx.broker_from(client.clone());
        b.topology().declare::<SbeTopic>().await.unwrap();

        let publisher = b.publisher().await.unwrap();
        publisher
            .publish::<SbeTopic>(&encode_frame(250_000, 12))
            .await
            .unwrap();

        let handler = SbeCapture::default();
        let shutdown = CancellationToken::new();
        let consumer = RabbitMqConsumer::new(client.clone());
        let h = handler.clone();
        let s = shutdown.clone();
        let consume_handle = tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_max_retries(3)
                .with_prefetch_count(1);
            consumer.run::<SbeTopic, _>(h, (), opts).await
        });

        assert!(
            handler.wait_for(1, Duration::from_secs(10)).await,
            "should receive the SBE frame"
        );
        shutdown.cancel();
        consume_handle.await.unwrap().unwrap();

        assert_eq!(handler.seen.lock().unwrap().clone(), vec![(250_000, 12, 1)]);
        client.shutdown().await;
        ctx.cleanup().await;
    }
}

/// The direct and FIFO entry points refuse a set broadcast start, as the
/// supervisor and group paths do: `with_broadcast_start` reaches
/// `RabbitMqConsumer::run` and `run_fifo` as a `Topology` error before any
/// channel is opened, synchronously, which the timeout pins.
#[tokio::test]
async fn direct_and_fifo_entry_points_refuse_a_broadcast_start() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        RabbitMqConsumer::new(client.clone()).run::<SimpleWork, _>(
            CountingHandler::new(),
            (),
            ConsumerOptions::<RabbitMqMarker>::new().with_broadcast_start(BroadcastStart::Head),
        ),
    )
    .await
    .expect("the refusal is synchronous")
    .expect_err("a set broadcast start must be refused on the direct path");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(
        msg.contains("test-simple")
            && msg.contains("with_broadcast_start(Head)")
            && msg.contains("RabbitMqConsumer::run"),
        "the error names the topic, the start and the entry point: {msg}"
    );

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        RabbitMqConsumer::new(client).run_fifo::<OrderTopic, _>(
            CountingHandler::new(),
            (),
            ConsumerOptions::<RabbitMqMarker>::new().with_broadcast_start(BroadcastStart::Tail),
        ),
    )
    .await
    .expect("the refusal is synchronous")
    .expect_err("a set broadcast start must be refused on the FIFO path");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(
        msg.contains("test-orders")
            && msg.contains("with_broadcast_start(Tail)")
            && msg.contains("RabbitMqConsumer::run_fifo"),
        "the error names the topic, the start and the entry point: {msg}"
    );
}

define_topic!(
    ExternalWork,
    SimpleMessage,
    TopologyBuilder::new("test-external").external().build()
);

/// `external()` is refused at `declare` on RabbitMQ, which verifies no
/// infra-owned queue yet: a `queue.declare` would be the write the flag
/// promises never to make. The refusal comes before that frame, so a passive
/// declare on a fresh channel afterwards finds no such queue.
#[tokio::test]
async fn declaring_an_external_topology_is_refused_before_any_queue_exists() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let err = b
        .topology()
        .declare::<ExternalWork>()
        .await
        .expect_err("external() must be refused on RabbitMQ");
    let ShoveError::Topology(msg) = err else {
        panic!("expected ShoveError::Topology, got {err:?}");
    };
    assert!(
        msg.contains("test-external")
            && msg.contains("external()")
            && msg.contains("RabbitMQ")
            && msg.contains("passive"),
        "the error names the topic, the flag, the backend and the missing step: {msg}"
    );

    // A passive declare only checks that the queue exists; it fails, and
    // closes the channel, when it does not.
    let channel = client.create_channel().await.unwrap();
    let passive = channel
        .queue_declare(
            "test-external".into(),
            QueueDeclareOptions {
                passive: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await;
    assert!(
        passive.is_err(),
        "the refused declare created no queue, so a passive declare must fail: {passive:?}"
    );
}

// ---------------------------------------------------------------------------
// External topologies: refused at every consume entry point
// ---------------------------------------------------------------------------

define_topic!(
    ExternalConsumeWork,
    SimpleMessage,
    TopologyBuilder::new("test-external-consume")
        .external()
        .dlq()
        .build()
);

define_topic!(
    ExternalConsumeFanout,
    SimpleMessage,
    TopologyBuilder::new("test-external-fanout")
        .external()
        .broadcast()
        .build()
);

/// Counts every delivery and always asks for a `Retry`, the outcome the
/// router carries by publishing into a hold queue.
#[derive(Clone)]
struct ExternalRetryCounter(Arc<AtomicUsize>);

impl MessageHandler<ExternalConsumeWork> for ExternalRetryCounter {
    type Context = ();
    async fn handle(&self, _: SimpleMessage, _: MessageMetadata, _: &()) -> Outcome {
        self.0.fetch_add(1, Ordering::SeqCst);
        Outcome::Retry
    }
}

impl MessageHandler<ExternalConsumeFanout> for ExternalRetryCounter {
    type Context = ();
    async fn handle(&self, _: SimpleMessage, _: MessageMetadata, _: &()) -> Outcome {
        self.0.fetch_add(1, Ordering::SeqCst);
        Outcome::Retry
    }
}

impl BatchMessageHandler<ExternalConsumeWork> for ExternalRetryCounter {
    type Context = ();
    async fn handle_batch(
        &self,
        messages: Vec<(SimpleMessage, MessageMetadata)>,
        _: &(),
    ) -> Outcome {
        self.0.fetch_add(messages.len(), Ordering::SeqCst);
        Outcome::Retry
    }
}

fn expect_external_refusal(err: ShoveError, queue: &str, entry_point: &str) {
    let ShoveError::Topology(msg) = err else {
        panic!("{entry_point}: expected ShoveError::Topology, got {err:?}");
    };
    assert!(
        msg.contains(queue)
            && msg.contains("external()")
            && msg.contains("RabbitMQ")
            && msg.contains("basic.nack"),
        "{entry_point}: the error names the topic, the flag, the backend and the missing \
         primitive: {msg}"
    );
}

/// Infra owns the queue here, so nothing goes through `declare`, and the
/// consumer is the only thing between a `Retry` and a publish into a hold
/// queue shove never declared. Every entry point refuses the external
/// topology before its first channel operation, and the queue still holds
/// the one message infra published.
#[tokio::test]
async fn consuming_an_external_topology_is_refused_at_every_entry_point() {
    const QUEUE: &str = "test-external-consume";
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());

    let channel = client.create_channel().await.unwrap();
    channel
        .queue_declare(
            QUEUE.into(),
            QueueDeclareOptions {
                durable: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("infra declares the queue");
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("confirm mode");
    channel
        .basic_publish(
            "".into(),
            QUEUE.into(),
            BasicPublishOptions::default(),
            br#"{"body":"infra"}"#,
            lapin::BasicProperties::default().with_delivery_mode(2),
        )
        .await
        .expect("infra publishes one message")
        .await
        .expect("publish confirmed");
    let message_count = |channel: &lapin::Channel| {
        let channel = channel.clone();
        async move {
            channel
                .queue_declare(
                    QUEUE.into(),
                    QueueDeclareOptions {
                        passive: true,
                        ..QueueDeclareOptions::default()
                    },
                    FieldTable::default(),
                )
                .await
                .expect("passive declare")
                .message_count()
        }
    };

    let hits = Arc::new(AtomicUsize::new(0));
    let handler = ExternalRetryCounter(hits.clone());

    match tokio::time::timeout(
        Duration::from_secs(10),
        RabbitMqConsumer::new(client.clone()).run::<ExternalConsumeWork, _>(
            handler.clone(),
            (),
            ConsumerOptions::<RabbitMqMarker>::new(),
        ),
    )
    .await
    {
        Ok(result) => expect_external_refusal(
            result.expect_err("run must refuse an external topology"),
            QUEUE,
            "RabbitMqConsumer::run",
        ),
        Err(_) => {
            let count = message_count(&channel).await;
            panic!(
                "run did not refuse the external topology and kept consuming; the infra-owned \
                 queue holds {count} message(s) after {} deliveries",
                hits.load(Ordering::SeqCst)
            );
        }
    }

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        RabbitMqConsumer::new(client.clone())
            .run_dlq::<ExternalConsumeWork, _>(handler.clone(), ()),
    )
    .await
    .expect("the DLQ refusal is synchronous")
    .expect_err("run_dlq must refuse an external topology");
    expect_external_refusal(err, QUEUE, "RabbitMqConsumer::run_dlq");

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        b.batch_consumer().run::<ExternalConsumeWork, _>(
            handler.clone(),
            (),
            BatchConsumerOptions::new(),
        ),
    )
    .await
    .expect("the batch refusal is synchronous")
    .expect_err("the batch consumer must refuse an external topology");
    expect_external_refusal(err, QUEUE, "BatchConsumer::run");

    let mut subscriber = b.broadcast_subscriber();
    let err = subscriber
        .subscribe::<ExternalConsumeFanout, _>(handler.clone(), ConsumerOptions::new())
        .expect_err("subscribe must refuse an external topology");
    expect_external_refusal(
        err,
        "test-external-fanout",
        "BroadcastSubscriber::subscribe",
    );

    let mut group = b.consumer_group();
    let factory_hits = hits.clone();
    let err = group
        .register::<ExternalConsumeWork, _>(
            ConsumerGroupConfig::new(RabbitMqConsumerGroupConfig::new(1..=1)),
            move || ExternalRetryCounter(factory_hits.clone()),
        )
        .await
        .expect_err("register must refuse an external topology");
    expect_external_refusal(err, QUEUE, "ConsumerGroup::register");

    assert_eq!(
        message_count(&channel).await,
        1,
        "the consumer wrote nothing and consumed nothing from the infra-owned queue"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0, "no handler ran");
}

// ---------------------------------------------------------------------------
// Sequenced retry waits in place
//
// A `Retry` or `Defer` on a sequenced topic keeps the delivery un-acked on the
// shard channel through the hold delay and hands the same delivery to the
// handler again. Nothing is published to a hold queue.
// ---------------------------------------------------------------------------

macro_rules! in_place_topic {
    ($name:ident, $queue:literal, $failure:expr, [$($hold:expr),*]) => {
        define_sequenced_topic!(
            $name,
            OrderMessage,
            |msg: &OrderMessage| msg.account.clone(),
            TopologyBuilder::new($queue)
                .dlq()
                $(.hold_queue(Duration::from_secs($hold)))*
                .sequenced($failure)
                .routing_shards(1)
                .build()
        );
    };
}

in_place_topic!(
    InPlaceRestartOrders,
    "test-in-place-restart",
    SequenceFailure::Skip,
    [3]
);
in_place_topic!(
    InPlaceWaitOrders,
    "test-in-place-wait",
    SequenceFailure::Skip,
    [2]
);
in_place_topic!(
    InPlaceLadderOrders,
    "test-in-place-ladder",
    SequenceFailure::Skip,
    [1, 2]
);
in_place_topic!(
    InPlaceSkipOrders,
    "test-in-place-skip",
    SequenceFailure::Skip,
    [1]
);
in_place_topic!(
    InPlaceFailAllOrders,
    "test-in-place-failall",
    SequenceFailure::FailAll,
    [1]
);
in_place_topic!(
    InPlaceShutdownOrders,
    "test-in-place-shutdown",
    SequenceFailure::Skip,
    [3]
);
in_place_topic!(
    InPlaceStandbyOrders,
    "test-in-place-standby",
    SequenceFailure::Skip,
    [3]
);
in_place_topic!(
    InPlaceAbortOrders,
    "test-in-place-abort",
    SequenceFailure::Skip,
    [3]
);
in_place_topic!(
    InPlaceUpgradeOrders,
    "test-in-place-upgrade",
    SequenceFailure::Skip,
    [1]
);
in_place_topic!(
    InPlaceForgedOrders,
    "test-in-place-forged",
    SequenceFailure::Skip,
    [2]
);
in_place_topic!(
    InPlaceNoEvictOrders,
    "test-in-place-no-evict",
    SequenceFailure::Skip,
    [3]
);

in_place_topic!(
    InPlaceBudgetOrders,
    "test-in-place-budget",
    SequenceFailure::Skip,
    [1]
);

define_topic!(
    BudgetWork,
    OrderMessage,
    TopologyBuilder::new("test-budget-work")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

define_topic!(
    BudgetTxWork,
    OrderMessage,
    TopologyBuilder::new("test-budget-tx-work")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

define_topic!(
    BudgetGroupWork,
    OrderMessage,
    TopologyBuilder::new("test-budget-group-work")
        .dlq()
        .hold_queue(Duration::from_secs(1))
        .build()
);

in_place_topic!(
    InPlaceLastAttemptOrders,
    "test-in-place-last-attempt",
    SequenceFailure::Skip,
    [1]
);

type Script = Arc<dyn Fn(u32, u32, &MessageMetadata) -> Outcome + Send + Sync>;

#[derive(Clone, Debug)]
struct Seen {
    seq: u32,
    retry_count: u32,
    redelivered: bool,
    at: Instant,
}

/// Records every handling and answers from a script of
/// `(seq, earlier handlings of that seq, metadata)`.
#[derive(Clone)]
struct InPlaceHandler {
    seen: Arc<std::sync::Mutex<Vec<Seen>>>,
    dead: Arc<std::sync::Mutex<Vec<u32>>>,
    calls: Arc<std::sync::Mutex<HashMap<u32, u32>>>,
    script: Script,
    busy: Duration,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl InPlaceHandler {
    fn new(script: impl Fn(u32, u32, &MessageMetadata) -> Outcome + Send + Sync + 'static) -> Self {
        Self {
            seen: Arc::new(std::sync::Mutex::new(Vec::new())),
            dead: Arc::new(std::sync::Mutex::new(Vec::new())),
            calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
            script: Arc::new(script),
            busy: Duration::ZERO,
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Makes every handling take `busy`, so overlapping runs are observable.
    fn busy_for(mut self, busy: Duration) -> Self {
        self.busy = busy;
        self
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn order(&self) -> Vec<u32> {
        self.seen().iter().map(|s| s.seq).collect()
    }

    fn dead(&self) -> Vec<u32> {
        self.dead.lock().unwrap().clone()
    }

    async fn wait_handled(&self, target: usize, secs: u64) {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while self.seen().len() < target {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {target} handlings, got {:?}",
                self.order()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_dead(&self, target: usize, secs: u64) {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while self.dead().len() < target {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {target} dead letters, got {:?}",
                self.dead()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl<T: Topic<Message = OrderMessage>> MessageHandler<T> for InPlaceHandler {
    type Context = ();

    async fn handle(&self, msg: OrderMessage, meta: MessageMetadata, _: &()) -> Outcome {
        let attempt = {
            let mut calls = self.calls.lock().unwrap();
            let n = calls.entry(msg.seq).or_insert(0);
            let attempt = *n;
            *n += 1;
            attempt
        };
        self.seen.lock().unwrap().push(Seen {
            seq: msg.seq,
            retry_count: meta.retry_count,
            redelivered: meta.redelivered,
            at: Instant::now(),
        });
        let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(self.busy).await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        (self.script)(msg.seq, attempt, &meta)
    }

    async fn handle_dead(&self, msg: OrderMessage, _meta: DeadMessageMetadata, _: &()) {
        self.dead.lock().unwrap().push(msg.seq);
    }
}

fn spawn_in_place_consumer<T>(
    client: &RabbitMqClient,
    handler: &InPlaceHandler,
    shutdown: CancellationToken,
    max_retries: u32,
) -> tokio::task::JoinHandle<Result<(), ShoveError>>
where
    T: SequencedTopic<Message = OrderMessage>,
{
    let consumer = RabbitMqConsumer::new(client.clone());
    let handler = handler.clone();
    tokio::spawn(async move {
        let opts = ConsumerOptions::<RabbitMqMarker>::new()
            .with_shutdown(shutdown)
            .with_max_retries(max_retries);
        consumer.run_fifo::<T, _>(handler, (), opts).await
    })
}

fn spawn_in_place_dlq<T>(
    client: &RabbitMqClient,
    handler: &InPlaceHandler,
) -> tokio::task::JoinHandle<Result<(), ShoveError>>
where
    T: Topic<Message = OrderMessage>,
{
    let consumer = RabbitMqConsumer::new(client.clone());
    let handler = handler.clone();
    tokio::spawn(async move { consumer.run_dlq::<T, _>(handler, ()).await })
}

async fn publish_order<T>(publisher: &Publisher<RabbitMqMarker>, account: &str, seq: u32)
where
    T: Topic<Message = OrderMessage>,
{
    publisher
        .publish::<T>(&OrderMessage {
            account: account.into(),
            seq,
        })
        .await
        .unwrap();
}

/// Retries `seq` exactly once, on its first handling; every other message acks.
fn retry_first_handling_of(seq: u32) -> impl Fn(u32, u32, &MessageMetadata) -> Outcome {
    move |s, attempt, _| {
        if s == seq && attempt == 0 {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    }
}

/// The restart test the hold-queue design could not pass: the broker, not the
/// consumer's memory, keeps the waiting message ahead of the key's later ones.
#[tokio::test]
async fn sequenced_retry_waiting_across_restart_is_handled_before_a_later_message() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceRestartOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let first_shutdown = CancellationToken::new();
    let first = spawn_in_place_consumer::<InPlaceRestartOrders>(
        &client,
        &handler,
        first_shutdown.clone(),
        5,
    );
    publish_order::<InPlaceRestartOrders>(&publisher, "ACC-RESTART", 1).await;
    handler.wait_handled(1, 30).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    first_shutdown.cancel();
    first.await.unwrap().unwrap();

    let second_shutdown = CancellationToken::new();
    let second = spawn_in_place_consumer::<InPlaceRestartOrders>(
        &client,
        &handler,
        second_shutdown.clone(),
        5,
    );
    publish_order::<InPlaceRestartOrders>(&publisher, "ACC-RESTART", 2).await;
    handler.wait_handled(3, 40).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(handler.order(), vec![1, 1, 2]);

    second_shutdown.cancel();
    second.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Messages for the waiting key buffer behind it in publish order, and the
/// other keys on the shard keep being handled through the wait.
#[tokio::test]
async fn sequenced_retry_waits_in_place_while_other_keys_flow() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceWaitOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceWaitOrders>(&client, &handler, shutdown.clone(), 5);
    publish_order::<InPlaceWaitOrders>(&publisher, "ACC-K", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceWaitOrders>(&publisher, "ACC-K", 2).await;
    publish_order::<InPlaceWaitOrders>(&publisher, "ACC-J", 11).await;
    publish_order::<InPlaceWaitOrders>(&publisher, "ACC-J", 12).await;
    handler.wait_handled(5, 30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(handler.order(), vec![1, 11, 12, 1, 2]);

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Each attempt waits the delay of its tier, and the handler sees the count
/// the consumer keeps for the delivery.
#[tokio::test]
async fn sequenced_retry_honours_the_tier_delay_and_reports_the_retry_count() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceLadderOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(|_, attempt, _| {
        if attempt < 2 {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    });

    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceLadderOrders>(&client, &handler, shutdown.clone(), 5);
    publish_order::<InPlaceLadderOrders>(&publisher, "ACC-LADDER", 1).await;
    handler.wait_handled(3, 30).await;

    let seen = handler.seen();
    assert_eq!(
        seen.iter().map(|s| s.retry_count).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(
        seen.iter().map(|s| s.redelivered).collect::<Vec<_>>(),
        vec![false, true, true]
    );
    let first_gap = seen[1].at.duration_since(seen[0].at);
    let second_gap = seen[2].at.duration_since(seen[1].at);
    assert!(
        first_gap >= Duration::from_secs(1) && first_gap < Duration::from_secs(4),
        "first retry came after {first_gap:?}, expected the 1 s tier"
    );
    assert!(
        second_gap >= Duration::from_secs(2) && second_gap < Duration::from_secs(5),
        "second retry came after {second_gap:?}, expected the 2 s tier"
    );

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// A message that always retries is handled once plus `max_retries` times, then
/// dead-lettered, and its key is released (or poisoned under `FailAll`).
async fn exhausted_retries_dead_letter_then_release_the_key<T>(poisons: bool)
where
    T: SequencedTopic<Message = OrderMessage>,
{
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<T>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(|seq, _, _| {
        if seq == 1 {
            Outcome::Retry
        } else {
            Outcome::Ack
        }
    });

    let dlq = spawn_in_place_dlq::<T>(&client, &handler);
    let shutdown = CancellationToken::new();
    let consumer = spawn_in_place_consumer::<T>(&client, &handler, shutdown.clone(), 3);
    publish_order::<T>(&publisher, "ACC-LIMIT", 1).await;
    publish_order::<T>(&publisher, "ACC-LIMIT", 2).await;
    publish_order::<T>(&publisher, "ACC-OTHER", 3).await;

    let expected_dead: Vec<u32> = if poisons { vec![1, 2] } else { vec![1] };
    handler.wait_dead(expected_dead.len(), 30).await;
    handler.wait_handled(if poisons { 5 } else { 6 }, 30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut dead = handler.dead();
    dead.sort_unstable();
    assert_eq!(dead, expected_dead);
    let seen = handler.seen();
    let own: Vec<(u32, u32)> = seen
        .iter()
        .filter(|s| s.seq == 1)
        .map(|s| (s.seq, s.retry_count))
        .collect();
    assert_eq!(
        own,
        vec![(1, 0), (1, 1), (1, 2), (1, 3)],
        "one attempt plus max_retries retries"
    );
    let handled_two = seen.iter().any(|s| s.seq == 2);
    assert_eq!(
        handled_two, !poisons,
        "the key is released unless FailAll poisons it"
    );
    assert!(seen.iter().any(|s| s.seq == 3), "another key is untouched");

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn sequenced_retry_exhaustion_dead_letters_and_releases_the_key_under_skip() {
    exhausted_retries_dead_letter_then_release_the_key::<InPlaceSkipOrders>(false).await;
}

#[tokio::test]
async fn sequenced_retry_exhaustion_dead_letters_and_poisons_the_key_under_failall() {
    exhausted_retries_dead_letter_then_release_the_key::<InPlaceFailAllOrders>(true).await;
}

/// `Defer` on a sequenced consumer is a `Retry`, as on Kafka and NATS: it waits
/// in place for the tier's delay and spends retry budget.
#[tokio::test]
async fn sequenced_defer_waits_in_place_and_spends_retry_budget() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceLadderOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(|seq, _, _| {
        if seq == 1 {
            Outcome::Defer
        } else {
            Outcome::Ack
        }
    });

    let dlq = spawn_in_place_dlq::<InPlaceLadderOrders>(&client, &handler);
    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceLadderOrders>(&client, &handler, shutdown.clone(), 3);
    publish_order::<InPlaceLadderOrders>(&publisher, "ACC-DEFER", 1).await;
    publish_order::<InPlaceLadderOrders>(&publisher, "ACC-DEFER", 2).await;
    handler.wait_dead(1, 40).await;
    handler.wait_handled(5, 40).await;

    let seen = handler.seen();
    assert_eq!(
        seen.iter()
            .map(|s| (s.seq, s.retry_count))
            .collect::<Vec<_>>(),
        vec![(1, 0), (1, 1), (1, 2), (1, 3), (2, 0)]
    );
    let first_gap = seen[1].at.duration_since(seen[0].at);
    assert!(
        first_gap >= Duration::from_secs(1),
        "defer came back after {first_gap:?}, before the first tier's delay"
    );
    assert_eq!(handler.dead(), vec![1]);

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Shutdown while a key waits: the waiting delivery and the ones buffered
/// behind it go back to the queue in their original order.
#[tokio::test]
async fn sequenced_shutdown_during_a_wait_keeps_the_waiting_message_first() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceShutdownOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let first_shutdown = CancellationToken::new();
    let first = spawn_in_place_consumer::<InPlaceShutdownOrders>(
        &client,
        &handler,
        first_shutdown.clone(),
        5,
    );
    publish_order::<InPlaceShutdownOrders>(&publisher, "ACC-SHUT", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceShutdownOrders>(&publisher, "ACC-SHUT", 2).await;
    publish_order::<InPlaceShutdownOrders>(&publisher, "ACC-SHUT", 3).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    first_shutdown.cancel();
    first.await.unwrap().unwrap();
    assert_eq!(
        handler.order(),
        vec![1],
        "nothing behind the waiting message ran"
    );

    let second_shutdown = CancellationToken::new();
    let second = spawn_in_place_consumer::<InPlaceShutdownOrders>(
        &client,
        &handler,
        second_shutdown.clone(),
        5,
    );
    handler.wait_handled(4, 40).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(handler.order(), vec![1, 1, 2, 3]);

    second_shutdown.cancel();
    second.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Shutdown while a key waits, with a standby consumer already registered on
/// the shard: the standby takes over and still handles the waiting message
/// before the ones buffered behind it.
#[tokio::test]
async fn sequenced_shutdown_during_a_wait_hands_the_waiting_message_to_a_standby_first() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceStandbyOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let active_shutdown = CancellationToken::new();
    let active = spawn_in_place_consumer::<InPlaceStandbyOrders>(
        &client,
        &handler,
        active_shutdown.clone(),
        5,
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let standby_shutdown = CancellationToken::new();
    let standby = spawn_in_place_consumer::<InPlaceStandbyOrders>(
        &client,
        &handler,
        standby_shutdown.clone(),
        5,
    );
    tokio::time::sleep(Duration::from_millis(500)).await;

    publish_order::<InPlaceStandbyOrders>(&publisher, "ACC-STANDBY", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceStandbyOrders>(&publisher, "ACC-STANDBY", 2).await;
    publish_order::<InPlaceStandbyOrders>(&publisher, "ACC-STANDBY", 3).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    active_shutdown.cancel();
    active.await.unwrap().unwrap();

    handler.wait_handled(4, 40).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(handler.order(), vec![1, 1, 2, 3]);

    standby_shutdown.cancel();
    standby.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Stalls the first handling of `seq` for `stall` after recording it.
#[derive(Clone)]
struct StallFirst {
    inner: InPlaceHandler,
    seq: u32,
    stall: Duration,
    stalled: Arc<std::sync::atomic::AtomicBool>,
}

impl<T: Topic<Message = OrderMessage>> MessageHandler<T> for StallFirst {
    type Context = ();

    async fn handle(&self, msg: OrderMessage, meta: MessageMetadata, ctx: &()) -> Outcome {
        let stall = msg.seq == self.seq && !self.stalled.swap(true, Ordering::SeqCst);
        let outcome =
            <InPlaceHandler as MessageHandler<T>>::handle(&self.inner, msg, meta, ctx).await;
        if stall {
            tokio::time::sleep(self.stall).await;
        }
        outcome
    }
}

/// A drain timeout that aborts a shard while one key waits and another key's
/// handler is stuck: a standby still handles the waiting message before the
/// later ones for its key, including those the broker had not yet delivered.
#[tokio::test]
async fn sequenced_forced_shutdown_during_a_wait_hands_the_waiting_message_to_a_standby_first() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceAbortOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));
    let stalling = StallFirst {
        inner: handler.clone(),
        seq: 100,
        stall: Duration::from_secs(30),
        stalled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    let (fire, signal) = tokio::sync::oneshot::channel::<()>();
    let active = {
        let consumer = RabbitMqConsumer::new(client.clone());
        tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_max_retries(5)
                .with_prefetch_count(3);
            consumer
                .run_fifo_until_timeout::<InPlaceAbortOrders, _, _>(
                    stalling,
                    (),
                    opts,
                    async {
                        let _ = signal.await;
                    },
                    Duration::from_millis(500),
                )
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let standby_shutdown = CancellationToken::new();
    let standby = spawn_in_place_consumer::<InPlaceAbortOrders>(
        &client,
        &handler,
        standby_shutdown.clone(),
        5,
    );
    tokio::time::sleep(Duration::from_millis(500)).await;

    publish_order::<InPlaceAbortOrders>(&publisher, "ACC-ABORT", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceAbortOrders>(&publisher, "ACC-STUCK", 100).await;
    handler.wait_handled(2, 30).await;
    for seq in 2..=4 {
        publish_order::<InPlaceAbortOrders>(&publisher, "ACC-ABORT", seq).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    fire.send(()).unwrap();
    assert!(
        active.await.unwrap().timed_out,
        "the drain must time out and abort"
    );

    let deadline = Instant::now() + Duration::from_secs(40);
    let own = || {
        handler
            .order()
            .into_iter()
            .filter(|seq| *seq != 100)
            .collect::<Vec<_>>()
    };
    while own().len() < 5 {
        assert!(Instant::now() < deadline, "timed out, got {:?}", own());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(own(), vec![1, 1, 2, 3, 4]);

    standby_shutdown.cancel();
    standby.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// `max_retries = 2` is one initial attempt plus two retries on every backend:
/// the handler runs exactly three times, with counts 0, 1 and 2, and the
/// message is then dead-lettered once.
async fn assert_budget_spent(handler: &InPlaceHandler) {
    handler.wait_dead(1, 40).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        handler
            .seen()
            .iter()
            .map(|s| s.retry_count)
            .collect::<Vec<_>>(),
        vec![0, 1, 2],
        "one initial attempt plus max_retries retries"
    );
    assert_eq!(handler.dead(), vec![1]);
}

fn always_retry() -> InPlaceHandler {
    InPlaceHandler::new(|_, _, _| Outcome::Retry)
}

#[tokio::test]
async fn retry_budget_is_one_attempt_plus_max_retries_on_a_plain_consumer() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<BudgetWork>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = always_retry();

    let dlq = spawn_in_place_dlq::<BudgetWork>(&client, &handler);
    let shutdown = CancellationToken::new();
    let consumer = {
        let consumer = RabbitMqConsumer::new(client.clone());
        let (h, s) = (handler.clone(), shutdown.clone());
        tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_max_retries(2);
            consumer.run::<BudgetWork, _>(h, (), opts).await
        })
    };
    publish_order::<BudgetWork>(&publisher, "ACC-BUDGET", 1).await;
    assert_budget_spent(&handler).await;

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

#[cfg(feature = "rabbitmq-transactional")]
#[tokio::test]
async fn retry_budget_is_one_attempt_plus_max_retries_on_an_exactly_once_consumer() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<BudgetTxWork>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = always_retry();

    let dlq = spawn_in_place_dlq::<BudgetTxWork>(&client, &handler);
    let shutdown = CancellationToken::new();
    let consumer = {
        let consumer = RabbitMqConsumer::new(client.clone());
        let (h, s) = (handler.clone(), shutdown.clone());
        tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(s)
                .with_max_retries(2)
                .with_exactly_once();
            consumer.run::<BudgetTxWork, _>(h, (), opts).await
        })
    };
    publish_order::<BudgetTxWork>(&publisher, "ACC-BUDGET", 1).await;
    assert_budget_spent(&handler).await;

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn retry_budget_is_one_attempt_plus_max_retries_in_a_consumer_group() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    let publisher = b.publisher().await.unwrap();
    let handler = always_retry();

    let mut registry = ConsumerGroupRegistry::new(client.clone());
    let h = handler.clone();
    registry
        .register::<BudgetGroupWork, _>(
            RabbitMqConsumerGroupConfig::new(1..=1).with_max_retries(2),
            move || h.clone(),
            (),
        )
        .await
        .unwrap();
    registry.start_all();
    let dlq = spawn_in_place_dlq::<BudgetGroupWork>(&client, &handler);

    publish_order::<BudgetGroupWork>(&publisher, "ACC-BUDGET", 1).await;
    assert_budget_spent(&handler).await;

    registry.shutdown_all().await;
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

#[tokio::test]
async fn retry_budget_is_one_attempt_plus_max_retries_on_a_sequenced_consumer() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceBudgetOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = always_retry();

    let dlq = spawn_in_place_dlq::<InPlaceBudgetOrders>(&client, &handler);
    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceBudgetOrders>(&client, &handler, shutdown.clone(), 2);
    publish_order::<InPlaceBudgetOrders>(&publisher, "ACC-BUDGET", 1).await;
    assert_budget_spent(&handler).await;

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// A shutdown while the last permitted attempt runs: its `Retry` exhausts the
/// budget, so the message is dead-lettered rather than left for a restart.
#[tokio::test]
async fn sequenced_shutdown_during_the_last_attempt_dead_letters_its_retry() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceLastAttemptOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = always_retry().busy_for(Duration::from_secs(1));

    let dlq = spawn_in_place_dlq::<InPlaceLastAttemptOrders>(&client, &handler);
    let first_shutdown = CancellationToken::new();
    let first = spawn_in_place_consumer::<InPlaceLastAttemptOrders>(
        &client,
        &handler,
        first_shutdown.clone(),
        0,
    );
    publish_order::<InPlaceLastAttemptOrders>(&publisher, "ACC-LAST", 1).await;
    handler.wait_handled(1, 30).await;
    first_shutdown.cancel();
    first.await.unwrap().unwrap();

    let second_shutdown = CancellationToken::new();
    let second = spawn_in_place_consumer::<InPlaceLastAttemptOrders>(
        &client,
        &handler,
        second_shutdown.clone(),
        0,
    );
    handler.wait_dead(1, 30).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        handler.order(),
        vec![1],
        "the spent message is not handled again"
    );
    assert_eq!(handler.dead(), vec![1]);

    second_shutdown.cancel();
    second.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Under `FailAll`, a retry that spends the budget during shutdown poisons its
/// key: the messages buffered behind it are dead-lettered, not requeued.
#[tokio::test]
async fn sequenced_shutdown_exhaustion_under_failall_dead_letters_the_buffered_messages() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceFailAllOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = always_retry().busy_for(Duration::from_secs(1));

    let dlq = spawn_in_place_dlq::<InPlaceFailAllOrders>(&client, &handler);
    let first_shutdown = CancellationToken::new();
    let first = spawn_in_place_consumer::<InPlaceFailAllOrders>(
        &client,
        &handler,
        first_shutdown.clone(),
        0,
    );
    publish_order::<InPlaceFailAllOrders>(&publisher, "ACC-POISON", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceFailAllOrders>(&publisher, "ACC-POISON", 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    first_shutdown.cancel();
    first.await.unwrap().unwrap();

    let second_shutdown = CancellationToken::new();
    let second = spawn_in_place_consumer::<InPlaceFailAllOrders>(
        &client,
        &handler,
        second_shutdown.clone(),
        0,
    );
    handler.wait_dead(2, 30).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        handler.order(),
        vec![1],
        "nothing behind the poisoned key ran"
    );
    let mut dead = handler.dead();
    dead.sort_unstable();
    assert_eq!(dead, vec![1, 2]);

    second_shutdown.cancel();
    second.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// A copy parked in a shard hold queue by the released version carries only the
/// retry count and message id. It returns with the shard queue's name as routing
/// key, is handled under the key its payload yields, and any further retry waits
/// in place, serialized with a later message for that key.
#[tokio::test]
async fn sequenced_hold_queue_copy_from_the_previous_version_is_handled_under_its_key() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceUpgradeOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let hold_queue = InPlaceUpgradeOrders::topology().shard_hold_queue_names(0)[0]
        .name()
        .to_string();
    let raw_channel = client.create_confirm_channel().await.unwrap();
    let mut headers = FieldTable::default();
    headers.insert("x-retry-count".into(), AMQPValue::LongUInt(1));
    headers.insert(
        "x-message-id".into(),
        AMQPValue::LongString("id-from-the-previous-version".into()),
    );
    raw_channel
        .basic_publish(
            "".into(),
            hold_queue.as_str().into(),
            BasicPublishOptions::default(),
            br#"{"account":"ACC-UP","seq":1}"#,
            lapin::BasicProperties::default()
                .with_delivery_mode(2)
                .with_content_type("application/json".into())
                .with_headers(headers),
        )
        .await
        .unwrap()
        .await
        .unwrap();

    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceUpgradeOrders>(&client, &handler, shutdown.clone(), 5);
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceUpgradeOrders>(&publisher, "ACC-UP", 2).await;
    handler.wait_handled(3, 30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(
        handler.order(),
        vec![1, 1, 2],
        "the copy is serialized under ACC-UP"
    );
    let counts: Vec<u32> = handler.seen().iter().map(|s| s.retry_count).collect();
    assert_eq!(counts, vec![1, 2, 0]);

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// A default-exchange delivery to the shard queue is attributed by its payload,
/// whatever `shove-sequence-key` names.
#[tokio::test]
async fn sequenced_key_of_a_returning_delivery_comes_from_its_payload_not_a_header() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceForgedOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceForgedOrders>(&client, &handler, shutdown.clone(), 5);
    publish_order::<InPlaceForgedOrders>(&publisher, "ACC-PAYLOAD", 1).await;
    handler.wait_handled(1, 30).await;

    let mut headers = FieldTable::default();
    headers.insert(
        "shove-sequence-key".into(),
        AMQPValue::LongString("ACC-SOMEONE-ELSE".into()),
    );
    let raw_channel = client.create_confirm_channel().await.unwrap();
    raw_channel
        .basic_publish(
            "".into(),
            "test-in-place-forged-seq-0".into(),
            BasicPublishOptions::default(),
            br#"{"account":"ACC-PAYLOAD","seq":60}"#,
            lapin::BasicProperties::default()
                .with_delivery_mode(2)
                .with_content_type("application/json".into())
                .with_headers(headers),
        )
        .await
        .unwrap()
        .await
        .unwrap();

    handler.wait_handled(3, 30).await;
    assert_eq!(
        handler.order(),
        vec![1, 1, 60],
        "the delivery waits behind the key its payload names"
    );

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// The names of this test's connections, once the management API lists them.
async fn list_connections(ctx: &TestContext) -> Vec<String> {
    let http = reqwest::Client::new();
    // The management API reports connections on its stats interval.
    let deadline = Instant::now() + Duration::from_secs(30);
    let connections = loop {
        let all: Vec<serde_json::Value> = http
            .get(format!("{}/api/connections", ctx.mgmt_url))
            .basic_auth("guest", Some("guest"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ours: Vec<serde_json::Value> = all
            .into_iter()
            .filter(|c| c["vhost"].as_str() == Some(ctx.vhost.as_str()))
            .collect();
        if !ours.is_empty() {
            break ours;
        }
        assert!(
            Instant::now() < deadline,
            "the consumer's connection never listed"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    connections
        .iter()
        .map(|c| c["name"].as_str().unwrap().to_string())
        .collect()
}

/// Closes `names` at once. List them beforehand with [`list_connections`]: the
/// management API reports connections only on its stats interval.
async fn close_connections(ctx: &TestContext, names: &[String]) {
    let http = reqwest::Client::new();
    for name in names {
        let mut url = reqwest::Url::parse(&ctx.mgmt_url).unwrap();
        url.path_segments_mut()
            .unwrap()
            .extend(["api", "connections", name.as_str()]);
        http.delete(url)
            .basic_auth("guest", Some("guest"))
            .send()
            .await
            .unwrap();
    }
}

/// The broker closes the connection while a key waits: the waiting message and
/// the one buffered behind it are redelivered, handled once more each, in order,
/// and never at the same time.
#[tokio::test]
async fn sequenced_connection_loss_during_a_wait_redelivers_in_order_without_overlap() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceRestartOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler =
        InPlaceHandler::new(retry_first_handling_of(1)).busy_for(Duration::from_millis(400));

    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceRestartOrders>(&client, &handler, shutdown.clone(), 5);
    let connections = list_connections(&ctx).await;
    publish_order::<InPlaceRestartOrders>(&publisher, "ACC-LOSS", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceRestartOrders>(&publisher, "ACC-LOSS", 2).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    close_connections(&ctx, &connections).await;

    handler.wait_handled(3, 60).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(handler.order(), vec![1, 1, 2]);
    assert_eq!(handler.peak(), 1, "two handler runs overlapped");

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// Messages a foreign publisher writes straight to the shard queue, carrying
/// the internal headers and a forged retry count, only queue behind the
/// waiting key. A spent budget in the header still earns one attempt, after
/// which a `Retry` would dead-letter it.
#[tokio::test]
async fn sequenced_forged_internal_headers_do_not_release_a_waiting_key() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceForgedOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let shard_queue = "test-in-place-forged-seq-0";
    let raw_channel = client.create_confirm_channel().await.unwrap();
    let raw_publish = |payload: &'static [u8], headers: FieldTable| {
        let raw_channel = raw_channel.clone();
        async move {
            raw_channel
                .basic_publish(
                    "".into(),
                    shard_queue.into(),
                    BasicPublishOptions::default(),
                    payload,
                    lapin::BasicProperties::default()
                        .with_delivery_mode(2)
                        .with_content_type("application/json".into())
                        .with_headers(headers),
                )
                .await
                .unwrap()
                .await
                .unwrap();
        }
    };

    let shutdown = CancellationToken::new();
    let dlq = spawn_in_place_dlq::<InPlaceForgedOrders>(&client, &handler);
    let consumer =
        spawn_in_place_consumer::<InPlaceForgedOrders>(&client, &handler, shutdown.clone(), 5);
    publish_order::<InPlaceForgedOrders>(&publisher, "ACC-FORGED", 1).await;
    handler.wait_handled(1, 30).await;

    let mut as_returning_copy = FieldTable::default();
    as_returning_copy.insert(
        "shove-sequence-key".into(),
        AMQPValue::LongString("ACC-FORGED".into()),
    );
    as_returning_copy.insert(
        "shove-retry-token".into(),
        AMQPValue::LongString("guessed-token".into()),
    );
    as_returning_copy.insert("x-retry-count".into(), AMQPValue::LongUInt(1));
    raw_publish(br#"{"account":"ACC-FORGED","seq":50}"#, as_returning_copy).await;
    let mut spent_budget = FieldTable::default();
    spent_budget.insert(
        "shove-sequence-key".into(),
        AMQPValue::LongString("ACC-FORGED".into()),
    );
    spent_budget.insert("x-retry-count".into(), AMQPValue::LongUInt(99));
    raw_publish(br#"{"account":"ACC-FORGED","seq":51}"#, spent_budget).await;

    handler.wait_handled(4, 30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        handler.order(),
        vec![1, 1, 50, 51],
        "the forged messages wait behind the key's own retry"
    );
    assert!(handler.dead().is_empty());

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// `hold_queue_timeout` has nothing left to evict: a key waits in place, so a
/// wait longer than the timeout dead-letters nothing.
#[tokio::test]
async fn sequenced_hold_queue_timeout_does_not_evict_a_key_waiting_in_place() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology()
        .declare::<InPlaceNoEvictOrders>()
        .await
        .unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(retry_first_handling_of(1));

    let shutdown = CancellationToken::new();
    let dlq = spawn_in_place_dlq::<InPlaceNoEvictOrders>(&client, &handler);
    let consumer = {
        let consumer = RabbitMqConsumer::new(client.clone());
        let handler = handler.clone();
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let opts = ConsumerOptions::<RabbitMqMarker>::new()
                .with_shutdown(shutdown)
                .with_max_retries(5)
                .with_hold_queue_timeout(Duration::from_secs(1));
            consumer
                .run_fifo::<InPlaceNoEvictOrders, _>(handler, (), opts)
                .await
        })
    };
    publish_order::<InPlaceNoEvictOrders>(&publisher, "ACC-NOEVICT", 1).await;
    handler.wait_handled(1, 30).await;
    publish_order::<InPlaceNoEvictOrders>(&publisher, "ACC-NOEVICT", 2).await;
    handler.wait_handled(3, 30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(handler.order(), vec![1, 1, 2]);
    assert!(handler.dead().is_empty(), "nothing was evicted");

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    dlq.abort();
    client.shutdown().await;
    ctx.cleanup().await;
}

/// The connection closes while the handler of a key's message is running, so
/// its `Ack` cannot be sent. The message is redelivered and handled again before
/// the one buffered behind it. The orphaned first run keeps going until it
/// returns, so overlap with that run is not asserted.
#[tokio::test]
async fn sequenced_connection_loss_during_a_handler_keeps_the_key_held() {
    let ctx = TestContext::new().await;
    let client = RabbitMqClient::connect(&ctx.rmq_config()).await.unwrap();
    let b = ctx.broker_from(client.clone());
    b.topology().declare::<InPlaceSkipOrders>().await.unwrap();
    let publisher = b.publisher().await.unwrap();
    let handler = InPlaceHandler::new(|_, _, _| Outcome::Ack).busy_for(Duration::from_secs(4));

    let shutdown = CancellationToken::new();
    let consumer =
        spawn_in_place_consumer::<InPlaceSkipOrders>(&client, &handler, shutdown.clone(), 5);
    let connections = list_connections(&ctx).await;
    publish_order::<InPlaceSkipOrders>(&publisher, "ACC-INFLIGHT", 1).await;
    publish_order::<InPlaceSkipOrders>(&publisher, "ACC-INFLIGHT", 2).await;
    handler.wait_handled(1, 30).await;
    close_connections(&ctx, &connections).await;

    handler.wait_handled(3, 60).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(handler.order(), vec![1, 1, 2]);

    shutdown.cancel();
    consumer.await.unwrap().unwrap();
    client.shutdown().await;
    ctx.cleanup().await;
}
