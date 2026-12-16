#![cfg(feature = "aws-sns-sqs")]

//! Integration tests for the SNS publisher backend.
//!
//! Uses `Broker<Sqs>` + `Publisher<Sqs>` + `TopologyDeclarer<Sqs>`. The broker
//! owns the single topic/queue registry so tests use
//! `client.topic_registry()` to look up ARNs for their SQS-subscription
//! scaffolding — everything (broker, declarer, publisher) consults the same
//! state.
//!
//! Each test starts a fresh AWS Emulator container (`tests/support/aws_emulator.rs`),
//! runs the test, and drops the container on completion (automatic cleanup).
//!
//! Run with: `cargo test --features sns --test sns_integration`

use aws_sdk_sqs::types::{Message, QueueAttributeName};
use shove::Broker;
use shove::Sqs;
use shove::sns::*;
use shove::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[path = "support/aws_emulator.rs"]
mod aws_emulator;
use aws_emulator::AwsEmulator;
use tokio::time::Instant;
// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

struct TestBroker {
    _emulator: AwsEmulator,
    endpoint_url: String,
}

impl TestBroker {
    async fn start() -> Self {
        let emulator = AwsEmulator::start().await;
        let endpoint_url = emulator.endpoint_url().to_string();

        Self {
            _emulator: emulator,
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

    /// Create a raw SNS client for test setup (subscribe operations).
    /// SnsClient::inner() is pub(crate), so we build our own here.
    async fn raw_sns_client(&self) -> aws_sdk_sns::Client {
        let aws_config = aws_config::from_env()
            .region(aws_config::Region::new("us-east-1"))
            .endpoint_url(&self.endpoint_url)
            .load()
            .await;
        aws_sdk_sns::Client::new(&aws_config)
    }

    /// Helper: create an SQS queue and subscribe it to an SNS topic.
    /// Returns the SQS queue URL.
    async fn subscribe_sqs_to_sns(
        &self,
        raw_sns: &aws_sdk_sns::Client,
        sqs_client: &aws_sdk_sqs::Client,
        topic_arn: &str,
        queue_name: &str,
    ) -> String {
        // Create SQS queue
        let mut create_req = sqs_client.create_queue().queue_name(queue_name);

        if queue_name.ends_with(".fifo") {
            create_req = create_req
                .attributes(QueueAttributeName::FifoQueue, "true")
                .attributes(QueueAttributeName::ContentBasedDeduplication, "true");
        }

        let sqs_result = create_req.send().await.expect("failed to create SQS queue");
        let queue_url = sqs_result.queue_url().expect("no queue URL").to_string();

        // Get queue ARN
        let attrs_result = sqs_client
            .get_queue_attributes()
            .queue_url(&queue_url)
            .attribute_names(QueueAttributeName::QueueArn)
            .send()
            .await
            .expect("failed to get queue attributes");

        let queue_arn = attrs_result
            .attributes()
            .expect("no attributes map")
            .get(&QueueAttributeName::QueueArn)
            .expect("no queue ARN")
            .to_string();

        // Set SQS queue policy to allow SNS to send messages
        let policy = format!(
            r#"{{"Statement":[{{"Effect":"Allow","Principal":"*","Action":"sqs:SendMessage","Resource":"{queue_arn}","Condition":{{"ArnEquals":{{"aws:SourceArn":"{topic_arn}"}}}}}}]}}"#
        );
        sqs_client
            .set_queue_attributes()
            .queue_url(&queue_url)
            .attributes(QueueAttributeName::Policy, policy)
            .send()
            .await
            .expect("failed to set queue policy");

        // Subscribe SQS to SNS
        raw_sns
            .subscribe()
            .topic_arn(topic_arn)
            .protocol("sqs")
            .endpoint(&queue_arn)
            .send()
            .await
            .expect("failed to subscribe SQS to SNS");

        queue_url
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
// TestSetup — wires a `Broker<Sqs>` sharing the client-owned registries
// ---------------------------------------------------------------------------
//
// Publishers, declarers, and tests all consult the same client-owned
// `TopicRegistry`/`QueueRegistry` (exposed via `client.topic_registry()` /
// `client.queue_registry()`), so a single `broker.topology().declare::<T>()`
// call is enough to make ARNs visible everywhere.

struct TestSetup {
    client: SnsClient,
    broker: Broker<Sqs>,
}

impl TestSetup {
    async fn new(broker: &TestBroker) -> Self {
        let client = SnsClient::new(&broker.sns_config())
            .await
            .expect("failed to create SNS client");
        let broker = Broker::<Sqs>::from_client(client.clone());
        Self { client, broker }
    }

    async fn declare<T: Topic>(&self) {
        self.broker
            .topology()
            .declare::<T>()
            .await
            .expect("broker topology declaration should succeed");
    }

    fn topic_registry(&self) -> &Arc<TopicRegistry> {
        self.client.topic_registry()
    }
}

// ---------------------------------------------------------------------------
// Test topics
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct SimpleMessage {
    id: String,
    content: String,
}

define_topic!(
    SimpleWork,
    SimpleMessage,
    TopologyBuilder::new("simple-work").build()
);

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
struct OrderMessage {
    order_id: String,
    amount: u64,
}

define_sequenced_topic!(
    OrderTopic,
    OrderMessage,
    |msg: &OrderMessage| msg.order_id.clone(),
    TopologyBuilder::new("orders")
        .sequenced(SequenceFailure::FailAll)
        .routing_shards(2)
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn publish_single_message() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SimpleWork>().await;

    let publisher = setup.broker.publisher().await.expect("publisher");

    let msg = SimpleMessage {
        id: "msg-1".into(),
        content: "hello".into(),
    };

    // Subscribe an SQS queue for verification
    let sqs_client = broker.sqs_client().await;
    let raw_sns = broker.raw_sns_client().await;
    let topic_arn = setup
        .topic_registry()
        .get("simple-work")
        .await
        .expect("ARN should exist");
    let queue_url = broker
        .subscribe_sqs_to_sns(&raw_sns, &sqs_client, &topic_arn, "simple-work-verify")
        .await;

    publisher
        .publish::<SimpleWork>(&msg)
        .await
        .expect("publish should succeed");

    let received = broker
        .receive_messages(&sqs_client, &queue_url, 1, Duration::from_secs(10))
        .await;

    assert_eq!(
        received.len(),
        1,
        "expected 1 message, got {}",
        received.len()
    );
}

#[tokio::test]
async fn publish_with_headers() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SimpleWork>().await;

    let publisher = setup.broker.publisher().await.expect("publisher");

    let sqs_client = broker.sqs_client().await;
    let raw_sns = broker.raw_sns_client().await;
    let topic_arn = setup
        .topic_registry()
        .get("simple-work")
        .await
        .expect("ARN should exist");
    let queue_url = broker
        .subscribe_sqs_to_sns(&raw_sns, &sqs_client, &topic_arn, "headers-verify")
        .await;

    let mut headers = HashMap::new();
    headers.insert("x-trace-id".to_string(), "trace-123".to_string());

    let msg = SimpleMessage {
        id: "msg-h".into(),
        content: "with headers".into(),
    };

    publisher
        .publish_with_headers::<SimpleWork>(&msg, headers)
        .await
        .expect("publish with headers should succeed");

    let received = broker
        .receive_messages(&sqs_client, &queue_url, 1, Duration::from_secs(10))
        .await;

    assert_eq!(received.len(), 1);
}

#[tokio::test]
async fn publish_batch_under_limit() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SimpleWork>().await;

    let publisher = setup.broker.publisher().await.expect("publisher");

    let sqs_client = broker.sqs_client().await;
    let raw_sns = broker.raw_sns_client().await;
    let topic_arn = setup
        .topic_registry()
        .get("simple-work")
        .await
        .expect("ARN should exist");
    let queue_url = broker
        .subscribe_sqs_to_sns(&raw_sns, &sqs_client, &topic_arn, "batch-under-verify")
        .await;

    let messages: Vec<SimpleMessage> = (0..5)
        .map(|i| SimpleMessage {
            id: format!("batch-{i}"),
            content: format!("message {i}"),
        })
        .collect();

    publisher
        .publish_batch::<SimpleWork>(&messages)
        .await
        .expect("batch publish should succeed");

    let received = broker
        .receive_messages(&sqs_client, &queue_url, 5, Duration::from_secs(10))
        .await;

    assert_eq!(
        received.len(),
        5,
        "expected 5 messages, got {}",
        received.len()
    );
}

#[tokio::test]
async fn publish_batch_over_limit_chunks() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SimpleWork>().await;

    let publisher = setup.broker.publisher().await.expect("publisher");

    let sqs_client = broker.sqs_client().await;
    let raw_sns = broker.raw_sns_client().await;
    let topic_arn = setup
        .topic_registry()
        .get("simple-work")
        .await
        .expect("ARN should exist");
    let queue_url = broker
        .subscribe_sqs_to_sns(&raw_sns, &sqs_client, &topic_arn, "batch-over-verify")
        .await;

    let messages: Vec<SimpleMessage> = (0..23)
        .map(|i| SimpleMessage {
            id: format!("big-{i}"),
            content: format!("message {i}"),
        })
        .collect();

    publisher
        .publish_batch::<SimpleWork>(&messages)
        .await
        .expect("batch publish over limit should succeed");

    let received = broker
        .receive_messages(&sqs_client, &queue_url, 23, Duration::from_secs(15))
        .await;

    assert_eq!(
        received.len(),
        23,
        "expected 23 messages, got {}",
        received.len()
    );
}

#[tokio::test]
async fn publish_batch_of_large_bodies_is_chunked_by_bytes() {
    // SNS caps a PublishBatch call at 256 KiB across its entries as well as
    // at ten entries. Ten 64 KiB bodies cut by count alone are one 640 KiB
    // call, which the service refuses whole; cut by bytes they are three.
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SimpleWork>().await;

    let publisher = setup.broker.publisher().await.expect("publisher");

    let sqs_client = broker.sqs_client().await;
    let raw_sns = broker.raw_sns_client().await;
    let topic_arn = setup
        .topic_registry()
        .get("simple-work")
        .await
        .expect("ARN should exist");
    let queue_url = broker
        .subscribe_sqs_to_sns(&raw_sns, &sqs_client, &topic_arn, "batch-bytes-verify")
        .await;

    let body = "x".repeat(64 * 1024);
    let messages: Vec<SimpleMessage> = (0..10)
        .map(|i| SimpleMessage {
            id: format!("large-{i}"),
            content: body.clone(),
        })
        .collect();

    publisher
        .publish_batch::<SimpleWork>(&messages)
        .await
        .expect("a batch over the byte limit is split, not refused");

    let received = broker
        .receive_messages(&sqs_client, &queue_url, 10, Duration::from_secs(20))
        .await;

    assert_eq!(
        received.len(),
        10,
        "expected 10 messages, got {}",
        received.len()
    );
}

#[tokio::test]
async fn publish_sequenced_sets_group_id() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<OrderTopic>().await;

    let publisher = setup.broker.publisher().await.expect("publisher");

    let sqs_client = broker.sqs_client().await;
    let raw_sns = broker.raw_sns_client().await;
    let topic_arn = setup
        .topic_registry()
        .get("orders")
        .await
        .expect("ARN should exist");
    let queue_url = broker
        .subscribe_sqs_to_sns(&raw_sns, &sqs_client, &topic_arn, "orders-verify.fifo")
        .await;

    let msg = OrderMessage {
        order_id: "ORD-001".into(),
        amount: 100,
    };

    publisher
        .publish::<OrderTopic>(&msg)
        .await
        .expect("sequenced publish should succeed");

    let received = broker
        .receive_messages(&sqs_client, &queue_url, 1, Duration::from_secs(10))
        .await;

    assert_eq!(received.len(), 1, "expected 1 sequenced message");
}

#[tokio::test]
async fn topology_declares_standard_topic() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<SimpleWork>().await;

    let arn = setup.topic_registry().get("simple-work").await;
    assert!(arn.is_some(), "ARN should be registered after declaration");
    assert!(
        arn.as_ref().unwrap().contains("simple-work"),
        "ARN should contain the topic name"
    );
}

#[tokio::test]
async fn topology_declares_fifo_topic() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;
    setup.declare::<OrderTopic>().await;

    let arn = setup.topic_registry().get("orders").await;
    assert!(arn.is_some(), "ARN should be registered after declaration");
    assert!(
        arn.as_ref().unwrap().contains("orders.fifo"),
        "FIFO ARN should contain .fifo suffix"
    );
}

#[tokio::test]
async fn topology_idempotent_declaration() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    // Declare twice — should not error.
    setup.declare::<SimpleWork>().await;
    setup.declare::<SimpleWork>().await;
}

#[tokio::test]
async fn publish_to_undeclared_topic_fails() {
    let broker = TestBroker::start().await;
    let setup = TestSetup::new(&broker).await;

    // Do NOT declare topology — the broker's client-owned registry is empty.
    let publisher = setup.broker.publisher().await.expect("publisher");

    let msg = SimpleMessage {
        id: "msg-fail".into(),
        content: "should fail".into(),
    };

    let result = publisher.publish::<SimpleWork>(&msg).await;
    assert!(
        result.is_err(),
        "publishing to undeclared topic should fail"
    );

    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("no SNS topic ARN registered"),
        "error should mention missing ARN, got: {err}"
    );
}
