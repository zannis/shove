#![cfg(all(feature = "aws-sns-sqs", feature = "metrics"))]
#![allow(clippy::mutable_key_type)] // metrics-util's CompositeKey has interior mutability

//! Integration test: `shove_messages_failed_total` on the *sequenced* SQS
//! consumer path (`SqsConsumer::run_fifo`).
//!
//! The counters this asserts were added blind — `metrics` was enabled on no
//! coverage entry but `inmemory`, so every `record_failed` call in
//! `backends/sns/consumer.rs` type-checked and never ran. This drives real
//! LocalStack queues through both instrumented sequenced sites and — just as
//! importantly — asserts that a `SequenceFailure::FailAll` cascade is *not*
//! counted. See `metrics::FailReason` for why the cascade is excluded.
//!
//! It also pins SQS's discard semantics, which differ from every other
//! backend's: `shove_messages_discarded_total` must not move at all, because
//! the reject path deletes nothing. See the assertion at the end.
//!
//! # Where the cascade comes from here, and why each scenario gets its own topic
//!
//! SQS does not republish on reject: `route_reject` sets visibility to 0 and
//! lets **native redrive** retire the message. So a message whose key has been
//! poisoned is redelivered until redrive retires it, and every one of those
//! redeliveries hits the poisoned-key skip — the site marked
//! `// Cascade: intentionally not counted`. They would satisfy
//! `retry_count > max_retries` too, since `retry_count` is derived from
//! `ApproximateReceiveCount`. That makes arrival on the DLQ a *proof* that
//! cascade discards happened, and a counter still reading 1 a proof that none
//! of them were counted. Count either site and this test reads 3, not 1.
//!
//! The library default is `maxReceiveCount = 10`
//! (`DEFAULT_MAX_RECEIVE_COUNT`), and every one of those receives is a
//! sequential round trip on a single FIFO message group — the dominant cost of
//! this test. [`shorten_redrive`] drops it to [`SHORT_MAX_RECEIVE_COUNT`] on
//! this test's own queues, which keeps at least one cascade receive per
//! scenario (so the assertions keep their teeth) while cutting the redelivery
//! wall clock roughly threefold. The margin matters more than the minutes: the
//! earlier ten-receive version ran ~70s against a 90s handler deadline on a
//! loaded runner.
//!
//! That redelivery loop is also why the two scenarios get a topic each rather
//! than two keys on one. A message being retired by redrive is re-received
//! continuously on a zero visibility timeout, and on one shard queue that
//! starved the other scenario's key on CI — in both directions across runs
//! (`reject=1 retry=0`, then `reject=0 retry=1` once the publish order was
//! swapped). The second of those starved a key that had never been delivered
//! even once, so this is contention for the receive loop rather than anything
//! the poisoning does; no claim is made here about which SQS or LocalStack
//! FIFO rule produces it. Two topics means two shard queues and two consumers,
//! which removes the interaction rather than reasoning about it.
//!
//! Uses `metrics-util::debugging::DebuggingRecorder`, which takes the global
//! recorder slot, and whose `snapshot()` *drains* every counter it reads. So:
//! own integration binary, a single `#[test]`, and exactly one snapshot taken
//! at the end — progress is waited on through handler counters and the DLQs,
//! never by peeking at the metrics.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use aws_sdk_sqs::types::QueueAttributeName;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use shove::broker::Broker;
use shove::consumer::ConsumerOptions;
use shove::handler::MessageHandler;
use shove::markers::Sqs;
use shove::metadata::MessageMetadata;
use shove::outcome::Outcome;
use shove::publisher::Publisher;
use shove::sns::{SnsClient, SnsConfig, SqsConsumer};
// Imported item by item rather than through `shove::*`: the glob shadows the
// `metrics` crate this file names directly in `failed_total`'s signature.
use shove::{SequenceFailure, SequencedTopic, TopologyBuilder, define_sequenced_topic};

use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::localstack::LocalStack;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

/// Poll SNS and SQS against the LocalStack endpoint until both respond, or
/// panic after 30s, so the test does not race the container's boot.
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

/// How many receives a message gets before native redrive retires it to the
/// DLQ, for this test's queues only.
///
/// The library declares shard queues at `DEFAULT_MAX_RECEIVE_COUNT = 10`
/// (`src/backends/sns/topology.rs`). Three is the smallest value that still
/// leaves a cascade receive after the counted one in both scenarios: the
/// reject key is counted on receive 1 and skipped on 2 and 3, and the retry key
/// is counted on receive 2 (its last permitted run, `retry_count =
/// ApproximateReceiveCount - 1` reaching `max_retries`) and skipped on 3. So a regression that counted the
/// cascade site would read 3 or 2 rather than 1, and the assertions stay exact.
const SHORT_MAX_RECEIVE_COUNT: u32 = 3;

/// Rewrite one shard queue's redrive policy to [`SHORT_MAX_RECEIVE_COUNT`].
///
/// Done with the raw SQS SDK against the queue this test just declared, rather
/// than by plumbing a `max_receive_count` knob through `TopologyBuilder`:
/// public library surface whose only caller is a test is not worth its weight.
async fn shorten_redrive(sqs: &aws_sdk_sqs::Client, shard_url: &str, dlq_url: &str) {
    let dlq_arn = sqs
        .get_queue_attributes()
        .queue_url(dlq_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .expect("failed to read DLQ attributes")
        .attributes()
        .and_then(|attrs| attrs.get(&QueueAttributeName::QueueArn).cloned())
        .expect("DLQ has no ARN attribute");

    let redrive = serde_json::json!({
        "deadLetterTargetArn": dlq_arn,
        "maxReceiveCount": SHORT_MAX_RECEIVE_COUNT,
    })
    .to_string();

    sqs.set_queue_attributes()
        .queue_url(shard_url)
        .attributes(QueueAttributeName::RedrivePolicy, redrive)
        .send()
        .await
        .expect("failed to shorten the shard queue's redrive policy");
}

struct TestBroker {
    #[allow(dead_code)]
    container: testcontainers::ContainerAsync<LocalStack>,
    endpoint_url: String,
}

impl TestBroker {
    async fn start() -> Self {
        // Dummy credentials for LocalStack.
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

    async fn sqs_client(&self) -> aws_sdk_sqs::Client {
        let aws_config = aws_config::from_env()
            .region(aws_config::Region::new("us-east-1"))
            .endpoint_url(&self.endpoint_url)
            .load()
            .await;
        aws_sdk_sqs::Client::new(&aws_config)
    }
}

// ---------------------------------------------------------------------------
// Topics and handlers — one topic per scenario, see the module docs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct LedgerEntry {
    account: String,
}

define_sequenced_topic!(
    RejectLedger,
    LedgerEntry,
    |msg: &LedgerEntry| msg.account.clone(),
    TopologyBuilder::new("metrics-sqs-rej")
        .sequenced(SequenceFailure::FailAll)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(1))
        .dlq()
        .build()
);

define_sequenced_topic!(
    RetryLedger,
    LedgerEntry,
    |msg: &LedgerEntry| msg.account.clone(),
    TopologyBuilder::new("metrics-sqs-ret")
        .sequenced(SequenceFailure::FailAll)
        .routing_shards(1)
        .hold_queue(Duration::from_secs(1))
        .dlq()
        .build()
);

/// Rejects on the first delivery, poisoning its key. Every redelivery after
/// that is skipped without reaching the handler, so the count must stay at 1.
struct RejectHandler;
impl MessageHandler<RejectLedger> for RejectHandler {
    type Context = Arc<AtomicU32>;
    async fn handle(
        &self,
        _msg: LedgerEntry,
        _meta: MessageMetadata,
        calls: &Arc<AtomicU32>,
    ) -> Outcome {
        calls.fetch_add(1, Ordering::SeqCst);
        Outcome::Reject
    }
}

/// Always retries. With `max_retries(1)` the message runs twice, its second
/// `Retry` exhausts the budget and poisons its key, and the redelivery that
/// follows is cascade-skipped, so the failure count must stay at 1 as well.
struct RetryHandler;
impl MessageHandler<RetryLedger> for RetryHandler {
    type Context = Arc<AtomicU32>;
    async fn handle(
        &self,
        _msg: LedgerEntry,
        _meta: MessageMetadata,
        calls: &Arc<AtomicU32>,
    ) -> Outcome {
        calls.fetch_add(1, Ordering::SeqCst);
        Outcome::Retry
    }
}

/// What `Snapshotter::snapshot().into_hashmap()` hands back.
type Snapshot = std::collections::HashMap<
    metrics_util::CompositeKey,
    (
        Option<metrics::Unit>,
        Option<metrics::SharedString>,
        DebugValue,
    ),
>;

/// Sum `shove_messages_failed_total` across every series whose `reason` label
/// matches, so the assertion is on the number the operator actually alerts on.
fn failed_total(snapshot: &Snapshot, reason: &str) -> u64 {
    snapshot
        .iter()
        .filter(|(k, _)| k.key().name() == "shove_messages_failed_total")
        .filter(|(k, _)| {
            k.key()
                .labels()
                .any(|l| l.key() == "reason" && l.value() == reason)
        })
        .map(|(_, (_, _, value))| match value {
            DebugValue::Counter(n) => *n,
            other => panic!("shove_messages_failed_total is not a counter: {other:?}"),
        })
        .sum()
}

/// Every `shove_messages_discarded_total` series in the snapshot, as
/// `(reason, count)` pairs.
///
/// Returned rather than summed because the assertion on it is "none at all":
/// a failure that names the reason label points straight at the call site that
/// recorded it, where a bare `0 != 1` would not.
fn discarded_series(snapshot: &Snapshot) -> Vec<(String, u64)> {
    snapshot
        .iter()
        .filter(|(k, _)| k.key().name() == "shove_messages_discarded_total")
        .map(|(k, (_, _, value))| {
            let reason = k
                .key()
                .labels()
                .find(|l| l.key() == "reason")
                .map_or_else(|| "<unlabelled>".to_string(), |l| l.value().to_string());
            match value {
                DebugValue::Counter(n) => (reason, *n),
                other => panic!("shove_messages_discarded_total is not a counter: {other:?}"),
            }
        })
        .collect()
}

/// Wait until both handlers have run at least once.
async fn wait_for_handlers(
    reject_calls: &Arc<AtomicU32>,
    retry_calls: &Arc<AtomicU32>,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if reject_calls.load(Ordering::SeqCst) >= 1 && retry_calls.load(Ordering::SeqCst) >= 1 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Wait for `target` distinct messages to land on `dlq_url`.
///
/// Each message is deleted once counted, so a FIFO group is never held behind
/// an in-flight message; ids are still deduplicated in case a delete does not
/// land.
async fn wait_for_dlq_count(
    sqs: &aws_sdk_sqs::Client,
    dlq_url: &str,
    target: usize,
    timeout: Duration,
) -> usize {
    let deadline = Instant::now() + timeout;
    let mut seen: HashSet<String> = HashSet::new();
    while seen.len() < target && Instant::now() < deadline {
        let result = sqs
            .receive_message()
            .queue_url(dlq_url)
            .max_number_of_messages(10)
            .wait_time_seconds(1)
            .send()
            .await
            .expect("failed to receive from DLQ");
        for msg in result.messages() {
            if let Some(id) = msg.message_id() {
                seen.insert(id.to_string());
            }
            if let Some(receipt) = msg.receipt_handle() {
                sqs.delete_message()
                    .queue_url(dlq_url)
                    .receipt_handle(receipt)
                    .send()
                    .await
                    .expect("failed to delete DLQ message");
            }
        }
    }
    seen.len()
}

// ---------------------------------------------------------------------------
// Test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sequenced_discards_are_counted_but_failall_cascades_are_not() {
    let recorder = DebuggingRecorder::new();
    let snapshotter: Snapshotter = recorder.snapshotter();
    recorder.install().expect("install debugging recorder");

    let test_broker = TestBroker::start().await;
    let sns_client = SnsClient::new(&test_broker.sns_config())
        .await
        .expect("create SNS client");
    let broker = Broker::<Sqs>::from_client(sns_client.clone());
    broker
        .topology()
        .declare::<RejectLedger>()
        .await
        .expect("declare reject topology");
    broker
        .topology()
        .declare::<RetryLedger>()
        .await
        .expect("declare retry topology");

    // Shorten both shard queues' redrive loops before anything is published, so
    // every delivery in this test is governed by the short policy.
    let sqs = test_broker.sqs_client().await;
    let registry = sns_client.queue_registry();
    let queue_url = |key: &'static str| async move {
        registry
            .get(key)
            .await
            .unwrap_or_else(|| panic!("queue '{key}' should be registered after declare"))
    };
    let reject_dlq = queue_url("metrics-sqs-rej-dlq").await;
    let retry_dlq = queue_url("metrics-sqs-ret-dlq").await;
    let reject_shard = queue_url("metrics-sqs-rej-seq-0").await;
    let retry_shard = queue_url("metrics-sqs-ret-seq-0").await;
    shorten_redrive(&sqs, &reject_shard, &reject_dlq).await;
    shorten_redrive(&sqs, &retry_shard, &retry_dlq).await;

    let publisher: Publisher<Sqs> = broker.publisher().await.expect("publisher");
    publisher
        .publish::<RejectLedger>(&LedgerEntry {
            account: "acct-reject".into(),
        })
        .await
        .expect("publish reject-key message");
    publisher
        .publish::<RetryLedger>(&LedgerEntry {
            account: "acct-retry".into(),
        })
        .await
        .expect("publish retry-key message");

    let reject_calls = Arc::new(AtomicU32::new(0));
    let retry_calls = Arc::new(AtomicU32::new(0));
    let shutdown = CancellationToken::new();

    // `max_retries(1)` = one initial attempt plus one retry, so the retry-key
    // message is dead-lettered when its second run returns `Retry`.
    let opts = || {
        ConsumerOptions::<Sqs>::new()
            .with_shutdown(shutdown.clone())
            .with_prefetch_count(10)
            .with_max_retries(1)
    };

    let reject_consumer = SqsConsumer::new(sns_client.clone(), sns_client.queue_registry().clone());
    let reject_ctx = reject_calls.clone();
    let reject_opts = opts();
    let reject_handle = tokio::spawn(async move {
        reject_consumer
            .run_fifo::<RejectLedger, _>(RejectHandler, reject_ctx, reject_opts)
            .await
    });

    let retry_consumer = SqsConsumer::new(sns_client.clone(), sns_client.queue_registry().clone());
    let retry_ctx = retry_calls.clone();
    let retry_opts = opts();
    let retry_handle = tokio::spawn(async move {
        retry_consumer
            .run_fifo::<RetryLedger, _>(RetryHandler, retry_ctx, retry_opts)
            .await
    });

    assert!(
        wait_for_handlers(&reject_calls, &retry_calls, Duration::from_secs(90)).await,
        "timed out waiting for both handlers: reject={} retry={}",
        reject_calls.load(Ordering::SeqCst),
        retry_calls.load(Ordering::SeqCst),
    );

    // Each message must reach its DLQ, which on SQS only happens through native
    // redrive — here at `SHORT_MAX_RECEIVE_COUNT`. That is what makes the
    // counter assertions below exact rather than incidental: arrival means the
    // message was received three times, so the receives after the counted one
    // took a cascade path that must not have counted.
    let (rejected_dead, retried_dead) = tokio::join!(
        wait_for_dlq_count(&sqs, &reject_dlq, 1, Duration::from_secs(150)),
        wait_for_dlq_count(&sqs, &retry_dlq, 1, Duration::from_secs(150)),
    );
    assert_eq!(
        (rejected_dead, retried_dead),
        (1, 1),
        "expected both messages to be dead-lettered within 150s"
    );

    shutdown.cancel();
    reject_handle
        .await
        .expect("reject consumer task panicked")
        .expect("reject consumer returned an error");
    retry_handle
        .await
        .expect("retry consumer task panicked")
        .expect("retry consumer returned an error");

    // Single, draining snapshot — taken only once both consumers have stopped,
    // so nothing can emit into it while it is being read.
    let snapshot = snapshotter.snapshot().into_hashmap();

    // The handler-returned Reject is an independent failure — counted once, on
    // the receive that reached the handler. The redeliveries that followed it
    // were skipped as cascade of that same failure and must not be counted.
    assert_eq!(
        failed_total(&snapshot, "rejected"),
        1,
        "expected exactly one `rejected` failure (the delivery that actually \
         reached the handler); the redeliveries skipped behind the poisoned \
         key must not be counted"
    );
    assert_eq!(
        reject_calls.load(Ordering::SeqCst),
        1,
        "cascaded redeliveries must skip the handler"
    );

    // Retry budget exhausted is likewise an independent failure. Its
    // redeliveries satisfy `retry_count > max_retries` too — only the
    // poisoned-key check ahead of that branch keeps this at 1.
    assert_eq!(
        failed_total(&snapshot, "max_retries_exceeded"),
        1,
        "expected exactly one `max_retries_exceeded` failure"
    );
    assert_eq!(
        retry_calls.load(Ordering::SeqCst),
        2,
        "max_retries(1) gives the retry-key message one initial run and one \
         retry, and its redelivery after that must skip the handler"
    );

    // SQS records no discard at all — not for the cascade, and not for the two
    // counted failures either. This is a deliberate per-backend deviation, and
    // the assertion is on the whole snapshot rather than on a cascade subset
    // because the rule has no exceptions here.
    //
    // The reason is that on SQS a reject deletes nothing: `route_reject` and
    // `route_reject_cascade` both fall through to `reject_visibility`, which
    // resets the visibility timeout to 0 and leaves the message on the queue
    // for native redrive to retire. Neither calls `record_terminal` or
    // `pending_discard`, so the consumer never makes a data-loss claim about a
    // message AWS still owns. See the doc comments on
    // `sns::router::route_reject` and `metrics::record_terminal`.
    //
    // Worth pinning because the pull is toward the opposite: RabbitMQ and
    // inmemory both route every terminal path through the shared helper, so
    // wiring SQS into it "for cross-backend consistency" looks like a fix. It
    // would publish a discard for every message this test drove to a DLQ that
    // demonstrably received them — and, on the redelivery path, one per
    // cascade receive. This goes red instead.
    let discarded = discarded_series(&snapshot);
    assert!(
        discarded.is_empty(),
        "SQS must record no discards — its reject path deletes nothing and \
         leaves the message to native redrive; got {discarded:?}"
    );
}
