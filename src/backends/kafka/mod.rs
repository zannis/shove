pub mod autoscaler;
mod backend;
mod client;
mod constants;
mod consumer;
mod consumer_group;
mod fetch_queue;
#[cfg(feature = "kafka-msk-iam")]
mod msk_iam;
mod offset_reset;
mod publisher;
mod startup;
mod topology;
mod warm_up;

pub use autoscaler::{
    KafkaAutoscalerBackend, KafkaLagStatsProvider, KafkaQueueStats, KafkaQueueStatsProvider,
};
#[cfg(all(feature = "kafka-msk-iam", feature = "test-support"))]
pub use client::prime_admin_oauth_token_for_test;
pub use client::{KafkaClient, KafkaCompression, KafkaConfig};
#[cfg(feature = "kafka-ssl")]
pub use client::{KafkaSasl, KafkaTls};
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::broadcast_assign_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::broadcast_refresh_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::client_id_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::commit_gate_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::completion_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::fetch_queue_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::permit_wait_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::put_back_probe;
pub use consumer::{BatchConsumerOptions, KafkaConsumer};
pub(crate) use consumer_group::validate_commit_policy;
pub(crate) use fetch_queue::FetchQueueTuning;
#[cfg(feature = "env-config")]
pub(crate) use fetch_queue::{
    FETCH_QUEUE_BACKOFF_MS_RANGE, QUEUED_MAX_MESSAGES_KBYTES_RANGE, QUEUED_MIN_MESSAGES_RANGE,
};
#[cfg(all(feature = "kafka-msk-iam", feature = "test-support"))]
#[doc(hidden)]
pub use msk_iam::msk_iam_context_for_test;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use startup::startup_probe;

/// Test-only seam (see the `test-support` feature): the deadline the
/// concurrent receive loop gives its final synchronous commit at shutdown,
/// so an integration test that times a shutdown against a frozen broker
/// asserts against the constant itself rather than a hand-copied value.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn shutdown_commit_deadline_for_test() -> std::time::Duration {
    constants::SHUTDOWN_COMMIT_DEADLINE
}

/// Test-only seam (see the `test-support` feature): the share of that
/// deadline a commit found in flight at shutdown is waited for, so a test
/// asserts against the constant rather than a hand-derived fraction.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn pending_commit_budget_for_test() -> std::time::Duration {
    constants::PENDING_COMMIT_BUDGET
}

/// Test-only seam (see the `test-support` feature): the interval of the
/// receive loop's housekeeping tick, the one arm due on an idle member, so
/// a test that waits for a pass to run reads the constant itself.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn housekeeping_interval_for_test() -> std::time::Duration {
    consumer::HOUSEKEEPING_INTERVAL
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::fence_probe;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::final_commit_spawn_probe;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::dlq_publish_probe;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use consumer::per_record_probe;

/// Test-only seam (see the `test-support` feature): the topic a `ping` asks
/// the broker about, so a test that looks for it in the cluster reads the
/// constant itself.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn ping_probe_topic_for_test() -> &'static str {
    constants::PING_PROBE_TOPIC
}

/// Test-only seam (see the `test-support` feature): the `session.timeout.ms`
/// every shove consumer is created with, so a test that waits past it asserts
/// against the constant itself rather than a hand-copied value.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn session_timeout_for_test() -> std::time::Duration {
    std::time::Duration::from_millis(u64::from(constants::SESSION_TIMEOUT_MS))
}
pub use consumer_group::{
    CommitPolicy, KafkaAutoOffsetReset, KafkaConsumerGroup, KafkaConsumerGroupConfig,
    KafkaConsumerGroupRegistry,
};
pub use offset_reset::{KafkaOffsetReset, KafkaOffsetResetReport, KafkaPartitionOffsetReset};
pub(crate) use offset_reset::{reset_group_offsets, resolved_reset_group_id};
pub use publisher::{KafkaPublisher, KafkaPublisherConfig};
pub use topology::KafkaTopologyDeclarer;
