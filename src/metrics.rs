//! Operational metrics emitted via the `metrics` facade.
//!
//! Consuming services install a recorder (e.g. `metrics-exporter-prometheus`)
//! and expose the scrape endpoint themselves; this crate never opens a port.
//!
//! See `docs/pages/guides/observability.mdx` for the full metric reference.

use std::sync::OnceLock;

/// Default name prefix applied to every metric. Override with [`set_prefix`].
const DEFAULT_PREFIX: &str = "shove";

static PREFIX: OnceLock<String> = OnceLock::new();
static NAMES: OnceLock<MetricNames> = OnceLock::new();

/// Override the prefix applied to every emitted metric name.
///
/// Call once at startup, **before** any metric emission and before installing
/// the recorder. The prefix is materialised into the [`MetricNames`] cache the
/// first time any helper emits, so calling `set_prefix` after that point
/// silently has no effect — and rather than mask the misconfiguration, this
/// function panics in that case. Calling twice in a row also panics.
///
/// The prefix must match Prometheus' metric-name grammar
/// (`[a-zA-Z_][a-zA-Z0-9_]*`); names are formatted as `{prefix}_<suffix>` so
/// hyphens or other special characters in the prefix produce invalid metric
/// names that exporters will reject.
///
/// # Panics
///
/// - If `set_prefix` has already been called.
/// - If any metric has already been emitted (the cache is locked).
pub fn set_prefix(prefix: impl Into<String>) {
    assert!(
        NAMES.get().is_none(),
        "shove::metrics::set_prefix called after metric emission already initialized \
         the name cache; call set_prefix at startup before any broker/publisher work",
    );
    PREFIX
        .set(prefix.into())
        .expect("shove::metrics::set_prefix called twice; the prefix is set-once at startup");
}

fn prefix() -> &'static str {
    // PREFIX is a static OnceLock<String>, so the returned &str is 'static.
    PREFIX.get().map(String::as_str).unwrap_or(DEFAULT_PREFIX)
}

#[allow(dead_code)] // Fields are read by emission helpers behind the `metrics` feature.
pub(crate) struct MetricNames {
    pub messages_consumed_total: String,
    pub messages_failed_total: String,
    pub messages_discarded_total: String,
    pub messages_published_total: String,
    pub message_processing_duration_seconds: String,
    pub message_publish_duration_seconds: String,
    pub message_size_bytes: String,
    pub messages_inflight: String,
    pub queue_backlog: String,
    pub queue_inflight: String,
    pub autoscaler_decisions_total: String,
    pub autoscaler_messages_ready: String,
    pub autoscaler_messages_in_flight: String,
    pub autoscaler_active_consumers: String,
    pub backend_errors_total: String,
    pub connection_events_total: String,
    pub connection_gap_seconds: String,
    pub connection_gaps_unknown_total: String,
    pub connection_outage_seconds: String,
}

#[allow(dead_code)] // used by emission helpers when the `metrics` feature is on
pub(crate) fn names() -> &'static MetricNames {
    NAMES.get_or_init(|| {
        let p = prefix();
        MetricNames {
            messages_consumed_total: format!("{p}_messages_consumed_total"),
            messages_failed_total: format!("{p}_messages_failed_total"),
            messages_discarded_total: format!("{p}_messages_discarded_total"),
            messages_published_total: format!("{p}_messages_published_total"),
            message_processing_duration_seconds: format!("{p}_message_processing_duration_seconds"),
            message_publish_duration_seconds: format!("{p}_message_publish_duration_seconds"),
            message_size_bytes: format!("{p}_message_size_bytes"),
            messages_inflight: format!("{p}_messages_inflight"),
            queue_backlog: format!("{p}_queue_backlog"),
            queue_inflight: format!("{p}_queue_inflight"),
            autoscaler_decisions_total: format!("{p}_autoscaler_decisions_total"),
            autoscaler_messages_ready: format!("{p}_autoscaler_messages_ready"),
            autoscaler_messages_in_flight: format!("{p}_autoscaler_messages_in_flight"),
            autoscaler_active_consumers: format!("{p}_autoscaler_active_consumers"),
            backend_errors_total: format!("{p}_backend_errors_total"),
            connection_events_total: format!("{p}_connection_events_total"),
            connection_gap_seconds: format!("{p}_connection_gap_seconds"),
            connection_gaps_unknown_total: format!("{p}_connection_gaps_unknown_total"),
            connection_outage_seconds: format!("{p}_connection_outage_seconds"),
        }
    })
}

use crate::outcome::Outcome;

/// Stable string label for an [`Outcome`].
#[allow(dead_code)]
pub(crate) fn outcome_label(o: &Outcome) -> &'static str {
    match o {
        Outcome::Ack => "ack",
        Outcome::Retry => "retry",
        Outcome::Reject => "reject",
        Outcome::Defer => "defer",
    }
}

/// Reason categories for messages that failed in the consumer pipeline.
///
/// Includes both pre-handler failures (oversize, deserialize, pending_full)
/// and post-handler terminal outcomes (timeout, max_retries_exceeded,
/// rejected) so operators can alert on every code path that retires a
/// message without an Ack.
///
/// # Sequenced consumers: count independent failures, not cascades
///
/// On a sequenced topic declared with [`SequenceFailure::FailAll`], one
/// message failing poisons its sequence key: every delivery already buffered
/// for that key, plus every later delivery that arrives while the key stays
/// poisoned, is dead-lettered without ever reaching the handler.
///
/// Only the message that *actually* failed is counted. The cascade is not.
///
/// The reason is that a cascade discard is not an independent failure — it is
/// collateral of one already-counted failure. Counting it would scale
/// `shove_messages_failed_total` by the queue depth behind the poisoned key,
/// so a single bad message could register as hundreds of failures and make the
/// counter useless for exactly the alerting it exists to support. The
/// cascade's size is an ordering-policy consequence, observable through the
/// `warn!`/`info!` logs at each poisoning site, not a failure count.
///
/// The rule applies to every backend that implements poisoned-key semantics —
/// since `SequenceFailure::FailAll` reached parity, that is all six. Each
/// cascade site is marked with a
/// `// Cascade: intentionally not counted` comment pointing back here, so the
/// backends do not drift apart the next time one of them is touched.
///
/// ## Hold-queue eviction is *not* a cascade
///
/// [`FailReason::SequenceTimeout`] looks like a cascade — one stuck key, every
/// message buffered behind it dead-lettered — but the test above is whether an
/// already-counted failure accounts for the discard, and here none does. A key
/// enters `AwaitingRetry` because a handler returned `Retry`, which is not a
/// failure and is not counted; the retried message itself survives in its hold
/// queue. The buffered messages are destroyed with nothing else standing in for
/// them, so each one is counted individually — the count therefore scales with
/// the depth behind the stuck key, deliberately, because that number is the
/// size of the loss and is what an operator alerting on this needs.
///
/// # In-process broker drops are log-only
///
/// The in-memory backend destroys messages in a handful of places a real
/// backend cannot: an in-flight handler cancelled by shutdown, a sequenced
/// retry cancelled during its backoff sleep, a retry re-enqueue refused because
/// the broker is already shutting down, and an unsequenced redelivery whose
/// target queue is gone or whose enqueue exceeds the 30s capacity timeout.
/// None of them is counted, deliberately:
///
/// - The in-process broker has no durability by construction. Shutdown also
///   destroys everything still sitting in its queues, which is not observable
///   from consumer code — so counting only the drops that happen to pass
///   through a consumer would publish a precise-looking number that is wrong
///   by an unbounded amount.
/// - No other backend can emit such a reason. Real brokers redeliver after a
///   consumer stops, precisely because nothing was acked, so a `shutdown_drop`
///   label would be permanently single-backend — exactly the drift this
///   section exists to prevent.
///
/// The condition is a property of the backend rather than of the message, so
/// logs are the right surface: every such site warns with the queue (or shard),
/// sequence key where there is one, and message id, and the sequenced ones are
/// marked `// Shutdown drop: intentionally not counted`.
///
/// [`SequenceFailure::FailAll`]: crate::topology::SequenceFailure
#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub(crate) enum FailReason {
    Oversize,
    Deserialize,
    PendingFull,
    Timeout,
    MaxRetriesExceeded,
    Rejected,
    SchemaFrame,
    SchemaValidation,
    /// The schema registry could not answer for a record's schema id right
    /// now: a transport failure, or a 5xx after the client's own retries.
    /// The consumer keeps the record and asks again after a delay, so this
    /// counts once per wait and is never a discard, because nothing was
    /// dropped or dead-lettered. One of the two reasons `record_failed`
    /// counts that never reach `record_terminal` on their own: the other is
    /// `Timeout`, which a timed-out handler counts before it routes to its
    /// configured timeout outcome, counted under that outcome's own reason.
    /// Kafka (`kafka-schema-registry`) only.
    SchemaUnavailable,
    /// The broker delivered something that is not a well-formed `shove`
    /// message for this consumer, so it was retired without ever reaching the
    /// handler: a Redis stream entry with no payload field.
    ///
    /// Distinct from [`FailReason::Deserialize`], which means the payload was
    /// present and the codec rejected it. `Malformed` means the envelope
    /// itself is unusable, which points at a foreign writer or a publisher
    /// that is not using `shove` — a different fix. The specific missing field
    /// is in the accompanying `warn!`.
    ///
    /// In practice this is **Redis-only**. The SQS sequenced consumer carries
    /// the same guard for a message with no `MessageGroupId`, but shard queues
    /// are declared FIFO and SQS refuses such a send outright, so that arm
    /// cannot fire on the supported topology — do not treat `malformed` as an
    /// SQS signal.
    Malformed,
    /// A sequence key sat in `AwaitingRetry` past `hold_queue_timeout`, so
    /// every message buffered behind it was dead-lettered to unblock the key.
    ///
    /// Deliberately not [`FailReason::Timeout`], which means a single handler
    /// exceeded `handler_timeout`. Conflating them would hide a stuck
    /// *ordering* key — a topology/backoff problem — inside a handler-latency
    /// alert. Currently RabbitMQ-only; it is the only backend that implements
    /// hold-queue eviction.
    ///
    /// Counted once per dead-lettered message rather than excluded as a
    /// cascade — see "Hold-queue eviction is *not* a cascade" on this enum for
    /// why.
    SequenceTimeout,
    /// A `Retry` or `Defer` republish was refused in a way no later send can
    /// get past, too large for the producer or the broker or invalid to the
    /// broker, so the message was dead-lettered under the death reason
    /// `republish_failed` instead, or discarded when its dead letter could
    /// not be published either. Emitted after the handler ran, once per
    /// delivery, by Kafka only.
    RepublishFailed,
    /// The NATS client dropped an incoming message because the
    /// subscription's buffer was full. NatsCore only, recorded once per
    /// slow-consumer event under `topic="unknown"`, because async-nats names
    /// only the subscription id and exposes no way to map it to a topic. A
    /// lower bound: the client drops an event when its 128-slot event channel
    /// is full, and the message it reports on is still uncounted.
    SlowConsumer,
}

#[allow(dead_code)]
impl FailReason {
    pub(crate) fn as_label(self) -> &'static str {
        match self {
            FailReason::Oversize => "oversize",
            FailReason::Deserialize => "deserialize",
            FailReason::PendingFull => "pending_full",
            FailReason::Timeout => "timeout",
            FailReason::MaxRetriesExceeded => "max_retries_exceeded",
            FailReason::Rejected => "rejected",
            FailReason::SchemaFrame => "schema_frame",
            FailReason::SchemaValidation => "schema_validation",
            FailReason::SchemaUnavailable => "schema_unavailable",
            FailReason::Malformed => "malformed",
            FailReason::SequenceTimeout => "sequence_timeout",
            FailReason::RepublishFailed => "republish_failed",
            FailReason::SlowConsumer => "slow_consumer",
        }
    }

    /// Classify a schema-registry DLQ death-reason into a metric reason.
    ///
    /// Frame-level failures (`schema_frame_invalid`, `schema_unsupported_codec`)
    /// map to [`FailReason::SchemaFrame`]; subject-resolve and validation
    /// failures (and any unrecognised reason) map to
    /// [`FailReason::SchemaValidation`].
    #[cfg(feature = "kafka-schema-registry")]
    pub(crate) fn for_schema_reason(reason: &str) -> FailReason {
        match reason {
            "schema_frame_invalid"
            | "schema_unsupported_codec"
            | "schema_message_index_rejected" => FailReason::SchemaFrame,
            _ => FailReason::SchemaValidation,
        }
    }
}

/// Backend identifier label values used in `backend_errors_total` and the
/// `connection_*` metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub(crate) enum BackendLabel {
    InMemory,
    RabbitMq,
    Kafka,
    Nats,
    NatsCore,
    Redis,
    SnsSqs,
}

#[allow(dead_code)]
impl BackendLabel {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            BackendLabel::InMemory => "inmemory",
            BackendLabel::RabbitMq => "rabbitmq",
            BackendLabel::Kafka => "kafka",
            BackendLabel::Nats => "nats",
            BackendLabel::NatsCore => "nats_core",
            BackendLabel::Redis => "redis",
            BackendLabel::SnsSqs => "sns_sqs",
        }
    }
}

/// Event label values for `connection_events_total{event}`.
#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub(crate) enum ConnectionEvent {
    Disconnected,
    Reconnected,
    ServerError,
}

#[allow(dead_code)]
impl ConnectionEvent {
    pub(crate) fn as_label(self) -> &'static str {
        match self {
            ConnectionEvent::Disconnected => "disconnected",
            ConnectionEvent::Reconnected => "reconnected",
            ConnectionEvent::ServerError => "server_error",
        }
    }
}

/// Backend error category for `backend_errors_total{kind}`.
#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub(crate) enum BackendErrorKind {
    Connection,
    Publish,
    Consume,
    Topology,
    Ack,
}

#[allow(dead_code)]
impl BackendErrorKind {
    pub(crate) fn as_label(self) -> &'static str {
        match self {
            BackendErrorKind::Connection => "connection",
            BackendErrorKind::Publish => "publish",
            BackendErrorKind::Consume => "consume",
            BackendErrorKind::Topology => "topology",
            BackendErrorKind::Ack => "ack",
        }
    }
}

const DEFAULT_GROUP: &str = "default";

#[allow(dead_code)]
pub(crate) fn group_label(group: Option<&str>) -> &str {
    group.unwrap_or(DEFAULT_GROUP)
}

// ---------------------------------------------------------------------------
// Emission helpers — `#[cfg(feature = "metrics")]` real bodies; no-op stubs
// when the feature is off.
// ---------------------------------------------------------------------------

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_consumed(topic: &str, group: Option<&str>, outcome: &Outcome) {
    ::metrics::counter!(
        names().messages_consumed_total.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "outcome" => outcome_label(outcome),
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_consumed(_: &str, _: Option<&str>, _: &Outcome) {}

/// `record_consumed` for a whole batch at once, so a batch consumer's
/// `messages_consumed_total` counts *messages* (comparable with the
/// single-message consumers) rather than flushes.
#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_consumed_n(topic: &str, group: Option<&str>, outcome: &Outcome, count: u64) {
    if count == 0 {
        return;
    }
    ::metrics::counter!(
        names().messages_consumed_total.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "outcome" => outcome_label(outcome),
    )
    .increment(count);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_consumed_n(_: &str, _: Option<&str>, _: &Outcome, _: u64) {}

#[cfg(feature = "metrics")]
pub(crate) fn record_failed(topic: &str, group: Option<&str>, reason: FailReason) {
    ::metrics::counter!(
        names().messages_failed_total.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "reason" => reason.as_label(),
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_failed(_: &str, _: Option<&str>, _: FailReason) {}

/// `record_failed` for a whole batch at once, so a batch consumer's
/// `messages_failed_total` counts *messages* (comparable with the
/// single-message consumers) rather than flushes.
#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_failed_n(topic: &str, group: Option<&str>, reason: FailReason, count: u64) {
    if count == 0 {
        return;
    }
    ::metrics::counter!(
        names().messages_failed_total.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "reason" => reason.as_label(),
    )
    .increment(count);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_failed_n(_: &str, _: Option<&str>, _: FailReason, _: u64) {}

#[cfg(feature = "metrics")]
pub(crate) fn record_discarded(topic: &str, group: Option<&str>, reason: FailReason) {
    ::metrics::counter!(
        names().messages_discarded_total.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "reason" => reason.as_label(),
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_discarded(_: &str, _: Option<&str>, _: FailReason) {}

/// `record_discarded` for `count` messages at once.
#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_discarded_n(topic: &str, group: Option<&str>, reason: FailReason, count: u64) {
    if count == 0 {
        return;
    }
    ::metrics::counter!(
        names().messages_discarded_total.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "reason" => reason.as_label(),
    )
    .increment(count);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_discarded_n(_: &str, _: Option<&str>, _: FailReason, _: u64) {}

/// Record a message being retired by a *terminal outcome* — retry-budget
/// exhaustion or an explicit [`Outcome::Reject`] — and return the pending
/// `messages_discarded_total` increment for the caller to [confirm] once the
/// broker has actually retired the message.
///
/// Backends call this rather than [`record_failed`] directly, so the pairing
/// cannot drift backend-to-backend: `messages_failed_total` counts everything
/// that failed, `messages_discarded_total` counts the subset that was lost
/// because there was nowhere to put it. A non-zero discard rate means data
/// loss, and is the alerting signal that retry-budget exhaustion on a bare
/// topology previously lacked entirely — it was visible only as a `WARN` line.
///
/// The failure is counted immediately because it already happened — the
/// handler rejected the message or burned its last retry, and nothing the
/// broker does next changes that. The *discard* is deliberately not, because
/// it is a claim about the message no longer existing, and at this point the
/// nack / delete / commit that retires it has not been issued yet. See
/// [`PendingDiscard`].
///
/// Scope, in the two directions it is easy to get wrong:
///
/// - **Not everything that discards is counted — yet.** The contract is that
///   a message dropped *before* the handler (oversize, undecodable, or a
///   batch-accumulation drop) settles a discard under exactly the same rules
///   as a post-handler terminal outcome: the increment lands iff the message
///   is truly gone — no DLQ declared, or the DLQ publish failed and the
///   message was retired anyway — and the retirement was
///   broker-acknowledged. Kafka (all three group-consume
///   paths), RabbitMQ and the in-memory backend meet that contract on their
///   **consume** paths: every drop between the topic and the handler is
///   counted there. No backend's counter is complete outright, because the
///   DLQ *drain* loops (`run_dlq`) sit outside the contract on all three: a
///   dead message the drain cannot decode, or that fails its size gate, is
///   retired with no discard accounting (`backends::kafka::consumer` and
///   `backends::rabbitmq::consumer` drain arms,
///   `backends::inmemory::consumer::run_dlq_impl`) — and a drained message
///   never re-enters a DLQ, so dropping it there is final. NATS and Redis
///   are further behind: their consume-path pre-handler drops still record
///   only `messages_failed_total` (`backends::nats::consumer`
///   oversize/deserialize sites and the batch ingest,
///   `backends::redis::consumer` oversize/deserialize sites), so on those
///   two the counter is a lower bound before the drain gap even enters into
///   it. The one NATS pre-handler drop that counts is a dead letter that can
///   never be published, refused by the client or the stream as too large:
///   the message is retired with no copy anywhere and counted on the
///   confirmed ack, as are the same refusal of a reject's dead letter and of
///   a retry's republished copy (`FailReason::RepublishFailed`). That count
///   can be one too many when an earlier attempt for the same copy reached the
///   stream and lost its acknowledgement before the server's `max_payload` or
///   the stream's maximum message size was lowered: the copy exists, nothing
///   is lost, and JetStream cannot look a stored message up by its id to
///   tell. Read the counter as: complete for consume-path drops on Kafka,
///   RabbitMQ and InMemory; a lower bound everywhere else, and on every
///   `run_dlq` drain.
/// - **NatsCore is a lower bound by construction.** Core NATS keeps no copy
///   of a delivered message, so the consumer counts one as discarded when it
///   drops it: a terminal outcome with no DLQ, a dead letter refused before
///   the client enqueued it, and, under `FailReason::Timeout`, every message
///   still buffered, held for a `Retry` or `Defer`, or in a handler when the
///   consumer shuts down or is aborted. An enqueued dead letter is never
///   counted, whether or not the flush after it succeeded. Uncounted: messages
///   that reach the subscription after its shutdown drain spent its poll
///   budget (`subscription_capacity`, capped at 4096), slow-consumer drops
///   whose event async-nats lost, and `run_dlq`'s drops. The slow-consumer
///   drops it does report are counted under `topic="unknown"` and
///   `reason="slow_consumer"`, since async-nats cannot name their topic.
/// - **Not every terminal outcome is a discard.** SNS/SQS deliberately never
///   calls this: its reject path deletes nothing, it makes the message visible
///   again for AWS-side redrive. See `backends::sns::router::route_reject`.
/// - **Not every failed dead letter is a discard.** On Kafka's concurrent,
///   sequenced and batch consumers a dead letter that fails and may land
///   later retires nothing. No commit passes the record: the concurrent
///   consumer reconnects and is handed it again, the sequenced one keeps it
///   and tries the publish again, the batch consumer seeks the record's
///   partition back to it and is handed the batch again from there, and the
///   pending discard settles as survived. One that fails with an error no
///   retry gets past, such as a producer that cannot be built, retires
///   nothing either: the member ends with that error, and no discard is
///   counted for the record. The one dead letter there whose failure is a
///   discard is one that can never be published, refused by the producer or
///   the broker as too large or as invalid: the record is retired as lost and
///   counted, under `FailReason::RepublishFailed` when its `Retry` or `Defer`
///   copy could not be published before it.
/// - **Not every failure is terminal.** Two reasons `record_failed` counts
///   never reach this function on their own. `FailReason::SchemaUnavailable`:
///   the consumer keeps the record and retries the lookup, so there is
///   nothing to retire and `messages_discarded_total` must not move for it.
///   `FailReason::Timeout`: a timed-out handler counts it and then routes to
///   its configured timeout outcome, whose own reason is what reaches here.
///
/// `has_dlq` is `topology.dlq().is_some()` at the call site.
///
/// [confirm]: PendingDiscard::confirm
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_terminal(
    topic: &str,
    group: Option<&str>,
    reason: FailReason,
    has_dlq: bool,
) -> PendingDiscard {
    record_failed(topic, group, reason);
    pending_discard(topic, group, reason, has_dlq)
}

/// Track a pending discard *without* counting a failure.
///
/// For the one terminal path that retires a message it must not count as a
/// failure: a [`SequenceFailure::FailAll`] cascade, where the message is
/// dead-lettered as collateral of an already-counted failure rather than on
/// its own merits. See [`FailReason`] for why that distinction matters.
///
/// The discard half still applies. `messages_failed_total` counts independent
/// failures, but `messages_discarded_total` is a data-loss claim, and a
/// cascaded message dropped with no DLQ is just as gone as any other.
///
/// [`SequenceFailure::FailAll`]: crate::topology::SequenceFailure
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn pending_discard(
    topic: &str,
    group: Option<&str>,
    reason: FailReason,
    has_dlq: bool,
) -> PendingDiscard {
    PendingDiscard {
        topic: topic.to_string(),
        group: group.map(str::to_string),
        reason,
        has_dlq,
    }
}

/// A `messages_discarded_total` increment that has been *decided* but not yet
/// *earned*.
///
/// `messages_discarded_total` carries a strong public guarantee: every
/// increment is a message that no longer exists. Recording it at the moment a
/// terminal outcome is decided breaks that guarantee, because the operation
/// that retires the message can still fail — a `basic.nack` on a closing
/// RabbitMQ channel, a transactional reject that never commits, a Redis `XACK`
/// against a dropped connection. In each of those cases the delivery stays
/// unacknowledged and the broker redelivers it, so a discard recorded up front
/// is a false data-loss alert during exactly the backend outage an operator is
/// already trying to read.
///
/// So the increment is held here and only applied when the caller confirms the
/// retirement landed. The type is `#[must_use]`: a terminal path that neither
/// confirms nor explicitly drops this is a compile-time warning, which is what
/// keeps the accounting honest as new terminal paths are added.
///
/// Dropping it without confirming is the correct move when the message
/// survived — the counter simply does not move, and `messages_failed_total`
/// still records that processing failed.
#[must_use = "a discard is not counted until `confirm`/`confirm_lost` is called; \
              drop it explicitly when the message survived"]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) struct PendingDiscard {
    topic: String,
    group: Option<String>,
    reason: FailReason,
    has_dlq: bool,
}

#[allow(dead_code)] // Callers gated behind backend features.
impl PendingDiscard {
    /// The delivery is retired: the broker will not deliver it again.
    ///
    /// Records the discard when the topic declares no DLQ, so the message was
    /// dropped rather than dead-lettered. With a DLQ configured the message
    /// still exists — in the DLQ — so nothing is counted.
    ///
    /// Call this only against a broker-acknowledged retirement — a
    /// server-confirmed ack (NATS `confirmed_ack`), an `XACK` that reported
    /// actually acknowledging the entry, or a synchronous commit that returned
    /// `Ok`. Handing a message off to something that will retire it later does
    /// not qualify: Kafka's concurrent consumer therefore carries the pending
    /// record into its offset tracker rather than settling at hand-off, and
    /// the tracker's commits are made with `CommitMode::Sync`, on a thread of
    /// their own, so there is a real acknowledgement to settle against. See
    /// `backends::kafka::consumer::signal_completion`.
    ///
    /// Where a retirement is genuinely ambiguous — a commit that failed, a
    /// partition revoked before its commit landed — settle with [`survived`]
    /// instead. Undercounting a drop that did happen is acceptable;
    /// counting one that did not defeats the purpose of the metric.
    ///
    /// [`survived`]: Self::survived
    pub(crate) fn confirm(self) {
        if !self.has_dlq {
            record_discarded(&self.topic, self.group.as_deref(), self.reason);
        }
    }

    /// The message is retired and the DLQ did not receive it.
    ///
    /// For backends that retire a delivery even when the dead-letter publish
    /// failed, rather than looping a poison message forever. The message is
    /// gone and nothing holds a copy, so this is data loss whether or not a
    /// DLQ was configured — the case a plain [`confirm`] would miss, because
    /// `has_dlq` describes the topology, not where the message ended up.
    ///
    /// [`confirm`]: Self::confirm
    pub(crate) fn confirm_lost(self) {
        record_discarded(&self.topic, self.group.as_deref(), self.reason);
    }

    /// The message survived — it was requeued, redelivered, or left pending.
    ///
    /// Records nothing. Exists so a call site can say so explicitly instead of
    /// silencing the `must_use` with a `let _ =` that reads like an oversight.
    pub(crate) fn survived(self) {}
}

#[cfg(feature = "metrics")]
pub(crate) fn record_published(topic: &str, ok: bool) {
    record_published_n(topic, ok, 1);
}

#[cfg(not(feature = "metrics"))]
pub(crate) fn record_published(_: &str, _: bool) {}

#[cfg(feature = "metrics")]
pub(crate) fn record_published_n(topic: &str, ok: bool, count: u64) {
    if count == 0 {
        return;
    }
    let outcome = if ok { "success" } else { "error" };
    ::metrics::counter!(
        names().messages_published_total.as_str(),
        "topic" => topic.to_string(),
        "outcome" => outcome,
    )
    .increment(count);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_published_n(_: &str, _: bool, _: u64) {}

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_processing_duration(
    topic: &str,
    group: Option<&str>,
    outcome: &Outcome,
    elapsed_secs: f64,
) {
    ::metrics::histogram!(
        names().message_processing_duration_seconds.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
        "outcome" => outcome_label(outcome),
    )
    .record(elapsed_secs);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_processing_duration(_: &str, _: Option<&str>, _: &Outcome, _: f64) {}

#[cfg(feature = "metrics")]
pub(crate) fn record_publish_duration(topic: &str, ok: bool, elapsed_secs: f64) {
    let outcome = if ok { "success" } else { "error" };
    ::metrics::histogram!(
        names().message_publish_duration_seconds.as_str(),
        "topic" => topic.to_string(),
        "outcome" => outcome,
    )
    .record(elapsed_secs);
}

#[cfg(not(feature = "metrics"))]
pub(crate) fn record_publish_duration(_: &str, _: bool, _: f64) {}

#[cfg(feature = "metrics")]
// Every *consumer* backend calls this. The allow is still load-bearing for
// exactly one feature set — `pub-aws-sns` without `aws-sns-sqs`, which
// compiles the SNS publisher and no consumer at all — so it cannot be dropped.
// That also means the lint cannot be relied on to catch a backend that forgets
// the call; `tests/metrics_redis_message_size.rs` exists because Redis did.
#[allow(dead_code)]
pub(crate) fn record_message_size(topic: &str, group: Option<&str>, bytes: usize) {
    ::metrics::histogram!(
        names().message_size_bytes.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
    )
    .record(bytes as f64);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_message_size(_: &str, _: Option<&str>, _: usize) {}

#[cfg(feature = "metrics")]
pub(crate) fn inc_inflight(topic: &str, group: Option<&str>, count: u64) {
    ::metrics::gauge!(
        names().messages_inflight.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
    )
    .increment(count as f64);
}

#[cfg(not(feature = "metrics"))]
pub(crate) fn inc_inflight(_: &str, _: Option<&str>, _: u64) {}

#[cfg(feature = "metrics")]
pub(crate) fn dec_inflight(topic: &str, group: Option<&str>, count: u64) {
    ::metrics::gauge!(
        names().messages_inflight.as_str(),
        "topic" => topic.to_string(),
        "consumer_group" => group_label(group).to_string(),
    )
    .decrement(count as f64);
}

#[cfg(not(feature = "metrics"))]
pub(crate) fn dec_inflight(_: &str, _: Option<&str>, _: u64) {}

/// RAII handle that increments the inflight gauge on construction and
/// decrements it on drop. Use this instead of paired `inc_inflight` /
/// `dec_inflight` calls so the decrement runs even on panic, early
/// return, or `?`-shortcircuit.
#[allow(dead_code)]
pub(crate) struct InflightGuard {
    topic: std::sync::Arc<str>,
    group: Option<std::sync::Arc<str>>,
    count: u64,
}

#[allow(dead_code)]
impl InflightGuard {
    pub(crate) fn new(topic: std::sync::Arc<str>, group: Option<std::sync::Arc<str>>) -> Self {
        Self::with_count(topic, group, 1)
    }

    /// Batch variant: the gauge counts *messages* in flight, so a batch of
    /// `count` messages handed to a handler moves it by `count`, not by one.
    /// Keeps `messages_inflight` comparable between the single-message and
    /// batch consumers.
    pub(crate) fn with_count(
        topic: std::sync::Arc<str>,
        group: Option<std::sync::Arc<str>>,
        count: u64,
    ) -> Self {
        inc_inflight(&topic, group.as_deref(), count);
        Self {
            topic,
            group,
            count,
        }
    }

    /// Convenience constructor for borrowed inputs.
    pub(crate) fn from_refs(topic: &str, group: Option<&str>) -> Self {
        Self::new(std::sync::Arc::from(topic), group.map(std::sync::Arc::from))
    }

    /// Convenience constructor for borrowed inputs — see [`Self::with_count`].
    pub(crate) fn from_refs_n(topic: &str, group: Option<&str>, count: u64) -> Self {
        Self::with_count(
            std::sync::Arc::from(topic),
            group.map(std::sync::Arc::from),
            count,
        )
    }

    pub(crate) fn topic(&self) -> &str {
        &self.topic
    }

    pub(crate) fn group(&self) -> Option<&str> {
        self.group.as_deref()
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        dec_inflight(&self.topic, self.group.as_deref(), self.count);
    }
}

/// Publish one queue-depth sample as gauges.
///
/// Emitted by [`QueueDepthSampler`](crate::queue_depth::QueueDepthSampler),
/// which is independent of the autoscaler: an operator who runs a fixed
/// consumer pool still gets backlog and broker-side in-flight depth, instead
/// of losing the signal along with the `shove_autoscaler_*` gauges.
///
/// A `None` field emits **nothing**. Every backend fills what it can and
/// leaves the rest unset (see [`AutoscaleMetrics`]), and setting an unknown
/// depth to `0` would publish "the queue is empty" — the exact reading an
/// operator would alert on. An absent series is honest; a zero is not.
///
/// Only `backlog` and `inflight` are published. [`AutoscaleMetrics`]'s other
/// two fields are reserved for strategies that compute them locally; no
/// backend's `snapshot` fills either, so a series for them would be
/// permanently empty.
///
/// [`AutoscaleMetrics`]: crate::autoscale_metrics::AutoscaleMetrics
#[cfg(feature = "metrics")]
pub(crate) fn record_queue_depth(queue: &str, sample: &crate::AutoscaleMetrics) {
    if let Some(backlog) = sample.backlog {
        ::metrics::gauge!(
            names().queue_backlog.as_str(),
            "topic" => queue.to_string(),
        )
        .set(backlog as f64);
    }
    if let Some(inflight) = sample.inflight {
        ::metrics::gauge!(
            names().queue_inflight.as_str(),
            "topic" => queue.to_string(),
        )
        .set(inflight as f64);
    }
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_queue_depth(_: &str, _: &crate::AutoscaleMetrics) {}

#[cfg(feature = "metrics")]
pub(crate) fn record_autoscaler_decision(group: &str, direction: &'static str) {
    ::metrics::counter!(
        names().autoscaler_decisions_total.as_str(),
        "consumer_group" => group.to_string(),
        "direction" => direction,
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub(crate) fn record_autoscaler_decision(_: &str, _: &'static str) {}

#[cfg(feature = "metrics")]
pub(crate) fn record_autoscaler_backlog(
    group: &str,
    messages_ready: u64,
    messages_in_flight: u64,
    active_consumers: u16,
) {
    ::metrics::gauge!(
        names().autoscaler_messages_ready.as_str(),
        "consumer_group" => group.to_string(),
    )
    .set(messages_ready as f64);
    ::metrics::gauge!(
        names().autoscaler_messages_in_flight.as_str(),
        "consumer_group" => group.to_string(),
    )
    .set(messages_in_flight as f64);
    ::metrics::gauge!(
        names().autoscaler_active_consumers.as_str(),
        "consumer_group" => group.to_string(),
    )
    .set(active_consumers as f64);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_autoscaler_backlog(_: &str, _: u64, _: u64, _: u16) {}

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_backend_error(backend: BackendLabel, kind: BackendErrorKind) {
    ::metrics::counter!(
        names().backend_errors_total.as_str(),
        "backend" => backend.as_str(),
        "kind" => kind.as_label(),
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_backend_error(_: BackendLabel, _: BackendErrorKind) {}

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_events(backend: BackendLabel, event: ConnectionEvent, count: u64) {
    if count == 0 {
        return;
    }
    ::metrics::counter!(
        names().connection_events_total.as_str(),
        "backend" => backend.as_str(),
        "event" => event.as_label(),
    )
    .increment(count);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_events(_: BackendLabel, _: ConnectionEvent, _: u64) {}

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_gap(backend: BackendLabel, gap: std::time::Duration) {
    ::metrics::histogram!(
        names().connection_gap_seconds.as_str(),
        "backend" => backend.as_str(),
    )
    .record(gap.as_secs_f64());
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_gap(_: BackendLabel, _: std::time::Duration) {}

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_gaps_unknown(backend: BackendLabel, count: u64) {
    if count == 0 {
        return;
    }
    ::metrics::counter!(
        names().connection_gaps_unknown_total.as_str(),
        "backend" => backend.as_str(),
    )
    .increment(count);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_gaps_unknown(_: BackendLabel, _: u64) {}

#[cfg(feature = "metrics")]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_outage(backend: BackendLabel, seconds: f64) {
    ::metrics::gauge!(
        names().connection_outage_seconds.as_str(),
        "backend" => backend.as_str(),
    )
    .set(seconds);
}

#[cfg(not(feature = "metrics"))]
#[allow(dead_code)] // Callers gated behind backend features.
pub(crate) fn record_connection_outage(_: BackendLabel, _: f64) {}

#[cfg(test)]
mod tests {
    use super::*;

    // PREFIX is process-wide and set-once. We don't test the override path
    // here because it would race with other tests — covered separately by
    // a dedicated integration-style test that runs in its own process.
    #[test]
    fn default_prefix_is_shove() {
        assert_eq!(prefix(), "shove");
    }

    #[test]
    fn names_use_default_prefix() {
        let n = names();
        assert_eq!(
            n.messages_consumed_total.as_str(),
            "shove_messages_consumed_total"
        );
        assert_eq!(
            n.messages_failed_total.as_str(),
            "shove_messages_failed_total"
        );
        assert_eq!(
            n.messages_discarded_total.as_str(),
            "shove_messages_discarded_total"
        );
        assert_eq!(
            n.messages_published_total.as_str(),
            "shove_messages_published_total"
        );
        assert_eq!(
            n.message_processing_duration_seconds.as_str(),
            "shove_message_processing_duration_seconds"
        );
        assert_eq!(
            n.message_publish_duration_seconds.as_str(),
            "shove_message_publish_duration_seconds"
        );
        assert_eq!(n.message_size_bytes.as_str(), "shove_message_size_bytes");
        assert_eq!(n.messages_inflight.as_str(), "shove_messages_inflight");
        assert_eq!(
            n.autoscaler_decisions_total.as_str(),
            "shove_autoscaler_decisions_total"
        );
        assert_eq!(
            n.backend_errors_total.as_str(),
            "shove_backend_errors_total"
        );
        assert_eq!(
            n.connection_events_total.as_str(),
            "shove_connection_events_total"
        );
        assert_eq!(
            n.connection_gap_seconds.as_str(),
            "shove_connection_gap_seconds"
        );
        assert_eq!(
            n.connection_gaps_unknown_total.as_str(),
            "shove_connection_gaps_unknown_total"
        );
        assert_eq!(
            n.connection_outage_seconds.as_str(),
            "shove_connection_outage_seconds"
        );
    }

    #[test]
    fn names_are_cached_static_pointers() {
        let a = names();
        let b = names();
        // Same allocation reused on every call — verifies the OnceLock cache.
        assert!(std::ptr::eq(a, b));
    }

    #[test]
    fn backend_label_as_str_all_variants() {
        assert_eq!(BackendLabel::InMemory.as_str(), "inmemory");
        assert_eq!(BackendLabel::RabbitMq.as_str(), "rabbitmq");
        assert_eq!(BackendLabel::Kafka.as_str(), "kafka");
        assert_eq!(BackendLabel::Nats.as_str(), "nats");
        assert_eq!(BackendLabel::NatsCore.as_str(), "nats_core");
        assert_eq!(BackendLabel::Redis.as_str(), "redis");
        assert_eq!(BackendLabel::SnsSqs.as_str(), "sns_sqs");
    }

    #[test]
    fn backend_error_kind_as_str_all_variants() {
        assert_eq!(BackendErrorKind::Connection.as_label(), "connection");
        assert_eq!(BackendErrorKind::Publish.as_label(), "publish");
        assert_eq!(BackendErrorKind::Consume.as_label(), "consume");
        assert_eq!(BackendErrorKind::Topology.as_label(), "topology");
        assert_eq!(BackendErrorKind::Ack.as_label(), "ack");
    }

    /// The queue-depth gauges are the series the sampler exists to publish,
    /// so operators alert on these exact names. Pin them, and pin that they
    /// are *not* under the `autoscaler_` namespace — the whole point is that
    /// they survive autoscaling being turned off.
    #[test]
    fn queue_depth_gauge_names_use_default_prefix() {
        let n = names();
        assert_eq!(n.queue_backlog.as_str(), "shove_queue_backlog");
        assert_eq!(n.queue_inflight.as_str(), "shove_queue_inflight");
        for name in [n.queue_backlog.as_str(), n.queue_inflight.as_str()] {
            assert!(
                !name.contains("autoscaler"),
                "{name} must not live in the autoscaler namespace",
            );
        }
        // …and must not collide with the process-side in-flight gauge, which
        // counts messages inside a handler right now rather than messages the
        // broker has delivered and is waiting to have acked.
        assert_ne!(n.queue_inflight.as_str(), n.messages_inflight.as_str());
    }

    #[test]
    fn autoscaler_backlog_gauge_names_use_default_prefix() {
        let n = names();
        assert_eq!(
            n.autoscaler_messages_ready.as_str(),
            "shove_autoscaler_messages_ready"
        );
        assert_eq!(
            n.autoscaler_messages_in_flight.as_str(),
            "shove_autoscaler_messages_in_flight"
        );
        assert_eq!(
            n.autoscaler_active_consumers.as_str(),
            "shove_autoscaler_active_consumers"
        );
    }

    /// `reason` label values are a public observability surface: operators
    /// write alerts against these exact strings, so renaming one silently
    /// breaks dashboards in a way no compiler catches. Pin every value, and
    /// pin the set — a new variant must add a line here, which is the prompt
    /// to also document it in `docs/pages/guides/observability.mdx`.
    #[test]
    fn fail_reason_labels_are_stable() {
        let all = [
            (FailReason::Oversize, "oversize"),
            (FailReason::Deserialize, "deserialize"),
            (FailReason::PendingFull, "pending_full"),
            (FailReason::Timeout, "timeout"),
            (FailReason::MaxRetriesExceeded, "max_retries_exceeded"),
            (FailReason::Rejected, "rejected"),
            (FailReason::SchemaFrame, "schema_frame"),
            (FailReason::SchemaValidation, "schema_validation"),
            (FailReason::SchemaUnavailable, "schema_unavailable"),
            (FailReason::Malformed, "malformed"),
            (FailReason::SequenceTimeout, "sequence_timeout"),
            (FailReason::RepublishFailed, "republish_failed"),
            (FailReason::SlowConsumer, "slow_consumer"),
        ];
        for (reason, label) in all {
            assert_eq!(reason.as_label(), label, "label changed for {reason:?}");
        }

        // Distinctness matters as much as the strings: two reasons collapsing
        // onto one label would merge series an operator expects to separate.
        let labels: std::collections::HashSet<&str> =
            all.iter().map(|(r, _)| r.as_label()).collect();
        assert_eq!(labels.len(), all.len(), "two FailReasons share a label");

        // Prometheus label values are unconstrained, but these are used as
        // alert selectors — keep them snake_case and machine-friendly.
        for (_, label) in all {
            assert!(
                label
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c == '_' || c.is_ascii_digit()),
                "label {label:?} is not snake_case"
            );
        }
    }

    /// `sequence_timeout` exists because reusing `timeout` would hide a stuck
    /// ordering key inside a handler-latency alert; `malformed` exists because
    /// reusing `deserialize` would hide a foreign writer inside a codec alert.
    /// Both distinctions are the point of the variants — assert them directly
    /// so a future "simplification" has to argue with a test.
    #[test]
    fn new_reasons_do_not_collapse_onto_the_ones_they_refine() {
        assert_ne!(
            FailReason::SequenceTimeout.as_label(),
            FailReason::Timeout.as_label()
        );
        assert_ne!(
            FailReason::Malformed.as_label(),
            FailReason::Deserialize.as_label()
        );
    }

    #[cfg(feature = "kafka-schema-registry")]
    #[test]
    fn for_schema_reason_routes_frame_and_validation() {
        assert_eq!(
            FailReason::for_schema_reason("schema_frame_invalid").as_label(),
            "schema_frame"
        );
        assert_eq!(
            FailReason::for_schema_reason("schema_unsupported_codec").as_label(),
            "schema_frame"
        );
        assert_eq!(
            FailReason::for_schema_reason("schema_message_index_rejected").as_label(),
            "schema_frame"
        );
        assert_eq!(
            FailReason::for_schema_reason("schema_resolve_failed").as_label(),
            "schema_validation"
        );
        assert_eq!(
            FailReason::for_schema_reason("schema_validation_failed").as_label(),
            "schema_validation"
        );
        // Any unknown reason falls back to schema_validation.
        assert_eq!(
            FailReason::for_schema_reason("unknown_reason").as_label(),
            "schema_validation"
        );
    }
}
