use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::backend::capability::HasBroadcast;
use crate::backend::{Backend, ConsumerOptionsInner};
#[cfg(feature = "kafka")]
use crate::backends::kafka::{
    CommitPolicy, FetchQueueTuning, KafkaAutoOffsetReset, validate_commit_policy,
};
use crate::broadcast::BroadcastStart;
use crate::error::{Result, ShoveError};
#[cfg(feature = "kafka")]
use crate::markers::Kafka;
#[cfg(feature = "nats")]
use crate::markers::NatsJetStream;
#[cfg(feature = "rabbitmq")]
use crate::markers::RabbitMq;
#[cfg(feature = "aws-sns-sqs")]
use crate::markers::Sqs;
use crate::outcome::Outcome;
#[cfg(feature = "kafka-schema-registry")]
use crate::schema_registry::{SchemaEnforcement, SchemaRegistry, validate_message_index};

/// Default maximum message payload size: 10 MiB.
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 10 * 1024 * 1024;

/// How a consumer carries out [`Outcome::Retry`] and [`Outcome::Defer`].
///
/// Backend-neutral: the choice is how a delivery is retried, not who owns
/// the topic. Ownership implies it: a topology bound to infrastructure that
/// infra owns is never written into when an outcome is settled, so it runs
/// with [`InPlace`](Self::InPlace) and refuses
/// [`Republish`](Self::Republish). A shove-owned topology runs with
/// `Republish`, the historical behaviour, and may opt into `InPlace`, so a
/// consumer that must not duplicate a retried record for the other groups on
/// a fan-out topic can wait in place too.
///
/// One invariant binds every backend: a consumer never writes into an
/// external topology when it settles an outcome, so an external topology
/// implies `InPlace` everywhere. Every broker has a native primitive for it,
/// and each backend adopts it in turn:
///
/// | Backend | In-place primitive | This version |
/// |---|---|---|
/// | Apache Kafka | pauses the assignment and waits in the handler's task, or in the receive loop of a sequenced consumer, the count kept in memory | both strategies, set with `ConsumerOptions::<Kafka>::with_retry_strategy` or `KafkaConsumerGroupConfig::with_retry_strategy`; a sequenced consumer accepts either and always retries in place |
/// | NATS JetStream | naks with the tier's delay, the count from JetStream's `num_delivered` | `InPlace` on an external stream, `Republish` on a shove-owned one; the setter follows |
/// | AWS SQS | extends the visibility timeout, the path the FIFO consumer already uses | later, additive; `declare` and every consumer entry point refuse `external()` |
/// | RabbitMQ | `basic.nack` with requeue | later, additive; `declare` and every consumer entry point refuse `external()` |
/// | Redis Streams | leaves the entry pending for idle redelivery | later, additive; `declare` and every consumer entry point refuse `external()` |
///
/// The in-process broker has nothing infra can own, so `external()` is a
/// no-op there and its hold queues stay as they are. On NATS every
/// redelivery counts, so on an external stream a `Defer` and an `ack_wait`
/// expiry consume the retry budget too.
///
/// `#[non_exhaustive]`: a later shape, such as retry topics per delay tier,
/// is a new variant and not a breaking change, so match with a wildcard arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RetryStrategy {
    /// Publish an incremented copy after the tier's delay: into the hold
    /// queue on the backends that have one, into the consumed topic itself
    /// on Kafka, which has none. The default on a shove-owned topology.
    Republish,
    /// Deliver the same record again after the tier's delay, with nothing
    /// published and the record at its position. How the wait and the count
    /// are carried is the backend's own primitive, in the table above: Kafka
    /// waits inside the handler's task, holding its prefetch slot, or in the
    /// receive loop of a sequenced consumer, with the count kept in memory;
    /// NATS naks with the delay and reads the count from the delivery info.
    /// Implied by an external topology, and the one shape a sequenced Kafka
    /// consumer runs.
    ///
    /// On Kafka a stop during the wait completes nothing and hands no record
    /// fetched behind the waiting one to a handler; both are redelivered on
    /// restart, in order. A revoke of the partition ends the wait with
    /// nothing completed, and the partition's next owner is handed the record
    /// from the committed offset.
    InPlace,
}

/// Default flush size for the generic batch consumer: 500 messages.
///
/// Used by [`BatchConsumerOptions`](crate::batch_consumer::BatchConsumerOptions)
/// on every backend implementing
/// [`HasBatchConsumption`](crate::backend::capability::HasBatchConsumption) —
/// see that trait's doc for the per-backend list. A future batch primitive
/// with its own natural default is free to pick a different one; this is
/// just the shared starting point.
pub const DEFAULT_MAX_BATCH_SIZE: usize = 500;

/// Default flush age for the generic batch consumer: 250 ms. See
/// [`DEFAULT_MAX_BATCH_SIZE`] for where it is used.
pub const DEFAULT_MAX_BATCH_AGE: Duration = Duration::from_millis(250);

/// Default flush size for Kafka's batch consumer: 500 messages.
///
/// Equal to [`DEFAULT_MAX_BATCH_SIZE`] — kept as its own constant because it
/// predates the generic batch consumer and is part of Kafka's stable public
/// API (`shove::kafka::BatchConsumerOptions`'s default); a change to one must
/// stay a change to both. Lives here rather than in the Kafka module so code
/// compiled without the `kafka` feature (the stress harness, external
/// tooling) can reference the value instead of restating it — the same
/// contract as [`DEFAULT_HANDLER_TIMEOUT`]: cite the constant, never hardcode
/// the number.
pub const DEFAULT_KAFKA_MAX_BATCH_SIZE: usize = DEFAULT_MAX_BATCH_SIZE;

/// Default flush age for Kafka's batch consumer: 250 ms. Equal to
/// [`DEFAULT_MAX_BATCH_AGE`] — see [`DEFAULT_KAFKA_MAX_BATCH_SIZE`] for why it
/// is kept as its own constant rather than a re-export.
pub const DEFAULT_KAFKA_MAX_BATCH_AGE: Duration = DEFAULT_MAX_BATCH_AGE;

/// Default handler timeout: 30 seconds.
///
/// Applied when [`ConsumerOptions::handler_timeout`] is left unset. This is the
/// value downstream code should reference — not a hardcoded `30`— when it needs
/// to keep its own internal deadline below shove's, which is the usual way to
/// make a stalled handler resolve to a deliberate [`Outcome`] instead of being
/// cancelled mid-flight:
///
/// ```
/// use shove::DEFAULT_HANDLER_TIMEOUT;
/// const SUBMIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);
/// const _: () = assert!(SUBMIT_TIMEOUT.as_secs() < DEFAULT_HANDLER_TIMEOUT.as_secs());
/// ```
///
/// Treat the constant as stable: it is part of the public API and a change to
/// it is a breaking change, so an assertion like the one above will fail at
/// compile time rather than silently invert the ordering.
///
/// If you are wrapping handlers in an internal timeout purely to avoid shove
/// turning a slow handler into a budget-burning retry, prefer
/// [`ConsumerOptions::with_handler_timeout_outcome`] instead.
pub const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_secs(30);

/// Two-state used by each backend's `ConsumerGroupConfig` so the
/// registry can tell "user explicitly set a timeout" from "config
/// left at default" and apply a registry-level default only in the
/// latter case. Resolved into a `Duration` at registration time by
/// [`resolve_handler_timeout`].
#[allow(dead_code)] // every consumer is feature-gated; dead under --no-default-features
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum HandlerTimeoutConfig {
    /// Use the registry default if set; otherwise [`DEFAULT_HANDLER_TIMEOUT`].
    #[default]
    Inherit,
    /// Use this exact duration.
    Set(Duration),
}

/// Resolve a per-config [`HandlerTimeoutConfig`] against an optional
/// registry-level default, producing the effective `Duration` that is
/// plumbed into `ConsumerOptionsInner.handler_timeout` (wrapped in
/// `Some` by the caller).
#[allow(dead_code)] // every consumer is feature-gated; dead under --no-default-features
pub(crate) fn resolve_handler_timeout(
    config: HandlerTimeoutConfig,
    registry_default: Option<Duration>,
) -> Duration {
    match config {
        HandlerTimeoutConfig::Set(d) => d,
        HandlerTimeoutConfig::Inherit => registry_default.unwrap_or(DEFAULT_HANDLER_TIMEOUT),
    }
}

/// Default per-key pending buffer limit for sequenced consumers.
pub const DEFAULT_MAX_PENDING_PER_KEY: usize = 1_000;

/// Validates that `len` does not exceed the optional `max` limit.
///
/// Used by [`ConsumerOptions::validate_payload_message_size`] and directly by
/// backends that destructure options before entering reconnect closures.
pub(crate) fn validate_message_size(len: usize, max: Option<usize>) -> Result<()> {
    match max {
        Some(max) if len > max => Err(ShoveError::Validation(format!(
            "message size {len} exceeds max_message_size {max}"
        ))),
        _ => Ok(()),
    }
}

/// Options for consumer behavior, parameterised by backend marker `B`.
///
/// Shared knobs (retries, prefetch, timeouts, size limits) live on the generic
/// struct; backend-specific knobs (`exactly_once` for RabbitMQ,
/// `receive_batch_size` for SQS, `max_ack_pending` for NATS) are still stored
/// on the struct but set via feature-gated inherent-impl blocks so users can
/// only reach them on the appropriate backend.
pub struct ConsumerOptions<B: Backend> {
    /// Maximum retries before automatically rejecting to DLQ.
    ///
    /// Each time a handler returns [`Outcome::Retry`](crate::Outcome::Retry),
    /// the retry counter increments and the message is routed to a hold queue
    /// selected by `hold_queues[min(retry_count, len - 1)]`. This gives
    /// escalating backoff when multiple hold queues are defined — once the
    /// counter exceeds the number of hold queues, retries keep using the
    /// last (longest-delay) hold queue.
    ///
    /// When `retry_count >= max_retries`, the message is sent to the DLQ
    /// instead of another hold queue.
    pub max_retries: u32,
    /// Prefetch count (number of unacked messages the broker will deliver).
    ///
    /// The effective value passed to a backend is always at least `1`. When
    /// [`concurrent_processing`](Self::concurrent_processing) is `false`, it is
    /// exactly `1` regardless of this value.
    pub prefetch_count: u16,
    /// Process prefetched messages concurrently (`true`, default) or one at
    /// a time (`false`). When `false`, [`into_inner`](Self::into_inner)
    /// clamps [`prefetch_count`](Self::prefetch_count) to `1` on the way
    /// across the backend trait boundary.
    ///
    /// Semantically equivalent to the per-backend
    /// `ConsumerGroupConfig::with_concurrent_processing` setter; set this
    /// flag via [`ConsumerOptions::with_concurrent_processing`] when
    /// registering a handler through [`ConsumerSupervisor`] rather than a
    /// coordinated group.
    ///
    /// [`ConsumerSupervisor`]: crate::consumer_supervisor::ConsumerSupervisor
    pub concurrent_processing: bool,
    /// Maximum time a handler that yields may spend processing a single
    /// message. See [`with_handler_timeout`](Self::with_handler_timeout) for
    /// what happens to a handler that runs past it.
    ///
    /// Default: [`DEFAULT_HANDLER_TIMEOUT`] (30 s). Set to `None` to disable.
    pub handler_timeout: Option<Duration>,
    /// What a handler timeout resolves to. `None` keeps each backend's
    /// historical default — see
    /// [`with_handler_timeout_outcome`](Self::with_handler_timeout_outcome).
    pub handler_timeout_outcome: Option<Outcome>,
    /// Maximum number of locally buffered messages per sequence key in
    /// concurrent-sequenced consumers. When the limit is reached, new
    /// deliveries for that key are rejected to the DLQ.
    ///
    /// Default: [`DEFAULT_MAX_PENDING_PER_KEY`] (1 000). Set to `None` to
    /// disable.
    pub max_pending_per_key: Option<usize>,
    /// Maximum allowed message payload size in bytes. Messages exceeding this
    /// limit are rejected to the DLQ (or discarded in DLQ consumers) **before**
    /// deserialization, preventing JSON-bomb OOM attacks.
    ///
    /// Default: [`DEFAULT_MAX_MESSAGE_SIZE`] (10 MiB). Set to `None` to
    /// disable the check.
    pub max_message_size: Option<usize>,
    /// Maximum number of reconnect attempts before the consumer gives up and
    /// returns an error.
    ///
    /// Each connection-level failure (broker unreachable, channel error, etc.)
    /// increments the attempt counter. Once the counter reaches this limit the
    /// consumer emits a `tracing::error!` and propagates
    /// `ShoveError::Connection` to the caller (typically the supervisor, which
    /// may then restart the consumer or surface the error).
    ///
    /// `None` (the default) means unlimited retries — the consumer will keep
    /// backing off and retrying until it succeeds or is shut down. Use a
    /// finite value in environments where a permanently-unreachable broker
    /// should be surfaced rather than silently spinning.
    ///
    /// On Kafka's concurrent consumer a `Retry`/`Defer` republish or a dead
    /// letter that fails and may succeed later reconnects the member too,
    /// which leaves the group and joins it again, and that reconnect counts
    /// here. With a finite value a DLQ that stays unwritable therefore ends
    /// that consumer once the value is spent; the count resets after a
    /// connection that lasted a minute. Kafka's sequenced consumer
    /// (`run_fifo`) tries such a dead letter again in place, without a
    /// reconnect, so the limit never ends it on a DLQ outage.
    ///
    /// # Example
    ///
    /// ```ignore
    /// ConsumerOptions::<MyBackend>::new().with_max_reconnect_attempts(50)
    /// ```
    pub max_reconnect_attempts: Option<u32>,
    /// Maximum time a sequence key may remain in the `AwaitingRetry` state
    /// before its pending deliveries are dead-lettered (RabbitMQ sequenced
    /// consumers only).
    ///
    /// When a handler returns `Retry` or `Defer`, the key is blocked until
    /// the hold-queue message comes back. If the hold queue has a longer TTL
    /// than expected (or is misconfigured), the key stays blocked indefinitely.
    /// Setting this timeout causes the consumer to dead-letter any buffered
    /// deliveries for the key and unblock it, preventing consumer stalls.
    ///
    /// `None` (the default) disables the eviction — keys stay in
    /// `AwaitingRetry` until the retry message arrives.
    #[cfg(feature = "rabbitmq")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rabbitmq")))]
    pub hold_queue_timeout: Option<Duration>,

    /// Enable exactly-once delivery via AMQP transactions (RabbitMQ only).
    ///
    /// Requires the `rabbitmq-transactional` Cargo feature. When enabled, the
    /// consumer channel is put in AMQP transaction mode (`tx_select`). Every
    /// routing decision (retry, defer, ack, reject) is wrapped in a `tx_commit`,
    /// making publish-to-hold-queue and ack/nack of the original delivery
    /// **atomic**. This eliminates the publish-then-ack race that can produce a
    /// duplicate delivery under at-least-once semantics.
    ///
    /// Opt in via the feature-gated
    /// [`ConsumerOptions::<RabbitMq>::with_exactly_once`] builder.
    #[cfg(feature = "rabbitmq-transactional")]
    #[cfg_attr(docsrs, doc(cfg(feature = "rabbitmq-transactional")))]
    pub exactly_once: bool,
    /// Upper bound on messages per SQS `ReceiveMessage` poll, at most 10.
    ///
    /// Zero means 10 (the default). Each poll also requests no more than the
    /// handler slots free at that moment (`prefetch_count` minus in-flight), so
    /// a received message never waits invisible behind a running handler. The
    /// trade is more `ReceiveMessage` requests when handlers are serial, in
    /// return for fewer duplicate deliveries.
    #[cfg(feature = "aws-sns-sqs")]
    #[cfg_attr(docsrs, doc(cfg(feature = "aws-sns-sqs")))]
    pub receive_batch_size: u16,
    /// Cap for JetStream `max_ack_pending` on a durable consumer this consumer
    /// creates.
    ///
    /// `None` (the default) creates the durable unbounded (`-1`). The cap is
    /// not what bounds this consumer: it pulls no more messages than
    /// `prefetch_count` lets it start. A durable is shared by every consumer
    /// of the topic, in every process, so a cap set here bounds them all
    /// together.
    #[cfg(feature = "nats")]
    #[cfg_attr(docsrs, doc(cfg(feature = "nats")))]
    pub max_ack_pending: Option<i64>,

    /// Kafka-only: Schema Registry client for decoding Confluent wire-framed
    /// messages. `None` disables registry-based decoding.
    #[cfg(feature = "kafka-schema-registry")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka-schema-registry")))]
    pub schema_registry: Option<Arc<SchemaRegistry>>,
    /// Kafka-only: how subject mismatches are handled. Default `Enforce`.
    #[cfg(feature = "kafka-schema-registry")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka-schema-registry")))]
    pub schema_enforcement: SchemaEnforcement,
    /// Kafka-only: accepted subject set. `None` derives `["{queue}-value"]` at
    /// decode time.
    #[cfg(feature = "kafka-schema-registry")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka-schema-registry")))]
    pub schema_accepted_subjects: Option<Vec<Arc<str>>>,

    /// Kafka-only: the protobuf message index a frame must carry. `None`
    /// accepts any index. Set via
    /// [`ConsumerOptions::<Kafka>::require_schema_message_index`], which
    /// refuses a requirement the wire parser can never yield; a value written
    /// here directly meets the same check when the options are handed to the
    /// consumer.
    #[cfg(feature = "kafka-schema-registry")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka-schema-registry")))]
    pub schema_message_index: Option<Vec<i32>>,

    /// Kafka-only: base consumer `group.id` override. `None` (the default)
    /// keeps the topic-derived ids. Set via
    /// [`ConsumerOptions::<Kafka>::with_group_id`].
    #[cfg(feature = "kafka")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka")))]
    pub kafka_group_id: Option<Arc<str>>,

    /// Kafka-only: `auto.offset.reset` for a group with no committed offset.
    /// `None` (the default) keeps librdkafka's `earliest`. Set via
    /// [`ConsumerOptions::<Kafka>::with_auto_offset_reset`].
    #[cfg(feature = "kafka")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka")))]
    pub kafka_auto_offset_reset: Option<KafkaAutoOffsetReset>,

    /// Kafka-only: how often the concurrent consumer commits the offsets its
    /// handlers completed. `None` (the default) keeps the 500 ms gate. A
    /// value here is the `CommitPolicy::Interval` it always meant, and the
    /// field is the one source of an interval: [`into_inner`](Self::into_inner)
    /// reads a set field as that interval whatever policy a setter stored,
    /// and a field cleared after `with_commit_interval` restores the
    /// default, so code that writes the field after a setter keeps the
    /// behaviour it had.
    /// [`ConsumerOptions::<Kafka>::with_commit_interval`] sets it, as it
    /// always did, and [`ConsumerOptions::<Kafka>::with_commit_policy`]
    /// keeps it in step: an `Interval` sets it and `PerRecord` clears it.
    /// The setter bounds the interval; a value written to the field directly
    /// is checked against the same bound where the consumer starts, and
    /// panics there if it is zero or longer than one hour.
    #[cfg(feature = "kafka")]
    #[cfg_attr(docsrs, doc(cfg(feature = "kafka")))]
    pub kafka_commit_interval: Option<Duration>,

    /// Kafka-only: how the concurrent consumer commits completed offsets.
    /// `None` (the default) keeps `CommitPolicy::Interval` at 500 ms.
    ///
    /// Crate-private on purpose, like `retry_strategy`: it is set through
    /// `ConsumerOptions::<Kafka>::with_commit_policy` and its shorthand
    /// `with_commit_interval`, the setters of the one backend that reads
    /// it, so no other backend's options can carry a policy that nothing
    /// reads.
    #[cfg(feature = "kafka")]
    pub(crate) kafka_commit_policy: Option<CommitPolicy>,

    /// Kafka-only: the fetch queue settings of the consumer's librdkafka
    /// client. Crate-private on purpose, like `kafka_commit_policy`: it is set
    /// through `ConsumerOptions::<Kafka>::with_queued_min_messages`,
    /// `with_queued_max_messages_kbytes` and `with_fetch_queue_backoff_ms`,
    /// the setters of the one backend that reads it.
    #[cfg(feature = "kafka")]
    pub(crate) kafka_fetch_queue: FetchQueueTuning,

    /// Where a broadcast subscription starts reading. `None` (the default)
    /// and `Some(BroadcastStart::Tail)` keep deliver-new. Set via
    /// [`ConsumerOptions::with_broadcast_start`], which only a backend
    /// implementing [`HasBroadcast`] offers; see [`BroadcastStart`] for which
    /// backends honour the other two variants.
    pub broadcast_start: Option<BroadcastStart>,

    /// How this consumer carries out `Retry` and `Defer`. `None` (the
    /// default) lets the topology's ownership decide: in place on an external
    /// topology, a republish on a shove-owned one. See [`RetryStrategy`] for
    /// which backends honour an explicit choice.
    ///
    /// Crate-private on purpose: it is set through
    /// `ConsumerOptions::<Kafka>::with_retry_strategy` and
    /// `KafkaConsumerGroupConfig::with_retry_strategy`, the setters of the
    /// one backend that reads it, so no other backend's options can carry a
    /// strategy that nothing reads. Each backend gains its own setter as it
    /// declares its support.
    pub(crate) retry_strategy: Option<RetryStrategy>,

    // Runtime coordination — crate-private.
    pub(crate) shutdown: Option<CancellationToken>,
    pub(crate) processing: Arc<AtomicBool>,
    pub(crate) consumer_group: Option<Arc<str>>,

    _backend: PhantomData<fn() -> B>,
}

impl<B: Backend> ConsumerOptions<B> {
    /// Create consumer options with library-wide defaults.
    pub fn new() -> Self {
        Self {
            max_retries: 10,
            prefetch_count: 10,
            concurrent_processing: true,
            handler_timeout: Some(DEFAULT_HANDLER_TIMEOUT),
            handler_timeout_outcome: None,
            max_pending_per_key: Some(DEFAULT_MAX_PENDING_PER_KEY),
            max_message_size: Some(DEFAULT_MAX_MESSAGE_SIZE),
            max_reconnect_attempts: None,
            #[cfg(feature = "rabbitmq")]
            hold_queue_timeout: None,
            #[cfg(feature = "rabbitmq-transactional")]
            exactly_once: false,
            #[cfg(feature = "aws-sns-sqs")]
            receive_batch_size: 0,
            #[cfg(feature = "nats")]
            max_ack_pending: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_registry: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_enforcement: SchemaEnforcement::Enforce,
            #[cfg(feature = "kafka-schema-registry")]
            schema_accepted_subjects: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_message_index: None,
            #[cfg(feature = "kafka")]
            kafka_group_id: None,
            #[cfg(feature = "kafka")]
            kafka_auto_offset_reset: None,
            #[cfg(feature = "kafka")]
            kafka_commit_interval: None,
            #[cfg(feature = "kafka")]
            kafka_commit_policy: None,
            #[cfg(feature = "kafka")]
            kafka_fetch_queue: FetchQueueTuning::default(),
            broadcast_start: None,
            retry_strategy: None,
            shutdown: None,
            processing: Arc::new(AtomicBool::new(false)),
            consumer_group: None,
            _backend: PhantomData,
        }
    }

    /// Shorthand for `ConsumerOptions::new().with_prefetch_count(prefetch)`.
    pub fn preset(prefetch: u16) -> Self {
        Self::new().with_prefetch_count(prefetch)
    }

    /// Set the maximum number of retries before rejecting to DLQ.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Set the prefetch count (number of unacked messages the broker will deliver).
    /// Zero is accepted for configuration compatibility and lowered to `1`.
    pub fn with_prefetch_count(mut self, prefetch_count: u16) -> Self {
        self.prefetch_count = prefetch_count;
        self
    }

    /// Process prefetched messages concurrently (`true`) or one at a time
    /// (`false`). When `false`, `prefetch_count` is clamped to `1` on the
    /// way to the backend, matching the semantic of the per-backend
    /// `ConsumerGroupConfig::with_concurrent_processing` setter.
    pub fn with_concurrent_processing(mut self, on: bool) -> Self {
        self.concurrent_processing = on;
        self
    }

    /// Set the handler timeout. Panics if `timeout` is zero.
    ///
    /// The timeout bounds a handler that yields. Once it passes, the handler
    /// is dropped at its next `.await` that yields, and the message is retried
    /// automatically, or settled as
    /// [`with_handler_timeout_outcome`](Self::with_handler_timeout_outcome)
    /// chooses. A handler that holds its thread, with blocking work that never
    /// yields, is not stopped by the timeout on any backend.
    ///
    /// Kafka, Redis Streams, the in-memory backend and NATS, apart from the
    /// NATS and Redis broadcast subscribers, run the timer on the task that
    /// polls the handler. A handler there that runs past the timeout and then
    /// returns without yielding keeps the outcome it returned. RabbitMQ,
    /// SNS/SQS and those two broadcast subscribers poll the handler in a task
    /// of its own and run the timer beside it: on a multi-threaded runtime the
    /// message settles as timed out once the timeout passes, and the handler
    /// runs on until it yields or returns.
    ///
    /// On the Kafka DLQ drain (`KafkaConsumer::run_dlq`) the timeout bounds
    /// each `handle_dead` call. A dead letter whose call times out is
    /// committed and is not retried.
    ///
    /// On the Redis backend the timeout also drives crash recovery: a
    /// background sidecar reclaims entries that have been pending longer
    /// than the timeout. Reclaim applies to the whole consumer group, so
    /// configure the same timeout for every consumer of a given stream and
    /// group, including consumers in other processes. Within one process,
    /// mixed settings are reconciled conservatively (the longest timeout
    /// wins; a disabled timeout disables reclaim); across processes each
    /// process acts on its own setting.
    pub fn with_handler_timeout(mut self, timeout: Duration) -> Self {
        assert!(!timeout.is_zero(), "handler_timeout must be positive");
        self.handler_timeout = Some(timeout);
        self
    }

    /// Choose what a handler timeout resolves to, instead of each backend's
    /// default.
    ///
    /// A timeout is the library's verdict on a *slow consumer*, not evidence
    /// that the message itself is bad, but the two are indistinguishable from
    /// the outside — so the choice belongs to the caller:
    ///
    /// - [`Outcome::Retry`] — the historical default on every backend except
    ///   Redis. Consumes retry budget, so a persistently slow handler
    ///   eventually dead-letters (or, with no DLQ declared, is discarded).
    /// - [`Outcome::Defer`] — redeliver via `hold_queues[0]` **without**
    ///   consuming retry budget, so a slow handler never dead-letters a valid
    ///   message. Note [`Outcome::Defer`]'s infinite-loop caveat: nothing
    ///   bounds the redeliveries. On an external NATS stream a `Defer` does
    ///   consume budget, because the retry count is JetStream's redelivery
    ///   count, but it is still never dead-lettered, so the redeliveries stay
    ///   unbounded there too.
    ///
    ///   On a **sequenced** consumer this inherits `Defer`'s existing
    ///   backend-specific handling, which is not uniform: Kafka, NATS,
    ///   SNS/SQS and the in-memory backend downgrade `Defer` to
    ///   [`Outcome::Retry`] with a warning, so a persistently slow handler
    ///   still exhausts its budget there; RabbitMQ's sharded consumer and
    ///   Redis Streams route it to a hold queue without incrementing the
    ///   retry count, so it can defer indefinitely. Choose `Defer` for a
    ///   sequenced consumer only if that split is acceptable — on the four
    ///   backends that downgrade, this option buys you nothing.
    /// - [`Outcome::Reject`] — treat a timeout as terminal and dead-letter on
    ///   the first occurrence, consuming no retry budget.
    /// - [`Outcome::Ack`] — drop the message. The handler is cancelled
    ///   mid-flight, so any work it had not yet committed is lost.
    ///
    /// Leaving this unset preserves current behaviour exactly. On Redis
    /// Streams the default is not an outcome at all: a timed-out entry is left
    /// in the PEL and reclaimed by `XAUTOCLAIM` after the idle deadline, which
    /// redelivers without consuming retry budget. Setting this option makes
    /// Redis route the given outcome instead, which for [`Outcome::Defer`]
    /// means the configured hold-queue delay rather than the idle deadline.
    ///
    /// Combined with [`without_handler_timeout`](Self::without_handler_timeout)
    /// this setting has nothing to act on and is inert: no handler timeout ever
    /// fires. It is deliberately *not* borrowed by the shutdown drain's own
    /// backstop on RabbitMQ and SNS/SQS either (both backends bound the drain on
    /// their standard *and* sequenced consumers) — that backstop bounds
    /// shutdown, not the handler, and with deadlines disabled it can expire
    /// while the handler is still running, so it stays [`Outcome::Retry`] and
    /// lets the broker redeliver rather than retiring live work.
    ///
    /// The Kafka DLQ drain (`KafkaConsumer::run_dlq`) refuses this setting
    /// with `ShoveError::Topology`: `handle_dead` returns no outcome, and a
    /// dead letter whose call times out is committed.
    ///
    /// # Redis: this narrows a race, it does not remove one
    ///
    /// With the option unset, a timed-out Redis entry has exactly one actor —
    /// the reaper. Setting it makes the consumer act at that same deadline, so
    /// the consumer and any `XAUTOCLAIM` sweep can both touch the entry.
    ///
    /// Two things keep them apart. Within a process, the maintenance registry
    /// backs its sweep threshold off to twice the handler timeout, which is a
    /// real guarantee because the registry sees every consumer there. Across
    /// processes, the consumer holds a *lease* on the entry it is working on —
    /// renewed at half the handler timeout, which keeps the entry's idle clock
    /// below a foreign sweep threshold — and re-checks that lease before
    /// applying any outcome, dropping the outcome if a reaper got there first.
    ///
    /// What that buys you, stated without varnish:
    ///
    /// - It requires handler timeouts configured **consistently** across every
    ///   consumer of a stream and group — already the rule for
    ///   [`with_handler_timeout`](Self::with_handler_timeout), and not relaxed
    ///   here. A process sweeping at 30 s against a 60 s handler elsewhere is
    ///   racing the renewal, not beaten by it.
    /// - The re-check is check-then-act, and this backend does not currently
    ///   serialize the two halves: applying an outcome takes further round
    ///   trips (`XADD` then `XACK`) issued separately from the check, so a
    ///   consumer stalled between them can still be overtaken. That is a
    ///   present limitation rather than something Redis forbids — `Ack`, a
    ///   no-DLQ `Reject` and an immediate `Retry`/`Defer` are single-key and
    ///   would fit in the check's script, and DLQ/hold routing is scriptable
    ///   too wherever the destination shares a hash slot with the queue. What
    ///   has no single-script form is arbitrary cross-slot destinations on a
    ///   clustered deployment, and the same at-least-once fallback is applied
    ///   uniformly rather than only there.
    /// - The renewal interval has a 100 ms floor, so below a 200 ms handler
    ///   timeout the margin narrows from half the timeout to whatever is left
    ///   over that floor — and at 100 ms or under there is none: the first
    ///   renewal would fall due after the deadline has already passed.
    ///
    /// So the window shrinks from "every handler that reaches its deadline" to
    /// "a consumer that loses its lease and does not notice in time", but a
    /// reclaim-induced duplicate remains possible — as it already is for any
    /// Redis Streams consumer group, which is at-least-once. Where ownership
    /// cannot be established at all, the outcome is applied anyway rather than
    /// leaving an entry that may have no reaper to recover it.
    ///
    /// Handler *panics* are unaffected and always resolve to
    /// [`Outcome::Retry`] — a panic is a failed attempt, not a slow one.
    pub fn with_handler_timeout_outcome(mut self, outcome: Outcome) -> Self {
        self.handler_timeout_outcome = Some(outcome);
        self
    }

    /// Disable the handler timeout entirely (handlers may run indefinitely).
    ///
    /// On the Kafka DLQ drain (`KafkaConsumer::run_dlq`) each `handle_dead`
    /// call may then run indefinitely too. The drain hands out no dead letter
    /// behind the call, and a stop waits for it, for as long as it runs.
    ///
    /// On the Redis backend this also disables crash-recovery reclaim for
    /// the stream's maintenance sidecar: with no deadline, in-flight work is
    /// never presumed dead. See [`with_handler_timeout`](Self::with_handler_timeout)
    /// for why the setting should be consistent across every consumer of a
    /// stream and group, including other processes.
    pub fn without_handler_timeout(mut self) -> Self {
        self.handler_timeout = None;
        self
    }

    /// Set the maximum number of locally buffered messages per sequence key.
    /// When exceeded, new deliveries for that key are rejected to the DLQ.
    pub fn with_max_pending_per_key(mut self, limit: usize) -> Self {
        self.max_pending_per_key = Some(limit);
        self
    }

    /// Disable the per-key pending buffer limit entirely (unbounded).
    pub fn without_max_pending_per_key(mut self) -> Self {
        self.max_pending_per_key = None;
        self
    }

    /// Set the maximum allowed message payload size in bytes.
    /// Messages exceeding this limit are rejected before deserialization.
    pub fn with_max_message_size(mut self, max: usize) -> Self {
        self.max_message_size = Some(max);
        self
    }

    /// Disable the message size limit entirely.
    pub fn without_message_size_limit(mut self) -> Self {
        self.max_message_size = None;
        self
    }

    /// Set the maximum number of reconnect attempts before the consumer gives
    /// up and surfaces an error. See [`max_reconnect_attempts`](Self::max_reconnect_attempts)
    /// for full semantics.
    pub fn with_max_reconnect_attempts(mut self, n: u32) -> Self {
        self.max_reconnect_attempts = Some(n);
        self
    }

    /// Attach a shutdown token. Supervisors/groups call this at `.register()`
    /// time so application code does not have to thread tokens manually.
    /// Direct `consumer.run()` call sites (primarily tests that bypass the
    /// supervisor) may use this explicitly.
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = Some(shutdown);
        self
    }

    /// Tag this consumer with a group name for metrics labelling. Group
    /// registries set this automatically; `ConsumerSupervisor` leaves it
    /// unset (which surfaces as `consumer_group="default"` in metrics).
    pub fn with_consumer_group(mut self, name: impl Into<Arc<str>>) -> Self {
        self.consumer_group = Some(name.into());
        self
    }

    /// Clone of the internal "is currently processing" flag. Primarily useful
    /// for tests that want to block until a consumer starts handling a
    /// message; production code observes this through the autoscaler.
    pub fn processing_handle(&self) -> Arc<AtomicBool> {
        self.processing.clone()
    }

    /// Lower to the internal options struct for passing across the Backend
    /// trait boundary. When [`concurrent_processing`](Self::concurrent_processing)
    /// is `false`, the effective prefetch is clamped to `1` so the consumer
    /// processes one message at a time — matching the semantic of the
    /// per-backend `ConsumerGroupConfig::with_concurrent_processing`.
    pub(crate) fn into_inner(self) -> ConsumerOptionsInner {
        // `schema_message_index` is a public field, so a value written past
        // `require_schema_message_index` arrives here unchecked. Every entry
        // point (direct, FIFO, DLQ, broadcast, supervisor) passes the options
        // through this one funnel, so this is the one place to refuse it.
        #[cfg(feature = "kafka-schema-registry")]
        if let Some(index) = &self.schema_message_index {
            validate_message_index(index);
        }
        let effective_prefetch = if self.concurrent_processing {
            self.prefetch_count.max(1)
        } else {
            1
        };
        // The public `kafka_commit_interval` field predates the policy and
        // means `Interval`; the setters write the policy slot and keep the
        // field in step. Folded here, the one funnel every direct and
        // supervisor path passes through, so the loop reads one policy. The
        // interval case is read from the field alone, and the policy slot
        // contributes only `PerRecord`, so a field written after a setter
        // wins as it did in 0.15, for clearing too: a field set to `None`
        // after `with_commit_interval` restores the 500 ms default. The
        // bound on the interval itself is checked where the loop reads the
        // policy, as before.
        #[cfg(feature = "kafka")]
        let kafka_commit_policy = match (self.kafka_commit_interval, self.kafka_commit_policy) {
            (Some(interval), _) => Some(CommitPolicy::Interval(interval)),
            (None, Some(CommitPolicy::PerRecord)) => Some(CommitPolicy::PerRecord),
            (None, _) => None,
        };
        ConsumerOptionsInner {
            max_retries: self.max_retries,
            prefetch_count: effective_prefetch,
            handler_timeout: self.handler_timeout,
            handler_timeout_outcome: self.handler_timeout_outcome,
            max_pending_per_key: self.max_pending_per_key,
            max_message_size: self.max_message_size,
            max_reconnect_attempts: self.max_reconnect_attempts,
            #[cfg(feature = "rabbitmq")]
            hold_queue_timeout: self.hold_queue_timeout,
            shutdown: self.shutdown.unwrap_or_default(),
            processing: self.processing,
            consumer_group: self.consumer_group,
            #[cfg(feature = "kafka")]
            kafka_group_id: self.kafka_group_id,
            #[cfg(feature = "kafka")]
            kafka_auto_offset_reset: self.kafka_auto_offset_reset,
            #[cfg(feature = "kafka")]
            kafka_commit_policy,
            #[cfg(feature = "kafka")]
            kafka_fetch_queue: self.kafka_fetch_queue,
            #[cfg(all(feature = "kafka", feature = "test-support"))]
            kafka_max_poll_interval: None,
            #[cfg(all(feature = "kafka", feature = "test-support"))]
            kafka_fence_floor: None,
            broadcast_start: self.broadcast_start,
            retry_strategy: self.retry_strategy,
            #[cfg(feature = "kafka-schema-registry")]
            schema_registry: self.schema_registry,
            #[cfg(feature = "kafka-schema-registry")]
            schema_enforcement: self.schema_enforcement,
            #[cfg(feature = "kafka-schema-registry")]
            schema_accepted_subjects: self.schema_accepted_subjects,
            #[cfg(feature = "kafka-schema-registry")]
            schema_message_index: self.schema_message_index,
            #[cfg(feature = "rabbitmq-transactional")]
            exactly_once: self.exactly_once,
            #[cfg(feature = "aws-sns-sqs")]
            receive_batch_size: self.receive_batch_size,
            #[cfg(feature = "nats")]
            max_ack_pending: self.max_ack_pending,
        }
    }
}

impl<B: Backend> Default for ConsumerOptions<B> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B: Backend> Clone for ConsumerOptions<B> {
    fn clone(&self) -> Self {
        Self {
            max_retries: self.max_retries,
            prefetch_count: self.prefetch_count,
            concurrent_processing: self.concurrent_processing,
            handler_timeout: self.handler_timeout,
            handler_timeout_outcome: self.handler_timeout_outcome.clone(),
            max_pending_per_key: self.max_pending_per_key,
            max_message_size: self.max_message_size,
            max_reconnect_attempts: self.max_reconnect_attempts,
            #[cfg(feature = "rabbitmq")]
            hold_queue_timeout: self.hold_queue_timeout,
            #[cfg(feature = "rabbitmq-transactional")]
            exactly_once: self.exactly_once,
            #[cfg(feature = "aws-sns-sqs")]
            receive_batch_size: self.receive_batch_size,
            #[cfg(feature = "nats")]
            max_ack_pending: self.max_ack_pending,
            #[cfg(feature = "kafka-schema-registry")]
            schema_registry: self.schema_registry.clone(),
            #[cfg(feature = "kafka-schema-registry")]
            schema_enforcement: self.schema_enforcement,
            #[cfg(feature = "kafka-schema-registry")]
            schema_accepted_subjects: self.schema_accepted_subjects.clone(),
            #[cfg(feature = "kafka-schema-registry")]
            schema_message_index: self.schema_message_index.clone(),
            #[cfg(feature = "kafka")]
            kafka_group_id: self.kafka_group_id.clone(),
            #[cfg(feature = "kafka")]
            kafka_auto_offset_reset: self.kafka_auto_offset_reset,
            #[cfg(feature = "kafka")]
            kafka_commit_interval: self.kafka_commit_interval,
            #[cfg(feature = "kafka")]
            kafka_commit_policy: self.kafka_commit_policy,
            #[cfg(feature = "kafka")]
            kafka_fetch_queue: self.kafka_fetch_queue,
            broadcast_start: self.broadcast_start,
            retry_strategy: self.retry_strategy,
            shutdown: self.shutdown.clone(),
            processing: self.processing.clone(),
            consumer_group: self.consumer_group.clone(),
            _backend: PhantomData,
        }
    }
}

// -- Backend-specific builders ---------------------------------------------

#[cfg(feature = "aws-sns-sqs")]
#[cfg_attr(docsrs, doc(cfg(feature = "aws-sns-sqs")))]
impl ConsumerOptions<Sqs> {
    /// Upper bound on messages requested per SQS `ReceiveMessage` poll, at most 10.
    ///
    /// Zero (the default) means 10. A poll never requests more than the free
    /// handler slots; see [`ConsumerOptions::receive_batch_size`].
    pub fn with_receive_batch_size(mut self, n: u16) -> Self {
        self.receive_batch_size = n;
        self
    }
}

#[cfg(feature = "nats")]
#[cfg_attr(docsrs, doc(cfg(feature = "nats")))]
impl ConsumerOptions<NatsJetStream> {
    /// Cap the `max_ack_pending` of a durable consumer this consumer creates,
    /// which is otherwise unbounded. See
    /// [`max_ack_pending`](Self::max_ack_pending): the cap is shared by every
    /// consumer attached to the durable, and applies only when this consumer
    /// is the one that creates it.
    ///
    /// Pass `-1` for an unbounded budget.
    ///
    /// # Panics
    ///
    /// Panics unless `n` is positive or exactly `-1`, matching
    /// [`NatsConsumerGroupConfig::with_max_ack_pending`](
    /// crate::backends::nats::NatsConsumerGroupConfig::with_max_ack_pending).
    /// `0` is rejected rather than forwarded: JetStream treats a zero
    /// `max_ack_pending` as "unset" and silently substitutes the server
    /// default (1000), which looks like a working override while quietly
    /// ignoring it.
    pub fn with_max_ack_pending(mut self, n: i64) -> Self {
        assert!(
            n > 0 || n == -1,
            "max_ack_pending ({n}) must be positive, or -1 for unbounded"
        );
        self.max_ack_pending = Some(n);
        self
    }
}

#[cfg(feature = "rabbitmq-transactional")]
#[cfg_attr(docsrs, doc(cfg(feature = "rabbitmq-transactional")))]
impl ConsumerOptions<RabbitMq> {
    /// Enable exactly-once delivery via AMQP transactions.
    ///
    /// See [`ConsumerOptions::exactly_once`] for the full trade-off description.
    pub fn with_exactly_once(mut self) -> Self {
        self.exactly_once = true;
        self
    }
}

#[cfg(feature = "rabbitmq")]
#[cfg_attr(docsrs, doc(cfg(feature = "rabbitmq")))]
impl ConsumerOptions<RabbitMq> {
    /// Set the maximum time a sequence key may remain in `AwaitingRetry`
    /// before its pending deliveries are dead-lettered.
    ///
    /// See [`hold_queue_timeout`](Self::hold_queue_timeout) for semantics.
    /// Panics if `timeout` is zero.
    pub fn with_hold_queue_timeout(mut self, timeout: Duration) -> Self {
        assert!(!timeout.is_zero(), "hold_queue_timeout must be positive");
        self.hold_queue_timeout = Some(timeout);
        self
    }
}

#[cfg(feature = "kafka")]
#[cfg_attr(docsrs, doc(cfg(feature = "kafka")))]
impl ConsumerOptions<Kafka> {
    /// Override the base Kafka consumer `group.id` for this consumer.
    ///
    /// The standard consumer joins this value verbatim; a DLQ drain joins
    /// `"{group}-dlq"`; a FIFO consumer joins `"{group}-fifo"`. `None` (the
    /// default) falls back to the topology's fan-out group if it has one, and
    /// otherwise to the topic-derived ids: `"{queue}-consumer"`,
    /// `"{dlq}-consumer"`, and `"{queue}-fifo"`.
    ///
    /// Use this when two independent services consume the same topic and each
    /// must receive every message (fan-out): without distinct group IDs they
    /// share one consumer group and compete for partitions. Prefer
    /// [`TopologyBuilder::for_consumer_group`](crate::TopologyBuilder::for_consumer_group),
    /// which sets the group *and* namespaces the DLQ/hold-queue chain — an
    /// override here splits the group but leaves both readers sharing one DLQ.
    /// For the coordinated registry path the equivalent is
    /// [`KafkaConsumerGroupConfig::with_group_id`](crate::kafka::KafkaConsumerGroupConfig::with_group_id).
    ///
    /// On a broadcast subscription this names the inert `group.id` the
    /// groupless handle is configured with, `"{queue}-broadcast"` by default.
    /// Nothing joins under it and nothing commits to it either way; set it
    /// when the cluster's ACLs grant group Describe on one prefix only, so the
    /// coordinator lookup librdkafka performs even for an assign-only handle
    /// is authorised.
    pub fn with_group_id(mut self, group_id: impl Into<Arc<str>>) -> Self {
        self.kafka_group_id = Some(group_id.into());
        self
    }

    /// Where a consumer group with no committed offset starts: rdkafka's
    /// `auto.offset.reset`. Unset keeps `earliest`, which replays the
    /// retained history on the first run.
    ///
    /// [`KafkaAutoOffsetReset::Latest`] starts a fresh group at the tail,
    /// which is what a latest-value sink wants on its first deployment
    /// against a topic with days of history. [`KafkaAutoOffsetReset::None`]
    /// refuses to guess and ends the connection with an error instead. Once
    /// the group has committed, the committed offset wins and this setting is
    /// not consulted again; [`Broker::reset_consumer_group_offsets`](crate::Broker::reset_consumer_group_offsets)
    /// is the way to move an existing group.
    ///
    /// Read by the direct and supervisor paths. For the coordinated registry
    /// path the equivalent is
    /// [`KafkaConsumerGroupConfig::with_auto_offset_reset`](crate::kafka::KafkaConsumerGroupConfig::with_auto_offset_reset),
    /// which wins there exactly as `with_group_id` does. A broadcast
    /// subscription accepts only `None`, to fail if an assigned position
    /// expires rather than silently resetting to the tail; without it the
    /// existing tail-reset behavior remains. Its initial start is
    /// [`with_broadcast_start`](Self::with_broadcast_start). The DLQ drain
    /// (`run_dlq_with_options`) refuses this option: the drain hard-codes
    /// `earliest`, which applies only while its group has no usable committed
    /// offset, so a fresh drain never skips a dead letter and a restarted one
    /// resumes from its commit.
    pub fn with_auto_offset_reset(mut self, reset: KafkaAutoOffsetReset) -> Self {
        self.kafka_auto_offset_reset = Some(reset);
        self
    }

    /// How often the concurrent consumer commits the offsets its handlers
    /// completed. Unset keeps the 500 ms default. Shorthand for
    /// [`with_commit_policy`](Self::with_commit_policy) with
    /// [`CommitPolicy::Interval`]: both setters write the one policy slot,
    /// so the last call wins.
    ///
    /// Completions are tracked in memory and committed at most once per
    /// interval, one commit at a time while the consumer goes on, so a
    /// longer interval trades coordinator requests for a wider replay window
    /// after a crash or a rebalance. The final commit at shutdown is
    /// synchronous whatever the interval. For the
    /// coordinated registry path the equivalent is
    /// [`KafkaConsumerGroupConfig::with_commit_interval`](crate::kafka::KafkaConsumerGroupConfig::with_commit_interval).
    /// A FIFO consumer, a broadcast subscription and the DLQ drain refuse it
    /// at their entry points, because none of them reads it: the FIFO
    /// consumer and the DLQ drain commit on the fixed 500 ms default, and a
    /// broadcast subscription commits nothing.
    ///
    /// # Panics
    ///
    /// Panics if `interval` is zero or longer than one hour, the same bound
    /// `KafkaConsumerGroupConfig::with_commit_interval` applies: the commit
    /// gate adds the interval to an `Instant`, so the bound keeps every
    /// deadline representable.
    pub fn with_commit_interval(self, interval: Duration) -> Self {
        self.with_commit_policy(CommitPolicy::Interval(interval))
    }

    /// How the concurrent consumer commits completed offsets; see
    /// [`CommitPolicy`]. Unset keeps [`CommitPolicy::Interval`] at its
    /// 500 ms default.
    ///
    /// [`CommitPolicy::PerRecord`] commits every completion before the next
    /// record is handed out, and needs one prefetch permit:
    /// [`with_prefetch_count(1)`](Self::with_prefetch_count), or
    /// [`with_concurrent_processing(false)`](Self::with_concurrent_processing),
    /// which clamps the count to one. `KafkaConsumer::run` refuses the
    /// options with more, before any consumer is created. Read by the
    /// direct and supervisor paths; for the coordinated registry path the
    /// equivalent is
    /// [`KafkaConsumerGroupConfig::with_commit_policy`](crate::kafka::KafkaConsumerGroupConfig::with_commit_policy).
    /// A FIFO consumer, a broadcast subscription and the DLQ drain refuse a
    /// policy at their entry points, as they refuse an interval.
    ///
    /// # Panics
    ///
    /// Panics if the policy is an `Interval` of zero or longer than one
    /// hour, the bound [`with_commit_interval`](Self::with_commit_interval)
    /// applies.
    pub fn with_commit_policy(mut self, policy: CommitPolicy) -> Self {
        validate_commit_policy(policy);
        self.kafka_commit_policy = Some(policy);
        // The released field keeps reporting what it always reported: the
        // interval the consumer commits on, and nothing under `PerRecord`.
        self.kafka_commit_interval = match policy {
            CommitPolicy::Interval(interval) => Some(interval),
            CommitPolicy::PerRecord => None,
        };
        self
    }

    /// How this consumer carries out `Retry` and `Defer`; see
    /// [`RetryStrategy`].
    ///
    /// Unset, the topology's ownership decides: an external topology runs in
    /// place, a shove-owned one republishes. An external topology refuses
    /// `Republish` at the consumer's start with `ShoveError::Topology`,
    /// because the republish would write into a topic infra owns. A FIFO
    /// consumer accepts either and always retries in place, so a later
    /// record of the key is never handled before the retried one. Read by
    /// the direct and supervisor paths; for the coordinated registry path the
    /// equivalent is `KafkaConsumerGroupConfig::with_retry_strategy`.
    pub fn with_retry_strategy(mut self, strategy: RetryStrategy) -> Self {
        self.retry_strategy = Some(strategy);
        self
    }

    /// librdkafka's `queued.min.messages`: how many messages per partition the
    /// consumer tries to keep prefetched in its local queue. A partition whose
    /// queue holds that many is not fetched again until
    /// [`with_fetch_queue_backoff_ms`](Self::with_fetch_queue_backoff_ms) has
    /// passed. Unset keeps librdkafka's default, 100000.
    ///
    /// A higher value prefetches further ahead of the handlers and holds more
    /// messages in memory, and a lower one bounds that memory.
    /// [`with_queued_max_messages_kbytes`](Self::with_queued_max_messages_kbytes)
    /// bounds the same queue by size.
    ///
    /// The accepted range is `1..=10000000`. A value outside it is refused
    /// with `ShoveError::Validation` where the consumer starts, before any
    /// broker request. `KafkaConsumer::run`, `run_fifo`,
    /// `run_dlq_with_options` and `BroadcastSubscriber::subscribe` all read the
    /// setting. For the coordinated registry path the equivalent is
    /// [`KafkaConsumerGroupConfig::with_queued_min_messages`](crate::kafka::KafkaConsumerGroupConfig::with_queued_min_messages).
    pub fn with_queued_min_messages(mut self, messages: u32) -> Self {
        self.kafka_fetch_queue.queued_min_messages = Some(messages);
        self
    }

    /// librdkafka's `queued.max.messages.kbytes`: how many kilobytes of
    /// prefetched messages the consumer's local queue may hold before
    /// librdkafka stops fetching until
    /// [`with_fetch_queue_backoff_ms`](Self::with_fetch_queue_backoff_ms) has
    /// passed. librdkafka gives it priority over `queued.min.messages`. Unset
    /// keeps librdkafka's default, 65536, about 64 MB.
    ///
    /// The accepted range is `1..=2097151`. A value outside it is refused
    /// with `ShoveError::Validation` where the consumer starts, as
    /// [`with_queued_min_messages`](Self::with_queued_min_messages) is. For the
    /// coordinated registry path the equivalent is
    /// [`KafkaConsumerGroupConfig::with_queued_max_messages_kbytes`](crate::kafka::KafkaConsumerGroupConfig::with_queued_max_messages_kbytes).
    pub fn with_queued_max_messages_kbytes(mut self, kbytes: u32) -> Self {
        self.kafka_fetch_queue.queued_max_messages_kbytes = Some(kbytes);
        self
    }

    /// librdkafka's `fetch.queue.backoff.ms`: how long to wait before fetching
    /// a partition again once its local queue reached `queued.min.messages` or
    /// `queued.max.messages.kbytes`. Unset keeps 25 ms, which every Kafka
    /// consumer shove builds uses, in place of librdkafka's 1000 ms.
    ///
    /// The wait runs its full length even when the handlers empty the queue
    /// meanwhile. At 1000 ms a consumer that works through a backlog faster
    /// than the queue refills idles for the rest of each second, which caps a
    /// partition at about `queued.min.messages` messages per second. A lower
    /// value refetches sooner and checks a full queue more often. `0` removes
    /// the wait, and can raise CPU use while a queue stays full.
    ///
    /// The accepted range is `0..=300000`. A value outside it is refused with
    /// `ShoveError::Validation` where the consumer starts, as
    /// [`with_queued_min_messages`](Self::with_queued_min_messages) is. For the
    /// coordinated registry path the equivalent is
    /// [`KafkaConsumerGroupConfig::with_fetch_queue_backoff_ms`](crate::kafka::KafkaConsumerGroupConfig::with_fetch_queue_backoff_ms).
    pub fn with_fetch_queue_backoff_ms(mut self, ms: u32) -> Self {
        self.kafka_fetch_queue.fetch_queue_backoff_ms = Some(ms);
        self
    }
}

impl<B: HasBroadcast> ConsumerOptions<B> {
    /// Where a broadcast subscription starts reading.
    ///
    /// Unset, and [`BroadcastStart::Tail`], start at the tail: deliver-new,
    /// the broadcast contract. [`BroadcastStart::Head`] replays everything
    /// the broker still retains first, and [`BroadcastStart::Timestamp`]
    /// starts at the first message at or after that instant, in milliseconds
    /// since the Unix epoch. A reconnect re-resolves the same start, so a
    /// `Head` subscription replays retention again after a broker blip.
    ///
    /// Read only by
    /// [`BroadcastSubscriber::subscribe`](crate::BroadcastSubscriber::subscribe).
    /// Kafka honours all three variants, resolving a timestamp the same way
    /// [`Broker::reset_consumer_group_offsets`](crate::Broker::reset_consumer_group_offsets)
    /// does; every other backend starts at the tail only on this version and
    /// refuses `Head` and `Timestamp` at `subscribe()`. The direct, group,
    /// FIFO and supervisor entry points refuse a set start too, because a
    /// group's start is its committed offset and, on Kafka,
    /// `with_auto_offset_reset`.
    pub fn with_broadcast_start(mut self, start: BroadcastStart) -> Self {
        self.broadcast_start = Some(start);
        self
    }
}

#[cfg(feature = "kafka-schema-registry")]
#[cfg_attr(docsrs, doc(cfg(feature = "kafka-schema-registry")))]
impl ConsumerOptions<Kafka> {
    /// Decode registry-framed messages via the given registry (shared cache).
    pub fn with_schema_registry(mut self, registry: Arc<SchemaRegistry>) -> Self {
        self.schema_registry = Some(registry);
        self
    }

    /// Set how subject mismatches are handled. Default `Enforce`.
    pub fn with_schema_enforcement(mut self, enforcement: SchemaEnforcement) -> Self {
        self.schema_enforcement = enforcement;
        self
    }

    /// Set the accepted subject set. Defaults to `["{queue}-value"]` at decode
    /// time when not set.
    pub fn accept_schema_subjects<I, S>(mut self, subjects: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<Arc<str>>,
    {
        self.schema_accepted_subjects = Some(subjects.into_iter().map(Into::into).collect());
        self
    }

    /// Accept only protobuf frames whose message index equals `index`, the
    /// path of `M` inside its schema file: `[0]` is the first top-level
    /// message, `[1]` the second, `[0, 2]` the third message nested in the
    /// first. Unset accepts any index, so a `ProtobufCodec<M>` decodes
    /// whatever message the producer framed as `M`. A frame with another
    /// index is routed to the DLQ with reason `schema_message_index_rejected`
    /// before its schema id is resolved. JSON frames carry no index and are
    /// not judged.
    ///
    /// # Panics
    ///
    /// Panics if `index` is empty, holds a negative element or has more than
    /// 1024 entries, the wire parser's own cap; `KafkaConsumerGroupConfig`
    /// and `BatchConsumerOptions::<Kafka>` apply the same check. The parser
    /// never yields such an index, so the requirement could never match and
    /// every protobuf frame would be dead-lettered with nothing at startup
    /// pointing at the cause. The check runs again when the options are
    /// handed to the consumer, so a value written to the public
    /// `schema_message_index` field past this setter is refused there.
    pub fn require_schema_message_index(mut self, index: impl Into<Vec<i32>>) -> Self {
        let index = index.into();
        validate_message_index(&index);
        self.schema_message_index = Some(index);
        self
    }
}

#[cfg(test)]
#[allow(clippy::absolute_paths)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use crate::markers::*;

    // Tests use the InMemory marker when available; otherwise fall back to
    // any enabled backend marker.
    #[cfg(feature = "inmemory")]
    type TestBackend = InMemory;

    #[cfg(all(not(feature = "inmemory"), feature = "kafka"))]
    type TestBackend = Kafka;

    #[cfg(all(not(feature = "inmemory"), not(feature = "kafka"), feature = "nats"))]
    type TestBackend = NatsJetStream;

    #[cfg(all(
        not(feature = "inmemory"),
        not(feature = "kafka"),
        not(feature = "nats"),
        not(feature = "redis-streams"),
        feature = "rabbitmq"
    ))]
    type TestBackend = RabbitMq;

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn defaults_are_correct() {
        let opts = ConsumerOptions::<TestBackend>::new();
        assert_eq!(opts.max_retries, 10);
        assert_eq!(opts.prefetch_count, 10);
        assert!(opts.concurrent_processing);
        assert_eq!(opts.handler_timeout, Some(DEFAULT_HANDLER_TIMEOUT));
        assert_eq!(opts.max_pending_per_key, Some(DEFAULT_MAX_PENDING_PER_KEY));
        assert_eq!(opts.max_message_size, Some(DEFAULT_MAX_MESSAGE_SIZE));
        assert_eq!(opts.max_reconnect_attempts, None);
        assert!(!opts.processing.load(std::sync::atomic::Ordering::Acquire));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_concurrent_processing_toggles_flag() {
        let opts = ConsumerOptions::<TestBackend>::new().with_concurrent_processing(false);
        assert!(!opts.concurrent_processing);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn into_inner_clamps_prefetch_when_non_concurrent() {
        let inner = ConsumerOptions::<TestBackend>::new()
            .with_prefetch_count(32)
            .with_concurrent_processing(false)
            .into_inner();
        assert_eq!(
            inner.prefetch_count, 1,
            "prefetch must clamp to 1 when concurrent_processing=false"
        );
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn into_inner_preserves_prefetch_when_concurrent() {
        let inner = ConsumerOptions::<TestBackend>::new()
            .with_prefetch_count(32)
            .into_inner();
        assert_eq!(inner.prefetch_count, 32);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn into_inner_clamps_zero_prefetch_when_concurrent() {
        let inner = ConsumerOptions::<TestBackend>::new()
            .with_prefetch_count(0)
            .into_inner();
        assert_eq!(inner.prefetch_count, 1);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_max_retries_overrides() {
        let opts = ConsumerOptions::<TestBackend>::new().with_max_retries(5);
        assert_eq!(opts.max_retries, 5);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_prefetch_count_overrides() {
        let opts = ConsumerOptions::<TestBackend>::new().with_prefetch_count(50);
        assert_eq!(opts.prefetch_count, 50);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_handler_timeout_sets_timeout() {
        let opts =
            ConsumerOptions::<TestBackend>::new().with_handler_timeout(Duration::from_secs(30));
        assert_eq!(opts.handler_timeout, Some(Duration::from_secs(30)));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn builder_chains() {
        let opts = ConsumerOptions::<TestBackend>::new()
            .with_max_retries(3)
            .with_prefetch_count(20)
            .with_handler_timeout(Duration::from_secs(5))
            .with_max_pending_per_key(100)
            .with_max_message_size(5 * 1024 * 1024)
            .with_max_reconnect_attempts(50);
        assert_eq!(opts.max_retries, 3);
        assert_eq!(opts.prefetch_count, 20);
        assert_eq!(opts.handler_timeout, Some(Duration::from_secs(5)));
        assert_eq!(opts.max_pending_per_key, Some(100));
        assert_eq!(opts.max_message_size, Some(5 * 1024 * 1024));
        assert_eq!(opts.max_reconnect_attempts, Some(50));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn preset_sets_prefetch() {
        let opts = ConsumerOptions::<TestBackend>::preset(42);
        assert_eq!(opts.prefetch_count, 42);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_max_pending_per_key_sets_value() {
        let opts = ConsumerOptions::<TestBackend>::new().with_max_pending_per_key(50);
        assert_eq!(opts.max_pending_per_key, Some(50));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_max_message_size_overrides_default() {
        let opts = ConsumerOptions::<TestBackend>::new().with_max_message_size(1024 * 1024);
        assert_eq!(opts.max_message_size, Some(1024 * 1024));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_max_reconnect_attempts_sets_value() {
        let opts = ConsumerOptions::<TestBackend>::new().with_max_reconnect_attempts(25);
        assert_eq!(opts.max_reconnect_attempts, Some(25));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn without_message_size_limit_disables_check() {
        let opts = ConsumerOptions::<TestBackend>::new().without_message_size_limit();
        assert_eq!(opts.max_message_size, None);
    }

    #[cfg(feature = "rabbitmq-transactional")]
    #[test]
    fn exactly_once_defaults_to_false() {
        let opts = ConsumerOptions::<RabbitMq>::new();
        assert!(!opts.exactly_once);
    }

    #[cfg(feature = "rabbitmq-transactional")]
    #[test]
    fn with_exactly_once_sets_flag() {
        let opts = ConsumerOptions::<RabbitMq>::new().with_exactly_once();
        assert!(opts.exactly_once);
    }

    #[cfg(feature = "rabbitmq-transactional")]
    #[test]
    fn exactly_once_chains_with_other_builders() {
        let opts = ConsumerOptions::<RabbitMq>::new()
            .with_max_retries(5)
            .with_exactly_once()
            .with_prefetch_count(1);
        assert!(opts.exactly_once);
        assert_eq!(opts.max_retries, 5);
        assert_eq!(opts.prefetch_count, 1);
    }

    #[test]
    fn validate_message_size_accepts_payload_at_limit() {
        assert!(validate_message_size(100, Some(100)).is_ok());
    }

    #[test]
    fn validate_message_size_accepts_payload_under_limit() {
        assert!(validate_message_size(99, Some(100)).is_ok());
    }

    #[test]
    fn validate_message_size_rejects_oversize_payload() {
        let err = validate_message_size(101, Some(100)).unwrap_err();
        let ShoveError::Validation(msg) = err else {
            panic!("expected Validation variant");
        };
        assert!(msg.contains("101"));
        assert!(msg.contains("100"));
    }

    #[test]
    fn validate_message_size_skips_check_when_limit_absent() {
        assert!(validate_message_size(usize::MAX, None).is_ok());
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn without_handler_timeout_clears_default() {
        let opts = ConsumerOptions::<TestBackend>::new().without_handler_timeout();
        assert_eq!(opts.handler_timeout, None);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn without_max_pending_per_key_clears_default() {
        let opts = ConsumerOptions::<TestBackend>::new().without_max_pending_per_key();
        assert_eq!(opts.max_pending_per_key, None);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_consumer_group_sets_label() {
        let opts = ConsumerOptions::<TestBackend>::new().with_consumer_group("orders-worker");
        let inner = opts.into_inner();
        assert_eq!(inner.consumer_group.as_deref(), Some("orders-worker"));
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_with_group_id_propagates_through_into_inner() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new()
            .with_group_id("price-latest-sink")
            .into_inner();
        assert_eq!(inner.kafka_group_id.as_deref(), Some("price-latest-sink"));
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_group_id_defaults_to_none() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new().into_inner();
        assert_eq!(inner.kafka_group_id, None);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_with_auto_offset_reset_propagates_through_into_inner() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new()
            .with_auto_offset_reset(KafkaAutoOffsetReset::Latest)
            .into_inner();
        assert_eq!(
            inner.kafka_auto_offset_reset,
            Some(KafkaAutoOffsetReset::Latest)
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_auto_offset_reset_defaults_to_none() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new().into_inner();
        assert_eq!(inner.kafka_auto_offset_reset, None);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_fetch_queue_settings_default_to_unset() {
        use crate::backends::kafka::FetchQueueTuning;
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new().into_inner();
        assert_eq!(inner.kafka_fetch_queue, FetchQueueTuning::default());
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_fetch_queue_setters_propagate_through_into_inner() {
        use crate::backends::kafka::FetchQueueTuning;
        use crate::markers::Kafka;
        let opts = ConsumerOptions::<Kafka>::new().with_fetch_queue_backoff_ms(250);
        assert_eq!(
            opts.clone().into_inner().kafka_fetch_queue,
            FetchQueueTuning {
                fetch_queue_backoff_ms: Some(250),
                ..FetchQueueTuning::default()
            },
            "each setter writes its own setting"
        );

        let inner = opts
            .with_queued_min_messages(5_000)
            .with_queued_max_messages_kbytes(2_048)
            .into_inner();
        assert_eq!(
            inner.kafka_fetch_queue,
            FetchQueueTuning {
                queued_min_messages: Some(5_000),
                queued_max_messages_kbytes: Some(2_048),
                fetch_queue_backoff_ms: Some(250),
            }
        );
    }

    /// `Clone` is written by hand, field by field.
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_fetch_queue_settings_survive_a_clone() {
        use crate::backends::kafka::FetchQueueTuning;
        use crate::markers::Kafka;
        let opts = ConsumerOptions::<Kafka>::new()
            .with_queued_min_messages(5_000)
            .with_queued_max_messages_kbytes(2_048)
            .with_fetch_queue_backoff_ms(250);
        assert_eq!(
            opts.clone().into_inner().kafka_fetch_queue,
            FetchQueueTuning {
                queued_min_messages: Some(5_000),
                queued_max_messages_kbytes: Some(2_048),
                fetch_queue_backoff_ms: Some(250),
            }
        );
    }

    /// `with_commit_interval(d)` is shorthand for the `Interval(d)` policy:
    /// one slot, so the two setters cannot configure a conflicting pair.
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_with_commit_interval_propagates_through_into_inner() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new()
            .with_commit_interval(Duration::from_secs(5))
            .into_inner();
        assert_eq!(
            inner.kafka_commit_policy,
            Some(CommitPolicy::Interval(Duration::from_secs(5)))
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_with_commit_policy_propagates_through_into_inner() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new()
            .with_commit_interval(Duration::from_secs(5))
            .with_commit_policy(CommitPolicy::PerRecord)
            .into_inner();
        assert_eq!(
            inner.kafka_commit_policy,
            Some(CommitPolicy::PerRecord),
            "the last setter call wins"
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_commit_policy_defaults_to_none() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new().into_inner();
        assert_eq!(inner.kafka_commit_policy, None);
    }

    /// The released field keeps its observable behaviour: the interval
    /// setter still writes it, the policy setter keeps it in step.
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_commit_interval_field_follows_both_setters() {
        use crate::markers::Kafka;
        let opts = ConsumerOptions::<Kafka>::new().with_commit_interval(Duration::from_secs(5));
        assert_eq!(opts.kafka_commit_interval, Some(Duration::from_secs(5)));
        let opts = opts.with_commit_policy(CommitPolicy::PerRecord);
        assert_eq!(
            opts.kafka_commit_interval, None,
            "no interval under PerRecord"
        );
        let opts = opts.with_commit_policy(CommitPolicy::Interval(Duration::from_secs(7)));
        assert_eq!(opts.kafka_commit_interval, Some(Duration::from_secs(7)));
    }

    /// The public `kafka_commit_interval` field, written past the setter,
    /// still reaches the loop as the `Interval` policy it always meant.
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_commit_interval_field_folds_into_the_interval_policy() {
        use crate::markers::Kafka;
        let mut opts = ConsumerOptions::<Kafka>::new();
        opts.kafka_commit_interval = Some(Duration::from_secs(9));
        assert_eq!(
            opts.into_inner().kafka_commit_policy,
            Some(CommitPolicy::Interval(Duration::from_secs(9)))
        );
    }

    /// A field written after the setter wins, as it did in 0.15: the
    /// released knob keeps its observable behaviour whatever the setter
    /// stored before it.
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_commit_interval_field_written_after_the_setter_wins() {
        use crate::markers::Kafka;
        let mut opts = ConsumerOptions::<Kafka>::new().with_commit_interval(Duration::from_secs(9));
        opts.kafka_commit_interval = Some(Duration::from_secs(5));
        assert_eq!(
            opts.into_inner().kafka_commit_policy,
            Some(CommitPolicy::Interval(Duration::from_secs(5)))
        );
        let mut opts = ConsumerOptions::<Kafka>::new().with_commit_policy(CommitPolicy::PerRecord);
        opts.kafka_commit_interval = Some(Duration::from_secs(9));
        assert_eq!(
            opts.into_inner().kafka_commit_policy,
            Some(CommitPolicy::Interval(Duration::from_secs(9))),
            "a set field means the interval it always meant"
        );
    }

    /// Clearing the field after `with_commit_interval` restores the 500 ms
    /// default, as it did before the policy existed: the interval case is
    /// read from the field alone, so a field written after a setter wins
    /// for clearing too. `PerRecord` has no interval, so its field is
    /// already clear and the policy stands.
    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_commit_interval_field_cleared_after_the_setter_restores_the_default() {
        use crate::markers::Kafka;
        let mut opts = ConsumerOptions::<Kafka>::new().with_commit_interval(Duration::from_secs(5));
        opts.kafka_commit_interval = None;
        assert_eq!(opts.into_inner().kafka_commit_policy, None);
        let mut opts = ConsumerOptions::<Kafka>::new().with_commit_policy(CommitPolicy::PerRecord);
        opts.kafka_commit_interval = None;
        assert_eq!(
            opts.into_inner().kafka_commit_policy,
            Some(CommitPolicy::PerRecord)
        );
    }

    /// The policy setter applies the interval bound the interval setter
    /// applies.
    #[cfg(feature = "kafka")]
    #[test]
    #[should_panic(expected = "commit_interval must be positive")]
    fn kafka_with_commit_policy_rejects_a_zero_interval() {
        use crate::markers::Kafka;
        let _ = ConsumerOptions::<Kafka>::new()
            .with_commit_policy(CommitPolicy::Interval(Duration::ZERO));
    }

    #[cfg(feature = "kafka")]
    #[test]
    #[should_panic(expected = "commit_interval must be positive")]
    fn kafka_with_commit_interval_rejects_zero() {
        use crate::markers::Kafka;
        let _ = ConsumerOptions::<Kafka>::new().with_commit_interval(Duration::ZERO);
    }

    /// The twin of `KafkaConsumerGroupConfig::with_commit_interval` applies
    /// the same bound, so the direct and supervisor paths fail as fast as the
    /// registry path does.
    #[cfg(feature = "kafka")]
    #[test]
    #[should_panic(expected = "commit_interval must be at most")]
    fn kafka_with_commit_interval_rejects_an_unrepresentable_interval() {
        use crate::markers::Kafka;
        let _ = ConsumerOptions::<Kafka>::new().with_commit_interval(Duration::MAX);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn with_broadcast_start_propagates_through_into_inner() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new()
            .with_broadcast_start(BroadcastStart::Timestamp(1_700_000_000_000))
            .into_inner();
        assert_eq!(
            inner.broadcast_start,
            Some(BroadcastStart::Timestamp(1_700_000_000_000))
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn broadcast_start_defaults_to_none() {
        use crate::markers::Kafka;
        let inner = ConsumerOptions::<Kafka>::new().into_inner();
        assert_eq!(inner.broadcast_start, None);
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn with_shutdown_stores_token() {
        let token = CancellationToken::new();
        let opts = ConsumerOptions::<TestBackend>::new().with_shutdown(token.clone());
        let inner = opts.into_inner();
        // into_inner picks up the provided token instead of a fresh default.
        token.cancel();
        assert!(inner.shutdown.is_cancelled());
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn into_inner_without_shutdown_yields_fresh_token() {
        let inner = ConsumerOptions::<TestBackend>::new().into_inner();
        assert!(!inner.shutdown.is_cancelled());
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn processing_handle_is_a_shared_view() {
        use std::sync::atomic::Ordering;
        let opts = ConsumerOptions::<TestBackend>::new();
        let handle = opts.processing_handle();
        handle.store(true, Ordering::Release);
        let inner = opts.into_inner();
        assert!(inner.processing.load(Ordering::Acquire));
    }

    #[cfg(any(
        feature = "inmemory",
        feature = "kafka",
        feature = "nats",
        feature = "rabbitmq"
    ))]
    #[test]
    fn clone_preserves_all_settings() {
        let opts = ConsumerOptions::<TestBackend>::new()
            .with_max_retries(7)
            .with_prefetch_count(13)
            .with_concurrent_processing(false)
            .with_handler_timeout(Duration::from_secs(11))
            .with_max_pending_per_key(99)
            .with_max_message_size(4096)
            .with_max_reconnect_attempts(42);
        let copy = opts.clone();
        assert_eq!(copy.max_retries, 7);
        assert_eq!(copy.prefetch_count, 13);
        assert!(!copy.concurrent_processing);
        assert_eq!(copy.handler_timeout, Some(Duration::from_secs(11)));
        assert_eq!(copy.max_pending_per_key, Some(99));
        assert_eq!(copy.max_message_size, Some(4096));
        assert_eq!(copy.max_reconnect_attempts, Some(42));
    }

    #[cfg(feature = "aws-sns-sqs")]
    #[test]
    fn sqs_with_receive_batch_size_sets_value() {
        let opts = ConsumerOptions::<Sqs>::new().with_receive_batch_size(7);
        assert_eq!(opts.receive_batch_size, 7);
    }

    #[cfg(feature = "nats")]
    #[test]
    fn nats_with_max_ack_pending_sets_value() {
        let opts = ConsumerOptions::<NatsJetStream>::new().with_max_ack_pending(128);
        assert_eq!(opts.max_ack_pending, Some(128));
    }

    #[cfg(feature = "nats")]
    #[test]
    fn nats_with_max_ack_pending_allows_unbounded_sentinel() {
        let opts = ConsumerOptions::<NatsJetStream>::new().with_max_ack_pending(-1);
        assert_eq!(opts.max_ack_pending, Some(-1));
    }

    #[cfg(feature = "nats")]
    #[test]
    #[should_panic(expected = "max_ack_pending (0) must be positive")]
    fn nats_with_max_ack_pending_panics_on_zero() {
        let _ = ConsumerOptions::<NatsJetStream>::new().with_max_ack_pending(0);
    }

    #[cfg(feature = "nats")]
    #[test]
    #[should_panic(expected = "max_ack_pending (-2) must be positive")]
    fn nats_with_max_ack_pending_panics_on_negative_other_than_unbounded() {
        let _ = ConsumerOptions::<NatsJetStream>::new().with_max_ack_pending(-2);
    }

    #[test]
    fn resolve_set_returns_explicit_duration() {
        assert_eq!(
            resolve_handler_timeout(
                HandlerTimeoutConfig::Set(Duration::from_secs(5)),
                Some(Duration::from_secs(60)),
            ),
            Duration::from_secs(5),
        );
        assert_eq!(
            resolve_handler_timeout(HandlerTimeoutConfig::Set(Duration::from_secs(5)), None),
            Duration::from_secs(5),
        );
    }

    #[test]
    fn resolve_inherit_uses_registry_default_then_library_default() {
        assert_eq!(
            resolve_handler_timeout(HandlerTimeoutConfig::Inherit, Some(Duration::from_secs(45))),
            Duration::from_secs(45),
        );
        assert_eq!(
            resolve_handler_timeout(HandlerTimeoutConfig::Inherit, None),
            DEFAULT_HANDLER_TIMEOUT,
        );
    }

    #[test]
    fn handler_timeout_config_default_is_inherit() {
        assert_eq!(
            HandlerTimeoutConfig::default(),
            HandlerTimeoutConfig::Inherit
        );
    }

    #[cfg(feature = "kafka-schema-registry")]
    mod kafka_schema_registry_options {
        use std::sync::Arc;

        use crate::consumer::ConsumerOptions;
        use crate::markers::Kafka;
        use crate::schema_registry::{SchemaEnforcement, SchemaRegistry};

        #[test]
        fn schema_enforcement_default_is_enforce() {
            let inner = ConsumerOptions::<Kafka>::new().into_inner();
            assert_eq!(inner.schema_enforcement, SchemaEnforcement::Enforce);
            assert!(inner.schema_registry.is_none());
            assert!(inner.schema_accepted_subjects.is_none());
        }

        #[test]
        fn with_schema_enforcement_permissive_propagates() {
            let inner = ConsumerOptions::<Kafka>::new()
                .with_schema_enforcement(SchemaEnforcement::Permissive)
                .into_inner();
            assert_eq!(inner.schema_enforcement, SchemaEnforcement::Permissive);
        }

        #[test]
        fn accept_schema_subjects_propagates() {
            let inner = ConsumerOptions::<Kafka>::new()
                .accept_schema_subjects(["orders-value", "orders-key"])
                .into_inner();
            assert_eq!(
                inner.schema_accepted_subjects,
                Some(vec![Arc::from("orders-value"), Arc::from("orders-key")])
            );
        }

        #[test]
        fn require_schema_message_index_propagates() {
            let inner = ConsumerOptions::<Kafka>::new()
                .require_schema_message_index([0, 2])
                .into_inner();
            assert_eq!(inner.schema_message_index, Some(vec![0, 2]));
            assert!(
                ConsumerOptions::<Kafka>::new()
                    .into_inner()
                    .schema_message_index
                    .is_none()
            );
        }

        /// The two shapes the wire parser yields, the single-byte shorthand
        /// and a nested path, are accepted: the validator refuses only what
        /// can never match.
        #[test]
        fn require_schema_message_index_accepts_the_shorthand_and_a_nested_path() {
            let shorthand = ConsumerOptions::<Kafka>::new()
                .require_schema_message_index([0])
                .into_inner();
            assert_eq!(shorthand.schema_message_index, Some(vec![0]));
            let nested = ConsumerOptions::<Kafka>::new()
                .require_schema_message_index([1, 0, 3])
                .into_inner();
            assert_eq!(nested.schema_message_index, Some(vec![1, 0, 3]));
        }

        /// `read_message_indexes` never yields an empty array, so an empty
        /// requirement would send every protobuf frame to the DLQ with
        /// nothing at startup pointing at the cause: refused at the setter.
        #[test]
        #[should_panic(expected = "schema_message_index must not be empty")]
        fn require_schema_message_index_rejects_an_empty_path() {
            let _ = ConsumerOptions::<Kafka>::new().require_schema_message_index(Vec::<i32>::new());
        }

        #[test]
        #[should_panic(expected = "schema_message_index must not contain a negative index")]
        fn require_schema_message_index_rejects_a_negative_index() {
            let _ = ConsumerOptions::<Kafka>::new().require_schema_message_index([0, -1]);
        }

        /// The cap is the parser's: 1024 indexes match a frame at the cap,
        /// and 1025 can never match, so they are refused like an empty path.
        #[test]
        fn require_schema_message_index_accepts_a_path_at_the_parser_cap() {
            let at_cap = ConsumerOptions::<Kafka>::new()
                .require_schema_message_index(vec![0; 1024])
                .into_inner();
            assert_eq!(at_cap.schema_message_index.map(|i| i.len()), Some(1024));
        }

        #[test]
        #[should_panic(
            expected = "schema_message_index must not hold more than 1024 indexes, got 1025"
        )]
        fn require_schema_message_index_rejects_a_path_past_the_parser_cap() {
            let _ = ConsumerOptions::<Kafka>::new().require_schema_message_index(vec![0; 1025]);
        }

        /// `schema_message_index` is a public field, so a value written past
        /// the setter reaches the consumer through `into_inner`, the one
        /// funnel every entry point passes the options through. The same
        /// check runs there: a valid path goes through, and the three shapes
        /// the setter refuses are refused before any consumer is created.
        #[test]
        fn into_inner_admits_a_valid_path_written_to_the_field() {
            let mut opts = ConsumerOptions::<Kafka>::new();
            opts.schema_message_index = Some(vec![0, 2]);
            assert_eq!(opts.into_inner().schema_message_index, Some(vec![0, 2]));
        }

        #[test]
        #[should_panic(expected = "schema_message_index must not be empty")]
        fn into_inner_rejects_an_empty_path_written_to_the_field() {
            let mut opts = ConsumerOptions::<Kafka>::new();
            opts.schema_message_index = Some(Vec::new());
            let _ = opts.into_inner();
        }

        #[test]
        #[should_panic(expected = "schema_message_index must not contain a negative index")]
        fn into_inner_rejects_a_negative_index_written_to_the_field() {
            let mut opts = ConsumerOptions::<Kafka>::new();
            opts.schema_message_index = Some(vec![0, -1]);
            let _ = opts.into_inner();
        }

        #[test]
        #[should_panic(expected = "schema_message_index must not hold more than 1024 indexes")]
        fn into_inner_rejects_a_path_past_the_parser_cap_written_to_the_field() {
            let mut opts = ConsumerOptions::<Kafka>::new();
            opts.schema_message_index = Some(vec![0; 1025]);
            let _ = opts.into_inner();
        }

        #[test]
        fn with_schema_registry_propagates() {
            let registry = SchemaRegistry::builder("http://localhost:8081").build();
            let inner = ConsumerOptions::<Kafka>::new()
                .with_schema_registry(registry)
                .into_inner();
            assert!(inner.schema_registry.is_some());
        }
    }
}
