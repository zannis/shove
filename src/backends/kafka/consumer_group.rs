use std::collections::HashMap;
use std::future::Future;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::backend::ConsumerOptionsInner as ConsumerOptions;
use crate::backends::kafka::client::KafkaClient;
use crate::backends::kafka::consumer::{
    KafkaConsumer, check_per_record_prefetch, reject_fifo_commit_policy, resolve_retry_strategy,
};
use crate::backends::kafka::fetch_queue::FetchQueueTuning;
use crate::backends::kafka::topology::KafkaTopologyDeclarer;
use crate::consumer::RetryStrategy;
use crate::consumer::{HandlerTimeoutConfig, resolve_handler_timeout};
use crate::consumer_group::reject_fifo_concurrency;
use crate::consumer_supervisor::{AbortOnDrop, ShutdownTally, join_shards, watch_member};
use crate::error::{Result, ShoveError};
use crate::handler::MessageHandler;
use crate::metrics;
#[cfg(feature = "kafka-schema-registry")]
use crate::schema_registry::{SchemaEnforcement, SchemaRegistry, validate_message_index};
use crate::supervision::RespawnSupervisor;
use crate::topic::{SequencedTopic, Topic};
use crate::{DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_MAX_PENDING_PER_KEY};

/// Type-erased factory that spawns a single consumer task.
pub(crate) type Spawner = Arc<dyn Fn(ConsumerOptions) -> JoinHandle<()> + Send + Sync>;

/// Returns `true` if the handle is finished, harvesting its result first: a
/// panic (non-cancelled `JoinError`) is counted into `panic_count` so it
/// still reaches the shutdown tally even though the pruned handle will never
/// be awaited by the final drain. Polling a finished `JoinHandle` with a
/// no-op waker completes immediately — this never blocks.
fn harvest_if_finished(
    handle: &mut JoinHandle<()>,
    panic_count: &AtomicUsize,
    queue: &str,
) -> bool {
    if !handle.is_finished() {
        return false;
    }
    let mut cx = Context::from_waker(Waker::noop());
    if let Poll::Ready(Err(e)) = Pin::new(handle).poll(&mut cx)
        && !e.is_cancelled()
    {
        tracing::error!(error = %e, group = %queue, "finished consumer task had panicked");
        count_one(panic_count);
    }
    true
}

/// Counts one more occurrence, saturating at the top.
fn count_one(counter: &AtomicUsize) {
    // The closure always answers `Some`, so the update cannot fail.
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(1))
    });
}

/// `auto.offset.reset` policy applied when a consumer group joins a topic
/// for the first time (no committed offsets yet) or after offsets have
/// expired. Maps to the rdkafka client config value of the same name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaAutoOffsetReset {
    /// Replay from the earliest available record on the topic. Suitable for
    /// at-least-once pipelines starting from a clean slate or for DLQ
    /// drains where the goal is to consume the full history.
    Earliest,
    /// Resume from the latest record at the moment the group joins —
    /// historical messages on the topic are skipped. Use this for high-
    /// volume metrics / telemetry streams or blue-green deploys where
    /// crawling backlog is wasteful.
    Latest,
    /// Refuse to start without a committed offset; the consumer raises an
    /// error if no offset exists. Use this when accidentally replaying or
    /// skipping history would be a correctness bug.
    ///
    /// librdkafka spells this policy `error` - its `auto.offset.reset` accepts
    /// `smallest`, `earliest`, `beginning`, `largest`, `latest`, `end` and
    /// `error`, and nothing else. The variant keeps the name that describes
    /// the behaviour; only the wire token differs.
    ///
    /// # In a consumer group
    ///
    /// The error ends the **member**, not the group. A member with no usable
    /// committed offset receives librdkafka's `AutoOffsetReset` answer instead
    /// of a first record and exits with [`ShoveError::KafkaOffsetReset`]. A
    /// reconnect would rejoin the same group under the same policy and
    /// meet the same answer, so the member does not retry. The group's spawner
    /// logs that error, adds one to the group's error count and returns, and
    /// the group run keeps waiting for its shutdown signal. The count reaches
    /// the caller as [`SupervisorOutcome::errors`] when the run ends.
    ///
    /// Without autoscaling nothing replaces the member: the group stays below
    /// `min_consumers` for the life of the process, with one counted error per
    /// member that started. With autoscaling enabled, the autoscaler tick tops
    /// the group back up through the respawn supervisor, and every replacement
    /// meets the same answer. The supervisor tops the group up in full on each
    /// of its first five rounds, at least 2, 4, 8 and 16 seconds apart. The
    /// fifth round opens the circuit and rests for 300 seconds; after that,
    /// each round spawns one probe member per 300-second cooldown. The circuit
    /// never becomes terminal, so a group under `None` with autoscaling on
    /// keeps probing until an operator intervenes. Lag-driven scale-up is a
    /// second path outside that circuit: a group with no committed offset
    /// reports its retained backlog as lag, so while records remain on the
    /// topic the autoscaler can add members through `scale_up`. The 300-second
    /// cooldown therefore bounds the respawn probes, not every member the
    /// group creates.
    ///
    /// Commit a starting position first, with `reset_consumer_group_offsets`,
    /// or pick another policy.
    ///
    /// [`SupervisorOutcome::errors`]: crate::consumer_supervisor::SupervisorOutcome::errors
    None,
}

impl KafkaAutoOffsetReset {
    /// The `auto.offset.reset` token librdkafka accepts for this policy.
    ///
    /// Pinned by `every_auto_offset_reset_token_is_accepted_by_librdkafka`,
    /// which feeds each token through `ClientConfig::create_native_config`:
    /// a token librdkafka does not know fails consumer *creation*, so a wrong
    /// spelling here would take down every group configured with it.
    pub(crate) fn as_rdkafka_str(self) -> &'static str {
        match self {
            KafkaAutoOffsetReset::Earliest => "earliest",
            KafkaAutoOffsetReset::Latest => "latest",
            KafkaAutoOffsetReset::None => "error",
        }
    }
}

// ---------------------------------------------------------------------------
// KafkaConsumerGroupConfig
// ---------------------------------------------------------------------------

/// How the concurrent Kafka consumer commits the offsets its handlers
/// completed.
///
/// Set with `with_commit_policy` on [`KafkaConsumerGroupConfig`] or on
/// `ConsumerOptions::<Kafka>`; `with_commit_interval(d)` on either is
/// shorthand for `Interval(d)`. Unset keeps `Interval` at its 500 ms
/// default. Standard consumers only: a FIFO consumer and the DLQ drain
/// commit on the fixed 500 ms default, and a broadcast subscription commits
/// nothing, so each refuses a policy at its entry point.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitPolicy {
    /// At most once per interval, while the consumer goes on: completions
    /// are tracked in memory and the position is committed when the window
    /// reopens, so a crash replays about one interval of completed records.
    /// The default, with a 500 ms interval. The interval must be positive
    /// and at most one hour.
    ///
    /// One commit is in flight at a time, made synchronously on a thread of
    /// its own, and the consumer reads its answer back without waiting for
    /// it. A commit the coordinator rejects is re-offered, and a member
    /// whose commits keep being rejected with no rebalance resolving them
    /// is treated as fenced and reconnects.
    ///
    /// A `Retry` or `Defer` whose republish fails, or a dead letter that
    /// fails, and may succeed later ends the member with a connection error,
    /// as under `PerRecord`. Nothing is committed past the record, and the
    /// reconnect redelivers it with every record behind it that was not
    /// committed yet.
    Interval(Duration),
    /// On every completion, accepted by the coordinator before the next
    /// record is handed out. The position is committed synchronously on a
    /// thread of its own. The assignment is paused from the moment a record
    /// is taken until the commit is accepted, and the loop keeps polling
    /// meanwhile. The member therefore serves its rebalance callbacks and
    /// stays inside `max.poll.interval.ms`. The wait ends on shutdown, and
    /// otherwise when librdkafka reports the result of the whole commit
    /// operation. That operation retries a request unanswered for
    /// `socket.timeout.ms` up to two times and waits for a missing
    /// coordinator up to `session.timeout.ms`. The Kafka page cites the
    /// lines. After that the commit counts as rejected and is re-offered
    /// with the assignment still paused.
    ///
    /// A crash therefore replays every record since the commit the
    /// coordinator applied last. On a stable coordinator connection that is
    /// one record, the one whose completion was not yet accepted. That
    /// record is in the handler, in a republish that had not landed, or in
    /// a commit still unanswered or rejected. It can be more when a commit
    /// was in flight across a coordinator reconnect. librdkafka retries an
    /// abandoned commit on the next connection, and the broker may apply
    /// the abandoned copy after later commits. The Kafka page cites those
    /// lines too. A `Retry` or `Defer` whose republish fails, or a dead
    /// letter that fails, and may succeed later ends the member with a
    /// connection error. The reconnect redelivers that record, and nothing
    /// behind it was handed out meanwhile.
    ///
    /// Every record costs a commit round trip and a fetch round trip,
    /// because the resume refetches from the position: an opt-in for a
    /// handler that is not idempotent. Needs one prefetch permit,
    /// `prefetch_count(1)` or concurrent processing off. With more, a
    /// completion above an unfinished lower offset confirms nothing, so the
    /// policy refuses the configuration where the consumer starts.
    PerRecord,
}

/// The one commit-interval check both `with_commit_interval` setters apply,
/// on [`KafkaConsumerGroupConfig`] and on `ConsumerOptions::<Kafka>`, so the
/// registry, direct and supervisor paths refuse the same values at the same
/// fail-fast point. Zero would make the gate always due, and anything past
/// `MAX_COMMIT_INTERVAL` is refused for the reasons on that constant.
pub(crate) fn validate_commit_interval(interval: Duration) {
    assert!(!interval.is_zero(), "commit_interval must be positive");
    assert!(
        interval <= super::constants::MAX_COMMIT_INTERVAL,
        "commit_interval must be at most {:?}, got {interval:?}",
        super::constants::MAX_COMMIT_INTERVAL
    );
}

/// The check both `with_commit_policy` setters apply: an `Interval` carries
/// the interval bound, and `PerRecord` has nothing to check here, because
/// its one constraint, a single prefetch permit, involves two settings and
/// is checked where the consumer starts and at group registration.
pub(crate) fn validate_commit_policy(policy: CommitPolicy) {
    if let CommitPolicy::Interval(interval) = policy {
        validate_commit_interval(interval);
    }
}
#[derive(Clone)]
pub struct KafkaConsumerGroupConfig {
    prefetch_count: u16,
    min_consumers: u16,
    max_consumers: u16,
    max_retries: u32,
    pub(crate) handler_timeout: HandlerTimeoutConfig,
    /// What a handler timeout resolves to. `None` keeps the backend's
    /// historical default.
    pub(crate) handler_timeout_outcome: Option<crate::Outcome>,
    concurrent_processing: bool,
    max_pending_per_key: Option<usize>,
    max_message_size: Option<usize>,
    /// Optional Kafka consumer group ID override.
    ///
    /// When `None` (the default), the group ID is derived from the topic name as
    /// `"{queue}-consumer"`. Set this when two independent services must each
    /// receive every message from the same topic (fan-out) — without separate
    /// group IDs they share the same consumer group and compete for partitions.
    group_id: Option<String>,
    /// Optional `auto.offset.reset` policy. `None` keeps the library default
    /// of `Earliest` (replay history). Override to `Latest` for tail-only
    /// consumers or to `None` to refuse silent replay/skip on a fresh group.
    auto_offset_reset: Option<KafkaAutoOffsetReset>,
    /// How each consumer commits the offsets its handlers completed. `None`
    /// keeps the 500 ms interval. See
    /// [`with_commit_policy`](Self::with_commit_policy) and its shorthand
    /// [`with_commit_interval`](Self::with_commit_interval).
    commit_policy: Option<CommitPolicy>,
    /// How the members carry out `Retry` and `Defer`, see
    /// [`with_retry_strategy`](Self::with_retry_strategy). `None` lets the
    /// topology's ownership decide.
    retry_strategy: Option<RetryStrategy>,
    /// The fetch queue settings of the members' librdkafka clients, see
    /// [`with_queued_min_messages`](Self::with_queued_min_messages) and its
    /// two siblings. Unset settings keep the backoff default and librdkafka's
    /// thresholds.
    pub(crate) fetch_queue: FetchQueueTuning,
    /// `test-support` builds only: the members' `max.poll.interval.ms`, see
    /// [`with_max_poll_interval_for_test`](Self::with_max_poll_interval_for_test).
    #[cfg(feature = "test-support")]
    max_poll_interval: Option<Duration>,
    /// Test-only floor of the fenced consumer detector's threshold, see
    /// [`with_commit_fence_floor_for_test`](Self::with_commit_fence_floor_for_test).
    #[cfg(feature = "test-support")]
    fence_floor: Option<Duration>,

    /// Schema Registry client shared across every consumer spawned by this
    /// group. `None` disables registry-based decoding for the group.
    #[cfg(feature = "kafka-schema-registry")]
    pub(crate) schema_registry: Option<Arc<SchemaRegistry>>,
    /// How subject mismatches are handled for this group. Default `Enforce`.
    #[cfg(feature = "kafka-schema-registry")]
    pub(crate) schema_enforcement: SchemaEnforcement,
    /// Accepted subject set for this group. `None` derives `["{queue}-value"]`
    /// at decode time.
    #[cfg(feature = "kafka-schema-registry")]
    pub(crate) schema_accepted_subjects: Option<Vec<Arc<str>>>,
    /// The protobuf message index a frame must carry. `None` accepts any.
    #[cfg(feature = "kafka-schema-registry")]
    pub(crate) schema_message_index: Option<Vec<i32>>,
}

impl Default for KafkaConsumerGroupConfig {
    /// A single consumer, default tuning. Matches the defaults baked into
    /// `KafkaConsumerGroupConfig::new(1..=1)`. Mirrors the
    /// `HasCoordinatedGroups::ConsumerGroupConfig: Default` bound.
    fn default() -> Self {
        Self::new(1..=1)
    }
}

impl KafkaConsumerGroupConfig {
    /// Create a new config with the given consumer count range.
    ///
    /// # Panics
    ///
    /// Panics if `*range.start() > *range.end()`.
    pub fn new(range: RangeInclusive<u16>) -> Self {
        let min = *range.start();
        let max = *range.end();
        assert!(
            min <= max,
            "min_consumers ({min}) must be <= max_consumers ({max})"
        );
        Self {
            prefetch_count: 10,
            min_consumers: min,
            max_consumers: max,
            max_retries: 10,
            handler_timeout: HandlerTimeoutConfig::Inherit,
            handler_timeout_outcome: None,
            concurrent_processing: false,
            max_pending_per_key: Some(DEFAULT_MAX_PENDING_PER_KEY),
            max_message_size: Some(DEFAULT_MAX_MESSAGE_SIZE),
            group_id: None,
            auto_offset_reset: None,
            commit_policy: None,
            retry_strategy: None,
            fetch_queue: FetchQueueTuning::default(),
            #[cfg(feature = "test-support")]
            max_poll_interval: None,
            #[cfg(feature = "test-support")]
            fence_floor: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_registry: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_enforcement: SchemaEnforcement::Enforce,
            #[cfg(feature = "kafka-schema-registry")]
            schema_accepted_subjects: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_message_index: None,
        }
    }

    pub fn with_prefetch_count(mut self, prefetch_count: u16) -> Self {
        self.prefetch_count = prefetch_count;
        self
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_handler_timeout(mut self, timeout: Duration) -> Self {
        assert!(!timeout.is_zero(), "handler_timeout must be positive");
        self.handler_timeout = HandlerTimeoutConfig::Set(timeout);
        self
    }

    /// Choose what a handler timeout resolves to for consumers in this group,
    /// instead of the backend default. See
    /// [`ConsumerOptions::with_handler_timeout_outcome`](crate::ConsumerOptions::with_handler_timeout_outcome)
    /// for the semantics of each outcome; leaving it unset preserves current
    /// behaviour exactly.
    pub fn with_handler_timeout_outcome(mut self, outcome: crate::Outcome) -> Self {
        self.handler_timeout_outcome = Some(outcome);
        self
    }

    pub fn with_concurrent_processing(mut self, concurrent: bool) -> Self {
        self.concurrent_processing = concurrent;
        self
    }

    /// Override the Kafka consumer group ID for this consumer group.
    ///
    /// By default the group ID is `"{queue}-consumer"`. Call this when two
    /// independent services consume the same topic and each must receive all
    /// messages (fan-out): they must use different group IDs so they are
    /// assigned independent partition sets rather than competing for the same
    /// partitions.
    ///
    /// This overrides only the rdkafka `group.id`; the group is still
    /// identified within the registry by the topic name. A FIFO group rebases
    /// onto the override as `"{group}-fifo"` so a custom group does not
    /// re-collide on the default `"{queue}-fifo"`.
    ///
    /// For fan-out, prefer
    /// [`TopologyBuilder::for_consumer_group`](crate::TopologyBuilder::for_consumer_group):
    /// it derives this group ID *and* namespaces the DLQ/hold-queue chain, so
    /// the second reader is not left sharing the first reader's DLQ. An
    /// override set here still takes precedence over it.
    pub fn with_group_id(mut self, group_id: impl Into<String>) -> Self {
        self.group_id = Some(group_id.into());
        self
    }

    /// Returns the explicitly configured consumer group ID, or `None` if the
    /// default (`"{queue}-consumer"`) should be used.
    pub fn group_id(&self) -> Option<&str> {
        self.group_id.as_deref()
    }

    /// Resolves the broker-side consumer group ID for `queue`: the explicit
    /// override if set via [`with_group_id`], else the topology's fan-out group
    /// (`"{queue}-{group}-consumer"`, from
    /// [`TopologyBuilder::for_consumer_group`](crate::TopologyBuilder::for_consumer_group)),
    /// else the default `"{queue}-consumer"`. The autoscaler and broker-side
    /// consumer must resolve the same value — keeping this in one place is the
    /// regression guard for the arch-K-1-style "phantom backlog" footgun.
    ///
    /// [`with_group_id`]: Self::with_group_id
    pub(crate) fn resolved_group_id(&self, queue: &str, fan_out_group: Option<&str>) -> String {
        self.group_id
            .clone()
            .unwrap_or_else(|| super::constants::consumer_group_id_scoped(queue, fan_out_group))
    }

    /// Resolves the broker-side FIFO consumer group ID for `queue`. When an
    /// override is set via [`with_group_id`] the FIFO group is rebased onto it
    /// as `"{group}-fifo"`, so a custom group does not re-collide on the
    /// default `"{queue}-fifo"`. Otherwise it follows the same fan-out-group
    /// fallback as [`resolved_group_id`], as `"{queue}-{group}-fifo"`.
    ///
    /// Like [`resolved_group_id`], this is the single source the FIFO consumer
    /// and the autoscaler both resolve through.
    ///
    /// [`with_group_id`]: Self::with_group_id
    /// [`resolved_group_id`]: Self::resolved_group_id
    pub(crate) fn resolved_fifo_group_id(
        &self,
        queue: &str,
        fan_out_group: Option<&str>,
    ) -> String {
        match self.group_id.as_deref() {
            Some(base) => super::constants::fifo_group_id_from_base(base),
            None => super::constants::consumer_group_id_fifo_scoped(queue, fan_out_group),
        }
    }

    /// Override the rdkafka `auto.offset.reset` policy for this consumer
    /// group. Defaults to [`KafkaAutoOffsetReset::Earliest`] (replay history)
    /// when unset.
    pub fn with_auto_offset_reset(mut self, policy: KafkaAutoOffsetReset) -> Self {
        self.auto_offset_reset = Some(policy);
        self
    }

    /// Returns the explicitly configured `auto.offset.reset` policy, or
    /// `None` if the library default ([`KafkaAutoOffsetReset::Earliest`])
    /// should apply.
    pub fn auto_offset_reset(&self) -> Option<KafkaAutoOffsetReset> {
        self.auto_offset_reset
    }

    /// How often each consumer in the group commits the offsets its handlers
    /// completed. Unset keeps the 500 ms default. Shorthand for
    /// [`with_commit_policy`](Self::with_commit_policy) with
    /// [`CommitPolicy::Interval`]: both setters write the one policy slot,
    /// so the last call wins.
    ///
    /// Completions are tracked in memory and committed at most once per
    /// interval, one commit at a time while the consumer goes on, so a
    /// longer interval trades coordinator requests for a wider replay window
    /// after a crash or a rebalance. The final commit at shutdown is
    /// synchronous whatever the interval. The fenced consumer detector's
    /// threshold grows with the interval, because a rejected position is
    /// re-offered only once per interval.
    ///
    /// Standard groups only. A FIFO group commits on the fixed 500 ms
    /// default and never reads the setting; `register_fifo` refuses a config
    /// that sets one rather than ignore it.
    ///
    /// # Panics
    ///
    /// Panics if `interval` is zero or longer than one hour. The gate adds
    /// the interval to an `Instant`, so the bound keeps every deadline
    /// representable, and an hour is already far past any sane commit
    /// cadence: the interval is the replay window after a crash.
    pub fn with_commit_interval(self, interval: Duration) -> Self {
        self.with_commit_policy(CommitPolicy::Interval(interval))
    }

    /// How each consumer in the group commits the offsets its handlers
    /// completed; see [`CommitPolicy`]. Unset keeps
    /// [`CommitPolicy::Interval`] at its 500 ms default.
    ///
    /// [`CommitPolicy::PerRecord`] commits every completion before the next
    /// record is handed out, and needs one prefetch permit:
    /// `with_prefetch_count(1)`, or concurrent processing off, which clamps
    /// the count to one. `register` refuses a config with more, before
    /// anything is declared or a member spawned. The fenced consumer
    /// detector keeps its 60 s floor under `PerRecord`, because there is no
    /// interval to scale it by.
    ///
    /// Standard groups only: `register_fifo` refuses a config that sets a
    /// policy, as it refuses an interval.
    ///
    /// # Panics
    ///
    /// Panics if the policy is an `Interval` of zero or longer than one
    /// hour, the bound [`with_commit_interval`](Self::with_commit_interval)
    /// applies.
    pub fn with_commit_policy(mut self, policy: CommitPolicy) -> Self {
        validate_commit_policy(policy);
        self.commit_policy = Some(policy);
        self
    }

    /// Test-only seam (see the `test-support` feature): create the group's
    /// concurrent and FIFO members with this `max.poll.interval.ms` instead
    /// of the pinned five minutes, so a test can observe an eviction in
    /// seconds. librdkafka refuses a value below `session.timeout.ms`, which
    /// is pinned at 10 s, so 10 s is the floor.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn with_max_poll_interval_for_test(mut self, interval: Duration) -> Self {
        self.max_poll_interval = Some(interval);
        self
    }

    /// Test-only seam (see the `test-support` feature): judge the rejected
    /// commits of the group's members, concurrent and sequenced, by this
    /// floor instead of the pinned sixty seconds, so a test can watch the
    /// fenced consumer detector fire in seconds. The threshold still grows
    /// with the commit interval above the floor.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn with_commit_fence_floor_for_test(mut self, floor: Duration) -> Self {
        self.fence_floor = Some(floor);
        self
    }

    /// Returns the explicitly configured commit interval, or `None` if the
    /// 500 ms default should apply or the policy is not an interval.
    pub fn commit_interval(&self) -> Option<Duration> {
        match self.commit_policy {
            Some(CommitPolicy::Interval(interval)) => Some(interval),
            _ => None,
        }
    }

    /// Returns the explicitly configured commit policy, or `None` if the
    /// default, [`CommitPolicy::Interval`] at 500 ms, should apply.
    pub fn commit_policy(&self) -> Option<CommitPolicy> {
        self.commit_policy
    }

    /// How the group's members carry out `Retry` and `Defer`; see
    /// [`RetryStrategy`].
    ///
    /// Unset, the topology's ownership decides: an external topology runs in
    /// place, a shove-owned one republishes into the topic. An external
    /// topology refuses `Republish` when a member starts, because the
    /// republish would write into a topic infra owns. `register_fifo`
    /// accepts either: a sequenced consumer always retries in place, so a
    /// later record of the key is never handled before the retried one. For
    /// the direct and supervisor paths the equivalent is
    /// `ConsumerOptions::<Kafka>::with_retry_strategy`.
    pub fn with_retry_strategy(mut self, strategy: RetryStrategy) -> Self {
        self.retry_strategy = Some(strategy);
        self
    }

    /// Returns the explicitly configured retry strategy, or `None` if the
    /// topology's ownership decides.
    pub fn retry_strategy(&self) -> Option<RetryStrategy> {
        self.retry_strategy
    }

    /// librdkafka's `queued.min.messages` for every member: how many messages
    /// per partition a member tries to keep prefetched in its local queue. A
    /// partition whose queue holds that many is not fetched again until
    /// [`with_fetch_queue_backoff_ms`](Self::with_fetch_queue_backoff_ms) has
    /// passed. Unset keeps librdkafka's default, 100000.
    ///
    /// A higher value prefetches further ahead of the handlers and holds more
    /// messages in memory, and a lower one bounds that memory.
    /// [`with_queued_max_messages_kbytes`](Self::with_queued_max_messages_kbytes)
    /// bounds the same queue by size.
    ///
    /// The accepted range is `1..=10000000`. A value outside it is refused
    /// with `ShoveError::Validation` by `register` and `register_fifo`, before
    /// anything is declared or a member spawned. The same setting is available
    /// on `ConsumerOptions::<Kafka>` for the direct and supervisor paths.
    pub fn with_queued_min_messages(mut self, messages: u32) -> Self {
        self.fetch_queue.queued_min_messages = Some(messages);
        self
    }

    /// librdkafka's `queued.max.messages.kbytes` for every member: how many
    /// kilobytes of prefetched messages a member's local queue may hold before
    /// librdkafka stops fetching until
    /// [`with_fetch_queue_backoff_ms`](Self::with_fetch_queue_backoff_ms) has
    /// passed. librdkafka gives it priority over `queued.min.messages`. Unset
    /// keeps librdkafka's default, 65536, about 64 MB.
    ///
    /// The accepted range is `1..=2097151`. A value outside it is refused
    /// with `ShoveError::Validation` by `register` and `register_fifo`, as
    /// [`with_queued_min_messages`](Self::with_queued_min_messages) is. The same
    /// setting is available on `ConsumerOptions::<Kafka>` for the direct and
    /// supervisor paths.
    pub fn with_queued_max_messages_kbytes(mut self, kbytes: u32) -> Self {
        self.fetch_queue.queued_max_messages_kbytes = Some(kbytes);
        self
    }

    /// librdkafka's `fetch.queue.backoff.ms` for every member: how long to
    /// wait before fetching a partition again once its local queue reached
    /// `queued.min.messages` or `queued.max.messages.kbytes`. Unset keeps
    /// 25 ms, which every Kafka consumer shove builds uses, in place of
    /// librdkafka's 1000 ms.
    ///
    /// The wait runs its full length even when the handlers empty the queue
    /// meanwhile. At 1000 ms a consumer that works through a backlog faster
    /// than the queue refills idles for the rest of each second, which caps a
    /// partition at about `queued.min.messages` messages per second. A lower
    /// value refetches sooner and checks a full queue more often. `0` removes
    /// the wait, and can raise CPU use while a queue stays full.
    ///
    /// The accepted range is `0..=300000`. A value outside it is refused with
    /// `ShoveError::Validation` by `register` and `register_fifo`, as
    /// [`with_queued_min_messages`](Self::with_queued_min_messages) is. The same
    /// setting is available on `ConsumerOptions::<Kafka>` for the direct and
    /// supervisor paths.
    pub fn with_fetch_queue_backoff_ms(mut self, ms: u32) -> Self {
        self.fetch_queue.fetch_queue_backoff_ms = Some(ms);
        self
    }

    /// Set the Schema Registry client for this consumer group.
    ///
    /// Every consumer spawned by the group shares the same `Arc<SchemaRegistry>`,
    /// so the in-memory schema cache is shared across the whole group rather than
    /// duplicated per consumer.
    #[cfg(feature = "kafka-schema-registry")]
    pub fn with_schema_registry(mut self, registry: Arc<SchemaRegistry>) -> Self {
        self.schema_registry = Some(registry);
        self
    }

    /// Override the schema-enforcement policy for this consumer group.
    ///
    /// Defaults to [`SchemaEnforcement::Enforce`] (subject mismatches route
    /// messages to the DLQ). Set to [`SchemaEnforcement::Permissive`] to log
    /// and count mismatches without rejecting.
    #[cfg(feature = "kafka-schema-registry")]
    pub fn with_schema_enforcement(mut self, enforcement: SchemaEnforcement) -> Self {
        self.schema_enforcement = enforcement;
        self
    }

    /// Restrict accepted Confluent schema subjects for this consumer group.
    ///
    /// When set, only messages whose registered subject matches one of the
    /// supplied values are accepted; mismatches are handled according to the
    /// configured [`SchemaEnforcement`] policy. When unset (the default), the
    /// subject `"{queue}-value"` is derived at decode time.
    #[cfg(feature = "kafka-schema-registry")]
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
    /// 1024 entries, the wire parser's own cap, the same check
    /// `ConsumerOptions::<Kafka>` and `BatchConsumerOptions::<Kafka>` apply:
    /// the parser never yields such an index, so the requirement could never
    /// match and every protobuf frame would be dead-lettered with nothing at
    /// startup pointing at the cause.
    #[cfg(feature = "kafka-schema-registry")]
    pub fn require_schema_message_index(mut self, index: impl Into<Vec<i32>>) -> Self {
        let index = index.into();
        validate_message_index(&index);
        self.schema_message_index = Some(index);
        self
    }

    pub fn prefetch_count(&self) -> u16 {
        self.prefetch_count
    }

    pub fn min_consumers(&self) -> u16 {
        self.min_consumers
    }

    pub fn max_consumers(&self) -> u16 {
        self.max_consumers
    }

    pub fn max_retries(&self) -> u32 {
        self.max_retries
    }

    /// Returns the explicitly-set per-group handler timeout if any, otherwise
    /// the library default [`DEFAULT_HANDLER_TIMEOUT`].
    ///
    /// **Does not reflect the registry-level default** (set via
    /// [`KafkaConsumerGroupRegistry::with_default_handler_timeout`]).
    /// The registry-level default is resolved at consumer-registration time
    /// and is not visible from this config object.
    pub fn handler_timeout(&self) -> Option<Duration> {
        Some(resolve_handler_timeout(self.handler_timeout, None))
    }

    pub fn concurrent_processing(&self) -> bool {
        self.concurrent_processing
    }

    pub fn max_pending_per_key(&self) -> Option<usize> {
        self.max_pending_per_key
    }
}

// ---------------------------------------------------------------------------
// KafkaConsumerGroup
// ---------------------------------------------------------------------------

pub struct KafkaConsumerGroup {
    pub(crate) queue: String,
    /// The Kafka consumer group ID actually used by broker-side consumers.
    /// Standard consumers: `"{queue}-consumer"`. FIFO consumers: `"{queue}-fifo"`.
    /// A [`with_group_id`] override rebases these to the override and
    /// `"{group}-fifo"` respectively. Stored here so the autoscaler can query
    /// committed offsets under the correct group without re-deriving it.
    ///
    /// [`with_group_id`]: KafkaConsumerGroupConfig::with_group_id
    pub(crate) group_id: String,
    pub(crate) config: KafkaConsumerGroupConfig,
    pub(crate) spawner: Spawner,
    pub(crate) consumers: Vec<(CancellationToken, Arc<AtomicBool>, JoinHandle<()>)>,
    pub(crate) group_token: CancellationToken,
    pub(crate) error_count: Arc<AtomicUsize>,
    /// Panic count incremented by the FIFO spawner wrapper when a shard task
    /// exits with a `JoinError` that is not a cancellation. Drained by
    /// [`KafkaConsumerGroup::shutdown_with_tally`].
    pub(crate) panic_count: Arc<AtomicUsize>,
    /// Handles of consumers removed by `scale_down`. Their tokens are already
    /// cancelled; retained here so the final drain awaits/aborts and tallies
    /// them instead of detaching the task.
    pub(crate) retiring: Vec<JoinHandle<()>>,
    /// Backoff + circuit-breaker state driving [`Self::ensure_min`].
    pub(crate) respawn: RespawnSupervisor,
    /// Cancelled when a member ends before its own shutdown; see
    /// [`RegistryImpl::member_exited`](crate::backend::RegistryImpl::member_exited).
    pub(crate) member_exits: CancellationToken,
}

impl KafkaConsumerGroup {
    pub fn new<T, H>(
        queue: impl Into<String>,
        config: KafkaConsumerGroupConfig,
        client: KafkaClient,
        group_token: CancellationToken,
        handler_factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> Self
    where
        T: Topic + 'static,
        H: MessageHandler<T> + 'static,
    {
        let member_exits = CancellationToken::new();
        let queue_str: String = queue.into();
        let concurrent = config.concurrent_processing;
        // arch-K-8: surface the silent override of prefetch_count when the
        // caller configured >1 but left concurrent_processing=false. Logged
        // once at construction (vs. inside the spawner, which would fire on
        // every scale-up).
        if !concurrent && config.prefetch_count > 1 {
            tracing::warn!(
                queue = %queue_str,
                configured_prefetch_count = config.prefetch_count,
                "prefetch_count > 1 with concurrent_processing=false is being clamped to 1 — \
                 call .with_concurrent_processing(true) to honor the configured value"
            );
        }
        let error_count = Arc::new(AtomicUsize::new(0));
        let ec_for_spawner = error_count.clone();
        let spawner: Spawner = Arc::new(move |options: ConsumerOptions| {
            let handler = handler_factory();
            let consumer = KafkaConsumer::new(client.clone());
            let options = if concurrent {
                options
            } else {
                ConsumerOptions {
                    prefetch_count: 1,
                    ..options
                }
            };
            let ec = ec_for_spawner.clone();
            let ctx = ctx.clone();

            tokio::spawn(async move {
                let result = consumer.run_declared::<T, H>(handler, ctx, options).await;
                if let Err(e) = result {
                    count_one(&ec);
                    tracing::error!("consumer task exited with error: {e}");
                }
            })
        });

        // arch-K-1 follow-up: honor the per-group `with_group_id` override here
        // so the autoscaler queries committed offsets under the same group the
        // broker-side consumer actually joined. Falling back to the topology's
        // fan-out group and then to `"{queue}-consumer"` keeps existing callers
        // unchanged.
        let group_id = config.resolved_group_id(&queue_str, T::topology().consumer_group());
        Self {
            queue: queue_str,
            group_id,
            consumers: Vec::with_capacity(config.max_consumers as usize),
            config,
            spawner,
            group_token,
            error_count,
            panic_count: Arc::new(AtomicUsize::new(0)),
            retiring: Vec::new(),
            member_exits,
            respawn: RespawnSupervisor::default(),
        }
    }

    /// Construct a FIFO consumer group for a [`SequencedTopic`].
    ///
    /// FIFO replica count is fixed at 1 — Kafka uses partition-level ordering,
    /// so a single consumer task is sufficient.
    ///
    /// The group's task holds an abort guard on the shard task, so aborting
    /// the group's task at a drain timeout aborts the shard and the handler
    /// call it is awaiting. A handler still running when the abort reaches the
    /// shard is dropped with it, and its record stays uncommitted and is
    /// redelivered.
    pub fn new_fifo<T, H>(
        queue: impl Into<String>,
        client: KafkaClient,
        mut config: KafkaConsumerGroupConfig,
        group_token: CancellationToken,
        handler_factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> Self
    where
        T: SequencedTopic + 'static,
        H: MessageHandler<T> + 'static,
    {
        let member_exits = CancellationToken::new();
        let error_count = Arc::new(AtomicUsize::new(0));
        let panic_count = Arc::new(AtomicUsize::new(0));
        let ec_for_spawner = error_count.clone();
        let pc_for_spawner = panic_count.clone();

        // FIFO replica count is fixed at 1 — FIFO concurrency is per-shard, not per-replica.
        config.min_consumers = 1;
        config.max_consumers = 1;

        let exits_for_spawner = member_exits.clone();
        let spawner: Spawner = Arc::new(move |options: ConsumerOptions| {
            let handler = handler_factory();
            let consumer = KafkaConsumer::new(client.clone());
            let ec = ec_for_spawner.clone();
            let pc = pc_for_spawner.clone();
            let exits = exits_for_spawner.clone();
            let ctx = ctx.clone();
            tokio::spawn(async move {
                let shutdown = options.shutdown.clone();
                // `spawn_fifo_shards` is sync for Kafka — no `.await` needed.
                let handles = match consumer.spawn_fifo_shards::<T, H>(handler, ctx, options) {
                    Ok(h) => h,
                    Err(e) => {
                        count_one(&ec);
                        tracing::error!("FIFO registration failed: {e}");
                        return;
                    }
                };
                join_shards(handles, &shutdown, &exits, |res| match res {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        count_one(&ec);
                        tracing::error!("sequenced shard exited with error: {e}");
                    }
                    Err(e) if e.is_cancelled() => {}
                    Err(e) => {
                        count_one(&pc);
                        tracing::error!("sequenced shard panicked: {e}");
                    }
                })
                .await;
            })
        });

        let queue_str: String = queue.into();
        // Honor the per-group `with_group_id` override on the FIFO path too, so
        // the autoscaler queries committed offsets under the same `{group}-fifo`
        // the broker-side FIFO consumer joins. Both resolve through
        // `fifo_group_id_from_base` — same arch-K-1 guard as the standard path.
        let group_id = config.resolved_fifo_group_id(&queue_str, T::topology().consumer_group());
        Self {
            queue: queue_str,
            group_id,
            consumers: Vec::with_capacity(1),
            config,
            spawner,
            group_token,
            error_count,
            panic_count,
            retiring: Vec::new(),
            member_exits,
            respawn: RespawnSupervisor::default(),
        }
    }

    /// Spawn `min_consumers` consumers.
    pub fn start(&mut self) {
        let target = self.config.min_consumers as usize;
        info!(
            group = %self.queue,
            queue = %self.queue,
            initial_consumers = target,
            "starting consumer group"
        );
        for _ in 0..target {
            self.spawn_one();
        }
    }

    /// Removes finished handles from the active and retiring lists so
    /// capacity gates and the idle-pick operate on live members only. A
    /// consumer that exited with a non-retryable error (or exhausted its
    /// reconnect budget) would otherwise occupy a slot forever: `scale_up`
    /// would refuse at "max capacity" with zero consumers running, and
    /// `scale_down` could "cancel" an already-dead member while live ones
    /// keep working. Panics of pruned handles are harvested into
    /// `panic_count` so the shutdown tally stays accurate.
    fn prune_finished(&mut self) {
        let panic_count = &self.panic_count;
        let queue = &self.queue;
        self.consumers
            .retain_mut(|(_, _, handle)| !harvest_if_finished(handle, panic_count, queue));
        self.retiring
            .retain_mut(|handle| !harvest_if_finished(handle, panic_count, queue));
    }

    /// Spawn one additional consumer. Returns false at max capacity.
    pub fn scale_up(&mut self) -> bool {
        self.prune_finished();
        if self.consumers.len() >= self.config.max_consumers as usize {
            debug!(group = %self.queue, max = self.config.max_consumers, "scale_up rejected: at max capacity");
            return false;
        }
        self.spawn_one();
        info!(
            group = %self.queue,
            consumers = self.consumers.len(),
            "scaled up: spawned new consumer"
        );
        true
    }

    /// Cancel an idle consumer. Returns false at min capacity or all busy.
    pub fn scale_down(&mut self) -> bool {
        self.prune_finished();
        if self.consumers.len() <= self.config.min_consumers as usize {
            debug!(group = %self.queue, min = self.config.min_consumers, "scale_down rejected: at min capacity");
            return false;
        }

        let idle_index = self
            .consumers
            .iter()
            .rposition(|(_, processing, _)| !processing.load(Ordering::Relaxed));

        let Some(index) = idle_index else {
            warn!(group = %self.queue, "scale_down rejected: all consumers are busy");
            return false;
        };

        let (token, _, handle) = self.consumers.swap_remove(index);
        token.cancel();
        self.retiring.push(handle);

        info!(
            group = %self.queue,
            consumers = self.consumers.len(),
            "scaled down: cancelled an idle consumer"
        );
        true
    }

    /// Number of consumer tasks that are actually alive. Counts (rather than
    /// relying on prior pruning) because the autoscaler reads this through
    /// immutable registry access — it must be truthful with `&self`.
    pub fn active_consumers(&self) -> usize {
        self.consumers
            .iter()
            .filter(|(_, _, handle)| !handle.is_finished())
            .count()
    }

    /// Top the group back up to `min_consumers`, respecting the respawn
    /// backoff and circuit-breaker. Driven by the autoscaler tick; returns how
    /// many members were spawned.
    pub(crate) fn ensure_min(&mut self) -> usize {
        // Never respawn into a group that is shutting down: the autoscaler can
        // still tick between cancellation and the final drain, and a member
        // spawned there would be born cancelled.
        if self.group_token.is_cancelled() {
            return 0;
        }
        self.prune_finished();
        let live = self.active_consumers();
        let min = self.config.min_consumers as usize;
        let Some(round) = self.respawn.plan(live, min, &self.queue) else {
            return 0;
        };
        for _ in 0..round.count {
            self.spawn_one();
        }
        self.respawn.commit(live, round);
        info!(
            group = %self.queue,
            spawned = round.count,
            live_before = live,
            min,
            probe = round.probe,
            "respawned consumers to restore min capacity"
        );
        round.count
    }

    #[cfg(test)]
    pub(crate) fn retiring_is_empty(&self) -> bool {
        self.retiring.is_empty()
    }

    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// The Kafka consumer group ID used by this group's broker-side consumers.
    ///
    /// Standard consumers return `"{queue}-consumer"` (or the override supplied
    /// via [`KafkaConsumerGroupConfig::with_group_id`]); FIFO consumers return
    /// `"{queue}-fifo"` (or `"{group}-fifo"` under an override). The autoscaler
    /// uses this to query committed offsets under the correct group — never
    /// re-derive it from the queue name.
    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    pub fn config(&self) -> &KafkaConsumerGroupConfig {
        &self.config
    }

    pub async fn shutdown(&mut self) {
        let _ = self.shutdown_with_tally().await;
    }

    pub(crate) async fn shutdown_with_tally(&mut self) -> ShutdownTally {
        let mut tally = ShutdownTally::default();
        self.drain_into(&mut tally).await;
        debug!(
            group = %self.queue,
            errors = tally.errors,
            panics = tally.panics,
            "consumer group shutdown complete"
        );
        tally
    }

    /// Cancel the group token and await every consumer handle, accumulating
    /// errors and panics into the caller-owned `tally`.
    ///
    /// Error and panic counts are snapshotted at the start and again after all
    /// awaits complete. Both the active-consumer and retiring drain loops sit
    /// between the two snapshots, preserving cancel-safety across both. The
    /// consumer list is drained via `pop()` so dropped futures leave unawaited
    /// handles in place for a subsequent escalation via
    /// [`Self::abort_remaining_into`].
    pub(crate) async fn drain_into(&mut self, tally: &mut ShutdownTally) {
        info!(
            group = %self.queue,
            // Deliberately the raw slot count (not active_consumers): this is
            // how many handles the drain below will await, live or not.
            consumers = self.consumers.len(),
            "shutting down consumer group"
        );
        self.group_token.cancel();

        self.take_counts_into(tally);

        while let Some((_token, _processing, handle)) = self.consumers.pop() {
            let _abort_guard = AbortOnDrop(handle.abort_handle());
            match handle.await {
                Ok(()) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => {
                    tracing::error!(error = %e, group = %self.queue, "consumer task panicked");
                    tally.panics = tally.panics.saturating_add(1);
                }
            }
        }

        while let Some(handle) = self.retiring.pop() {
            let _abort_guard = AbortOnDrop(handle.abort_handle());
            match handle.await {
                Ok(()) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => {
                    tracing::error!(error = %e, group = %self.queue, "retired consumer task panicked");
                    tally.panics = tally.panics.saturating_add(1);
                }
            }
        }

        self.take_counts_into(tally);
    }

    /// Moves the counts the group's tasks recorded into `tally`, saturating
    /// at the top.
    fn take_counts_into(&self, tally: &mut ShutdownTally) {
        tally.errors = tally
            .errors
            .saturating_add(self.error_count.swap(0, Ordering::Relaxed));
        tally.panics = tally
            .panics
            .saturating_add(self.panic_count.swap(0, Ordering::Relaxed));
    }

    /// Abort surviving consumer handles after a drain timeout, accumulating
    /// any results into `tally`.
    pub(crate) async fn abort_remaining_into(&mut self, tally: &mut ShutdownTally) {
        self.group_token.cancel();
        for (_token, _processing, handle) in &self.consumers {
            handle.abort();
        }
        for handle in &self.retiring {
            handle.abort();
        }
        while let Some((_token, _processing, handle)) = self.consumers.pop() {
            match handle.await {
                Ok(()) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => {
                    tracing::error!(
                        error = %e,
                        group = %self.queue,
                        "consumer task panicked during abort escalation"
                    );
                    tally.panics = tally.panics.saturating_add(1);
                }
            }
        }
        while let Some(handle) = self.retiring.pop() {
            match handle.await {
                Ok(()) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => {
                    tracing::error!(error = %e, group = %self.queue, "retired consumer task panicked");
                    tally.panics = tally.panics.saturating_add(1);
                }
            }
        }
        self.take_counts_into(tally);
    }

    fn spawn_one(&mut self) {
        let child_token = self.group_token.child_token();
        let processing = Arc::new(AtomicBool::new(false));
        let mut options = ConsumerOptions::defaults_with_shutdown(child_token.clone());
        options.max_retries = self.config.max_retries;
        options.prefetch_count = self.config.prefetch_count;
        options.processing = processing.clone();
        options.handler_timeout = Some(resolve_handler_timeout(self.config.handler_timeout, None));
        options.handler_timeout_outcome = self.config.handler_timeout_outcome.clone();
        if let Some(limit) = self.config.max_pending_per_key {
            options.max_pending_per_key = Some(limit);
        }
        options.max_message_size = self.config.max_message_size;
        options.consumer_group = Some(Arc::from(self.queue.as_str()));
        if let Some(ref gid) = self.config.group_id {
            options.kafka_group_id = Some(Arc::from(gid.as_str()));
        }
        options.kafka_auto_offset_reset = self.config.auto_offset_reset;
        options.kafka_commit_policy = self.config.commit_policy;
        options.kafka_fetch_queue = self.config.fetch_queue;
        options.retry_strategy = self.config.retry_strategy;
        #[cfg(feature = "test-support")]
        {
            options.kafka_max_poll_interval = self.config.max_poll_interval;
            options.kafka_fence_floor = self.config.fence_floor;
        }
        #[cfg(feature = "kafka-schema-registry")]
        {
            options.schema_registry = self.config.schema_registry.clone();
            options.schema_enforcement = self.config.schema_enforcement;
            options.schema_accepted_subjects = self.config.schema_accepted_subjects.clone();
            options.schema_message_index = self.config.schema_message_index.clone();
        }
        let handle = watch_member((self.spawner)(options), &child_token, &self.member_exits);
        // Raw vec position of the new entry, not a liveness count.
        let consumer_index = self.consumers.len();
        self.consumers.push((child_token, processing, handle));
        debug!(group = %self.queue, consumer_index, "spawned consumer");
    }
}

// ---------------------------------------------------------------------------
// KafkaConsumerGroupRegistry
// ---------------------------------------------------------------------------

pub struct KafkaConsumerGroupRegistry {
    pub(crate) groups: HashMap<String, KafkaConsumerGroup>,
    client: Option<KafkaClient>,
    pub(super) default_handler_timeout: Option<Duration>,
    /// Replication factor applied to topics created by declaration (main + DLQ)
    /// declared via `register` / `register_fifo`. `None` keeps the topology
    /// declarer default (`1`) — suitable for single-broker dev clusters.
    /// Production clusters must set this via
    /// [`with_default_replication_factor`].
    ///
    /// [`with_default_replication_factor`]: Self::with_default_replication_factor
    default_replication_factor: Option<i32>,
}

impl KafkaConsumerGroupRegistry {
    /// Each group's token that a member ending before its shutdown cancels.
    pub(crate) fn member_exit_tokens(&self) -> Vec<CancellationToken> {
        self.groups
            .values()
            .map(|group| group.member_exits.clone())
            .collect()
    }

    pub fn new(client: KafkaClient) -> Self {
        Self {
            groups: HashMap::new(),
            client: Some(client),
            default_handler_timeout: None,
            default_replication_factor: None,
        }
    }

    /// Create a registry from a pre-populated map of groups (for testing).
    #[cfg(test)]
    pub(crate) fn from_groups(groups: HashMap<String, KafkaConsumerGroup>) -> Self {
        Self {
            groups,
            client: None,
            default_handler_timeout: None,
            default_replication_factor: None,
        }
    }

    /// Set the registry-level default handler timeout. Applies to every
    /// group whose `KafkaConsumerGroupConfig` did not explicitly call
    /// `with_handler_timeout`. Per-group explicit settings always win.
    pub fn with_default_handler_timeout(mut self, timeout: Duration) -> Self {
        assert!(
            !timeout.is_zero(),
            "default_handler_timeout must be positive"
        );
        self.default_handler_timeout = Some(timeout);
        self
    }

    /// Replication factor applied to topics created by declaration when groups
    /// register. Defaults to `1` (single-broker dev) when unset — production
    /// clusters should call this with `≥ 3` (or whatever the cluster's
    /// quorum sizing demands) or pre-create topics out-of-band via
    /// Terraform / MSK console. `create_topic` is idempotent and will not
    /// alter the replication of an already-existing topic.
    ///
    /// # Panics
    ///
    /// Panics if `n < 1`.
    pub fn with_default_replication_factor(mut self, n: i32) -> Self {
        assert!(n >= 1, "default_replication_factor must be >= 1 (got {n})");
        self.default_replication_factor = Some(n);
        self
    }

    /// Return the client's shutdown token.
    ///
    /// Used by `RegistryImpl::cancellation_token` and `run_until_timeout`
    /// to coordinate graceful shutdown with the broker's lifecycle.
    pub(crate) fn client_shutdown_token(&self) -> CancellationToken {
        self.client
            .as_ref()
            .map(|c| c.shutdown_token())
            .unwrap_or_default()
    }

    pub async fn register<T, H>(
        &mut self,
        config: KafkaConsumerGroupConfig,
        handler_factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> Result<()>
    where
        T: Topic + 'static,
        H: MessageHandler<T> + 'static,
    {
        let mut config = config;
        config.handler_timeout = HandlerTimeoutConfig::Set(resolve_handler_timeout(
            config.handler_timeout,
            self.default_handler_timeout,
        ));

        let topology = T::topology();
        let name = topology.queue().to_string();
        // Fail fast on a strategy the topology refuses, before anything is
        // declared or a member spawned: `spawn_one` copies the strategy into
        // every member's options, and each member would otherwise refuse it
        // inside `run`, after registration had reported success.
        resolve_retry_strategy(
            topology,
            config.retry_strategy,
            &name,
            "KafkaConsumerGroupRegistry::register",
        )?;
        // The same fail-fast point for the one constraint a per-record
        // policy has: `KafkaConsumerGroup::new` clamps the count to one when
        // concurrent processing is off, so only the concurrent case can
        // carry more than one permit into a member.
        if config.commit_policy == Some(CommitPolicy::PerRecord) && config.concurrent_processing {
            check_per_record_prefetch(
                config.prefetch_count,
                &name,
                "KafkaConsumerGroupRegistry::register",
            )?;
        }
        config.fetch_queue.validate(&name)?;

        if self.groups.contains_key(&name) {
            metrics::record_backend_error(
                metrics::BackendLabel::Kafka,
                metrics::BackendErrorKind::Topology,
            );
            return Err(ShoveError::Topology(format!(
                "consumer group '{name}' is already registered"
            )));
        }

        let client = self.client.as_ref().ok_or_else(|| {
            ShoveError::Topology("registry has no client (test-only registry)".into())
        })?;

        super::startup::refuse_auto_created_external_dlq(
            topology,
            client.producer_creates_topics(),
        )?;

        let mut declarer = KafkaTopologyDeclarer::new(client.clone())
            .with_min_partitions(i32::from(config.max_consumers))
            .with_group_offset_reset(config.auto_offset_reset());
        if let Some(rf) = self.default_replication_factor {
            declarer = declarer.with_replication_factor(rf);
        }
        declarer.declare(topology).await?;

        info!(group = %name, "registering consumer group");
        let group_token = client.shutdown_token().child_token();
        let group = KafkaConsumerGroup::new::<T, H>(
            name.clone(),
            config,
            client.clone(),
            group_token,
            handler_factory,
            ctx,
        );
        self.groups.insert(name, group);
        Ok(())
    }

    /// Register a new FIFO consumer group for a [`SequencedTopic`].
    ///
    /// Declares the topology for `T` before creating the group. The group is
    /// **not** started — call [`start_all`] separately.
    ///
    /// Rejects configs with `concurrent_processing(true)`: Kafka's FIFO
    /// consumer is a single task handling one message at a time, which is
    /// what makes per-key ordering hold (every message for a key lands in
    /// the same partition). Concurrent dispatch cannot be honoured here
    /// without breaking that, so the flag is refused at registration rather
    /// than silently discarded.
    ///
    /// [`start_all`]: Self::start_all
    pub async fn register_fifo<T, H>(
        &mut self,
        config: KafkaConsumerGroupConfig,
        handler_factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> Result<()>
    where
        T: SequencedTopic + 'static,
        H: MessageHandler<T> + 'static,
    {
        if config.concurrent_processing() {
            return Err(reject_fifo_concurrency(T::topology().queue()));
        }
        if config.commit_policy().is_some() {
            return Err(reject_fifo_commit_policy(T::topology().queue()));
        }

        let mut config = config;
        config.handler_timeout = HandlerTimeoutConfig::Set(resolve_handler_timeout(
            config.handler_timeout,
            self.default_handler_timeout,
        ));

        let topology = T::topology();
        let name = topology.queue().to_string();
        config.fetch_queue.validate(&name)?;

        if self.groups.contains_key(&name) {
            return Err(ShoveError::Topology(format!(
                "consumer group '{name}' is already registered"
            )));
        }

        let client = self.client.as_ref().ok_or_else(|| {
            ShoveError::Topology("registry has no client (test-only registry)".into())
        })?;

        let mut declarer = KafkaTopologyDeclarer::new(client.clone()).with_min_partitions(1);
        if let Some(rf) = self.default_replication_factor {
            declarer = declarer.with_replication_factor(rf);
        }
        declarer.declare(topology).await?;

        info!(group = %name, "registering FIFO consumer group");
        let group_token = client.shutdown_token().child_token();
        let group = KafkaConsumerGroup::new_fifo::<T, H>(
            name.clone(),
            client.clone(),
            config,
            group_token,
            handler_factory,
            ctx,
        );
        self.groups.insert(name, group);
        Ok(())
    }

    pub fn start_all(&mut self) {
        info!(count = self.groups.len(), "starting all consumer groups");
        for group in self.groups.values_mut() {
            group.start();
        }
    }

    pub fn groups(&self) -> &HashMap<String, KafkaConsumerGroup> {
        &self.groups
    }

    pub fn groups_mut(&mut self) -> &mut HashMap<String, KafkaConsumerGroup> {
        &mut self.groups
    }

    pub async fn shutdown_all(&mut self) {
        let _ = self.shutdown_all_with_tally().await;
    }

    pub(crate) async fn shutdown_all_with_tally(&mut self) -> ShutdownTally {
        let mut tally = ShutdownTally::default();
        self.drain_all_into(&mut tally).await;
        tally
    }

    /// Drain every consumer group, accumulating errors/panics into `tally`.
    pub(crate) async fn drain_all_into(&mut self, tally: &mut ShutdownTally) {
        info!(
            count = self.groups.len(),
            "shutting down all consumer groups"
        );
        for group in self.groups.values_mut() {
            group.drain_into(tally).await;
        }
        debug!(
            errors = tally.errors,
            panics = tally.panics,
            "all consumer groups shut down"
        );
    }

    /// Abort surviving consumers across every group after a drain timeout.
    pub(crate) async fn abort_all_remaining_into(&mut self, tally: &mut ShutdownTally) {
        for group in self.groups.values_mut() {
            group.abort_remaining_into(tally).await;
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::DEFAULT_HANDLER_TIMEOUT;
    use crate::supervision::{
        RESPAWN_BACKOFF_MAX, RESPAWN_CIRCUIT_COOLDOWN, RESPAWN_CIRCUIT_LIMIT,
    };

    fn test_group(config: KafkaConsumerGroupConfig) -> KafkaConsumerGroup {
        let spawner: Spawner = Arc::new(|options: ConsumerOptions| {
            tokio::spawn(async move {
                options.shutdown.cancelled().await;
            })
        });
        test_group_with_spawner(config, spawner)
    }

    fn test_group_with_spawner(
        config: KafkaConsumerGroupConfig,
        spawner: Spawner,
    ) -> KafkaConsumerGroup {
        KafkaConsumerGroup {
            queue: "test-queue".into(),
            group_id: "test-queue-consumer".into(),
            consumers: Vec::with_capacity(config.max_consumers as usize),
            config,
            spawner,
            group_token: CancellationToken::new(),
            error_count: Arc::new(AtomicUsize::new(0)),
            panic_count: Arc::new(AtomicUsize::new(0)),
            retiring: Vec::new(),
            member_exits: CancellationToken::new(),
            respawn: RespawnSupervisor::default(),
        }
    }

    /// Spawner whose first task exits immediately (a "dead" consumer) and
    /// whose subsequent tasks stay alive until their shutdown token fires.
    fn first_dies_spawner() -> Spawner {
        let calls = Arc::new(AtomicUsize::new(0));
        Arc::new(move |options: ConsumerOptions| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                if n > 0 {
                    options.shutdown.cancelled().await;
                }
            })
        })
    }

    /// Polls until the group's consumer at `index` has finished (bounded).
    async fn wait_finished(group: &KafkaConsumerGroup, index: usize) {
        for _ in 0..200 {
            if group.consumers[index].2.is_finished() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("consumer task {index} did not finish within the wait budget");
    }

    fn default_config() -> KafkaConsumerGroupConfig {
        KafkaConsumerGroupConfig::new(1..=4)
    }

    // -- start --

    #[test]
    fn start_spawns_min_consumers() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(KafkaConsumerGroupConfig::new(3..=5));
            group.start();
            assert_eq!(group.active_consumers(), 3);
            group.shutdown().await;
        });
    }

    #[test]
    fn start_with_zero_min_spawns_nothing() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(KafkaConsumerGroupConfig::new(0..=4));
            group.start();
            assert_eq!(group.active_consumers(), 0);
            group.shutdown().await;
        });
    }

    // -- scale_up --

    #[test]
    fn scale_up_adds_one_consumer() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(default_config());
            group.start();
            assert_eq!(group.active_consumers(), 1);
            assert!(group.scale_up());
            assert_eq!(group.active_consumers(), 2);
            group.shutdown().await;
        });
    }

    #[test]
    fn scale_up_rejected_at_max() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(KafkaConsumerGroupConfig::new(2..=2));
            group.start();
            assert!(!group.scale_up());
            assert_eq!(group.active_consumers(), 2);
            group.shutdown().await;
        });
    }

    // -- scale_down --

    #[test]
    fn scale_down_removes_one_consumer() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(default_config());
            group.start();
            group.scale_up();
            assert_eq!(group.active_consumers(), 2);
            assert!(group.scale_down());
            assert_eq!(group.active_consumers(), 1);
            group.shutdown().await;
        });
    }

    #[test]
    fn scale_down_rejected_at_min() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(default_config());
            group.start();
            assert!(!group.scale_down());
            assert_eq!(group.active_consumers(), 1);
            group.shutdown().await;
        });
    }

    #[test]
    fn scale_down_skips_busy_consumers() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(KafkaConsumerGroupConfig::new(0..=3));
            group.scale_up();
            group.scale_up();
            group.scale_up();

            for (_, processing, _) in &group.consumers {
                processing.store(true, Ordering::Release);
            }

            assert!(!group.scale_down());
            assert_eq!(group.active_consumers(), 3);
            group.shutdown().await;
        });
    }

    #[test]
    fn scale_down_cancels_token() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut group = test_group(KafkaConsumerGroupConfig::new(0..=2));
            group.scale_up();
            group.scale_up();

            let doomed_token = group.consumers[1].0.clone();
            assert!(!doomed_token.is_cancelled());

            group.scale_down();
            assert!(doomed_token.is_cancelled());
            group.shutdown().await;
        });
    }

    // -- liveness accounting --

    #[tokio::test]
    async fn dead_consumer_is_not_counted_as_active() {
        let spawner: Spawner = Arc::new(|_options: ConsumerOptions| tokio::spawn(async {}));
        let mut group = test_group_with_spawner(KafkaConsumerGroupConfig::new(1..=4), spawner);
        group.start();
        wait_finished(&group, 0).await;
        assert_eq!(
            group.active_consumers(),
            0,
            "a finished consumer task must not be reported as active"
        );
        group.shutdown().await;
    }

    #[tokio::test]
    async fn scale_up_replaces_dead_consumer_at_max_capacity() {
        let mut group =
            test_group_with_spawner(KafkaConsumerGroupConfig::new(0..=1), first_dies_spawner());
        assert!(group.scale_up());
        wait_finished(&group, 0).await;
        assert_eq!(group.active_consumers(), 0);

        // len == max, but the only member is dead: pruning must free the slot.
        assert!(
            group.scale_up(),
            "scale_up must not refuse at max capacity when the slot holder is dead"
        );
        assert_eq!(group.active_consumers(), 1);
        group.shutdown().await;
    }

    #[tokio::test]
    async fn scale_down_prunes_dead_member_instead_of_cancelling_live_one() {
        let mut group =
            test_group_with_spawner(KafkaConsumerGroupConfig::new(1..=2), first_dies_spawner());
        assert!(group.scale_up()); // dies immediately
        assert!(group.scale_up()); // stays alive
        wait_finished(&group, 0).await;

        let live_token = group.consumers[1].0.clone();
        // min+1 slots, one dead: pruning brings the live count to min, so the
        // scale-down is rejected and no live member is cancelled.
        assert!(!group.scale_down());
        assert!(
            !live_token.is_cancelled(),
            "the live member must not be cancelled while a dead one occupied a slot"
        );
        assert_eq!(group.active_consumers(), 1);
        assert!(group.retiring_is_empty());
        group.shutdown().await;
    }

    #[tokio::test]
    async fn pruned_panicked_consumer_still_lands_in_shutdown_tally() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let spawner: Spawner = Arc::new(move |options: ConsumerOptions| {
            let n = c.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                if n == 0 {
                    panic!("consumer blew up");
                }
                options.shutdown.cancelled().await;
            })
        });
        let mut group = test_group_with_spawner(KafkaConsumerGroupConfig::new(0..=2), spawner);
        assert!(group.scale_up()); // panics immediately
        wait_finished(&group, 0).await;
        assert!(group.scale_up()); // prunes (and harvests) the panicked handle

        let tally = group.shutdown_with_tally().await;
        assert_eq!(
            tally.panics, 1,
            "a panic harvested at prune time must still reach the shutdown tally"
        );
    }

    // -- shutdown --

    #[tokio::test]
    async fn shutdown_cancels_group_token() {
        let mut group = test_group(default_config());
        let group_token = group.group_token.clone();
        group.start();
        group.scale_up();

        assert!(!group_token.is_cancelled());
        group.shutdown().await;
        assert!(group_token.is_cancelled());
        assert_eq!(group.active_consumers(), 0);
    }

    fn hanging_test_group(config: KafkaConsumerGroupConfig) -> KafkaConsumerGroup {
        let mut group = test_group(config);
        group.spawner = Arc::new(|_options: ConsumerOptions| {
            tokio::spawn(async {
                std::future::pending::<()>().await;
            })
        });
        group
    }

    #[tokio::test]
    async fn scale_down_handle_is_drained_not_detached() {
        // A scaled-down consumer that hangs must still be aborted and counted,
        // not silently detached. Use a hanging spawner so the retiring handle
        // would leak under the old drop-the-handle behaviour.
        let mut group = hanging_test_group(KafkaConsumerGroupConfig::new(1..=3));
        group.start();
        group.scale_up();
        group.scale_up();
        assert_eq!(group.active_consumers(), 3);
        // Force scale_down of an idle (hanging-but-not-processing) consumer.
        assert!(group.scale_down());
        assert_eq!(group.active_consumers(), 2);

        let mut tally = ShutdownTally::default();
        let _ = tokio::time::timeout(Duration::from_millis(50), group.drain_into(&mut tally)).await;
        group.abort_remaining_into(&mut tally).await;
        // All handles, including the retired one, are now resolved.
        assert_eq!(group.active_consumers(), 0);
        assert!(group.retiring_is_empty());
        assert_eq!(tally.panics, 0, "no spurious panics from cancelled handles");
    }

    #[tokio::test]
    async fn drain_into_timeout_preserves_atomics_in_tally() {
        let mut group = hanging_test_group(KafkaConsumerGroupConfig::new(2..=2));
        group.start();
        assert_eq!(group.active_consumers(), 2);

        group.error_count.store(7, Ordering::Relaxed);
        group.panic_count.store(2, Ordering::Relaxed);

        let mut tally = ShutdownTally::default();
        let result =
            tokio::time::timeout(Duration::from_millis(50), group.drain_into(&mut tally)).await;
        assert!(result.is_err(), "drain must time out on hanging consumers");

        assert_eq!(tally.errors, 7);
        assert_eq!(tally.panics, 2);
    }

    #[tokio::test]
    async fn abort_remaining_into_kills_hanging_consumers_and_keeps_tally() {
        let mut group = hanging_test_group(KafkaConsumerGroupConfig::new(2..=2));
        group.start();

        group.error_count.store(5, Ordering::Relaxed);
        group.panic_count.store(1, Ordering::Relaxed);

        let mut tally = ShutdownTally::default();
        let _ = tokio::time::timeout(Duration::from_millis(50), group.drain_into(&mut tally)).await;
        group.abort_remaining_into(&mut tally).await;

        assert_eq!(group.active_consumers(), 0);
        assert_eq!(tally.errors, 5);
        assert_eq!(tally.panics, 1);
    }

    // -- tally arithmetic --

    /// Polls until `handle` has finished (bounded).
    async fn wait_handle_finished(handle: &JoinHandle<()>) {
        for _ in 0..200 {
            if handle.is_finished() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("task did not finish within the wait budget");
    }

    /// A group whose one member and one retired member have both panicked.
    async fn group_of_panicked_members() -> KafkaConsumerGroup {
        let spawner: Spawner = Arc::new(|_options: ConsumerOptions| {
            tokio::spawn(async { panic!("consumer blew up") })
        });
        let mut group = test_group_with_spawner(KafkaConsumerGroupConfig::new(1..=1), spawner);
        group.start();
        group
            .retiring
            .push(tokio::spawn(async { panic!("retired consumer blew up") }));
        wait_handle_finished(&group.consumers[0].2).await;
        wait_handle_finished(&group.retiring[0]).await;
        group
    }

    #[tokio::test]
    async fn a_harvested_panic_leaves_a_full_counter_full() {
        let counter = AtomicUsize::new(usize::MAX);
        let mut handle: JoinHandle<()> = tokio::spawn(async { panic!("consumer blew up") });
        wait_handle_finished(&handle).await;

        assert!(harvest_if_finished(&mut handle, &counter, "test-queue"));
        assert_eq!(counter.load(Ordering::Relaxed), usize::MAX);
    }

    #[tokio::test]
    async fn a_drain_leaves_a_full_tally_full() {
        let mut group = test_group(KafkaConsumerGroupConfig::new(0..=1));
        group.error_count.store(usize::MAX, Ordering::Relaxed);
        group.panic_count.store(usize::MAX, Ordering::Relaxed);

        let mut tally = ShutdownTally {
            errors: 1,
            panics: 1,
        };
        group.drain_into(&mut tally).await;

        assert_eq!((tally.errors, tally.panics), (usize::MAX, usize::MAX));
    }

    #[tokio::test]
    async fn an_abort_leaves_a_full_tally_full() {
        let mut group = test_group(KafkaConsumerGroupConfig::new(0..=1));
        group.error_count.store(usize::MAX, Ordering::Relaxed);
        group.panic_count.store(usize::MAX, Ordering::Relaxed);

        let mut tally = ShutdownTally {
            errors: 1,
            panics: 1,
        };
        group.abort_remaining_into(&mut tally).await;

        assert_eq!((tally.errors, tally.panics), (usize::MAX, usize::MAX));
    }

    #[tokio::test]
    async fn joined_panics_leave_a_full_tally_full() {
        let mut drained = group_of_panicked_members().await;
        let mut tally = ShutdownTally {
            errors: 0,
            panics: usize::MAX,
        };
        drained.drain_into(&mut tally).await;
        assert_eq!(tally.panics, usize::MAX);

        let mut aborted = group_of_panicked_members().await;
        let mut tally = ShutdownTally {
            errors: 0,
            panics: usize::MAX,
        };
        aborted.abort_remaining_into(&mut tally).await;
        assert_eq!(tally.panics, usize::MAX);
    }

    // -- accessors --

    #[test]
    fn queue_returns_configured_queue() {
        let group = test_group(default_config());
        assert_eq!(group.queue(), "test-queue");
    }

    #[test]
    fn config_returns_reference() {
        let group = test_group(
            KafkaConsumerGroupConfig::new(2..=8)
                .with_prefetch_count(5)
                .with_max_retries(3)
                .with_handler_timeout(Duration::from_secs(30)),
        );
        let config = group.config();
        assert_eq!(config.min_consumers(), 2);
        assert_eq!(config.max_consumers(), 8);
        assert_eq!(config.prefetch_count(), 5);
        assert_eq!(config.max_retries(), 3);
        assert_eq!(config.handler_timeout(), Some(Duration::from_secs(30)));
    }

    // -- config validation --

    #[test]
    #[should_panic]
    #[allow(clippy::reversed_empty_ranges)]
    fn new_panics_if_min_greater_than_max() {
        let _ = KafkaConsumerGroupConfig::new(5..=2);
    }

    // -- handler timeout tri-state --

    #[test]
    fn inherit_config_uses_library_default_with_no_registry_default() {
        let cfg = KafkaConsumerGroupConfig::new(1..=4);
        assert_eq!(
            resolve_handler_timeout(cfg.handler_timeout, None),
            DEFAULT_HANDLER_TIMEOUT,
        );
    }

    #[test]
    fn inherit_config_uses_registry_default_when_set() {
        let cfg = KafkaConsumerGroupConfig::new(1..=4);
        assert_eq!(
            resolve_handler_timeout(cfg.handler_timeout, Some(Duration::from_secs(45))),
            Duration::from_secs(45),
        );
    }

    #[test]
    fn with_handler_timeout_beats_registry_default() {
        let cfg = KafkaConsumerGroupConfig::new(1..=4).with_handler_timeout(Duration::from_secs(5));
        assert_eq!(
            resolve_handler_timeout(cfg.handler_timeout, Some(Duration::from_secs(45))),
            Duration::from_secs(5),
        );
    }

    #[test]
    #[should_panic(expected = "handler_timeout must be positive")]
    fn with_handler_timeout_zero_panics() {
        let _ = KafkaConsumerGroupConfig::new(1..=4).with_handler_timeout(Duration::ZERO);
    }

    #[test]
    #[should_panic(expected = "default_handler_timeout must be positive")]
    fn with_default_handler_timeout_zero_panics() {
        let registry = KafkaConsumerGroupRegistry::from_groups(HashMap::new());
        let _ = registry.with_default_handler_timeout(Duration::ZERO);
    }

    // -- configurable group_id (arch-K-3) --

    #[test]
    fn with_group_id_overrides_default() {
        // with_group_id() must exist and store the override
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_group_id("my-service");
        assert_eq!(cfg.group_id(), Some("my-service"));
    }

    #[test]
    fn without_group_id_returns_none() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(cfg.group_id(), None);
    }

    // Regression test for the `with_group_id` propagation bug: the autoscaler
    // and the broker-side consumer must resolve the same group ID. Before the
    // fix, `KafkaConsumerGroup::new` stored `"{queue}-consumer"` regardless of
    // the override, while the broker-side consumer honored it — the autoscaler
    // then queried committed offsets under the wrong group and reported the
    // full partition watermark as backlog (phantom backlog → runaway scale-up).
    // Same class of bug as arch-K-1 on the FIFO path.
    #[test]
    fn resolved_group_id_returns_override_when_set() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_group_id("my-service");
        assert_eq!(cfg.resolved_group_id("orders", None), "my-service");
    }

    #[test]
    fn resolved_group_id_falls_back_to_default_derivation() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(cfg.resolved_group_id("orders", None), "orders-consumer");
    }

    // Fan-out (CAF-33): a topology declared with `for_consumer_group` gives the
    // second reader of a shared topic its own group without the caller having
    // to hand-write a `with_group_id`. Without this the two readers land in
    // `orders-consumer` together and split partitions instead of each seeing
    // every message.
    #[test]
    fn resolved_group_id_uses_topology_fan_out_group() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(
            cfg.resolved_group_id("orders", Some("price-latest")),
            "orders-price-latest-consumer"
        );
    }

    // An explicit override still outranks the topology group — otherwise
    // upgrading a topology to `for_consumer_group` would silently move a
    // deployed consumer off the group it has committed offsets under.
    #[test]
    fn resolved_group_id_override_outranks_topology_fan_out_group() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_group_id("my-service");
        assert_eq!(
            cfg.resolved_group_id("orders", Some("price-latest")),
            "my-service"
        );
    }

    // The override must also rebase the FIFO group so a custom group does not
    // re-collide on `{queue}-fifo`. Both `new_fifo` (the value the autoscaler
    // queries) and `spawn_fifo_shards` (the value the broker-side consumer
    // joins) resolve through this single method — same arch-K-1 guard as the
    // standard path.
    #[test]
    fn resolved_fifo_group_id_returns_suffixed_override_when_set() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_group_id("my-service");
        assert_eq!(
            cfg.resolved_fifo_group_id("orders", None),
            "my-service-fifo"
        );
    }

    #[test]
    fn resolved_fifo_group_id_falls_back_to_default_derivation() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(cfg.resolved_fifo_group_id("orders", None), "orders-fifo");
    }

    // The FIFO path takes the same fan-out fallback, and keeps the `-fifo`
    // suffix rather than stacking onto `-consumer`, so the autoscaler's group
    // and the broker-side FIFO consumer's group stay one string.
    #[test]
    fn resolved_fifo_group_id_uses_topology_fan_out_group() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(
            cfg.resolved_fifo_group_id("orders", Some("price-latest")),
            "orders-price-latest-fifo"
        );
    }

    #[test]
    fn resolved_fifo_group_id_override_outranks_topology_fan_out_group() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_group_id("my-service");
        assert_eq!(
            cfg.resolved_fifo_group_id("orders", Some("price-latest")),
            "my-service-fifo"
        );
    }

    // -- auto.offset.reset --

    #[test]
    fn auto_offset_reset_defaults_to_none() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(cfg.auto_offset_reset(), None);
    }

    #[test]
    fn with_auto_offset_reset_stores_override() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1)
            .with_auto_offset_reset(KafkaAutoOffsetReset::Latest);
        assert_eq!(cfg.auto_offset_reset(), Some(KafkaAutoOffsetReset::Latest));
    }

    #[test]
    fn commit_interval_defaults_to_none() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1);
        assert_eq!(cfg.commit_interval(), None);
    }

    #[test]
    fn with_commit_interval_stores_override() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_commit_interval(Duration::from_secs(5));
        assert_eq!(cfg.commit_interval(), Some(Duration::from_secs(5)));
    }

    // -- commit policy --

    #[test]
    fn commit_policy_defaults_to_none() {
        assert_eq!(KafkaConsumerGroupConfig::new(1..=1).commit_policy(), None);
    }

    /// `with_commit_interval(d)` is shorthand for `with_commit_policy(Interval(d))`:
    /// both setters write the one slot, so the last call wins and no
    /// conflicting pair can be configured.
    #[test]
    fn with_commit_interval_is_shorthand_for_the_interval_policy() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_commit_interval(Duration::from_secs(5));
        assert_eq!(
            cfg.commit_policy(),
            Some(CommitPolicy::Interval(Duration::from_secs(5)))
        );
        let cfg = cfg.with_commit_policy(CommitPolicy::PerRecord);
        assert_eq!(cfg.commit_policy(), Some(CommitPolicy::PerRecord));
        assert_eq!(
            cfg.commit_interval(),
            None,
            "a per-record policy has no interval to report"
        );
    }

    #[test]
    fn with_commit_policy_interval_reports_through_the_interval_getter() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1)
            .with_commit_policy(CommitPolicy::Interval(Duration::from_secs(7)));
        assert_eq!(cfg.commit_interval(), Some(Duration::from_secs(7)));
    }

    /// The policy setter applies the interval bound the interval setter
    /// applies, so the two cannot admit different values.
    #[test]
    #[should_panic(expected = "commit_interval must be positive")]
    fn with_commit_policy_rejects_a_zero_interval() {
        let _ = KafkaConsumerGroupConfig::new(1..=1)
            .with_commit_policy(CommitPolicy::Interval(Duration::ZERO));
    }

    #[test]
    #[should_panic(expected = "commit_interval must be at most")]
    fn with_commit_policy_rejects_an_unrepresentable_interval() {
        let _ = KafkaConsumerGroupConfig::new(1..=1)
            .with_commit_policy(CommitPolicy::Interval(Duration::MAX));
    }

    #[test]
    fn with_retry_strategy_is_unset_by_default_and_stores_the_choice() {
        assert_eq!(KafkaConsumerGroupConfig::new(1..=1).retry_strategy(), None);
        assert_eq!(
            KafkaConsumerGroupConfig::new(1..=1)
                .with_retry_strategy(RetryStrategy::InPlace)
                .retry_strategy(),
            Some(RetryStrategy::InPlace)
        );
    }

    // -- fetch queue --

    #[test]
    fn fetch_queue_settings_default_to_unset() {
        assert_eq!(
            KafkaConsumerGroupConfig::new(1..=1).fetch_queue,
            FetchQueueTuning::default()
        );
    }

    #[test]
    fn the_fetch_queue_setters_store_their_values_independently() {
        let cfg = KafkaConsumerGroupConfig::new(1..=1).with_queued_min_messages(5_000);
        assert_eq!(
            cfg.fetch_queue,
            FetchQueueTuning {
                queued_min_messages: Some(5_000),
                ..FetchQueueTuning::default()
            }
        );

        let cfg = cfg
            .with_queued_max_messages_kbytes(2_048)
            .with_fetch_queue_backoff_ms(250);
        assert_eq!(
            cfg.fetch_queue,
            FetchQueueTuning {
                queued_min_messages: Some(5_000),
                queued_max_messages_kbytes: Some(2_048),
                fetch_queue_backoff_ms: Some(250),
            }
        );
    }

    /// Every member the group spawns, the first ones and the ones the
    /// autoscaler adds, is created from the group config's settings.
    #[tokio::test]
    async fn spawn_one_hands_every_member_the_fetch_queue_settings() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let spawner: Spawner = {
            let seen = seen.clone();
            Arc::new(move |options: ConsumerOptions| {
                seen.lock()
                    .expect("capture mutex poisoned")
                    .push(options.kafka_fetch_queue);
                tokio::spawn(async move {
                    options.shutdown.cancelled().await;
                })
            })
        };
        let config = KafkaConsumerGroupConfig::new(2..=3)
            .with_queued_min_messages(5_000)
            .with_queued_max_messages_kbytes(2_048)
            .with_fetch_queue_backoff_ms(250);
        let mut group = test_group_with_spawner(config, spawner);

        group.start();
        assert!(group.scale_up());

        let expected = FetchQueueTuning {
            queued_min_messages: Some(5_000),
            queued_max_messages_kbytes: Some(2_048),
            fetch_queue_backoff_ms: Some(250),
        };
        assert_eq!(
            *seen.lock().expect("capture mutex poisoned"),
            vec![expected; 3]
        );
        group.shutdown().await;
    }

    #[test]
    #[should_panic(expected = "commit_interval must be positive")]
    fn with_commit_interval_rejects_zero() {
        let _ = KafkaConsumerGroupConfig::new(1..=1).with_commit_interval(Duration::ZERO);
    }

    /// `CommitGate::deadline` adds the interval to an `Instant`, so an
    /// interval the sum cannot represent must be refused here, at the
    /// fail-fast point, and not first met as a panic in the receive loop.
    #[test]
    #[should_panic(expected = "commit_interval must be at most")]
    fn with_commit_interval_rejects_an_unrepresentable_interval() {
        let _ = KafkaConsumerGroupConfig::new(1..=1).with_commit_interval(Duration::MAX);
    }

    #[test]
    fn auto_offset_reset_rdkafka_strings_are_canonical() {
        assert_eq!(KafkaAutoOffsetReset::Earliest.as_rdkafka_str(), "earliest");
        assert_eq!(KafkaAutoOffsetReset::Latest.as_rdkafka_str(), "latest");
        // librdkafka's token for "refuse to guess" is `error`, not `none`;
        // `none` fails consumer creation with an invalid-value error.
        assert_eq!(KafkaAutoOffsetReset::None.as_rdkafka_str(), "error");
    }

    /// The test that would have caught the old token: every token this enum emits
    /// must survive librdkafka's own config validation, which runs at
    /// consumer creation and needs no broker.
    #[test]
    fn every_auto_offset_reset_token_is_accepted_by_librdkafka() {
        use rdkafka::config::ClientConfig;

        for policy in [
            KafkaAutoOffsetReset::Earliest,
            KafkaAutoOffsetReset::Latest,
            KafkaAutoOffsetReset::None,
        ] {
            let mut cfg = ClientConfig::new();
            cfg.set("auto.offset.reset", policy.as_rdkafka_str());
            cfg.create_native_config().unwrap_or_else(|e| {
                panic!(
                    "librdkafka rejected auto.offset.reset={} for {policy:?}: {e}",
                    policy.as_rdkafka_str()
                )
            });
        }
    }

    // -- group_id (arch-K-1) --

    #[test]
    fn standard_group_id_is_queue_consumer() {
        let group = test_group(default_config());
        // test_group sets group_id = "test-queue-consumer" directly
        assert_eq!(group.group_id(), "test-queue-consumer");
    }

    #[test]
    fn fifo_group_id_must_not_match_standard_consumer_group_id() {
        // FIFO consumers MUST use "{queue}-fifo", never "{queue}-consumer".
        // If group_id() returns "{queue}-consumer" for a FIFO group, the
        // autoscaler will read committed offsets from the wrong group and
        // report phantom backlog (arch-K-1).
        //
        // We cannot call `new_fifo` from a unit test without a full KafkaClient,
        // so we construct the group struct directly with the FIFO group_id that
        // `new_fifo` sets via `consumer_group_id_fifo`.
        let fifo_group_id = super::super::constants::consumer_group_id_fifo("orders");
        assert_eq!(fifo_group_id, "orders-fifo");
        assert_ne!(
            fifo_group_id,
            super::super::constants::consumer_group_id("orders")
        );
    }

    // -- respawn supervision --

    /// Spawner whose tasks all exit immediately: a group that can never stay up.
    fn always_dies_spawner() -> Spawner {
        Arc::new(|_options: ConsumerOptions| tokio::spawn(async {}))
    }

    /// Spawner whose first `n` tasks exit immediately; later ones stay alive
    /// until their shutdown token fires.
    fn dies_n_times_spawner(n: usize) -> Spawner {
        let calls = Arc::new(AtomicUsize::new(0));
        Arc::new(move |options: ConsumerOptions| {
            let i = calls.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                if i >= n {
                    options.shutdown.cancelled().await;
                }
            })
        })
    }

    /// Let immediately-exiting consumer tasks reach completion.
    async fn settle() {
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ensure_min_respawns_dead_consumers() {
        let mut group = test_group_with_spawner(
            KafkaConsumerGroupConfig::new(2..=4),
            dies_n_times_spawner(2),
        );
        group.start();
        settle().await;
        assert_eq!(group.active_consumers(), 0, "both members must have died");

        assert_eq!(group.ensure_min(), 2, "must respawn the full shortfall");
        assert_eq!(group.active_consumers(), 2);
        group.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn ensure_min_does_not_respawn_during_shutdown() {
        let mut group =
            test_group_with_spawner(KafkaConsumerGroupConfig::new(2..=4), always_dies_spawner());
        group.start();
        settle().await;
        group.group_token.cancel();

        assert_eq!(
            group.ensure_min(),
            0,
            "a cancelled group must not respawn members into the drain"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ensure_min_is_a_noop_for_a_healthy_group() {
        let mut group = test_group(KafkaConsumerGroupConfig::new(2..=4));
        group.start();
        assert_eq!(group.ensure_min(), 0, "a group at min must not respawn");
        assert_eq!(group.active_consumers(), 2);
        group.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn ensure_min_circuit_breaks_then_probes_and_recovers() {
        let mut group =
            test_group_with_spawner(KafkaConsumerGroupConfig::new(3..=4), always_dies_spawner());
        group.start();
        settle().await;

        for _ in 0..RESPAWN_CIRCUIT_LIMIT {
            group.ensure_min();
            settle().await;
            tokio::time::advance(RESPAWN_BACKOFF_MAX).await;
        }

        assert_eq!(
            group.ensure_min(),
            0,
            "an open circuit must not spawn before its cooldown"
        );

        tokio::time::advance(RESPAWN_CIRCUIT_COOLDOWN).await;
        assert_eq!(
            group.ensure_min(),
            1,
            "an open circuit must half-open with a single probe"
        );
        group.shutdown().await;
    }

    // -- schema-registry group config (Task 8) --

    #[cfg(feature = "kafka-schema-registry")]
    mod schema_registry_group_config {
        use super::*;
        use crate::schema_registry::SchemaEnforcement;

        #[test]
        fn schema_enforcement_default_is_enforce() {
            let cfg = KafkaConsumerGroupConfig::new(1..=1);
            assert_eq!(cfg.schema_enforcement, SchemaEnforcement::Enforce);
            assert!(cfg.schema_registry.is_none());
            assert!(cfg.schema_accepted_subjects.is_none());
        }

        #[test]
        fn with_schema_enforcement_permissive_stores_permissive() {
            let cfg = KafkaConsumerGroupConfig::new(1..=1)
                .with_schema_enforcement(SchemaEnforcement::Permissive);
            assert_eq!(cfg.schema_enforcement, SchemaEnforcement::Permissive);
        }

        #[test]
        fn accept_schema_subjects_stores_subjects() {
            let cfg = KafkaConsumerGroupConfig::new(1..=1)
                .accept_schema_subjects(["orders-value", "orders-dlq-value"]);
            let subjects = cfg.schema_accepted_subjects.as_deref().unwrap();
            assert_eq!(subjects.len(), 2);
            assert!(subjects.iter().any(|s| s.as_ref() == "orders-value"));
            assert!(subjects.iter().any(|s| s.as_ref() == "orders-dlq-value"));
        }

        #[test]
        fn require_schema_message_index_stores_the_path() {
            let cfg = KafkaConsumerGroupConfig::new(1..=1).require_schema_message_index([1]);
            assert_eq!(cfg.schema_message_index, Some(vec![1]));
            assert!(
                KafkaConsumerGroupConfig::new(1..=1)
                    .schema_message_index
                    .is_none()
            );
        }

        /// The group config applies the same check as `ConsumerOptions`, so
        /// the registry path fails as fast as the direct one.
        #[test]
        fn require_schema_message_index_accepts_the_shorthand_and_a_nested_path() {
            let shorthand = KafkaConsumerGroupConfig::new(1..=1).require_schema_message_index([0]);
            assert_eq!(shorthand.schema_message_index, Some(vec![0]));
            let nested =
                KafkaConsumerGroupConfig::new(1..=1).require_schema_message_index([1, 0, 3]);
            assert_eq!(nested.schema_message_index, Some(vec![1, 0, 3]));
        }

        #[test]
        #[should_panic(expected = "schema_message_index must not be empty")]
        fn require_schema_message_index_rejects_an_empty_path() {
            let _ = KafkaConsumerGroupConfig::new(1..=1)
                .require_schema_message_index(Vec::<i32>::new());
        }

        #[test]
        #[should_panic(expected = "schema_message_index must not contain a negative index")]
        fn require_schema_message_index_rejects_a_negative_index() {
            let _ = KafkaConsumerGroupConfig::new(1..=1).require_schema_message_index([-1]);
        }

        /// The cap is the parser's: 1024 indexes match a frame at the cap,
        /// and 1025 can never match, so they are refused like an empty path.
        #[test]
        fn require_schema_message_index_accepts_a_path_at_the_parser_cap() {
            let at_cap =
                KafkaConsumerGroupConfig::new(1..=1).require_schema_message_index(vec![0; 1024]);
            assert_eq!(at_cap.schema_message_index.map(|i| i.len()), Some(1024));
        }

        #[test]
        #[should_panic(
            expected = "schema_message_index must not hold more than 1024 indexes, got 1025"
        )]
        fn require_schema_message_index_rejects_a_path_past_the_parser_cap() {
            let _ =
                KafkaConsumerGroupConfig::new(1..=1).require_schema_message_index(vec![0; 1025]);
        }
    }

    // -- FIFO registration rejects `concurrent_processing(true)` --

    mod fifo_concurrency_guard {
        use super::*;
        use crate::topology::{SequenceFailure, TopologyBuilder};
        use crate::{MessageMetadata, Outcome, define_sequenced_topic, define_topic};
        use serde::{Deserialize, Serialize};

        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct GuardEntry {
            account_id: String,
        }

        define_topic!(
            GuardExternal,
            GuardEntry,
            TopologyBuilder::new("kafka-register-guard-external")
                .external()
                .dlq()
                .build()
        );

        define_sequenced_topic!(
            GuardLedger,
            GuardEntry,
            |msg| msg.account_id.clone(),
            TopologyBuilder::new("kafka-fifo-concurrency-guard")
                .sequenced(SequenceFailure::FailAll)
                .hold_queue(Duration::from_millis(50))
                .dlq()
                .build()
        );

        struct NoopHandler;
        impl MessageHandler<GuardExternal> for NoopHandler {
            type Context = ();
            async fn handle(&self, _: GuardEntry, _: MessageMetadata, _: &()) -> Outcome {
                Outcome::Ack
            }
        }
        impl MessageHandler<GuardLedger> for NoopHandler {
            type Context = ();
            async fn handle(&self, _: GuardEntry, _: MessageMetadata, _: &()) -> Outcome {
                Outcome::Ack
            }
        }

        fn registry() -> KafkaConsumerGroupRegistry {
            KafkaConsumerGroupRegistry::from_groups(HashMap::new())
        }

        /// An explicitly-set `concurrent_processing(true)` must fail at
        /// registration rather than be silently discarded. Kafka's FIFO consumer handles one message at a time.
        #[tokio::test]
        async fn register_fifo_rejects_concurrent_processing() {
            let config = KafkaConsumerGroupConfig::new(1..=4).with_concurrent_processing(true);

            let err = registry()
                .register_fifo::<GuardLedger, _>(config, || NoopHandler, ())
                .await
                .expect_err("concurrent_processing(true) must be rejected on a FIFO consumer");

            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(
                msg.contains("kafka-fifo-concurrency-guard"),
                "message must name the offending topic: {msg}"
            );
            assert!(
                msg.contains("is sequenced")
                    && msg.contains("break per-key ordering")
                    && msg.contains("with_concurrent_processing(true)"),
                "message must match the shared FIFO-concurrency wording: {msg}"
            );
        }

        /// `register` resolves the retry strategy before it declares anything
        /// or spawns a member: an external topology refuses `Republish` here,
        /// not inside each member's `run` after registration reported success
        /// and the autoscaler had a dead member to respawn. The test registry
        /// has no client, so a check that ran after the client lookup would
        /// surface as the client error instead of the refusal.
        #[tokio::test]
        async fn register_rejects_republish_on_an_external_topology() {
            let config =
                KafkaConsumerGroupConfig::new(1..=4).with_retry_strategy(RetryStrategy::Republish);

            let err = registry()
                .register::<GuardExternal, _>(config, || NoopHandler, ())
                .await
                .expect_err("RetryStrategy::Republish must be rejected on an external topology");

            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(
                msg.contains("kafka-register-guard-external")
                    && msg.contains("RetryStrategy::Republish")
                    && msg.contains("KafkaConsumerGroupRegistry::register"),
                "message must name the topic, the refused setting and the entry point: {msg}"
            );
        }

        /// Either retry strategy passes `register_fifo`'s checks, because a
        /// FIFO consumer always retries in place. The test registry has no
        /// client, so a config the checks admit fails at the client lookup.
        #[tokio::test]
        async fn register_fifo_accepts_either_retry_strategy() {
            for strategy in [RetryStrategy::InPlace, RetryStrategy::Republish] {
                let config = KafkaConsumerGroupConfig::new(1..=4).with_retry_strategy(strategy);

                let err = registry()
                    .register_fifo::<GuardLedger, _>(config, || NoopHandler, ())
                    .await
                    .expect_err("the test registry has no client");

                let ShoveError::Topology(msg) = err else {
                    panic!("expected ShoveError::Topology, got {err:?}");
                };
                assert!(
                    msg.contains("registry has no client"),
                    "{strategy:?} must pass the checks and reach the client lookup: {msg}"
                );
            }
        }

        /// A commit interval is refused: a FIFO consumer commits on the fixed
        /// default interval and never reads the setting, and a setting that
        /// changes nothing must not be accepted silently.
        #[tokio::test]
        async fn register_fifo_rejects_commit_interval() {
            let config =
                KafkaConsumerGroupConfig::new(1..=4).with_commit_interval(Duration::from_secs(5));

            let err = registry()
                .register_fifo::<GuardLedger, _>(config, || NoopHandler, ())
                .await
                .expect_err("with_commit_interval must be rejected on a FIFO consumer");

            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(
                msg.contains("kafka-fifo-concurrency-guard")
                    && msg.contains("is sequenced")
                    && msg.contains("with_commit_interval")
                    && msg.contains("commits on the fixed default interval"),
                "message must name the topic and the refused setting: {msg}"
            );
        }

        /// A FIFO consumer commits on the fixed default interval, so a
        /// per-record policy would change nothing there and is refused like
        /// the interval is.
        #[tokio::test]
        async fn register_fifo_rejects_a_per_record_commit_policy() {
            let config =
                KafkaConsumerGroupConfig::new(1..=4).with_commit_policy(CommitPolicy::PerRecord);

            let err = registry()
                .register_fifo::<GuardLedger, _>(config, || NoopHandler, ())
                .await
                .expect_err("with_commit_policy must be rejected on a FIFO consumer");

            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(
                msg.contains("kafka-fifo-concurrency-guard")
                    && msg.contains("is sequenced")
                    && msg.contains("with_commit_policy")
                    && msg.contains("commits on the fixed default interval"),
                "message must name the topic and the refused setting: {msg}"
            );
        }

        /// `CommitPolicy::PerRecord` needs one prefetch permit: with more,
        /// a completion above an unfinished lower offset confirms nothing,
        /// so a commit per record is not exact. Refused at registration,
        /// before anything is declared or a member spawned, on the same
        /// fail-fast point as the FIFO refusals.
        #[tokio::test]
        async fn register_rejects_per_record_commits_with_more_than_one_permit() {
            let config = KafkaConsumerGroupConfig::new(1..=4)
                .with_concurrent_processing(true)
                .with_prefetch_count(2)
                .with_commit_policy(CommitPolicy::PerRecord);

            let err = registry()
                .register::<GuardExternal, _>(config, || NoopHandler, ())
                .await
                .expect_err("PerRecord with two permits must be rejected");

            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(
                msg.contains("kafka-register-guard-external")
                    && msg.contains("CommitPolicy::PerRecord")
                    && msg.contains("prefetch_count")
                    && msg.contains("KafkaConsumerGroupRegistry::register"),
                "message must name the topic, the policy and the entry point: {msg}"
            );
        }

        /// Negative control: one permit is admitted, whether configured as
        /// `prefetch_count(1)` with concurrent processing or as the clamp
        /// concurrent processing off applies. The call runs past the guard
        /// and only then fails on the absent client.
        #[tokio::test]
        async fn register_admits_per_record_commits_with_one_permit() {
            for config in [
                KafkaConsumerGroupConfig::new(1..=4)
                    .with_concurrent_processing(true)
                    .with_prefetch_count(1)
                    .with_commit_policy(CommitPolicy::PerRecord),
                KafkaConsumerGroupConfig::new(1..=4)
                    .with_concurrent_processing(false)
                    .with_prefetch_count(2)
                    .with_commit_policy(CommitPolicy::PerRecord),
            ] {
                let err = registry()
                    .register::<GuardExternal, _>(config, || NoopHandler, ())
                    .await
                    .expect_err("a client-less registry cannot finish registering");

                let ShoveError::Topology(msg) = err else {
                    panic!("expected ShoveError::Topology, got {err:?}");
                };
                assert!(
                    msg.contains("registry has no client"),
                    "expected to reach the client lookup past the guard, got: {msg}"
                );
            }
        }

        /// A fetch queue setting outside librdkafka's range is refused at
        /// registration, before anything is declared or a member spawned:
        /// each member would otherwise refuse it where its consumer is
        /// created, and the group would count an error per member and stay
        /// empty after `register` reported success. The test registry has no
        /// client, so a check that ran after the client lookup would surface
        /// as the client error instead.
        #[tokio::test]
        async fn register_rejects_an_out_of_range_fetch_queue_setting() {
            let config = KafkaConsumerGroupConfig::new(1..=4).with_queued_max_messages_kbytes(0);

            let err = registry()
                .register::<GuardExternal, _>(config, || NoopHandler, ())
                .await
                .expect_err("an out-of-range fetch queue setting must be rejected");

            let ShoveError::Validation(msg) = err else {
                panic!("expected ShoveError::Validation, got {err:?}");
            };
            assert!(
                msg.contains("kafka-register-guard-external")
                    && msg.contains("with_queued_max_messages_kbytes")
                    && msg.contains("1..=2097151"),
                "message must name the topic, the setter and the range: {msg}"
            );
        }

        #[tokio::test]
        async fn register_fifo_rejects_an_out_of_range_fetch_queue_setting() {
            let config = KafkaConsumerGroupConfig::new(1..=4).with_fetch_queue_backoff_ms(300_001);

            let err = registry()
                .register_fifo::<GuardLedger, _>(config, || NoopHandler, ())
                .await
                .expect_err("an out-of-range fetch queue setting must be rejected");

            let ShoveError::Validation(msg) = err else {
                panic!("expected ShoveError::Validation, got {err:?}");
            };
            assert!(
                msg.contains("kafka-fifo-concurrency-guard")
                    && msg.contains("with_fetch_queue_backoff_ms")
                    && msg.contains("0..=300000"),
                "message must name the topic, the setter and the range: {msg}"
            );
        }

        /// Negative control: settings inside the ranges, edges included, run
        /// past the guard and only then fail on the absent client.
        #[tokio::test]
        async fn register_admits_fetch_queue_settings_inside_the_ranges() {
            let config = || {
                KafkaConsumerGroupConfig::new(1..=4)
                    .with_queued_min_messages(1)
                    .with_queued_max_messages_kbytes(2_097_151)
                    .with_fetch_queue_backoff_ms(0)
            };

            let plain = registry()
                .register::<GuardExternal, _>(config(), || NoopHandler, ())
                .await
                .expect_err("a client-less registry cannot finish registering");
            let fifo = registry()
                .register_fifo::<GuardLedger, _>(config(), || NoopHandler, ())
                .await
                .expect_err("a client-less registry cannot finish registering");

            for err in [plain, fifo] {
                let ShoveError::Topology(msg) = err else {
                    panic!("expected ShoveError::Topology, got {err:?}");
                };
                assert!(
                    msg.contains("registry has no client"),
                    "expected to reach the client lookup past the guard, got: {msg}"
                );
            }
        }

        /// Negative control: the guard is conditional on the flag, not
        /// unconditional on FIFO registration. With the flag off the call
        /// runs past the guard and only then fails on the absent client —
        /// so a passing reject test above cannot be an artefact of
        /// `register_fifo` refusing everything.
        #[tokio::test]
        async fn register_fifo_admits_non_concurrent_config() {
            let config = KafkaConsumerGroupConfig::new(1..=4).with_concurrent_processing(false);

            let err = registry()
                .register_fifo::<GuardLedger, _>(config, || NoopHandler, ())
                .await
                .expect_err("a client-less registry cannot finish registering");

            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(
                msg.contains("registry has no client"),
                "expected to reach the client lookup past the guard, got: {msg}"
            );
        }
    }
}
