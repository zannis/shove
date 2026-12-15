//! Kafka backend constants.
//!
//! Centralizes magic numbers (timeouts, attempt counts, rdkafka tuning) so
//! a future "expose as `KafkaConfig` knobs" change has a single source of
//! truth to wire up. Typed `Duration` / `u32` constants only — strings are
//! formatted at the rdkafka call site.
//!
//! One deliberate exception lives elsewhere: the batch consumer's defaults
//! (`DEFAULT_KAFKA_MAX_BATCH_SIZE` / `DEFAULT_KAFKA_MAX_BATCH_AGE`) are in
//! `src/consumer.rs`, because the stress harness must cite them from builds
//! that do not enable the `kafka` feature. Do not re-add them here.

use std::ffi::CStr;
use std::time::Duration;

// ---------------------------------------------------------------------------
// Message header keys
// ---------------------------------------------------------------------------

pub(super) const RETRY_COUNT_HEADER: &str = "Shove-Retry-Count";
pub(super) const DEATH_REASON_HEADER: &str = "Shove-Death-Reason";
pub(super) const ORIGINAL_QUEUE_HEADER: &str = "Shove-Original-Queue";
pub(super) const DEATH_COUNT_HEADER: &str = "Shove-Death-Count";
pub(super) const MESSAGE_ID_HEADER: &str = "Shove-Message-Id";
/// The id every copy of a record extends; a copy carries it beside its own
/// `MESSAGE_ID_HEADER`.
pub(super) const BASE_MESSAGE_ID_HEADER: &str = "Shove-Base-Message-Id";

/// The keys above NUL-terminated, the form librdkafka's
/// `rd_kafka_header_remove` takes. `c_header_keys_match_their_str_twins`
/// keeps each spelled like its twin.
pub(super) const RETRY_COUNT_KEY: &CStr = c"Shove-Retry-Count";
pub(super) const DEATH_REASON_KEY: &CStr = c"Shove-Death-Reason";
pub(super) const ORIGINAL_QUEUE_KEY: &CStr = c"Shove-Original-Queue";
pub(super) const DEATH_COUNT_KEY: &CStr = c"Shove-Death-Count";
pub(super) const MESSAGE_ID_KEY: &CStr = c"Shove-Message-Id";
pub(super) const BASE_MESSAGE_ID_KEY: &CStr = c"Shove-Base-Message-Id";

/// Header names this backend writes itself. A new one belongs here: a test
/// checks that `validate_headers` reserves every name in this list.
#[cfg(test)]
const INTERNAL_HEADERS: &[&str] = &[
    RETRY_COUNT_HEADER,
    DEATH_REASON_HEADER,
    ORIGINAL_QUEUE_HEADER,
    DEATH_COUNT_HEADER,
    MESSAGE_ID_HEADER,
];

// ---------------------------------------------------------------------------
// Group ID derivations
// ---------------------------------------------------------------------------

/// Derives the consumer group ID from a queue name.
/// Used by both the consumer and autoscaler to ensure consistency.
pub(super) fn consumer_group_id(queue: &str) -> String {
    format!("{queue}-consumer")
}

/// Derives the FIFO consumer group ID from a queue name.
/// FIFO consumers use a distinct group so the autoscaler can query committed
/// offsets under the correct group — not `{queue}-consumer`.
pub(super) fn consumer_group_id_fifo(queue: &str) -> String {
    format!("{queue}-fifo")
}

/// Derives the consumer group ID for a topology declared with
/// [`TopologyBuilder::for_consumer_group`](crate::TopologyBuilder::for_consumer_group).
///
/// Without a fan-out group this is the historical `{queue}-consumer`. With one
/// it is `{queue}-{group}-consumer`, so a second service reading the same topic
/// is assigned its own partition set instead of splitting the first service's.
/// An explicit `with_group_id` override outranks both — see
/// `KafkaConsumerGroupConfig::resolved_group_id`.
pub(super) fn consumer_group_id_scoped(queue: &str, fan_out_group: Option<&str>) -> String {
    match fan_out_group {
        Some(group) => format!("{queue}-{group}-consumer"),
        None => consumer_group_id(queue),
    }
}

/// FIFO counterpart of [`consumer_group_id_scoped`]: `{queue}-{group}-fifo`,
/// mirroring how the unscoped FIFO group drops the `-consumer` suffix.
pub(super) fn consumer_group_id_fifo_scoped(queue: &str, fan_out_group: Option<&str>) -> String {
    match fan_out_group {
        Some(group) => format!("{queue}-{group}-fifo"),
        None => consumer_group_id_fifo(queue),
    }
}

/// The `group.id` a broadcast subscription's consumer handle is configured
/// with — inert, and deliberately not a per-process value.
///
/// The design for this feature says "no `group.id`", and librdkafka will not
/// allow that literally: `rd_kafka_assign()` returns `_UNKNOWN_GROUP`
/// ("Requires a consumer with group.id configured") on a handle whose group id
/// is empty, because the assignment machinery hangs off the consumer-group
/// object. What the design is actually asking for — no broker-side group, no
/// `__consumer_offsets` churn, no rebalance on boot — comes from never calling
/// `subscribe()` and never committing, not from the string being absent. A
/// manually assigned consumer sends no JoinGroup and no OffsetCommit, so the
/// group is never created and never appears in `kafka-consumer-groups --list`.
///
/// It is a fixed function of the topic rather than a UUID for exactly the
/// reason the design rules a per-process group out: a per-restart identifier is
/// a per-restart name in every tool that enumerates group ids, which is the
/// residue this feature exists to avoid. Every instance sharing one inert
/// string leaves nothing to accumulate.
///
/// An explicit `ConsumerOptions::<Kafka>::with_group_id` replaces this
/// default verbatim. The value stays inert, but librdkafka looks up the
/// configured group's coordinator even for an assign-only consumer, and a
/// cluster ACL that grants group Describe on one prefix only answers that
/// lookup with `GroupAuthorizationFailed` for any other name. The broadcast
/// loop tolerates that error; picking an id under the granted prefix is how a
/// deployment avoids provoking it at all.
pub(super) fn broadcast_group_id(queue: &str) -> String {
    format!("{queue}-broadcast")
}

/// Derives the DLQ consumer group ID from a DLQ topic name.
///
/// Takes the *resolved* DLQ topic name, so a fan-out group needs no special
/// case here: its DLQ is already `{queue}-{group}-dlq`, giving the drain group
/// `{queue}-{group}-dlq-consumer`.
pub(super) fn dlq_consumer_group_id(dlq: &str) -> String {
    format!("{dlq}-consumer")
}

/// Rebases the FIFO group ID onto an explicit `group.id` override `base`.
/// Single source for the `{base}-fifo` rule so the autoscaler-stored group
/// (via `KafkaConsumerGroupConfig::resolved_fifo_group_id`) and the broker-side
/// FIFO consumer (via `spawn_fifo_shards`) cannot drift apart.
pub(super) fn fifo_group_id_from_base(base: &str) -> String {
    format!("{base}-fifo")
}

/// Rebases the DLQ group ID onto an explicit `group.id` override `base`, so a
/// custom group does not re-collide on the default `{dlq}-consumer` group.
pub(super) fn dlq_group_id_from_base(base: &str) -> String {
    format!("{base}-dlq")
}

// ---------------------------------------------------------------------------
// Publisher tuning
// ---------------------------------------------------------------------------

/// How many times `publish_with_retry` attempts a send before surfacing a
/// `Connection` error. Same value is used for the DLQ publish and for the
/// delayed Retry/Defer republish — all three are "best-effort with bounded
/// retries" paths.
pub(super) const MAX_PUBLISH_ATTEMPTS: u32 = 3;

/// Per-send timeout passed to `FutureProducer::send`. Bounds how long a
/// single attempt blocks waiting for broker ack before the `publish_with_retry`
/// loop counts it as a failure and either retries or surfaces an error.
pub(super) const PRODUCE_TIMEOUT: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Topology defaults
// ---------------------------------------------------------------------------

/// Default partition count for standard (non-sequenced) topics.
pub(super) const DEFAULT_PARTITIONS: i32 = 8;

/// Default replication factor for topics created by declaration. `1` keeps the
/// no-config test/dev path working with a single-broker cluster; production
/// deployments override via `KafkaConsumerGroupRegistry::with_default_replication_factor`
/// or `KafkaTopologyDeclarer::with_replication_factor`.
pub(super) const DEFAULT_REPLICATION: i32 = 1;

/// How many times `declare` reads the metadata of a topic it found existing
/// before it gives up on the answer. The broker that said the topic exists
/// can be ahead of the one metadata comes from, and a topic created a moment
/// ago has no leaders yet; both settle within a few seconds.
pub(super) const PARTITION_METADATA_ATTEMPTS: u32 = 8;

/// The first wait between two such reads; each wait doubles, up to
/// [`PARTITION_METADATA_RETRY_MAX`].
pub(super) const PARTITION_METADATA_RETRY_INITIAL: Duration = Duration::from_millis(100);

/// The longest wait between two such reads.
pub(super) const PARTITION_METADATA_RETRY_MAX: Duration = Duration::from_secs(1);

// ---------------------------------------------------------------------------
// Client lifecycle
// ---------------------------------------------------------------------------

/// Grace period the producer flush is given on shutdown before it is
/// dropped. Picked to be long enough for in-flight produces to drain on a
/// healthy cluster but short enough that a hung broker cannot stall
/// shutdown indefinitely.
pub(super) const SHUTDOWN_GRACE: Duration = Duration::from_millis(500);

/// The longest the producer flush at shutdown waits for records still queued
/// to be delivered. Past it, `flush` returns with the records unsent.
pub(super) const PRODUCER_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest `shutdown` waits for a producer build that is still in flight
/// when it arrives. A build takes milliseconds; it takes longer only while
/// librdkafka's constructor is held on slow storage or a helper process, and
/// a shutdown has nothing to gain from outwaiting that. A build that
/// finishes after the wait is not flushed.
pub(super) const PRODUCER_BUILD_SHUTDOWN_WAIT: Duration = Duration::from_secs(2);

/// How long the client waits before it builds a producer again after a
/// fatal error on one that never delivered a record. Such a producer usually
/// met a fault its successor meets too, such as a principal that may not
/// request a producer id, so the wait doubles for each one in a row, up to
/// [`PRODUCER_REBUILD_WAIT_MAX`]. A producer that delivered is replaced at
/// once.
pub(super) const PRODUCER_REBUILD_WAIT: Duration = Duration::from_secs(1);

/// The longest wait before a producer is built again after a fatal error.
pub(super) const PRODUCER_REBUILD_WAIT_MAX: Duration = Duration::from_secs(60);

/// The topic a `ping` asks the broker about. Metadata has to name a topic or
/// ask for all of them, and a probe repeated for the life of the process must
/// not ask for all of them. The topic need not exist: any answer from a
/// broker, an unknown-topic or authorization error included, shows that the
/// cluster is reachable.
/// `statistics.interval.ms` of a producer a warm-up builds: how soon after
/// its producer id is assigned the warm-up sees it.
pub(super) const WARM_UP_STATS_INTERVAL_MS: u32 = 100;

pub(super) const PING_PROBE_TOPIC: &str = "shove-ping-probe";

/// How long the concurrent receive loop waits for its final synchronous
/// offset commit at shutdown before giving up on the result.
///
/// The commit runs on a dedicated thread that also owns the consumer's
/// close, so a frozen coordinator can hold that thread for as long as
/// librdkafka retries - minutes - without holding the runtime or the
/// process. Chosen against the 30 s termination grace Kubernetes gives a
/// Pod by default, so a consumer that gives up still exits before it is
/// killed. Past the deadline the loop gives up on the result and ends the
/// member with `ShoveError::Commit` of the `Deadline` kind; the thread
/// finishes on its own.
pub(super) const SHUTDOWN_COMMIT_DEADLINE: Duration = Duration::from_secs(20);

/// The share of `SHUTDOWN_COMMIT_DEADLINE` a receive loop gives the commit
/// it finds in flight at shutdown, under either commit policy and on a
/// sequenced consumer: three quarters, so the final commit and the
/// consumer's close always keep a slice of the deadline. Derived from the
/// deadline, never written beside it.
pub(super) const PENDING_COMMIT_BUDGET: Duration = {
    // `Duration` has no const `Div`; `checked_div` is `None` for a divisor
    // of zero only, so the fallback arm cannot be taken.
    let quarter = match SHUTDOWN_COMMIT_DEADLINE.checked_div(4) {
        Some(quarter) => quarter,
        None => Duration::ZERO,
    };
    SHUTDOWN_COMMIT_DEADLINE.saturating_sub(quarter)
};

/// How long a stop polls, its assignment paused, before it tries again a
/// final commit the coordinator refused while the group rebalances, so the
/// polls can serve the rebalance callbacks the rebalance waits on.
pub(super) const FINAL_COMMIT_RETRY_POLL: Duration = Duration::from_millis(500);

/// The least of `SHUTDOWN_COMMIT_DEADLINE` that must be left, both when a
/// final commit starts and when its refusal while the group rebalances
/// comes back, for that refusal to be tried again: room for the poll, and
/// for the last try and the close that follows it. A refusal that comes
/// back with less left stands.
pub(super) const FINAL_COMMIT_RETRY_RESERVE: Duration = Duration::from_secs(2);

/// How long a consume loop waits before asking the schema registry again for
/// a record whose schema id it could not resolve: a transport failure, or a
/// 5xx after the client's own retries. The record is kept, not discarded, so
/// the only cost of a short interval is registry traffic during an outage.
#[cfg(feature = "kafka-schema-registry")]
pub(super) const REGISTRY_RETRY_DELAY: Duration = Duration::from_secs(1);

/// The longest commit interval `with_commit_interval` admits, on both the
/// group config and the consumer options.
///
/// The gate adds the interval to an `Instant`, so an unbounded value can
/// make that sum unrepresentable, and the fence threshold grows with four
/// intervals. An hour is already far past any sane commit cadence: the
/// interval bounds the replay window after a crash, and a group that
/// commits once an hour replays up to an hour of records on every restart.
/// Refused at the setter, and again where the receive loop reads the field
/// (`ConsumerOptions::kafka_commit_interval` is public), so the mistake is a
/// panic before any consumer is created and never a fault in the loop.
pub(super) const MAX_COMMIT_INTERVAL: Duration = Duration::from_secs(60 * 60);

// ---------------------------------------------------------------------------
// rdkafka producer / consumer tuning
//
// These are the librdkafka client-config values shove sets on every
// `ClientConfig::set("foo.ms", ...)` call. Kept here as `u32` so callers
// format the string once at the call site instead of leaving stringly-typed
// literals scattered through the backend.
// ---------------------------------------------------------------------------

/// Producer per-send timeout passed to librdkafka via `message.timeout.ms`.
/// Used by `KafkaClient::connect`'s default and MSK-IAM producer builders.
pub(super) const MESSAGE_TIMEOUT_MS: u32 = 5_000;

/// Consumer `session.timeout.ms`. The broker considers a group member dead
/// after this many ms without a heartbeat, triggering a rebalance. Must be
/// less than `MAX_POLL_INTERVAL_MS` (librdkafka enforces this).
pub(super) const SESSION_TIMEOUT_MS: u32 = 10_000;

/// Consumer `max.poll.interval.ms`. Upper bound on time between poll calls
/// before the broker boots the consumer from the group. Currently 5 minutes
/// — handlers that legitimately take longer should bump this via a future
/// `KafkaConsumerGroupConfig::with_max_poll_interval` knob (see review
/// follow-up: producer/consumer tuning knobs).
pub(super) const MAX_POLL_INTERVAL_MS: u32 = 300_000;

/// Consumer `fetch.min.bytes`. `1` returns from a fetch as soon as any data
/// is available, minimising latency for small-payload workloads.
pub(super) const FETCH_MIN_BYTES: u32 = 1;

/// Consumer `fetch.wait.max.ms`. Caps how long the broker holds a fetch
/// waiting for `fetch.min.bytes` to accumulate. Set to `50` so that
/// low-volume topics don't pay librdkafka's default 500 ms dwell.
pub(super) const FETCH_WAIT_MAX_MS: u32 = 50;

/// Consumer `fetch.queue.backoff.ms`: how long librdkafka waits before it
/// fetches a partition again once the partition's local queue reached
/// `queued.min.messages` or `queued.max.messages.kbytes`.
///
/// librdkafka's default is 1000 ms. The wait runs its full length even when
/// the application empties the queue meanwhile, so a consumer that works
/// through a backlog faster than the queue refills idles for the rest of each
/// second. With the default `queued.min.messages` of 100000 that caps a
/// consumer of one partition at about 100k messages per second. 25 ms
/// refetches a drained queue promptly, and a queue that stays full is checked
/// at most forty times a second per partition. Every consumer shove builds
/// uses it, and `with_fetch_queue_backoff_ms` replaces it.
pub(super) const FETCH_QUEUE_BACKOFF_MS: u32 = 25;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publisher_internal::assert_internal_keys_reserved;

    #[test]
    fn every_internal_header_is_reserved_by_validate_headers() {
        assert_internal_keys_reserved("Kafka", INTERNAL_HEADERS, &[]);
    }

    #[test]
    fn group_id_derivations_are_canonical() {
        assert_eq!(consumer_group_id("orders"), "orders-consumer");
        assert_eq!(consumer_group_id_fifo("orders"), "orders-fifo");
        assert_eq!(dlq_consumer_group_id("orders-dlq"), "orders-dlq-consumer");
    }

    #[test]
    fn scoped_group_ids_match_the_unscoped_ones_without_a_fan_out_group() {
        // `None` must be byte-identical to the historical derivation: an
        // existing deployment upgrading to this version keeps its group and
        // its committed offsets.
        assert_eq!(
            consumer_group_id_scoped("orders", None),
            consumer_group_id("orders")
        );
        assert_eq!(
            consumer_group_id_fifo_scoped("orders", None),
            consumer_group_id_fifo("orders")
        );
    }

    #[test]
    fn scoped_group_ids_namespace_by_fan_out_group() {
        assert_eq!(
            consumer_group_id_scoped("orders", Some("price-latest")),
            "orders-price-latest-consumer"
        );
        assert_eq!(
            consumer_group_id_fifo_scoped("orders", Some("price-latest")),
            "orders-price-latest-fifo"
        );
        // Two fan-out groups on one topic never collide — the property the
        // whole feature rests on.
        assert_ne!(
            consumer_group_id_scoped("orders", Some("a")),
            consumer_group_id_scoped("orders", Some("b"))
        );
    }

    #[test]
    fn dlq_drain_group_follows_the_namespaced_dlq_topic() {
        // The DLQ group needs no fan-out case of its own: it is derived from
        // the resolved DLQ topic, which `for_consumer_group` already
        // namespaced.
        assert_eq!(
            dlq_consumer_group_id("orders-price-latest-dlq"),
            "orders-price-latest-dlq-consumer"
        );
    }

    #[test]
    fn override_rebasing_appends_role_suffix() {
        // A `with_group_id` override is the base; FIFO/DLQ append their role
        // suffix so a custom group cannot re-collide on the auxiliary groups.
        assert_eq!(fifo_group_id_from_base("price-sink"), "price-sink-fifo");
        assert_eq!(dlq_group_id_from_base("price-sink"), "price-sink-dlq");
    }

    #[test]
    fn c_header_keys_match_their_str_twins() {
        for (c_key, key) in [
            (RETRY_COUNT_KEY, RETRY_COUNT_HEADER),
            (DEATH_REASON_KEY, DEATH_REASON_HEADER),
            (ORIGINAL_QUEUE_KEY, ORIGINAL_QUEUE_HEADER),
            (DEATH_COUNT_KEY, DEATH_COUNT_HEADER),
            (MESSAGE_ID_KEY, MESSAGE_ID_HEADER),
            (BASE_MESSAGE_ID_KEY, BASE_MESSAGE_ID_HEADER),
        ] {
            assert_eq!(c_key.to_bytes(), key.as_bytes());
        }
    }
}
