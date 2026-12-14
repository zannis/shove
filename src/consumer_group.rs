//! Public `ConsumerGroup<B, Ctx>` -- specialist harness for coordinated
//! consumer groups. Gated on `B: HasCoordinatedGroups`.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::autoscaler::AutoscalerConfig;
use crate::backend::RegistryImpl;
use crate::backend::capability::HasCoordinatedGroups;
use crate::broadcast::reject_broadcast;
use crate::consumer_supervisor::SupervisorOutcome;
use crate::error::{Result, ShoveError};
use crate::handler::MessageHandler;
#[cfg(feature = "kafka")]
use crate::markers::Kafka;
use crate::topic::{SequencedTopic, Topic};

/// The error a backend's `register_fifo` returns when its
/// `ConsumerGroupConfig` carries `concurrent_processing(true)`.
///
/// Shared so the three backends whose FIFO consumer is **serial** — Redis,
/// Kafka and NATS — refuse the flag with one wording instead of three copies
/// of the string. Each of those loops handles one message at a time (Redis and
/// NATS per shard, Kafka per assigned partition set), so the flag cannot be
/// honoured there: dispatching concurrently inside a shard is exactly what
/// would break the per-key ordering the caller asked for by using a sequenced
/// topic. Refusing at registration beats discarding the flag and leaving the
/// caller believing FIFO consumption runs concurrently.
///
/// Deliberately **not** used by RabbitMQ, which refuses the flag too but for a
/// different reason and so with different wording — see
/// [`reject_fifo_concurrency_prefetch_controlled`]. RabbitMQ's FIFO shard loop
/// is cross-key concurrent and per-key serialised, holding at most one
/// in-flight message per sequence key and bounding the rest by prefetch, so
/// concurrency there does not break ordering and *this* message would be false
/// of it.
///
/// Also not used by
/// [`ConsumerSupervisor::register_fifo`](crate::consumer_supervisor::ConsumerSupervisor::register_fifo),
/// which accepts the flag on every backend because `ConsumerOptions` defaults
/// it to `true` — a guard there would reject a default, unmodified config. That
/// leaves the flag a hard error via `consumer_group()` and silently inert via
/// `consumer_supervisor()` on Kafka and NATS; see that method's own doc for the
/// per-backend detail.
#[cfg(any(feature = "kafka", feature = "nats", feature = "redis-streams"))]
pub(crate) fn reject_fifo_concurrency(queue: &str) -> ShoveError {
    ShoveError::Topology(format!(
        "topic '{queue}' is sequenced; `concurrent_processing` on a FIFO consumer would \
         break per-key ordering. Drop `with_concurrent_processing(true)` or use \
         `register` for unsequenced topics."
    ))
}

/// The error RabbitMQ's `register_fifo` returns for
/// `concurrent_processing(true)`.
///
/// Same refusal as [`reject_fifo_concurrency`], different reason. RabbitMQ's
/// FIFO shard loop is *already* concurrent: it dispatches distinct sequence
/// keys in parallel, holds at most one in-flight message per key, and bounds
/// the total by `prefetch_count`. So the ordering argument the serial backends
/// give does not apply here, and stating it would be false. What is true is
/// that `concurrent_processing` is not the knob: the FIFO path never reads it,
/// and `prefetch_count` is what governs concurrency. Rejecting an explicitly
/// set flag beats discarding it, and the message points at the knob that does
/// work instead.
#[cfg(feature = "rabbitmq")]
pub(crate) fn reject_fifo_concurrency_prefetch_controlled(queue: &str) -> ShoveError {
    ShoveError::Topology(format!(
        "topic '{queue}' is sequenced; `concurrent_processing` is not the concurrency \
         control for a FIFO consumer — each shard already dispatches distinct sequence \
         keys concurrently and serialises each key, bounded by `prefetch_count`. Drop \
         `with_concurrent_processing(true)` and set `with_prefetch_count(n)` instead, \
         or use `register` for unsequenced topics."
    ))
}

/// The registry once the autoscaler task is gone. `None` means a clone of the
/// `Arc` outlived that task, which the contract of
/// [`HasCoordinatedGroups::spawn_autoscaler`] rules out.
fn reclaim_registry<R>(registry: Arc<Mutex<R>>) -> Option<R> {
    Arc::into_inner(registry).map(Mutex::into_inner)
}

pub struct ConsumerGroup<B: HasCoordinatedGroups, Ctx: Clone + Send + Sync + 'static = ()> {
    pub(crate) inner: B::RegistryImpl,
    client: B::Client,
    autoscaler: Option<AutoscalerConfig>,
    ctx: Ctx,
}

pub struct ConsumerGroupConfig<B: HasCoordinatedGroups> {
    pub(crate) inner: B::ConsumerGroupConfig,
}

impl<B: HasCoordinatedGroups> ConsumerGroupConfig<B> {
    pub fn new(inner: B::ConsumerGroupConfig) -> Self {
        Self { inner }
    }
}

impl<B: HasCoordinatedGroups> ConsumerGroup<B, ()> {
    pub(crate) fn new(inner: B::RegistryImpl, client: B::Client) -> Self {
        Self {
            inner,
            client,
            autoscaler: None,
            ctx: (),
        }
    }

    pub fn with_context<Ctx: Clone + Send + Sync + 'static>(
        self,
        ctx: Ctx,
    ) -> ConsumerGroup<B, Ctx> {
        ConsumerGroup {
            inner: self.inner,
            client: self.client,
            autoscaler: self.autoscaler,
            ctx,
        }
    }
}

impl<B: HasCoordinatedGroups, Ctx: Clone + Send + Sync + 'static> ConsumerGroup<B, Ctx> {
    /// Register a concurrent (unsequenced) topic handler.
    ///
    /// The backend **automatically declares** the required broker topology
    /// (queues, streams, topics, consumer groups — whatever the backend
    /// needs) before returning. Callers do **not** need to call
    /// `broker.topology().declare::<T>()` first; doing so is harmless but
    /// redundant. This guarantee holds across all backends (Redis, InMemory,
    /// RabbitMQ, NATS, Kafka, SQS). An
    /// [`external()`](crate::TopologyBuilder::external) topology opts its
    /// main stream or topic out of it: declaration only verifies the
    /// infra-owned resource, so this call fails fast when it is missing
    /// instead of creating it.
    ///
    /// Returns an error if:
    /// - `T` has a sequencing config — use [`register_fifo`] instead.
    /// - The topic is already registered in this registry.
    /// - Topology declaration fails (e.g. broker unreachable).
    ///
    /// [`register_fifo`]: Self::register_fifo
    pub async fn register<T, H>(
        &mut self,
        config: ConsumerGroupConfig<B>,
        factory: impl Fn() -> H + Send + Sync + 'static,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T, Context = Ctx>,
    {
        reject_broadcast::<T>("ConsumerGroup::register")?;
        if T::topology().sequencing().is_some() {
            return Err(ShoveError::Topology(format!(
                "topic '{}' has a sequencing config; `ConsumerGroup::register` \
                 would silently drop FIFO ordering. Use `register_fifo` instead.",
                T::topology().queue(),
            )));
        }
        self.inner
            .register::<T, H>(config.inner, factory, self.ctx.clone())
            .await
    }

    /// Register a FIFO (sequenced) topic handler.
    ///
    /// The backend **automatically declares** the required broker topology
    /// (queues, streams, shard queues, consumer groups — whatever the backend
    /// needs) before returning. Callers do **not** need to call
    /// `broker.topology().declare::<T>()` first; doing so is harmless but
    /// redundant. This guarantee holds across all backends (Redis, InMemory,
    /// RabbitMQ, NATS, Kafka, SQS), with no external-bind exception here:
    /// `build()` refuses `external()` on a sequenced topology, so a FIFO
    /// topology is always shove-owned.
    ///
    /// Returns an error if:
    /// - `T`'s topology has no sequencing config — use [`register`] instead.
    /// - The topic is already registered in this registry.
    /// - `config` sets `concurrent_processing(true)`. Every backend whose
    ///   `ConsumerGroupConfig` carries that flag refuses it here rather than
    ///   discarding it; the error names what to drop. (InMemory has no such
    ///   flag.) FIFO throughput scales by other means instead: the shard
    ///   fan-out on Redis, NATS and RabbitMQ, partition assignment across
    ///   instances on Kafka, and on RabbitMQ additionally `prefetch_count`,
    ///   which bounds how many distinct sequence keys run at once.
    /// - Topology declaration fails (e.g. broker unreachable).
    ///
    /// [`register`]: Self::register
    pub async fn register_fifo<T, H>(
        &mut self,
        config: ConsumerGroupConfig<B>,
        factory: impl Fn() -> H + Send + Sync + 'static,
    ) -> Result<()>
    where
        T: SequencedTopic,
        H: MessageHandler<T, Context = Ctx>,
    {
        // No broadcast guard needed here: `.broadcast()` and `.sequenced()`
        // cannot coexist (`build()` rejects the pair), so a broadcast topology
        // always fails the sequencing check just below.
        if T::topology().sequencing().is_none() {
            return Err(ShoveError::Topology(format!(
                "topic '{}' implements `SequencedTopic` but its topology has no \
                 sequencing config; `ConsumerGroup::register_fifo` would attach to \
                 FIFO shard queues that were never declared. Use `register` for \
                 unsequenced topics, or add `.sequenced(...)` to the topology.",
                T::topology().queue(),
            )));
        }
        self.inner
            .register_fifo::<T, H>(config.inner, factory, self.ctx.clone())
            .await
    }

    /// Set a default handler timeout applied to every group registered
    /// through this `ConsumerGroup` whose per-group config did not call
    /// `with_handler_timeout`. Per-group explicit settings always win.
    ///
    /// Must be called **before** [`register`] / [`register_fifo`]. Each
    /// backend resolves the effective handler timeout at registration
    /// time, so a call after the first registration silently has no
    /// effect on the already-registered group.
    ///
    /// `broker.consumer_group()` also constructs a fresh registry on
    /// every call, so a default set on one returned handle does not
    /// propagate to subsequent `broker.consumer_group()` results.
    ///
    /// [`register`]: Self::register
    /// [`register_fifo`]: Self::register_fifo
    pub fn with_default_handler_timeout(mut self, timeout: std::time::Duration) -> Self {
        assert!(
            !timeout.is_zero(),
            "default_handler_timeout must be positive"
        );
        self.inner.set_default_handler_timeout(timeout);
        self
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.inner.cancellation_token()
    }

    /// Enable autoscaling for this group. The autoscaler polls queue depth on
    /// `config.poll_interval` and scales consumers within the per-group
    /// `ConsumerGroupConfig` min/max range using `Stabilized<ThresholdStrategy>`.
    /// Its lifecycle is owned by [`run_until_timeout`](Self::run_until_timeout):
    /// it is stopped and joined before consumers drain. A panic in the
    /// autoscaler task (observed before the stop deadline) surfaces in the
    /// returned [`SupervisorOutcome`] as a panic.
    pub fn enable_autoscaling(mut self, config: AutoscalerConfig) -> Self {
        self.autoscaler = Some(config);
        self
    }

    pub async fn run_until_timeout<S>(self, signal: S, drain_timeout: Duration) -> SupervisorOutcome
    where
        S: Future<Output = ()> + Send + 'static,
    {
        let Some(config) = self.autoscaler else {
            return self.inner.run_until_timeout(signal, drain_timeout).await;
        };

        let mut inner = self.inner;
        // Token we race the external signal against; cancelling it cascades to
        // consumers exactly as the non-autoscaling path's broker token does.
        let consumer_token = inner.cancellation_token();
        // A backend whose autoscaler respawns members never stops on one ending.
        let member_exited = (!<B::RegistryImpl as RegistryImpl>::AUTOSCALER_RESPAWNS_MEMBERS)
            .then(|| inner.member_exited());
        inner.start_all();

        let registry = Arc::new(Mutex::new(inner));
        // Dedicated token so we can stop the autoscaler *before* draining
        // consumers (ordering required by the shutdown contract).
        let auto_token = CancellationToken::new();
        let handle =
            B::spawn_autoscaler(&self.client, registry.clone(), config, auto_token.clone());

        // Wait for the external signal or an externally-triggered cancel.
        let mut signal_task = tokio::spawn(signal);
        let member_exited = async move {
            match member_exited {
                Some(exited) => exited.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = consumer_token.cancelled() => {
                signal_task.abort();
                let _ = signal_task.await;
            }
            () = member_exited => {
                tracing::warn!("a consumer group member ended before shutdown; stopping the groups");
                signal_task.abort();
                let _ = signal_task.await;
            }
            res = &mut signal_task => { let _ = res; }
        }

        // Stop the autoscaler first; bounded-join so a stuck metrics poll can't
        // consume the drain budget. Count a panic observed before the deadline.
        auto_token.cancel();
        let grace = Duration::from_secs(1);
        let mut handle = handle;
        let autoscaler_panicked = tokio::select! {
            res = &mut handle => matches!(res, Err(e) if e.is_panic()),
            _ = tokio::time::sleep(grace) => {
                handle.abort();
                matches!(handle.await, Err(e) if e.is_panic())
            }
        };
        let autoscaler_panics = usize::from(autoscaler_panicked);

        // Broadcast shutdown to every registered group at once before draining,
        // matching the non-autoscaling lifecycle: the non-autoscaling path calls
        // broker_token.cancel() up-front so all group tokens are cancelled
        // concurrently before any sequential per-group drain begins.
        // Without this, drain_all_into cancels groups one at a time as it
        // iterates, so groups 2..N keep consuming until the sequential drain
        // reaches them.
        consumer_token.cancel();

        // The joined task's clone is gone, so a failed reclaim means another clone leaked.
        let Some(inner) = reclaim_registry(registry) else {
            tracing::error!(
                "a registry clone outlived the autoscaler task; consumers cancelled but not drained"
            );
            return SupervisorOutcome {
                errors: 1,
                panics: autoscaler_panics,
                timed_out: false,
            };
        };

        let mut outcome = inner.drain_until_timeout(drain_timeout).await;
        outcome.panics = outcome.panics.saturating_add(autoscaler_panics);
        outcome
    }
}

#[cfg(feature = "kafka")]
#[cfg_attr(docsrs, doc(cfg(feature = "kafka")))]
impl<Ctx: Clone + Send + Sync + 'static> ConsumerGroup<Kafka, Ctx> {
    /// Replication factor applied to every topic auto-declared when a group is
    /// registered via [`register`](Self::register) / [`register_fifo`](Self::register_fifo).
    /// Defaults to `1` (single-broker dev) when unset; production clusters
    /// should set `>= 3`. Mirrors [`with_default_handler_timeout`](Self::with_default_handler_timeout):
    /// a registry-level default reached directly from `broker.consumer_group()`
    /// instead of only via the low-level `KafkaConsumerGroupRegistry`.
    ///
    /// # Panics
    ///
    /// Panics if `n < 1`.
    pub fn with_default_replication_factor(mut self, n: i32) -> Self {
        self.inner = self.inner.with_default_replication_factor(n);
        self
    }
}

#[cfg(all(test, feature = "inmemory"))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use serde::{Deserialize, Serialize};
    use tokio::sync::Mutex;

    use super::reclaim_registry;
    use crate::autoscaler::AutoscalerConfig;
    use crate::define_sequenced_topic;
    use crate::define_topic;
    use crate::inmemory::{InMemoryConfig, InMemoryConsumerGroupConfig};
    use crate::topic::SequencedTopic;
    use crate::topology::{SequenceFailure, TopologyBuilder};
    use crate::{
        Broker, ConsumerGroupConfig, InMemory, MessageHandler, MessageMetadata, Outcome, ShoveError,
    };

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct LedgerEntry {
        account_id: String,
    }

    define_sequenced_topic!(
        Ledger,
        LedgerEntry,
        |msg| msg.account_id.clone(),
        TopologyBuilder::new("ledger-test")
            .sequenced(SequenceFailure::FailAll)
            .hold_queue(Duration::from_millis(50))
            .dlq()
            .build()
    );

    struct NoopHandler;
    impl MessageHandler<Ledger> for NoopHandler {
        type Context = ();
        async fn handle(&self, _: LedgerEntry, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    #[test]
    fn reclaim_registry_returns_the_value_to_a_sole_owner() {
        let registry = Arc::new(Mutex::new(7u32));
        assert_eq!(reclaim_registry(registry), Some(7));
    }

    #[test]
    fn reclaim_registry_refuses_while_a_clone_survives() {
        let registry = Arc::new(Mutex::new(7u32));
        let survivor = Arc::clone(&registry);
        assert_eq!(reclaim_registry(registry), None);
        drop(survivor);
    }

    #[tokio::test]
    async fn register_rejects_sequenced_topic() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut group = broker.consumer_group();
        let result = group
            .register::<Ledger, _>(
                ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::new(1..=1)),
                || NoopHandler,
            )
            .await;

        match result {
            Err(ShoveError::Topology(msg)) => {
                assert!(
                    msg.contains("sequencing config") && msg.contains("register_fifo"),
                    "unexpected error message: {msg}"
                );
            }
            other => panic!("expected Topology error, got {other:?}"),
        }

        // Drain shouldn't hang on a group that never registered anything.
        let outcome = group
            .run_until_timeout(std::future::ready(()), Duration::from_millis(100))
            .await;
        assert_eq!(outcome.exit_code(), 0);
    }

    #[tokio::test]
    async fn register_fifo_drains_through_run_until_timeout() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut group = broker.consumer_group();
        group
            .register_fifo::<Ledger, _>(
                ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::default()),
                || NoopHandler,
            )
            .await
            .expect("register_fifo");

        let outcome = group
            .run_until_timeout(std::future::ready(()), Duration::from_millis(500))
            .await;
        assert_eq!(outcome.exit_code(), 0);
    }

    #[tokio::test]
    async fn with_default_handler_timeout_chains_and_runs_clean() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut group = broker
            .consumer_group()
            .with_default_handler_timeout(Duration::from_secs(5));
        group
            .register_fifo::<Ledger, _>(
                ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::default()),
                || NoopHandler,
            )
            .await
            .expect("register_fifo");

        let outcome = group
            .run_until_timeout(std::future::ready(()), Duration::from_millis(500))
            .await;
        assert_eq!(outcome.exit_code(), 0);
    }

    #[tokio::test]
    #[should_panic(expected = "default_handler_timeout must be positive")]
    async fn with_default_handler_timeout_zero_panics() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        let _ = broker
            .consumer_group()
            .with_default_handler_timeout(Duration::ZERO);
    }

    // Two unsequenced topics used by the two-group autoscaling shutdown test.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct AlphaEvent {
        id: u32,
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct BetaEvent {
        id: u32,
    }

    define_topic!(
        AlphaTopic,
        AlphaEvent,
        TopologyBuilder::new("alpha-autoscale-test").build()
    );
    define_topic!(
        BetaTopic,
        BetaEvent,
        TopologyBuilder::new("beta-autoscale-test").build()
    );

    struct AlphaHandler;
    impl MessageHandler<AlphaTopic> for AlphaHandler {
        type Context = ();
        async fn handle(&self, _: AlphaEvent, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    struct BetaHandler;
    impl MessageHandler<BetaTopic> for BetaHandler {
        type Context = ();
        async fn handle(&self, _: BetaEvent, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    /// Regression test for the autoscaling broadcast-cancel fix.
    ///
    /// Two groups are registered, autoscaling is enabled, and an immediate
    /// shutdown signal is sent. With the fix, `consumer_token.cancel()` is
    /// called before `drain_until_timeout`, broadcasting shutdown to BOTH
    /// group tokens at once. Without the fix, groups are cancelled sequentially
    /// inside `drain_all_into`, which means group 2's token is not cancelled
    /// until after group 1 fully drains.
    ///
    /// This test verifies a clean outcome (exit_code 0, not timed out) within
    /// a drain_timeout that is sufficient for concurrent cancellation but would
    /// be tight for sequential cancellation if consumers were doing slow work.
    /// With an empty queue the consumers are idle, so the timing difference is
    /// not observable here; what the test guarantees is that the two-group
    /// autoscaling shutdown path completes correctly and reports a clean outcome.
    #[tokio::test]
    async fn autoscaling_two_groups_broadcast_cancel_before_drain() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");

        let mut group = broker.consumer_group();
        group
            .register::<AlphaTopic, _>(
                ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::new(1..=2)),
                || AlphaHandler,
            )
            .await
            .expect("register AlphaTopic");
        group
            .register::<BetaTopic, _>(
                ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::new(1..=2)),
                || BetaHandler,
            )
            .await
            .expect("register BetaTopic");

        // Immediate signal: shutdown fires before any polling cycle.
        let outcome = group
            .enable_autoscaling(AutoscalerConfig {
                poll_interval: Duration::from_millis(50),
                ..AutoscalerConfig::default()
            })
            .run_until_timeout(std::future::ready(()), Duration::from_millis(500))
            .await;

        assert_eq!(
            outcome.exit_code(),
            0,
            "two-group autoscaling shutdown must be clean: {outcome:?}"
        );
        assert!(
            !outcome.timed_out,
            "drain must not time out with broadcast cancel: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn enable_autoscaling_runs_and_drains_clean() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut group = broker.consumer_group();
        group
            .register_fifo::<Ledger, _>(
                ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::default()),
                || NoopHandler,
            )
            .await
            .expect("register_fifo");

        let outcome = group
            .enable_autoscaling(AutoscalerConfig {
                poll_interval: Duration::from_millis(50),
                ..AutoscalerConfig::default()
            })
            .run_until_timeout(
                async { tokio::time::sleep(Duration::from_millis(150)).await },
                Duration::from_millis(500),
            )
            .await;
        assert_eq!(outcome.exit_code(), 0);
    }
}
