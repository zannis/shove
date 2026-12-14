//! Backend / impl-trait registrations for the NATS backend.
//!
//! Binds the NatsJetStream marker (`crate::markers::NatsJetStream`) to the concrete
//! types in this module via `impl Backend` and `impl HasCoordinatedGroups`,
//! plus the six `pub(crate)` impl-trait bodies that carry the real work.
//!
//! The whole `crate::backends::nats` module is already gated on the
//! `nats` feature at the parent (`crate::backends`); no per-file cfg
//! is needed here.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::autoscale_metrics::AutoscaleMetrics;
use crate::autoscaler::AutoscalerConfig;
use crate::backend::broadcast::refuse_start_other_than_tail;
use crate::backend::{
    AutoscalerBackendImpl, Backend, BatchConsumerImpl, BatchConsumerOptionsInner, BroadcastImpl,
    ConsumerImpl, ConsumerOptionsInner, QueueStatsProviderImpl, RegistryImpl, TopologyImpl,
    capability::{HasAutoscaling, HasBatchConsumption, HasBroadcast, HasCoordinatedGroups},
    sealed,
};
use crate::consumer_supervisor::{ShutdownTally, SupervisorOutcome};
use crate::error::Result;
use crate::handler::{BatchMessageHandler, MessageHandler};
use crate::markers::NatsJetStream;
use crate::topic::{NotSequenced, SequencedTopic, Topic};

use super::autoscaler::{JetStreamStatsProvider, NatsAutoscalerBackend, NatsQueueStatsProvider};
use super::client::NatsClient;
use super::consumer::NatsConsumer;
use super::consumer_group::{NatsConsumerGroupConfig, NatsConsumerGroupRegistry};
use super::publisher::NatsPublisher;
use super::topology::NatsTopologyDeclarer;
use crate::backends::nats_common::connection::NatsConfig;

// ---------------------------------------------------------------------------
// Marker bindings
// ---------------------------------------------------------------------------

impl sealed::Sealed for NatsJetStream {}

impl Backend for NatsJetStream {
    type Config = NatsConfig;
    type Client = NatsClient;

    type PublisherImpl = NatsPublisher;
    type ConsumerImpl = NatsConsumer;
    type TopologyImpl = NatsTopologyDeclarer;

    async fn connect(config: Self::Config) -> Result<Self::Client> {
        NatsClient::connect(&config).await
    }

    async fn make_publisher(client: &Self::Client) -> Result<Self::PublisherImpl> {
        NatsPublisher::new(client.clone()).await
    }

    fn make_consumer(client: &Self::Client) -> Self::ConsumerImpl {
        NatsConsumer::new(client.clone())
    }

    fn make_declarer(client: &Self::Client) -> Self::TopologyImpl {
        NatsTopologyDeclarer::new(client.clone())
    }

    async fn close(client: &Self::Client) {
        client.shutdown().await;
    }

    async fn ping(client: &Self::Client, timeout: std::time::Duration) -> Result<()> {
        client.ping(timeout).await
    }
}

impl HasAutoscaling for NatsJetStream {
    type AutoscalerImpl = NatsAutoscalerBackend<JetStreamStatsProvider>;
    type QueueStatsImpl = JetStreamStatsProvider;

    fn make_autoscaler(client: &Self::Client) -> Self::AutoscalerImpl {
        use std::sync::Arc;
        use tokio::sync::Mutex;
        let registry = Arc::new(Mutex::new(NatsConsumerGroupRegistry::new(client.clone())));
        NatsAutoscalerBackend::new(client.clone(), registry)
    }

    fn make_stats_provider(client: &Self::Client) -> Self::QueueStatsImpl {
        JetStreamStatsProvider::new(client.clone())
    }
}

impl HasCoordinatedGroups for NatsJetStream {
    type ConsumerGroupConfig = NatsConsumerGroupConfig;
    type RegistryImpl = NatsConsumerGroupRegistry;

    fn make_registry(client: &Self::Client) -> Self::RegistryImpl {
        NatsConsumerGroupRegistry::new(client.clone())
    }

    fn spawn_autoscaler(
        client: &Self::Client,
        registry: Arc<Mutex<Self::RegistryImpl>>,
        config: AutoscalerConfig,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let mut autoscaler = NatsAutoscalerBackend::autoscaler(client.clone(), registry, config);
        tokio::spawn(async move { autoscaler.run(shutdown).await })
    }
}

// ---------------------------------------------------------------------------
// ConsumerImpl — delegate through the existing `Consumer` trait (Context = ())
// ---------------------------------------------------------------------------

impl HasBroadcast for NatsJetStream {
    // Same type as the competing-consumer path: a broadcast subscription is
    // another delivery loop over the same stream, differing in the consumer it
    // creates (ephemeral, `AckPolicy::None`, `DeliverPolicy::New`) rather than
    // in what it needs from the client.
    type BroadcastImpl = NatsConsumer;

    fn make_broadcast(client: &Self::Client) -> Self::BroadcastImpl {
        NatsConsumer::new(client.clone())
    }
}

impl HasBatchConsumption for NatsJetStream {
    // Same consumer type as the competing-consumer and broadcast paths —
    // `run_batch` needs no state `run`/`run_broadcast` don't already carry.
    type BatchConsumerImpl = NatsConsumer;

    fn make_batch_consumer(client: &Self::Client) -> Self::BatchConsumerImpl {
        NatsConsumer::new(client.clone())
    }
}

impl BatchConsumerImpl for NatsConsumer {
    async fn run_batch<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: BatchConsumerOptionsInner,
    ) -> Result<()>
    where
        T: NotSequenced,
        H: BatchMessageHandler<T>,
    {
        NatsConsumer::run_batch_inner::<T, H>(self, handler, ctx, options).await
    }
}

impl BroadcastImpl for NatsConsumer {
    async fn run_broadcast<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        NatsConsumer::run_broadcast_with_inner::<T, H>(self, handler, ctx, options).await
    }

    fn check_options(queue: &str, options: &ConsumerOptionsInner) -> Result<()> {
        refuse_start_other_than_tail(
            "NATS JetStream",
            queue,
            options,
            "the ephemeral consumer is created at `DeliverPolicy::New` on this version",
        )
    }
}

impl ConsumerImpl for NatsConsumer {
    async fn run<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        NatsConsumer::run_with_inner::<T, H>(self, handler, ctx, options).await
    }

    async fn run_fifo<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        NatsConsumer::run_fifo_with_inner::<T, H>(self, handler, ctx, options).await
    }

    async fn run_dlq<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        NatsConsumer::run_dlq_with_inner::<T, H>(self, handler, ctx, options).await
    }

    async fn spawn_fifo_shards<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<Vec<tokio::task::JoinHandle<Result<()>>>>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        NatsConsumer::spawn_fifo_shards::<T, H>(self, handler, ctx, options).await
    }
}

// ---------------------------------------------------------------------------
// TopologyImpl — delegate through the existing `TopologyDeclarer` impl
// ---------------------------------------------------------------------------

impl TopologyImpl for NatsTopologyDeclarer {
    async fn declare<T: Topic>(&self) -> Result<()> {
        NatsTopologyDeclarer::declare(self, T::topology()).await
    }
}

// ---------------------------------------------------------------------------
// AutoscalerBackendImpl — trait has no methods in Phase 4
// ---------------------------------------------------------------------------

impl AutoscalerBackendImpl for NatsAutoscalerBackend<JetStreamStatsProvider> {}

// ---------------------------------------------------------------------------
// QueueStatsProviderImpl — map the JetStream stats to AutoscaleMetrics
// ---------------------------------------------------------------------------

impl QueueStatsProviderImpl for JetStreamStatsProvider {
    async fn snapshot(&self, queue: &str) -> Result<AutoscaleMetrics> {
        let stats = self.get_queue_stats(queue).await?;
        Ok(AutoscaleMetrics {
            backlog: Some(stats.messages_pending),
            inflight: Some(stats.messages_ack_pending),
            throughput_per_sec: None,
            processing_latency: None,
        })
    }
}

// ---------------------------------------------------------------------------
// RegistryImpl — thin forward over existing inherent `register`, plus
// the new `cancellation_token` and `run_until_timeout` methods.
// ---------------------------------------------------------------------------

impl RegistryImpl for NatsConsumerGroupRegistry {
    type GroupConfig = NatsConsumerGroupConfig;

    async fn register<T, H>(
        &mut self,
        config: Self::GroupConfig,
        factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        NatsConsumerGroupRegistry::register::<T, H>(self, config, factory, ctx).await
    }

    async fn register_fifo<T, H>(
        &mut self,
        config: Self::GroupConfig,
        factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> Result<()>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        NatsConsumerGroupRegistry::register_fifo::<T, H>(self, config, factory, ctx).await
    }

    fn cancellation_token(&self) -> CancellationToken {
        self.client_shutdown_token()
    }

    fn set_default_handler_timeout(&mut self, timeout: std::time::Duration) {
        self.default_handler_timeout = Some(timeout);
    }

    fn start_all(&mut self) {
        NatsConsumerGroupRegistry::start_all(self);
    }

    async fn drain_until_timeout(mut self, drain_timeout: Duration) -> SupervisorOutcome {
        let mut tally = ShutdownTally::default();
        match tokio::time::timeout(drain_timeout, self.drain_all_into(&mut tally)).await {
            Ok(()) => SupervisorOutcome {
                errors: tally.errors,
                panics: tally.panics,
                timed_out: false,
            },
            Err(_) => {
                tracing::warn!(
                    timeout_ms = u64::try_from(drain_timeout.as_millis()).unwrap_or(u64::MAX),
                    "drain timeout elapsed; aborting surviving consumer tasks"
                );
                self.abort_all_remaining_into(&mut tally).await;
                SupervisorOutcome {
                    errors: tally.errors,
                    panics: tally.panics,
                    timed_out: true,
                }
            }
        }
    }

    async fn run_until_timeout<S>(mut self, signal: S, drain_timeout: Duration) -> SupervisorOutcome
    where
        S: Future<Output = ()> + Send + 'static,
    {
        self.start_all();

        let broker_token = self.client_shutdown_token();
        let signal_handle = tokio::spawn(signal);
        tokio::select! {
            _ = broker_token.cancelled() => {}
            res = signal_handle => {
                let _ = res;
                broker_token.cancel();
            }
        }

        self.drain_until_timeout(drain_timeout).await
    }
}

#[cfg(test)]
mod broadcast_start_guard_tests {
    use super::*;
    use crate::backend::{BroadcastImpl, ConsumerOptionsInner};
    use crate::broadcast::BroadcastStart;
    use crate::error::ShoveError;
    use tokio_util::sync::CancellationToken;

    fn options(start: Option<BroadcastStart>) -> ConsumerOptionsInner {
        let mut options = ConsumerOptionsInner::defaults_with_shutdown(CancellationToken::new());
        options.broadcast_start = start;
        options
    }

    /// The subscription starts at the tail only on this version, so
    /// `subscribe()` refuses `Head` and `Timestamp` with this backend's name
    /// and its reason, and admits an unset or `Tail` start.
    #[test]
    fn broadcast_subscribe_refuses_head_and_timestamp() {
        for start in [None, Some(BroadcastStart::Tail)] {
            <NatsConsumer as BroadcastImpl>::check_options("cache-invalidations", &options(start))
                .expect("the tail changes nothing and passes");
        }
        for start in [
            BroadcastStart::Head,
            BroadcastStart::Timestamp(1_700_000_000_000),
        ] {
            let err = <NatsConsumer as BroadcastImpl>::check_options(
                "cache-invalidations",
                &options(Some(start)),
            )
            .expect_err("a start this backend cannot honour is refused at subscribe()");
            let ShoveError::Topology(msg) = err else {
                panic!("expected ShoveError::Topology, got {err:?}");
            };
            assert!(msg.contains("cache-invalidations"), "{msg}");
            assert!(
                msg.contains(&format!("with_broadcast_start({start:?})")),
                "{msg}"
            );
            assert!(msg.contains("NATS JetStream"), "{msg}");
            assert!(msg.contains("DeliverPolicy::New"), "{msg}");
            assert!(msg.contains("BroadcastStart::Tail"), "{msg}");
        }
    }
}
