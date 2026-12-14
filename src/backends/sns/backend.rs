//! Backend / impl-trait registrations for the SQS backend.
//!
//! Binds the Sqs marker (`crate::markers::Sqs`) to the concrete types in
//! this module via `impl Backend`, plus the five `pub(crate)` impl-trait
//! bodies that carry the real work.
//!
//! SQS deliberately does **not** implement `HasCoordinatedGroups`: the
//! "group" is N parallel independent pollers on one queue, which is
//! covered by `Broker<Sqs>::consumer_supervisor()`. A `compile_fail`
//! doctest in `tests/sqs_no_consumer_group.rs` pins this property.
//!
//! ## Consumer paths and autoscaling
//!
//! SQS exposes two consumer paths with different autoscaling implications:
//!
//! * **`Broker<Sqs>::consumer_supervisor()`** — spawns a fixed number of
//!   independent pollers. These tasks are not tracked by any
//!   `SqsConsumerGroupRegistry`, so `Broker<Sqs>::autoscaler()` observes
//!   zero groups and cannot scale when this path is used.
//!
//! * **`SqsConsumerGroupRegistry`** — manages dynamically-scaled groups of
//!   consumers with configurable min/max bounds. This is the only path
//!   compatible with `Broker<Sqs>::autoscaler()`:
//!
//!   ```ignore
//!   let mut registry = SqsConsumerGroupRegistry::new(client);
//!   registry.register::<MyTopic, _>(config, factory, ctx).await?;
//!   registry.start_all();
//!   ```
//!
//! The whole `crate::backends::sns` module is gated on `pub-aws-sns`;
//! this file is further gated on `aws-sns-sqs` by `mod.rs` so the
//! SQS-specific types (`SqsConsumer`, `SqsAutoscalerBackend`, …) are
//! available.

use std::sync::Arc;

use tokio::sync::Mutex;

use crate::autoscale_metrics::AutoscaleMetrics;
use crate::backend::{
    AutoscalerBackendImpl, Backend, BatchConsumerImpl, BatchConsumerOptionsInner, ConsumerImpl,
    ConsumerOptionsInner, QueueStatsProviderImpl, TopologyImpl,
    capability::{HasAutoscaling, HasBatchConsumption},
    sealed,
};
use crate::error::Result;
use crate::handler::{BatchMessageHandler, MessageHandler};
use crate::markers::Sqs;
use crate::topic::{NotSequenced, SequencedTopic, Topic};

use super::autoscaler::SqsAutoscalerBackend;
use super::client::{SnsClient, SnsConfig};
use super::consumer::SqsConsumer;
use super::publisher::SnsPublisher;
use super::registry::SqsConsumerGroupRegistry;
use super::stats::SqsQueueStatsProvider;
use super::topology::SnsTopologyDeclarer;

// ---------------------------------------------------------------------------
// Marker bindings
// ---------------------------------------------------------------------------

impl sealed::Sealed for Sqs {}

impl HasAutoscaling for Sqs {
    type AutoscalerImpl = SqsAutoscalerBackend<SqsQueueStatsProvider>;
    type QueueStatsImpl = SqsQueueStatsProvider;

    fn make_autoscaler(client: &Self::Client) -> Self::AutoscalerImpl {
        let stats_provider =
            SqsQueueStatsProvider::new(client.clone(), client.queue_registry().clone());
        let registry = Arc::new(Mutex::new(SqsConsumerGroupRegistry::new(client.clone())));
        SqsAutoscalerBackend::new(stats_provider, registry)
    }

    fn make_stats_provider(client: &Self::Client) -> Self::QueueStatsImpl {
        SqsQueueStatsProvider::new(client.clone(), client.queue_registry().clone())
    }
}

impl Backend for Sqs {
    type Config = SnsConfig;
    type Client = SnsClient;

    type PublisherImpl = SnsPublisher;
    type ConsumerImpl = SqsConsumer;
    type TopologyImpl = SnsTopologyDeclarer;

    async fn connect(config: Self::Config) -> Result<Self::Client> {
        SnsClient::new(&config).await
    }

    async fn make_publisher(client: &Self::Client) -> Result<Self::PublisherImpl> {
        Ok(SnsPublisher::new(
            client.clone(),
            client.topic_registry().clone(),
        ))
    }

    fn make_consumer(client: &Self::Client) -> Self::ConsumerImpl {
        SqsConsumer::new(client.clone(), client.queue_registry().clone())
    }

    fn make_declarer(client: &Self::Client) -> Self::TopologyImpl {
        SnsTopologyDeclarer::new(client.clone())
    }

    async fn close(client: &Self::Client) {
        client.shutdown().await;
    }

    async fn ping(client: &Self::Client, timeout: std::time::Duration) -> Result<()> {
        client.ping(timeout).await
    }
}

// ---------------------------------------------------------------------------
// ConsumerImpl — delegate through the existing `Consumer` trait (Context = ())
// ---------------------------------------------------------------------------

impl ConsumerImpl for SqsConsumer {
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
        SqsConsumer::run_with_inner::<T, H>(self, handler, ctx, options).await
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
        SqsConsumer::run_fifo_with_inner::<T, H>(self, handler, ctx, options).await
    }

    async fn run_dlq<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        _options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        // SQS DLQ consumer does not enforce max_message_size — SQS already
        // bounds individual message size at 256 KiB (broker-side).
        SqsConsumer::run_dlq::<T, H>(self, handler, ctx).await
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
        SqsConsumer::spawn_fifo_shards::<T, H>(self, handler, ctx, options).await
    }
}

// ---------------------------------------------------------------------------
// HasBatchConsumption / BatchConsumerImpl — same consumer type as every
// other SQS path; see `consumer.rs`'s "Batch consumption" module doc for the
// 10-message cap and the rest of the loop's contract.
// ---------------------------------------------------------------------------

impl HasBatchConsumption for Sqs {
    type BatchConsumerImpl = SqsConsumer;

    fn make_batch_consumer(client: &Self::Client) -> Self::BatchConsumerImpl {
        SqsConsumer::new(client.clone(), client.queue_registry().clone())
    }
}

impl BatchConsumerImpl for SqsConsumer {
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
        SqsConsumer::run_batch_with_inner::<T, H>(self, handler, ctx, options).await
    }
}

// ---------------------------------------------------------------------------
// TopologyImpl — delegate through the existing `TopologyDeclarer` impl
// ---------------------------------------------------------------------------

impl TopologyImpl for SnsTopologyDeclarer {
    async fn declare<T: Topic>(&self) -> Result<()> {
        SnsTopologyDeclarer::declare(self, T::topology()).await
    }
}

// ---------------------------------------------------------------------------
// AutoscalerBackendImpl — trait has no methods in Phase 4
// ---------------------------------------------------------------------------

impl AutoscalerBackendImpl for SqsAutoscalerBackend<SqsQueueStatsProvider> {}

// ---------------------------------------------------------------------------
// QueueStatsProviderImpl — map the SQS stats to AutoscaleMetrics
// ---------------------------------------------------------------------------

impl QueueStatsProviderImpl for SqsQueueStatsProvider {
    async fn snapshot(&self, queue: &str) -> Result<AutoscaleMetrics> {
        use super::stats::SqsQueueStatsProviderTrait;
        let stats = self.get_queue_stats(queue).await?;
        Ok(AutoscaleMetrics {
            backlog: Some(stats.messages_ready),
            inflight: Some(stats.messages_not_visible),
            throughput_per_sec: None,
            processing_latency: None,
        })
    }
}
