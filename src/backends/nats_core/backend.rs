//! Binds the `NatsCore` marker to the core NATS implementation types.

use crate::backend::capability::{HasBatchConsumption, HasBroadcast};
use crate::backend::{Backend, sealed};
use crate::error::Result;
use crate::markers::NatsCore;
use crate::topology::QueueTopology;

use super::autoscaler::{NatsCoreAutoscalerBackend, NatsCoreStatsProvider};
use super::batch::NatsCoreBatchConsumer;
use super::broadcast::NatsCoreBroadcast;
use super::client::{NatsCoreClient, NatsCoreConfig};
use super::consumer::{NatsCoreConsumer, refuse_reconnect_limit};
use super::publisher::NatsCorePublisher;
use super::topology::{NatsCoreTopologyDeclarer, validate_core_topology};

impl sealed::Sealed for NatsCore {}

impl Backend for NatsCore {
    type Config = NatsCoreConfig;
    type Client = NatsCoreClient;

    type PublisherImpl = NatsCorePublisher;
    type ConsumerImpl = NatsCoreConsumer;
    type TopologyImpl = NatsCoreTopologyDeclarer;
    type AutoscalerImpl = NatsCoreAutoscalerBackend;
    type QueueStatsImpl = NatsCoreStatsProvider;

    async fn connect(config: Self::Config) -> Result<Self::Client> {
        NatsCoreClient::connect(&config).await
    }

    async fn make_publisher(client: &Self::Client) -> Result<Self::PublisherImpl> {
        Ok(NatsCorePublisher::new(client.clone()))
    }

    fn make_consumer(client: &Self::Client) -> Self::ConsumerImpl {
        NatsCoreConsumer::new(client.clone())
    }

    fn make_declarer(client: &Self::Client) -> Self::TopologyImpl {
        NatsCoreTopologyDeclarer::new(client.clone())
    }

    fn make_autoscaler(_client: &Self::Client) -> Self::AutoscalerImpl {
        NatsCoreAutoscalerBackend::new()
    }

    fn make_stats_provider(_client: &Self::Client) -> Self::QueueStatsImpl {
        NatsCoreStatsProvider::new()
    }

    async fn close(client: &Self::Client) {
        client.shutdown().await;
    }

    async fn ping(client: &Self::Client, timeout: std::time::Duration) -> Result<()> {
        client.ping(timeout).await
    }

    fn check_topology(topology: &QueueTopology) -> Result<()> {
        validate_core_topology(topology)
    }

    fn check_reconnect_limit(max_reconnect_attempts: Option<u32>) -> Result<()> {
        refuse_reconnect_limit(max_reconnect_attempts)
    }
}

impl HasBroadcast for NatsCore {
    type BroadcastImpl = NatsCoreBroadcast;

    fn make_broadcast(client: &Self::Client) -> Self::BroadcastImpl {
        NatsCoreBroadcast::new(client.clone())
    }
}

impl HasBatchConsumption for NatsCore {
    type BatchConsumerImpl = NatsCoreBatchConsumer;

    fn make_batch_consumer(client: &Self::Client) -> Self::BatchConsumerImpl {
        NatsCoreBatchConsumer::new(client.clone())
    }
}
