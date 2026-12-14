pub mod autoscaler;
mod backend;
mod broadcast;
mod client;
mod constants;
mod consumer;
mod consumer_group;
mod publisher;
mod topology;

pub use super::nats_common::connection::NatsConfig;
pub use autoscaler::{
    JetStreamStatsProvider, NatsAutoscalerBackend, NatsQueueStats, NatsQueueStatsProvider,
};
pub use client::NatsClient;
pub use consumer::NatsConsumer;
pub use consumer_group::{NatsConsumerGroup, NatsConsumerGroupConfig, NatsConsumerGroupRegistry};
pub use publisher::NatsPublisher;
pub use topology::NatsTopologyDeclarer;
