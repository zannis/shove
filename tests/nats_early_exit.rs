//! A consumer that ends before shutdown ends the harness running it, against
//! a real NATS JetStream server: a consumer group whose member fails, and a
//! FIFO drive whose shard fails. An autoscaled group keeps running instead,
//! because its autoscaler respawns the member.

#![cfg(feature = "nats")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_nats::jetstream::consumer::push;
use serde::{Deserialize, Serialize};
use shove::autoscaler::AutoscalerConfig;
use shove::broker::Broker;
use shove::consumer::ConsumerOptions;
use shove::consumer_group::{ConsumerGroup, ConsumerGroupConfig};
use shove::handler::MessageHandler;
use shove::markers::NatsJetStream;
use shove::metadata::MessageMetadata;
use shove::nats::{NatsClient, NatsConfig, NatsConsumer, NatsConsumerGroupConfig};
use shove::outcome::Outcome;
use shove::topology::{SequenceFailure, TopologyBuilder};
use shove::{SequencedTopic as _, SupervisorOutcome, Topic};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

const RETURNS_WITHIN: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Msg {
    key: String,
}

shove::define_topic!(
    Doomed,
    Msg,
    TopologyBuilder::new("early-exit-doomed").build()
);

shove::define_topic!(
    Healthy,
    Msg,
    TopologyBuilder::new("early-exit-healthy").build()
);

shove::define_sequenced_topic!(
    Sharded,
    Msg,
    |msg: &Msg| msg.key.clone(),
    TopologyBuilder::new("early-exit-sharded")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(2)
        .allow_message_loss()
        .build()
);

/// Acks everything.
#[derive(Clone, Default)]
struct Noop;

impl<T: Topic<Message = Msg>> MessageHandler<T> for Noop {
    type Context = ();
    async fn handle(&self, _: Msg, _: MessageMetadata, _: &()) -> Outcome {
        Outcome::Ack
    }
}

async fn start() -> (ContainerAsync<NatsContainer>, NatsClient) {
    let container = NatsContainer::default()
        .with_cmd(&NatsServerCmd::default().with_jetstream())
        .start()
        .await
        .expect("start NATS");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(4222).await.expect("port");
    let client =
        NatsClient::connect_with_retry(&NatsConfig::new(format!("nats://{host}:{port}")), 10)
            .await
            .expect("connect to NATS");
    (container, client)
}

fn one_member() -> ConsumerGroupConfig<NatsJetStream> {
    ConsumerGroupConfig::new(NatsConsumerGroupConfig::new(1..=1))
}

/// Registers a group whose stream is then deleted, so its member fails at
/// start with no shutdown asked for, next to a healthy group.
async fn doomed_and_healthy(
    broker: &Broker<NatsJetStream>,
    client: &NatsClient,
) -> ConsumerGroup<NatsJetStream> {
    let mut group = broker.consumer_group();
    group
        .register::<Doomed, _>(one_member(), || Noop)
        .await
        .expect("register the doomed group");
    group
        .register::<Healthy, _>(one_member(), || Noop)
        .await
        .expect("register the healthy group");
    client
        .jetstream()
        .delete_stream(Doomed::topology().queue())
        .await
        .expect("delete the doomed stream");
    group
}

#[tokio::test]
async fn group_returns_when_a_member_fails_without_a_signal() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    let group = doomed_and_healthy(&broker, &client).await;

    let outcome = tokio::time::timeout(
        RETURNS_WITHIN,
        group.run_until_timeout(std::future::pending(), Duration::from_secs(10)),
    )
    .await
    .expect("the group returns without a signal");

    assert_eq!(
        outcome,
        SupervisorOutcome {
            errors: 1,
            panics: 0,
            timed_out: false,
        }
    );
    broker.close().await;
}

#[tokio::test]
async fn autoscaled_group_keeps_running_past_a_member_that_fails() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    let group = doomed_and_healthy(&broker, &client)
        .await
        .enable_autoscaling(AutoscalerConfig {
            poll_interval: Duration::from_millis(100),
            ..AutoscalerConfig::default()
        });
    let ran_for = Duration::from_secs(2);
    let started = tokio::time::Instant::now();

    let outcome = tokio::time::timeout(
        RETURNS_WITHIN,
        group.run_until_timeout(tokio::time::sleep(ran_for), Duration::from_secs(10)),
    )
    .await
    .expect("the group returns once signalled");

    assert!(
        started.elapsed() >= ran_for,
        "the autoscaler respawns the member, so its end does not stop the group"
    );
    assert!(
        outcome.errors >= 1,
        "the failed member is still counted: {outcome:?}"
    );
    broker.close().await;
}

/// Pre-creates shard 1's durable as a push consumer, which the pull-based
/// shard cannot attach to, so that shard alone fails at start.
async fn break_shard_one(client: &NatsClient) {
    let queue = Sharded::topology().queue();
    client
        .jetstream()
        .get_stream(queue)
        .await
        .expect("the sharded stream")
        .create_consumer(push::Config {
            durable_name: Some(format!("{queue}-shard-1")),
            deliver_subject: "early-exit-push".into(),
            filter_subject: format!("{queue}.shard.1"),
            ..push::Config::default()
        })
        .await
        .expect("create the push consumer");
}

/// Counts every message handled, so a test can tell a shard kept running.
#[derive(Clone, Default)]
struct Count(Arc<AtomicUsize>);

impl MessageHandler<Sharded> for Count {
    type Context = ();
    async fn handle(&self, _: Msg, _: MessageMetadata, _: &()) -> Outcome {
        self.0.fetch_add(1, Ordering::SeqCst);
        Outcome::Ack
    }
}

#[tokio::test]
async fn fifo_drive_returns_when_one_shard_fails_without_a_signal() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    broker
        .topology()
        .declare::<Sharded>()
        .await
        .expect("declare");
    break_shard_one(&client).await;

    let outcome = tokio::time::timeout(
        RETURNS_WITHIN,
        NatsConsumer::new(client.clone()).run_fifo_until_timeout::<Sharded, _, _>(
            Count::default(),
            (),
            ConsumerOptions::<NatsJetStream>::new().with_max_reconnect_attempts(1),
            std::future::pending(),
            Duration::from_secs(10),
        ),
    )
    .await
    .expect("the drive returns without a signal");

    assert_eq!(
        outcome,
        SupervisorOutcome {
            errors: 1,
            panics: 0,
            timed_out: false,
        }
    );
    broker.close().await;
}

#[tokio::test]
async fn fifo_group_returns_when_one_shard_fails_without_a_signal() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    let mut group = broker.consumer_group();
    group
        .register_fifo::<Sharded, _>(
            ConsumerGroupConfig::new(
                NatsConsumerGroupConfig::new(1..=1).with_max_reconnect_attempts(1),
            ),
            Count::default,
        )
        .await
        .expect("register_fifo");
    break_shard_one(&client).await;

    let outcome = tokio::time::timeout(
        RETURNS_WITHIN,
        group.run_until_timeout(std::future::pending(), Duration::from_secs(10)),
    )
    .await
    .expect("the group returns without a signal");

    assert_eq!(
        outcome,
        SupervisorOutcome {
            errors: 1,
            panics: 0,
            timed_out: false,
        }
    );
    broker.close().await;
}
