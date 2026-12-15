//! Consumer groups put back members that end on their own, against a real
//! NATS JetStream server, and give up with an error once respawning keeps
//! failing. A standalone FIFO drive has no member count to restore, so one
//! failed shard ends it.

#![cfg(feature = "nats")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_nats::jetstream::consumer::push;
use serde::{Deserialize, Serialize};
use shove::broker::Broker;
use shove::consumer::ConsumerOptions;
use shove::consumer_group::ConsumerGroupConfig;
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
use tokio_util::sync::CancellationToken;

const WITHIN: Duration = Duration::from_secs(30);
/// Five failed respawn rounds spaced 2, 4, 8, 16 and 32 s apart, plus slack.
const BREAKER_WITHIN: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Msg {
    key: String,
}

shove::define_topic!(
    Restored,
    Msg,
    TopologyBuilder::new("respawn-restored").build()
);

shove::define_topic!(Gone, Msg, TopologyBuilder::new("respawn-gone").build());

shove::define_topic!(
    Healthy,
    Msg,
    TopologyBuilder::new("respawn-healthy").build()
);

shove::define_sequenced_topic!(
    Sharded,
    Msg,
    |msg: &Msg| msg.key.clone(),
    TopologyBuilder::new("respawn-sharded")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(2)
        .allow_message_loss()
        .build()
);

/// Counts every message handled.
#[derive(Clone, Default)]
struct Count(Arc<AtomicUsize>);

impl Count {
    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl<T: Topic<Message = Msg>> MessageHandler<T> for Count {
    type Context = ();
    async fn handle(&self, _: Msg, _: MessageMetadata, _: &()) -> Outcome {
        self.0.fetch_add(1, Ordering::SeqCst);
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

async fn delete_stream<T: Topic>(client: &NatsClient) {
    client
        .jetstream()
        .delete_stream(T::topology().queue())
        .await
        .expect("delete the stream");
}

async fn wait_for(what: &str, done: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + WITHIN;
    while !done() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_dead_member_is_respawned_and_the_group_keeps_consuming() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    let handler = Count::default();
    let mut group = broker.consumer_group();
    let h = handler.clone();
    group
        .register::<Restored, _>(one_member(), move || h.clone())
        .await
        .expect("register");
    // The first member fails at start: its stream is gone.
    delete_stream::<Restored>(&client).await;
    let stop = CancellationToken::new();
    let run = tokio::spawn(
        group.run_until_timeout(stop.clone().cancelled_owned(), Duration::from_secs(10)),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    broker
        .topology()
        .declare::<Restored>()
        .await
        .expect("declare the stream again");

    let publisher = broker.publisher().await.expect("publisher");
    let deadline = tokio::time::Instant::now() + WITHIN;
    while handler.get() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the respawned member never consumed"
        );
        assert!(
            !run.is_finished(),
            "the group run ended instead of respawning"
        );
        publisher
            .publish::<Restored>(&Msg { key: "k".into() })
            .await
            .expect("publish");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    stop.cancel();
    let outcome = tokio::time::timeout(WITHIN, run)
        .await
        .expect("the run stops on its signal")
        .expect("no panic");
    assert!(
        outcome.errors >= 1,
        "the first member's death is counted: {outcome:?}"
    );
    assert_eq!(
        (outcome.panics, outcome.timed_out),
        (0, false),
        "{outcome:?}"
    );
    broker.close().await;
}

#[tokio::test]
async fn a_member_that_keeps_failing_ends_the_run_with_an_error() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    let mut group = broker.consumer_group();
    group
        .register::<Gone, _>(one_member(), Count::default)
        .await
        .expect("register the failing group");
    group
        .register::<Healthy, _>(one_member(), Count::default)
        .await
        .expect("register the healthy group");
    delete_stream::<Gone>(&client).await;

    let outcome = tokio::time::timeout(
        BREAKER_WITHIN,
        group.run_until_timeout(std::future::pending(), Duration::from_secs(10)),
    )
    .await
    .expect("the run gives up once the respawn breaker opens");

    assert!(outcome.errors > 0, "{outcome:?}");
    assert_eq!(
        (outcome.panics, outcome.timed_out),
        (0, false),
        "{outcome:?}"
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
            deliver_subject: "respawn-push".into(),
            filter_subject: format!("{queue}.shard.1"),
            ..push::Config::default()
        })
        .await
        .expect("create the push consumer");
}

async fn mend_shard_one(client: &NatsClient) {
    let queue = Sharded::topology().queue();
    client
        .jetstream()
        .get_stream(queue)
        .await
        .expect("the sharded stream")
        .delete_consumer(&format!("{queue}-shard-1"))
        .await
        .expect("delete the push consumer");
}

#[tokio::test]
async fn a_fifo_group_respawns_a_failed_shard() {
    let (_container, client) = start().await;
    let broker = Broker::<NatsJetStream>::from_client(client.clone());
    let handler = Count::default();
    let mut group = broker.consumer_group();
    let h = handler.clone();
    group
        .register_fifo::<Sharded, _>(
            ConsumerGroupConfig::new(
                NatsConsumerGroupConfig::new(1..=1).with_max_reconnect_attempts(1),
            ),
            move || h.clone(),
        )
        .await
        .expect("register_fifo");
    break_shard_one(&client).await;
    let stop = CancellationToken::new();
    let run = tokio::spawn(
        group.run_until_timeout(stop.clone().cancelled_owned(), Duration::from_secs(10)),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    mend_shard_one(&client).await;

    // Ten keys land on both shards; every one is consumed once shard 1 is back.
    let publisher = broker.publisher().await.expect("publisher");
    let keys = 10;
    for i in 0..keys {
        publisher
            .publish::<Sharded>(&Msg {
                key: format!("key-{i}"),
            })
            .await
            .expect("publish");
    }
    wait_for("every key to be consumed", || handler.get() >= keys).await;
    assert!(
        !run.is_finished(),
        "the group run ended instead of respawning"
    );

    stop.cancel();
    let outcome = tokio::time::timeout(WITHIN, run)
        .await
        .expect("the run stops on its signal")
        .expect("no panic");
    assert!(
        outcome.errors >= 1,
        "the failed shard is counted: {outcome:?}"
    );
    broker.close().await;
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
        WITHIN,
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
