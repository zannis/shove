#![cfg(feature = "kafka")]

//! `Publisher<Kafka>::warm_up` against a real broker.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use shove::kafka::{KafkaClient, KafkaConfig};
use shove::topology::TopologyBuilder;
use shove::{Broker, Kafka, ShoveError};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::kafka::apache::{self, Kafka as KafkaContainer};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Payload {
    id: u32,
}

shove::define_topic!(
    WarmTopic,
    Payload,
    TopologyBuilder::new("publisher-warm-up").build()
);

async fn start_kafka() -> (testcontainers::ContainerAsync<KafkaContainer>, String) {
    let container = KafkaContainer::default()
        .start()
        .await
        .expect("start Kafka container");
    let port = container
        .get_host_port_ipv4(apache::KAFKA_PORT)
        .await
        .expect("get Kafka port");
    (container, format!("127.0.0.1:{port}"))
}

async fn connect(bootstrap: &str) -> Broker<Kafka> {
    let client = KafkaClient::connect_with_retry(&KafkaConfig::new(bootstrap), 10)
        .await
        .expect("connect to Kafka");
    Broker::<Kafka>::from_client(client)
}

async fn first_publish(broker: &Broker<Kafka>, warm: bool) -> Duration {
    let publisher = broker.publisher().await.expect("publisher");
    if warm {
        publisher.warm_up().await.expect("warm-up succeeds");
    }
    let start = Instant::now();
    publisher
        .publish::<WarmTopic>(&Payload { id: 1 })
        .await
        .expect("publish");
    start.elapsed()
}

/// Each client has its own producer and its own broker connections. The warm
/// one goes first, so any once-per-broker cost lands on it and the cold
/// publish measured after it is, if anything, cheaper than a real cold start.
#[tokio::test]
async fn warm_first_publish_is_much_faster_than_cold() {
    let (_container, bootstrap) = start_kafka().await;
    let admin = connect(&bootstrap).await;
    admin
        .topology()
        .declare::<WarmTopic>()
        .await
        .expect("declare topic");

    let warm = first_publish(&connect(&bootstrap).await, true).await;
    let cold = first_publish(&connect(&bootstrap).await, false).await;

    assert!(
        warm.saturating_mul(3) < cold,
        "warm first publish took {warm:?}, cold took {cold:?}"
    );
}

#[tokio::test]
async fn warm_up_twice_is_idempotent() {
    let (_container, bootstrap) = start_kafka().await;
    let broker = connect(&bootstrap).await;
    broker
        .topology()
        .declare::<WarmTopic>()
        .await
        .expect("declare topic");
    let publisher = broker.publisher().await.expect("publisher");

    publisher.warm_up().await.expect("first warm-up");
    let start = Instant::now();
    publisher.warm_up().await.expect("second warm-up");
    let again = start.elapsed();
    publisher
        .publish::<WarmTopic>(&Payload { id: 2 })
        .await
        .expect("publish after two warm-ups");

    assert!(
        again < Duration::from_secs(1),
        "a second warm-up redid the setup: {again:?}"
    );
}

#[tokio::test]
async fn warm_up_against_unreachable_broker_fails_within_its_timeout() {
    // Nothing listens on port 1.
    let client = KafkaClient::connect(&KafkaConfig::new("127.0.0.1:1"))
        .await
        .expect("connect builds clients without reaching a broker");
    let publisher = Broker::<Kafka>::from_client(client)
        .publisher()
        .await
        .expect("publisher");

    let timeout = Duration::from_secs(2);
    let start = Instant::now();
    let err = publisher
        .warm_up_with_timeout(timeout)
        .await
        .expect_err("no broker to warm up against");
    let took = start.elapsed();

    assert!(
        matches!(err, ShoveError::Connection(_)),
        "unexpected error: {err:?}"
    );
    assert!(
        took < timeout.saturating_add(Duration::from_secs(1)),
        "warm-up took {took:?} against a {timeout:?} timeout"
    );
}
