#![cfg(feature = "nats-core")]

//! Integration tests for `NatsCoreClient` against a server without JetStream.

use std::time::Duration;

use shove::ShoveError;
use shove::nats_core::{NatsCoreClient, NatsCoreConfig};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

#[tokio::test]
async fn connects_and_pings_a_core_only_server() {
    let cmd = NatsServerCmd::default();
    let container = NatsContainer::default()
        .with_cmd(&cmd)
        .start()
        .await
        .expect("start NATS container");
    let host = container.get_host().await.expect("get host");
    let port = container
        .get_host_port_ipv4(4222)
        .await
        .expect("get NATS port");
    let url = format!("nats://{host}:{port}");

    let client = NatsCoreClient::connect_with_retry(&NatsCoreConfig::new(url), 10)
        .await
        .expect("connect to NATS");
    client
        .ping(Duration::from_secs(2))
        .await
        .expect("ping should succeed");

    client.shutdown().await;
    let err = client
        .ping(Duration::from_secs(2))
        .await
        .expect_err("ping after shutdown must fail");
    assert!(
        matches!(err, ShoveError::Connection(_)),
        "expected ShoveError::Connection, got {err:?}"
    );
}
