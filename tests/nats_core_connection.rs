#![cfg(feature = "nats-core")]

//! `NatsCoreClient::connection_status()` and the connection metrics against a
//! real server that goes away and comes back.

use std::time::Duration;

use shove::nats_core::{ConnectionStatus, NatsCoreClient, NatsCoreConfig};
use testcontainers::core::ContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};
use tokio::sync::watch;

const TIMEOUT: Duration = Duration::from_secs(30);

/// A free host port, for a container whose port must survive a restart.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener
        .local_addr()
        .expect("read the bound address")
        .port()
}

/// A server without JetStream, bound to a fixed host port so it can restart.
async fn start_server() -> (ContainerAsync<NatsContainer>, String) {
    let port = free_port();
    let container = NatsContainer::default()
        .with_cmd(&NatsServerCmd::default())
        .with_mapped_port(port, ContainerPort::Tcp(4222))
        .start()
        .await
        .expect("start NATS container");
    let host = container.get_host().await.expect("get host");
    (container, format!("nats://{host}:{port}"))
}

async fn connect(url: &str) -> NatsCoreClient {
    NatsCoreClient::connect_with_retry(&NatsCoreConfig::new(url), 10)
        .await
        .expect("connect to NATS")
}

async fn wait_for(
    status: &mut watch::Receiver<ConnectionStatus>,
    within: Duration,
    what: &str,
    accept: impl FnMut(&ConnectionStatus) -> bool,
) -> ConnectionStatus {
    *tokio::time::timeout(within, status.wait_for(accept))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
        .expect("the status sender is alive")
}

#[tokio::test]
async fn status_starts_connected_with_zero_reconnects() {
    let (_container, url) = start_server().await;
    let client = connect(&url).await;

    let status = *client.connection_status().borrow();
    assert!(status.connected);
    assert_eq!(status.reconnects, 0);
    assert_eq!(status.last_gap, None);
    assert_eq!(status.disconnected_since, None);
}

#[tokio::test]
async fn container_restart_is_counted_with_a_known_gap() {
    let (container, url) = start_server().await;
    let client = connect(&url).await;
    let mut status = client.connection_status();

    container.stop().await.expect("stop the server");
    wait_for(&mut status, TIMEOUT, "the disconnect", |s| !s.connected).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    container.start().await.expect("start the server again");

    let after = wait_for(&mut status, Duration::from_secs(5), "the reconnect", |s| {
        s.connected && s.reconnects >= 1
    })
    .await;
    assert_eq!(after.reconnects, 1);
    assert!(after.connected);
    assert_eq!(after.disconnected_since, None);
    let gap = after.last_gap.expect("the gap is known");
    assert!(gap >= Duration::from_secs(1), "gap {gap:?} is under 1 s");
}

#[cfg(feature = "metrics")]
mod metrics {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    use super::*;

    const OUTAGE: &str = "shove_connection_outage_seconds";

    /// The NatsCore series of the gauge, as last set since the previous read:
    /// the debugging recorder zeroes a gauge each time a snapshot reads it.
    fn gauge(snapshotter: &Snapshotter, name: &str) -> Option<f64> {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find_map(|(key, .., value)| {
                let key = key.key();
                let wanted = key.name() == name
                    && key
                        .labels()
                        .any(|l| l.key() == "backend" && l.value() == "nats_core");
                match value {
                    DebugValue::Gauge(v) if wanted => Some(v.into_inner()),
                    _ => None,
                }
            })
    }

    #[tokio::test]
    async fn outage_gauge_reports_the_longest_outage_across_clients() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder.install().expect("install debugging recorder");

        let (_healthy_server, healthy_url) = start_server().await;
        let (down_server, down_url) = start_server().await;
        let healthy = connect(&healthy_url).await;
        let down = connect(&down_url).await;
        let mut down_status = down.connection_status();

        down_server.stop().await.expect("stop one server");
        wait_for(&mut down_status, TIMEOUT, "the disconnect", |s| {
            !s.connected
        })
        .await;

        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let first = gauge(&snapshotter, OUTAGE).expect("the outage gauge is set");
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let second = gauge(&snapshotter, OUTAGE).expect("the outage gauge is set");
        assert!(first > 0.0, "the gauge did not rise: {first}");
        assert!(
            second > first,
            "the gauge did not keep rising: {first} then {second}"
        );
        assert!(healthy.connection_status().borrow().connected);

        down_server.start().await.expect("start the server again");
        wait_for(&mut down_status, TIMEOUT, "the reconnect", |s| {
            s.connected && s.reconnects == 1
        })
        .await;
        gauge(&snapshotter, OUTAGE);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(gauge(&snapshotter, OUTAGE), Some(0.0));
    }
}

#[tokio::test]
async fn connection_status_reports_disconnected_after_shutdown() {
    let (_container, url) = start_server().await;
    let client = connect(&url).await;
    let mut status = client.connection_status();
    assert!(status.borrow().connected);

    client.shutdown().await;
    let terminal = wait_for(
        &mut status,
        Duration::from_secs(2),
        "the terminal status",
        |s| !s.connected,
    )
    .await;
    assert!(terminal.disconnected_since.is_some());

    tokio::time::sleep(Duration::from_millis(1500)).await;
    let later = *status.borrow();
    assert!(!later.connected, "a reconcile flipped the status back");
    assert_eq!(later.disconnected_since, terminal.disconnected_since);
}
