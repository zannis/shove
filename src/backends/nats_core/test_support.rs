//! A core-only NATS server and raw-client helpers for the NatsCore unit tests.

use std::time::Duration;

use async_nats::connection::State;
use futures_util::StreamExt;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

use super::{NatsCoreClient, NatsCoreConfig};

pub(super) const QUIET: Duration = Duration::from_millis(300);
pub(super) const TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct Server {
    pub(super) container: ContainerAsync<NatsContainer>,
    pub(super) url: String,
}

/// A NATS server started without JetStream.
pub(super) async fn start_server() -> Server {
    let container = NatsContainer::default()
        .with_cmd(&NatsServerCmd::default())
        .start()
        .await
        .expect("start NATS container");
    let host = container.get_host().await.expect("get host");
    let port = container
        .get_host_port_ipv4(4222)
        .await
        .expect("get NATS port");
    Server {
        container,
        url: format!("nats://{host}:{port}"),
    }
}

pub(super) struct MonitoredServer {
    _container: ContainerAsync<NatsContainer>,
    pub(super) host: String,
    pub(super) url: String,
    pub(super) monitor_port: u16,
}

/// A NATS server started without JetStream, with its HTTP monitoring endpoint on.
pub(super) async fn start_monitored_server() -> MonitoredServer {
    let container = NatsContainer::default()
        .with_cmd(["-m", "8222"])
        .start()
        .await
        .expect("start NATS container");
    let host = container.get_host().await.expect("get host").to_string();
    let port = container
        .get_host_port_ipv4(4222)
        .await
        .expect("get NATS port");
    let monitor_port = container
        .get_host_port_ipv4(8222)
        .await
        .expect("get the monitoring port");
    MonitoredServer {
        _container: container,
        url: format!("nats://{host}:{port}"),
        host,
        monitor_port,
    }
}

/// The server's client connection count, from its `/connz` endpoint.
pub(super) async fn connz_connections(host: &str, port: u16) -> u64 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::TcpStream::connect((host, port))
        .await
        .expect("connect to the monitoring endpoint");
    stream
        .write_all(b"GET /connz HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .await
        .expect("send the request");
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("read the response");
    let response = String::from_utf8(response).expect("a UTF-8 response");
    let (_, body) = response
        .split_once("\r\n\r\n")
        .expect("a response with a body");
    let body: serde_json::Value = serde_json::from_str(body).expect("a JSON body");
    body["num_connections"]
        .as_u64()
        .expect("a num_connections field")
}

pub(super) async fn connect(url: &str) -> NatsCoreClient {
    NatsCoreClient::connect_with_retry(&NatsCoreConfig::new(url), 10)
        .await
        .expect("connect to NATS")
}

/// A client whose subscriptions buffer at most `capacity` messages.
pub(super) async fn connect_with_capacity(url: &str, capacity: usize) -> NatsCoreClient {
    let mut config = NatsCoreConfig::new(url);
    config.subscription_capacity = capacity;
    NatsCoreClient::connect_with_retry(&config, 10)
        .await
        .expect("connect to NATS")
}

/// A raw subscriber, registered with the server before this returns.
pub(super) async fn subscribe(
    url: &str,
    subject: &str,
) -> (async_nats::Client, async_nats::Subscriber) {
    let raw = async_nats::connect(url).await.expect("raw connect");
    let sub = sub_on(&raw, subject).await;
    (raw, sub)
}

pub(super) async fn sub_on(raw: &async_nats::Client, subject: &str) -> async_nats::Subscriber {
    let sub = raw.subscribe(subject.to_string()).await.expect("subscribe");
    raw.flush().await.expect("flush the subscription");
    sub
}

pub(super) async fn next(sub: &mut async_nats::Subscriber) -> async_nats::Message {
    tokio::time::timeout(TIMEOUT, sub.next())
        .await
        .expect("a message arrives in time")
        .expect("the subscription is open")
}

pub(super) async fn assert_nothing_more(sub: &mut async_nats::Subscriber) {
    if let Ok(Some(msg)) = tokio::time::timeout(QUIET, sub.next()).await {
        panic!("unexpected message on {}: {:?}", msg.subject, msg.payload);
    }
}

/// Waits until the client has noticed the server went away.
pub(super) async fn wait_disconnected(client: &NatsCoreClient) {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while client.inner().connection_state() == State::Connected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the client never noticed the server went away"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
