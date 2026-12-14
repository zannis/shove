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
    let raw = raw_connect(url).await;
    let sub = sub_on(&raw, subject).await;
    (raw, sub)
}

/// A raw client, retried while a freshly started container's port comes up.
pub(super) async fn raw_connect(url: &str) -> async_nats::Client {
    let mut attempt = 0u32;
    loop {
        match async_nats::connect(url).await {
            Ok(raw) => return raw,
            Err(_) if attempt < 20 => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(e) => panic!("raw connect: {e:?}"),
        }
    }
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

/// Stops the server and fills the client's command channel (it holds 2048)
/// with queued publishes, so the next command waits for room.
pub(super) async fn fill_command_channel_during_outage(
    server: &Server,
    client: &NatsCoreClient,
) -> Vec<tokio::task::JoinHandle<()>> {
    server.container.stop().await.expect("stop the server");
    wait_disconnected(client).await;
    let raw = client.inner().clone();
    let fillers = (0..70_000)
        .map(|_| {
            let raw = raw.clone();
            tokio::spawn(async move {
                let _ = raw.publish("fill", "x".into()).await;
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    fillers
}

/// Queues `n` 4 KiB publishes, enough to fill the client's command channel,
/// its write buffer and the socket's while the server is paused.
pub(super) fn fill(client: &NatsCoreClient, n: usize) -> Vec<tokio::task::JoinHandle<()>> {
    let payload = bytes::Bytes::from(vec![b'x'; 4096]);
    (0..n)
        .map(|_| {
            let (raw, payload) = (client.inner().clone(), payload.clone());
            tokio::spawn(async move {
                let _ = raw.publish("fill", payload).await;
            })
        })
        .collect()
}

/// Waits until `client` refuses a publish: after `shutdown`, the client takes
/// publishes until its connection task has stopped.
#[cfg(feature = "metrics")]
pub(super) async fn wait_until_publish_fails(client: &NatsCoreClient) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while client
        .inner()
        .publish("core-closed-probe", "x".into())
        .await
        .is_ok()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the client still accepts publishes 5 s after shutdown"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(feature = "metrics")]
pub(super) mod totals {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use metrics_util::CompositeKey;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    /// Metric values across reads: the debugging recorder resets a counter
    /// or gauge each time a snapshot reads it, so counters are summed across
    /// reads and a gauge holds the value the latest read saw.
    pub(in crate::backends::nats_core) struct Totals {
        snapshotter: Snapshotter,
        counters: Mutex<HashMap<CompositeKey, u64>>,
        gauges: Mutex<HashMap<CompositeKey, f64>>,
    }

    /// Installs a debugging recorder as the global one.
    pub(in crate::backends::nats_core) fn install() -> Totals {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder.install().expect("install debugging recorder");
        Totals {
            snapshotter,
            counters: Mutex::default(),
            gauges: Mutex::default(),
        }
    }

    fn matches(key: &CompositeKey, name: &str, labels: &[(&str, &str)]) -> bool {
        let key = key.key();
        key.name() == name
            && labels
                .iter()
                .all(|(k, v)| key.labels().any(|l| l.key() == *k && l.value() == *v))
    }

    /// Takes a snapshot into `totals`.
    fn read(totals: &Totals) {
        let mut counters = totals.counters.lock().unwrap();
        let mut gauges = totals.gauges.lock().unwrap();
        for (key, .., value) in totals.snapshotter.snapshot().into_vec() {
            match value {
                DebugValue::Counter(n) => *counters.entry(key).or_default() += n,
                DebugValue::Gauge(v) => {
                    gauges.insert(key, v.into_inner());
                }
                DebugValue::Histogram(_) => {}
            }
        }
    }

    /// The sum of every `name` counter series whose labels include `labels`.
    pub(in crate::backends::nats_core) fn counter(
        totals: &Totals,
        name: &str,
        labels: &[(&str, &str)],
    ) -> u64 {
        read(totals);
        totals
            .counters
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| matches(key, name, labels))
            .map(|(_, n)| n)
            .sum()
    }

    /// The largest value a fresh read sees across the `name` gauge series
    /// whose labels include `labels`; `None` before any was set.
    pub(in crate::backends::nats_core) fn gauge(
        totals: &Totals,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Option<f64> {
        read(totals);
        totals
            .gauges
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| matches(key, name, labels))
            .map(|(_, v)| *v)
            .reduce(f64::max)
    }

    /// The sum of every `shove_messages_discarded_total` series whose labels
    /// include `labels`.
    pub(in crate::backends::nats_core) fn discarded(
        totals: &Totals,
        labels: &[(&str, &str)],
    ) -> u64 {
        counter(totals, "shove_messages_discarded_total", labels)
    }
}
