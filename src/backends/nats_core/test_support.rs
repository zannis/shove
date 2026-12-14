//! A core-only NATS server and raw-client helpers for the NatsCore unit tests.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::connection::State;
use futures_util::StreamExt;
use testcontainers::core::ContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, ImageExt};
use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

use super::{NatsCoreClient, NatsCoreConfig};
use crate::backends::nats_common::connection::ping_core;

pub(super) const QUIET: Duration = Duration::from_millis(300);
pub(super) const TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct Server {
    pub(super) container: ContainerAsync<NatsContainer>,
    pub(super) url: String,
}

/// A NATS server started without JetStream.
pub(super) async fn start_server() -> Server {
    let (container, host, port) = start_reachable(|| {
        (
            NatsContainer::default().with_cmd(&NatsServerCmd::default()),
            None,
        )
    })
    .await;
    Server {
        container,
        url: format!("nats://{host}:{port}"),
    }
}

/// A server on a fixed host port, so a restart keeps its address.
pub(super) async fn start_pinned_server() -> Server {
    let (container, host, port) = start_reachable(|| {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("pick a free port")
            .port();
        let request = NatsContainer::default()
            .with_cmd(&NatsServerCmd::default())
            .with_mapped_port(port, ContainerPort::Tcp(4222));
        (request, Some(port))
    })
    .await;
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
    let (container, host, port) =
        start_reachable(|| (NatsContainer::default().with_cmd(["-m", "8222"]), None)).await;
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

const START_ATTEMPTS: u32 = 5;

/// Starts a container from `request`, which names its host port when it pins
/// one, until one's NATS port accepts connections. Under load a picked free
/// port can be taken before Docker binds it, and Docker can publish a port
/// that refuses every connection; both are retried on a new container.
async fn start_reachable(
    mut request: impl FnMut() -> (ContainerRequest<NatsContainer>, Option<u16>),
) -> (ContainerAsync<NatsContainer>, String, u16) {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let (request, pinned) = request();
        let container = match request.start().await {
            Ok(container) => container,
            Err(e) if attempt < START_ATTEMPTS && lost_port_race(&e) => continue,
            Err(e) => panic!("start NATS container: {e:?}"),
        };
        let host = container.get_host().await.expect("get host").to_string();
        let port = match pinned {
            Some(port) => port,
            None => container
                .get_host_port_ipv4(4222)
                .await
                .expect("get NATS port"),
        };
        if accepts_connections(&host, port).await {
            return (container, host, port);
        }
        assert!(
            attempt < START_ATTEMPTS,
            "no container's NATS port accepted a connection in {START_ATTEMPTS} starts"
        );
    }
}

fn lost_port_race(e: &testcontainers::TestcontainersError) -> bool {
    let e = format!("{e:?}");
    e.contains("address already in use") || e.contains("port is already allocated")
}

async fn accepts_connections(host: &str, port: u16) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(_)) = tokio::time::timeout_at(deadline, TcpStream::connect((host, port))).await
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// The server's client connection count, from its `/connz` endpoint.
pub(super) async fn connz_connections(host: &str, port: u16) -> u64 {
    let mut stream = TcpStream::connect((host, port))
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

/// A subscription the server has registered. async-nats's `flush()` only
/// writes to the socket, so a round trip on the same connection, which the
/// server handles in order, proves the SUB landed.
pub(super) async fn sub_on(raw: &async_nats::Client, subject: &str) -> async_nats::Subscriber {
    let mut sub = raw.subscribe(subject.to_string()).await.expect("subscribe");
    ping_core(raw, TIMEOUT)
        .await
        .expect("a server round trip after the subscription");
    if subject == ">" {
        let probe = next(&mut sub).await;
        assert!(
            probe.subject.starts_with("_INBOX."),
            "the full wildcard sees the round trip first, got {}",
            probe.subject
        );
    }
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

pub(super) const FILL: &str = "fill";

static FILLER: [u8; 4096] = [b'x'; 4096];

/// One 4 KiB filler payload.
pub(super) fn filler() -> bytes::Bytes {
    bytes::Bytes::from_static(&FILLER)
}

/// Queues `n` 4 KiB publishes, enough to fill the client's command channel,
/// its write buffer and the socket's while the server is stalled. The count
/// is of those already in the command channel or waiting for room in it.
pub(super) fn fill(
    client: &NatsCoreClient,
    n: usize,
) -> (
    Vec<tokio::task::JoinHandle<()>>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let queued = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fillers = (0..n)
        .map(|_| {
            let (raw, queued) = (client.inner().clone(), Arc::clone(&queued));
            tokio::spawn(async move {
                let publish = raw.publish(FILL, filler());
                queued.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                let _ = publish.await;
            })
        })
        .collect();
    (fillers, queued)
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

/// Bytes a [`Relay`] forwards past a marker before holding: enough for the
/// rest of the frame the marker sits in, as a read can end anywhere inside it.
const MARKER_SLACK: usize = 64 * 1024;

/// What a [`Relay`] does with the bytes a client sends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Upstream {
    Open,
    Held,
    /// Forwards this marker and at least [`MARKER_SLACK`] bytes after it, then holds.
    OpenUntil(&'static [u8]),
}

/// A TCP relay between clients and the server. Holding it stalls the
/// client's writes like a paused server, and severing it drops every
/// connection, with none of Docker's latency.
pub(super) struct Relay {
    pub(super) url: String,
    upstream: watch::Sender<Upstream>,
    conns: Arc<Mutex<JoinSet<()>>>,
    accept: JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

impl Relay {
    pub(super) async fn start(server_url: &str) -> Self {
        let server = server_url
            .strip_prefix("nats://")
            .expect("a nats:// URL")
            .to_string();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the relay");
        let port = listener.local_addr().expect("the relay's address").port();
        let (upstream, _) = watch::channel(Upstream::Open);
        let conns = Arc::new(Mutex::new(JoinSet::new()));
        let accept = tokio::spawn({
            let upstream = upstream.clone();
            let conns = Arc::clone(&conns);
            async move {
                while let Ok((client, _)) = listener.accept().await {
                    let Ok(server) = TcpStream::connect(&server).await else {
                        continue;
                    };
                    let (client_read, mut client_write) = client.into_split();
                    let (mut server_read, server_write) = server.into_split();
                    let upstream = upstream.clone();
                    conns
                        .lock()
                        .expect("the relay's connections")
                        .spawn(async move {
                            tokio::select! {
                                () = relay_upstream(client_read, server_write, upstream) => {}
                                _ = tokio::io::copy(&mut server_read, &mut client_write) => {}
                            }
                        });
                }
            }
        });
        Self {
            url: format!("nats://127.0.0.1:{port}"),
            upstream,
            conns,
            accept,
        }
    }

    pub(super) fn hold(&self) {
        self.upstream.send_replace(Upstream::Held);
    }

    pub(super) fn release(&self) {
        self.upstream.send_replace(Upstream::Open);
    }

    /// Releases the client's writes until `marker`, and the rest of the
    /// frame it sits in, have reached the server, then holds them again.
    pub(super) fn release_until(&self, marker: &'static [u8]) {
        self.upstream.send_replace(Upstream::OpenUntil(marker));
    }

    /// Closes every relayed connection and returns once all are gone; new
    /// connections are still accepted.
    pub(super) async fn sever(&self) {
        let mut conns = std::mem::take(&mut *self.conns.lock().expect("the relay's connections"));
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }
}

async fn relay_upstream(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    upstream: watch::Sender<Upstream>,
) {
    let mut gate = upstream.subscribe();
    let mut buf = vec![0u8; 64 * 1024];
    let mut seen: Vec<u8> = Vec::new();
    let mut past_marker: Option<usize> = None;
    loop {
        if gate.wait_for(|u| *u != Upstream::Held).await.is_err() {
            return;
        }
        let n = match from.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        // A hold that lands mid-read still stops this chunk.
        let Ok(state) = gate.wait_for(|u| *u != Upstream::Held).await.map(|u| *u) else {
            return;
        };
        if to.write_all(&buf[..n]).await.is_err() {
            return;
        }
        let Upstream::OpenUntil(marker) = state else {
            continue;
        };
        past_marker = match past_marker {
            Some(past) => Some(past.saturating_add(n)),
            None => {
                seen.extend_from_slice(&buf[..n]);
                let found = seen.windows(marker.len()).position(|w| w == marker);
                let past =
                    found.map(|at| seen.len().saturating_sub(at.saturating_add(marker.len())));
                let keep = seen.len().saturating_sub(marker.len());
                seen.drain(..keep);
                past
            }
        };
        if past_marker.is_some_and(|past| past >= MARKER_SLACK) {
            upstream.send_replace(Upstream::Held);
            past_marker = None;
            seen.clear();
        }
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
