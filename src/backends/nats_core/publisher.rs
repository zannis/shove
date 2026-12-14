use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_nats::client::FlushError;
use async_nats::{HeaderMap, PublishError, PublishErrorKind};
use bytes::Bytes;

use crate::backend::PublisherImpl;
use crate::backends::nats_common::publish::{build_headers, resolve_subject_and_key};
use crate::batch::BatchReport;
use crate::error::{Result, ShoveError};
use crate::publisher_internal::validate_headers;
use crate::topic::Topic;

use super::client::NatsCoreClient;
use super::topology::validate_core_topology;

// async-nats 0.52's default request timeout (`options.rs:116`).
const PUBLISH_FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

const UNCONFIRMED: &str =
    "publish unconfirmed: the NATS connection was replaced before the flush completed";

/// Publishes over core NATS: at-most-once, with no server confirmation.
///
/// `Ok` means the message was written to the connection and a `flush()`
/// covering it returned on that same connection. It does not mean anyone
/// received it: a message published while no consumer is subscribed is
/// dropped by the server and still returns `Ok`. A reconnect between the
/// write and the flush makes the publish unconfirmed, reported as an error,
/// and so does a flush that does not return within 10 s, as while the server
/// is down. Nothing is retried.
#[derive(Clone)]
pub struct NatsCorePublisher {
    client: NatsCoreClient,
    pub(crate) flush_timeout: Duration,
}

/// One message ready to submit.
struct Prepared {
    subject: String,
    headers: HeaderMap,
    payload: Bytes,
}

impl NatsCorePublisher {
    pub fn new(client: NatsCoreClient) -> Self {
        Self {
            client,
            flush_timeout: PUBLISH_FLUSH_TIMEOUT,
        }
    }

    /// Flushes the connection, bounded by `flush_timeout`.
    async fn flush(&self) -> Result<()> {
        match tokio::time::timeout(self.flush_timeout, self.client.inner().flush()).await {
            Ok(flushed) => flushed.map_err(flush_error),
            Err(_) => Err(ShoveError::Connection(format!(
                "publish unconfirmed: the flush timed out after {:?}",
                self.flush_timeout
            ))),
        }
    }

    /// The number of connections the client has made so far; it changes
    /// when async-nats replaces the connection on a reconnect.
    fn generation(&self) -> u64 {
        self.client
            .inner()
            .statistics()
            .connects
            .load(Ordering::Acquire)
    }

    fn prepare<T: Topic>(
        message: &T::Message,
        extra: Option<&HashMap<String, String>>,
    ) -> Result<Prepared> {
        let payload = <T::Codec as crate::Codec<T::Message>>::encode_bytes(message)?;
        let (subject, seq_key) = resolve_subject_and_key::<T>(T::topology(), message);
        let headers = build_headers(extra, seq_key.as_deref())?;
        Ok(Prepared {
            subject,
            headers,
            payload,
        })
    }

    async fn publish_one(&self, prepared: Prepared) -> Result<()> {
        let client = self.client.inner();
        let before = self.generation();
        client
            .publish_with_headers(prepared.subject, prepared.headers, prepared.payload)
            .await
            .map_err(publish_error)?;
        self.flush().await?;
        if self.generation() != before {
            return Err(ShoveError::Connection(UNCONFIRMED.into()));
        }
        Ok(())
    }

    pub async fn publish<T: Topic>(&self, message: &T::Message) -> Result<()> {
        validate_core_topology(T::topology())?;
        let prepared = Self::prepare::<T>(message, None)?;
        self.publish_one(prepared).await
    }

    pub async fn publish_with_headers<T: Topic>(
        &self,
        message: &T::Message,
        extra_headers: HashMap<String, String>,
    ) -> Result<()> {
        validate_core_topology(T::topology())?;
        validate_headers(&extra_headers, &[])?;
        let prepared = Self::prepare::<T>(message, Some(&extra_headers))?;
        self.publish_one(prepared).await
    }

    /// Prepares every message first: an encoding or header failure leaves the
    /// whole batch unattempted and sends nothing. Then submits in order and
    /// flushes once at the end. A message the client refuses (oversize,
    /// invalid subject) is `failed` and the batch goes on; a send failure
    /// stops it, leaving that message and the rest `unattempted`. A submitted message counts as sent
    /// only once the final flush returns on the connection it was written to;
    /// otherwise it is `unattempted`.
    pub(crate) async fn publish_batch_report<T: Topic>(
        &self,
        messages: &[T::Message],
    ) -> BatchReport {
        let total = messages.len();
        if let Err(e) = validate_core_topology(T::topology()) {
            return BatchReport::wholly_unattempted(total, e);
        }
        let prepared: Result<Vec<Prepared>> = messages
            .iter()
            .map(|message| Self::prepare::<T>(message, None))
            .collect();
        let prepared = match prepared {
            Ok(p) => p,
            Err(e) => return BatchReport::wholly_unattempted(total, e),
        };
        let client = self.client.inner();
        let before = self.generation();
        let mut failed: Vec<usize> = Vec::new();
        let mut submitted: Vec<usize> = Vec::new();
        let mut unattempted: Vec<usize> = Vec::new();
        let mut first_err: Option<ShoveError> = None;
        let mut send_broke = false;

        for (i, prepared) in prepared.into_iter().enumerate() {
            match client
                .publish_with_headers(prepared.subject, prepared.headers, prepared.payload)
                .await
            {
                Ok(()) => submitted.push(i),
                Err(e) if e.kind() == PublishErrorKind::Send => {
                    first_err = Some(publish_error(e));
                    unattempted.extend(i..total);
                    send_broke = true;
                    break;
                }
                Err(e) => {
                    failed.push(i);
                    first_err.get_or_insert(publish_error(e));
                }
            }
        }

        if !submitted.is_empty() {
            let unconfirmed = match self.flush().await {
                Err(e) => Some(e),
                Ok(()) if self.generation() != before => {
                    Some(ShoveError::Connection(UNCONFIRMED.into()))
                }
                Ok(()) => None,
            };
            if let Some(err) = unconfirmed {
                unattempted.extend(submitted);
                // The send failure that stopped the batch stays the cause.
                if !send_broke {
                    first_err = Some(err);
                }
            }
        }

        match first_err {
            None => BatchReport::all_succeeded(),
            err => BatchReport::sparse(failed, unattempted, err),
        }
    }
}

fn publish_error(e: PublishError) -> ShoveError {
    match e.kind() {
        PublishErrorKind::MaxPayloadExceeded => {
            ShoveError::Validation(format!("message exceeds the server's max_payload: {e}"))
        }
        PublishErrorKind::InvalidSubject => {
            ShoveError::Validation(format!("cannot publish to this subject: {e}"))
        }
        PublishErrorKind::Send => ShoveError::Connection(format!("publish failed: {e}")),
    }
}

fn flush_error(e: FlushError) -> ShoveError {
    ShoveError::Connection(format!("publish unconfirmed: flush failed: {e}"))
}

impl PublisherImpl for NatsCorePublisher {
    fn publish<T: Topic>(&self, msg: &T::Message) -> impl Future<Output = Result<()>> + Send {
        NatsCorePublisher::publish::<T>(self, msg)
    }

    fn publish_with_headers<T: Topic>(
        &self,
        msg: &T::Message,
        headers: HashMap<String, String>,
    ) -> impl Future<Output = Result<()>> + Send {
        NatsCorePublisher::publish_with_headers::<T>(self, msg, headers)
    }

    fn publish_batch<T: Topic>(
        &self,
        msgs: &[T::Message],
    ) -> impl Future<Output = BatchReport> + Send {
        NatsCorePublisher::publish_batch_report::<T>(self, msgs)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use async_nats::connection::State;
    use async_nats::header::NATS_MESSAGE_ID;
    use futures_util::StreamExt;
    use testcontainers::core::ContainerPort;
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{ContainerAsync, ImageExt};
    use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

    use super::*;
    use crate::backends::nats_core::NatsCoreConfig;
    use crate::codec::RawBytesCodec;
    use crate::topology::{SequenceFailure, TopologyBuilder};
    use crate::{SequencedTopic, define_sequenced_topic, define_topic};

    const QUIET: Duration = Duration::from_millis(300);
    const TIMEOUT: Duration = Duration::from_secs(30);

    define_topic!(
        Plain,
        Vec<u8>,
        TopologyBuilder::new("core-pub-plain").build(),
        codec = RawBytesCodec
    );

    define_topic!(
        Unheard,
        Vec<u8>,
        TopologyBuilder::new("core-pub-unheard").build(),
        codec = RawBytesCodec
    );

    define_topic!(
        Bulk,
        Vec<u8>,
        TopologyBuilder::new("core-pub-bulk").build(),
        codec = RawBytesCodec
    );

    /// Refuses to encode the payload `bad`.
    struct PickyCodec;

    impl crate::Codec<Vec<u8>> for PickyCodec {
        const NAME: &'static str = "picky";

        fn encode(value: &Vec<u8>) -> Result<Vec<u8>> {
            if value.as_slice() == b"bad" {
                return Err(ShoveError::Validation("picky refuses `bad`".into()));
            }
            Ok(value.clone())
        }

        fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
            Ok(bytes.to_vec())
        }
    }

    define_topic!(
        Picky,
        Vec<u8>,
        TopologyBuilder::new("core-pub-picky").build(),
        codec = PickyCodec
    );

    define_sequenced_topic!(
        Sequenced,
        Vec<u8>,
        |msg: &Vec<u8>| String::from_utf8_lossy(msg).into_owned(),
        TopologyBuilder::new("core-pub-seq")
            .sequenced(SequenceFailure::Skip)
            .hold_queue(Duration::from_millis(100))
            .dlq()
            .build(),
        codec = RawBytesCodec
    );

    struct Server {
        _container: ContainerAsync<NatsContainer>,
        url: String,
    }

    async fn start_server() -> Server {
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
            _container: container,
            url: format!("nats://{host}:{port}"),
        }
    }

    async fn connect(url: &str) -> NatsCoreClient {
        NatsCoreClient::connect_with_retry(&NatsCoreConfig::new(url), 10)
            .await
            .expect("connect to NATS")
    }

    /// A raw subscriber, registered with the server before this returns.
    async fn subscribe(url: &str, subject: &str) -> (async_nats::Client, async_nats::Subscriber) {
        let raw = async_nats::connect(url).await.expect("raw connect");
        let sub = raw.subscribe(subject.to_string()).await.expect("subscribe");
        raw.flush().await.expect("flush the subscription");
        (raw, sub)
    }

    async fn next(sub: &mut async_nats::Subscriber) -> async_nats::Message {
        tokio::time::timeout(TIMEOUT, sub.next())
            .await
            .expect("a message arrives in time")
            .expect("the subscription is open")
    }

    async fn assert_nothing_more(sub: &mut async_nats::Subscriber) {
        if let Ok(Some(msg)) = tokio::time::timeout(QUIET, sub.next()).await {
            panic!("unexpected message on {}: {:?}", msg.subject, msg.payload);
        }
    }

    fn max_payload(client: &NatsCoreClient) -> usize {
        client.inner().server_info().max_payload
    }

    #[tokio::test]
    async fn publish_is_received_by_a_subscriber() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (_raw, mut sub) = subscribe(&server.url, "core-pub-plain").await;

        NatsCorePublisher::new(client)
            .publish::<Plain>(&b"hello".to_vec())
            .await
            .expect("publish");

        let msg = next(&mut sub).await;
        assert_eq!(msg.payload.as_ref(), b"hello");
        let id = msg
            .headers
            .as_ref()
            .and_then(|h| h.get(NATS_MESSAGE_ID))
            .map(|v| v.as_str().to_string())
            .expect("the message carries a Nats-Msg-Id");
        assert!(uuid::Uuid::parse_str(&id).is_ok(), "{id} is a UUID");
    }

    /// Core NATS is at-most-once: with nobody subscribed the server drops the
    /// message and the publish still succeeds.
    #[tokio::test]
    async fn publish_with_no_subscriber_returns_ok() {
        let server = start_server().await;
        let client = connect(&server.url).await;

        NatsCorePublisher::new(client)
            .publish::<Unheard>(&b"into the void".to_vec())
            .await
            .expect("a publish nobody hears is still Ok");
    }

    #[tokio::test]
    async fn invalid_header_is_a_validation_error() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (_raw, mut sub) = subscribe(&server.url, "core-pub-plain").await;

        let headers = HashMap::from([("bad name".to_string(), "v".to_string())]);
        let err = NatsCorePublisher::new(client)
            .publish_with_headers::<Plain>(&b"x".to_vec(), headers)
            .await
            .expect_err("a header name with a space is refused");
        assert!(matches!(err, ShoveError::Validation(_)), "got {err:?}");
        assert_nothing_more(&mut sub).await;
    }

    #[tokio::test]
    async fn oversized_record_in_a_batch_is_failed_and_the_batch_continues() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (_raw, mut sub) = subscribe(&server.url, "core-pub-plain").await;
        let oversize = vec![b'x'; max_payload(&client) + 1];
        let batch = vec![b"0".to_vec(), oversize, b"2".to_vec()];

        let outcome = NatsCorePublisher::new(client)
            .publish_batch_report::<Plain>(&batch)
            .await
            .resolve(batch.len());

        let Err(ShoveError::PartialBatch(f)) = outcome.result else {
            panic!("one refused record makes the batch partial");
        };
        assert_eq!(f.failed(), &[1]);
        assert!(f.unattempted().is_empty(), "{:?}", f.unattempted());
        assert_eq!(next(&mut sub).await.payload.as_ref(), b"0");
        assert_eq!(next(&mut sub).await.payload.as_ref(), b"2");
        assert_nothing_more(&mut sub).await;
    }

    #[tokio::test]
    async fn single_oversized_publish_is_an_error() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (_raw, mut sub) = subscribe(&server.url, "core-pub-plain").await;
        let oversize = vec![b'x'; max_payload(&client) + 1];

        let err = NatsCorePublisher::new(client)
            .publish::<Plain>(&oversize)
            .await
            .expect_err("a record over max_payload is refused");
        assert!(matches!(err, ShoveError::Validation(_)), "got {err:?}");
        assert_nothing_more(&mut sub).await;
    }

    #[tokio::test]
    async fn sequenced_topic_publish_is_refused_without_declare() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut sub) = subscribe(&server.url, "core-pub-seq.>").await;
        let mut plain_sub = sub_on(&raw, "core-pub-seq").await;
        let publisher = NatsCorePublisher::new(client);

        let err = publisher
            .publish::<Sequenced>(&b"k".to_vec())
            .await
            .expect_err("a sequenced topic is refused");
        assert!(matches!(err, ShoveError::Topology(_)), "got {err:?}");

        let err = publisher
            .publish_with_headers::<Sequenced>(&b"k".to_vec(), HashMap::new())
            .await
            .expect_err("a sequenced topic is refused");
        assert!(matches!(err, ShoveError::Topology(_)), "got {err:?}");

        let outcome = publisher
            .publish_batch_report::<Sequenced>(&[b"k".to_vec(), b"j".to_vec()])
            .await
            .resolve(2);
        assert!(
            matches!(outcome.result, Err(ShoveError::Topology(_))),
            "got {:?}",
            outcome.result
        );
        assert_eq!(outcome.succeeded, 0);

        assert_nothing_more(&mut sub).await;
        assert_nothing_more(&mut plain_sub).await;
    }

    /// Like JetStream, a batch is prepared up front: one message that cannot
    /// be encoded leaves the whole batch unattempted, and nothing is sent.
    #[tokio::test]
    async fn encode_failure_leaves_the_whole_batch_unattempted_and_sends_nothing() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (_raw, mut sub) = subscribe(&server.url, "core-pub-picky").await;
        let batch = vec![b"0".to_vec(), b"bad".to_vec(), b"2".to_vec()];

        let outcome = NatsCorePublisher::new(client)
            .publish_batch_report::<Picky>(&batch)
            .await
            .resolve(batch.len());

        assert_eq!(outcome.succeeded, 0);
        assert_eq!(outcome.failed, 3);
        assert!(
            matches!(outcome.result, Err(ShoveError::Validation(_))),
            "got {:?}",
            outcome.result
        );
        assert_nothing_more(&mut sub).await;
    }

    #[tokio::test]
    async fn publish_while_the_server_is_down_returns_within_the_flush_timeout() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        server._container.stop().await.expect("stop the server");
        wait_disconnected(&client).await;
        let mut publisher = NatsCorePublisher::new(client);
        publisher.flush_timeout = Duration::from_secs(1);

        let started = tokio::time::Instant::now();
        let err = tokio::time::timeout(
            publisher.flush_timeout + Duration::from_secs(5),
            publisher.publish::<Plain>(&b"x".to_vec()),
        )
        .await
        .expect("the publish returns within the flush timeout")
        .expect_err("a publish with the server down is unconfirmed");
        assert!(started.elapsed() >= publisher.flush_timeout);
        assert!(
            matches!(&err, ShoveError::Connection(msg) if msg.contains("timed out")),
            "got {err:?}"
        );
    }

    /// Waits until the client has noticed the server went away.
    async fn wait_disconnected(client: &NatsCoreClient) {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while client.inner().connection_state() == State::Connected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the client never noticed the server went away"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn sorted(indices: &[usize]) -> Vec<usize> {
        let mut v = indices.to_vec();
        v.sort_unstable();
        v
    }

    #[tokio::test]
    async fn explicit_rejection_survives_a_failed_final_flush() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let oversize = vec![b'x'; max_payload(&client) + 1];
        server._container.stop().await.expect("stop the server");
        wait_disconnected(&client).await;
        let mut publisher = NatsCorePublisher::new(client);
        publisher.flush_timeout = Duration::from_secs(1);

        let report = publisher
            .publish_batch_report::<Plain>(&[b"0".to_vec(), oversize, b"2".to_vec()])
            .await;

        assert_eq!(sorted(report.failed_indices()), [1]);
        assert_eq!(sorted(report.unattempted_indices()), [0, 2]);
        assert!(
            matches!(report.first_err(), Some(ShoveError::Connection(msg)) if msg.contains("timed out")),
            "got {:?}",
            report.first_err()
        );
    }

    // No variant where the prefix flush succeeds: `Send` means the command
    // channel is closed (async-nats 0.52 client.rs:46), and `flush()` sends on
    // that same channel (client.rs:883), so it always fails after a `Send`.
    #[tokio::test]
    async fn send_break_mid_batch_leaves_the_prefix_and_rest_unattempted() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let stats = client.inner().statistics();
        let total = 400_000;
        let mut batch: Vec<Vec<u8>> = (0..total).map(|_| vec![b'x'; 256]).collect();
        batch[1] = vec![b'x'; max_payload(&client) + 1];
        let publisher = NatsCorePublisher::new(client.clone());
        let handle =
            tokio::spawn(async move { publisher.publish_batch_report::<Bulk>(&batch).await });

        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while stats.out_messages.load(Ordering::Acquire) < 1_000 && !handle.is_finished() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the batch never started sending"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(!handle.is_finished(), "the batch finished before the drain");
        client.inner().drain().await.expect("drain the client");

        let report = tokio::time::timeout(TIMEOUT, handle)
            .await
            .expect("the batch returns once the client is closed")
            .expect("the batch task does not panic");

        assert!(
            matches!(report.first_err(), Some(ShoveError::Connection(msg)) if msg.contains("publish failed")),
            "the batch stopped on a send failure, got {:?}",
            report.first_err()
        );
        assert_eq!(report.failed_indices(), [1], "failed is untouched");
        let unattempted = sorted(report.unattempted_indices());
        let expected: Vec<usize> = std::iter::once(0).chain(2..total).collect();
        assert_eq!(unattempted.len(), expected.len());
        assert_eq!(
            unattempted, expected,
            "the prefix and the rest are unattempted"
        );
    }

    async fn sub_on(raw: &async_nats::Client, subject: &str) -> async_nats::Subscriber {
        let sub = raw.subscribe(subject.to_string()).await.expect("subscribe");
        raw.flush().await.expect("flush the subscription");
        sub
    }

    /// A free host port, for a container whose port must survive a restart.
    fn free_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
        listener
            .local_addr()
            .expect("read the bound address")
            .port()
    }

    /// async-nats keeps a pending flush across a reconnect, so a flush can
    /// return `Ok` on the new connection after writes on the old one were
    /// lost. No record may be reported sent once the connection was replaced.
    #[tokio::test]
    async fn reconnect_during_a_batch_reports_unconfirmed() {
        let port = free_port();
        let container = NatsContainer::default()
            .with_cmd(&NatsServerCmd::default())
            .with_mapped_port(port, ContainerPort::Tcp(4222))
            .start()
            .await
            .expect("start NATS container");
        let host = container.get_host().await.expect("get host");
        let client = connect(&format!("nats://{host}:{port}")).await;
        let stats = client.inner().statistics();
        let before = stats.connects.load(Ordering::Acquire);

        let total = 400_000;
        let batch: Vec<Vec<u8>> = (0..total).map(|_| vec![b'x'; 256]).collect();
        let publisher = NatsCorePublisher::new(client.clone());
        let task_stats = stats.clone();
        let handle = tokio::spawn(async move {
            let report = publisher.publish_batch_report::<Bulk>(&batch).await;
            let at_return = task_stats.connects.load(Ordering::Acquire);
            (report.resolve(total), at_return)
        });

        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while stats.out_messages.load(Ordering::Acquire) == 0 && !handle.is_finished() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the batch never started sending"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            !handle.is_finished(),
            "the batch finished before the restart"
        );
        container.stop().await.expect("stop the server");
        container.start().await.expect("start the server again");

        let (outcome, at_return) = tokio::time::timeout(Duration::from_secs(120), handle)
            .await
            .expect("the batch returns once the client reconnects")
            .expect("the batch task does not panic");

        assert!(
            at_return > before,
            "the restart did not land inside the batch; the test exercised nothing"
        );
        assert_eq!(
            outcome.succeeded, 0,
            "no record is reported sent across a reconnect"
        );
        assert_eq!(usize::try_from(outcome.failed).unwrap(), total);
        let err = outcome.result.expect_err("the batch is unconfirmed");
        assert!(
            matches!(&err, ShoveError::Connection(msg) if msg.contains("unconfirmed")),
            "got {err:?}"
        );
    }
}
