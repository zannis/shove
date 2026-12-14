use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_nats::client::FlushError;
use async_nats::{HeaderMap, PublishError, PublishErrorKind};
use bytes::Bytes;
use tokio::time::Instant;

use crate::backend::PublisherImpl;
use crate::backends::nats_common::publish::build_headers;
use crate::batch::BatchReport;
use crate::error::{Result, ShoveError};
use crate::publisher_internal::validate_headers;
use crate::topic::Topic;

use super::client::NatsCoreClient;
use super::session;
use super::topology::publish_subject;

// Bounds submission and flush together. async-nats 0.52's default request
// timeout (`options.rs:116`).
pub(super) const PUBLISH_FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

const UNCONFIRMED: &str =
    "publish unconfirmed: the NATS connection was replaced before the flush completed";

/// Publishes over core NATS: at-most-once, with no server confirmation.
///
/// `Ok` means the client accepted the message for transmission on the
/// connection it was submitted on, and a bounded `flush()` returned on that
/// same connection. It does not mean the message reached the socket or the
/// server: under write backpressure it can still sit in the client's write
/// buffer, and if the connection drops first it is lost. A message published
/// while no consumer is subscribed is dropped by the server and still returns
/// `Ok`. A reconnect, a flush failure, or a submission and flush that do not
/// finish together within 10 s, as while the server is down, is reported as an
/// unconfirmed error.
/// Nothing is retried.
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

    /// The one deadline a publish's submission and flush share. `None`
    /// past the clock's range, for no bound.
    fn deadline(&self) -> Option<Instant> {
        Instant::now().checked_add(self.flush_timeout)
    }

    /// Flushes the connection, bounded by `deadline`, and checks the
    /// connection is still the one generation `before` submitted on.
    async fn confirm(&self, deadline: Option<Instant>, before: u64) -> Result<()> {
        match session::before(deadline, self.client.inner().flush()).await {
            Some(flushed) => flushed.map_err(flush_error)?,
            None => {
                return Err(ShoveError::Connection(format!(
                    "publish unconfirmed: the flush timed out after {:?}",
                    self.flush_timeout
                )));
            }
        }
        if self.generation() != before {
            return Err(ShoveError::Connection(UNCONFIRMED.into()));
        }
        Ok(())
    }

    /// Submits one message, bounded by `deadline`. async-nats stops draining
    /// its command channel while it reconnects, so a full channel would wait
    /// forever.
    async fn submit(
        &self,
        deadline: Option<Instant>,
        prepared: Prepared,
    ) -> std::result::Result<(), SubmitError> {
        let submitted = session::before(
            deadline,
            self.client.inner().publish_with_headers(
                prepared.subject,
                prepared.headers,
                prepared.payload,
            ),
        )
        .await;
        match submitted {
            Some(Ok(())) => Ok(()),
            Some(Err(e)) => Err(SubmitError::Refused(e)),
            None => Err(SubmitError::TimedOut(ShoveError::Connection(format!(
                "publish unconfirmed: submission timed out after {:?}, the client could not accept it in time",
                self.flush_timeout
            )))),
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

    /// `validate_core_topology` refuses sequencing, so no message carries a
    /// sequence key.
    fn prepare<T: Topic>(
        subject: &str,
        message: &T::Message,
        extra: Option<&HashMap<String, String>>,
    ) -> Result<Prepared> {
        let payload = <T::Codec as crate::Codec<T::Message>>::encode_bytes(message)?;
        let headers = build_headers(extra, None)?;
        Ok(Prepared {
            subject: subject.to_string(),
            headers,
            payload,
        })
    }

    async fn publish_one(&self, prepared: Prepared) -> Result<()> {
        let before = self.generation();
        let deadline = self.deadline();
        self.submit(deadline, prepared)
            .await
            .map_err(SubmitError::into_shove)?;
        self.confirm(deadline, before).await
    }

    pub async fn publish<T: Topic>(&self, message: &T::Message) -> Result<()> {
        let subject = publish_subject(T::topology())?;
        let prepared = Self::prepare::<T>(subject, message, None)?;
        self.publish_one(prepared).await
    }

    pub async fn publish_with_headers<T: Topic>(
        &self,
        message: &T::Message,
        extra_headers: HashMap<String, String>,
    ) -> Result<()> {
        let subject = publish_subject(T::topology())?;
        validate_headers(&extra_headers, &[])?;
        let prepared = Self::prepare::<T>(subject, message, Some(&extra_headers))?;
        self.publish_one(prepared).await
    }

    /// Prepares every message first: an encoding or header failure leaves the
    /// whole batch unattempted and sends nothing. Then submits in order and
    /// flushes once at the end. A message the client refuses (oversize,
    /// invalid subject) is `failed` and the batch goes on; a send failure
    /// stops it, leaving that message and the rest `unattempted`. A submitted message counts as sent
    /// once the client accepted it and the final flush returned on the
    /// connection it was submitted on; it is not known to have reached the
    /// socket. On a reconnect, flush failure or flush timeout it is
    /// `unattempted`. One 10 s deadline covers every submission and the final
    /// flush: a submission that times out stops the batch like a send failure.
    pub(crate) async fn publish_batch_report<T: Topic>(
        &self,
        messages: &[T::Message],
    ) -> BatchReport {
        let total = messages.len();
        let subject = match publish_subject(T::topology()) {
            Ok(subject) => subject,
            Err(e) => return BatchReport::wholly_unattempted(total, e),
        };
        let prepared: Result<Vec<Prepared>> = messages
            .iter()
            .map(|message| Self::prepare::<T>(subject, message, None))
            .collect();
        let prepared = match prepared {
            Ok(p) => p,
            Err(e) => return BatchReport::wholly_unattempted(total, e),
        };
        let before = self.generation();
        let deadline = self.deadline();
        let mut failed: Vec<usize> = Vec::new();
        let mut submitted: Vec<usize> = Vec::new();
        let mut unattempted: Vec<usize> = Vec::new();
        let mut first_err: Option<ShoveError> = None;
        let mut send_broke = false;

        for (i, prepared) in prepared.into_iter().enumerate() {
            match self.submit(deadline, prepared).await {
                Ok(()) => submitted.push(i),
                Err(e) if e.breaks_batch() => {
                    first_err = Some(e.into_shove());
                    unattempted.extend(i..total);
                    send_broke = true;
                    break;
                }
                Err(e) => {
                    failed.push(i);
                    first_err.get_or_insert(e.into_shove());
                }
            }
        }

        if !submitted.is_empty()
            && let Err(err) = self.confirm(deadline, before).await
        {
            unattempted.extend(submitted);
            // The send failure that stopped the batch stays the cause.
            if !send_broke {
                first_err = Some(err);
            }
        }

        match first_err {
            None => BatchReport::all_succeeded(),
            err => BatchReport::sparse(failed, unattempted, err),
        }
    }
}

enum SubmitError {
    Refused(PublishError),
    TimedOut(ShoveError),
}

impl SubmitError {
    /// A send failure or timeout stops a batch; a refused message does not.
    fn breaks_batch(&self) -> bool {
        match self {
            Self::TimedOut(_) => true,
            Self::Refused(e) => e.kind() == PublishErrorKind::Send,
        }
    }

    fn into_shove(self) -> ShoveError {
        match self {
            Self::Refused(e) => publish_error(e),
            Self::TimedOut(e) => e,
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

    use async_nats::header::NATS_MESSAGE_ID;
    use testcontainers::ImageExt;
    use testcontainers::core::ContainerPort;
    use testcontainers::runners::AsyncRunner;
    use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

    use super::*;
    use crate::backends::nats_core::test_support::{
        TIMEOUT, assert_nothing_more, connect, next, start_server, sub_on, subscribe,
        wait_disconnected,
    };
    use crate::codec::RawBytesCodec;
    use crate::topology::{SequenceFailure, TopologyBuilder};
    use crate::{SequencedTopic, define_sequenced_topic, define_topic};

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

    define_topic!(
        WildcardSubject,
        Vec<u8>,
        TopologyBuilder::new("core-pub-wild")
            .nats_subjects(["core-pub-wild.feed.>"])
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        StarSubject,
        Vec<u8>,
        TopologyBuilder::new("core-pub-star")
            .nats_subjects(["core-pub-star.*.feed"])
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        ConcreteSubject,
        Vec<u8>,
        TopologyBuilder::new("core-pub-concrete")
            .nats_subjects(["core-pub-concrete.feed.orders"])
            .build(),
        codec = RawBytesCodec
    );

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

    async fn assert_publish_refused<T: Topic<Message = Vec<u8>>>(publisher: &NatsCorePublisher) {
        let queue = T::topology().queue();
        let wildcard = |err: &ShoveError| {
            matches!(err, ShoveError::Topology(msg)
                if msg.contains(queue) && msg.contains("wildcard subject cannot be published to"))
        };
        let err = publisher
            .publish::<T>(&b"x".to_vec())
            .await
            .expect_err("a wildcard subject is refused");
        assert!(wildcard(&err), "got {err:?}");

        let err = publisher
            .publish_with_headers::<T>(&b"x".to_vec(), HashMap::new())
            .await
            .expect_err("a wildcard subject is refused");
        assert!(wildcard(&err), "got {err:?}");

        let outcome = publisher
            .publish_batch_report::<T>(&[b"a".to_vec(), b"b".to_vec()])
            .await
            .resolve(2);
        match &outcome.result {
            Err(err) => assert!(wildcard(err), "got {err:?}"),
            Ok(()) => panic!("a wildcard subject batch is refused"),
        }
        assert_eq!(outcome.succeeded, 0);
    }

    #[tokio::test]
    async fn publish_to_a_wildcard_subject_topic_is_refused() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (_raw, mut feed) = subscribe(&server.url, ">").await;
        let publisher = NatsCorePublisher::new(client);

        assert_publish_refused::<WildcardSubject>(&publisher).await;
        assert_publish_refused::<StarSubject>(&publisher).await;

        assert_nothing_more(&mut feed).await;
    }

    #[tokio::test]
    async fn publish_to_a_concrete_subject_topic_uses_that_subject() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut subject_sub) = subscribe(&server.url, "core-pub-concrete.feed.orders").await;
        let mut queue_sub = sub_on(&raw, "core-pub-concrete").await;
        let publisher = NatsCorePublisher::new(client);

        publisher
            .publish::<ConcreteSubject>(&b"one".to_vec())
            .await
            .expect("publish");
        publisher
            .publish_with_headers::<ConcreteSubject>(&b"two".to_vec(), HashMap::new())
            .await
            .expect("publish with headers");
        publisher
            .publish_batch_report::<ConcreteSubject>(&[b"three".to_vec()])
            .await
            .resolve(1)
            .result
            .expect("publish a batch");

        for expected in [b"one".as_slice(), b"two", b"three"] {
            assert_eq!(next(&mut subject_sub).await.payload.as_ref(), expected);
        }
        assert_nothing_more(&mut subject_sub).await;
        assert_nothing_more(&mut queue_sub).await;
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
        server.container.stop().await.expect("stop the server");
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

    #[tokio::test]
    async fn publish_returns_within_the_bound_when_the_client_cannot_accept_it() {
        use crate::backends::nats_core::test_support::fill_command_channel_during_outage;

        let server = start_server().await;
        let client = connect(&server.url).await;
        let fillers = fill_command_channel_during_outage(&server, &client).await;
        let mut publisher = NatsCorePublisher::new(client);
        publisher.flush_timeout = Duration::from_secs(1);

        let result = tokio::time::timeout(
            publisher.flush_timeout + Duration::from_secs(1),
            publisher.publish::<Plain>(&b"x".to_vec()),
        )
        .await
        .expect("the publish returns within the bound");
        let err = result.expect_err("a publish the client cannot accept is unconfirmed");
        assert!(matches!(&err, ShoveError::Connection(_)), "got {err:?}");
        for f in fillers {
            f.abort();
        }
    }

    #[tokio::test]
    async fn publish_batch_returns_within_the_bound_when_the_client_cannot_accept_it() {
        use crate::backends::nats_core::test_support::fill_command_channel_during_outage;

        let server = start_server().await;
        let client = connect(&server.url).await;
        let oversize = vec![b'x'; max_payload(&client) + 1];
        let fillers = fill_command_channel_during_outage(&server, &client).await;
        let mut publisher = NatsCorePublisher::new(client);
        publisher.flush_timeout = Duration::from_secs(1);

        let report = tokio::time::timeout(
            publisher.flush_timeout + Duration::from_secs(1),
            publisher.publish_batch_report::<Plain>(&[oversize, b"1".to_vec(), b"2".to_vec()]),
        )
        .await
        .expect("the batch returns within the bound");

        assert_eq!(sorted(report.failed_indices()), [0]);
        assert_eq!(sorted(report.unattempted_indices()), [1, 2]);
        assert!(
            matches!(report.first_err(), Some(ShoveError::Connection(msg)) if msg.contains("timed out")),
            "got {:?}",
            report.first_err()
        );
        for f in fillers {
            f.abort();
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
        server.container.stop().await.expect("stop the server");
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
