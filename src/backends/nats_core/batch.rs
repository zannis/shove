//! Core NATS batch consumption: messages accumulate in process from the
//! topic's queue group and reach the handler as one call.

use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use async_nats::Message;
use tokio::time::Instant;

use crate::backend::BatchConsumerImpl;
use crate::backend::batch_consumer::settling::{
    PREALLOC_CAP, batch_redelivery_backoff, invoke_batch_handler, next_redelivery_delay,
};
use crate::backend::batch_consumer::{
    BatchConsumerOptionsInner, BatchSettlement, settle_batch_outcome, validate_batch_topic,
};
use crate::backends::nats_common::headers::get_retry_count;
use crate::error::Result;
use crate::handler::BatchMessageHandler;
use crate::metadata::MessageMetadata;
use crate::metrics::{self, FailReason};
use crate::topic::{NotSequenced, Topic};

use super::client::NatsCoreClient;
use super::consumer::{
    DeadLetters, check_size, decode, message_metadata, refuse_reconnect_limit, subscription_ended,
};
use super::guards::DiscardGuard;
use super::publisher::PUBLISH_FLUSH_TIMEOUT;
use super::session::{Session, Subscription, sleep_unless_shut_down};
use super::topology::{subscribe_subject, validate_core_topology};

/// Consumes over core NATS in batches: at-most-once, accumulated in process.
///
/// Every batch consumer of a topic joins the topic's queue group, so the
/// server hands each message to one of them. Messages accumulate until
/// `max_batch_size` or `max_batch_age`, then reach the handler as one call.
/// A message over `max_message_size` or one that does not decode never
/// enters a batch: it is dead-lettered, or dropped when the topic has no DLQ.
///
/// `Ack` retires the batch. `Reject` enqueues each message's dead-letter copy
/// on the DLQ subject and flushes them once, the enqueues and the flush
/// bounded together at 10 s, with no server confirmation, or drops them when
/// the topic has no DLQ. `Retry` and `Defer` hand the same batch, metadata
/// unchanged, back to the handler after the batch redelivery backoff, with no
/// retry budget; the batch is held in memory meanwhile, while the
/// subscription goes unread.
///
/// Shutdown unsubscribes and lets a handler call in flight finish, within the
/// shutdown drain timeout: the handler timeout plus 5 s. A batch still held
/// then, partly accumulated or waiting for redelivery, is dropped and counted
/// as discarded under `reason="timeout"`, including when the task is aborted.
#[derive(Clone)]
pub struct NatsCoreBatchConsumer {
    client: NatsCoreClient,
    /// How long a rejected batch's dead letters wait to be enqueued and flushed.
    pub(crate) dlq_flush_timeout: Duration,
}

impl NatsCoreBatchConsumer {
    pub fn new(client: NatsCoreClient) -> Self {
        Self {
            client,
            dlq_flush_timeout: PUBLISH_FLUSH_TIMEOUT,
        }
    }
}

/// One accumulated message, counted as discarded unless it is settled.
struct Held<M> {
    msg: Message,
    /// The decoded payload, until a handler call takes it.
    payload: Option<M>,
    guard: DiscardGuard,
}

/// What a flush leaves the batch loop to do.
enum Settled {
    /// The batch is settled; accumulate the next one.
    Done,
    /// Hand the same batch to the handler again after the backoff.
    Redeliver,
}

impl BatchConsumerImpl for NatsCoreBatchConsumer {
    async fn run_batch<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        mut options: BatchConsumerOptionsInner,
    ) -> Result<()>
    where
        T: NotSequenced,
        H: BatchMessageHandler<T>,
    {
        validate_batch_topic::<T>()?;
        let topology = T::topology();
        validate_core_topology(topology)?;
        refuse_reconnect_limit(options.max_reconnect_attempts)?;
        let queue = topology.queue();
        let subscription = Subscription {
            subject: subscribe_subject(topology),
            queue_group: Some(queue),
            topic: queue,
            group: options.consumer_group.clone(),
            count_buffered: true,
        };
        let Some(mut session) = Session::open(
            &self.client,
            &mut options.shutdown,
            options.handler_timeout,
            subscription,
        )
        .await?
        else {
            return Ok(());
        };
        let dead_letters = DeadLetters {
            client: &self.client,
            topology,
            group: options.consumer_group.as_deref(),
            flush_timeout: self.dlq_flush_timeout,
        };
        // `with_max_batch_size` refuses zero; a batch of one is the floor regardless.
        let max_batch_size = options.max_batch_size.max(1);
        let mut held: Vec<Held<T::Message>> = Vec::with_capacity(max_batch_size.min(PREALLOC_CAP));
        let mut backoff = batch_redelivery_backoff();
        tracing::info!(
            queue,
            max_batch_size,
            max_batch_age = ?options.max_batch_age,
            "NATS core batch consumer started"
        );

        let result = 'run: loop {
            let mut flush_at: Option<Instant> = None;
            while held.len() < max_batch_size {
                let next = tokio::select! {
                    biased;
                    _ = options.shutdown.cancelled() => break 'run Ok(()),
                    () = until(flush_at), if !held.is_empty() => break,
                    next = session.next() => next,
                };
                let Some(msg) = next else {
                    break 'run subscription_ended(&self.client, queue);
                };
                let mut guard = session.discard_guard();
                let checked = check_size(queue, dead_letters.group, options.max_message_size, &msg)
                    .and_then(|()| decode::<T>(queue, &msg));
                match checked {
                    Ok(payload) => {
                        if held.is_empty() {
                            flush_at = Instant::now().checked_add(options.max_batch_age);
                        }
                        held.push(Held {
                            msg,
                            payload: Some(payload),
                            guard,
                        });
                    }
                    Err(unhandled) => {
                        let settle = dead_letters.settle_unhandled(&msg, &unhandled, &mut guard);
                        if unless_shut_down(settle, &mut session, queue)
                            .await
                            .is_none()
                        {
                            break 'run Ok(());
                        }
                    }
                }
            }

            loop {
                let flush = flush::<T, H>(&handler, &ctx, &options, &dead_letters, &mut held);
                match unless_shut_down(flush, &mut session, queue).await {
                    None => break 'run Ok(()),
                    Some(Settled::Done) => {
                        backoff = batch_redelivery_backoff();
                        break;
                    }
                    Some(Settled::Redeliver) => {
                        let delay = next_redelivery_delay(&mut backoff);
                        tracing::warn!(
                            queue,
                            batch_size = held.len(),
                            ?delay,
                            "batch handler returned a non-Ack outcome, redelivering the batch"
                        );
                        if !sleep_unless_shut_down(&options.shutdown, delay).await {
                            break 'run Ok(());
                        }
                    }
                }
            }
        };

        session.close().await;
        if !held.is_empty() {
            tracing::warn!(
                queue,
                held = held.len(),
                "dropping the batch held at shutdown"
            );
        }
        result
    }
}

/// Sleeps until `at`, or forever without one.
async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Runs `work` to completion, or until shutdown fires. Then it unsubscribes
/// and gives `work` what is left of the shutdown deadline: `None` once
/// shutdown fired, whether `work` finished or was dropped.
async fn unless_shut_down<F: Future>(
    work: F,
    session: &mut Session,
    queue: &str,
) -> Option<F::Output> {
    let mut work = pin!(work);
    let out = session.until_shut_down(work.as_mut()).await;
    if out.is_some() {
        return out;
    }
    // Unsubscribe first: the subscription goes unread while the batch finishes.
    session.close().await;
    if session.within_deadline(work).await.is_none() {
        tracing::warn!(
            queue,
            drain_timeout = ?session.drain_timeout(),
            "batch still in flight at the shutdown deadline, dropping it"
        );
    }
    None
}

/// Hands `held` to the handler once and settles it by the outcome. A settled
/// message leaves `held` with its guard disarmed; a `Redeliver` keeps them all.
async fn flush<T, H>(
    handler: &H,
    ctx: &H::Context,
    options: &BatchConsumerOptionsInner,
    dead_letters: &DeadLetters<'_>,
    held: &mut Vec<Held<T::Message>>,
) -> Settled
where
    T: Topic,
    H: BatchMessageHandler<T>,
{
    let topology = dead_letters.topology;
    let queue = topology.queue();
    let messages = take_messages::<T>(dead_letters, held).await;
    if messages.is_empty() {
        return Settled::Done;
    }
    let batch_size = u64::try_from(messages.len()).unwrap_or(u64::MAX);
    let outcome = invoke_batch_handler(
        || handler.handle_batch(messages, ctx),
        options.handler_timeout,
        options.handler_timeout_outcome.clone(),
        queue,
        dead_letters.group,
        batch_size,
    )
    .await;
    match settle_batch_outcome(&outcome) {
        BatchSettlement::Commit => {
            for entry in held.iter_mut() {
                entry.guard.disarm();
            }
            held.clear();
            Settled::Done
        }
        BatchSettlement::DeadLetter => {
            let has_dlq = topology.dlq().is_some();
            tracing::warn!(queue, dlq = topology.dlq(), batch_size, "batch rejected");
            let deadline = dead_letters.deadline();
            let mut enqueued = false;
            for mut entry in held.drain(..) {
                let pending = metrics::record_terminal(
                    queue,
                    dead_letters.group,
                    FailReason::Rejected,
                    has_dlq,
                );
                enqueued |= dead_letters
                    .enqueue(&entry.msg, "rejected", pending, &mut entry.guard, deadline)
                    .await;
            }
            if enqueued {
                dead_letters.flush(deadline).await;
            }
            Settled::Done
        }
        BatchSettlement::Redeliver => Settled::Redeliver,
    }
}

/// The batch's payloads with their metadata. A payload an earlier call took
/// is decoded again; one that no longer decodes is settled and leaves `held`.
async fn take_messages<T: Topic>(
    dead_letters: &DeadLetters<'_>,
    held: &mut Vec<Held<T::Message>>,
) -> Vec<(T::Message, MessageMetadata)> {
    let queue = dead_letters.topology.queue();
    let mut messages = Vec::with_capacity(held.len());
    let mut kept = Vec::with_capacity(held.len());
    for mut entry in held.drain(..) {
        let payload = match entry.payload.take() {
            Some(payload) => Ok(payload),
            None => decode::<T>(queue, &entry.msg),
        };
        match payload {
            Ok(payload) => {
                let metadata = message_metadata(&entry.msg, get_retry_count(&entry.msg.headers));
                messages.push((payload, metadata));
                kept.push(entry);
            }
            Err(unhandled) => {
                dead_letters
                    .settle_unhandled(&entry.msg, &unhandled, &mut entry.guard)
                    .await;
            }
        }
    }
    *held = kept;
    messages
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::ShoveError;
    #[cfg(feature = "metrics")]
    use crate::backends::nats_core::test_support::{QUIET, TIMEOUT, subscribe};
    use crate::backends::nats_core::test_support::{connect, raw_connect, start_server};
    use crate::batch_consumer::BatchConsumerOptions;
    use crate::codec::RawBytesCodec;
    use crate::outcome::Outcome;
    use crate::routing::shutdown_drain_timeout;
    #[cfg(feature = "nats")]
    use crate::topology::NatsStreamConfig;
    use crate::topology::TopologyBuilder;
    use crate::{define_topic, markers::NatsCore};

    const PROBE: &[u8] = b"probe";
    const AGE: Duration = Duration::from_millis(200);
    const QUIET_START: Duration = Duration::from_millis(200);

    define_topic!(
        External,
        Vec<u8>,
        TopologyBuilder::new("core-batch-external")
            .external()
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        Plain,
        Vec<u8>,
        TopologyBuilder::new("core-batch-plain").build(),
        codec = RawBytesCodec
    );

    #[cfg(feature = "metrics")]
    define_topic!(
        WithDlq,
        Vec<u8>,
        TopologyBuilder::new("core-batch-closed").dlq().build(),
        codec = RawBytesCodec
    );

    #[cfg(feature = "nats")]
    define_topic!(
        StreamConfigured,
        Vec<u8>,
        TopologyBuilder::new("core-batch-stream")
            .nats_stream_config(NatsStreamConfig::default())
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        SubjectsConfigured,
        Vec<u8>,
        TopologyBuilder::new("core-batch-subjects")
            .nats_subjects(["core-batch-subjects.a", "core-batch-subjects.b"])
            .build(),
        codec = RawBytesCodec
    );

    /// Acks batches of probes; answers a batch with real payloads after a
    /// permit on `gate`, with `outcome`.
    #[derive(Clone)]
    struct Gated {
        ready: Arc<AtomicBool>,
        batches: Arc<Mutex<Vec<Vec<Vec<u8>>>>>,
        gate: Arc<Semaphore>,
        outcome: Outcome,
    }

    impl Gated {
        fn new(outcome: Outcome) -> Self {
            Self {
                ready: Arc::default(),
                batches: Arc::default(),
                gate: Arc::new(Semaphore::new(0)),
                outcome,
            }
        }
    }

    impl<T: Topic<Message = Vec<u8>>> BatchMessageHandler<T> for Gated {
        type Context = ();

        async fn handle_batch(&self, messages: Vec<(Vec<u8>, MessageMetadata)>, _: &()) -> Outcome {
            let payloads: Vec<Vec<u8>> = messages.into_iter().map(|(p, _)| p).collect();
            if payloads.iter().all(|p| p == PROBE) {
                self.ready.store(true, Ordering::Release);
                return Outcome::Ack;
            }
            self.batches.lock().unwrap().push(payloads);
            self.gate.acquire().await.unwrap().forget();
            self.outcome.clone()
        }
    }

    fn options(max_batch_size: usize) -> BatchConsumerOptionsInner {
        BatchConsumerOptions::<NatsCore>::new()
            .with_max_batch_size(max_batch_size)
            .with_max_batch_age(AGE)
            .with_shutdown(CancellationToken::new())
            .into_inner()
    }

    #[cfg(feature = "metrics")]
    async fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while !done() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting: {what}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn run_batch_directly_refuses_external_and_jetstream_configured_topologies() {
        let server = start_server().await;
        let consumer = NatsCoreBatchConsumer::new(connect(&server.url).await);
        let handler = Gated::new(Outcome::Ack);

        let err = consumer
            .run_batch::<External, _>(handler.clone(), (), options(10))
            .await
            .expect_err("an external topology is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("core-batch-external")),
            "{err:?}"
        );

        #[cfg(feature = "nats")]
        {
            let err = consumer
                .run_batch::<StreamConfigured, _>(handler.clone(), (), options(10))
                .await
                .expect_err("a NATS stream config is refused");
            assert!(
                matches!(&err, ShoveError::Topology(msg) if msg.contains("core-batch-stream")),
                "{err:?}"
            );
        }

        let err = consumer
            .run_batch::<SubjectsConfigured, _>(handler.clone(), (), options(10))
            .await
            .expect_err("more than one NATS subject is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("core-batch-subjects")),
            "{err:?}"
        );

        let mut limited = options(10);
        limited.max_reconnect_attempts = Some(3);
        let err = consumer
            .run_batch::<Plain, _>(handler, (), limited)
            .await
            .expect_err("an explicit reconnect limit is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("with_max_reconnect_attempts")),
            "{err:?}"
        );
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn batch_reject_on_a_closed_client_counts_every_message_once() {
        use crate::backends::nats_core::test_support::totals::{discarded, install};
        use crate::backends::nats_core::test_support::wait_until_publish_fails;
        use crate::broker::Broker;

        const BATCH: usize = 5;
        let totals = install();
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Gated::new(Outcome::Reject);
        let consumer = Broker::<NatsCore>::from_client(client.clone()).batch_consumer();
        let opts = BatchConsumerOptions::<NatsCore>::new()
            .with_max_batch_size(BATCH)
            .with_max_batch_age(AGE);
        let run = tokio::spawn({
            let handler = handler.clone();
            async move { consumer.run::<WithDlq, _>(handler, (), opts).await }
        });

        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while !handler.ready.load(Ordering::Acquire) {
            assert!(tokio::time::Instant::now() < deadline, "never subscribed");
            raw.publish("core-batch-closed", PROBE.to_vec().into())
                .await
                .unwrap();
            raw.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(AGE + QUIET).await;

        for i in 0..BATCH {
            raw.publish("core-batch-closed", format!("m{i}").into())
                .await
                .unwrap();
        }
        raw.flush().await.unwrap();
        wait_until("the handler holds the batch", || {
            !handler.batches.lock().unwrap().is_empty()
        })
        .await;
        assert_eq!(handler.batches.lock().unwrap()[0].len(), BATCH);

        client.shutdown().await;
        wait_until_publish_fails(&client).await;
        handler.gate.add_permits(1);

        tokio::time::timeout(TIMEOUT, run)
            .await
            .expect("the consumer ends with its client")
            .expect("the consumer task does not panic")
            .expect("a client shutdown ends the consumer cleanly");
        tokio::time::sleep(QUIET).await;
        assert_eq!(discarded(&totals, &[]), BATCH as u64);
        assert_eq!(discarded(&totals, &[("reason", "rejected")]), BATCH as u64);
        assert_eq!(
            discarded(&totals, &[("reason", "timeout")]),
            0,
            "a dead letter refused by a closed client is not counted again by its guard"
        );
    }

    #[cfg(feature = "metrics")]
    define_topic!(
        StalledDlq,
        Vec<u8>,
        TopologyBuilder::new("core-batch-stalled").dlq().build(),
        codec = RawBytesCodec
    );

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn rejected_batch_flushes_once_within_one_deadline() {
        use crate::backends::nats_core::test_support::fill;
        use crate::backends::nats_core::test_support::totals::{discarded, install};

        const BATCH: usize = 5;
        let bound = Duration::from_secs(2);
        let margin = Duration::from_secs(1);
        let totals = install();
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Gated::new(Outcome::Reject);
        let mut consumer = NatsCoreBatchConsumer::new(client.clone());
        consumer.dlq_flush_timeout = bound;
        let mut opts = options(BATCH);
        opts.handler_timeout = None;
        let run = tokio::spawn({
            let handler = handler.clone();
            async move {
                BatchConsumerImpl::run_batch::<StalledDlq, _>(&consumer, handler, (), opts).await
            }
        });

        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while !handler.ready.load(Ordering::Acquire) {
            assert!(tokio::time::Instant::now() < deadline, "never subscribed");
            raw.publish("core-batch-stalled", PROBE.to_vec().into())
                .await
                .unwrap();
            raw.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(AGE + QUIET).await;
        for i in 0..BATCH {
            raw.publish("core-batch-stalled", format!("m{i}").into())
                .await
                .unwrap();
        }
        raw.flush().await.unwrap();
        wait_until("the handler holds the batch", || {
            !handler.batches.lock().unwrap().is_empty()
        })
        .await;
        assert_eq!(handler.batches.lock().unwrap()[0].len(), BATCH);

        // A paused broker keeps the TCP connection open while the client's
        // command channel, write buffer and socket fill up.
        server.container.pause().await.expect("pause the server");
        let (fillers, _) = fill(&client, 6_000);
        let full_by = tokio::time::Instant::now() + TIMEOUT;
        while tokio::time::timeout(
            Duration::from_millis(200),
            client.inner().publish("fill", "x".into()),
        )
        .await
        .is_ok()
        {
            assert!(
                tokio::time::Instant::now() < full_by,
                "the command channel never filled"
            );
        }

        let start = tokio::time::Instant::now();
        handler.gate.add_permits(1);
        wait_until("every dead letter of the batch is settled", || {
            discarded(&totals, &[("reason", "rejected")]) == BATCH as u64
        })
        .await;
        let elapsed = start.elapsed();

        assert!(
            elapsed >= bound,
            "the dead letters waited for the stalled client: {elapsed:?}"
        );
        assert!(
            elapsed <= bound + margin,
            "a rejected batch of {BATCH} took {elapsed:?}, past one {bound:?} deadline"
        );
        tokio::time::sleep(QUIET).await;
        assert_eq!(discarded(&totals, &[]), BATCH as u64);

        run.abort();
        for f in fillers {
            f.abort();
        }
        let _ = server.container.unpause().await;
    }

    define_topic!(
        Retrying,
        Vec<u8>,
        TopologyBuilder::new("core-batch-retry").build(),
        codec = RawBytesCodec
    );

    #[tokio::test]
    async fn client_shutdown_stops_batch_while_the_handler_retries() {
        #[cfg(feature = "metrics")]
        use crate::backends::nats_core::test_support::totals::{discarded, install};
        #[cfg(feature = "metrics")]
        let totals = install();
        let server = start_server().await;
        let client = connect(&server.url).await;
        let raw = raw_connect(&server.url).await;
        let handler = Gated::new(Outcome::Retry);
        handler.gate.add_permits(10_000);
        let options = options(3);
        let drain = shutdown_drain_timeout(options.handler_timeout);
        let consumer = NatsCoreBatchConsumer::new(client.clone());
        let run = tokio::spawn({
            let handler = handler.clone();
            async move {
                BatchConsumerImpl::run_batch::<Retrying, _>(&consumer, handler, (), options).await
            }
        });

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        while !handler.ready.load(Ordering::Acquire) {
            assert!(tokio::time::Instant::now() < deadline, "never subscribed");
            raw.publish("core-batch-retry", PROBE.to_vec().into())
                .await
                .expect("raw publish");
            raw.flush().await.expect("raw flush");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(AGE * 2).await;
        for i in 0..3 {
            raw.publish("core-batch-retry", format!("m{i}").into())
                .await
                .expect("raw publish");
        }
        raw.flush().await.expect("raw flush");
        while handler.batches.lock().unwrap().len() < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the batch was never retried"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        client.shutdown().await;
        tokio::time::timeout(drain + Duration::from_secs(2), run)
            .await
            .expect("a client shutdown stops the batch consumer within the drain deadline")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
        #[cfg(feature = "metrics")]
        {
            assert_eq!(discarded(&totals, &[("reason", "timeout")]), 3);
        }
    }

    #[tokio::test]
    async fn run_batch_returns_when_cancelled_while_subscribing_during_an_outage() {
        use crate::backends::nats_core::test_support::fill_command_channel_during_outage;

        let server = start_server().await;
        let client = connect(&server.url).await;
        let fillers = fill_command_channel_during_outage(&server, &client).await;

        let options = options(10);
        let token = options.shutdown.clone();
        let consumer = NatsCoreBatchConsumer::new(client.clone());
        let run = tokio::spawn(async move {
            BatchConsumerImpl::run_batch::<Plain, _>(
                &consumer,
                Gated::new(Outcome::Ack),
                (),
                options,
            )
            .await
        });
        tokio::time::sleep(QUIET_START).await;
        token.cancel();

        tokio::time::timeout(Duration::from_secs(2), run)
            .await
            .expect("cancelling stops a batch consumer that is still subscribing")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
        for f in fillers {
            f.abort();
        }
    }
}
