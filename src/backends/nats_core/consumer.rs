use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use async_nats::header::{HeaderValue, NATS_MESSAGE_ID};
use async_nats::{HeaderMap, Message};
use futures_util::StreamExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::backend::{ConsumerImpl, ConsumerOptionsInner};
use crate::backends::nats_common::headers::{
    DEATH_COUNT_HEADER, DEATH_REASON_HEADER, ORIGINAL_QUEUE_HEADER, RETRY_COUNT_HEADER,
    extract_string_headers, get_retry_count, header_value,
};
use crate::backends::nats_common::invoke::{Guarded, guarded, invoke_handler};
use crate::consumer::validate_message_size;
use crate::error::{Result, ShoveError};
use crate::handler::MessageHandler;
use crate::metadata::{DeadMessageMetadata, MessageMetadata};
use crate::metrics::{self, FailReason, PendingDiscard};
use crate::outcome::Outcome;
use crate::routing::{RetryDecision, decide_retry, hold_delay};
use crate::topic::{SequencedTopic, Topic};
use crate::topology::QueueTopology;

use super::client::NatsCoreClient;
use super::publisher::PUBLISH_FLUSH_TIMEOUT;
use super::topology::validate_core_topology;

/// Consumes over core NATS: at-most-once, with `Retry` and `Defer` carried
/// out in process.
///
/// Every consumer of a topic joins one queue group named after the queue, so
/// the server hands each message to one of them. A message is gone from the
/// server once delivered: a retried or deferred message is held in memory,
/// keeping its processing slot for the whole hold, and is lost if the process
/// stops first. A terminal outcome publishes a dead letter to the topic's DLQ
/// subject, with no confirmation, or drops the message when there is none.
#[derive(Clone)]
pub struct NatsCoreConsumer {
    client: NatsCoreClient,
}

impl NatsCoreConsumer {
    pub fn new(client: NatsCoreClient) -> Self {
        Self { client }
    }

    pub(crate) async fn run_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        let topology = T::topology();
        let queue = topology.queue();
        check_entry(topology, &options, "NatsCoreConsumer::run")?;

        let mut subscriber = self
            .client
            .inner()
            .queue_subscribe(queue.to_string(), queue.to_string())
            .await
            .map_err(|e| {
                ShoveError::Connection(format!("failed to subscribe to '{queue}': {e}"))
            })?;

        // Zero is lowered to one, as `ConsumerOptions::with_prefetch_count` documents.
        let prefetch = options.prefetch_count.max(1);
        let slots = Arc::new(Semaphore::new(usize::from(prefetch)));
        let shutdown = options.shutdown.clone();
        tracing::info!(
            queue,
            prefetch_count = prefetch,
            max_retries = options.max_retries,
            "NATS core consumer started"
        );
        let worker = Arc::new(Worker::<T, H> {
            client: self.client.clone(),
            topology,
            handler,
            ctx,
            options,
            _topic: PhantomData,
        });

        let mut tasks = JoinSet::new();
        let result = loop {
            let slot = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break Ok(()),
                slot = Arc::clone(&slots).acquire_owned() => slot,
            };
            let Ok(slot) = slot else {
                break Err(ShoveError::Connection(format!(
                    "the processing slots of '{queue}' were closed"
                )));
            };
            let next = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break Ok(()),
                next = subscriber.next() => next,
            };
            let Some(msg) = next else {
                break self.subscription_ended(queue);
            };
            tasks.spawn(Arc::clone(&worker).process(msg, slot));
            while let Some(done) = tasks.try_join_next() {
                log_task_end(done, queue);
            }
        };

        if let Err(e) = subscriber.unsubscribe().await {
            tracing::debug!(error = %e, queue, "unsubscribe after the consumer stopped failed");
        }
        while let Some(done) = tasks.join_next().await {
            log_task_end(done, queue);
        }
        result
    }

    /// Consumes the topic's DLQ subject live, with the default consumer
    /// options, until the client is shut down. Only dead letters published
    /// while it runs are received: core NATS keeps none for later.
    pub async fn run_dlq<T, H>(&self, handler: H, ctx: H::Context) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        let options = ConsumerOptionsInner::defaults_with_shutdown(self.client.shutdown_token());
        self.run_dlq_with_inner::<T, H>(handler, ctx, options).await
    }

    pub(crate) async fn run_dlq_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        let topology = T::topology();
        let queue = topology.queue();
        check_entry(topology, &options, "NatsCoreConsumer::run_dlq")?;
        let dlq = topology.dlq().ok_or_else(|| {
            ShoveError::Topology(format!(
                "topic '{queue}': run_dlq requires a DLQ to be configured"
            ))
        })?;
        if let Some(outcome) = &options.handler_timeout_outcome {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}': `with_handler_timeout_outcome({outcome:?})` does not apply to \
                 `run_dlq`, which routes no dead letter again and so has no outcome to give a \
                 timed-out `handle_dead`; drop the call"
            )));
        }

        let mut subscriber = self
            .client
            .inner()
            .subscribe(dlq.to_string())
            .await
            .map_err(|e| ShoveError::Connection(format!("failed to subscribe to '{dlq}': {e}")))?;
        let group = options.consumer_group.as_deref();
        tracing::info!(dlq, "NATS core DLQ consumer started");

        let result = loop {
            let next = tokio::select! {
                biased;
                _ = options.shutdown.cancelled() => break Ok(()),
                next = subscriber.next() => next,
            };
            let Some(msg) = next else {
                break self.subscription_ended(dlq);
            };
            metrics::record_message_size(queue, group, msg.payload.len());
            if let Err(e) = validate_message_size(msg.payload.len(), options.max_message_size) {
                tracing::warn!(
                    error = %e,
                    bytes = msg.payload.len(),
                    dlq,
                    "oversized DLQ message, discarding"
                );
                continue;
            }
            let payload = match <T::Codec as crate::Codec<T::Message>>::decode_owned(
                msg.payload.clone(),
            ) {
                Ok(payload) => payload,
                Err(e) => {
                    tracing::error!(error = %e, dlq, "failed to deserialize DLQ message, discarding");
                    continue;
                }
            };
            let metadata = dead_metadata(&msg);
            let call = guarded(
                handler.handle_dead(payload, metadata, &ctx),
                options.handler_timeout,
            )
            .await;
            match call {
                Guarded::Done(()) => {}
                Guarded::Panicked(e) => tracing::warn!(error = %e, dlq, "handle_dead panicked"),
                Guarded::TimedOut(limit) => {
                    tracing::warn!(?limit, dlq, "handle_dead timed out");
                }
            }
        };

        if let Err(e) = subscriber.unsubscribe().await {
            tracing::debug!(error = %e, dlq, "unsubscribe after the DLQ consumer stopped failed");
        }
        result
    }

    /// A subscription that ends on its own ends the consumer: cleanly when the
    /// client was shut down, as an error otherwise.
    fn subscription_ended(&self, subject: &str) -> Result<()> {
        if self.client.shutdown_token().is_cancelled() {
            return Ok(());
        }
        Err(ShoveError::Connection(format!(
            "the subscription to '{subject}' ended"
        )))
    }
}

fn log_task_end(done: std::result::Result<(), tokio::task::JoinError>, queue: &str) {
    if let Err(e) = done {
        tracing::error!(error = %e, queue, "a message task ended abnormally");
    }
}

/// The checks every consume entry point runs before it subscribes.
fn check_entry(
    topology: &QueueTopology,
    options: &ConsumerOptionsInner,
    entry_point: &str,
) -> Result<()> {
    validate_core_topology(topology)?;
    refuse_reconnect_limit(topology.queue(), options.max_reconnect_attempts)?;
    options.refuse_broadcast_start(topology.queue(), entry_point)
}

/// Refuses an explicit reconnect budget: async-nats restores a core
/// subscription on every reconnect, so no consumer loop exists to bound.
fn refuse_reconnect_limit(queue: &str, max_reconnect_attempts: Option<u32>) -> Result<()> {
    match max_reconnect_attempts {
        None => Ok(()),
        Some(limit) => Err(ShoveError::Topology(format!(
            "topic '{queue}': `with_max_reconnect_attempts({limit})` does not apply to NatsCore, \
             where the client restores every subscription on reconnect and no consumer loop \
             reconnects on its own; drop the call"
        ))),
    }
}

fn sequenced_refusal(queue: &str) -> ShoveError {
    ShoveError::Topology(format!(
        "topic '{queue}': sequenced consumption is not supported on NatsCore (core NATS has no \
         ordered, acknowledged delivery)"
    ))
}

/// What `route_outcome` leaves the message task to do.
enum Routed {
    /// The message is settled, or abandoned at shutdown.
    Done,
    /// Call the handler again with the same message.
    Again,
}

struct Worker<T: Topic, H: MessageHandler<T>> {
    client: NatsCoreClient,
    topology: &'static QueueTopology,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
    _topic: PhantomData<fn() -> T>,
}

impl<T: Topic, H: MessageHandler<T>> Worker<T, H> {
    fn group(&self) -> Option<&str> {
        self.options.consumer_group.as_deref()
    }

    /// Handles one delivered message to the end, holding `_slot` throughout,
    /// in-process retries and defers included.
    async fn process(self: Arc<Self>, mut msg: Message, _slot: OwnedSemaphorePermit) {
        let queue = self.topology.queue();
        metrics::record_message_size(queue, self.group(), msg.payload.len());

        if let Err(e) = self
            .options
            .validate_payload_message_size(msg.payload.len())
        {
            tracing::warn!(error = %e, queue, "oversized message, dead-lettering");
            self.settle_unhandled(&msg, &e.to_string(), FailReason::Oversize)
                .await;
            return;
        }

        let mut retry_count = get_retry_count(&msg.headers);
        loop {
            let payload = match <T::Codec as crate::Codec<T::Message>>::decode_owned(
                msg.payload.clone(),
            ) {
                Ok(payload) => payload,
                Err(e) => {
                    tracing::error!(error = %e, queue, "failed to deserialize message, dead-lettering");
                    self.settle_unhandled(&msg, "deserialization_error", FailReason::Deserialize)
                        .await;
                    return;
                }
            };
            let metadata = message_metadata(&msg, retry_count);
            let outcome = invoke_handler(
                self.handler.handle(payload, metadata, &self.ctx),
                self.options.handler_timeout,
                self.options.handler_timeout_outcome.as_ref(),
                queue,
                self.group(),
            )
            .await;
            match self
                .route_outcome(&mut msg, outcome, &mut retry_count)
                .await
            {
                Routed::Done => return,
                Routed::Again => {}
            }
        }
    }

    /// Dead-letters, or drops, a message the handler never saw.
    async fn settle_unhandled(&self, msg: &Message, reason: &str, fail: FailReason) {
        let topology = self.topology;
        let pending = metrics::record_terminal(
            topology.queue(),
            self.group(),
            fail,
            topology.dlq().is_some(),
        );
        dead_letter(&self.client, topology, msg, reason, pending).await;
    }

    /// Settles `msg` by `outcome`. A `Retry` or `Defer` holds the message
    /// here for its delay and asks for another call; a `Retry` also counts
    /// one more retry, in `retry_count` and in the message's header.
    async fn route_outcome(
        &self,
        msg: &mut Message,
        outcome: Outcome,
        retry_count: &mut u32,
    ) -> Routed {
        let topology = self.topology;
        match decide_retry(&outcome, *retry_count, self.options.max_retries) {
            RetryDecision::Ack => Routed::Done,
            RetryDecision::Dlq { reason } => {
                let fail = if reason == "rejected" {
                    tracing::warn!(
                        topic = topology.queue(),
                        dlq = topology.dlq(),
                        payload_bytes = msg.payload.len(),
                        "message rejected"
                    );
                    FailReason::Rejected
                } else {
                    FailReason::MaxRetriesExceeded
                };
                let pending = metrics::record_terminal(
                    topology.queue(),
                    self.group(),
                    fail,
                    topology.dlq().is_some(),
                );
                dead_letter(&self.client, topology, msg, reason, pending).await;
                Routed::Done
            }
            RetryDecision::Hold { increment } => {
                let tier = if increment { *retry_count } else { 0 };
                if !self.hold(hold_delay(topology.hold_queues(), tier)).await {
                    return Routed::Done;
                }
                if increment {
                    *retry_count = retry_count.saturating_add(1);
                    msg.headers
                        .get_or_insert_with(HeaderMap::new)
                        .insert(RETRY_COUNT_HEADER, HeaderValue::from(*retry_count));
                }
                Routed::Again
            }
        }
    }

    /// Waits out `delay`. `false` when shutdown fired first.
    async fn hold(&self, delay: Duration) -> bool {
        let shutdown: &CancellationToken = &self.options.shutdown;
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                tracing::debug!(queue = self.topology.queue(), "shutdown during a hold, dropping the message");
                false
            }
            _ = tokio::time::sleep(delay) => true,
        }
    }
}

/// Publishes `msg` to the topology's DLQ subject with its headers and the
/// death headers, and settles `pending`. Core NATS keeps no original, so a
/// copy refused before it was enqueued is a loss, `confirm_lost`. An enqueued
/// copy may still reach the DLQ, so it `survived` whatever the flush that
/// follows reports. With no DLQ the message is dropped and `pending`
/// confirmed.
async fn dead_letter(
    client: &NatsCoreClient,
    topology: &QueueTopology,
    msg: &Message,
    reason: &str,
    pending: PendingDiscard,
) {
    let queue = topology.queue();
    let Some(dlq) = topology.dlq() else {
        tracing::warn!(queue, reason, "no DLQ configured, message discarded");
        pending.confirm();
        return;
    };
    let headers = match dead_letter_headers(queue, msg, reason) {
        Ok(headers) => headers,
        Err(e) => {
            tracing::error!(error = %e, queue, dlq, "cannot build the dead letter, message lost");
            pending.confirm_lost();
            return;
        }
    };
    let inner = client.inner();
    if let Err(e) = inner
        .publish_with_headers(dlq.to_string(), headers, msg.payload.clone())
        .await
    {
        tracing::error!(error = %e, kind = ?e.kind(), queue, dlq, "dead letter refused, message lost");
        pending.confirm_lost();
        return;
    }
    pending.survived();
    match tokio::time::timeout(PUBLISH_FLUSH_TIMEOUT, inner.flush()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::warn!(error = %e, queue, dlq, "dead letter unconfirmed, flush failed")
        }
        Err(_) => tracing::warn!(queue, dlq, "dead letter unconfirmed, flush timed out"),
    }
}

/// The message's own headers plus the death headers.
fn dead_letter_headers(queue: &str, msg: &Message, reason: &str) -> Result<HeaderMap> {
    let mut headers = msg.headers.clone().unwrap_or_default();
    let deaths = header_u32(&msg.headers, DEATH_COUNT_HEADER);
    headers.insert(
        DEATH_REASON_HEADER,
        header_value(DEATH_REASON_HEADER, reason)?,
    );
    headers.insert(
        ORIGINAL_QUEUE_HEADER,
        header_value(ORIGINAL_QUEUE_HEADER, queue)?,
    );
    headers.insert(
        DEATH_COUNT_HEADER,
        HeaderValue::from(deaths.saturating_add(1)),
    );
    Ok(headers)
}

fn header_str<'a>(headers: &'a Option<HeaderMap>, name: &str) -> Option<&'a str> {
    headers
        .as_ref()
        .and_then(|h| h.get(name))
        .map(HeaderValue::as_str)
}

fn header_u32(headers: &Option<HeaderMap>, name: &str) -> u32 {
    header_str(headers, name)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Core NATS reports no delivery count, position or timestamp, and never
/// redelivers.
fn message_metadata(msg: &Message, retry_count: u32) -> MessageMetadata {
    MessageMetadata {
        retry_count,
        delivery_id: header_str(&msg.headers, NATS_MESSAGE_ID.as_ref())
            .unwrap_or_default()
            .to_string(),
        redelivered: false,
        delivery_count: None,
        partition: None,
        offset: None,
        timestamp_ms: None,
        headers: Arc::new(extract_string_headers(&msg.headers)),
    }
}

fn dead_metadata(msg: &Message) -> DeadMessageMetadata {
    DeadMessageMetadata {
        message: message_metadata(msg, get_retry_count(&msg.headers)),
        reason: header_str(&msg.headers, DEATH_REASON_HEADER).map(str::to_string),
        original_queue: header_str(&msg.headers, ORIGINAL_QUEUE_HEADER).map(str::to_string),
        death_count: header_u32(&msg.headers, DEATH_COUNT_HEADER),
    }
}

impl ConsumerImpl for NatsCoreConsumer {
    async fn run<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        self.run_with_inner::<T, H>(handler, ctx, options).await
    }

    async fn run_fifo<T, H>(
        &self,
        _handler: H,
        _ctx: H::Context,
        _options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        Err(sequenced_refusal(T::topology().queue()))
    }

    async fn run_dlq<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        self.run_dlq_with_inner::<T, H>(handler, ctx, options).await
    }

    async fn spawn_fifo_shards<T, H>(
        &self,
        _handler: H,
        _ctx: H::Context,
        _options: ConsumerOptionsInner,
    ) -> Result<Vec<tokio::task::JoinHandle<Result<()>>>>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        Err(sequenced_refusal(T::topology().queue()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_nats::header::NATS_MESSAGE_ID;
    use async_nats::{HeaderMap, RequestErrorKind};
    use tokio::sync::Semaphore;
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::backends::nats_common::headers::{
        DEATH_COUNT_HEADER, DEATH_REASON_HEADER, ORIGINAL_QUEUE_HEADER, RETRY_COUNT_HEADER,
    };
    use crate::backends::nats_core::NatsCorePublisher;
    use crate::backends::nats_core::test_support::{
        QUIET, TIMEOUT, assert_nothing_more, connect, next, start_server, subscribe,
    };
    use crate::codec::RawBytesCodec;
    use crate::metadata::{DeadMessageMetadata, MessageMetadata};
    use crate::outcome::Outcome;
    use crate::topology::{SequenceFailure, TopologyBuilder};
    use crate::{define_sequenced_topic, define_topic};

    const PROBE: &[u8] = b"probe";
    const FAST_HOLD: Duration = Duration::from_millis(50);

    define_topic!(
        AckTopic,
        Vec<u8>,
        TopologyBuilder::new("core-con-ack").build(),
        codec = RawBytesCodec
    );

    define_topic!(
        RetryTopic,
        Vec<u8>,
        TopologyBuilder::new("core-con-retry")
            .hold_queue(FAST_HOLD)
            .dlq()
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        DlqTopic,
        Vec<u8>,
        TopologyBuilder::new("core-con-dlq").dlq().build(),
        codec = RawBytesCodec
    );

    define_topic!(
        NamedDlqTopic,
        Vec<u8>,
        TopologyBuilder::new("core-con-named")
            .dlq_named("core-con-custom-dead")
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        GroupDlqTopic,
        Vec<u8>,
        TopologyBuilder::new("core-con-grouped")
            .for_consumer_group("billing")
            .dlq()
            .build(),
        codec = RawBytesCodec
    );

    define_sequenced_topic!(
        Sequenced,
        Vec<u8>,
        |msg: &Vec<u8>| String::from_utf8_lossy(msg).into_owned(),
        TopologyBuilder::new("core-con-seq")
            .sequenced(SequenceFailure::Skip)
            .hold_queue(Duration::from_millis(100))
            .dlq()
            .build(),
        codec = RawBytesCodec
    );

    /// What the test handler does on one call.
    #[derive(Clone)]
    enum Act {
        Return(Outcome),
        Panic,
        Hang,
        /// Waits for a permit on the gate, then returns the outcome.
        #[cfg_attr(not(feature = "metrics"), allow(dead_code))]
        Gated(Arc<Semaphore>, Outcome),
    }

    /// Picks an [`Act`] from the payload and how many earlier calls it had.
    type Script = Arc<dyn Fn(&[u8], usize) -> Act + Send + Sync>;

    type Log<M> = Arc<Mutex<Vec<(Vec<u8>, M)>>>;

    /// Records every call; a `probe` payload only marks the handler ready.
    #[derive(Clone)]
    struct Probe {
        calls: Log<MessageMetadata>,
        dead: Log<DeadMessageMetadata>,
        ready: Arc<AtomicBool>,
        script: Script,
    }

    impl Probe {
        fn new(script: impl Fn(&[u8], usize) -> Act + Send + Sync + 'static) -> Self {
            Self {
                calls: Arc::default(),
                dead: Arc::default(),
                ready: Arc::default(),
                script: Arc::new(script),
            }
        }

        fn always(outcome: Outcome) -> Self {
            Self::new(move |_, _| Act::Return(outcome.clone()))
        }

        fn calls(&self) -> Vec<(Vec<u8>, MessageMetadata)> {
            self.calls.lock().unwrap().clone()
        }

        fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }

        fn dead(&self) -> Vec<(Vec<u8>, DeadMessageMetadata)> {
            self.dead.lock().unwrap().clone()
        }
    }

    impl<T: Topic<Message = Vec<u8>>> MessageHandler<T> for Probe {
        type Context = ();

        async fn handle(&self, message: Vec<u8>, metadata: MessageMetadata, _: &()) -> Outcome {
            if message == PROBE {
                self.ready.store(true, Ordering::Release);
                return Outcome::Ack;
            }
            let act = {
                let mut calls = self.calls.lock().unwrap();
                let earlier = calls.iter().filter(|(p, _)| *p == message).count();
                calls.push((message.clone(), metadata));
                (self.script)(&message, earlier)
            };
            match act {
                Act::Return(outcome) => outcome,
                Act::Panic => panic!("the handler panics on purpose"),
                Act::Hang => std::future::pending().await,
                Act::Gated(gate, outcome) => {
                    gate.acquire().await.unwrap().forget();
                    outcome
                }
            }
        }

        async fn handle_dead(&self, message: Vec<u8>, metadata: DeadMessageMetadata, _: &()) {
            if message == PROBE {
                self.ready.store(true, Ordering::Release);
                return;
            }
            self.dead.lock().unwrap().push((message, metadata));
        }
    }

    fn options() -> (ConsumerOptionsInner, CancellationToken) {
        let token = CancellationToken::new();
        (
            ConsumerOptionsInner::defaults_with_shutdown(token.clone()),
            token,
        )
    }

    fn spawn_run<T: Topic<Message = Vec<u8>>>(
        client: &NatsCoreClient,
        handler: Probe,
        options: ConsumerOptionsInner,
    ) -> JoinHandle<Result<()>> {
        let consumer = NatsCoreConsumer::new(client.clone());
        tokio::spawn(
            async move { ConsumerImpl::run::<T, Probe>(&consumer, handler, (), options).await },
        )
    }

    fn spawn_run_dlq<T: Topic<Message = Vec<u8>>>(
        client: &NatsCoreClient,
        handler: Probe,
        options: ConsumerOptionsInner,
    ) -> JoinHandle<Result<()>> {
        let consumer = NatsCoreConsumer::new(client.clone());
        tokio::spawn(async move {
            ConsumerImpl::run_dlq::<T, Probe>(&consumer, handler, (), options).await
        })
    }

    async fn publish_raw(raw: &async_nats::Client, subject: &str, payload: &[u8]) {
        raw.publish(subject.to_string(), payload.to_vec().into())
            .await
            .expect("raw publish");
        raw.flush().await.expect("raw flush");
    }

    /// Publishes probes to `subject` until every handler has seen one, so the
    /// consumers' subscriptions are registered with the server.
    async fn wait_ready(raw: &async_nats::Client, subject: &str, handlers: &[&Probe]) {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while !handlers.iter().all(|h| h.ready.load(Ordering::Acquire)) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the consumer never subscribed to {subject}"
            );
            publish_raw(raw, subject, PROBE).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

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

    async fn stop(token: CancellationToken, handle: JoinHandle<Result<()>>) {
        token.cancel();
        tokio::time::timeout(TIMEOUT, handle)
            .await
            .expect("the consumer stops in time")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
    }

    /// `true` when the server has no subscription interest in `subject`.
    async fn no_interest(raw: &async_nats::Client, subject: &str) -> bool {
        match raw
            .request(subject.to_string(), PROBE.to_vec().into())
            .await
        {
            Err(e) => e.kind() == RequestErrorKind::NoResponders,
            Ok(_) => false,
        }
    }

    fn header(headers: &Option<HeaderMap>, name: &str) -> Option<String> {
        headers
            .as_ref()
            .and_then(|h| h.get(name))
            .map(|v| v.as_str().to_string())
    }

    #[tokio::test]
    async fn ack_consumes_each_message_once() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Probe::always(Outcome::Ack);
        let (opts, token) = options();
        let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-ack", &[&handler]).await;

        let sent: Vec<Vec<u8>> = (0..10).map(|i| format!("m{i}").into_bytes()).collect();
        for payload in &sent {
            publish_raw(&raw, "core-con-ack", payload).await;
        }
        wait_until("all ten handled", || handler.call_count() >= 10).await;
        tokio::time::sleep(QUIET).await;
        stop(token, run).await;

        let mut seen: Vec<Vec<u8>> = handler.calls().into_iter().map(|(p, _)| p).collect();
        seen.sort();
        let mut expected = sent;
        expected.sort();
        assert_eq!(seen, expected, "each message is handled exactly once");
    }

    #[tokio::test]
    async fn two_consumers_in_the_queue_group_split_the_messages() {
        let server = start_server().await;
        let first_client = connect(&server.url).await;
        let second_client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let first = Probe::always(Outcome::Ack);
        let second = Probe::always(Outcome::Ack);
        let (first_opts, first_token) = options();
        let (second_opts, second_token) = options();
        let first_run = spawn_run::<AckTopic>(&first_client, first.clone(), first_opts);
        let second_run = spawn_run::<AckTopic>(&second_client, second.clone(), second_opts);
        wait_ready(&raw, "core-con-ack", &[&first, &second]).await;

        let sent: HashSet<Vec<u8>> = (0..50).map(|i| format!("m{i}").into_bytes()).collect();
        for payload in &sent {
            publish_raw(&raw, "core-con-ack", payload).await;
        }
        wait_until("all fifty handled", || {
            first.call_count() + second.call_count() >= 50
        })
        .await;
        tokio::time::sleep(QUIET).await;
        stop(first_token, first_run).await;
        stop(second_token, second_run).await;

        let a: HashSet<Vec<u8>> = first.calls().into_iter().map(|(p, _)| p).collect();
        let b: HashSet<Vec<u8>> = second.calls().into_iter().map(|(p, _)| p).collect();
        assert_eq!(first.call_count() + second.call_count(), 50);
        assert!(a.is_disjoint(&b), "no message reached both consumers");
        let union: HashSet<Vec<u8>> = a.union(&b).cloned().collect();
        assert_eq!(union, sent);
    }

    #[tokio::test]
    async fn retry_reinvokes_in_process_until_max_retries_then_dead_letters() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut dlq) = subscribe(&server.url, "core-con-retry-dlq").await;
        let handler = Probe::always(Outcome::Retry);
        let (mut opts, token) = options();
        opts.max_retries = 2;
        let run = spawn_run::<RetryTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-retry", &[&handler]).await;

        publish_raw(&raw, "core-con-retry", b"again").await;
        let dead = next(&mut dlq).await;
        assert_eq!(dead.payload.as_ref(), b"again");
        assert_eq!(
            header(&dead.headers, DEATH_REASON_HEADER).as_deref(),
            Some("max_retries_exceeded")
        );
        assert_eq!(
            header(&dead.headers, RETRY_COUNT_HEADER).as_deref(),
            Some("2")
        );
        assert_nothing_more(&mut dlq).await;
        stop(token, run).await;

        let counts: Vec<u32> = handler.calls().iter().map(|(_, m)| m.retry_count).collect();
        assert_eq!(counts, [0, 1, 2], "one first call and two retries");
    }

    #[tokio::test]
    async fn defer_reinvokes_without_incrementing_retry_count() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut dlq) = subscribe(&server.url, "core-con-retry-dlq").await;
        let handler = Probe::new(|_, earlier| {
            if earlier < 3 {
                Act::Return(Outcome::Defer)
            } else {
                Act::Return(Outcome::Ack)
            }
        });
        let (mut opts, token) = options();
        opts.max_retries = 1;
        let run = spawn_run::<RetryTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-retry", &[&handler]).await;

        publish_raw(&raw, "core-con-retry", b"later").await;
        wait_until("four calls", || handler.call_count() >= 4).await;
        tokio::time::sleep(QUIET).await;
        stop(token, run).await;

        let counts: Vec<u32> = handler.calls().iter().map(|(_, m)| m.retry_count).collect();
        assert_eq!(counts, [0, 0, 0, 0]);
        assert_nothing_more(&mut dlq).await;
    }

    #[tokio::test]
    async fn handler_timeout_honours_configured_outcome_reject() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut dlq) = subscribe(&server.url, "core-con-dlq-dlq").await;
        let handler = Probe::new(|_, _| Act::Hang);
        let (mut opts, token) = options();
        opts.handler_timeout = Some(Duration::from_millis(50));
        opts.handler_timeout_outcome = Some(Outcome::Reject);
        let run = spawn_run::<DlqTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-dlq", &[&handler]).await;

        publish_raw(&raw, "core-con-dlq", b"slow").await;
        let dead = next(&mut dlq).await;
        assert_eq!(dead.payload.as_ref(), b"slow");
        assert_eq!(
            header(&dead.headers, DEATH_REASON_HEADER).as_deref(),
            Some("rejected")
        );
        tokio::time::sleep(QUIET).await;
        assert_eq!(handler.call_count(), 1, "a rejected timeout is not retried");
        stop(token, run).await;
    }

    #[tokio::test]
    async fn panic_is_retried() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut dlq) = subscribe(&server.url, "core-con-retry-dlq").await;
        let handler = Probe::new(|_, earlier| {
            if earlier == 0 {
                Act::Panic
            } else {
                Act::Return(Outcome::Ack)
            }
        });
        let (opts, token) = options();
        let run = spawn_run::<RetryTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-retry", &[&handler]).await;

        publish_raw(&raw, "core-con-retry", b"boom").await;
        wait_until("two calls", || handler.call_count() >= 2).await;
        tokio::time::sleep(QUIET).await;
        stop(token, run).await;

        let counts: Vec<u32> = handler.calls().iter().map(|(_, m)| m.retry_count).collect();
        assert_eq!(counts, [0, 1], "the panic was retried once");
        assert_nothing_more(&mut dlq).await;
    }

    #[tokio::test]
    async fn metadata_has_no_broker_delivery_fields() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut watch) = subscribe(&server.url, "core-con-ack").await;
        let handler = Probe::always(Outcome::Ack);
        let (opts, token) = options();
        let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-ack", &[&handler]).await;
        while tokio::time::timeout(QUIET, futures_util::StreamExt::next(&mut watch))
            .await
            .is_ok()
        {}

        NatsCorePublisher::new(client.clone())
            .publish::<AckTopic>(&b"meta".to_vec())
            .await
            .expect("publish");
        let sent = next(&mut watch).await;
        let id =
            header(&sent.headers, NATS_MESSAGE_ID.as_ref()).expect("the publish carries an id");
        wait_until("one call", || handler.call_count() >= 1).await;
        stop(token, run).await;

        let calls = handler.calls();
        let (_, metadata) = calls.first().expect("one call");
        assert_eq!(metadata.retry_count, 0);
        assert_eq!(metadata.delivery_id, id);
        assert!(!metadata.redelivered);
        assert_eq!(metadata.delivery_count, None);
        assert_eq!(metadata.partition, None);
        assert_eq!(metadata.offset, None);
        assert_eq!(metadata.timestamp_ms, None);
    }

    #[tokio::test]
    async fn dlq_subject_honours_dlq_named_and_group_qualified_names() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, mut derived) = subscribe(&server.url, "core-con-dlq-dlq").await;
        let (_raw_named, mut named) = subscribe(&server.url, "core-con-custom-dead").await;
        let (_raw_grouped, mut grouped) =
            subscribe(&server.url, "core-con-grouped-billing-dlq").await;

        let a = Probe::always(Outcome::Reject);
        let b = Probe::always(Outcome::Reject);
        let c = Probe::always(Outcome::Reject);
        let (a_opts, a_token) = options();
        let (b_opts, b_token) = options();
        let (c_opts, c_token) = options();
        let a_run = spawn_run::<DlqTopic>(&client, a.clone(), a_opts);
        let b_run = spawn_run::<NamedDlqTopic>(&client, b.clone(), b_opts);
        let c_run = spawn_run::<GroupDlqTopic>(&client, c.clone(), c_opts);
        wait_ready(&raw, "core-con-dlq", &[&a]).await;
        wait_ready(&raw, "core-con-named", &[&b]).await;
        wait_ready(&raw, "core-con-grouped", &[&c]).await;

        publish_raw(&raw, "core-con-dlq", b"derived").await;
        publish_raw(&raw, "core-con-named", b"named").await;
        publish_raw(&raw, "core-con-grouped", b"grouped").await;

        assert_eq!(next(&mut derived).await.payload.as_ref(), b"derived");
        assert_eq!(next(&mut named).await.payload.as_ref(), b"named");
        let dead = next(&mut grouped).await;
        assert_eq!(dead.payload.as_ref(), b"grouped");
        assert_eq!(
            header(&dead.headers, ORIGINAL_QUEUE_HEADER).as_deref(),
            Some("core-con-grouped")
        );
        assert_eq!(
            header(&dead.headers, DEATH_COUNT_HEADER).as_deref(),
            Some("1")
        );

        stop(a_token, a_run).await;
        stop(b_token, b_run).await;
        stop(c_token, c_run).await;
    }

    #[tokio::test]
    async fn explicit_max_reconnect_attempts_is_refused_before_subscribing() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Probe::always(Outcome::Ack);
        let (mut opts, _token) = options();
        opts.max_reconnect_attempts = Some(3);

        let err = spawn_run::<AckTopic>(&client, handler.clone(), opts)
            .await
            .unwrap()
            .expect_err("an explicit reconnect limit is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("with_max_reconnect_attempts")),
            "got {err:?}"
        );
        assert!(
            no_interest(&raw, "core-con-ack").await,
            "nothing subscribed to the topic"
        );
        assert_eq!(handler.call_count(), 0);
    }

    #[tokio::test]
    async fn run_fifo_is_refused() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let consumer = NatsCoreConsumer::new(client);
        let expected = "topic 'core-con-seq': sequenced consumption is not supported on NatsCore \
                        (core NATS has no ordered, acknowledged delivery)";

        let (opts, _token) = options();
        let err = ConsumerImpl::run_fifo::<Sequenced, Probe>(
            &consumer,
            Probe::always(Outcome::Ack),
            (),
            opts,
        )
        .await
        .expect_err("run_fifo is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg == expected),
            "got {err:?}"
        );

        let (opts, _token) = options();
        let err = ConsumerImpl::spawn_fifo_shards::<Sequenced, Probe>(
            &consumer,
            Probe::always(Outcome::Ack),
            (),
            opts,
        )
        .await
        .expect_err("spawn_fifo_shards is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg == expected),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn run_dlq_receives_live_dead_letters() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let drain = Probe::always(Outcome::Ack);
        let (dlq_opts, dlq_token) = options();
        let dlq_run = spawn_run_dlq::<DlqTopic>(&client, drain.clone(), dlq_opts);
        wait_ready(&raw, "core-con-dlq-dlq", &[&drain]).await;

        let handler = Probe::always(Outcome::Reject);
        let (opts, token) = options();
        let run = spawn_run::<DlqTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-dlq", &[&handler]).await;

        publish_raw(&raw, "core-con-dlq", b"first").await;
        publish_raw(&raw, "core-con-dlq", b"second").await;
        wait_until("two dead letters", || drain.dead().len() >= 2).await;
        stop(token, run).await;
        stop(dlq_token, dlq_run).await;

        let dead = drain.dead();
        let payloads: HashSet<Vec<u8>> = dead.iter().map(|(p, _)| p.clone()).collect();
        assert_eq!(
            payloads,
            HashSet::from([b"first".to_vec(), b"second".to_vec()])
        );
        for (_, metadata) in &dead {
            assert_eq!(metadata.reason.as_deref(), Some("rejected"));
            assert_eq!(metadata.original_queue.as_deref(), Some("core-con-dlq"));
            assert_eq!(metadata.death_count, 1);
        }
    }

    #[tokio::test]
    async fn run_dlq_refuses_explicit_reconnect_limit_and_sequenced_topic_before_subscribing() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;

        let (mut opts, _token) = options();
        opts.max_reconnect_attempts = Some(3);
        let err = spawn_run_dlq::<DlqTopic>(&client, Probe::always(Outcome::Ack), opts)
            .await
            .unwrap()
            .expect_err("an explicit reconnect limit is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("with_max_reconnect_attempts")),
            "got {err:?}"
        );
        assert!(no_interest(&raw, "core-con-dlq-dlq").await);

        let (opts, _token) = options();
        let consumer = NatsCoreConsumer::new(client.clone());
        let err = ConsumerImpl::run_dlq::<Sequenced, Probe>(
            &consumer,
            Probe::always(Outcome::Ack),
            (),
            opts,
        )
        .await
        .expect_err("a sequenced topic is refused");
        assert!(matches!(&err, ShoveError::Topology(_)), "got {err:?}");
        assert!(no_interest(&raw, "core-con-seq-dlq").await);

        let (opts, _token) = options();
        let err = spawn_run_dlq::<AckTopic>(&client, Probe::always(Outcome::Ack), opts)
            .await
            .unwrap()
            .expect_err("a topic without a DLQ is refused");
        assert!(matches!(&err, ShoveError::Topology(_)), "got {err:?}");

        let (mut opts, _token) = options();
        opts.handler_timeout_outcome = Some(Outcome::Ack);
        let err = spawn_run_dlq::<DlqTopic>(&client, Probe::always(Outcome::Ack), opts)
            .await
            .unwrap()
            .expect_err("a handler timeout outcome is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("with_handler_timeout_outcome")),
            "got {err:?}"
        );
        assert!(no_interest(&raw, "core-con-dlq-dlq").await);
    }

    #[cfg(feature = "metrics")]
    mod discards {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

        use super::*;

        fn install() -> Snapshotter {
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            recorder.install().expect("install debugging recorder");
            snapshotter
        }

        /// The sum of every `shove_messages_discarded_total` series.
        fn discarded(snapshotter: &Snapshotter) -> u64 {
            snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| key.key().name() == "shove_messages_discarded_total")
                .map(|(.., value)| match value {
                    DebugValue::Counter(n) => n,
                    other => panic!("not a counter: {other:?}"),
                })
                .sum()
        }

        #[tokio::test]
        async fn dlq_publish_refused_before_submission_counts_one_discard() {
            let snapshotter = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, mut dlq) = subscribe(&server.url, "core-con-dlq-dlq").await;
            let handler = Probe::always(Outcome::Reject);
            let (mut opts, token) = options();
            opts.max_message_size = None;
            let run = spawn_run::<DlqTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-dlq", &[&handler]).await;

            // Fits bare; the dead letter's death headers push it over.
            let max_payload = client.inner().server_info().max_payload;
            let payload = vec![b'x'; max_payload - 16];
            publish_raw(&raw, "core-con-dlq", &payload).await;
            wait_until("one call", || handler.call_count() >= 1).await;
            stop(token, run).await;

            assert_nothing_more(&mut dlq).await;
            assert_eq!(discarded(&snapshotter), 1);
        }

        #[tokio::test]
        async fn dlq_publish_enqueued_counts_no_discard() {
            let snapshotter = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, mut dlq) = subscribe(&server.url, "core-con-dlq-dlq").await;
            let handler = Probe::always(Outcome::Reject);
            let (opts, token) = options();
            let run = spawn_run::<DlqTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-dlq", &[&handler]).await;

            publish_raw(&raw, "core-con-dlq", b"dead").await;
            assert_eq!(next(&mut dlq).await.payload.as_ref(), b"dead");
            stop(token, run).await;

            assert_eq!(discarded(&snapshotter), 0);
        }

        #[tokio::test]
        async fn dlq_publish_on_a_closed_client_counts_one_discard() {
            let snapshotter = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let gate = Arc::new(Semaphore::new(0));
            let handler = Probe::new({
                let gate = Arc::clone(&gate);
                move |_, _| Act::Gated(Arc::clone(&gate), Outcome::Reject)
            });
            let (opts, _token) = options();
            let run = spawn_run::<DlqTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-dlq", &[&handler]).await;

            publish_raw(&raw, "core-con-dlq", b"stranded").await;
            wait_until("the handler holds the message", || {
                handler.call_count() >= 1
            })
            .await;
            client.shutdown().await;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while client
                .inner()
                .publish("core-con-closed-probe", "x".into())
                .await
                .is_ok()
            {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the client still accepts publishes 5 s after shutdown"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            gate.add_permits(1);

            tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the consumer ends with its client")
                .expect("the consumer task does not panic")
                .expect("a client shutdown ends the consumer cleanly");
            assert_eq!(discarded(&snapshotter), 1);
        }
    }
}
