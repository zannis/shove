use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use async_nats::header::{HeaderValue, NATS_MESSAGE_ID};
use async_nats::{HeaderMap, Message};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::backend::invoke::{Guarded, guarded, invoke_handler};
use crate::backend::{ConsumerImpl, ConsumerOptionsInner};
use crate::backends::nats_common::headers::{
    DEATH_COUNT_HEADER, DEATH_REASON_HEADER, ORIGINAL_QUEUE_HEADER, RETRY_COUNT_HEADER,
    extract_string_headers, get_retry_count, header_str, header_u32, header_value,
};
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
use super::guards::DiscardGuard;
use super::publisher::PUBLISH_FLUSH_TIMEOUT;
use super::session::{Session, Subscription, before, sleep_unless_shut_down};
use super::topology::{subscribe_subject, validate_core_topology};

/// Consumes over core NATS: at-most-once, with `Retry` and `Defer` carried
/// out in process.
///
/// Every consumer of a topic joins one queue group named after the queue, so
/// the server hands each message to one of them. A message is gone from the
/// server once delivered: a retried or deferred message is held in memory,
/// keeping its processing slot for the whole hold, and is lost if the process
/// stops first. A terminal outcome publishes a dead letter to the topic's DLQ
/// subject, with no confirmation, or drops the message when there is none.
///
/// Shutdown unsubscribes, flushes the client and waits for the messages in
/// flight, all within the shutdown drain timeout: the handler timeout plus
/// 5 s. A message still buffered or held for a `Retry` or `Defer` then, or
/// still in a handler at the deadline, is dropped and counted as discarded
/// under `reason="timeout"`, including when the consumer task is aborted.
#[derive(Clone)]
pub struct NatsCoreConsumer {
    client: NatsCoreClient,
    /// How long a dead letter's flush waits for the server's confirmation.
    pub(crate) dlq_flush_timeout: Duration,
}

impl NatsCoreConsumer {
    pub fn new(client: NatsCoreClient) -> Self {
        Self {
            client,
            dlq_flush_timeout: PUBLISH_FLUSH_TIMEOUT,
        }
    }

    pub(crate) async fn run_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        mut options: ConsumerOptionsInner,
    ) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        let topology = T::topology();
        let queue = topology.queue();
        check_entry(topology, &options, "NatsCoreConsumer::run")?;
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
            dlq_flush_timeout: self.dlq_flush_timeout,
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
                next = session.next() => next,
            };
            let Some(msg) = next else {
                break subscription_ended(&self.client, queue);
            };
            let guard = session.discard_guard();
            tasks.spawn(Arc::clone(&worker).process(msg, slot, guard));
            while let Some(done) = tasks.try_join_next() {
                log_task_end(done, queue);
            }
        };

        self.shut_down(session, tasks, queue).await;
        result
    }

    /// Unsubscribes, flushes and waits for the messages in flight, every step
    /// within one shutdown deadline. Whatever is still held when a step runs
    /// out of time is dropped and counted by its guard.
    async fn shut_down(&self, mut session: Session, mut tasks: JoinSet<()>, queue: &str) {
        // Unsubscribe first, so the messages in flight finish with nothing new arriving.
        session.close().await;
        match session.within_deadline(self.client.inner().flush()).await {
            Some(Ok(())) => {}
            Some(Err(e)) => tracing::debug!(error = %e, queue, "flush at shutdown failed"),
            None => tracing::warn!(queue, "flush at shutdown timed out"),
        }
        let joined = session
            .within_deadline(async {
                while let Some(done) = tasks.join_next().await {
                    log_task_end(done, queue);
                }
            })
            .await;
        if joined.is_none() {
            tracing::warn!(
                queue,
                in_flight = tasks.len(),
                drain_timeout = ?session.drain_timeout(),
                "messages still in flight at the shutdown deadline, dropping them"
            );
            tasks.abort_all();
        }
    }

    /// Consumes the topic's DLQ subject live, with the default consumer
    /// options, until the client is shut down. Only dead letters published
    /// while it runs are received: core NATS keeps none for later. Every
    /// `run_dlq` consumer of the topic joins one queue group on the DLQ
    /// subject, so each dead letter reaches exactly one of them.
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
        mut options: ConsumerOptionsInner,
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

        let subscription = Subscription {
            subject: dlq,
            queue_group: Some(dlq),
            topic: queue,
            group: options.consumer_group.clone(),
            count_buffered: false,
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
        let group = options.consumer_group.as_deref();
        tracing::info!(dlq, "NATS core DLQ consumer started");

        let result = loop {
            let next = tokio::select! {
                biased;
                _ = options.shutdown.cancelled() => break Ok(()),
                next = session.next() => next,
            };
            let Some(msg) = next else {
                break subscription_ended(&self.client, dlq);
            };
            if check_size(queue, group, options.max_message_size, &msg).is_err() {
                continue;
            }
            let Ok(payload) = decode::<T>(queue, &msg) else {
                continue;
            };
            let metadata = dead_metadata(&msg);
            let call = guarded(
                handler.handle_dead(payload, metadata, &ctx),
                options.handler_timeout,
            );
            match session.unless_shut_down(call).await {
                Some(Guarded::Done(())) => {}
                Some(Guarded::Panicked(e)) => {
                    tracing::warn!(error = %e, dlq, "handle_dead panicked");
                }
                Some(Guarded::TimedOut(limit)) => {
                    tracing::warn!(?limit, dlq, "handle_dead timed out");
                }
                None => tracing::warn!(
                    dlq,
                    drain_timeout = ?session.drain_timeout(),
                    "handle_dead still running at the shutdown deadline, dropping it"
                ),
            }
            if session.stopping() {
                break Ok(());
            }
        };

        session.close().await;
        result
    }
}

/// A subscription that ends on its own ends the consumer: cleanly when the
/// client was shut down, as an error otherwise.
pub(super) fn subscription_ended(client: &NatsCoreClient, subject: &str) -> Result<()> {
    if client.shutdown_token().is_cancelled() {
        return Ok(());
    }
    Err(ShoveError::Connection(format!(
        "the subscription to '{subject}' ended"
    )))
}

/// Why a message never reached the handler: the discard reason to count and
/// the text a dead letter would carry.
pub(super) struct Unhandled {
    pub(super) fail: FailReason,
    pub(super) reason: String,
}

/// Records the message's size, then refuses it over `max_message_size`.
pub(super) fn check_size(
    queue: &str,
    group: Option<&str>,
    max_message_size: Option<usize>,
    msg: &Message,
) -> std::result::Result<(), Unhandled> {
    metrics::record_message_size(queue, group, msg.payload.len());
    validate_message_size(msg.payload.len(), max_message_size).map_err(|e| {
        tracing::warn!(error = %e, queue, "oversized message");
        Unhandled {
            fail: FailReason::Oversize,
            reason: e.to_string(),
        }
    })
}

/// Decodes the message's payload, or says why the handler never sees it.
pub(super) fn decode<T: Topic>(
    queue: &str,
    msg: &Message,
) -> std::result::Result<T::Message, Unhandled> {
    <T::Codec as crate::Codec<T::Message>>::decode_owned(msg.payload.clone()).map_err(|e| {
        tracing::error!(error = %e, queue, "failed to deserialize message");
        Unhandled {
            fail: FailReason::Deserialize,
            reason: "deserialization_error".into(),
        }
    })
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
    refuse_reconnect_limit(options.max_reconnect_attempts)?;
    options.refuse_broadcast_start(topology.queue(), entry_point)
}

/// Refuses an explicit reconnect budget: async-nats restores a core
/// subscription on every reconnect, so no consumer loop exists to bound.
pub(super) fn refuse_reconnect_limit(max_reconnect_attempts: Option<u32>) -> Result<()> {
    match max_reconnect_attempts {
        None => Ok(()),
        Some(_) => Err(ShoveError::Topology(
            "with_max_reconnect_attempts is not supported on NatsCore: async-nats reconnects the \
             shared client in place, so a consumer has no reconnect loop to bound"
                .into(),
        )),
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
    dlq_flush_timeout: Duration,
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
    /// in-process retries and defers included. `guard` counts the message as
    /// discarded unless it is settled.
    async fn process(
        self: Arc<Self>,
        mut msg: Message,
        _slot: OwnedSemaphorePermit,
        mut guard: DiscardGuard,
    ) {
        let queue = self.topology.queue();
        if let Err(unhandled) = check_size(queue, self.group(), self.options.max_message_size, &msg)
        {
            self.dead_letters()
                .settle_unhandled(&msg, &unhandled, &mut guard)
                .await;
            return;
        }

        let mut retry_count = get_retry_count(&msg.headers);
        loop {
            let payload = match decode::<T>(queue, &msg) {
                Ok(payload) => payload,
                Err(unhandled) => {
                    self.dead_letters()
                        .settle_unhandled(&msg, &unhandled, &mut guard)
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
                .route_outcome(&mut msg, outcome, &mut retry_count, &mut guard)
                .await
            {
                Routed::Done => return,
                Routed::Again => {}
            }
        }
    }

    fn dead_letters(&self) -> DeadLetters<'_> {
        DeadLetters {
            client: &self.client,
            topology: self.topology,
            group: self.group(),
            flush_timeout: self.dlq_flush_timeout,
        }
    }

    /// Settles `msg` by `outcome`. A `Retry` or `Defer` holds the message
    /// here for its delay and asks for another call; a `Retry` also counts
    /// one more retry, in `retry_count` and in the message's header. A hold
    /// cut short by shutdown leaves `guard` armed, so the message counts.
    async fn route_outcome(
        &self,
        msg: &mut Message,
        outcome: Outcome,
        retry_count: &mut u32,
        guard: &mut DiscardGuard,
    ) -> Routed {
        let topology = self.topology;
        match decide_retry(&outcome, *retry_count, self.options.max_retries) {
            RetryDecision::Ack => {
                guard.disarm();
                Routed::Done
            }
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
                self.dead_letters()
                    .dead_letter(msg, reason, pending, guard)
                    .await;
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
        let held = sleep_unless_shut_down(&self.options.shutdown, delay).await;
        if !held {
            tracing::debug!(
                queue = self.topology.queue(),
                "shutdown during a hold, dropping the message"
            );
        }
        held
    }
}

/// Where a consumer sends its dead letters, and how long it waits for one's
/// flush.
pub(super) struct DeadLetters<'a> {
    pub(super) client: &'a NatsCoreClient,
    pub(super) topology: &'static QueueTopology,
    pub(super) group: Option<&'a str>,
    pub(super) flush_timeout: Duration,
}

impl DeadLetters<'_> {
    /// Dead-letters, or drops, a message the handler never saw.
    pub(super) async fn settle_unhandled(
        &self,
        msg: &Message,
        unhandled: &Unhandled,
        guard: &mut DiscardGuard,
    ) {
        let pending = metrics::record_terminal(
            self.topology.queue(),
            self.group,
            unhandled.fail,
            self.topology.dlq().is_some(),
        );
        self.dead_letter(msg, &unhandled.reason, pending, guard)
            .await;
    }

    /// Dead-letters `msg` through [`Self::enqueue`] and [`Self::flush`],
    /// under one `flush_timeout` deadline.
    pub(super) async fn dead_letter(
        &self,
        msg: &Message,
        reason: &str,
        pending: PendingDiscard,
        guard: &mut DiscardGuard,
    ) {
        let deadline = self.deadline();
        if self.enqueue(msg, reason, pending, guard, deadline).await {
            self.flush(deadline).await;
        }
    }

    /// The deadline one dead letter, or one batch of them, settles within.
    pub(super) fn deadline(&self) -> Option<Instant> {
        Instant::now().checked_add(self.flush_timeout)
    }

    /// Enqueues `msg` on the topology's DLQ subject with its headers and the
    /// death headers, and settles `pending` and `guard`; `true` when a copy
    /// was enqueued and so is owed a [`Self::flush`]. Core NATS keeps no
    /// original, so a copy refused before it was enqueued is a loss,
    /// `confirm_lost`, and so is one the client did not accept by `deadline`.
    /// An enqueued copy may still reach the DLQ, so it `survived` whatever
    /// the flush that follows reports. With no DLQ the message is dropped
    /// and `pending` confirmed.
    pub(super) async fn enqueue(
        &self,
        msg: &Message,
        reason: &str,
        pending: PendingDiscard,
        guard: &mut DiscardGuard,
        deadline: Option<Instant>,
    ) -> bool {
        let queue = self.topology.queue();
        let Some(dlq) = self.topology.dlq() else {
            tracing::warn!(queue, reason, "no DLQ configured, message discarded");
            pending.confirm();
            guard.disarm();
            return false;
        };
        let headers = match dead_letter_headers(queue, msg, reason) {
            Ok(headers) => headers,
            Err(e) => {
                tracing::error!(error = %e, queue, dlq, "cannot build the dead letter, message lost");
                pending.confirm_lost();
                guard.disarm();
                return false;
            }
        };
        let enqueue =
            self.client
                .inner()
                .publish_with_headers(dlq.to_string(), headers, msg.payload.clone());
        let enqueued = match before(deadline, enqueue).await {
            Some(Ok(())) => {
                pending.survived();
                true
            }
            Some(Err(e)) => {
                tracing::error!(error = %e, queue, dlq, "dead letter refused, message lost");
                pending.confirm_lost();
                false
            }
            None => {
                tracing::error!(
                    queue,
                    dlq,
                    "dead letter not accepted by the client in time, message lost"
                );
                pending.confirm_lost();
                false
            }
        };
        guard.disarm();
        enqueued
    }

    /// Flushes the dead letters enqueued so far, by `deadline`. The result
    /// only feeds a log: every enqueued copy is already settled.
    pub(super) async fn flush(&self, deadline: Option<Instant>) {
        let queue = self.topology.queue();
        let dlq = self.topology.dlq();
        match before(deadline, self.client.inner().flush()).await {
            Some(Ok(())) => {}
            Some(Err(e)) => {
                tracing::warn!(error = %e, queue, dlq, "dead letter unconfirmed, flush failed")
            }
            None => tracing::warn!(queue, dlq, "dead letter unconfirmed, flush timed out"),
        }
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

/// Core NATS reports no delivery count, position or timestamp, and never
/// redelivers.
pub(super) fn message_metadata(msg: &Message, retry_count: u32) -> MessageMetadata {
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
        QUIET, TIMEOUT, assert_nothing_more, connect, connect_with_capacity, next, start_server,
        subscribe, wait_disconnected,
    };
    use crate::codec::RawBytesCodec;
    use crate::markers::NatsCore;
    use crate::metadata::{DeadMessageMetadata, MessageMetadata};
    use crate::outcome::Outcome;
    use crate::routing::shutdown_drain_timeout;
    use crate::topology::{SequenceFailure, TopologyBuilder};
    use crate::{Broker, ConsumerOptions, SupervisorOutcome};
    use crate::{define_sequenced_topic, define_topic};

    const PROBE: &[u8] = b"probe";
    const FAST_HOLD: Duration = Duration::from_millis(50);
    /// A handler timeout that keeps the shutdown drain timeout short.
    const SHORT_HANDLER_TIMEOUT: Duration = Duration::from_secs(1);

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

        /// Every call waits for a permit on `gate`, then returns `outcome`.
        fn gated(gate: &Arc<Semaphore>, outcome: Outcome) -> Self {
            let gate = Arc::clone(gate);
            Self::new(move |_, _| Act::Gated(Arc::clone(&gate), outcome.clone()))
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
            self.dead.lock().unwrap().push((message.clone(), metadata));
            if matches!((self.script)(&message, 0), Act::Hang) {
                std::future::pending::<()>().await;
            }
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
        spawn_consumer::<T>(NatsCoreConsumer::new(client.clone()), handler, options)
    }

    fn spawn_consumer<T: Topic<Message = Vec<u8>>>(
        consumer: NatsCoreConsumer,
        handler: Probe,
        options: ConsumerOptionsInner,
    ) -> JoinHandle<Result<()>> {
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

    /// Publishes `count` messages to `subject`, flushing once at the end.
    async fn publish_many(raw: &async_nats::Client, subject: &str, count: usize) {
        for i in 0..count {
            raw.publish(subject.to_string(), format!("m{i}").into())
                .await
                .expect("raw publish");
        }
        raw.flush().await.expect("raw flush");
    }

    /// Spawns a publisher that keeps publishing to `subject` until `stop` is
    /// set, and returns how many publishes the client accepted.
    fn spawn_publisher(
        raw: async_nats::Client,
        subject: &'static str,
        stop: Arc<AtomicBool>,
    ) -> JoinHandle<u64> {
        tokio::spawn(async move {
            let mut published = 0u64;
            while !stop.load(Ordering::Acquire) {
                if raw.publish(subject, "load".into()).await.is_err() {
                    break;
                }
                published += 1;
                if published.is_multiple_of(64) {
                    tokio::task::yield_now().await;
                }
            }
            published
        })
    }

    /// Messages the client has received from the server so far.
    fn received(client: &NatsCoreClient) -> u64 {
        client
            .inner()
            .statistics()
            .in_messages
            .load(Ordering::Relaxed)
    }

    /// Waits until `client` has received `count` messages beyond `before`.
    async fn wait_received(client: &NatsCoreClient, before: u64, count: u64) {
        wait_until("the client receives every message", || {
            received(client) >= before + count
        })
        .await;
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
    async fn client_shutdown_stops_run_while_every_slot_defers() {
        #[cfg(feature = "metrics")]
        use crate::backends::nats_core::test_support::totals::{discarded, install};
        #[cfg(feature = "metrics")]
        let totals = install();
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Probe::always(Outcome::Defer);
        let (mut opts, _token) = options();
        opts.prefetch_count = 2;
        let drain = shutdown_drain_timeout(opts.handler_timeout);
        let run = spawn_run::<RetryTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-retry", &[&handler]).await;
        tokio::time::sleep(QUIET).await;

        let before = handler.call_count();
        publish_many(&raw, "core-con-retry", 2).await;
        wait_until("both slots hold a deferring message", || {
            handler.call_count() >= before + 4
        })
        .await;

        client.shutdown().await;
        tokio::time::timeout(drain + Duration::from_secs(2), run)
            .await
            .expect("a client shutdown stops the consumer within the drain deadline")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
        #[cfg(feature = "metrics")]
        {
            tokio::time::sleep(QUIET).await;
            assert_eq!(discarded(&totals, &[("reason", "timeout")]), 2);
            assert_eq!(discarded(&totals, &[]), 2);
        }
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
    async fn run_dlq_shutdown_is_bounded_while_handle_dead_blocks() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Probe::new(|payload, _| {
            if payload == b"block" {
                Act::Hang
            } else {
                Act::Return(Outcome::Ack)
            }
        });
        let (mut opts, token) = options();
        opts.handler_timeout = None;
        let drain = shutdown_drain_timeout(opts.handler_timeout);
        let run = spawn_run_dlq::<DlqTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-dlq-dlq", &[&handler]).await;
        publish_raw(&raw, "core-con-dlq-dlq", b"block").await;
        wait_until("handle_dead is entered", || {
            handler.dead().iter().any(|(p, _)| p == b"block")
        })
        .await;

        token.cancel();
        tokio::time::timeout(drain + Duration::from_secs(2), run)
            .await
            .expect("run_dlq returns within the drain deadline")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
    }

    #[tokio::test]
    async fn run_dlq_across_two_consumers_handles_each_dead_letter_once() {
        const COUNT: usize = 20;
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let first = Probe::always(Outcome::Ack);
        let second = Probe::always(Outcome::Ack);
        let (first_opts, first_token) = options();
        let (second_opts, second_token) = options();
        let first_run = spawn_run_dlq::<DlqTopic>(&client, first.clone(), first_opts);
        let second_run = spawn_run_dlq::<DlqTopic>(&client, second.clone(), second_opts);
        wait_ready(&raw, "core-con-dlq-dlq", &[&first, &second]).await;

        publish_many(&raw, "core-con-dlq-dlq", COUNT).await;
        wait_until("every dead letter is handled", || {
            first.dead().len() + second.dead().len() >= COUNT
        })
        .await;
        tokio::time::sleep(QUIET).await;
        stop(first_token, first_run).await;
        stop(second_token, second_run).await;

        let mut handled: Vec<Vec<u8>> = first
            .dead()
            .into_iter()
            .chain(second.dead())
            .map(|(payload, _)| payload)
            .collect();
        assert_eq!(handled.len(), COUNT, "a dead letter was handled twice");
        handled.sort();
        handled.dedup();
        assert_eq!(handled.len(), COUNT);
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

    #[tokio::test]
    async fn graceful_shutdown_completes_while_the_server_is_down() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let gate = Arc::new(Semaphore::new(0));
        let handler = Probe::gated(&gate, Outcome::Ack);
        let (mut opts, token) = options();
        opts.handler_timeout = Some(SHORT_HANDLER_TIMEOUT);
        let drain = shutdown_drain_timeout(opts.handler_timeout);
        let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-ack", &[&handler]).await;
        publish_many(&raw, "core-con-ack", 50).await;
        wait_until("every slot holds a message", || handler.call_count() >= 10).await;

        server.container.stop().await.expect("stop the server");
        wait_disconnected(&client).await;
        token.cancel();
        tokio::time::timeout(drain + Duration::from_secs(1), run)
            .await
            .expect("shutdown returns within the drain timeout")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
    }

    #[tokio::test]
    async fn shutdown_with_a_large_capacity_and_active_publishers_meets_the_deadline() {
        let server = start_server().await;
        let client = connect_with_capacity(&server.url, 1_000_000).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let gate = Arc::new(Semaphore::new(0));
        let handler = Probe::gated(&gate, Outcome::Ack);
        let (mut opts, token) = options();
        opts.handler_timeout = Some(SHORT_HANDLER_TIMEOUT);
        let drain = shutdown_drain_timeout(opts.handler_timeout);
        let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
        wait_ready(&raw, "core-con-ack", &[&handler]).await;

        let stop = Arc::new(AtomicBool::new(false));
        let publisher = spawn_publisher(raw.clone(), "core-con-ack", Arc::clone(&stop));
        let before = received(&client);
        wait_received(&client, before, 10_000).await;
        token.cancel();
        tokio::time::timeout(drain + Duration::from_secs(1), run)
            .await
            .expect("shutdown returns within the drain timeout")
            .expect("the consumer task does not panic")
            .expect("the consumer stops cleanly");
        stop.store(true, Ordering::Release);
        publisher.await.expect("the publisher does not panic");
    }

    #[tokio::test]
    async fn dead_letter_submission_and_flush_share_one_deadline() {
        use bytes::Bytes;

        #[cfg(feature = "metrics")]
        use crate::backends::nats_core::test_support::totals::{discarded, install};
        use crate::backends::nats_core::test_support::{
            FILL, Relay, fill, filler, next, start_server, subscribe,
        };

        // Covers a slow enqueue followed by a stalled flush; the held relay keeps the TCP connection open.
        #[cfg(feature = "metrics")]
        let totals = install();
        let bound = Duration::from_secs(4);
        let release = Duration::from_secs(2);
        let server = start_server().await;
        let relay = Relay::start(&server.url).await;
        let (_raw, mut sub) = subscribe(&server.url, "core-con-dlq-dlq").await;
        let client = connect(&relay.url).await;
        relay.hold();
        // Fills the command channel: a publish that cannot finish proves it is full.
        let deadline = Instant::now() + TIMEOUT;
        while tokio::time::timeout(
            Duration::from_millis(250),
            client.inner().publish(FILL, filler()),
        )
        .await
        .is_ok()
        {
            assert!(
                Instant::now() < deadline,
                "the command channel never filled"
            );
        }
        // 20 MB behind the dead letter, well past every buffer between the client and the held relay.
        let trailers = 5_000;

        let dead_letters = DeadLetters {
            client: &client,
            topology: DlqTopic::topology(),
            group: None,
            flush_timeout: bound,
        };
        let msg = Message {
            subject: "core-con-dlq".into(),
            reply: None,
            payload: Bytes::from_static(b"dead"),
            headers: None,
            status: None,
            description: None,
            length: 4,
        };
        let pending = metrics::record_terminal("core-con-dlq", None, FailReason::Rejected, true);
        let mut guard = DiscardGuard::new("core-con-dlq".into(), None, FailReason::Timeout);
        let start = Instant::now();
        let ((), fillers) = tokio::join!(
            dead_letters.dead_letter(&msg, "rejected", pending, &mut guard),
            async {
                // join! polls the dead letter first, so these queue behind it and its flush waits behind them.
                let (fillers, queued) = fill(&client, trailers);
                while queued.load(Ordering::Acquire) < trailers {
                    assert!(
                        Instant::now() < start + release,
                        "the trailing fillers were not queued before the release"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                tokio::time::sleep_until(start + release).await;
                // Holds again once the dead letter is through, so the fillers behind it stall the flush.
                relay.release_until(b"core-con-dlq-dlq");
                let _ = next(&mut sub).await;
                fillers
            }
        );
        let elapsed = start.elapsed();

        assert!(
            elapsed >= bound,
            "the flush waited for the stalled client: {elapsed:?}"
        );
        assert!(
            elapsed <= bound + Duration::from_millis(500),
            "submission and flush together took {elapsed:?}"
        );
        #[cfg(feature = "metrics")]
        assert_eq!(
            discarded(&totals, &[]),
            0,
            "an enqueued dead letter survives"
        );
        for f in fillers {
            f.abort();
        }
    }

    #[cfg(feature = "metrics")]
    mod discards {
        use super::*;
        use crate::backends::nats_core::test_support::totals::{Totals, counter, install};
        use crate::backends::nats_core::test_support::wait_until_publish_fails;

        /// The sum of every `shove_messages_discarded_total` series.
        fn discarded(totals: &Totals) -> u64 {
            counter(totals, "shove_messages_discarded_total", &[])
        }

        /// Slow-consumer drops, all counted under the `unknown` topic.
        fn slow_consumer_drops(totals: &Totals) -> u64 {
            counter(
                totals,
                "shove_messages_discarded_total",
                &[("topic", "unknown"), ("reason", "slow_consumer")],
            )
        }

        const PREFILL: usize = 300;
        /// More permits than any test's handler calls, so no call stays blocked.
        const RELEASE: usize = 1_000;

        /// Starts a gated consumer on `AckTopic`, fills every processing slot
        /// and leaves the rest of `PREFILL` messages in the subscription buffer.
        async fn prefilled(
            url: &str,
        ) -> (
            NatsCoreClient,
            Arc<Semaphore>,
            CancellationToken,
            JoinHandle<Result<()>>,
        ) {
            let client = connect(url).await;
            let (raw, _) = subscribe(url, "unused").await;
            let gate = Arc::new(Semaphore::new(0));
            let handler = Probe::gated(&gate, Outcome::Ack);
            let (opts, token) = options();
            let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-ack", &[&handler]).await;
            tokio::time::sleep(QUIET).await;

            let before = received(&client);
            publish_many(&raw, "core-con-ack", PREFILL).await;
            wait_received(&client, before, PREFILL as u64).await;
            wait_until("every slot holds a message", || handler.call_count() >= 10).await;
            (client, gate, token, run)
        }

        #[tokio::test]
        async fn graceful_shutdown_counts_held_and_buffered_messages_exactly() {
            let totals = install();
            let server = start_server().await;
            let (_client, gate, token, run) = prefilled(&server.url).await;

            token.cancel();
            gate.add_permits(RELEASE);
            tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the consumer stops in time")
                .expect("the consumer task does not panic")
                .expect("the consumer stops cleanly");

            let completed = RELEASE - gate.available_permits();
            assert_eq!(discarded(&totals), (PREFILL - completed) as u64);
        }

        #[tokio::test]
        async fn forced_abort_counts_buffered_messages() {
            let totals = install();
            let server = start_server().await;
            let (_client, _gate, _token, run) = prefilled(&server.url).await;

            run.abort();
            let ended = tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the abort completes in time");
            assert!(ended.expect_err("the task was aborted").is_cancelled());

            // The gate never opened, so no handler completed.
            let expected = PREFILL as u64;
            wait_until("every held and buffered message is counted", || {
                discarded(&totals) >= expected
            })
            .await;
            tokio::time::sleep(QUIET).await;
            assert_eq!(discarded(&totals), expected);
        }

        #[tokio::test]
        async fn forced_abort_with_active_publishers_terminates() {
            let totals = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let handler = Probe::always(Outcome::Ack);
            let (opts, _token) = options();
            let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-ack", &[&handler]).await;

            let stop = Arc::new(AtomicBool::new(false));
            let publisher = spawn_publisher(raw.clone(), "core-con-ack", Arc::clone(&stop));
            wait_until("the consumer handles the load", || {
                handler.call_count() >= 1_000
            })
            .await;

            run.abort();
            let ended = tokio::time::timeout(Duration::from_secs(2), run)
                .await
                .expect("the abort and the subscription drop complete within 2 s");
            assert!(ended.expect_err("the task was aborted").is_cancelled());
            stop.store(true, Ordering::Release);
            let published = publisher.await.expect("the publisher does not panic");
            tokio::time::sleep(QUIET).await;

            let completed = handler.call_count() as u64;
            assert!(
                discarded(&totals) <= published - completed,
                "discarded {} of {published} published, {completed} completed",
                discarded(&totals)
            );
        }

        #[tokio::test]
        async fn retry_side_effect_drops_unrelated_messages_as_slow_consumer() {
            let totals = install();
            let server = start_server().await;
            let client = connect_with_capacity(&server.url, 16).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let handler = Probe::always(Outcome::Defer);
            let (mut opts, token) = options();
            opts.prefetch_count = 1;
            opts.handler_timeout = Some(SHORT_HANDLER_TIMEOUT);
            let drain = shutdown_drain_timeout(opts.handler_timeout);
            let run = spawn_run::<RetryTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-retry", &[&handler]).await;

            publish_many(&raw, "core-con-retry", 1_000).await;
            wait_until("slow-consumer drops are counted", || {
                slow_consumer_drops(&totals) > 0
            })
            .await;

            token.cancel();
            tokio::time::timeout(drain + Duration::from_secs(1), run)
                .await
                .expect("shutdown returns within the drain timeout")
                .expect("the consumer task does not panic")
                .expect("the consumer stops cleanly");
        }

        #[tokio::test]
        async fn slow_consumer_drops_are_counted_under_the_unknown_topic() {
            let totals = install();
            let server = start_server().await;
            let client = connect_with_capacity(&server.url, 16).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let gate = Arc::new(Semaphore::new(0));
            let handler = Probe::gated(&gate, Outcome::Ack);
            let (mut opts, token) = options();
            opts.prefetch_count = 1;
            let run = spawn_run::<AckTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-ack", &[&handler]).await;
            tokio::time::sleep(QUIET).await;

            let published = 500u64;
            publish_many(&raw, "core-con-ack", published as usize).await;
            wait_until("slow-consumer drops are counted", || {
                slow_consumer_drops(&totals) > 0
            })
            .await;
            tokio::time::sleep(QUIET).await;

            let handled = handler.call_count() as u64;
            let drops = slow_consumer_drops(&totals);
            assert!(drops > 0);
            assert!(
                drops <= published - handled,
                "{drops} slow-consumer drops of {published} published, {handled} handled"
            );
            token.cancel();
            gate.add_permits(RELEASE);
            tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the consumer stops in time")
                .expect("the consumer task does not panic")
                .expect("the consumer stops cleanly");
        }

        /// Refuses the payload `malformed`, so a message can fail to decode.
        struct PickyCodec;

        impl crate::Codec<Vec<u8>> for PickyCodec {
            const NAME: &'static str = "picky";

            fn encode(value: &Vec<u8>) -> Result<Vec<u8>> {
                Ok(value.clone())
            }

            fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
                if bytes == MALFORMED {
                    return Err(ShoveError::Validation("malformed".into()));
                }
                Ok(bytes.to_vec())
            }
        }

        define_topic!(
            PickyTopic,
            Vec<u8>,
            TopologyBuilder::new("core-con-picky").build(),
            codec = PickyCodec
        );

        define_topic!(
            PickyDlqTopic,
            Vec<u8>,
            TopologyBuilder::new("core-con-picky-d").dlq().build(),
            codec = PickyCodec
        );

        const MALFORMED: &[u8] = b"malformed";
        const OVERSIZE_LIMIT: usize = 16;

        fn reason_count(totals: &Totals, topic: &str, reason: &str) -> u64 {
            counter(
                totals,
                "shove_messages_discarded_total",
                &[("topic", topic), ("reason", reason)],
            )
        }

        #[tokio::test]
        async fn run_counts_oversize_and_undecodable_messages_once() {
            let totals = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let handler = Probe::always(Outcome::Ack);
            let (mut opts, token) = options();
            opts.max_message_size = Some(OVERSIZE_LIMIT);
            let run = spawn_run::<PickyTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-picky", &[&handler]).await;

            publish_raw(&raw, "core-con-picky", &[b'x'; OVERSIZE_LIMIT * 2]).await;
            publish_raw(&raw, "core-con-picky", MALFORMED).await;
            wait_until("both drops are counted", || discarded(&totals) >= 2).await;
            stop(token, run).await;

            assert_eq!(handler.call_count(), 0, "the handler saw a dropped message");
            assert_eq!(reason_count(&totals, "core-con-picky", "oversize"), 1);
            assert_eq!(reason_count(&totals, "core-con-picky", "deserialize"), 1);
            assert_eq!(discarded(&totals), 2);
            assert_eq!(reason_count(&totals, "core-con-picky", "timeout"), 0);
        }

        #[tokio::test]
        async fn run_dead_letters_oversize_and_undecodable_messages() {
            let totals = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, mut dlq) = subscribe(&server.url, "core-con-picky-d-dlq").await;
            let handler = Probe::always(Outcome::Ack);
            let (mut opts, token) = options();
            opts.max_message_size = Some(OVERSIZE_LIMIT);
            let run = spawn_run::<PickyDlqTopic>(&client, handler.clone(), opts);
            wait_ready(&raw, "core-con-picky-d", &[&handler]).await;

            publish_raw(&raw, "core-con-picky-d", &[b'x'; OVERSIZE_LIMIT * 2]).await;
            publish_raw(&raw, "core-con-picky-d", MALFORMED).await;
            let first = next(&mut dlq).await;
            let second = next(&mut dlq).await;
            stop(token, run).await;

            assert_eq!(handler.call_count(), 0, "the handler saw a dropped message");
            let (oversize, malformed) = if first.payload.as_ref() == MALFORMED {
                (second, first)
            } else {
                (first, second)
            };
            assert_eq!(oversize.payload.as_ref(), [b'x'; OVERSIZE_LIMIT * 2]);
            assert_eq!(malformed.payload.as_ref(), MALFORMED);
            let oversize_reason = header(&oversize.headers, DEATH_REASON_HEADER)
                .expect("the oversize dead letter has a reason");
            assert!(
                oversize_reason.contains("exceeds max_message_size"),
                "got {oversize_reason}"
            );
            assert_eq!(
                header(&malformed.headers, DEATH_REASON_HEADER).as_deref(),
                Some("deserialization_error")
            );
            for dead in [&oversize, &malformed] {
                assert_eq!(
                    header(&dead.headers, ORIGINAL_QUEUE_HEADER).as_deref(),
                    Some("core-con-picky-d")
                );
            }
            assert_eq!(discarded(&totals), 0);
        }

        #[tokio::test]
        async fn dlq_enqueued_then_flush_fails_counts_no_discard() {
            let totals = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let gate = Arc::new(Semaphore::new(0));
            let handler = Probe::gated(&gate, Outcome::Reject);
            let (mut opts, _token) = options();
            opts.handler_timeout = None;
            let mut consumer = NatsCoreConsumer::new(client.clone());
            consumer.dlq_flush_timeout = Duration::from_secs(1);
            let flush_timeout = consumer.dlq_flush_timeout;
            let run = spawn_consumer::<DlqTopic>(consumer, handler.clone(), opts);
            wait_ready(&raw, "core-con-dlq", &[&handler]).await;

            publish_raw(&raw, "core-con-dlq", b"dead").await;
            wait_until("the handler holds the message", || {
                handler.call_count() >= 1
            })
            .await;
            server.container.stop().await.expect("stop the server");
            wait_disconnected(&client).await;
            gate.add_permits(1);
            wait_until("the reject is recorded", || {
                counter(
                    &totals,
                    "shove_messages_failed_total",
                    &[("reason", "rejected")],
                ) == 1
            })
            .await;
            tokio::time::sleep(flush_timeout + QUIET).await;
            assert_eq!(
                discarded(&totals),
                0,
                "an enqueued dead letter is ambiguous"
            );

            run.abort();
            let ended = tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the abort completes in time");
            assert!(ended.expect_err("the task was aborted").is_cancelled());
            tokio::time::sleep(QUIET).await;
            assert_eq!(discarded(&totals), 0, "the shutdown counts nothing more");
        }

        #[tokio::test]
        async fn dead_letter_enqueue_timeout_counts_one_discard() {
            use crate::backends::nats_core::test_support::fill_command_channel_during_outage;

            let totals = install();
            let server = start_server().await;
            let client = connect(&server.url).await;
            let (raw, _) = subscribe(&server.url, "unused").await;
            let gate = Arc::new(Semaphore::new(0));
            let handler = Probe::gated(&gate, Outcome::Reject);
            let (mut opts, _token) = options();
            opts.handler_timeout = None;
            let mut consumer = NatsCoreConsumer::new(client.clone());
            consumer.dlq_flush_timeout = Duration::from_secs(1);
            let flush_timeout = consumer.dlq_flush_timeout;
            let run = spawn_consumer::<DlqTopic>(consumer, handler.clone(), opts);
            wait_ready(&raw, "core-con-dlq", &[&handler]).await;

            publish_raw(&raw, "core-con-dlq", b"dead").await;
            wait_until("the handler holds the message", || {
                handler.call_count() >= 1
            })
            .await;
            let fillers = fill_command_channel_during_outage(&server, &client).await;
            gate.add_permits(1);
            wait_until("the reject is recorded", || {
                counter(
                    &totals,
                    "shove_messages_failed_total",
                    &[("reason", "rejected")],
                ) == 1
            })
            .await;
            wait_until("the dead letter times out as lost", || {
                discarded(&totals) == 1
            })
            .await;
            tokio::time::sleep(flush_timeout + QUIET).await;
            assert_eq!(discarded(&totals), 1, "exactly one discard for the message");

            run.abort();
            let ended = tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the abort completes in time");
            assert!(ended.expect_err("the task was aborted").is_cancelled());
            tokio::time::sleep(QUIET).await;
            assert_eq!(discarded(&totals), 1, "the shutdown counts nothing more");
            for f in fillers {
                f.abort();
            }
        }

        #[tokio::test]
        async fn dlq_publish_refused_before_submission_counts_one_discard() {
            let totals = install();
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
            assert_eq!(discarded(&totals), 1);
        }

        #[tokio::test]
        async fn dlq_publish_enqueued_counts_no_discard() {
            let totals = install();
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

            assert_eq!(discarded(&totals), 0);
        }

        #[tokio::test]
        async fn dlq_publish_on_a_closed_client_counts_one_discard() {
            let totals = install();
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
            wait_until_publish_fails(&client).await;
            gate.add_permits(1);

            tokio::time::timeout(TIMEOUT, run)
                .await
                .expect("the consumer ends with its client")
                .expect("the consumer task does not panic")
                .expect("a client shutdown ends the consumer cleanly");
            assert_eq!(discarded(&totals), 1);
        }
    }

    #[tokio::test]
    async fn run_and_run_dlq_return_when_cancelled_while_subscribing_during_an_outage() {
        use crate::backends::nats_core::test_support::fill_command_channel_during_outage;

        let server = start_server().await;
        let client = connect(&server.url).await;
        let fillers = fill_command_channel_during_outage(&server, &client).await;

        let (run_options, token) = options();
        let run = spawn_run::<DlqTopic>(&client, Probe::always(Outcome::Ack), run_options);
        let (dlq_options, dlq_token) = options();
        let run_dlq = spawn_run_dlq::<DlqTopic>(&client, Probe::always(Outcome::Ack), dlq_options);
        tokio::time::sleep(Duration::from_millis(200)).await;
        token.cancel();
        dlq_token.cancel();

        for (name, task) in [("run", run), ("run_dlq", run_dlq)] {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap_or_else(|_| panic!("cancelling stops {name} while it is subscribing"))
                .expect("the consumer task does not panic")
                .expect("the consumer stops cleanly");
        }
        for f in fillers {
            f.abort();
        }
    }

    /// async-nats ends a subscription without a disconnect only when the
    /// client is drained or closed; no server-side action ends one. Draining
    /// the client under the consumer, with shove's own shutdown never asked
    /// for, is that end.
    #[tokio::test]
    async fn supervisor_returns_when_a_subscription_ends_without_a_shutdown() {
        let server = start_server().await;
        let client = connect(&server.url).await;
        let (raw, _) = subscribe(&server.url, "unused").await;
        let handler = Probe::always(Outcome::Ack);
        let mut supervisor = Broker::<NatsCore>::from_client(client.clone()).consumer_supervisor();
        supervisor
            .register::<AckTopic, _>(handler.clone(), ConsumerOptions::new())
            .expect("register");
        let run = tokio::spawn(supervisor.run_until_timeout(std::future::pending(), TIMEOUT));
        wait_ready(&raw, "core-con-ack", &[&handler]).await;

        client.inner().drain().await.expect("drain the client");

        let outcome = tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("the supervisor returns without a signal")
            .expect("the supervisor task does not panic");
        assert!(!client.shutdown_token().is_cancelled());
        assert_eq!(
            outcome,
            SupervisorOutcome {
                errors: 1,
                panics: 0,
                timed_out: false,
            }
        );
    }
}
