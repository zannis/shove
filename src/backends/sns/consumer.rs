use aws_sdk_sqs::config::http::HttpResponse;
use aws_sdk_sqs::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_sqs::operation::receive_message::{ReceiveMessageError, ReceiveMessageOutput};
use aws_sdk_sqs::types::{Message, MessageSystemAttributeName, QueueAttributeName};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::backend::BatchConsumerOptionsInner;
use crate::backend::ConsumerOptionsInner as ConsumerOptions;
use crate::backend::batch_consumer::settling::{
    batch_redelivery_backoff, invoke_batch_handler, next_redelivery_delay,
};
use crate::backend::batch_consumer::{BatchSettlement, settle_batch_outcome};
use crate::backends::sns::client::SnsClient;
use crate::backends::sns::router;
use crate::backends::sns::topology::QueueRegistry;
use crate::backends::sns::visibility::{self, BeatClock, Heartbeat};
use crate::consumer::validate_message_size;
use crate::consumer_supervisor::{SupervisorOutcome, drive_fifo_until_timeout};
use crate::error::{Result, ShoveError};
use crate::handler::{BatchMessageHandler, MessageHandler};
use crate::metadata::{DeadMessageMetadata, MessageMetadata};
use crate::metrics;
use crate::outcome::Outcome;
use crate::retry::Backoff;
use crate::routing::{
    RetryDecision, budget_spent, decide_retry, drain_timeout_outcome, handler_timeout_outcome,
    shutdown_drain_timeout,
};
use crate::topic::{NotSequenced, SequencedTopic, Topic};
use crate::topology::{QueueTopology, SequenceFailure};
use crate::{DEFAULT_MAX_MESSAGE_SIZE, Sqs};

/// Maps an SQS `SdkError` to the appropriate `ShoveError` variant.
///
/// Transport-level errors (timeout, dispatch failure, response parse) are
/// transient → `Connection`.  Service-level errors are classified by the
/// specific SQS error code: throttling and over-limit are transient, while
/// queue-not-found, auth, and config errors are permanent → `Topology`.
fn map_sqs_error<E>(context: &str, e: SdkError<E, HttpResponse>) -> ShoveError
where
    E: std::fmt::Debug + std::fmt::Display + ProvideErrorMetadata,
{
    match &e {
        // Transient transport-level errors
        SdkError::TimeoutError(_) => ShoveError::Connection(format!("{context}: {e}")),
        SdkError::DispatchFailure(_) => ShoveError::Connection(format!("{context}: {e}")),
        SdkError::ResponseError(_) => ShoveError::Connection(format!("{context}: {e}")),
        // Construction failures are config/code bugs — permanent
        SdkError::ConstructionFailure(_) => ShoveError::Topology(format!("{context}: {e}")),
        // Service errors — classify by AWS error code
        SdkError::ServiceError(se) => {
            let code = ProvideErrorMetadata::code(se.err());
            let is_transient = matches!(
                code,
                Some("RequestThrottled" | "Throttling" | "KMS.ThrottlingException" | "OverLimit")
            );
            if is_transient {
                ShoveError::Connection(format!("{context}: {e}"))
            } else {
                ShoveError::Topology(format!("{context}: {e}"))
            }
        }
        // Required: SdkError is #[non_exhaustive]. All current variants are
        // handled above; this only fires if the AWS SDK adds new ones.
        _ => ShoveError::Unknown(format!("unrecognized AWS SDK error in {context}: {e}")),
    }
}

/// The refusal every SQS consume entry point returns for an external
/// topology, before any request. `declare` refuses the flag too, and the
/// queue URL registry it fills is keyed by queue name alone, so a managed
/// topology with the same queue name would let an external one reach the
/// router, whose `Retry` is a delete plus `SendMessage` into the queue: the
/// write external ownership rules out. The in-place shape, the visibility
/// timeout, is the FIFO consumer's path and not wired here on this version.
pub(super) fn refuse_external(topology: &QueueTopology) -> Result<()> {
    topology.refuse_external_consume("AWS SNS/SQS", "the visibility timeout")
}

#[derive(Clone)]
pub struct SqsConsumer {
    client: SnsClient,
    queue_registry: Arc<QueueRegistry>,
}

impl SqsConsumer {
    pub fn new(client: SnsClient, queue_registry: Arc<QueueRegistry>) -> Self {
        Self {
            client,
            queue_registry,
        }
    }

    async fn resolve_queue_url(&self, queue_name: &str) -> Result<String> {
        self.queue_registry.get(queue_name).await.ok_or_else(|| {
            ShoveError::Topology(format!(
                "no SQS queue URL registered for '{queue_name}'. Declare topology first."
            ))
        })
    }

    /// The URL of the DLQ a standard queue dead-letters into, `None` when the
    /// topology declares none.
    async fn resolve_dlq_url(&self, topology: &QueueTopology) -> Result<Option<String>> {
        match topology.dlq() {
            Some(dlq) => self.resolve_queue_url(dlq).await.map(Some),
            None => Ok(None),
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Reads the queue's `VisibilityTimeout` once, so a consumer that holds
/// messages can keep them hidden. A queue that cannot be read fails the
/// consumer start: the hold bound is unknown, and guessing it would hide a
/// missing `sqs:GetQueueAttributes` permission until messages were redelivered.
async fn read_heartbeat(sqs: &aws_sdk_sqs::Client, queue_url: &str) -> Result<Option<Heartbeat>> {
    let out = sqs
        .get_queue_attributes()
        .queue_url(queue_url)
        .attribute_names(QueueAttributeName::VisibilityTimeout)
        .send()
        .await
        .map_err(|e| {
            metrics::record_backend_error(
                metrics::BackendLabel::SnsSqs,
                metrics::BackendErrorKind::Consume,
            );
            map_sqs_error(&format!("SQS GetQueueAttributes failed on {queue_url}"), e)
        })?;
    let timeout = visibility::parse_visibility_timeout(queue_url, out.attributes())?;
    let heartbeat = Heartbeat::for_queue_timeout(timeout);
    if heartbeat.is_none() {
        warn!(
            queue_url,
            "queue VisibilityTimeout is 0, messages held locally are not kept hidden"
        );
    }
    Ok(heartbeat)
}

/// One bounded extension round over `handles`, resuming at `cursor`. Returns
/// the handles SQS reports as already redelivered. A request that outlasts its
/// bound and a round that runs out of budget are retried on the next tick.
async fn extend_held(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    heartbeat: Heartbeat,
    handles: &[String],
    cursor: &mut usize,
) -> Vec<String> {
    let round = visibility::run_round(
        handles,
        cursor,
        heartbeat.chunk_bound(),
        heartbeat.round_budget(),
        |chunk| {
            let sqs = sqs.clone();
            let queue_url = queue_url.to_string();
            async move {
                router::extend_visibility_chunk(&sqs, &queue_url, &chunk, heartbeat.extend_to_secs)
                    .await
            }
        },
    )
    .await;
    if round.timed_out > 0 || round.cut_short {
        warn!(
            queue_url,
            held = handles.len(),
            timed_out = round.timed_out,
            cut_short = round.cut_short,
            "extending visibility of held messages did not finish, retrying next tick"
        );
    }
    for _ in 0..round.timed_out {
        metrics::record_backend_error(
            metrics::BackendLabel::SnsSqs,
            metrics::BackendErrorKind::Consume,
        );
    }
    round.stale
}

/// Resolves when the heartbeat is due; pending forever when there is none.
async fn next_beat(beat: &Option<BeatClock>) {
    match beat {
        Some(b) => b.wait().await,
        None => std::future::pending().await,
    }
}

/// The next completed handler key to settle, or `None` once the heartbeat is
/// overdue while messages are held: settling runs SQS calls back to back, and
/// a steady stream of completions would otherwise postpone the extension.
/// One completion still settles to the end, so the heartbeat can wait behind a
/// single blocking call, or one key's cascade settlement (a FailAll reject or
/// a stale key's tail release, up to `max_pending_per_key` calls).
fn next_completion(
    completed_rx: &mut mpsc::UnboundedReceiver<String>,
    beat: Option<&BeatClock>,
    holding: bool,
) -> Option<String> {
    if holding && beat.is_some_and(BeatClock::overdue) {
        return None;
    }
    completed_rx.try_recv().ok()
}

fn beat_interval(heartbeat: Heartbeat) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + heartbeat.period,
        heartbeat.period,
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker
}

fn extract_metadata(msg: &Message, retry_count: u32) -> MessageMetadata {
    MessageMetadata {
        retry_count,
        delivery_id: msg.message_id().unwrap_or_default().to_string(),
        redelivered: retry_count > 0,
        delivery_count: approximate_receive_count(msg),
        // SQS has no partitions and no log offset.
        partition: None,
        offset: None,
        timestamp_ms: None,
        headers: Arc::new(router::extract_message_attributes(msg)),
    }
}

/// Reads SQS's `ApproximateReceiveCount`, which counts receives including this
/// one (so a first delivery reports 1). Every `receive_message` call in this
/// backend requests the attribute; it is `None` only when SQS omitted it.
fn approximate_receive_count(msg: &Message) -> Option<u32> {
    msg.attributes()
        .and_then(|attrs| attrs.get(&MessageSystemAttributeName::ApproximateReceiveCount))
        .and_then(|v| v.parse::<u32>().ok())
}

/// SNS notification envelope that wraps message payloads when `RawMessageDelivery`
/// is not enabled (or is ignored by the broker emulator).
///
/// Real AWS with `RawMessageDelivery=true`: body is the raw payload → this struct
/// is never used. Emulators that ignore the attribute always wrap
/// messages; we unwrap them here so the consumer can deserialize normally.
#[derive(serde::Deserialize)]
struct SnsEnvelope {
    #[serde(rename = "Type")]
    notification_type: String,
    /// The actual message payload, serialized as a JSON string inside the envelope.
    #[serde(rename = "Message")]
    message: String,
}

/// Return the raw payload string from an SQS message body.
///
/// Tries to parse the body as an [`SnsEnvelope`]. If the `Type` field is
/// `"Notification"` the inner `Message` string is returned (owned); otherwise
/// the original body is returned as a borrow (no allocation).
fn extract_payload(body: &str) -> std::borrow::Cow<'_, str> {
    if let Ok(envelope) = serde_json::from_str::<SnsEnvelope>(body)
        && envelope.notification_type == "Notification"
    {
        return std::borrow::Cow::Owned(envelope.message);
    }
    std::borrow::Cow::Borrowed(body)
}

fn extract_dead_metadata(msg: &Message, queue_name: &str) -> DeadMessageMetadata {
    let metadata = extract_metadata(msg, router::get_retry_count(msg));
    let death_count = metadata.retry_count;
    DeadMessageMetadata {
        message: metadata,
        reason: Some("max_receives_exceeded".into()),
        original_queue: Some(queue_name.to_string()),
        death_count,
    }
}

/// Run `f` in a reconnect loop, retrying on transient errors until shutdown.
async fn run_with_reconnect<F, Fut>(
    shutdown: &CancellationToken,
    queue: &str,
    max_reconnect_attempts: Option<u32>,
    mut f: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut backoff = Backoff::default();
    let mut attempts = 0u32;
    loop {
        match f().await {
            Ok(()) => return Ok(()),
            Err(e) => {
                if !e.is_retryable() {
                    return Err(e);
                }
                if shutdown.is_cancelled() {
                    return Ok(());
                }
                attempts += 1;
                if let Some(max) = max_reconnect_attempts
                    && attempts >= max
                {
                    tracing::error!(
                        queue,
                        attempts,
                        error = %e,
                        "max reconnect attempts reached, giving up"
                    );
                    return Err(ShoveError::Connection(format!(
                        "consumer on '{queue}' exhausted {max} reconnect attempt(s): {e}"
                    )));
                }
                let delay = backoff.next().expect("backoff is infinite");
                warn!(
                    queue,
                    attempt = attempts,
                    ?max_reconnect_attempts,
                    "consumer error, reconnecting in {delay:?}: {e}"
                );
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = shutdown.cancelled() => return Ok(()),
                }
            }
        }
    }
}

/// Run the handler future with optional timeout, emitting inflight/consumed/duration metrics.
/// Returns `Outcome::Retry` on timeout or panic.
///
/// The future is run inside a child `tokio::spawn` so a panic inside the
/// user's handler is caught here (as `JoinError::is_panic`) and surfaced as
/// `Outcome::Retry` with metrics recorded — without this, the spawned task
/// aborts before the metric calls and panicked handlers disappear from the
/// consumed/latency series even though the caller still requeues them.
async fn invoke_handler<F>(
    fut: F,
    timeout: Option<Duration>,
    timeout_outcome: Option<Outcome>,
    topic: &str,
    group: Option<&str>,
) -> Outcome
where
    F: std::future::Future<Output = Outcome> + Send + 'static,
{
    let _inflight = metrics::InflightGuard::from_refs(topic, group);
    let start = std::time::Instant::now();
    let mut join = tokio::spawn(fut);
    let outcome = match timeout {
        Some(duration) => match tokio::time::timeout(duration, &mut join).await {
            Ok(Ok(o)) => o,
            Ok(Err(e)) => {
                warn!(error = %e, "handler task panicked, retrying message");
                Outcome::Retry
            }
            Err(_) => {
                join.abort();
                let resolved = handler_timeout_outcome(timeout_outcome);
                warn!(outcome = ?resolved, "handler exceeded timeout ({duration:?})");
                metrics::record_failed(topic, group, metrics::FailReason::Timeout);
                resolved
            }
        },
        None => match join.await {
            Ok(o) => o,
            Err(e) => {
                warn!(error = %e, "handler task panicked, retrying message");
                Outcome::Retry
            }
        },
    };
    let elapsed = start.elapsed().as_secs_f64();
    metrics::record_consumed(topic, group, &outcome);
    metrics::record_processing_duration(topic, group, &outcome, elapsed);
    outcome
}

/// The future that runs the handler for a deserialized message and resolves
/// with its outcome.
#[allow(clippy::too_many_arguments)]
fn handler_future<T, H>(
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    message: T::Message,
    metadata: MessageMetadata,
    timeout: Option<Duration>,
    timeout_outcome: Option<Outcome>,
    topic: Arc<str>,
    group: Option<Arc<str>>,
) -> impl Future<Output = Outcome> + Send + 'static
where
    T: Topic,
    H: MessageHandler<T>,
{
    let h = handler.clone();
    let c = ctx.clone();
    async move {
        invoke_handler(
            async move { h.handle(message, metadata, c.as_ref()).await },
            timeout,
            timeout_outcome,
            &topic,
            group.as_deref(),
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// Concurrent consumption loop
// ---------------------------------------------------------------------------

/// What the loop needs to settle a message once its handler completes.
struct PendingMessage {
    receipt_handle: String,
    /// The original SQS message, kept for lazy access on retry/defer paths.
    /// Arc avoids cloning the body and attributes for the common Ack outcome.
    msg: Arc<Message>,
    retry_count: u32,
}

/// The running handlers of the standard loop. Completions are taken in the
/// order they finish, not the order the messages were received.
struct InFlight {
    tasks: JoinSet<Outcome>,
    pending: HashMap<tokio::task::Id, PendingMessage>,
}

impl InFlight {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            tasks: JoinSet::new(),
            pending: HashMap::with_capacity(capacity),
        }
    }

    /// Handlers that are running, plus completed ones not yet taken.
    fn len(&self) -> usize {
        self.pending.len()
    }

    fn spawn(
        &mut self,
        handler: impl Future<Output = Outcome> + Send + 'static,
        entry: PendingMessage,
    ) {
        let id = self.tasks.spawn(handler).id();
        self.pending.insert(id, entry);
    }

    /// A handler that has already completed, if any.
    fn try_next(&mut self) -> Option<(PendingMessage, Outcome)> {
        while let Some(joined) = self.tasks.try_join_next_with_id() {
            if let Some(done) = self.settle(joined) {
                return Some(done);
            }
        }
        None
    }

    /// Waits for the next handler to complete; `None` when none are running.
    async fn next(&mut self) -> Option<(PendingMessage, Outcome)> {
        while let Some(joined) = self.tasks.join_next_with_id().await {
            if let Some(done) = self.settle(joined) {
                return Some(done);
            }
        }
        None
    }

    /// Entries whose handler has not completed. Their tasks keep running.
    fn take_remaining(&mut self) -> Vec<PendingMessage> {
        self.tasks.detach_all();
        self.pending.drain().map(|(_, entry)| entry).collect()
    }

    fn settle(
        &mut self,
        joined: std::result::Result<(tokio::task::Id, Outcome), tokio::task::JoinError>,
    ) -> Option<(PendingMessage, Outcome)> {
        let (id, outcome) = match joined {
            Ok(done) => done,
            Err(e) => {
                warn!(error = %e, "handler task panicked or was aborted, retrying message");
                (e.id(), Outcome::Retry)
            }
        };
        self.pending.remove(&id).map(|entry| (entry, outcome))
    }
}

impl Drop for InFlight {
    // Handlers keep running to completion when the loop exits early.
    fn drop(&mut self) {
        self.tasks.detach_all();
    }
}

/// SQS's hard cap on messages per `ReceiveMessage`.
const SQS_MAX_RECEIVE: usize = 10;

/// How many messages the next poll may request: the configured batch, capped at
/// the free handler slots and SQS's limit. `None` when no slot is free.
fn receive_request_size(
    receive_batch: usize,
    in_flight: usize,
    max_in_flight: usize,
) -> Option<i32> {
    let free = max_in_flight.saturating_sub(in_flight);
    let n = receive_batch.min(free).min(SQS_MAX_RECEIVE);
    if n == 0 {
        return None;
    }
    i32::try_from(n).ok()
}

async fn consume_loop_concurrent<T, H>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    topology: &'static QueueTopology,
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    options: &ConsumerOptions,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let topic: Arc<str> = Arc::from(topology.queue());
    let group: Option<Arc<str>> = options.consumer_group.as_deref().map(Arc::from);

    // Max number of handlers running concurrently (1 = serial / non-concurrent mode).
    let max_in_flight = options.prefetch_count as usize;

    // Upper bound on messages per SQS poll (default and hard cap: 10). Each
    // poll is further capped at the free handler slots, see `receive_request_size`.
    let receive_batch: usize = {
        let configured = if options.receive_batch_size > 0 {
            options.receive_batch_size as usize
        } else {
            10
        };
        configured.min(10)
    };

    let mut in_flight = InFlight::with_capacity(max_in_flight);
    // Received from SQS and dispatched on the next iteration. Each poll requests
    // at most the free handler slots, so nothing waits here across a handler run.
    let mut local_buffer: VecDeque<Message> = VecDeque::with_capacity(receive_batch);

    // Ack receipt handles accumulated across loop iterations.
    //
    // Rather than flushing a DeleteMessageBatch after every drained handler,
    // we collect receipt handles here and only send the batch when:
    //   (a) we have a full batch of 10, or
    //   (b) we are about to call ReceiveMessage, or
    //   (c) we are about to wait for a handler to finish, or
    //   (d) we are shutting down, or
    //   (e) a non-ack outcome is about to be routed.
    //
    // A handler's receipt joins the batch when that handler completes, whatever
    // order the messages were received in, so a handled message is deleted
    // before the loop next blocks. In serial mode that is one DeleteMessageBatch
    // per message.
    let mut pending_acks: Vec<String> = Vec::with_capacity(10);

    info!(
        queue_url,
        max_in_flight, receive_batch, "SQS consumer started"
    );

    loop {
        // ── Settle every handler that has completed, in completion order ──
        while let Some((done, outcome)) = in_flight.try_next() {
            settle_completed(
                sqs,
                queue_url,
                dlq_url,
                topology,
                group.as_deref(),
                options.max_retries,
                done,
                outcome,
                &mut pending_acks,
            )
            .await;
        }
        options.processing.store(
            in_flight.len() > 0 || !local_buffer.is_empty(),
            Ordering::Release,
        );

        // ── Shutdown: requeue buffered messages, drain in-flight handlers ──
        if options.shutdown.is_cancelled() {
            drain_and_settle(
                sqs,
                queue_url,
                dlq_url,
                topology,
                group.as_deref(),
                options,
                &mut in_flight,
                &mut local_buffer,
                &mut pending_acks,
            )
            .await;
            return Ok(());
        }

        // ── Dispatch buffered messages to handlers ──
        //
        // Move messages from the local buffer into in-flight handler slots.
        // In concurrent mode (max_in_flight > 1) this fills all available slots.
        // In serial mode (max_in_flight = 1) this dispatches one message at a time.
        while in_flight.len() < max_in_flight {
            let Some(msg) = local_buffer.pop_front() else {
                break;
            };

            let receipt_handle = msg.receipt_handle().unwrap_or_default().to_string();
            let retry_count = router::get_retry_count(&msg);
            let runs_spent = router::runs_spent(&msg);

            if budget_spent(runs_spent, options.max_retries) {
                if dlq_url.is_none() {
                    warn!(
                        queue_url,
                        retry_count = runs_spent,
                        max_retries = options.max_retries,
                        "message exceeded max retries, rejecting"
                    );
                }
                router::route_dead_letter(
                    sqs,
                    queue_url,
                    dlq_url,
                    &receipt_handle,
                    &msg,
                    topology,
                    group.as_deref(),
                    metrics::FailReason::MaxRetriesExceeded,
                    &format!(
                        "{runs_spent} runs spent, past max_retries {}",
                        options.max_retries
                    ),
                )
                .await;
                continue;
            }

            let body = extract_payload(msg.body().unwrap_or_default());

            metrics::record_message_size(&topic, group.as_deref(), body.len());

            // Reject oversized messages before deserialization
            if let Err(e) = options.validate_payload_message_size(body.len()) {
                if dlq_url.is_none() {
                    warn!(error = %e, queue_url, "rejecting oversized message");
                }
                router::route_dead_letter(
                    sqs,
                    queue_url,
                    dlq_url,
                    &receipt_handle,
                    &msg,
                    topology,
                    group.as_deref(),
                    metrics::FailReason::Oversize,
                    &e.to_string(),
                )
                .await;
                continue;
            }

            let message: T::Message = match <T::Codec as crate::Codec<T::Message>>::decode(
                body.as_bytes(),
            ) {
                Ok(m) => m,
                Err(err) => {
                    if dlq_url.is_none() {
                        error!(error = %err, queue_url, "failed to deserialize SQS message, rejecting");
                    }
                    router::route_dead_letter(
                        sqs,
                        queue_url,
                        dlq_url,
                        &receipt_handle,
                        &msg,
                        topology,
                        group.as_deref(),
                        metrics::FailReason::Deserialize,
                        &err.to_string(),
                    )
                    .await;
                    continue;
                }
            };

            let metadata = extract_metadata(&msg, retry_count);
            debug!(
                queue_url,
                message_id = %metadata.delivery_id,
                retry_count = metadata.retry_count,
                "dispatching message to handler"
            );
            let running = handler_future::<T, H>(
                handler,
                ctx,
                message,
                metadata,
                options.handler_timeout,
                options.handler_timeout_outcome.clone(),
                Arc::clone(&topic),
                group.clone(),
            );
            in_flight.spawn(
                running,
                PendingMessage {
                    receipt_handle,
                    msg: Arc::new(msg),
                    retry_count,
                },
            );
            options.processing.store(true, Ordering::Relaxed);
        }

        // ── Poll SQS when the buffer needs refilling ──
        //
        // Request only as many messages as there are free handler slots, so
        // every received message is dispatched immediately instead of sitting
        // invisible in the buffer until its visibility timeout expires.
        let receive_size = if local_buffer.is_empty() {
            receive_request_size(receive_batch, in_flight.len(), max_in_flight)
        } else {
            None
        };
        if let Some(max_messages) = receive_size {
            flush_acks(sqs, queue_url, &mut pending_acks, "before poll").await;

            // Always use wait_time_seconds=0 (short poll, returns immediately).
            //
            // Server-side long polling (wait_time_seconds > 0) holds an open
            // HTTP connection inside the broker for the full wait duration.  On
            // LocalStack — which handles ReceiveMessage requests serially — N
            // consumers all sleeping in a long poll stacks up to N × wait_time
            // of blocking (e.g. 4 consumers × 5 s = 20 s stall).
            //
            // Instead we return immediately and do client-side backoff: if the
            // queue is empty we yield for 500 ms via tokio::time::sleep, which
            // is async and does not hold any broker connection.  All N consumers
            // sleep concurrently so the total stall is ≈ 500 ms regardless of N.
            let receive_result = sqs
                .receive_message()
                .queue_url(queue_url)
                .wait_time_seconds(0)
                .max_number_of_messages(max_messages)
                .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
                .message_attribute_names("All")
                .send()
                .await;
            let receive_result = match receive_result {
                Ok(r) => r,
                Err(e) => {
                    metrics::record_backend_error(
                        metrics::BackendLabel::SnsSqs,
                        metrics::BackendErrorKind::Consume,
                    );
                    let err =
                        map_sqs_error(&format!("SQS ReceiveMessage failed on {queue_url}"), e);
                    drain_and_settle(
                        sqs,
                        queue_url,
                        dlq_url,
                        topology,
                        group.as_deref(),
                        options,
                        &mut in_flight,
                        &mut local_buffer,
                        &mut pending_acks,
                    )
                    .await;
                    return Err(err);
                }
            };

            let msgs = receive_result.messages.unwrap_or_default();
            if msgs.is_empty() {
                debug!(queue_url, "queue empty, backing off 500ms");
                // Queue appears empty — sleep briefly before re-polling so we
                // don't spin and so multiple consumers naturally stagger.
                tokio::select! {
                    biased;
                    _ = options.shutdown.cancelled() => {}
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            } else {
                debug!(
                    queue_url,
                    received = msgs.len(),
                    "received messages from SQS"
                );
            }
            local_buffer.extend(msgs);

            // Loop immediately to dispatch newly buffered messages.
            continue;
        }

        // ── Wait for progress ──
        if in_flight.len() >= max_in_flight {
            flush_acks(sqs, queue_url, &mut pending_acks, "before waiting").await;
            // All handler slots occupied — settle whichever handler completes next.
            if let Some((done, outcome)) = in_flight.next().await {
                settle_completed(
                    sqs,
                    queue_url,
                    dlq_url,
                    topology,
                    group.as_deref(),
                    options.max_retries,
                    done,
                    outcome,
                    &mut pending_acks,
                )
                .await;
            }
        }
        // If in_flight is empty and local_buffer is also empty, the outer loop
        // will fall through to the poll branch on the next iteration.
    }
}

/// Settles everything already taken from the queue: flushes pending acks,
/// requeues the local buffer, then settles each in-flight handler as it
/// completes. Shared by the shutdown and receive-error exits.
#[allow(clippy::too_many_arguments)]
async fn drain_and_settle(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    topology: &'static QueueTopology,
    group: Option<&str>,
    options: &ConsumerOptions,
    in_flight: &mut InFlight,
    local_buffer: &mut VecDeque<Message>,
    pending_acks: &mut Vec<String>,
) {
    debug!(
        "requeueing {} buffered, draining {} in-flight on {queue_url}",
        local_buffer.len(),
        in_flight.len()
    );
    flush_acks(sqs, queue_url, pending_acks, "on drain start").await;
    // Messages in the local buffer were received (invisible in SQS) but
    // never dispatched.  Make them visible again so they can be redelivered.
    for msg in local_buffer.drain(..) {
        if let Some(rh) = msg.receipt_handle() {
            router::route_requeue(sqs, queue_url, rh).await;
        }
    }
    // When a `handler_timeout` is set the handler is already bounded by
    // it and resolves its own timeout; this wait is only a backstop so
    // shutdown cannot hang on a handler that never completes. Hence the
    // grace, and hence resolving to the *configured* timeout outcome
    // rather than assuming Retry. With deadlines disabled the handler is
    // still running when this fires, so `drain_timeout_outcome` keeps
    // the backstop at Retry — see its docs.
    let drain_timeout = shutdown_drain_timeout(options.handler_timeout);
    while let Ok(Some((done, outcome))) =
        tokio::time::timeout(drain_timeout, in_flight.next()).await
    {
        settle_completed(
            sqs,
            queue_url,
            dlq_url,
            topology,
            group,
            options.max_retries,
            done,
            outcome,
            pending_acks,
        )
        .await;
        flush_acks(sqs, queue_url, pending_acks, "during drain").await;
    }
    for done in in_flight.take_remaining() {
        let resolved = drain_timeout_outcome(
            options.handler_timeout,
            options.handler_timeout_outcome.clone(),
        );
        warn!(
            queue_url,
            outcome = ?resolved,
            "handler outcome did not arrive within the shutdown drain"
        );
        settle_completed(
            sqs,
            queue_url,
            dlq_url,
            topology,
            group,
            options.max_retries,
            done,
            resolved,
            pending_acks,
        )
        .await;
    }
    flush_acks(sqs, queue_url, pending_acks, "on drain completion").await;
}

/// Sends the accumulated ack receipts as one DeleteMessageBatch.
async fn flush_acks(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    pending_acks: &mut Vec<String>,
    when: &'static str,
) {
    if pending_acks.is_empty() {
        return;
    }
    debug!(
        queue_url,
        batch_size = pending_acks.len(),
        when,
        "flushing ack batch"
    );
    router::route_ack_batch(sqs, queue_url, std::mem::take(pending_acks)).await;
}

/// Settles one completed handler: an Ack joins the pending delete batch, any
/// other outcome flushes that batch and is routed individually.
#[allow(clippy::too_many_arguments)]
async fn settle_completed(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    topology: &'static QueueTopology,
    group: Option<&str>,
    max_retries: u32,
    done: PendingMessage,
    outcome: Outcome,
    pending_acks: &mut Vec<String>,
) {
    if matches!(outcome, Outcome::Ack) {
        debug!(queue_url, receipt_handle = %done.receipt_handle, "message acked (pending flush)");
        pending_acks.push(done.receipt_handle);
        if pending_acks.len() >= 10 {
            flush_acks(sqs, queue_url, pending_acks, "full batch").await;
        }
        return;
    }
    flush_acks(sqs, queue_url, pending_acks, "before non-ack outcome").await;
    debug!(queue_url, ?outcome, "message handled");
    route_outcome(
        sqs,
        queue_url,
        dlq_url,
        &done.receipt_handle,
        &done.msg,
        outcome,
        topology,
        done.retry_count,
        max_retries,
        group,
    )
    .await;
}

/// Route a completed message based on its outcome, through [`decide_retry`].
///
/// `body` and `message_attributes` are accessed lazily: only the re-sending
/// arms need them, so the common Ack path pays no extraction cost.
#[allow(clippy::too_many_arguments)]
async fn route_outcome(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    receipt_handle: &str,
    msg: &Message,
    outcome: Outcome,
    topology: &'static QueueTopology,
    retry_count: u32,
    max_retries: u32,
    // Consumer-group label propagated to `metrics::record_failed` on
    // `Outcome::Reject` — matches Kafka/NATS/Redis/RabbitMQ `route_outcome`.
    group: Option<&str>,
) {
    let body = || msg.body().unwrap_or_default();
    let empty_attrs = HashMap::new();
    let attrs = || msg.message_attributes().unwrap_or(&empty_attrs);
    match decide_retry(&outcome, retry_count, max_retries) {
        RetryDecision::Ack => {
            router::route_ack(sqs, queue_url, receipt_handle).await;
        }
        RetryDecision::Dlq { reason } => match metrics::FailReason::for_dlq_reason(reason) {
            metrics::FailReason::MaxRetriesExceeded => {
                let settled = match dlq_url {
                    Some(dlq_url) => {
                        router::dead_letter(
                            sqs,
                            queue_url,
                            dlq_url,
                            receipt_handle,
                            msg,
                            topology,
                            group,
                            metrics::FailReason::MaxRetriesExceeded,
                            "the last permitted run returned Retry",
                        )
                        .await
                    }
                    None => router::DeadLetter::Refused,
                };
                if settled == router::DeadLetter::Refused {
                    warn!(
                        queue_url,
                        retry_count,
                        max_retries,
                        "message exceeded max retries, re-sending it past its budget"
                    );
                    let resent = router::route_exhausted(
                        sqs,
                        queue_url,
                        receipt_handle,
                        body(),
                        attrs(),
                        retry_count,
                    )
                    .await;
                    if !resent {
                        router::release_after_refusal(sqs, queue_url, receipt_handle, msg).await;
                    }
                }
            }
            reason => {
                router::route_dead_letter(
                    sqs,
                    queue_url,
                    dlq_url,
                    receipt_handle,
                    msg,
                    topology,
                    group,
                    reason,
                    "the handler rejected the message",
                )
                .await
            }
        },
        RetryDecision::Hold { increment: true } => {
            router::route_retry(
                sqs,
                queue_url,
                receipt_handle,
                body(),
                attrs(),
                topology,
                retry_count,
            )
            .await;
        }
        RetryDecision::Hold { increment: false } => {
            router::route_defer(
                sqs,
                queue_url,
                receipt_handle,
                body(),
                attrs(),
                topology,
                retry_count,
            )
            .await;
        }
    }
}

// ---------------------------------------------------------------------------
// KeyState — per-key state machine for sequenced consumers
// ---------------------------------------------------------------------------

/// Tracks the processing state of a single sequence key within a
/// sequenced shard consumer.
enum KeyState {
    /// A handler is currently running for this key.
    InFlight {
        receipt_handle: String,
        /// Original SQS message kept for lazy body/attribute access on retry/defer.
        msg: Arc<Message>,
        /// SQS `MessageId`, recorded in `AwaitingRetry` on Retry/Defer.
        message_id: String,
        retry_count: u32,
        outcome_rx: oneshot::Receiver<Outcome>,
    },
    /// The handler returned Retry/Defer and the message visibility has been
    /// changed. The key is blocked until the retry comes back.
    AwaitingRetry {
        /// SQS `MessageId` of the message whose retry is awaited.
        message_id: String,
    },
}

impl KeyState {
    fn message_id(&self) -> &str {
        match self {
            Self::InFlight { message_id, .. } | Self::AwaitingRetry { message_id } => message_id,
        }
    }
}

/// True iff the arriving delivery is the message the key awaits. The service
/// assigns the id, so a producer cannot forge it.
fn is_awaited_retry(awaited: &str, arriving: &str) -> bool {
    awaited == arriving
}

/// What a sequenced delivery lacks that the loop needs to handle it safely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnusableDelivery {
    ReceiveCount,
    MessageId,
}

impl UnusableDelivery {
    fn missing(self) -> &'static str {
        match self {
            Self::ReceiveCount => "a valid ApproximateReceiveCount",
            Self::MessageId => "a MessageId",
        }
    }
}

/// The retry count and `MessageId` of a sequenced delivery, or what is missing.
fn classify_sequenced_delivery(
    msg: &Message,
) -> std::result::Result<(u32, String), UnusableDelivery> {
    let retry_count = router::get_retry_count_fifo(msg).ok_or(UnusableDelivery::ReceiveCount)?;
    let message_id = msg.message_id().ok_or(UnusableDelivery::MessageId)?;
    Ok((retry_count, message_id.to_string()))
}

/// Replaces the buffered entry sharing `msg`'s `MessageId` with the fresh
/// delivery (the old receipt handle is stale), keeping its position. The
/// replacement keeps the entry's `ApproximateReceiveCount`: the message was
/// never dispatched, so the receives made while it waited are not retries.
/// Returns the message back when nothing in the buffer shares its id.
fn buffer_or_replace(
    buffer: &mut VecDeque<Message>,
    message_id: &str,
    msg: Message,
    counts: &mut visibility::HeldCounts,
    held: usize,
) -> Option<Message> {
    let Some(slot) = buffer
        .iter_mut()
        .find(|m| m.message_id() == Some(message_id))
    else {
        return Some(msg);
    };
    let held_count = visibility::receive_count(slot).cloned();
    let mut fresh = msg;
    if let Some(count) = held_count {
        let parse = |c: &String| c.parse::<u64>().ok();
        if let (Some(kept), Some(now)) = (
            parse(&count),
            visibility::receive_count(&fresh).and_then(parse),
        ) {
            counts.add_offset(message_id, now.saturating_sub(kept), held);
        }
        visibility::set_receive_count(&mut fresh, count);
    }
    *slot = fresh;
    None
}

/// Extract the sequence key from SQS MessageGroupId system attribute.
fn extract_sequence_key(msg: &Message) -> Option<String> {
    msg.attributes()
        .and_then(|attrs| attrs.get(&MessageSystemAttributeName::MessageGroupId))
        .map(|s| s.to_string())
}

/// Spawns a handler task for a sequenced message, signalling completion via an
/// mpsc channel with the sequence key.
#[allow(clippy::too_many_arguments)]
fn spawn_handler_keyed<T, H>(
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    message: T::Message,
    metadata: MessageMetadata,
    timeout: Option<Duration>,
    timeout_outcome: Option<Outcome>,
    completed_tx: &mpsc::UnboundedSender<String>,
    key: String,
    topic: Arc<str>,
    group: Option<Arc<str>>,
    pin: visibility::PinGuard,
) -> oneshot::Receiver<Outcome>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let (tx, rx) = oneshot::channel();
    let h = handler.clone();
    let c = ctx.clone();
    let completed = completed_tx.clone();
    tokio::spawn(async move {
        // Released however the task ends, even after the loop that spawned it is gone.
        let _pin = pin;
        let outcome = invoke_handler(
            async move { h.handle(message, metadata, c.as_ref()).await },
            timeout,
            timeout_outcome,
            &topic,
            group.as_deref(),
        )
        .await;
        let _ = tx.send(outcome);
        let _ = completed.send(key);
    });
    rx
}

// ---------------------------------------------------------------------------
// Sequenced consumption loop
// ---------------------------------------------------------------------------

/// Runs a single shard consumer with reconnect handling, owning the per-shard
/// mutable state (poisoned_keys, pending_deliveries) across reconnects.
#[allow(clippy::too_many_arguments)]
async fn run_sequenced_shard<T, H>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    queue_name: &str,
    topology: &'static QueueTopology,
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    options: &ConsumerOptions,
    on_failure: SequenceFailure,
    heartbeat: Option<Heartbeat>,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let mut poisoned_keys = HashSet::new();
    let mut pending_deliveries: HashMap<String, VecDeque<Message>> = HashMap::new();
    let mut held_counts = visibility::HeldCounts::new(usize::from(options.prefetch_count));
    let mut backoff = Backoff::default();
    let mut attempts = 0u32;

    loop {
        match consume_loop_sequenced::<T, H>(
            sqs,
            queue_url,
            topology,
            handler,
            ctx,
            options,
            on_failure,
            heartbeat,
            &mut poisoned_keys,
            &mut pending_deliveries,
            &mut held_counts,
        )
        .await
        {
            Ok(()) => {
                // Graceful shutdown — release buffered-but-unprocessed messages
                // back to the queue so another consumer can pick them up.
                requeue_pending(sqs, queue_url, &mut pending_deliveries).await;
                return Ok(());
            }
            Err(e) => {
                // Release the buffered messages now: the heartbeat may have
                // just extended them, and they would stay hidden for a full
                // visibility timeout.
                let held = pending_deliveries.values().map(VecDeque::len).sum();
                held_counts.remember(pending_deliveries.values().flatten(), held);
                requeue_pending(sqs, queue_url, &mut pending_deliveries).await;
                held_counts.trim(|_| false);
                if options.shutdown.is_cancelled() {
                    return Ok(());
                }
                attempts += 1;
                if let Some(max) = options.max_reconnect_attempts
                    && attempts >= max
                {
                    tracing::error!(
                        queue = queue_name,
                        attempts,
                        error = %e,
                        "max reconnect attempts reached, giving up"
                    );
                    return Err(ShoveError::Connection(format!(
                        "consumer on '{queue_name}' exhausted {max} reconnect attempt(s): {e}"
                    )));
                }
                let delay = backoff.next().expect("backoff is infinite");
                warn!(
                    queue = queue_name,
                    attempt = attempts,
                    max_reconnect_attempts = ?options.max_reconnect_attempts,
                    "consumer error, reconnecting in {delay:?}: {e}"
                );
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = options.shutdown.cancelled() => return Ok(()),
                }
            }
        }
    }
}

type ReceiveResult =
    std::result::Result<ReceiveMessageOutput, SdkError<ReceiveMessageError, HttpResponse>>;
type InFlightReceive<'a> = std::pin::Pin<Box<dyn Future<Output = ReceiveResult> + Send + 'a>>;

/// Polls the held receive without consuming it, so losing a `select!` race does not cancel it.
async fn poll_in_flight_receive(slot: &mut Option<InFlightReceive<'_>>) -> ReceiveResult {
    std::future::poll_fn(|cx| match slot.as_mut() {
        Some(fut) => fut.as_mut().poll(cx),
        None => std::task::Poll::Pending,
    })
    .await
}

#[allow(clippy::too_many_arguments)]
async fn consume_loop_sequenced<T, H>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    topology: &'static QueueTopology,
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    options: &ConsumerOptions,
    on_failure: SequenceFailure,
    heartbeat: Option<Heartbeat>,
    poisoned_keys: &mut HashSet<String>,
    pending_deliveries: &mut HashMap<String, VecDeque<Message>>,
    held_counts: &mut visibility::HeldCounts,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let prefetch = options.prefetch_count as usize;
    let (completed_tx, mut completed_rx) = mpsc::unbounded_channel::<String>();
    let topic: Arc<str> = Arc::from(topology.queue());
    let group: Option<Arc<str>> = options.consumer_group.as_deref().map(Arc::from);

    let mut key_states: HashMap<String, KeyState> = HashMap::new();
    let mut in_flight_count: usize = 0;
    let mut receive: Option<InFlightReceive<'_>> = None;
    let mut beat = heartbeat.map(|h| BeatClock::new(h.period));
    let pins = held_counts.running_pins();
    let queue_window = heartbeat.map_or(Duration::ZERO, |h| h.window());
    let mut extend_cursor = 0usize;

    info!(queue_url, prefetch, "sequenced SQS consumer started");

    loop {
        // ── Drain completed handlers, yielding to an overdue heartbeat ──
        while let Some(key) = next_completion(
            &mut completed_rx,
            beat.as_ref(),
            !pending_deliveries.is_empty(),
        ) {
            let Some(state) = key_states.remove(&key) else {
                continue;
            };
            let KeyState::InFlight {
                receipt_handle,
                msg,
                message_id,
                retry_count,
                mut outcome_rx,
            } = state
            else {
                // AwaitingRetry — shouldn't happen, but put it back.
                key_states.insert(key, state);
                continue;
            };

            let outcome = match outcome_rx.try_recv() {
                Ok(o) => o,
                Err(TryRecvError::Closed) => {
                    warn!(queue_url, sequence_key = %key, "handler task panicked, retrying");
                    Outcome::Retry
                }
                Err(TryRecvError::Empty) => {
                    key_states.insert(
                        key,
                        KeyState::InFlight {
                            receipt_handle,
                            msg,
                            message_id,
                            retry_count,
                            outcome_rx,
                        },
                    );
                    continue;
                }
            };
            debug!(queue_url, sequence_key = %key, ?outcome, "message handled (sequenced)");

            match decide_sequenced(&outcome, retry_count, options.max_retries, queue_url, &key) {
                RetryDecision::Ack => {
                    if router::route_ack(sqs, queue_url, &receipt_handle).await {
                        held_counts.forget(&message_id);
                    }
                    in_flight_count = in_flight_count.saturating_sub(1);
                    drain_pending_for_key::<T, H>(
                        sqs,
                        queue_url,
                        &key,
                        handler,
                        ctx,
                        options,
                        on_failure,
                        topology,
                        poisoned_keys,
                        &completed_tx,
                        &mut key_states,
                        &mut in_flight_count,
                        pending_deliveries,
                        &topic,
                        &group,
                        &pins,
                    )
                    .await;
                }
                RetryDecision::Dlq { reason } => {
                    held_counts.forget(&message_id);
                    if on_failure == SequenceFailure::FailAll {
                        info!(
                            sequence_key = %key,
                            queue_url,
                            "poisoning sequence key (FailAll)"
                        );
                        poisoned_keys.insert(key.clone());
                    }
                    router::route_reject(
                        sqs,
                        queue_url,
                        &receipt_handle,
                        topology,
                        group.as_deref(),
                        metrics::FailReason::for_dlq_reason(reason),
                    )
                    .await;
                    in_flight_count = in_flight_count.saturating_sub(1);
                    drain_pending_for_key::<T, H>(
                        sqs,
                        queue_url,
                        &key,
                        handler,
                        ctx,
                        options,
                        on_failure,
                        topology,
                        poisoned_keys,
                        &completed_tx,
                        &mut key_states,
                        &mut in_flight_count,
                        pending_deliveries,
                        &topic,
                        &group,
                        &pins,
                    )
                    .await;
                }
                RetryDecision::Hold { .. } => {
                    let delay = router::route_retry_fifo(
                        sqs,
                        queue_url,
                        &receipt_handle,
                        topology,
                        retry_count,
                    )
                    .await;
                    held_counts.await_retry(&message_id, delay.saturating_add(queue_window));
                    in_flight_count = in_flight_count.saturating_sub(1);
                    key_states.insert(key, KeyState::AwaitingRetry { message_id });
                }
            }
        }

        options
            .processing
            .store(in_flight_count > 0, Ordering::Relaxed);

        // Free capacity only grows while a receive is in flight, so its response
        // never exceeds it; a started receive is polled to completion regardless.
        let free_capacity = prefetch.saturating_sub(in_flight_count);
        if receive.is_none() && free_capacity > 0 {
            receive = Some(Box::pin(
                sqs.receive_message()
                    .queue_url(queue_url)
                    .wait_time_seconds(5)
                    .max_number_of_messages(free_capacity.min(10) as i32)
                    .message_system_attribute_names(
                        MessageSystemAttributeName::ApproximateReceiveCount,
                    )
                    .message_system_attribute_names(MessageSystemAttributeName::MessageGroupId)
                    .message_attribute_names("All")
                    .send(),
            ));
        }

        tokio::select! {
            biased;

            _ = options.shutdown.cancelled() => {
                debug!(
                    "shutdown signal, draining {} in-flight messages on {queue_url}",
                    in_flight_count
                );
                drain_on_shutdown(
                    sqs,
                    queue_url,
                    topology,
                    options,
                    group.as_deref(),
                    key_states,
                    pending_deliveries,
                )
                .await;
                return Ok(());
            }

            () = next_beat(&beat), if !pending_deliveries.is_empty() => {
                if let (Some(heartbeat), Some(clock)) = (heartbeat, beat.as_mut()) {
                    clock.rearm();
                    let held = visibility::held_handles(pending_deliveries);
                    held_counts.observe(held.len());
                    let stale =
                        extend_held(sqs, queue_url, heartbeat, &held, &mut extend_cursor).await;
                    if !stale.is_empty() {
                        warn!(
                            queue_url,
                            stale = stale.len(),
                            "buffered messages were redelivered before their visibility was extended, dropping them"
                        );
                        for handle in visibility::drop_stale(pending_deliveries, &stale, held_counts) {
                            router::route_requeue(sqs, queue_url, &handle).await;
                        }
                        trim_held_counts(held_counts, pending_deliveries, &key_states);
                    }
                }
            }

            Some(key) = completed_rx.recv() => {
                // Re-inject the key so the drain loop at the top picks it up.
                let _ = completed_tx.send(key);
            }

            result = poll_in_flight_receive(&mut receive), if receive.is_some() => {
                receive = None;
                let messages = result
                    .map_err(|e| {
                        metrics::record_backend_error(
                            metrics::BackendLabel::SnsSqs,
                            metrics::BackendErrorKind::Consume,
                        );
                        map_sqs_error(
                            &format!("SQS ReceiveMessage failed on {queue_url}"),
                            e,
                        )
                    })?
                    .messages
                    .unwrap_or_default();

                debug!(queue_url, received = messages.len(), "received messages from SQS (sequenced)");

                for mut msg in messages {
                    held_counts.restore(&mut msg);
                    let receipt_handle = msg.receipt_handle().unwrap_or_default().to_string();
                    let (retry_count, message_id) = match classify_sequenced_delivery(&msg) {
                        Ok(usable) => usable,
                        Err(reason) => {
                            requeue_unusable_delivery(sqs, queue_url, &msg, &receipt_handle, reason)
                                .await;
                            continue;
                        }
                    };
                    // Unreachable on the supported topology, and deliberately kept.
                    // `declare` creates every sequenced shard queue as FIFO
                    // (`topology.rs`, `create_sqs_queue(.., fifo = true, ..)`), and SQS
                    // itself rejects a `SendMessage` to a FIFO queue that carries no
                    // `MessageGroupId` — so a message in this shape cannot reach the
                    // queue. The fan-in topic is FIFO too, and `run_fifo` is bound
                    // `T: SequencedTopic` with shard URLs resolved from the registry
                    // `declare` populates, so there is no way to aim it at a non-FIFO
                    // queue. It is not a "we forgot to request the attribute" bug
                    // either: the receive call above asks for `MessageGroupId`
                    // explicitly.
                    //
                    // This arm would start firing if sequenced topics ever ran over a
                    // non-FIFO transport (standard queues plus an application-level
                    // ordering key), which is why the guard is worth its ten lines.
                    // Until then `messages_failed_total{reason="malformed"}` is
                    // Redis-only — see `docs/pages/guides/observability.mdx`. Do not
                    // write a test that "covers" it by synthesising a `Message`
                    // in-crate; that asserts the harness, not the backend.
                    let seq_key = match extract_sequence_key(&msg) {
                        Some(k) => k,
                        None => {
                            warn!(
                                queue_url,
                                "message missing MessageGroupId, rejecting"
                            );
                            router::route_reject(
                                sqs,
                                queue_url,
                                &receipt_handle,
                                topology,
                                group.as_deref(),
                                metrics::FailReason::Malformed,
                            )
                            .await;
                            continue;
                        }
                    };

                    // ── FailAll: skip poisoned keys ──
                    if on_failure == SequenceFailure::FailAll
                        && poisoned_keys.contains(&seq_key)
                    {
                        warn!(
                            sequence_key = %seq_key,
                            queue_url,
                            "message with poisoned sequence key, rejecting"
                        );
                        // Cascade: intentionally not counted — see `metrics::FailReason`.
                        router::route_reject_cascade(sqs, queue_url, &receipt_handle, topology)
                            .await;
                        continue;
                    }

                    // ── Check if key is busy ──
                    let is_awaited = matches!(
                        key_states.get(&seq_key),
                        Some(KeyState::AwaitingRetry { message_id: awaited })
                            if is_awaited_retry(awaited, &message_id)
                    );
                    if key_states.contains_key(&seq_key) && !is_awaited {
                        // Not the awaited retry: wait behind the key whatever the
                        // receive count; the retry gate applies when it is drained.
                        let held = pending_deliveries.values().map(VecDeque::len).sum();
                        let Some(msg) = buffer_or_replace(
                            pending_deliveries.entry(seq_key.clone()).or_default(),
                            &message_id,
                            msg,
                            held_counts,
                            held,
                        ) else {
                            debug!(
                                sequence_key = %seq_key,
                                queue_url,
                                "buffered message redelivered, refreshed its receipt handle, kept its receive count"
                            );
                            continue;
                        };
                        if let Some(limit) = options.max_pending_per_key {
                            let current_len = pending_deliveries
                                .get(&seq_key)
                                .map_or(0, |q| q.len());
                            if current_len >= limit {
                                warn!(
                                    sequence_key = %seq_key,
                                    queue_url,
                                    limit,
                                    "per-key pending buffer full, rejecting"
                                );
                                router::route_reject(
                                    sqs,
                                    queue_url,
                                    &receipt_handle,
                                    topology,
                                    group.as_deref(),
                                    metrics::FailReason::PendingFull,
                                )
                                .await;
                                continue;
                            }
                        }
                        debug!(
                            sequence_key = %seq_key,
                            queue_url,
                            "key busy, buffering delivery locally"
                        );
                        pending_deliveries
                            .entry(seq_key)
                            .or_default()
                            .push_back(msg);
                        continue;
                    }

                    // ── Max retries check ──
                    if budget_spent(retry_count, options.max_retries) {
                        held_counts.forget(&message_id);
                        warn!(
                            queue_url,
                            retry_count,
                            max_retries = options.max_retries,
                            "message exceeded max retries, rejecting"
                        );
                        if on_failure == SequenceFailure::FailAll {
                            info!(
                                sequence_key = %seq_key,
                                queue_url,
                                "poisoning sequence key (FailAll)"
                            );
                            poisoned_keys.insert(seq_key.clone());
                            // Reject all pending deliveries for this key.
                            // Cascade: intentionally not counted — see `metrics::FailReason`.
                            if let Some(pending) = pending_deliveries.remove(&seq_key) {
                                for pd in pending {
                                    let rh = pd.receipt_handle().unwrap_or_default();
                                    router::route_reject_cascade(sqs, queue_url, rh, topology)
                                        .await;
                                }
                            }
                        }
                        router::route_reject(
                            sqs,
                            queue_url,
                            &receipt_handle,
                            topology,
                            group.as_deref(),
                            metrics::FailReason::MaxRetriesExceeded,
                        )
                        .await;
                        key_states.remove(&seq_key);
                        drain_pending_for_key::<T, H>(
                            sqs,
                            queue_url,
                            &seq_key,
                            handler,
                            ctx,
                            options,
                            on_failure,
                            topology,
                            poisoned_keys,
                            &completed_tx,
                            &mut key_states,
                            &mut in_flight_count,
                            pending_deliveries,
                            &topic,
                            &group,
                            &pins,
                        )
                        .await;
                        continue;
                    }

                    if is_awaited {
                        debug!(
                            sequence_key = %seq_key,
                            queue_url,
                            retry_count,
                            "returning retry clears AwaitingRetry"
                        );
                        key_states.remove(&seq_key);
                    }

                    // ── Spawn handler for this key ──
                    let body = extract_payload(msg.body().unwrap_or_default());

                    metrics::record_message_size(&topic, group.as_deref(), body.len());

                    // Reject oversized messages before deserialization
                    if let Err(e) = options.validate_payload_message_size(body.len()) {
                        warn!(
                            error = %e,
                            queue_url,
                            sequence_key = %seq_key,
                            "rejecting oversized message"
                        );
                        if on_failure == SequenceFailure::FailAll {
                            poisoned_keys.insert(seq_key.clone());
                        }
                        router::route_reject(
                            sqs,
                            queue_url,
                            &receipt_handle,
                            topology,
                            group.as_deref(),
                            metrics::FailReason::Oversize,
                        )
                        .await;
                        continue;
                    }

                    let message: T::Message = match <T::Codec as crate::Codec<T::Message>>::decode(
                        body.as_bytes(),
                    ) {
                        Ok(m) => m,
                        Err(err) => {
                            error!(
                                error = %err,
                                queue_url,
                                sequence_key = %seq_key,
                                "failed to deserialize SQS message, rejecting"
                            );
                            if on_failure == SequenceFailure::FailAll {
                                poisoned_keys.insert(seq_key.clone());
                            }
                            router::route_reject(
                                sqs,
                                queue_url,
                                &receipt_handle,
                                topology,
                                group.as_deref(),
                                metrics::FailReason::Deserialize,
                            )
                            .await;
                            continue;
                        }
                    };

                    let metadata = extract_metadata(&msg, retry_count);

                    debug!(
                        queue_url,
                        sequence_key = %seq_key,
                        retry_count,
                        "dispatching sequenced message to handler"
                    );
                    let rx = spawn_handler_keyed::<T, H>(
                        handler,
                        ctx,
                        message,
                        metadata,
                        options.handler_timeout,
                        options.handler_timeout_outcome.clone(),
                        &completed_tx,
                        seq_key.clone(),
                        Arc::clone(&topic),
                        group.clone(),
                        pins.hold(&message_id),
                    );

                    key_states.insert(
                        seq_key,
                        KeyState::InFlight {
                            receipt_handle,
                            msg: Arc::new(msg),
                            message_id,
                            retry_count,
                            outcome_rx: rx,
                        },
                    );
                    in_flight_count = in_flight_count.saturating_add(1);
                    options.processing.store(true, Ordering::Relaxed);
                }
                trim_held_counts(held_counts, pending_deliveries, &key_states);
            }
        }
    }
}

/// Caps the count map, never evicting an entry for a message still held here:
/// buffered, running or awaiting its retry.
fn trim_held_counts(
    counts: &mut visibility::HeldCounts,
    pending_deliveries: &HashMap<String, VecDeque<Message>>,
    key_states: &HashMap<String, KeyState>,
) {
    let live: HashSet<&str> = pending_deliveries
        .values()
        .flatten()
        .filter_map(Message::message_id)
        .chain(key_states.values().map(KeyState::message_id))
        .collect();
    counts.trim(|id| live.contains(id));
}

/// Requeues every buffered message (visibility 0) and empties the buffers.
/// They were never dispatched, so releasing them is their whole outcome, not
/// a rejection.
async fn requeue_pending(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    pending_deliveries: &mut HashMap<String, VecDeque<Message>>,
) {
    for (_key, msgs) in pending_deliveries.drain() {
        for msg in msgs {
            let rh = msg.receipt_handle().unwrap_or_default();
            router::route_requeue(sqs, queue_url, rh).await;
        }
    }
}

/// [`decide_retry`] for a sequenced consumer. A FIFO queue has no per-message
/// delay, so a `Defer` waits like a `Retry` and spends the retry budget.
fn decide_sequenced(
    outcome: &Outcome,
    retry_count: u32,
    max_retries: u32,
    queue_url: &str,
    key: &str,
) -> RetryDecision {
    let outcome = match outcome {
        Outcome::Defer => {
            warn!(
                queue_url,
                sequence_key = %key,
                "Defer is not supported on sequenced (FIFO) consumers, treating as Retry"
            );
            &Outcome::Retry
        }
        other => other,
    };
    let decision = decide_retry(outcome, retry_count, max_retries);
    if matches!(outcome, Outcome::Retry) && matches!(decision, RetryDecision::Dlq { .. }) {
        warn!(
            queue_url,
            sequence_key = %key,
            retry_count, max_retries, "message exceeded max retries, rejecting"
        );
    }
    decision
}

/// Releases the buffered messages, then settles the running handlers.
///
/// The buffered ones go first: they were never dispatched, so a visibility-0
/// requeue is their whole outcome, and awaiting a handler first would leave
/// them held (and no longer heartbeated) until it finished.
async fn drain_on_shutdown(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    topology: &'static QueueTopology,
    options: &ConsumerOptions,
    group: Option<&str>,
    key_states: HashMap<String, KeyState>,
    pending_deliveries: &mut HashMap<String, VecDeque<Message>>,
) {
    requeue_pending(sqs, queue_url, pending_deliveries).await;

    // Wait for all in-flight handlers to complete. Same backstop as
    // the standard consumer's drain: the handler is already bounded
    // by `handler_timeout` and resolves its own timeout, so this
    // only stops shutdown hanging on a channel that never delivers.
    // With deadlines disabled the handler is still running when it
    // fires, so `drain_timeout_outcome` keeps it at Retry.
    let drain_timeout = shutdown_drain_timeout(options.handler_timeout);
    for (key, state) in key_states {
        if let KeyState::InFlight {
            receipt_handle,
            retry_count,
            outcome_rx,
            ..
        } = state
        {
            let outcome = tokio::time::timeout(drain_timeout, outcome_rx)
                    .await
                    .unwrap_or_else(|_| {
                        let resolved = drain_timeout_outcome(
                            options.handler_timeout,
                            options.handler_timeout_outcome.clone(),
                        );
                        warn!(queue_url, sequence_key = %key, outcome = ?resolved, "handler outcome did not arrive within the shutdown drain");
                        Ok(resolved)
                    })
                    // A closed channel means the handler task panicked
                    // or was aborted: no outcome exists, so redeliver.
                    .unwrap_or(Outcome::Retry);
            debug!(
                queue_url,
                sequence_key = %key,
                ?outcome,
                "draining in-flight message on shutdown"
            );
            match decide_sequenced(&outcome, retry_count, options.max_retries, queue_url, &key) {
                RetryDecision::Ack => {
                    router::route_ack(sqs, queue_url, &receipt_handle).await;
                }
                RetryDecision::Dlq { reason } => {
                    router::route_reject(
                        sqs,
                        queue_url,
                        &receipt_handle,
                        topology,
                        group,
                        metrics::FailReason::for_dlq_reason(reason),
                    )
                    .await;
                }
                RetryDecision::Hold { .. } => {
                    router::route_retry_fifo(
                        sqs,
                        queue_url,
                        &receipt_handle,
                        topology,
                        retry_count,
                    )
                    .await;
                }
            }
        }
    }
}

/// A sequenced delivery the service did not describe properly is handed back
/// untouched: not dispatched, not buffered, key state left alone. SQS's own
/// redrive retires it, since every return raises the service-side count.
async fn requeue_unusable_delivery(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    msg: &Message,
    receipt_handle: &str,
    reason: UnusableDelivery,
) {
    error!(
        queue_url,
        message_group_id = extract_sequence_key(msg).as_deref().unwrap_or(""),
        message_id = msg.message_id().unwrap_or(""),
        missing = reason.missing(),
        "sequenced delivery lacks required attributes, requeueing without handling"
    );
    metrics::record_backend_error(
        metrics::BackendLabel::SnsSqs,
        metrics::BackendErrorKind::Consume,
    );
    router::route_requeue(sqs, queue_url, receipt_handle).await;
}

/// Pop the next pending delivery for `key` and spawn a handler for it.
/// Called after a terminal outcome (Ack/Reject) to drain buffered messages.
#[allow(clippy::too_many_arguments)]
async fn drain_pending_for_key<T, H>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    key: &str,
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    options: &ConsumerOptions,
    on_failure: SequenceFailure,
    topology: &'static QueueTopology,
    poisoned_keys: &mut HashSet<String>,
    completed_tx: &mpsc::UnboundedSender<String>,
    key_states: &mut HashMap<String, KeyState>,
    in_flight_count: &mut usize,
    pending_deliveries: &mut HashMap<String, VecDeque<Message>>,
    topic: &Arc<str>,
    group: &Option<Arc<str>>,
    pins: &visibility::RunningPins,
) where
    T: Topic,
    H: MessageHandler<T>,
{
    // If the key is poisoned, reject all pending deliveries for it.
    // Cascade: intentionally not counted — see `metrics::FailReason`.
    if on_failure == SequenceFailure::FailAll && poisoned_keys.contains(key) {
        if let Some(pending) = pending_deliveries.remove(key) {
            for pd in pending {
                let rh = pd.receipt_handle().unwrap_or_default();
                router::route_reject_cascade(sqs, queue_url, rh, topology).await;
            }
        }
        return;
    }

    let Some(pending) = pending_deliveries.get_mut(key) else {
        return;
    };

    // Pop the next delivery and try to spawn it.
    while let Some(msg) = pending.pop_front() {
        let receipt_handle = msg.receipt_handle().unwrap_or_default().to_string();
        let (retry_count, message_id) = match classify_sequenced_delivery(&msg) {
            Ok(usable) => usable,
            Err(reason) => {
                requeue_unusable_delivery(sqs, queue_url, &msg, &receipt_handle, reason).await;
                continue;
            }
        };

        // Max retries check on buffered delivery.
        if budget_spent(retry_count, options.max_retries) {
            warn!(
                queue_url,
                sequence_key = %key,
                retry_count,
                "buffered message exceeded max retries, rejecting"
            );
            if on_failure == SequenceFailure::FailAll {
                poisoned_keys.insert(key.to_string());
                // Reject remaining pending for this key too.
                router::route_reject(
                    sqs,
                    queue_url,
                    &receipt_handle,
                    topology,
                    group.as_deref(),
                    metrics::FailReason::MaxRetriesExceeded,
                )
                .await;
                // Cascade: intentionally not counted — see `metrics::FailReason`.
                while let Some(pd) = pending.pop_front() {
                    let rh = pd.receipt_handle().unwrap_or_default();
                    router::route_reject_cascade(sqs, queue_url, rh, topology).await;
                }
                pending_deliveries.remove(key);
                return;
            }
            router::route_reject(
                sqs,
                queue_url,
                &receipt_handle,
                topology,
                group.as_deref(),
                metrics::FailReason::MaxRetriesExceeded,
            )
            .await;
            continue;
        }

        let body = extract_payload(msg.body().unwrap_or_default());

        metrics::record_message_size(topic, group.as_deref(), body.len());

        // Reject oversized messages before deserialization
        if let Err(e) = options.validate_payload_message_size(body.len()) {
            warn!(
                error = %e,
                queue_url,
                sequence_key = %key,
                "rejecting oversized buffered message"
            );
            // The offending delivery is rejected first, on both branches. The
            // FailAll branch used to drain only the *rest* of the buffer and
            // return, leaving this message invisible until its visibility
            // timeout lapsed — at which point it redelivered, was still
            // oversized, and looped. The max-retries branch above always got
            // this right; this now matches it.
            router::route_reject(
                sqs,
                queue_url,
                &receipt_handle,
                topology,
                group.as_deref(),
                metrics::FailReason::Oversize,
            )
            .await;
            if on_failure == SequenceFailure::FailAll {
                poisoned_keys.insert(key.to_string());
                // Cascade: intentionally not counted — see `metrics::FailReason`.
                while let Some(pd) = pending.pop_front() {
                    let rh = pd.receipt_handle().unwrap_or_default();
                    router::route_reject_cascade(sqs, queue_url, rh, topology).await;
                }
                pending_deliveries.remove(key);
                return;
            }
            continue;
        }

        let message: T::Message =
            match <T::Codec as crate::Codec<T::Message>>::decode(body.as_bytes()) {
                Ok(m) => m,
                Err(err) => {
                    error!(
                        error = %err,
                        queue_url,
                        sequence_key = %key,
                        "failed to deserialize buffered SQS message, rejecting"
                    );
                    // Rejected first on both branches — see the note on the
                    // oversize check above.
                    router::route_reject(
                        sqs,
                        queue_url,
                        &receipt_handle,
                        topology,
                        group.as_deref(),
                        metrics::FailReason::Deserialize,
                    )
                    .await;
                    if on_failure == SequenceFailure::FailAll {
                        poisoned_keys.insert(key.to_string());
                        // Cascade: intentionally not counted — see `metrics::FailReason`.
                        while let Some(pd) = pending.pop_front() {
                            let rh = pd.receipt_handle().unwrap_or_default();
                            router::route_reject_cascade(sqs, queue_url, rh, topology).await;
                        }
                        pending_deliveries.remove(key);
                        return;
                    }
                    continue;
                }
            };

        let metadata = extract_metadata(&msg, retry_count);

        let rx = spawn_handler_keyed::<T, H>(
            handler,
            ctx,
            message,
            metadata,
            options.handler_timeout,
            options.handler_timeout_outcome.clone(),
            completed_tx,
            key.to_string(),
            Arc::clone(topic),
            group.clone(),
            pins.hold(&message_id),
        );

        key_states.insert(
            key.to_string(),
            KeyState::InFlight {
                receipt_handle,
                msg: Arc::new(msg),
                message_id,
                retry_count,
                outcome_rx: rx,
            },
        );
        *in_flight_count += 1;

        // Clean up empty deque.
        if pending.is_empty() {
            pending_deliveries.remove(key);
        }
        return;
    }

    // All pending drained without spawning (all rejected).
    pending_deliveries.remove(key);
}

// ---------------------------------------------------------------------------
// DLQ consumption loop
// ---------------------------------------------------------------------------

async fn consume_dlq_loop<T, H>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    original_queue: &str,
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    shutdown: &CancellationToken,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    info!(queue_url, "DLQ consumer started");

    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                debug!("shutdown signal received, stopping DLQ consumer on {queue_url}");
                return Ok(());
            }
            result = sqs
                .receive_message()
                .queue_url(queue_url)
                .wait_time_seconds(5)
                .max_number_of_messages(10)
                .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
                .message_attribute_names("All")
                .send() => {
                let output = result.map_err(|e| {
                    metrics::record_backend_error(
                        metrics::BackendLabel::SnsSqs,
                        metrics::BackendErrorKind::Consume,
                    );
                    map_sqs_error(&format!("SQS ReceiveMessage failed on DLQ {queue_url}"), e)
                })?;

                let messages = output.messages.unwrap_or_default();
                debug!(queue_url, received = messages.len(), "received messages from DLQ");

                for msg in messages {
                    let receipt_handle = msg.receipt_handle().unwrap_or_default().to_string();
                    let body = extract_payload(msg.body().unwrap_or_default());
                    let metadata = extract_dead_metadata(&msg, original_queue);

                    // Before the size gate, exactly as the main loop places it
                    // after its own `extract_payload`. `original_queue` is
                    // `topology.queue()` — the SOURCE topic, not the DLQ queue
                    // name — and there is no consumer group, since `run_dlq`
                    // takes no `ConsumerOptions`. Redis already drains its DLQ
                    // through `run_stream_loop`, which labels every metric
                    // `topology.queue()` whichever stream it reads, so a DLQ
                    // name here would make `topic` mean two different things
                    // depending on the backend and would stop a per-topic size
                    // profile summing across the main and DLQ paths.
                    metrics::record_message_size(original_queue, None, body.len());

                    if body.len() > DEFAULT_MAX_MESSAGE_SIZE {
                        warn!(
                            bytes = body.len(),
                            max = DEFAULT_MAX_MESSAGE_SIZE,
                            delivery_id = %metadata.message.delivery_id,
                            "oversized DLQ message — discarding"
                        );
                    } else {
                        match <T::Codec as crate::Codec<T::Message>>::decode(body.as_bytes()) {
                            Err(err) => {
                                error!(
                                    error = %err,
                                    delivery_id = %metadata.message.delivery_id,
                                    "failed to deserialize message from DLQ — discarding"
                                );
                            }
                            Ok(message) => {
                                debug!(
                                    queue_url,
                                    delivery_id = %metadata.message.delivery_id,
                                    death_count = metadata.death_count,
                                    "dispatching DLQ message to handle_dead"
                                );
                                handler.handle_dead(message, metadata, ctx.as_ref()).await;
                            }
                        }
                    }

                    // Always ack DLQ messages.
                    debug!(queue_url, "acking DLQ message");
                    router::route_ack(sqs, queue_url, &receipt_handle).await;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Batch consumption
// ---------------------------------------------------------------------------
//
// [`BatchConsumerImpl`](crate::backend::BatchConsumerImpl) for SQS. SQS is
// the only batch-consuming backend whose wire primitive is already
// request-response and already returns up to a fixed cap per call
// (`ReceiveMessage`), so this loop is **poll-shaped** rather than the
// select-over-one-envelope-at-a-time shape Kafka's and InMemory's batch
// loops share: those two accumulate a batch one message at a time because
// their underlying primitive (a partition poll, an in-process queue pop)
// hands back one message at a time; SQS's `ReceiveMessage` already hands
// back up to 10 in one round trip, so accumulating here means looping
// `ReceiveMessage` calls with shrinking headroom, not selecting over a
// per-message stream. This is a genuinely different loop shape, not a
// clause-for-clause port of either existing one — noted for whoever reviews
// this, since no third copy of the shared select-loop skeleton was
// extracted; only the flush-invoking/backoff machinery
// (`invoke_batch_handler`, `batch_redelivery_backoff`,
// `next_redelivery_delay`) is shared, via `backend::batch_consumer::settling`.
//
// # The 10-message cap
//
// SQS hard-caps both `ReceiveMessage` (`MaxNumberOfMessages`) and
// `DeleteMessageBatch`/`ChangeMessageVisibilityBatch` at 10 entries per call.
// [`validate_sqs_batch_size`] rejects any `max_batch_size > 10` at consumer
// startup — including the crate-wide default of 500
// ([`DEFAULT_MAX_BATCH_SIZE`](crate::DEFAULT_MAX_BATCH_SIZE)), which is why
// this is a startup error rather than a silent clamp: clamping would turn
// every default-configured SQS batch consumer into a silent 10-message
// consumer, the "performance regression nobody can see" a clamp would cause
// to fire for every caller, not just the ones who typed 500 by mistake.
// Reject forces one explicit, checked line
// (`with_max_batch_size(10)` or less) that doubles as the caller
// acknowledging the cap.
//
// # Amortisation is bounded, not eliminated
//
// The whole point of batch consumption is amortising a sink's per-flush
// cost (one DB transaction, one HTTP request) across many messages instead
// of paying it per message. On SQS that amortisation is over **at most 10**
// messages — a fraction of what Kafka's or InMemory's defaults amortise
// over. This module makes no throughput or CPU claim about what that cap
// buys; it only guarantees the mechanics (one `ReceiveMessage`,
// one flush, one settlement call) stay batched up to that ceiling.
//
// # Held messages keep their visibility
//
// A batch is accumulated (bounded by `max_batch_age`), flushed (bounded by
// `handler_timeout`) and settled. Longer than the queue's `VisibilityTimeout`,
// a message would turn visible mid-flush: a sibling consumer picks it up and
// processes it a second time, and the settlement call partially fails on the
// now-stale receipt handle. So from the first message received until the handler
// returns, the loop re-extends every held handle to the queue's timeout every
// half of it (`Heartbeat`, read once at start): in the accumulation loop
// between receives, and concurrently with the handler inside
// [`flush_sqs_batch`]. A handle SQS reports as already redelivered is dropped
// from the batch while it accumulates. Once the handler has the messages they
// cannot be taken back, so a stale handle there is only logged.
//
// # `Redeliver`: visibility reset, not a republish
//
// A batch-wide `Outcome::Retry`/`Outcome::Defer` resolves to
// [`BatchSettlement::Redeliver`], settled by [`router::route_requeue_batch`]:
// one `ChangeMessageVisibilityBatch` call resetting every buffered handle's
// visibility to the shared backoff's next delay (`next_redelivery_delay`).
// This is deliberately **not** the single-message `route_retry`'s
// delete+re-send: a batch-wide outcome carries no sequence key and no
// per-message retry budget (see
// [`BatchSettlement`](crate::backend::batch_consumer::BatchSettlement)'s
// doc), so there is nothing for a retry count to track, and topology
// `hold_queues` — which key single-message retry delay off a per-message
// retry count — **do not apply to batch redelivery**; the shared escalating
// backoff paces it instead. A message that was previously re-sent by the
// *single-message* retry path carries a frozen `x-retry-count` attribute
// that batch redeliveries never move (though `ApproximateReceiveCount`,
// surfaced as `delivery_count`, keeps incrementing on every SQS-side
// redelivery regardless of which path is redelivering it).
//
// # `DeadLetter`
//
// A batch-wide `Outcome::Reject` resolves to `BatchSettlement::DeadLetter`,
// settled by [`router::route_reject_batch`]. On a topic with a DLQ it is
// terminal, like Kafka's or InMemory's arm: the batch is sent to the DLQ
// with `SendMessageBatch`, the accepted messages are deleted, and
// `messages_failed_total` records once per message the DLQ accepted. The
// redelivery backoff then resets, so the next batch is received at once.
//
// What does not leave the queue comes back: a message the DLQ refused is
// made visible again, and on a topic with no DLQ the whole batch is, every
// time, until the queue's retention period expires (with the same loud "no
// DLQ configured" warning [`router::route_reject`] logs). A handler that
// rejects it again would then spin receives at full API rate, so in those
// cases the backoff is not reset and the loop sleeps its next 1→30s delay.
// That sleep is head-of-line blocking for this consumer, which is why it is
// kept only where the batch really is back on the queue.
//
// # Poison messages
//
// An oversized or undecodable message is dead-lettered at once, outside the
// batch — see "Pre-handler drops" below. On a topic with no DLQ it is
// rejected (visibility → 0) instead, and therefore returns on the very next
// `ReceiveMessage`, still oversized or undecodable, and is rejected again: a
// tight per-message reject loop, one `record_failed` per round, until the
// retention period expires. This is the same property the single-message
// SQS consumer has.
//
// # Pre-handler drops settle immediately, uncounted toward the batch
//
// An oversized or undecodable message never enters the batch: it is
// dead-lettered via the single-message [`router::route_dead_letter`] the
// moment it is decoded, with its true [`metrics::FailReason`] (`Oversize` or
// `Deserialize`), and does not count toward `flush_len`/`max_batch_size` or
// arm the age deadline. Backends whose drops cannot be settled apart from
// the batch park an equivalent drop until the flush instead, each for its own
// reason: Kafka's offsets must commit past them; InMemory owns the envelope
// outright until the flush resolves it; RabbitMQ leaves the tag unacked, so a
// parked drop still occupies the channel's prefetch window and has to be
// counted by `flush_len` (see its doc) to keep the size trigger honest. None
// of those reasons exists here: every SQS message settles independently by
// receipt handle, so a drop settled at receive time is exactly as final as
// one settled at flush time — parking it would only delay it. The discard
// counter (`messages_discarded_total`) moves under the same rule as every
// other SQS reject path: only for a dead letter the DLQ can never take (see
// [`router::dead_letter`]).
//
// # No separate sequencing-guard call
//
// Unlike Kafka, SQS exposes no public inherent `run_batch` entry point that
// could bypass [`crate::batch_consumer::BatchConsumer::run`]'s
// `validate_batch_topic` call — [`BatchConsumerImpl::run_batch`] is reached
// only through that generic wrapper, which already ran the guard. A second
// check here would only ever repeat the first, exactly as InMemory's
// `run_batch_impl` documents for its own case.
//
// # No `in_flight`/`processing` bookkeeping
//
// Every message this loop receives is already `messages_not_visible`
// broker-side the moment `ReceiveMessage` returns it — SQS itself tracks
// that, unlike InMemory's in-process queue, which needs its own
// `in_flight` counter for exactly this. So the backlog-0/in-flight-0 window
// an autoscaler could otherwise mistake for "nothing outstanding" cannot
// open here without any extra bookkeeping.

/// SQS's hard per-call cap on `ReceiveMessage`'s `MaxNumberOfMessages` and on
/// `DeleteMessageBatch`/`ChangeMessageVisibilityBatch`'s entry count.
const SQS_MAX_BATCH: usize = 10;

/// Reject a batch consumer's configured `max_batch_size` outright when it
/// exceeds SQS's hard 10-message cap on `ReceiveMessage` and on
/// `DeleteMessageBatch`/`ChangeMessageVisibilityBatch` — see the module
/// doc's "The 10-message cap" section for why this rejects instead of
/// clamping. Pure and unit-tested directly; called before any AWS call and
/// before the batch buffer's own allocation, mirroring the sequencing
/// guard's (`validate_batch_topic`) fail-fast shape.
fn validate_sqs_batch_size(max_batch_size: usize) -> Result<()> {
    if max_batch_size > SQS_MAX_BATCH {
        return Err(ShoveError::Validation(format!(
            "SQS batch consumer max_batch_size ({max_batch_size}) exceeds SQS's hard \
             {SQS_MAX_BATCH}-message cap on ReceiveMessage and on \
             DeleteMessageBatch/ChangeMessageVisibilityBatch. This crate's default \
             max_batch_size (500) also exceeds it — set \
             `BatchConsumerOptions::with_max_batch_size({SQS_MAX_BATCH})` or less explicitly."
        )));
    }
    Ok(())
}

/// One in-flight SQS batch: `messages`/`handles` are index-parallel — the
/// receipt handle for `messages[i]` is `handles[i]` — kept separate (rather
/// than one `Vec` of a combined struct) because a flush needs to move
/// `messages` into the handler by value while `handles` survives the flush
/// to settle afterward.
///
/// No `cap`/`PREALLOC_CAP` clamp, unlike every other batching backend's
/// buffer: [`validate_sqs_batch_size`] already bounds `max_batch_size` to at
/// most [`SQS_MAX_BATCH`] (10) before this is ever constructed, so sizing the
/// initial allocation to the real cap can never overflow the way an unclamped
/// `usize::MAX` could where the configured size is unbounded.
struct SqsBatch<T: Topic> {
    messages: Vec<(T::Message, MessageMetadata)>,
    handles: Vec<String>,
    /// The received messages, kept for a dead letter's body and attributes.
    originals: Vec<Message>,
}

impl<T: Topic> SqsBatch<T> {
    fn new(max_batch_size: usize) -> Self {
        Self {
            messages: Vec::with_capacity(max_batch_size),
            handles: Vec::with_capacity(max_batch_size),
            originals: Vec::with_capacity(max_batch_size),
        }
    }

    fn len(&self) -> usize {
        self.messages.len()
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    fn push(&mut self, message: T::Message, metadata: MessageMetadata, original: Message) {
        self.messages.push((message, metadata));
        self.handles
            .push(original.receipt_handle().unwrap_or_default().to_string());
        self.originals.push(original);
    }

    /// Drops the messages whose handle is in `stale`; they were redelivered
    /// and will be received again. Returns how many were dropped.
    fn drop_handles(&mut self, stale: &[String]) -> usize {
        let before = self.handles.len();
        let kept = std::mem::take(&mut self.messages)
            .into_iter()
            .zip(std::mem::take(&mut self.handles))
            .zip(std::mem::take(&mut self.originals))
            .filter(|((_, handle), _)| !stale.contains(handle));
        for ((message, handle), original) in kept {
            self.messages.push(message);
            self.handles.push(handle);
            self.originals.push(original);
        }
        before.saturating_sub(self.handles.len())
    }

    /// Take the batch for a flush, leaving an empty one without capacity — a
    /// fresh batch is small and short-lived enough that re-growing to at most
    /// 10 entries costs nothing worth avoiding a second allocation for.
    fn take(&mut self) -> Self {
        std::mem::replace(self, Self::new(0))
    }
}

/// Fields [`flush_sqs_batch`] needs that do not change across flushes —
/// split out so the flush function's signature does not grow every time a
/// new one is needed, mirroring Kafka's `BatchFlushCtx` and InMemory's
/// `InMemoryFlushCtx`.
struct SqsBatchFlushCtx<'a> {
    sqs: &'a aws_sdk_sqs::Client,
    queue_url: &'a str,
    dlq_url: Option<&'a str>,
    topology: &'static QueueTopology,
    topic: &'a str,
    group: Option<&'a str>,
    shutdown: &'a CancellationToken,
    handler_timeout: Option<Duration>,
    handler_timeout_outcome: Option<Outcome>,
    heartbeat: Option<Heartbeat>,
}

/// Extends `handles` every heartbeat period for as long as it is polled.
async fn beat_forever(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    heartbeat: Heartbeat,
    handles: &[String],
) -> std::convert::Infallible {
    let mut ticker = beat_interval(heartbeat);
    let mut cursor = 0;
    loop {
        ticker.tick().await;
        let stale = extend_held(sqs, queue_url, heartbeat, handles, &mut cursor).await;
        if !stale.is_empty() {
            warn!(
                queue_url,
                stale = stale.len(),
                "batch messages were redelivered while the handler runs"
            );
        }
    }
}

/// Hands the buffered batch to the handler and settles the single returned
/// [`Outcome`] via the shared [`settle_batch_outcome`] classifier. See the
/// module doc's "`Redeliver`" and "`DeadLetter`" sections for the mechanics
/// each arm below performs.
async fn flush_sqs_batch<T, H>(
    flush: &SqsBatchFlushCtx<'_>,
    handler: &H,
    ctx: &H::Context,
    batch: &mut SqsBatch<T>,
    redelivery_backoff: &mut Backoff,
) where
    T: Topic,
    H: BatchMessageHandler<T>,
{
    if batch.is_empty() {
        return;
    }
    if let Some(heartbeat) = flush.heartbeat {
        let stale = extend_held(
            flush.sqs,
            flush.queue_url,
            heartbeat,
            &batch.handles,
            &mut 0,
        )
        .await;
        if !stale.is_empty() {
            let dropped = batch.drop_handles(&stale);
            warn!(
                queue_url = flush.queue_url,
                dropped, "batch messages were redelivered before the flush, dropping them"
            );
            if batch.is_empty() {
                return;
            }
        }
    }
    let batch_size = batch.len();
    let SqsBatch {
        messages,
        handles,
        originals,
    } = batch.take();

    let run = invoke_batch_handler(
        || handler.handle_batch(messages, ctx),
        flush.handler_timeout,
        flush.handler_timeout_outcome.clone(),
        flush.topic,
        flush.group,
        batch_size as u64,
    );
    let outcome = match flush.heartbeat {
        None => run.await,
        Some(heartbeat) => {
            let beat = beat_forever(flush.sqs, flush.queue_url, heartbeat, &handles);
            tokio::select! {
                outcome = run => outcome,
                never = beat => match never {},
            }
        }
    };

    match settle_batch_outcome(&outcome) {
        BatchSettlement::Commit => {
            router::route_ack_batch(flush.sqs, flush.queue_url, handles).await;
            // This flush retired cleanly, so the next `DeadLetter`/`Redeliver`
            // starts escalating from the beginning again.
            *redelivery_backoff = batch_redelivery_backoff();
        }
        BatchSettlement::DeadLetter => {
            let retired = router::route_reject_batch(
                flush.sqs,
                flush.queue_url,
                flush.dlq_url,
                &originals,
                flush.topology,
                flush.group,
                metrics::FailReason::Rejected,
            )
            .await;
            if retired {
                *redelivery_backoff = batch_redelivery_backoff();
                return;
            }
            // Not reset: the batch, or part of it, is back on the queue, and an
            // always-Reject handler must escalate 1s -> 30s instead of spinning
            // receives at full API rate. See the module doc's "`DeadLetter`".
            let delay = next_redelivery_delay(redelivery_backoff);
            tracing::warn!(
                queue = flush.topology.queue(),
                batch_size,
                ?outcome,
                delay_ms = delay.as_millis() as u64,
                "rejected batch is back on the queue, pacing this consumer's re-receive"
            );
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                () = flush.shutdown.cancelled() => {}
            }
        }
        BatchSettlement::Redeliver => {
            // A shutdown-time Retry/Defer must not strand the batch invisible
            // for the escalated delay: release it NOW, exactly like the
            // single-message drain's `route_requeue` on shutdown.
            let delay = if flush.shutdown.is_cancelled() {
                Duration::ZERO
            } else {
                next_redelivery_delay(redelivery_backoff)
            };
            tracing::warn!(
                queue = flush.topology.queue(),
                batch_size,
                ?outcome,
                delay_ms = delay.as_millis() as u64,
                "batch handler returned a non-Ack outcome, redelivering the whole batch"
            );
            // Requeue (the visibility-change call itself) IS the point of no
            // return: after it, the batch lives broker-side with its delay,
            // so aborting this task mid-sleep strands nothing — the same
            // requeue-before-sleep invariant InMemory's `Redeliver` arm
            // documents.
            router::route_requeue_batch(flush.sqs, flush.queue_url, &handles, delay).await;
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                () = flush.shutdown.cancelled() => {}
            }
        }
    }
}

/// Extends the accumulated batch's handles and schedules the next extension.
/// A handle SQS reports as redelivered drops its message from the batch.
async fn extend_accumulating<T: Topic>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    heartbeat: Heartbeat,
    batch: &mut SqsBatch<T>,
    deadline: &mut Option<tokio::time::Instant>,
    next_extension: &mut Option<tokio::time::Instant>,
) {
    let stale = extend_held(sqs, queue_url, heartbeat, &batch.handles, &mut 0).await;
    if !stale.is_empty() {
        let dropped = batch.drop_handles(&stale);
        warn!(
            queue_url,
            dropped,
            "batch messages were redelivered before their visibility was extended, dropping them"
        );
        if batch.is_empty() {
            *deadline = None;
        }
    }
    *next_extension = if batch.is_empty() {
        None
    } else {
        tokio::time::Instant::now().checked_add(heartbeat.period)
    };
}

/// The accumulation loop: poll-shaped, not select-shaped — see the module
/// doc's opening section for why. Runs one attempt; [`SqsConsumer::run_batch_with_inner`]
/// wraps this in [`run_with_reconnect`] the same way
/// [`SqsConsumer::run_with_inner`] wraps [`consume_loop_concurrent`], so a
/// transient error here restarts with a fresh, empty batch rather than
/// resuming a partial one — any handles already buffered when the error
/// happened are made visible immediately (see the `ReceiveMessage`-error arm
/// below) rather than carried across the reconnect.
#[allow(clippy::too_many_arguments)]
async fn run_batch_loop<T, H>(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    topology: &'static QueueTopology,
    handler: &Arc<H>,
    ctx: &Arc<H::Context>,
    options: &BatchConsumerOptionsInner,
    heartbeat: Option<Heartbeat>,
) -> Result<()>
where
    T: NotSequenced,
    H: BatchMessageHandler<T>,
{
    let topic: Arc<str> = Arc::from(topology.queue());
    let group: Option<Arc<str>> = options.consumer_group.as_deref().map(Arc::from);
    // Validated `<= SQS_MAX_BATCH` by `validate_sqs_batch_size` before this
    // loop is ever entered (see `run_batch_with_inner`), and
    // `BatchConsumerOptions::with_max_batch_size` asserts `n > 0` at the
    // builder, so `max_batch_size` is already in `1..=SQS_MAX_BATCH` here.
    let max_batch_size = options.max_batch_size;
    let max_batch_age = options.max_batch_age;
    let max_message_size = options.max_message_size;
    let handler_timeout = options.handler_timeout;
    let handler_timeout_outcome = options.handler_timeout_outcome.clone();

    let flush_ctx = SqsBatchFlushCtx {
        sqs,
        queue_url,
        dlq_url,
        topology,
        topic: &topic,
        group: group.as_deref(),
        shutdown: &options.shutdown,
        handler_timeout,
        handler_timeout_outcome,
        heartbeat,
    };

    let mut batch: SqsBatch<T> = SqsBatch::new(max_batch_size);
    let mut deadline: Option<tokio::time::Instant> = None;
    let mut next_extension: Option<tokio::time::Instant> = None;
    let mut redelivery_backoff = batch_redelivery_backoff();

    tracing::info!(
        queue_url,
        max_batch_size,
        ?max_batch_age,
        "SQS batch consumer started"
    );

    loop {
        if batch.len() >= max_batch_size {
            flush_sqs_batch(
                &flush_ctx,
                handler.as_ref(),
                ctx.as_ref(),
                &mut batch,
                &mut redelivery_backoff,
            )
            .await;
            deadline = None;
            next_extension = None;
            continue;
        }

        if let Some(d) = deadline
            && tokio::time::Instant::now() >= d
        {
            flush_sqs_batch(
                &flush_ctx,
                handler.as_ref(),
                ctx.as_ref(),
                &mut batch,
                &mut redelivery_backoff,
            )
            .await;
            deadline = None;
            next_extension = None;
            continue;
        }

        if options.shutdown.is_cancelled() {
            if !batch.is_empty() {
                flush_sqs_batch(
                    &flush_ctx,
                    handler.as_ref(),
                    ctx.as_ref(),
                    &mut batch,
                    &mut redelivery_backoff,
                )
                .await;
            }
            debug!(
                queue_url,
                "shutdown signal received, SQS batch consumer stopped"
            );
            return Ok(());
        }

        if let (Some(heartbeat), Some(due)) = (heartbeat, next_extension)
            && tokio::time::Instant::now() >= due
        {
            extend_accumulating(
                sqs,
                queue_url,
                heartbeat,
                &mut batch,
                &mut deadline,
                &mut next_extension,
            )
            .await;
        }

        // Headroom is always > 0 here: the size-trigger check above already
        // returned/continued when `batch.len() >= max_batch_size`.
        let headroom = i32::try_from(max_batch_size.saturating_sub(batch.len()))
            .map_err(|e| ShoveError::Validation(format!("batch headroom out of range: {e}")))?;

        // Same short-poll + client-side backoff rationale as
        // `consume_loop_concurrent` (see its own comment): a server-side long
        // poll would hold an open connection on LocalStack's serial request
        // handling for the full wait duration, stacking up across consumers.
        let mut receive = std::pin::pin!(
            sqs.receive_message()
                .queue_url(queue_url)
                .wait_time_seconds(0)
                .max_number_of_messages(headroom)
                .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
                .message_attribute_names("All")
                .send()
        );
        // A slow receive (network latency, SDK retry backoff) must not hold
        // the accumulated batch past its visibility: extend when the timer
        // wins and keep polling the same, uncancelled receive.
        let receive_result = loop {
            let due = heartbeat.and(next_extension);
            let beat = async move {
                match due {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                result = &mut receive => break result,
                () = beat => {
                    if let Some(heartbeat) = heartbeat {
                        extend_accumulating(
                            sqs,
                            queue_url,
                            heartbeat,
                            &mut batch,
                            &mut deadline,
                            &mut next_extension,
                        )
                        .await;
                    }
                }
            }
        };

        let msgs = match receive_result {
            Ok(output) => output.messages.unwrap_or_default(),
            Err(e) => {
                metrics::record_backend_error(
                    metrics::BackendLabel::SnsSqs,
                    metrics::BackendErrorKind::Consume,
                );
                // Buffered handles did nothing wrong — they are released to
                // be visible NOW, never the escalated redelivery backoff
                // delay, so a transient receive error does not additionally
                // delay messages that were already safely buffered.
                if !batch.handles.is_empty() {
                    router::route_requeue_batch(sqs, queue_url, &batch.handles, Duration::ZERO)
                        .await;
                }
                return Err(map_sqs_error(
                    &format!("SQS ReceiveMessage failed on {queue_url}"),
                    e,
                ));
            }
        };

        if msgs.is_empty() {
            let now = tokio::time::Instant::now();
            let mut sleep_for = Duration::from_millis(500);
            for due in [deadline, next_extension].into_iter().flatten() {
                sleep_for = sleep_for.min(due.saturating_duration_since(now));
            }
            if !sleep_for.is_zero() {
                tokio::select! {
                    biased;
                    _ = options.shutdown.cancelled() => {}
                    _ = tokio::time::sleep(sleep_for) => {}
                }
            }
            continue;
        }

        for msg in msgs {
            let receipt_handle = msg.receipt_handle().unwrap_or_default().to_string();
            let body = extract_payload(msg.body().unwrap_or_default());

            metrics::record_message_size(&topic, group.as_deref(), body.len());

            // Pre-handler drop: settles immediately via the single-message
            // `route_dead_letter`, outside the batch — see the module doc's
            // "Pre-handler drops" section for why this does not park until
            // the flush the way the parking backends do.
            if let Err(e) = validate_message_size(body.len(), max_message_size) {
                if dlq_url.is_none() {
                    warn!(error = %e, queue_url, "rejecting oversized message (pre-handler drop)");
                }
                router::route_dead_letter(
                    sqs,
                    queue_url,
                    dlq_url,
                    &receipt_handle,
                    &msg,
                    topology,
                    group.as_deref(),
                    metrics::FailReason::Oversize,
                    &e.to_string(),
                )
                .await;
                continue;
            }

            let message: T::Message = match <T::Codec as crate::Codec<T::Message>>::decode(
                body.as_bytes(),
            ) {
                Ok(m) => m,
                Err(err) => {
                    if dlq_url.is_none() {
                        error!(error = %err, queue_url, "failed to deserialize SQS message, rejecting (pre-handler drop)");
                    }
                    router::route_dead_letter(
                        sqs,
                        queue_url,
                        dlq_url,
                        &receipt_handle,
                        &msg,
                        topology,
                        group.as_deref(),
                        metrics::FailReason::Deserialize,
                        &err.to_string(),
                    )
                    .await;
                    continue;
                }
            };

            let metadata = extract_metadata(&msg, router::get_retry_count(&msg));
            if batch.is_empty() {
                deadline = batch_deadline(tokio::time::Instant::now(), max_batch_age);
                next_extension =
                    heartbeat.and_then(|h| tokio::time::Instant::now().checked_add(h.period));
            }
            batch.push(message, metadata, msg);
        }
    }
}

// ---------------------------------------------------------------------------
// Consumer trait implementation
// ---------------------------------------------------------------------------

impl SqsConsumer {
    pub fn run<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: crate::ConsumerOptions<Sqs>,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        self.run_with_inner::<T, H>(handler, ctx, options.into_inner())
    }

    pub(crate) fn run_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptions,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        let client = self.client.clone();
        let queue_registry = self.queue_registry.clone();
        async move {
            let topology = T::topology();
            refuse_external(topology)?;
            let consumer = SqsConsumer::new(client, queue_registry);
            let queue_url = consumer.resolve_queue_url(topology.queue()).await?;
            let dlq_url = consumer.resolve_dlq_url(topology).await?;
            let handler = Arc::new(handler);
            let ctx = Arc::new(ctx);
            let sqs = consumer.client.sqs().clone();

            run_with_reconnect(
                &options.shutdown,
                topology.queue(),
                options.max_reconnect_attempts,
                || {
                    consume_loop_concurrent::<T, H>(
                        &sqs,
                        &queue_url,
                        dlq_url.as_deref(),
                        topology,
                        &handler,
                        &ctx,
                        &options,
                    )
                },
            )
            .await
        }
    }

    pub fn run_fifo<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: crate::ConsumerOptions<Sqs>,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        self.run_fifo_with_inner::<T, H>(handler, ctx, options.into_inner())
    }

    pub async fn run_fifo_until_timeout<T, H, S>(
        &self,
        handler: H,
        ctx: H::Context,
        options: crate::ConsumerOptions<Sqs>,
        signal: S,
        drain_timeout: Duration,
    ) -> SupervisorOutcome
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
        S: Future<Output = ()> + Send + 'static,
    {
        self.run_fifo_until_timeout_with_inner::<T, H, S>(
            handler,
            ctx,
            options.into_inner(),
            signal,
            drain_timeout,
        )
        .await
    }

    pub(crate) async fn run_fifo_until_timeout_with_inner<T, H, S>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptions,
        signal: S,
        drain_timeout: Duration,
    ) -> SupervisorOutcome
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
        S: Future<Output = ()> + Send + 'static,
    {
        let shutdown = options.shutdown.clone();
        let handles = match self.spawn_fifo_shards::<T, H>(handler, ctx, options).await {
            Ok(h) => h,
            Err(e) => {
                error!(error = %e, "run_fifo_until_timeout: shard spawn failed");
                return SupervisorOutcome {
                    errors: 1,
                    panics: 0,
                    timed_out: false,
                };
            }
        };
        drive_fifo_until_timeout(handles, shutdown, signal, drain_timeout).await
    }

    pub(crate) async fn run_fifo_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptions,
    ) -> Result<()>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        let handles = self
            .spawn_fifo_shards::<T, H>(handler, ctx, options)
            .await?;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => error!("SQS sequenced shard task failed: {e}"),
                Err(e) => error!("SQS sequenced shard task panicked: {e}"),
            }
        }
        Ok(())
    }

    pub(crate) async fn spawn_fifo_shards<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptions,
    ) -> Result<Vec<tokio::task::JoinHandle<Result<()>>>>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        let topology = T::topology();
        refuse_external(topology)?;
        let seq = topology
            .sequencing()
            .ok_or_else(|| ShoveError::Topology("run_fifo requires a sequenced topic".into()))?;

        let handler = Arc::new(handler);
        let ctx = Arc::new(ctx);
        let consumer = SqsConsumer::new(self.client.clone(), self.queue_registry.clone());
        let on_failure = seq.on_failure();
        let mut handles = Vec::new();

        let sqs = consumer.client.sqs().clone();
        let mut shards = Vec::new();
        for i in 0..seq.routing_shards() {
            let shard_queue_name = format!("{}-seq-{i}", topology.queue());
            let shard_queue_url = consumer.resolve_queue_url(&shard_queue_name).await?;
            let heartbeat = read_heartbeat(&sqs, &shard_queue_url).await?;
            shards.push((shard_queue_name, shard_queue_url, heartbeat));
        }

        for (shard_queue_name, shard_queue_url, heartbeat) in shards {
            let sqs = sqs.clone();
            let h = handler.clone();
            let c = ctx.clone();
            let opts = options.clone();

            handles.push(tokio::spawn(async move {
                run_sequenced_shard::<T, H>(
                    &sqs,
                    &shard_queue_url,
                    &shard_queue_name,
                    topology,
                    &h,
                    &c,
                    &opts,
                    on_failure,
                    heartbeat,
                )
                .await
            }));
        }

        Ok(handles)
    }

    pub fn run_dlq<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        let client = self.client.clone();
        let queue_registry = self.queue_registry.clone();
        async move {
            let topology = T::topology();
            refuse_external(topology)?;
            let dlq = topology.dlq().ok_or_else(|| {
                ShoveError::Topology(format!(
                    "topic '{}' has no DLQ configured",
                    topology.queue()
                ))
            })?;
            let consumer = SqsConsumer::new(client, queue_registry);
            let queue_url = consumer.resolve_queue_url(dlq).await?;
            let handler = Arc::new(handler);
            let ctx = Arc::new(ctx);
            let sqs = consumer.client.sqs().clone();
            let shutdown = consumer.client.shutdown_token();

            run_with_reconnect(&shutdown, dlq, None, || {
                consume_dlq_loop::<T, H>(
                    &sqs,
                    &queue_url,
                    topology.queue(),
                    &handler,
                    &ctx,
                    &shutdown,
                )
            })
            .await
        }
    }

    /// [`BatchConsumerImpl::run_batch`](crate::backend::BatchConsumerImpl) for
    /// SQS. See the "Batch consumption" module doc above [`run_batch_loop`]
    /// for the loop's full contract (the 10-message cap, amortisation bound,
    /// visibility timing, redelivery/reject mechanics).
    pub(crate) fn run_batch_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: BatchConsumerOptionsInner,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: NotSequenced,
        H: BatchMessageHandler<T>,
    {
        let client = self.client.clone();
        let queue_registry = self.queue_registry.clone();
        async move {
            // Before any AWS call and before `SqsBatch`'s own allocation —
            // mirrors the sequencing guard's fail-fast shape.
            validate_sqs_batch_size(options.max_batch_size)?;

            let topology = T::topology();
            refuse_external(topology)?;
            let consumer = SqsConsumer::new(client, queue_registry);
            let queue_url = consumer.resolve_queue_url(topology.queue()).await?;
            let dlq_url = consumer.resolve_dlq_url(topology).await?;
            let handler = Arc::new(handler);
            let ctx = Arc::new(ctx);
            let sqs = consumer.client.sqs().clone();
            let heartbeat = read_heartbeat(&sqs, &queue_url).await?;

            run_with_reconnect(
                &options.shutdown,
                topology.queue(),
                options.max_reconnect_attempts,
                || {
                    run_batch_loop::<T, H>(
                        &sqs,
                        &queue_url,
                        dlq_url.as_deref(),
                        topology,
                        &handler,
                        &ctx,
                        &options,
                        heartbeat,
                    )
                },
            )
            .await
        }
    }
}

/// `checked_add` because `with_max_batch_age` bounds its argument below only;
/// an age the clock cannot represent leaves the deadline unarmed, so the size
/// trigger alone bounds the batch.
fn batch_deadline(
    now: tokio::time::Instant,
    max_batch_age: Duration,
) -> Option<tokio::time::Instant> {
    now.checked_add(max_batch_age)
}

#[cfg(test)]
mod batch_deadline_tests {
    use super::*;

    #[tokio::test]
    async fn unrepresentable_age_leaves_the_deadline_unarmed() {
        assert_eq!(
            batch_deadline(tokio::time::Instant::now(), Duration::MAX),
            None
        );
    }

    #[tokio::test]
    async fn ordinary_age_arms_the_deadline() {
        let now = tokio::time::Instant::now();
        assert_eq!(
            batch_deadline(now, Duration::from_millis(250)),
            Some(now + Duration::from_millis(250))
        );
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn approximate_receive_count_is_read_from_system_attributes() {
        let msg = Message::builder()
            .body("{}")
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "4")
            .build();
        assert_eq!(approximate_receive_count(&msg), Some(4));
    }

    #[test]
    fn approximate_receive_count_is_none_when_sqs_omits_it() {
        let msg = Message::builder().body("{}").build();
        assert_eq!(approximate_receive_count(&msg), None);
    }

    #[test]
    fn approximate_receive_count_is_none_when_unparseable() {
        let msg = Message::builder()
            .body("{}")
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "many")
            .build();
        assert_eq!(approximate_receive_count(&msg), None);
    }
}

#[cfg(test)]
mod batch_cap_tests {
    use super::*;
    use crate::consumer::DEFAULT_MAX_BATCH_SIZE;

    #[test]
    fn one_is_ok() {
        assert!(validate_sqs_batch_size(1).is_ok());
    }

    #[test]
    fn ten_is_ok() {
        assert!(validate_sqs_batch_size(10).is_ok());
    }

    #[test]
    fn eleven_is_rejected() {
        let err = validate_sqs_batch_size(11).expect_err("11 exceeds the SQS cap");
        assert!(matches!(err, ShoveError::Validation(_)));
    }

    #[test]
    fn usize_max_is_rejected() {
        let err = validate_sqs_batch_size(usize::MAX).expect_err("usize::MAX exceeds the cap");
        assert!(matches!(err, ShoveError::Validation(_)));
    }

    /// The crate-wide default (`DEFAULT_MAX_BATCH_SIZE = 500`) is itself
    /// over the cap — the decisive fact behind rejecting instead of
    /// clamping (see the module doc's cap-rule rationale): a caller who
    /// never touches `with_max_batch_size` would otherwise silently get a
    /// 10-message consumer.
    #[test]
    fn the_crate_default_exceeds_the_cap() {
        let err = validate_sqs_batch_size(DEFAULT_MAX_BATCH_SIZE)
            .expect_err("the crate default of 500 exceeds the SQS cap of 10");
        assert!(matches!(err, ShoveError::Validation(_)));
    }

    #[test]
    fn error_text_names_both_aws_apis_and_the_cap() {
        let err = validate_sqs_batch_size(11).expect_err("11 exceeds the cap");
        let ShoveError::Validation(msg) = err else {
            panic!("expected ShoveError::Validation, got {err:?}");
        };
        assert!(msg.contains("ReceiveMessage"), "message: {msg}");
        assert!(msg.contains("DeleteMessageBatch"), "message: {msg}");
        assert!(msg.contains("10"), "message: {msg}");
        assert!(msg.contains("500"), "message: {msg}");
    }
}

/// The consume-side refusal of an external topology, which closes the gap a
/// queue-URL registry keyed by queue name alone leaves open: a managed
/// topology with the same queue name fills the registry, and an external one
/// would then reach the router.
#[cfg(test)]
mod external_refusal_tests {
    use std::sync::OnceLock;

    use super::*;
    use crate::{JsonCodec, TopologyBuilder};

    struct InfraOrders;
    impl Topic for InfraOrders {
        type Message = String;
        type Codec = JsonCodec;
        fn topology() -> &'static QueueTopology {
            static T: OnceLock<QueueTopology> = OnceLock::new();
            T.get_or_init(|| {
                TopologyBuilder::new("infra-orders")
                    .external()
                    .dlq()
                    .build()
            })
        }
    }

    struct Noop;
    impl MessageHandler<InfraOrders> for Noop {
        type Context = ();
        async fn handle(&self, _: String, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    fn expect_external_refusal(err: ShoveError, entry_point: &str) {
        let ShoveError::Topology(msg) = err else {
            panic!("{entry_point}: expected ShoveError::Topology, got {err:?}");
        };
        assert!(
            msg.contains("infra-orders")
                && msg.contains("external()")
                && msg.contains("AWS SNS/SQS")
                && msg.contains("visibility timeout"),
            "{entry_point}: {msg}"
        );
    }

    /// With the URL registered, as a same-name managed topology would leave
    /// it, the direct and DLQ paths still refuse before any request. The
    /// mock client reaches no endpoint, so a run that passed the guard would
    /// surface as a transport error instead of `Topology`.
    #[tokio::test]
    async fn consume_entry_points_refuse_an_external_topology_before_any_request() {
        let registry = Arc::new(QueueRegistry::new());
        for queue in ["infra-orders", "infra-orders-dlq"] {
            registry
                .insert(
                    queue.to_string(),
                    format!("https://sqs.us-east-1.amazonaws.com/123/{queue}"),
                )
                .await;
        }
        let consumer = SqsConsumer::new(SnsClient::mock(), registry);

        let err = tokio::time::timeout(
            Duration::from_secs(5),
            consumer.run::<InfraOrders, _>(Noop, (), crate::ConsumerOptions::<Sqs>::new()),
        )
        .await
        .expect("the refusal is synchronous")
        .expect_err("external() must be refused on the SQS direct path");
        expect_external_refusal(err, "SqsConsumer::run");

        let err = tokio::time::timeout(
            Duration::from_secs(5),
            consumer.run_dlq::<InfraOrders, _>(Noop, ()),
        )
        .await
        .expect("the refusal is synchronous")
        .expect_err("external() must be refused on the SQS DLQ drain");
        expect_external_refusal(err, "SqsConsumer::run_dlq");
    }
}

#[cfg(test)]
mod receive_request_size_tests {
    use super::receive_request_size;

    #[test]
    fn no_free_slot_requests_nothing() {
        assert_eq!(receive_request_size(10, 4, 4), None);
        assert_eq!(receive_request_size(10, 1, 1), None);
    }

    #[test]
    fn caps_at_free_slots() {
        assert_eq!(receive_request_size(10, 0, 1), Some(1));
        assert_eq!(receive_request_size(10, 1, 4), Some(3));
        assert_eq!(receive_request_size(10, 0, 4), Some(4));
    }

    #[test]
    fn caps_at_configured_batch() {
        assert_eq!(receive_request_size(3, 0, 8), Some(3));
    }

    #[test]
    fn caps_at_the_sqs_limit() {
        assert_eq!(receive_request_size(10, 0, 50), Some(10));
        assert_eq!(receive_request_size(25, 0, 50), Some(10));
    }

    #[test]
    fn saturates_at_the_edges() {
        assert_eq!(receive_request_size(10, 5, 4), None);
        assert_eq!(receive_request_size(10, usize::MAX, 0), None);
        assert_eq!(receive_request_size(usize::MAX, 0, usize::MAX), Some(10));
        assert_eq!(receive_request_size(0, 0, 4), None);
    }
}

#[cfg(test)]
mod in_flight_tests {
    use super::*;

    fn entry(id: &str) -> PendingMessage {
        PendingMessage {
            receipt_handle: id.to_string(),
            msg: Arc::new(Message::builder().build()),
            retry_count: 0,
        }
    }

    #[tokio::test]
    async fn completions_arrive_in_finish_order_and_free_slots_on_take() {
        let mut in_flight = InFlight::with_capacity(3);
        let (release, gate) = oneshot::channel::<()>();
        in_flight.spawn(
            async move {
                let _ = gate.await;
                Outcome::Ack
            },
            entry("slow"),
        );
        in_flight.spawn(async { Outcome::Retry }, entry("fast-retry"));
        in_flight.spawn(async { Outcome::Ack }, entry("fast-ack"));
        assert_eq!(in_flight.len(), 3);

        let mut settled = Vec::new();
        for _ in 0..2 {
            let Some((done, outcome)) = in_flight.next().await else {
                panic!("a fast handler should complete");
            };
            settled.push((done.receipt_handle, format!("{outcome:?}")));
        }
        settled.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            settled,
            vec![
                ("fast-ack".to_string(), "Ack".to_string()),
                ("fast-retry".to_string(), "Retry".to_string())
            ]
        );
        assert_eq!(in_flight.len(), 1);
        assert!(in_flight.try_next().is_none());

        let _ = release.send(());
        let Some((done, outcome)) = in_flight.next().await else {
            panic!("the released handler should complete");
        };
        assert_eq!(done.receipt_handle, "slow");
        assert!(matches!(outcome, Outcome::Ack));
        assert_eq!(in_flight.len(), 0);
        assert!(in_flight.next().await.is_none());
    }

    #[tokio::test]
    async fn a_panicking_handler_task_settles_as_retry() {
        let mut in_flight = InFlight::with_capacity(2);
        in_flight.spawn(async { Outcome::Ack }, entry("ok"));
        in_flight.spawn(
            async {
                if true {
                    panic!("handler task panic");
                }
                Outcome::Ack
            },
            entry("boom"),
        );

        let mut settled = Vec::new();
        while let Some((done, outcome)) = in_flight.next().await {
            settled.push((done.receipt_handle, format!("{outcome:?}")));
        }
        settled.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            settled,
            vec![
                ("boom".to_string(), "Retry".to_string()),
                ("ok".to_string(), "Ack".to_string())
            ]
        );
        assert_eq!(in_flight.len(), 0);
    }

    #[allow(clippy::absolute_paths)]
    #[tokio::test]
    async fn drain_settles_completed_running_and_buffered_work() {
        use crate::{TopologyBuilder, topology::QueueTopology};
        use std::sync::OnceLock;

        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        let topology = TOPOLOGY.get_or_init(|| TopologyBuilder::new("drain-test").build());

        // Every request fails fast; the routing functions log and carry on.
        let sqs = aws_sdk_sqs::Client::from_conf(
            aws_sdk_sqs::config::Config::builder()
                .behavior_version(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new("us-east-1"))
                .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                    "k", "s", None, None, "test",
                ))
                .endpoint_url("http://127.0.0.1:1")
                .retry_config(aws_config::retry::RetryConfig::disabled())
                .build(),
        );
        let options = crate::ConsumerOptions::<crate::Sqs>::new().into_inner();

        let mut in_flight = InFlight::with_capacity(4);
        in_flight.spawn(async { Outcome::Ack }, entry("done"));
        in_flight.spawn(
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Outcome::Retry
            },
            entry("running"),
        );
        in_flight.spawn(
            async {
                if true {
                    panic!("handler task panic");
                }
                Outcome::Ack
            },
            entry("boom"),
        );
        let mut local_buffer =
            VecDeque::from([Message::builder().receipt_handle("buffered").build()]);
        let mut pending_acks = vec!["earlier".to_string()];

        drain_and_settle(
            &sqs,
            "http://127.0.0.1:1/q",
            None,
            topology,
            None,
            &options,
            &mut in_flight,
            &mut local_buffer,
            &mut pending_acks,
        )
        .await;

        assert_eq!(in_flight.len(), 0);
        assert!(local_buffer.is_empty());
        assert!(pending_acks.is_empty());
    }

    #[tokio::test]
    async fn take_remaining_returns_only_unfinished_entries() {
        let mut in_flight = InFlight::with_capacity(2);
        in_flight.spawn(std::future::pending::<Outcome>(), entry("stuck"));
        in_flight.spawn(async { Outcome::Ack }, entry("done"));
        let Some((done, _)) = in_flight.next().await else {
            panic!("the finished handler should complete");
        };
        assert_eq!(done.receipt_handle, "done");

        let remaining = in_flight.take_remaining();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].receipt_handle, "stuck");
        assert_eq!(in_flight.len(), 0);
    }
}

#[cfg(test)]
mod key_identity_tests {
    use super::*;

    fn msg(id: Option<&str>, handle: &str) -> Message {
        let mut b = Message::builder().receipt_handle(handle);
        if let Some(id) = id {
            b = b.message_id(id);
        }
        b.build()
    }

    #[test]
    fn awaited_retry_matches_only_the_recorded_message_id() {
        assert!(is_awaited_retry("a", "a"));
        assert!(!is_awaited_retry("a", "b"));
    }

    fn counted(id: Option<&str>, count: &str) -> Message {
        let mut b = Message::builder()
            .receipt_handle("h")
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, count);
        if let Some(id) = id {
            b = b.message_id(id);
        }
        b.build()
    }

    #[test]
    fn delivery_is_usable_with_a_receive_count_and_an_id() {
        let m = counted(Some("m1"), "3");
        assert_eq!(classify_sequenced_delivery(&m), Ok((2, "m1".to_string())));
    }

    #[test]
    fn delivery_without_a_message_id_is_unusable() {
        let m = counted(None, "3");
        assert_eq!(
            classify_sequenced_delivery(&m),
            Err(UnusableDelivery::MessageId)
        );
    }

    #[test]
    fn delivery_without_a_receive_count_is_unusable() {
        assert_eq!(
            classify_sequenced_delivery(&msg(Some("m1"), "h")),
            Err(UnusableDelivery::ReceiveCount)
        );
        let zero = counted(Some("m1"), "0");
        assert_eq!(
            classify_sequenced_delivery(&zero),
            Err(UnusableDelivery::ReceiveCount)
        );
    }

    #[test]
    fn redelivered_buffered_message_replaces_the_entry_in_place() {
        let mut buf: VecDeque<Message> =
            VecDeque::from([msg(Some("m1"), "old1"), msg(Some("m2"), "old2")]);
        assert!(
            buffer_or_replace(
                &mut buf,
                "m1",
                msg(Some("m1"), "new1"),
                &mut visibility::HeldCounts::default(),
                1,
            )
            .is_none()
        );
        let handles: Vec<_> = buf.iter().map(|m| m.receipt_handle()).collect();
        assert_eq!(handles, [Some("new1"), Some("old2")]);
    }

    #[test]
    fn a_redelivered_buffered_message_keeps_the_receive_count_it_was_buffered_with() {
        let mut buf: VecDeque<Message> = VecDeque::from([counted(Some("m1"), "2")]);
        let fresh = counted(Some("m1"), "5");
        assert!(
            buffer_or_replace(
                &mut buf,
                "m1",
                fresh,
                &mut visibility::HeldCounts::default(),
                1,
            )
            .is_none()
        );
        assert_eq!(buf.front().and_then(approximate_receive_count), Some(2));
        assert_eq!(
            buf.front()
                .and_then(|m| classify_sequenced_delivery(m).ok()),
            Some((1, "m1".to_string()))
        );
    }

    #[tokio::test]
    async fn an_overdue_beat_stops_settling_completions_while_messages_are_held() {
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        for key in ["a", "b", "c"] {
            let _ = tx.send(key.to_string());
        }
        let overdue = BeatClock::new(Duration::ZERO);
        assert_eq!(next_completion(&mut rx, Some(&overdue), true), None);
        assert_eq!(rx.len(), 3, "completions stay queued for after the beat");
        assert_eq!(
            next_completion(&mut rx, Some(&overdue), false).as_deref(),
            Some("a"),
            "nothing held, nothing to extend"
        );
        let later = BeatClock::new(Duration::from_secs(60));
        assert_eq!(
            next_completion(&mut rx, Some(&later), true).as_deref(),
            Some("b")
        );
        assert_eq!(next_completion(&mut rx, None, true).as_deref(), Some("c"));
    }

    fn held(id: &str, handle: &str, count: &str) -> Message {
        Message::builder()
            .message_id(id)
            .receipt_handle(handle)
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, count)
            .build()
    }

    #[test]
    fn an_evicted_message_keeps_its_receive_count_when_received_again() {
        let mut counts = visibility::HeldCounts::default();
        let mut pending = HashMap::from([(
            "k".to_string(),
            VecDeque::from([held("m1", "h1", "1"), held("m2", "h2", "1")]),
        )]);
        let released = visibility::drop_stale(&mut pending, &["h1".to_string()], &mut counts);
        assert_eq!(released, ["h2"]);

        let max_retries = 1;
        for (id, inflated) in [("m1", "3"), ("m2", "2")] {
            let mut again = held(id, "fresh", inflated);
            assert!(counts.restore(&mut again), "{id} lost its count");
            let retry_count = classify_sequenced_delivery(&again).map(|(r, _)| r);
            assert_eq!(retry_count, Ok(0), "{id} counted its wait as retries");
            assert!(retry_count.is_ok_and(|r| !budget_spent(r, max_retries)));
        }
        let mut unknown = held("m3", "h3", "2");
        assert!(!counts.restore(&mut unknown));
        assert_eq!(classify_sequenced_delivery(&unknown).map(|(r, _)| r), Ok(1));
    }

    fn retry_of(m: &Message) -> Option<u32> {
        classify_sequenced_delivery(m).ok().map(|(r, _)| r)
    }

    #[test]
    fn a_message_released_on_a_reconnect_keeps_its_last_permitted_run() {
        let max_retries = 1;
        let mut counts = visibility::HeldCounts::default();
        // Buffered on its second receive: its last permitted run.
        counts.remember(&[held("m1", "h1", "2")], 1);
        // The loop reconnected; nothing it tracked is held any more.
        counts.trim(|_| false);
        let mut again = held("m1", "fresh", "4");
        assert_eq!(retry_of(&again), Some(3));
        assert!(counts.restore(&mut again), "the reconnect lost its count");
        assert_eq!(retry_of(&again), Some(1));
        assert!(
            retry_of(&again).is_some_and(|r| !budget_spent(r, max_retries)),
            "the wait spent the message's last run"
        );
    }

    #[test]
    fn a_corrected_count_survives_the_messages_real_retries() {
        let mut counts = visibility::HeldCounts::new(1);
        let mut buf: VecDeque<Message> = VecDeque::from([held("m1", "h1", "1")]);
        assert!(buffer_or_replace(&mut buf, "m1", held("m1", "h2", "5"), &mut counts, 1).is_none());
        assert_eq!(buf.front().and_then(retry_of), Some(0));
        // The handler returned Retry; SQS counts on from the inflated count.
        let mut next = held("m1", "h3", "6");
        counts.restore(&mut next);
        assert_eq!(
            retry_of(&next),
            Some(1),
            "the wait counted as retries after a Retry"
        );

        let mut pending =
            HashMap::from([("k".to_string(), VecDeque::from([held("m2", "h4", "1")]))]);
        visibility::drop_stale(&mut pending, &["h4".to_string()], &mut counts);
        for (service, logical) in [("3", 0), ("4", 1), ("5", 2)] {
            let mut again = held("m2", "x", service);
            counts.restore(&mut again);
            assert_eq!(retry_of(&again), Some(logical));
        }

        counts.forget("m2");
        let mut settled = held("m2", "x", "6");
        assert!(!counts.restore(&mut settled));
        assert_eq!(retry_of(&settled), Some(5));
    }

    #[test]
    fn remembered_counts_are_capped_at_the_most_messages_held_oldest_first() {
        let mut counts = visibility::HeldCounts::default();
        counts.remember(&[held("m1", "h1", "1"), held("m2", "h2", "1")], 2);
        counts.remember(&[held("m3", "h3", "1")], 1);
        counts.trim(|_| false);
        let mut m1 = held("m1", "x", "4");
        assert!(!counts.restore(&mut m1), "the oldest entry was not evicted");
        for id in ["m2", "m3"] {
            let mut again = held(id, "x", "4");
            assert!(counts.restore(&mut again));
            assert_eq!(
                visibility::receive_count(&again).map(String::as_str),
                Some("1")
            );
        }
    }

    #[test]
    fn unseen_message_is_handed_back_for_buffering() {
        let mut buf: VecDeque<Message> = VecDeque::from([msg(Some("m1"), "h1")]);
        assert!(
            buffer_or_replace(
                &mut buf,
                "m3",
                msg(Some("m3"), "h3"),
                &mut visibility::HeldCounts::default(),
                1,
            )
            .is_some()
        );
        assert_eq!(buf.len(), 1);
    }
}

#[cfg(test)]
mod held_batch_tests {
    use super::*;
    use crate::JsonCodec;
    use crate::TopologyBuilder;
    use std::sync::OnceLock;

    struct Held;
    impl Topic for Held {
        type Message = String;
        type Codec = JsonCodec;
        fn topology() -> &'static QueueTopology {
            static T: OnceLock<QueueTopology> = OnceLock::new();
            T.get_or_init(|| TopologyBuilder::new("held").build())
        }
    }

    fn meta() -> MessageMetadata {
        extract_metadata(&Message::builder().build(), 0)
    }

    fn received(handle: &str) -> Message {
        Message::builder().receipt_handle(handle).build()
    }

    #[test]
    fn dropping_stale_handles_keeps_messages_and_handles_aligned() {
        let mut batch: SqsBatch<Held> = SqsBatch::new(10);
        for (body, handle) in [("a", "h1"), ("b", "h2"), ("c", "h3")] {
            batch.push(body.to_string(), meta(), received(handle));
        }
        let dropped = batch.drop_handles(&["h2".to_string(), "unknown".to_string()]);
        assert_eq!(dropped, 1);
        let bodies: Vec<_> = batch.messages.iter().map(|(m, _)| m.as_str()).collect();
        assert_eq!(bodies, ["a", "c"]);
        assert_eq!(batch.handles, ["h1", "h3"]);
        let originals: Vec<_> = batch
            .originals
            .iter()
            .map(|m| m.receipt_handle().unwrap_or_default())
            .collect();
        assert_eq!(originals, ["h1", "h3"]);
    }

    #[test]
    fn dropping_every_handle_empties_the_batch() {
        let mut batch: SqsBatch<Held> = SqsBatch::new(10);
        batch.push("a".to_string(), meta(), received("h1"));
        assert_eq!(batch.drop_handles(&["h1".to_string()]), 1);
        assert!(batch.is_empty());
        assert_eq!(batch.drop_handles(&["h1".to_string()]), 0);
    }
}

/// Against a real LocalStack container. The sequenced loop's release on a
/// receive error has no test here: LocalStack, like SQS, keeps a released FIFO
/// message hidden while the running message holds its group, so neither the
/// queue's counts nor a redelivery can show the release.
#[cfg(test)]
mod localstack_tests {
    use super::*;
    use crate::TopologyBuilder;
    use aws_config::timeout::TimeoutConfig;
    use aws_sdk_sqs::types::QueueAttributeName;
    use std::sync::OnceLock;
    use testcontainers::ContainerAsync;
    use testcontainers::ImageExt;
    use testcontainers::runners::AsyncRunner;
    use testcontainers_modules::localstack::LocalStack;

    struct Broker {
        container: ContainerAsync<LocalStack>,
        endpoint: String,
    }

    async fn start_localstack() -> Broker {
        let token = std::env::var("LOCALSTACK_AUTH_TOKEN")
            .expect("LOCALSTACK_AUTH_TOKEN must be set to run SQS tests");
        let container = LocalStack::default()
            .with_env_var("LOCALSTACK_AUTH_TOKEN", token)
            .start()
            .await
            .expect("start LocalStack");
        let port = container
            .get_host_port_ipv4(4566)
            .await
            .expect("LocalStack port");
        let endpoint = format!("http://localhost:{port}");
        let sqs = client(&endpoint);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while sqs.list_queues().send().await.is_err() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "LocalStack SQS not ready within 30s"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Broker {
            container,
            endpoint,
        }
    }

    fn client(endpoint: &str) -> aws_sdk_sqs::Client {
        client_with(endpoint, TimeoutConfig::builder().build())
    }

    #[allow(clippy::absolute_paths)]
    fn client_with(endpoint: &str, timeouts: TimeoutConfig) -> aws_sdk_sqs::Client {
        aws_sdk_sqs::Client::from_conf(
            aws_sdk_sqs::config::Config::builder()
                .behavior_version(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new("us-east-1"))
                .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                    "test", "test", None, None, "test",
                ))
                .endpoint_url(endpoint)
                .retry_config(aws_config::retry::RetryConfig::disabled())
                .timeout_config(timeouts)
                .build(),
        )
    }

    async fn create_queue(sqs: &aws_sdk_sqs::Client, name: &str, fifo: bool) -> String {
        let mut req = sqs
            .create_queue()
            .queue_name(name)
            .attributes(QueueAttributeName::VisibilityTimeout, "30");
        if fifo {
            req = req
                .attributes(QueueAttributeName::FifoQueue, "true")
                .attributes(QueueAttributeName::ContentBasedDeduplication, "true");
        }
        req.send()
            .await
            .expect("create queue")
            .queue_url()
            .expect("queue url")
            .to_string()
    }

    async fn visible(sqs: &aws_sdk_sqs::Client, queue_url: &str) -> (u64, u64) {
        let out = sqs
            .get_queue_attributes()
            .queue_url(queue_url)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
            .send()
            .await
            .expect("queue attributes");
        let read = |name: QueueAttributeName| {
            out.attributes()
                .and_then(|a| a.get(&name))
                .and_then(|v| v.parse().ok())
                .unwrap_or(0)
        };
        (
            read(QueueAttributeName::ApproximateNumberOfMessages),
            read(QueueAttributeName::ApproximateNumberOfMessagesNotVisible),
        )
    }

    async fn wait_for(
        sqs: &aws_sdk_sqs::Client,
        queue_url: &str,
        within: Duration,
        want: (u64, u64),
    ) -> (u64, u64) {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let now = visible(sqs, queue_url).await;
            if now == want || tokio::time::Instant::now() >= deadline {
                return now;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The buffered message is back on the queue while the running handler is
    /// still outstanding, and the handler's message is still acked afterwards.
    #[tokio::test]
    async fn buffered_messages_are_released_before_the_running_handler_is_awaited() {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        let topology = TOPOLOGY.get_or_init(|| TopologyBuilder::new("shutdown-order").build());
        let broker = start_localstack().await;
        let sqs = client(&broker.endpoint);
        let queue_url = create_queue(&sqs, "shutdown-order", false).await;
        for body in ["running", "buffered"] {
            sqs.send_message()
                .queue_url(&queue_url)
                .message_body(body)
                .send()
                .await
                .expect("send");
        }
        let mut received = Vec::new();
        while received.len() < 2 {
            let out = sqs
                .receive_message()
                .queue_url(&queue_url)
                .max_number_of_messages(2)
                .send()
                .await
                .expect("receive");
            received.extend(out.messages.unwrap_or_default());
        }
        let (running, buffered): (Vec<Message>, Vec<Message>) = received
            .into_iter()
            .partition(|m| m.body() == Some("running"));
        let running_handle = running
            .first()
            .and_then(|m| m.receipt_handle())
            .expect("running handle")
            .to_string();

        let (outcome_tx, outcome_rx) = oneshot::channel();
        let key_states = HashMap::from([(
            "k".to_string(),
            KeyState::InFlight {
                receipt_handle: running_handle,
                msg: Arc::new(Message::builder().build()),
                message_id: "m1".to_string(),
                retry_count: 0,
                outcome_rx,
            },
        )]);
        let mut pending = HashMap::from([("k".to_string(), VecDeque::from(buffered))]);
        let options = crate::ConsumerOptions::<crate::Sqs>::new().into_inner();
        let drain_sqs = sqs.clone();
        let drain_url = queue_url.clone();
        let drain = tokio::spawn(async move {
            drain_on_shutdown(
                &drain_sqs,
                &drain_url,
                topology,
                &options,
                None,
                key_states,
                &mut pending,
            )
            .await;
            pending.len()
        });

        assert_eq!(
            wait_for(&sqs, &queue_url, Duration::from_secs(5), (1, 1)).await,
            (1, 1),
            "the buffered message was not released while the handler was running"
        );
        assert!(!drain.is_finished());

        let _ = outcome_tx.send(Outcome::Ack);
        assert_eq!(drain.await.expect("drain task"), 0);
        assert_eq!(
            wait_for(&sqs, &queue_url, Duration::from_secs(5), (1, 0)).await,
            (1, 0),
            "the running handler's message was not acked"
        );
    }

    struct Accumulated;
    impl Topic for Accumulated {
        type Message = String;
        type Codec = crate::JsonCodec;
        fn topology() -> &'static QueueTopology {
            static T: OnceLock<QueueTopology> = OnceLock::new();
            T.get_or_init(|| TopologyBuilder::new("batch-receive-error").build())
        }
    }
    impl NotSequenced for Accumulated {}

    struct NeverFlushed;
    impl BatchMessageHandler<Accumulated> for NeverFlushed {
        type Context = ();
        async fn handle_batch(&self, _: Vec<(String, MessageMetadata)>, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    /// A receive fails while a batch accumulates: its messages are back on the
    /// queue as soon as the broker answers again, long before the queue's 30s
    /// visibility timeout. Pausing the broker makes the in-flight receive hit
    /// the client's 2s operation timeout; the broker comes back 3s in, while
    /// the release that follows the failure is still inside its own 2s.
    #[tokio::test]
    async fn a_receive_error_releases_the_accumulated_batch() {
        let broker = start_localstack().await;
        let setup = client(&broker.endpoint);
        let queue_url = create_queue(&setup, "batch-receive-error", false).await;
        for body in ["a", "b"] {
            setup
                .send_message()
                .queue_url(&queue_url)
                .message_body(format!("\"{body}\""))
                .send()
                .await
                .expect("send");
        }
        let sqs = client_with(
            &broker.endpoint,
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(2))
                .build(),
        );
        let options = crate::BatchConsumerOptions::<crate::Sqs>::new()
            .with_max_batch_size(10)
            .with_max_batch_age(Duration::from_secs(60))
            .into_inner();
        let url = queue_url.clone();
        let run = tokio::spawn(async move {
            run_batch_loop::<Accumulated, NeverFlushed>(
                &sqs,
                &url,
                None,
                Accumulated::topology(),
                &Arc::new(NeverFlushed),
                &Arc::new(()),
                &options,
                None,
            )
            .await
        });

        assert_eq!(
            wait_for(&setup, &queue_url, Duration::from_secs(5), (0, 2)).await,
            (0, 2),
            "the batch did not take both messages"
        );
        broker.container.pause().await.expect("pause LocalStack");
        tokio::time::sleep(Duration::from_secs(3)).await;
        broker
            .container
            .unpause()
            .await
            .expect("unpause LocalStack");

        assert_eq!(
            wait_for(&setup, &queue_url, Duration::from_secs(5), (2, 0)).await,
            (2, 0),
            "the accumulated batch was not released on the receive error"
        );
        assert!(
            run.await.is_ok_and(|r| r.is_err()),
            "the loop did not report the receive error"
        );
    }

    /// The delay a FIFO retry reports is the one SQS holds the message for:
    /// hidden right after the retry, visible again once it has passed.
    #[tokio::test]
    async fn a_fifo_retry_reports_the_delay_it_set() {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        let topology = TOPOLOGY.get_or_init(|| {
            TopologyBuilder::new("retry-delay")
                .hold_queue(Duration::from_secs(3))
                .build()
        });
        let broker = start_localstack().await;
        let sqs = client(&broker.endpoint);
        let queue_url = create_queue(&sqs, "retry-delay.fifo", true).await;
        sqs.send_message()
            .queue_url(&queue_url)
            .message_body("\"m\"")
            .message_group_id("K")
            .send()
            .await
            .expect("send");
        let handle = sqs
            .receive_message()
            .queue_url(&queue_url)
            .send()
            .await
            .expect("receive")
            .messages
            .unwrap_or_default()
            .first()
            .and_then(|m| m.receipt_handle().map(str::to_string))
            .expect("one message");

        let delay = router::route_retry_fifo(&sqs, &queue_url, &handle, topology, 0).await;
        assert_eq!(delay, Duration::from_secs(3));
        assert_eq!(
            visible(&sqs, &queue_url).await,
            (0, 1),
            "visible before its delay"
        );
        assert_eq!(
            wait_for(&sqs, &queue_url, Duration::from_secs(10), (1, 0)).await,
            (1, 0),
            "not back after its delay"
        );
    }
}
