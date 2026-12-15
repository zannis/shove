use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::client::{Envelope, InMemoryBroker, QueueState};
use super::constants::{
    X_DEATH_COUNT, X_DEATH_REASON, X_MESSAGE_ID, X_ORIGINAL_QUEUE, X_RETRY_COUNT, X_SEQUENCE_KEY,
};
use super::topology::InMemoryTopologyDeclarer;
use crate::backend::ConsumerOptionsInner;
use crate::backend::batch_consumer::settling::{
    PREALLOC_CAP, batch_redelivery_backoff, invoke_batch_handler, next_redelivery_delay,
};
use crate::backend::batch_consumer::{
    BatchConsumerOptionsInner, BatchSettlement, settle_batch_outcome,
};
use crate::backend::broadcast::BROADCAST_DEFER_DELAY;
use crate::backend::handler_guard::{panic_message, timeout_lazy};
use crate::backend::invoke::invoke_handler as shared_invoke_handler;
use crate::consumer::validate_message_size;
use crate::consumer_supervisor::{SupervisorOutcome, drive_fifo_until_timeout};
use crate::error::{Result, ShoveError};
use crate::handler::{BatchMessageHandler, MessageHandler};
use crate::metadata::{DeadMessageMetadata, MessageMetadata};
use crate::metrics;
use crate::outcome::Outcome;
use crate::retry::Backoff;
use crate::routing::{
    PoisonedKeys, RetryDecision, decide_retry, handler_timeout_outcome, hold_index,
};
use crate::topic::{NotSequenced, SequencedTopic, Topic};
use crate::topology::{HoldQueue, QueueTopology, SequenceFailure};
use crate::{ConsumerOptions, InMemory};

/// Consumes messages from an [`InMemoryBroker`] queue.
#[derive(Clone)]
pub struct InMemoryConsumer {
    broker: InMemoryBroker,
}

impl InMemoryConsumer {
    pub fn new(broker: InMemoryBroker) -> Self {
        Self { broker }
    }
}

impl InMemoryConsumer {
    pub fn run<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptions<InMemory>,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        run_concurrent::<T, H>(self.broker.clone(), handler, ctx, options.into_inner())
    }

    pub fn run_fifo<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptions<InMemory>,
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
        options: ConsumerOptions<InMemory>,
        signal: S,
        drain_timeout: Duration,
    ) -> SupervisorOutcome
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
        S: Future<Output = ()> + Send + 'static,
    {
        run_fifo_until_timeout_impl::<T, H, S>(
            self.broker.clone(),
            handler,
            ctx,
            options.into_inner(),
            signal,
            drain_timeout,
        )
        .await
    }

    pub(crate) fn run_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        run_concurrent::<T, H>(self.broker.clone(), handler, ctx, options)
    }

    pub(crate) fn run_fifo_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        run_fifo_impl::<T, H>(self.broker.clone(), handler, ctx, options)
    }

    pub(crate) fn spawn_fifo_shards_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> Result<Vec<tokio::task::JoinHandle<Result<()>>>>
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        spawn_fifo_shards::<T, H>(self.broker.clone(), handler, ctx, options)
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
        run_dlq_impl::<T, H>(self.broker.clone(), handler, ctx)
    }

    pub(crate) fn run_broadcast_with_inner<T, H>(
        &self,
        handler: H,
        ctx: H::Context,
        options: ConsumerOptionsInner,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>,
    {
        run_broadcast_impl::<T, H>(self.broker.clone(), handler, ctx, options)
    }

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
        run_batch_impl::<T, H>(self.broker.clone(), handler, ctx, options)
    }
}

// ---------------------------------------------------------------------------
// Broadcast — one ephemeral subscription per call
// ---------------------------------------------------------------------------

/// Register this call's own subscription to `T`'s topic and run the ordinary
/// concurrent loop against its private buffer.
///
/// Deliver-new and "nothing survives" are both structural here rather than
/// enforced: the subscription is created after this future starts, so it cannot
/// see earlier publishes, and its registry entry is owned by a guard on this
/// future's stack, so it is gone whether the loop returns, is cancelled, or is
/// aborted outright.
async fn run_broadcast_impl<T, H>(
    broker: InMemoryBroker,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let topology = T::topology();
    if !topology.broadcast() {
        return Err(ShoveError::Topology(format!(
            "topic '{}' is not a broadcast topology; a broadcast subscription to it \
             would receive nothing, because publishes go to the shared queue",
            topology.queue()
        )));
    }

    let subscription = broker.broadcast_subscribe(topology.queue());
    let queue = Arc::clone(subscription.queue());
    let subscription_closed = subscription.closed_token().clone();
    let result = run_concurrent_on::<T, H>(
        broker,
        queue,
        handler,
        ctx,
        options,
        Some(subscription_closed),
    )
    .await;
    // Explicit rather than implicit: dropping the guard is what deregisters
    // this subscriber, and it must happen after the loop, not before it.
    drop(subscription);
    result
}

// ---------------------------------------------------------------------------
// Main loop — concurrent with in-order routing
// ---------------------------------------------------------------------------

async fn run_concurrent<T, H>(
    broker: InMemoryBroker,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    options.refuse_broadcast_start(T::topology().queue(), "InMemoryConsumer::run")?;
    let queue = broker.lookup(T::topology().queue())?;
    run_concurrent_on::<T, H>(broker, queue, handler, ctx, options, None).await
}

/// The concurrent delivery loop, against an already-resolved queue.
///
/// Split out from [`run_concurrent`] so the broadcast path can run the very
/// same loop against a subscription's private buffer — which has no name to
/// look up — instead of the shared, declared queue.
async fn run_concurrent_on<T, H>(
    broker: InMemoryBroker,
    queue: Arc<QueueState>,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
    subscription_closed: Option<CancellationToken>,
) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let topology = T::topology();
    let prefetch = options.prefetch_count.max(1) as usize;
    let shutdown = options.shutdown.clone();
    let broker_shutdown = broker.shutdown_token().clone();
    let group = options.consumer_group.as_deref();
    let timeout_outcome = options.handler_timeout_outcome.as_ref();

    // Handlers run on this task rather than one spawned task each: spawned
    // per delivery, they spread over every worker and their completions
    // contend across all of them. `catch_unwind` is the panic boundary, and
    // each future hands its envelope back so a panicked message can still be
    // routed as a retry.
    let mut inflight = FuturesUnordered::new();
    let mut pending: BTreeMap<u64, (Envelope, Handled)> = BTreeMap::new();
    let mut next_ticket: u64 = 0;
    let mut next_route: u64 = 0;
    // Envelopes whose DLQ publish the per-consumer token cut short, with
    // their `in_flight` slots still held; requeued once, after the drain —
    // or settled as lost, if broker shutdown lands before that requeue.
    // Each carries the fail reason its `record_terminal` was counted under,
    // so the lost path can label the discard truthfully.
    let mut survivors: Vec<(Envelope, metrics::FailReason)> = Vec::new();
    // Redelivery backoffs spawned by the `Hold` route. Tracked so `run()`
    // never returns with one still in flight: a caller that tears down the
    // runtime after `run()` would otherwise destroy the parked envelope
    // mid-sleep, with no requeue.
    let redeliveries = TaskTracker::new();

    loop {
        if shutdown.is_cancelled() || broker_shutdown.is_cancelled() {
            break;
        }
        let free = prefetch.saturating_sub(inflight.len());
        // One buffer-lock acquisition per refill, however many slots freed:
        // a lock taken per message serialises every consumer on the queue.
        let pulled = if free == 0 {
            Vec::new()
        } else {
            queue.drain_up_to(free)
        };
        if !pulled.is_empty() {
            options.processing.store(true, Ordering::Release);
        }
        for env in pulled {
            let ticket = next_ticket;
            next_ticket = next_ticket.wrapping_add(1);
            let (handler, ctx) = (&handler, &ctx);
            let (max_size, timeout_opt) = (options.max_message_size, options.handler_timeout);
            inflight.push(async move {
                let handled = AssertUnwindSafe(invoke_handler::<T, H>(
                    handler,
                    ctx,
                    &env,
                    max_size,
                    timeout_opt,
                    timeout_outcome,
                    topology.queue(),
                    group,
                ))
                .catch_unwind()
                .await;
                (ticket, env, handled)
            });
        }

        let ready_notified = queue.ready.notified();
        tokio::pin!(ready_notified);

        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = broker_shutdown.cancelled() => break,
            done = inflight.next(), if !inflight.is_empty() => {
                let Some(first) = done else { continue };
                collect_finished(first, &mut pending);
                while let Some(Some(next)) = inflight.next().now_or_never() {
                    collect_finished(next, &mut pending);
                }
                loop {
                    let settle = drain_pending(
                        &broker,
                        topology,
                        &queue,
                        &mut pending,
                        &mut next_route,
                        &options,
                        subscription_closed.as_ref(),
                        &mut survivors,
                        &redeliveries,
                    );
                    let finished = settle_polling(settle, &mut inflight).await;
                    if finished.is_empty() {
                        break;
                    }
                    for done in finished {
                        collect_finished(done, &mut pending);
                    }
                }
                if inflight.is_empty() {
                    options.processing.store(false, Ordering::Release);
                }
                // Handlers finish inside this task's turn, so without a yield
                // it would re-join the `ready` waiters ahead of idle peers and
                // win every later wake.
                tokio::task::yield_now().await;
            }
            _ = &mut ready_notified, if inflight.len() < prefetch => continue,
        }
    }

    // Graceful drain.
    while let Some(res) = inflight.next().await {
        collect_finished(res, &mut pending);
    }
    drain_pending(
        &broker,
        topology,
        &queue,
        &mut pending,
        &mut next_route,
        &options,
        subscription_closed.as_ref(),
        &mut survivors,
        &redeliveries,
    )
    .await;
    requeue_survivors(
        &broker,
        &queue,
        topology,
        options.consumer_group.as_deref(),
        survivors,
        subscription_closed.is_some(),
    )
    .await;
    // Prompt, never a backoff-length stall: this point is only reached with
    // the per-consumer or broker token cancelled, and every tracked task
    // selects on both — each one wakes to requeue its survivor (consumer
    // token) or drop it with a warning (broker token).
    redeliveries.close();
    redeliveries.wait().await;
    options.processing.store(false, Ordering::Release);
    Ok(())
}

/// File one finished handler's outcome under its ticket in `pending`. A
/// panicked handler is filed as a `Retry`.
fn collect_finished(
    (ticket, env, handled): (u64, Envelope, std::thread::Result<Handled>),
    pending: &mut BTreeMap<u64, (Envelope, Handled)>,
) {
    let handled = handled.unwrap_or_else(|payload| {
        let panic = panic_message(payload.as_ref());
        tracing::warn!(ticket, %panic, "handler panicked — retrying message");
        (Outcome::Retry, None)
    });
    pending.insert(ticket, (env, handled));
}

/// Run `settle` to completion while still polling `inflight`, returning the
/// handlers that finished meanwhile. Settling can wait (a full DLQ, a
/// redelivery), and the handlers run on the same task, so they and their
/// timeouts would otherwise stall behind it.
async fn settle_polling<S, F>(settle: S, inflight: &mut FuturesUnordered<F>) -> Vec<F::Output>
where
    S: Future<Output = ()>,
    F: Future,
{
    let mut finished = Vec::new();
    tokio::pin!(settle);
    loop {
        tokio::select! {
            biased;
            () = &mut settle => return finished,
            Some(done) = inflight.next(), if !inflight.is_empty() => finished.push(done),
        }
    }
}

/// Put messages whose DLQ publish the per-consumer token cut short back at
/// the front of their source queue, then release the `in_flight` slots
/// [`drain_pending`] kept held for them — requeue-before-release, the same
/// ordering rule the batch path's `requeue_unpublished` documents. Marked
/// redelivered so a restarted consumer sees the extra delivery.
///
/// Broker shutdown takes precedence here too, re-checked at this final
/// point because survivors accumulate across the whole drain: a survivor
/// collected before the broker token fired would otherwise be requeued onto
/// a queue nothing pops again (the main loop's own prefetch gate stops on
/// that token), where the broker's `Arc<QueueState>` drop destroys it with
/// no log and no count — while its earlier `survived()` verdict stands.
/// Those are settled as lost instead, exactly as
/// [`route_reject_or_survive`] settles a cut it can already see the broker
/// token during. Each survivor's failure was counted when its terminal
/// route was decided, so only the discard is owed here
/// ([`metrics::pending_discard`], not [`metrics::record_terminal`]). The
/// held `in_flight` slots are released either way. Only the microscopic
/// window inside `requeue_front`'s own lock acquisition remains, the same
/// one the `Redeliver` arm's comment accepts as inherent.
///
/// For a broadcast subscription the "queue" is the private buffer that is
/// dropped along with the subscription the moment the loop returns, so a
/// survivor requeued there is guaranteed destruction, not survival — nothing
/// ever pops that buffer again. Unlike an undelivered deliver-new drop, this
/// message's terminal route was already decided and its failure counted, so
/// suppressing the discard (the earlier `survived()` verdict) would leave
/// `messages_discarded_total` silently understating a real destruction.
/// Those survivors are settled as discarded here instead of requeued
/// (`broadcast_buffer` is how the caller says the queue is such a buffer).
async fn requeue_survivors(
    broker: &InMemoryBroker,
    queue: &Arc<QueueState>,
    topology: &'static QueueTopology,
    group: Option<&str>,
    survivors: Vec<(Envelope, metrics::FailReason)>,
    broadcast_buffer: bool,
) {
    if survivors.is_empty() {
        return;
    }
    let n = survivors.len() as u64;
    if broker.shutdown_token().is_cancelled() {
        let has_dlq = topology.dlq().is_some();
        for (_, reason) in survivors {
            let pending = metrics::pending_discard(topology.queue(), group, reason, has_dlq);
            lost_to_broker_shutdown(topology, reason.as_label(), pending);
        }
        queue.in_flight.fetch_sub(n, Ordering::Release);
        return;
    }
    if broadcast_buffer {
        let has_dlq = topology.dlq().is_some();
        for (_, reason) in survivors {
            tracing::warn!(
                queue = topology.queue(),
                reason = reason.as_label(),
                "per-consumer shutdown cut terminal routing on a broadcast \
                 subscription — the private buffer is destroyed with the \
                 subscription, so the message is settled as discarded"
            );
            let pending = metrics::pending_discard(topology.queue(), group, reason, has_dlq);
            pending.confirm_lost();
        }
        queue.in_flight.fetch_sub(n, Ordering::Release);
        return;
    }
    tracing::debug!(
        queue = topology.queue(),
        count = n,
        "per-consumer shutdown cut a DLQ publish — requeueing the survivors"
    );
    let mut envs: Vec<Envelope> = survivors.into_iter().map(|(env, _)| env).collect();
    for env in &mut envs {
        env.mark_redelivery();
    }
    broker.requeue_front(queue, envs).await;
    queue.in_flight.fetch_sub(n, Ordering::Release);
}

/// Routes settled outcomes in ticket order. A message whose DLQ publish the
/// per-consumer token cut short is pushed onto `survivors` (with the fail
/// reason its terminal metrics were counted under) and its `in_flight` slot
/// still held — [`run_concurrent_on`] requeues the whole vector at the front
/// in one call after the drain (per-message `requeue_front` calls would
/// invert arrival order), or settles it as lost if broker shutdown landed
/// meanwhile (see [`requeue_survivors`]), and only then releases those
/// slots, so a survivor is at worst transiently double-counted, never
/// uncounted.
#[allow(clippy::too_many_arguments)] // run_concurrent_on's loop state, threaded through
async fn drain_pending(
    broker: &InMemoryBroker,
    topology: &'static QueueTopology,
    queue: &Arc<QueueState>,
    pending: &mut BTreeMap<u64, (Envelope, Handled)>,
    next_route: &mut u64,
    options: &ConsumerOptionsInner,
    subscription_closed: Option<&CancellationToken>,
    survivors: &mut Vec<(Envelope, metrics::FailReason)>,
    redeliveries: &TaskTracker,
) {
    // Released once for the whole run: a per-message decrement is a write to
    // a line every consumer of the queue shares.
    let mut released: u64 = 0;
    while let Some((env, (outcome, pre_handler_reason))) = pending.remove(next_route) {
        match route_outcome(
            broker,
            topology,
            DeliverySource {
                queue,
                subscription_closed,
            },
            env,
            outcome,
            pre_handler_reason,
            options,
            redeliveries,
        )
        .await
        {
            Some(survivor) => survivors.push(survivor),
            None => released = released.saturating_add(1),
        }
        *next_route = next_route.wrapping_add(1);
    }
    if released > 0 {
        queue.in_flight.fetch_sub(released, Ordering::Release);
    }
}

// ---------------------------------------------------------------------------
// Sequenced (FIFO) loop
// ---------------------------------------------------------------------------

/// Spawn one task per shard and return the join handles.
///
/// The `pub(crate)` visibility is required because the consumer group
/// (Phase 2, Task 14) will call this from `consumer_group.rs`.
///
/// InMemory shard tasks return `()` internally (errors are handled inside
/// `run_fifo_shard`), so each task is wrapped to produce `Result<()>` so
/// the handle type is uniform with other backends.
pub(crate) fn spawn_fifo_shards<T, H>(
    broker: InMemoryBroker,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
) -> Result<Vec<tokio::task::JoinHandle<Result<()>>>>
where
    T: SequencedTopic,
    H: MessageHandler<T>,
{
    let topology = T::topology();
    options.refuse_broadcast_start(topology.queue(), "InMemoryConsumer::run_fifo")?;
    let seq = topology.sequencing().ok_or_else(|| {
        ShoveError::Topology(format!(
            "run_fifo called on topic {} without sequencing config",
            topology.queue()
        ))
    })?;

    let handler = Arc::new(handler);
    let ctx = Arc::new(ctx);
    let n_shards = seq.routing_shards();
    let on_failure = seq.on_failure();

    let mut shards: Vec<(String, Arc<QueueState>)> = Vec::with_capacity(n_shards as usize);
    for shard in 0..n_shards {
        let name = InMemoryTopologyDeclarer::shard_queue_name(topology.queue(), shard);
        let state = broker.lookup(&name)?;
        shards.push((name, state));
    }

    // Shared busy counter across all shards. `options.processing` reflects
    // "any shard is currently invoking a handler", so the autoscaler can't
    // shrink a pool while a sibling shard is in the middle of a message.
    let busy = Arc::new(AtomicUsize::new(0));

    let mut handles: Vec<tokio::task::JoinHandle<Result<()>>> =
        Vec::with_capacity(n_shards as usize);
    for (shard_name, shard) in shards {
        let broker = broker.clone();
        let handler = Arc::clone(&handler);
        let ctx = Arc::clone(&ctx);
        let options = options.clone();
        let busy = Arc::clone(&busy);
        handles.push(tokio::spawn(async move {
            run_fifo_shard::<T, H>(
                broker, shard_name, shard, topology, on_failure, handler, ctx, options, busy,
            )
            .await;
            Result::<()>::Ok(())
        }));
    }

    Ok(handles)
}

async fn run_fifo_impl<T, H>(
    broker: InMemoryBroker,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
) -> Result<()>
where
    T: SequencedTopic,
    H: MessageHandler<T>,
{
    let handles = spawn_fifo_shards::<T, H>(broker, handler, ctx, options)?;
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::error!("sequenced shard task failed: {e}"),
            Err(e) => tracing::error!("sequenced shard task panicked: {e}"),
        }
    }
    Ok(())
}

async fn run_fifo_until_timeout_impl<T, H, S>(
    broker: InMemoryBroker,
    handler: H,
    ctx: H::Context,
    options: ConsumerOptionsInner,
    signal: S,
    drain_timeout: Duration,
) -> SupervisorOutcome
where
    T: SequencedTopic,
    H: MessageHandler<T>,
    S: Future<Output = ()> + Send + 'static,
{
    let shutdown = options.shutdown.clone();
    let handles = match spawn_fifo_shards::<T, H>(broker, handler, ctx, options) {
        Ok(h) => h,
        Err(e) => {
            tracing::error!(error = %e, "run_fifo_until_timeout: shard spawn failed");
            return SupervisorOutcome {
                errors: 1,
                panics: 0,
                timed_out: false,
            };
        }
    };
    drive_fifo_until_timeout(handles, shutdown, signal, drain_timeout).await
}

#[allow(clippy::too_many_arguments)]
async fn run_fifo_shard<T, H>(
    broker: InMemoryBroker,
    shard_name: String,
    shard: Arc<QueueState>,
    topology: &'static QueueTopology,
    on_failure: SequenceFailure,
    handler: Arc<H>,
    ctx: Arc<H::Context>,
    options: ConsumerOptionsInner,
    busy: Arc<AtomicUsize>,
) where
    T: SequencedTopic,
    H: MessageHandler<T>,
{
    let poisoned = PoisonedKeys::new(on_failure);
    let shutdown = options.shutdown.clone();
    let broker_shutdown = broker.shutdown_token().clone();

    'outer: loop {
        if shutdown.is_cancelled() || broker_shutdown.is_cancelled() {
            return;
        }

        // Acquire SAC permit.
        let _permit = tokio::select! {
            permit = shard.sac.lock() => permit,
            _ = shutdown.cancelled() => return,
            _ = broker_shutdown.cancelled() => return,
        };

        loop {
            if shutdown.is_cancelled() || broker_shutdown.is_cancelled() {
                return;
            }

            // Pop or await.
            // Handlers run on this task and the buffer lock never waits, so a
            // shard that is never short of work would otherwise never yield.
            tokio::task::consume_budget().await;
            let env = match pop_or_wait(&shard, &shutdown, &broker_shutdown).await {
                Some(e) => e,
                None => continue 'outer,
            };

            shard.in_flight.fetch_add(1, Ordering::Release);
            let finish =
                |shard: &QueueState, busy: &AtomicUsize, options: &ConsumerOptionsInner| {
                    shard.in_flight.fetch_sub(1, Ordering::Release);
                    if busy.fetch_sub(1, Ordering::AcqRel) == 1 {
                        options.processing.store(false, Ordering::Release);
                    }
                };
            busy.fetch_add(1, Ordering::AcqRel);
            options.processing.store(true, Ordering::Release);

            let key = env.headers.get(X_SEQUENCE_KEY).cloned().unwrap_or_default();

            let skip_handler = poisoned.is_poisoned(&key);

            let outcome = if skip_handler {
                tracing::debug!(
                    shard = %shard_name,
                    %key,
                    "sequence key poisoned — routing message to DLQ without invoking handler"
                );
                (Outcome::Reject, None)
            } else {
                let raw = invoke_handler_caught::<T, H>(
                    &handler,
                    &ctx,
                    &env,
                    options.max_message_size,
                    options.handler_timeout,
                    options.handler_timeout_outcome.as_ref(),
                    &shutdown,
                    &broker_shutdown,
                    T::topology().queue(),
                    options.consumer_group.as_deref(),
                )
                .await;
                match raw {
                    None => {
                        // Shutdown drop: intentionally not counted — see
                        // `metrics::FailReason`.
                        warn_shutdown_drop(
                            &shard_name,
                            &key,
                            message_id_of(&env.headers),
                            "shutdown cancelled an in-flight sequenced handler — message dropped",
                        );
                        finish(&shard, &busy, &options);
                        return;
                    }
                    Some((Outcome::Defer, _)) => {
                        tracing::warn!(
                            shard = %shard_name,
                            "Defer is not supported on sequenced consumers — treating as Retry"
                        );
                        (Outcome::Retry, None)
                    }
                    Some(other) => other,
                }
            };

            let (outcome, pre_handler_reason) = outcome;
            match outcome {
                Outcome::Ack => {}
                // A `Defer` was turned into a `Retry` above.
                Outcome::Retry | Outcome::Defer => {
                    let retry_count = get_retry_count(&env.headers);
                    if retry_count >= options.max_retries {
                        // Burning the last retry is an independent failure: this
                        // message reached the handler on its own merits.
                        let pending = metrics::record_terminal(
                            topology.queue(),
                            options.consumer_group.as_deref(),
                            metrics::FailReason::MaxRetriesExceeded,
                            topology.dlq().is_some(),
                        );
                        route_reject_sequenced(
                            &broker, topology, &shard, &shutdown, env, &key, &poisoned, pending,
                        )
                        .await;
                    } else {
                        // Inline sleep (blocks this shard until republish completes).
                        let hold_queues = topology.hold_queues();
                        let delay = hold_index(retry_count, hold_queues.len())
                            .and_then(|index| hold_queues.get(index))
                            .map_or(Duration::ZERO, HoldQueue::delay);

                        let mut new_env = env;
                        set_retry_count(&mut new_env.headers, retry_count.saturating_add(1));
                        new_env.reset_delivery_count();

                        let cancelled = tokio::select! {
                            _ = tokio::time::sleep(delay) => false,
                            _ = shutdown.cancelled() => true,
                            _ = broker_shutdown.cancelled() => true,
                        };
                        if cancelled {
                            // Shutdown drop: intentionally not counted — see
                            // `metrics::FailReason`.
                            warn_shutdown_drop(
                                &shard_name,
                                &key,
                                message_id_of(&new_env.headers),
                                "shutdown cancelled a pending sequenced retry — message dropped",
                            );
                            finish(&shard, &busy, &options);
                            return;
                        }

                        // The republish itself can wedge on a full shard
                        // queue, and `enqueue` only races the *broker* token
                        // internally — so race the per-consumer token here
                        // too, exactly as the sleep above does. The clone
                        // feeds the enqueue; the original survives for the
                        // cancellation arm.
                        let message_id = message_id_of(&new_env.headers).to_owned();
                        let republish_cut = tokio::select! {
                            res = broker.enqueue(&shard, new_env.clone()) => {
                                if res.is_err() {
                                    // `enqueue` only fails once the broker's
                                    // shutdown token is cancelled, so this is
                                    // the same class as the two arms above —
                                    // but it dropped the message without even
                                    // a log line, which is what made it
                                    // invisible. Shutdown drop: intentionally
                                    // not counted — see `metrics::FailReason`.
                                    warn_shutdown_drop(
                                        &shard_name,
                                        &key,
                                        &message_id,
                                        "broker shutdown rejected a sequenced retry re-enqueue — message dropped",
                                    );
                                    finish(&shard, &busy, &options);
                                    return;
                                }
                                false
                            }
                            () = shutdown.cancelled() => {
                                // A simultaneous broker shutdown leaves this
                                // arm and the enqueue's internal
                                // broker-shutdown `Err` ready together, and
                                // the unbiased `select!` may land here — so
                                // broker shutdown must be re-checked before
                                // the requeue, exactly like
                                // `schedule_redelivery`'s enqueue stage.
                                // Requeueing onto a shut-down broker would
                                // bypass the drop-and-warn path the `res` arm
                                // takes. Shutdown drop: intentionally not
                                // counted — see `metrics::FailReason`.
                                if broker_shutdown.is_cancelled() {
                                    warn_shutdown_drop(
                                        &shard_name,
                                        &key,
                                        &message_id,
                                        "broker shutdown rejected a sequenced retry re-enqueue — message dropped",
                                    );
                                    finish(&shard, &busy, &options);
                                    return;
                                }
                                true
                            }
                        };
                        if republish_cut {
                            // Not a drop: the retry state is already stamped,
                            // so park the message at the front of the shard
                            // queue for a restarted consumer to pick up —
                            // requeue before `finish` releases the in-flight
                            // slot. The abandoned enqueue cannot land later:
                            // its push-to-return tail is await-free.
                            tracing::debug!(
                                shard = %shard_name,
                                %key,
                                %message_id,
                                "per-consumer shutdown cut a sequenced retry republish — requeueing the survivor"
                            );
                            broker.requeue_front(&shard, vec![new_env]).await;
                            finish(&shard, &busy, &options);
                            return;
                        }
                    }
                }
                Outcome::Reject => {
                    // An oversize or undecodable message never reached the
                    // handler, so it is not a handler reject; report what
                    // actually happened to it.
                    let reason = pre_handler_reason.unwrap_or(metrics::FailReason::Rejected);
                    let queue = topology.queue();
                    let group = options.consumer_group.as_deref();
                    let has_dlq = topology.dlq().is_some();
                    // `skip_handler` synthesises this `Reject` for a delivery
                    // whose key an earlier failure already poisoned.
                    // Cascade: intentionally not counted — see `metrics::FailReason`.
                    let pending = if skip_handler {
                        metrics::pending_discard(queue, group, reason, has_dlq)
                    } else {
                        metrics::record_terminal(queue, group, reason, has_dlq)
                    };
                    route_reject_sequenced(
                        &broker, topology, &shard, &shutdown, env, &key, &poisoned, pending,
                    )
                    .await;
                }
            }

            finish(&shard, &busy, &options);
        }
    }
}

async fn pop_or_wait(
    queue: &QueueState,
    shutdown: &CancellationToken,
    broker_shutdown: &CancellationToken,
) -> Option<Envelope> {
    loop {
        let notified = queue.ready.notified();
        tokio::pin!(notified);
        {
            let mut buf = queue.buffer();
            if let Some(env) = buf.pop_front() {
                queue.space.notify_one();
                return Some(env);
            }
        }
        tokio::select! {
            _ = &mut notified => continue,
            _ = shutdown.cancelled() => return None,
            _ = broker_shutdown.cancelled() => return None,
        }
    }
}

/// Terminal routing for the sequenced loop. Every sequenced path that gives up
/// on a message — retry-budget exhaustion, an explicit `Reject`, and the
/// FailAll cascade onto a poisoned key — funnels through here. The unsequenced
/// loop's equivalent is the `RetryDecision::Dlq` arm of `route_outcome`.
///
/// The caller supplies `pending` because only the caller knows whether this
/// retirement is an independent failure ([`metrics::record_terminal`]) or a
/// cascade that must not be counted as one ([`metrics::pending_discard`]).
///
/// The DLQ publish races the per-consumer `shutdown` token (see
/// [`route_reject_or_survive`]); a survivor goes back to the front of the
/// shard queue, marked redelivered, before the caller releases its
/// `in_flight` slot via `finish`. At most one survivor per shard is possible
/// — the loop is serial and its next cancellation check returns before
/// another pop — so an immediate single-envelope requeue cannot invert
/// arrival order. The key is still poisoned on the survive path: the shard
/// is exiting anyway, and a restart clears poison state by design.
#[allow(clippy::too_many_arguments)] // same shape as run_fifo_shard, its only caller
async fn route_reject_sequenced(
    broker: &InMemoryBroker,
    topology: &'static QueueTopology,
    shard: &QueueState,
    shutdown: &CancellationToken,
    env: Envelope,
    key: &str,
    poisoned: &PoisonedKeys,
    pending: metrics::PendingDiscard,
) {
    if let Some(mut survivor) =
        route_reject_or_survive(broker, topology, shutdown, env, "rejected", pending).await
    {
        tracing::debug!(
            queue = topology.queue(),
            %key,
            "per-consumer shutdown cut a sequenced DLQ publish — requeueing the survivor"
        );
        survivor.mark_redelivery();
        broker.requeue_front(shard, vec![survivor]).await;
    }
    poisoned.poison(key);
}

// ---------------------------------------------------------------------------
// DLQ loop
// ---------------------------------------------------------------------------

async fn run_dlq_impl<T, H>(broker: InMemoryBroker, handler: H, ctx: H::Context) -> Result<()>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let topology = T::topology();
    let dlq_name = topology.dlq().ok_or_else(|| {
        ShoveError::Topology(format!(
            "run_dlq called on topic {} without DLQ",
            topology.queue()
        ))
    })?;
    let dlq = broker.lookup(dlq_name)?;
    let shutdown = broker.shutdown_token().clone();
    // DLQ consumer uses default options for the payload-size validator. Same
    // pattern as the RabbitMQ DLQ loop (`run_dlq`).
    let options = ConsumerOptionsInner::defaults_with_shutdown(shutdown.clone());

    loop {
        if shutdown.is_cancelled() {
            return Ok(());
        }

        let env = match pop_or_wait(&dlq, &shutdown, &shutdown).await {
            Some(e) => e,
            None => return Ok(()),
        };

        dlq.in_flight.fetch_add(1, Ordering::Release);

        // Before the size gate, exactly as `prepare_message` places it on the
        // main loop. Labelled with the SOURCE topic rather than the DLQ name,
        // and with no consumer group (the DLQ loop builds default options):
        // Redis already drains its DLQ through `run_stream_loop`, which labels
        // every metric `topology.queue()` whichever stream it reads, so a DLQ
        // name here would make `topic` mean two different things depending on
        // the backend and would stop a per-topic size profile summing across
        // the main and DLQ paths.
        metrics::record_message_size(
            topology.queue(),
            options.consumer_group.as_deref(),
            env.payload.len(),
        );

        if let Err(e) = options.validate_payload_message_size(env.payload.len()) {
            tracing::warn!(
                error = %e,
                queue = dlq_name,
                "oversized DLQ message — discarding"
            );
            dlq.in_flight.fetch_sub(1, Ordering::Release);
            continue;
        }

        let message: T::Message = match <T::Codec as crate::Codec<T::Message>>::decode_owned(
            env.payload.clone(),
        ) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = %e, queue = dlq_name, "failed to deserialize DLQ message, discarding");
                dlq.in_flight.fetch_sub(1, Ordering::Release);
                continue;
            }
        };

        let dead = dead_metadata_from(&env);
        handler.handle_dead(message, dead, &ctx).await;
        dlq.in_flight.fetch_sub(1, Ordering::Release);
    }
}

// ---------------------------------------------------------------------------
// Outcome routing
// ---------------------------------------------------------------------------

/// Returns the envelope back to the caller — paired with the fail reason
/// its terminal metrics were counted under, so a later loss can be labelled
/// truthfully — when the per-consumer shutdown token cut a `Dlq`-arm publish
/// wedged on a full DLQ (see [`route_reject_or_survive`]): the caller must
/// keep its `in_flight` slot held and requeue it, so the message is never
/// counted in neither gauge. `Ack` and `Hold` always return `None` — a
/// `Hold` survivor requeues itself from inside the tracked redelivery task
/// instead.
#[allow(clippy::too_many_arguments)] // drain_pending's routing state, threaded through
async fn route_outcome(
    broker: &InMemoryBroker,
    topology: &'static QueueTopology,
    source: DeliverySource<'_>,
    env: Envelope,
    outcome: Outcome,
    // `Some` when the message was rejected before the handler ran; overrides
    // the reason derived below, which cannot tell that case from a handler
    // `Reject`. See [`prepare_message`].
    pre_handler_reason: Option<metrics::FailReason>,
    options: &ConsumerOptionsInner,
    redeliveries: &TaskTracker,
) -> Option<(Envelope, metrics::FailReason)> {
    let retry_count = get_retry_count(&env.headers);
    match decide_retry(&outcome, retry_count, options.max_retries) {
        RetryDecision::Ack => None,
        RetryDecision::Dlq { reason } => {
            let fail_reason = pre_handler_reason.unwrap_or(match reason {
                "rejected" => metrics::FailReason::Rejected,
                _ => metrics::FailReason::MaxRetriesExceeded,
            });
            let pending = metrics::record_terminal(
                topology.queue(),
                options.consumer_group.as_deref(),
                fail_reason,
                topology.dlq().is_some(),
            );
            // In-memory's DLQ enqueue path is `route_reject` for both
            // `Reject` and `max_retries_exceeded`; it does not differentiate
            // the reason beyond the metric recorded above.
            route_reject_or_survive(
                broker,
                topology,
                &options.shutdown,
                env,
                "rejected",
                pending,
            )
            .await
            .map(|env| (env, fail_reason))
        }
        // A broadcast `Defer` is retried in place, as on every real backend:
        // Kafka, NATS and Redis all hand the same message back to the handler
        // after `BROADCAST_DEFER_DELAY`, before anything queued behind it.
        // The wait happens right here in the (single, pinned) delivery slot
        // rather than on a spawned task — the blocking is the documented
        // contract, not a cost. `requeue_front` rather than `enqueue`: the
        // deferred message must stay ahead of the backlog, and this consumer
        // is the only task draining the buffer, so waiting for capacity here
        // would deadlock against itself. A shutdown token cutting the sleep
        // still requeues: the private buffer dies with the subscription, so
        // requeue and drop are the same destruction, and nothing was counted
        // that would owe a discard log.
        RetryDecision::Hold { increment: false } if topology.broadcast() => {
            let mut env = env;
            env.mark_redelivery();
            tokio::select! {
                _ = tokio::time::sleep(BROADCAST_DEFER_DELAY) => {}
                _ = options.shutdown.cancelled() => {}
                _ = broker.shutdown_token().cancelled() => {}
            }
            broker.requeue_front(source.queue, vec![env]).await;
            None
        }
        RetryDecision::Hold { increment } => {
            // For a broadcast topology this arm is production-unreachable
            // (`increment: true` needs a retry budget, and `subscribe` pins
            // `max_retries` to 0), so `schedule_redelivery`'s broadcast target
            // arm now only serves that defensive case — kept, with its
            // teardown pinned by `unsubscribe_cancels_a_blocked_broadcast_redelivery`.
            schedule_redelivery(
                broker,
                topology,
                source.queue,
                env,
                increment,
                &options.shutdown,
                source.subscription_closed,
                redeliveries,
            );
            None
        }
    }
}

/// The queue a delivery came from and, for a private broadcast queue, the
/// lifecycle signal that makes detached redelivery stop retaining it.
struct DeliverySource<'a> {
    queue: &'a Arc<QueueState>,
    subscription_closed: Option<&'a CancellationToken>,
}

/// Apply the pending discard given where [`route_reject`] actually put the
/// message.
///
/// The in-memory backend owns the envelope outright, so a rejected message is
/// retired the moment this returns — there is no broker ack that can fail
/// afterwards. What can fail is the DLQ hand-off, and a message that was
/// supposed to be dead-lettered but never arrived is data loss regardless of
/// what the topology declares.
fn resolve_reject(reached_dlq: bool, pending: metrics::PendingDiscard) {
    if reached_dlq {
        pending.confirm();
    } else {
        pending.confirm_lost();
    }
}

/// Park a `Retry`/`Defer` for its backoff and re-enqueue it, off the consumer
/// loop so the backoff never blocks a delivery slot. The task is spawned onto
/// `redeliveries` (awaited by `run_concurrent_on` before `run()` returns) and
/// races the per-consumer `shutdown` token: a consumer leaving cannot await
/// the backoff out, so the token cuts it short and requeues the survivor —
/// retry state already stamped, same as the sequenced republish cut — rather
/// than leaving the envelope to a detached task a runtime teardown would
/// destroy.
#[allow(clippy::too_many_arguments)] // route_outcome's routing state, threaded through
fn schedule_redelivery(
    broker: &InMemoryBroker,
    topology: &'static QueueTopology,
    source: &Arc<QueueState>,
    env: Envelope,
    increment: bool,
    shutdown: &CancellationToken,
    subscription_closed: Option<&CancellationToken>,
    redeliveries: &TaskTracker,
) {
    let retry_count = get_retry_count(&env.headers);
    let hold_queues = topology.hold_queues();
    let tier = if increment {
        hold_index(retry_count, hold_queues.len()).and_then(|index| hold_queues.get(index))
    } else {
        hold_queues.first()
    };
    let delay = match tier {
        Some(tier) => tier.delay(),
        None => {
            if !increment {
                tracing::warn!(
                    queue = topology.queue(),
                    "Defer with no hold queues configured — falling back to zero delay"
                );
            }
            Duration::ZERO
        }
    };

    let mut env = env;
    if increment {
        // `Retry` is a republish on every real backend, which resets the
        // broker's own attempt counter. Model that here so handlers written
        // against the in-process broker behave the same in production.
        set_retry_count(&mut env.headers, retry_count.saturating_add(1));
        env.reset_delivery_count();
    } else {
        // `Defer` is a nak-in-place on JetStream — same message, one more
        // attempt. This is the case `retry_count` deliberately cannot express.
        env.mark_redelivery();
    }

    let broker_clone = broker.clone();
    let broker_shutdown = broker.shutdown_token().clone();
    let main_queue = topology.queue().to_string();
    // A broadcast subscription's buffer is private and unnamed, so redelivery
    // resolves it by holding the `Arc` rather than by name. Redelivering to the
    // topic would be wrong even if it were addressable: a `Defer` belongs to
    // the one subscriber that deferred, not to the whole fan-out. Named
    // topologies keep the historical lookup, whose failure case (queue removed
    // mid-backoff) still applies to them.
    let target: Option<Arc<QueueState>> = topology.broadcast().then(|| Arc::clone(source));
    let subscription_closed = subscription_closed.cloned();
    let shutdown = shutdown.clone();

    // Every `return` below except the per-consumer requeue arms destroys the
    // message. None of those drops is counted — see `metrics::FailReason` for
    // why in-process broker drops stay log-only.
    redeliveries.spawn(async move {
        let message_id = message_id_of(&env.headers).to_owned();
        let cut = tokio::select! {
            _ = tokio::time::sleep(delay) => false,
            _ = broker_shutdown.cancelled() => {
                tracing::warn!(
                    queue = %main_queue,
                    %message_id,
                    "broker shutdown cancelled a pending redelivery — message dropped"
                );
                return;
            }
            _ = subscription_cancelled(&subscription_closed) => {
                tracing::debug!(
                    queue = %main_queue,
                    %message_id,
                    "subscription closed during redelivery backoff"
                );
                return;
            }
            _ = shutdown.cancelled() => true,
        };
        // Re-check shutdown after sleep — the broker may have shut down while
        // awaiting capacity.
        if broker_shutdown.is_cancelled() {
            tracing::warn!(
                queue = %main_queue,
                %message_id,
                "broker shut down during redelivery backoff — message dropped"
            );
            return;
        }
        let q = match target {
            Some(q) => q,
            None => {
                let Ok(q) = broker_clone.lookup(&main_queue) else {
                    tracing::warn!(
                        queue = %main_queue,
                        %message_id,
                        "redelivery target queue no longer exists — message dropped"
                    );
                    return;
                };
                q
            }
        };
        if cut {
            // Not a drop: the retry state is already stamped, so park the
            // message at the front of its queue for a restarted consumer to
            // pick up — ahead of the backoff it can no longer sleep out.
            tracing::debug!(
                queue = %main_queue,
                %message_id,
                "per-consumer shutdown cut a redelivery backoff — requeueing the survivor"
            );
            broker_clone.requeue_front(&q, vec![env]).await;
            return;
        }
        let redelivery_timeout = Duration::from_secs(30);
        // The clone feeds the enqueue; the original survives for the
        // per-consumer cancellation arm. The abandoned enqueue cannot land
        // later: its push-to-return tail is await-free, and the future is
        // dropped unpolled on `return`.
        let enqueue =
            tokio::time::timeout(redelivery_timeout, broker_clone.enqueue(&q, env.clone()));
        tokio::pin!(enqueue);
        let result = tokio::select! {
            result = &mut enqueue => result,
            _ = subscription_cancelled(&subscription_closed) => {
                tracing::debug!(
                    queue = %main_queue,
                    %message_id,
                    "subscription closed during redelivery enqueue"
                );
                return;
            }
            _ = shutdown.cancelled() => {
                // A simultaneous broker shutdown leaves this arm and the
                // enqueue's internal broker-shutdown `Err` ready together, and
                // the unbiased `select!` may land here — so broker shutdown
                // must be re-checked before the requeue, exactly like the
                // backoff stage above. Requeueing onto a shut-down broker
                // would bypass the drop-and-warn path the `result` arm takes.
                if broker_shutdown.is_cancelled() {
                    tracing::warn!(
                        queue = %main_queue,
                        %message_id,
                        "broker shut down during redelivery enqueue — message dropped"
                    );
                    return;
                }
                // Same non-drop as the backoff cut above.
                tracing::debug!(
                    queue = %main_queue,
                    %message_id,
                    "per-consumer shutdown cut a redelivery enqueue — requeueing the survivor"
                );
                broker_clone.requeue_front(&q, vec![env]).await;
                return;
            }
        };
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!(
                    queue = %main_queue,
                    %message_id,
                    error = %e,
                    "redelivery enqueue failed — message dropped"
                );
            }
            Err(_elapsed) => {
                tracing::warn!(
                    queue = %main_queue,
                    %message_id,
                    "redelivery enqueue timed out after {}s — message dropped",
                    redelivery_timeout.as_secs()
                );
            }
        }
    });
}

async fn subscription_cancelled(token: &Option<CancellationToken>) {
    match token {
        Some(token) => token.cancelled().await,
        None => std::future::pending().await,
    }
}

/// Dead-letter a rejected message, or drop it when there is nowhere to put it.
///
/// `reason` is stamped into [`X_DEATH_REASON`] verbatim — the single-message
/// and sequenced paths always pass `"rejected"`, but the batch path also
/// dead-letters a pre-handler drop (`"oversize"`, `"deserialize"`) under its
/// own reason, so the DLQ record says what actually happened rather than a
/// blanket "rejected".
///
/// Returns whether the message reached the DLQ. `false` covers all three ways
/// it can end up gone: no DLQ declared, a DLQ declared but absent from the
/// broker, and an enqueue that failed. Callers use this to decide whether the
/// message still exists somewhere before asserting a discard.
async fn route_reject(
    broker: &InMemoryBroker,
    topology: &'static QueueTopology,
    mut env: Envelope,
    reason: &str,
) -> bool {
    let Some(dlq_name) = topology.dlq() else {
        tracing::warn!(
            queue = topology.queue(),
            reason,
            "message rejected but no DLQ configured — discarding"
        );
        return false;
    };
    let Ok(dlq) = broker.lookup(dlq_name) else {
        tracing::error!(queue = dlq_name, "DLQ declared but not found in broker");
        return false;
    };

    env.headers
        .insert(X_DEATH_REASON.to_string(), reason.to_string());
    env.headers
        .insert(X_ORIGINAL_QUEUE.to_string(), topology.queue().to_string());
    // Saturating: the header rides in on the wire, so an inbound message can
    // claim any count — a forged u32::MAX must pin at the ceiling, not panic
    // the delivery loop.
    let count = env
        .headers
        .get(X_DEATH_COUNT)
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0)
        .saturating_add(1);
    env.headers
        .insert(X_DEATH_COUNT.to_string(), count.to_string());

    if let Err(e) = broker.enqueue(&dlq, env).await {
        tracing::warn!(queue = dlq_name, error = %e, "DLQ enqueue failed — message lost");
        return false;
    }
    true
}

// ---------------------------------------------------------------------------
// Batch consumption
// ---------------------------------------------------------------------------

/// Pop exactly one envelope, blocking until one is available.
///
/// Re-checks the buffer *before* awaiting `queue.ready.notified()` — a
/// `Notify` holds at most one permit, so N publishes that land while nothing
/// is waiting collapse to a single wake-up; checking first (then only
/// awaiting when genuinely empty) is what makes that collapsing harmless
/// instead of a missed wake-up.
///
/// The tail after acquiring the lock — pop, `space.notify_one`,
/// `in_flight.fetch_add` — is entirely synchronous, with no `.await` between
/// the pop and the return. That matters because this runs as one arm of
/// `run_batch_impl`'s outer `tokio::select!`: a losing arm can only cancel
/// this future at an `.await` point, so once the lock is held there is no
/// window where a pop is torn down half-applied (buffer emptied but
/// `in_flight` never incremented, or vice versa).
///
/// The bulk counterpart is `QueueState::drain_up_to` (client.rs), which the
/// opportunistic drain uses; it applies the same accounting under one lock
/// for many envelopes. This single-pop path stays inline to avoid that
/// function's `Vec` for one envelope.
async fn pop_one(queue: &QueueState) -> Envelope {
    loop {
        let notified = queue.ready.notified();
        tokio::pin!(notified);
        {
            let mut buf = queue.buffer();
            if let Some(env) = buf.pop_front() {
                queue.space.notify_one();
                queue.in_flight.fetch_add(1, Ordering::Release);
                return env;
            }
        }
        notified.await;
    }
}

/// One in-flight batch, built up across `run_batch_impl`'s pops and consumed
/// by `flush_inmemory_batch`. Mirrors Kafka's `BatchBuffer` (same concept, no
/// offsets): `messages`/`envelopes` are index-parallel — the envelope for
/// `messages[i]` is `envelopes[i].1`, kept so a `Redeliver` settlement can put
/// the exact same envelope back rather than reconstructing one.
struct InMemoryBatch<T: Topic> {
    messages: Vec<(T::Message, MessageMetadata)>,
    /// Index-parallel with `messages`. Each entry also carries the arrival
    /// ordinal this envelope was popped under (see `next_ordinal`), so
    /// `Redeliver` can restore true arrival order across the handled/parked
    /// split with one sort by ordinal.
    envelopes: Vec<(u64, Envelope)>,
    /// Pre-handler drops with an envelope worth keeping — only when the
    /// topology declares a DLQ, mirroring Kafka's `retain_raw` gate
    /// (`BatchBuffer::drop_message`): with nowhere to publish it, holding the
    /// envelope until the flush buys nothing, and the drop is as final as it
    /// will ever be the moment it happens. Also ordinal-tagged, for the same
    /// reason as `envelopes`.
    parked: Vec<(u64, Envelope, metrics::FailReason)>,
    /// Every pre-handler drop, DLQ or not — `flush_len` has to count these so
    /// a flush window of nothing but poison still hits `max_batch_size`
    /// instead of growing for the whole `max_batch_age`.
    dropped: usize,
    /// Incremented once per popped envelope — handled, parked, or destroyed
    /// outright — independent of where it ends up. Records *when* an
    /// envelope arrived so a later `Redeliver` can put the batch back in the
    /// order it was popped, rather than handled-then-parked.
    next_ordinal: u64,
    /// The pre-allocation size [`Self::take_messages`] installs as its
    /// replacement `Vec` — `max_batch_size` clamped to [`PREALLOC_CAP`], not
    /// the raw value: `with_max_batch_size` only asserts `n > 0`, so a caller
    /// may pass `usize::MAX`, and sizing this to the real cap would abort on
    /// `Vec::with_capacity`'s overflow check.
    cap: usize,
}

impl<T: Topic> InMemoryBatch<T> {
    fn new(max_batch_size: usize) -> Self {
        let prealloc = max_batch_size.min(PREALLOC_CAP);
        Self {
            messages: Vec::with_capacity(prealloc),
            envelopes: Vec::with_capacity(prealloc),
            parked: Vec::new(),
            dropped: 0,
            next_ordinal: 0,
            cap: prealloc,
        }
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty() && self.dropped == 0
    }

    /// Messages plus every pre-handler drop — the quantity `max_batch_size`
    /// bounds, so an all-poison window still trips the size trigger.
    fn flush_len(&self) -> usize {
        self.messages.len() + self.dropped
    }

    /// Reserve the next arrival ordinal for a freshly-popped envelope.
    fn next_ordinal(&mut self) -> u64 {
        let ordinal = self.next_ordinal;
        self.next_ordinal += 1;
        ordinal
    }

    fn push(&mut self, message: T::Message, metadata: MessageMetadata, envelope: Envelope) {
        let ordinal = self.next_ordinal();
        self.messages.push((message, metadata));
        self.envelopes.push((ordinal, envelope));
    }

    fn drop_message(&mut self, envelope: Option<Envelope>, reason: metrics::FailReason) {
        let ordinal = self.next_ordinal();
        self.dropped += 1;
        if let Some(envelope) = envelope {
            self.parked.push((ordinal, envelope, reason));
        }
    }

    /// Take the handled messages for the handler call, refilling with a
    /// fresh pre-sized `Vec` rather than the zero-capacity default
    /// `mem::take` would leave behind — the taken `Vec` is genuinely moved
    /// into the handler, and the next batch's `push` calls would otherwise
    /// re-grow from empty every single flush.
    fn take_messages(&mut self) -> Vec<(T::Message, MessageMetadata)> {
        std::mem::replace(&mut self.messages, Vec::with_capacity(self.cap))
    }

    /// Reset for the next batch, in place: `Vec::clear` retains whatever
    /// capacity each list already holds (either the original pre-sizing or
    /// `take_messages`'s replacement, or — for `envelopes`/`parked` — the
    /// capacity `drain` always leaves behind), so a flush never pays a
    /// reallocation here.
    fn clear(&mut self) {
        self.messages.clear();
        self.envelopes.clear();
        self.parked.clear();
        self.dropped = 0;
        self.next_ordinal = 0;
    }
}

/// Fields `flush_inmemory_batch` needs that do not change across flushes —
/// split out so the flush function's signature does not grow every time a new
/// one is needed, mirroring Kafka's `BatchFlushCtx`.
struct InMemoryFlushCtx<'a> {
    broker: &'a InMemoryBroker,
    topology: &'static QueueTopology,
    queue: &'a Arc<QueueState>,
    topic: &'a str,
    group: Option<&'a str>,
    shutdown: &'a CancellationToken,
    /// Broker-wide shutdown, separate from `shutdown` (the per-consumer
    /// token `options.shutdown` set): `broker.close()` cancels this one, and
    /// the `Redeliver` arm's backoff sleep must race it too, or a broker
    /// close during an escalated backoff stalls the drain for up to the
    /// backoff ceiling instead of cutting the delay short the way the outer
    /// loop's own `broker_shutdown` arm already does.
    broker_shutdown: &'a CancellationToken,
    handler_timeout: Option<Duration>,
    handler_timeout_outcome: Option<Outcome>,
}

/// Prepare one freshly-popped envelope and either push it into the batch or
/// drop it (parking it for the DLQ when the topology has one). Shared by
/// [`pop_one`]'s result and `run_batch_impl`'s opportunistic drain so the two
/// ingestion sites cannot drift.
fn ingest_envelope<T: Topic>(
    batch: &mut InMemoryBatch<T>,
    env: Envelope,
    max_message_size: Option<usize>,
    topic: &str,
    group: Option<&str>,
    has_dlq: bool,
) {
    match prepare_message::<T>(&env, max_message_size, topic, group) {
        Ok((message, metadata)) => batch.push(message, metadata, env),
        Err(reason) => {
            metrics::record_failed(topic, group, reason);
            if has_dlq {
                batch.drop_message(Some(env), reason);
            } else {
                // No DLQ: this envelope is destroyed right here — `env` is
                // dropped with nothing retaining it — so the discard is
                // already earned, not merely decided. See
                // `metrics::pending_discard`'s doc for why that is the
                // difference between this call and `metrics::record_terminal`.
                metrics::pending_discard(topic, group, reason, false).confirm();
                batch.drop_message(None, reason);
            }
        }
    }
}

/// Publish every parked pre-handler drop to the DLQ, settling the discard
/// [`metrics::pending_discard`] decided at drop time by whether it actually
/// landed. A parked entry only exists when the topology declares a DLQ (see
/// [`InMemoryBatch::drop_message`]), so `has_dlq=true` here always matches
/// the topology, and `reached_dlq=false` (a DLQ enqueue failure) is real data
/// loss regardless — the same [`resolve_reject`] settling used by the
/// `DeadLetter` arm and every other reject path.
///
/// Returns whatever entries never got a publish attempt because the
/// per-consumer shutdown token was already cancelled, plus any entry whose
/// in-flight publish lost the race against that same per-consumer token —
/// see [`route_reject_or_park`]'s doc for why only that token needs racing
/// here (the broker token already races inside `enqueue`). The caller folds
/// this into the same requeue a `Redeliver` flush uses, rather than losing
/// the message. A *broker*-shutdown cut is never handed back: the requeue it
/// would feed lands on a queue nothing drains, so those entries are settled
/// as lost instead ([`lost_to_broker_shutdown`]), broker precedence exactly
/// as inside [`route_reject_or_survive`].
async fn publish_parked(
    flush: &InMemoryFlushCtx<'_>,
    parked: &mut Vec<(u64, Envelope, metrics::FailReason)>,
) -> Vec<Unpublished> {
    let mut unpublished = Vec::new();
    for (ordinal, envelope, reason) in parked.drain(..) {
        if flush.broker_shutdown.is_cancelled() {
            let pending = metrics::pending_discard(flush.topic, flush.group, reason, true);
            lost_to_broker_shutdown(flush.topology, reason.as_label(), pending);
            continue;
        }
        if flush.shutdown.is_cancelled() {
            // The failure was counted at ingest (`ingest_envelope`'s
            // `record_failed`); only a discard could still be owed.
            unpublished.push(Unpublished {
                ordinal,
                envelope,
                reason,
                failure_counted: true,
            });
            continue;
        }
        let pending = metrics::pending_discard(flush.topic, flush.group, reason, true);
        if let Some((ordinal, envelope)) =
            route_reject_or_park(flush, ordinal, envelope, reason.as_label(), pending).await
        {
            unpublished.push(Unpublished {
                ordinal,
                envelope,
                reason,
                failure_counted: true,
            });
        }
    }
    unpublished
}

/// Route one terminal envelope to the DLQ, racing the *per-consumer*
/// shutdown token against the publish so a full DLQ with nothing draining it
/// cannot wedge a cancelled consumer's flush indefinitely.
///
/// The *broker* token needs no race here: `route_reject` → `enqueue` already
/// races it internally, so a broker close unblocks this on its own. Only the
/// per-consumer token lacks that escape hatch — `enqueue` has never heard of
/// it — which is exactly what left `with_shutdown` inert for a `DeadLetter`
/// or parked-drop flush stuck behind a full DLQ: the per-consumer token could
/// fire all day and this publish would keep waiting.
///
/// Returns `None` when the publish completed (landed in the DLQ, or was lost
/// to a DLQ-enqueue failure — either way [`resolve_reject`] already settled
/// `pending`). Returns `Some((ordinal, envelope))` when the per-consumer
/// token won the race instead: the failure is already counted (`pending` was
/// created before this call), but the message itself never reached the DLQ,
/// so it survives to be re-rejected after restart rather than being lost —
/// `pending.survived()` records that, and the original envelope (not the
/// clone handed to the abandoned publish) comes back for the caller to
/// requeue.
async fn route_reject_or_park(
    flush: &InMemoryFlushCtx<'_>,
    ordinal: u64,
    envelope: Envelope,
    reason: &str,
    pending: metrics::PendingDiscard,
) -> Option<(u64, Envelope)> {
    route_reject_or_survive(
        flush.broker,
        flush.topology,
        flush.shutdown,
        envelope,
        reason,
        pending,
    )
    .await
    .map(|env| (ordinal, env))
}

/// The shared core of every per-consumer-token DLQ-publish race: batch
/// ([`route_reject_or_park`]), the unsequenced `Dlq` arm ([`route_outcome`])
/// and the sequenced terminal routing ([`route_reject_sequenced`]) all funnel
/// through here, so the single-message paths cannot drift from the batch
/// mechanics again.
///
/// An already-cancelled token skips the publish attempt entirely — the same
/// per-envelope pre-check [`publish_parked`] does — which also keeps the
/// outcome deterministic when both select arms would be ready at once.
///
/// Returns `None` when the publish completed (landed or was lost —
/// [`resolve_reject`] already settled `pending` either way). Returns
/// `Some(envelope)` when the per-consumer token cut the wait instead: the
/// failure is already counted, `pending.survived()` records that the message
/// still exists, and the original envelope (not the clone handed to the
/// abandoned publish) comes back for the caller to requeue. The abandoned
/// publish cannot land later: `enqueue`'s push-to-return tail is await-free,
/// so a select branch dropped at a suspension point is always still pre-push.
///
/// Broker shutdown takes precedence over a per-consumer cut, on both the
/// pre-check and the select arm: a survivor handed back with the broker
/// already shutting down would be requeued onto a queue nothing drains,
/// where the broker's `Arc<QueueState>` drop destroys it with no log and no
/// count. It is settled as lost instead — `resolve_reject(false, ..)`, the
/// same accounting the enqueue-failure path inside [`route_reject`] gets —
/// so the outcome no longer depends on which ready arm the unbiased
/// `select!` happens to pick when both tokens cancel in the same poll gap.
async fn route_reject_or_survive(
    broker: &InMemoryBroker,
    topology: &'static QueueTopology,
    shutdown: &CancellationToken,
    envelope: Envelope,
    reason: &str,
    pending: metrics::PendingDiscard,
) -> Option<Envelope> {
    let broker_shutdown = broker.shutdown_token();
    if shutdown.is_cancelled() {
        if broker_shutdown.is_cancelled() {
            lost_to_broker_shutdown(topology, reason, pending);
            return None;
        }
        pending.survived();
        return Some(envelope);
    }
    tokio::select! {
        reached_dlq = route_reject(broker, topology, envelope.clone(), reason) => {
            resolve_reject(reached_dlq, pending);
            None
        }
        () = shutdown.cancelled() => {
            if broker_shutdown.is_cancelled() {
                lost_to_broker_shutdown(topology, reason, pending);
                return None;
            }
            pending.survived();
            Some(envelope)
        }
    }
}

/// Settle a terminal envelope as lost to broker shutdown instead of handing
/// it back as a survivor: a survivor is folded into the caller's requeue,
/// and a requeue onto a shutting-down broker parks the message on a queue
/// nothing drains, where the broker's `Arc<QueueState>` drop destroys it
/// with no log and no count. `resolve_reject(false, ..)` is the same
/// accounting the DLQ-enqueue failure path inside [`route_reject`] gets.
///
/// Shared by [`route_reject_or_survive`] (pre-check and select arm) and the
/// per-envelope batch pre-checks in [`publish_parked`] and
/// [`flush_inmemory_batch`]'s `DeadLetter` loop, so the batch loops cannot
/// drift from the single-message broker-precedence rule again.
fn lost_to_broker_shutdown(
    topology: &'static QueueTopology,
    reason: &str,
    pending: metrics::PendingDiscard,
) {
    tracing::warn!(
        queue = topology.queue(),
        reason,
        "broker shut down during a cut DLQ publish — message lost"
    );
    resolve_reject(false, pending);
}

/// Release `n` popped-but-unsettled envelopes back to the queue's in-flight
/// count. Called exactly once per flush, for `flush_len()` envelopes — see
/// [`run_batch_impl`]'s doc for the balance invariant this maintains.
fn release_in_flight(queue: &QueueState, n: u64) {
    if n > 0 {
        queue.in_flight.fetch_sub(n, Ordering::Release);
    }
}

/// One envelope held back from a terminal flush for the post-flush requeue,
/// carrying what its loss accounting needs should broker shutdown land
/// before that requeue runs (see [`requeue_unpublished`]).
struct Unpublished {
    /// Pop ordinal, for restoring arrival order across the handled/parked
    /// split before the requeue.
    ordinal: u64,
    envelope: Envelope,
    /// The fail reason this envelope's terminal route was decided under —
    /// keeps a late loss's discard label truthful.
    reason: metrics::FailReason,
    /// Whether `messages_failed_total` already counted this envelope —
    /// ingest counted parked drops, `record_terminal` counted attempted
    /// publishes. Only the `DeadLetter` loop's consumer-cut pre-check defers
    /// its count to the post-restart re-reject, so a late loss there owes
    /// the failure too, mirroring that loop's own broker-cut branch.
    failure_counted: bool,
}

/// Put terminal-settlement envelopes that never reached the DLQ (shutdown won
/// the race in [`route_reject_or_park`], or a pre-check skipped the attempt)
/// back onto the main queue instead of losing them — the same
/// requeue-then-release ordering `Redeliver` uses (see its own comment):
/// every entry is marked redelivered and restored to arrival order first,
/// then handed to `requeue_front` before the caller releases the flush's
/// `in_flight` slots, so a consumer cancelled mid-flush never has a window
/// where the message is counted nowhere.
///
/// Broker shutdown takes precedence, re-checked here because entries
/// accumulate across the whole flush: one collected before the broker token
/// fired would otherwise be requeued onto a queue nothing pops again, where
/// the broker's `Arc<QueueState>` drop destroys it with no log and no count.
/// Those are settled as lost instead — the batch twin of
/// [`requeue_survivors`]'s late check, with each entry's [`Unpublished`]
/// fields keeping the accounting exact. Only the microscopic window inside
/// `requeue_front`'s own lock acquisition remains, the same one the
/// `Redeliver` arm's comment accepts as inherent.
async fn requeue_unpublished(flush: &InMemoryFlushCtx<'_>, mut unpublished: Vec<Unpublished>) {
    if flush.broker_shutdown.is_cancelled() {
        let has_dlq = flush.topology.dlq().is_some();
        for entry in unpublished {
            let pending = if entry.failure_counted {
                metrics::pending_discard(flush.topic, flush.group, entry.reason, has_dlq)
            } else {
                metrics::record_terminal(flush.topic, flush.group, entry.reason, has_dlq)
            };
            lost_to_broker_shutdown(flush.topology, entry.reason.as_label(), pending);
        }
        return;
    }
    unpublished.sort_unstable_by_key(|entry| entry.ordinal);
    let mut envs: Vec<Envelope> = unpublished
        .into_iter()
        .map(|entry| entry.envelope)
        .collect();
    for env in &mut envs {
        env.mark_redelivery();
    }
    flush.broker.requeue_front(flush.queue, envs).await;
}

/// Shared tail for `Commit`, `DeadLetter` and the all-dropped empty-batch
/// case: publish whatever pre-handler drops are still parked, requeue
/// anything that publish could not land because shutdown won the race
/// (folded together with `already_unpublished`, which `DeadLetter` uses to
/// pass in its own handled-envelope remainder), release the flush's
/// `in_flight` slots, reset the redelivery backoff (this flush retired
/// cleanly enough to reach here, so the next `Redeliver` starts escalating
/// from the beginning again), and clear the batch for the next one.
/// `Redeliver` keeps its own ending — no backoff reset, and it requeues
/// unconditionally instead of only on a shutdown race.
async fn finish_terminal_flush<T: Topic>(
    flush: &InMemoryFlushCtx<'_>,
    batch: &mut InMemoryBatch<T>,
    flush_len: usize,
    redelivery_backoff: &mut Backoff,
    mut already_unpublished: Vec<Unpublished>,
) {
    let parked_unpublished = publish_parked(flush, &mut batch.parked).await;
    already_unpublished.extend(parked_unpublished);
    if !already_unpublished.is_empty() {
        requeue_unpublished(flush, already_unpublished).await;
    }
    release_in_flight(flush.queue, flush_len as u64);
    *redelivery_backoff = batch_redelivery_backoff();
    batch.clear();
}

/// Hands the buffered batch to the handler and applies the single returned
/// [`Outcome`] via the shared [`settle_batch_outcome`] classifier — the same
/// three-way split Kafka's `flush_batch` uses, with InMemory's own mechanics
/// in each arm:
///
/// - `Commit`: every parked pre-handler drop is published to the DLQ (or
///   discarded, with none declared) and the batch's envelopes are gone for
///   good — there is no broker ack that can still fail afterwards, so
///   retirement is immediate. See `route_reject`'s doc and
///   [`crate::backend::broadcast::settle_broadcast_outcome`]'s sibling
///   rationale (`src/backend/broadcast.rs:134-142`) for why an in-process
///   backend can settle without waiting on a commit result.
/// - `DeadLetter`: terminal, exactly as every other reject path — every
///   *handled* message is individually routed to the DLQ (or discarded) via
///   [`resolve_reject`], the same settling every other InMemory reject path
///   uses, then the parked pre-handler drops are published the same way
///   `Commit` publishes them. Either loop can be cut short by the
///   per-consumer shutdown token racing a publish stuck on a full DLQ (see
///   [`route_reject_or_park`]); whatever that leaves unpublished is requeued
///   rather than lost — unless broker shutdown lands before the requeue, in
///   which case it is settled as lost (see [`finish_terminal_flush`] and
///   [`requeue_unpublished`]).
/// - `Redeliver`: the whole batch — handled envelopes plus parked ones,
///   sorted back into arrival order by pop ordinal — goes back to
///   the front of the queue via `InMemoryBroker::requeue_front`, so the next
///   pop sees it again instead of it being silently skipped. Retry counters
///   are **not** incremented: this models Kafka's seek-back, not a
///   republish, and there is no per-batch retry budget either way (see
///   [`crate::backend::batch_consumer::BatchSettlement`]'s doc). Every
///   requeued envelope is marked redelivered — the batch-wide mirror of the
///   single-message `Defer` nak-in-place convention (see
///   `schedule_redelivery`) — since a seek-back is exactly that: the same
///   message, handed out one more time.
///
/// Every branch — including the empty-batch one below — releases exactly
/// `flush_len()` envelopes back to `queue.in_flight`, whether or not each one
/// had a surviving envelope to redeliver: a no-DLQ pre-handler drop was
/// already destroyed the moment it was popped (nothing retains it — see
/// [`InMemoryBatch::drop_message`]), but its `in_flight` increment from
/// `pop_one` is still outstanding until this flush resolves it.
async fn flush_inmemory_batch<T, H>(
    flush: &InMemoryFlushCtx<'_>,
    handler: &H,
    ctx: &H::Context,
    batch: &mut InMemoryBatch<T>,
    redelivery_backoff: &mut Backoff,
) where
    T: Topic,
    H: BatchMessageHandler<T>,
{
    let flush_len = batch.flush_len();
    if flush_len == 0 {
        return;
    }
    let batch_size = batch.messages.len();

    // Every message in this flush was dropped pre-handler. Nothing to hand
    // the handler, but the parked ones (if any survived to be parked) still
    // need publishing, and every popped envelope still needs its in-flight
    // slot released.
    if batch_size == 0 {
        finish_terminal_flush(flush, batch, flush_len, redelivery_backoff, Vec::new()).await;
        return;
    }

    let messages = batch.take_messages();
    let outcome = invoke_batch_handler(
        || handler.handle_batch(messages, ctx),
        flush.handler_timeout,
        flush.handler_timeout_outcome.clone(),
        flush.topic,
        flush.group,
        batch_size as u64,
    )
    .await;

    match settle_batch_outcome(&outcome) {
        BatchSettlement::Commit => {
            finish_terminal_flush(flush, batch, flush_len, redelivery_backoff, Vec::new()).await;
        }
        BatchSettlement::DeadLetter => {
            let has_dlq = flush.topology.dlq().is_some();
            let mut unpublished: Vec<Unpublished> = Vec::new();
            for (ordinal, envelope) in batch.envelopes.drain(..) {
                // Either shutdown token may already have fired between
                // envelopes — stop attempting new publishes rather than
                // starting one only to lose the race anyway. A broker-cut
                // envelope is settled as lost (the reject still counts:
                // the handler did fail it, and it will never be redelivered
                // to try again); a consumer-cut one is collected for the
                // requeue below, same broker-precedence split as
                // `route_reject_or_survive` and `publish_parked`.
                if flush.broker_shutdown.is_cancelled() {
                    let pending = metrics::record_terminal(
                        flush.topic,
                        flush.group,
                        metrics::FailReason::Rejected,
                        has_dlq,
                    );
                    lost_to_broker_shutdown(flush.topology, "rejected", pending);
                    continue;
                }
                if flush.shutdown.is_cancelled() {
                    // No metrics yet: a requeued entry is re-rejected (and
                    // counted) after restart, so counting here would double
                    // it. `failure_counted: false` tells a late loss it
                    // still owes the failure, like the broker-cut branch
                    // above.
                    unpublished.push(Unpublished {
                        ordinal,
                        envelope,
                        reason: metrics::FailReason::Rejected,
                        failure_counted: false,
                    });
                    continue;
                }
                let pending = metrics::record_terminal(
                    flush.topic,
                    flush.group,
                    metrics::FailReason::Rejected,
                    has_dlq,
                );
                // InMemory owns the envelope outright and retires it the
                // instant the publish resolves — there is no separate broker
                // ack that could still fail, so the discard settles now
                // instead of waiting on one. Same rationale as
                // `settle_broadcast_outcome`'s immediate confirm
                // (`src/backend/broadcast.rs:134-142`). Racing the
                // per-consumer shutdown token here is what keeps
                // `with_shutdown` from being inert against a full DLQ — see
                // `route_reject_or_park`'s doc.
                if let Some((ordinal, envelope)) =
                    route_reject_or_park(flush, ordinal, envelope, "rejected", pending).await
                {
                    unpublished.push(Unpublished {
                        ordinal,
                        envelope,
                        reason: metrics::FailReason::Rejected,
                        failure_counted: true,
                    });
                }
            }
            finish_terminal_flush(flush, batch, flush_len, redelivery_backoff, unpublished).await;
        }
        BatchSettlement::Redeliver => {
            let delay = next_redelivery_delay(redelivery_backoff);
            tracing::warn!(
                queue = flush.topology.queue(),
                batch_size,
                ?outcome,
                delay_ms = delay.as_millis() as u64,
                "batch handler returned a non-Ack outcome, redelivering the whole batch"
            );

            // Restore arrival order across the handled/parked split: both
            // lists carry the pop ordinal, and ordinals are unique, so one
            // sort puts poison parked mid-batch back in its true position
            // instead of permanently behind messages that arrived after it.
            // Skipped when nothing was parked — the common clean-`Retry`
            // case — because `envelopes` is already in arrival order on its
            // own: `push` only ever appends, so with no interleaved
            // `drop_message` calls there is no gap for a sort to close.
            let parked_was_empty = batch.parked.is_empty();
            let mut tagged: Vec<(u64, Envelope)> = batch.envelopes.drain(..).collect();
            tagged.extend(
                batch
                    .parked
                    .drain(..)
                    .map(|(ordinal, env, _reason)| (ordinal, env)),
            );
            if !parked_was_empty {
                tagged.sort_unstable_by_key(|&(ordinal, _)| ordinal);
            }
            batch.clear();
            let mut to_requeue: Vec<Envelope> = tagged.into_iter().map(|(_, env)| env).collect();
            for env in &mut to_requeue {
                env.mark_redelivery();
            }

            // Requeue BEFORE the backoff sleep: from here on the batch lives
            // in the queue again, so aborting this task mid-backoff (a
            // JoinHandle::abort, a timeout around `run`, an outer select)
            // cannot destroy it — only the microscopic window inside
            // `requeue_front`'s own lock acquisition remains, which is
            // inherent to an in-process consumer owning its envelopes.
            // Requeue also precedes the `in_flight` release: releasing first
            // would open a window where the queue reports zero backlog and
            // zero in-flight while the batch sits in a local Vec, nowhere a
            // depth sampler or autoscaler can see it; releasing after
            // briefly overstates `in_flight` instead, the safe direction for
            // a scaler to be wrong in.
            flush.broker.requeue_front(flush.queue, to_requeue).await;
            release_in_flight(flush.queue, flush_len as u64);

            // The sleep still paces THIS consumer — its next pop happens
            // after the delay — but no longer holds the batch hostage; a
            // sibling consumer on the same queue may pick the messages up
            // meanwhile, exactly as a Kafka rebalance may reassign a
            // seeked-back partition. Shutdown (either token) cuts only the
            // delay: a wedged handler must not add the full escalated
            // backoff to every stop.
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                () = flush.shutdown.cancelled() => {}
                () = flush.broker_shutdown.cancelled() => {}
            }
        }
    }
}

/// [`BatchConsumerImpl::run_batch`](crate::backend::BatchConsumerImpl) for
/// InMemory. Mirrors Kafka's `run_batch_inner`'s *semantics* — size/age
/// flush triggers, pre-handler oversize/undecodable drops, one DLQ copy per
/// commit, whole-batch redelivery — over InMemory's own mechanics: a
/// `VecDeque` buffer instead of partition offsets, `requeue_front` instead of
/// a seek, immediate settlement instead of a commit round trip.
///
/// # Loop shape
///
/// Each iteration first flushes if `flush_len() >= max_batch_size` (checked
/// *before* selecting, so a size-triggered flush doesn't wait on the next
/// event) and otherwise `select!`s over shutdown, the broker's own shutdown,
/// the armed age deadline, and [`pop_one`] — which itself awaits only when
/// the buffer is genuinely empty (see its doc). The deadline and size cap are
/// re-checked between iterations; one select wake may ingest more than the
/// single popped envelope, since [`pop_one`] winning the race is immediately
/// followed by an opportunistic drain of up to the remaining size headroom
/// (see that code's own comment) — but never past the size cap, which the
/// next iteration's `flush_len() >= max_batch_size` check enforces before
/// selecting again.
///
/// # `in_flight` balance
///
/// Every envelope [`pop_one`] pops increments `queue.in_flight` exactly
/// once. It is decremented exactly once, by [`release_in_flight`], on
/// whichever settlement resolves it: `Commit` and `DeadLetter` release the
/// whole flush once their DLQ work is done, `Redeliver` releases it at
/// `requeue_front` (the envelope is back in the buffer, no longer "in
/// flight"). A pre-handler drop with no DLQ is destroyed immediately, before
/// any of these — see [`InMemoryBatch::drop_message`] — but its `in_flight`
/// slot is still only released when its batch's flush resolves, keeping the
/// increments and decrements paired 1:1 regardless of which path retired the
/// envelope.
///
/// Unlike the single-message consumer path, there is no `processing` flag to
/// mirror here: `BatchConsumerOptionsInner` carries none — batch consumption
/// is not registered with a coordinated-group registry, so nothing reads it.
/// `in_flight` is the signal an autoscaler or queue-depth sampler has for
/// this consumer.
///
/// `options.max_reconnect_attempts` is a documented no-op here: it exists on
/// `BatchConsumerOptionsInner` for trait-shape parity with Kafka, but there is
/// nothing to reconnect to for an in-process broker, exactly as on every
/// other InMemory consumer path.
///
/// # A full DLQ can stall a `DeadLetter` flush
///
/// DLQ publishes go through the same `route_reject` → `enqueue` path every
/// InMemory reject uses, and `enqueue` itself only waits for DLQ capacity
/// racing the *broker* shutdown token — a pre-existing property of that
/// shared path, not something this loop adds. What the batch path changes is
/// scale: one `DeadLetter` flush (or a `Commit`/empty-batch flush with
/// parked pre-handler drops) can need up to `max_batch_size` DLQ slots
/// back-to-back, so a DLQ sized below the batch, with nothing draining it,
/// wedges the flush. `route_reject_or_park` closes the other half of that:
/// it races the *per-consumer* `shutdown` token around each publish, so
/// cancelling this one consumer unblocks it without needing
/// `broker.close()` — whatever the wedge left unpublished is requeued (see
/// [`finish_terminal_flush`]) rather than destroyed by, say, a cooperative-
/// stop wrapper's `abort()` timing out on this flush. Size the DLQ at or
/// above `max_batch_size`, or run a DLQ drain, when using `Outcome::Reject`
/// (or a `Reject` timeout outcome) with batches — this only bounds how the
/// wedge ends, not whether one happens.
pub(crate) async fn run_batch_impl<T, H>(
    broker: InMemoryBroker,
    handler: H,
    ctx: H::Context,
    options: BatchConsumerOptionsInner,
) -> Result<()>
where
    T: NotSequenced,
    H: BatchMessageHandler<T>,
{
    // No `validate_batch_topic` call here, unlike Kafka's `run_batch_inner`:
    // this function has exactly one caller, `run_batch_with_inner`, which is
    // itself only reachable through `BatchConsumerImpl::run_batch` — the
    // generic `BatchConsumer::run` wrapper already ran the guard before
    // calling in. InMemory has no separate inherent `run_batch` bypassing
    // that wrapper the way Kafka's does, so a second check here would only
    // ever repeat the first.
    let topology = T::topology();
    let queue_name = topology.queue();
    let queue = broker.lookup(queue_name)?;
    let broker_shutdown = broker.shutdown_token().clone();
    let shutdown = options.shutdown.clone();
    let group = options.consumer_group.clone();
    let max_batch_size = options.max_batch_size.max(1);
    let max_batch_age = options.max_batch_age;
    let max_message_size = options.max_message_size;
    let handler_timeout = options.handler_timeout;
    let handler_timeout_outcome = options.handler_timeout_outcome.clone();

    let flush_ctx = InMemoryFlushCtx {
        broker: &broker,
        topology,
        queue: &queue,
        topic: queue_name,
        group: group.as_deref(),
        shutdown: &shutdown,
        broker_shutdown: &broker_shutdown,
        handler_timeout,
        handler_timeout_outcome,
    };

    let has_dlq = topology.dlq().is_some();
    let mut batch: InMemoryBatch<T> = InMemoryBatch::new(max_batch_size);
    let mut deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut redelivery_backoff = batch_redelivery_backoff();

    tracing::info!(
        queue = queue_name,
        max_batch_size,
        ?max_batch_age,
        "InMemory batch consumer started"
    );

    loop {
        if batch.flush_len() >= max_batch_size {
            flush_inmemory_batch(
                &flush_ctx,
                &handler,
                &ctx,
                &mut batch,
                &mut redelivery_backoff,
            )
            .await;
            deadline = None;
            continue;
        }

        let sleep_until_deadline = async {
            match deadline.as_mut() {
                Some(d) => d.await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            biased;
            () = shutdown.cancelled() => {
                if !batch.is_empty() {
                    flush_inmemory_batch(&flush_ctx, &handler, &ctx, &mut batch, &mut redelivery_backoff).await;
                }
                tracing::info!(queue = queue_name, "shutdown signal received, InMemory batch consumer stopped");
                return Ok(());
            }
            () = broker_shutdown.cancelled() => {
                if !batch.is_empty() {
                    flush_inmemory_batch(&flush_ctx, &handler, &ctx, &mut batch, &mut redelivery_backoff).await;
                }
                return Ok(());
            }
            () = sleep_until_deadline => {
                flush_inmemory_batch(&flush_ctx, &handler, &ctx, &mut batch, &mut redelivery_backoff).await;
                deadline = None;
            }
            env = pop_one(&queue) => {
                if deadline.is_none() {
                    deadline = Some(Box::pin(tokio::time::sleep(max_batch_age)));
                }
                ingest_envelope::<T>(&mut batch, env, max_message_size, queue_name, group.as_deref(), has_dlq);

                // Opportunistic drain: now that this task is already awake and
                // holding no lock, grab whatever else is sitting in the buffer
                // right now — up to the remaining size headroom — under one
                // lock acquisition rather than looping back through the outer
                // `select!` (and its `Notify` round trip) once per envelope.
                // `drain_up_to` sizes its allocation after locking (an empty
                // buffer costs nothing) and applies the `in_flight` increment
                // while still holding the guard, so a stats reader can never
                // observe the drained envelopes counted in neither backlog
                // nor in-flight. The deadline and size cap are still
                // re-checked at the top of the next iteration either way.
                //
                // Gated on `headroom > 0`: the pop above may already have
                // filled the batch exactly (`max_batch_size == 1`, or the
                // last slot), and `drain_up_to` still takes the buffer lock
                // even when it has nothing to do — a lock this iteration has
                // no other reason to pay for.
                let headroom = max_batch_size.saturating_sub(batch.flush_len());
                if headroom > 0 {
                    for env in queue.drain_up_to(headroom) {
                        ingest_envelope::<T>(&mut batch, env, max_message_size, queue_name, group.as_deref(), has_dlq);
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Handler invocation
// ---------------------------------------------------------------------------

/// Prepare a message for handling: validate size and deserialize.
///
/// Returns `Err(reason)` when the message must be rejected before the handler
/// runs. The failure is deliberately *not* recorded here. Both rejections are
/// terminal — a message that is too large or does not decode will be no
/// smaller and no more decodable on redelivery — so they land in the same
/// reject funnel as a handler `Reject`, and that funnel records the terminal
/// metric. Recording here as well is how the same message came to increment
/// `messages_failed_total` twice, once as `oversize`/`deserialize` and again
/// as `rejected`, and to be discarded under `reason="rejected"` — which hides
/// the actual cause from exactly the alert that needs it.
fn prepare_message<T: Topic>(
    env: &Envelope,
    max_size: Option<usize>,
    topic: &str,
    group: Option<&str>,
) -> std::result::Result<(T::Message, MessageMetadata), metrics::FailReason> {
    metrics::record_message_size(topic, group, env.payload.len());

    if let Err(e) = validate_message_size(env.payload.len(), max_size) {
        tracing::warn!(error = %e, "rejecting oversized message");
        return Err(metrics::FailReason::Oversize);
    }

    let message: T::Message =
        match <T::Codec as crate::Codec<T::Message>>::decode_owned(env.payload.clone()) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = %e, "failed to deserialize message — rejecting");
                return Err(metrics::FailReason::Deserialize);
            }
        };

    Ok((message, metadata_from(env)))
}

/// A handler outcome plus, when the message never reached the handler, the
/// reason it was rejected.
///
/// `Some(reason)` overrides the reason the terminal funnel would otherwise
/// derive from [`decide_retry`], which only knows that the outcome was
/// `Reject` and would label an oversize or undecodable message `rejected`.
type Handled = (Outcome, Option<metrics::FailReason>);

/// Await the handler with an optional timeout, resolving a timeout through
/// [`handler_timeout_outcome`].
#[allow(clippy::too_many_arguments)]
async fn run_handler<T, H>(
    handler: &H,
    ctx: &H::Context,
    message: T::Message,
    metadata: MessageMetadata,
    timeout_opt: Option<Duration>,
    timeout_outcome: Option<&Outcome>,
    topic: &str,
    group: Option<&str>,
) -> Outcome
where
    T: Topic,
    H: MessageHandler<T>,
{
    match timeout_opt {
        Some(timeout_dur) => {
            match timeout_lazy(timeout_dur, handler.handle(message, metadata, ctx)).await {
                Ok(o) => o,
                Err(_) => {
                    let resolved = handler_timeout_outcome(timeout_outcome.cloned());
                    tracing::warn!(timeout = ?timeout_dur, outcome = ?resolved, "handler timed out");
                    metrics::record_failed(topic, group, metrics::FailReason::Timeout);
                    resolved
                }
            }
        }
        None => handler.handle(message, metadata, ctx).await,
    }
}

/// Direct handler invocation. The caller is responsible for catching panics
/// (the concurrent path wraps it in `catch_unwind`).
#[allow(clippy::too_many_arguments)]
async fn invoke_handler<T, H>(
    handler: &H,
    ctx: &H::Context,
    env: &Envelope,
    max_size: Option<usize>,
    timeout_opt: Option<Duration>,
    timeout_outcome: Option<&Outcome>,
    topic: &str,
    group: Option<&str>,
) -> Handled
where
    T: Topic,
    H: MessageHandler<T>,
{
    let (message, metadata) = match prepare_message::<T>(env, max_size, topic, group) {
        Ok(pair) => pair,
        Err(reason) => return (Outcome::Reject, Some(reason)),
    };

    let _inflight = metrics::InflightGuard::from_refs(topic, group);
    let start = std::time::Instant::now();
    let outcome = run_handler::<T, H>(
        handler,
        ctx,
        message,
        metadata,
        timeout_opt,
        timeout_outcome,
        topic,
        group,
    )
    .await;
    let elapsed = start.elapsed().as_secs_f64();
    metrics::record_consumed(topic, group, &outcome);
    metrics::record_processing_duration(topic, group, &outcome, elapsed);
    (outcome, None)
}

/// Runs the handler with panic-catching and shutdown-awareness for paths
/// that do not catch panics themselves (the FIFO shard loop). Returns `None`
/// when shutdown cancels the in-flight handler — the caller must drop the
/// message. Losing the `select!` to shutdown drops the call, which cancels
/// it at its next yield.
#[allow(clippy::too_many_arguments)]
async fn invoke_handler_caught<T, H>(
    handler: &H,
    ctx: &H::Context,
    env: &Envelope,
    max_size: Option<usize>,
    timeout_opt: Option<Duration>,
    timeout_outcome: Option<&Outcome>,
    shutdown: &CancellationToken,
    broker_shutdown: &CancellationToken,
    topic: &str,
    group: Option<&str>,
) -> Option<Handled>
where
    T: Topic,
    H: MessageHandler<T>,
{
    let (message, metadata) = match prepare_message::<T>(env, max_size, topic, group) {
        Ok(pair) => pair,
        Err(reason) => return Some((Outcome::Reject, Some(reason))),
    };
    // Built inside the guard, so a panic while creating the future is caught
    // like one raised from it.
    let call = shared_invoke_handler(
        async { handler.handle(message, metadata, ctx).await },
        timeout_opt,
        timeout_outcome,
        topic,
        group,
    );
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => None,
        _ = broker_shutdown.cancelled() => None,
        outcome = call => Some((outcome, None)),
    }
}

// ---------------------------------------------------------------------------
// Metadata helpers
// ---------------------------------------------------------------------------

fn message_id_of(headers: &HashMap<String, String>) -> &str {
    headers.get(X_MESSAGE_ID).map(String::as_str).unwrap_or("")
}

/// Log a message the in-process broker destroyed at shutdown.
///
/// These drops are deliberately not counted in `messages_failed_total` (see
/// [`metrics::FailReason`]), so this log line is the *only* evidence they
/// happened — which is why every arm that destroys the sole envelope has to
/// call it, and has to carry the message id.
///
/// Takes the id as `&str` rather than the headers because the arm that needs
/// it most fires *after* the envelope was moved into `enqueue`; the caller
/// hoists the id before the move.
fn warn_shutdown_drop(shard_name: &str, key: &str, message_id: &str, reason: &'static str) {
    tracing::warn!(
        shard = %shard_name,
        %key,
        %message_id,
        "{reason}"
    );
}

fn metadata_from(env: &Envelope) -> MessageMetadata {
    let retry_count = get_retry_count(&env.headers);
    let delivery_id = env
        .headers
        .get(X_MESSAGE_ID)
        .cloned()
        .unwrap_or_else(String::new);
    MessageMetadata {
        retry_count,
        delivery_id,
        redelivered: retry_count > 0,
        delivery_count: Some(env.delivery_count),
        // The in-process broker models a queue, not a partitioned log.
        partition: None,
        offset: None,
        timestamp_ms: None,
        headers: Arc::new(env.headers.clone()),
    }
}

fn dead_metadata_from(env: &Envelope) -> DeadMessageMetadata {
    let message = metadata_from(env);
    DeadMessageMetadata {
        reason: env.headers.get(X_DEATH_REASON).cloned(),
        original_queue: env.headers.get(X_ORIGINAL_QUEUE).cloned(),
        death_count: env
            .headers
            .get(X_DEATH_COUNT)
            .and_then(|s| s.parse().ok())
            .unwrap_or(1),
        message,
    }
}

fn get_retry_count(headers: &HashMap<String, String>) -> u32 {
    headers
        .get(X_RETRY_COUNT)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

fn set_retry_count(headers: &mut HashMap<String, String>, count: u32) {
    headers.insert(X_RETRY_COUNT.to_string(), count.to_string());
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    use bytes::Bytes;

    use super::*;
    use crate::backends::inmemory::client::{Envelope, InMemoryConfig};
    use crate::codec::{JsonCodec, RawBytesCodec};
    use crate::define_topic;
    use crate::topology::TopologyBuilder;

    fn broadcast_topology() -> &'static QueueTopology {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        TOPOLOGY.get_or_init(|| {
            TopologyBuilder::new("deferred-teardown-broadcast")
                .broadcast()
                .build()
        })
    }

    fn envelope(body: &'static [u8]) -> Envelope {
        Envelope::new(Bytes::from_static(body), HashMap::new())
    }

    fn requeue_topology() -> &'static QueueTopology {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        TOPOLOGY.get_or_init(|| {
            TopologyBuilder::new("simultaneous-shutdown-enqueue")
                .allow_message_loss()
                .build()
        })
    }

    /// When the broker token and the per-consumer token cancel in the same
    /// poll gap while a redelivery enqueue is parked on a full queue, both
    /// the enqueue's internal broker-shutdown `Err` and the per-consumer arm
    /// become ready together, and `select!` picks between them at random.
    /// Broker shutdown must win regardless of the pick: the message is
    /// dropped, never requeued onto a broker that is already gone — the same
    /// post-select re-check the backoff stage above already performs.
    ///
    /// The loop makes the unbiased pick statistical: pre-fix, each iteration
    /// requeues with probability ~1/2, so 64 iterations fail with
    /// overwhelming probability. Post-fix every iteration drops. The
    /// current-thread test runtime is load-bearing — it guarantees the
    /// redelivery task is not polled between the two cancellations.
    #[tokio::test]
    async fn broker_shutdown_wins_a_simultaneous_enqueue_cut() {
        for _ in 0..64 {
            let broker = InMemoryBroker::with_config(InMemoryConfig {
                default_capacity: 1,
            });
            let queue = broker.declare("simultaneous-shutdown-enqueue");
            broker
                .enqueue(&queue, envelope(b"fills-capacity"))
                .await
                .expect("fill queue to capacity");

            let consumer_shutdown = CancellationToken::new();
            let redeliveries = TaskTracker::new();
            schedule_redelivery(
                &broker,
                requeue_topology(),
                &queue,
                envelope(b"survivor"),
                true,
                &consumer_shutdown,
                None,
                &redeliveries,
            );
            redeliveries.close();

            // Let the task sleep out the zero-delay backoff and park on the
            // full-queue enqueue select.
            tokio::time::sleep(Duration::from_millis(20)).await;

            broker.shutdown();
            consumer_shutdown.cancel();
            redeliveries.wait().await;

            assert_eq!(
                queue.buffer().len(),
                1,
                "a redelivery cut simultaneously with broker shutdown must be \
                 dropped, not requeued onto the shut-down broker"
            );
        }
    }

    /// A deferred delivery parked on a full private broadcast buffer must stop
    /// owning that buffer when the subscriber leaves. Broker shutdown is not a
    /// substitute: the broker may continue serving unrelated subscriptions.
    #[tokio::test]
    async fn unsubscribe_cancels_a_blocked_broadcast_redelivery() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 1,
        });
        let subscription = broker.broadcast_subscribe("deferred-teardown-broadcast");
        let source = Arc::clone(subscription.queue());

        broker
            .enqueue(&source, envelope(b"fills-capacity"))
            .await
            .expect("fill private buffer");
        let source_weak = Arc::downgrade(&source);

        let consumer_shutdown = CancellationToken::new();
        let redeliveries = TaskTracker::new();
        schedule_redelivery(
            &broker,
            broadcast_topology(),
            &source,
            envelope(b"deferred"),
            false,
            &consumer_shutdown,
            Some(subscription.closed_token()),
            &redeliveries,
        );

        // Let the detached task reach the full-buffer capacity wait, then
        // remove every owner except that task.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(source);
        drop(subscription);
        drop(broker);

        tokio::time::timeout(Duration::from_secs(2), async {
            while source_weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("deferred task retained a departed subscriber's private queue");
    }

    fn dlq_topology() -> &'static QueueTopology {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        TOPOLOGY.get_or_init(|| {
            TopologyBuilder::new("simultaneous-shutdown-dlq")
                .dlq()
                .build()
        })
    }

    /// Both tokens already cancelled when the reject routes: the per-consumer
    /// pre-check must not hand back a survivor, because the caller's requeue
    /// would park it on a broker that is already shutting down, where nothing
    /// drains it and the queue's drop destroys it with no log and no count.
    /// Broker shutdown takes precedence: the message is settled as lost, the
    /// same way the DLQ-enqueue failure path reports it.
    #[tokio::test]
    async fn broker_shutdown_takes_precedence_over_a_cancelled_consumer_reject() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 4,
        });
        let topology = dlq_topology();
        broker.declare(topology.queue());
        broker.declare(topology.dlq().expect("topology declares a DLQ"));

        broker.shutdown();
        let consumer_shutdown = CancellationToken::new();
        consumer_shutdown.cancel();

        let pending =
            metrics::pending_discard(topology.queue(), None, metrics::FailReason::Rejected, true);
        let survivor = route_reject_or_survive(
            &broker,
            topology,
            &consumer_shutdown,
            envelope(b"reject-me"),
            "rejected",
            pending,
        )
        .await;
        assert!(
            survivor.is_none(),
            "a reject cut after broker shutdown must be dropped, not handed \
             back for a requeue onto the shut-down broker"
        );
    }

    /// When the broker token and the per-consumer token cancel in the same
    /// poll gap while a DLQ publish is parked on a full DLQ, both the
    /// enqueue's internal broker-shutdown `Err` and the per-consumer arm
    /// become ready together, and `select!` picks between them at random.
    /// Broker shutdown must win regardless of the pick — same statistical
    /// shape as `broker_shutdown_wins_a_simultaneous_enqueue_cut` above: 64
    /// current-thread iterations, pre-fix each returns a survivor with
    /// probability ~1/2.
    #[tokio::test]
    async fn broker_shutdown_wins_a_simultaneous_dlq_publish_cut() {
        for _ in 0..64 {
            let broker = InMemoryBroker::with_config(InMemoryConfig {
                default_capacity: 1,
            });
            let topology = dlq_topology();
            broker.declare(topology.queue());
            let dlq = broker.declare(topology.dlq().expect("topology declares a DLQ"));
            broker
                .enqueue(&dlq, envelope(b"fills-dlq"))
                .await
                .expect("fill DLQ to capacity");

            let consumer_shutdown = CancellationToken::new();
            let task = tokio::spawn({
                let broker = broker.clone();
                let shutdown = consumer_shutdown.clone();
                async move {
                    let pending = metrics::pending_discard(
                        topology.queue(),
                        None,
                        metrics::FailReason::Rejected,
                        true,
                    );
                    route_reject_or_survive(
                        &broker,
                        topology,
                        &shutdown,
                        envelope(b"reject-me"),
                        "rejected",
                        pending,
                    )
                    .await
                }
            });

            // Let the publish park on the full DLQ's capacity wait.
            tokio::time::sleep(Duration::from_millis(20)).await;

            broker.shutdown();
            consumer_shutdown.cancel();

            let survivor = task.await.expect("route task must not panic");
            assert!(
                survivor.is_none(),
                "a DLQ publish cut simultaneously with broker shutdown must \
                 be dropped, not handed back for a requeue onto the shut-down \
                 broker"
            );
        }
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    struct FifoMsg {
        id: u64,
    }

    fn fifo_republish_topology() -> &'static QueueTopology {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        TOPOLOGY.get_or_init(|| {
            TopologyBuilder::new("simultaneous-shutdown-fifo-republish")
                .sequenced(SequenceFailure::Skip)
                .routing_shards(1)
                .allow_message_loss()
                .build()
        })
    }

    struct FifoRepublishTopic;
    impl Topic for FifoRepublishTopic {
        type Message = FifoMsg;
        type Codec = JsonCodec;
        fn topology() -> &'static QueueTopology {
            fifo_republish_topology()
        }
        const SEQUENCE_KEY_FN: Option<fn(&Self::Message) -> String> = Some(Self::sequence_key);
    }
    impl SequencedTopic for FifoRepublishTopic {
        fn sequence_key(msg: &FifoMsg) -> String {
            msg.id.to_string()
        }
    }

    struct RetryHandler;
    impl MessageHandler<FifoRepublishTopic> for RetryHandler {
        type Context = ();
        async fn handle(&self, _: FifoMsg, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Retry
        }
    }

    /// The sequenced retry republish has the same simultaneous-cancellation
    /// race as the redelivery enqueue above: its `select!` races the enqueue
    /// (whose internal broker-shutdown `Err` arm drops and warns) against the
    /// per-consumer token, and when both tokens cancel in the same poll gap
    /// the unbiased pick can land on the per-consumer arm and requeue onto
    /// the shut-down broker. Broker shutdown must win regardless of the pick.
    #[tokio::test]
    async fn broker_shutdown_wins_a_simultaneous_sequenced_republish_cut() {
        for _ in 0..64 {
            let broker = InMemoryBroker::with_config(InMemoryConfig {
                default_capacity: 1,
            });
            let shard = broker.declare("simultaneous-shutdown-fifo-republish.shard.0");
            {
                // Two envelopes through a capacity-1 queue: popping the first
                // frees its slot, the second keeps the queue full when the
                // retry republish runs. Direct pushes (`requeue_front`-style,
                // capacity deliberately bypassed) — `enqueue` would await the
                // capacity this test needs exhausted.
                let mut buf = shard.buffer();
                buf.push_back(envelope(br#"{"id":1}"#));
                buf.push_back(envelope(br#"{"id":2}"#));
            }
            shard.ready.notify_one();

            let consumer_shutdown = CancellationToken::new();
            let options = ConsumerOptionsInner::defaults_with_shutdown(consumer_shutdown.clone());
            let handle = tokio::spawn(run_fifo_shard::<FifoRepublishTopic, RetryHandler>(
                broker.clone(),
                "simultaneous-shutdown-fifo-republish.shard.0".to_string(),
                Arc::clone(&shard),
                fifo_republish_topology(),
                SequenceFailure::Skip,
                Arc::new(RetryHandler),
                Arc::new(()),
                options,
                Arc::new(AtomicUsize::new(0)),
            ));

            // Let the shard pop the first message, run the `Retry` handler,
            // sleep out the zero-delay backoff, and park on the full-queue
            // republish enqueue.
            tokio::time::sleep(Duration::from_millis(20)).await;

            broker.shutdown();
            consumer_shutdown.cancel();
            handle.await.expect("shard task must not panic");

            assert_eq!(
                shard.buffer().len(),
                1,
                "a sequenced retry republish cut simultaneously with broker \
                 shutdown must be dropped, not requeued onto the shut-down \
                 broker"
            );
        }
    }

    /// Build the flush context the batch pre-check tests below drive
    /// directly — the same shape `run_batch_impl` threads through every
    /// flush.
    fn flush_ctx<'a>(
        broker: &'a InMemoryBroker,
        topology: &'static QueueTopology,
        queue: &'a Arc<QueueState>,
        shutdown: &'a CancellationToken,
    ) -> InMemoryFlushCtx<'a> {
        InMemoryFlushCtx {
            broker,
            topology,
            queue,
            topic: topology.queue(),
            group: None,
            shutdown,
            broker_shutdown: broker.shutdown_token(),
            handler_timeout: None,
            handler_timeout_outcome: None,
        }
    }

    /// Both tokens already cancelled when the parked pre-handler drops are
    /// published: `publish_parked`'s per-envelope pre-check must not hand
    /// them back as 'unpublished' survivors, because the caller folds those
    /// into the same requeue a `Redeliver` flush uses — onto a broker that is
    /// already shutting down, where nothing drains the queue and its drop
    /// destroys the message with no log and no count. Broker shutdown takes
    /// precedence, exactly as it does inside `route_reject_or_survive`.
    #[tokio::test]
    async fn broker_shutdown_takes_precedence_in_the_parked_publish_pre_check() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 4,
        });
        let topology = dlq_topology();
        let queue = broker.declare(topology.queue());
        broker.declare(topology.dlq().expect("topology declares a DLQ"));

        broker.shutdown();
        let consumer_shutdown = CancellationToken::new();
        consumer_shutdown.cancel();

        let flush = flush_ctx(&broker, topology, &queue, &consumer_shutdown);
        let mut parked = vec![(0u64, envelope(b"poison"), metrics::FailReason::Deserialize)];
        let unpublished = publish_parked(&flush, &mut parked).await;
        assert!(
            unpublished.is_empty(),
            "a parked drop cut after broker shutdown must be settled as \
             lost, not handed back for a requeue onto the shut-down broker"
        );
    }

    struct BatchRejectTopic;
    impl Topic for BatchRejectTopic {
        type Message = FifoMsg;
        type Codec = JsonCodec;
        fn topology() -> &'static QueueTopology {
            dlq_topology()
        }
    }

    struct BatchRejectHandler;
    impl BatchMessageHandler<BatchRejectTopic> for BatchRejectHandler {
        type Context = ();
        async fn handle_batch(&self, _: Vec<(FifoMsg, MessageMetadata)>, _: &()) -> Outcome {
            Outcome::Reject
        }
    }

    /// Broker shutdown landing before a rejected batch's `DeadLetter` loop
    /// runs: the loop's per-envelope pre-check must not collect the handled
    /// envelopes as 'unpublished' survivors for the requeue, for the same
    /// reason as the parked pre-check above — the requeue lands on a queue
    /// nothing drains, and the broker's `Arc<QueueState>` drop destroys the
    /// messages silently. They are settled as lost instead.
    #[tokio::test]
    async fn broker_shutdown_takes_precedence_in_the_batch_reject_pre_check() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 4,
        });
        let topology = dlq_topology();
        let queue = broker.declare(topology.queue());
        broker.declare(topology.dlq().expect("topology declares a DLQ"));

        let mut batch = InMemoryBatch::<BatchRejectTopic>::new(4);
        let env = envelope(br#"{"id":1}"#);
        batch.push(FifoMsg { id: 1 }, metadata_from(&env), env);
        // The popped envelope's in-flight slot, normally taken by `pop_one`,
        // released by the flush's own `release_in_flight`.
        queue.in_flight.fetch_add(1, Ordering::Release);

        broker.shutdown();
        let consumer_shutdown = CancellationToken::new();

        let flush = flush_ctx(&broker, topology, &queue, &consumer_shutdown);
        let mut backoff = batch_redelivery_backoff();
        flush_inmemory_batch(&flush, &BatchRejectHandler, &(), &mut batch, &mut backoff).await;

        assert!(
            queue.buffer().is_empty(),
            "a rejected batch envelope cut by broker shutdown must be \
             settled as lost, not requeued onto the shut-down broker"
        );
    }

    /// A survivor collected while the broker was still up must not be
    /// requeued once broker shutdown lands before the post-drain requeue:
    /// `run_concurrent_on`'s own prefetch gate shows nothing pops from the
    /// queue after the broker token fires, so the requeue parks the message
    /// where the broker's `Arc<QueueState>` drop destroys it with no log and
    /// no count — while its earlier `survived()` verdict stands. It must be
    /// settled as lost instead, with the held in-flight slot still released.
    #[tokio::test]
    async fn broker_shutdown_settles_collected_survivors_as_lost() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 4,
        });
        let topology = dlq_topology();
        let queue = broker.declare(topology.queue());
        broker.declare(topology.dlq().expect("topology declares a DLQ"));

        // A survivor recorded earlier in the drain — its in-flight slot is
        // still held, exactly as `drain_pending` leaves it.
        queue.in_flight.fetch_add(1, Ordering::Release);
        let survivors = vec![(envelope(b"survivor"), metrics::FailReason::Rejected)];

        // Broker shutdown lands after the survivor was collected, before
        // the post-drain requeue.
        broker.shutdown();
        requeue_survivors(&broker, &queue, topology, None, survivors, false).await;

        assert!(
            queue.buffer().is_empty(),
            "a survivor whose requeue lost the race against broker shutdown \
             must be settled as lost, not requeued onto the shut-down broker"
        );
        assert_eq!(
            queue.in_flight.load(Ordering::Acquire),
            0,
            "the survivor's held in-flight slot must still be released when \
             it is settled as lost"
        );
    }

    /// The batch-path twin of the survivor test above: entries collected for
    /// the post-flush requeue (a pre-check cut or a lost publish race earlier
    /// in the flush) must not be requeued once broker shutdown lands before
    /// `requeue_unpublished` runs — same silent destruction, same fix:
    /// settled as lost.
    #[tokio::test]
    async fn broker_shutdown_settles_collected_batch_survivors_as_lost() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 4,
        });
        let topology = dlq_topology();
        let queue = broker.declare(topology.queue());
        broker.declare(topology.dlq().expect("topology declares a DLQ"));

        // The per-consumer cut that collected the entry earlier in the flush.
        let consumer_shutdown = CancellationToken::new();
        consumer_shutdown.cancel();
        let unpublished = vec![Unpublished {
            ordinal: 0,
            envelope: envelope(b"survivor"),
            reason: metrics::FailReason::Rejected,
            failure_counted: true,
        }];

        // Broker shutdown lands after collection, before the requeue.
        broker.shutdown();
        let flush = flush_ctx(&broker, topology, &queue, &consumer_shutdown);
        requeue_unpublished(&flush, unpublished).await;

        assert!(
            queue.buffer().is_empty(),
            "a batch survivor whose requeue lost the race against broker \
             shutdown must be settled as lost, not requeued onto the \
             shut-down broker"
        );
    }

    define_topic!(
        BulkRefillTopic,
        Vec<u8>,
        TopologyBuilder::new("bulk-refill").build(),
        codec = RawBytesCodec
    );

    /// Holds every delivery until the test opens the gate.
    struct GatedHandler {
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl MessageHandler<BulkRefillTopic> for GatedHandler {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            if let Ok(permit) = self.gate.acquire().await {
                permit.forget();
            }
            Outcome::Ack
        }
    }

    /// Poll `done` until it holds or two seconds pass.
    async fn wait_until(mut done: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !done() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn wait_for_in_flight(queue: &QueueState, want: u64) -> u64 {
        wait_until(|| queue.in_flight.load(Ordering::Acquire) == want).await;
        queue.in_flight.load(Ordering::Acquire)
    }

    /// Handlers that finish together all settle before the consumer goes
    /// back to the shared buffer, so the buffer lock is taken once per
    /// refill rather than once per message. The test holds that lock while
    /// the handlers finish: every finished handler must still settle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finished_handlers_settle_before_the_next_buffer_pull() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 64,
        });
        let queue = broker.declare("bulk-refill");
        for _ in 0..8 {
            broker
                .enqueue(&queue, envelope(b"m"))
                .await
                .expect("enqueue");
        }

        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let shutdown = CancellationToken::new();
        let mut options = ConsumerOptionsInner::defaults_with_shutdown(shutdown.clone());
        options.prefetch_count = 4;
        let run = tokio::spawn(run_concurrent_on::<BulkRefillTopic, _>(
            broker.clone(),
            Arc::clone(&queue),
            GatedHandler {
                gate: Arc::clone(&gate),
            },
            (),
            options,
            None,
        ));

        assert_eq!(wait_for_in_flight(&queue, 4).await, 4, "prefetch filled");

        // A plain thread holds the buffer lock, so the consumer's next pull
        // blocks on it while the test keeps observing `in_flight`.
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = {
            let queue = Arc::clone(&queue);
            std::thread::spawn(move || {
                let _held = queue.buffer();
                let _ = locked_tx.send(());
                let _ = release_rx.recv();
            })
        };
        locked_rx.recv().expect("buffer locked");
        gate.add_permits(4);
        let settled_behind_lock = wait_for_in_flight(&queue, 0).await;
        release_tx.send(()).expect("release buffer");
        holder.join().expect("lock holder");

        shutdown.cancel();
        gate.add_permits(64);
        run.await.expect("join").expect("consumer run");

        assert_eq!(
            settled_behind_lock, 0,
            "all four finished handlers must settle without waiting on the \
             buffer lock"
        );
    }

    /// Records which task each delivery ran on.
    struct TaskRecordingHandler {
        seen: Arc<std::sync::Mutex<Vec<Option<tokio::task::Id>>>>,
    }

    impl MessageHandler<BulkRefillTopic> for TaskRecordingHandler {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            if let Ok(mut seen) = self.seen.lock() {
                seen.push(tokio::task::try_id());
            }
            Outcome::Ack
        }
    }

    /// A consumer runs its handlers on its own task. A task per delivery
    /// spreads one consumer's work over every worker thread, and settling it
    /// then contends across all of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn handlers_run_on_the_consumer_task() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 64,
        });
        let queue = broker.declare("bulk-refill");
        for _ in 0..16 {
            broker
                .enqueue(&queue, envelope(b"m"))
                .await
                .expect("enqueue");
        }

        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let shutdown = CancellationToken::new();
        let mut options = ConsumerOptionsInner::defaults_with_shutdown(shutdown.clone());
        options.prefetch_count = 4;
        let run = tokio::spawn(run_concurrent_on::<BulkRefillTopic, _>(
            broker.clone(),
            Arc::clone(&queue),
            TaskRecordingHandler {
                seen: Arc::clone(&seen),
            },
            (),
            options,
            None,
        ));
        let consumer_task = run.id();

        wait_until(|| seen.lock().expect("seen").len() >= 16).await;
        shutdown.cancel();
        run.await.expect("join").expect("consumer run");

        let seen = seen.lock().expect("seen").clone();
        assert_eq!(seen.len(), 16, "every delivery handled");
        assert!(
            seen.iter().all(|id| *id == Some(consumer_task)),
            "every handler must run on the consumer's own task"
        );
    }

    /// Counts deliveries per consumer.
    struct CountingHandler {
        count: Arc<std::sync::atomic::AtomicU64>,
    }

    impl MessageHandler<BulkRefillTopic> for CountingHandler {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            self.count.fetch_add(1, Ordering::Relaxed);
            Outcome::Ack
        }
    }

    /// Two consumers on one queue both get work when messages arrive a few at
    /// a time. A consumer that handles everything it pulled within its own
    /// turn must not keep taking every new arrival from an idle peer.
    #[tokio::test]
    async fn idle_consumers_share_messages_that_arrive_in_small_rounds() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 64,
        });
        let queue = broker.declare("bulk-refill");
        let shutdown = CancellationToken::new();
        let counts: Vec<Arc<std::sync::atomic::AtomicU64>> = (0..2)
            .map(|_| Arc::new(std::sync::atomic::AtomicU64::new(0)))
            .collect();
        let runs: Vec<_> = counts
            .iter()
            .map(|count| {
                let mut options = ConsumerOptionsInner::defaults_with_shutdown(shutdown.clone());
                options.prefetch_count = 100;
                tokio::spawn(run_concurrent_on::<BulkRefillTopic, _>(
                    broker.clone(),
                    Arc::clone(&queue),
                    CountingHandler {
                        count: Arc::clone(count),
                    },
                    (),
                    options,
                    None,
                ))
            })
            .collect();
        // Let both consumers reach their idle wait.
        tokio::time::sleep(Duration::from_millis(20)).await;

        for _ in 0..20 {
            for _ in 0..4 {
                broker
                    .enqueue(&queue, envelope(b"m"))
                    .await
                    .expect("enqueue");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        shutdown.cancel();
        for run in runs {
            run.await.expect("join").expect("consumer run");
        }

        let got: Vec<u64> = counts.iter().map(|c| c.load(Ordering::Relaxed)).collect();
        assert_eq!(got.iter().sum::<u64>(), 80, "every message delivered");
        assert!(
            got.iter().all(|n| *n > 0),
            "both consumers must receive messages, got {got:?}"
        );
    }

    define_topic!(
        SettleStallTopic,
        Vec<u8>,
        TopologyBuilder::new("settle-stall").dlq().build(),
        codec = RawBytesCodec
    );

    /// Sets its flag when dropped.
    struct SetOnDrop(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    /// Rejects `reject`; never finishes `hang`, recording when it is dropped.
    struct RejectOrHang {
        hang_dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl MessageHandler<SettleStallTopic> for RejectOrHang {
        type Context = ();
        async fn handle(&self, body: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            if body == b"reject" {
                return Outcome::Reject;
            }
            let _dropped = SetOnDrop(Arc::clone(&self.hang_dropped));
            std::future::pending::<Outcome>().await
        }
    }

    /// A settlement that waits, here on a full dead-letter queue, must not
    /// stop the consumer's other handlers from running: a sibling handler's
    /// timeout still fires while the settlement is stuck.
    #[tokio::test]
    async fn a_stuck_settlement_does_not_stop_sibling_handler_timeouts() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 2,
        });
        let topology = SettleStallTopic::topology();
        let queue = broker.declare(topology.queue());
        let dlq_name = topology.dlq().expect("topology declares a DLQ");
        let dlq = broker.declare(dlq_name);
        for _ in 0..2 {
            broker
                .enqueue(&dlq, envelope(b"filler"))
                .await
                .expect("fill DLQ");
        }
        broker
            .enqueue(&queue, envelope(b"reject"))
            .await
            .expect("enqueue reject");
        broker
            .enqueue(&queue, envelope(b"hang"))
            .await
            .expect("enqueue hang");

        let hang_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let shutdown = CancellationToken::new();
        let mut options = ConsumerOptionsInner::defaults_with_shutdown(shutdown.clone());
        options.prefetch_count = 2;
        options.handler_timeout = Some(Duration::from_millis(200));
        let run = tokio::spawn(run_concurrent_on::<SettleStallTopic, _>(
            broker.clone(),
            Arc::clone(&queue),
            RejectOrHang {
                hang_dropped: Arc::clone(&hang_dropped),
            },
            (),
            options,
            None,
        ));

        wait_until(|| hang_dropped.load(Ordering::Acquire)).await;
        let timed_out = hang_dropped.load(Ordering::Acquire);

        broker.shutdown();
        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), run).await;

        assert!(
            timed_out,
            "the hanging handler's timeout must fire while the reject waits on the full DLQ"
        );
    }

    /// A sequenced shard runs each handler on the shard's own task.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sequenced_handler_runs_on_the_calling_task() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let shutdown = CancellationToken::new();
        let broker_shutdown = CancellationToken::new();
        let call = tokio::spawn({
            let seen = Arc::clone(&seen);
            async move {
                invoke_handler_caught::<BulkRefillTopic, _>(
                    &TaskRecordingHandler { seen },
                    &(),
                    &envelope(b"m"),
                    None,
                    Some(Duration::from_secs(1)),
                    None,
                    &shutdown,
                    &broker_shutdown,
                    "bulk-refill",
                    None,
                )
                .await
            }
        });
        let caller = call.id();
        let handled = call.await.expect("join");

        assert!(
            matches!(handled, Some((Outcome::Ack, None))),
            "handled: {handled:?}"
        );
        let seen = seen.lock().expect("seen").clone();
        assert_eq!(
            seen,
            vec![Some(caller)],
            "the handler must run on the caller's task"
        );
    }

    /// Panics while building its future, before anything is awaited.
    struct PanicsBuildingTheFuture;

    impl MessageHandler<BulkRefillTopic> for PanicsBuildingTheFuture {
        type Context = ();
        fn handle(
            &self,
            _: Vec<u8>,
            _: MessageMetadata,
            _: &(),
        ) -> impl Future<Output = Outcome> + Send {
            panic!("panics before returning a future");
            #[allow(unreachable_code)]
            async {
                Outcome::Ack
            }
        }
    }

    /// A sequenced handler that panics while building its future is retried
    /// like one that panics inside it.
    #[tokio::test]
    async fn a_panic_building_a_sequenced_handler_future_is_retried() {
        let shutdown = CancellationToken::new();
        let broker_shutdown = CancellationToken::new();
        let handled = invoke_handler_caught::<BulkRefillTopic, _>(
            &PanicsBuildingTheFuture,
            &(),
            &envelope(b"m"),
            None,
            Some(Duration::from_secs(1)),
            None,
            &shutdown,
            &broker_shutdown,
            "bulk-refill",
            None,
        )
        .await;
        assert!(
            matches!(handled, Some((Outcome::Retry, None))),
            "handled: {handled:?}"
        );
    }

    fn self_feeding_topology() -> &'static QueueTopology {
        static TOPOLOGY: OnceLock<QueueTopology> = OnceLock::new();
        TOPOLOGY.get_or_init(|| {
            TopologyBuilder::new("fifo-self-feeding")
                .sequenced(SequenceFailure::Skip)
                .routing_shards(1)
                .allow_message_loss()
                .build()
        })
    }

    struct SelfFeedingTopic;
    impl Topic for SelfFeedingTopic {
        type Message = FifoMsg;
        type Codec = JsonCodec;
        fn topology() -> &'static QueueTopology {
            self_feeding_topology()
        }
        const SEQUENCE_KEY_FN: Option<fn(&Self::Message) -> String> = Some(Self::sequence_key);
    }
    impl SequencedTopic for SelfFeedingTopic {
        fn sequence_key(msg: &FifoMsg) -> String {
            msg.id.to_string()
        }
    }

    fn keyed_envelope() -> Envelope {
        let payload = serde_json::to_vec(&FifoMsg { id: 1 }).expect("encode");
        let headers = HashMap::from([(X_SEQUENCE_KEY.to_string(), "1".to_string())]);
        Envelope::new(Bytes::from(payload), headers)
    }

    /// Acks every message after putting a fresh one on its own shard, so the
    /// shard never runs dry.
    struct SelfFeedingHandler {
        broker: InMemoryBroker,
        shard: Arc<QueueState>,
    }

    impl MessageHandler<SelfFeedingTopic> for SelfFeedingHandler {
        type Context = ();
        async fn handle(&self, _: FifoMsg, _: MessageMetadata, _: &()) -> Outcome {
            let _ = self.broker.enqueue(&self.shard, keyed_envelope()).await;
            Outcome::Ack
        }
    }

    /// A shard whose handlers finish without waiting, on a queue that never
    /// empties, still lets other tasks on its runtime run: here, the one that
    /// asks it to stop.
    #[test]
    fn a_busy_sequenced_shard_lets_other_tasks_run() {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            rt.block_on(async {
                let broker = InMemoryBroker::with_config(InMemoryConfig {
                    default_capacity: 64,
                });
                let shard = broker.declare(&InMemoryTopologyDeclarer::shard_queue_name(
                    self_feeding_topology().queue(),
                    0,
                ));
                broker
                    .enqueue(&shard, keyed_envelope())
                    .await
                    .expect("seed the shard");
                let shutdown = CancellationToken::new();
                let options = ConsumerOptionsInner::defaults_with_shutdown(shutdown.clone());
                let canceller = tokio::spawn({
                    let shutdown = shutdown.clone();
                    async move {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        shutdown.cancel();
                    }
                });
                let consumer = InMemoryConsumer::new(broker.clone());
                let _ = consumer
                    .run_fifo_with_inner::<SelfFeedingTopic, _>(
                        SelfFeedingHandler {
                            broker: broker.clone(),
                            shard,
                        },
                        (),
                        options,
                    )
                    .await;
                let _ = canceller.await;
            });
            let _ = done_tx.send(());
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "the shard starved the task that stops it"
        );
    }
}
