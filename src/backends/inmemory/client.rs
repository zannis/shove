use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as SyncMutex, MutexGuard, PoisonError};

use dashmap::DashMap;

use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::error::{Result, ShoveError};
use crate::metrics;

use super::constants::DEFAULT_QUEUE_CAPACITY;

/// Internal wire format between publisher and consumer. The payload is a
/// reference-counted [`bytes::Bytes`], so envelope clones share one buffer.
#[derive(Debug, Clone)]
pub(super) struct Envelope {
    pub payload: bytes::Bytes,
    pub headers: HashMap<String, String>,
    /// Deliveries so far including the pending one, surfaced as
    /// [`MessageMetadata::delivery_count`](crate::MessageMetadata::delivery_count).
    ///
    /// Carried on the envelope rather than in `headers` because the in-process
    /// broker owns every redelivery: unlike the header-based `retry_count`, a
    /// publisher cannot forge it.
    ///
    /// The lifecycle mirrors JetStream's `num_delivered`, the backend this
    /// field exists to expose, so that handler logic written against the
    /// in-process broker holds in production: bumped on an
    /// [`Outcome::Defer`](crate::Outcome::Defer) hop (a nak in place — same
    /// message, one more attempt) and reset by an
    /// [`Outcome::Retry`](crate::Outcome::Retry) hop (a republish, which starts
    /// a fresh message the broker has never delivered).
    pub delivery_count: u32,
}

impl Envelope {
    /// A first-delivery envelope.
    pub fn new(payload: bytes::Bytes, headers: HashMap<String, String>) -> Self {
        Self {
            payload,
            headers,
            delivery_count: 1,
        }
    }

    /// Marks this envelope as being handed to a consumer one more time.
    pub fn mark_redelivery(&mut self) {
        self.delivery_count = self.delivery_count.saturating_add(1);
    }

    /// Marks this envelope as a fresh message — the in-process equivalent of
    /// the republish that `Retry` performs on every other backend.
    pub fn reset_delivery_count(&mut self) {
        self.delivery_count = 1;
    }
}

/// State of a single declared queue: main, DLQ, hold queue, or FIFO shard.
#[derive(Debug)]
pub(super) struct QueueState {
    /// Held only for short, await-free sections. A blocking lock keeps a
    /// waiting consumer on its own thread; an async lock hands off by waking
    /// the next waiter on the releasing thread, which piles consumers onto
    /// one worker.
    buffer: SyncMutex<VecDeque<Envelope>>,
    pub ready: Notify,
    pub space: Notify,
    pub capacity: usize,
    pub in_flight: AtomicU64,
    /// Single-active-consumer lock. Only used by `run_fifo`; contention-free in
    /// all other paths.
    pub sac: Mutex<()>,
}

impl QueueState {
    /// Lock the buffer. Every critical section leaves the deque consistent,
    /// so a guard poisoned by a panicking holder is still sound to use.
    pub(super) fn buffer(&self) -> MutexGuard<'_, VecDeque<Envelope>> {
        self.buffer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn new(capacity: usize) -> Self {
        Self {
            buffer: SyncMutex::new(VecDeque::new()),
            ready: Notify::new(),
            space: Notify::new(),
            capacity,
            in_flight: AtomicU64::new(0),
            sac: Mutex::new(()),
        }
    }
}

/// Configuration for an [`InMemoryBroker`].
#[derive(Debug, Clone)]
pub struct InMemoryConfig {
    /// Per-queue capacity. Publishers await when the queue is at capacity.
    pub default_capacity: usize,
}

impl Default for InMemoryConfig {
    fn default() -> Self {
        Self {
            default_capacity: DEFAULT_QUEUE_CAPACITY,
        }
    }
}

impl InMemoryConfig {
    /// Set the per-queue capacity. Publishers block when a queue reaches this
    /// many buffered messages. `NonZeroUsize` rules out the degenerate `0`
    /// case at compile time.
    pub fn with_default_capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.default_capacity = capacity.get();
        self
    }
}

pub(super) struct BrokerInner {
    pub queues: DashMap<String, Arc<QueueState>>,
    /// Live broadcast subscriptions, keyed by topic. Each entry is one
    /// in-process subscriber's private buffer; a publish to a broadcast topic
    /// clones into every one of them.
    ///
    /// Separate from `queues` on purpose: these are not declared, not
    /// addressable by name, and disappear with their subscriber. A topic with
    /// no live subscribers has no entry at all, which is what makes
    /// deliver-new structural — there is nowhere for an earlier message to
    /// have been buffered.
    pub broadcast: DashMap<String, Vec<BroadcastSlot>>,
    pub default_capacity: usize,
    pub shutdown: CancellationToken,
}

/// One live subscriber in the broadcast registry.
///
/// Identity is the buffer's own address: the registry holds a strong reference
/// for as long as a subscription is registered, so no two live slots can share
/// one. A counter would have to be checked for wrap; an allocation cannot
/// collide with itself.
pub(super) struct BroadcastSlot {
    queue: Arc<QueueState>,
    /// Fired when the subscriber goes away.
    ///
    /// A publish copies the slots out before its first `await`, so it can still
    /// be holding a buffer whose subscriber has since left. Waiting for capacity
    /// on that buffer would never end — nothing drains it and nothing notifies
    /// `space` — so the publish races the wait against this token and moves on
    /// to the subscribers behind it.
    closed: CancellationToken,
}

/// One process's ephemeral subscription to a broadcast topic.
///
/// Holds the subscriber's private buffer and deregisters it on drop, so the
/// subscription cannot outlive the consumer loop — including when that loop is
/// aborted rather than cancelled, which is what a drain-timeout escalation
/// does.
pub(super) struct BroadcastSubscription {
    broker: InMemoryBroker,
    topic: String,
    queue: Arc<QueueState>,
    closed: CancellationToken,
}

impl BroadcastSubscription {
    pub(super) fn queue(&self) -> &Arc<QueueState> {
        &self.queue
    }

    pub(super) fn closed_token(&self) -> &CancellationToken {
        &self.closed
    }
}

impl Drop for BroadcastSubscription {
    fn drop(&mut self) {
        // Released before deregistering, so a publish already parked on this
        // buffer stops waiting rather than blocking every subscriber behind it.
        self.closed.cancel();
        let now_empty = match self.broker.inner.broadcast.get_mut(&self.topic) {
            Some(mut subs) => {
                subs.retain(|slot| !Arc::ptr_eq(&slot.queue, &self.queue));
                subs.is_empty()
            }
            None => false,
        };
        // Drop the topic entry too once the last subscriber leaves, so a
        // process that subscribes and unsubscribes repeatedly does not
        // accumulate empty vectors keyed by topic.
        if now_empty {
            self.broker
                .inner
                .broadcast
                .remove_if(&self.topic, |_, subs| subs.is_empty());
        }
    }
}

/// Handle to an in-process message broker. Cheap to `Clone`; all clones share
/// the same queue state. Used to construct `InMemoryPublisher`,
/// `InMemoryConsumer`, `InMemoryTopologyDeclarer`, and consumer-group /
/// autoscaler components.
#[derive(Clone)]
pub struct InMemoryBroker {
    inner: Arc<BrokerInner>,
}

impl Default for InMemoryBroker {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryBroker {
    pub fn new() -> Self {
        Self::with_config(InMemoryConfig::default())
    }

    pub fn with_config(config: InMemoryConfig) -> Self {
        Self {
            inner: Arc::new(BrokerInner {
                queues: DashMap::new(),
                broadcast: DashMap::new(),
                default_capacity: config.default_capacity,
                shutdown: CancellationToken::new(),
            }),
        }
    }

    /// Broker-wide shutdown token. Cancel it to stop every publisher, consumer,
    /// and pending sleep-and-republish task created from this broker.
    pub fn shutdown_token(&self) -> &CancellationToken {
        &self.inner.shutdown
    }

    /// Cancel the shutdown token. Sleeping retry tasks abort; consumer loops
    /// exit at the next select point. `publish` calls currently awaiting
    /// capacity return `Err(ShoveError::Connection)`.
    pub fn shutdown(&self) {
        self.inner.shutdown.cancel();
    }

    /// Liveness check. Returns `Err(ShoveError::Connection)` if the broker has
    /// been shut down; otherwise `Ok(())`. No I/O — the `timeout` is unused.
    pub(super) async fn ping(&self, _timeout: std::time::Duration) -> Result<()> {
        if self.inner.shutdown.is_cancelled() {
            return Err(ShoveError::Connection("client is shut down".into()));
        }
        Ok(())
    }

    pub(super) fn lookup(&self, name: &str) -> Result<Arc<QueueState>> {
        self.inner
            .queues
            .get(name)
            .map(|q| Arc::clone(&q))
            .ok_or_else(|| ShoveError::Topology(format!("queue not declared: {name}")))
    }

    pub(super) fn declare(&self, name: &str) -> Arc<QueueState> {
        let capacity = self.inner.default_capacity;
        Arc::clone(
            &*self
                .inner
                .queues
                .entry(name.to_string())
                .or_insert_with(|| Arc::new(QueueState::new(capacity))),
        )
    }

    /// Register an ephemeral broadcast subscription to `topic` and return its
    /// private buffer. Dropping the returned handle deregisters it.
    ///
    /// The subscription starts empty and only receives what is published from
    /// this point on — deliver-new is a consequence of the registry holding
    /// live subscribers rather than a retained log, not a policy applied on top
    /// of one.
    pub(super) fn broadcast_subscribe(&self, topic: &str) -> BroadcastSubscription {
        let queue = Arc::new(QueueState::new(self.inner.default_capacity));
        let closed = CancellationToken::new();
        self.inner
            .broadcast
            .entry(topic.to_string())
            .or_default()
            .push(BroadcastSlot {
                queue: Arc::clone(&queue),
                closed: closed.clone(),
            });
        BroadcastSubscription {
            broker: self.clone(),
            topic: topic.to_string(),
            queue,
            closed,
        }
    }

    /// Deliver `env` to every live broadcast subscriber of `topic`, one clone
    /// each.
    ///
    /// A topic nobody is subscribed to is a successful no-op: broadcast is
    /// deliver-new, so a message published with no listeners was never anyone's
    /// to receive.
    ///
    /// The subscriber list is copied out before the first `await`, so the
    /// `DashMap` shard lock is never held across one — a subscriber arriving or
    /// leaving mid-publish cannot deadlock against the enqueue. A subscriber
    /// that leaves during a publish may still be handed the message, which is
    /// harmless: its buffer is about to be dropped.
    ///
    /// Backpressure is shared, as it is for every other in-process publish:
    /// `enqueue` awaits capacity, so a subscriber whose handler has stalled
    /// with a full buffer holds up delivery to the others behind it. That is
    /// the existing `InMemoryConfig::default_capacity` contract rather than
    /// something broadcast introduces — and dropping instead would be a second
    /// discard path, invisible to the discard metrics.
    ///
    /// A *departed* subscriber is the one case where that wait would never end:
    /// the copied `Arc` keeps its full buffer alive while nothing is left to
    /// drain it or notify `space`. Each wait therefore races the slot's close
    /// token, so an abandoned buffer costs the publish nothing rather than
    /// parking it — and the subscribers behind it still get the message.
    pub(super) async fn broadcast_publish(&self, topic: &str, env: Envelope) -> Result<()> {
        let subscribers: Vec<(Arc<QueueState>, CancellationToken)> =
            match self.inner.broadcast.get(topic) {
                Some(subs) => subs
                    .iter()
                    .map(|slot| (Arc::clone(&slot.queue), slot.closed.clone()))
                    .collect(),
                None => return Ok(()),
            };

        for (queue, closed) in &subscribers {
            // Each subscriber gets its own envelope; the payload is `Bytes`, so
            // the clone shares one buffer rather than copying the message.
            tokio::select! {
                biased;
                () = closed.cancelled() => continue,
                res = self.enqueue(queue, env.clone()) => res?,
            }
        }
        Ok(())
    }

    /// Number of live subscriptions to `topic`. Test/observability hook — the
    /// property that matters is that this returns to zero once subscribers go
    /// away, with nothing left to reap.
    pub fn broadcast_subscriber_count(&self, topic: &str) -> usize {
        self.inner
            .broadcast
            .get(topic)
            .map(|subs| subs.len())
            .unwrap_or(0)
    }

    /// Enqueue `env` into `queue`, awaiting space when at capacity. Returns
    /// `Err(ShoveError::Connection)` if the broker's shutdown token fires
    /// before space is available.
    pub(super) async fn enqueue(&self, queue: &QueueState, env: Envelope) -> Result<()> {
        let mut env = Some(env);
        loop {
            let notified = queue.space.notified();
            tokio::pin!(notified);
            {
                let mut buf = queue.buffer();
                if buf.len() < queue.capacity
                    && let Some(env) = env.take()
                {
                    buf.push_back(env);
                    drop(buf);
                    queue.ready.notify_one();
                    return Ok(());
                }
            }
            tokio::select! {
                _ = &mut notified => continue,
                _ = self.inner.shutdown.cancelled() => {
                    metrics::record_backend_error(
                        metrics::BackendLabel::InMemory,
                        metrics::BackendErrorKind::Connection,
                    );
                    return Err(ShoveError::Connection("broker shutdown".into()));
                }
            }
        }
    }

    /// Append `envs` to `queue` in order, as many per buffer-lock acquisition
    /// as there is room for, awaiting space only when the queue is full.
    ///
    /// One lock and one wake per fill instead of per envelope: with several
    /// publishers, a lock taken per message is what they contend on. When
    /// broker shutdown cuts a batch that is waiting for room, the error carries
    /// how many envelopes landed before it, so a caller can report the rest.
    pub(super) async fn enqueue_many(
        &self,
        queue: &QueueState,
        envs: Vec<Envelope>,
    ) -> std::result::Result<(), (usize, ShoveError)> {
        let mut rest = envs.into_iter().peekable();
        let mut landed: usize = 0;
        loop {
            let notified = queue.space.notified();
            tokio::pin!(notified);
            let added = {
                let mut buf = queue.buffer();
                let room = queue.capacity.saturating_sub(buf.len());
                let before = buf.len();
                buf.extend(rest.by_ref().take(room));
                buf.len().saturating_sub(before)
            };
            landed = landed.saturating_add(added);
            match added {
                0 => {}
                1 => queue.ready.notify_one(),
                // `notify_waiters` wakes every consumer already parked; the
                // `notify_one` keeps a permit for one about to register.
                _ => {
                    queue.ready.notify_waiters();
                    queue.ready.notify_one();
                }
            }
            if rest.peek().is_none() {
                return Ok(());
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = self.inner.shutdown.cancelled() => {
                    metrics::record_backend_error(
                        metrics::BackendLabel::InMemory,
                        metrics::BackendErrorKind::Connection,
                    );
                    return Err((landed, ShoveError::Connection("broker shutdown".into())));
                }
            }
        }
    }

    /// Put a whole batch back at the *front* of `queue`, for the batch
    /// consumer's redelivery path (`run_batch_impl`'s `Redeliver` arm) — the
    /// closest in-process analogue of Kafka's seek-back.
    ///
    /// `envs` is pushed in reverse so the batch's original order is restored
    /// (each `push_front` puts one envelope ahead of whatever was pushed
    /// before it, so pushing the batch's *last* envelope first leaves the
    /// *first* one at the very front).
    ///
    /// Capacity is deliberately never re-checked here, unlike [`Self::enqueue`]:
    /// this only ever puts back a batch this same consumer just popped, but
    /// by the time it runs, publishers may already have refilled the slots
    /// each pop's `space.notify_one()` freed — so the buffer can genuinely
    /// overshoot `capacity` by up to a batch's worth of envelopes. That
    /// overshoot is deliberate and bounded (by `max_batch_size`, never
    /// unbounded): waiting for capacity instead would risk deadlock, because
    /// this consumer is the only task that could ever drain the buffer back
    /// down, and it would be blocked waiting on itself to do it.
    pub(super) async fn requeue_front(&self, queue: &QueueState, envs: Vec<Envelope>) {
        {
            let mut buf = queue.buffer();
            for env in envs.into_iter().rev() {
                buf.push_front(env);
            }
        }
        // One wake is enough regardless of how many envelopes came back:
        // `pop_one` loops and re-checks the buffer directly after each pop,
        // so it drains the rest without needing a notification per envelope.
        // `notify_waiters` covers a task already parked in
        // `notified().await`; the extra `notify_one` leaves a stored permit
        // for one that checked the (then-empty) buffer and is about to
        // register as a waiter — the same check-then-register race
        // `pop_one`'s own doc describes.
        queue.ready.notify_waiters();
        queue.ready.notify_one();
    }
}

impl QueueState {
    /// Pop up to `max` envelopes under one buffer-lock acquisition, with the
    /// pop-side accounting applied atomically with respect to anything else
    /// that locks the buffer: `in_flight` is incremented **while the guard is
    /// still held**, so a stats reader that locks the buffer (backlog) and
    /// then loads `in_flight` can never observe drained envelopes counted in
    /// neither. One `space` permit per popped envelope is released after the
    /// guard drops — publishers re-check capacity under their own lock, so
    /// the wake order does not matter there.
    ///
    /// Returns an empty `Vec` (no allocation) when the buffer is empty or
    /// `max` is zero; never waits. Callers are the concurrent loop's refill
    /// and the batch consumer's opportunistic drain; the batch consumer's
    /// single-pop loop (`pop_one` in `consumer.rs`) applies the same
    /// accounting inline.
    pub(super) fn drain_up_to(&self, max: usize) -> Vec<Envelope> {
        let out = {
            let mut buf = self.buffer();
            let n = buf.len().min(max);
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                match buf.pop_front() {
                    Some(env) => out.push(env),
                    None => break,
                }
            }
            if !out.is_empty() {
                self.in_flight
                    .fetch_add(out.len() as u64, Ordering::Release);
            }
            out
        };
        for _ in 0..out.len() {
            self.space.notify_one();
        }
        out
    }

    /// `(ready, in_flight)` as one consistent snapshot. Pops move envelopes
    /// into `in_flight` while holding the buffer lock, so both are read under
    /// it.
    pub(super) fn snapshot(&self) -> (u64, u64) {
        let buf = self.buffer();
        (buf.len() as u64, self.in_flight.load(Ordering::Acquire))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn env(body: &'static [u8]) -> Envelope {
        Envelope::new(bytes::Bytes::from_static(body), HashMap::new())
    }

    /// A subscriber that leaves with a full buffer must not be able to park the
    /// publisher.
    ///
    /// A publish copies its subscriber handles out before the first await, so it
    /// can be parked on a buffer whose subscriber has since gone. That `Arc`
    /// keeps the full buffer alive while nothing is left to drain it or notify
    /// `space`, so without a close signal the wait never ends — and every
    /// subscriber behind it in the copied list is starved along with it.
    #[tokio::test]
    async fn a_departed_full_subscriber_does_not_park_the_broadcast() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 1,
        });

        // Registration order matters: the publish walks the list in order, so
        // `doomed` is the one it parks on.
        let doomed = broker.broadcast_subscribe("cache-invalidations");
        let live = broker.broadcast_subscribe("cache-invalidations");

        broker
            .broadcast_publish("cache-invalidations", env(b"first"))
            .await
            .expect("both buffers have room for the first message");

        // Make room in the live subscriber only, so the publish below can be
        // blocked by `doomed` and nothing else.
        live.queue().buffer().pop_front();
        live.queue().space.notify_one();

        let publishing = tokio::spawn({
            let broker = broker.clone();
            async move {
                broker
                    .broadcast_publish("cache-invalidations", env(b"second"))
                    .await
            }
        });

        // The publish must have *copied the doomed slot* before that subscriber
        // goes, or the pre-fix code would skip the buffer for the ordinary
        // reason (it was already deregistered) and the test would pass without
        // the fix. The snapshot's own `Arc` clone is the observable that says
        // so: the registry and the subscription hold one each, so a third
        // strong reference can only be the publish holding it.
        while Arc::strong_count(doomed.queue()) < 3 {
            tokio::task::yield_now().await;
        }
        // And it must actually be parked, not merely started.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !publishing.is_finished(),
            "the publish should be parked on the full buffer at this point"
        );

        drop(doomed);

        tokio::time::timeout(Duration::from_secs(5), publishing)
            .await
            .expect("publish must stop waiting on a buffer nobody is draining")
            .expect("publish task must not panic")
            .expect("delivery to the live subscriber must succeed");

        assert_eq!(
            live.queue().buffer().len(),
            1,
            "the subscriber behind the departed one still receives the message"
        );
    }

    /// Dropping one subscription must not deregister another. Slots are keyed
    /// by buffer address, so this pins that two live subscriptions to the same
    /// topic are always distinguishable.
    #[tokio::test]
    async fn dropping_one_subscription_leaves_the_other_registered() {
        let broker = InMemoryBroker::new();
        let first = broker.broadcast_subscribe("signals");
        let second = broker.broadcast_subscribe("signals");
        assert_eq!(broker.broadcast_subscriber_count("signals"), 2);

        drop(first);
        assert_eq!(broker.broadcast_subscriber_count("signals"), 1);

        broker
            .broadcast_publish("signals", env(b"x"))
            .await
            .unwrap();
        assert_eq!(second.queue().buffer().len(), 1);

        drop(second);
        assert_eq!(broker.broadcast_subscriber_count("signals"), 0);
    }

    #[tokio::test]
    async fn declare_is_idempotent() {
        let broker = InMemoryBroker::new();
        let q1 = broker.declare("alpha");
        let q2 = broker.declare("alpha");
        assert!(Arc::ptr_eq(&q1, &q2));
    }

    #[tokio::test]
    async fn lookup_returns_err_for_undeclared_queue() {
        let broker = InMemoryBroker::new();
        let err = broker.lookup("missing").unwrap_err();
        assert!(matches!(err, ShoveError::Topology(_)));
    }

    #[tokio::test]
    async fn enqueue_dequeue_basic() {
        let broker = InMemoryBroker::new();
        let queue = broker.declare("t");
        let env = Envelope::new(bytes::Bytes::from_static(b"hello"), HashMap::new());
        broker.enqueue(&queue, env).await.unwrap();
        let popped = queue.buffer().pop_front().unwrap();
        assert_eq!(&popped.payload[..], b"hello");
    }

    #[tokio::test]
    async fn enqueue_awaits_capacity_then_succeeds() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 1,
        });
        let queue = broker.declare("t");

        // Fill the queue.
        broker
            .enqueue(
                &queue,
                Envelope::new(bytes::Bytes::from_static(b"first"), HashMap::new()),
            )
            .await
            .unwrap();

        // Spawn a publisher that should block on capacity.
        let broker2 = broker.clone();
        let queue2 = Arc::clone(&queue);
        let publish_task = tokio::spawn(async move {
            broker2
                .enqueue(
                    &queue2,
                    Envelope::new(bytes::Bytes::from_static(b"second"), HashMap::new()),
                )
                .await
        });

        // Yield a couple of times so the publisher has a chance to register the waiter.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert!(!publish_task.is_finished(), "publisher should be blocked");

        // Drain one — publisher must unblock.
        let _ = queue.buffer().pop_front();
        queue.space.notify_one();

        publish_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn enqueue_returns_error_on_shutdown() {
        let broker = InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: 1,
        });
        let queue = broker.declare("t");
        // Fill the queue so the next publish must wait.
        broker
            .enqueue(&queue, Envelope::new(bytes::Bytes::new(), HashMap::new()))
            .await
            .unwrap();

        let broker2 = broker.clone();
        let queue2 = Arc::clone(&queue);
        let publish_task = tokio::spawn(async move {
            broker2
                .enqueue(&queue2, Envelope::new(bytes::Bytes::new(), HashMap::new()))
                .await
        });

        tokio::task::yield_now().await;
        broker.shutdown();
        let res = publish_task.await.unwrap();
        assert!(matches!(res, Err(ShoveError::Connection(_))));
    }

    fn numbered(n: u8) -> Vec<Envelope> {
        (0..n)
            .map(|i| Envelope::new(bytes::Bytes::from(vec![i]), HashMap::new()))
            .collect()
    }

    fn bodies(envs: &[Envelope]) -> Vec<u8> {
        envs.iter()
            .filter_map(|e| e.payload.first().copied())
            .collect()
    }

    fn broker_with_capacity(capacity: usize) -> InMemoryBroker {
        InMemoryBroker::with_config(InMemoryConfig {
            default_capacity: capacity,
        })
    }

    #[tokio::test]
    async fn enqueue_many_appends_every_envelope_in_order() {
        let broker = broker_with_capacity(16);
        let queue = broker.declare("many");
        broker
            .enqueue_many(&queue, numbered(5))
            .await
            .expect("enqueue_many");
        let drained = queue.drain_up_to(16);
        assert_eq!(bodies(&drained), vec![0, 1, 2, 3, 4]);
    }

    /// A batch larger than the free space waits for room and still lands in
    /// order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enqueue_many_waits_for_space_and_keeps_order() {
        let broker = broker_with_capacity(2);
        let queue = broker.declare("many");
        let publish = tokio::spawn({
            let broker = broker.clone();
            let queue = Arc::clone(&queue);
            async move { broker.enqueue_many(&queue, numbered(5)).await }
        });
        let mut got = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while got.len() < 5 && tokio::time::Instant::now() < deadline {
            let popped = queue.drain_up_to(1);
            got.extend(bodies(&popped));
            for _ in &popped {
                queue.in_flight.fetch_sub(1, Ordering::Release);
            }
            tokio::task::yield_now().await;
        }
        publish.await.expect("join").expect("enqueue_many");
        assert_eq!(got, vec![0, 1, 2, 3, 4]);
    }

    /// Broker shutdown cuts a batch that is waiting for room; the error says
    /// how many envelopes landed before it.
    #[tokio::test]
    async fn enqueue_many_reports_how_many_landed_when_shutdown_cuts_it() {
        let broker = broker_with_capacity(2);
        let queue = broker.declare("many");
        broker.shutdown();
        let err = broker
            .enqueue_many(&queue, numbered(5))
            .await
            .expect_err("a shut-down broker cannot take the whole batch");
        assert_eq!(err.0, 2);
        assert!(matches!(err.1, ShoveError::Connection(_)));
        assert_eq!(queue.buffer().len(), 2);
    }

    /// Every consumer waiting on the queue is woken by a multi-envelope
    /// batch, as one wake per envelope did before.
    #[tokio::test]
    async fn enqueue_many_wakes_every_waiting_consumer() {
        let broker = broker_with_capacity(16);
        let queue = broker.declare("many");
        let first = queue.ready.notified();
        let second = queue.ready.notified();
        tokio::pin!(first);
        tokio::pin!(second);
        first.as_mut().enable();
        second.as_mut().enable();

        broker
            .enqueue_many(&queue, numbered(3))
            .await
            .expect("enqueue_many");

        let both = async {
            first.await;
            second.await;
        };
        tokio::time::timeout(Duration::from_secs(1), both)
            .await
            .expect("both waiting consumers must be woken");
    }
}
