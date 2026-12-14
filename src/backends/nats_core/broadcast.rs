//! Core NATS broadcast: one plain subscription per process, with no queue
//! group, so every subscriber receives every message published after it
//! subscribed.

use std::sync::Arc;

use async_nats::Message;
use futures_util::StreamExt;
use tokio::time::Instant;

use crate::backend::broadcast::{
    BROADCAST_DEFER_DELAY, BroadcastAction, refuse_start_other_than_tail, settle_broadcast_outcome,
};
use crate::backend::{BroadcastImpl, ConsumerOptionsInner};
use crate::backends::nats_common::invoke::invoke_handler;
use crate::backends::nats_common::shutdown::cancelled_by_either;
use crate::error::Result;
use crate::handler::MessageHandler;
use crate::metrics::{self, FailReason};
use crate::routing::shutdown_drain_timeout;
use crate::topic::Topic;

use super::client::NatsCoreClient;
use super::consumer::{
    Unhandled, before, check_size, decode, message_metadata, refuse_reconnect_limit,
    subscribe_unless_shut_down, subscription_ended,
};
use super::guards::{DiscardGuard, DrainingSubscriber};
use super::topology::validate_core_topology;

/// Broadcasts over core NATS: at-most-once, with no replay.
///
/// Each subscription is a plain `subscribe` on the topic's subject, so every
/// process receives every message published after it subscribed. Messages
/// are handled one at a time, in arrival order; a `Defer` hands the same
/// message back to the handler after one second.
///
/// Shutdown gets one drain deadline, the shutdown drain timeout from the
/// moment it is observed. The message in the handler or waiting out a
/// `Defer` may finish within it, and the unsubscribe gets what is left of it.
/// Whatever is still unfinished at the deadline, and the messages still
/// buffered, are dropped and counted as discarded under `reason="timeout"`,
/// including when the task is aborted. Cancelling while the subscribe is
/// still waiting for the server returns at once.
#[derive(Clone)]
pub struct NatsCoreBroadcast {
    client: NatsCoreClient,
}

impl NatsCoreBroadcast {
    pub fn new(client: NatsCoreClient) -> Self {
        Self { client }
    }
}

impl BroadcastImpl for NatsCoreBroadcast {
    async fn run_broadcast<T, H>(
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
        validate_core_topology(topology)?;
        refuse_reconnect_limit(options.max_reconnect_attempts)?;
        let (merged, _forward) =
            cancelled_by_either(&options.shutdown, &self.client.shutdown_token());
        options.shutdown = merged;

        let Some(subscriber) =
            subscribe_unless_shut_down(&self.client, &options.shutdown, queue, None).await?
        else {
            return Ok(());
        };
        let topic: Arc<str> = Arc::from(queue);
        let group = options.consumer_group.clone();
        let mut subscriber = DrainingSubscriber::new(
            subscriber,
            Arc::clone(&topic),
            group.clone(),
            self.client.subscription_capacity(),
        );
        let drain_timeout = shutdown_drain_timeout(options.handler_timeout);
        tracing::info!(queue, "NATS core broadcast subscription started");

        let mut shutdown_deadline = None;
        let result = loop {
            let next = tokio::select! {
                biased;
                _ = options.shutdown.cancelled() => break Ok(()),
                next = subscriber.next() => next,
            };
            let Some(msg) = next else {
                break subscription_ended(&self.client, queue);
            };
            let mut guard =
                DiscardGuard::new(Arc::clone(&topic), group.clone(), FailReason::Timeout);
            let delivery = deliver::<T, H>(&handler, &ctx, &msg, &options, &mut guard);
            tokio::pin!(delivery);
            tokio::select! {
                biased;
                () = &mut delivery => {}
                () = options.shutdown.cancelled() => {
                    let limit = Instant::now().checked_add(drain_timeout);
                    shutdown_deadline = Some(limit);
                    if before(limit, delivery).await.is_none() {
                        tracing::warn!(queue, ?drain_timeout, "message still in flight at the shutdown deadline, dropping it");
                    }
                    break Ok(());
                }
            }
        };

        let deadline =
            shutdown_deadline.unwrap_or_else(|| Instant::now().checked_add(drain_timeout));
        match before(deadline, subscriber.unsubscribe()).await {
            Some(Ok(())) => {}
            Some(Err(e)) => tracing::debug!(error = %e, queue, "unsubscribe at shutdown failed"),
            None => tracing::warn!(queue, "unsubscribe at shutdown timed out"),
        }
        result
    }

    fn check_options(queue: &str, options: &ConsumerOptionsInner) -> Result<()> {
        refuse_start_other_than_tail(
            "NatsCore",
            queue,
            options,
            "core NATS delivers only messages published after subscribing",
        )
    }
}

/// Hands `msg` to the handler until its outcome is terminal. `guard` counts
/// the message as discarded unless it is settled, so a `Defer` cut short by
/// shutdown counts it.
async fn deliver<T, H>(
    handler: &H,
    ctx: &H::Context,
    msg: &Message,
    options: &ConsumerOptionsInner,
    guard: &mut DiscardGuard,
) where
    T: Topic,
    H: MessageHandler<T>,
{
    let queue = T::topology().queue();
    let group = options.consumer_group.as_deref();
    if let Err(unhandled) = check_size(queue, group, options.max_message_size, msg) {
        discard_unhandled(queue, group, &unhandled, guard);
        return;
    }
    loop {
        let payload = match decode::<T>(queue, msg) {
            Ok(payload) => payload,
            Err(unhandled) => {
                discard_unhandled(queue, group, &unhandled, guard);
                return;
            }
        };
        let outcome = invoke_handler(
            handler.handle(payload, message_metadata(msg, 0), ctx),
            options.handler_timeout,
            options.handler_timeout_outcome.as_ref(),
            queue,
            group,
        )
        .await;
        match settle_broadcast_outcome(&outcome, queue, group) {
            BroadcastAction::Done => {
                guard.disarm();
                return;
            }
            BroadcastAction::Redeliver => {
                tokio::select! {
                    biased;
                    _ = options.shutdown.cancelled() => return,
                    _ = tokio::time::sleep(BROADCAST_DEFER_DELAY) => {}
                }
            }
        }
    }
}

/// Counts a message the handler never saw: broadcast has no DLQ, so it is gone.
fn discard_unhandled(
    queue: &str,
    group: Option<&str>,
    unhandled: &Unhandled,
    guard: &mut DiscardGuard,
) {
    metrics::record_terminal(queue, group, unhandled.fail, false).confirm();
    guard.disarm();
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::backends::nats_core::test_support::{TIMEOUT, connect, start_server};
    use crate::codec::RawBytesCodec;
    use crate::metadata::MessageMetadata;
    use crate::outcome::Outcome;
    use crate::topology::TopologyBuilder;
    use crate::{ShoveError, define_topic};

    define_topic!(
        External,
        Vec<u8>,
        TopologyBuilder::new("core-bcast-external")
            .broadcast()
            .external()
            .build(),
        codec = RawBytesCodec
    );

    define_topic!(
        Plain,
        Vec<u8>,
        TopologyBuilder::new("core-bcast-plain").broadcast().build(),
        codec = RawBytesCodec
    );

    struct Ack;

    impl<T: Topic<Message = Vec<u8>>> MessageHandler<T> for Ack {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn run_broadcast_directly_refuses_external_topology_and_reconnect_limit() {
        let server = start_server().await;
        let broadcast = NatsCoreBroadcast::new(connect(&server.url).await);
        let options = || ConsumerOptionsInner::defaults_with_shutdown(CancellationToken::new());

        let err = broadcast
            .run_broadcast::<External, _>(Ack, (), options())
            .await
            .expect_err("an external topology is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("core-bcast-external")),
            "{err:?}"
        );

        let mut limited = options();
        limited.max_reconnect_attempts = Some(3);
        let err = broadcast
            .run_broadcast::<Plain, _>(Ack, (), limited)
            .await
            .expect_err("an explicit reconnect limit is refused");
        assert!(
            matches!(&err, ShoveError::Topology(msg) if msg.contains("with_max_reconnect_attempts")),
            "{err:?}"
        );
    }

    define_topic!(
        Deferring,
        Vec<u8>,
        TopologyBuilder::new("core-bcast-defer").broadcast().build(),
        codec = RawBytesCodec
    );

    #[derive(Clone, Default)]
    struct AlwaysDefer(Arc<AtomicUsize>);

    impl<T: Topic<Message = Vec<u8>>> MessageHandler<T> for AlwaysDefer {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            self.0.fetch_add(1, Ordering::AcqRel);
            Outcome::Defer
        }
    }

    #[tokio::test]
    async fn client_shutdown_stops_broadcast_while_the_handler_defers() {
        #[cfg(feature = "metrics")]
        use crate::backends::nats_core::test_support::totals::{discarded, install};
        #[cfg(feature = "metrics")]
        let totals = install();
        let server = start_server().await;
        let client = connect(&server.url).await;
        let raw = async_nats::connect(&server.url).await.expect("raw connect");
        let handler = AlwaysDefer::default();
        let options = ConsumerOptionsInner::defaults_with_shutdown(CancellationToken::new());
        let drain = shutdown_drain_timeout(options.handler_timeout);
        let broadcast = NatsCoreBroadcast::new(client.clone());
        let run = tokio::spawn({
            let handler = handler.clone();
            async move {
                broadcast
                    .run_broadcast::<Deferring, _>(handler, (), options)
                    .await
            }
        });

        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while handler.0.load(Ordering::Acquire) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the handler never deferred"
            );
            if handler.0.load(Ordering::Acquire) == 0 {
                raw.publish("core-bcast-defer", "m".into())
                    .await
                    .expect("raw publish");
                raw.flush().await.expect("raw flush");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        client.shutdown().await;
        tokio::time::timeout(drain + Duration::from_secs(2), run)
            .await
            .expect("a client shutdown stops the subscription within the drain deadline")
            .expect("the consumer task does not panic")
            .expect("the subscription stops cleanly");
        #[cfg(feature = "metrics")]
        {
            assert!(discarded(&totals, &[("reason", "timeout")]) >= 1);
        }
    }

    define_topic!(
        Blocking,
        Vec<u8>,
        TopologyBuilder::new("core-bcast-block").broadcast().build(),
        codec = RawBytesCodec
    );

    #[derive(Clone, Default)]
    struct BlockForever(Arc<AtomicBool>);

    impl<T: Topic<Message = Vec<u8>>> MessageHandler<T> for BlockForever {
        type Context = ();
        async fn handle(&self, _: Vec<u8>, _: MessageMetadata, _: &()) -> Outcome {
            self.0.store(true, Ordering::Release);
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn broadcast_shutdown_meets_one_drain_deadline_with_a_blocked_handler() {
        use crate::backends::nats_core::test_support::fill_command_channel_during_outage;

        let server = start_server().await;
        let client = connect(&server.url).await;
        let raw = async_nats::connect(&server.url).await.expect("raw connect");
        let handler = BlockForever::default();
        let options = ConsumerOptionsInner::defaults_with_shutdown(CancellationToken::new());
        let token = options.shutdown.clone();
        let drain = shutdown_drain_timeout(options.handler_timeout);
        let broadcast = NatsCoreBroadcast::new(client.clone());
        let run = tokio::spawn({
            let handler = handler.clone();
            async move {
                broadcast
                    .run_broadcast::<Blocking, _>(handler, (), options)
                    .await
            }
        });

        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while !handler.0.load(Ordering::Acquire) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the handler never started"
            );
            raw.publish("core-bcast-block", "m".into())
                .await
                .expect("raw publish");
            raw.flush().await.expect("raw flush");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let fillers = fill_command_channel_during_outage(&server, &client).await;

        token.cancel();
        let started = tokio::time::Instant::now();
        tokio::time::timeout(drain + Duration::from_secs(2), run)
            .await
            .expect("shutdown meets one drain deadline, not two")
            .expect("the consumer task does not panic")
            .expect("the subscription stops cleanly");
        assert!(started.elapsed() >= drain, "the handler was not blocking");
        for f in fillers {
            f.abort();
        }
    }
}
