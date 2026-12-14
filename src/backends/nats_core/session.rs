//! The subscription lifecycle every NatsCore consume path shares: a shutdown
//! token merged with the client's, one subscription, and one shutdown
//! deadline, fixed the first time shutdown is observed.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use async_nats::Message;
use futures_util::StreamExt;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::backends::nats_common::shutdown::cancelled_by_either;
use crate::consumer_supervisor::AbortOnDrop;
use crate::error::{Result, ShoveError};
use crate::routing::shutdown_drain_timeout;

use super::client::NatsCoreClient;
use super::guards::{DiscardGuard, DrainingSubscriber};

/// What a [`Session`] subscribes to, and how it labels its discards.
pub(super) struct Subscription<'a> {
    pub(super) subject: &'static str,
    /// The queue group to join; `None` for a plain subscription.
    pub(super) queue_group: Option<&'a str>,
    pub(super) topic: &'static str,
    pub(super) group: Option<Arc<str>>,
    /// Whether the messages still buffered at close count as discarded.
    pub(super) count_buffered: bool,
}

pub(super) struct Session {
    shutdown: CancellationToken,
    _forward: AbortOnDrop,
    subscriber: DrainingSubscriber,
    subject: &'static str,
    drain_timeout: Duration,
    /// Fixed once, when shutdown is first observed or at close.
    deadline: Option<Option<Instant>>,
    closed: bool,
}

impl Session {
    /// Merges `shutdown` with the client's shutdown token, in place, and
    /// subscribes. `None` when shutdown fired while subscribing.
    pub(super) async fn open(
        client: &NatsCoreClient,
        shutdown: &mut CancellationToken,
        handler_timeout: Option<Duration>,
        subscription: Subscription<'_>,
    ) -> Result<Option<Self>> {
        let (merged, forward) = cancelled_by_either(shutdown, &client.shutdown_token());
        *shutdown = merged.clone();
        let Some(inner) = subscribe_unless_shut_down(
            client,
            &merged,
            subscription.subject,
            subscription.queue_group,
        )
        .await?
        else {
            return Ok(None);
        };
        let capacity = if subscription.count_buffered {
            client.subscription_capacity()
        } else {
            0
        };
        Ok(Some(Self {
            shutdown: merged,
            _forward: forward,
            subscriber: DrainingSubscriber::new(
                inner,
                Arc::from(subscription.topic),
                subscription.group,
                capacity,
            ),
            subject: subscription.subject,
            drain_timeout: shutdown_drain_timeout(handler_timeout),
            deadline: None,
            closed: false,
        }))
    }

    pub(super) async fn next(&mut self) -> Option<Message> {
        self.subscriber.next().await
    }

    /// A guard counting one held message as discarded unless it is settled.
    pub(super) fn discard_guard(&self) -> DiscardGuard {
        self.subscriber.discard_guard()
    }

    pub(super) fn drain_timeout(&self) -> Duration {
        self.drain_timeout
    }

    /// Whether shutdown has fixed the deadline.
    pub(super) fn stopping(&self) -> bool {
        self.deadline.is_some()
    }

    /// The shutdown deadline, fixed by the first call.
    fn deadline(&mut self) -> Option<Instant> {
        let drain_timeout = self.drain_timeout;
        *self
            .deadline
            .get_or_insert_with(|| Instant::now().checked_add(drain_timeout))
    }

    /// Runs `work` to completion, or until shutdown fires; then gives it what
    /// is left of the shutdown deadline. `None` when it ran out of time.
    pub(super) async fn unless_shut_down<F: Future>(&mut self, work: F) -> Option<F::Output> {
        let mut work = pin!(work);
        match self.until_shut_down(work.as_mut()).await {
            Some(out) => Some(out),
            None => self.within_deadline(work).await,
        }
    }

    /// Polls `work` until shutdown fires, which fixes the deadline: `None`
    /// then, at once when the deadline is already fixed.
    pub(super) async fn until_shut_down<F: Future>(
        &mut self,
        work: Pin<&mut F>,
    ) -> Option<F::Output> {
        if self.deadline.is_none() {
            tokio::select! {
                biased;
                out = work => return Some(out),
                () = self.shutdown.cancelled() => {}
            }
        }
        self.deadline();
        None
    }

    /// Runs `work` until the shutdown deadline, fixing it now if unset.
    pub(super) async fn within_deadline<F: Future>(&mut self, work: F) -> Option<F::Output> {
        let deadline = self.deadline();
        before(deadline, work).await
    }

    /// Unsubscribes before the shutdown deadline, fixing it now if unset.
    /// The subscription counts what it still buffered. Later calls no-op.
    pub(super) async fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        let deadline = self.deadline();
        let subject = self.subject;
        match before(deadline, self.subscriber.unsubscribe()).await {
            Some(Ok(())) => {}
            Some(Err(e)) => tracing::debug!(error = %e, subject, "unsubscribe at shutdown failed"),
            None => tracing::warn!(subject, "unsubscribe at shutdown timed out"),
        }
    }
}

/// Sleeps for `delay`: `false` when `shutdown` fired first.
pub(super) async fn sleep_unless_shut_down(shutdown: &CancellationToken, delay: Duration) -> bool {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

/// Runs `fut` until `deadline`: `None` when it ran out of time. No deadline,
/// for a timeout past the clock's range, waits for as long as it takes.
pub(super) async fn before<F: Future>(deadline: Option<Instant>, fut: F) -> Option<F::Output> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, fut).await.ok(),
        None => Some(fut.await),
    }
}

/// Subscribes to `subject` in the queue group `group` (a plain subscription
/// for `None`), or gives up with `None` once `shutdown` fires: a full command
/// channel makes the subscribe wait for the server.
async fn subscribe_unless_shut_down(
    client: &NatsCoreClient,
    shutdown: &CancellationToken,
    subject: &str,
    group: Option<&str>,
) -> Result<Option<async_nats::Subscriber>> {
    let subscribe = async {
        match group {
            Some(group) => {
                client
                    .inner()
                    .queue_subscribe(subject.to_string(), group.to_string())
                    .await
            }
            None => client.inner().subscribe(subject.to_string()).await,
        }
    };
    tokio::select! {
        biased;
        () = shutdown.cancelled() => Ok(None),
        subscribed = subscribe => subscribed.map(Some).map_err(|e| {
            ShoveError::Connection(format!("failed to subscribe to '{subject}': {e}"))
        }),
    }
}
