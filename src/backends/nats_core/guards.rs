//! Discard accounting that survives a forced abort: each guard records its
//! discard synchronously in `Drop` unless the message was settled first.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::{FutureExt, Stream, StreamExt};

use crate::metrics::{self, FailReason};

/// The most messages a `DrainingSubscriber` drains, so a large
/// `subscription_capacity` cannot stretch its synchronous drain past the
/// shutdown deadline. Messages beyond it are not counted.
const DRAIN_POLL_CAP: usize = 4096;

/// Owns one message the consumer holds and counts it as discarded on drop,
/// unless [`disarm`](Self::disarm)ed by the settlement that retired it.
pub(crate) struct DiscardGuard {
    topic: Arc<str>,
    group: Option<Arc<str>>,
    reason: FailReason,
    armed: bool,
}

impl DiscardGuard {
    pub(crate) fn new(topic: Arc<str>, group: Option<Arc<str>>, reason: FailReason) -> Self {
        Self {
            topic,
            group,
            reason,
            armed: true,
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DiscardGuard {
    fn drop(&mut self) {
        if self.armed {
            metrics::record_discarded(&self.topic, self.group.as_deref(), self.reason);
        }
    }
}

/// A subscription whose buffered messages, which never reached the
/// consumer, are counted as discarded when it is unsubscribed or dropped.
pub(crate) struct DrainingSubscriber {
    inner: Option<async_nats::Subscriber>,
    topic: Arc<str>,
    group: Option<Arc<str>>,
    budget: usize,
}

impl DrainingSubscriber {
    pub(crate) fn new(
        inner: async_nats::Subscriber,
        topic: Arc<str>,
        group: Option<Arc<str>>,
        subscription_capacity: usize,
    ) -> Self {
        Self {
            inner: Some(inner),
            topic,
            group,
            budget: subscription_capacity.min(DRAIN_POLL_CAP),
        }
    }

    /// A guard counting one message taken from this subscription as
    /// discarded unless it is settled.
    pub(crate) fn discard_guard(&self) -> DiscardGuard {
        DiscardGuard::new(
            Arc::clone(&self.topic),
            self.group.clone(),
            FailReason::Timeout,
        )
    }

    /// Unsubscribes, then drains and counts the buffer as `Drop` does.
    pub(crate) async fn unsubscribe(&mut self) -> Result<(), async_nats::UnsubscribeError> {
        let unsubscribed = match self.inner.as_mut() {
            Some(inner) => inner.unsubscribe().await,
            None => Ok(()),
        };
        self.drain();
        unsubscribed
    }

    /// Counts up to `budget` buffered messages, then closes the subscription.
    fn drain(&mut self) {
        let Some(mut inner) = self.inner.take() else {
            return;
        };
        let mut drained = 0u64;
        for _ in 0..self.budget {
            // `unconstrained`: Tokio's coop budget would report `Pending` with messages left.
            match tokio::task::coop::unconstrained(inner.next()).now_or_never() {
                Some(Some(_)) => drained = drained.saturating_add(1),
                Some(None) | None => break,
            }
        }
        metrics::record_discarded_n(
            &self.topic,
            self.group.as_deref(),
            FailReason::Timeout,
            drained,
        );
    }
}

impl Stream for DrainingSubscriber {
    type Item = async_nats::Message;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut() {
            Some(inner) => inner.poll_next_unpin(cx),
            None => Poll::Ready(None),
        }
    }
}

impl Drop for DrainingSubscriber {
    fn drop(&mut self) {
        self.drain();
    }
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    use super::*;
    use crate::backends::nats_core::NatsCoreClient;
    use crate::backends::nats_core::test_support::{
        TIMEOUT, connect, connect_with_capacity, start_server,
    };

    fn install() -> Snapshotter {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder.install().expect("install debugging recorder");
        snapshotter
    }

    /// `shove_messages_discarded_total{topic, reason}` since the last read:
    /// the debugging recorder resets a counter each time it is read.
    fn discarded(snapshotter: &Snapshotter, topic: &str, reason: &str) -> u64 {
        snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                let key = key.key();
                key.name() == "shove_messages_discarded_total"
                    && key
                        .labels()
                        .any(|l| l.key() == "topic" && l.value() == topic)
                    && key
                        .labels()
                        .any(|l| l.key() == "reason" && l.value() == reason)
            })
            .map(|(.., value)| match value {
                DebugValue::Counter(n) => n,
                other => panic!("not a counter: {other:?}"),
            })
            .sum()
    }

    /// A subscription on `subject` holding `count` buffered messages.
    async fn prefilled(
        url: &str,
        subject: &str,
        capacity: usize,
        count: usize,
    ) -> (NatsCoreClient, async_nats::Subscriber) {
        let client = connect_with_capacity(url, capacity).await;
        let sub = client
            .inner()
            .subscribe(subject.to_string())
            .await
            .expect("subscribe");
        client
            .inner()
            .flush()
            .await
            .expect("flush the subscription");
        let publisher = connect(url).await;
        for i in 0..count {
            publisher
                .inner()
                .publish(subject.to_string(), i.to_string().into())
                .await
                .expect("publish");
        }
        publisher
            .inner()
            .flush()
            .await
            .expect("flush the publishes");
        let expected = u64::try_from(count).expect("count fits");
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while client
            .inner()
            .statistics()
            .in_messages
            .load(Ordering::Relaxed)
            < expected
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the subscription never received {count} messages"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (client, sub)
    }

    #[test]
    fn an_armed_guard_counts_one_discard_on_drop() {
        let snapshotter = install();
        drop(DiscardGuard::new(
            "guarded".into(),
            None,
            FailReason::Timeout,
        ));
        assert_eq!(discarded(&snapshotter, "guarded", "timeout"), 1);
    }

    #[test]
    fn a_disarmed_guard_counts_nothing() {
        let snapshotter = install();
        let mut guard = DiscardGuard::new("guarded".into(), None, FailReason::Timeout);
        guard.disarm();
        drop(guard);
        assert_eq!(discarded(&snapshotter, "guarded", "timeout"), 0);
    }

    #[tokio::test]
    async fn dropping_counts_a_buffer_larger_than_the_coop_budget() {
        let snapshotter = install();
        let server = start_server().await;
        let (_client, sub) = prefilled(&server.url, "guards-drop", 1024, 300).await;

        drop(DrainingSubscriber::new(
            sub,
            "guards-drop".into(),
            None,
            1024,
        ));
        assert_eq!(discarded(&snapshotter, "guards-drop", "timeout"), 300);
    }

    #[tokio::test]
    async fn unsubscribe_counts_the_buffer_once() {
        let snapshotter = install();
        let server = start_server().await;
        let (_client, sub) = prefilled(&server.url, "guards-unsub", 1024, 200).await;

        let mut draining = DrainingSubscriber::new(sub, "guards-unsub".into(), None, 1024);
        draining.unsubscribe().await.expect("unsubscribe");
        assert_eq!(discarded(&snapshotter, "guards-unsub", "timeout"), 200);
        assert!(
            draining.next().await.is_none(),
            "the subscription is closed"
        );
        drop(draining);
        assert_eq!(
            discarded(&snapshotter, "guards-unsub", "timeout"),
            0,
            "nothing more is counted on drop"
        );
    }

    #[tokio::test]
    async fn the_drain_stops_at_the_poll_cap() {
        let snapshotter = install();
        let server = start_server().await;
        let count = DRAIN_POLL_CAP + 500;
        let (_client, sub) = prefilled(&server.url, "guards-cap", 10_000, count).await;

        drop(DrainingSubscriber::new(
            sub,
            "guards-cap".into(),
            None,
            10_000,
        ));
        assert_eq!(
            discarded(&snapshotter, "guards-cap", "timeout"),
            u64::try_from(DRAIN_POLL_CAP).expect("cap fits")
        );
    }
}
