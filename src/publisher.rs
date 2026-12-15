//! Public `Publisher<B>` wrapper.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::backend::{Backend, PublisherImpl};
#[cfg(doc)]
use crate::batch::BatchFailure;
use crate::error::{Result, ShoveError};
use crate::metrics;
use crate::topic::Topic;

/// Default deadline for [`Publisher::warm_up`]. Override via
/// [`Publisher::warm_up_with_timeout`].
pub const DEFAULT_WARM_UP_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Publisher<B: Backend> {
    pub(crate) inner: B::PublisherImpl,
}

impl<B: Backend> Publisher<B> {
    pub(crate) fn new(inner: B::PublisherImpl) -> Self {
        Self { inner }
    }

    /// Do now the setup the first publish would otherwise pay for, so it
    /// does not stall live traffic. Call it at startup, before the process
    /// reports ready. Calling it again, or never, is fine: the first publish
    /// does whatever setup is left.
    ///
    /// On Kafka this builds the client's producer, which the first publish
    /// builds otherwise, and waits until the broker assigns it a producer
    /// id. Against a local broker a cold first publish took about 500 ms
    /// waiting for that id, and the first publish after a warm-up about
    /// 7 ms. librdkafka reports the id only in its statistics, so a producer
    /// this builds emits them every 100 ms for its whole life; a producer a
    /// publish built emits none, and then this returns at once. On Redis it
    /// dials the publisher's connection. Every other backend's publisher is
    /// ready once built, and this returns at once.
    ///
    /// Bounded by [`DEFAULT_WARM_UP_TIMEOUT`]; past it, or when the broker
    /// cannot be reached, it returns [`ShoveError::Connection`].
    pub async fn warm_up(&self) -> Result<()> {
        self.warm_up_with_timeout(DEFAULT_WARM_UP_TIMEOUT).await
    }

    /// Same as [`warm_up`](Self::warm_up), with a caller-supplied deadline.
    pub async fn warm_up_with_timeout(&self, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, self.inner.warm_up())
            .await
            .map_err(|_| {
                ShoveError::Connection(format!("publisher warm-up timed out after {timeout:?}"))
            })?
    }

    pub async fn publish<T: Topic>(&self, msg: &T::Message) -> Result<()> {
        let topic = T::topology().queue();
        let start = Instant::now();
        let res = self.inner.publish::<T>(msg).await;
        let elapsed = start.elapsed().as_secs_f64();
        metrics::record_published(topic, res.is_ok());
        metrics::record_publish_duration(topic, res.is_ok(), elapsed);
        res
    }

    /// Publish `msg` with caller-supplied `headers`.
    ///
    /// A reserved header name returns [`ShoveError::Validation`] naming the
    /// header, and nothing is published. The names are the ones a backend
    /// stamps itself or reads back as its own, and some belong to one backend
    /// only. The [reserved header names] guide lists them.
    ///
    /// [`ShoveError::Validation`]: crate::error::ShoveError::Validation
    /// [reserved header names]: https://shove.rs/guides/observability#reserved-header-names
    pub async fn publish_with_headers<T: Topic>(
        &self,
        msg: &T::Message,
        headers: HashMap<String, String>,
    ) -> Result<()> {
        let topic = T::topology().queue();
        let start = Instant::now();
        let res = self.inner.publish_with_headers::<T>(msg, headers).await;
        let elapsed = start.elapsed().as_secs_f64();
        metrics::record_published(topic, res.is_ok());
        metrics::record_publish_duration(topic, res.is_ok(), elapsed);
        res
    }

    /// Publish `msgs` as one batch.
    ///
    /// Returns `Ok(())` when every record was confirmed. On failure the error
    /// tells you how much of the batch survived:
    ///
    /// - [`ShoveError::PartialBatch`] — some records were confirmed and some
    ///   were not. It carries [`BatchFailure::to_republish`]: the indices into
    ///   `msgs` that still need publishing. Re-publish only those instead of
    ///   re-producing the whole batch.
    /// - any other error — the batch failed as a whole (encoding, topology,
    ///   an unreachable broker, an empty or wholly-rejected submission), and
    ///   the error is exactly the one this call has always returned. Existing
    ///   `match` arms keep working.
    ///
    /// # Index fidelity per backend
    ///
    /// Which indices you get back depends on how the backend fails. Both
    /// shapes are safe to feed straight into a re-publish; the difference is
    /// only how *tight* the set is.
    ///
    /// | Backend | Shape | What that means |
    /// |---|---|---|
    /// | Kafka | **sparse**, or **prefix** on a sequenced topic | without a sequence key every record is attempted independently, so `failed()` names exactly the rejected ones and `unattempted()` is empty; a sequenced topic sends in slice order, `failed()` is the first failure and `unattempted()` everything after it |
    /// | SNS | **sparse** | rejected entries are named per 10-entry chunk; a chunk that errors as a whole, and every later chunk, becomes `unattempted()` |
    /// | NATS | **sparse + tail** | ack failures are exact over the submitted prefix; if submission breaks partway, the rest of the batch is `unattempted()` |
    /// | RabbitMQ | **prefix** | confirms are awaited in order and the call stops at the first nack: `failed()` is that one index, `unattempted()` is everything after it |
    /// | Redis | **prefix or unresolved tail** | sequential; a server rejection names the current index, while a lost reply leaves the current index and tail `unattempted()` |
    /// | InMemory | **prefix** | sequential; stops at the first error |
    ///
    /// On the prefix backends a record after the failure point may in fact
    /// have been fine — it was simply never tried. On the sparse backends a
    /// record *after* a failure has usually already succeeded, which is
    /// exactly why "re-publish from the first failure" is the wrong move and
    /// [`to_republish`](BatchFailure::to_republish) is the right one.
    ///
    /// Records whose fate is ambiguous — submitted but never confirmed — are
    /// always reported as `unattempted`, never as succeeded. Duplicates over
    /// loss.
    ///
    /// # Example
    ///
    /// ```
    /// use shove::{Backend, Publisher, ShoveError, Topic};
    ///
    /// async fn publish_all<B: Backend, T: Topic>(
    ///     publisher: &Publisher<B>,
    ///     records: &[T::Message],
    /// ) -> Result<(), ShoveError>
    /// where
    ///     T::Message: Clone,
    /// {
    ///     match publisher.publish_batch::<T>(records).await {
    ///         Ok(()) => Ok(()),
    ///         Err(ShoveError::PartialBatch(f)) => {
    ///             // Only the outstanding records go back on the wire.
    ///             let retry: Vec<T::Message> = f
    ///                 .to_republish()
    ///                 .iter()
    ///                 .filter_map(|&i| records.get(i).cloned())
    ///                 .collect();
    ///             publisher.publish_batch::<T>(&retry).await
    ///         }
    ///         Err(e) => Err(e),
    ///     }
    /// }
    /// ```
    ///
    /// [`ShoveError::PartialBatch`]: crate::error::ShoveError::PartialBatch
    pub async fn publish_batch<T: Topic>(&self, msgs: &[T::Message]) -> Result<()> {
        let topic = T::topology().queue();
        let start = Instant::now();
        let report = self.inner.publish_batch::<T>(msgs).await;
        let elapsed = start.elapsed().as_secs_f64();
        // The backend reports per-index what happened — backends like SNS,
        // Kafka, and RabbitMQ can partially succeed before surfacing an
        // `Err`, so counting `msgs.len()` against the overall outcome would
        // either overcount failures or undercount successes. `resolve` turns
        // those indices into the success/failure split, and is the single
        // place the `succeeded + to_republish == total` invariant is enforced.
        let outcome = report.resolve(msgs.len());
        if outcome.succeeded > 0 {
            metrics::record_published_n(topic, true, outcome.succeeded);
        }
        if outcome.failed > 0 {
            metrics::record_published_n(topic, false, outcome.failed);
        }
        // Duration is one sample for the whole batch — that's the user-observable
        // call latency, regardless of how many messages were inside.
        if !msgs.is_empty() {
            metrics::record_publish_duration(topic, outcome.result.is_ok(), elapsed);
        }
        outcome.result
    }
}

impl<B: Backend> Clone for Publisher<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
