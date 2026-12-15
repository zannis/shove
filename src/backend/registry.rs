//! Internal `RegistryImpl` trait for coordinated consumer groups (Kafka,
//! RabbitMQ, NATS, InMemory). Not implemented by SQS.
//!
//! `register` accepts an `H::Context` that each backend clones into every
//! spawned task so handlers with a non-unit
//! [`MessageHandler::Context`](MessageHandler::Context)
//! work through the generic `ConsumerGroup<B, Ctx>` harness.

use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::consumer_supervisor::SupervisorOutcome;
use crate::error::{Result, ShoveError};
use crate::handler::MessageHandler;
use crate::topic::{SequencedTopic, Topic};

// Methods are anchored by the InMemory port's `_anchor_*` helpers in
// `backend::mod` under the `inmemory` feature. Under
// `--no-default-features` no backend is compiled, so the trait methods
// genuinely have no call site; `dead_code` is expected there and the
// per-trait allow avoids polluting the default build with warnings.
#[allow(dead_code)]
pub(crate) trait RegistryImpl: Send {
    type GroupConfig;

    /// Register a concurrent (unsequenced) topic handler.
    ///
    /// **Implementors must declare the broker topology** (queues, streams,
    /// consumer groups, etc.) inside this method before returning `Ok`. The
    /// public [`ConsumerGroup::register`] API guarantees callers that no
    /// prior `topology().declare()` call is required; every backend must
    /// uphold this invariant.
    fn register<T, H>(
        &mut self,
        config: Self::GroupConfig,
        factory: impl Fn() -> H + Send + Sync + 'static,
        ctx: H::Context,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: Topic,
        H: MessageHandler<T>;

    /// Register a FIFO (sequenced) topic handler.
    ///
    /// **Implementors must declare the broker topology** (including any
    /// per-shard queues or consumer groups) inside this method before
    /// returning `Ok`. The public [`ConsumerGroup::register_fifo`] API
    /// guarantees callers that no prior `topology().declare()` call is
    /// required; every backend must uphold this invariant.
    fn register_fifo<T, H>(
        &mut self,
        _config: Self::GroupConfig,
        _factory: impl Fn() -> H + Send + Sync + 'static,
        _ctx: H::Context,
    ) -> impl Future<Output = Result<()>> + Send
    where
        T: SequencedTopic,
        H: MessageHandler<T>,
    {
        async {
            Err(ShoveError::Topology(
                "register_fifo is not yet implemented for this backend; \
                 use the backend-specific consumer's run_fifo_until_timeout instead"
                    .into(),
            ))
        }
    }

    fn cancellation_token(&self) -> CancellationToken;

    /// Set the registry-level default handler timeout. Applies to every
    /// group whose `ConsumerGroupConfig` did not explicitly call
    /// `with_handler_timeout` (or `without_handler_timeout`, where the
    /// backend exposes it).
    fn set_default_handler_timeout(&mut self, timeout: Duration);

    /// Spawn each registered group's `min_consumers` consumer tasks. Idempotent
    /// per group is NOT guaranteed — call exactly once before draining.
    fn start_all(&mut self);

    /// Drain already-started consumers: fire shutdown, await up to
    /// `drain_timeout`, abort survivors, return the tally. Does NOT call
    /// `start_all`. Used by both `run_until_timeout` and the autoscaling path
    /// so the drain machinery is shared and never double-starts consumers.
    fn drain_until_timeout(
        self,
        drain_timeout: Duration,
    ) -> impl Future<Output = SupervisorOutcome> + Send;

    /// One supervision tick: in every group, put back members that ended
    /// without having been scaled down or drained, within the respawn
    /// backoff. Returns `false` once a group's respawn breaker has opened.
    fn respawn_dead_members(&mut self) -> bool;

    /// Start every group, then supervise them until `signal` resolves or the
    /// cancellation token fires, putting back members that end on their own.
    /// Then cancel the token and drain in-flight work within
    /// `drain_timeout`, returning the tally. If a group's respawn breaker
    /// opens first, the groups drain the same way and the outcome carries an
    /// error.
    ///
    /// `drain_timeout == Duration::ZERO` means "abort immediately after the
    /// wait ends".
    fn run_until_timeout<S>(
        mut self,
        signal: S,
        drain_timeout: Duration,
    ) -> impl Future<Output = SupervisorOutcome> + Send
    where
        S: Future<Output = ()> + Send + 'static,
        Self: Sized,
    {
        async move {
            self.start_all();
            let shutdown = self.cancellation_token();
            let mut signal = tokio::spawn(signal);
            let ended = supervise(&mut signal, &shutdown, || {
                std::future::ready(self.respawn_dead_members())
            })
            .await;
            shutdown.cancel();
            let outcome = self.drain_until_timeout(drain_timeout).await;
            ended.into_outcome(outcome)
        }
    }
}

/// How often a group run checks its groups for members that ended.
const SUPERVISION_TICK: Duration = Duration::from_secs(1);

/// Why a supervised group run stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    /// The signal resolved or the cancellation token fired.
    Signalled,
    /// A group's respawn breaker opened.
    GaveUp,
}

impl Ended {
    /// The drained `outcome`, with at least one error when the run gave up.
    pub(crate) fn into_outcome(self, mut outcome: SupervisorOutcome) -> SupervisorOutcome {
        if self == Ended::GaveUp {
            outcome.errors = outcome.errors.max(1);
        }
        outcome
    }
}

/// Waits for the spawned `signal` or `shutdown`, running `respawn` every
/// [`SUPERVISION_TICK`] meanwhile; `respawn` returning `false` ends the wait.
/// The signal task is gone when this returns: it either completed (a panic
/// in it counts as a signal) or was aborted and joined.
pub(crate) async fn supervise<F, Fut>(
    signal: &mut tokio::task::JoinHandle<()>,
    shutdown: &CancellationToken,
    mut respawn: F,
) -> Ended
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let mut tick = tokio::time::interval(SUPERVISION_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = &mut *signal => return Ended::Signalled,
            _ = shutdown.cancelled() => {
                signal.abort();
                let _ = (&mut *signal).await;
                return Ended::Signalled;
            }
            _ = tick.tick() => {
                if !respawn().await {
                    tracing::warn!("a consumer group could not keep its members up; stopping the groups");
                    signal.abort();
                    let _ = (&mut *signal).await;
                    return Ended::GaveUp;
                }
            }
        }
    }
}
