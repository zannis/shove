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

    /// Completes when a member task of any registered group ends while its own
    /// shutdown token is still live: a member that failed, panicked or
    /// returned on its own, as opposed to one cancelled by `scale_down` or a
    /// drain.
    fn member_exited(&self) -> impl Future<Output = ()> + Send + 'static;

    /// Whether the backend's autoscaler tops a group back up when a member
    /// ends, so an autoscaled group keeps running past a member's exit
    /// rather than stop on it.
    const AUTOSCALER_RESPAWNS_MEMBERS: bool = false;

    /// Start every group, then wait until `signal` resolves, the
    /// cancellation token fires or a member task ends on its own
    /// ([`member_exited`](Self::member_exited)). Then cancel the token and drain
    /// in-flight work within `drain_timeout`, returning the tally.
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
            let member_exited = self.member_exited();
            // Spawned, so a signal that panics still starts the drain.
            let mut signal = tokio::spawn(signal);
            tokio::select! {
                _ = &mut signal => {}
                _ = shutdown.cancelled() => {
                    signal.abort();
                    let _ = signal.await;
                }
                () = member_exited => {
                    tracing::warn!("a consumer group member ended before shutdown; stopping the groups");
                    signal.abort();
                    let _ = signal.await;
                }
            }
            shutdown.cancel();
            self.drain_until_timeout(drain_timeout).await
        }
    }
}
