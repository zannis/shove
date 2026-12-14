//! Consumer supervisor harness and its outcome type.

use std::time::Duration;

use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::backend::{Backend, ConsumerImpl};
use crate::broadcast::reject_broadcast;
use crate::consumer::ConsumerOptions;
use crate::error::{Result, ShoveError};
use crate::handler::MessageHandler;
use crate::topic::{SequencedTopic, Topic};

/// Result of draining a supervisor or consumer group.
#[must_use]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SupervisorOutcome {
    pub errors: usize,
    pub panics: usize,
    pub timed_out: bool,
}

impl SupervisorOutcome {
    /// Canonical process exit code: `0` clean, `1` any error, `2` any panic,
    /// `3` drain timeout. Highest non-zero condition wins.
    pub fn exit_code(&self) -> i32 {
        if self.timed_out {
            3
        } else if self.panics > 0 {
            2
        } else if self.errors > 0 {
            1
        } else {
            0
        }
    }

    /// True when no errors, panics, or drain timeouts were recorded.
    pub fn is_clean(&self) -> bool {
        self.exit_code() == 0
    }
}

/// Internal tally of errors and panics captured while draining a consumer
/// group. Each backend's `ConsumerGroup::shutdown_with_tally` and
/// `ConsumerGroupRegistry::shutdown_all_with_tally` fill this out so
/// `RegistryImpl::run_until_timeout` can return a truthful
/// [`SupervisorOutcome`].
///
/// Only coordinated-group backends (RabbitMQ / Kafka / NATS / InMemory) use
/// this; a supervisor-only build such as `aws-sns-sqs` doesn't.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ShutdownTally {
    pub errors: usize,
    pub panics: usize,
}

/// Every addition saturates, so a count at the top stays at the top and a dirty
/// shutdown cannot wrap around to a clean one.
#[allow(dead_code)]
impl ShutdownTally {
    pub(crate) fn add_errors(&mut self, n: usize) {
        self.errors = self.errors.saturating_add(n);
    }

    pub(crate) fn add_panics(&mut self, n: usize) {
        self.panics = self.panics.saturating_add(n);
    }

    pub(crate) fn add(&mut self, other: ShutdownTally) {
        self.add_errors(other.errors);
        self.add_panics(other.panics);
    }
}

// ---------------------------------------------------------------------------
// Shared drain helper
// ---------------------------------------------------------------------------

/// RAII guard that calls `AbortHandle::abort` on drop. Used to ensure that
/// when a wrapper task around a FIFO shard `JoinHandle` is itself aborted
/// (e.g. by `JoinSet::abort_all`), the inner shard task is aborted too —
/// not merely detached, which is what dropping a bare `JoinHandle` does.
pub(crate) struct AbortOnDrop(pub(crate) tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Cancels `exits` on drop unless `shutdown` was cancelled first, so a task
/// holding it that returns, panics or is dropped while its own shutdown token
/// is still live reports that it ended before shutdown.
#[allow(dead_code)] // held only by coordinated-group backends
pub(crate) struct ExitGuard {
    shutdown: CancellationToken,
    exits: CancellationToken,
}

#[allow(dead_code)]
impl ExitGuard {
    pub(crate) fn new(shutdown: &CancellationToken, exits: &CancellationToken) -> Self {
        Self {
            shutdown: shutdown.clone(),
            exits: exits.clone(),
        }
    }
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if !self.shutdown.is_cancelled() {
            self.exits.cancel();
        }
    }
}

/// Wraps a consumer group member's task so that its end before `shutdown`
/// cancels `exits`. Aborting the wrapper aborts the task, and a panic in the
/// task resurfaces as the wrapper's own.
#[allow(dead_code)] // every caller is feature-gated
pub(crate) fn watch_member(
    handle: tokio::task::JoinHandle<()>,
    shutdown: &CancellationToken,
    exits: &CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let guard = ExitGuard::new(shutdown, exits);
    let abort_guard = AbortOnDrop(handle.abort_handle());
    tokio::spawn(async move {
        let _guard = guard;
        let _abort_guard = abort_guard;
        if let Err(e) = handle.await
            && e.is_panic()
        {
            std::panic::resume_unwind(e.into_panic());
        }
    })
}

/// Completes once any of `tokens` is cancelled; never with none given.
#[allow(dead_code)] // every caller is feature-gated
pub(crate) async fn any_cancelled(tokens: Vec<CancellationToken>) {
    let mut waits = JoinSet::new();
    for token in tokens {
        waits.spawn(token.cancelled_owned());
    }
    if waits.join_next().await.is_none() {
        std::future::pending::<()>().await;
    }
}

/// Awaits a FIFO shard's task from inside a wrapper task: an abort of the
/// shard reads as `Ok(())`, a panic resurfaces as the wrapper's own, and
/// aborting the wrapper aborts the shard instead of detaching it.
fn shard_task(
    handle: tokio::task::JoinHandle<Result<()>>,
) -> impl Future<Output = Result<()>> + Send + 'static {
    let abort_guard = AbortOnDrop(handle.abort_handle());
    async move {
        let _abort_guard = abort_guard;
        match handle.await {
            Ok(r) => r,
            Err(e) if e.is_cancelled() => Ok(()),
            Err(e) => std::panic::resume_unwind(e.into_panic()),
        }
    }
}

/// Awaits every shard of a FIFO group member and hands each result to
/// `on_end` as it lands. A shard that ends while `shutdown` is still live
/// cancels `exits` at once, so the group stops without waiting on the others.
#[allow(dead_code)] // every caller is feature-gated
pub(crate) async fn join_shards(
    handles: Vec<tokio::task::JoinHandle<Result<()>>>,
    shutdown: &CancellationToken,
    exits: &CancellationToken,
    mut on_end: impl FnMut(std::result::Result<Result<()>, JoinError>),
) {
    let mut shards = JoinSet::new();
    for handle in handles {
        shards.spawn(shard_task(handle));
    }
    while let Some(res) = shards.join_next().await {
        // Recorded before it is reported, so a drain that aborts at once keeps it.
        on_end(res);
        if !shutdown.is_cancelled() {
            exits.cancel();
        }
    }
}

/// Map a `JoinSet::join_next` result onto running `errors` / `panics`
/// counters. Shared by `ConsumerSupervisor::run_until_timeout` and each
/// backend's `run_fifo_until_timeout`.
///
/// `Ok(Ok(()))` → success, ignored
/// `Ok(Err(ShoveError))` → `errors += 1`
/// Cancellation (`JoinError::is_cancelled`) → ignored
/// Other `JoinError` → `panics += 1`
pub(crate) fn tally_join_result(
    res: std::result::Result<Result<()>, JoinError>,
    errors: &mut usize,
    panics: &mut usize,
) {
    match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::error!(error = %e, "consumer task failed");
            *errors += 1;
        }
        Err(e) if e.is_cancelled() => {}
        Err(e) => {
            tracing::error!(error = %e, "consumer task panicked");
            *panics += 1;
        }
    }
}

/// Drive an already-spawned set of FIFO shard task handles the way
/// [`ConsumerSupervisor::run_until_timeout`] drives its tasks: until
/// `signal` completes, `shutdown` is cancelled or any shard ends on its own,
/// then cancel `shutdown` and drain the rest within `drain_timeout`.
///
/// Each handle is wrapped so that an abort reads as `Ok(())`, a panic
/// resurfaces, and aborting the wrapper on a drain timeout aborts the shard
/// instead of detaching it. `drain_timeout = Duration::ZERO` aborts at once.
#[allow(dead_code)] // every caller is feature-gated; unused under --no-default-features
pub(crate) async fn drive_fifo_until_timeout<S>(
    handles: Vec<tokio::task::JoinHandle<Result<()>>>,
    shutdown: CancellationToken,
    signal: S,
    drain_timeout: Duration,
) -> SupervisorOutcome
where
    S: Future<Output = ()> + Send + 'static,
{
    let mut tasks: JoinSet<Result<()>> = JoinSet::new();
    for handle in handles {
        tasks.spawn(shard_task(handle));
    }
    drive_until_timeout(&mut tasks, &shutdown, signal, drain_timeout).await
}

/// Waits until `signal` completes, `shutdown` is cancelled or any task in
/// `tasks` ends on its own, then cancels `shutdown` and waits up to
/// `drain_timeout` for the rest, aborting whatever still runs after that.
/// Every task's error or panic is counted, the early one's included.
async fn drive_until_timeout<S>(
    tasks: &mut JoinSet<Result<()>>,
    shutdown: &CancellationToken,
    signal: S,
    drain_timeout: Duration,
) -> SupervisorOutcome
where
    S: Future<Output = ()> + Send + 'static,
{
    let mut errors = 0usize;
    let mut panics = 0usize;

    // `join_next` yields `None` with no task left, which disables that arm,
    // so an empty set still waits for its signal.
    tokio::select! {
        biased;
        _ = signal => {}
        _ = shutdown.cancelled() => {}
        Some(res) = tasks.join_next() => {
            tracing::warn!("a consumer task ended before shutdown; stopping the rest");
            tally_join_result(res, &mut errors, &mut panics);
        }
    }
    shutdown.cancel();

    let drain = async {
        while let Some(res) = tasks.join_next().await {
            tally_join_result(res, &mut errors, &mut panics);
        }
    };
    let timed_out = tokio::time::timeout(drain_timeout, drain).await.is_err();
    if timed_out {
        tracing::warn!(
            timeout_ms = drain_timeout.as_millis() as u64,
            "drain timeout elapsed; aborting surviving tasks"
        );
        tasks.abort_all();
        while let Some(res) = tasks.join_next().await {
            tally_join_result(res, &mut errors, &mut panics);
        }
    }
    SupervisorOutcome {
        errors,
        panics,
        timed_out,
    }
}

// ---------------------------------------------------------------------------
// ConsumerSupervisor<B, Ctx>
// ---------------------------------------------------------------------------

pub struct ConsumerSupervisor<B: Backend, Ctx: Clone + Send + Sync + 'static = ()> {
    consumer: B::ConsumerImpl,
    ctx: Ctx,
    shutdown: CancellationToken,
    tasks: JoinSet<Result<()>>,
    /// Queue names of every topic registered through `register` /
    /// `register_fifo`, used to reject duplicate registrations on the same
    /// supervisor (which would silently double-spawn consumer or shard
    /// tasks on the same broker queue).
    registered: std::collections::HashSet<&'static str>,
}

impl<B: Backend> ConsumerSupervisor<B, ()> {
    pub(crate) fn new(client: &B::Client) -> Self {
        Self {
            consumer: B::make_consumer(client),
            ctx: (),
            shutdown: CancellationToken::new(),
            tasks: JoinSet::new(),
            registered: std::collections::HashSet::new(),
        }
    }

    pub fn with_context<Ctx: Clone + Send + Sync + 'static>(
        self,
        ctx: Ctx,
    ) -> ConsumerSupervisor<B, Ctx> {
        ConsumerSupervisor {
            consumer: self.consumer,
            ctx,
            shutdown: self.shutdown,
            tasks: self.tasks,
            registered: self.registered,
        }
    }
}

impl<B: Backend, Ctx: Clone + Send + Sync + 'static> ConsumerSupervisor<B, Ctx> {
    pub fn cancellation_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    pub fn register<T, H>(&mut self, handler: H, options: ConsumerOptions<B>) -> Result<()>
    where
        T: Topic,
        H: MessageHandler<T, Context = Ctx>,
    {
        let queue = T::topology().queue();
        reject_broadcast::<T>("ConsumerSupervisor::register")?;
        let inner = options.with_shutdown(self.shutdown.clone()).into_inner();
        B::check_registration(T::topology(), inner.max_reconnect_attempts)?;
        if T::topology().sequencing().is_some() {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' has a sequencing config; `ConsumerSupervisor::register` \
                 would silently drop FIFO ordering. Use `register_fifo` instead."
            )));
        }
        inner.refuse_broadcast_start(queue, "ConsumerSupervisor::register")?;
        if !self.registered.insert(queue) {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' is already registered on this supervisor"
            )));
        }
        let consumer = self.consumer.clone();
        let ctx = self.ctx.clone();
        self.tasks
            .spawn(async move { consumer.run::<T, H>(handler, ctx, inner).await });
        Ok(())
    }

    /// Register a handler for a [`SequencedTopic`]: one poller per routing
    /// shard on the sharded backends (Redis, NATS, RabbitMQ, SQS, InMemory),
    /// or a single task covering the assigned partitions on Kafka, which gets
    /// its per-key ordering from partition assignment rather than from shard
    /// queues.
    ///
    /// Unlike every backend's `ConsumerGroupConfig`-based `register_fifo`,
    /// which rejects `concurrent_processing(true)`, this path accepts
    /// [`ConsumerOptions::concurrent_processing`]. That is deliberate:
    /// rejecting it would break every existing caller, because unlike the
    /// per-backend `ConsumerGroupConfig`s — which default the flag to `false`
    /// — [`ConsumerOptions::new`] defaults it to **`true`**, so the guard
    /// would fire on a default, unmodified `ConsumerOptions`.
    ///
    /// This method is generic over every backend, and what the flag buys
    /// varies by the backend's FIFO loop:
    ///
    /// - **SQS and RabbitMQ** honour it. Their sequenced shard loop holds at
    ///   most one in-flight message per sequence key and bounds the rest by
    ///   prefetch (which [`ConsumerOptions::into_inner`] clamps to 1 when the
    ///   flag is false), so prefetch buys concurrency *across* keys while
    ///   order *within* a key is preserved.
    /// - **Redis** reads prefetch as a batch size only; its shard loop still
    ///   handles one message at a time.
    /// - **Kafka, NATS and InMemory** discard it. Their FIFO paths read
    ///   neither the flag nor `prefetch_count` (NATS pins
    ///   `max_ack_pending: 1`; InMemory's shards share a busy counter).
    ///
    /// It is never an ordering hazard on any of them. But note the residual
    /// inconsistency this leaves: on Kafka and NATS the same flag is a hard
    /// error via `consumer_group()` and silently inert here. InMemory is not
    /// inconsistent in that way — its `ConsumerGroupConfig` has no such flag
    /// at all, so only `ConsumerOptions` can carry one.
    ///
    /// [`ConsumerOptions::concurrent_processing`]: crate::consumer::ConsumerOptions::concurrent_processing
    /// [`ConsumerOptions::into_inner`]: crate::consumer::ConsumerOptions
    /// [`ConsumerOptions::new`]: crate::consumer::ConsumerOptions::new
    pub async fn register_fifo<T, H>(
        &mut self,
        handler: H,
        options: ConsumerOptions<B>,
    ) -> Result<()>
    where
        T: SequencedTopic,
        H: MessageHandler<T, Context = Ctx>,
    {
        let queue = T::topology().queue();
        let inner = options.with_shutdown(self.shutdown.clone()).into_inner();
        B::check_registration(T::topology(), inner.max_reconnect_attempts)?;
        if T::topology().sequencing().is_none() {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' implements `SequencedTopic` but its topology has no \
                 sequencing config; `ConsumerSupervisor::register_fifo` would attach to \
                 FIFO shard queues that were never declared. Use `register` for \
                 unsequenced topics, or add `.sequenced(...)` to the topology."
            )));
        }
        inner.refuse_broadcast_start(queue, "ConsumerSupervisor::register_fifo")?;
        if !self.registered.insert(queue) {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' is already registered on this supervisor"
            )));
        }
        let ctx = self.ctx.clone();
        let handles = self
            .consumer
            .spawn_fifo_shards::<T, H>(handler, ctx, inner)
            .await?;
        for handle in handles {
            self.tasks.spawn(shard_task(handle));
        }
        Ok(())
    }

    /// Runs the registered consumers until one of three things happens:
    /// `signal` completes, the [`cancellation_token`](Self::cancellation_token)
    /// is cancelled, or any consumer task ends on its own. Then it cancels
    /// the remaining tasks and waits up to `drain_timeout` for them to
    /// finish, aborting any still running after that.
    ///
    /// A consumer task returns only at shutdown or on a failure it could not
    /// recover from, such as an exhausted reconnect budget or a subscription
    /// that ended. The supervisor stops on the first one rather than run on
    /// with that consumer gone, and the returned [`SupervisorOutcome`] counts
    /// its error or panic with those of the drained tasks.
    ///
    /// With no consumer registered it waits for `signal` or the token.
    pub async fn run_until_timeout<S>(
        mut self,
        signal: S,
        drain_timeout: Duration,
    ) -> SupervisorOutcome
    where
        S: Future<Output = ()> + Send + 'static,
    {
        drive_until_timeout(&mut self.tasks, &self.shutdown, signal, drain_timeout).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[test]
    fn clean_outcome_has_exit_code_zero() {
        assert_eq!(SupervisorOutcome::default().exit_code(), 0);
        assert!(SupervisorOutcome::default().is_clean());
    }

    #[test]
    fn errors_produce_exit_code_one() {
        let o = SupervisorOutcome {
            errors: 3,
            panics: 0,
            timed_out: false,
        };
        assert_eq!(o.exit_code(), 1);
    }

    #[test]
    fn panics_outrank_errors() {
        let o = SupervisorOutcome {
            errors: 3,
            panics: 1,
            timed_out: false,
        };
        assert_eq!(o.exit_code(), 2);
    }

    #[test]
    fn timeout_outranks_everything() {
        let o = SupervisorOutcome {
            errors: 3,
            panics: 1,
            timed_out: true,
        };
        assert_eq!(o.exit_code(), 3);
    }

    #[test]
    fn adding_to_a_tally_at_the_top_stays_at_the_top() {
        let mut tally = ShutdownTally {
            errors: usize::MAX,
            panics: usize::MAX,
        };

        tally.add(ShutdownTally {
            errors: 1,
            panics: 1,
        });

        assert_eq!(tally.errors, usize::MAX);
        assert_eq!(tally.panics, usize::MAX);
    }

    use crate::error::ShoveError;

    #[tokio::test]
    async fn tally_increments_errors_on_task_failure() {
        let mut errors = 0usize;
        let mut panics = 0usize;
        tally_join_result(
            Ok(Err(ShoveError::Topology("test".into()))),
            &mut errors,
            &mut panics,
        );
        assert_eq!(errors, 1);
        assert_eq!(panics, 0);
    }

    #[tokio::test]
    async fn tally_increments_panics_on_join_panic() {
        let handle = tokio::spawn(async { panic!("boom") });
        let join_err = handle.await.unwrap_err();
        assert!(join_err.is_panic());
        let mut errors = 0usize;
        let mut panics = 0usize;
        tally_join_result(Err(join_err), &mut errors, &mut panics);
        assert_eq!(panics, 1);
        assert_eq!(errors, 0);
    }

    #[tokio::test]
    async fn tally_ignores_cancellation() {
        let handle: tokio::task::JoinHandle<Result<()>> = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        });
        handle.abort();
        let join_err = handle.await.unwrap_err();
        assert!(join_err.is_cancelled());
        let mut errors = 0usize;
        let mut panics = 0usize;
        tally_join_result(Err(join_err), &mut errors, &mut panics);
        assert_eq!(errors, 0);
        assert_eq!(panics, 0);
    }

    #[test]
    fn tally_does_not_count_success() {
        let mut errors = 0usize;
        let mut panics = 0usize;
        tally_join_result(Ok(Ok(())), &mut errors, &mut panics);
        assert_eq!(errors, 0);
        assert_eq!(panics, 0);
    }

    // -----------------------------------------------------------------------
    // drive_fifo_until_timeout — synthetic JoinHandle tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn drive_fifo_until_timeout_clean_completion_no_signal() {
        // Shards that end on their own with no signal end the drive: the rest
        // are cancelled and drained, and a clean end counts nothing.
        let handles: Vec<tokio::task::JoinHandle<Result<()>>> = vec![
            tokio::spawn(async { Ok(()) }),
            tokio::spawn(async { Ok(()) }),
        ];
        let shutdown = CancellationToken::new();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            drive_fifo_until_timeout(
                handles,
                shutdown.clone(),
                std::future::pending::<()>(),
                Duration::from_secs(1),
            ),
        )
        .await
        .expect("the drive returns without a signal");
        assert!(outcome.is_clean(), "unexpected outcome: {outcome:?}");
        assert!(shutdown.is_cancelled());
    }

    #[tokio::test]
    async fn drive_fifo_until_timeout_returns_when_one_shard_fails_without_a_signal() {
        let shutdown = CancellationToken::new();
        let drained = Arc::new(AtomicBool::new(false));
        let survivor = tokio::spawn({
            let shutdown = shutdown.clone();
            let drained = Arc::clone(&drained);
            async move {
                shutdown.cancelled().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                drained.store(true, Ordering::SeqCst);
                Ok(())
            }
        });
        let failing = tokio::spawn(async { Err(ShoveError::Topology("shard ended".into())) });

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            drive_fifo_until_timeout(
                vec![survivor, failing],
                shutdown.clone(),
                std::future::pending::<()>(),
                Duration::from_secs(5),
            ),
        )
        .await
        .expect("the drive returns without a signal");

        assert_eq!(
            outcome,
            SupervisorOutcome {
                errors: 1,
                panics: 0,
                timed_out: false,
            }
        );
        assert!(shutdown.is_cancelled(), "the other shards are cancelled");
        assert!(drained.load(Ordering::SeqCst), "and drained, not aborted");
    }

    #[tokio::test]
    async fn join_shards_records_a_shard_before_reporting_its_exit() {
        let shutdown = CancellationToken::new();
        let exits = CancellationToken::new();
        let recorded = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let failing = tokio::spawn(async { Err(ShoveError::Topology("shard ended".into())) });
        let survivor = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                shutdown.cancelled().await;
                Ok(())
            }
        });
        let member = tokio::spawn({
            let (shutdown, exits, recorded) =
                (shutdown.clone(), exits.clone(), Arc::clone(&recorded));
            async move {
                join_shards(vec![failing, survivor], &shutdown, &exits, |res| {
                    if matches!(res, Ok(Err(_))) {
                        recorded.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .await;
            }
        });

        exits.cancelled().await;
        // A drain with no grace aborts the member as soon as the exit is seen.
        member.abort();
        let _ = member.await;

        assert_eq!(
            recorded.load(Ordering::SeqCst),
            1,
            "the shard that triggered the exit is recorded before the exit is reported"
        );
    }

    #[tokio::test]
    async fn drive_fifo_until_timeout_signal_then_clean_drain() {
        // Signal fires while shards are sleeping; they complete inside the
        // drain window so timed_out stays false.
        let handles: Vec<tokio::task::JoinHandle<Result<()>>> = vec![
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(())
            }),
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(())
            }),
        ];
        let shutdown = CancellationToken::new();
        let outcome = drive_fifo_until_timeout(
            handles,
            shutdown.clone(),
            async { /* signal ready immediately */ },
            Duration::from_secs(1),
        )
        .await;
        assert!(outcome.is_clean(), "unexpected outcome: {outcome:?}");
        assert!(
            shutdown.is_cancelled(),
            "shutdown must be cancelled once the signal fires"
        );
    }

    #[tokio::test]
    async fn drive_fifo_until_timeout_drain_timeout_aborts_surviving_shards() {
        // Shards never finish on their own; after signal fires the drain
        // window elapses and `abort_all` short-circuits them. Cancellation
        // surfaces as `is_cancelled()` join errors that the wrapper maps to
        // Ok(()), so the outcome is timed_out without false errors/panics.
        let handles: Vec<tokio::task::JoinHandle<Result<()>>> = (0..3)
            .map(|_| {
                tokio::spawn(async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(())
                })
            })
            .collect();
        let shutdown = CancellationToken::new();
        let outcome = drive_fifo_until_timeout(
            handles,
            shutdown.clone(),
            async {},
            Duration::from_millis(20),
        )
        .await;
        assert!(outcome.timed_out, "expected timed_out: {outcome:?}");
        assert_eq!(outcome.errors, 0);
        assert_eq!(outcome.panics, 0);
        assert!(shutdown.is_cancelled());
    }

    #[tokio::test]
    async fn drive_fifo_until_timeout_propagates_shard_panic() {
        // A panicking shard surfaces through the wrapper's
        // `resume_unwind(into_panic())` path. The outer JoinSet catches the
        // resumed panic and tally_join_result counts it as a panic.
        let handles: Vec<tokio::task::JoinHandle<Result<()>>> =
            vec![tokio::spawn(async { panic!("synthetic shard panic") })];
        let shutdown = CancellationToken::new();
        let outcome = drive_fifo_until_timeout(
            handles,
            shutdown,
            std::future::pending::<()>(),
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(
            outcome.panics, 1,
            "shard panic must be tallied: {outcome:?}"
        );
        assert_eq!(outcome.errors, 0);
        assert!(!outcome.timed_out);
    }

    #[tokio::test]
    async fn drive_fifo_until_timeout_tallies_shard_error() {
        // A shard that returns `Err(_)` increments the error counter and
        // does not panic.
        let handles: Vec<tokio::task::JoinHandle<Result<()>>> = vec![tokio::spawn(async {
            Err(ShoveError::Topology("synthetic shard error".into()))
        })];
        let shutdown = CancellationToken::new();
        let outcome = drive_fifo_until_timeout(
            handles,
            shutdown,
            std::future::pending::<()>(),
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(
            outcome.errors, 1,
            "shard error must be tallied: {outcome:?}"
        );
        assert_eq!(outcome.panics, 0);
        assert!(!outcome.timed_out);
    }
}

#[cfg(all(test, feature = "inmemory"))]
mod inmemory_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use serde::{Deserialize, Serialize};

    use super::SupervisorOutcome;
    use crate::consumer::ConsumerOptions;
    use crate::error::ShoveError;
    use crate::inmemory::InMemoryConfig;
    use crate::markers::InMemory;
    use crate::topic::SequencedTopic;
    use crate::topology::{SequenceFailure, TopologyBuilder};
    use crate::{
        Broker, MessageHandler, MessageMetadata, Outcome, define_sequenced_topic, define_topic,
    };

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct LedgerEntry {
        account_id: String,
    }

    define_sequenced_topic!(
        Ledger,
        LedgerEntry,
        |msg| msg.account_id.clone(),
        TopologyBuilder::new("supervisor-ledger-test")
            .sequenced(SequenceFailure::FailAll)
            .hold_queue(Duration::from_millis(50))
            .dlq()
            .build()
    );

    struct NoopHandler;
    impl MessageHandler<Ledger> for NoopHandler {
        type Context = ();
        async fn handle(&self, _: LedgerEntry, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn register_fifo_runs_cleanly() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut sup = broker.consumer_supervisor();
        sup.register_fifo::<Ledger, _>(NoopHandler, ConsumerOptions::<InMemory>::new())
            .await
            .expect("register_fifo");

        let token = sup.cancellation_token();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            token.cancel();
        });

        let outcome = sup
            .run_until_timeout(std::future::pending::<()>(), Duration::from_secs(1))
            .await;
        assert!(outcome.is_clean(), "unexpected outcome: {outcome:?}");
    }

    #[tokio::test]
    async fn register_rejection_points_at_register_fifo() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut sup = broker.consumer_supervisor();
        let result = sup.register::<Ledger, _>(NoopHandler, ConsumerOptions::<InMemory>::new());
        match result {
            Err(ShoveError::Topology(msg)) => {
                assert!(msg.contains("register_fifo"), "unexpected msg: {msg}");
            }
            other => panic!("expected Topology error, got {other:?}"),
        }
    }

    /// `with_broadcast_start` is read by `BroadcastSubscriber::subscribe`
    /// alone. The supervisor refuses it at registration, synchronously, and
    /// leaves the topic registrable with fixed options.
    #[tokio::test]
    async fn supervisor_register_rejects_broadcast_start() {
        use crate::broadcast::BroadcastStart;

        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker.topology().declare::<Notes>().await.expect("declare");

        let mut sup = broker.consumer_supervisor();
        let err = sup
            .register::<Notes, _>(
                NoteHandler,
                ConsumerOptions::<InMemory>::new().with_broadcast_start(BroadcastStart::Head),
            )
            .expect_err("a set broadcast start must be refused at register");
        let ShoveError::Topology(msg) = err else {
            panic!("expected ShoveError::Topology, got {err:?}");
        };
        assert!(msg.contains("supervisor-notes-test"), "{msg}");
        assert!(msg.contains("with_broadcast_start(Head)"), "{msg}");
        assert!(msg.contains("ConsumerSupervisor::register"), "{msg}");

        sup.register::<Notes, _>(NoteHandler, ConsumerOptions::<InMemory>::new())
            .expect("a refused register leaves the topic free to register again");
    }

    #[tokio::test]
    async fn supervisor_register_fifo_rejects_broadcast_start() {
        use crate::broadcast::BroadcastStart;

        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut sup = broker.consumer_supervisor();
        let err = sup
            .register_fifo::<Ledger, _>(
                NoopHandler,
                ConsumerOptions::<InMemory>::new().with_broadcast_start(BroadcastStart::Tail),
            )
            .await
            .expect_err("a set broadcast start must be refused at register_fifo");
        let ShoveError::Topology(msg) = err else {
            panic!("expected ShoveError::Topology, got {err:?}");
        };
        assert!(msg.contains("supervisor-ledger-test"), "{msg}");
        assert!(msg.contains("with_broadcast_start(Tail)"), "{msg}");
        assert!(msg.contains("ConsumerSupervisor::register_fifo"), "{msg}");

        sup.register_fifo::<Ledger, _>(NoopHandler, ConsumerOptions::<InMemory>::new())
            .await
            .expect("a refused register_fifo leaves the topic free to register again");
    }

    #[tokio::test]
    async fn register_fifo_rejects_duplicate_topic() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker
            .topology()
            .declare::<Ledger>()
            .await
            .expect("declare");

        let mut sup = broker.consumer_supervisor();
        sup.register_fifo::<Ledger, _>(NoopHandler, ConsumerOptions::<InMemory>::new())
            .await
            .expect("first register_fifo should succeed");

        let result = sup
            .register_fifo::<Ledger, _>(NoopHandler, ConsumerOptions::<InMemory>::new())
            .await;
        match result {
            Err(ShoveError::Topology(msg)) => {
                assert!(msg.contains("already registered"), "unexpected msg: {msg}");
            }
            other => panic!("expected Topology error, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // register / register_fifo additional rejection paths and drain timeout
    // -----------------------------------------------------------------------

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Note {
        body: String,
    }

    define_topic!(
        Notes,
        Note,
        TopologyBuilder::new("supervisor-notes-test").build()
    );

    struct NoteHandler;
    impl MessageHandler<Notes> for NoteHandler {
        type Context = ();
        async fn handle(&self, _: Note, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    // A SequencedTopic intentionally paired with a non-sequenced topology so
    // we can exercise the runtime check in `register_fifo` that the topology
    // actually has `.sequenced(...)`.
    define_sequenced_topic!(
        UnsequencedBySchema,
        LedgerEntry,
        |msg| msg.account_id.clone(),
        TopologyBuilder::new("supervisor-no-seq-test").build()
    );

    struct UnsequencedHandler;
    impl MessageHandler<UnsequencedBySchema> for UnsequencedHandler {
        type Context = ();
        async fn handle(&self, _: LedgerEntry, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn register_rejects_duplicate_non_sequenced_topic() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker.topology().declare::<Notes>().await.expect("declare");

        let mut sup = broker.consumer_supervisor();
        sup.register::<Notes, _>(NoteHandler, ConsumerOptions::<InMemory>::new())
            .expect("first register should succeed");

        let result = sup.register::<Notes, _>(NoteHandler, ConsumerOptions::<InMemory>::new());
        match result {
            Err(ShoveError::Topology(msg)) => {
                assert!(msg.contains("already registered"), "unexpected msg: {msg}");
            }
            other => panic!("expected Topology error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn register_fifo_rejects_topic_without_sequencing_config() {
        // The macro-generated `UnsequencedBySchema` implements `SequencedTopic`
        // but its topology has no `.sequenced(...)`. `register_fifo` must
        // reject it rather than silently attaching to shard queues that were
        // never declared.
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        // Skip declaring the topology — declaration would also fail (or be
        // no-op) and isn't what we're testing.

        let mut sup = broker.consumer_supervisor();
        let result = sup
            .register_fifo::<UnsequencedBySchema, _>(
                UnsequencedHandler,
                ConsumerOptions::<InMemory>::new(),
            )
            .await;
        match result {
            Err(ShoveError::Topology(msg)) => {
                assert!(
                    msg.contains("no \nsequencing config") || msg.contains("sequencing config"),
                    "unexpected msg: {msg}"
                );
            }
            other => panic!("expected Topology error, got {other:?}"),
        }
    }

    /// Handler that ignores cancellation and never returns within the test
    /// window, forcing the supervisor's drain timeout to elapse.
    struct StuckHandler;
    impl MessageHandler<Notes> for StuckHandler {
        type Context = ();
        async fn handle(&self, _: Note, _: MessageMetadata, _: &()) -> Outcome {
            std::future::pending::<()>().await;
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn run_until_timeout_drain_timeout_aborts_surviving_tasks() {
        // Publish one message, register a handler that blocks forever, fire
        // the signal immediately. The consumer task is still inside the
        // handler when shutdown is cancelled, so the drain window elapses
        // and `abort_all` triggers the timed_out branch.
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker.topology().declare::<Notes>().await.expect("declare");

        // Disable the handler timeout so the handler stays inside `.handle()`
        // long enough for the drain timeout to fire instead of the handler
        // timeout returning Retry.
        let opts = ConsumerOptions::<InMemory>::new().without_handler_timeout();

        let mut sup = broker.consumer_supervisor();
        sup.register::<Notes, _>(StuckHandler, opts)
            .expect("register");

        let publisher = broker.publisher().await.expect("publisher");
        publisher
            .publish::<Notes>(&Note {
                body: "stuck".into(),
            })
            .await
            .expect("publish");

        // Give the consumer a moment to pick up the message and enter the
        // handler before we signal shutdown.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let outcome = sup
            .run_until_timeout(
                async { /* signal immediately */ },
                Duration::from_millis(50),
            )
            .await;

        assert!(
            outcome.timed_out,
            "expected drain timeout, got: {outcome:?}"
        );
        assert_eq!(outcome.exit_code(), 3);
    }

    // -----------------------------------------------------------------------
    // A consumer task that ends before shutdown ends the supervisor
    // -----------------------------------------------------------------------

    define_topic!(
        Undeclared,
        Note,
        TopologyBuilder::new("supervisor-undeclared-test").build()
    );

    struct UndeclaredHandler;
    impl MessageHandler<Undeclared> for UndeclaredHandler {
        type Context = ();
        async fn handle(&self, _: Note, _: MessageMetadata, _: &()) -> Outcome {
            Outcome::Ack
        }
    }

    /// Counts the calls it has entered and the ones it has finished.
    #[derive(Clone, Default)]
    struct SlowHandler {
        entered: Arc<AtomicUsize>,
        finished: Arc<AtomicUsize>,
    }
    impl MessageHandler<Notes> for SlowHandler {
        type Context = ();
        async fn handle(&self, _: Note, _: MessageMetadata, _: &()) -> Outcome {
            self.entered.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(200)).await;
            self.finished.fetch_add(1, Ordering::SeqCst);
            Outcome::Ack
        }
    }

    #[tokio::test]
    async fn run_until_timeout_returns_when_a_task_fails_without_a_signal() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker.topology().declare::<Notes>().await.expect("declare");
        let handler = SlowHandler::default();
        let mut sup = broker.consumer_supervisor();
        sup.register::<Notes, _>(handler.clone(), ConsumerOptions::<InMemory>::new())
            .expect("register");
        let publisher = broker.publisher().await.expect("publisher");
        publisher
            .publish::<Notes>(&Note {
                body: "in flight".into(),
            })
            .await
            .expect("publish");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while handler.entered.load(Ordering::SeqCst) == 0 {
            assert!(tokio::time::Instant::now() < deadline, "never handled");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Its queue was never declared, so this consumer task fails at once.
        sup.register::<Undeclared, _>(UndeclaredHandler, ConsumerOptions::<InMemory>::new())
            .expect("register");
        let token = sup.cancellation_token();

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            sup.run_until_timeout(std::future::pending::<()>(), Duration::from_secs(5)),
        )
        .await
        .expect("the supervisor returns without a signal");

        assert_eq!(
            outcome,
            SupervisorOutcome {
                errors: 1,
                panics: 0,
                timed_out: false,
            }
        );
        assert!(token.is_cancelled(), "the other tasks are cancelled");
        assert_eq!(
            handler.finished.load(Ordering::SeqCst),
            1,
            "the other task's message in flight is drained, not aborted"
        );
    }

    #[tokio::test]
    async fn run_until_timeout_drains_on_a_signal_as_before() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        broker.topology().declare::<Notes>().await.expect("declare");
        let mut sup = broker.consumer_supervisor();
        sup.register::<Notes, _>(NoteHandler, ConsumerOptions::<InMemory>::new())
            .expect("register");
        let token = sup.cancellation_token();
        let started = tokio::time::Instant::now();

        let outcome = sup
            .run_until_timeout(
                tokio::time::sleep(Duration::from_millis(200)),
                Duration::from_secs(5),
            )
            .await;

        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(outcome.is_clean(), "unexpected outcome: {outcome:?}");
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn run_until_timeout_without_tasks_waits_for_the_signal() {
        let broker = Broker::<InMemory>::new(InMemoryConfig::default())
            .await
            .expect("broker");
        let sup = broker.consumer_supervisor();

        let waited = tokio::time::timeout(
            Duration::from_millis(200),
            sup.run_until_timeout(std::future::pending::<()>(), Duration::from_secs(1)),
        )
        .await;

        assert!(waited.is_err(), "returned with no task ended: {waited:?}");
    }
}
