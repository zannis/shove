//! Respawn supervision for coordinated consumer groups.
//!
//! A consumer task that exits (non-retryable error, exhausted reconnect
//! budget, panic) leaves its group below its configured member count. The
//! group run loop, `RegistryImpl::run_until_timeout` and the autoscaled path
//! of `ConsumerGroup::run_until_timeout`, ticks [`ensure_min`] for every group
//! on every backend, with or without an autoscaler, so the group itself puts
//! a crashed member back.
//!
//! Rounds are spaced by exponential backoff. A round counts as failed until
//! its members have stood for [`RESPAWN_HEALTHY_AFTER`]; after
//! [`RESPAWN_CIRCUIT_LIMIT`] failed rounds in a row the breaker opens and the
//! group run gives up: it drains every group and returns with an error, so a
//! persistent failure ends the process for its orchestrator to restart rather
//! than leave it running with no members.
//!
//! The state machine is shared rather than duplicated per backend: it carries
//! no backend-specific behavior, and this crate has a history of delivery
//! semantics drifting between backends when the same logic is written twice.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

/// First backoff step after a respawn round whose members died.
pub(crate) const RESPAWN_BACKOFF_BASE: Duration = Duration::from_secs(1);
/// Ceiling for the exponential backoff between respawn rounds.
pub(crate) const RESPAWN_BACKOFF_MAX: Duration = Duration::from_secs(60);
/// Consecutive failed respawn rounds that open the breaker and end the run.
pub(crate) const RESPAWN_CIRCUIT_LIMIT: u32 = 5;
/// How long a respawn round must stand before it counts as healthy and
/// resets the failure streak.
pub(crate) const RESPAWN_HEALTHY_AFTER: Duration = Duration::from_secs(60);

/// Largest exponent applied to [`RESPAWN_BACKOFF_BASE`]. `2^6 = 64` already
/// exceeds [`RESPAWN_BACKOFF_MAX`] at a 1s base; capping keeps the shift far
/// inside `u32` regardless of how the constants are retuned.
const MAX_BACKOFF_EXPONENT: u32 = 6;

/// What a supervision tick should do for one group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RespawnPlan {
    /// Nothing: the group is at its count, or the backoff still runs.
    Wait,
    /// Spawn this many members.
    Spawn(usize),
    /// The breaker is open: stop the run.
    GiveUp,
}

/// Backoff and breaker state for topping a group back up to its member
/// count. Drive it once per supervision tick: [`plan`] decides the round,
/// then [`commit`] records what was spawned.
///
/// [`plan`]: RespawnSupervisor::plan
/// [`commit`]: RespawnSupervisor::commit
#[derive(Debug, Default)]
pub(crate) struct RespawnSupervisor {
    /// Consecutive respawn rounds that did not hold.
    consecutive_failures: u32,
    /// Earliest instant the next round may run.
    not_before: Option<Instant>,
    /// When the last round ran, used to age it against
    /// [`RESPAWN_HEALTHY_AFTER`].
    last_respawn_at: Option<Instant>,
    /// Live count the last round reached. Still being at or above it later is
    /// what certifies the round as healthy.
    watermark: usize,
}

impl RespawnSupervisor {
    /// Decide this tick's round for a group with `live` of `min` members.
    pub(crate) fn plan(&mut self, live: usize, min: usize, queue: &str) -> RespawnPlan {
        self.check_health(live);

        if live >= min {
            return RespawnPlan::Wait;
        }

        if let Some(gate) = self.not_before
            && Instant::now() < gate
        {
            debug!(group = %queue, live, min, "respawn gated: backoff still open");
            return RespawnPlan::Wait;
        }

        if self.consecutive_failures >= RESPAWN_CIRCUIT_LIMIT {
            error!(
                group = %queue,
                live,
                min,
                consecutive_failures = self.consecutive_failures,
                "respawn breaker opened: consecutive respawn rounds died; giving up"
            );
            return RespawnPlan::GiveUp;
        }

        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        RespawnPlan::Spawn(min.saturating_sub(live))
    }

    /// Record a round of `count` members spawned when `live_before` were live.
    pub(crate) fn commit(&mut self, live_before: usize, count: usize) {
        let now = Instant::now();
        let exponent = self.consecutive_failures.min(MAX_BACKOFF_EXPONENT);
        let delay = RESPAWN_BACKOFF_BASE
            .saturating_mul(2u32.saturating_pow(exponent))
            .min(RESPAWN_BACKOFF_MAX);

        self.last_respawn_at = Some(now);
        self.watermark = live_before.saturating_add(count);
        // `None` on overflow degrades to "no gate", which only ever permits an
        // earlier respawn: the safe direction.
        self.not_before = now.checked_add(delay);
    }

    /// Reset the failure streak if the last round is still standing after
    /// [`RESPAWN_HEALTHY_AFTER`].
    fn check_health(&mut self, live: usize) {
        let Some(at) = self.last_respawn_at else {
            return;
        };
        if at.elapsed() < RESPAWN_HEALTHY_AFTER || live < self.watermark {
            return;
        }
        *self = Self::default();
    }
}

/// A consumer group as respawn supervision sees it.
pub(crate) trait GroupMembers {
    fn queue(&self) -> &str;
    /// Whether the group has been told to stop; nothing is respawned then.
    fn is_shutting_down(&self) -> bool;
    /// The member count to restore.
    fn min_members(&self) -> usize;
    /// Drops finished members, harvesting their panics into the tally.
    fn prune_finished(&mut self);
    /// Members still running, after [`prune_finished`](Self::prune_finished).
    fn live_members(&self) -> usize;
    fn respawn(&mut self) -> &mut RespawnSupervisor;
    fn spawn_member(&mut self);
}

/// One supervision tick for `group`: put back members that ended on their
/// own, within the backoff. Returns `false` once the breaker has opened and
/// the run should give up.
pub(crate) fn ensure_min(group: &mut impl GroupMembers) -> bool {
    // A member spawned into a group that is shutting down would be born cancelled.
    if group.is_shutting_down() {
        return true;
    }
    group.prune_finished();
    let live = group.live_members();
    let min = group.min_members();
    let queue = group.queue().to_owned();
    match group.respawn().plan(live, min, &queue) {
        RespawnPlan::Wait => true,
        RespawnPlan::GiveUp => false,
        RespawnPlan::Spawn(count) => {
            for _ in 0..count {
                group.spawn_member();
            }
            group.respawn().commit(live, count);
            info!(
                group = %queue,
                spawned = count,
                live_before = live,
                min,
                "respawned consumers to restore the group's member count"
            );
            true
        }
    }
}

/// A group's live members: each one's own token, busy flag and task.
pub(crate) type Members = Vec<(CancellationToken, Arc<AtomicBool>, JoinHandle<()>)>;

/// Drops finished tasks from a group's `members` and `retiring` lists,
/// harvesting each one's panic into `panic_count` so it still reaches the
/// shutdown tally.
pub(crate) fn prune_finished(
    members: &mut Members,
    retiring: &mut Vec<JoinHandle<()>>,
    panic_count: &AtomicUsize,
    queue: &str,
) {
    members.retain_mut(|(_, _, handle)| !harvest_if_finished(handle, panic_count, queue));
    retiring.retain_mut(|handle| !harvest_if_finished(handle, panic_count, queue));
}

/// Returns `true` if the handle is finished, harvesting its result first: a
/// panic (non-cancelled `JoinError`) is counted into `panic_count` so it
/// still reaches the shutdown tally even though the pruned handle will never
/// be awaited by the final drain. Polling a finished `JoinHandle` with a
/// no-op waker completes immediately: this never blocks.
fn harvest_if_finished(
    handle: &mut JoinHandle<()>,
    panic_count: &AtomicUsize,
    queue: &str,
) -> bool {
    if !handle.is_finished() {
        return false;
    }
    let mut cx = Context::from_waker(Waker::noop());
    if let Poll::Ready(Err(e)) = Pin::new(handle).poll(&mut cx)
        && !e.is_cancelled()
    {
        tracing::error!(error = %e, group = %queue, "finished consumer task had panicked");
        // Saturates, so a tally at the top stays at the top.
        let _ = panic_count.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            Some(n.saturating_add(1))
        });
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    const QUEUE: &str = "test-queue";

    /// Drive one tick that spawns into a group that stays dead.
    fn tick_dead(sup: &mut RespawnSupervisor, min: usize) -> RespawnPlan {
        let plan = sup.plan(0, min, QUEUE);
        if let RespawnPlan::Spawn(count) = plan {
            sup.commit(0, count);
        }
        plan
    }

    #[tokio::test]
    async fn a_harvested_panic_leaves_a_full_counter_full() {
        let counter = AtomicUsize::new(usize::MAX);
        let mut handle: JoinHandle<()> = tokio::spawn(async { panic!("consumer blew up") });
        while !handle.is_finished() {
            tokio::task::yield_now().await;
        }

        assert!(harvest_if_finished(&mut handle, &counter, QUEUE));
        assert_eq!(counter.load(Ordering::Relaxed), usize::MAX);
    }

    #[tokio::test(start_paused = true)]
    async fn tops_up_to_min_when_all_members_are_dead() {
        let mut sup = RespawnSupervisor::default();
        assert_eq!(sup.plan(0, 3, QUEUE), RespawnPlan::Spawn(3));
    }

    #[tokio::test(start_paused = true)]
    async fn spawns_only_the_shortfall() {
        let mut sup = RespawnSupervisor::default();
        assert_eq!(sup.plan(1, 3, QUEUE), RespawnPlan::Spawn(2));
    }

    #[tokio::test(start_paused = true)]
    async fn plans_nothing_at_or_above_min() {
        let mut sup = RespawnSupervisor::default();
        assert_eq!(sup.plan(3, 3, QUEUE), RespawnPlan::Wait);
        assert_eq!(sup.plan(4, 3, QUEUE), RespawnPlan::Wait);
    }

    #[tokio::test(start_paused = true)]
    async fn second_round_is_gated_by_backoff() {
        let mut sup = RespawnSupervisor::default();
        assert_eq!(tick_dead(&mut sup, 2), RespawnPlan::Spawn(2));

        assert_eq!(
            sup.plan(0, 2, QUEUE),
            RespawnPlan::Wait,
            "backoff must gate the retry"
        );

        tokio::time::advance(RESPAWN_BACKOFF_BASE * 2).await;
        assert_eq!(
            sup.plan(0, 2, QUEUE),
            RespawnPlan::Spawn(2),
            "round must be allowed once backoff elapses"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_grows_and_is_capped() {
        let mut sup = RespawnSupervisor::default();
        let mut previous = Duration::ZERO;
        for _ in 0..RESPAWN_CIRCUIT_LIMIT {
            let before = Instant::now();
            tick_dead(&mut sup, 2);
            let delay = sup.not_before.expect("gate must be set") - before;
            assert!(delay >= previous, "backoff must not shrink");
            assert!(
                delay <= RESPAWN_BACKOFF_MAX,
                "backoff {delay:?} exceeded the cap"
            );
            previous = delay;
            tokio::time::advance(RESPAWN_BACKOFF_MAX).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn gives_up_after_the_limit_of_failed_rounds() {
        let mut sup = RespawnSupervisor::default();
        for round in 0..RESPAWN_CIRCUIT_LIMIT {
            assert_eq!(
                tick_dead(&mut sup, 3),
                RespawnPlan::Spawn(3),
                "round {round} still respawns"
            );
            tokio::time::advance(RESPAWN_BACKOFF_MAX).await;
        }
        assert_eq!(sup.plan(0, 3, QUEUE), RespawnPlan::GiveUp);
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_round_gets_its_backoff_before_giving_up() {
        let mut sup = RespawnSupervisor::default();
        for _ in 0..RESPAWN_CIRCUIT_LIMIT {
            tokio::time::advance(RESPAWN_BACKOFF_MAX).await;
            tick_dead(&mut sup, 1);
        }
        assert_eq!(
            sup.plan(0, 1, QUEUE),
            RespawnPlan::Wait,
            "the last round is not judged before its backoff"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn healthy_round_resets_the_streak() {
        let mut sup = RespawnSupervisor::default();
        tick_dead(&mut sup, 2);
        assert_eq!(sup.consecutive_failures, 1);

        tokio::time::advance(RESPAWN_HEALTHY_AFTER + Duration::from_secs(1)).await;
        assert_eq!(
            sup.plan(2, 2, QUEUE),
            RespawnPlan::Wait,
            "at min, nothing to do"
        );
        assert_eq!(
            sup.consecutive_failures, 0,
            "healthy round resets the streak"
        );
        assert_eq!(sup.not_before, None, "healthy round clears the gate");
    }

    #[tokio::test(start_paused = true)]
    async fn short_lived_round_does_not_reset_the_streak() {
        let mut sup = RespawnSupervisor::default();
        tick_dead(&mut sup, 2);

        tokio::time::advance(RESPAWN_HEALTHY_AFTER + Duration::from_secs(1)).await;
        tick_dead(&mut sup, 2);
        assert_eq!(sup.consecutive_failures, 2);
    }
}
