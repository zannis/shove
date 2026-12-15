use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures_util::FutureExt;

use crate::backend::handler_timeout::timeout_lazy;
use crate::metrics;
use crate::outcome::Outcome;
use crate::routing::handler_timeout_outcome;

/// How a [`guarded`] call ended.
pub(crate) enum Guarded<T> {
    Done(T),
    /// The call panicked; the text is the panic's message.
    Panicked(String),
    /// The call outlasted this limit and was dropped.
    TimedOut(Duration),
}

/// The text a panic was raised with, whether it was given a literal or a
/// formatted string.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic payload that is no text".to_string())
}

/// Polls `fut` on the caller's own task, so a panic inside it is caught while
/// the caller carries on, and gives up on it after `timeout`. Records no
/// metric.
///
/// No task runs the call apart from the caller, so the call is dropped when it
/// times out and when the caller is dropped, as an aborted FIFO shard or DLQ
/// drain is, and a message costs the one task its caller already is.
///
/// The limit bounds a call that yields: a call still running when it passes
/// is dropped at its next yield, before the caller resumes. A call that holds
/// its thread is not stopped while it does. One that runs past the limit and
/// then returns without yielding is [`Guarded::Done`] with its own output,
/// since the call is polled before the limit is checked.
///
/// A panic raised while a timed-out call is dropped, in the `Drop` of
/// something the call holds, is not caught: it unwinds the caller, the
/// message task, the FIFO shard or the DLQ drain.
pub(crate) async fn guarded<F: Future>(fut: F, timeout: Option<Duration>) -> Guarded<F::Output> {
    let caught = AssertUnwindSafe(fut).catch_unwind();
    let caught = match timeout {
        Some(limit) => match timeout_lazy(limit, caught).await {
            Ok(caught) => caught,
            Err(_) => return Guarded::TimedOut(limit),
        },
        None => caught.await,
    };
    match caught {
        Ok(output) => Guarded::Done(output),
        Err(payload) => Guarded::Panicked(panic_message(payload.as_ref())),
    }
}

/// Wraps a handler future with optional timeout, emitting inflight/consumed/duration metrics.
/// Returns `Outcome::Retry` on timeout or panic.
///
/// The future runs under [`guarded`], so a panic inside the user's handler is
/// caught there and surfaced as `Outcome::Retry` with metrics recorded.
/// Without this, the panic would unwind past the metric calls and panicked
/// handlers would disappear from the consumed/latency series even though the
/// caller still requeues them.
pub(crate) async fn invoke_handler<F>(
    fut: F,
    timeout: Option<Duration>,
    timeout_outcome: Option<&Outcome>,
    topic: &str,
    group: Option<&str>,
) -> Outcome
where
    F: Future<Output = Outcome>,
{
    let _inflight = metrics::InflightGuard::from_refs(topic, group);
    let start = std::time::Instant::now();
    let outcome = match guarded(fut, timeout).await {
        Guarded::Done(outcome) => outcome,
        Guarded::Panicked(message) => {
            tracing::warn!(error = %message, "handler panicked, retrying message");
            Outcome::Retry
        }
        Guarded::TimedOut(limit) => {
            let resolved = handler_timeout_outcome(timeout_outcome.cloned());
            tracing::warn!(outcome = ?resolved, "handler timed out after {limit:?}");
            metrics::record_failed(topic, group, metrics::FailReason::Timeout);
            resolved
        }
    };
    let elapsed = start.elapsed().as_secs_f64();
    metrics::record_consumed(topic, group, &outcome);
    metrics::record_processing_duration(topic, group, &outcome, elapsed);
    outcome
}

/// [`guarded`]: the call guard under every handler invocation.
#[cfg(test)]
mod guarded_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    async fn panics() {
        panic!("the call panics on purpose");
    }

    #[tokio::test]
    async fn a_returning_call_hands_back_its_output() {
        assert!(matches!(guarded(async { 7 }, None).await, Guarded::Done(7)));
        let limit = Some(Duration::from_secs(1));
        assert!(matches!(
            guarded(async { 7 }, limit).await,
            Guarded::Done(7)
        ));
    }

    async fn panics_with_a_formatted_message() {
        panic!(
            "{}",
            String::from("the call panics with a formatted message")
        );
    }

    async fn panics_with_a_payload_that_is_no_text() {
        std::panic::panic_any(7_u32);
    }

    /// The caller gets the panic back as its text, whether the panic carried a
    /// literal, a formatted string or something that is no text at all.
    #[tokio::test]
    async fn a_panic_is_reported_to_the_caller_with_its_message() {
        for timeout in [None, Some(Duration::from_secs(1))] {
            assert!(matches!(
                guarded(panics(), timeout).await,
                Guarded::Panicked(message) if message == "the call panics on purpose"
            ));
            assert!(matches!(
                guarded(panics_with_a_formatted_message(), timeout).await,
                Guarded::Panicked(message)
                    if message == "the call panics with a formatted message"
            ));
            assert!(matches!(
                guarded(panics_with_a_payload_that_is_no_text(), timeout).await,
                Guarded::Panicked(message) if message == "a panic payload that is no text"
            ));
        }
    }

    /// The caller polls the call itself, with no child task spawned for it,
    /// so a message costs a single task.
    #[tokio::test]
    async fn a_guarded_call_runs_on_the_callers_task() {
        tokio::spawn(async {
            let caller = tokio::task::id();
            for timeout in [None, Some(Duration::from_secs(1))] {
                let call = guarded(async { tokio::task::id() }, timeout).await;
                assert!(matches!(call, Guarded::Done(id) if id == caller));
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn no_limit_waits_as_long_as_the_call_runs() {
        let call = guarded(
            async {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                7
            },
            None,
        )
        .await;
        assert!(matches!(call, Guarded::Done(7)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_past_its_limit_is_cut_off() {
        let limit = Duration::from_secs(5);
        let call = guarded(std::future::pending::<()>(), Some(limit)).await;
        assert!(matches!(call, Guarded::TimedOut(at) if at == limit));
    }

    /// A call that outlasts its limit is dropped before the caller carries on,
    /// so it cannot run alongside whatever the caller does next.
    #[tokio::test(start_paused = true)]
    async fn a_call_past_its_limit_is_dropped_before_the_caller_resumes() {
        let gone = Arc::new(AtomicBool::new(false));
        let held = Dropped(Arc::clone(&gone));
        let call = guarded(
            async move {
                let _held = held;
                std::future::pending::<()>().await;
            },
            Some(Duration::from_secs(5)),
        )
        .await;
        assert!(matches!(call, Guarded::TimedOut(_)));
        assert!(gone.load(Ordering::Acquire), "the call outlived its limit");
    }

    /// Sets its flag when the call it was moved into is dropped.
    struct Dropped(Arc<AtomicBool>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    /// A caller that is aborted or dropped takes the call along, however long
    /// the call would have run and with no limit to cut it off.
    #[tokio::test]
    async fn dropping_the_caller_aborts_the_call() {
        let gone = Arc::new(AtomicBool::new(false));
        let held = Dropped(Arc::clone(&gone));
        let mut caller = Box::pin(guarded(
            async move {
                let _held = held;
                std::future::pending::<()>().await;
            },
            None,
        ));
        assert!(
            caller.as_mut().now_or_never().is_none(),
            "the call is still running"
        );
        assert!(!gone.load(Ordering::Acquire));

        drop(caller);
        for _ in 0..100 {
            if gone.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(gone.load(Ordering::Acquire), "the call outlived its caller");
    }
}
