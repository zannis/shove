//! Pieces every backend's handler call shares: the timeout and the text of a
//! caught panic.

use std::any::Any;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use tokio::time::Instant;
use tokio::time::error::Elapsed;

/// The text a panic was raised with, whether it was given a literal or a
/// formatted string.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic payload that is no text".to_string())
}

/// [`tokio::time::timeout`], with the timer armed only if `fut` is still
/// pending after its first poll.
///
/// Arming a timer clones the runtime handle, one reference count shared by
/// every task in the process. A handler that finishes without waiting would
/// pay that contended write, and its release, for a timer that never fires.
/// The deadline is still taken when the call starts, so work done before the
/// first wait counts against the limit.
pub(crate) async fn timeout_lazy<F: Future>(limit: Duration, fut: F) -> Result<F::Output, Elapsed> {
    let deadline = Instant::now().checked_add(limit);
    let mut fut = pin!(fut);
    match poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await {
        Poll::Ready(out) => Ok(out),
        Poll::Pending => match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, fut).await,
            None => Ok(fut.await),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use super::timeout_lazy;

    /// A call that is done on its first poll needs no timer, so it completes
    /// even with no tokio runtime to register one with.
    #[test]
    fn a_call_ready_on_its_first_poll_arms_no_timer() {
        let mut call = pin!(timeout_lazy(Duration::from_secs(1), async { 7 }));
        let mut cx = Context::from_waker(Waker::noop());
        match call.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(out)) => assert_eq!(out, 7),
            Poll::Ready(Err(_)) => panic!("a ready call must not time out"),
            Poll::Pending => panic!("a ready call must finish on its first poll"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_never_finishes_times_out_at_the_limit() {
        let started = tokio::time::Instant::now();
        let res = timeout_lazy(Duration::from_secs(5), std::future::pending::<()>()).await;
        assert!(res.is_err(), "a pending call must time out");
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    /// Work done before the call first waits counts against the limit: the
    /// deadline is set when the call starts, not when it first waits.
    #[tokio::test]
    async fn work_before_the_first_wait_counts_against_the_limit() {
        let res = timeout_lazy(Duration::from_millis(100), async {
            std::thread::sleep(Duration::from_millis(80));
            tokio::time::sleep(Duration::from_millis(80)).await;
        })
        .await;
        assert!(res.is_err(), "160 ms of work must not fit a 100 ms limit");
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_finishes_before_the_limit_returns_its_output() {
        let res = timeout_lazy(Duration::from_secs(5), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            "done"
        })
        .await;
        assert_eq!(res.ok(), Some("done"));
    }
}
