//! A handler timeout that costs nothing when the handler does not wait.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use tokio::time::error::Elapsed;

/// [`tokio::time::timeout`], with the timer armed only if `fut` is still
/// pending after its first poll.
///
/// Arming a timer clones the runtime handle, one reference count shared by
/// every task in the process. A handler that finishes without waiting would
/// pay that contended write, and its release, for a timer that never fires.
/// The limit counts from the first poll that returns pending, so a call is
/// given at most one extra poll before its timer starts.
pub(crate) async fn timeout_lazy<F: Future>(limit: Duration, fut: F) -> Result<F::Output, Elapsed> {
    let mut fut = pin!(fut);
    match poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await {
        Poll::Ready(out) => Ok(out),
        Poll::Pending => tokio::time::timeout(limit, fut).await,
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
