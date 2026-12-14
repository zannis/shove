use tokio_util::sync::CancellationToken;

use crate::consumer_supervisor::AbortOnDrop;

/// A token that fires when `first` or `second` does. It is a child of `first`,
/// so `first` reaches it in the same step, and a task forwards `second` to it
/// a scheduling step later. The guard ends that task, so hold it as long as the
/// token is in use.
pub(crate) fn cancelled_by_either(
    first: &CancellationToken,
    second: &CancellationToken,
) -> (CancellationToken, AbortOnDrop) {
    let merged = first.child_token();
    let forward = tokio::spawn({
        let (second, merged) = (second.clone(), merged.clone());
        async move {
            second.cancelled().await;
            merged.cancel();
        }
    });
    (merged, AbortOnDrop(forward.abort_handle()))
}
