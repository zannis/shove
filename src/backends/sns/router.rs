use aws_sdk_sqs::error::ProvideErrorMetadata;
use aws_sdk_sqs::types::{
    BatchResultErrorEntry, ChangeMessageVisibilityBatchRequestEntry,
    DeleteMessageBatchRequestEntry, Message, MessageAttributeValue, MessageSystemAttributeName,
    SendMessageBatchRequestEntry,
};
use std::time::Duration;
use tracing::{debug, error, warn};

#[cfg(test)]
use crate::backends::sns::publisher::{RESERVED_ATTRS, SHARD_ATTR};
use crate::metrics;
use crate::metrics::{BackendErrorKind, BackendLabel, record_backend_error};
use crate::topology::QueueTopology;

/// Custom SQS message attribute used to track retry count across
/// delete+re-send cycles. Takes precedence over `ApproximateReceiveCount`.
pub(crate) const RETRY_COUNT_ATTR: &str = "x-retry-count";

/// Message attribute names this backend writes itself. A new one belongs here:
/// a test checks that `validate_headers` reserves every name in this list.
#[cfg(test)]
const INTERNAL_KEYS: &[&str] = &[RETRY_COUNT_ATTR, SHARD_ATTR];

/// Delete a message from SQS (acknowledge).
/// Returns whether SQS confirmed the delete.
pub(crate) async fn route_ack(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
) -> bool {
    match sqs
        .delete_message()
        .queue_url(queue_url)
        .receipt_handle(receipt_handle)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            error!(queue_url, error = %e, "failed to delete (ack) SQS message");
            false
        }
    }
}

/// Delete up to 10 messages from SQS in a single `DeleteMessageBatch` call.
///
/// Using this instead of individual `DeleteMessage` calls settles a full
/// batch in one API round-trip instead of up to ten. Returns how many deletes
/// failed, a failed request counting once per handle it carried.
pub(crate) async fn route_ack_batch(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handles: Vec<String>,
) -> usize {
    let mut failed = 0usize;
    debug!(
        queue_url,
        batch_size = receipt_handles.len(),
        "acking message batch (DeleteMessageBatch)"
    );
    for chunk in receipt_handles.chunks(10) {
        let entries: Vec<_> = chunk
            .iter()
            .enumerate()
            .filter_map(|(i, rh)| {
                DeleteMessageBatchRequestEntry::builder()
                    .id(i.to_string())
                    .receipt_handle(rh)
                    .build()
                    .ok()
            })
            .collect();

        if entries.is_empty() {
            continue;
        }

        match sqs
            .delete_message_batch()
            .queue_url(queue_url)
            .set_entries(Some(entries))
            .send()
            .await
        {
            Err(e) => {
                failed = failed.saturating_add(chunk.len());
                error!(queue_url, error = %e, "failed to batch delete (ack) SQS messages");
            }
            Ok(out) => {
                for failure in out.failed() {
                    failed = failed.saturating_add(1);
                    error!(
                        queue_url,
                        id = failure.id(),
                        code = failure.code(),
                        "batch ack: individual message delete failed"
                    );
                }
            }
        }
    }
    failed
}

/// The API's per-`ChangeMessageVisibility[Batch]` cap on `VisibilityTimeout`,
/// in seconds (12 hours).
pub(crate) const SQS_MAX_VISIBILITY_TIMEOUT_SECS: i32 = 43200;

/// Convert a redelivery/reject delay into an SQS `VisibilityTimeout`, in
/// whole seconds.
///
/// Ceiling-rounded rather than truncated: the shared batch redelivery
/// backoff (`batch_redelivery_backoff`) jitters ±50%, so its first draw is
/// often sub-second, and a plain `as_secs()` would floor that to `0` —
/// reopening the instant-cross-replica-redelivery hole a non-zero delay
/// exists to close (a sibling consumer on the same queue would re-receive
/// the batch before the backoff has done anything). Any non-zero input is
/// therefore floored at 1 second, and the result is capped at the API's
/// [`SQS_MAX_VISIBILITY_TIMEOUT_SECS`] maximum.
///
/// `Duration::ZERO` passes through as `0` unchanged — the deliberate
/// make-visible-now case both `route_requeue_batch` (a `ReceiveMessage`
/// error stranding already-buffered handles — those messages did nothing
/// wrong) and `route_reject_batch` (which releases a rejected batch with
/// visibility 0) rely on.
pub(crate) fn visibility_seconds_for_delay(delay: Duration) -> i32 {
    if delay.is_zero() {
        return 0;
    }
    let whole_secs = delay.as_secs();
    let ceiled = if delay.subsec_nanos() > 0 {
        whole_secs.saturating_add(1)
    } else {
        whole_secs
    };
    ceiled.max(1).min(SQS_MAX_VISIBILITY_TIMEOUT_SECS as u64) as i32
}

/// Entries per `ChangeMessageVisibilityBatch`/`DeleteMessageBatch` call.
pub(crate) const MAX_BATCH_ENTRIES: usize = 10;

/// What a `ChangeMessageVisibilityBatch` run did beyond the requests it sent.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct VisibilityChange {
    /// Handles SQS reported as no longer in flight: the message was already
    /// redelivered under a new handle, or the handle is invalid.
    pub(crate) stale: Vec<String>,
    /// Failed requests plus failed entries, stale ones included.
    pub(crate) errors: usize,
}

/// True for the entry error codes that mean the message left flight under this
/// handle. The prefix varies by protocol (`AWS.SimpleQueueService.…`).
fn is_stale_receipt_code(code: &str) -> bool {
    code.ends_with("ReceiptHandleIsInvalid") || code.ends_with("MessageNotInflight")
}

/// One batch entry per handle, its id the handle's index in `chunk`.
fn visibility_entries(
    chunk: &[String],
    visibility_timeout: i32,
) -> Vec<ChangeMessageVisibilityBatchRequestEntry> {
    chunk
        .iter()
        .enumerate()
        .filter_map(|(i, rh)| {
            ChangeMessageVisibilityBatchRequestEntry::builder()
                .id(i.to_string())
                .receipt_handle(rh)
                .visibility_timeout(visibility_timeout)
                .build()
                .ok()
        })
        .collect()
}

/// The handles of `chunk` whose entry failed with a stale-receipt code.
fn stale_handles(chunk: &[String], failures: &[BatchResultErrorEntry]) -> Vec<String> {
    failures
        .iter()
        .filter(|f| is_stale_receipt_code(f.code()))
        .filter_map(|f| f.id().parse::<usize>().ok())
        .filter_map(|i| chunk.get(i))
        .cloned()
        .collect()
}

/// One `ChangeMessageVisibilityBatch` call over up to 10 receipt handles, all
/// set to `visibility_timeout`. Failures are logged and counted in the result.
async fn change_visibility_chunk(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    chunk: &[String],
    visibility_timeout: i32,
) -> VisibilityChange {
    let mut change = VisibilityChange::default();
    let entries = visibility_entries(chunk, visibility_timeout);
    if entries.is_empty() {
        return change;
    }
    match sqs
        .change_message_visibility_batch()
        .queue_url(queue_url)
        .set_entries(Some(entries))
        .send()
        .await
    {
        Err(e) => {
            change.errors = change.errors.saturating_add(1);
            warn!(
                queue_url,
                error = %e,
                "failed to batch change visibility for SQS messages"
            );
        }
        Ok(out) => {
            for failure in out.failed() {
                change.errors = change.errors.saturating_add(1);
                warn!(
                    queue_url,
                    id = failure.id(),
                    code = failure.code(),
                    "batch visibility change: individual entry failed"
                );
            }
            change.stale.extend(stale_handles(chunk, out.failed()));
        }
    }
    change
}

/// Shared mechanics behind [`route_requeue_batch`] and [`route_reject_batch`]:
/// one chunk call per 10 receipt handles, all set to the same
/// `visibility_timeout`. Settlement ignores failures, mirroring
/// `route_ack_batch`: a failed entry simply returns via its original
/// visibility timeout instead of the requested one, which is "delayed, not
/// lost".
async fn change_visibility_batch(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handles: &[String],
    visibility_timeout: i32,
) {
    for chunk in receipt_handles.chunks(MAX_BATCH_ENTRIES) {
        change_visibility_chunk(sqs, queue_url, chunk, visibility_timeout).await;
    }
}

/// Hold one chunk of up to 10 `receipt_handles` for another
/// `visibility_timeout` seconds. Every failure is counted as a backend error
/// and left for the next heartbeat to retry; the stale handles are reported
/// to the caller.
pub(crate) async fn extend_visibility_chunk(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    chunk: &[String],
    visibility_timeout: i32,
) -> VisibilityChange {
    debug!(
        queue_url,
        held = chunk.len(),
        visibility_timeout,
        "extending visibility of held messages"
    );
    let change = change_visibility_chunk(sqs, queue_url, chunk, visibility_timeout).await;
    for _ in 0..change.errors {
        record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Consume);
    }
    change
}

/// Batch-wide `Redeliver` mechanic (see
/// [`BatchSettlement`](crate::backend::batch_consumer::BatchSettlement)):
/// reset the visibility timeout of up to N buffered receipt handles to
/// `delay` in one `ChangeMessageVisibilityBatch` call, rather than the
/// single-message `route_retry`'s delete+re-send. A batch-wide outcome is a
/// seek-back/re-buffer, not a republish — delete+re-send would increment
/// `x-retry-count` (which the shared contract says a `Redeliver` must not
/// touch) and cost two API calls per message instead of one call for the
/// whole batch.
///
/// `delay` should come from the shared `next_redelivery_delay`; see
/// [`visibility_seconds_for_delay`] for the rounding this applies to it.
/// Chunked to 10 entries per call defensively — the caller already validates
/// `max_batch_size <= 10` (`validate_sqs_batch_size`), so a second chunk
/// should never actually happen.
pub(crate) async fn route_requeue_batch(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handles: &[String],
    delay: Duration,
) {
    if receipt_handles.is_empty() {
        return;
    }
    let visibility_timeout = visibility_seconds_for_delay(delay);
    debug!(
        queue_url,
        batch_size = receipt_handles.len(),
        visibility_timeout,
        "requeueing batch (ChangeMessageVisibilityBatch)"
    );
    change_visibility_batch(sqs, queue_url, receipt_handles, visibility_timeout).await;
}

/// Batch-wide `DeadLetter` mechanic. Returns whether every message left the
/// queue, so the batch will not be received again.
///
/// With `dlq_url`, the batch is dead-lettered explicitly, as
/// [`route_dead_letter`] does for one message: `SendMessageBatch` to the DLQ,
/// then `DeleteMessageBatch` for the messages it accepted. A message the DLQ
/// refused is made visible again for another try.
///
/// Without one, `record_failed` once per message (so `messages_failed_total`
/// stays comparable to the single-message [`route_reject`]) plus a single
/// `ChangeMessageVisibilityBatch` call resetting every handle's visibility to
/// 0, which redelivers the whole batch until SQS's retention period expires.
/// Every reject path must name its reason; nothing here decides one on its
/// own.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn route_reject_batch(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    messages: &[Message],
    topology: &QueueTopology,
    group: Option<&str>,
    reason: metrics::FailReason,
) -> bool {
    if messages.is_empty() {
        return true;
    }
    if let Some(dlq_url) = dlq_url {
        let mut retired = true;
        for range in dead_letter_chunks(messages) {
            let chunk = messages.get(range).unwrap_or_default();
            retired &=
                dead_letter_chunk(sqs, queue_url, dlq_url, chunk, topology, group, reason).await;
        }
        return retired;
    }
    metrics::record_failed_n(topology.queue(), group, reason, messages.len() as u64);
    warn!(
        queue_url,
        "rejecting batch on queue with no DLQ configured — messages will cycle until SQS retention expires"
    );
    debug!(
        queue_url,
        batch_size = messages.len(),
        "rejecting batch (ChangeMessageVisibilityBatch, visibility=0)"
    );
    change_visibility_batch(sqs, queue_url, &receipt_handles(messages), 0).await;
    false
}

fn receipt_handles<'a>(messages: impl IntoIterator<Item = &'a Message>) -> Vec<String> {
    messages
        .into_iter()
        .map(|m| m.receipt_handle().unwrap_or_default().to_string())
        .collect()
}

/// The `SendMessageBatch` cap on the summed size of a call's messages, in
/// bytes: 256 KiB, the lowest the API has had.
const MAX_BATCH_PAYLOAD_BYTES: usize = 262_144;

/// A message's size as SQS counts it against [`MAX_BATCH_PAYLOAD_BYTES`]: the
/// body plus every attribute's name, type and value.
fn payload_bytes(message: &Message) -> usize {
    let attrs = message.message_attributes().into_iter().flatten();
    attrs.fold(
        message.body().map_or(0, str::len),
        |total, (name, value)| {
            let value_len = value
                .string_value()
                .map_or(0, str::len)
                .saturating_add(value.binary_value().map_or(0, |b| b.as_ref().len()));
            total
                .saturating_add(name.len())
                .saturating_add(value.data_type().len())
                .saturating_add(value_len)
        },
    )
}

/// Splits `messages` into consecutive `SendMessageBatch` calls of at most
/// [`MAX_BATCH_ENTRIES`] messages and [`MAX_BATCH_PAYLOAD_BYTES`] in total. A
/// message over the byte cap on its own gets a call to itself: SQS accepted it
/// once, so its size is within what this queue allows.
fn dead_letter_chunks(messages: &[Message]) -> Vec<std::ops::Range<usize>> {
    let mut chunks = Vec::new();
    let mut start = 0usize;
    let mut bytes = 0usize;
    for (i, message) in messages.iter().enumerate() {
        let size = payload_bytes(message);
        let full = i.saturating_sub(start) >= MAX_BATCH_ENTRIES
            || bytes.saturating_add(size) > MAX_BATCH_PAYLOAD_BYTES;
        if i > start && full {
            chunks.push(start..i);
            start = i;
            bytes = 0;
        }
        bytes = bytes.saturating_add(size);
    }
    if start < messages.len() {
        chunks.push(start..messages.len());
    }
    chunks
}

/// One `SendMessageBatch` to the DLQ, then one `DeleteMessageBatch` for what it
/// accepted, with [`dead_letter`]'s rules per message: a message the DLQ can
/// never take is dropped and counted as lost, and one it refused for now is
/// released after its [`refusal_backoff`]. Returns whether every message of
/// `chunk` left the queue.
async fn dead_letter_chunk(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: &str,
    chunk: &[Message],
    topology: &QueueTopology,
    group: Option<&str>,
    reason: metrics::FailReason,
) -> bool {
    let entries: Vec<_> = chunk
        .iter()
        .enumerate()
        .filter_map(|(i, m)| {
            SendMessageBatchRequestEntry::builder()
                .id(i.to_string())
                .message_body(m.body().unwrap_or_default())
                .set_message_attributes(m.message_attributes().cloned())
                .build()
                .ok()
        })
        .collect();
    let mut settled = vec![DeadLetter::Refused; chunk.len()];
    match sqs
        .send_message_batch()
        .queue_url(dlq_url)
        .set_entries(Some(entries))
        .send()
        .await
    {
        Err(e) => {
            error!(queue_url, dlq_url, error = %e, "failed to send batch to the DLQ");
            record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Publish);
        }
        Ok(out) => {
            for failure in out.failed() {
                error!(
                    queue_url,
                    dlq_url,
                    id = failure.id(),
                    code = failure.code(),
                    "failed to send a batch message to the DLQ"
                );
                record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Publish);
                if is_permanent_send_error(Some(failure.code()))
                    && let Some(slot) = failure
                        .id()
                        .parse::<usize>()
                        .ok()
                        .and_then(|i| settled.get_mut(i))
                {
                    *slot = DeadLetter::Dropped;
                }
            }
            for ok in out.successful() {
                if let Some(slot) = ok
                    .id()
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| settled.get_mut(i))
                {
                    *slot = DeadLetter::Sent;
                }
            }
        }
    }

    let with = |wanted: DeadLetter| -> Vec<&Message> {
        chunk
            .iter()
            .zip(&settled)
            .filter(|(_, s)| **s == wanted)
            .map(|(m, _)| m)
            .collect()
    };
    let (dead, lost, kept) = (
        with(DeadLetter::Sent),
        with(DeadLetter::Dropped),
        with(DeadLetter::Refused),
    );
    if let Some(delay) = kept.iter().map(|m| refusal_backoff(m)).min() {
        let handles = receipt_handles(kept.iter().copied());
        change_visibility_batch(
            sqs,
            queue_url,
            &handles,
            visibility_seconds_for_delay(delay),
        )
        .await;
    }
    for m in &lost {
        error!(
            queue_url,
            dlq_url,
            message_id = m.message_id().unwrap_or_default(),
            reason = reason.as_label(),
            "the DLQ can never take this message, dropping it"
        );
        drop_lost(sqs, queue_url, m, topology, group, reason).await;
    }
    if !dead.is_empty() {
        metrics::record_failed_n(topology.queue(), group, reason, dead.len() as u64);
        for m in &dead {
            warn!(
                queue_url,
                dlq_url,
                message_id = m.message_id().unwrap_or_default(),
                reason = reason.as_label(),
                "message dead-lettered"
            );
        }
        let handles = receipt_handles(dead.iter().copied());
        for _ in 0..route_ack_batch(sqs, queue_url, handles).await {
            record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Ack);
        }
    }
    kept.is_empty()
}

/// Deletes a message nothing can hold a copy of and counts it as lost once the
/// delete is confirmed.
async fn drop_lost(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    message: &Message,
    topology: &QueueTopology,
    group: Option<&str>,
    reason: metrics::FailReason,
) {
    let lost = metrics::record_terminal(topology.queue(), group, reason, true);
    if route_ack(sqs, queue_url, message.receipt_handle().unwrap_or_default()).await {
        lost.confirm_lost();
    } else {
        record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Ack);
        lost.survived();
    }
}

fn next_retry_count(retry_count: u32) -> u32 {
    retry_count.saturating_add(1)
}

/// Delete + re-send the message with an incremented `x-retry-count`
/// attribute and a delay based on the hold queue configuration.
pub(crate) async fn route_retry(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    body: &str,
    message_attributes: &std::collections::HashMap<String, MessageAttributeValue>,
    topology: &QueueTopology,
    retry_count: u32,
) {
    let new_retry_count = next_retry_count(retry_count);

    let delay = if topology.hold_queues().is_empty() {
        warn!(
            queue_url,
            "retrying message but no hold queues configured — re-sending with no delay"
        );
        Duration::ZERO
    } else {
        let index = (retry_count as usize).min(topology.hold_queues().len() - 1);
        topology.hold_queues()[index].delay()
    };

    let delay_seconds = delay.as_secs().min(900) as i32;

    debug!(
        queue_url,
        retry_count = new_retry_count,
        delay_seconds,
        "re-sending message for retry"
    );

    resend_to_queue(
        sqs,
        queue_url,
        receipt_handle,
        body,
        message_attributes,
        new_retry_count,
        delay_seconds,
    )
    .await;
}

/// Delete + re-send a message whose last permitted run returned `Retry`, with
/// its `x-retry-count` past the budget and no delay, so the arrival gate
/// rejects the copy before the handler. On a queue with a DLQ, only once the
/// DLQ refused the dead letter ([`dead_letter`]); the gate then tries the
/// dead letter again. A plain [`route_reject`] or [`route_requeue`] would leave
/// the count at the last permitted run, and the handler would run again on
/// every redelivery.
pub(crate) async fn route_exhausted(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    body: &str,
    message_attributes: &std::collections::HashMap<String, MessageAttributeValue>,
    retry_count: u32,
) -> bool {
    resend_to_queue(
        sqs,
        queue_url,
        receipt_handle,
        body,
        message_attributes,
        next_retry_count(retry_count),
        0,
    )
    .await
}

/// Change message visibility timeout for retry with escalating delay.
///
/// Used by sequenced (FIFO) consumers where delete+re-send is not viable
/// (FIFO queues require `MessageGroupId` and don't support per-message
/// `DelaySeconds`). Retry count is tracked via `ApproximateReceiveCount`.
/// Returns the visibility it asked for, the delay before the retry returns.
pub(crate) async fn route_retry_fifo(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    topology: &QueueTopology,
    retry_count: u32,
) -> Duration {
    let holds = topology.hold_queues();
    let index = usize::try_from(retry_count)
        .unwrap_or(usize::MAX)
        .min(holds.len().saturating_sub(1));
    let delay = match holds.get(index) {
        Some(hold) => hold.delay(),
        None => {
            warn!(
                queue_url,
                "retrying message but no hold queues configured — visibility timeout set to 0"
            );
            Duration::ZERO
        }
    };

    let timeout_secs = visibility_seconds_for_delay(delay);

    debug!(
        queue_url,
        retry_count, timeout_secs, "changing visibility for retry (FIFO)"
    );

    if let Err(e) = sqs
        .change_message_visibility()
        .queue_url(queue_url)
        .receipt_handle(receipt_handle)
        .visibility_timeout(timeout_secs)
        .send()
        .await
    {
        warn!(queue_url, error = %e, "failed to change visibility for retry");
    }
    Duration::from_secs(u64::from(timeout_secs.unsigned_abs()))
}

/// Terminal reject on a standard queue.
///
/// With `dlq_url`, the message is dead-lettered explicitly by [`dead_letter`].
/// A send the DLQ refused for now leaves the message on the queue, hidden for
/// [`refusal_backoff`] and then received again. Its `ApproximateReceiveCount`
/// moves on, so the retry gate, which counts receives ([`runs_spent`]), stops
/// handing it to the handler once its budget is spent and tries the dead
/// letter again instead.
///
/// Without `dlq_url`, this is [`route_reject`]. A FIFO (sequenced) queue never
/// comes here: its retry budget and ordering depend on the redrive policy, so
/// it keeps [`route_reject`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn route_dead_letter(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: Option<&str>,
    receipt_handle: &str,
    message: &Message,
    topology: &QueueTopology,
    group: Option<&str>,
    reason: metrics::FailReason,
    cause: &str,
) {
    let Some(dlq_url) = dlq_url else {
        return route_reject(sqs, queue_url, receipt_handle, topology, group, reason).await;
    };
    let settled = dead_letter(
        sqs,
        queue_url,
        dlq_url,
        receipt_handle,
        message,
        topology,
        group,
        reason,
        cause,
    )
    .await;
    if settled == DeadLetter::Refused {
        release_after_refusal(sqs, queue_url, receipt_handle, message).await;
    }
}

/// What became of a dead letter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeadLetter {
    /// The DLQ holds the message.
    Sent,
    /// The DLQ refused it for now; the message is still on the queue.
    Refused,
    /// The DLQ can never take it, too large or invalid for it; the message was
    /// dropped from the queue and counted as a discard.
    Dropped,
}

/// Whether SQS refused a send for a reason no later try gets past: the message
/// is too large for the queue or invalid. The code may carry the
/// `AWS.SimpleQueueService.` prefix.
fn is_permanent_send_error(code: Option<&str>) -> bool {
    code.and_then(|c| c.rsplit('.').next())
        .is_some_and(|c| matches!(c, "InvalidParameterValue" | "InvalidMessageContents"))
}

/// How long a message whose dead letter or re-send was refused stays hidden
/// before it is received again: 2s doubling with each receive, capped at 512s,
/// so an outage is not retried at full API rate.
pub(crate) fn refusal_backoff(message: &Message) -> Duration {
    let exponent = receive_count(message).unwrap_or(1).clamp(1, 9);
    Duration::from_secs(1u64.checked_shl(exponent).unwrap_or(512))
}

/// Makes a message whose dead letter or re-send was refused visible again after
/// its [`refusal_backoff`].
pub(crate) async fn release_after_refusal(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    message: &Message,
) {
    let timeout = visibility_seconds_for_delay(refusal_backoff(message));
    if let Err(e) = sqs
        .change_message_visibility()
        .queue_url(queue_url)
        .receipt_handle(receipt_handle)
        .visibility_timeout(timeout)
        .send()
        .await
    {
        warn!(queue_url, error = %e, "failed to change visibility after a refused send");
    }
}

/// Sends the message to the DLQ with its body and message attributes, then
/// deletes it from `queue_url`. Only a send the DLQ accepted counts
/// `messages_failed_total`, once, under `reason`, and logs one `WARN` carrying
/// `cause`, the detail a caller would otherwise log itself.
///
/// A refusal deletes nothing; it is logged and counted as a `publish` backend
/// error, and releasing the message is the caller's choice. A refusal no retry
/// gets past ([`is_permanent_send_error`]) is different: the message could
/// never leave the queue, so it is deleted and counted in both
/// `messages_failed_total` and `messages_discarded_total`, since nothing holds
/// a copy.
///
/// When the delete fails after the send, the message returns once its
/// visibility timeout lapses and can be handled and dead-lettered a second
/// time. That is the same at-least-once property as [`route_retry`]'s delete
/// + re-send; the failure is logged and counted as an `ack` backend error.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dead_letter(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    dlq_url: &str,
    receipt_handle: &str,
    message: &Message,
    topology: &QueueTopology,
    group: Option<&str>,
    reason: metrics::FailReason,
    cause: &str,
) -> DeadLetter {
    if let Err(e) = sqs
        .send_message()
        .queue_url(dlq_url)
        .message_body(message.body().unwrap_or_default())
        .set_message_attributes(message.message_attributes().cloned())
        .send()
        .await
    {
        record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Publish);
        if is_permanent_send_error(e.code()) {
            error!(
                queue_url,
                dlq_url,
                error = %e,
                message_id = message.message_id().unwrap_or_default(),
                reason = reason.as_label(),
                cause,
                "the DLQ can never take this message, dropping it"
            );
            drop_lost(sqs, queue_url, message, topology, group, reason).await;
            return DeadLetter::Dropped;
        }
        error!(
            queue_url,
            dlq_url,
            error = %e,
            reason = reason.as_label(),
            cause,
            "failed to send message to the DLQ"
        );
        return DeadLetter::Refused;
    }
    metrics::record_failed(topology.queue(), group, reason);
    warn!(
        queue_url,
        dlq_url,
        message_id = message.message_id().unwrap_or_default(),
        reason = reason.as_label(),
        cause,
        "message dead-lettered"
    );
    if !route_ack(sqs, queue_url, receipt_handle).await {
        record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Ack);
    }
    DeadLetter::Sent
}

/// Reject a message by setting its visibility to 0, so SQS redelivers it
/// immediately and increments `ApproximateReceiveCount`. Once that passes the
/// redrive policy's `maxReceiveCount`, SQS moves it to the DLQ.
///
/// The terminal path of FIFO (sequenced) queues, and of standard queues with
/// no DLQ; a standard queue with a DLQ dead-letters through
/// [`route_dead_letter`].
///
/// ## Why this path never records a discard
///
/// This path deletes nothing: the message stays on the queue and becomes
/// visible again. On a FIFO queue it reaches the DLQ through redrive; on a
/// standard queue with no DLQ it cycles until the retention period expires.
/// Neither is a discard. [`route_dead_letter`] deletes a message once the DLQ
/// accepted the copy, which is not a discard either; the one SQS discard is a
/// dead letter the DLQ can never take (see [`dead_letter`]).
///
/// So this records `record_failed`, never `record_terminal`.
/// `shove_messages_discarded_total` promises that every increment is a message
/// that no longer exists, and incrementing it here would break that promise
/// twice over: the message is still live, and because its receive count stays
/// above the budget, every later receive would increment the counter again for
/// the same message. The repeated `WARN` below is the intended signal.
///
/// ## Why `reason` is a required argument
///
/// Because SQS almost never counts a discard, `messages_failed_total` is the
/// main signal an SQS operator has — and it is what the observability guide now
/// tells them to alert on. The metric is therefore recorded *here* rather than
/// at the call sites: this consumer hand-rolls its retry-budget and validation
/// checks in a dozen-odd places across the standard, concurrent, sequenced and
/// buffered-pending loops, and instrumenting them individually is exactly how
/// the sequenced and buffered paths came to record nothing at all. Every path
/// that rejects a delivery ends here or in [`route_dead_letter`], so a new one
/// cannot be added without naming its reason.
///
/// Releasing a message that was never dispatched — the graceful-shutdown drain
/// — is not a failure and must use [`route_requeue`] instead.
pub(crate) async fn route_reject(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    topology: &QueueTopology,
    group: Option<&str>,
    reason: metrics::FailReason,
) {
    metrics::record_failed(topology.queue(), group, reason);
    reject_visibility(sqs, queue_url, receipt_handle, topology).await;
}

/// [`route_reject`] for a delivery released as collateral of a failure that has
/// already been counted — a [`SequenceFailure::FailAll`] cascade behind a
/// poisoned key.
///
/// Identical routing; it simply does not increment `messages_failed_total`,
/// because the cascade's size tracks queue depth rather than a count of things
/// that went wrong. See [`metrics::FailReason`].
///
/// This is deliberately a second function rather than a flag, so that the
/// "every reject path must name its reason" property above extends to the
/// accounting choice: a cascade cannot be introduced by omitting an argument.
///
/// [`SequenceFailure::FailAll`]: crate::topology::SequenceFailure
pub(crate) async fn route_reject_cascade(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    topology: &QueueTopology,
) {
    reject_visibility(sqs, queue_url, receipt_handle, topology).await;
}

/// Shared visibility-reset mechanics behind both reject entry points.
async fn reject_visibility(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    topology: &QueueTopology,
) {
    if topology.dlq().is_none() {
        warn!(
            queue_url,
            "rejecting message on queue with no DLQ configured — message will cycle until SQS retention expires"
        );
    }
    if let Err(e) = sqs
        .change_message_visibility()
        .queue_url(queue_url)
        .receipt_handle(receipt_handle)
        .visibility_timeout(0)
        .send()
        .await
    {
        warn!(queue_url, error = %e, "failed to change visibility for reject");
    }
}

/// Requeue an unprocessed message by making it immediately visible again.
///
/// Used during graceful shutdown to release buffered-but-never-dispatched
/// messages back to the queue without the DLQ semantics of `route_reject`.
/// Does not imply the message was processed or rejected.
pub(crate) async fn route_requeue(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
) {
    if let Err(e) = sqs
        .change_message_visibility()
        .queue_url(queue_url)
        .receipt_handle(receipt_handle)
        .visibility_timeout(0)
        .send()
        .await
    {
        warn!(queue_url, error = %e, "failed to change visibility for requeue");
    }
}

/// Delete the original message and re-send it to the same queue with
/// updated message attributes and an optional delay. Returns whether the copy
/// was sent.
///
/// On send failure the original is NOT deleted — it will return via
/// its visibility timeout, unless the caller releases it sooner.
async fn resend_to_queue(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    body: &str,
    existing_attrs: &std::collections::HashMap<String, MessageAttributeValue>,
    retry_count: u32,
    delay_seconds: i32,
) -> bool {
    // Clone existing attributes and set/overwrite x-retry-count.
    let retry_attr = match MessageAttributeValue::builder()
        .data_type("String")
        .string_value(retry_count.to_string())
        .build()
    {
        Ok(attr) => attr,
        Err(e) => {
            error!(queue_url, error = %e, "failed to build the retry-count attribute");
            return false;
        }
    };

    let mut req = sqs
        .send_message()
        .queue_url(queue_url)
        .message_body(body)
        .delay_seconds(delay_seconds)
        .message_attributes(RETRY_COUNT_ATTR, retry_attr);

    for (k, v) in existing_attrs {
        if k != RETRY_COUNT_ATTR {
            req = req.message_attributes(k, v.clone());
        }
    }

    match req.send().await {
        Ok(_) => {
            // Send succeeded — delete the original.
            if let Err(e) = sqs
                .delete_message()
                .queue_url(queue_url)
                .receipt_handle(receipt_handle)
                .send()
                .await
            {
                error!(
                    queue_url,
                    error = %e,
                    "failed to delete original after re-send (possible duplicate)"
                );
                record_backend_error(BackendLabel::SnsSqs, BackendErrorKind::Ack);
            }
            true
        }
        Err(e) => {
            // Send failed — do NOT delete, original returns via visibility timeout.
            error!(
                queue_url,
                error = %e,
                retry_count,
                delay_seconds,
                "failed to re-send message to queue"
            );
            false
        }
    }
}

/// Delete + re-send the message with the SAME `x-retry-count` attribute
/// (no increment) and a delay based on `hold_queues[0]`.
pub(crate) async fn route_defer(
    sqs: &aws_sdk_sqs::Client,
    queue_url: &str,
    receipt_handle: &str,
    body: &str,
    message_attributes: &std::collections::HashMap<String, MessageAttributeValue>,
    topology: &QueueTopology,
    retry_count: u32,
) {
    let delay = if topology.hold_queues().is_empty() {
        warn!(
            queue_url,
            "deferring message but no hold queues configured — re-sending with no delay"
        );
        Duration::ZERO
    } else {
        topology.hold_queues()[0].delay()
    };

    let delay_seconds = delay.as_secs().min(900) as i32;

    debug!(
        queue_url,
        retry_count, delay_seconds, "re-sending message for defer"
    );

    resend_to_queue(
        sqs,
        queue_url,
        receipt_handle,
        body,
        message_attributes,
        retry_count,
        delay_seconds,
    )
    .await;
}

/// Extract retry count from SQS message attributes.
///
/// Prefers the explicit `x-retry-count` message attribute (set by our
/// retry/defer re-send path). Falls back to `ApproximateReceiveCount - 1`
/// for first-delivery or legacy messages that lack the attribute.
pub(crate) fn get_retry_count(message: &Message) -> u32 {
    // Prefer explicit x-retry-count attribute (set by our retry/defer resend).
    if let Some(count) = message
        .message_attributes()
        .and_then(|a| a.get(RETRY_COUNT_ATTR))
        .and_then(|v| v.string_value())
        .and_then(|s| s.parse::<u32>().ok())
    {
        return count;
    }
    receive_count_retries(message)
}

/// The runs a standard-queue delivery has already had, for the retry gate:
/// its `x-retry-count` plus the receives of this copy before this one. Unlike
/// [`get_retry_count`], it moves when a copy is received again without a
/// re-send, after a refused dead letter or re-send, so a count frozen in the
/// attribute cannot hand the message to the handler forever.
pub(crate) fn runs_spent(message: &Message) -> u32 {
    let earlier_receives = receive_count_retries(message);
    message
        .message_attributes()
        .and_then(|a| a.get(RETRY_COUNT_ATTR))
        .and_then(|v| v.string_value())
        .and_then(|s| s.parse::<u32>().ok())
        .map_or(earlier_receives, |count| {
            count.saturating_add(earlier_receives)
        })
}

fn receive_count(message: &Message) -> Option<u32> {
    message
        .attributes()
        .and_then(|attrs| attrs.get(&MessageSystemAttributeName::ApproximateReceiveCount))
        .and_then(|v| v.parse::<u32>().ok())
}

fn receive_count_retries(message: &Message) -> u32 {
    receive_count(message)
        .map(|count| count.saturating_sub(1))
        .unwrap_or(0)
}

/// Retry count on a FIFO (sequenced) queue, from `ApproximateReceiveCount - 1`
/// alone. The FIFO retry path never rewrites `x-retry-count`, so any value
/// present was set by the sender and must not steer the count. `None` when the
/// receive count is missing, not a number or zero: the delivery is broken.
pub(crate) fn get_retry_count_fifo(message: &Message) -> Option<u32> {
    receive_count(message).and_then(|count| count.checked_sub(1))
}

/// Extract string message attributes from an SQS message.
pub(crate) fn extract_message_attributes(
    message: &Message,
) -> std::collections::HashMap<String, String> {
    message
        .message_attributes()
        .map(|attrs| {
            attrs
                .iter()
                .filter_map(|(k, v)| v.string_value().map(|sv| (k.clone(), sv.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_count_saturates_at_the_maximum() {
        assert_eq!(next_retry_count(0), 1);
        assert_eq!(next_retry_count(u32::MAX), u32::MAX);
    }
    use crate::publisher_internal::assert_internal_keys_reserved;
    use crate::topology::TopologyBuilder;

    #[test]
    fn every_internal_attribute_is_reserved_by_validate_headers() {
        assert_internal_keys_reserved("SNS/SQS", INTERNAL_KEYS, RESERVED_ATTRS);
    }

    #[test]
    fn retry_delay_escalates_with_hold_queues() {
        let topology = TopologyBuilder::new("test")
            .hold_queue(Duration::from_secs(5))
            .hold_queue(Duration::from_secs(30))
            .hold_queue(Duration::from_secs(120))
            .build();

        let hqs = topology.hold_queues();
        // retry_count 0 → hold_queues[0] = 5s
        assert_eq!(hqs[0].delay(), Duration::from_secs(5));
        // retry_count 1 → hold_queues[1] = 30s
        assert_eq!(hqs[1.min(hqs.len() - 1)].delay(), Duration::from_secs(30));
        // retry_count 2 → hold_queues[2] = 120s
        assert_eq!(hqs[2.min(hqs.len() - 1)].delay(), Duration::from_secs(120));
        // retry_count 5 → hold_queues[2] = 120s (capped)
        assert_eq!(hqs[5.min(hqs.len() - 1)].delay(), Duration::from_secs(120));
    }

    #[test]
    fn retry_delay_no_hold_queues() {
        let topology = TopologyBuilder::new("test").build();
        assert!(topology.hold_queues().is_empty());
    }

    #[test]
    fn get_retry_count_from_message() {
        let msg = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "3")
            .build();
        assert_eq!(get_retry_count(&msg), 2);
    }

    #[test]
    fn get_retry_count_first_receive() {
        let msg = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "1")
            .build();
        assert_eq!(get_retry_count(&msg), 0);
    }

    #[test]
    fn get_retry_count_missing() {
        let msg = Message::builder().build();
        assert_eq!(get_retry_count(&msg), 0);
    }

    #[test]
    fn extract_message_attributes_works() {
        let attr = MessageAttributeValue::builder()
            .data_type("String")
            .string_value("trace-123")
            .build()
            .unwrap();
        let msg = Message::builder()
            .message_attributes("x-trace-id", attr)
            .build();
        let attrs = extract_message_attributes(&msg);
        assert_eq!(attrs.get("x-trace-id"), Some(&"trace-123".to_string()));
    }

    #[test]
    fn extract_message_attributes_empty() {
        let msg = Message::builder().build();
        let attrs = extract_message_attributes(&msg);
        assert!(attrs.is_empty());
    }

    #[test]
    fn retry_delay_is_zero_without_hold_queues() {
        let topology = TopologyBuilder::new("test").build();
        assert!(topology.hold_queues().is_empty());
    }

    #[test]
    fn defer_delay_is_zero_without_hold_queues() {
        let topology = TopologyBuilder::new("test").build();
        assert!(topology.hold_queues().is_empty());
    }

    #[test]
    fn reject_topology_without_dlq() {
        let topology = TopologyBuilder::new("test").build();
        assert!(topology.dlq().is_none());
    }

    #[test]
    fn reject_topology_with_dlq() {
        let topology = TopologyBuilder::new("test").dlq().build();
        assert!(topology.dlq().is_some());
    }

    #[test]
    fn get_retry_count_prefers_custom_attribute() {
        let attr = MessageAttributeValue::builder()
            .data_type("String")
            .string_value("3")
            .build()
            .unwrap();
        let msg = Message::builder()
            .attributes(
                MessageSystemAttributeName::ApproximateReceiveCount,
                "10", // ARC says 9, but x-retry-count says 3
            )
            .message_attributes(RETRY_COUNT_ATTR, attr)
            .build();
        assert_eq!(get_retry_count(&msg), 3);
    }

    fn forged_attr_message(arc: &str, forged: &str) -> Message {
        let attr = MessageAttributeValue::builder()
            .data_type("String")
            .string_value(forged)
            .build()
            .unwrap();
        Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, arc)
            .message_attributes(RETRY_COUNT_ATTR, attr)
            .build()
    }

    #[test]
    fn fifo_retry_count_ignores_forged_attribute() {
        assert_eq!(
            get_retry_count_fifo(&forged_attr_message("4", "0")),
            Some(3)
        );
        assert_eq!(
            get_retry_count_fifo(&forged_attr_message("4", "99")),
            Some(3)
        );
        assert_eq!(
            get_retry_count_fifo(&forged_attr_message("1", "7")),
            Some(0)
        );
    }

    #[test]
    fn fifo_retry_count_without_attribute_is_receive_count_minus_one() {
        let msg = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "4")
            .build();
        assert_eq!(get_retry_count_fifo(&msg), Some(3));
    }

    #[test]
    fn fifo_retry_count_is_none_without_a_valid_receive_count() {
        assert_eq!(get_retry_count_fifo(&Message::builder().build()), None);
        let garbage = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "abc")
            .build();
        assert_eq!(get_retry_count_fifo(&garbage), None);
        // A forged attribute never substitutes for the missing receive count.
        let attr = MessageAttributeValue::builder()
            .data_type("String")
            .string_value("2")
            .build()
            .unwrap();
        let forged_only = Message::builder()
            .message_attributes(RETRY_COUNT_ATTR, attr)
            .build();
        assert_eq!(get_retry_count_fifo(&forged_only), None);
    }

    #[test]
    fn fifo_retry_count_is_none_for_a_zero_receive_count() {
        let msg = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "0")
            .build();
        assert_eq!(get_retry_count_fifo(&msg), None);
        assert_eq!(get_retry_count(&msg), 0);
    }

    #[test]
    fn standard_retry_count_keeps_its_fallback_for_a_broken_receive_count() {
        assert_eq!(get_retry_count(&Message::builder().build()), 0);
        let garbage = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "abc")
            .build();
        assert_eq!(get_retry_count(&garbage), 0);
    }

    #[test]
    fn standard_retry_count_still_prefers_attribute() {
        assert_eq!(get_retry_count(&forged_attr_message("4", "0")), 0);
    }

    #[test]
    fn get_retry_count_falls_back_to_arc_without_custom_attribute() {
        let msg = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "4")
            .build();
        assert_eq!(get_retry_count(&msg), 3);
    }

    // -----------------------------------------------------------------------
    // visibility_seconds_for_delay — batch redelivery/reject visibility math
    // -----------------------------------------------------------------------

    #[test]
    fn zero_delay_passes_through_as_zero() {
        assert_eq!(visibility_seconds_for_delay(Duration::ZERO), 0);
    }

    #[test]
    fn sub_second_delay_ceils_to_one() {
        // The shared backoff jitters ±50%, so the first draw is often
        // sub-second — truncating via `as_secs()` would yield 0, reopening
        // the instant-cross-replica-redelivery hole a non-zero delay is
        // supposed to close.
        assert_eq!(visibility_seconds_for_delay(Duration::from_millis(1)), 1);
        assert_eq!(visibility_seconds_for_delay(Duration::from_millis(500)), 1);
        assert_eq!(visibility_seconds_for_delay(Duration::from_millis(999)), 1);
    }

    #[test]
    fn whole_second_delay_is_unchanged() {
        assert_eq!(visibility_seconds_for_delay(Duration::from_secs(1)), 1);
        assert_eq!(visibility_seconds_for_delay(Duration::from_secs(30)), 30);
    }

    #[test]
    fn fractional_second_delay_ceils_up() {
        assert_eq!(visibility_seconds_for_delay(Duration::from_millis(1500)), 2);
        assert_eq!(
            visibility_seconds_for_delay(Duration::from_millis(30001)),
            31
        );
    }

    #[test]
    fn delay_is_capped_at_the_api_maximum() {
        assert_eq!(
            visibility_seconds_for_delay(Duration::from_secs(999_999)),
            SQS_MAX_VISIBILITY_TIMEOUT_SECS
        );
    }

    fn failure(id: &str, code: &str) -> BatchResultErrorEntry {
        BatchResultErrorEntry::builder()
            .id(id)
            .sender_fault(true)
            .code(code)
            .build()
            .expect("entry")
    }

    #[test]
    fn a_chunk_gets_one_entry_per_handle_numbered_by_position() {
        let handles: Vec<String> = (0..3).map(|i| format!("h{i}")).collect();
        let entries = visibility_entries(&handles, 30);
        let seen: Vec<_> = entries
            .iter()
            .map(|e| (e.id(), e.receipt_handle(), e.visibility_timeout()))
            .collect();
        assert_eq!(
            seen,
            [
                ("0", "h0", Some(30)),
                ("1", "h1", Some(30)),
                ("2", "h2", Some(30))
            ]
        );
    }

    #[test]
    fn handles_are_sent_ten_to_a_call() {
        let handles: Vec<String> = (0..25).map(|i| format!("h{i}")).collect();
        let sizes: Vec<_> = handles
            .chunks(MAX_BATCH_ENTRIES)
            .map(<[String]>::len)
            .collect();
        assert_eq!(sizes, [10, 10, 5]);
    }

    #[test]
    fn runs_spent_adds_the_copys_own_receives_to_its_count() {
        assert_eq!(runs_spent(&forged_attr_message("1", "2")), 2);
        assert_eq!(runs_spent(&forged_attr_message("3", "2")), 4);
    }

    #[test]
    fn runs_spent_without_the_attribute_is_the_receive_count() {
        let msg = Message::builder()
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, "3")
            .build();
        assert_eq!(runs_spent(&msg), 2);
        assert_eq!(runs_spent(&Message::builder().build()), 0);
    }

    #[test]
    fn runs_spent_saturates() {
        assert_eq!(
            runs_spent(&forged_attr_message("5", &u32::MAX.to_string())),
            u32::MAX
        );
    }

    #[test]
    fn only_invalid_or_oversized_sends_are_permanent() {
        assert!(is_permanent_send_error(Some("InvalidParameterValue")));
        assert!(is_permanent_send_error(Some("InvalidMessageContents")));
        assert!(is_permanent_send_error(Some(
            "AWS.SimpleQueueService.InvalidMessageContents"
        )));
        assert!(!is_permanent_send_error(Some(
            "AWS.SimpleQueueService.NonExistentQueue"
        )));
        assert!(!is_permanent_send_error(Some("QueueDoesNotExist")));
        assert!(!is_permanent_send_error(Some("ThrottlingException")));
        assert!(!is_permanent_send_error(None));
    }

    #[test]
    fn refusal_backoff_doubles_with_each_receive_up_to_its_cap() {
        let at = |count: &str| {
            refusal_backoff(
                &Message::builder()
                    .attributes(MessageSystemAttributeName::ApproximateReceiveCount, count)
                    .build(),
            )
        };
        assert_eq!(at("1"), Duration::from_secs(2));
        assert_eq!(at("3"), Duration::from_secs(8));
        assert_eq!(at("50"), Duration::from_secs(512));
        assert_eq!(
            refusal_backoff(&Message::builder().build()),
            Duration::from_secs(2)
        );
    }

    fn sized(body_len: usize) -> Message {
        Message::builder().body("x".repeat(body_len)).build()
    }

    #[test]
    fn dead_letters_are_sent_ten_to_a_call() {
        let messages: Vec<_> = (0..25).map(|_| sized(1)).collect();
        assert_eq!(dead_letter_chunks(&messages), [0..10, 10..20, 20..25]);
    }

    #[test]
    fn a_call_stays_within_the_batch_payload_cap() {
        let half = MAX_BATCH_PAYLOAD_BYTES / 2;
        let messages = [sized(half), sized(half), sized(1), sized(half)];
        assert_eq!(dead_letter_chunks(&messages), [0..2, 2..4]);
    }

    #[test]
    fn a_message_over_the_payload_cap_is_sent_alone() {
        let messages = [sized(1), sized(MAX_BATCH_PAYLOAD_BYTES + 1), sized(1)];
        assert_eq!(dead_letter_chunks(&messages), [0..1, 1..2, 2..3]);
    }

    #[test]
    fn attributes_count_toward_the_payload() {
        let attr = MessageAttributeValue::builder()
            .data_type("String")
            .string_value("abcd")
            .build()
            .unwrap();
        let msg = Message::builder()
            .body("12345")
            .message_attributes("key", attr)
            .build();
        assert_eq!(payload_bytes(&msg), 5 + 3 + 6 + 4);
    }

    #[test]
    fn no_messages_need_no_call() {
        assert!(dead_letter_chunks(&[]).is_empty());
    }

    #[test]
    fn only_stale_receipt_failures_name_their_handle() {
        let chunk: Vec<String> = ["a", "b", "c", "d"].map(String::from).to_vec();
        let failures = [
            failure("1", "ReceiptHandleIsInvalid"),
            failure("2", "Throttling"),
            failure("3", "AWS.SimpleQueueService.MessageNotInflight"),
            failure("9", "ReceiptHandleIsInvalid"),
            failure("x", "ReceiptHandleIsInvalid"),
        ];
        assert_eq!(stale_handles(&chunk, &failures), ["b", "d"]);
    }
}
