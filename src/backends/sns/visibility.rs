//! The visibility heartbeat for messages a consumer holds un-dispatched: a
//! sequenced key's pending buffer and an accumulating or running batch.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::time::Duration;

use aws_sdk_sqs::types::{Message, MessageSystemAttributeName, QueueAttributeName};

use crate::backends::sns::router::{
    MAX_BATCH_ENTRIES, SQS_MAX_VISIBILITY_TIMEOUT_SECS, VisibilityChange,
};
use crate::error::{Result, ShoveError};

/// Upper bound on one extension request, however long the queue's timeout is.
const MAX_CHUNK_BOUND: Duration = Duration::from_secs(5);

/// Extension requests one round keeps in flight at once.
pub(crate) const MAX_CONCURRENT_CHUNKS: usize = 8;

/// How held messages are kept hidden: every `period`, each is set to be hidden
/// for `extend_to_secs` from that moment, so a tick that lands late still
/// leaves half the queue's timeout of margin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Heartbeat {
    pub(crate) extend_to_secs: i32,
    pub(crate) period: Duration,
}

impl Heartbeat {
    /// `None` for a queue whose timeout is 0: nothing can be held on it.
    pub(crate) fn for_queue_timeout(queue_timeout_secs: i32) -> Option<Self> {
        if queue_timeout_secs <= 0 {
            return None;
        }
        let extend_to_secs = queue_timeout_secs.min(SQS_MAX_VISIBILITY_TIMEOUT_SECS);
        let period_ms = u64::from(extend_to_secs.unsigned_abs()).saturating_mul(500);
        Some(Self {
            extend_to_secs,
            period: Duration::from_millis(period_ms),
        })
    }

    /// How long one `ChangeMessageVisibilityBatch` request may take.
    pub(crate) fn chunk_bound(&self) -> Duration {
        (self.period / 4).min(MAX_CHUNK_BOUND)
    }

    /// How long one round may spend over all its requests. A handle extended
    /// at the start of a round is next reached within `period + budget`, which
    /// is 3/4 of the window it was extended for. A round that runs out of
    /// budget resumes at the first unsent chunk on the next tick; with `n`
    /// requests taking `latency` each, a round covers every handle when
    /// `n * latency <= MAX_CONCURRENT_CHUNKS * period / 2`.
    pub(crate) fn round_budget(&self) -> Duration {
        self.period / 2
    }
}

/// When the next extension round is due. Unlike an interval it can be asked
/// whether it is overdue, so other work in the loop can yield to it.
#[derive(Debug)]
pub(crate) struct BeatClock {
    period: Duration,
    /// `None` only when the clock cannot represent the next instant.
    due: Option<tokio::time::Instant>,
}

impl BeatClock {
    pub(crate) fn new(period: Duration) -> Self {
        Self {
            period,
            due: tokio::time::Instant::now().checked_add(period),
        }
    }

    pub(crate) fn overdue(&self) -> bool {
        self.due
            .is_some_and(|due| tokio::time::Instant::now() >= due)
    }

    /// Resolves once the round is due.
    pub(crate) async fn wait(&self) {
        match self.due {
            Some(due) => tokio::time::sleep_until(due).await,
            None => std::future::pending().await,
        }
    }

    /// Schedules the next round one period from now.
    pub(crate) fn rearm(&mut self) {
        self.due = tokio::time::Instant::now().checked_add(self.period);
    }
}

/// What one extension round did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Round {
    pub(crate) stale: Vec<String>,
    /// Requests that outlasted their bound or did not finish.
    pub(crate) timed_out: usize,
    /// The round ran out of budget before every chunk was sent.
    pub(crate) cut_short: bool,
}

/// Sends every 10-handle chunk of `handles` through `send`, up to
/// [`MAX_CONCURRENT_CHUNKS`] at a time, starting at the chunk `cursor` names
/// so a round cut short by its budget resumes where it stopped. Each request
/// has its own bound and runs alongside the others, so slow chunks do not
/// hold back the healthy ones. The cursor only moves forward past what a
/// round attempted, so chunks that keep timing out cannot keep the later ones
/// from being reached.
pub(crate) async fn run_round<F, Fut>(
    handles: &[String],
    cursor: &mut usize,
    chunk_bound: Duration,
    budget: Duration,
    mut send: F,
) -> Round
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: Future<Output = VisibilityChange> + Send + 'static,
{
    let mut round = Round::default();
    let chunks: Vec<&[String]> = handles.chunks(MAX_BATCH_ENTRIES).collect();
    let count = chunks.len();
    if count == 0 {
        *cursor = 0;
        return round;
    }
    let start = *cursor % count;
    let deadline = tokio::time::Instant::now().checked_add(budget);
    let mut in_flight = tokio::task::JoinSet::new();
    let mut sent = 0usize;
    loop {
        while sent < count && in_flight.len() < MAX_CONCURRENT_CHUNKS {
            let remaining = match deadline {
                Some(d) => d.saturating_duration_since(tokio::time::Instant::now()),
                None => chunk_bound,
            };
            if remaining.is_zero() {
                break;
            }
            let index = start.saturating_add(sent) % count;
            sent = sent.saturating_add(1);
            let Some(chunk) = chunks.get(index) else {
                continue;
            };
            in_flight.spawn(tokio::time::timeout(
                chunk_bound.min(remaining),
                send(chunk.to_vec()),
            ));
        }
        match in_flight.join_next().await {
            None => break,
            Some(Ok(Ok(change))) => round.stale.extend(change.stale),
            Some(Ok(Err(_)) | Err(_)) => round.timed_out = round.timed_out.saturating_add(1),
        }
    }
    if sent < count {
        // Resume at the first chunk this round did not reach.
        round.cut_short = true;
        *cursor = start.saturating_add(sent) % count;
    } else {
        // Every chunk was attempted; a timed-out one is retried on the next lap.
        *cursor = start;
    }
    round
}

/// Reads the `VisibilityTimeout` out of a `GetQueueAttributes` answer.
pub(crate) fn parse_visibility_timeout(
    queue_url: &str,
    attributes: Option<&HashMap<QueueAttributeName, String>>,
) -> Result<i32> {
    attributes
        .and_then(|a| a.get(&QueueAttributeName::VisibilityTimeout))
        .and_then(|v| v.parse::<i32>().ok())
        .ok_or_else(|| {
            ShoveError::Topology(format!(
                "SQS GetQueueAttributes on {queue_url} returned no usable VisibilityTimeout"
            ))
        })
}

/// The `ApproximateReceiveCount` attribute of `msg`, as SQS sent it.
pub(crate) fn receive_count(msg: &Message) -> Option<&String> {
    msg.attributes()
        .and_then(|a| a.get(&MessageSystemAttributeName::ApproximateReceiveCount))
}

/// Overwrites the `ApproximateReceiveCount` attribute of `msg`.
pub(crate) fn set_receive_count(msg: &mut Message, count: String) {
    msg.attributes
        .get_or_insert_with(HashMap::new)
        .insert(MessageSystemAttributeName::ApproximateReceiveCount, count);
}

/// What is known about one message's receive count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tracked {
    /// Released from the buffer undispatched, with this logical count.
    Released(u64),
    /// SQS's count runs this far ahead of the logical one, because of
    /// receives made while the message waited undispatched.
    Offset(u64),
}

/// Receive counts of buffered messages, by `MessageId`, so the receives a
/// message made while it waited undispatched are never read as retries:
/// not when it comes back after being released, and not on the deliveries
/// that follow its real retries. An entry for a message still held here
/// (buffered, running or awaiting its retry) is never evicted. Entries for
/// messages no longer held are capped at the most messages the shard has held
/// at once plus its prefetch, oldest evicted first, so an entry for a message
/// another consumer took cannot leak.
#[derive(Debug, Default)]
pub(crate) struct HeldCounts {
    entries: VecDeque<(String, Tracked)>,
    pinned: HashSet<String>,
    capacity: usize,
    headroom: usize,
}

fn parsed_count(msg: &Message) -> Option<u64> {
    receive_count(msg).and_then(|c| c.parse().ok())
}

impl HeldCounts {
    /// `in_flight` is the most messages the shard dispatches at once: their
    /// offsets are kept alongside the held messages' counts.
    pub(crate) fn new(in_flight: usize) -> Self {
        Self {
            headroom: in_flight,
            ..Self::default()
        }
    }

    fn put(&mut self, id: &str, tracked: Tracked) {
        self.entries.retain(|(known, _)| known != id);
        self.entries.push_back((id.to_string(), tracked));
    }

    fn get(&self, id: &str) -> Option<Tracked> {
        self.entries
            .iter()
            .find(|(known, _)| known == id)
            .map(|(_, tracked)| *tracked)
    }

    /// Remembers the counts of `released`; `held` is how many messages the
    /// shard held just before the release.
    pub(crate) fn remember<'a>(
        &mut self,
        released: impl IntoIterator<Item = &'a Message>,
        held: usize,
    ) {
        self.capacity = self.capacity.max(held.saturating_add(self.headroom));
        for msg in released {
            if let (Some(id), Some(count)) = (msg.message_id(), parsed_count(msg)) {
                self.put(id, Tracked::Released(count));
            }
        }
    }

    /// Records that `message_id`'s SQS count ran `extra` ahead of its logical
    /// count while it waited, on top of what was already known; `held` is how
    /// many messages the shard holds now.
    pub(crate) fn add_offset(&mut self, message_id: &str, extra: u64, held: usize) {
        if extra == 0 {
            return;
        }
        let known = match self.get(message_id) {
            Some(Tracked::Offset(o)) => o,
            _ => 0,
        };
        self.observe(held);
        self.put(message_id, Tracked::Offset(known.saturating_add(extra)));
    }

    /// Raises the cap to cover `held` buffered messages.
    pub(crate) fn observe(&mut self, held: usize) {
        self.capacity = self.capacity.max(held.saturating_add(self.headroom));
    }

    /// Keeps the entries of `ids` through trims until each message comes back
    /// or settles, replacing the previous pins: the messages a consumer that
    /// reconnects leaves running behind it.
    pub(crate) fn pin<'a>(&mut self, ids: impl IntoIterator<Item = &'a str>) {
        self.pinned = ids.into_iter().map(str::to_string).collect();
    }

    /// Evicts entries over the cap, oldest first, but only among messages
    /// `is_live` says are no longer held here.
    pub(crate) fn trim(&mut self, is_live: impl Fn(&str) -> bool) {
        let pinned = std::mem::take(&mut self.pinned);
        let is_live = |id: &str| is_live(id) || pinned.contains(id);
        let mut gone = self.entries.iter().filter(|(id, _)| !is_live(id)).count();
        self.entries.retain(|(id, _)| {
            if gone <= self.capacity || is_live(id) {
                return true;
            }
            gone = gone.saturating_sub(1);
            false
        });
        self.pinned = pinned;
    }

    /// Drops what is known about `message_id`, once it is settled for good.
    pub(crate) fn forget(&mut self, message_id: &str) {
        self.pinned.remove(message_id);
        self.entries.retain(|(known, _)| known != message_id);
    }

    /// Rewrites `msg`'s count to its logical one. Returns whether anything
    /// was known about it.
    pub(crate) fn restore(&mut self, msg: &mut Message) -> bool {
        let Some(id) = msg.message_id().map(str::to_string) else {
            return false;
        };
        let (Some(tracked), Some(service)) = (self.get(&id), parsed_count(msg)) else {
            return false;
        };
        let logical = match tracked {
            Tracked::Released(count) => {
                self.put(&id, Tracked::Offset(service.saturating_sub(count)));
                count
            }
            Tracked::Offset(offset) => service.saturating_sub(offset).max(1),
        };
        self.pinned.remove(&id);
        set_receive_count(msg, logical.to_string());
        true
    }
}

/// Every receipt handle in the pending buffers, keys in sorted order so a
/// round's cursor means the same position on the next tick.
pub(crate) fn held_handles(pending: &HashMap<String, VecDeque<Message>>) -> Vec<String> {
    let mut keys: Vec<&String> = pending.keys().collect();
    keys.sort();
    keys.into_iter()
        .filter_map(|k| pending.get(k))
        .flatten()
        .filter_map(|m| m.receipt_handle())
        .map(str::to_string)
        .collect()
}

/// Removes the entries whose handle is in `stale`, and every entry queued
/// behind one in its key: the stale message returns to the queue ahead of
/// them. Their receive counts go into `counts`. Returns the handles of the
/// entries removed behind a stale one, which the caller releases.
pub(crate) fn drop_stale(
    pending: &mut HashMap<String, VecDeque<Message>>,
    stale: &[String],
    counts: &mut HeldCounts,
) -> Vec<String> {
    let held = pending.values().map(VecDeque::len).sum();
    let mut removed = Vec::new();
    for buffer in pending.values_mut() {
        let first_stale = buffer.iter().position(|m| {
            m.receipt_handle()
                .is_some_and(|h| stale.iter().any(|s| s == h))
        });
        if let Some(at) = first_stale {
            removed.extend(buffer.drain(at..));
        }
    }
    pending.retain(|_, buffer| !buffer.is_empty());
    counts.remember(&removed, held);
    removed
        .iter()
        .filter_map(Message::receipt_handle)
        .filter(|h| !stale.iter().any(|s| s == h))
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(handle: &str) -> Message {
        Message::builder().receipt_handle(handle).build()
    }

    fn pending(entries: &[(&str, &[&str])]) -> HashMap<String, VecDeque<Message>> {
        entries
            .iter()
            .map(|(k, hs)| (k.to_string(), hs.iter().map(|h| msg(h)).collect()))
            .collect()
    }

    fn handles(p: &HashMap<String, VecDeque<Message>>, key: &str) -> Vec<String> {
        p.get(key)
            .map(|b| {
                b.iter()
                    .filter_map(|m| m.receipt_handle().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn counted(id: &str, count: &str) -> Message {
        Message::builder()
            .message_id(id)
            .attributes(MessageSystemAttributeName::ApproximateReceiveCount, count)
            .build()
    }

    fn logical(counts: &mut HeldCounts, id: &str, service: &str) -> Option<String> {
        let mut m = counted(id, service);
        counts
            .restore(&mut m)
            .then(|| receive_count(&m).cloned())
            .flatten()
    }

    #[test]
    fn offsets_of_a_growing_buffer_are_kept_before_any_heartbeat() {
        let mut counts = HeldCounts::new(1);
        for i in 0..5 {
            counts.add_offset(&format!("m{i}"), 2, i + 1);
        }
        for i in 0..5 {
            assert_eq!(
                logical(&mut counts, &format!("m{i}"), "5").as_deref(),
                Some("3"),
                "m{i} lost its offset"
            );
        }
    }

    #[test]
    fn retry_churn_on_live_messages_never_evicts_their_counts() {
        let mut counts = HeldCounts::new(1);
        let live: Vec<String> = (0..50).map(|i| format!("live{i}")).collect();
        for round in 0..5 {
            for id in &live {
                counts.add_offset(id, 1, 1);
            }
            counts.remember(&[counted(&format!("gone{round}"), "1")], 1);
            counts.trim(|id| id.starts_with("live"));
        }
        for id in &live {
            assert_eq!(
                logical(&mut counts, id, "10").as_deref(),
                Some("5"),
                "{id} lost its count"
            );
        }
        counts.trim(|id| id.starts_with("live"));
        let gone_kept = (0..5)
            .filter(|r| logical(&mut counts, &format!("gone{r}"), "9").is_some())
            .count();
        assert_eq!(
            gone_kept, 2,
            "entries no longer held here are capped, oldest first"
        );
    }

    #[test]
    fn a_reconnect_keeps_the_counts_of_handlers_left_running() {
        let mut counts = HeldCounts::default();
        counts.add_offset("running", 2, 1);
        for i in 0..5 {
            counts.remember(&[counted(&format!("gone{i}"), "1")], 1);
        }
        counts.pin(["running"]);
        counts.trim(|_| false);
        assert_eq!(logical(&mut counts, "running", "5").as_deref(), Some("3"));
        counts.pin([]);
        counts.trim(|_| false);
        assert_eq!(
            logical(&mut counts, "running", "5"),
            None,
            "an unpinned entry is capped like any other"
        );
    }

    #[test]
    fn only_entries_no_longer_held_are_evicted_oldest_first() {
        let mut counts = HeldCounts::default();
        counts.add_offset("held", 2, 1);
        counts.remember(&[counted("gone1", "1")], 1);
        counts.remember(&[counted("gone2", "1")], 1);
        counts.trim(|id| id == "held");
        assert_eq!(logical(&mut counts, "held", "5").as_deref(), Some("3"));
        assert_eq!(logical(&mut counts, "gone1", "4"), None);
        assert_eq!(logical(&mut counts, "gone2", "4").as_deref(), Some("1"));
    }

    #[test]
    fn extends_to_the_queue_timeout_every_half_of_it() {
        assert_eq!(
            Heartbeat::for_queue_timeout(30),
            Some(Heartbeat {
                extend_to_secs: 30,
                period: Duration::from_secs(15)
            })
        );
        assert_eq!(
            Heartbeat::for_queue_timeout(1),
            Some(Heartbeat {
                extend_to_secs: 1,
                period: Duration::from_millis(500)
            })
        );
    }

    #[test]
    fn a_queue_that_holds_nothing_has_no_heartbeat() {
        assert_eq!(Heartbeat::for_queue_timeout(0), None);
        assert_eq!(Heartbeat::for_queue_timeout(-1), None);
        assert_eq!(Heartbeat::for_queue_timeout(i32::MIN), None);
    }

    #[test]
    fn the_extension_is_capped_at_the_sqs_maximum() {
        let max = Heartbeat::for_queue_timeout(SQS_MAX_VISIBILITY_TIMEOUT_SECS);
        assert_eq!(
            max,
            Some(Heartbeat {
                extend_to_secs: SQS_MAX_VISIBILITY_TIMEOUT_SECS,
                period: Duration::from_secs(21600)
            })
        );
        assert_eq!(Heartbeat::for_queue_timeout(i32::MAX), max);
    }

    #[test]
    fn requests_and_rounds_are_bounded_inside_the_period() {
        let short = Heartbeat::for_queue_timeout(4);
        assert_eq!(
            short.map(|h| h.chunk_bound()),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            short.map(|h| h.round_budget()),
            Some(Duration::from_secs(1))
        );
        let default = Heartbeat::for_queue_timeout(30);
        assert_eq!(
            default.map(|h| h.chunk_bound()),
            Some(Duration::from_millis(3750))
        );
        assert_eq!(
            default.map(|h| h.round_budget()),
            Some(Duration::from_millis(7500))
        );
        let long = Heartbeat::for_queue_timeout(SQS_MAX_VISIBILITY_TIMEOUT_SECS);
        assert_eq!(long.map(|h| h.chunk_bound()), Some(Duration::from_secs(5)));
    }

    #[test]
    fn visibility_timeout_is_read_from_the_attributes() {
        let attrs = HashMap::from([(QueueAttributeName::VisibilityTimeout, "45".to_string())]);
        assert_eq!(parse_visibility_timeout("q", Some(&attrs)).ok(), Some(45));
    }

    #[test]
    fn a_missing_or_unreadable_timeout_is_an_error() {
        assert!(parse_visibility_timeout("q", None).is_err());
        assert!(parse_visibility_timeout("q", Some(&HashMap::new())).is_err());
        let bad = HashMap::from([(QueueAttributeName::VisibilityTimeout, "soon".to_string())]);
        assert!(parse_visibility_timeout("q", Some(&bad)).is_err());
    }

    #[test]
    fn every_buffered_handle_is_held_and_handleless_messages_are_skipped() {
        let mut p = pending(&[("a", &["a1", "a2"]), ("b", &["b1"])]);
        p.entry("c".into())
            .or_default()
            .push_back(Message::builder().build());
        assert_eq!(held_handles(&p), ["a1", "a2", "b1"]);
        assert!(held_handles(&HashMap::new()).is_empty());
    }

    #[test]
    fn a_stale_entry_takes_the_entries_behind_it_and_leaves_other_keys() {
        let mut p = pending(&[("a", &["a1", "a2", "a3"]), ("b", &["b1", "b2"])]);
        let released = drop_stale(
            &mut p,
            &["a2".to_string(), "b2".to_string()],
            &mut HeldCounts::default(),
        );
        assert_eq!(handles(&p, "a"), ["a1"]);
        assert_eq!(handles(&p, "b"), ["b1"]);
        let mut released = released;
        released.sort();
        assert_eq!(released, ["a3"]);
    }

    #[test]
    fn a_stale_head_empties_its_key() {
        let mut p = pending(&[("a", &["a1", "a2"]), ("b", &["b1"])]);
        let released = drop_stale(&mut p, &["a1".to_string()], &mut HeldCounts::default());
        assert_eq!(released, ["a2"]);
        assert!(!p.contains_key("a"));
        assert_eq!(handles(&p, "b"), ["b1"]);
    }

    #[test]
    fn no_stale_handles_changes_nothing() {
        let mut p = pending(&[("a", &["a1", "a2"])]);
        assert!(drop_stale(&mut p, &[], &mut HeldCounts::default()).is_empty());
        assert_eq!(handles(&p, "a"), ["a1", "a2"]);
    }

    fn numbered(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("h{i}")).collect()
    }

    /// A sender that records each chunk's first handle and takes `delay_of`
    /// that chunk's index to answer.
    fn recording_sender(
        seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        delay_of: impl Fn(usize) -> Duration + Copy + Send + 'static,
    ) -> impl FnMut(Vec<String>) -> std::pin::Pin<Box<dyn Future<Output = VisibilityChange> + Send>>
    {
        move |chunk: Vec<String>| {
            let seen = seen.clone();
            Box::pin(async move {
                let first = chunk.first().cloned().unwrap_or_default();
                let index = first.trim_start_matches('h').parse::<usize>().unwrap_or(0) / 10;
                if let Ok(mut s) = seen.lock() {
                    s.push(first);
                }
                tokio::time::sleep(delay_of(index)).await;
                VisibilityChange::default()
            })
        }
    }

    #[tokio::test]
    async fn a_round_sends_every_chunk_of_a_large_set() {
        let seen = Default::default();
        let mut cursor = 0;
        let round = run_round(
            &numbered(95),
            &mut cursor,
            Duration::from_millis(200),
            Duration::from_secs(5),
            recording_sender(std::sync::Arc::clone(&seen), |_| Duration::ZERO),
        )
        .await;
        assert_eq!(seen.lock().map(|s| s.len()).ok(), Some(10));
        assert!(!round.cut_short);
        assert_eq!(round.timed_out, 0);
        assert_eq!(cursor, 0);
    }

    #[tokio::test]
    async fn a_slow_chunk_does_not_stop_the_chunks_after_it() {
        let seen: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let mut cursor = 0;
        let round = run_round(
            &numbered(30),
            &mut cursor,
            Duration::from_millis(50),
            Duration::from_secs(5),
            recording_sender(std::sync::Arc::clone(&seen), |i| {
                if i == 1 {
                    Duration::from_secs(30)
                } else {
                    Duration::ZERO
                }
            }),
        )
        .await;
        let mut sent = seen.lock().map(|s| s.clone()).unwrap_or_default();
        sent.sort();
        assert_eq!(sent, ["h0", "h10", "h20"]);
        assert_eq!(round.timed_out, 1);
        assert_eq!(
            cursor, 0,
            "every chunk was attempted, so the lap is complete"
        );
    }

    #[tokio::test]
    async fn a_round_cut_short_resumes_where_it_stopped() {
        let seen: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let mut cursor = 0;
        let all = numbered(200);
        async fn round(
            all: &[String],
            cursor: &mut usize,
            seen: &std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        ) -> Round {
            run_round(
                all,
                cursor,
                Duration::from_millis(100),
                Duration::from_millis(50),
                recording_sender(std::sync::Arc::clone(seen), |_| Duration::from_millis(30)),
            )
            .await
        }
        let first = round(&all, &mut cursor, &seen).await;
        assert!(
            first.cut_short,
            "20 chunks at 30ms, 8 at a time, cannot fit in 50ms"
        );
        assert!(cursor > 0 && cursor < 20, "cursor {cursor} did not advance");
        let resume = format!("h{}", cursor * 10);
        let mut covered: std::collections::HashSet<String> = seen
            .lock()
            .map(|mut s| s.drain(..).collect())
            .unwrap_or_default();
        assert!(!covered.contains(&resume));

        round(&all, &mut cursor, &seen).await;
        let second: Vec<String> = seen
            .lock()
            .map(|mut s| s.drain(..).collect())
            .unwrap_or_default();
        assert!(
            second.contains(&resume),
            "the next round did not start where the first stopped"
        );
        covered.extend(second);
        for _ in 0..2 {
            round(&all, &mut cursor, &seen).await;
            covered.extend(
                seen.lock()
                    .map(|mut s| s.drain(..).collect::<Vec<_>>())
                    .unwrap_or_default(),
            );
        }
        assert_eq!(covered.len(), 20, "every chunk was sent within four rounds");
    }

    #[tokio::test]
    async fn two_slow_chunks_do_not_keep_a_healthy_one_from_its_round() {
        let seen: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let mut cursor = 0;
        let started = tokio::time::Instant::now();
        let round = run_round(
            &numbered(30),
            &mut cursor,
            Duration::from_millis(50),
            Duration::from_millis(100),
            recording_sender(std::sync::Arc::clone(&seen), |i| {
                if i < 2 {
                    Duration::from_secs(30)
                } else {
                    Duration::ZERO
                }
            }),
        )
        .await;
        let mut sent = seen.lock().map(|s| s.clone()).unwrap_or_default();
        sent.sort();
        assert_eq!(sent, ["h0", "h10", "h20"]);
        assert!(
            !round.cut_short,
            "the healthy chunk was left for a later tick"
        );
        assert_eq!(round.timed_out, 2);
        assert_eq!(cursor, 0);
        assert!(started.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test]
    async fn stale_handles_from_every_chunk_are_collected() {
        let mut cursor = 0;
        let round = run_round(
            &numbered(25),
            &mut cursor,
            Duration::from_millis(200),
            Duration::from_secs(5),
            |chunk: Vec<String>| async move {
                VisibilityChange {
                    stale: chunk.into_iter().take(1).collect(),
                    errors: 0,
                }
            },
        )
        .await;
        assert_eq!(round.stale, ["h0", "h10", "h20"]);
    }

    #[tokio::test]
    async fn chunks_that_keep_timing_out_do_not_starve_the_later_ones() {
        let seen: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let mut cursor = 0;
        let all = numbered(60);
        let mut attempted = std::collections::HashSet::new();
        // The first two chunks time out on every call and use up the budget.
        for _ in 0..3 {
            let round = run_round(
                &all,
                &mut cursor,
                Duration::from_millis(30),
                Duration::from_millis(50),
                recording_sender(std::sync::Arc::clone(&seen), |i| {
                    if i < 2 {
                        Duration::from_secs(30)
                    } else {
                        Duration::ZERO
                    }
                }),
            )
            .await;
            assert!(round.timed_out >= 1);
            if let Ok(mut s) = seen.lock() {
                attempted.extend(s.drain(..));
            }
        }
        assert_eq!(
            attempted.len(),
            6,
            "every chunk was attempted within three rounds"
        );
    }
}
