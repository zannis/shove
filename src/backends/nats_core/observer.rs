//! Tracks a client's connection health for `NatsCoreClient::connection_status()`
//! and the `shove_connection_*` metrics.
//!
//! async-nats delivers connection events through a bounded channel that drops
//! events when full, so an event is only a wake-up. Every step reads the
//! client's current state and its `connects` counter, which counts every
//! successful connect, and a 1 s reconcile tick runs the same step, so a lost
//! event delays an update by at most one tick and never loses a reconnect.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_nats::connection::State;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::metrics::{self, BackendLabel, ConnectionEvent};

const RECONCILE_INTERVAL: Duration = Duration::from_secs(1);

/// The connection health of a [`NatsCoreClient`](super::NatsCoreClient).
///
/// Gap durations are estimates. A gap runs from the moment the client first
/// observed the disconnect, through an event or its 1 s poll, to the moment it
/// first observed the reconnect, so it is accurate to the poll interval or the
/// event latency, whichever is shorter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionStatus {
    /// Whether the client holds a server connection. `false` for good once
    /// [`NatsCoreClient::shutdown`](super::NatsCoreClient::shutdown) is
    /// called: the status is then terminal and no longer tracks the server.
    pub connected: bool,
    /// Reconnects since the client was created. Exact: a reconnect is counted
    /// whether or not its events were delivered, so comparing this against the
    /// last value a reader saw never misses one.
    pub reconnects: u64,
    /// The estimated length of the last outage. `None` before the first
    /// reconnect, and when the last reconnect's gap could not be measured: its
    /// disconnect was never observed, or several reconnects happened between
    /// two observations.
    pub last_gap: Option<Duration>,
    /// The observed start of the current outage; `None` while connected. After
    /// an explicit [`NatsCoreClient::shutdown`](super::NatsCoreClient::shutdown)
    /// it is the moment the shutdown began. A
    /// reader attaching mid-outage computes its ongoing length as
    /// `now - disconnected_since`. An estimate with the same limits as
    /// `last_gap`.
    pub disconnected_since: Option<Instant>,
}

/// The observer's state between steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObserverState {
    last_connects: u64,
    outage_start: Option<Instant>,
    outage_reconnects: u64,
    status: ConnectionStatus,
}

impl ObserverState {
    fn new(connects: u64) -> Self {
        Self {
            last_connects: connects,
            outage_start: None,
            outage_reconnects: 0,
            status: ConnectionStatus {
                connected: false,
                reconnects: 0,
                last_gap: None,
                disconnected_since: None,
            },
        }
    }
}

/// One step's new state and the metrics it records.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Step {
    state: ObserverState,
    reconnected: u64,
    known_gap: Option<Duration>,
    unknown_gaps: u64,
}

/// Advances `state` given the client's current `connects` counter and
/// connection state, both read at `now`.
pub(crate) fn step(
    mut state: ObserverState,
    now: Instant,
    connects: u64,
    state_connected: bool,
) -> Step {
    let delta = connects.saturating_sub(state.last_connects);
    state.last_connects = connects;
    state.status.reconnects = state.status.reconnects.saturating_add(delta);
    let mut known_gap = None;
    let mut unknown_gaps = 0u64;

    if !state_connected {
        state.outage_start.get_or_insert(now);
    }
    if state.outage_start.is_some() {
        state.outage_reconnects = state.outage_reconnects.saturating_add(delta);
    } else if delta > 0 {
        state.status.last_gap = None;
        unknown_gaps = unknown_gaps.saturating_add(delta);
    }

    // async-nats bumps `connects` before it publishes `Connected`, so an
    // outage closes on the first step that sees `Connected` after a reconnect.
    if state_connected && state.outage_reconnects >= 1 {
        match state.outage_start {
            Some(start) if state.outage_reconnects == 1 => {
                let gap = now.saturating_duration_since(start);
                state.status.last_gap = Some(gap);
                known_gap = Some(gap);
            }
            _ => {
                state.status.last_gap = None;
                unknown_gaps = unknown_gaps.saturating_add(state.outage_reconnects);
            }
        }
        state.outage_start = None;
        state.outage_reconnects = 0;
    }

    state.status.connected = state_connected;
    state.status.disconnected_since = if state_connected {
        None
    } else {
        state.outage_start
    };
    Step {
        state,
        reconnected: delta,
        known_gap,
        unknown_gaps,
    }
}

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// Each live client's `outage_start`, keyed by client id, so the outage gauge
/// holds the longest current outage across every client in the process.
static OUTAGES: LazyLock<Mutex<HashMap<u64, Option<Instant>>>> = LazyLock::new(Mutex::default);

fn outages() -> MutexGuard<'static, HashMap<u64, Option<Instant>>> {
    OUTAGES.lock().unwrap_or_else(PoisonError::into_inner)
}

fn longest_outage(entries: &HashMap<u64, Option<Instant>>, now: Instant) -> f64 {
    entries
        .values()
        .flatten()
        .map(|start| now.saturating_duration_since(*start))
        .max()
        .unwrap_or_default()
        .as_secs_f64()
}

fn register(id: u64) {
    outages().insert(id, None);
}

/// Updates `id`'s entry, if it is still registered, and sets the gauge.
/// Returns the value set.
fn update_outage(id: u64, outage_start: Option<Instant>, now: Instant) -> f64 {
    let mut entries = outages();
    if let Some(entry) = entries.get_mut(&id) {
        *entry = outage_start;
    }
    let longest = longest_outage(&entries, now);
    metrics::record_connection_outage(longest);
    longest
}

fn retire(id: u64) {
    let mut entries = outages();
    entries.remove(&id);
    metrics::record_connection_outage(longest_outage(&entries, Instant::now()));
}

#[cfg(test)]
pub(crate) fn registry_len() -> usize {
    outages().len()
}

/// The client's `connects` counter and whether it is connected.
fn snapshot(client: &async_nats::Client) -> (u64, bool) {
    // state before connects: async-nats bumps connects before publishing Connected
    let state_connected = client.connection_state() == State::Connected;
    let connects = client.statistics().connects.load(Ordering::Acquire);
    (connects, state_connected)
}

pub(crate) struct ConnectionObserver {
    id: u64,
    state: Mutex<ObserverState>,
    status: watch::Sender<ConnectionStatus>,
    wake: Notify,
    // Read and written only under the `state` lock.
    closed: AtomicBool,
}

impl ConnectionObserver {
    pub(crate) fn new() -> Self {
        let state = ObserverState::new(0);
        let (status, _) = watch::channel(state.status);
        Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            state: Mutex::new(state),
            status,
            wake: Notify::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// Called from the client's event hook. Counts the events that carry a
    /// count and wakes the observer task to step at once.
    pub(crate) fn on_event(&self, event: &async_nats::Event) {
        match event {
            async_nats::Event::Disconnected => {
                metrics::record_connection_events(
                    BackendLabel::NatsCore,
                    ConnectionEvent::Disconnected,
                    1,
                );
                self.wake.notify_one();
            }
            async_nats::Event::ServerError(_) => metrics::record_connection_events(
                BackendLabel::NatsCore,
                ConnectionEvent::ServerError,
                1,
            ),
            async_nats::Event::Connected => self.wake.notify_one(),
            _ => {}
        }
    }

    /// Steps against the client's current state.
    pub(crate) fn reconcile(&self, client: &async_nats::Client) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let now = Instant::now();
        let (connects, state_connected) = snapshot(client);
        let next = self.apply(&mut state, now, connects, state_connected);
        self.status.send_if_modified(|status| {
            let changed = *status != next;
            *status = next;
            changed
        });
    }

    /// Publishes the terminal status for an explicit shutdown, after one final
    /// step against `client`. Later reconcile steps no-op, so it is never
    /// reverted. Only the first call has an effect.
    ///
    /// Reconnects that complete before `shutdown()` starts are counted; later ones are not.
    pub(crate) fn close(&self, client: &async_nats::Client) {
        self.close_with(|| (Instant::now(), snapshot(client)));
    }

    /// `read` runs under the state lock, so no reconcile step lands between
    /// the final snapshot and the freeze.
    fn close_with(&self, read: impl FnOnce() -> (Instant, (u64, bool))) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let (now, (connects, state_connected)) = read();
        let mut next = self.apply(&mut state, now, connects, state_connected);
        next.connected = false;
        next.disconnected_since = Some(now);
        self.status.send_modify(|status| *status = next);
    }

    /// Steps `state` and records the step's metrics. The caller holds the
    /// state lock.
    fn apply(
        &self,
        state: &mut ObserverState,
        now: Instant,
        connects: u64,
        state_connected: bool,
    ) -> ConnectionStatus {
        let next = step(*state, now, connects, state_connected);
        *state = next.state;

        metrics::record_connection_events(
            BackendLabel::NatsCore,
            ConnectionEvent::Reconnected,
            next.reconnected,
        );
        if let Some(gap) = next.known_gap {
            metrics::record_connection_gap(gap);
        }
        metrics::record_connection_gaps_unknown(next.unknown_gaps);
        update_outage(self.id, next.state.outage_start, now);
        next.state.status
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<ConnectionStatus> {
        self.status.subscribe()
    }

    /// Starts observing `client`: takes its current `connects` as the
    /// baseline, registers the client's outage entry, publishes the first
    /// status and spawns the reconcile task, which runs until `token` is
    /// cancelled.
    pub(crate) fn start(
        self: &Arc<Self>,
        client: async_nats::Client,
        token: CancellationToken,
    ) -> JoinHandle<()> {
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            *state = ObserverState::new(client.statistics().connects.load(Ordering::Acquire));
        }
        register(self.id);
        self.reconcile(&client);

        let observer = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(RECONCILE_INTERVAL);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => break,
                    _ = observer.wake.notified() => {}
                    _ = tick.tick() => {}
                }
                observer.reconcile(&client);
            }
            retire(observer.id);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: f64) -> Duration {
        Duration::from_secs_f64(s)
    }

    /// A connected client with no reconnects yet, created at `t0`.
    fn connected_at(t0: Instant) -> ObserverState {
        step(ObserverState::new(1), t0, 1, true).state
    }

    #[test]
    fn ongoing_outage_is_visible_to_a_reader_that_attaches_midway() {
        let t0 = Instant::now();
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        register(id);

        let state = step(connected_at(t0), t0, 1, false).state;
        let state = step(state, t0 + secs(5.0), 1, false).state;
        assert_eq!(state.status.disconnected_since, Some(t0));
        assert!(!state.status.connected);
        assert_eq!(update_outage(id, state.outage_start, t0 + secs(5.0)), 5.0);

        let state = step(state, t0 + secs(6.0), 2, true).state;
        assert_eq!(state.status.disconnected_since, None);
        assert_eq!(update_outage(id, state.outage_start, t0 + secs(6.0)), 0.0);
    }

    #[test]
    fn two_reconnects_between_reconciliations_are_both_counted_with_unknown_gaps() {
        let t0 = Instant::now();

        let unobserved = step(connected_at(t0), t0 + secs(1.0), 3, true);
        assert_eq!(unobserved.state.status.reconnects, 2);
        assert_eq!(unobserved.state.status.last_gap, None);
        assert_eq!(unobserved.reconnected, 2);
        assert_eq!(unobserved.unknown_gaps, 2);
        assert_eq!(unobserved.known_gap, None);

        let state = step(unobserved.state, t0 + secs(2.0), 3, false).state;
        let observed = step(state, t0 + secs(3.0), 5, true);
        assert_eq!(observed.state.status.reconnects, 4);
        assert_eq!(observed.state.status.last_gap, None);
        assert_eq!(observed.unknown_gaps, 2);
        assert_eq!(observed.known_gap, None);
    }

    #[test]
    fn connected_flag_recovers_when_the_counter_advances_before_the_state() {
        let t0 = Instant::now();
        let state = step(connected_at(t0), t0, 1, false).state;
        let state = step(state, t0 + secs(2.0), 2, false).state;
        assert!(!state.status.connected);

        let closed = step(state, t0 + secs(2.1), 2, true);
        assert!(closed.state.status.connected);
        assert_eq!(closed.state.status.reconnects, 1);
        assert_eq!(closed.state.status.last_gap, Some(secs(2.1)));
        assert_eq!(closed.known_gap, Some(secs(2.1)));

        let state = step(closed.state, t0 + secs(60.0), 2, false).state;
        let closed = step(state, t0 + secs(61.0), 3, true);
        assert_eq!(closed.state.status.reconnects, 2);
        assert_eq!(closed.state.status.last_gap, Some(secs(1.0)));
    }

    #[test]
    fn stale_disconnect_event_after_a_completed_reconnect_opens_no_outage() {
        let t0 = Instant::now();
        let state = step(connected_at(t0), t0, 1, false).state;
        let state = step(state, t0 + secs(1.0), 2, true).state;
        assert_eq!(state.status.last_gap, Some(secs(1.0)));

        let state = step(state, t0 + secs(1.2), 2, true).state;
        assert_eq!(state.outage_start, None);
        assert_eq!(state.status.disconnected_since, None);
        assert!(state.status.connected);

        let state = step(state, t0 + secs(50.0), 2, false).state;
        let state = step(state, t0 + secs(52.0), 3, true).state;
        assert_eq!(state.status.last_gap, Some(secs(2.0)));
        assert_eq!(state.status.reconnects, 2);
    }

    #[test]
    fn reconnect_just_before_shutdown_is_counted() {
        #[cfg(feature = "metrics")]
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let t0 = Instant::now();
        let observer = ConnectionObserver::new();
        *observer.state.lock().unwrap() = connected_at(t0);

        let close = || observer.close_with(|| (t0 + secs(1.0), (2, true)));
        #[cfg(feature = "metrics")]
        let snapshotter = {
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            ::metrics::with_local_recorder(&recorder, close);
            snapshotter
        };
        #[cfg(not(feature = "metrics"))]
        close();

        let status = *observer.subscribe().borrow();
        assert_eq!(status.reconnects, 1);
        assert!(!status.connected);
        assert_eq!(status.disconnected_since, Some(t0 + secs(1.0)));

        #[cfg(feature = "metrics")]
        {
            let reconnected: u64 = snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter_map(|(key, .., value)| {
                    let key = key.key();
                    let wanted = key.name() == "shove_connection_events_total"
                        && key
                            .labels()
                            .any(|l| l.key() == "backend" && l.value() == "nats_core")
                        && key
                            .labels()
                            .any(|l| l.key() == "event" && l.value() == "reconnected");
                    match value {
                        DebugValue::Counter(n) if wanted => Some(n),
                        _ => None,
                    }
                })
                .sum();
            assert_eq!(reconnected, 1);
        }
    }

    mod live {
        use std::time::Duration;

        use super::super::registry_len;
        use crate::backends::nats_core::test_support::{
            TIMEOUT, connect, connz_connections, start_monitored_server, start_server,
        };

        async fn wait_for_connections(host: &str, port: u16, want: u64) {
            let deadline = tokio::time::Instant::now() + TIMEOUT;
            loop {
                let got = connz_connections(host, port).await;
                if got == want {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the server still has {got} connections, expected {want}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        #[tokio::test]
        async fn dropping_every_client_handle_stops_the_observer_and_closes_the_connection() {
            let server = start_monitored_server().await;
            let client = connect(&server.url).await;
            let observer = client.take_observer_task().expect("the observer task");
            let clone = client.clone();
            wait_for_connections(&server.host, server.monitor_port, 1).await;

            drop(client);
            drop(clone);
            tokio::time::timeout(TIMEOUT, observer)
                .await
                .expect("the observer stops")
                .expect("the observer exits cleanly");
            wait_for_connections(&server.host, server.monitor_port, 0).await;
        }

        #[tokio::test]
        async fn dropping_one_clone_keeps_the_observer_running() {
            let server = start_monitored_server().await;
            let client = connect(&server.url).await;
            let observer = client.take_observer_task().expect("the observer task");
            wait_for_connections(&server.host, server.monitor_port, 1).await;

            drop(client.clone());
            tokio::time::sleep(Duration::from_millis(2_500)).await;
            assert!(!observer.is_finished(), "the observer stopped");
            assert_eq!(
                connz_connections(&server.host, server.monitor_port).await,
                1
            );
            assert!(client.connection_status().borrow().connected);
        }

        #[tokio::test]
        async fn repeated_create_and_drop_returns_the_registry_to_empty() {
            let server = start_server().await;
            let baseline = registry_len();
            for _ in 0..100 {
                let client = connect(&server.url).await;
                let observer = client.take_observer_task().expect("the observer task");
                assert_eq!(registry_len(), baseline + 1);
                drop(client);
                tokio::time::timeout(TIMEOUT, observer)
                    .await
                    .expect("the observer stops")
                    .expect("the observer exits cleanly");
            }
            assert_eq!(registry_len(), baseline);
        }

        #[cfg(feature = "metrics")]
        mod gauge {
            use std::collections::HashMap;
            use std::sync::Mutex;

            use metrics_util::CompositeKey;
            use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

            use super::*;
            use crate::backends::nats_core::NatsCoreClient;
            use crate::backends::nats_core::test_support::connect_with_capacity;
            use testcontainers::ImageExt;
            use testcontainers::core::ContainerPort;
            use testcontainers::runners::AsyncRunner;
            use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

            /// A free host port, for a container whose port must survive a restart.
            fn free_port() -> u16 {
                let listener =
                    std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
                listener
                    .local_addr()
                    .expect("read the bound address")
                    .port()
            }

            async fn start_pinned() -> (testcontainers::ContainerAsync<NatsContainer>, String) {
                let port = free_port();
                let container = NatsContainer::default()
                    .with_cmd(&NatsServerCmd::default())
                    .with_mapped_port(port, ContainerPort::Tcp(4222))
                    .start()
                    .await
                    .expect("start NATS container");
                let host = container.get_host().await.expect("get host");
                (container, format!("nats://{host}:{port}"))
            }

            const OUTAGE: &str = "shove_connection_outage_seconds";

            /// Reads the debugging recorder, which zeroes every counter and
            /// gauge a snapshot reads: counters are summed across reads, and a
            /// gauge reads as its value last set since the previous read.
            struct Recorder {
                snapshotter: Snapshotter,
                counters: Mutex<HashMap<CompositeKey, u64>>,
            }

            impl Recorder {
                fn install() -> Self {
                    let recorder = DebuggingRecorder::new();
                    let snapshotter = recorder.snapshotter();
                    recorder.install().expect("install debugging recorder");
                    Self {
                        snapshotter,
                        counters: Mutex::default(),
                    }
                }

                /// The gauge, and the running total of every counter named
                /// `counter` whose labels include `labels`.
                fn read(&self, counter: &str, labels: &[(&str, &str)]) -> (Option<f64>, u64) {
                    let mut gauge = None;
                    let mut counters = self.counters.lock().unwrap();
                    for (key, .., value) in self.snapshotter.snapshot().into_vec() {
                        match value {
                            DebugValue::Counter(n) => *counters.entry(key).or_default() += n,
                            DebugValue::Gauge(v) if key.key().name() == OUTAGE => {
                                gauge = Some(v.into_inner());
                            }
                            _ => {}
                        }
                    }
                    let total = counters
                        .iter()
                        .filter(|(key, _)| {
                            let key = key.key();
                            key.name() == counter
                                && labels.iter().all(|(k, v)| {
                                    key.labels().any(|l| l.key() == *k && l.value() == *v)
                                })
                        })
                        .map(|(_, n)| n)
                        .sum();
                    (gauge, total)
                }

                fn outage(&self) -> Option<f64> {
                    self.read(OUTAGE, &[]).0
                }
            }

            /// Stops the server and waits until the client's outage shows in
            /// the gauge, then until a later step has set it again.
            async fn disconnect(
                container: &testcontainers::ContainerAsync<NatsContainer>,
                client: &NatsCoreClient,
                recorder: &Recorder,
            ) {
                let mut status = client.connection_status();
                container.stop().await.expect("stop the server");
                tokio::time::timeout(TIMEOUT, status.wait_for(|s| !s.connected))
                    .await
                    .expect("the client notices the disconnect")
                    .expect("the status sender is alive");
                let deadline = tokio::time::Instant::now() + TIMEOUT;
                while !recorder.outage().is_some_and(|v| v > 0.0) {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "the outage gauge never rose"
                    );
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                tokio::time::sleep(Duration::from_millis(1_500)).await;
            }

            #[tokio::test]
            async fn dropping_the_only_disconnected_client_resets_the_gauge() {
                let recorder = Recorder::install();
                let (container, url) = start_pinned().await;
                let client = connect(&url).await;
                let observer = client.take_observer_task().expect("the observer task");
                disconnect(&container, &client, &recorder).await;

                drop(client);
                tokio::time::timeout(TIMEOUT, observer)
                    .await
                    .expect("the observer stops")
                    .expect("the observer exits cleanly");
                assert_eq!(recorder.outage(), Some(0.0));
                assert_eq!(registry_len(), 0);
            }

            #[tokio::test]
            async fn shutting_down_a_disconnected_client_while_keeping_its_handle_stops_its_outage_counting()
             {
                let recorder = Recorder::install();
                let (container, url) = start_pinned().await;
                let client = connect(&url).await;
                let observer = client.take_observer_task().expect("the observer task");
                disconnect(&container, &client, &recorder).await;

                client.shutdown().await;
                tokio::time::timeout(TIMEOUT, observer)
                    .await
                    .expect("the observer stops")
                    .expect("the observer exits cleanly");
                assert_eq!(recorder.outage(), Some(0.0));
                assert_eq!(registry_len(), 0);
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                assert_eq!(recorder.outage(), Some(0.0));
                drop(client);
            }

            #[tokio::test]
            async fn restart_under_slow_consumer_event_saturation_still_counts_the_reconnect() {
                let recorder = Recorder::install();
                let (container, url) = start_pinned().await;
                let client = connect_with_capacity(&url, 1).await;
                let _blocked = client
                    .inner()
                    .subscribe("saturate")
                    .await
                    .expect("subscribe");
                client
                    .inner()
                    .flush()
                    .await
                    .expect("flush the subscription");
                let mut status = client.connection_status();

                let flooder = async_nats::connect(&url).await.expect("raw connect");
                let flood = tokio::spawn(async move {
                    loop {
                        let _ = flooder
                            .publish("saturate", bytes::Bytes::from_static(b"x"))
                            .await;
                        tokio::task::yield_now().await;
                    }
                });
                let deadline = tokio::time::Instant::now() + TIMEOUT;
                loop {
                    let (_, drops) = recorder.read(
                        "shove_messages_discarded_total",
                        &[("topic", "unknown"), ("reason", "slow_consumer")],
                    );
                    if drops >= 200 {
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "only {drops} slow-consumer events"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                container.stop().await.expect("stop the server");
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                container.start().await.expect("start the server again");

                let after = *tokio::time::timeout(
                    TIMEOUT,
                    status.wait_for(|s| s.connected && s.reconnects >= 1),
                )
                .await
                .expect("the client reconnects")
                .expect("the status sender is alive");
                flood.abort();
                assert_eq!(after.reconnects, 1);
                tokio::time::sleep(Duration::from_millis(2_000)).await;
                assert_eq!(status.borrow().reconnects, 1);
                let (_, reconnected) = recorder.read(
                    "shove_connection_events_total",
                    &[("backend", "nats_core"), ("event", "reconnected")],
                );
                assert_eq!(reconnected, 1);
            }
        }
    }
}
