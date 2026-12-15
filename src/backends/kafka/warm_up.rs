//! What `Publisher<Kafka>::warm_up` waits on: the idempotent producer id.
//!
//! librdkafka has no call that reports the producer id. Its statistics do,
//! so a producer built by a warm-up emits them, and [`WarmUpContext`] reads
//! the idempotent state out of each emission. A producer built by a publish
//! emits none.

use std::sync::Arc;

use rdkafka::client::{ClientContext, OAuthToken};
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::error::KafkaError;
use rdkafka::statistics::Statistics;
use tokio::sync::watch;

use crate::ShoveError;
use crate::error::Result;

/// The idempotent states that end the wait, as librdkafka's statistics
/// spell them (`rdkafka.c`, the `eos` object).
const SETTLED_STATES: [&[u8]; 2] = [
    b"\"idemp_state\": \"Assigned\"",
    b"\"idemp_state\": \"FatalError\"",
];

/// Set once a producer's statistics show its producer id assigned, or the
/// producer failed for good.
pub(super) struct PidWatch {
    settled: watch::Sender<bool>,
}

impl PidWatch {
    pub(super) fn new() -> Self {
        Self {
            settled: watch::Sender::new(false),
        }
    }

    fn observe(&self, statistics: &[u8]) {
        if *self.settled.borrow() {
            return;
        }
        let settled = SETTLED_STATES.iter().any(|state| {
            statistics
                .windows(state.len())
                .any(|window| window == *state)
        });
        if settled {
            self.settled.send_replace(true);
        }
    }

    /// Resolves once the state has settled; unbounded, the caller bounds it.
    pub(super) async fn settled(&self) -> Result<()> {
        self.settled
            .subscribe()
            .wait_for(|settled| *settled)
            .await
            .map(|_| ())
            .map_err(|e| ShoveError::Connection(format!("Kafka warm-up lost its producer: {e}")))
    }
}

/// The producer's client context: `inner`, plus the statistics a warm-up
/// reads. Every method and const `inner` may override is forwarded.
pub(super) struct WarmUpContext<C> {
    inner: C,
    pid: Option<Arc<PidWatch>>,
}

impl<C> WarmUpContext<C> {
    pub(super) fn new(inner: C, pid: Option<Arc<PidWatch>>) -> Self {
        Self { inner, pid }
    }
}

impl<C: ClientContext> ClientContext for WarmUpContext<C> {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = C::ENABLE_REFRESH_OAUTH_TOKEN;

    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        self.inner.log(level, fac, log_message);
    }

    fn stats(&self, statistics: Statistics) {
        self.inner.stats(statistics);
    }

    fn stats_raw(&self, statistics: &[u8]) {
        match &self.pid {
            Some(pid) => pid.observe(statistics),
            None => self.inner.stats_raw(statistics),
        }
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.inner.error(error, reason);
    }

    fn generate_oauth_token(
        &self,
        oauthbearer_config: Option<&str>,
    ) -> std::result::Result<OAuthToken, Box<dyn std::error::Error>> {
        self.inner.generate_oauth_token(oauthbearer_config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(state: &str) -> Vec<u8> {
        format!(
            "{{ \"name\": \"p\", \"brokers\": {{ }}, \"eos\": {{ \"idemp_state\": \"{state}\", \
             \"idemp_stateage\": 3, \"txn_state\": \"Init\" }} }}"
        )
        .into_bytes()
    }

    fn is_settled(pid: &PidWatch) -> bool {
        *pid.settled.borrow()
    }

    #[test]
    fn waiting_states_do_not_settle() {
        let pid = PidWatch::new();
        for state in [
            "Init",
            "RequestPID",
            "WaitTransport",
            "WaitPID",
            "DrainBump",
        ] {
            pid.observe(&stats(state));
            assert!(!is_settled(&pid), "{state} settled the wait");
        }
    }

    #[test]
    fn an_assigned_id_settles() {
        let pid = PidWatch::new();
        pid.observe(&stats("Assigned"));
        assert!(is_settled(&pid));
    }

    #[test]
    fn a_fatal_producer_settles() {
        let pid = PidWatch::new();
        pid.observe(&stats("FatalError"));
        assert!(is_settled(&pid));
    }

    #[test]
    fn statistics_without_eos_do_not_settle() {
        let pid = PidWatch::new();
        pid.observe(b"{ \"name\": \"p\", \"type\": \"producer\" }");
        assert!(!is_settled(&pid));
    }

    #[tokio::test]
    async fn settled_resolves_once_the_id_is_assigned() {
        let pid = Arc::new(PidWatch::new());
        let waiter = tokio::spawn({
            let pid = Arc::clone(&pid);
            async move { pid.settled().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        pid.observe(&stats("Assigned"));
        waiter.await.expect("join").expect("settled");
    }
}
