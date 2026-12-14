//! The autoscaler and queue-stats types `Backend` requires. Core NATS keeps
//! no backlog, so `NatsCore` does not implement `HasAutoscaling` and the
//! public API cannot reach these; every method refuses.

use crate::ShoveError;
use crate::autoscale_metrics::AutoscaleMetrics;
use crate::autoscaler::{AutoscalerBackend, ScalingDecision, ScalingMetrics};
use crate::backend::{AutoscalerBackendImpl, QueueStatsProviderImpl};
use crate::error::Result;

fn unsupported() -> ShoveError {
    ShoveError::Topology(
        "autoscaling is not supported on NatsCore: core NATS keeps no backlog to scale on".into(),
    )
}

pub struct NatsCoreAutoscalerBackend {
    _private: (),
}

impl NatsCoreAutoscalerBackend {
    pub(crate) fn new() -> Self {
        Self { _private: () }
    }
}

impl AutoscalerBackend for NatsCoreAutoscalerBackend {
    type GroupId = String;

    async fn list_groups(&self) -> Result<Vec<String>> {
        Err(unsupported())
    }

    async fn fetch_metrics(&self, _group: &String) -> Result<ScalingMetrics> {
        Err(unsupported())
    }

    async fn scale(&self, _group: &String, _decision: ScalingDecision) -> Result<()> {
        Err(unsupported())
    }
}

impl AutoscalerBackendImpl for NatsCoreAutoscalerBackend {}

pub struct NatsCoreStatsProvider {
    _private: (),
}

impl NatsCoreStatsProvider {
    pub(crate) fn new() -> Self {
        Self { _private: () }
    }
}

impl QueueStatsProviderImpl for NatsCoreStatsProvider {
    async fn snapshot(&self, _queue: &str) -> Result<AutoscaleMetrics> {
        Err(unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_refused(result: Result<impl std::fmt::Debug>) {
        let err = result.expect_err("autoscaling is refused");
        let ShoveError::Topology(msg) = err else {
            panic!("expected ShoveError::Topology, got {err:?}");
        };
        assert_eq!(
            msg,
            "autoscaling is not supported on NatsCore: core NATS keeps no backlog to scale on"
        );
    }

    #[tokio::test]
    async fn every_autoscaling_method_is_refused() {
        let autoscaler = NatsCoreAutoscalerBackend::new();
        let group = "orders".to_string();
        assert_refused(autoscaler.list_groups().await);
        assert_refused(autoscaler.fetch_metrics(&group).await);
        assert_refused(autoscaler.scale(&group, ScalingDecision::Hold).await);
        assert_refused(NatsCoreStatsProvider::new().snapshot("orders").await);
    }
}
