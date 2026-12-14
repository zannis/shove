use crate::ShoveError;
use crate::backend::TopologyImpl;
use crate::error::Result;
use crate::topic::Topic;
use crate::topology::QueueTopology;

use super::client::NatsCoreClient;

/// Refuses a topology core NATS cannot honour, with `ShoveError::Topology`:
/// sequencing, a JetStream stream config or subject list, and `external()`.
/// DLQ and hold-queue options are accepted.
pub(crate) fn validate_core_topology(topology: &QueueTopology) -> Result<()> {
    let queue = topology.queue();
    if topology.sequencing().is_some() {
        return Err(refusal(
            queue,
            "is sequenced, and core NATS has no ordered, keyed delivery",
        ));
    }
    if topology.external() {
        return Err(refusal(
            queue,
            "declares `external()`, and core NATS has no stream for infra to own",
        ));
    }
    #[cfg(feature = "nats")]
    if let Some(config) = topology.nats_stream_config() {
        return Err(refusal(
            queue,
            &format!(
                "sets a NATS stream config ({:?} retention), and core NATS has no streams",
                config.retention
            ),
        ));
    }
    #[cfg(feature = "nats")]
    if topology
        .nats_stream_subjects()
        .is_some_and(|subjects| !subjects.is_empty())
    {
        return Err(refusal(
            queue,
            "sets `nats_subjects()`, and core NATS has no stream to create over them",
        ));
    }
    Ok(())
}

fn refusal(queue: &str, reason: &str) -> ShoveError {
    ShoveError::Topology(format!(
        "topic '{queue}' {reason}; the NatsCore backend does not support it"
    ))
}

/// The NatsCore declarer: core NATS has nothing to create, so `declare()`
/// only validates the topology.
pub struct NatsCoreTopologyDeclarer {
    _private: (),
}

impl NatsCoreTopologyDeclarer {
    pub fn new(_client: NatsCoreClient) -> Self {
        Self { _private: () }
    }
}

impl TopologyImpl for NatsCoreTopologyDeclarer {
    async fn declare<T: Topic>(&self) -> Result<()> {
        validate_core_topology(T::topology())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::topology::{SequenceFailure, TopologyBuilder};

    fn assert_refused(topology: &QueueTopology) {
        match validate_core_topology(topology) {
            Err(ShoveError::Topology(msg)) => assert!(
                msg.contains(topology.queue()),
                "the refusal names the queue: {msg}"
            ),
            other => panic!("expected a topology refusal, got {other:?}"),
        }
    }

    #[test]
    fn sequenced_topology_is_refused() {
        let topology = TopologyBuilder::new("q")
            .sequenced(SequenceFailure::Skip)
            .hold_queue(Duration::from_secs(5))
            .dlq()
            .build();
        assert_refused(&topology);
    }

    #[test]
    fn plain_topology_is_accepted() {
        let topology = TopologyBuilder::new("q").build();
        assert!(validate_core_topology(&topology).is_ok());
    }

    #[test]
    fn dlq_and_hold_queues_are_accepted() {
        let topology = TopologyBuilder::new("q")
            .hold_queue(Duration::from_secs(5))
            .dlq()
            .build();
        assert!(validate_core_topology(&topology).is_ok());
    }

    #[test]
    fn external_topology_is_refused() {
        let topology = TopologyBuilder::new("q").external().build();
        assert_refused(&topology);
    }

    #[cfg(feature = "nats")]
    #[test]
    fn nats_stream_config_is_refused() {
        use crate::topology::{NatsRetention, NatsStreamConfig};

        let topology = TopologyBuilder::new("q")
            .nats_stream_config(NatsStreamConfig {
                retention: NatsRetention::Limits,
                ..NatsStreamConfig::default()
            })
            .build();
        assert_refused(&topology);
    }

    #[cfg(feature = "nats")]
    #[test]
    fn nats_subjects_is_refused() {
        let topology = TopologyBuilder::new("q").nats_subjects(["q.>"]).build();
        assert_refused(&topology);
    }
}
