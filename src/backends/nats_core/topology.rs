use crate::ShoveError;
use crate::backend::TopologyImpl;
use crate::error::Result;
use crate::topic::Topic;
use crate::topology::QueueTopology;

/// Refuses a topology core NATS cannot honour, with `ShoveError::Topology`:
/// sequencing, a JetStream stream config, `external()`, and a
/// `nats_subjects()` list that is not exactly one valid subject.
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
    if let Some(subjects) = topology.nats_stream_subjects() {
        let [subject] = subjects else {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' sets {} `nats_subjects()` entries: NatsCore subscribes to \
                 exactly one subject; declare one topic per subject",
                subjects.len()
            )));
        };
        if !valid_subject(subject) {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' sets `nats_subjects([\"{subject}\"])`, which is not a valid \
                 NATS subject: every token must be non-empty and `>` must be the last token"
            )));
        }
    }
    Ok(())
}

fn valid_subject(subject: &str) -> bool {
    let mut tokens = subject.split('.').peekable();
    while let Some(token) = tokens.next() {
        if token.is_empty() || (token == ">" && tokens.peek().is_some()) {
            return false;
        }
    }
    true
}

/// The subject every subscription reading the topic listens on: its
/// `nats_subjects()` entry when set, the queue name otherwise.
pub(crate) fn subscribe_subject(topology: &QueueTopology) -> &str {
    match topology.nats_stream_subjects() {
        Some([subject]) => subject,
        _ => topology.queue(),
    }
}

/// Validates the topology and returns the subject to publish to. A
/// wildcard subject names no single subject, so it is refused.
pub(crate) fn publish_subject(topology: &QueueTopology) -> Result<&str> {
    validate_core_topology(topology)?;
    let subject = subscribe_subject(topology);
    if subject.split('.').any(|token| token == "*" || token == ">") {
        return Err(ShoveError::Topology(format!(
            "topic '{}' subscribes to '{subject}': a NatsCore topic with a wildcard subject \
             cannot be published to",
            topology.queue()
        )));
    }
    Ok(subject)
}

fn refusal(queue: &str, reason: &str) -> ShoveError {
    ShoveError::Topology(format!(
        "topic '{queue}' {reason}; the NatsCore backend does not support it"
    ))
}

/// The NatsCore declarer: core NATS has nothing to create, so `declare()`
/// only validates the topology.
pub struct NatsCoreTopologyDeclarer;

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

    #[test]
    fn validator_refuses_multiple_or_empty_subjects() {
        let several = TopologyBuilder::new("q")
            .nats_subjects(["a.>", "b.>"])
            .build();
        match validate_core_topology(&several) {
            Err(ShoveError::Topology(msg)) => {
                assert!(msg.contains("'q'"), "names the queue: {msg}");
                assert!(
                    msg.contains(
                        "NatsCore subscribes to exactly one subject; declare one topic per subject"
                    ),
                    "{msg}"
                );
            }
            other => panic!("expected a topology refusal, got {other:?}"),
        }

        // `build()` panics on an empty list, so set the field directly.
        let mut empty = TopologyBuilder::new("q").build();
        empty.nats_stream_subjects = Some(Vec::new());
        assert_refused(&empty);
    }

    #[test]
    fn validator_refuses_malformed_subjects() {
        for subject in ["a..b", ".a", "a.", "a.>.b", ">.a"] {
            let mut topology = TopologyBuilder::new("q").build();
            topology.nats_stream_subjects = Some(vec![subject.to_string()]);
            assert_refused(&topology);
        }
    }

    #[test]
    fn validator_accepts_one_subject() {
        for subject in ["a.b", "a.*.c", "a.>", ">", "*"] {
            let topology = TopologyBuilder::new("q").nats_subjects([subject]).build();
            assert!(
                validate_core_topology(&topology).is_ok(),
                "{subject} is accepted"
            );
        }
    }

    #[test]
    fn subscribe_subject_is_the_set_subject_or_the_queue() {
        let plain = TopologyBuilder::new("q").build();
        assert_eq!(subscribe_subject(&plain), "q");
        let set = TopologyBuilder::new("q").nats_subjects(["a.>"]).build();
        assert_eq!(subscribe_subject(&set), "a.>");
    }
}
