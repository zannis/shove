use crate::ShoveError;
use crate::backend::TopologyImpl;
use crate::error::Result;
use crate::topic::Topic;
use crate::topology::QueueTopology;

/// Refuses a topology core NATS cannot honour, with `ShoveError::Topology`:
/// sequencing, a JetStream stream config, `external()`, a `nats_subjects()`
/// list that is not exactly one entry, an invalid subscribe subject,
/// queue-group name or DLQ subject, and a DLQ subject the topic's own
/// subscription matches. DLQ and hold-queue options are otherwise accepted.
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
    if let Some(subjects) = topology.nats_stream_subjects()
        && subjects.len() != 1
    {
        return Err(ShoveError::Topology(format!(
            "topic '{queue}' sets {} `nats_subjects()` entries: NatsCore subscribes to \
             exactly one subject; declare one topic per subject",
            subjects.len()
        )));
    }
    if !valid_queue_group(queue) {
        return Err(ShoveError::Topology(format!(
            "topic '{queue}' cannot be used as a NATS queue group: the name must be \
             non-empty, with no whitespace and no `*` or `>`"
        )));
    }
    let subject = subscribe_subject(topology);
    if !valid_subscribe_subject(subject) {
        return Err(ShoveError::Topology(format!(
            "topic '{queue}' subscribes to '{subject}', which is not a valid NATS subject: \
             tokens are separated by `.` and non-empty, there is no whitespace, `*` and `>` \
             are whole tokens only, and `>` is the last token"
        )));
    }
    if let Some(dlq) = topology.dlq() {
        if !valid_subscribe_subject(dlq) || has_wildcard(dlq) {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' has the DLQ subject '{dlq}', which is not a valid concrete \
                 NATS subject: tokens are separated by `.` and non-empty, with no whitespace \
                 and no `*` or `>`"
            )));
        }
        if subject_matches(subject, dlq) {
            return Err(ShoveError::Topology(format!(
                "topic '{queue}' has the DLQ subject '{dlq}', which is matched by the topic's \
                 own subscription '{subject}' and would re-deliver dead letters; pick a DLQ \
                 subject outside it with `dlq_named()`"
            )));
        }
    }
    Ok(())
}

// Mirrors async-nats 0.52 `is_valid_queue_group` (lib.rs:1884, crate-private), plus no wildcards.
fn valid_queue_group(name: &str) -> bool {
    !name.is_empty() && !name.contains([' ', '\t', '\r', '\n', '*', '>'])
}

// async-nats 0.52 `Subject::validated` (subject.rs:155) ignores wildcards; nats-server's token rules added.
fn valid_subscribe_subject(subject: &str) -> bool {
    if async_nats::Subject::validated(subject).is_err() {
        return false;
    }
    let mut tokens = subject.split('.').peekable();
    while let Some(token) = tokens.next() {
        let wildcard = token == "*" || token == ">";
        if token.is_empty()
            || (!wildcard && token.contains(['*', '>']))
            || (token == ">" && tokens.peek().is_some())
        {
            return false;
        }
    }
    true
}

fn has_wildcard(subject: &str) -> bool {
    subject.split('.').any(|token| token == "*" || token == ">")
}

/// Whether the subscription `pattern` receives messages published to
/// `subject`: `*` matches exactly one token, `>` one or more trailing tokens.
fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut subject_tokens = subject.split('.');
    for token in pattern.split('.') {
        if token == ">" {
            return subject_tokens.next().is_some();
        }
        match subject_tokens.next() {
            Some(literal) if token == "*" || token == literal => {}
            _ => return false,
        }
    }
    subject_tokens.next().is_none()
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
    if has_wildcard(subject) {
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

    fn assert_refused_with(topology: &QueueTopology, needle: &str) {
        match validate_core_topology(topology) {
            Err(ShoveError::Topology(msg)) => {
                assert!(
                    msg.contains(&format!("'{}'", topology.queue())),
                    "the refusal names the queue: {msg}"
                );
                assert!(msg.contains(needle), "the refusal names {needle:?}: {msg}");
            }
            other => panic!("expected a topology refusal, got {other:?}"),
        }
    }

    fn with_subject(subject: &str) -> QueueTopology {
        let mut topology = TopologyBuilder::new("q").build();
        topology.nats_stream_subjects = Some(vec![subject.to_string()]);
        topology
    }

    #[test]
    fn validator_refuses_whitespace_in_the_subject() {
        for subject in ["a b", "a\tb", "a.b\r", "\na"] {
            assert_refused_with(&with_subject(subject), subject);
        }
    }

    #[test]
    fn validator_refuses_a_partial_wildcard_token() {
        for subject in ["a*", "a.b*", "*a.b", "a.b>", "a.>b"] {
            assert_refused_with(&with_subject(subject), subject);
        }
    }

    #[test]
    fn validator_refuses_a_full_wildcard_that_is_not_last() {
        for subject in ["a.>.b", ">.a", ">.>"] {
            assert_refused_with(&with_subject(subject), subject);
        }
    }

    #[test]
    fn validator_refuses_an_empty_token() {
        for subject in ["a..b", ".a", "a.", "."] {
            assert_refused_with(&with_subject(subject), subject);
        }
    }

    #[test]
    fn validator_refuses_an_invalid_queue_name() {
        for queue in ["a b", "q\t", "q*", "q.>", "*"] {
            let topology = TopologyBuilder::new(queue)
                .nats_subjects(["ok.subject"])
                .build();
            assert_refused_with(&topology, "queue group");
        }
        let mut empty = TopologyBuilder::new("q").nats_subjects(["ok"]).build();
        empty.queue = String::new();
        match validate_core_topology(&empty) {
            Err(ShoveError::Topology(msg)) => assert!(msg.contains("queue group"), "{msg}"),
            other => panic!("expected a topology refusal, got {other:?}"),
        }
    }

    #[test]
    fn validator_refuses_an_invalid_dlq_name() {
        for dlq in [
            "dead.*",
            "dead.>",
            ">",
            "dead*",
            "dead letters",
            "dead..x",
            "",
        ] {
            let topology = TopologyBuilder::new("q")
                .nats_subjects(["feed.>"])
                .dlq_named(dlq)
                .build();
            assert_refused_with(&topology, "DLQ");
        }
    }

    #[test]
    fn subject_matches_follows_the_nats_rules() {
        assert!(subject_matches("a.b", "a.b"));
        assert!(subject_matches("a.*", "a.b"));
        assert!(subject_matches("*.b", "a.b"));
        assert!(subject_matches("*", "worker-dlq"));
        assert!(subject_matches("a.>", "a.b"));
        assert!(subject_matches("a.>", "a.b.c.d"));
        assert!(subject_matches(">", "a"));
        assert!(subject_matches(">", "a.b.c"));
        assert!(subject_matches("a.*.>", "a.b.c"));

        assert!(!subject_matches("a.b", "a.c"));
        assert!(!subject_matches("a.b", "a.b.c"));
        assert!(!subject_matches("a.b.c", "a.b"));
        assert!(!subject_matches("a.*", "a"));
        assert!(!subject_matches("a.*", "a.b.c"));
        assert!(!subject_matches("*", "a.b"));
        assert!(!subject_matches("a.>", "a"));
        assert!(!subject_matches("a.*.>", "a.b"));
        assert!(!subject_matches("b.>", "a.b"));
    }

    #[test]
    fn validator_refuses_a_dlq_its_own_subscription_matches() {
        let named = TopologyBuilder::new("worker")
            .nats_subjects(["feed.>"])
            .dlq_named("feed.dead")
            .build();
        assert_refused_with(&named, "would re-deliver dead letters");

        let derived = TopologyBuilder::new("worker")
            .nats_subjects([">"])
            .dlq()
            .build();
        assert_refused_with(&derived, "would re-deliver dead letters");

        let single = TopologyBuilder::new("worker")
            .nats_subjects(["*"])
            .dlq()
            .build();
        assert_refused_with(&single, "would re-deliver dead letters");

        let exact = TopologyBuilder::new("worker")
            .nats_subjects(["feed.dead"])
            .dlq_named("feed.dead")
            .build();
        assert_refused_with(&exact, "would re-deliver dead letters");
    }

    #[test]
    fn validator_accepts_a_dlq_outside_the_subscription() {
        let named = TopologyBuilder::new("worker")
            .nats_subjects(["feed.>"])
            .dlq_named("dead.feed")
            .build();
        assert!(validate_core_topology(&named).is_ok());
        let derived = TopologyBuilder::new("worker")
            .nats_subjects(["feed.*"])
            .dlq()
            .build();
        assert!(validate_core_topology(&derived).is_ok());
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
