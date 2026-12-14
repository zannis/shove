#![cfg(all(feature = "nats-core", feature = "kafka"))]

//! The NatsCore registration hooks are per backend: compiling `nats-core`
//! next to `kafka` leaves Kafka's sequenced topics accepted.

use shove::{
    Backend, Kafka, NatsCore, SequenceFailure, SequencedTopic, ShoveError, Topic, TopologyBuilder,
    define_sequenced_topic,
};

define_sequenced_topic!(
    Ledger,
    String,
    |msg: &String| msg.clone(),
    TopologyBuilder::new("cross-ledger")
        .sequenced(SequenceFailure::Skip)
        .allow_message_loss()
        .build()
);

#[test]
fn kafka_sequenced_publish_is_unaffected_by_nats_core() {
    <Kafka as Backend>::check_topology(Ledger::topology())
        .expect("Kafka accepts a sequenced topic");
    <Kafka as Backend>::check_reconnect_limit(Some(3)).expect("Kafka accepts a reconnect limit");

    let err = <NatsCore as Backend>::check_topology(Ledger::topology())
        .expect_err("NatsCore refuses a sequenced topic");
    assert!(matches!(err, ShoveError::Topology(_)), "{err:?}");
}
