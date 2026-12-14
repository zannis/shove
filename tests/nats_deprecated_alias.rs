#![cfg(feature = "nats")]
#![allow(deprecated)]

use std::any::TypeId;

use shove::nats;

#[test]
fn deprecated_nats_alias_still_names_the_jetstream_backend() {
    assert_eq!(
        TypeId::of::<shove::Nats>(),
        TypeId::of::<shove::NatsJetStream>()
    );
    let m: shove::NatsJetStream = shove::Nats;
    let shove::Nats = m;

    assert_eq!(
        TypeId::of::<nats::Nats>(),
        TypeId::of::<nats::NatsJetStream>()
    );
    let m: nats::NatsJetStream = nats::Nats;
    let nats::Nats = m;
}
