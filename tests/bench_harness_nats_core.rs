//! Bridge for the NatsCore stress wrapper's test module, mirroring
//! `bench_harness_nats.rs`: example targets default to `test = false`, so the
//! `#[cfg(test)]` module in `examples/nats_core/stress.rs` — the tests proving
//! the CLI batch knobs reach `BatchConsumerOptions` and that the wrapper
//! declares its capability holes — is otherwise never compiled into a test
//! binary.
//!
//! Gated on `nats-core` *and* `inmemory` because including the wrapper also
//! includes the shared harness, whose own test module drives everything over
//! `shove::InMemory`.
#![cfg(all(feature = "nats-core", feature = "inmemory"))]
#![allow(dead_code)] // the wrapper's `main` and helpers are along for the ride

#[path = "../examples/nats_core/stress.rs"]
mod nats_core_stress;
