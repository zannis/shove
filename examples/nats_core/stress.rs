//! Stress benchmarks for the core NATS backend (no JetStream).
//!
//! Spins up a plain NATS testcontainer for the lifetime of the process.
//! Requires a running Docker daemon. Core NATS keeps nothing for a consumer
//! that is not yet listening, so the consume flows run only on the
//! offered-load ladder and need `--load-rates`.
//!
//!     cargo run -q --example nats_core_stress --features nats-core -- --load-rates 5000
//!     cargo run -q --example nats_core_stress --features nats-core -- --tier moderate --load-rates 5000

#[path = "../common/stress_test.rs"]
mod harness;

use std::time::Duration;

use shove::batch_consumer::BatchConsumerOptions;
use shove::nats_core::NatsCoreConfig;
use shove::{Backend, Broker, ConsumerOptions, NatsCore};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::nats::Nats as NatsImage;

use harness::{BatchConsumeFn, Flow, HarnessConfig, StressTestTopic, run_supervisor_scenarios};

/// Image tag started by `testcontainers_modules::nats` (its pinned default),
/// recorded in the results provenance so a reader knows which server produced
/// the numbers.
const NATS_VERSION: &str = "2.10.14";

#[tokio::main]
async fn main() {
    harness::spawn_ctrlc_watcher();
    let container = NatsImage::default()
        .start()
        .await
        .expect("failed to start NATS container");
    let port = container
        .get_host_port_ipv4(4222)
        .await
        .expect("failed to read NATS port");
    let _container = harness::ContainerGuard::new(container);
    let url = format!("nats://localhost:{port}");

    // Invoked once per scenario consumer; every invocation joins the topic's
    // core queue group, so N invocations split the offered stream like N
    // supervisor workers.
    let batch_consume: BatchConsumeFn<NatsCore> = Box::new(|client, handler, opts, stop| {
        Box::pin(async move {
            Broker::<NatsCore>::from_client(client)
                .batch_consumer()
                .run::<StressTestTopic, _>(
                    handler,
                    (),
                    batch_consumer_options(opts).with_shutdown(stop),
                )
                .await
                .map_err(|e| format!("run_batch: {e}"))
        })
    });

    // No purge: core NATS retains nothing between scenarios, so the default
    // no-op is the clean starting state.
    let hcfg = declare_capability_holes(HarnessConfig::<NatsCore>::new("nats-core"))
        .with_broker(
            "NATS (core, no JetStream)",
            NATS_VERSION,
            "docker single-node",
        )
        .with_batch_consume(batch_consume)
        .with_broadcast();

    run_supervisor_scenarios(
        hcfg,
        move || {
            let url = url.clone();
            async move {
                harness::connect_with_retries("NATS", 10, Duration::from_secs(1), || {
                    let url = url.clone();
                    async move {
                        let client = <NatsCore as Backend>::connect(NatsCoreConfig::new(&url))
                            .await
                            .map_err(|e| e.to_string())?;
                        <NatsCore as Backend>::ping(&client, Duration::from_secs(5))
                            .await
                            .map_err(|e| format!("ping: {e}"))?;
                        Ok(client)
                    }
                })
                .await
            }
        },
        |prefetch, concurrent| {
            ConsumerOptions::<NatsCore>::new()
                .with_prefetch_count(prefetch)
                .with_concurrent_processing(concurrent)
        },
    )
    .await;
}

/// What this backend cannot run, as `unsupported[]` records it, and why it
/// writes no drain row. Each reason is the backend's own refusal or its
/// documented behaviour.
fn declare_capability_holes(hcfg: HarnessConfig<NatsCore>) -> HarnessConfig<NatsCore> {
    hcfg.unsupported(
        Flow::ConsumerGroup,
        "NatsCore does not implement HasCoordinatedGroups — competing consumers there are a \
         core queue group, run through ConsumerSupervisor",
    )
    .unsupported(
        Flow::ConsumeFifo,
        "sequenced consumption is not supported on NatsCore (core NATS has no ordered, \
         acknowledged delivery)",
    )
    .unsupported(
        Flow::DlqDrain,
        "NatsCore's run_dlq consumes the DLQ subject live: only dead letters published while \
         it runs are received, and core NATS keeps none for later, so there is no backlog to \
         drain",
    )
    .without_drain(
        "core NATS keeps nothing for a consumer that is not yet listening, so a corpus \
         published before the consumers start is never delivered",
    )
}

/// Map the scenario's batch knobs onto shove's [`BatchConsumerOptions`].
///
/// Named (rather than inlined in the closure) so a test can prove the CLI
/// values end up inside `BatchConsumerOptions` instead of being parsed and
/// dropped. Everything except the two mapped fields stays at shove's
/// defaults.
fn batch_consumer_options(opts: harness::BatchOptions) -> BatchConsumerOptions<NatsCore> {
    BatchConsumerOptions::new()
        .with_max_batch_size(opts.max_batch_size.get())
        .with_max_batch_age(Duration::from_millis(opts.max_batch_age_ms.get()))
}

// Example targets default to `test = false`, so this module only runs via
// tests/bench_harness_nats_core.rs, which pulls this file into a real test
// target.
#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use super::*;

    #[test]
    fn the_cli_batch_knobs_reach_batch_consumer_options() {
        let opts = harness::BatchOptions {
            max_batch_size: NonZeroUsize::new(50).expect("non-zero"),
            max_batch_age_ms: NonZeroU64::new(125).expect("non-zero"),
        };
        let mapped = batch_consumer_options(opts);
        assert_eq!(mapped.max_batch_size(), 50);
        assert_eq!(mapped.max_batch_age(), Duration::from_millis(125));
    }

    #[test]
    fn nats_core_declares_its_holes_and_runs_no_drain() {
        let hcfg = declare_capability_holes(HarnessConfig::<NatsCore>::new("nats-core"));
        let declared: Vec<&str> = hcfg.unsupported.iter().map(|u| u.flow.as_str()).collect();
        assert_eq!(declared, ["consumer_group", "consume_fifo", "dlq_drain"]);
        assert_eq!(hcfg.parallel_flow, Flow::ConsumeParallel);
        assert!(hcfg.drainless.is_some());
    }

    #[test]
    fn the_fifo_reason_is_the_backends_own_refusal() {
        // The consumer's `run_fifo` refusal, verbatim after its topic prefix:
        // the row must state what the backend says, not a paraphrase.
        let hcfg = declare_capability_holes(HarnessConfig::<NatsCore>::new("nats-core"));
        let fifo = hcfg
            .unsupported
            .iter()
            .find(|u| u.flow == "consume_fifo")
            .expect("declared");
        assert!(
            fifo.reason
                .starts_with("sequenced consumption is not supported on NatsCore")
        );
    }
}
