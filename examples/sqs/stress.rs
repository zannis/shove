//! Stress benchmarks for the SNS/SQS backend.
//!
//! Starts the official AWS Emulator in a container for the lifetime of the
//! process. Requires a running Docker daemon.
//!
//!     cargo run -q --example sqs_stress --features aws-sns-sqs
//!     cargo run -q --example sqs_stress --features aws-sns-sqs -- --tier moderate

#[path = "../common/stress_test.rs"]
mod harness;

use std::num::NonZeroUsize;
use std::time::Duration;

use aws_sdk_sqs::types::QueueAttributeName;
use shove::batch_consumer::BatchConsumerOptions;
use shove::sns::{SnsConfig, SqsConsumer};
use shove::{Backend, Broker, ConsumerOptions, Sqs, Topic};

#[path = "../../tests/support/aws_emulator.rs"]
mod aws_emulator;

use aws_emulator::{AWS_EMULATOR_VERSION, AwsEmulator};

use harness::{
    BatchConsumeFn, DlqDrainFn, Flow, HarnessConfig, StressTestTopic, run_supervisor_scenarios,
};

/// SQS caps `ReceiveMessage` batches at 10.
const SQS_PREFETCH_CAP: u16 = 10;

/// The same 10, reached through the batch consumer instead of the prefetch
/// path: `ReceiveMessage`, `DeleteMessageBatch` and
/// `ChangeMessageVisibilityBatch` all cap out at 10 entries, so shove's SQS
/// batch consumer *rejects* `max_batch_size > 10` at startup rather than
/// clamping it (`src/backends/sns/consumer.rs::validate_sqs_batch_size`) —
/// shipped behaviour this benchmark has no business softening.
///
/// The harness's scenario sizes are shared across all six backends and its
/// default is shove's cross-backend 500, so without this the SQS batch
/// scenario would die on a `ShoveError::Validation` before the first message.
/// Handing the cap to the harness (rather than clamping inside
/// `batch_consumer_options`) is what makes the *result row* record 10 as well
/// — see `HarnessConfig::batch_size_cap`. Any SQS batch bar is therefore a
/// 10-message batch, and is not comparing like-for-like against a backend
/// that ran 500; the numbers are the emulator's regardless (see
/// `not_representative` below).
const SQS_BATCH_SIZE_CAP: NonZeroUsize = NonZeroUsize::new(10).expect("10 is non-zero");

/// The AWS Emulator holds at most 10 000 messages per queue and silently
/// drops what an SNS subscription delivers past about 8 MiB of message bodies.
/// The harness stays under both with headroom: readiness sentinels share the
/// queue, and its size estimate is per encoded message.
const EMULATOR_QUEUE_MESSAGES: u64 = 9_000;
const EMULATOR_QUEUE_BYTES: u64 = 7 * 1024 * 1024 + 512 * 1024;

/// About 115 messages of 64 KiB fit [`EMULATOR_QUEUE_BYTES`]: a drain of them
/// is a window far under a second, a rung's backlog reaches them before its
/// first completion, and a publish cell would overflow its subscribed queue.
/// Every cell that holds a backlog stops at 1 KiB.
const EMULATOR_MAX_BACKLOG_PAYLOAD: usize = 1024;

/// Outer publish chunk size — the SNS publisher internally re-chunks to the
/// 10-entry SNS batch limit. 500 matched the original harness's outer batch
/// size; smaller values reduce peak memory.
const SQS_PUBLISH_CHUNK: usize = 500;

#[tokio::main]
async fn main() {
    harness::spawn_ctrlc_watcher();
    let emulator = AwsEmulator::start().await;
    let endpoint = emulator.endpoint_url().to_string();
    let _container = harness::ContainerGuard::new(emulator.into_container());

    let purge_endpoint = endpoint.clone();
    let purge: harness::PurgeFn = Box::new(move |topology| {
        let endpoint = purge_endpoint.clone();
        Box::pin(async move {
            // `purge_queue` drains without deleting — avoids SQS's "wait 60 s
            // before recreating a queue with the same name" rule that breaks
            // the next scenario's topology declare.
            //
            // The physical names are derived from the topology handed in
            // (`src/backends/sns/topology.rs` naming): a sequenced topology
            // owns `.fifo` shard queues and a `.fifo` DLQ, an unsequenced one
            // the plain queue and DLQ.
            let mut names: Vec<String> = Vec::new();
            match topology.sequencing() {
                Some(seq) => {
                    for shard in 0..seq.routing_shards() {
                        names.push(format!("{}-seq-{shard}.fifo", topology.queue()));
                    }
                    if let Some(dlq) = topology.dlq() {
                        names.push(format!("{dlq}.fifo"));
                    }
                }
                None => {
                    names.push(topology.queue().to_string());
                    if let Some(dlq) = topology.dlq() {
                        names.push(dlq.to_string());
                    }
                }
            }

            let aws_cfg = aws_config::from_env()
                .region(aws_config::Region::new("us-east-1"))
                .endpoint_url(&endpoint)
                .load()
                .await;
            let sqs = aws_sdk_sqs::Client::new(&aws_cfg);
            for name in &names {
                let url = match sqs.get_queue_url().queue_name(name).send().await {
                    Ok(out) => match out.queue_url() {
                        Some(u) => u.to_string(),
                        None => continue,
                    },
                    Err(e) => {
                        let svc = e.into_service_error();
                        // Only a queue that does not exist yet is safely
                        // "nothing to purge" — any other lookup failure would
                        // silently skip a queue that still holds messages.
                        if svc.is_queue_does_not_exist() {
                            continue;
                        }
                        return Err(format!("lookup {name}: {svc}"));
                    }
                };
                match sqs.purge_queue().queue_url(&url).send().await {
                    // A purge is asynchronous — SQS may keep deleting for up
                    // to 60 s. Verify emptiness instead of trusting the
                    // accepted request. (On real AWS, messages published
                    // within that window may also be deleted; this harness
                    // runs against the emulator, where verified-empty is a
                    // settled state.)
                    Ok(_) => await_queue_empty(&sqs, &url, name).await?,
                    Err(e) => {
                        let svc = e.into_service_error();
                        if !svc.is_purge_queue_in_progress() {
                            return Err(format!("purge {name}: {svc}"));
                        }
                        // One purge per queue per 60 s; a rate-limited purge
                        // proves nothing about messages published since the
                        // accepted one. Drain the remainder by hand.
                        drain_queue(&sqs, &url, name).await?;
                    }
                }
            }
            Ok(())
        })
    });

    // The fill phase watches the DLQ itself fill rather than trust its
    // handler-invocation count: a dead letter the DLQ refused puts the
    // message back on the queue, and its handler runs again.
    let depth_endpoint = endpoint.clone();
    let dlq_depth: harness::DlqDepthFn = Box::new(move || {
        let endpoint = depth_endpoint.clone();
        Box::pin(async move {
            let dlq = StressTestTopic::topology()
                .dlq()
                .ok_or_else(|| "stress topology has no DLQ".to_string())?;
            let aws_cfg = aws_config::from_env()
                .region(aws_config::Region::new("us-east-1"))
                .endpoint_url(&endpoint)
                .load()
                .await;
            let sqs = aws_sdk_sqs::Client::new(&aws_cfg);
            let url = sqs
                .get_queue_url()
                .queue_name(dlq)
                .send()
                .await
                .map_err(|e| format!("lookup {dlq}: {}", e.into_service_error()))?
                .queue_url()
                .ok_or_else(|| format!("{dlq} has no URL"))?
                .to_string();
            let attrs = sqs
                .get_queue_attributes()
                .queue_url(&url)
                .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
                .send()
                .await
                .map_err(|e| format!("attributes {dlq}: {}", e.into_service_error()))?;
            attrs
                .attributes()
                .and_then(|a| a.get(&QueueAttributeName::ApproximateNumberOfMessages))
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| format!("{dlq} reported no ApproximateNumberOfMessages"))
        })
    });

    let dlq_drain: DlqDrainFn<Sqs> = Box::new(|client, handler, _stop| {
        // This backend's `run_dlq` exits when the teardown closes the client;
        // the stop token is for backends without that path (see `DlqDrainFn`).
        Box::pin(async move {
            let consumer: SqsConsumer = <Sqs as Backend>::make_consumer(&client);
            consumer
                .run_dlq::<StressTestTopic, _>(handler, ())
                .await
                .map_err(|e| format!("run_dlq: {e}"))
        })
    });

    // The harness invokes it once per scenario consumer; every invocation
    // long-polls the same queue with its own `ReceiveMessage` loop, so N
    // invocations split one corpus like N supervisor pollers. That needs no
    // topology adjustment — where Kafka has to be declared with a partition
    // per consumer before a second member can be assigned any work, an SQS
    // queue hands each message to whichever receiver asked for it, which is
    // the same property that lets this backend use the supervisor path at all
    // rather than a coordinated group.
    let batch_consume: BatchConsumeFn<Sqs> = Box::new(|client, handler, opts, stop| {
        Box::pin(async move {
            Broker::<Sqs>::from_client(client)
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

    let hcfg = fit_to_the_emulator(declare_capability_holes(HarnessConfig::<Sqs>::new("sqs")))
        .with_prefetch_cap(SQS_PREFETCH_CAP)
        .with_batch_size_cap(SQS_BATCH_SIZE_CAP)
        .with_publish_chunk_size(SQS_PUBLISH_CHUNK)
        .with_purge(purge)
        .with_broker(
            "AWS SQS (AWS Emulator)",
            AWS_EMULATOR_VERSION,
            "docker aws-emulator",
        )
        // The decisive flag: these numbers measure the emulator, not AWS, so
        // they must never be published as an absolute SQS throughput claim.
        // Enforcing it here rather than in prose is the point.
        .not_representative()
        .with_dlq_drain(dlq_drain)
        .with_dlq_depth(dlq_depth)
        .with_batch_consume(batch_consume);

    run_supervisor_scenarios(
        hcfg,
        move || {
            let endpoint = endpoint.clone();
            let cfg = SnsConfig {
                region: Some("us-east-1".into()),
                endpoint_url: Some(endpoint),
            };
            async move {
                harness::connect_with_retries("SNS/SQS", 10, Duration::from_secs(1), || {
                    let cfg = cfg.clone();
                    async move {
                        // `connect` only builds SDK clients and never touches
                        // the emulator, so the retry has nothing to retry on
                        // unless the endpoint is actually asked something.
                        let client = <Sqs as Backend>::connect(cfg)
                            .await
                            .map_err(|e| e.to_string())?;
                        <Sqs as Backend>::ping(&client, Duration::from_secs(5))
                            .await
                            .map_err(|e| format!("ping: {e}"))?;
                        Ok(client)
                    }
                })
                .await
            }
        },
        |prefetch, concurrent| {
            ConsumerOptions::<Sqs>::new()
                .with_prefetch_count(prefetch)
                .with_concurrent_processing(concurrent)
        },
    )
    .await;
}

/// What this backend cannot run, as `unsupported[]` records it, and the
/// results schema's `supervisor` spelling of its plain `run` measurement.
///
/// `consume_fifo` is deliberately absent: SQS does implement `run_fifo`, and
/// listing it here would misreport a measured capability as a missing one.
fn declare_capability_holes(hcfg: HarnessConfig<Sqs>) -> HarnessConfig<Sqs> {
    hcfg.with_supervisor_spelling()
        .unsupported(
            Flow::ConsumerGroup,
            "SQS does not implement HasCoordinatedGroups — it has no broker-side group \
             coordinator, so shove uses ConsumerSupervisor (N independent pollers) instead",
        )
        .unsupported(
            Flow::Broadcast,
            "SQS does not implement HasBroadcast — per-process fan-out needs a real queue plus \
             an SNS subscription whose lifecycle shove does not manage, and a leaked queue \
             costs money forever",
        )
}

/// Keep every cell inside what one emulated queue holds: past it the emulator
/// refuses sends or silently drops deliveries, and a cell sized past it would
/// measure lost messages.
fn fit_to_the_emulator(hcfg: HarnessConfig<Sqs>) -> HarnessConfig<Sqs> {
    hcfg.with_queue_limits(EMULATOR_QUEUE_MESSAGES, EMULATOR_QUEUE_BYTES)
        .without_backlog_cells_above(
            EMULATOR_MAX_BACKLOG_PAYLOAD,
            "the AWS Emulator holds about 8 MiB per queue, so about 115 messages of 64 KiB \
             fit, too few to time a drain, hold a rung's backlog or take a publish run",
        )
}

/// Map the scenario's batch knobs onto shove's [`BatchConsumerOptions`].
///
/// Named (rather than inlined in the closure) so a test can prove the CLI
/// values end up inside `BatchConsumerOptions` instead of being parsed and
/// dropped. Everything except the two mapped fields stays at shove's
/// defaults — the scenario's knobs are handed to the primitive, never
/// re-derived here.
///
/// Byte-identical to the other five backends' mapping, including on this
/// backend's one hard limit: [`SQS_BATCH_SIZE_CAP`] is applied by the harness
/// when it builds the scenario, so what arrives here is already an accepted
/// size and the row already records it. Re-clamping here would be the second
/// source of truth that arrangement exists to avoid.
fn batch_consumer_options(opts: harness::BatchOptions) -> BatchConsumerOptions<Sqs> {
    BatchConsumerOptions::new()
        .with_max_batch_size(opts.max_batch_size.get())
        .with_max_batch_age(Duration::from_millis(opts.max_batch_age_ms.get()))
}

/// Poll a queue until it reads empty across visible, in-flight, and delayed
/// counts — twice in a row, because each attribute is only approximate and a
/// single zero can be a short-poll artifact rather than a settled state.
async fn await_queue_empty(sqs: &aws_sdk_sqs::Client, url: &str, name: &str) -> Result<(), String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(65);
    let mut empty_reads = 0u32;
    loop {
        let attrs = sqs
            .get_queue_attributes()
            .queue_url(url)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
            .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesDelayed)
            .send()
            .await
            .map_err(|e| format!("attributes {name}: {}", e.into_service_error()))?;
        let attrs = attrs
            .attributes()
            .ok_or_else(|| format!("{name} reported no attributes"))?;
        let mut depth = 0u64;
        for key in [
            QueueAttributeName::ApproximateNumberOfMessages,
            QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
            QueueAttributeName::ApproximateNumberOfMessagesDelayed,
        ] {
            depth = depth.saturating_add(
                attrs
                    .get(&key)
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(|| format!("{name} reported no {key}"))?,
            );
        }
        if depth == 0 {
            empty_reads += 1;
            if empty_reads >= 2 {
                return Ok(());
            }
        } else {
            empty_reads = 0;
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "purge {name}: still holds {depth} messages after 65s"
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

/// Drain a queue by receive/delete — the fallback when `purge_queue` is
/// rate-limited (one purge per queue per 60 s) between back-to-back
/// scenarios. Long-polls so a short-poll's false empty cannot end the drain
/// early, then hands the settled-empty decision to [`await_queue_empty`].
async fn drain_queue(sqs: &aws_sdk_sqs::Client, url: &str, name: &str) -> Result<(), String> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        if std::time::Instant::now() >= deadline {
            return Err(format!("drain {name}: queue still not empty after 60s"));
        }
        let received = sqs
            .receive_message()
            .queue_url(url)
            .max_number_of_messages(10)
            .wait_time_seconds(1)
            .send()
            .await
            .map_err(|e| format!("drain {name}: receive: {}", e.into_service_error()))?;
        let messages = received.messages.unwrap_or_default();
        if messages.is_empty() {
            break;
        }
        for msg in &messages {
            if let Some(handle) = msg.receipt_handle() {
                sqs.delete_message()
                    .queue_url(url)
                    .receipt_handle(handle)
                    .send()
                    .await
                    .map_err(|e| format!("drain {name}: delete: {}", e.into_service_error()))?;
            }
        }
    }
    await_queue_empty(sqs, url, name).await
}

// Example targets default to `test = false`, so this module only runs via
// tests/bench_harness_sqs.rs, which pulls this file into a real test target.
#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use super::*;

    #[test]
    fn sqs_declares_group_and_broadcast_and_spells_its_parallel_flow_supervisor() {
        let hcfg = declare_capability_holes(HarnessConfig::<Sqs>::new("sqs"));
        let declared: Vec<&str> = hcfg.unsupported.iter().map(|u| u.flow.as_str()).collect();
        assert_eq!(declared, ["consumer_group", "broadcast"]);
        assert_eq!(hcfg.parallel_flow, Flow::Supervisor);
        assert!(hcfg.drainless.is_none());
    }

    #[test]
    fn the_pinned_drain_corpora_fit_the_emulators_queue() {
        // scripts/bench.sh's SQS deviation: 7 000 messages, byte-capped at
        // 7 000 KiB. Both drained payloads must fit, and 64 KiB is skipped.
        let hcfg = fit_to_the_emulator(HarnessConfig::<Sqs>::new("sqs"));
        let limits = hcfg.queue_limits.expect("limits set");
        for payload in [64, 1024] {
            let corpus = harness::DrainPlan::capped_corpus(7_000, 7_000 * 1024, payload);
            assert!(
                corpus <= limits.capacity(payload),
                "{payload} B: {corpus} > {}",
                limits.capacity(payload)
            );
            assert!(corpus >= 7_000, "{payload} B drains {corpus}");
        }
        assert_eq!(hcfg.backlog_payload_limit.map(|(p, _)| p), Some(1024));
        // `SQS_FIFO_MESSAGES` per shard queue, at every payload FIFO runs.
        for payload in [64, 1024, 65536] {
            assert!(limits.capacity(payload) >= 100, "{payload} B");
        }
    }

    #[test]
    fn the_cli_batch_knobs_reach_batch_consumer_options() {
        // The end of the knob's journey: CLI → `Scenario.batch_options` →
        // `BatchConsumeFn` (both proven in the harness tests) → here, into the
        // `BatchConsumerOptions` handed to the generic batch consumer. Read
        // back through shove's getters, not inferred from the builder calls.
        //
        // Sized at the SQS cap rather than the other backends' 50: the
        // harness has already clamped by the time it calls this, so a size
        // above 10 is a value this function is never handed on this backend.
        let opts = harness::BatchOptions {
            max_batch_size: SQS_BATCH_SIZE_CAP,
            max_batch_age_ms: NonZeroU64::new(125).expect("non-zero"),
        };
        let mapped = batch_consumer_options(opts);
        assert_eq!(mapped.max_batch_size(), SQS_BATCH_SIZE_CAP.get());
        assert_eq!(mapped.max_batch_age(), Duration::from_millis(125));
    }

    #[test]
    fn the_sqs_cap_bites_an_unflagged_run() {
        // The cap is not a defensive nicety for an operator who passes an
        // absurd `--batch-max-size`: shove's cross-backend default already
        // exceeds it, so *every* SQS batch run is clamped and the row that
        // records 10 is the normal case, not the exception. Were the default
        // ever lowered to 10 or below, this fails and the comments above —
        // which tell a reader an unflagged run is clamped — would need
        // rewriting rather than quietly going stale.
        assert!(
            shove::DEFAULT_KAFKA_MAX_BATCH_SIZE > SQS_BATCH_SIZE_CAP.get(),
            "shove's default batch size {} no longer exceeds the SQS cap {}",
            shove::DEFAULT_KAFKA_MAX_BATCH_SIZE,
            SQS_BATCH_SIZE_CAP.get(),
        );
        // And the clamp the harness applies lands exactly on the cap, not
        // merely somewhere below the default.
        let clamped = NonZeroUsize::new(shove::DEFAULT_KAFKA_MAX_BATCH_SIZE)
            .expect("shove's default batch size is non-zero")
            .min(SQS_BATCH_SIZE_CAP);
        assert_eq!(clamped, SQS_BATCH_SIZE_CAP);
    }
}
