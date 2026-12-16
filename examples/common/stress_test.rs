//! Shared stress-benchmark harness for all shove backends.
//!
//! Each backend's `stress.rs` is a thin wrapper that constructs a
//! `Broker<B>` and calls either [`run_all_scenarios`] (coordinated-group
//! backends: InMemory, Kafka, NATS, RabbitMQ, Redis) or
//! [`run_supervisor_scenarios`] (the backends without coordinated groups:
//! SQS and NatsCore).
//!
//! # Dimensions
//!
//! A scenario is `(flow, payload, tier, handler, consumers)`. The full
//! cross-product is thousands of scenarios and many hours, so the defaults are
//! deliberately narrow — `--flow consumer-group --payload 64` reproduces
//! exactly what this harness measured before flows and payloads existed — and
//! the sweeps are opt-in.
//!
//! A sampled core matrix, which is what `benches/results/bench-results.json`
//! is generated from. It is pinned in `scripts/bench.sh`, one backend per
//! invocation (runbook: `benches/README.md`):
//!
//! ```text
//! scripts/bench.sh inmemory
//! ```
//!
//! `--results-file` merges into an existing file by backend key, so running
//! the six backend binaries in sequence against the same path accumulates one
//! cross-backend document. It never writes to stdout: `--output table|json`
//! keeps its own contract untouched.
//!
//! Broadcast fans every published message out to *every* subscriber, so its
//! processed total is `messages × consumers` rather than `messages`. Prefer
//! small `--consumers` values there.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Once, OnceLock};
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use shove::{
    Broker,
    ConsumerGroupConfig,
    ConsumerOptions,
    backend::{
        Backend,
        capability::{HasBroadcast, HasCoordinatedGroups},
    },
    handler::{BatchMessageHandler, MessageHandler},
    metadata::{DeadMessageMetadata, MessageMetadata},
    outcome::Outcome,
    // `SequencedTopic` is unused by name but must be in scope: the
    // `define_sequenced_topic!` expansion resolves `Self::sequence_key`
    // through it.
    topic::{SequencedTopic as _, Topic},
    topology::{QueueTopology, SequenceFailure, TopologyBuilder},
};
use testcontainers::{ContainerAsync, Image};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// Schema version of the emitted results document. Bumped only on a removal
/// or a semantic change of an existing field; a field a consumer can ignore
/// and still read the document correctly does not bump it.
///
/// v2 added `handler_cost` to every result row. It is additive in shape but
/// not ignorable: it says whether `throughput_msg_per_sec` measures shove or a
/// simulated sleep amortised over a batch, so a consumer that skips it
/// misreads a field it already reads. A v1 row cannot be given the marker
/// after the fact either — the run that produced it is over — so the version
/// is what makes the mismatch a loud refusal in [`merge_results_file`] rather
/// than a silent gap in a merged document.
///
/// v3 added `max_batch_size` / `max_batch_age_ms` to every `consume_batch`
/// row (and to no other flow's rows), for the same non-ignorable reason: the
/// knobs became configurable, so without them a 50-message-batch row and a
/// 500-message-batch row are byte-identical, and a v2 batch row cannot be
/// stamped after the fact — nothing records what its run used.
///
/// v4 added `setup_secs` and, with it, changed what `duration_secs` means on
/// every consume row: it is now the drain alone, because the drivers hold a
/// readiness barrier before starting the clock. A v3 `duration_secs` on those
/// rows included the consumer group's join latency — a fixed cost that on the
/// `zero`/`fast` cells was the whole number — so the two versions' values are
/// not comparable and must not be charted on one axis. The same change
/// narrowed `handler_cost`: `framework` now additionally asserts that the
/// window was a drain, and rows that fail that gained the new `setup_bound`
/// value. Both are reasons a v3 reader cannot simply ignore the new field.
///
/// v5 added the optional `load` account to the consume rows that ran under
/// `--load-rates`: a paced producer offered a fixed rate for a fixed window
/// while the consumers ran, and the row records what the producer reached,
/// the lag at the window's end and the two verdicts derived from them
/// (`producer_bound`, `sustained`). On those rows `throughput_msg_per_sec`
/// is the rate the consumers *processed during the window* and `messages` is
/// what the producer actually published — neither is the corpus size a v4
/// reader would assume, and a v4 consume row's throughput was bounded by a
/// single sequential publisher racing the drain, so the two are not
/// comparable on one axis.
///
/// v6 made the measurement method explicit and replaced the live-publish
/// corpus path on the offered-load flows with a **drain**: the corpus is
/// published before any consumer starts, and the row's rate is what the
/// consumers processed from the readiness barrier until nine tenths of the
/// corpus had been consumed, with no producer in the window. Every row and
/// every `failures[]` entry of those flows carries `method` (`drain` or
/// `offered_load`), and a drain row carries the `drain` account. A v5 consume
/// row without a `load` account was a live-publish corpus whose rate one
/// sequential publisher bounded; a v6 row without one is a drain. Nothing on
/// a v5 row says which method produced it, so the two are not merged.
///
/// v7 gave **`dlq_drain`** a readiness barrier, the one flow that could hold
/// one and did not. Its measured phase has no publish path — a message
/// published there lands in the main queue, not the DLQ — so the probe is the
/// dead-letter backlog it is about to consume: the window opens on the first
/// dead-lettered message to reach the handler, and what the drain got through
/// before then leaves the numerator with it. On a v7 `dlq_drain` row
/// `duration_secs` is therefore the measured window alone and `setup_secs` is
/// the interval it excludes, where a v6 row carried `setup_secs: null` over a
/// window that *contained* that interval — and on the `zero`/`fast` cells the
/// interval was much of the number: Kafka reported 3.2 s at all three payload
/// sizes, which is its group-join constant rather than a drain of 5 000
/// messages. The two versions' `duration_secs` and `throughput_msg_per_sec`
/// are not comparable on one axis — the same reason v4 gave, and why a v6
/// document is refused in [`merge_results_file`] rather than merged into.
///
/// `dlq_drain` also entered [`framework_corpus_floor`] with its barrier,
/// because that floor asks [`Flow::holds_readiness_barrier`]. So a v7
/// `dlq_drain` row may record a larger `messages` than its tier would have
/// sized, which is a second reason not to plot it against a v6 one.
///
/// `consume_fifo` is unchanged and still carries `setup_secs: null` in a v7
/// document: it is the one consume flow that cannot hold a barrier at all,
/// for the reason [`Flow::holds_readiness_barrier`] gives.
pub const RESULTS_SCHEMA_VERSION: u32 = 7;

/// The closed set the optional per-row `comparability` field draws from — the
/// schema's **withholding** marker, mirrored by the chart generator.
///
/// It carries no version semantics and so appears in no paragraph above: it
/// is additive, optional, and only ever *withholds* a row from publication,
/// so a reader that does not know the field publishes exactly what it
/// published before. A document of any version this harness can read may
/// carry it. What it must never do is arrive misspelt and be ignored, which
/// is why [`validate_run`] refuses a value outside this set rather than
/// dropping it.
pub const COMPARABILITY_KINDS: &[&str] = &[COMPARABILITY_HOST_CLOCK_FLOOR];

/// The row's rate is bounded by the measuring host's CPU clock rather than by
/// the backend: a single-threaded consumer that spends most of each cycle
/// waiting on the broker never sustains the utilisation that keeps the host's
/// cores clocked up, and every phase of its loop — client-side decode
/// included — runs at the reduced clock. Such a row is a **floor** for its
/// flow, is comparable with nothing (not another backend, another version, or
/// the same cell at more consumers), and rises under unrelated load on the
/// same host. The measurements establishing it are under *A lone consumer on
/// the macOS host clocks down* in `benches/README.md`.
pub const COMPARABILITY_HOST_CLOCK_FLOOR: &str = "host_clock_floor";

/// The closed vocabulary a [`DOCUMENT_CONTRACTS`] expansion is written in —
/// the ways a document may depart from the field contract its
/// [`RESULTS_SCHEMA_VERSION`] names, stated **in the artifact rather than in
/// prose**.
///
/// Closed and checked in both directions by [`validate_document_contract`]: a
/// member outside this set is refused, so is a duplicate, so is a deviation
/// the rows exhibit and the document does not declare, and so is one declared
/// with nothing in the rows that exhibits it. A departure can therefore
/// neither be misspelt into silence nor left behind once the document that
/// needed it is re-measured.
pub const SCHEMA_DEVIATIONS: &[&str] = &[DEVIATION_NULLABLE_SCALING_EFFICIENCY];

/// Every document contract this harness knows, newest last: the version, and
/// the exact [`SCHEMA_DEVIATIONS`] set it names.
///
/// This exists because the two jobs a version number is normally asked to do
/// come apart on a hand-annotated document. `schema_version` is a *producer
/// interlock* here: [`merge_results_file`] refuses a document whose version is
/// not this binary's, which is what keeps runs measured under one contract
/// from merging into runs measured under another. A document that also
/// deviates from its version's *field* contract — because a cell was withheld
/// by hand after the run, so the derivations off its baseline are nulled —
/// cannot say so by moving the version, since moving it trips that
/// interlock: the merge would refuse every later refresh of the document.
///
/// So it carries a second, independently versioned declaration instead, and
/// the two answer the two different questions: `schema_version` says which
/// contract the rows were **produced** under, `document_contract.version` says
/// which contract these bytes actually **conform to**. A document that
/// conforms to its `schema_version`'s field contract carries no
/// `document_contract` key at all.
///
/// Being a version rather than a bare list is what lets a reader refuse: an
/// unrecognised contract is a refusal at the declaration — the harness raises
/// it in [`refused_results_file_version`] before the sweep and again in
/// [`merge_results_file`] before a row is read — where an unordered list of
/// departure names only ever offers a reader names it may happen not to
/// recognise. It still gates no merge *by itself*: what the merge refuses is
/// the mismatch between version, expansion and rows.
///
/// **A departure's name is its identity, so no two versions may name the same
/// set.** The producer never carries an input document's declaration forward;
/// [`document_contract_for`] re-derives it from the departures the merged rows
/// exhibit, which is what keeps a declaration from outliving the rows it
/// describes. That derivation can only be unambiguous if the set determines
/// the version, so a contract that changes what a departure *means*, or how it
/// is *represented*, arrives as a new [`SCHEMA_DEVIATIONS`] name rather than as
/// a second version over the same vocabulary — and then old readers refuse it
/// twice over, at the contract version and at the name. Two entries naming one
/// set are refused by [`contract_naming`] rather than resolved by table order.
pub const DOCUMENT_CONTRACTS: &[(u32, &[&str])] = &[(1, &[DEVIATION_NULLABLE_SCALING_EFFICIENCY])];

/// One or more `results[]` rows carry `scaling_efficiency: null`, where the
/// declared version's contract types that field as a plain `f64`.
///
/// A `null` means the family's one-consumer baseline is in
/// [`BackendRun::withheld`], so the quotient is disclaimed; it never means
/// zero, and it is never a number that went missing. A reader built against
/// the `f64` contract refuses such a document at the field — that refusal is
/// the point of nulling rather than omitting — and this declaration is what
/// names the field it will refuse on, since the version it cleared on the way
/// in could not.
pub const DEVIATION_NULLABLE_SCALING_EFFICIENCY: &str = "nullable_scaling_efficiency";

/// Default `--load-window-secs`: long enough for a rate, short enough that a
/// six-rung ladder over a full consumer sweep finishes in an hour per backend.
pub const DEFAULT_LOAD_WINDOW_SECS: u64 = 10;
/// Default `--load-producers`: enough paced tasks that a rate one sequential
/// publisher cannot reach is still offered, without turning the producer into
/// the scenario's own load.
pub const DEFAULT_LOAD_PRODUCERS: u16 = 4;

/// Default `--drain-max-bytes`: the most a drain cell's corpus may occupy,
/// as `corpus × payload_bytes`, when the flag is not given. 2 GiB keeps a
/// 64 KiB corpus to a few tens of thousands of messages, which the in-process
/// backend holds resident and Kafka writes to disk before every cell.
pub const DEFAULT_DRAIN_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Default `--load-backlog-max-bytes`: the most backlog (`lag × payload_bytes`)
/// an offered-load rung may build before its producers are stopped. Lower
/// than the drain cap on purpose: a drain corpus sits on an idle broker before
/// the consumers start, while a rung's backlog piles onto a broker that is
/// also serving the consumers and still reclaiming the previous cell — Redis
/// stopped answering under a 3.2 GB backlog on 2026-09-08 having drained a
/// 3.2 GB corpus minutes earlier. A rung a gigabyte behind is unsustained by
/// any definition, so nothing that passes is changed by stopping there.
pub const DEFAULT_LOAD_BACKLOG_MAX_BYTES: u64 = 1024 * 1024 * 1024;
// The backlog cap protects a busier broker than the drain cap does, so it
// must never default above it.
const _: () = assert!(DEFAULT_LOAD_BACKLOG_MAX_BYTES < DEFAULT_DRAIN_MAX_BYTES);
/// The share of a drain's corpus left out of the measured window at the end:
/// the window closes at `corpus − corpus / DRAIN_TAIL_DIVISOR` unique
/// completions. Partitions (or the shared queue) run dry at different
/// moments, so the last stretch of a drain runs with fewer active workers
/// than the row names, and a rate over it would understate the ceiling.
pub const DRAIN_TAIL_DIVISOR: u64 = 10;
/// A drain whose readiness barrier passed with at least
/// `corpus / DRAIN_MAX_START_DIVISOR` unique completions already done is not
/// measured: most of the corpus was consumed while the group was still
/// assembling, and the remaining slice is not the steady state the row
/// claims. The remedy is a larger `--drain-messages`.
pub const DRAIN_MAX_START_DIVISOR: u64 = 2;
/// Relative tolerance on a row's rates against the counts and window they
/// are derived from — `throughput_msg_per_sec` on every drain and rung row,
/// `achieved_publish_msg_per_sec` on a rung. The harness writes the exact
/// quotient and the document's decimal text round-trips an `f64` exactly, so
/// this is floating-point slack, not room for a claim to drift from its
/// observations.
pub const RATE_TOLERANCE: f64 = 1e-9;

/// The payload sizes that may appear in `payload_bytes`: 64 B, 1 KiB, 64 KiB.
pub const PAYLOAD_SIZES: [usize; 3] = [64, 1024, 65536];

/// Routing shards for the sequenced topic. Also the modulus for the sequence
/// key, so message ids spread evenly across shards.
const SEQ_SHARDS: u16 = 8;

/// Message id reserved for readiness sentinels. Corpus ids count up from
/// zero, so no measured message can carry it.
///
/// One id and not a band, because a band would only be wanted by a *sequenced*
/// barrier — one id per routing key — and the sequenced flow holds no barrier.
/// See [`Flow::holds_readiness_barrier`] for why it cannot.
const SENTINEL_ID: u64 = u64::MAX;

// ── CLI ─────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(name = "stress", about = "Stress benchmarks for shove")]
pub struct Cli {
    /// Which tier(s) to run.
    #[arg(long, default_value = "all")]
    pub tier: TierArg,

    /// Which handler profile(s) to run.
    #[arg(long, default_value = "all")]
    pub handler: HandlerArg,

    /// Output format for the final report.
    #[arg(long, default_value = "table")]
    pub output: OutputFormat,

    /// Enable concurrent message processing within each consumer.
    #[arg(long)]
    pub concurrent: bool,

    /// Override prefetch count (default: computed from messages/consumers, clamped per-backend).
    #[arg(long)]
    pub prefetch: Option<u16>,

    /// Which flow(s) to run: `all`, or a comma-separated list of
    /// `publish-single`, `publish-batch`, `consume-parallel`, `consume-fifo`,
    /// `consume-batch`, `consumer-group`, `supervisor`, `broadcast`,
    /// `dlq-drain`.
    ///
    /// When omitted, each entry point selects what this harness measured
    /// before flows were a dimension: `consumer-group` on coordinated-group
    /// backends, `supervisor` on SQS. A single hard default of
    /// `consumer-group` would be filtered out as unsupported on the
    /// supervisor path and the unchanged SQS invocation would run nothing.
    #[arg(long)]
    pub flow: Option<FlowArg>,

    /// Payload size(s) in bytes: `all`, or a comma-separated subset of
    /// `64`, `1024`, `65536`.
    #[arg(long, default_value = "64")]
    pub payload: PayloadArg,

    /// Override the tier's consumer counts, e.g. `--consumers 1,8,32`.
    /// This is the sampling lever for the published core matrix.
    #[arg(long)]
    pub consumers: Option<ConsumersArg>,

    /// Override `max_batch_size` for the `consume-batch` flow (default 500,
    /// shove's own default). Only meaningful when that flow runs; an
    /// invocation where it cannot is refused rather than silently measuring
    /// the default.
    #[arg(long)]
    pub batch_max_size: Option<NonZeroUsize>,

    /// Override `max_batch_age` in milliseconds for the `consume-batch` flow
    /// (default 250, shove's own default). Same reachability rule as
    /// `--batch-max-size`. Capped at parse time by [`MAX_BATCH_AGE_MS`] so a
    /// units mistake cannot reach a `Scenario`.
    #[arg(long, value_parser = parse_batch_age_ms)]
    pub batch_max_age_ms: Option<NonZeroU64>,

    /// Also write the versioned results document to this path, merging into
    /// any existing file by backend key. Never written to stdout.
    #[arg(long)]
    pub results_file: Option<String>,

    /// Human-readable hardware label for the results provenance block
    /// (default: derived from the host).
    #[arg(long)]
    pub hardware_label: Option<String>,

    /// Offered-load ladder for the consume flows (`consumer-group`,
    /// `consume-parallel`, `consume-batch`, `supervisor`): a comma-separated
    /// list of publish rates in messages per second, e.g.
    /// `5000,25000,100000`. Each rate becomes its own scenario: a paced
    /// producer publishes at that rate for `--load-window-secs` while the
    /// consumers run alongside it, and the row records whether they kept up
    /// (`load.sustained`) and whether the producer itself reached the rate
    /// (`load.producer_bound`). Rungs run in ascending order and a cell's
    /// ladder stops climbing at the first rung that was not sustained. The
    /// rungs are the latency measurement; the throughput ceiling is the
    /// drain every cell runs first (see `--drain-messages`), which this flag
    /// adds to rather than replaces.
    #[arg(long)]
    pub load_rates: Option<RatesArg>,

    /// Seconds each offered-load rung publishes for (default 10). Only
    /// meaningful with `--load-rates`; refused without it.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    pub load_window_secs: Option<u64>,

    /// Producer tasks (default 4): paced tasks sharing each rung's rate, and
    /// the tasks a drain's corpus is published over. More tasks let the
    /// producer offer a rate one sequential publisher cannot, and fill a
    /// corpus faster. Refused where no consume flow is selected.
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..))]
    pub load_producers: Option<u16>,

    /// Corpus size for the drain scenario of each consume-flow cell
    /// (`consumer-group`, `consume-parallel`, `consume-batch`,
    /// `supervisor`). The corpus is published before any consumer starts,
    /// and the row's rate is what the consumers processed from the readiness
    /// barrier until nine tenths of it had been consumed. Without this flag
    /// those flows still run a drain, sized by the tier; the flag only makes
    /// the corpus large enough for the window to be a rate. Capped by
    /// `--drain-max-bytes`.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    pub drain_messages: Option<u64>,

    /// Corpus per FIFO worker for the `consume-fifo` cell, in place of the
    /// tier's per-consumer count and in the same unit: the cell's corpus is
    /// this value times the workers the backend reports for FIFO (one per
    /// shard on most backends, one in total on Kafka), exactly as the tier's
    /// count is. FIFO holds no barrier and takes no drain, so this is the
    /// only knob that sizes it; every other flow keeps the tier's count. It
    /// exists for a backend whose FIFO path is slow enough that the tier's
    /// corpus stops being a cell and becomes a day (SQS on an emulator). The
    /// row records the corpus it ran in `messages`.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    pub fifo_messages: Option<u64>,

    /// Cap on a drain corpus in bytes (`corpus × payload_bytes`), default
    /// 2 GiB. A cell whose cap admits no message at its payload is refused
    /// rather than clamped. Only meaningful with `--drain-messages`; refused
    /// without it.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    pub drain_max_bytes: Option<u64>,

    /// Cap on an offered-load rung's backlog in bytes (`lag × payload_bytes`),
    /// default 1 GiB. Past it the rung's producers stop and the rung is
    /// recorded as not sustained with the window it actually ran; the ladder
    /// skips the rungs above. Lower than the drain cap because the backlog
    /// piles onto a broker that is also serving the consumers.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    pub load_backlog_max_bytes: Option<u64>,
}

#[derive(Clone, ValueEnum)]
pub enum HandlerArg {
    Zero,
    Fast,
    Slow,
    Heavy,
    All,
}

#[derive(Clone, ValueEnum)]
pub enum TierArg {
    Moderate,
    High,
    Extreme,
    All,
}

#[derive(Clone, ValueEnum)]
pub enum OutputFormat {
    Table,
    Json,
}

/// Parsed `--flow`. Kept as an explicit list rather than a `ValueEnum` so
/// `all` and a comma-separated subset can share one flag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowArg(pub Vec<Flow>);

impl FromStr for FlowArg {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("all") {
            return Ok(FlowArg(Flow::ALL.to_vec()));
        }
        let mut flows = Vec::new();
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let flow = Flow::from_cli(part).ok_or_else(|| {
                format!(
                    "unknown flow '{part}'; expected `all` or one of: {}",
                    flow_list(&Flow::ALL)
                )
            })?;
            if !flows.contains(&flow) {
                flows.push(flow);
            }
        }
        if flows.is_empty() {
            return Err("no flows selected".to_string());
        }
        Ok(FlowArg(flows))
    }
}

/// Parsed `--payload`. Every value is validated against [`PAYLOAD_SIZES`] at
/// parse time, so an out-of-set size can never reach a `ScenarioResult`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PayloadArg(pub Vec<usize>);

impl FromStr for PayloadArg {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("all") {
            return Ok(PayloadArg(PAYLOAD_SIZES.to_vec()));
        }
        let mut sizes = Vec::new();
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let n: usize = part
                .parse()
                .map_err(|_| format!("payload '{part}' is not a number"))?;
            if !PAYLOAD_SIZES.contains(&n) {
                return Err(format!(
                    "payload {n} is not one of {PAYLOAD_SIZES:?}; the results schema pins \
                     `payload_bytes` to that set"
                ));
            }
            if !sizes.contains(&n) {
                sizes.push(n);
            }
        }
        if sizes.is_empty() {
            return Err("no payload sizes selected".to_string());
        }
        Ok(PayloadArg(sizes))
    }
}

/// Parsed `--consumers`, overriding the tier's built-in consumer counts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumersArg(pub Vec<u16>);

impl FromStr for ConsumersArg {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut counts = Vec::new();
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let n: u16 = part
                .parse()
                .map_err(|_| format!("consumer count '{part}' is not a number"))?;
            if n == 0 {
                return Err("consumer count must be at least 1".to_string());
            }
            if !counts.contains(&n) {
                counts.push(n);
            }
        }
        if counts.is_empty() {
            return Err("no consumer counts selected".to_string());
        }
        Ok(ConsumersArg(counts))
    }
}

/// The `--load-rates` ladder: positive rates in messages per second, sorted
/// ascending and de-duplicated so the ladder climbs monotonically — the
/// early-exit rule in the run loop depends on that order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RatesArg(pub Vec<u64>);

impl FromStr for RatesArg {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut rates = Vec::new();
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let rate: u64 = part.parse().map_err(|_| {
                format!("load rate '{part}' is not a number of messages per second")
            })?;
            if rate == 0 {
                return Err("a load rate of 0 publishes nothing".to_string());
            }
            rates.push(rate);
        }
        if rates.is_empty() {
            return Err("no load rates selected".to_string());
        }
        rates.sort_unstable();
        rates.dedup();
        Ok(RatesArg(rates))
    }
}

/// Parse `--batch-max-age-ms`: positive, and no larger than
/// [`MAX_BATCH_AGE_MS`]. A batch flushes on age when the corpus is smaller
/// than the batch size, so an unbounded age would let a units mistake
/// (`120000000` intending 120 s) make every batch scenario wait ~33 hours per
/// flush. Checked at parse time like `ConsumersArg` and `PayloadArg`, so an
/// illegal value can never reach a `Scenario`.
fn parse_batch_age_ms(s: &str) -> Result<NonZeroU64, String> {
    let n: NonZeroU64 = s
        .parse()
        .map_err(|_| format!("'{s}' is not a positive integer of milliseconds"))?;
    if n.get() > MAX_BATCH_AGE_MS {
        return Err(format!(
            "{n} ms exceeds the {MAX_BATCH_AGE_MS} ms cap on --batch-max-age-ms \
             (the value is in milliseconds)"
        ));
    }
    Ok(n)
}

// ── Flow & mode ─────────────────────────────────────────────────────────────

/// The closed set of benchmarked flows. The string forms are the results
/// schema's `flow` values and are consumed by `chartgen`, so they are a
/// contract — not a display detail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Flow {
    PublishSingle,
    PublishBatch,
    ConsumeParallel,
    ConsumeFifo,
    ConsumeBatch,
    ConsumerGroup,
    Supervisor,
    Broadcast,
    DlqDrain,
    Autoscaler,
}

impl Flow {
    /// Every variant, in schema-table order.
    pub const ALL: [Flow; 9] = [
        Flow::PublishSingle,
        Flow::PublishBatch,
        Flow::ConsumeParallel,
        Flow::ConsumeFifo,
        Flow::ConsumeBatch,
        Flow::ConsumerGroup,
        Flow::Supervisor,
        Flow::Broadcast,
        Flow::DlqDrain,
    ];

    /// The results-schema spelling. `chartgen` matches on these.
    pub fn as_str(&self) -> &'static str {
        match self {
            Flow::PublishSingle => "publish_single",
            Flow::PublishBatch => "publish_batch",
            Flow::ConsumeParallel => "consume_parallel",
            Flow::ConsumeFifo => "consume_fifo",
            Flow::ConsumeBatch => "consume_batch",
            Flow::ConsumerGroup => "consumer_group",
            Flow::Supervisor => "supervisor",
            Flow::Broadcast => "broadcast",
            Flow::DlqDrain => "dlq_drain",
            Flow::Autoscaler => "autoscaler",
        }
    }

    /// The `--flow` spelling: the schema name with `-` for `_`.
    pub fn as_cli(&self) -> &'static str {
        match self {
            Flow::PublishSingle => "publish-single",
            Flow::PublishBatch => "publish-batch",
            Flow::ConsumeParallel => "consume-parallel",
            Flow::ConsumeFifo => "consume-fifo",
            Flow::ConsumeBatch => "consume-batch",
            Flow::ConsumerGroup => "consumer-group",
            Flow::Supervisor => "supervisor",
            Flow::Broadcast => "broadcast",
            Flow::DlqDrain => "dlq-drain",
            Flow::Autoscaler => "autoscaler",
        }
    }

    fn from_cli(s: &str) -> Option<Flow> {
        Flow::ALL
            .iter()
            .copied()
            .find(|f| f.as_cli().eq_ignore_ascii_case(s))
    }

    /// How many workers actually share the message stream — the loop count
    /// the batch driver spawns, and the topology a row describes.
    ///
    /// Only the competing-consumer flows divide the work `consumers` ways.
    /// `run_dlq` is a single loop no matter how many consumers the scenario
    /// names, a broadcast subscriber receives the whole stream rather than a
    /// share of it, and the publish flows are one sequential loop.
    ///
    /// FIFO is capped at [`SEQ_SHARDS`]: the sequenced topology has that many
    /// shards, and consumers past the shard count cannot make independent
    /// progress.
    pub fn effective_workers(&self, consumers: u16) -> u16 {
        match self {
            Flow::ConsumerGroup | Flow::ConsumeParallel | Flow::ConsumeBatch | Flow::Supervisor => {
                consumers
            }
            Flow::ConsumeFifo => consumers.min(SEQ_SHARDS),
            Flow::DlqDrain
            | Flow::Broadcast
            | Flow::PublishSingle
            | Flow::PublishBatch
            | Flow::Autoscaler => 1,
        }
    }

    /// Whether this flow's driver holds a readiness barrier, and so can record
    /// a `setup_secs` separated from its drain at all.
    ///
    /// The three answers, and why each one is where it is:
    ///
    /// - **Yes** for the five barrier-holding drivers — `run_scenario_batch`,
    ///   `run_scenario_supervisor` (non-FIFO), `run_scenario_group` (non-FIFO),
    ///   `run_scenario_broadcast`, and `dlq_drain`. The first four wait until
    ///   every worker has handled a sentinel before taking `start`. The DLQ
    ///   drain has no publish path in its measured phase — a message published
    ///   there lands in the main queue, not the DLQ — so it uses the backlog it
    ///   is about to drain as its own probe instead: the window opens on the
    ///   first dead-lettered message to reach the handler, and what the drain
    ///   got through before then leaves the numerator with it.
    /// - **No** for `consume_fifo`, and the reason is the sequencing itself
    ///   rather than a missing probe. A barrier is only worth holding if the
    ///   window after it is a drain, and a drain prefills its corpus before any
    ///   consumer starts — so a sentinel published once the consumers are up is
    ///   delivered *behind* that corpus on its shard, and the barrier it feeds
    ///   would open only after the drain it was meant to bracket had finished.
    ///   The driver therefore publishes its corpus inside the measured window,
    ///   as it always has, and reports `setup_secs: None` so that window is
    ///   never mistaken for a consumer-only rate. See [`HandlerCost::of`].
    /// - **No** for the publish flows and the autoscaler, which construct no
    ///   consumer, so there is no worker for a barrier to wait on.
    ///
    /// [`HandlerCost::of`] consults this so that the `framework` marker's first
    /// guarantee is checked against the flow and not only against the recorded
    /// `Option`: a row whose flow can never separate its setup must not be able
    /// to claim it did by carrying a `setup_secs` value.
    pub fn holds_readiness_barrier(&self) -> bool {
        match self {
            Flow::ConsumeBatch
            | Flow::ConsumeParallel
            | Flow::ConsumerGroup
            | Flow::Supervisor
            | Flow::Broadcast
            | Flow::DlqDrain => true,
            Flow::ConsumeFifo | Flow::PublishSingle | Flow::PublishBatch | Flow::Autoscaler => {
                false
            }
        }
    }

    /// Whether the offered-load ladder (`--load-rates`) applies to this flow:
    /// the flows whose driver runs live consumers behind a readiness barrier
    /// while a producer publishes into them. Broadcast holds a barrier too but
    /// is excluded — every subscriber receives the whole stream, so one
    /// offered rate is `consumers` different consumed rates.
    pub fn takes_offered_load(&self) -> bool {
        matches!(
            self,
            Flow::ConsumerGroup | Flow::ConsumeParallel | Flow::ConsumeBatch | Flow::Supervisor
        )
    }

    /// The chart grouping key. Redundant with the flow for the consume flows
    /// by design — it is what chart family 3 (parallel vs sequenced) groups
    /// on, so `chartgen` never parses a flow name to place a bar.
    pub fn mode(&self) -> Mode {
        match self {
            Flow::ConsumeFifo => Mode::Fifo,
            Flow::ConsumeBatch | Flow::PublishBatch => Mode::Batch,
            _ => Mode::Parallel,
        }
    }
}

impl fmt::Display for Flow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Parallel,
    Fifo,
    Batch,
}

impl Mode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Mode::Parallel => "parallel",
            Mode::Fifo => "fifo",
            Mode::Batch => "batch",
        }
    }
}

/// What a row's throughput number is actually a measurement *of*.
///
/// The handler profiles sleep, and the batch handler sleeps once per batch
/// while the per-message handler sleeps once per message — the correct model
/// of a batching sink, but it means the two are not measuring the same thing
/// under `--handler slow|heavy`. Recording which kind of cell a row is keeps a
/// consumer of the results document from having to re-derive that from a flow
/// name and a prose handler label, and keeps a simulated sleep from being
/// charted as a shove throughput claim.
///
/// The string forms are the schema's `handler_cost` values, so they are a
/// contract in the same way [`Flow::as_str`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerCost {
    /// The simulated work is negligible **and** the row's measured window is a
    /// drain, so the number is shove's own cost. The only cells that are
    /// comparable across flows.
    ///
    /// Precisely what this marker guarantees, since a bare "negligible
    /// handler" is not enough and used to be all it meant:
    ///
    /// 1. The driver **separated** fixed setup cost from the drain — it held a
    ///    readiness barrier until every worker was assigned and polling, took
    ///    `start` after it, and recorded everything from the first worker being
    ///    spawned up to that point as `setup_secs`. A row whose `setup_secs` is
    ///    absent did not separate them, so its `duration_secs` may be mostly
    ///    coordination latency — and a row whose flow holds no barrier
    ///    ([`Flow::holds_readiness_barrier`]) cannot have separated them
    ///    whatever it recorded.
    /// 2. The drain it then timed ran for at least
    ///    [`MIN_FRAMEWORK_WINDOW_SECS`], so the number is a rate rather than a
    ///    stopwatch reading over a window too short to hold one.
    ///
    /// A `zero`/`fast` row failing either half is [`HandlerCost::SetupBound`],
    /// not this. It does **not** guarantee anything about the broker's own
    /// steady state beyond that barrier — a backend whose throughput keeps
    /// climbing past the first assigned poll is still measured from the first
    /// one.
    Framework,
    /// The simulated work is negligible, but the row cannot support the
    /// [`HandlerCost::Framework`] claim: either the driver never separated
    /// fixed setup cost from the drain, or the drain window was too short to
    /// be a rate. The number is some mixture of shove's cost and a one-off
    /// coordination cost, in an unknown ratio, and must not be charted as a
    /// shove throughput claim.
    ///
    /// This is the marker CAF-667's `zero`/`fast` concurrent consume rows
    /// should have carried: their windows were ~3.2 s at one consumer and
    /// ~6.5 s at four and sixteen, invariant across a 32× range of corpus
    /// size, while the drain inside them was as little as 0.05 s.
    SetupBound,
    /// A batch-mode flow with a sleeping handler: the sleep is paid once per
    /// batch, so throughput scales with the batch size rather than with
    /// anything shove does.
    HandlerAmortised,
    /// A non-batch flow with a sleeping handler: the sleep is paid once per
    /// message, so the number is dominated by the handler but not amortised.
    HandlerBound,
    /// A publish-only flow: no consumer is constructed, so no handler runs and
    /// the profile only selects the message count.
    NoHandler,
}

/// How a driver split the wall-clock it spent on a scenario: what it excluded
/// as fixed setup cost, and what remained as the drain it actually timed.
///
/// Carried into [`HandlerCost::of`] because whether a row measures shove is
/// not decidable from its flow and handler alone — it also depends on whether
/// the run separated the two and how much drain was left. Both fields are
/// recorded on the row, so the derivation stays re-checkable by
/// [`validate_run`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowSplit {
    /// Seconds from the first worker being spawned to the readiness barrier
    /// being satisfied — the fixed coordination cost **excluded** from
    /// `duration_secs`. `None` means this driver does not separate the two, so
    /// `duration_secs` may still contain it.
    pub setup_secs: Option<f64>,
    /// The measured window, in seconds: the drain, when `setup_secs` is
    /// `Some`.
    pub duration_secs: f64,
}

/// How long a drain has to run before its rate is worth publishing as
/// [`HandlerCost::Framework`].
///
/// Not a correction — the readiness barrier already excludes setup, so setup's
/// magnitude no longer biases the rate. This is a floor on how much signal the
/// row has: 5,000 messages through one Kafka consumer drained in 0.048 s in
/// the CAF-667 sweep, which is a stopwatch reading dominated by prefetch and
/// first-poll effects, not a steady-state rate. One second is ~20× that, and
/// is tens of thousands of messages at every payload tier.
pub const MIN_FRAMEWORK_WINDOW_SECS: f64 = 1.0;

impl HandlerCost {
    /// The marker a row with this `flow`, `handler` and measured `window` must
    /// carry.
    ///
    /// `flow` and `handler` together settle what *kind* of cost the number is,
    /// because neither settles it alone: `publish_batch` is a batch-mode flow
    /// that runs no handler at all, and `consume_batch --handler fast` is a
    /// batch-mode flow whose number is still framework cost.
    ///
    /// `window` then settles whether a framework-cost cell actually *measured*
    /// that cost. It has to: a negligible handler says the number is not the
    /// handler's, which is not the same as saying it is shove's. On the
    /// `zero`/`fast` concurrent consume cells the window was a fixed group
    /// join latency, so the row was stamped "shove's own cost" over an
    /// interval in which shove had barely run — and because the derivation
    /// took only `(flow, handler)`, [`validate_run`] re-derived the same wrong
    /// answer and certified it.
    ///
    /// This is the single derivation. [`Scenario::handler_cost`] stamps a row
    /// with it and [`validate_run`] re-derives it to check one, so a row's
    /// marker is verifiable rather than merely present — see the refusal
    /// there for why a row that disagrees is a lie about what was measured.
    pub fn of(flow: Flow, handler: HandlerProfile, window: WindowSplit) -> HandlerCost {
        match flow {
            // No consumer is constructed, so there is no worker to wait for
            // and nothing for a barrier to exclude. The window is irrelevant
            // to a publish row and is not consulted.
            Flow::PublishSingle | Flow::PublishBatch => HandlerCost::NoHandler,
            _ => match handler {
                // Three conditions, and the flow is one of them: a recorded
                // `setup_secs` is only evidence of a separated window if this
                // flow's driver holds a barrier at all. `consume_fifo` and
                // `dlq_drain` always emit `None`, so a `Some` on either is a
                // value no run of that flow produced — and without the flow
                // check `validate_run` re-derived `framework` from it and
                // certified the row.
                HandlerProfile::Zero | HandlerProfile::Fast => match window.setup_secs {
                    // A finite, non-negative interval is the only value a
                    // barrier can have measured; anything else on a row is not
                    // evidence of a separated window.
                    Some(setup)
                        if setup.is_finite()
                            && setup >= 0.0
                            && flow.holds_readiness_barrier()
                            && window.duration_secs >= MIN_FRAMEWORK_WINDOW_SECS =>
                    {
                        HandlerCost::Framework
                    }
                    _ => HandlerCost::SetupBound,
                },
                // A sleeping handler's marker already says the number is the
                // sleep and not shove, so a setup floor underneath it changes
                // nothing a reader would conclude. Gating these on the window
                // too would relabel rows whose caveat is already stated.
                HandlerProfile::Slow | HandlerProfile::Heavy => match flow.mode() {
                    Mode::Batch => HandlerCost::HandlerAmortised,
                    Mode::Parallel | Mode::Fifo => HandlerCost::HandlerBound,
                },
            },
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            HandlerCost::Framework => "framework",
            HandlerCost::SetupBound => "setup_bound",
            HandlerCost::HandlerAmortised => "handler_amortised",
            HandlerCost::HandlerBound => "handler_bound",
            HandlerCost::NoHandler => "no_handler",
        }
    }
}

// ── Topic & message ─────────────────────────────────────────────────────────

/// The benchmark message.
///
/// `payload` is ASCII filler of exactly `payload_bytes` characters. The
/// default [`shove::JsonCodec`] encodes ASCII one byte per character, so the
/// declared size is the payload's exact wire cost — a `Vec<u8>` would
/// serialize as a JSON array of decimal integers and inflate 3–4×, making
/// `payload_bytes` a lie. `payload_bytes` measures the application payload,
/// not the full encoded body: the envelope below rides on top of it.
///
/// `id` and `published_at_ns` add a fixed envelope of roughly 50 bytes on top
/// of `payload`, identical across every payload tier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StressTestMsg {
    pub id: u64,
    pub published_at_ns: u64,
    pub payload: String,
}

/// ASCII filler of exactly `bytes` characters.
pub fn payload_of(bytes: usize) -> String {
    "x".repeat(bytes)
}

/// A broker's per-queue storage limits, where it has any the harness must stay
/// under: past them the broker refuses or silently drops messages, so a cell
/// sized past them measures nothing. Bytes count each message as the topic
/// encodes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueLimits {
    pub messages: u64,
    pub bytes: u64,
}

impl QueueLimits {
    /// The most messages of `payload_bytes` the queue holds.
    pub fn capacity(&self, payload_bytes: usize) -> u64 {
        self.messages
            .min(self.bytes / encoded_len(payload_bytes).max(1))
    }
}

/// The encoded size of one stress message carrying `payload_bytes`, with the
/// widest ids so the estimate never undershoots. The filler needs no JSON
/// escaping, so the payload adds exactly its length; the envelope is encoded
/// once rather than a 64 KiB string per call, since the ladder asks every
/// sample. `u64::MAX` if it cannot be encoded, which no queue limit admits.
fn encoded_len(payload_bytes: usize) -> u64 {
    static ENVELOPE: OnceLock<Option<u64>> = OnceLock::new();
    let envelope = ENVELOPE.get_or_init(|| {
        serde_json::to_vec(&StressTestMsg {
            id: u64::MAX,
            published_at_ns: u64::MAX,
            payload: String::new(),
        })
        .ok()
        .map(|v| v.len() as u64)
    });
    envelope.map_or(u64::MAX, |e| e.saturating_add(payload_bytes as u64))
}

/// When an offered-load rung's backlog has grown too large to keep
/// publishing into: past the payload byte cap, or past what a limited queue
/// holds.
#[derive(Debug, Clone, Copy)]
struct BacklogCap {
    bytes: u64,
    queue: Option<QueueLimits>,
}

impl BacklogCap {
    fn reached(&self, lag: u64, payload_bytes: usize) -> bool {
        lag.saturating_mul(payload_bytes as u64) > self.bytes
            || self.queue.is_some_and(|q| lag > q.capacity(payload_bytes))
    }
}

/// The sequence key for [`StressSeqTopic`]. Derived from the id so sequencing
/// costs zero wire bytes; spreads ids evenly over [`SEQ_SHARDS`] keys.
fn stress_sequence_key(msg: &StressTestMsg) -> String {
    (msg.id % SEQ_SHARDS as u64).to_string()
}

shove::define_topic!(
    pub StressTestTopic,
    StressTestMsg,
    TopologyBuilder::new("shove-stress-bench")
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

// A separate topic, not a flag on the one above: `register_fifo` rejects a
// topology with no `sequenced(...)` config, and `sequenced()` cannot be added
// to a topology that is also used unsequenced without changing what every
// other flow measures.
shove::define_sequenced_topic!(
    pub StressSeqTopic,
    StressTestMsg,
    stress_sequence_key,
    TopologyBuilder::new("shove-stress-bench-seq")
        .sequenced(SequenceFailure::Skip)
        .routing_shards(SEQ_SHARDS)
        // `build()` panics on a sequenced topology carrying neither a hold
        // queue nor `allow_message_loss()`: ordering plus silent drops is a
        // pairing it refuses to declare.
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

// A third topic, again forced rather than chosen: `TopologyBuilder::build()`
// rejects `broadcast()` combined with `dlq()`, `hold_queue()` or
// `sequenced()`, so a broadcast topology cannot share either of the above.
shove::define_topic!(
    pub StressBroadcastTopic,
    StressTestMsg,
    TopologyBuilder::new("shove-stress-bench-bcast")
        .broadcast()
        .build()
);

// ── Scenario definition ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerProfile {
    Zero,
    Fast,
    Slow,
    Heavy,
}

impl HandlerProfile {
    pub const ALL: [HandlerProfile; 4] = [
        HandlerProfile::Zero,
        HandlerProfile::Fast,
        HandlerProfile::Slow,
        HandlerProfile::Heavy,
    ];

    /// The inverse of [`Display`](fmt::Display), which is the form a result
    /// row's `handler` field carries. `None` for a label this harness could
    /// not have written.
    pub fn from_label(label: &str) -> Option<HandlerProfile> {
        HandlerProfile::ALL
            .into_iter()
            .find(|p| p.to_string() == label)
    }
}

impl fmt::Display for HandlerProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HandlerProfile::Zero => write!(f, "zero (no-op)"),
            HandlerProfile::Fast => write!(f, "fast (1-5ms)"),
            HandlerProfile::Slow => write!(f, "slow (50-300ms)"),
            HandlerProfile::Heavy => write!(f, "heavy (1-5s)"),
        }
    }
}

/// The two `run_batch` knobs a `consume_batch` scenario runs with, and the
/// values its result row records. Zero is unrepresentable by construction —
/// shove's own `BatchConsumerOptions` builders assert `> 0`, so a scenario
/// carrying a zero would describe a run that cannot exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchOptions {
    pub max_batch_size: NonZeroUsize,
    pub max_batch_age_ms: NonZeroU64,
}

impl BatchOptions {
    /// `BatchConsumerOptions::default()`'s own values, via the shared
    /// constants both cite (`shove::DEFAULT_KAFKA_MAX_BATCH_SIZE` / `_AGE`) —
    /// an un-flagged invocation measures exactly what the harness always
    /// measured, and the agreement holds by construction. Evaluated at
    /// compile time, so an upstream default this struct cannot represent
    /// fails the build instead of a bench run.
    const DEFAULT: Self = {
        let age_ms = shove::DEFAULT_KAFKA_MAX_BATCH_AGE.as_millis();
        // The truncation guard; non-zeroness is the `expect`s' job.
        assert!(age_ms <= u64::MAX as u128);
        Self {
            max_batch_size: NonZeroUsize::new(shove::DEFAULT_KAFKA_MAX_BATCH_SIZE)
                .expect("shove's default batch size is non-zero"),
            max_batch_age_ms: NonZeroU64::new(age_ms as u64)
                .expect("shove's default batch age is non-zero"),
        }
    };
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// One rung of the offered-load ladder a scenario runs at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadRung {
    pub rate_msg_per_sec: u64,
    pub window_secs: u64,
    pub producers: u16,
}

impl LoadRung {
    /// The corpus a rung nominally publishes. The row's `messages` records
    /// what the producer actually published, which is this only when the
    /// producer held the rate exactly.
    pub fn nominal_messages(&self) -> u64 {
        self.rate_msg_per_sec.saturating_mul(self.window_secs)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Scenario {
    pub tier: &'static str,
    pub messages: u64,
    pub consumers: u16,
    pub handler: HandlerProfile,
    pub concurrent: bool,
    pub prefetch: Option<u16>,
    pub flow: Flow,
    pub payload_bytes: usize,
    /// `Some` on every `consume_batch` scenario — the knobs it runs with —
    /// and `None` on every other flow, which has no batch to size. Stamped
    /// onto the result row by `push_metrics`, so the row's provenance and the
    /// options the driver hands the backend cannot drift apart.
    pub batch_options: Option<BatchOptions>,
    /// `Some` when this scenario runs one rung of the offered-load ladder
    /// (`--load-rates`) instead of publishing a fixed corpus; only on flows
    /// where [`Flow::takes_offered_load`] holds. `messages` is then the
    /// rung's nominal corpus.
    pub load: Option<LoadRung>,
    /// `Some` when this scenario drains a corpus published before its
    /// consumers start; only on flows where [`Flow::takes_offered_load`]
    /// holds, and never together with `load`. `messages` is the corpus.
    pub drain: Option<DrainPlan>,
}

/// How a scenario of an offered-load flow was measured. Stamped on its row
/// and on its failure, so a document never has to infer the method from
/// which account a row happens to carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// A corpus published before the consumers started, drained behind the
    /// readiness barrier. See [`DrainPlan`].
    Drain,
    /// One rung of the offered-load ladder. See [`LoadRung`].
    OfferedLoad,
}

impl Method {
    /// The schema's `method` values — a contract, like [`Flow::as_str`].
    pub fn as_str(&self) -> &'static str {
        match self {
            Method::Drain => "drain",
            Method::OfferedLoad => "offered_load",
        }
    }

    pub fn parse(s: &str) -> Option<Method> {
        match s {
            "drain" => Some(Method::Drain),
            "offered_load" => Some(Method::OfferedLoad),
            _ => None,
        }
    }
}

/// The corpus a drain scenario publishes before its consumers start, and
/// the fill tasks that publish it (`--load-producers`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainPlan {
    pub corpus: u64,
    pub producers: u16,
}

impl DrainPlan {
    /// The corpus `--drain-messages n` yields at one payload under a byte
    /// cap: `min(n, cap / payload_bytes)`. Zero when the cap admits no
    /// message at that payload — a selection with such a cell is refused.
    pub fn capped_corpus(requested: u64, max_bytes: u64, payload_bytes: usize) -> u64 {
        let by_bytes = max_bytes.checked_div(payload_bytes as u64).unwrap_or(0);
        requested.min(by_bytes)
    }

    /// The unique-completion count at which the measured window closes:
    /// `corpus − corpus / DRAIN_TAIL_DIVISOR`. See [`DRAIN_TAIL_DIVISOR`].
    pub fn end_target(corpus: u64) -> u64 {
        corpus.saturating_sub(corpus / DRAIN_TAIL_DIVISOR)
    }

    /// The unique-completion count at the barrier from which the window is
    /// no longer representative. See [`DRAIN_MAX_START_DIVISOR`].
    pub fn max_start(corpus: u64) -> u64 {
        corpus / DRAIN_MAX_START_DIVISOR
    }
}

impl Scenario {
    /// The measurement method of a scenario on an offered-load flow; `None`
    /// on every other flow, whose rows carry no `method`.
    pub fn method(&self) -> Option<Method> {
        match (self.drain, self.load) {
            (Some(_), None) => Some(Method::Drain),
            (None, Some(_)) => Some(Method::OfferedLoad),
            _ => None,
        }
    }

    /// How many handler invocations this scenario waits for.
    ///
    /// Broadcast delivers every message to every subscriber, so its total is
    /// `messages × consumers`. Every other flow processes each message once.
    pub fn expected_processed(&self) -> u64 {
        match self.flow {
            Flow::Broadcast => self.messages.saturating_mul(self.consumers as u64),
            _ => self.messages,
        }
    }

    /// What this scenario's throughput number measures — see
    /// [`HandlerCost::of`], which is the derivation.
    ///
    /// Takes the measured window because the marker is not knowable before the
    /// scenario runs: whether a negligible-handler cell measured shove depends
    /// on whether its driver separated setup from drain and on how much drain
    /// was left to time.
    pub fn handler_cost(&self, window: WindowSplit) -> HandlerCost {
        HandlerCost::of(self.flow, self.handler, window)
    }
}

struct TierConfig {
    name: &'static str,
    consumers: &'static [u16],
    /// Per-consumer message count per handler profile, ordered
    /// (zero, fast, slow, heavy). Total messages for a scenario is
    /// `messages_per_consumer.X * scenario.consumers`, *unless*
    /// [`framework_corpus_floor`] raises it: a cell whose tier sizing is too
    /// small to drain for [`MIN_FRAMEWORK_WINDOW_SECS`] runs the floor's corpus
    /// instead, so the identity above is a lower bound rather than an
    /// invariant, and the corpus each cell actually ran is on the row as
    /// `messages`. The floored cells are the low consumer counts of a
    /// `zero`/`fast` column, which therefore hold a near-fixed corpus rather
    /// than one proportional to the consumer count.
    messages_per_consumer: (u64, u64, u64, u64),
}

const MODERATE: TierConfig = TierConfig {
    name: "moderate",
    consumers: &[1, 4, 8, 16, 32],
    messages_per_consumer: (5_000, 2_500, 500, 50),
};

const HIGH: TierConfig = TierConfig {
    name: "high",
    consumers: &[8, 16, 32, 64],
    messages_per_consumer: (20_000, 10_000, 1_000, 10),
};

const EXTREME: TierConfig = TierConfig {
    name: "extreme",
    consumers: &[32, 64, 128, 256],
    messages_per_consumer: (20_000, 10_000, 200, 5),
};

/// Smallest corpus a framework-cost consume cell is run with, before the byte
/// cap below applies.
///
/// The readiness barrier makes `duration_secs` a drain, but it cannot make a
/// drain long enough to be worth publishing: at CAF-667's sizes, five of the
/// six `zero`/`fast` concurrent cells drained in under a second — one of them
/// in 0.052 s — and [`HandlerCost::of`] now refuses them the `framework`
/// marker for it. Without a floor the guard is an alarm with no path to green.
///
/// Sized from the fastest post-barrier drain rate the CAF-667 rows imply
/// (~111,000 msg/s at 64 B, sixteen Kafka consumers), so the smallest cell
/// still clears [`MIN_FRAMEWORK_WINDOW_SECS`] with margin. Faster hardware may
/// drop back under it — that is the guard reporting a real loss of signal, not
/// a number to chase here.
const MIN_FRAMEWORK_CORPUS_MESSAGES: u64 = 150_000;

/// Ceiling on what the floor above may cost in bytes.
///
/// Without it the floor multiplies by the payload tier: 150,000 × 64 KiB is a
/// 9.6 GiB corpus staged through a publisher. The large tiers do not need the
/// floor anyway — bytes, not message count, bound the drain there, so their
/// windows are already long — so this caps the floor rather than trading it
/// off.
const MAX_FRAMEWORK_CORPUS_BYTES: u64 = 32 * 1024 * 1024;

/// The smallest corpus this cell may run with, or 0 where the floor does not
/// apply.
///
/// Only raises a corpus, never lowers one: a tier that already sizes a cell
/// above the floor keeps its own number.
///
/// The floor is restricted to cells whose drain is bounded by shove rather than
/// by a simulated sleep, because on a sleeping cell a larger corpus buys
/// nothing but wall-clock. `zero` never sleeps, so it always qualifies. `fast`
/// sleeps 1–5 ms per message, which concurrency hides and sequential
/// processing does not: the sequential `fast` cells drained at ~470 msg/s, so
/// this floor would turn a 5 s scenario into a 5-minute one — and those cells
/// are already drain-bound, so they never needed it. Batch mode is the
/// exception: it pays the sleep once per batch, so its `fast` cells are
/// drain-bound with or without `--concurrent`.
fn framework_corpus_floor(
    flow: Flow,
    handler: HandlerProfile,
    concurrent: bool,
    payload_bytes: usize,
) -> u64 {
    let negligible_and_not_sleep_bound = match handler {
        HandlerProfile::Zero => true,
        HandlerProfile::Fast => concurrent || flow.mode() == Mode::Batch,
        HandlerProfile::Slow | HandlerProfile::Heavy => false,
    };
    // Asked of the flow rather than re-listed here: FIFO, the publish flows
    // and the autoscaler are excluded because no corpus can make them
    // `framework`, and that is the same fact [`Flow::holds_readiness_barrier`]
    // already carries for [`HandlerCost::of`]. A second hand-maintained list
    // of it would only drift from the first.
    //
    // Broadcast is the one flow subtracted from that set, and not because of
    // its barrier — it holds one. Its corpus is the *per-subscriber* workload,
    // so flooring `messages` multiplies by the fan-out width and a
    // 16-subscriber cell would run 2.4M handler invocations.
    //
    // `dlq_drain` joined the set when it gained a barrier, and it needed the
    // floor more than anything already in it: the windows the committed
    // document records for it run 0.012-0.06 s on in-process and NATS, so
    // without a larger corpus a separated setup would have bought it nothing
    // but a different reason for the same `setup_bound`.
    let barrier_backed_drain = flow.holds_readiness_barrier() && flow != Flow::Broadcast;
    if !negligible_and_not_sleep_bound || !barrier_backed_drain {
        return 0;
    }
    let by_bytes = MAX_FRAMEWORK_CORPUS_BYTES / (payload_bytes as u64).max(1);
    MIN_FRAMEWORK_CORPUS_MESSAGES.min(by_bytes)
}

/// The largest `--batch-max-age-ms` accepted: ten minutes. A batch flushes
/// on age when the corpus is smaller than the batch size, so the age is a
/// per-flush wait the scenario really pays; the cap exists to catch a units
/// mistake (`120000000` intending 120 s), not to bound the run — scenarios
/// have no deadline and run to completion or interruption.
const MAX_BATCH_AGE_MS: u64 = 600_000;

/// The flow set this invocation asked for: `--flow`, or the entry point's
/// default when the flag is absent. [`build_scenarios`] and the batch-flag
/// guards both derive through this one definition (each from the same
/// inputs), so they cannot disagree about what was selected.
fn selected_flows(cli: &Cli, default_flow: Flow) -> Vec<Flow> {
    match &cli.flow {
        Some(FlowArg(list)) => list.clone(),
        None => vec![default_flow],
    }
}

/// The CLI spellings of a flow list, rendered the way `--flow` accepts them.
fn flow_list(flows: &[Flow]) -> String {
    flows
        .iter()
        .map(Flow::as_cli)
        .collect::<Vec<_>>()
        .join(", ")
}

fn build_scenarios(
    cli: &Cli,
    default_flow: Flow,
    fifo_workers: u16,
    batch_size_cap: Option<NonZeroUsize>,
) -> Vec<Scenario> {
    let handlers: Vec<HandlerProfile> = match cli.handler {
        HandlerArg::Zero => vec![HandlerProfile::Zero],
        HandlerArg::Fast => vec![HandlerProfile::Fast],
        HandlerArg::Slow => vec![HandlerProfile::Slow],
        HandlerArg::Heavy => vec![HandlerProfile::Heavy],
        HandlerArg::All => vec![
            HandlerProfile::Zero,
            HandlerProfile::Fast,
            HandlerProfile::Slow,
            HandlerProfile::Heavy,
        ],
    };

    let tiers: Vec<&TierConfig> = match cli.tier {
        TierArg::Moderate => vec![&MODERATE],
        TierArg::High => vec![&HIGH],
        TierArg::Extreme => vec![&EXTREME],
        TierArg::All => vec![&MODERATE, &HIGH, &EXTREME],
    };

    let flows = selected_flows(cli, default_flow);

    // CLI-invariant, so derived once here with the other CLI bindings: the
    // knobs every `consume_batch` scenario runs with (and stamps on its row).
    // The backend's cap lands here, at the single point of construction, so
    // the driver and the row are handed the same already-effective value —
    // see [`HarnessConfig::batch_size_cap`] for why not in the closure.
    let defaults = BatchOptions::default();
    let batch_options = BatchOptions {
        max_batch_size: cli
            .batch_max_size
            .unwrap_or(defaults.max_batch_size)
            .min(batch_size_cap.unwrap_or(NonZeroUsize::MAX)),
        max_batch_age_ms: cli.batch_max_age_ms.unwrap_or(defaults.max_batch_age_ms),
    };

    let mut scenarios = Vec::new();
    for tier_cfg in &tiers {
        for &h in &handlers {
            let per_consumer = match h {
                HandlerProfile::Zero => tier_cfg.messages_per_consumer.0,
                HandlerProfile::Fast => tier_cfg.messages_per_consumer.1,
                HandlerProfile::Slow => tier_cfg.messages_per_consumer.2,
                HandlerProfile::Heavy => tier_cfg.messages_per_consumer.3,
            };
            let consumer_counts: &[u16] = match &cli.consumers {
                Some(ConsumersArg(list)) => list,
                None => tier_cfg.consumers,
            };
            for &c in consumer_counts {
                for &flow in &flows {
                    // FIFO worker topology is the shard set, not the consumer
                    // count: every coordinated-group backend pins FIFO
                    // replicas to 1 and spawns one worker per routing shard,
                    // so a consumer sweep re-measures the identical topology
                    // under different labels. Pin the scenario to the actual
                    // worker count and emit it once per (tier, handler,
                    // payload).
                    // Pin flows whose worker topology ignores the consumer
                    // sweep to the worker count they actually run, and emit
                    // them once per (tier, handler, payload): FIFO runs the
                    // backend's shard set (or one task on Kafka), and the DLQ
                    // drain is a single loop. Sweeping them re-measures one
                    // topology under many labels — and sizing their corpus by
                    // the swept count made slow/heavy single-loop scenarios
                    // take hours (32 × 50 heavy messages through one loop is
                    // ≥ 1,600 s of handler time).
                    // The publish flows join the pinned set: they run one
                    // sequential publisher loop with no consumers, so a
                    // swept `consumers` label would describe a topology that
                    // never ran. (Their `handler` column only selects the
                    // tier's corpus size — no handler executes.)
                    let consumers = match flow {
                        Flow::ConsumeFifo => fifo_workers,
                        Flow::DlqDrain | Flow::PublishSingle | Flow::PublishBatch => 1,
                        _ => c,
                    };
                    if matches!(
                        flow,
                        Flow::ConsumeFifo
                            | Flow::DlqDrain
                            | Flow::PublishSingle
                            | Flow::PublishBatch
                    ) && scenarios.iter().any(|s: &Scenario| {
                        s.flow == flow && s.tier == tier_cfg.name && s.handler == h
                    }) {
                        continue;
                    }
                    // Broadcast delivers the whole published stream to every
                    // subscriber, so the published corpus is already the
                    // per-worker workload — multiplying it by the subscriber
                    // count would scale each worker's load with the fan-out
                    // width instead of holding it constant.
                    let tier_messages = match flow {
                        Flow::Broadcast => per_consumer,
                        Flow::ConsumeFifo => cli
                            .fifo_messages
                            .unwrap_or(per_consumer)
                            .saturating_mul(consumers as u64),
                        _ => per_consumer.saturating_mul(consumers as u64),
                    };
                    // Only the flow with a batch to size carries the knobs;
                    // stamping a default on any other row would claim options
                    // a run never had.
                    let batch_options = (flow == Flow::ConsumeBatch).then_some(batch_options);
                    // FIFO concurrency does not come from this flag, so
                    // `--concurrent` shapes every flow but this one. On the
                    // consumer-group path every backend whose config carries
                    // the flag now refuses it outright. On the supervisor path
                    // (SQS) it is still accepted, so forcing it false here is
                    // our choice to keep the row comparable -- it clamps
                    // prefetch to 1 rather than tripping a guard.
                    let concurrent = cli.concurrent && flow != Flow::ConsumeFifo;
                    for &payload_bytes in &cli.payload.0 {
                        // Inside the payload loop, because the floor is capped
                        // by bytes and so differs per tier.
                        let messages = tier_messages.max(framework_corpus_floor(
                            flow,
                            h,
                            concurrent,
                            payload_bytes,
                        ));
                        let scenario = Scenario {
                            tier: tier_cfg.name,
                            messages,
                            consumers,
                            handler: h,
                            concurrent,
                            prefetch: cli.prefetch,
                            flow,
                            payload_bytes,
                            batch_options,
                            load: None,
                            drain: None,
                        };
                        // The offered-load flows are measured by method, never
                        // by publishing into live consumers: a drain of a
                        // corpus published before they start (sized by the
                        // tier, or by `--drain-messages` under its byte cap),
                        // then one scenario per ladder rung, ascending, so
                        // the run loop's early exit sees a cell's rungs in
                        // order.
                        if flow.takes_offered_load() {
                            let producers = cli.load_producers.unwrap_or(DEFAULT_LOAD_PRODUCERS);
                            let corpus = match cli.drain_messages {
                                Some(requested) => DrainPlan::capped_corpus(
                                    requested,
                                    cli.drain_max_bytes.unwrap_or(DEFAULT_DRAIN_MAX_BYTES),
                                    payload_bytes,
                                ),
                                None => messages,
                            };
                            scenarios.push(Scenario {
                                messages: corpus,
                                drain: Some(DrainPlan { corpus, producers }),
                                ..scenario
                            });
                            if let Some(RatesArg(rates)) = &cli.load_rates {
                                for &rate in rates {
                                    let rung = LoadRung {
                                        rate_msg_per_sec: rate,
                                        window_secs: cli
                                            .load_window_secs
                                            .unwrap_or(DEFAULT_LOAD_WINDOW_SECS),
                                        producers,
                                    };
                                    scenarios.push(Scenario {
                                        messages: rung.nominal_messages(),
                                        load: Some(rung),
                                        ..scenario
                                    });
                                }
                            }
                        } else {
                            scenarios.push(scenario);
                        }
                    }
                }
            }
        }
    }
    scenarios
}

/// Connect to a broker, retrying a transient failure with doubling delays
/// (capped at ten seconds) up to `attempts` times, and panic only when the
/// broker stays down. A stress binary's per-scenario connect used to give
/// up on the first failure, so a broker still recovering from a heavy cell
/// (Redis after a 64 KiB rung, 2026-09-08) ended the whole pass instead of
/// the one cell. The panic is the fail-fast the harness wants for a broker
/// that is really gone; a retry is what it wants for one that is catching
/// its breath.
pub async fn connect_with_retries<C, F, Fut>(
    label: &str,
    attempts: u32,
    first_delay: Duration,
    connect: F,
) -> C
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<C, String>>,
{
    let attempts = attempts.max(1);
    let mut delay = first_delay;
    let mut last = String::new();
    for attempt in 1..=attempts {
        match connect().await {
            Ok(client) => return client,
            Err(e) => {
                last = e;
                if attempt < attempts {
                    eprintln!(
                        "{label}: connect attempt {attempt}/{attempts} failed ({last}); retrying \
                         in {delay:?}"
                    );
                    tokio::time::sleep(delay).await;
                    delay = delay.saturating_mul(2).min(Duration::from_secs(10));
                }
            }
        }
    }
    panic!("{label}: could not connect after {attempts} attempts: {last}")
}

/// Panic if Docker is unreachable. Shared by all container-backed backends.
pub fn require_docker() {
    match std::process::Command::new("docker").arg("info").output() {
        Ok(o) if o.status.success() => {}
        _ => panic!(
            "Docker is required to run stress benchmarks. \
             Install Docker Desktop, colima, or podman and ensure the daemon is running."
        ),
    }
}

// ── Container lifetime ──────────────────────────────────────────────────────

type Reaper = Box<dyn FnOnce() + Send>;
type ReaperSlot = Arc<std::sync::Mutex<Option<Reaper>>>;

/// Reapers the `atexit` hook still has to run. A reaper is registered when its
/// guard is created and emptied by whichever side gets to it first.
static EXIT_REAPERS: std::sync::Mutex<Vec<ReaperSlot>> = std::sync::Mutex::new(Vec::new());
static ATEXIT_REGISTERED: Once = Once::new();
static ATEXIT_OK: AtomicBool = AtomicBool::new(false);

/// Run every reaper a guard has not already run. Rust never runs destructors
/// on `std::process::exit`, and this harness exits that way on a CLI refusal
/// and on a failed results-file write — both after the backend's container is
/// up. Registered with `libc::atexit`, which `process::exit` does honour.
extern "C" fn reap_at_exit() {
    let slots = match EXIT_REAPERS.lock() {
        Ok(mut slots) => std::mem::take(&mut *slots),
        Err(_) => return,
    };
    for slot in slots {
        if let Some(reap) = slot.lock().ok().and_then(|mut s| s.take()) {
            reap();
        }
    }
}

/// Runs its reaper exactly once: on drop, or from the `atexit` hook if the
/// process leaves through `std::process::exit` first.
struct ReapOnce {
    slot: ReaperSlot,
}

impl ReapOnce {
    fn new(reap: Reaper) -> Self {
        ATEXIT_REGISTERED.call_once(|| {
            // SAFETY: `reap_at_exit` is a plain `extern "C" fn()` with no
            // arguments, exactly the signature `atexit` expects, and it only
            // touches process-global statics that outlive every caller.
            ATEXIT_OK.store(unsafe { libc::atexit(reap_at_exit) } == 0, Ordering::SeqCst);
        });
        let slot = Arc::new(std::sync::Mutex::new(Some(reap)));
        if let Ok(mut slots) = EXIT_REAPERS.lock() {
            slots.push(slot.clone());
        }
        Self { slot }
    }
}

impl Drop for ReapOnce {
    fn drop(&mut self) {
        if let Some(reap) = self.slot.lock().ok().and_then(|mut s| s.take()) {
            reap();
        }
    }
}

/// Owns a backend's testcontainer for the lifetime of a stress run and
/// removes it when `main` returns, when a panic unwinds through it, and when
/// the process leaves through `std::process::exit`. A signal's default action
/// (SIGTERM, SIGQUIT, SIGKILL, an uncaught fatal signal) and `abort` run
/// neither destructors nor `atexit` hooks, so they still leak.
///
/// Same shape as the shared-container cleanup in `tests/redis_integration.rs`:
/// `ContainerAsync::rm()` runs synchronously on a fresh single-threaded
/// runtime in a dedicated OS thread, so it neither re-enters the runtime the
/// caller is tearing down nor depends on that runtime still being alive when
/// the `atexit` hook fires. The guard does not lend the container back, so
/// hand it over only after reading ports and running any setup `exec`s.
///
/// Call [`spawn_ctrlc_watcher`] before starting the container so a ctrl-c
/// during startup is caught instead of taking SIGINT's default action.
pub struct ContainerGuard {
    _reap: ReapOnce,
}

impl ContainerGuard {
    /// Fail-fast: with no exit hook the harness's refusal exits would leak the
    /// container, so it is removed here and the process stops instead.
    pub fn new<I: Image + Send + Sync + 'static>(container: ContainerAsync<I>) -> Self {
        let reap = ReapOnce::new(Box::new(move || remove_container(container)));
        if !ATEXIT_OK.load(Ordering::SeqCst) {
            eprintln!(
                "cannot register the container exit hook; removing the container and stopping"
            );
            drop(reap);
            std::process::exit(1);
        }
        Self { _reap: reap }
    }
}

fn remove_container<I: Image + Send + Sync + 'static>(container: ContainerAsync<I>) {
    let id = container.id().to_string();
    let worker = std::thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(e) => {
                // `ContainerAsync::drop` needs a runtime handle and would
                // panic here; leaking the handle is the only way to leave
                // the container in a state the hint can still fix.
                eprintln!(
                    "warning: could not build a runtime to remove container {id}: {e}\n  \
                     remove it by hand: docker rm -f {id}"
                );
                std::mem::forget(container);
                return;
            }
        };
        runtime.block_on(async move {
            if let Err(e) = container.rm().await {
                eprintln!("warning: failed to remove container {id}: {e}\n  remove it by hand: docker rm -f {id}");
            }
        });
    });
    if worker.join().is_err() {
        eprintln!("warning: the container removal thread panicked");
    }
}

// ── Latency recording ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
struct LatencyRecord {
    enqueue_to_receive_ns: u64,
    enqueue_to_ack_ns: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct LatencyPercentiles {
    dispatch_p50: f64,
    dispatch_p95: f64,
    dispatch_p99: f64,
    e2e_p50: f64,
    e2e_p95: f64,
    e2e_p99: f64,
}

struct LatencyRecorder {
    tx: tokio::sync::mpsc::UnboundedSender<LatencyRecord>,
    rx: Mutex<tokio::sync::mpsc::UnboundedReceiver<LatencyRecord>>,
}

impl LatencyRecorder {
    fn new() -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            tx,
            rx: Mutex::new(rx),
        }
    }

    fn record(&self, record: LatencyRecord) {
        let _ = self.tx.send(record);
    }

    /// Throw away everything recorded so far.
    ///
    /// Called by a driver at the moment its readiness barrier opens, for the
    /// same reason `ResourceSampler` is *started* there rather than earlier:
    /// a percentile computed across worker startup describes a different
    /// interval than the window the row reports. `dlq_drain` is the one flow
    /// that needs it — the others either record no latencies at all (a drain
    /// keeps only the completion tracker) or have nothing in flight before
    /// their barrier, because their corpus is published after it.
    ///
    /// Records still in flight in a handler when this runs are not caught,
    /// which is inherent to a boundary between concurrent tasks and is the
    /// same slack `unique_at_start` carries on a drain.
    async fn discard_recorded(&self) {
        let mut rx = self.rx.lock().await;
        while rx.try_recv().is_ok() {}
    }

    async fn compute_percentiles(&self) -> LatencyPercentiles {
        let mut rx = self.rx.lock().await;
        let mut records = Vec::new();
        while let Ok(r) = rx.try_recv() {
            records.push(r);
        }
        if records.is_empty() {
            return LatencyPercentiles::default();
        }
        let len = records.len();

        records.sort_unstable_by_key(|r| r.enqueue_to_receive_ns);
        let dispatch_p50 = records[len * 50 / 100].enqueue_to_receive_ns as f64 / 1_000_000.0;
        let dispatch_p95 = records[len * 95 / 100].enqueue_to_receive_ns as f64 / 1_000_000.0;
        let dispatch_p99 = records[len * 99 / 100].enqueue_to_receive_ns as f64 / 1_000_000.0;

        records.sort_unstable_by_key(|r| r.enqueue_to_ack_ns);
        let e2e_p50 = records[len * 50 / 100].enqueue_to_ack_ns as f64 / 1_000_000.0;
        let e2e_p95 = records[len * 95 / 100].enqueue_to_ack_ns as f64 / 1_000_000.0;
        let e2e_p99 = records[len * 99 / 100].enqueue_to_ack_ns as f64 / 1_000_000.0;

        LatencyPercentiles {
            dispatch_p50,
            dispatch_p95,
            dispatch_p99,
            e2e_p50,
            e2e_p95,
            e2e_p99,
        }
    }
}

// ── Resource sampling ────────────────────────────────────────────────────────

fn current_cpu_secs() -> f64 {
    #[cfg(target_os = "macos")]
    {
        use mach2::task::task_info;
        use mach2::task_info::{MACH_TASK_BASIC_INFO, mach_task_basic_info, task_flavor_t};
        use mach2::traps::mach_task_self;
        let mut info: mach_task_basic_info = unsafe { std::mem::zeroed() };
        let mut count = (size_of::<mach_task_basic_info>() / size_of::<u32>()) as u32;
        let kr = unsafe {
            task_info(
                mach_task_self(),
                MACH_TASK_BASIC_INFO as task_flavor_t,
                &mut info as *mut _ as *mut i32,
                &mut count,
            )
        };
        if kr == 0 {
            let user =
                info.user_time.seconds as f64 + info.user_time.microseconds as f64 / 1_000_000.0;
            let system = info.system_time.seconds as f64
                + info.system_time.microseconds as f64 / 1_000_000.0;
            user + system
        } else {
            0.0
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(content) = std::fs::read_to_string("/proc/self/stat") {
            let fields: Vec<&str> = content.split_whitespace().collect();
            if fields.len() > 14 {
                let ticks_per_sec = 100.0;
                let utime = fields[13].parse::<f64>().unwrap_or(0.0);
                let stime = fields[14].parse::<f64>().unwrap_or(0.0);
                return (utime + stime) / ticks_per_sec;
            }
        }
        0.0
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        0.0
    }
}

fn current_rss_bytes() -> u64 {
    #[cfg(target_os = "macos")]
    {
        use mach2::task::task_info;
        use mach2::task_info::{MACH_TASK_BASIC_INFO, mach_task_basic_info, task_flavor_t};
        use mach2::traps::mach_task_self;
        let mut info: mach_task_basic_info = unsafe { std::mem::zeroed() };
        let mut count = (size_of::<mach_task_basic_info>() / size_of::<u32>()) as u32;
        let kr = unsafe {
            task_info(
                mach_task_self(),
                MACH_TASK_BASIC_INFO as task_flavor_t,
                &mut info as *mut _ as *mut i32,
                &mut count,
            )
        };
        if kr == 0 { info.resident_size } else { 0 }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(content) = std::fs::read_to_string("/proc/self/statm")
            && let Some(rss_pages) = content.split_whitespace().nth(1)
            && let Ok(pages) = rss_pages.parse::<u64>()
        {
            return pages * 4096;
        }
        0
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        0
    }
}

struct ResourceSnapshot {
    peak_rss_mb: f64,
    cpu_pct: f64,
}

struct ResourceSampler {
    peak_rss: Arc<AtomicU64>,
    baseline_rss: f64,
    baseline_cpu: f64,
    start: Instant,
    cancel: CancellationToken,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl ResourceSampler {
    fn start() -> Self {
        let baseline_rss = current_rss_bytes() as f64 / (1024.0 * 1024.0);
        let baseline_cpu = current_cpu_secs();
        let peak_rss = Arc::new(AtomicU64::new(current_rss_bytes()));
        let cancel = CancellationToken::new();

        let peak = peak_rss.clone();
        let token = cancel.clone();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = token.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {
                        let rss = current_rss_bytes();
                        peak.fetch_max(rss, Ordering::Relaxed);
                    }
                }
            }
        });

        Self {
            peak_rss,
            baseline_rss,
            baseline_cpu,
            start: Instant::now(),
            cancel,
            handle: Some(handle),
        }
    }

    async fn stop(mut self) -> ResourceSnapshot {
        self.cancel.cancel();
        if let Some(h) = self.handle.take() {
            let _ = h.await;
        }

        let peak_rss_mb = self.peak_rss.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0);
        let rss_delta = (peak_rss_mb - self.baseline_rss).max(0.0);

        let wall_secs = self.start.elapsed().as_secs_f64();
        let cpu_delta = current_cpu_secs() - self.baseline_cpu;
        let cpu_pct = if wall_secs > 0.0 {
            (cpu_delta / wall_secs) * 100.0
        } else {
            0.0
        };

        ResourceSnapshot {
            peak_rss_mb: rss_delta,
            cpu_pct,
        }
    }
}

// ── Handler ─────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct StressTestHandler {
    epoch: Instant,
    processed: Arc<AtomicU64>,
    recorder: Arc<LatencyRecorder>,
    profile: HandlerProfile,
    /// Return [`Outcome::Reject`] instead of `Ack`. Used only by the
    /// unmeasured fill phase of the DLQ-drain flow, which needs every message
    /// to land in the DLQ before the drain is timed.
    reject: bool,
    /// When set, a message carrying [`SENTINEL_ID`] is a readiness probe: it
    /// bumps this counter and is acked immediately — no simulated work, no
    /// latency record, no `processed` increment — so warmup deliveries can
    /// never leak into the measurement, even mid-flight.
    attach: Option<Arc<AtomicU64>>,
    /// Measure latency from this handler's own `epoch` instead of from the
    /// message's embedded `published_at_ns`. The DLQ drain needs this: its
    /// messages were stamped against the fill phase's epoch, so subtracting
    /// them from a fresh drain-phase clock compares two unrelated `Instant`
    /// bases and saturates to zero. With the flag, `dispatch` is "drain start →
    /// handler entry" and `e2e` is "drain start → handler completion".
    epoch_relative: bool,
    /// Whether this worker has bumped its attach flag yet. Any message is
    /// evidence that the worker is assigned and polling, not only a
    /// sentinel: on a drain the corpus sits ahead of the sentinels, so
    /// waiting for one would hold the barrier until the worker had drained
    /// its share. Per handler, so the flag is bumped once, not per message.
    attached: Arc<AtomicBool>,
    /// The drain's unique-completion tracker, on a drain scenario. See
    /// [`DrainTracker`].
    drain: Option<Arc<DrainTracker>>,
}

impl StressTestHandler {
    fn new(
        epoch: Instant,
        processed: Arc<AtomicU64>,
        recorder: Arc<LatencyRecorder>,
        profile: HandlerProfile,
    ) -> Self {
        Self {
            epoch,
            processed,
            recorder,
            profile,
            reject: false,
            attach: None,
            epoch_relative: false,
            attached: Arc::new(AtomicBool::new(false)),
            drain: None,
        }
    }

    fn with_attach_counter(mut self, attach: Arc<AtomicU64>) -> Self {
        self.attach = Some(attach);
        self
    }

    fn with_drain_tracker(mut self, tracker: Arc<DrainTracker>) -> Self {
        self.drain = Some(tracker);
        self
    }

    fn rejecting(mut self) -> Self {
        self.reject = true;
        self
    }

    fn epoch_relative(mut self) -> Self {
        self.epoch_relative = true;
        self
    }

    async fn simulate_work(&self) {
        match self.profile {
            HandlerProfile::Zero => {}
            HandlerProfile::Fast => {
                let delay_ms = rand::rng().random_range(1..=5);
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            HandlerProfile::Slow => {
                let delay_ms = rand::rng().random_range(50..=300);
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            HandlerProfile::Heavy => {
                let delay_ms = rand::rng().random_range(1000..=5000);
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
        }
    }

    /// Whether `id` is a readiness sentinel rather than corpus. Only true when
    /// this handler is carrying an attach flag: outside a readiness barrier
    /// there is nowhere to record the probe, and silently dropping a message
    /// would understate the drain instead of measuring it.
    fn is_sentinel(&self, id: u64) -> bool {
        self.attach.is_some() && id == SENTINEL_ID
    }

    /// Bump the worker's attach flag the first time any message reaches
    /// this handler. Idempotent per handler; a no-op without a flag.
    fn note_attached(&self) {
        if let Some(attach) = &self.attach
            && !self.attached.swap(true, Ordering::Relaxed)
        {
            attach.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn observe(&self, id: u64, received_at: u64, published_at_ns: u64) {
        self.processed.fetch_add(1, Ordering::Relaxed);
        // A drain's percentiles would be backlog residency, not latency, and
        // nothing publishes them — while recording six million of them is
        // harness work inside the very window that measures the ceiling. The
        // completion tracker is all a drain records per message.
        if let Some(drain) = &self.drain {
            drain.record(id);
            return;
        }
        let base = if self.epoch_relative {
            0
        } else {
            published_at_ns
        };
        let acked_at = self.epoch.elapsed().as_nanos() as u64;
        self.recorder.record(LatencyRecord {
            enqueue_to_receive_ns: received_at.saturating_sub(base),
            enqueue_to_ack_ns: acked_at.saturating_sub(base),
        });
    }
}

// One impl covers all three topics: they differ only in topology, and every
// one of them carries `StressTestMsg`.
impl<T> MessageHandler<T> for StressTestHandler
where
    T: Topic<Message = StressTestMsg>,
{
    type Context = ();

    async fn handle(&self, msg: StressTestMsg, _meta: MessageMetadata, _: &()) -> Outcome {
        self.note_attached();
        if self.is_sentinel(msg.id) {
            return Outcome::Ack;
        }
        let received_at = self.epoch.elapsed().as_nanos() as u64;
        self.simulate_work().await;
        self.observe(msg.id, received_at, msg.published_at_ns);
        if self.reject {
            Outcome::Reject
        } else {
            Outcome::Ack
        }
    }

    // `run_dlq` dispatches here, not to `handle` — the DLQ drain flow is
    // measured entirely through this method.
    async fn handle_dead(&self, msg: StressTestMsg, _meta: DeadMessageMetadata, _: &()) {
        let received_at = self.epoch.elapsed().as_nanos() as u64;
        self.simulate_work().await;
        self.observe(msg.id, received_at, msg.published_at_ns);
    }
}

/// Batch counterpart of [`StressTestHandler`], for the batch consume flow.
#[derive(Clone)]
pub struct StressBatchHandler {
    inner: StressTestHandler,
}

impl StressBatchHandler {
    pub fn new(inner: StressTestHandler) -> Self {
        Self { inner }
    }
}

impl<T> BatchMessageHandler<T> for StressBatchHandler
where
    T: Topic<Message = StressTestMsg>,
{
    type Context = ();

    async fn handle_batch(
        &self,
        messages: Vec<(StressTestMsg, MessageMetadata)>,
        _: &(),
    ) -> Outcome {
        let received_at = self.inner.epoch.elapsed().as_nanos() as u64;
        // Same split as `handle`: a readiness sentinel bumps the attach flag
        // and nothing else. A batch straddling the barrier is the normal case
        // — the last warmup round's sentinels and the first corpus chunk
        // arrive together — so without this the barrier's own traffic is
        // counted as drained corpus and recorded as latency. Settled before
        // the simulated work so a sentinel-only batch pays none of it.
        self.inner.note_attached();
        let corpus = messages
            .iter()
            .filter(|(msg, _)| !self.inner.is_sentinel(msg.id))
            .count();
        if corpus == 0 {
            return Outcome::Ack;
        }
        // One simulated unit of work per batch, not per message: a batch
        // handler exists precisely so the per-message cost is amortised, and
        // sleeping per message would measure the sleep rather than batching.
        self.inner.simulate_work().await;
        for (msg, _) in &messages {
            if !self.inner.is_sentinel(msg.id) {
                self.inner.observe(msg.id, received_at, msg.published_at_ns);
            }
        }
        Outcome::Ack
    }
}

// ── Backend-supplied flow drivers ───────────────────────────────────────────

/// Purge closure — invoked between scenarios to clear **the topology the next
/// scenario will run against**, handed in as the argument. Three topologies
/// are in play (`StressTestTopic`, `StressSeqTopic`, `StressBroadcastTopic`)
/// and each owns distinct physical resources — main queue, DLQ, hold queues,
/// per-shard queues — so a purge hard-wired to one queue name leaves the other
/// two accumulating leftovers across scenarios. The wrapper derives every
/// physical name from the topology's accessors (`queue()`, `dlq()`,
/// `hold_queues()`, `sequencing()`), and returns `Err` when a clean starting
/// state cannot be established, which fails the scenario rather than measuring
/// a contaminated one. Default is a no-op via [`noop_purge`] — correct only
/// for InMemory, where a fresh client per scenario means fresh queues.
pub type PurgeFn = Box<
    dyn Fn(&'static QueueTopology) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

pub fn noop_purge() -> PurgeFn {
    Box::new(|_topology| Box::pin(async { Ok(()) }))
}

/// Drive one backend's DLQ drain.
///
/// This cannot be generic: `run_dlq` lives on the crate-private `ConsumerImpl`
/// trait and is only reachable through each backend's concrete consumer
/// struct. The client is handed in rather than captured so the drain runs
/// against the *same* connection the fill phase used — which is the only way
/// InMemory works at all, since its queues live inside the client.
///
/// The future resolves to `Err` when the drain loop itself fails (connection,
/// commit, routing), so the scenario reports the real cause instead of
/// hanging on a counter that will never reach its target.
///
/// The token is the scenario's stop signal. `run_dlq` takes no per-call
/// shutdown token on any backend, and what actually stops it varies: most
/// exit when their client closes (which the teardown does), but Redis's is
/// documented to run until its task is aborted and cannot observe a close at
/// all. A closure whose backend has no close-driven exit selects on the
/// token; one that stops on close may ignore it. Either way the driver must
/// return promptly once the teardown fires both signals — the harness only
/// falls back to aborting a driver that responds to neither.
/// Build a fresh client for one paced producer of the offered-load ladder.
///
/// Every `Publisher<B>` cloned from one client shares that client's
/// connection — on Kafka, one librdkafka producer instance — so cloning the
/// driver's publisher N times offers no more than one producer can push
/// (~260k msg/s at 64 B on the committed host), and every consume cell above
/// that reads `producer_bound`. A backend whose publisher is bounded per
/// connection supplies this so each producer task publishes over its own;
/// the harness closes every client it obtains once the rung is over.
///
/// Deliberately absent on the in-process backend: its queues live inside the
/// client, so a second client is a second, empty broker.
pub type ProducerClientFn<B> = Box<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<<B as Backend>::Client, String>> + Send>>
        + Send
        + Sync,
>;

pub type DlqDrainFn<B> = Box<
    dyn Fn(
            <B as Backend>::Client,
            StressTestHandler,
            CancellationToken,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Report the DLQ's current depth for [`StressTestTopic`].
///
/// On most backends a `Reject` publishes to the DLQ before acking, so the
/// fill's handler-invocation count equals the DLQ population. The SQS runner
/// supplies this anyway: a dead letter its DLQ refused puts the message back
/// on the queue, so the invocation counter counts *attempts* (with
/// duplicates). When this closure is supplied, the fill phase additionally
/// polls it until the DLQ actually holds the scenario's messages before the
/// drain is timed.
pub type DlqDepthFn =
    Box<dyn Fn() -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send>> + Send + Sync>;

/// Declare [`StressTestTopic`] sized for a scenario's consumer count.
///
/// Kafka needs this: the generic declare creates the topic with its default
/// partition count (8), and any consumer past that count is assigned no
/// partition at all — it polls forever and receives nothing, while the row
/// counts it as a worker.
///
/// Used by **both** the batch and the supervisor drivers. It was originally
/// batch-only, which left `consume_parallel` at 16 consumers running 8 real
/// workers behind a row that claimed 16. Nothing surfaced that until the
/// readiness barrier refused to start a window with half the group unassigned;
/// before it, the eight idle pollers were invisible and their absence was
/// simply folded into the throughput number.
///
/// The consumer-group driver does not need it: registering a group declares
/// with partitions sized to the config's `max_consumers`.
pub type ConsumeTopologyFn<B> = Box<
    dyn Fn(<B as Backend>::Client, u16) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Deliver one encoded readiness sentinel to every worker of `topic` in a way
/// the generic publisher cannot.
///
/// Called once per barrier round with the topic's queue name and the sentinel
/// already encoded by the topic's own codec, so the backend only decides
/// *where* it goes. Kafka needs this: its publisher submits a round
/// concurrently and librdkafka sticks every null-key record of that round to a
/// single partition, so a round reaches one member of the group rather than a
/// random spread, and covering N members takes on the order of N·log N rounds.
/// The Kafka probe writes one sentinel to every partition instead, which
/// reaches every assigned member in one round. Backends whose queue dispatches
/// to competing consumers need no probe.
pub type ReadinessProbeFn = Box<
    dyn Fn(&'static str, Vec<u8>) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Drive one backend's batch consume. Supplied by the backends implementing
/// `HasBatchConsumption` (that trait's doc comment is the per-backend list);
/// the absence of this closure is what makes `consume_batch` unsupported
/// elsewhere rather than something to fake.
/// Invoked once per scenario consumer, so the closure must be re-callable.
/// The [`BatchOptions`] are the scenario's — the wrapper must hand them to
/// the backend's batch primitive, not re-derive its own. Errors surface
/// exactly as for [`DlqDrainFn`].
///
/// The token is the scenario's stop signal: the closure must return promptly
/// once it fires, shutting its consumer down cleanly. On Kafka a clean close
/// sends the group's LeaveGroup at once, where an aborted member lingers in
/// the group until the session timeout and poisons the next scenario's purge.
/// The harness only falls back to aborting a driver that ignores the token
/// past a grace period.
pub type BatchConsumeFn<B> = Box<
    dyn Fn(
            <B as Backend>::Client,
            StressBatchHandler,
            BatchOptions,
            CancellationToken,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Knobs a backend binary supplies to the harness.
pub struct HarnessConfig<B: Backend> {
    pub backend_name: &'static str,
    /// Upper bound for computed default prefetch (e.g. SQS caps at 10).
    pub prefetch_cap: u16,
    /// Upper bound on a `consume_batch` scenario's `max_batch_size`, where the
    /// backend's batch primitive refuses anything larger. `None` for the
    /// backends that accept the harness's cross-backend sizes as-is.
    ///
    /// Applied in [`build_scenarios`], not by the wrapper's own
    /// `BatchConsumeFn`: the scenario's [`BatchOptions`] are what the driver
    /// runs *and* what the result row records, so clamping at construction is
    /// what keeps those two from claiming different batch sizes. Clamping in
    /// the closure instead would run a 10-message batch under a row saying
    /// 500 — a chart silently comparing unequal batches, which is the whole
    /// thing this exists to prevent.
    pub batch_size_cap: Option<NonZeroUsize>,
    /// The most backlog, in bytes (`lag x payload_bytes`), an offered-load rung
    /// may build before its producers are stopped and the rung recorded as
    /// not sustained. An unsustained rung's backlog is resident on the broker:
    /// at 64 KiB and 25 000/s a rung offers 1.6 GB/s, and Redis stopped
    /// answering under it. `--load-backlog-max-bytes` overrides the default,
    /// [`DEFAULT_LOAD_BACKLOG_MAX_BYTES`].
    pub load_backlog_cap_bytes: u64,
    /// Maximum batch size for `publish_batch` (some backends have SDK limits).
    pub publish_chunk_size: usize,
    /// Drain the main queue between scenarios.
    pub purge: PurgeFn,
    /// Identity of the broker under test, for the results provenance.
    pub broker: BrokerInfo,
    /// Whether an absolute throughput number from this run is safe to
    /// publish. `false` for SQS on the AWS Emulator, which measures the emulator.
    pub representative: bool,
    pub dlq_drain: Option<DlqDrainFn<B>>,
    /// See [`DlqDepthFn`] — required only where dead-lettering is
    /// asynchronous (SQS).
    pub dlq_depth: Option<DlqDepthFn>,
    pub batch_consume: Option<BatchConsumeFn<B>>,
    /// See [`ConsumeTopologyFn`] — required only where the generic declare
    /// under-partitions for the consumer count (Kafka).
    pub consume_topology: Option<ConsumeTopologyFn<B>>,
    /// See [`ReadinessProbeFn`] — required only where the generic publisher
    /// cannot spread a round across the group's workers (Kafka).
    pub readiness_probe: Option<ReadinessProbeFn>,
    /// How many workers this backend actually runs for the FIFO flow. Most
    /// backends spawn one worker per routing shard ([`SEQ_SHARDS`]); Kafka
    /// runs a single FIFO task over every assigned partition, so its
    /// wrapper sets 1. The scenario's `consumers` and message volume are
    /// derived from this so the row describes the topology that ran.
    pub fifo_workers: u16,
    /// See [`ProducerClientFn`] — supplied where one connection cannot offer
    /// the top of the ladder (Kafka).
    pub producer_client: Option<ProducerClientFn<B>>,
    /// The most messages a queue on this backend can hold with no consumer
    /// draining it, when the backend bounds that at all. A drain scenario
    /// publishes its whole corpus before any consumer starts, so a corpus
    /// above this would block the fill forever; the selection refuses it
    /// instead. `None` for brokers, which spill to disk.
    pub prefill_capacity: Option<u64>,
    /// See [`QueueLimits`]: set where the broker refuses or drops messages
    /// past a per-queue size. A drain corpus past them is refused, the
    /// harness's own DLQ corpus is capped to them, and a rung's backlog stops
    /// at them.
    pub queue_limits: Option<QueueLimits>,
    /// Cells that hold a backlog in one queue — drains, offered-load rungs,
    /// the publish cells and the DLQ drain — are dropped above this payload,
    /// with the reason:
    /// where too few messages of that size fit the queue to measure.
    pub backlog_payload_limit: Option<(usize, &'static str)>,
    /// The flows this backend cannot run, each with the reason recorded in
    /// `unsupported[]`. Declared by the wrapper, which is the only place that
    /// knows the backend's own refusals; see [`HarnessConfig::unsupported`].
    pub unsupported: Vec<Unsupported>,
    /// The spelling this backend's rows give the plain `run` measurement:
    /// `consume_parallel`, or `supervisor` on SQS. The other spelling is
    /// dropped with a printed reason rather than measured twice.
    pub parallel_flow: Flow,
    /// Why this backend writes no drain row, when it writes none. Set where
    /// the broker keeps nothing for a consumer that is not yet listening, so
    /// a corpus published before the consumers start is never delivered; the
    /// consume flows then run the offered-load ladder alone.
    pub drainless: Option<&'static str>,
    /// See [`BroadcastDriver`] — set by [`HarnessConfig::with_broadcast`] on
    /// a backend the supervisor entry point drives.
    broadcast: Option<BroadcastDriver<B>>,
    _backend: std::marker::PhantomData<fn() -> B>,
}

impl<B: Backend> HarnessConfig<B> {
    pub fn new(backend_name: &'static str) -> Self {
        Self {
            backend_name,
            prefetch_cap: 100,
            batch_size_cap: None,
            load_backlog_cap_bytes: DEFAULT_LOAD_BACKLOG_MAX_BYTES,
            publish_chunk_size: 1000,
            purge: noop_purge(),
            broker: BrokerInfo {
                name: backend_name.to_string(),
                version: "unknown".to_string(),
                deployment: "unknown".to_string(),
            },
            representative: true,
            dlq_drain: None,
            dlq_depth: None,
            batch_consume: None,
            consume_topology: None,
            readiness_probe: None,
            fifo_workers: SEQ_SHARDS,
            producer_client: None,
            prefill_capacity: None,
            queue_limits: None,
            backlog_payload_limit: None,
            unsupported: Vec::new(),
            parallel_flow: Flow::ConsumeParallel,
            drainless: None,
            broadcast: None,
            _backend: std::marker::PhantomData,
        }
    }

    /// Declare `flow` a capability hole of this backend: it is never run, and
    /// `reason` is what `unsupported[]` records for it. State the backend's
    /// own refusal, not a paraphrase.
    pub fn unsupported(mut self, flow: Flow, reason: &str) -> Self {
        self.unsupported.push(Unsupported {
            flow: flow.as_str().to_string(),
            reason: reason.to_string(),
        });
        self
    }

    /// Spell this backend's plain `run` measurement `supervisor` — the
    /// results schema's name for it on SQS.
    pub fn with_supervisor_spelling(mut self) -> Self {
        self.parallel_flow = Flow::Supervisor;
        self
    }

    /// See [`HarnessConfig::drainless`].
    pub fn without_drain(mut self, reason: &'static str) -> Self {
        self.drainless = Some(reason);
        self
    }

    pub fn with_prefill_capacity(mut self, capacity: u64) -> Self {
        self.prefill_capacity = Some(capacity);
        self
    }

    /// See [`HarnessConfig::queue_limits`].
    pub fn with_queue_limits(mut self, messages: u64, bytes: u64) -> Self {
        self.queue_limits = Some(QueueLimits { messages, bytes });
        self
    }

    /// See [`HarnessConfig::backlog_payload_limit`].
    pub fn without_backlog_cells_above(
        mut self,
        payload_bytes: usize,
        reason: &'static str,
    ) -> Self {
        self.backlog_payload_limit = Some((payload_bytes, reason));
        self
    }

    fn backlog_cap(&self) -> BacklogCap {
        BacklogCap {
            bytes: self.load_backlog_cap_bytes,
            queue: self.queue_limits,
        }
    }

    pub fn with_prefetch_cap(mut self, cap: u16) -> Self {
        self.prefetch_cap = cap;
        self
    }

    /// See [`HarnessConfig::batch_size_cap`]. A bench-harness-only accommodation:
    /// the backend's own refusal stays exactly as shipped, and it is this
    /// harness — whose scenario sizes are shared across six backends — that
    /// has to fit itself to the smallest of them.
    pub fn with_batch_size_cap(mut self, cap: NonZeroUsize) -> Self {
        self.batch_size_cap = Some(cap);
        self
    }

    /// See [`HarnessConfig::load_backlog_cap_bytes`].
    pub fn with_load_backlog_cap_bytes(mut self, cap: u64) -> Self {
        self.load_backlog_cap_bytes = cap;
        self
    }

    pub fn with_publish_chunk_size(mut self, chunk: usize) -> Self {
        self.publish_chunk_size = chunk;
        self
    }

    pub fn with_purge(mut self, purge: PurgeFn) -> Self {
        self.purge = purge;
        self
    }

    pub fn with_broker(mut self, name: &str, version: &str, deployment: &str) -> Self {
        self.broker = BrokerInfo {
            name: name.to_string(),
            version: version.to_string(),
            deployment: deployment.to_string(),
        };
        self
    }

    /// Mark this backend's absolute numbers as unsafe to publish.
    pub fn not_representative(mut self) -> Self {
        self.representative = false;
        self
    }

    pub fn with_dlq_drain(mut self, f: DlqDrainFn<B>) -> Self {
        self.dlq_drain = Some(f);
        self
    }

    pub fn with_dlq_depth(mut self, f: DlqDepthFn) -> Self {
        self.dlq_depth = Some(f);
        self
    }

    pub fn with_batch_consume(mut self, f: BatchConsumeFn<B>) -> Self {
        self.batch_consume = Some(f);
        self
    }

    pub fn with_consume_topology(mut self, f: ConsumeTopologyFn<B>) -> Self {
        self.consume_topology = Some(f);
        self
    }

    pub fn with_readiness_probe(mut self, f: ReadinessProbeFn) -> Self {
        self.readiness_probe = Some(f);
        self
    }

    pub fn with_fifo_workers(mut self, workers: u16) -> Self {
        self.fifo_workers = workers.max(1);
        self
    }

    pub fn with_producer_client(mut self, f: ProducerClientFn<B>) -> Self {
        self.producer_client = Some(f);
        self
    }
}

impl<B: Backend + HasBroadcast> HarnessConfig<B> {
    /// Let [`run_supervisor_scenarios`] drive the `broadcast` flow. The
    /// group entry point needs no such call: its `HasBroadcast` bound
    /// already reaches the driver.
    pub fn with_broadcast(mut self) -> Self {
        self.broadcast = Some(drive_broadcast::<B>);
        self
    }
}

/// A scenario's `connect`, boxed so a driver stored as a plain function
/// pointer can take it.
type DynConnect<'a, B> = dyn Fn() -> Pin<Box<dyn Future<Output = <B as Backend>::Client>>> + 'a;

/// The broadcast driver, captured where `B: HasBroadcast` is in scope.
///
/// [`run_supervisor_scenarios`] cannot carry a `HasBroadcast` bound, or SQS
/// could not use it; a function pointer monomorphised by
/// [`HarnessConfig::with_broadcast`] carries the capability instead, so a
/// backend without it has no way to name the driver.
type BroadcastDriver<B> =
    for<'a> fn(
        &'a HarnessConfig<B>,
        &'a Scenario,
        &'a CancellationToken,
        &'a DynConnect<'a, B>,
    ) -> Pin<Box<dyn Future<Output = Result<ScenarioMetrics, String>> + 'a>>;

fn drive_broadcast<'a, B: Backend + HasBroadcast>(
    hcfg: &'a HarnessConfig<B>,
    scenario: &'a Scenario,
    cancel: &'a CancellationToken,
    connect: &'a DynConnect<'a, B>,
) -> Pin<Box<dyn Future<Output = Result<ScenarioMetrics, String>> + 'a>> {
    Box::pin(run_scenario_broadcast(hcfg, scenario, cancel, connect))
}

// ── Scenario execution ──────────────────────────────────────────────────────

struct ScenarioMetrics {
    throughput: f64,
    latencies: LatencyPercentiles,
    peak_rss_mb: f64,
    cpu_pct: f64,
    duration_secs: f64,
    /// The fixed setup cost this scenario excluded from `duration_secs`, or
    /// `None` when its driver does not separate the two. See [`WindowSplit`].
    setup_secs: Option<f64>,
    /// The offered-load rung's account, on a scenario that ran one.
    load: Option<LoadResult>,
    /// The drain's account, on a scenario that ran one.
    drain: Option<DrainResult>,
}

fn default_prefetch(messages: u64, consumers: u16, cap: u16) -> u16 {
    (messages / consumers as u64).clamp(1, cap as u64) as u16
}

/// Lazily build the scenario's messages one publish chunk at a time, so at
/// most `chunk_size × payload_bytes` is ever resident. Materialising the
/// whole corpus up front put the moderate 32-consumer 64 KiB scenario at
/// ~10 GiB before the first publish — an OOM staged inside the measurement
/// window, with the staging buffer's RSS and allocation time billed to the
/// backend. `published_at_ns` is stamped once per chunk, after the
/// chunk's payloads are cloned and immediately before its publish call, so
/// allocation cost is never measured as queue latency.
fn message_chunks(
    messages: u64,
    payload_bytes: usize,
    epoch: Instant,
    chunk_size: usize,
) -> impl Iterator<Item = Vec<StressTestMsg>> {
    let payload = payload_of(payload_bytes);
    let chunk_size = chunk_size.max(1) as u64;
    let mut next_id = 0u64;
    std::iter::from_fn(move || {
        if next_id >= messages {
            return None;
        }
        let end = next_id.saturating_add(chunk_size).min(messages);
        let mut chunk: Vec<StressTestMsg> = (next_id..end)
            .map(|id| StressTestMsg {
                id,
                published_at_ns: 0,
                payload: payload.clone(),
            })
            .collect();
        // One stamp for the whole chunk, taken after the payload clones:
        // stamping per message during construction billed up to a chunk's
        // worth of allocation (64 MiB at the largest tier) to the earliest
        // messages as broker dispatch latency.
        let stamp = epoch.elapsed().as_nanos() as u64;
        for msg in &mut chunk {
            msg.published_at_ns = stamp;
        }
        next_id = end;
        Some(chunk)
    })
}

// ── Offered load ────────────────────────────────────────────────────────────

/// How far under the offered rate the producer may land and still count as
/// having held it. Below it the consumers were never offered the rate the row
/// names — see [`load_verdicts`] for what that means with and without a
/// consumer backlog.
pub const LOAD_PRODUCER_FLOOR: f64 = 0.95;
/// The share of the window's published messages the consumers may have been
/// behind by — when the window closed, and at the worst moment inside it —
/// for the rung to be `sustained`. A backlog that formed mid-window and was
/// cleared by the end still spent its residency in the dispatch percentiles,
/// so the peak is held to the same bound as the end.
pub const LOAD_SUSTAINED_MAX_LAG_RATIO: f64 = 0.05;
/// How long the consumers get to drain the residual backlog after the
/// producer stops before the rung is failed outright rather than measured.
const LOAD_DRAIN_GRACE: Duration = Duration::from_secs(60);
/// How often the window's lag is sampled for `peak_lag`.
const LOAD_LAG_SAMPLE: Duration = Duration::from_millis(50);
/// How long a rung stopped by the backlog cap waits for the consumers to work
/// off what was published before moving on. The cap bounds the backlog's
/// bytes, not the time slow consumers take to clear it; what is left after
/// this is the next cell's purge's business, and the measurement stands.
const LOAD_CAPPED_DRAIN_GRACE: Duration = Duration::from_secs(5);
/// A paced producer's idle sleep while it is ahead of its credit line.
const LOAD_PACE_SLEEP: Duration = Duration::from_millis(1);

/// What one offered-load rung measured, before it is stamped on a row as
/// [`LoadResult`].
#[derive(Debug, Clone, Copy, PartialEq)]
struct LoadOutcome {
    /// Messages the producer had published when the window closed. The window
    /// closes once every producer has returned from its last chunk, so this
    /// is every message the rung published.
    published_at_window_end: u64,
    /// Every message the producer published; equal to
    /// `published_at_window_end`, kept as its own field because the row's
    /// `messages` is defined as it.
    published: u64,
    processed_at_window_end: u64,
    peak_lag: u64,
    /// The backlog cap stopped the producers before the nominal window ran
    /// out; the rung is not sustained by definition and its window is the
    /// time it actually ran.
    backlog_capped: bool,
    /// The window as measured, from `start` to the sample that closed it.
    window: Duration,
    /// Seconds from the window closing to the last published message being
    /// processed.
    drain_secs: f64,
}

/// The two verdicts a rung's numbers settle — `(producer_bound, sustained)` —
/// derived in one place so [`validate_run`] re-derives exactly what
/// [`LoadResult::of`] stamped.
///
/// Two facts feed them: whether the producer held the offered rate, and
/// whether the consumers ended the window keeping up with what was actually
/// published. `sustained` needs both. `producer_bound` is a producer shortfall
/// *with* the consumers keeping up — the producer was the limit, and the row
/// says nothing about the consumers. A shortfall where the consumers also fell
/// behind is neither: the consumers were offered more than they processed, so
/// their rate is a real ceiling, whatever stopped the producer short (on the
/// in-process backend a full queue blocks the publisher — the consumers'
/// backlog is what throttled it).
fn load_verdicts(
    offered_msg_per_sec: u64,
    achieved_publish_msg_per_sec: f64,
    published_at_window_end: u64,
    lag_at_window_end: u64,
    peak_lag: u64,
) -> (bool, bool) {
    let producer_held_rate =
        achieved_publish_msg_per_sec >= LOAD_PRODUCER_FLOOR * offered_msg_per_sec as f64;
    let max_lag = LOAD_SUSTAINED_MAX_LAG_RATIO * published_at_window_end as f64;
    let consumers_kept_up = lag_at_window_end as f64 <= max_lag && peak_lag as f64 <= max_lag;
    (
        !producer_held_rate && consumers_kept_up,
        producer_held_rate && consumers_kept_up,
    )
}

/// One paced producer: publishes its share of the rung's rate until the
/// window closes.
///
/// Pacing is by credit, not by tick: at any instant the producer owes
/// `elapsed × rate` messages and publishes the shortfall, capped at the
/// backend's publish chunk. A slow publish therefore grows the next chunk
/// instead of being forgotten, so a producer that *can* hold the rate does
/// so exactly, and one that cannot shows the shortfall in
/// `achieved_publish_msg_per_sec` rather than hiding it in a drifting
/// schedule.
#[allow(clippy::too_many_arguments)]
async fn pace_producer<B, T>(
    publisher: shove::Publisher<B>,
    rate_msg_per_sec: f64,
    window: Duration,
    start: Instant,
    epoch: Instant,
    payload_bytes: usize,
    chunk_size: usize,
    claimed: Arc<AtomicU64>,
    published: Arc<AtomicU64>,
    next_id: Arc<AtomicU64>,
    cancel: CancellationToken,
) -> Result<(), String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    let payload = payload_of(payload_bytes);
    let mut sent: u64 = 0;
    loop {
        let elapsed = start.elapsed();
        if elapsed >= window || cancel.is_cancelled() {
            return Ok(());
        }
        let due = (elapsed.as_secs_f64() * rate_msg_per_sec) as u64;
        let backlog = due.saturating_sub(sent);
        if backlog == 0 {
            tokio::time::sleep(LOAD_PACE_SLEEP).await;
            continue;
        }
        let n = backlog.min(chunk_size.max(1) as u64);
        let first = next_id.fetch_add(n, Ordering::Relaxed);
        // Counted as claimed before the publish call: a backend that enqueues
        // a chunk incrementally lets the consumers see part of it before the
        // call returns, so the lag sampler measures against what has been
        // handed to the publisher, not only what it has acknowledged.
        claimed.fetch_add(n, Ordering::Relaxed);
        // Stamped once per chunk, immediately before the publish call, for
        // the same reason `message_chunks` does: allocation is not latency.
        let published_at_ns = epoch.elapsed().as_nanos() as u64;
        let chunk: Vec<StressTestMsg> = (0..n)
            .map(|i| StressTestMsg {
                id: first.saturating_add(i),
                published_at_ns,
                payload: payload.clone(),
            })
            .collect();
        publisher
            .publish_batch::<T>(&chunk)
            .await
            .map_err(|e| format!("publish_batch: {e}"))?;
        sent = sent.saturating_add(n);
        published.fetch_add(n, Ordering::Relaxed);
    }
}

/// Run one offered-load rung against consumers that are already assigned and
/// polling: `rung.producers` paced tasks publish `rung.rate_msg_per_sec`
/// between them for `rung.window_secs`, this task samples the lag meanwhile,
/// and once the producers stop the residual backlog is drained (within
/// [`LOAD_DRAIN_GRACE`]) so the next scenario starts clean.
///
/// The producers are ordinary tasks on the harness's multi-threaded runtime,
/// so they run in parallel with the consumers rather than interleaved with
/// them; whether they were starved is visible on the row as
/// `achieved_publish_msg_per_sec`, never hidden.
#[allow(clippy::too_many_arguments)]
async fn run_offered_load<B, T>(
    pool: ProducerPool<B>,
    rung: LoadRung,
    payload_bytes: usize,
    backlog_cap: BacklogCap,
    epoch: Instant,
    start: Instant,
    processed: &AtomicU64,
    chunk_size: usize,
    cancel: &CancellationToken,
    drivers: Option<&mut tokio::task::JoinSet<Result<(), String>>>,
) -> Result<LoadOutcome, String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    // The pool was acquired by the driver before the readiness barrier, so
    // connecting is never inside the window; every client in it is closed
    // after the rung whatever its outcome.
    let (publishers, clients) = pool;
    let outcome = run_offered_load_with::<B, T>(
        publishers,
        rung,
        payload_bytes,
        backlog_cap,
        epoch,
        start,
        processed,
        chunk_size,
        cancel,
        drivers,
    )
    .await;
    close_clients::<B>(clients).await;
    outcome
}

/// `drivers`, where the driver supplies its consumer tasks, is watched
/// through the window: a consumer that dies mid-rung fails the rung with its
/// cause, since the survivors' rate would otherwise be published under the
/// row's full worker count.
#[allow(clippy::too_many_arguments)]
async fn run_offered_load_with<B, T>(
    publishers: Vec<shove::Publisher<B>>,
    rung: LoadRung,
    payload_bytes: usize,
    backlog_cap: BacklogCap,
    epoch: Instant,
    start: Instant,
    processed: &AtomicU64,
    chunk_size: usize,
    cancel: &CancellationToken,
    mut drivers: Option<&mut tokio::task::JoinSet<Result<(), String>>>,
) -> Result<LoadOutcome, String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    let window = Duration::from_secs(rung.window_secs);
    let claimed = Arc::new(AtomicU64::new(0));
    let published = Arc::new(AtomicU64::new(0));
    let next_id = Arc::new(AtomicU64::new(0));
    let per_producer = rung.rate_msg_per_sec as f64 / publishers.len().max(1) as f64;
    let mut producers = tokio::task::JoinSet::new();
    for publisher in publishers {
        producers.spawn(pace_producer::<B, T>(
            publisher,
            per_producer,
            window,
            start,
            epoch,
            payload_bytes,
            chunk_size,
            claimed.clone(),
            published.clone(),
            next_id.clone(),
            cancel.clone(),
        ));
    }

    let mut peak_lag = 0u64;
    let mut backlog_capped = false;
    loop {
        let elapsed = start.elapsed();
        // Against what has been handed to the publisher: conservative by up
        // to one chunk per producer, never blind to a chunk the consumers
        // are already processing.
        let p = claimed.load(Ordering::Relaxed);
        let c = processed.load(Ordering::Relaxed);
        let lag = p.saturating_sub(c);
        peak_lag = peak_lag.max(lag);
        // An unsustained rung's backlog sits on the broker. Past the byte cap
        // the rung has already shown the consumers cannot keep up; letting
        // the producers run out the window only buries the broker (Redis
        // stopped answering under a 64 KiB rung at 25 000/s), and a broker
        // that stops answering takes every later cell with it. Stop here;
        // the lag makes the verdict "not sustained" and the ladder skips the
        // rungs above.
        if backlog_cap.reached(lag, payload_bytes) {
            producers.abort_all();
            backlog_capped = true;
            println!(
                "     load: backlog of {lag} messages x {payload_bytes} B passed the cap ({} B, \
                 queue limits {:?}) at {:.1}s — producers stopped, rung not sustained",
                backlog_cap.bytes,
                backlog_cap.queue,
                elapsed.as_secs_f64()
            );
            break;
        }
        if elapsed >= window {
            break;
        }
        if cancel.is_cancelled() {
            producers.abort_all();
            return Err("interrupted".to_string());
        }
        // A producer that dies mid-window fails the rung now, with its cause,
        // rather than after a window in which the offered rate was a lie; so
        // does a consumer driver, whose survivors would otherwise be published
        // under the row's full worker count.
        let sample = tokio::time::sleep(LOAD_LAG_SAMPLE.min(window.saturating_sub(elapsed)));
        let producer_outcome = match drivers.as_deref_mut() {
            Some(set) => {
                tokio::select! {
                    _ = sample => None,
                    Some(joined) = producers.join_next() => Some(joined),
                    Some(joined) = set.join_next() => {
                        producers.abort_all();
                        return Err(match joined {
                            Ok(Err(e)) => format!("consumer driver failed: {e}"),
                            Ok(Ok(())) => "consumer driver exited during the window".to_string(),
                            Err(e) => format!("consumer driver panicked: {e}"),
                        });
                    }
                }
            }
            None => {
                tokio::select! {
                    _ = sample => None,
                    Some(joined) = producers.join_next() => Some(joined),
                }
            }
        };
        match producer_outcome {
            None | Some(Ok(Ok(()))) => {}
            Some(Ok(Err(e))) => {
                producers.abort_all();
                return Err(format!("producer failed: {e}"));
            }
            Some(Err(e)) => {
                producers.abort_all();
                return Err(format!("producer task panicked: {e}"));
            }
        }
    }
    // The producers stop at the window's nominal end but each finishes the
    // chunk it has in flight, and a backend that enqueues a chunk
    // incrementally lets the consumers process part of it before the publish
    // call returns. The window therefore closes only once every producer has
    // returned, and both counts are read at that one instant — otherwise the
    // processed count could exceed the published one and a lag of zero would
    // be hiding messages the row never accounted for.
    // Bounded: a publish that never returns must fail the rung with its
    // counts, not hold the rest of the matrix.
    // The window is still open here, so a consumer driver that ends now is
    // watched exactly as it was during the nominal window.
    let boundary = tokio::time::sleep(LOAD_DRAIN_GRACE);
    tokio::pin!(boundary);
    // Producers stopped by the backlog cap were aborted, not asked to finish
    // their chunk: reap them and go straight to the drain.
    while backlog_capped && producers.join_next().await.is_some() {}
    loop {
        let driver_ended = async {
            match drivers.as_deref_mut() {
                Some(set) => set.join_next().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            joined = producers.join_next() => match joined {
                None => break,
                Some(Ok(Ok(()))) => {}
                Some(Ok(Err(e))) => {
                    producers.abort_all();
                    return Err(format!("producer failed: {e}"));
                }
                Some(Err(e)) => {
                    producers.abort_all();
                    return Err(format!("producer task panicked: {e}"));
                }
            },
            Some(joined) = driver_ended => {
                producers.abort_all();
                return Err(match joined {
                    Ok(Err(e)) => format!("consumer driver failed: {e}"),
                    Ok(Ok(())) => "consumer driver exited during the window".to_string(),
                    Err(e) => format!("consumer driver panicked: {e}"),
                });
            }
            _ = cancel.cancelled() => {
                producers.abort_all();
                return Err("interrupted".to_string());
            }
            _ = &mut boundary => {
                producers.abort_all();
                return Err(format!(
                    "a producer's last chunk did not return within {}s of the window's end \
                     ({} of {} claimed messages published)",
                    LOAD_DRAIN_GRACE.as_secs(),
                    published.load(Ordering::Relaxed),
                    claimed.load(Ordering::Relaxed)
                ));
            }
        }
    }
    let window_closed = Instant::now();
    let window_measured = window_closed.saturating_duration_since(start);
    let published = published.load(Ordering::Relaxed);
    let published_at_window_end = published;
    let processed_at_window_end = processed.load(Ordering::Relaxed);
    peak_lag = peak_lag.max(published_at_window_end.saturating_sub(processed_at_window_end));
    // The samples measured lag against chunks *claimed* by the producers,
    // conservative by up to a chunk each; a rung the cap stopped mid-chunk
    // never published some of those, and a lag larger than everything
    // published is not a lag the consumers ever faced (the document's
    // validation refuses such a row, and with it the whole write).
    peak_lag = peak_lag.min(published_at_window_end);

    let grace_for = if backlog_capped {
        LOAD_CAPPED_DRAIN_GRACE
    } else {
        LOAD_DRAIN_GRACE
    };
    let grace = tokio::time::sleep(grace_for);
    tokio::pin!(grace);
    loop {
        let c = processed.load(Ordering::Relaxed);
        if c >= published {
            break;
        }
        if cancel.is_cancelled() {
            return Err("interrupted".to_string());
        }
        tokio::select! {
            _ = &mut grace => {
                if backlog_capped {
                    // The measurement closed when the cap fired; the leftover
                    // is cleanup, and the next cell's purge does it.
                    println!(
                        "     load: {c} of {published} published messages processed within {}s of \
                         the cap; the rest is left to the next cell's purge",
                        grace_for.as_secs()
                    );
                    break;
                }
                return Err(format!(
                    "consumers processed {c} of {published} published messages within {}s of \
                     the producer stopping",
                    grace_for.as_secs()
                ));
            }
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }

    Ok(LoadOutcome {
        published_at_window_end,
        published,
        processed_at_window_end,
        peak_lag,
        backlog_capped,
        window: window_measured,
        drain_secs: window_closed.elapsed().as_secs_f64(),
    })
}

// ── Drain ───────────────────────────────────────────────────────────────────

/// How long a fill or a drain may go without its count advancing before the
/// scenario is failed rather than left hanging. A consumer that cannot see
/// the pre-published corpus would otherwise wait forever, and the harness
/// deliberately puts no deadline on a phase that *is* progressing.
const DRAIN_STALL: Duration = Duration::from_secs(60);
/// How often a fill's or a drain's progress is sampled.
const DRAIN_PROGRESS_SAMPLE: Duration = Duration::from_millis(50);

/// Unique-completion tracking for one drain.
///
/// Corpus ids are dense `0..corpus`, so each is one bit. A handler marks the
/// bit of every corpus message it completes; the first sighting is a unique
/// completion, a repeat is a redelivery. Completion is judged on the unique
/// count, never on invocations: the corpus sits in the broker during the
/// group's join rebalances, and Kafka's at-least-once delivery can redeliver
/// records whose offsets were not yet committed — an invocation counter would
/// reach the corpus size with records still unread, or overshoot it.
///
/// The handler whose first sighting takes the unique count to the end
/// target records the instant, so the measured window closes exactly where
/// the count crossed it rather than at the next sample.
pub struct DrainTracker {
    corpus: u64,
    end_target: u64,
    seen: Vec<AtomicU64>,
    unique: AtomicU64,
    closed_at: OnceLock<Instant>,
    /// The first message id at or beyond the corpus to arrive, if any: a
    /// foreign message on the queue, or a fill that published more than it
    /// was asked. Either invalidates the drain.
    fault: OnceLock<u64>,
}

impl DrainTracker {
    /// Allocates fallibly: a corpus the host cannot hold a bitmap for fails
    /// the scenario with the size it asked for instead of aborting the run.
    pub fn new(corpus: u64) -> Result<Self, String> {
        let words = usize::try_from(corpus.div_ceil(64)).map_err(|_| {
            format!(
                "a corpus of {corpus} messages needs a completion bitmap this host cannot index"
            )
        })?;
        let mut seen: Vec<AtomicU64> = Vec::new();
        seen.try_reserve_exact(words).map_err(|e| {
            format!(
                "cannot allocate the {words}-word completion bitmap for a corpus of {corpus}: {e}"
            )
        })?;
        seen.resize_with(words, || AtomicU64::new(0));
        Ok(Self {
            corpus,
            end_target: DrainPlan::end_target(corpus),
            seen,
            unique: AtomicU64::new(0),
            closed_at: OnceLock::new(),
            fault: OnceLock::new(),
        })
    }

    pub fn corpus(&self) -> u64 {
        self.corpus
    }

    pub fn end_target(&self) -> u64 {
        self.end_target
    }

    pub fn unique(&self) -> u64 {
        self.unique.load(Ordering::Acquire)
    }

    pub fn closed_at(&self) -> Option<Instant> {
        self.closed_at.get().copied()
    }

    pub fn fault(&self) -> Option<u64> {
        self.fault.get().copied()
    }

    /// Mark one completion of corpus message `id`.
    pub fn record(&self, id: u64) {
        // `id < corpus` puts `id / 64` inside the `corpus.div_ceil(64)` words
        // allocated by `new`, whose `usize` conversion already succeeded for
        // the larger count — so the two fallible steps below cannot fail
        // once the range check passed. They are still checked, and a
        // failure is recorded as a fault rather than indexed.
        let slot = if id < self.corpus {
            usize::try_from(id / 64).ok().and_then(|w| self.seen.get(w))
        } else {
            None
        };
        let Some(slot) = slot else {
            let _ = self.fault.set(id);
            return;
        };
        let bit = 1u64 << (id % 64);
        if slot.fetch_or(bit, Ordering::AcqRel) & bit == 0 {
            let unique = self.unique.fetch_add(1, Ordering::AcqRel).saturating_add(1);
            if unique == self.end_target {
                let _ = self.closed_at.set(Instant::now());
            }
        }
    }
}

/// What the unmeasured fill of a drain scenario did.
#[derive(Debug, Clone, Copy, PartialEq)]
struct FillOutcome {
    published: u64,
    fill_secs: f64,
    producers: u16,
}

/// A publisher with its first-publish setup already done, so no measured
/// window pays it: on Kafka that is the producer build and its producer-id
/// wait, about 0.5 s, which stalled every message behind the first one. A
/// no-op wherever the publisher is ready once built.
async fn warmed_publisher<B: Backend>(broker: &Broker<B>) -> Result<shove::Publisher<B>, String> {
    let publisher = broker
        .publisher()
        .await
        .map_err(|e| format!("publisher: {e}"))?;
    publisher
        .warm_up()
        .await
        .map_err(|e| format!("publisher warm-up: {e}"))?;
    Ok(publisher)
}

/// A publisher per producer task: over its own connection where the backend
/// supplies one (see `ProducerClientFn`), else a clone of the driver's. The
/// clients are returned so the caller closes every one after the phase —
/// a leaked producer per phase would be hundreds of producer instances by
/// the end of a sweep.
async fn acquire_publishers<B: Backend>(
    publisher: &shove::Publisher<B>,
    producer_client: Option<&ProducerClientFn<B>>,
    count: u16,
) -> Result<(Vec<shove::Publisher<B>>, Vec<B::Client>), String> {
    let count = count.max(1) as usize;
    let mut publishers = Vec::with_capacity(count);
    let mut clients = Vec::new();
    for _ in 0..count {
        match producer_client {
            Some(connect) => {
                let client = connect().await?;
                let broker = Broker::<B>::from_client(client.clone());
                publishers.push(warmed_publisher(&broker).await?);
                clients.push(client);
            }
            None => publishers.push(publisher.clone()),
        }
    }
    Ok((publishers, clients))
}

async fn close_clients<B: Backend>(clients: Vec<B::Client>) {
    for client in clients {
        Broker::<B>::from_client(client).close().await;
    }
}

/// One unpaced fill task: claims chunks of ids from the shared counter and
/// publishes them until the corpus is out.
#[allow(clippy::too_many_arguments)]
async fn fill_task<B, T>(
    publisher: shove::Publisher<B>,
    corpus: u64,
    payload_bytes: usize,
    epoch: Instant,
    chunk_size: usize,
    next_id: Arc<AtomicU64>,
    published: Arc<AtomicU64>,
    cancel: CancellationToken,
) -> Result<(), String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    let payload = payload_of(payload_bytes);
    let chunk = chunk_size.max(1) as u64;
    loop {
        if cancel.is_cancelled() {
            return Err("interrupted".to_string());
        }
        let first = next_id.fetch_add(chunk, Ordering::Relaxed);
        if first >= corpus {
            return Ok(());
        }
        let end = first.saturating_add(chunk).min(corpus);
        // Stamped once per chunk, immediately before the publish call, for
        // the same reason `message_chunks` does: allocation is not latency.
        let published_at_ns = epoch.elapsed().as_nanos() as u64;
        let msgs: Vec<StressTestMsg> = (first..end)
            .map(|id| StressTestMsg {
                id,
                published_at_ns,
                payload: payload.clone(),
            })
            .collect();
        publisher
            .publish_batch::<T>(&msgs)
            .await
            .map_err(|e| format!("publish_batch: {e}"))?;
        published.fetch_add(end.saturating_sub(first), Ordering::Relaxed);
    }
}

/// Publish a drain scenario's corpus with no consumer running, over the same
/// publisher pool the ladder uses. Unmeasured, so speed matters only for
/// wall clock; a fill whose published count stops advancing for
/// [`DRAIN_STALL`] fails the scenario rather than blocking the sweep.
#[allow(clippy::too_many_arguments)]
async fn fill_corpus<B, T>(
    publisher: &shove::Publisher<B>,
    producer_client: Option<&ProducerClientFn<B>>,
    producers: u16,
    corpus: u64,
    payload_bytes: usize,
    epoch: Instant,
    chunk_size: usize,
    cancel: &CancellationToken,
) -> Result<FillOutcome, String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    let (publishers, clients) = acquire_publishers(publisher, producer_client, producers).await?;
    let producers = u16::try_from(publishers.len()).unwrap_or(u16::MAX);
    let started = Instant::now();
    let published = Arc::new(AtomicU64::new(0));
    let next_id = Arc::new(AtomicU64::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for publisher in publishers {
        tasks.spawn(fill_task::<B, T>(
            publisher,
            corpus,
            payload_bytes,
            epoch,
            chunk_size,
            next_id.clone(),
            published.clone(),
            cancel.clone(),
        ));
    }
    let mut last_count = 0u64;
    let mut last_progress = Instant::now();
    let outcome = loop {
        let count = published.load(Ordering::Relaxed);
        if count != last_count {
            last_count = count;
            last_progress = Instant::now();
        } else if last_progress.elapsed() >= DRAIN_STALL {
            break Err(format!(
                "fill stalled: {count} of {corpus} messages published, no progress for {}s \
                 ({:.1}s since the fill began)",
                DRAIN_STALL.as_secs(),
                started.elapsed().as_secs_f64()
            ));
        }
        tokio::select! {
            _ = tokio::time::sleep(DRAIN_PROGRESS_SAMPLE) => {}
            joined = tasks.join_next() => match joined {
                None => break Ok(()),
                Some(Ok(Ok(()))) => {}
                Some(Ok(Err(e))) => break Err(format!("fill producer failed: {e}")),
                Some(Err(e)) => break Err(format!("fill producer task panicked: {e}")),
            },
        }
    };
    tasks.abort_all();
    close_clients::<B>(clients).await;
    outcome?;
    let count = published.load(Ordering::Relaxed);
    if count != corpus {
        return Err(format!(
            "fill published {count} messages of a corpus of {corpus}"
        ));
    }
    Ok(FillOutcome {
        published: count,
        fill_secs: started.elapsed().as_secs_f64(),
        producers,
    })
}

/// What one drain measured, before it is stamped on a row as
/// [`DrainResult`].
#[derive(Debug, Clone, Copy, PartialEq)]
struct DrainOutcome {
    fill: FillOutcome,
    unique_at_start: u64,
    unique_at_end: u64,
    unique_final: u64,
    deliveries: u64,
    /// From the readiness barrier to the unique count crossing the end
    /// target.
    window: Duration,
}

/// Run a drain's measured window against consumers that are already
/// assigned and polling over a pre-filled corpus, then wait for the corpus
/// to be fully consumed so the next scenario starts clean.
///
/// The window is a steady-state slice of the drain: it opens at `start` (the
/// barrier) with `unique_at_start` completions already done by the workers
/// that joined first, and closes when the unique count crosses the tracker's
/// end target, before the tail in which partitions run dry one by one. A
/// drain that had already consumed [`DrainPlan::max_start`] of its corpus
/// at the barrier is not measured: most of the corpus went to a group still
/// assembling, and the slice left is not the steady state the row claims.
///
/// Fails, with the counts, when the unique count stops advancing for
/// [`DRAIN_STALL`], when a message outside the corpus arrives, or — where
/// `drivers` is supplied — when a consumer driver ends with an error.
async fn run_drain_window(
    tracker: &DrainTracker,
    fill: FillOutcome,
    start: Instant,
    unique_at_start: u64,
    processed: &AtomicU64,
    cancel: &CancellationToken,
    mut drivers: Option<&mut tokio::task::JoinSet<Result<(), String>>>,
) -> Result<DrainOutcome, String> {
    let corpus = tracker.corpus();
    if unique_at_start >= DrainPlan::max_start(corpus) {
        return Err(format!(
            "{unique_at_start} of {corpus} messages were already consumed when the last \
             worker was assigned; the window left is not a steady state. Raise \
             --drain-messages so the group assembles within the first half of the corpus"
        ));
    }
    let mut last_count = unique_at_start;
    let mut last_progress = Instant::now();
    loop {
        if let Some(id) = tracker.fault() {
            return Err(format!(
                "a message with id {id} arrived on a drain of {corpus} messages (ids 0..{corpus}): \
                 the queue held something the fill did not publish"
            ));
        }
        let unique = tracker.unique();
        if unique >= corpus {
            break;
        }
        if cancel.is_cancelled() {
            return Err("interrupted".to_string());
        }
        if unique != last_count {
            last_count = unique;
            last_progress = Instant::now();
        } else if last_progress.elapsed() >= DRAIN_STALL {
            return Err(format!(
                "drain stalled: {unique} of {corpus} unique messages consumed \
                 ({} deliveries), no progress for {}s, {:.1}s after the barrier",
                processed.load(Ordering::Relaxed),
                DRAIN_STALL.as_secs(),
                start.elapsed().as_secs_f64()
            ));
        }
        match drivers.as_deref_mut() {
            Some(set) => {
                tokio::select! {
                    _ = tokio::time::sleep(DRAIN_PROGRESS_SAMPLE) => {}
                    Some(joined) = set.join_next() => match joined {
                        Ok(Err(e)) => return Err(format!("consumer driver failed: {e}")),
                        // A driver that returns before the corpus is gone leaves
                        // the survivors doing the row's work under its name.
                        Ok(Ok(())) => {
                            return Err("consumer driver exited during the drain".to_string());
                        }
                        Err(e) if e.is_cancelled() => {}
                        Err(e) => return Err(format!("consumer driver panicked: {e}")),
                    },
                }
            }
            None => tokio::time::sleep(DRAIN_PROGRESS_SAMPLE).await,
        }
    }
    let closed_at = tracker.closed_at().ok_or_else(|| {
        format!(
            "the drain consumed all {corpus} messages but never recorded crossing its end \
             target of {}",
            tracker.end_target()
        )
    })?;
    Ok(DrainOutcome {
        fill,
        unique_at_start,
        unique_at_end: tracker.end_target(),
        unique_final: tracker.unique(),
        deliveries: processed.load(Ordering::Relaxed),
        window: closed_at.saturating_duration_since(start),
    })
}

/// The fill and tracker a drain scenario's driver prepared before spawning
/// its consumers; [`settle_window`] turns them into the measured outcome.
struct PendingDrain {
    fill: FillOutcome,
    tracker: Arc<DrainTracker>,
    /// Unique completions when the window opened, read by the driver in the
    /// same step that takes `start`, so the numerator and the clock share
    /// one boundary.
    unique_at_start: u64,
}

impl PendingDrain {
    /// The driver's window-opening step: taken together with `start`.
    fn open_window(&mut self) {
        self.unique_at_start = self.tracker.unique();
    }
}

/// The publishers and clients a rung's paced producers run over, acquired by
/// the driver before the readiness barrier so connecting is never inside the
/// window.
type ProducerPool<B> = (Vec<shove::Publisher<B>>, Vec<<B as Backend>::Client>);

/// A rung scenario's producer pool, or `None` on every other scenario.
async fn prepare_rung<B: Backend>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    publisher: &shove::Publisher<B>,
) -> Result<Option<ProducerPool<B>>, String> {
    match scenario.load {
        Some(rung) => Ok(Some(
            acquire_publishers(publisher, hcfg.producer_client.as_ref(), rung.producers).await?,
        )),
        None => Ok(None),
    }
}

/// What a consume driver's setup-and-publish phase hands to its teardown.
struct Window {
    start: Instant,
    setup: Option<Duration>,
    /// `Some` when the phase ran an offered-load rung; the rung has then
    /// already drained its own backlog.
    load: Option<LoadOutcome>,
    /// `Some` on a drain scenario until [`settle_window`] has run it.
    pending_drain: Option<PendingDrain>,
    /// The drain's measured outcome, set by [`settle_window`].
    drain: Option<DrainOutcome>,
}

impl Window {
    /// The window of a phase that failed before it could open one.
    fn failed() -> Self {
        Self {
            start: Instant::now(),
            setup: None,
            load: None,
            pending_drain: None,
            drain: None,
        }
    }

    /// The measured window: a rung's own, a drain's slice, or the time from
    /// `start` to the corpus being drained.
    fn duration(&self) -> Duration {
        match (&self.load, &self.drain) {
            (Some(load), _) => load.window,
            (None, Some(drain)) => drain.window,
            (None, None) => self.start.elapsed(),
        }
    }
}

/// Bring a phase's window to completion: a rung has already drained its own
/// backlog, a drain runs its measured slice and then empties the corpus, and
/// a live-published corpus (FIFO) waits for its expected count. Where
/// `drivers` is supplied, a consumer driver ending with an error fails the
/// wait instead of leaving it to the stall deadline.
async fn settle_window(
    window: &mut Window,
    scenario: &Scenario,
    processed: &AtomicU64,
    cancel: &CancellationToken,
    drivers: Option<&mut tokio::task::JoinSet<Result<(), String>>>,
) -> Result<(), String> {
    if window.load.is_some() {
        return Ok(());
    }
    match window.pending_drain.take() {
        Some(pending) => {
            window.drain = Some(
                run_drain_window(
                    &pending.tracker,
                    pending.fill,
                    window.start,
                    pending.unique_at_start,
                    processed,
                    cancel,
                    drivers,
                )
                .await?,
            );
            Ok(())
        }
        None => match drivers {
            Some(set) => {
                await_completion_or_driver_error(
                    processed,
                    scenario.expected_processed(),
                    cancel,
                    set,
                )
                .await
            }
            None => await_completion(processed, scenario.expected_processed(), cancel).await,
        },
    }
}

/// A drain scenario's preparation, run before any consumer is spawned: the
/// completion tracker, then the fill. `None` on every other scenario.
async fn prepare_drain<B, T>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    publisher: &shove::Publisher<B>,
    epoch: Instant,
    cancel: &CancellationToken,
) -> Result<Option<PendingDrain>, String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    let Some(plan) = scenario.drain else {
        return Ok(None);
    };
    let tracker = Arc::new(DrainTracker::new(plan.corpus)?);
    let fill = fill_corpus::<B, T>(
        publisher,
        hcfg.producer_client.as_ref(),
        plan.producers,
        plan.corpus,
        scenario.payload_bytes,
        epoch,
        hcfg.publish_chunk_size,
        cancel,
    )
    .await?;
    Ok(Some(PendingDrain {
        fill,
        tracker,
        unique_at_start: 0,
    }))
}

/// Wait until `processed` reaches `target` or the run is cancelled.
///
/// No deadline on the whole wait: a scenario runs to completion however
/// slow the backend is. The count has to keep moving, though: once it has
/// stood still for [`DRAIN_STALL`] the cell is failed with where it stopped,
/// the same rule the fills and drains apply. On 2026-09-10 the NATS 64 KiB
/// broadcast cell at four subscribers lost part of its fan-out (ack policy
/// none on an interest-retention stream: a dropped delivery is deleted
/// server-side and never redelivered) and this loop idled for an hour with
/// every thread parked, until the operator killed the pass.
async fn await_completion(
    processed: &AtomicU64,
    target: u64,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let mut last = processed.load(Ordering::Relaxed);
    // tokio's Instant so a paused-clock test does not spin out the window in real time.
    let mut last_progress = tokio::time::Instant::now();
    loop {
        let count = processed.load(Ordering::Relaxed);
        if count >= target {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err("interrupted".to_string());
        }
        if count != last {
            last = count;
            last_progress = tokio::time::Instant::now();
        } else if last_progress.elapsed() >= DRAIN_STALL {
            return Err(format!(
                "completion stalled: {count} of {target} messages processed, no progress for {}s",
                DRAIN_STALL.as_secs()
            ));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Wait until the DLQ actually holds the scenario's messages.
///
/// The fill consumers must still be polling while this runs: a message
/// whose dead letter has not landed yet is still on the queue, and only a
/// poller dead-letters it, so stopping the pollers first can freeze the DLQ
/// short of its target forever.
async fn await_dlq_depth(
    depth_of: &DlqDepthFn,
    scenario: &Scenario,
    cancel: &CancellationToken,
) -> Result<(), String> {
    loop {
        let depth = depth_of().await.map_err(|e| format!("depth check: {e}"))?;
        if depth >= scenario.messages {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err("interrupted".to_string());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Fold a consumer task's join result into the scenario outcome. A worker
/// that erred, panicked, or timed out its drain ran a degraded topology for
/// some part of the measurement — recording that as a clean number would be
/// a lie, so it becomes a scenario failure instead.
fn check_worker_outcome(
    joined: Result<shove::SupervisorOutcome, tokio::task::JoinError>,
) -> Result<(), String> {
    match joined {
        Ok(outcome) if outcome.exit_code() == 0 => Ok(()),
        Ok(outcome) => Err(format!(
            "consumer ended unclean: {} errors, {} panics{}",
            outcome.errors,
            outcome.panics,
            if outcome.timed_out {
                ", drain timed out"
            } else {
                ""
            }
        )),
        Err(e) if e.is_cancelled() => Ok(()),
        Err(e) => Err(format!("consumer task panicked: {e}")),
    }
}

/// [`await_completion`], but for flows whose consumers run as spawned driver
/// tasks that can fail (`run_dlq`, `run_batch`). A driver that returns `Err`
/// fails the scenario immediately with the real cause — without this, a
/// consumer that dies on its first poll would hang the scenario until the
/// operator interrupts it. A driver that returns `Ok` early is left alone: the
/// processed counter, not task exit, is what completion means.
async fn await_completion_or_driver_error(
    processed: &AtomicU64,
    target: u64,
    cancel: &CancellationToken,
    drivers: &mut tokio::task::JoinSet<Result<(), String>>,
) -> Result<(), String> {
    loop {
        if processed.load(Ordering::Relaxed) >= target {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err("interrupted".to_string());
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            Some(joined) = drivers.join_next() => match joined {
                Ok(Err(e)) => return Err(format!("consumer driver failed: {e}")),
                Ok(Ok(())) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => return Err(format!("consumer driver panicked: {e}")),
            },
        }
    }
}

fn finish(
    scenario: &Scenario,
    duration: Duration,
    setup: Option<Duration>,
    resources: ResourceSnapshot,
    latencies: LatencyPercentiles,
) -> ScenarioMetrics {
    finish_measured(
        scenario.expected_processed(),
        duration,
        setup,
        resources,
        latencies,
    )
}

/// [`finish`] where the messages consumed inside the window are not the
/// scenario's whole expected count.
///
/// `dlq_drain` is the caller: its barrier opens on the first dead-lettered
/// message to reach the handler, so whatever the drain got through before the
/// driver noticed sits *outside* the window and must come out of the
/// numerator too. Dividing the whole corpus by a window that did not carry
/// all of it is the overstatement this exists to prevent — the same
/// correction `run_drain_window` makes with `unique_at_start`.
fn finish_measured(
    measured: u64,
    duration: Duration,
    setup: Option<Duration>,
    resources: ResourceSnapshot,
    latencies: LatencyPercentiles,
) -> ScenarioMetrics {
    ScenarioMetrics {
        throughput: measured as f64 / duration.as_secs_f64(),
        latencies,
        peak_rss_mb: resources.peak_rss_mb,
        cpu_pct: resources.cpu_pct,
        duration_secs: duration.as_secs_f64(),
        setup_secs: setup.map(|d| d.as_secs_f64()),
        load: None,
        drain: None,
    }
}

/// [`finish`] for the drivers that may have run an offered-load rung or a
/// drain. On a rung the throughput is what the consumers processed *during
/// the window*, not the corpus over the drain — the producer is still
/// publishing when the window closes. On a drain it is the unique
/// completions inside the measured slice over that slice: what the group did
/// between the barrier and the end target, never the whole corpus over the
/// whole drain.
fn finish_window(
    scenario: &Scenario,
    window: &Window,
    duration: Duration,
    resources: ResourceSnapshot,
    latencies: LatencyPercentiles,
) -> Result<ScenarioMetrics, String> {
    let mut metrics = finish(scenario, duration, window.setup, resources, latencies);
    let secs = duration.as_secs_f64();
    if let (Some(outcome), Some(rung)) = (&window.load, scenario.load) {
        // A window nothing completed inside measured no rate. It happens when
        // the backlog cap fires before the first batch of a large-payload
        // rung flushes; the document refuses a zero rate as a failed
        // measurement wearing a row's clothes, so fail the rung here and let
        // `failures[]` carry it with its reason.
        if outcome.processed_at_window_end == 0 {
            let how = if outcome.backlog_capped {
                "the backlog cap stopped the rung"
            } else {
                "the window closed"
            };
            return Err(format!(
                "no message completed inside the rung's {secs:.1}s window before {how}; a \
                 zero rate is a failed measurement, not a row"
            ));
        }
        metrics.throughput = if secs > 0.0 {
            outcome.processed_at_window_end as f64 / secs
        } else {
            0.0
        };
        metrics.load = Some(LoadResult::of(rung, outcome));
    }
    if let (Some(outcome), Some(plan)) = (&window.drain, scenario.drain) {
        let account = DrainResult::of(plan, outcome)?;
        metrics.throughput = if secs > 0.0 {
            account.window_completions() as f64 / secs
        } else {
            0.0
        };
        metrics.drain = Some(account);
    }
    Ok(metrics)
}

/// Stop a sampler that is only started once the measured window opens.
///
/// `None` means setup failed before that happened, so there is no resource
/// window to report — zeroes, not a snapshot of the failed setup. The scenario
/// is being failed anyway; the numbers exist only so the row shape is uniform.
async fn stop_sampler(sampler: Option<ResourceSampler>) -> ResourceSnapshot {
    match sampler {
        Some(sampler) => sampler.stop().await,
        None => ResourceSnapshot {
            peak_rss_mb: 0.0,
            cpu_pct: 0.0,
        },
    }
}

/// How many sentinels a readiness round publishes per worker, on the generic
/// path.
///
/// One per worker is not enough where delivery is not strictly fair: a
/// competing-consumer queue hands a round to whichever workers poll first, so
/// a single sentinel per worker can leave a slower worker unproven. With
/// `OVERSUPPLY × N` per round the loop usually completes in one, and it simply
/// publishes another round until every flag is set. Oversupply is cheap
/// (sentinels carry an empty payload and are never measured) and a missed
/// round is not, so this is deliberately generous. Partitioned backends do not
/// rely on this — see [`ReadinessProbeFn`].
const READINESS_OVERSUPPLY: usize = 4;

/// How long the barrier waits between sentinel rounds.
const READINESS_ROUND: Duration = Duration::from_millis(200);
/// How often the barrier checks the attach flags inside a round.
const READINESS_POLL: Duration = Duration::from_millis(2);

/// Block until every worker has handled at least one message, and return the
/// wall-clock that took.
///
/// This is what separates a drain measurement from a group-coordination
/// measurement. Consumer tasks are spawned and *then* the corpus is published,
/// so without a barrier the interval from `start` to completion contains the
/// group's join/rebalance latency — a fixed cost, invariant to corpus size. In
/// the CAF-667 Kafka sweep that cost was ~3.2 s at one consumer and ~6.5 s at
/// four and sixteen, and it swamped drains as short as 0.05 s: the published
/// `throughput` was `corpus / rebalance_delay`, understating the real drain
/// rate by up to 62×.
///
/// A fixed sleep is not a substitute and was rejected for the same reason
/// `run_scenario_broadcast` rejected it: it either races the slowest join or
/// costs every scenario the worst case. This waits for the actual event.
///
/// One flag per worker, never a shared total: a shared counter cannot tell one
/// fast worker's ten sentinels from ten workers' one each, which is exactly the
/// state — a single member holding every partition — that the barrier exists to
/// rule out. Sentinels bump only these flags, so a straggler's sentinel
/// arriving mid-measurement is invisible to `processed` and to the recorder.
/// `drain`, on a drain scenario, is the corpus tracker: the corpus is being
/// consumed while the barrier holds, and a drain whose unique count has
/// started moving and then stops for [`DRAIN_STALL`] with a worker still
/// unattached fails here with the counts, rather than holding the sweep on a
/// barrier that will never open. A barrier with no corpus progress at all
/// keeps its deliberate lack of a deadline.
async fn await_worker_readiness<B, T>(
    publisher: &shove::Publisher<B>,
    probe: Option<&ReadinessProbeFn>,
    epoch: Instant,
    attach_flags: &[Arc<AtomicU64>],
    cancel: &CancellationToken,
    drain: Option<&DrainTracker>,
) -> Result<(), String>
where
    B: Backend,
    T: Topic<Message = StressTestMsg>,
{
    let attached = || {
        attach_flags
            .iter()
            .filter(|c| c.load(Ordering::Relaxed) > 0)
            .count()
    };
    let mut last_unique = 0u64;
    let mut last_progress = Instant::now();
    let sentinel = |epoch: Instant| StressTestMsg {
        id: SENTINEL_ID,
        published_at_ns: epoch.elapsed().as_nanos() as u64,
        payload: String::new(),
    };
    let per_round = attach_flags
        .len()
        .saturating_mul(READINESS_OVERSUPPLY)
        .max(1);
    let rounds = async {
        loop {
            match probe {
                Some(probe) => {
                    let payload =
                        <T::Codec as shove::Codec<StressTestMsg>>::encode(&sentinel(epoch))
                            .map_err(|e| format!("encode readiness sentinel: {e}"))?;
                    probe(T::topology().queue(), payload)
                        .await
                        .map_err(|e| format!("probe readiness sentinels: {e}"))?;
                }
                None => {
                    let round: Vec<StressTestMsg> =
                        (0..per_round).map(|_| sentinel(epoch)).collect();
                    // Bounded: the stall guard below only arms once a worker
                    // has consumed something, so a sentinel publish that never
                    // returns would otherwise hold the whole sweep, not just
                    // this cell (the NATS publisher did exactly that before
                    // its in-flight ack budget was driven concurrently).
                    tokio::time::timeout(DRAIN_STALL, publisher.publish_batch::<T>(&round))
                        .await
                        .map_err(|_| {
                            format!(
                                "publish readiness sentinels: no ack within {}s",
                                DRAIN_STALL.as_secs()
                            )
                        })?
                        .map_err(|e| format!("publish readiness sentinels: {e}"))?;
                }
            }
            // Poll the flags between rounds rather than sleeping the round
            // out: on a drain the corpus is already being consumed while the
            // barrier holds, and every millisecond between the last worker
            // attaching and the barrier noticing is corpus lost to the
            // window's start.
            let round_started = Instant::now();
            loop {
                if attached() == attach_flags.len() {
                    return Ok::<(), String>(());
                }
                if let Some(tracker) = drain {
                    if let Some(id) = tracker.fault() {
                        return Err(format!(
                            "a message with id {id} arrived on a drain of {} messages while \
                             the barrier held: the queue held something the fill did not publish",
                            tracker.corpus()
                        ));
                    }
                    let unique = tracker.unique();
                    if unique != last_unique {
                        last_unique = unique;
                        last_progress = Instant::now();
                    } else if unique > 0 && last_progress.elapsed() >= DRAIN_STALL {
                        return Err(format!(
                            "drain stalled behind the readiness barrier: {unique} of {} unique \
                             messages consumed, no progress for {}s, with {} of {} workers \
                             assigned and polling",
                            tracker.corpus(),
                            DRAIN_STALL.as_secs(),
                            attached(),
                            attach_flags.len()
                        ));
                    }
                }
                if round_started.elapsed() >= READINESS_ROUND {
                    break;
                }
                tokio::time::sleep(READINESS_POLL).await;
            }
        }
    };
    // No deadline: the barrier waits for the actual event, however long the
    // group takes to settle. Only the run's cancellation ends it early — and
    // it ends a stalled publish too, not just the gap between rounds.
    tokio::select! {
        result = rounds => result,
        _ = cancel.cancelled() => Err(format!(
            "interrupted while only {} of {} workers were assigned and polling",
            attached(),
            attach_flags.len()
        )),
    }
}

/// Publish-only flows. There is no consumer, so `dispatch_*`/`e2e_*` record
/// the latency of the publish call itself — a real measurement rather than a
/// zero standing in for one.
/// Bring the broker to a clean, declared state for topic `T`.
///
/// The order is the point, and it is the same for every scenario driver, which
/// is why this is one function rather than a comment repeated six times.
///
/// Purge **before** declaring. Several backends' purge closures drop the whole
/// topology object rather than just its messages — NATS deletes the stream,
/// Kafka deletes the topics — so purging afterwards leaves every flow that does
/// not re-declare (the publish-only and supervisor paths) talking to something
/// that no longer exists. Skipping the purge entirely is worse and quieter: the
/// previous scenario's leftovers are counted as this one's, which is how a
/// `dlq_drain` number gets measured against a queue it did not fill.
async fn purge_then_declare<B, T>(hcfg: &HarnessConfig<B>, broker: &Broker<B>) -> Result<(), String>
where
    B: Backend,
    T: Topic,
{
    (hcfg.purge)(T::topology())
        .await
        .map_err(|e| format!("purge: {e}"))?;
    broker
        .topology()
        .declare::<T>()
        .await
        .map_err(|e| format!("declare: {e}"))
}

/// Block until `fetch_undrained` reports nothing pending, polling every
/// `poll` up to `deadline`. Each returned entry describes one thing still in
/// the way — a topic a delete has not finished removing, a broker that has
/// not answered its first metadata fetch, a failed observation — and an entry
/// keeps the wait alive exactly like a pending resource does, so a transient
/// fetch failure is retried rather than treated as either "clean" or a hard
/// error. At the deadline every entry from the final round is named in the
/// error: what was pending and what could not be observed send an operator
/// down different roads, so neither may mask the other.
///
/// The error reports the wait actually paid (which can overshoot `deadline`
/// by one poll plus one fetch), not the configured budget — a sub-second
/// deadline must not read as "0s".
///
/// Runs on blocking primitives (`thread::sleep`) — call it from
/// `spawn_blocking`.
pub fn await_drain(
    mut fetch_undrained: impl FnMut() -> Vec<String>,
    deadline: Duration,
    poll: Duration,
) -> Result<(), String> {
    let started = std::time::Instant::now();
    loop {
        let undrained = fetch_undrained();
        if undrained.is_empty() {
            return Ok(());
        }
        if started.elapsed() >= deadline {
            return Err(format!(
                "still pending after {:?}: {}",
                started.elapsed(),
                undrained.join(", ")
            ));
        }
        std::thread::sleep(poll);
    }
}

/// How long a scenario teardown waits for its consumer drivers to observe the
/// stop signal and close cleanly before falling back to aborting them. Sized
/// for the slowest cooperative shutdown, not the common case: a batch driver
/// cancelled with a redelivered residual buffer first flushes it through the
/// handler (a heavy profile pays seconds there), and aborting that driver
/// mid-close loses the LeaveGroup the graceful path exists to send. A driver
/// still running past this is not going to honour the signal, and the purge's
/// group-delete wait absorbs the member an abort leaves behind.
const DRIVER_STOP_GRACE: Duration = Duration::from_secs(10);

/// Join a scenario's stopped consumer drivers, reporting — never swallowing —
/// any error or panic one surfaces on the way out. The row's numbers are
/// already snapshotted when this runs, so a late failure cannot fail the
/// scenario, but the cooperative path is the first place a shutdown flush or
/// final commit can fail, and the identical failure a moment earlier fails
/// the row. A driver still running once [`DRIVER_STOP_GRACE`] expires is
/// aborted, loudly: a silent fallback would make a disconnected stop signal
/// read as "this backend is slow" instead of pointing at the wiring. The
/// caller fires its stop signal(s) first; this only waits.
async fn stop_drivers_with_grace(
    drivers: &mut tokio::task::JoinSet<Result<(), String>>,
    what: &str,
) {
    fn report(what: &str, joined: Result<Result<(), String>, tokio::task::JoinError>) {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(e)) => eprintln!("  warning: {what} driver failed during teardown: {e}"),
            Err(e) if e.is_cancelled() => {}
            Err(e) => eprintln!("  warning: {what} driver panicked during teardown: {e}"),
        }
    }
    let graceful = async {
        while let Some(joined) = drivers.join_next().await {
            report(what, joined);
        }
    };
    if tokio::time::timeout(DRIVER_STOP_GRACE, graceful)
        .await
        .is_err()
    {
        eprintln!(
            "  warning: {what} driver(s) ignored the stop signal for {DRIVER_STOP_GRACE:?}, aborting"
        );
        drivers.abort_all();
        while let Some(joined) = drivers.join_next().await {
            report(what, joined);
        }
    }
}

/// [`purge_then_declare`] for [`StressTestTopic`], but sized so every worker the
/// scenario claims can actually be assigned work.
///
/// The generic declare under-partitions Kafka's topic for the consumer count: a
/// plain declare takes the backend default (8 partitions), so a 16-consumer
/// scenario leaves 8 members assigned nothing. They poll, receive nothing, and
/// the row still counts them. Where the backend supplies a
/// [`ConsumeTopologyFn`] this declares with the scenario's consumer count
/// instead; where it does not (every backend but Kafka, none of which
/// partitions this way) it falls back to the generic path.
async fn purge_then_declare_sized<B>(
    hcfg: &HarnessConfig<B>,
    broker: &Broker<B>,
    client: &B::Client,
    consumers: u16,
) -> Result<(), String>
where
    B: Backend,
{
    match &hcfg.consume_topology {
        Some(prepare) => {
            (hcfg.purge)(StressTestTopic::topology())
                .await
                .map_err(|e| format!("purge: {e}"))?;
            prepare(client.clone(), consumers)
                .await
                .map_err(|e| format!("declare: {e}"))
        }
        None => purge_then_declare::<B, StressTestTopic>(hcfg, broker).await,
    }
}

async fn run_scenario_publish<B, Connect, Fut>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    connect: &Connect,
) -> Result<ScenarioMetrics, String>
where
    B: Backend,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client>,
{
    let client = connect().await;
    let broker = Broker::<B>::from_client(client.clone());
    purge_then_declare::<B, StressTestTopic>(hcfg, &broker).await?;
    let publisher = warmed_publisher(&broker).await?;

    let epoch = Instant::now();
    let recorder = Arc::new(LatencyRecorder::new());
    let sampler = ResourceSampler::start();

    let start = Instant::now();
    let publish = async {
        let chunks = message_chunks(
            scenario.messages,
            scenario.payload_bytes,
            epoch,
            hcfg.publish_chunk_size,
        );
        match scenario.flow {
            Flow::PublishBatch => {
                for chunk in chunks {
                    let sent_at = epoch.elapsed().as_nanos() as u64;
                    publisher
                        .publish_batch::<StressTestTopic>(&chunk)
                        .await
                        .map_err(|e| format!("publish_batch: {e}"))?;
                    let done_at = epoch.elapsed().as_nanos() as u64;
                    // One record per call, not per message: the call is the
                    // unit whose latency a batch publisher controls.
                    recorder.record(LatencyRecord {
                        enqueue_to_receive_ns: done_at.saturating_sub(sent_at),
                        enqueue_to_ack_ns: done_at.saturating_sub(sent_at),
                    });
                }
            }
            _ => {
                for chunk in chunks {
                    for msg in &chunk {
                        let sent_at = epoch.elapsed().as_nanos() as u64;
                        publisher
                            .publish::<StressTestTopic>(msg)
                            .await
                            .map_err(|e| format!("publish: {e}"))?;
                        let done_at = epoch.elapsed().as_nanos() as u64;
                        recorder.record(LatencyRecord {
                            enqueue_to_receive_ns: done_at.saturating_sub(sent_at),
                            enqueue_to_ack_ns: done_at.saturating_sub(sent_at),
                        });
                    }
                }
            }
        }
        Ok(())
    };

    // Unbounded, like every other phase. A publish-only flow has no consumer
    // draining behind it, so on a backend with a bounded queue a corpus larger
    // than the queue blocks on backpressure until the operator interrupts the
    // run; the drivers size their queues for the tiers they run (InMemory
    // raises its capacity to 1,000,000) rather than have a clock decide.
    let result: Result<(), String> = publish.await;

    let duration = start.elapsed();
    let resources = sampler.stop().await;
    drop(publisher);
    broker.close().await;
    result?;

    let latencies = recorder.compute_percentiles().await;
    // `Some(ZERO)`, not `None`: a publish flow constructs no consumer, so there
    // is no worker startup to wait for and nothing for a barrier to exclude —
    // the window is the publish loop and nothing else. `None` would claim the
    // two were never separated, a different and false statement.
    Ok(finish(
        scenario,
        duration,
        Some(Duration::ZERO),
        resources,
        latencies,
    ))
}

/// Execute a single coordinated-group scenario. A fresh `Broker<B>` is built
/// per scenario because the generic `run_until_timeout` path trips the
/// broker-wide shutdown token once it completes.
///
/// Covers both `consumer_group` (unsequenced, `register`) and `consume_fifo`
/// (`register_fifo` against the sequenced topic).
async fn run_scenario_group<B, MkCfg, Connect, Fut>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    cancel: &CancellationToken,
    make_cfg: &MkCfg,
    connect: &Connect,
) -> Result<ScenarioMetrics, String>
where
    B: Backend + HasCoordinatedGroups,
    MkCfg: Fn(u16, u16, bool) -> B::ConsumerGroupConfig,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client>,
{
    let fifo = scenario.flow == Flow::ConsumeFifo;

    let client = connect().await;
    let broker = Broker::<B>::from_client(client.clone());
    if fifo {
        purge_then_declare::<B, StressSeqTopic>(hcfg, &broker).await?;
    } else {
        purge_then_declare::<B, StressTestTopic>(hcfg, &broker).await?;
    }
    let publisher = warmed_publisher(&broker).await?;

    let epoch = Instant::now();
    let recorder = Arc::new(LatencyRecorder::new());
    let processed = Arc::new(AtomicU64::new(0));

    // A drain publishes its corpus before any member exists to consume it,
    // so the fill sits here, ahead of the registration that brings the
    // members up.
    if fifo && scenario.drain.is_some() {
        return Err("consume_fifo takes no drain".to_string());
    }
    let mut pending_drain =
        prepare_drain::<B, StressTestTopic>(hcfg, scenario, &publisher, epoch, cancel).await?;
    let tracker = pending_drain.as_ref().map(|p| p.tracker.clone());
    let barrier_tracker = tracker.clone();
    let rung_pool = prepare_rung(hcfg, scenario, &publisher).await?;

    // Started after the readiness barrier — see `run_scenario_supervisor`.
    let mut sampler: Option<ResourceSampler> = None;

    let prefetch = scenario.prefetch.unwrap_or_else(|| {
        default_prefetch(scenario.messages, scenario.consumers, hcfg.prefetch_cap)
    });

    // The group calls the factory once per member, from inside the spawned
    // `run_until_timeout` task — so the flags cannot be *collected* as members
    // come up: the barrier would read a half-populated vec and conclude that
    // the two members it can see are the whole group. Create the full set up
    // front instead, sized to the member count the row is stamped with, and
    // let each factory call claim one. A group that brings up fewer members
    // than that leaves a flag at zero and the barrier fails the scenario with
    // its real count, which is the loud outcome.
    //
    // FIFO takes no flags, for the reason spelled out in
    // `Flow::holds_readiness_barrier`.
    let attach_flags: Vec<Arc<AtomicU64>> = if fifo {
        Vec::new()
    } else {
        (0..scenario.consumers)
            .map(|_| Arc::new(AtomicU64::new(0)))
            .collect()
    };
    // A std lock, not the tokio one this module imports: the factory is a
    // plain `Fn`, so it cannot await, and this is claimed once per member at
    // spawn with no contention worth an async lock.
    let unclaimed = Arc::new(std::sync::Mutex::new(attach_flags.clone()));
    let pc = processed.clone();
    let rec = recorder.clone();
    let profile = scenario.handler;
    let factory = move || {
        let handler = StressTestHandler::new(epoch, pc.clone(), rec.clone(), profile);
        let handler = match &tracker {
            Some(tracker) => handler.with_drain_tracker(tracker.clone()),
            None => handler,
        };
        match unclaimed.lock().ok().and_then(|mut u| u.pop()) {
            Some(attach) => handler.with_attach_counter(attach),
            // FIFO (no flags were made), or a member beyond the stamped count
            // — a respawn topping the group back up, say. Either way it runs
            // without a probe rather than being denied a handler.
            None => handler,
        }
    };

    // Before the registration that brings the members up, for the reason
    // spelled out in `run_scenario_batch`: `setup_secs` runs from the first
    // worker being spawned, and on this flow that is `register`'s own await
    // plus the spawn of the group's run task.
    let setup_started = Instant::now();
    let mut group = broker.consumer_group();
    let inner_cfg = make_cfg(scenario.consumers, prefetch, scenario.concurrent);
    if fifo {
        group
            .register_fifo::<StressSeqTopic, _>(ConsumerGroupConfig::new(inner_cfg), factory)
            .await
            .map_err(|e| e.to_string())?;
    } else {
        group
            .register::<StressTestTopic, _>(ConsumerGroupConfig::new(inner_cfg), factory)
            .await
            .map_err(|e| e.to_string())?;
    }

    // Per-scenario stop signal (distinct from the broker's global shutdown
    // token, which we must not trip between scenarios).
    let scenario_stop = CancellationToken::new();
    let run_stop = scenario_stop.clone();
    let run_handle = tokio::spawn(async move {
        group
            .run_until_timeout(
                async move { run_stop.cancelled().await },
                Duration::from_secs(30),
            )
            .await
    });

    let setup_and_publish = async {
        // Hold until every member is assigned and polling, so the window below
        // is the drain and not the group's join latency.
        let setup = if fifo {
            None
        } else {
            await_worker_readiness::<B, StressTestTopic>(
                &publisher,
                hcfg.readiness_probe.as_ref(),
                epoch,
                &attach_flags,
                cancel,
                barrier_tracker.as_deref(),
            )
            .await?;
            Some(setup_started.elapsed())
        };

        sampler = Some(ResourceSampler::start());
        let start = Instant::now();
        let load = match (scenario.load, rung_pool, fifo) {
            (Some(rung), Some(pool), false) => Some(
                run_offered_load::<B, StressTestTopic>(
                    pool,
                    rung,
                    scenario.payload_bytes,
                    hcfg.backlog_cap(),
                    epoch,
                    start,
                    &processed,
                    hcfg.publish_chunk_size,
                    cancel,
                    None,
                )
                .await?,
            ),
            (Some(_), None, false) => {
                return Err("rung scenario without a producer pool".to_string());
            }
            (Some(_), _, true) => {
                return Err("consume_fifo takes no offered load".to_string());
            }
            // FIFO holds no barrier and takes no drain: its corpus is
            // published into the live shard set, as it always was.
            (None, _, true) => {
                let chunks = message_chunks(
                    scenario.messages,
                    scenario.payload_bytes,
                    epoch,
                    hcfg.publish_chunk_size,
                );
                for chunk in chunks {
                    publisher
                        .publish_batch::<StressSeqTopic>(&chunk)
                        .await
                        .map_err(|e| format!("publish_batch: {e}"))?;
                }
                None
            }
            // A drain's corpus is already in the queue; the window opens here.
            (None, _, false) if pending_drain.is_some() => {
                if let Some(pending) = pending_drain.as_mut() {
                    pending.open_window();
                }
                None
            }
            (None, _, false) => {
                return Err(format!(
                    "{} scenario has neither a rung nor a drain",
                    scenario.flow
                ));
            }
        };
        Ok::<Window, String>(Window {
            start,
            setup,
            load,
            pending_drain,
            drain: None,
        })
    };
    // A publish failure must still fall through to the teardown below: an
    // early `?` here would leave the spawned consumer group running, and a
    // leaked consumer eats the next scenario's messages. Same for a barrier
    // that times out.
    let (window, outcome) = match setup_and_publish.await {
        Ok(mut window) => {
            let outcome = settle_window(&mut window, scenario, &processed, cancel, None).await;
            (window, outcome)
        }
        Err(e) => (Window::failed(), Err(e)),
    };

    let duration = window.duration();
    // Stopped with the window — see `run_scenario_batch`.
    let resources = stop_sampler(sampler).await;

    // Signal the consumer group to stop and wait for the drain to complete.
    // A worker that erred or panicked mid-run fails the scenario: the target
    // may still have been reached by the survivors, but on a topology the
    // row does not describe.
    scenario_stop.cancel();
    let outcome = outcome.and(check_worker_outcome(run_handle.await));

    drop(publisher);
    broker.close().await;
    outcome?;

    let latencies = recorder.compute_percentiles().await;
    finish_window(scenario, &window, duration, resources, latencies)
}

/// Broadcast: every subscriber receives every message, so `consumers`
/// subscribers process `messages × consumers` in total.
async fn run_scenario_broadcast<B, Connect, Fut>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    cancel: &CancellationToken,
    connect: &Connect,
) -> Result<ScenarioMetrics, String>
where
    B: Backend + HasBroadcast,
    Connect: Fn() -> Fut + ?Sized,
    Fut: Future<Output = B::Client>,
{
    let client = connect().await;
    let broker = Broker::<B>::from_client(client.clone());
    purge_then_declare::<B, StressBroadcastTopic>(hcfg, &broker).await?;
    let publisher = warmed_publisher(&broker).await?;

    let epoch = Instant::now();
    let recorder = Arc::new(LatencyRecorder::new());
    let processed = Arc::new(AtomicU64::new(0));
    // Started inside the setup block, after the readiness barrier: sampling
    // from here would fold subscriber setup and barrier idle time into
    // cpu_pct and peak RSS — a resource window that doesn't match the
    // throughput window.
    let mut sampler: Option<ResourceSampler> = None;

    // Each `BroadcastSubscriber` stands in for one process. Subscriptions are
    // ephemeral, so they must all exist before anything is published —
    // anything published earlier is simply not delivered to them.
    //
    // Subscribe and publish inside one fallible block so an error anywhere in
    // it still reaches the teardown below — an early `?` would leave the
    // already-spawned subscribers running into the next scenario.
    let scenario_stop = CancellationToken::new();
    let mut handles = Vec::with_capacity(scenario.consumers as usize);
    // One attach flag per subscriber: the readiness barrier must know that
    // *each* subscription is live, and a shared total cannot tell one fast
    // subscriber's ten sentinels from ten subscribers' one. Sentinels touch
    // only these flags — never `processed`, the recorder, or the simulated
    // workload — so a straggler completing mid-measurement is invisible.
    let mut attach_flags: Vec<Arc<AtomicU64>> = Vec::with_capacity(scenario.consumers as usize);
    let setup_and_publish = async {
        // Before the subscribe loop, for the reason spelled out in
        // `run_scenario_batch`: subscribing and spawning N subscribers is part
        // of the interval `setup_secs` claims to cover.
        let setup_started = Instant::now();
        for _ in 0..scenario.consumers {
            let attach = Arc::new(AtomicU64::new(0));
            attach_flags.push(attach.clone());
            let handler = StressTestHandler::new(
                epoch,
                processed.clone(),
                recorder.clone(),
                scenario.handler,
            )
            .with_attach_counter(attach);
            let mut subscriber = broker.broadcast_subscriber();
            subscriber
                .subscribe::<StressBroadcastTopic, _>(handler, ConsumerOptions::new())
                .map_err(|e| format!("subscribe: {e}"))?;
            let run_stop = scenario_stop.clone();
            handles.push(tokio::spawn(async move {
                subscriber
                    .run_until_timeout(
                        async move { run_stop.cancelled().await },
                        Duration::from_secs(30),
                    )
                    .await
            }));
        }

        // Readiness barrier: publish unmeasured sentinels until every
        // subscriber has seen one. A fixed sleep raced broker attach —
        // ephemeral subscriptions receive nothing published before they
        // attach, so one slow attach made the target unreachable and the
        // scenario a timeout instead of a measurement.
        //
        // This flow had the barrier first; the shared helper is that loop
        // generalised, so the other consume flows now get the same guarantee
        // and the same recorded `setup_secs`.
        // No probe: an ephemeral subscriber receives every message, so a
        // single generic round reaches every worker on every backend.
        await_worker_readiness::<B, StressBroadcastTopic>(
            &publisher,
            None,
            epoch,
            &attach_flags,
            cancel,
            None,
        )
        .await?;
        let setup = setup_started.elapsed();

        sampler = Some(ResourceSampler::start());
        let start = Instant::now();
        let chunks = message_chunks(
            scenario.messages,
            scenario.payload_bytes,
            epoch,
            hcfg.publish_chunk_size,
        );
        for chunk in chunks {
            publisher
                .publish_batch::<StressBroadcastTopic>(&chunk)
                .await
                .map_err(|e| format!("publish_batch: {e}"))?;
        }
        Ok::<(Instant, Option<Duration>), String>((start, Some(setup)))
    };

    let ((start, setup), outcome) = match setup_and_publish.await {
        Ok(window) => (
            window,
            await_completion(&processed, scenario.expected_processed(), cancel).await,
        ),
        Err(e) => ((Instant::now(), None), Err(e)),
    };

    let duration = start.elapsed();
    // Stopped with the window — see `run_scenario_batch`.
    let resources = stop_sampler(sampler).await;

    scenario_stop.cancel();
    let mut outcome = outcome;
    for handle in handles {
        outcome = outcome.and(check_worker_outcome(handle.await));
    }

    drop(publisher);
    broker.close().await;
    outcome?;

    let latencies = recorder.compute_percentiles().await;
    Ok(finish(scenario, duration, setup, resources, latencies))
}

/// DLQ drain, in two phases. The fill (publish, then consume with a rejecting
/// handler so every message dead-letters) is **not** measured; only the drain
/// through `run_dlq` is.
///
/// Both phases run on one client, deliberately. InMemory keeps its queues
/// inside the client, so a reconnect between the phases would drain an empty
/// DLQ and report a meaningless number rather than failing.
///
/// The fill uses a [`ConsumerSupervisor`](shove::ConsumerSupervisor) rather
/// than a consumer group for the same reason: the supervisor owns a fresh
/// cancellation token, whereas a group's `run_until_timeout` trips the
/// *broker-wide* token — which is exactly why every other flow builds a new
/// broker per scenario. Tripping it here would kill the client before the
/// drain could use it.
async fn run_scenario_dlq<B, Connect, Fut>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    cancel: &CancellationToken,
    connect: &Connect,
) -> Result<ScenarioMetrics, String>
where
    B: Backend,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client>,
{
    let drain = hcfg
        .dlq_drain
        .as_ref()
        .ok_or_else(|| "backend supplied no dlq_drain closure".to_string())?;

    // ── Phase 1: fill the DLQ (unmeasured) ──
    let client = connect().await;
    let broker = Broker::<B>::from_client(client.clone());
    // This driver needs the purge more than any other: it measures the drain of
    // a queue it filled itself, so a leftover DLQ entry from the previous
    // scenario is counted as one of this scenario's N and the drain finishes
    // against messages it never published.
    purge_then_declare::<B, StressTestTopic>(hcfg, &broker).await?;
    let publisher = warmed_publisher(&broker).await?;

    let fill_epoch = Instant::now();
    let rejected = Arc::new(AtomicU64::new(0));
    let fill_recorder = Arc::new(LatencyRecorder::new());

    // Register and publish inside one fallible block so an error anywhere in
    // it still reaches the teardown — an early `?` would leave the spawned
    // fill consumers running into the next scenario.
    let fill_stop = CancellationToken::new();
    let mut fill_handles = Vec::with_capacity(scenario.consumers as usize);
    let fill = async {
        for _ in 0..scenario.consumers {
            // Zero profile: the fill is setup, so it should cost as little
            // wall-clock as possible whatever the scenario's handler profile is.
            let handler = StressTestHandler::new(
                fill_epoch,
                rejected.clone(),
                fill_recorder.clone(),
                HandlerProfile::Zero,
            )
            .rejecting();
            // `max_retries(0)` so a message dead-letters on its first
            // delivery instead of walking the hold-queue retry chain first.
            // Which side of the handler that happens on differs per backend
            // (RabbitMQ's gate fires before the first attempt, so its
            // handler never runs) — which is why fill completion prefers the
            // DLQ-depth probe over this handler's invocation count.
            let opts = ConsumerOptions::<B>::new()
                .with_max_retries(0)
                .with_prefetch_count(hcfg.prefetch_cap)
                .with_concurrent_processing(scenario.concurrent);
            let mut supervisor = broker.consumer_supervisor();
            supervisor
                .register::<StressTestTopic, _>(handler, opts)
                .map_err(|e| e.to_string())?;
            let run_stop = fill_stop.clone();
            fill_handles.push(tokio::spawn(async move {
                supervisor
                    .run_until_timeout(
                        async move { run_stop.cancelled().await },
                        Duration::from_secs(30),
                    )
                    .await
            }));
        }

        let chunks = message_chunks(
            scenario.messages,
            scenario.payload_bytes,
            fill_epoch,
            hcfg.publish_chunk_size,
        );
        for chunk in chunks {
            publisher
                .publish_batch::<StressTestTopic>(&chunk)
                .await
                .map_err(|e| format!("publish_batch: {e}"))?;
        }
        Ok::<(), String>(())
    };
    let fill_outcome = match fill.await {
        // Where a DLQ depth is supplied (SQS), the DLQ itself is the
        // completion signal, and it only advances while the fill consumers
        // keep polling, so this must run *before* the consumers are stopped.
        // The invocation counter counts attempts, duplicates included, not
        // dead-letters.
        Ok(()) => match &hcfg.dlq_depth {
            Some(depth_of) => await_dlq_depth(depth_of, scenario, cancel).await,
            None => await_completion(&rejected, scenario.messages, cancel).await,
        },
        Err(e) => Err(e),
    };
    fill_stop.cancel();
    let mut fill_outcome = fill_outcome;
    for handle in fill_handles {
        fill_outcome = fill_outcome.and(check_worker_outcome(handle.await));
    }
    drop(publisher);
    if let Err(e) = fill_outcome {
        broker.close().await;
        return Err(format!("dlq fill: {e}"));
    }

    // ── Phase 2: drain the DLQ (measured) ──
    let epoch = Instant::now();
    let recorder = Arc::new(LatencyRecorder::new());
    let processed = Arc::new(AtomicU64::new(0));
    // `epoch_relative`: the DLQ'd messages carry `published_at_ns` stamped
    // against the *fill* phase's epoch, which shares no base with this
    // phase's clock — subtracting it would produce saturated-to-zero noise.
    // Drain latency is measured from drain start instead.
    let handler =
        StressTestHandler::new(epoch, processed.clone(), recorder.clone(), scenario.handler)
            .epoch_relative();

    // Before the spawn, not after: `setup_secs` runs from the driver being
    // brought up, and constructing the consumer is part of that — the same
    // boundary every other driver takes.
    let setup_started = Instant::now();
    let dlq_stop = CancellationToken::new();
    let mut drivers = tokio::task::JoinSet::new();
    drivers.spawn(drain(client.clone(), handler, dlq_stop.clone()));

    // The readiness barrier, and the reason this flow needed a different one:
    // the measured phase drains a queue that is *already* full, so nothing it
    // publishes can carry a sentinel — a message published here lands in the
    // main queue, not the DLQ. The backlog itself is the probe instead. One
    // driver runs the whole drain, and any message reaching the handler is
    // proof that driver is assigned and polling, which is exactly what
    // `note_attached` asserts for every other flow. What the barrier excludes
    // is the consumer's own startup: on Kafka that is the group join the
    // committed document records as this flow's entire 3.2 s window.
    let barrier = await_dlq_readiness(&processed, cancel, &mut drivers).await;
    let setup = setup_started.elapsed();
    // Read in the same step that takes `start`, so the numerator and the clock
    // share one boundary — `PendingDrain::open_window`'s contract, for the
    // same reason. Whatever the drain got through before the driver noticed is
    // outside the window and comes out of the numerator with it.
    let consumed_at_start = processed.load(Ordering::Relaxed);
    let start = Instant::now();
    // Started at the barrier, not at the phase's top — see
    // `run_scenario_supervisor`.
    let sampler = ResourceSampler::start();
    // Samples taken while the consumer was starting up describe the setup this
    // window just excluded, so they are dropped here rather than folded into
    // the row's percentiles — the same boundary the sampler above is started
    // on. See `LatencyRecorder::discard_recorded`.
    recorder.discard_recorded().await;

    let outcome = match barrier {
        Ok(()) => {
            await_completion_or_driver_error(&processed, scenario.messages, cancel, &mut drivers)
                .await
        }
        Err(e) => Err(e),
    };
    let duration = start.elapsed();
    // Stopped with the window — see `run_scenario_batch`.
    let resources = sampler.stop().await;

    // Snapshotted with the window, before the teardown fires: a driver stopped
    // cooperatively can still run the handler on its way out (the batch flow
    // below flushes a residual buffer that way), and those samples belong to
    // shutdown rather than to the row being reported.
    let latencies = recorder.compute_percentiles().await;

    // No single stop signal reaches every backend's `run_dlq` (see
    // [`DlqDrainFn`]), so the teardown fires both: the scenario token for the
    // closures that select on it, and the client close that ends the rest. A
    // driver stopped either way closes its consumer on the normal path — on
    // Kafka that sends the group's LeaveGroup at once, where an aborted
    // member lingers until the session timeout and stalls the next scenario's
    // purge wait. The abort survives only as the grace fallback.
    dlq_stop.cancel();
    broker.close().await;
    stop_drivers_with_grace(&mut drivers, "dlq").await;
    outcome?;

    // A window that opened with most of the corpus already gone is not the
    // steady state the row would claim, exactly as on a drain — so it is
    // refused by the same bound rather than published as a rate over whatever
    // slice was left. Checked after the teardown above so the driver is
    // already stopped.
    let measured = scenario.messages.saturating_sub(consumed_at_start);
    if consumed_at_start >= DrainPlan::max_start(scenario.messages) {
        return Err(format!(
            "{consumed_at_start} of {} dead-lettered messages were already drained when the \
             consumer's first delivery was noticed; the window left is not a steady state. \
             Raise the corpus so the consumer comes up within the first half of it",
            scenario.messages
        ));
    }
    Ok(finish_measured(
        measured,
        duration,
        Some(setup),
        resources,
        latencies,
    ))
}

/// Hold until the DLQ drain's consumer has handled its first message.
///
/// The counterpart of [`await_worker_readiness`] for the one flow whose
/// measured phase has no publish path: there are no sentinels to place, so
/// the probe is the backlog and the flag is `processed`. Polled on
/// [`READINESS_POLL`], not the coarser progress sample, because every
/// millisecond between the first delivery and this loop noticing is corpus
/// consumed outside the window — `consumed_at_start` accounts for it exactly,
/// but a smaller number is a larger measured slice.
///
/// Keeps [`await_worker_readiness`]'s deliberate lack of a deadline: it waits
/// for the actual event, and only the run's cancellation or the driver dying
/// ends it early.
async fn await_dlq_readiness(
    processed: &AtomicU64,
    cancel: &CancellationToken,
    drivers: &mut tokio::task::JoinSet<Result<(), String>>,
) -> Result<(), String> {
    loop {
        if processed.load(Ordering::Relaxed) > 0 {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err("interrupted before the drain consumer's first delivery".to_string());
        }
        tokio::select! {
            _ = tokio::time::sleep(READINESS_POLL) => {}
            Some(joined) = drivers.join_next() => match joined {
                Ok(Err(e)) => return Err(format!("consumer driver failed: {e}")),
                // A driver that exits before delivering anything drained
                // nothing: without this the loop would spin on a counter
                // nothing can advance.
                Ok(Ok(())) => {
                    return Err(
                        "the dlq drain driver exited before its first delivery".to_string()
                    );
                }
                Err(e) if e.is_cancelled() => {}
                Err(e) => return Err(format!("consumer driver panicked: {e}")),
            },
        }
    }
}

/// Batch consume. Kafka-only: the closure exists nowhere else.
async fn run_scenario_batch<B, Connect, Fut>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    cancel: &CancellationToken,
    connect: &Connect,
) -> Result<ScenarioMetrics, String>
where
    B: Backend,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client>,
{
    let batch = hcfg
        .batch_consume
        .as_ref()
        .ok_or_else(|| "backend supplied no batch_consume closure".to_string())?;
    // No default here: a batch scenario that lost its options is a harness
    // bug, and absorbing it would stamp the row with values the run never
    // used.
    let batch_options = scenario
        .batch_options
        .ok_or_else(|| "consume_batch scenario carries no batch options".to_string())?;

    let client = connect().await;
    let broker = Broker::<B>::from_client(client.clone());
    purge_then_declare_sized::<B>(hcfg, &broker, &client, scenario.consumers).await?;
    let publisher = warmed_publisher(&broker).await?;

    let epoch = Instant::now();
    let recorder = Arc::new(LatencyRecorder::new());
    let processed = Arc::new(AtomicU64::new(0));
    // Started after the readiness barrier — see `run_scenario_supervisor`.
    let mut sampler: Option<ResourceSampler> = None;

    // A drain's corpus goes in before any loop is spawned to consume it, and
    // a rung's producer pool connects before the loops join.
    let mut pending_drain =
        prepare_drain::<B, StressTestTopic>(hcfg, scenario, &publisher, epoch, cancel).await?;
    let tracker = pending_drain.as_ref().map(|p| p.tracker.clone());
    let rung_pool = prepare_rung(hcfg, scenario, &publisher).await?;

    // One batch consumer per scenario consumer, sharing the group — the
    // scenario's `consumers` field and `effective_workers` both say N, so N
    // loops must actually run, not one loop wearing N's label.
    //
    // The count comes from `effective_workers` rather than from
    // `scenario.consumers` directly so that the loops that run and the row's
    // topology cannot drift apart: they are the same expression.
    let batch_stop = CancellationToken::new();
    let mut drivers = tokio::task::JoinSet::new();
    let workers = scenario.flow.effective_workers(scenario.consumers);
    let mut attach_flags: Vec<Arc<AtomicU64>> = Vec::with_capacity(workers as usize);
    // Before the loop, not after it: `setup_secs` is the interval from the
    // first worker being spawned to the barrier being satisfied, and the loop
    // below is inside it. Started after the loop, the wall-clock the driver
    // spends building and spawning N workers landed in neither recorded field —
    // it preceded `setup_secs` and it preceded the drain `start` — so the two
    // could not be added back up to the interval they describe.
    let setup_started = Instant::now();
    for _ in 0..workers {
        let attach = Arc::new(AtomicU64::new(0));
        attach_flags.push(attach.clone());
        let mut inner =
            StressTestHandler::new(epoch, processed.clone(), recorder.clone(), scenario.handler)
                .with_attach_counter(attach);
        if let Some(tracker) = &tracker {
            inner = inner.with_drain_tracker(tracker.clone());
        }
        let handler = StressBatchHandler::new(inner);
        drivers.spawn(batch(
            client.clone(),
            handler,
            batch_options,
            batch_stop.clone(),
        ));
    }

    // A publish failure must still fall through to the teardown below rather
    // than early-return past it and leak the running batch consumers. The
    // readiness barrier joins that block for the same reason: a barrier that
    // times out must reach the teardown, not early-return past it.
    let setup_and_publish = async {
        await_worker_readiness::<B, StressTestTopic>(
            &publisher,
            hcfg.readiness_probe.as_ref(),
            epoch,
            &attach_flags,
            cancel,
            tracker.as_deref(),
        )
        .await?;
        let setup = setup_started.elapsed();

        sampler = Some(ResourceSampler::start());
        let start = Instant::now();
        let load = match (scenario.load, rung_pool) {
            (Some(rung), Some(pool)) => Some(
                run_offered_load::<B, StressTestTopic>(
                    pool,
                    rung,
                    scenario.payload_bytes,
                    hcfg.backlog_cap(),
                    epoch,
                    start,
                    &processed,
                    hcfg.publish_chunk_size,
                    cancel,
                    Some(&mut drivers),
                )
                .await?,
            ),
            (Some(_), None) => {
                return Err("rung scenario without a producer pool".to_string());
            }
            // A drain's corpus is already in the topic; the window opens here.
            (None, _) if pending_drain.is_some() => {
                if let Some(pending) = pending_drain.as_mut() {
                    pending.open_window();
                }
                None
            }
            (None, _) => {
                return Err(format!(
                    "{} scenario has neither a rung nor a drain",
                    scenario.flow
                ));
            }
        };
        Ok::<Window, String>(Window {
            start,
            setup: Some(setup),
            load,
            pending_drain,
            drain: None,
        })
    };
    let (window, outcome) = match setup_and_publish.await {
        Ok(mut window) => {
            let outcome = settle_window(
                &mut window,
                scenario,
                &processed,
                cancel,
                Some(&mut drivers),
            )
            .await;
            (window, outcome)
        }
        Err(e) => (Window::failed(), Err(e)),
    };
    let duration = window.duration();
    // Closed with the window, not after teardown, so cpu_pct and peak RSS
    // describe the same interval as `duration_secs`: the sampler's cpu average
    // divides by its whole lifetime, and a cancelled Kafka batch driver
    // flushes its residual buffer through the handler on the way out — samples
    // and seconds that belong to shutdown, not to the row being reported.
    let resources = stop_sampler(sampler).await;
    let latencies = recorder.compute_percentiles().await;

    // Signal the drivers to stop and wait for them to close their consumers.
    // A clean close leaves the consumer group immediately; an aborted member
    // lingers in the group until the session timeout, which is what used to
    // make the next scenario's purge race group membership. Grace-capped: a
    // driver stuck ignoring the token falls back to the old abort, and the
    // purge's group-delete wait absorbs the lingering member it leaves.
    batch_stop.cancel();
    stop_drivers_with_grace(&mut drivers, "batch").await;

    drop(publisher);
    broker.close().await;
    outcome?;

    finish_window(scenario, &window, duration, resources, latencies)
}

/// Execute a single supervisor scenario (SQS, and the `consume_parallel` /
/// `consume_fifo` flows on any backend). A fresh broker is built per scenario
/// for the same reason as [`run_scenario_group`].
async fn run_scenario_supervisor<B, MkOpts, Connect, Fut>(
    hcfg: &HarnessConfig<B>,
    scenario: &Scenario,
    cancel: &CancellationToken,
    make_opts: &MkOpts,
    connect: &Connect,
) -> Result<ScenarioMetrics, String>
where
    B: Backend,
    MkOpts: Fn(u16, bool) -> ConsumerOptions<B>,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client>,
{
    let fifo = scenario.flow == Flow::ConsumeFifo;

    let client = connect().await;
    let broker = Broker::<B>::from_client(client.clone());
    if fifo {
        purge_then_declare::<B, StressSeqTopic>(hcfg, &broker).await?;
    } else {
        // Sized, not generic: this flow runs `scenario.consumers` independent
        // supervisors against one shared group, so it needs at least that many
        // partitions for the same reason the batch flow does.
        purge_then_declare_sized::<B>(hcfg, &broker, &client, scenario.consumers).await?;
    }
    let publisher = warmed_publisher(&broker).await?;

    let epoch = Instant::now();
    let recorder = Arc::new(LatencyRecorder::new());
    let processed = Arc::new(AtomicU64::new(0));

    // Started after the readiness barrier, not here: sampling across worker
    // startup and barrier idle time folds them into cpu_pct and peak RSS, and
    // the resource window then describes a different interval than the
    // throughput window does. Same reasoning as `run_scenario_broadcast`.
    let mut sampler: Option<ResourceSampler> = None;

    let prefetch = scenario.prefetch.unwrap_or_else(|| {
        default_prefetch(scenario.messages, scenario.consumers, hcfg.prefetch_cap)
    });

    // One supervisor per consumer task. `ConsumerSupervisor::register`
    // enforces per-topic uniqueness, so we can't fan out N consumers from
    // a single supervisor for the same topic — N supervisors × 1 register
    // gives equivalent parallelism (each spawns its own `consumer.run` task
    // against the shared queue).
    // Register and publish inside one fallible block so an error anywhere in
    // it still reaches the teardown below — an early `?` would leave the
    // already-spawned supervisors running into the next scenario.
    let scenario_stop = CancellationToken::new();
    // FIFO: one registration — `register_fifo` spawns the whole shard set,
    // and the scenario's `consumers` already names that shard count. N
    // registrations would run N replicas of the set, a topology no other
    // entry point measures under this label.
    let replicas = if fifo { 1 } else { scenario.consumers };
    let mut supervisor_handles = Vec::with_capacity(replicas as usize);
    // One attach flag per replica, for the readiness barrier below. FIFO gets
    // none, and the reason is the flow rather than the plumbing: a barrier is
    // only worth holding ahead of a drain, and a sequenced drain cannot be
    // measured at all — see `Flow::holds_readiness_barrier`. That flow
    // therefore keeps an unseparated window and reports `setup_secs: None`,
    // which downgrades its negligible-handler rows to
    // `HandlerCost::SetupBound` rather than letting them keep claiming to
    // measure shove.
    let mut attach_flags: Vec<Arc<AtomicU64>> = Vec::with_capacity(replicas as usize);
    // A drain publishes its corpus before any replica exists to consume it.
    if fifo && scenario.drain.is_some() {
        return Err("consume_fifo takes no drain".to_string());
    }
    let mut pending_drain =
        prepare_drain::<B, StressTestTopic>(hcfg, scenario, &publisher, epoch, cancel).await?;
    let tracker = pending_drain.as_ref().map(|p| p.tracker.clone());
    let rung_pool = prepare_rung(hcfg, scenario, &publisher).await?;
    let setup_and_publish = async {
        // Before the registration loop: `setup_secs` runs from the first worker
        // being spawned, and registering N supervisors is part of bringing them
        // up. Started after the loop, that wall-clock fell outside both
        // recorded fields — see `run_scenario_batch`, which had the same gap.
        let setup_started = Instant::now();
        for _ in 0..replicas {
            let mut handler = StressTestHandler::new(
                epoch,
                processed.clone(),
                recorder.clone(),
                scenario.handler,
            );
            if !fifo {
                let attach = Arc::new(AtomicU64::new(0));
                attach_flags.push(attach.clone());
                handler = handler.with_attach_counter(attach);
            }
            if let Some(tracker) = &tracker {
                handler = handler.with_drain_tracker(tracker.clone());
            }
            let opts = make_opts(prefetch, scenario.concurrent);
            let mut supervisor = broker.consumer_supervisor();
            if fifo {
                supervisor
                    .register_fifo::<StressSeqTopic, _>(handler, opts)
                    .await
                    .map_err(|e| e.to_string())?;
            } else {
                supervisor
                    .register::<StressTestTopic, _>(handler, opts)
                    .map_err(|e| e.to_string())?;
            }
            let run_stop = scenario_stop.clone();
            let handle = tokio::spawn(async move {
                supervisor
                    .run_until_timeout(
                        async move { run_stop.cancelled().await },
                        Duration::from_secs(30),
                    )
                    .await
            });
            supervisor_handles.push(handle);
        }

        // Hold here until every worker is assigned and polling, so the window
        // below is the drain and not the group's join latency.
        let setup = if fifo {
            None
        } else {
            await_worker_readiness::<B, StressTestTopic>(
                &publisher,
                hcfg.readiness_probe.as_ref(),
                epoch,
                &attach_flags,
                cancel,
                tracker.as_deref(),
            )
            .await?;
            Some(setup_started.elapsed())
        };

        sampler = Some(ResourceSampler::start());
        let start = Instant::now();

        let load = match (scenario.load, rung_pool, fifo) {
            (Some(rung), Some(pool), false) => Some(
                run_offered_load::<B, StressTestTopic>(
                    pool,
                    rung,
                    scenario.payload_bytes,
                    hcfg.backlog_cap(),
                    epoch,
                    start,
                    &processed,
                    hcfg.publish_chunk_size,
                    cancel,
                    None,
                )
                .await?,
            ),
            (Some(_), None, false) => {
                return Err("rung scenario without a producer pool".to_string());
            }
            (Some(_), _, true) => {
                return Err("consume_fifo takes no offered load".to_string());
            }
            // FIFO holds no barrier and takes no drain: its corpus is
            // published into the live shard set, as it always was.
            (None, _, true) => {
                let chunks = message_chunks(
                    scenario.messages,
                    scenario.payload_bytes,
                    epoch,
                    hcfg.publish_chunk_size,
                );
                for chunk in chunks {
                    publisher
                        .publish_batch::<StressSeqTopic>(&chunk)
                        .await
                        .map_err(|e| format!("publish_batch: {e}"))?;
                }
                None
            }
            // A drain's corpus is already in the queue; the window opens here.
            (None, _, false) if pending_drain.is_some() => {
                if let Some(pending) = pending_drain.as_mut() {
                    pending.open_window();
                }
                None
            }
            (None, _, false) => {
                return Err(format!(
                    "{} scenario has neither a rung nor a drain",
                    scenario.flow
                ));
            }
        };
        Ok::<Window, String>(Window {
            start,
            setup,
            load,
            pending_drain,
            drain: None,
        })
    };

    let (window, outcome) = match setup_and_publish.await {
        Ok(mut window) => {
            let outcome = settle_window(&mut window, scenario, &processed, cancel, None).await;
            (window, outcome)
        }
        Err(e) => (Window::failed(), Err(e)),
    };

    let duration = window.duration();
    // Stopped with the window — see `run_scenario_batch`.
    let resources = stop_sampler(sampler).await;

    // Signal every supervisor to stop and wait for all drains to complete.
    scenario_stop.cancel();
    let mut outcome = outcome;
    for handle in supervisor_handles {
        outcome = outcome.and(check_worker_outcome(handle.await));
    }

    drop(publisher);
    broker.close().await;
    outcome?;

    let latencies = recorder.compute_percentiles().await;
    finish_window(scenario, &window, duration, resources, latencies)
}

// ── Reporting ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScenarioResult {
    // The three dimensions added for the results schema. Placed first so a
    // hand-read of the JSON leads with what the row is, then how it scored.
    flow: String,
    mode: String,
    payload_bytes: usize,

    tier: String,
    messages: u64,
    consumers: u16,
    handler: String,
    /// How to read `throughput_msg_per_sec` — see [`HandlerCost`]. Machine
    /// readable on purpose: the sibling `handler` field is the profile's prose
    /// label, and a consumer must not have to parse `"heavy (1-5s)"` and a
    /// flow name to find out that a bar is measuring a simulated sleep.
    ///
    /// `default` is not a fallback that hides a missing marker. It exists so
    /// that a v1 document, whose rows predate the field, still deserializes
    /// far enough for the schema-version check in [`merge_results_file`] to
    /// refuse it by version and say which version it is, rather than failing
    /// earlier with a serde error about a missing field. The refusal is the
    /// same either way; only its legibility differs. A v2 row that arrives
    /// without a marker — or with one that contradicts its own flow and
    /// handler — is refused by [`validate_run`], which re-derives it.
    #[serde(default)]
    handler_cost: String,
    /// The `run_batch` knobs a `consume_batch` row ran with — present on
    /// every row of that flow, absent (not defaulted) everywhere else: a
    /// `consume_parallel` row has no batch to size, and stamping a default on
    /// it would be a false claim about what ran. `#[serde(default)]` exists
    /// for the same single reason as on `handler_cost`: so a prior-version
    /// document deserializes far enough to be refused *by version* in
    /// [`merge_results_file`] instead of dying on a missing field. A
    /// current-version row whose presence contradicts its own flow is refused
    /// by [`validate_run`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_batch_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_batch_age_ms: Option<u64>,
    throughput_msg_per_sec: f64,
    dispatch_p50_ms: f64,
    dispatch_p95_ms: f64,
    dispatch_p99_ms: f64,
    e2e_p50_ms: f64,
    e2e_p95_ms: f64,
    e2e_p99_ms: f64,
    /// This row's throughput over its family's **one-consumer** throughput —
    /// see [`ScalingKey`] for what makes two rows one family.
    ///
    /// `null` when that baseline is not published: a withheld cell
    /// (`BackendRun::withheld`) is a measurement the document declines to
    /// stand behind, and a quotient of a disclaimed number is disclaimed too.
    /// Relocating the source row while still publishing `6.8419…` — which is
    /// exactly `1,132,925 / 165,584` — would let a reader present a conclusion
    /// computed from the number it was denied, which is the same failure as
    /// publishing the number. [`validate_run`] enforces both directions: null
    /// iff the family's baseline is withheld.
    ///
    /// Nullable rather than absent, and deliberately **not** `default`: a
    /// reader built against the `f64` this used to be refuses a document that
    /// nulls it, instead of silently republishing a stale derivation. That is
    /// the refusal a `schema_version` bump would normally buy, on the one
    /// field whose meaning actually changed — and it costs no reader anything
    /// on a document that withholds nothing, where every row still carries a
    /// number.
    ///
    /// The bump itself is not available to a withholding, and not as a matter
    /// of taste: the declared version is an interlock this file enforces, not
    /// a label, and a document declaring a version this harness does not write
    /// could no longer be refreshed one backend at a time — see the
    /// `schema_version` paragraph in `benches/README.md`. Absent would
    /// buy nothing over `null` either: against a non-`default` `f64` they are
    /// the same parse failure.
    scaling_efficiency: Option<f64>,
    peak_rss_mb: f64,
    cpu_pct: f64,
    /// The measured window. On every consume flow that holds a readiness
    /// barrier this is the **drain alone** — see `setup_secs` for what was
    /// taken out of it, and [`RESULTS_SCHEMA_VERSION`] for why that makes a v2
    /// value non-comparable.
    duration_secs: f64,
    /// The fixed setup cost excluded from `duration_secs`: seconds from the
    /// first worker being spawned to every worker being assigned and polling.
    ///
    /// `null` means this flow does not separate the two, so `duration_secs`
    /// may still contain it — which is why [`HandlerCost::of`] refuses a
    /// `framework` marker on such a row. Recorded rather than merely
    /// subtracted because the number is the interesting part of the defect
    /// this field exists for: it was ~3.2 s at one Kafka consumer and ~6.5 s
    /// at four and sixteen, against drains as short as 0.05 s.
    ///
    /// `default` for the same reason as `handler_cost`: so a v1/v2 document
    /// reaches the version check and is refused by version rather than by a
    /// serde error. Absent therefore reads as "not separated", which is the
    /// truthful reading of a pre-v3 row.
    #[serde(default)]
    setup_secs: Option<f64>,
    /// The offered-load account — present on every row that ran under
    /// `--load-rates`, absent (not defaulted) on every corpus row. On a row
    /// that carries it, `throughput_msg_per_sec` is the consumers' processing
    /// rate over the window and `messages` is `load.published`. `default`
    /// exists only so a prior-version document reaches the version check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    load: Option<LoadResult>,
    /// How this row was measured — [`Method::as_str`] — present on every row
    /// of an offered-load flow and absent everywhere else. The account the
    /// row carries must agree with it: `load` on `offered_load`, `drain` on
    /// `drain`. Recorded rather than inferred so a reader never has to guess
    /// a method from which account happens to be present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    method: Option<String>,
    /// The drain account — present on every `drain` row, absent everywhere
    /// else. On a row that carries it, `throughput_msg_per_sec` is the unique
    /// completions inside the measured window over that window and
    /// `messages` is `drain.corpus`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    drain: Option<DrainResult>,
    /// Why this cell's rate is not a result, when the *measuring host* rather
    /// than the backend bounded it — one of [`COMPARABILITY_KINDS`], required
    /// on every entry of `BackendRun::withheld` and refused on every row of
    /// `results[]`.
    ///
    /// This is the one field in the schema no measurement writes. The harness
    /// cannot detect what it names (a property of the machine, established by
    /// a separate investigation), so it is added to a published document by
    /// hand against evidence recorded in `benches/README.md` — and everything
    /// else here treats it as data: [`merge_results_file`] preserves it
    /// across a single-backend merge, and [`validate_run`] holds it to the
    /// closed set, so a typo cannot silently un-withhold the cell. A fresh
    /// measurement writes the cell as an ordinary row, deliberately: the
    /// marker is a claim about one number, and a new number has to earn it
    /// again.
    ///
    /// The field names the cause; it does not do the withholding. A marked
    /// row left in `results[]` would be published as usual by any reader that
    /// does not know the field — neither this struct nor chartgen's denies
    /// unknown fields — which is why the *placement* is the mechanism and
    /// this is refused outside `withheld[]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    comparability: Option<String>,
}

/// What an offered-load rung measured, as stamped on its row. Every field a
/// verdict is derived from is recorded next to the verdict, so
/// [`validate_run`] re-derives `producer_bound` and `sustained` through
/// [`load_verdicts`] rather than trusting them.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
struct LoadResult {
    /// The rate the producer was asked to hold.
    offered_msg_per_sec: u64,
    window_secs: u64,
    producers: u16,
    /// Everything the producer published; equal to `published_at_window_end`
    /// (the window closes only once every producer has returned) and to the
    /// row's `messages`.
    published: u64,
    published_at_window_end: u64,
    processed_at_window_end: u64,
    /// `published_at_window_end` over the measured window.
    achieved_publish_msg_per_sec: f64,
    /// `published_at_window_end − processed_at_window_end`.
    lag_at_window_end: u64,
    peak_lag: u64,
    /// Seconds the consumers took to clear the residual backlog after the
    /// producer stopped.
    drain_secs: f64,
    /// The producer landed under [`LOAD_PRODUCER_FLOOR`] of the offered rate
    /// while the consumers kept up with what it did publish: the producer was
    /// the limit, and the row says nothing about the consumers.
    producer_bound: bool,
    /// The backlog cap stopped the producers early (see
    /// [`HarnessConfig::load_backlog_cap_bytes`]). Such a rung is never
    /// `sustained`, and its `duration_secs` is the window it actually ran
    /// rather than the nominal one. Absent on rows written before the cap
    /// existed, which never stopped early.
    #[serde(default)]
    backlog_capped: bool,
    /// The producer held the rate and the consumers kept up with it — see
    /// [`LOAD_SUSTAINED_MAX_LAG_RATIO`].
    sustained: bool,
}

impl LoadResult {
    fn of(rung: LoadRung, outcome: &LoadOutcome) -> Self {
        let secs = outcome.window.as_secs_f64();
        let achieved = if secs > 0.0 {
            outcome.published_at_window_end as f64 / secs
        } else {
            0.0
        };
        let lag = outcome
            .published_at_window_end
            .saturating_sub(outcome.processed_at_window_end);
        let (producer_bound, sustained) = load_verdicts(
            rung.rate_msg_per_sec,
            achieved,
            outcome.published_at_window_end,
            lag,
            outcome.peak_lag,
        );
        // A rung the cap stopped has shown the consumers cannot keep up,
        // whatever the lag ratio at the moment it stopped says.
        let sustained = sustained && !outcome.backlog_capped;
        Self {
            offered_msg_per_sec: rung.rate_msg_per_sec,
            window_secs: rung.window_secs,
            producers: rung.producers,
            published: outcome.published,
            published_at_window_end: outcome.published_at_window_end,
            processed_at_window_end: outcome.processed_at_window_end,
            achieved_publish_msg_per_sec: achieved,
            lag_at_window_end: lag,
            peak_lag: outcome.peak_lag,
            drain_secs: outcome.drain_secs,
            producer_bound,
            backlog_capped: outcome.backlog_capped,
            sustained,
        }
    }
}

/// What a drain measured, as stamped on its row. Observed counts only, no
/// derived rates: the fill rate is `corpus / fill_secs`, the row's
/// `throughput_msg_per_sec` is `(unique_at_end − unique_at_start) /
/// duration_secs`, and [`validate_run`] re-derives every identity between
/// these fields rather than trusting them.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
struct DrainResult {
    /// The corpus the scenario asked for; equal to the row's `messages`.
    corpus: u64,
    /// What the fill's counter reached; equal to `corpus` on any row that
    /// exists, since a short fill fails the scenario.
    published: u64,
    fill_secs: f64,
    /// Fill tasks.
    producers: u16,
    /// Unique completions already done when the readiness barrier passed
    /// (the window opened). Under [`DrainPlan::max_start`] on any row.
    unique_at_start: u64,
    /// Unique completions when the window closed: [`DrainPlan::end_target`].
    unique_at_end: u64,
    /// Unique completions when the drain finished; equal to `corpus`.
    unique_final: u64,
    /// Every handler invocation over the whole drain, sentinels excluded.
    deliveries: u64,
    /// `deliveries − unique_final`: redeliveries the consumers saw.
    duplicates: u64,
}

impl DrainResult {
    fn of(plan: DrainPlan, outcome: &DrainOutcome) -> Result<Self, String> {
        let duplicates = outcome
            .deliveries
            .checked_sub(outcome.unique_final)
            .ok_or_else(|| {
                format!(
                    "the drain recorded {} unique completions from only {} deliveries",
                    outcome.unique_final, outcome.deliveries
                )
            })?;
        Ok(Self {
            corpus: plan.corpus,
            published: outcome.fill.published,
            fill_secs: outcome.fill.fill_secs,
            producers: outcome.fill.producers,
            unique_at_start: outcome.unique_at_start,
            unique_at_end: outcome.unique_at_end,
            unique_final: outcome.unique_final,
            deliveries: outcome.deliveries,
            duplicates,
        })
    }

    /// The unique completions inside the measured window — the throughput
    /// numerator.
    fn window_completions(&self) -> u64 {
        self.unique_at_end.saturating_sub(self.unique_at_start)
    }
}

/// A scenario that produced no number. Deliberately a minimal identity set —
/// what failed, not how it was tuned: like `handler_cost` and `prefetch`, the
/// batch knobs are not recorded here, because every claim about what a number
/// measures rides on `results[]` rows and a failure row has no number to
/// mislabel. The `error` string carries the diagnostic.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct FailedResult {
    flow: String,
    mode: String,
    payload_bytes: usize,
    tier: String,
    messages: u64,
    consumers: u16,
    handler: String,
    /// The method the failed scenario was attempting — see
    /// `ScenarioResult::method`. A failure has no numbers, but a chart must
    /// still know that a *drain* failed here rather than plot the cell's
    /// sustained rung as its ceiling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    method: Option<String>,
    error: String,
}

/// A capability hole: a flow this backend genuinely cannot perform.
///
/// Distinct from "not measured this run" — a flow that simply was not selected
/// appears in neither `results` nor here. Emitting a zero for one of these
/// would be a factual error, not a missing measurement.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Unsupported {
    pub flow: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub name: String,
    pub version: String,
    pub deployment: String,
}

/// The stdout report. Unchanged in shape from before flows existed, so
/// `--output json` consumers keep working.
#[derive(Debug, Clone, Serialize)]
struct Report {
    backend: String,
    results: Vec<ScenarioResult>,
    failures: Vec<FailedResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackendRun {
    backend: String,
    broker: BrokerInfo,
    representative: bool,
    results: Vec<ScenarioResult>,
    failures: Vec<FailedResult>,
    unsupported: Vec<Unsupported>,
    /// Cells measured on this backend that the document declines to publish,
    /// because the measuring host rather than the backend set the number.
    /// Each entry is the row it would have been, plus the required
    /// `comparability` cause — see that field for why a withheld cell lives
    /// here rather than as a marked row in `results[]`.
    ///
    /// No run of this harness writes an entry: a withholding is a claim about
    /// the machine, which the harness cannot detect, so entries are
    /// hand-added against evidence recorded in `benches/README.md`. What the
    /// harness does is keep them honest — [`validate_run`] holds an entry to
    /// the same shape as a row and to the closed cause set, a single-backend
    /// merge preserves another backend's entries, and a re-measure of this
    /// one drops its own (a freshly built run carries none, so the drop needs
    /// no code).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    withheld: Vec<ScenarioResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Hardware {
    label: String,
    cpu: String,
    physical_cores: u32,
    ram_gb: u32,
    os: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchResults {
    schema_version: u32,
    /// The field contract these bytes conform to, from the closed
    /// [`DOCUMENT_CONTRACTS`] table, when that is not `schema_version`'s.
    /// Absent on every document the harness writes from a clean run, which is
    /// every document that deviates from nothing — see
    /// [`document_contract_for`].
    ///
    /// `#[serde(default)]` grants nothing: [`validate_document_contract`]
    /// derives the departures the rows exhibit and requires the key present
    /// exactly when they exhibit any, so an omission is caught against the
    /// rows rather than accepted by the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document_contract: Option<DocumentContract>,
    generated_at: String,
    shove_version: String,
    rust_version: String,
    hardware: Hardware,
    runs: Vec<BackendRun>,
}

/// A document's own field contract, versioned independently of
/// `schema_version` — see [`DOCUMENT_CONTRACTS`].
///
/// The two fields state one fact twice, deliberately: `version` is what a
/// reader keys on and what the refusals gate, `deviations` is what a person
/// reading the artifact sees without this table to hand.
/// [`validate_document_contract`] holds each to the other and both to the
/// rows, so the pair cannot drift.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DocumentContract {
    version: u32,
    deviations: Vec<String>,
}

// ── Provenance ──────────────────────────────────────────────────────────────

/// UTC RFC 3339, second precision.
fn generated_at() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// The toolchain reporting the results.
///
/// Read at runtime from `rustc --version` (honouring `$RUSTC`) rather than
/// baked in by a `build.rs`: adding a build script to a published crate makes
/// every downstream consumer pay for a benchmark nicety. The caveat is that
/// this reports the toolchain on `PATH` at report time, which is the same one
/// that built the binary in every normal `cargo run` invocation.
fn rust_version() -> String {
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    match std::process::Command::new(rustc).arg("--version").output() {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        _ => "unknown".to_string(),
    }
}

fn first_field(content: &str, keys: &[&str]) -> Option<String> {
    first_field_where(content, keys, |_| true)
}

/// The first non-empty value whose key is in `keys` and whose value `accept`s.
///
/// Scans in **key priority order, not file order**: `keys` is a preference
/// list, so an earlier key wins even when a later key's line comes first in the
/// file. `/proc/cpuinfo` opens with `processor : 0` and only then names the
/// `model name`, so file order would hand every caller the fallback spelling it
/// listed last.
fn first_field_where(
    content: &str,
    keys: &[&str],
    accept: impl Fn(&str) -> bool,
) -> Option<String> {
    for want in keys {
        for line in content.lines() {
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            if !k.trim().eq_ignore_ascii_case(want) {
                continue;
            }
            let v = v.trim();
            if !v.is_empty() && accept(v) {
                return Some(v.to_string());
            }
        }
    }
    None
}

/// The CPU model out of `/proc/cpuinfo`, or `None` when the kernel does not
/// name one.
///
/// aarch64 kernels expose no `model name`, so several spellings are tried. The
/// last of them, `Processor`, collides case-insensitively with the per-core
/// `processor : 0` index line every architecture emits — which published
/// `"cpu": "0"` as hardware provenance. A model string is never a bare
/// integer, so rejecting one distinguishes the index line from the genuine
/// old-ARM `Processor : ARMv7 Processor rev 3` spelling without dropping it.
/// A pure parser, compiled on every platform so its tests run everywhere;
/// only the Linux `detect_hardware` actually feeds it a real `/proc/cpuinfo`.
fn cpu_model(cpuinfo: &str) -> Option<String> {
    first_field_where(
        cpuinfo,
        &["model name", "Model", "Hardware", "Processor"],
        |v| v.parse::<u64>().is_err(),
    )
}

/// Total physical cores from `/proc/cpuinfo`, counting unique
/// `(physical id, core id)` pairs. The per-block `cpu cores` field is
/// cores-per-socket, so it under-reports every multi-socket host by the
/// socket count. `None` when the kernel exposes neither id (common on ARM),
/// in which case the caller falls back to `available_parallelism`.
fn physical_core_count(cpuinfo: &str) -> Option<u32> {
    let mut pairs = std::collections::BTreeSet::new();
    let mut physical: Option<String> = None;
    let mut core: Option<String> = None;
    for line in cpuinfo.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        match k.trim() {
            // Each per-CPU block opens with its `processor` line.
            "processor" => {
                physical = None;
                core = None;
            }
            "physical id" => physical = Some(v.trim().to_string()),
            "core id" => core = Some(v.trim().to_string()),
            _ => continue,
        }
        if let (Some(p), Some(c)) = (&physical, &core) {
            pairs.insert((p.clone(), c.clone()));
        }
    }
    (!pairs.is_empty()).then_some(pairs.len() as u32)
}

#[cfg(target_os = "linux")]
fn detect_hardware() -> Hardware {
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    // The architecture is the honest floor: it is always true, and it beats
    // "unknown" in a chart caption that exists to date and place a number.
    let cpu = cpu_model(&cpuinfo).unwrap_or_else(|| std::env::consts::ARCH.to_string());

    let physical_cores = physical_core_count(&cpuinfo)
        .or_else(|| {
            std::thread::available_parallelism()
                .ok()
                .map(|n| n.get() as u32)
        })
        .unwrap_or(0);

    let ram_gb = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|m| first_field(&m, &["MemTotal"]))
        .and_then(|v| {
            v.split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok())
        })
        .map(|kb| (kb / 1024 / 1024) as u32)
        .unwrap_or(0);

    let os = std::fs::read_to_string("/etc/os-release")
        .ok()
        .and_then(|c| {
            c.lines().find_map(|l| {
                l.strip_prefix("PRETTY_NAME=")
                    .map(|v| v.trim_matches('"').to_string())
            })
        })
        .unwrap_or_else(|| "Linux".to_string());

    Hardware {
        label: format!("{cpu} ({physical_cores}c / {ram_gb} GB)"),
        cpu,
        physical_cores,
        ram_gb,
        os,
    }
}

#[cfg(target_os = "macos")]
fn detect_hardware() -> Hardware {
    fn sysctl(key: &str) -> Option<String> {
        let out = std::process::Command::new("sysctl")
            .args(["-n", key])
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    let cpu = sysctl("machdep.cpu.brand_string").unwrap_or_else(|| "unknown".to_string());
    let physical_cores = sysctl("hw.physicalcpu")
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(0);
    let ram_gb = sysctl("hw.memsize")
        .and_then(|v| v.parse::<u64>().ok())
        .map(|b| (b / 1024 / 1024 / 1024) as u32)
        .unwrap_or(0);
    let os = std::process::Command::new("sw_vers")
        .arg("-productVersion")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| format!("macOS {}", String::from_utf8_lossy(&o.stdout).trim()))
        .unwrap_or_else(|| "macOS".to_string());

    Hardware {
        label: format!("{cpu} ({physical_cores}c / {ram_gb} GB)"),
        cpu,
        physical_cores,
        ram_gb,
        os,
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn detect_hardware() -> Hardware {
    Hardware {
        label: "unknown".to_string(),
        cpu: "unknown".to_string(),
        physical_cores: std::thread::available_parallelism()
            .map(|n| n.get() as u32)
            .unwrap_or(0),
        ram_gb: 0,
        os: std::env::consts::OS.to_string(),
    }
}

/// Merge `run` into the document at `path`, replacing any existing entry for
/// the same backend key and preserving the others.
///
/// This is what lets six single-backend binaries accumulate into the one
/// `bench-results.json` the schema names. Provenance is refreshed on every
/// write, so the file's timestamp always describes its newest measurement.
/// The document's own invariants, checked on every run a merge would write —
/// preserved and incoming alike. serde only proves the shape; a shape-valid
/// file with a foreign payload size, a flow in both lists, or a row whose
/// `handler_cost` is not what its flow, handler and recorded window measure
/// must not be re-signed as a valid results document.
fn validate_run(run: &BackendRun) -> Result<(), String> {
    fn fmt_opt<T: fmt::Display>(v: Option<T>) -> String {
        v.map_or_else(|| "absent".to_string(), |v| v.to_string())
    }

    fn check_row(
        backend: &str,
        kind: &str,
        flow: &str,
        mode: &str,
        payload_bytes: usize,
    ) -> Result<Flow, String> {
        let Some(known) = Flow::ALL.iter().find(|f| f.as_str() == flow) else {
            return Err(format!(
                "run '{backend}' has a {kind} with unknown flow '{flow}'"
            ));
        };
        if known.mode().as_str() != mode {
            return Err(format!(
                "run '{backend}' has a {kind} whose mode '{mode}' does not match flow '{flow}'"
            ));
        }
        if !PAYLOAD_SIZES.contains(&payload_bytes) {
            return Err(format!(
                "run '{backend}' has a {kind} with payload_bytes {payload_bytes} outside \
                 {PAYLOAD_SIZES:?}"
            ));
        }
        Ok(*known)
    }

    // A withheld cell is held to every rule a published row is held to: it is
    // a real measurement the document declines to publish, so an entry that
    // could not have been a valid row is one the harness never took.
    for (r, is_withheld) in run
        .results
        .iter()
        .map(|r| (r, false))
        .chain(run.withheld.iter().map(|r| (r, true)))
    {
        let kind_label = if is_withheld { "withheld" } else { "result" };
        let flow = check_row(&run.backend, kind_label, &r.flow, &r.mode, r.payload_bytes)?;
        // The one field no run writes, so the one field a hand edit can get
        // wrong — in two ways, both of which publish the number the edit
        // meant to withhold. An unrecognised marker reads as no marker
        // everywhere downstream; and a marker on a `results[]` row is ignored
        // outright by any reader that does not know the field, which is every
        // reader built before it existed. Both are refused here, on the way
        // into a merged document.
        match (is_withheld, r.comparability.as_deref()) {
            (false, Some(kind)) => {
                return Err(format!(
                    "run '{}' has a result for flow '{}' carrying comparability '{kind}'. A \
                     reader that does not know the field publishes that row anyway — move the \
                     cell to withheld[] instead",
                    run.backend, r.flow
                ));
            }
            (true, None) => {
                return Err(format!(
                    "run '{}' withholds a cell for flow '{}' without a comparability marker, so \
                     the document does not say why it is withheld",
                    run.backend, r.flow
                ));
            }
            (true, Some(kind)) if !COMPARABILITY_KINDS.contains(&kind) => {
                return Err(format!(
                    "run '{}' has a withheld cell for flow '{}' carrying comparability '{kind}', \
                     which is not one of {COMPARABILITY_KINDS:?}",
                    run.backend, r.flow
                ));
            }
            _ => {}
        }
        // `handler_cost` says what `throughput_msg_per_sec` measures, and it is
        // fully determined by the row's own flow and handler — so it is
        // checkable, not merely present. Re-derive it: a `consume_batch` +
        // `heavy` row stamped `framework` is shape-valid and passes the
        // schema-version check, and preserving it would re-sign into the
        // merged document exactly the mislabelling the field exists to
        // prevent. A missing marker fails here too — `#[serde(default)]` is
        // there so a v1 document reaches the version check, not so a v2 row
        // may decline to say what it measured.
        let Some(handler) = HandlerProfile::from_label(&r.handler) else {
            return Err(format!(
                "run '{}' has a result with unknown handler '{}'",
                run.backend, r.handler
            ));
        };
        // `setup_secs` is checked on its own before the marker built on it:
        // a barrier flow's driver records a finite, non-negative interval, a
        // publish flow's records zero (no worker to wait for), and every other
        // driver records nothing. A value outside that is one no run of the
        // flow produced, whatever marker sits next to it.
        let setup_recordable = if flow.holds_readiness_barrier() {
            matches!(r.setup_secs, Some(s) if s.is_finite() && s >= 0.0)
        } else if matches!(flow, Flow::PublishSingle | Flow::PublishBatch) {
            r.setup_secs == Some(0.0)
        } else {
            r.setup_secs.is_none()
        };
        if !setup_recordable {
            return Err(format!(
                "run '{}' has a result for flow '{}' whose setup_secs {:?} is not a value \
                 that flow's driver can record",
                run.backend, r.flow, r.setup_secs
            ));
        }
        let expected = HandlerCost::of(
            flow,
            handler,
            WindowSplit {
                setup_secs: r.setup_secs,
                duration_secs: r.duration_secs,
            },
        );
        if r.handler_cost != expected.as_str() {
            return Err(format!(
                "run '{}' has a result for flow '{}' with handler '{}', setup_secs {:?} and \
                 duration_secs {} whose handler_cost '{}' is not the '{}' that combination \
                 measures",
                run.backend,
                r.flow,
                r.handler,
                r.setup_secs,
                r.duration_secs,
                r.handler_cost,
                expected.as_str()
            ));
        }
        // Like `handler_cost`, presence is re-derived from the row's own
        // flow: `consume_batch` is the one flow that runs a sized batch, so
        // its rows must say which size — the knobs are configurable, and
        // without them a 50-row and a 500-row are byte-identical — and no
        // other flow may claim batch knobs its run never had. The values
        // themselves are free (that is the knob), except zero, which shove's
        // own builders refuse at construction: a zero row describes a run
        // that cannot exist.
        match (flow, r.max_batch_size, r.max_batch_age_ms) {
            // Before the missing-options arm, or a half-present zero would be
            // misdiagnosed as merely missing when it is present-and-illegal.
            (Flow::ConsumeBatch, size, age) if size == Some(0) || age == Some(0) => {
                return Err(format!(
                    "run '{}' has a consume_batch result with a zero batch option \
                     (max_batch_size {}, max_batch_age_ms {}); shove refuses zero at \
                     construction, so no run can have produced this row",
                    run.backend,
                    fmt_opt(size),
                    fmt_opt(age),
                ));
            }
            (Flow::ConsumeBatch, Some(_), Some(_)) => {}
            (Flow::ConsumeBatch, size, age) => {
                return Err(format!(
                    "run '{}' has a consume_batch result missing its batch options \
                     (max_batch_size {}, max_batch_age_ms {}); without them this row is \
                     indistinguishable from one measured with different knobs",
                    run.backend,
                    fmt_opt(size),
                    fmt_opt(age),
                ));
            }
            (_, None, None) => {}
            (_, size, age) => {
                return Err(format!(
                    "run '{}' has a result for flow '{}' carrying batch options \
                     (max_batch_size {}, max_batch_age_ms {}) — that flow runs no batch, \
                     so the row claims knobs its run never had",
                    run.backend,
                    r.flow,
                    fmt_opt(size),
                    fmt_opt(age),
                ));
            }
        }
        let method = validate_method(run, "result", &r.flow, flow, r.method.as_deref())?;
        match (method, r.load.is_some(), r.drain.is_some()) {
            (None, false, false)
            | (Some(Method::OfferedLoad), true, false)
            | (Some(Method::Drain), false, true) => {}
            (method, load, drain) => {
                return Err(format!(
                    "run '{}' has a result for flow '{}' whose method ({}) disagrees with the \
                     account it carries (load: {load}, drain: {drain})",
                    run.backend,
                    r.flow,
                    method.map_or("absent", |m| m.as_str()),
                ));
            }
        }
        validate_load(run, r, flow)?;
        validate_drain(run, r)?;
    }
    for f in &run.failures {
        // A failure row records a scenario that produced no number, so it
        // carries no `handler_cost` to check — but it does record the method
        // it was attempting.
        let flow = check_row(&run.backend, "failure", &f.flow, &f.mode, f.payload_bytes)?;
        validate_method(run, "failure", &f.flow, flow, f.method.as_deref())?;
    }
    let legal_flows: Vec<&str> = Flow::ALL.iter().map(|f| f.as_str()).collect();
    for u in &run.unsupported {
        if !legal_flows.contains(&u.flow.as_str()) {
            return Err(format!(
                "run '{}' lists an unknown flow '{}' as unsupported",
                run.backend, u.flow
            ));
        }
        if u.reason.trim().is_empty() {
            return Err(format!(
                "run '{}' lists flow '{}' as unsupported without a reason",
                run.backend, u.flow
            ));
        }
        // A withheld cell was measured too — the document declines to publish
        // its number, which is not the same as the backend being unable to
        // run the flow.
        if run
            .results
            .iter()
            .chain(run.withheld.iter())
            .any(|r| r.flow == u.flow)
        {
            return Err(format!(
                "run '{}' lists flow '{}' as both measured and unsupported",
                run.backend, u.flow
            ));
        }
    }
    // A cell is published or withheld, never both. The `results[]` copy would
    // chart, so the document would publish exactly the number its `withheld[]`
    // copy disclaims.
    // `method` and the rung's offered rate belong to the key: one cell
    // carries a drain row *and* a rung per offered rate, all sharing
    // flow/mode/payload/consumers/handler, so without them withholding the
    // drain would read as a duplicate of its own rungs.
    let cell_of = |r: &ScenarioResult| {
        (
            r.flow.clone(),
            r.mode.clone(),
            r.payload_bytes,
            r.consumers,
            r.handler.clone(),
            r.method.clone(),
            r.load.as_ref().map(|l| l.offered_msg_per_sec),
        )
    };
    let published: BTreeSet<_> = run.results.iter().map(cell_of).collect();
    for w in &run.withheld {
        if published.contains(&cell_of(w)) {
            return Err(format!(
                "run '{}' both publishes and withholds flow '{}' at {} B / {} consumer(s)",
                run.backend, w.flow, w.payload_bytes, w.consumers
            ));
        }
    }
    // Withholding a row withholds what was derived from it. `scaling_efficiency`
    // is each family's throughput over its lowest-consumer row, so withholding
    // that row and leaving the quotient published hands a reader the disclaimed
    // number back in derived form — 64 B / 2c publishing 6.8419… is exactly
    // 1,132,925 / 165,584, the withheld 1c measurement. Moving a row out of
    // `results[]` is therefore only half of withholding it; the other half is
    // this.
    //
    // Enforced in both directions so neither mistake is silent: a family whose
    // baseline is withheld must publish no quotient, and a family whose
    // baseline is published must publish one (a stray `null` would read as a
    // withholding the document never declared).
    let mut baseline_consumers: BTreeMap<ScalingKey, (u16, bool)> = BTreeMap::new();
    for (r, is_withheld) in run
        .results
        .iter()
        .map(|r| (r, false))
        .chain(run.withheld.iter().map(|r| (r, true)))
    {
        let entry = baseline_consumers
            .entry(ScalingKey::of(r))
            .or_insert((r.consumers, is_withheld));
        if r.consumers < entry.0 {
            *entry = (r.consumers, is_withheld);
        }
    }
    for r in &run.results {
        let baseline_withheld = baseline_consumers
            .get(&ScalingKey::of(r))
            .is_some_and(|&(_, withheld)| withheld);
        match (baseline_withheld, r.scaling_efficiency) {
            (true, Some(value)) => {
                return Err(format!(
                    "run '{}' publishes scaling_efficiency {value} for flow '{}' at {} B / {} \
                     consumer(s), but that family's one-consumer baseline is withheld — the \
                     quotient of a withheld measurement is withheld too",
                    run.backend, r.flow, r.payload_bytes, r.consumers
                ));
            }
            (false, None) => {
                return Err(format!(
                    "run '{}' nulls scaling_efficiency for flow '{}' at {} B / {} consumer(s) \
                     while that family's baseline is published — null means withheld, and \
                     nothing withholds this one",
                    run.backend, r.flow, r.payload_bytes, r.consumers
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// The offered-load account's invariants: only a flow whose driver runs a
/// paced producer may carry one, its counts must add up, `messages` must be
/// the rung's published total, and both verdicts must be what
/// [`load_verdicts`] derives from the recorded numbers — a row that disagrees
/// is a claim about the consumers that its own numbers refute.
/// A `method` is present exactly on the offered-load flows, and names one of
/// the schema's two methods.
fn validate_method(
    run: &BackendRun,
    kind: &str,
    flow_name: &str,
    flow: Flow,
    method: Option<&str>,
) -> Result<Option<Method>, String> {
    match (flow.takes_offered_load(), method) {
        (true, Some(m)) => Method::parse(m).map(Some).ok_or_else(|| {
            format!(
                "run '{}' has a {kind} for flow '{flow_name}' with unknown method '{m}'",
                run.backend
            )
        }),
        (true, None) => Err(format!(
            "run '{}' has a {kind} for flow '{flow_name}' that records no method; every \
             row and failure of an offered-load flow says whether it was a drain or a rung",
            run.backend
        )),
        (false, None) => Ok(None),
        (false, Some(m)) => Err(format!(
            "run '{}' has a {kind} for flow '{flow_name}' carrying method '{m}', which only \
             the offered-load flows record",
            run.backend
        )),
    }
}

/// Whether a row's claimed rate is the one its counts and window derive, to
/// [`RATE_TOLERANCE`]. The absolute floor lets a rate of zero match itself.
fn rate_matches(claimed: f64, derived: f64) -> bool {
    claimed.is_finite() && (claimed - derived).abs() <= (RATE_TOLERANCE * derived).max(1e-9)
}

/// Every identity a drain account states, re-derived from its own fields.
fn validate_drain(run: &BackendRun, r: &ScenarioResult) -> Result<(), String> {
    let Some(d) = &r.drain else {
        return Ok(());
    };
    let refuse = |what: &str| {
        Err(format!(
            "run '{}' has a result for flow '{}' whose drain account {what}",
            run.backend, r.flow
        ))
    };
    if d.corpus == 0 || d.producers == 0 {
        return refuse("names an empty corpus or no fill producer, which no run can have");
    }
    if r.messages != d.corpus {
        return refuse("does not match the row's `messages`, which must be the corpus");
    }
    if d.published != d.corpus {
        return refuse("records a fill that did not publish the whole corpus");
    }
    if d.unique_final != d.corpus {
        return refuse("records a drain that did not complete the whole corpus");
    }
    if d.unique_at_end != DrainPlan::end_target(d.corpus) {
        return refuse("closed its window at a count other than the corpus's end target");
    }
    if d.unique_at_start >= DrainPlan::max_start(d.corpus) || d.unique_at_start >= d.unique_at_end {
        return refuse(
            "opened its window with too much of the corpus already consumed to be a steady \
             state",
        );
    }
    match d.deliveries.checked_sub(d.unique_final) {
        Some(dups) if dups == d.duplicates => {}
        _ => return refuse("records duplicates that are not deliveries minus unique completions"),
    }
    if !(d.fill_secs.is_finite() && d.fill_secs > 0.0) {
        return refuse("has a non-finite or non-positive fill time");
    }
    if !(r.duration_secs.is_finite() && r.duration_secs > 0.0) {
        return refuse("sits on a row with a non-positive window");
    }
    let derived = d.window_completions() as f64 / r.duration_secs;
    if !rate_matches(r.throughput_msg_per_sec, derived) {
        return refuse(&format!(
            "derives a rate of {derived:.1} msg/s where the row claims {:.1}",
            r.throughput_msg_per_sec
        ));
    }
    Ok(())
}

fn validate_load(run: &BackendRun, r: &ScenarioResult, flow: Flow) -> Result<(), String> {
    let Some(l) = &r.load else {
        return Ok(());
    };
    let refuse = |what: &str| {
        Err(format!(
            "run '{}' has a result for flow '{}' whose offered-load account {what}",
            run.backend, r.flow
        ))
    };
    if !flow.takes_offered_load() {
        return refuse("belongs to a flow whose driver runs no paced producer");
    }
    if l.offered_msg_per_sec == 0 || l.window_secs == 0 || l.producers == 0 {
        return refuse(
            "names a rung with a zero rate, window or producer count, which no run can have",
        );
    }
    if !(l.achieved_publish_msg_per_sec.is_finite() && l.achieved_publish_msg_per_sec >= 0.0) {
        return refuse("has a non-finite or negative achieved publish rate");
    }
    if !(l.drain_secs.is_finite() && l.drain_secs >= 0.0) {
        return refuse("has a non-finite or negative drain time");
    }
    if l.published != l.published_at_window_end {
        return refuse(
            "records a published total other than the count at the window's end, which closes \
             only once every producer has returned",
        );
    }
    if l.peak_lag > l.published_at_window_end {
        return refuse("records a peak lag larger than everything it published");
    }
    if l.processed_at_window_end > l.published_at_window_end {
        return refuse(
            "records more messages processed than published when the window closed, which \
             one window cannot contain",
        );
    }
    if l.lag_at_window_end
        != l.published_at_window_end
            .saturating_sub(l.processed_at_window_end)
    {
        return refuse("records a lag that is not published minus processed at the window's end");
    }
    if r.messages != l.published {
        return refuse(
            "does not match the row's `messages`, which must be the rung's published total",
        );
    }
    if !(r.duration_secs.is_finite() && r.duration_secs > 0.0) {
        return refuse("sits on a row with a non-positive window");
    }
    if r.duration_secs < l.window_secs as f64 && !l.backlog_capped {
        return refuse(
            "sits on a row whose measured window is shorter than the rung's nominal window, \
             which closes only after the nominal window has elapsed unless the backlog cap \
             stopped it",
        );
    }
    let achieved = l.published_at_window_end as f64 / r.duration_secs;
    if !rate_matches(l.achieved_publish_msg_per_sec, achieved) {
        return refuse(&format!(
            "claims an achieved publish rate of {:.1} msg/s where its counts derive {achieved:.1}",
            l.achieved_publish_msg_per_sec
        ));
    }
    if l.processed_at_window_end == 0 {
        return refuse(
            "processed nothing inside its window; the harness records that rung as a failure, \
             not a row",
        );
    }
    let throughput = l.processed_at_window_end as f64 / r.duration_secs;
    if !rate_matches(r.throughput_msg_per_sec, throughput) {
        return refuse(&format!(
            "derives a processing rate of {throughput:.1} msg/s where the row claims {:.1}",
            r.throughput_msg_per_sec
        ));
    }
    if l.peak_lag < l.lag_at_window_end {
        return refuse("records a peak lag below the lag it ended the window with");
    }
    let (producer_bound, sustained) = load_verdicts(
        l.offered_msg_per_sec,
        l.achieved_publish_msg_per_sec,
        l.published_at_window_end,
        l.lag_at_window_end,
        l.peak_lag,
    );
    let sustained = sustained && !l.backlog_capped;
    if l.producer_bound != producer_bound || l.sustained != sustained {
        return refuse(&format!(
            "claims producer_bound={} sustained={} where its own numbers derive \
             producer_bound={producer_bound} sustained={sustained}",
            l.producer_bound, l.sustained
        ));
    }
    Ok(())
}

/// The deviations `runs` actually exhibit, in [`SCHEMA_DEVIATIONS`] order.
///
/// Derived rather than carried, so the declaration cannot drift from the rows
/// it describes: the harness writes what this returns on every merge, and a
/// re-measure that publishes every baseline drops the key by returning empty.
fn schema_deviations_of(runs: &[BackendRun]) -> Vec<&'static str> {
    let mut out = Vec::new();
    if runs
        .iter()
        .flat_map(|r| r.results.iter())
        .any(|r| r.scaling_efficiency.is_none())
    {
        out.push(DEVIATION_NULLABLE_SCALING_EFFICIENCY);
    }
    out
}

/// The document contract this harness would write for `runs`: `None` when the
/// rows conform to [`RESULTS_SCHEMA_VERSION`]'s field contract, otherwise the
/// [`DOCUMENT_CONTRACTS`] entry naming exactly the departures they exhibit.
///
/// Errs when the rows exhibit a set no contract names — which is a gap in the
/// table, not in the document: a new member of [`SCHEMA_DEVIATIONS`] must
/// arrive with the contract version that names it, or the harness would have
/// no accurate way to declare the file it just wrote.
fn document_contract_for(runs: &[BackendRun]) -> Result<Option<DocumentContract>, String> {
    let exhibited: BTreeSet<&str> = schema_deviations_of(runs).into_iter().collect();
    contract_naming(DOCUMENT_CONTRACTS, &exhibited)
}

/// The `table` entry naming exactly `exhibited`, or `None` when the rows
/// deviate from nothing.
///
/// Takes the table rather than reading [`DOCUMENT_CONTRACTS`] so the ambiguity
/// refusal below is reachable from a test without a second entry existing yet.
///
/// Two errors, and neither is a property of the document: the table names no
/// such set, or it names it twice. **Twice is refused rather than resolved by
/// table order.** Selecting the first match would keep serializing version 1
/// after a version 2 that redefines the same departure landed, and selecting
/// the last would re-sign preserved version 1 rows as version 2 without
/// converting them — the merge recomputes this declaration from the names
/// alone, so either choice hands an old reader bytes under a contract they do
/// not conform to. The way out is not a tie-break here but the naming rule on
/// [`DOCUMENT_CONTRACTS`]: a redefined departure gets a new name, which makes
/// the set that selects it a different set.
fn contract_naming(
    table: &[(u32, &[&str])],
    exhibited: &BTreeSet<&str>,
) -> Result<Option<DocumentContract>, String> {
    if exhibited.is_empty() {
        return Ok(None);
    }
    let mut naming = table
        .iter()
        .filter(|(_, names)| names.iter().copied().collect::<BTreeSet<&str>>() == *exhibited);
    let (version, names) = naming.next().ok_or_else(|| {
        format!(
            "no document contract names {exhibited:?} — a deviation the rows can exhibit \
             must arrive with the DOCUMENT_CONTRACTS version that names it, or a document \
             carrying it cannot declare what it conforms to"
        )
    })?;
    if let Some((also, _)) = naming.next() {
        return Err(format!(
            "document contracts {version} and {also} both name {exhibited:?} — the declaration \
             is derived from the departures the rows exhibit, so two versions over one \
             vocabulary are indistinguishable to the producer and a merge would re-sign rows \
             under whichever the table happens to list first. A contract that changes what a \
             departure means, or how it is represented, names it differently"
        ));
    }
    Ok(Some(DocumentContract {
        version: *version,
        deviations: names.iter().map(|d| (*d).to_string()).collect(),
    }))
}

/// The document-level declaration's invariants: the version is one this
/// harness knows, the expansion beside it is the closed, duplicate-free set
/// that version names, and the rows are what that version describes.
///
/// Checked **before** the version gate in [`merge_results_file`], not after,
/// because the whole point of the declaration is to describe a document whose
/// `schema_version` does not describe it. A departure the reader is told about
/// only once that version happens to match is not a declaration.
///
/// Its unrecognised-version branch is a backstop rather than the gate: that
/// refusal has to happen before any field is read, which is earlier than this
/// function can run — see [`declared_versions`]. This one still fires for a
/// caller holding rows it parsed itself.
fn validate_document_contract(
    runs: &[BackendRun],
    declared: Option<&DocumentContract>,
) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    if let Some(contract) = declared {
        for d in &contract.deviations {
            if !SCHEMA_DEVIATIONS.contains(&d.as_str()) {
                return Err(format!(
                    "document_contract.deviations lists '{d}', which is not one of \
                     {SCHEMA_DEVIATIONS:?} — a deviation nothing recognises declares nothing"
                ));
            }
            if !seen.insert(d.as_str()) {
                return Err(format!("document_contract.deviations lists '{d}' twice"));
            }
        }
        let names = DOCUMENT_CONTRACTS
            .iter()
            .find(|(v, _)| *v == contract.version)
            .map(|(_, names)| *names)
            .ok_or_else(|| {
                format!(
                    "document_contract.version {} is not one of {:?} — the document states that \
                     its field contract is not its schema_version's, and not one this harness \
                     knows either",
                    contract.version,
                    DOCUMENT_CONTRACTS
                        .iter()
                        .map(|(v, _)| *v)
                        .collect::<Vec<_>>()
                )
            })?;
        if seen != names.iter().copied().collect::<BTreeSet<&str>>() {
            return Err(format!(
                "document_contract.version {} names {names:?} but the expansion beside it lists \
                 {:?} — one of the two is stale and the document cannot say which",
                contract.version, contract.deviations
            ));
        }
    }
    let exhibited: BTreeSet<&str> = schema_deviations_of(runs).into_iter().collect();
    if let Some(d) = exhibited.difference(&seen).next() {
        return Err(format!(
            "the rows exhibit '{d}' but no document_contract declares it — the departure \
             from the declared schema_version's field contract must be stated in the document"
        ));
    }
    if let Some(d) = seen.difference(&exhibited).next() {
        return Err(format!(
            "document_contract declares '{d}' but no row exhibits it — a declaration left behind \
             by a re-measure describes a document that no longer exists"
        ));
    }
    Ok(())
}

/// The two version declarations a results document carries — `schema_version`,
/// and `document_contract.version` when it has one — read **without** the typed
/// parse.
///
/// Both readers of a results document need this and for the same reason, so
/// this mirrors `chartgen::parse_str`'s probe. A document produced under a
/// contract this binary does not know may re-type any field it already names —
/// that is precisely the evolution `document_contract.version` exists to let a
/// reader refuse — so a reader that types the whole file first fails on
/// whichever re-typed field serde reaches and reports a generic data error,
/// never reaching the declaration that explains it. The declarations are
/// readable without knowing the field contract, so they are read first.
///
/// Nothing but the versions is modelled here: unknown fields are ignored by
/// default, `runs` is not named at all, and everything else the merge checks
/// needs the typed rows and is checked there.
fn declared_versions(raw: &str) -> Result<(u32, Option<u32>), serde_json::Error> {
    #[derive(Deserialize)]
    struct VersionProbe {
        #[serde(default)]
        schema_version: u32,
        #[serde(default)]
        document_contract: Option<ContractProbe>,
    }
    #[derive(Deserialize)]
    struct ContractProbe {
        version: u32,
    }
    let probe: VersionProbe = serde_json::from_str(raw)?;
    Ok((
        probe.schema_version,
        probe.document_contract.map(|c| c.version),
    ))
}

/// Whether `version` is a contract this binary can write — the predicate both
/// version refusals gate on, so the preflight cannot come to a different answer
/// than the merge it is predicting.
fn known_document_contract(version: u32) -> bool {
    DOCUMENT_CONTRACTS.iter().any(|(v, _)| *v == version)
}

/// The contract versions this binary knows, for a refusal to name.
fn known_document_contracts() -> Vec<u32> {
    DOCUMENT_CONTRACTS.iter().map(|(v, _)| *v).collect()
}

fn merge_results_file(
    path: &str,
    run: BackendRun,
    hardware_label: Option<&str>,
) -> Result<(), String> {
    let mut hardware = detect_hardware();
    let rust = rust_version();
    let shove = env!("CARGO_PKG_VERSION");

    let mut existing_label: Option<String> = None;
    let mut existing: Vec<BackendRun> = match std::fs::read_to_string(path) {
        Ok(content) => {
            // Both version declarations before the typed parse, not after: a
            // document produced under a contract this binary does not know may
            // re-type a field this binary does know, and the parse error that
            // would surface is not the refusal its declaration earns. See
            // `declared_versions`.
            let (declared_schema, declared_contract) = declared_versions(&content)
                .map_err(|e| format!("{path} exists but is not a results document: {e}"))?;
            if let Some(v) = declared_contract.filter(|v| !known_document_contract(*v)) {
                return Err(format!(
                    "{path} declares document_contract.version {v}, which is not one of {:?} — \
                     it states that its field contract is neither its schema_version's nor one \
                     this harness knows, so nothing here can read its rows. Move it aside first.",
                    known_document_contracts()
                ));
            }
            let doc = serde_json::from_str::<BenchResults>(&content).map_err(|e| {
                // A document whose declared version is not this binary's is
                // refused for the version below when it happens to stay
                // shape-compatible; when it does not, the version is still the
                // reason, and saying so beats a field-level serde error.
                if declared_schema != RESULTS_SCHEMA_VERSION {
                    format!(
                        "{path} is a v{declared_schema} results document this harness cannot \
                         read ({e}); it writes v{RESULTS_SCHEMA_VERSION} — move it aside first."
                    )
                } else {
                    format!(
                        "{path} exists but is not a v{RESULTS_SCHEMA_VERSION} results document: {e}"
                    )
                }
            })?;
            // Before the version gate on purpose: this declaration describes a
            // document whose declared version does not describe it, so a
            // check that only runs once the version matches would never see
            // the documents it exists for.
            validate_document_contract(&doc.runs, doc.document_contract.as_ref()).map_err(|e| {
                format!("{path} declares its contract wrongly ({e}) — refusing to rewrite it")
            })?;
            // A future version's document is shape-compatible enough to
            // deserialize, so without this it would be silently rewritten
            // under this binary's older header, with whatever fields this
            // binary does not know about dropped. Refuse instead: the six backend binaries accumulate into
            // one file, and a downgrade would corrupt the other five's rows.
            if doc.schema_version != RESULTS_SCHEMA_VERSION {
                return Err(format!(
                    "{path} is a v{} results document; this harness writes v{RESULTS_SCHEMA_VERSION}. \
                     Merging would silently re-sign its runs under this binary's header — \
                     move it aside first.",
                    doc.schema_version
                ));
            }
            // Provenance is document-level, so a merge from a different host,
            // toolchain, or crate build would silently re-attribute every
            // preserved run to this invocation's environment — the exact
            // mislabelling the provenance block exists to prevent. Refuse
            // instead, mirroring the schema-version contract above.
            let mut mismatches = Vec::new();
            if doc.shove_version != shove {
                mismatches.push(format!("shove_version {} != {shove}", doc.shove_version));
            }
            if doc.rust_version != rust {
                mismatches.push(format!("rust_version {} != {rust}", doc.rust_version));
            }
            if doc.hardware.cpu != hardware.cpu {
                mismatches.push(format!("cpu {} != {}", doc.hardware.cpu, hardware.cpu));
            }
            if doc.hardware.os != hardware.os {
                mismatches.push(format!("os {} != {}", doc.hardware.os, hardware.os));
            }
            if doc.hardware.physical_cores != hardware.physical_cores {
                mismatches.push(format!(
                    "physical_cores {} != {}",
                    doc.hardware.physical_cores, hardware.physical_cores
                ));
            }
            if doc.hardware.ram_gb != hardware.ram_gb {
                mismatches.push(format!(
                    "ram_gb {} != {}",
                    doc.hardware.ram_gb, hardware.ram_gb
                ));
            }
            if !mismatches.is_empty() {
                return Err(format!(
                    "{path} was generated in a different environment ({}); merging would \
                     re-attribute its runs to this one — move it aside first.",
                    mismatches.join(", ")
                ));
            }
            existing_label = Some(doc.hardware.label.clone());
            for preserved in &doc.runs {
                validate_run(preserved).map_err(|e| {
                    format!(
                        "{path} holds an invalid v{RESULTS_SCHEMA_VERSION} document ({e}) — \
                         refusing to rewrite it"
                    )
                })?;
            }
            doc.runs
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("read {path}: {e}")),
    };
    validate_run(&run)?;

    existing.retain(|r| r.backend != run.backend);
    existing.push(run);
    existing.sort_by(|a, b| a.backend.cmp(&b.backend));

    // An explicit override names the document; without one, a label an
    // earlier invocation set must survive the merge — resetting it to the
    // detected default would silently relabel every preserved run.
    if let Some(label) = hardware_label {
        hardware.label = label.to_string();
    } else if let Some(label) = existing_label {
        hardware.label = label;
    }

    let doc = BenchResults {
        schema_version: RESULTS_SCHEMA_VERSION,
        // Re-derived from the merged rows rather than carried over from the
        // input, so a declaration cannot outlive the rows it describes. That
        // is not a re-signing of the preserved rows: `validate_document_contract`
        // has already held the input's declaration to the set its rows exhibit,
        // and one set names at most one version, so for the preserved rows this
        // recomputes the declaration they arrived with. It moves only when the
        // incoming run brings a departure they did not have — which is a fact
        // about the merged document, and the merged document is what it declares.
        document_contract: document_contract_for(&existing)?,
        generated_at: generated_at(),
        shove_version: shove.to_string(),
        rust_version: rust,
        hardware,
        runs: existing,
    };

    if let Some(parent) = std::path::Path::new(path).parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    let json = serde_json::to_string_pretty(&doc).map_err(|e| format!("serialize results: {e}"))?;
    std::fs::write(path, json + "\n").map_err(|e| format!("write {path}: {e}"))
}

/// Everything that must match for two rows to be comparable on a scaling
/// curve — that is, every dimension *except* the consumer count being varied.
///
/// Before flows and payloads existed this was `(tier, messages, handler)`.
/// Flow and payload joined the key so a 64 KiB row cannot baseline a 64 B
/// one — and `messages` had to leave it: the total scales *with* the swept
/// consumer count, so keying on it put every row in its own family and the
/// published `scaling_efficiency` was 1.0 everywhere by construction.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ScalingKey {
    flow: String,
    payload_bytes: usize,
    tier: String,
    handler: String,
    /// The offered rate, or 0 on a corpus row: a consumer sweep is only
    /// comparable rung against the same rung.
    offered_msg_per_sec: u64,
}

impl ScalingKey {
    fn of(r: &ScenarioResult) -> Self {
        Self {
            flow: r.flow.clone(),
            payload_bytes: r.payload_bytes,
            tier: r.tier.clone(),
            handler: r.handler.clone(),
            offered_msg_per_sec: r.load.map_or(0, |l| l.offered_msg_per_sec),
        }
    }
}

fn compute_scaling(results: &mut [ScenarioResult]) {
    let mut baselines: BTreeMap<ScalingKey, (u16, f64)> = BTreeMap::new();
    for r in results.iter() {
        let entry = baselines
            .entry(ScalingKey::of(r))
            .or_insert((r.consumers, r.throughput_msg_per_sec));
        if r.consumers < entry.0 {
            *entry = (r.consumers, r.throughput_msg_per_sec);
        }
    }
    for r in results.iter_mut() {
        if let Some(&(_, baseline)) = baselines.get(&ScalingKey::of(r))
            && baseline > 0.0
        {
            // Always `Some` here: a run computes this over its own complete
            // sweep, which always contains its own baseline. `None` is only
            // ever reached by withholding that baseline afterwards, which no
            // run does — see `BackendRun::withheld`.
            r.scaling_efficiency = Some(r.throughput_msg_per_sec / baseline);
        }
    }
}

fn print_table(report: &Report) {
    println!();
    println!("Backend: {}", report.backend);
    println!(
        "{:<16} {:>7} {:<10} {:>8} {:>5} {:>8} {:>8}  {:>9} {:>9} {:>9}  {:>9} {:>9} {:>9}  {:>6} {:>7} {:>5}",
        "FLOW",
        "PAYLOAD",
        "TIER",
        "MSGS",
        "C",
        "HANDLER",
        "MSG/SEC",
        "disp p50",
        "disp p95",
        "disp p99",
        "e2e p50",
        "e2e p95",
        "e2e p99",
        "SCALE",
        "RSS(MB)",
        "CPU%"
    );
    println!("{}", "-".repeat(170));
    for r in &report.results {
        println!(
            "{:<16} {:>7} {:<10} {:>8} {:>5} {:>8} {:>8.0}  {:>8.1}ms {:>8.1}ms {:>8.1}ms  {:>8.1}ms {:>8.1}ms {:>8.1}ms  {:>6} {:>7.1} {:>4.0}%",
            r.flow,
            r.payload_bytes,
            r.tier,
            r.messages,
            r.consumers,
            r.handler,
            r.throughput_msg_per_sec,
            r.dispatch_p50_ms,
            r.dispatch_p95_ms,
            r.dispatch_p99_ms,
            r.e2e_p50_ms,
            r.e2e_p95_ms,
            r.e2e_p99_ms,
            // `-` where the family's baseline is withheld: a quotient of a
            // withheld measurement is not a number this table may print.
            r.scaling_efficiency
                .map_or_else(|| "     -".to_string(), |s| format!("{s:>5.1}x")),
            r.peak_rss_mb,
            r.cpu_pct,
        );
    }
    println!();
    println!("dispatch = publish → handler entry (queue wait + framework overhead)");
    println!("e2e      = publish → handler completion (dispatch + handler work)");
    println!("publish-only flows report the publish call's own latency in both columns");
    println!("dlq_drain reports latency relative to drain start, not original publish");
    let load_rows: Vec<(&ScenarioResult, &LoadResult)> = report
        .results
        .iter()
        .filter_map(|r| r.load.as_ref().map(|l| (r, l)))
        .collect();
    if !load_rows.is_empty() {
        println!();
        println!(
            "Offered-load rungs (MSG/SEC above is what the consumers processed during the window):"
        );
        println!(
            "{:<16} {:>7} {:>5} {:>9} {:>9} {:>9} {:>9} {:>9} {:>7}  VERDICT",
            "FLOW",
            "PAYLOAD",
            "C",
            "OFFERED",
            "ACHIEVED",
            "CONSUMED",
            "LAG@END",
            "PEAK LAG",
            "DRAIN"
        );
        println!("{}", "-".repeat(110));
        for (r, l) in load_rows {
            let verdict = if l.producer_bound {
                "producer-bound"
            } else if l.sustained {
                "sustained"
            } else {
                "not sustained"
            };
            println!(
                "{:<16} {:>7} {:>5} {:>9} {:>9.0} {:>9.0} {:>9} {:>9} {:>6.1}s  {}",
                r.flow,
                r.payload_bytes,
                r.consumers,
                l.offered_msg_per_sec,
                l.achieved_publish_msg_per_sec,
                r.throughput_msg_per_sec,
                l.lag_at_window_end,
                l.peak_lag,
                l.drain_secs,
                verdict,
            );
        }
    }
    if !report.failures.is_empty() {
        println!("\nFailed scenarios:");
        for f in &report.failures {
            println!(
                "  {} | {}B | {} | {}msg | {}c | {} — {}",
                f.flow, f.payload_bytes, f.tier, f.messages, f.consumers, f.handler, f.error
            );
        }
    }
}

// ── Entry points ────────────────────────────────────────────────────────────

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn".parse().unwrap()),
        )
        .try_init();
}

static CANCEL: OnceLock<CancellationToken> = OnceLock::new();

/// Registers the OS-level ctrl-c handler as a side effect of construction,
/// unlike `tokio::signal::ctrl_c()`, which registers on first poll.
#[cfg(unix)]
fn interrupt_listener() -> std::io::Result<tokio::signal::unix::Signal> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
}

#[cfg(windows)]
fn interrupt_listener() -> std::io::Result<tokio::signal::windows::CtrlC> {
    tokio::signal::windows::ctrl_c()
}

/// Install the ctrl-c watcher and return the run's cancellation token.
/// Idempotent: the first call installs the handler, every call returns the
/// same token.
///
/// Call it before starting a container. Until the handler is installed SIGINT
/// keeps its default action, which ends the process without running
/// destructors or `atexit` hooks, so a ctrl-c during an image pull or a
/// readiness wait would leak the container. The OS handler is registered
/// synchronously, before this returns, so there is no window between the call
/// and `start()`. Once installed, a ctrl-c only cancels the token: startup
/// finishes, the run skips every scenario, the report is written and the
/// container is removed.
///
/// Fail-fast: a process that cannot register the handler stops here, before
/// it has a container to leak.
pub fn spawn_ctrlc_watcher() -> CancellationToken {
    CANCEL
        .get_or_init(|| {
            let mut interrupt = match interrupt_listener() {
                Ok(listener) => listener,
                Err(e) => {
                    eprintln!("cannot register the ctrl-c handler: {e}");
                    std::process::exit(1);
                }
            };
            let cancel = CancellationToken::new();
            let clone = cancel.clone();
            tokio::spawn(async move {
                interrupt.recv().await;
                eprintln!("\ninterrupted, shutting down gracefully...");
                clone.cancel();
            });
            cancel
        })
        .clone()
}

/// Every flow this backend records in `unsupported[]`: the holes its wrapper
/// declared, plus `consume_batch` when the wrapper wires no batch driver.
fn unsupported_flows<B: Backend>(hcfg: &HarnessConfig<B>) -> Vec<Unsupported> {
    let mut out = hcfg.unsupported.clone();
    let batch = Flow::ConsumeBatch.as_str();
    if hcfg.batch_consume.is_none() && !out.iter().any(|u| u.flow == batch) {
        out.push(Unsupported {
            flow: batch.to_string(),
            reason: "this backend's stress binary does not wire a batch consume \
                     flow; that is harness wiring, not a statement about which \
                     backends implement the primitive (see `HasBatchConsumption`)"
                .to_string(),
        });
    }
    out
}

/// The flows [`run_supervisor_scenarios`] cannot drive on this backend that
/// its wrapper has not declared unsupported, or `None` when there are none.
/// That entry point has no coordinated group to run, and no broadcast driver
/// unless [`HarnessConfig::with_broadcast`] supplied one; an undeclared hole
/// would surface as a failure row claiming the benchmark broke.
fn undeclared_supervisor_holes<B: Backend>(hcfg: &HarnessConfig<B>) -> Option<String> {
    let declared = unsupported_flows(hcfg);
    let holes: Vec<&str> = [
        Some(Flow::ConsumerGroup),
        hcfg.broadcast.is_none().then_some(Flow::Broadcast),
    ]
    .into_iter()
    .flatten()
    .map(|f| f.as_str())
    .filter(|f| !declared.iter().any(|u| u.flow == *f))
    .collect();
    (!holes.is_empty()).then(|| {
        format!(
            "the {} stress binary cannot run {} without coordinated groups and does not \
             declare why; add `HarnessConfig::unsupported` with the backend's own reason",
            hcfg.backend_name,
            holes.join(", ")
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn finalize_report<B: Backend>(
    mut results: Vec<ScenarioResult>,
    failures: Vec<FailedResult>,
    hcfg: &HarnessConfig<B>,
    cli: &Cli,
    unsupported: Vec<Unsupported>,
    interrupted: bool,
) {
    compute_scaling(&mut results);

    let mut results_file_failed = false;
    if interrupted && cli.results_file.is_some() {
        // The merge replaces this backend's whole entry, so a partial sweep
        // would silently overwrite a complete one and still look
        // publishable. Print what ran, keep the file untouched, exit red.
        eprintln!(
            "interrupted: results file not updated — a partial run must not replace a \
             complete one"
        );
        results_file_failed = true;
    } else if let Some(path) = cli.results_file.as_deref() {
        let run = BackendRun {
            backend: hcfg.backend_name.to_string(),
            broker: hcfg.broker.clone(),
            representative: hcfg.representative,
            results: results.clone(),
            failures: failures.clone(),
            unsupported,
            // Never written by a run: a withholding is a claim about the
            // machine, hand-added against evidence. A re-measure of this
            // backend therefore drops whatever the document withheld for it,
            // which is the intended semantics — the new numbers earn it again
            // or they do not need it.
            withheld: Vec::new(),
        };
        match merge_results_file(path, run, cli.hardware_label.as_deref()) {
            Ok(()) => eprintln!("wrote results to {path}"),
            Err(e) => {
                eprintln!("failed to write results to {path}: {e}");
                results_file_failed = true;
            }
        }
    }

    let report = Report {
        backend: hcfg.backend_name.to_string(),
        results,
        failures,
    };
    match cli.output {
        OutputFormat::Json => match serde_json::to_string_pretty(&report) {
            Ok(json) => println!("{json}"),
            Err(e) => eprintln!("failed to serialize report: {e}"),
        },
        OutputFormat::Table => {
            print_table(&report);
        }
    }

    // The table is printed first so the run's numbers are never lost to the
    // exit, but a results file the caller asked for and did not get has to be
    // a red run. Task 5's chart-staleness leg regenerates SVGs from this file;
    // exiting 0 with it missing or stale is exactly how a benchmark silently
    // publishes yesterday's numbers. Only reachable when `--results-file` was
    // passed, so no existing invocation changes its exit code.
    if results_file_failed {
        std::process::exit(1);
    }
}

fn push_metrics(results: &mut Vec<ScenarioResult>, scenario: &Scenario, m: ScenarioMetrics) {
    eprintln!(
        "  -> {:.1} msg/s | dispatch p50={:.1}ms p99={:.1}ms | e2e p50={:.1}ms p99={:.1}ms | cpu={:.0}% rss={:.1}MB | {:.1}s",
        m.throughput,
        m.latencies.dispatch_p50,
        m.latencies.dispatch_p99,
        m.latencies.e2e_p50,
        m.latencies.e2e_p99,
        m.cpu_pct,
        m.peak_rss_mb,
        m.duration_secs
    );
    if let Some(l) = &m.load {
        eprintln!(
            "     load: offered {}/s, producer achieved {:.0}/s, lag at window end {} (peak {}), \
             drained in {:.1}s — {}",
            l.offered_msg_per_sec,
            l.achieved_publish_msg_per_sec,
            l.lag_at_window_end,
            l.peak_lag,
            l.drain_secs,
            if l.producer_bound {
                "producer-bound"
            } else if l.sustained {
                "sustained"
            } else {
                "NOT sustained"
            }
        );
    }
    if let Some(d) = &m.drain {
        eprintln!(
            "     drain: corpus {} filled in {:.1}s by {} producers; window opened at {} unique \
             and closed at {}; {} deliveries ({} duplicates)",
            d.corpus,
            d.fill_secs,
            d.producers,
            d.unique_at_start,
            d.unique_at_end,
            d.deliveries,
            d.duplicates
        );
    }
    results.push(ScenarioResult {
        flow: scenario.flow.as_str().to_string(),
        mode: scenario.flow.mode().as_str().to_string(),
        payload_bytes: scenario.payload_bytes,
        tier: scenario.tier.to_string(),
        // A rung's corpus is what its producer managed, not what it was asked.
        messages: m.load.map_or(scenario.messages, |l| l.published),
        consumers: scenario.consumers,
        handler: scenario.handler.to_string(),
        handler_cost: scenario
            .handler_cost(WindowSplit {
                setup_secs: m.setup_secs,
                duration_secs: m.duration_secs,
            })
            .as_str()
            .to_string(),
        max_batch_size: scenario.batch_options.map(|o| o.max_batch_size.get()),
        max_batch_age_ms: scenario.batch_options.map(|o| o.max_batch_age_ms.get()),
        throughput_msg_per_sec: m.throughput,
        dispatch_p50_ms: m.latencies.dispatch_p50,
        dispatch_p95_ms: m.latencies.dispatch_p95,
        dispatch_p99_ms: m.latencies.dispatch_p99,
        e2e_p50_ms: m.latencies.e2e_p50,
        e2e_p95_ms: m.latencies.e2e_p95,
        e2e_p99_ms: m.latencies.e2e_p99,
        // Filled in by `compute_scaling` once the whole sweep is in hand.
        scaling_efficiency: Some(0.0),
        peak_rss_mb: m.peak_rss_mb,
        cpu_pct: m.cpu_pct,
        duration_secs: m.duration_secs,
        setup_secs: m.setup_secs,
        load: m.load,
        method: scenario.method().map(|m| m.as_str().to_string()),
        drain: m.drain,
        // Never written by a measurement — see the field's doc.
        comparability: None,
    });
}

fn push_failure(failures: &mut Vec<FailedResult>, scenario: &Scenario, error: String) {
    eprintln!("  -> FAILED: {error}");
    failures.push(FailedResult {
        flow: scenario.flow.as_str().to_string(),
        mode: scenario.flow.mode().as_str().to_string(),
        payload_bytes: scenario.payload_bytes,
        tier: scenario.tier.to_string(),
        messages: scenario.messages,
        consumers: scenario.consumers,
        handler: scenario.handler.to_string(),
        method: scenario.method().map(|m| m.as_str().to_string()),
        error,
    });
}

fn announce(hcfg_name: &str, concurrent: bool, count: usize) {
    eprintln!(
        "shove stress benchmarks — {}{}",
        hcfg_name,
        if concurrent { " (concurrent)" } else { "" }
    );
    eprintln!("scenarios: {count}\n");
}

/// Why a selected flow will not be run on this backend, or `None` to run it.
///
/// A flow that cannot run must end up **absent** from `results[]` — never a
/// `0.0` row, and never a `failures[]` row either. A failure means "we tried
/// and it broke", which is a different and much more alarming claim than "this
/// backend has no such primitive". Splitting the two is the whole point of
/// `unsupported[]`, so the split is made here, before anything executes.
fn skip_reason<B: Backend>(hcfg: &HarnessConfig<B>, flow: Flow) -> Option<String> {
    if let Some(u) = unsupported_flows(hcfg)
        .iter()
        .find(|u| u.flow == flow.as_str())
    {
        return Some(format!("unsupported: {}", u.reason));
    }
    match flow {
        Flow::Autoscaler => Some(
            "not part of this harness; the autoscaler is benched by benches/autoscaler.rs"
                .to_string(),
        ),
        // `supervisor` and `consume_parallel` drive the same `run` primitive
        // through the same harness. The results schema assigns the
        // `supervisor` name to SQS and `consume_parallel` to everyone else, so
        // each backend runs one of them and says why it dropped the other
        // rather than publishing the same measurement twice under two names.
        Flow::Supervisor | Flow::ConsumeParallel if flow != hcfg.parallel_flow => Some(format!(
            "`{flow}` is spelled `{}` on this backend; it is the same `run` primitive through \
             the same harness",
            hcfg.parallel_flow
        )),
        _ => None,
    }
}

/// Drop the flows this backend will not run, and the drain rows of a
/// backend that writes none, printing one line per dropped kind. Never
/// silent: a scenario that vanishes without explanation reads as "covered"
/// when it was not.
fn filter_scenarios<B: Backend>(
    hcfg: &HarnessConfig<B>,
    scenarios: Vec<Scenario>,
) -> Vec<Scenario> {
    let mut announced: Vec<Flow> = Vec::new();
    let mut drain_announced = false;
    let mut kept = Vec::with_capacity(scenarios.len());
    for scenario in scenarios {
        if let Some(reason) = skip_reason(hcfg, scenario.flow) {
            if !announced.contains(&scenario.flow) {
                announced.push(scenario.flow);
                eprintln!("skipping {} — {reason}", scenario.flow);
            }
            continue;
        }
        if let (Some(reason), Some(_)) = (hcfg.drainless, scenario.drain) {
            if !drain_announced {
                drain_announced = true;
                eprintln!("skipping every drain row — {reason}");
            }
            continue;
        }
        let holds_backlog =
            scenario.drain.is_some() || scenario.load.is_some() || fills_one_queue(scenario.flow);
        if let Some((limit, reason)) = hcfg.backlog_payload_limit
            && holds_backlog
            && scenario.payload_bytes > limit
        {
            if !drain_announced {
                drain_announced = true;
                eprintln!(
                    "skipping drains, offered-load rungs, publish cells and dlq_drain above \
                     {limit} B — {reason}"
                );
            }
            continue;
        }
        kept.push(scenario);
    }
    if !announced.is_empty() || drain_announced {
        eprintln!();
    }
    kept
}

/// A drainless backend measures its consume flows on the offered-load
/// ladder alone, so without `--load-rates` a selected consume flow would run
/// nothing. Refused rather than left to exit green having measured nothing.
fn refused_drainless_selection<B: Backend>(
    cli: &Cli,
    hcfg: &HarnessConfig<B>,
    selected: &[Flow],
) -> Option<String> {
    let reason = hcfg.drainless?;
    if cli.load_rates.is_some() {
        return None;
    }
    let ladder_only: Vec<Flow> = selected
        .iter()
        .copied()
        .filter(|f| f.takes_offered_load() && skip_reason(hcfg, *f).is_none())
        .collect();
    (!ladder_only.is_empty()).then(|| {
        format!(
            "{} write no drain row on this backend ({reason}), so they are measured only on \
             the offered-load ladder; add `--load-rates`, or drop the flows.",
            flow_list(&ladder_only)
        )
    })
}

/// The `--drain-*` flags on a drainless backend: inert, and said so rather
/// than refused, so the one pinned matrix still runs on every backend.
fn inert_drain_flags_note<B: Backend>(cli: &Cli, hcfg: &HarnessConfig<B>) -> Option<String> {
    let reason = hcfg.drainless?;
    let flags: Vec<&str> = [
        cli.drain_messages.map(|_| "--drain-messages"),
        cli.drain_max_bytes.map(|_| "--drain-max-bytes"),
    ]
    .into_iter()
    .flatten()
    .collect();
    (!flags.is_empty()).then(|| {
        format!(
            "note: nothing in this invocation reads {} — this backend writes no drain row \
             ({reason})",
            flags.join(" / ")
        )
    })
}

/// The batch flags this invocation passed, by name — empty when none was.
fn passed_batch_flags(cli: &Cli) -> Vec<&'static str> {
    [
        cli.batch_max_size.map(|_| "--batch-max-size"),
        cli.batch_max_age_ms.map(|_| "--batch-max-age-ms"),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Why an invocation that passed a batch flag must be refused outright, or
/// `None` to proceed. `Some` exactly when a flag was given and the *selected*
/// flow set contains no `consume-batch`: whatever the backend, nothing this
/// invocation could ever run reads the knob, so continuing is the
/// parsed-and-dropped defect at invocation level — the run would exit green
/// having measured nothing the flag described. The caller can always fix
/// this invocation (select the flow or drop the flag), which is what makes a
/// hard refusal right here and wrong for a capability gap — that case is
/// [`inert_batch_flags_note`].
fn refused_batch_flags(cli: &Cli, selected: &[Flow]) -> Option<String> {
    let flags = passed_batch_flags(cli);
    if flags.is_empty() || selected.contains(&Flow::ConsumeBatch) {
        return None;
    }
    Some(format!(
        "nothing in this invocation reads {}: the selected flows ({}) do not include \
         consume-batch. Add `--flow consume-batch`, or drop the flag.",
        flags.join(" / "),
        flow_list(selected),
    ))
}

/// The capability half of the guard: `consume-batch` *was* selected and a
/// batch flag passed, but this backend will drop the flow (`skip` is
/// [`skip_reason`]'s verdict, carrying the actual cause rather than a guess
/// reconstructed from the filtered list). Killing the run here would break
/// the documented six-binary sweep — one flag set accumulating one results
/// file across every backend — so follow the flow's own precedent instead:
/// say the knob is inert on this backend and continue with the other flows.
/// No row lies either way, because no `consume_batch` row is produced at all.
fn inert_batch_flags_note(cli: &Cli, selected: &[Flow], skip: Option<&str>) -> Option<String> {
    let flags = passed_batch_flags(cli);
    if flags.is_empty() || !selected.contains(&Flow::ConsumeBatch) {
        return None;
    }
    let skip = skip?;
    Some(format!(
        "note: nothing in this invocation reads {} — consume-batch was selected but \
         is dropped on this backend ({skip})",
        flags.join(" / "),
    ))
}

/// Why an invocation's offered-load flags must be refused outright, or `None`
/// to proceed. Same rule as [`refused_batch_flags`]: a knob nothing in the
/// invocation reads is the parsed-and-dropped defect at invocation level.
/// `--load-window-secs` and `--load-producers` shape a ladder only
/// `--load-rates` creates, and `--load-rates` itself only applies to the flows
/// [`Flow::takes_offered_load`] names.
fn refused_load_flags(cli: &Cli, selected: &[Flow]) -> Option<String> {
    // `--load-producers` is not a dependent: it also sizes a drain's fill,
    // which every selection with an offered-load flow runs.
    match &cli.load_rates {
        None if cli.load_window_secs.is_some() => Some(
            "--load-window-secs only shapes the offered-load ladder, and no `--load-rates` was \
             given. Add `--load-rates`, or drop the flag."
                .to_string(),
        ),
        None if cli.load_producers.is_some() && !selected.iter().any(Flow::takes_offered_load) => {
            Some(format!(
                "nothing in this invocation reads --load-producers: the selected flows ({}) \
                 include none of the offered-load flows (consumer-group, consume-parallel, \
                 consume-batch, supervisor), so there is no ladder and no fill to size.",
                flow_list(selected),
            ))
        }
        None => None,
        Some(_) if selected.iter().any(Flow::takes_offered_load) => None,
        Some(_) => Some(format!(
            "nothing in this invocation reads --load-rates: the selected flows ({}) include \
             none of the offered-load flows (consumer-group, consume-parallel, consume-batch, \
             supervisor). Select one, or drop the flag.",
            flow_list(selected),
        )),
    }
}

/// The `--drain-*` flags: refused where nothing reads them, and a byte cap
/// that admits no message at a selected payload is refused rather than
/// clamped — a corpus of zero measures nothing.
fn refused_drain_flags(cli: &Cli, selected: &[Flow]) -> Option<String> {
    let takes_drain = selected.iter().any(Flow::takes_offered_load);
    match (cli.drain_messages, cli.drain_max_bytes) {
        (None, Some(_)) => Some(
            "--drain-max-bytes only caps a `--drain-messages` corpus, and none was given. Add \
             `--drain-messages`, or drop the flag."
                .to_string(),
        ),
        (None, None) => None,
        (Some(_), _) if !takes_drain => Some(format!(
            "nothing in this invocation reads --drain-messages: the selected flows ({}) include \
             none of the consume flows that drain a corpus (consumer-group, consume-parallel, \
             consume-batch, supervisor). Select one, or drop the flag.",
            flow_list(selected),
        )),
        (Some(requested), cap) => {
            let cap = cap.unwrap_or(DEFAULT_DRAIN_MAX_BYTES);
            cli.payload
                .0
                .iter()
                .find(|&&payload| DrainPlan::capped_corpus(requested, cap, payload) == 0)
                .map(|&payload| {
                    format!(
                        "--drain-max-bytes {cap} admits no message at the {payload} B payload; \
                         a drain corpus needs at least {payload} bytes. Raise the cap or drop \
                         that payload."
                    )
                })
        }
    }
}

/// A drain corpus the backend's queue cannot hold with no consumer draining
/// it would block the fill forever; refuse before the sweep runs.
fn refused_drain_capacity<B: Backend>(
    hcfg: &HarnessConfig<B>,
    scenarios: &[Scenario],
    cli_fifo_messages: Option<u64>,
) -> Option<String> {
    let drains = || {
        scenarios
            .iter()
            .filter_map(|s| s.drain.map(|d| (s, d.corpus)))
    };
    let over_prefill =
        hcfg.prefill_capacity.and_then(|capacity| {
            drains().find(|(_, corpus)| *corpus > capacity).map(|(s, corpus)| {
            format!(
                "the {} drain at {} B needs a corpus of {corpus} messages, but this backend's \
                 queue holds at most {capacity} with no consumer draining it; lower \
                 --drain-messages or raise the backend's capacity",
                s.flow, s.payload_bytes
            )
        })
        });
    let fifo_over = hcfg.queue_limits.and_then(|limits| {
        let per_worker = cli_fifo_messages?;
        scenarios
            .iter()
            .filter(|s| s.flow == Flow::ConsumeFifo)
            .find(|s| per_worker > limits.capacity(s.payload_bytes))
            .map(|s| {
                format!(
                    "--fifo-messages {per_worker} puts that many messages in each FIFO shard \
                     queue, but this backend's queue holds at most {} at {} B; past that the \
                     broker drops messages. Lower --fifo-messages",
                    limits.capacity(s.payload_bytes),
                    s.payload_bytes
                )
            })
    });
    over_prefill.or(fifo_over).or_else(|| {
        let limits = hcfg.queue_limits?;
        drains()
            .find(|(s, corpus)| *corpus > limits.capacity(s.payload_bytes))
            .map(|(s, corpus)| {
                format!(
                    "the {} drain at {} B needs a corpus of {corpus} messages, but this \
                     backend's queue holds at most {} messages and {} B, which is {} at this \
                     payload; past that the broker drops messages. Lower --drain-messages or \
                     --drain-max-bytes",
                    s.flow,
                    s.payload_bytes,
                    limits.messages,
                    limits.bytes,
                    limits.capacity(s.payload_bytes)
                )
            })
    })
}

/// Whether a flow fills one queue with no consumer reading it while it runs:
/// the publish cells fill the topic's subscribed queue, the DLQ drain fills
/// its DLQ before draining it.
fn fills_one_queue(flow: Flow) -> bool {
    matches!(
        flow,
        Flow::PublishSingle | Flow::PublishBatch | Flow::DlqDrain
    )
}

/// Cap each corpus that fills one queue, or for FIFO one queue per worker, to
/// what a limited queue holds. That
/// corpus is the harness's own (the tier's, or its floor) rather than an
/// operator flag, so it is fitted to the backend instead of refused, and the
/// rows record what ran.
fn fit_queue_corpus<B: Backend>(hcfg: &HarnessConfig<B>, scenarios: &mut [Scenario]) {
    let Some(limits) = hcfg.queue_limits else {
        return;
    };
    let mut announced: Vec<(Flow, usize)> = Vec::new();
    for s in scenarios
        .iter_mut()
        .filter(|s| fills_one_queue(s.flow) || s.flow == Flow::ConsumeFifo)
    {
        // FIFO spreads its corpus over one queue per worker.
        let queues = if s.flow == Flow::ConsumeFifo {
            u64::from(s.consumers.max(1))
        } else {
            1
        };
        let capacity = limits.capacity(s.payload_bytes).saturating_mul(queues);
        if s.messages > capacity {
            if !announced.contains(&(s.flow, s.payload_bytes)) {
                announced.push((s.flow, s.payload_bytes));
                eprintln!(
                    "note: the {} corpus at {} B is capped from {} to {capacity} messages, the \
                     most this backend's queue holds",
                    s.flow, s.payload_bytes, s.messages
                );
            }
            s.messages = capacity;
        }
    }
}

/// The operator-facing half of [`HarnessConfig::batch_size_cap`]: the sweep is
/// about to run a smaller batch than the invocation asked for, so say the
/// number and say who imposed it.
///
/// A note, not a refusal, and deliberately so — the cap is the harness fitting
/// its cross-backend scenario sizes to the smallest backend, not the operator
/// making a mistake. An unflagged run hits it too (shove's cross-backend
/// default of 500 exceeds SQS's 10), so refusing would mean no SQS batch
/// measurement at all, which is exactly the hole this wiring closes.
///
/// Silent when the flow will not run: `skip` being `Some` means the row it
/// would describe is never written.
fn clamped_batch_size_note(
    cli: &Cli,
    selected: &[Flow],
    cap: Option<NonZeroUsize>,
    skip: Option<&str>,
) -> Option<String> {
    let cap = cap?;
    if !selected.contains(&Flow::ConsumeBatch) || skip.is_some() {
        return None;
    }
    let requested = cli
        .batch_max_size
        .unwrap_or(BatchOptions::default().max_batch_size);
    (requested > cap).then(|| {
        format!(
            "note: consume-batch runs at max_batch_size {cap}, not {requested} — this \
             backend's batch primitive refuses anything larger, and the harness clamps \
             rather than skip the flow. The result rows record {cap}, the size that ran; \
             a chart comparing them against another backend is comparing unequal batches."
        )
    })
}

/// Build, capability-filter, and guard the scenario list — the one selection
/// step every entry point goes through, so no runner can wire the flows in
/// while forgetting the flag guards. `Err` is a refusal to run at all.
fn select_scenarios<B: Backend>(
    cli: &Cli,
    hcfg: &HarnessConfig<B>,
    default_flow: Flow,
) -> Result<Vec<Scenario>, String> {
    let selected = selected_flows(cli, default_flow);
    if let Some(reason) = refused_batch_flags(cli, &selected) {
        return Err(reason);
    }
    if let Some(reason) = refused_load_flags(cli, &selected) {
        return Err(reason);
    }
    if let Some(reason) = refused_drain_flags(cli, &selected) {
        return Err(reason);
    }
    if let Some(reason) = refused_drainless_selection(cli, hcfg, &selected) {
        return Err(reason);
    }
    let mut scenarios = filter_scenarios(
        hcfg,
        build_scenarios(cli, default_flow, hcfg.fifo_workers, hcfg.batch_size_cap),
    );
    fit_queue_corpus(hcfg, &mut scenarios);
    if let Some(reason) = refused_drain_capacity(hcfg, &scenarios, cli.fifo_messages) {
        return Err(reason);
    }
    if let Some(note) = inert_drain_flags_note(cli, hcfg) {
        eprintln!("{note}");
    }
    let skip = skip_reason(hcfg, Flow::ConsumeBatch);
    if let Some(note) = inert_batch_flags_note(cli, &selected, skip.as_deref()) {
        eprintln!("{note}");
    }
    if let Some(note) =
        clamped_batch_size_note(cli, &selected, hcfg.batch_size_cap, skip.as_deref())
    {
        eprintln!("{note}");
    }
    if let Some(path) = cli.results_file.as_deref()
        && let Some(reason) = refused_results_file_version(path)
    {
        return Err(reason);
    }
    Ok(scenarios)
}

/// Fast-fail the version refusals `merge_results_file` would otherwise raise
/// only *after* the whole sweep has run — hours of broker time spent on a
/// merge that was doomed before the first scenario. Versions only, both of
/// them: the merge remains the authority for every other document invariant
/// (provenance, per-row validation, and whether the declared contract matches
/// its expansion and the rows), which cannot go stale here because both
/// compare against the same constants and the merge still re-checks
/// everything.
fn refused_results_file_version(path: &str) -> Option<String> {
    let content = std::fs::read_to_string(path).ok()?;
    // The probe rather than the typed parse, for the reason
    // `declared_versions` gives — a contract this harness does not know may
    // re-type a field, and swallowing that parse failure here would let the
    // sweep run for hours before the merge refused the document anyway. A file
    // this harness cannot even probe is still not refused here: the merge
    // stays the authority for everything that is not a version.
    let (schema_version, declared_contract) = declared_versions(&content).ok()?;
    // Contract first, matching the order the merge refuses in, so a document
    // failing both gets the same reason from the fast-fail as from the merge.
    if let Some(declared) = declared_contract.filter(|v| !known_document_contract(*v)) {
        return Some(format!(
            "{path} declares document_contract.version {declared}, which this harness does not \
             know ({:?}) — it states that its field contract is neither its schema_version's \
             nor one this binary can write, and the merge would refuse it after the sweep. \
             Move it aside first.",
            known_document_contracts()
        ));
    }
    (schema_version != RESULTS_SCHEMA_VERSION).then(|| {
        format!(
            "{path} is a v{schema_version} results document; this harness writes \
             v{RESULTS_SCHEMA_VERSION} and would refuse the merge after the sweep — \
             move it aside first."
        )
    })
}

/// [`select_scenarios`], with the refusal protocol both entry points share:
/// print the reason and exit 2 (the usage-error code clap itself uses).
fn select_scenarios_or_exit<B: Backend>(
    cli: &Cli,
    hcfg: &HarnessConfig<B>,
    default_flow: Flow,
) -> Vec<Scenario> {
    match select_scenarios(cli, hcfg, default_flow) {
        Ok(scenarios) => scenarios,
        Err(reason) => {
            eprintln!("{reason}");
            std::process::exit(2);
        }
    }
}

/// The default `ConsumerOptions` factory for the `consume_parallel` flow on a
/// backend whose wrapper only supplies a `ConsumerGroupConfig`. Generic, so it
/// works on every backend without the wrapper supplying anything.
fn default_consumer_options<B: Backend>(prefetch: u16, concurrent: bool) -> ConsumerOptions<B> {
    ConsumerOptions::<B>::new()
        .with_prefetch_count(prefetch)
        .with_concurrent_processing(concurrent)
}

fn announce_scenario(i: usize, total: usize, scenario: &Scenario) {
    let prefetch_str = scenario
        .prefetch
        .map(|p| format!(" | pf={p}"))
        .unwrap_or_default();
    let batch_str = scenario
        .batch_options
        .map(|o| format!(" | batch={}msg/{}ms", o.max_batch_size, o.max_batch_age_ms))
        .unwrap_or_default();
    let load_str = scenario
        .load
        .map(|l| {
            format!(
                " | load={}/s x{}s ({} producers)",
                l.rate_msg_per_sec, l.window_secs, l.producers
            )
        })
        .unwrap_or_default();
    let drain_str = scenario
        .drain
        .map(|d| format!(" | drain={}msg ({} fill producers)", d.corpus, d.producers))
        .unwrap_or_default();
    eprintln!(
        "[{}/{}] {} | {}B | {} | {}msg | {}c{}{}{}{} | {} ...",
        i + 1,
        total,
        scenario.flow,
        scenario.payload_bytes,
        scenario.tier,
        scenario.messages,
        scenario.consumers,
        prefetch_str,
        batch_str,
        load_str,
        drain_str,
        scenario.handler,
    );
}

/// Stops a cell's ladder at the first rung that was not sustained: every
/// higher rung would re-measure the same ceiling (or the same producer
/// shortfall) at a window apiece. A failed rung stops the ladder too — its
/// cause is already recorded, and a higher rate will not cure it. Skipped
/// rungs are announced, never silently absent.
#[derive(Default)]
struct LadderGate {
    stopped: std::collections::BTreeSet<(String, usize, u16, String)>,
}

impl LadderGate {
    fn key(scenario: &Scenario) -> (String, usize, u16, String) {
        (
            scenario.flow.as_str().to_string(),
            scenario.payload_bytes,
            scenario.consumers,
            scenario.handler.to_string(),
        )
    }

    /// Whether this rung sits above one the cell already failed to sustain.
    fn skips(&self, scenario: &Scenario) -> bool {
        scenario.load.is_some() && self.stopped.contains(&Self::key(scenario))
    }

    fn observe(&mut self, scenario: &Scenario, outcome: &Result<ScenarioMetrics, String>) {
        if scenario.load.is_none() {
            return;
        }
        let stop = match outcome {
            Ok(m) => m.load.is_some_and(|l| !l.sustained),
            Err(_) => true,
        };
        if stop {
            self.stopped.insert(Self::key(scenario));
        }
    }

    fn announce_skip(i: usize, total: usize, scenario: &Scenario) {
        eprintln!(
            "[{}/{}] {} | {}B | {}c | load={}/s — skipped: a lower rung of this cell was not \
             sustained",
            i + 1,
            total,
            scenario.flow,
            scenario.payload_bytes,
            scenario.consumers,
            scenario.load.map_or(0, |l| l.rate_msg_per_sec),
        );
    }
}

/// Run every selected scenario against a backend implementing
/// `HasCoordinatedGroups + HasBroadcast` (the trait docs are the
/// authoritative list of which backends those are). Each binary supplies:
///
/// * `connect` — builds a fresh `Broker<B>`. Called once per scenario so the
///   broker-wide shutdown-token state tripped by `run_until_timeout` does not
///   bleed between scenarios.
/// * `make_cfg` — turns `(consumers, prefetch, concurrent)` into
///   `B::ConsumerGroupConfig`.
///
/// The `HasBroadcast` bound is what makes the `broadcast` flow reachable here
/// and unreachable for SQS: the exclusion is a compile-time fact, not a
/// runtime skip.
pub async fn run_all_scenarios<B, MkCfg, Connect, Fut>(
    mut hcfg: HarnessConfig<B>,
    connect: Connect,
    make_cfg: MkCfg,
) where
    B: Backend + HasCoordinatedGroups + HasBroadcast,
    MkCfg: Fn(u16, u16, bool) -> B::ConsumerGroupConfig,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client>,
{
    init_tracing();

    let cli = Cli::parse();
    if let Some(cap) = cli.load_backlog_max_bytes {
        hcfg.load_backlog_cap_bytes = cap;
    }
    let cancel = spawn_ctrlc_watcher();
    let scenarios = select_scenarios_or_exit(&cli, &hcfg, Flow::ConsumerGroup);

    announce(hcfg.backend_name, cli.concurrent, scenarios.len());

    let mut results: Vec<ScenarioResult> = Vec::new();
    let mut failures: Vec<FailedResult> = Vec::new();
    let mut ladder = LadderGate::default();

    for (i, scenario) in scenarios.iter().enumerate() {
        if cancel.is_cancelled() {
            eprintln!("skipping remaining scenarios");
            break;
        }
        if ladder.skips(scenario) {
            LadderGate::announce_skip(i, scenarios.len(), scenario);
            continue;
        }
        announce_scenario(i, scenarios.len(), scenario);

        let outcome = match scenario.flow {
            Flow::PublishSingle | Flow::PublishBatch => {
                run_scenario_publish(&hcfg, scenario, &connect).await
            }
            Flow::ConsumerGroup | Flow::ConsumeFifo => {
                run_scenario_group(&hcfg, scenario, &cancel, &make_cfg, &connect).await
            }
            Flow::Broadcast => run_scenario_broadcast(&hcfg, scenario, &cancel, &connect).await,
            Flow::DlqDrain => run_scenario_dlq(&hcfg, scenario, &cancel, &connect).await,
            Flow::ConsumeBatch => run_scenario_batch(&hcfg, scenario, &cancel, &connect).await,
            // `run` through the generic supervisor: no wrapper closure needed,
            // so every backend gets this flow, not just SQS.
            Flow::ConsumeParallel => {
                run_scenario_supervisor(
                    &hcfg,
                    scenario,
                    &cancel,
                    &default_consumer_options::<B>,
                    &connect,
                )
                .await
            }
            // Filtered out before the loop; unreachable in practice.
            Flow::Supervisor | Flow::Autoscaler => {
                Err(format!("{} is not run on this backend", scenario.flow))
            }
        };

        ladder.observe(scenario, &outcome);
        match outcome {
            Ok(m) => push_metrics(&mut results, scenario, m),
            Err(e) => push_failure(&mut failures, scenario, e),
        }
    }

    let unsupported = unsupported_flows(&hcfg);
    finalize_report(
        results,
        failures,
        &hcfg,
        &cli,
        unsupported,
        cancel.is_cancelled(),
    );
}

/// Run every selected scenario against a backend without coordinated groups
/// (SQS, NatsCore). See [`run_all_scenarios`] for the closure contract.
///
/// The backend's wrapper declares what it cannot run on [`HarnessConfig`]:
/// its capability holes with [`HarnessConfig::unsupported`], a drainless
/// broker with [`HarnessConfig::without_drain`], and broadcast, where the
/// backend has it, with [`HarnessConfig::with_broadcast`]. A hole this entry
/// point cannot drive and the wrapper left undeclared is refused at startup.
pub async fn run_supervisor_scenarios<B, MkOpts, Connect, Fut>(
    mut hcfg: HarnessConfig<B>,
    connect: Connect,
    make_opts: MkOpts,
) where
    B: Backend,
    MkOpts: Fn(u16, bool) -> ConsumerOptions<B>,
    Connect: Fn() -> Fut,
    Fut: Future<Output = B::Client> + 'static,
{
    init_tracing();

    let cli = Cli::parse();
    if let Some(cap) = cli.load_backlog_max_bytes {
        hcfg.load_backlog_cap_bytes = cap;
    }
    if let Some(reason) = undeclared_supervisor_holes(&hcfg) {
        eprintln!("{reason}");
        std::process::exit(2);
    }
    let cancel = spawn_ctrlc_watcher();
    // The backend's plain `run` spelling, not `ConsumerGroup`: the group flow
    // is unsupported here and would be filtered out, leaving the default
    // invocation running zero scenarios.
    let scenarios = select_scenarios_or_exit(&cli, &hcfg, hcfg.parallel_flow);

    announce(hcfg.backend_name, cli.concurrent, scenarios.len());

    let dyn_connect = || -> Pin<Box<dyn Future<Output = B::Client>>> { Box::pin(connect()) };
    let mut results: Vec<ScenarioResult> = Vec::new();
    let mut failures: Vec<FailedResult> = Vec::new();
    let mut ladder = LadderGate::default();

    for (i, scenario) in scenarios.iter().enumerate() {
        if cancel.is_cancelled() {
            eprintln!("skipping remaining scenarios");
            break;
        }
        if ladder.skips(scenario) {
            LadderGate::announce_skip(i, scenarios.len(), scenario);
            continue;
        }
        announce_scenario(i, scenarios.len(), scenario);

        let outcome = match (scenario.flow, hcfg.broadcast) {
            (Flow::PublishSingle | Flow::PublishBatch, _) => {
                run_scenario_publish(&hcfg, scenario, &connect).await
            }
            (Flow::Supervisor | Flow::ConsumeParallel | Flow::ConsumeFifo, _) => {
                run_scenario_supervisor(&hcfg, scenario, &cancel, &make_opts, &connect).await
            }
            (Flow::ConsumeBatch, _) => run_scenario_batch(&hcfg, scenario, &cancel, &connect).await,
            (Flow::DlqDrain, _) => run_scenario_dlq(&hcfg, scenario, &cancel, &connect).await,
            (Flow::Broadcast, Some(drive)) => drive(&hcfg, scenario, &cancel, &dyn_connect).await,
            // All filtered out before the loop: `consumer_group` (and
            // `broadcast` without a driver) are declared holes recorded in
            // `unsupported[]`, and the autoscaler is dropped with a printed
            // reason.
            (Flow::ConsumerGroup | Flow::Broadcast | Flow::Autoscaler, _) => {
                Err(format!("{} is not run on this backend", scenario.flow))
            }
        };

        ladder.observe(scenario, &outcome);
        match outcome {
            Ok(m) => push_metrics(&mut results, scenario, m),
            Err(e) => push_failure(&mut failures, scenario, e),
        }
    }

    let unsupported = unsupported_flows(&hcfg);
    finalize_report(
        results,
        failures,
        &hcfg,
        &cli,
        unsupported,
        cancel.is_cancelled(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use shove::inmemory::{
        BrokerStatsProvider, InMemoryConfig, InMemoryConsumer, InMemoryConsumerGroupConfig,
        InMemoryQueueStatsProvider,
    };

    fn cli(tier: &str, handler: &str) -> Cli {
        Cli::parse_from(["stress", "--tier", tier, "--handler", handler])
    }

    fn cli_args(args: &[&str]) -> Cli {
        let mut all = vec!["stress"];
        all.extend_from_slice(args);
        Cli::parse_from(all)
    }

    /// [`build_scenarios`] with the coordinated-group entry point's default
    /// flow, which is what every pre-existing test in this module assumed.
    fn build_scenarios_cg(cli: &Cli) -> Vec<Scenario> {
        build_scenarios(cli, Flow::ConsumerGroup, SEQ_SHARDS, None)
    }

    // ── Pre-existing scenario-sizing tests ──
    //
    // These four shipped with the harness but never actually ran: Cargo
    // defaults `[[example]]` targets to `test = false`, so no test binary was
    // ever built from this file. They execute now because
    // `tests/bench_harness.rs` includes this module in a real test target.

    #[test]
    fn high_fast_at_32c_yields_320_000_messages() {
        let scenarios = build_scenarios_cg(&cli("high", "fast"));
        let s = scenarios
            .iter()
            .find(|s| s.tier == "high" && s.consumers == 32)
            .expect("high/32c present");
        assert_eq!(s.messages, 320_000);
    }

    #[test]
    fn moderate_heavy_at_16c_yields_800_messages() {
        let scenarios = build_scenarios_cg(&cli("moderate", "heavy"));
        let s = scenarios
            .iter()
            .find(|s| s.tier == "moderate" && s.consumers == 16)
            .expect("moderate/16c present");
        assert_eq!(s.messages, 800);
    }

    #[test]
    fn extreme_fast_at_256c_yields_2_560_000_messages() {
        let scenarios = build_scenarios_cg(&cli("extreme", "fast"));
        let s = scenarios
            .iter()
            .find(|s| s.tier == "extreme" && s.consumers == 256)
            .expect("extreme/256c present");
        assert_eq!(s.messages, 2_560_000);
    }

    #[test]
    fn messages_scale_linearly_with_consumer_count() {
        let scenarios = build_scenarios_cg(&cli("high", "fast"));
        let at_8 = scenarios
            .iter()
            .find(|s| s.tier == "high" && s.consumers == 8)
            .expect("high/8c present");
        let at_64 = scenarios
            .iter()
            .find(|s| s.tier == "high" && s.consumers == 64)
            .expect("high/64c present");
        assert_eq!(at_64.messages, at_8.messages * 8);
    }

    // ── Framework-cost corpus floor ──

    #[test]
    fn a_framework_cell_too_small_to_drain_for_a_second_is_floored() {
        // `moderate` sizes `zero` at 5,000 messages per consumer, so the
        // one-consumer cell published 5,000 — which drained in 0.052 s on
        // Kafka. The barrier makes that window honest; it cannot make it
        // informative. The floor is what gives the cell a drain long enough to
        // earn the `framework` marker instead of being downgraded forever.
        let scenarios = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consumer-group",
            "--consumers",
            "1,4,16,32",
            "--payload",
            "64",
        ]));
        let at = |c: u16| {
            scenarios
                .iter()
                .find(|s| s.consumers == c)
                .unwrap_or_else(|| panic!("{c}c present"))
                .messages
        };
        // Raised: the tier's own sizing is below the floor.
        assert_eq!(at(1), MIN_FRAMEWORK_CORPUS_MESSAGES);
        assert_eq!(at(4), MIN_FRAMEWORK_CORPUS_MESSAGES);
        assert_eq!(at(16), MIN_FRAMEWORK_CORPUS_MESSAGES);
        // Untouched: 32 × 5,000 already clears it. The floor only ever raises,
        // so the tiers keep their own shape wherever they are big enough — the
        // per-consumer scaling above the floor is not flattened.
        assert_eq!(at(32), 160_000);
        assert!(at(32) > MIN_FRAMEWORK_CORPUS_MESSAGES);
    }

    #[test]
    fn the_corpus_floor_is_capped_by_bytes_not_just_messages() {
        // 150,000 × 64 KiB would stage a 9.6 GiB corpus through the publisher
        // to buy a window the payload size already provides. The cap is what
        // keeps the floor from multiplying by the payload tier.
        assert_eq!(
            framework_corpus_floor(Flow::ConsumeParallel, HandlerProfile::Zero, true, 64),
            MIN_FRAMEWORK_CORPUS_MESSAGES,
            "the smallest payload is bounded by message count"
        );
        for payload_bytes in [1024, 65536] {
            let floor = framework_corpus_floor(
                Flow::ConsumeParallel,
                HandlerProfile::Zero,
                true,
                payload_bytes,
            );
            assert!(
                floor < MIN_FRAMEWORK_CORPUS_MESSAGES,
                "{payload_bytes} B: floor {floor} was not capped"
            );
            assert!(
                floor * payload_bytes as u64 <= MAX_FRAMEWORK_CORPUS_BYTES,
                "{payload_bytes} B: floor {floor} exceeds the byte cap"
            );
        }
    }

    #[test]
    fn the_corpus_floor_spares_cells_a_bigger_corpus_would_only_slow_down() {
        // A sleeping handler's drain is the sleep, so a 30× corpus buys
        // wall-clock and no signal — and `fast` run sequentially drained at
        // ~470 msg/s, where the floor would turn a 5 s scenario into a 5-minute
        // one. Concurrency hides that sleep, which is why `fast` qualifies
        // there and only there.
        assert_eq!(
            framework_corpus_floor(Flow::ConsumeParallel, HandlerProfile::Fast, false, 64),
            0,
            "sequential fast must not be floored"
        );
        assert_eq!(
            framework_corpus_floor(Flow::ConsumeParallel, HandlerProfile::Fast, true, 64),
            MIN_FRAMEWORK_CORPUS_MESSAGES,
            "concurrent fast is drain-bound and must be floored"
        );
        // Batch mode pays the sleep once per batch, not per message, so the
        // sequential `fast` batch cell is drain-bound too and needs the floor
        // whether or not `--concurrent` is set.
        assert_eq!(
            framework_corpus_floor(Flow::ConsumeBatch, HandlerProfile::Fast, false, 64),
            MIN_FRAMEWORK_CORPUS_MESSAGES,
            "sequential fast batch amortises its sleep and must be floored"
        );
        for handler in [HandlerProfile::Slow, HandlerProfile::Heavy] {
            for concurrent in [false, true] {
                assert_eq!(
                    framework_corpus_floor(Flow::ConsumeParallel, handler, concurrent, 64),
                    0,
                    "{handler} / concurrent={concurrent}"
                );
            }
        }
        // And the flows for which no corpus produces a `framework` row: the
        // three that construct no consumer, broadcast, whose corpus is
        // per-subscriber so a floor multiplies by the fan-out width, and
        // `consume_fifo`, which holds no barrier.
        for flow in [
            Flow::PublishSingle,
            Flow::PublishBatch,
            Flow::Autoscaler,
            Flow::Broadcast,
            Flow::ConsumeFifo,
        ] {
            assert_eq!(
                framework_corpus_floor(flow, HandlerProfile::Zero, true, 64),
                0,
                "{flow}"
            );
        }
        // And the one that joined the floored set with its barrier. It needed
        // it most: the windows the committed document records for it run
        // 0.012-0.06 s on in-process and NATS, so a separated setup alone
        // would have left it `setup_bound` for a different reason.
        assert_eq!(
            framework_corpus_floor(Flow::DlqDrain, HandlerProfile::Zero, false, 64),
            MIN_FRAMEWORK_CORPUS_MESSAGES,
        );
    }

    // ── Payload ──

    #[test]
    fn payload_of_produces_exactly_the_requested_byte_count() {
        for size in PAYLOAD_SIZES {
            let p = payload_of(size);
            assert_eq!(p.len(), size, "payload_of({size}) length");
            assert!(
                p.is_ascii(),
                "payload must be ASCII to keep 1 byte per char"
            );
        }
    }

    #[test]
    fn json_encoded_message_grows_by_the_payload_size() {
        // The whole point of a `String` payload over a `Vec<u8>`: the declared
        // `payload_bytes` must be the wire cost, not 3-4x less than it.
        let small = StressTestMsg {
            id: 1,
            published_at_ns: 2,
            payload: payload_of(64),
        };
        let large = StressTestMsg {
            id: 1,
            published_at_ns: 2,
            payload: payload_of(1024),
        };
        let small_len = serde_json::to_vec(&small).expect("encode").len();
        let large_len = serde_json::to_vec(&large).expect("encode").len();
        assert_eq!(large_len - small_len, 1024 - 64);
    }

    #[test]
    fn sequence_key_spreads_ids_over_the_shard_count() {
        let keys: std::collections::BTreeSet<String> = (0..64)
            .map(|id| {
                stress_sequence_key(&StressTestMsg {
                    id,
                    published_at_ns: 0,
                    payload: String::new(),
                })
            })
            .collect();
        assert_eq!(keys.len(), SEQ_SHARDS as usize);
    }

    // ── Flow / mode ──

    #[test]
    fn flow_strings_match_the_results_schema_closed_set() {
        let got: Vec<&str> = Flow::ALL.iter().map(|f| f.as_str()).collect();
        assert_eq!(
            got,
            vec![
                "publish_single",
                "publish_batch",
                "consume_parallel",
                "consume_fifo",
                "consume_batch",
                "consumer_group",
                "supervisor",
                "broadcast",
                "dlq_drain",
            ]
        );
    }

    #[test]
    fn every_flow_round_trips_through_its_cli_spelling() {
        for flow in Flow::ALL {
            assert_eq!(Flow::from_cli(flow.as_cli()), Some(flow), "{flow}");
        }
    }

    #[test]
    fn mode_is_the_chart_grouping_key_not_a_restatement_of_flow() {
        assert_eq!(Flow::ConsumeFifo.mode(), Mode::Fifo);
        assert_eq!(Flow::ConsumeBatch.mode(), Mode::Batch);
        assert_eq!(Flow::PublishBatch.mode(), Mode::Batch);
        assert_eq!(Flow::ConsumerGroup.mode(), Mode::Parallel);
        assert_eq!(Flow::Broadcast.mode(), Mode::Parallel);
    }

    // ── CLI parsing ──

    #[test]
    fn flow_defaults_per_entry_point_so_existing_invocations_are_unchanged() {
        let c = cli("moderate", "zero");
        assert!(c.flow.is_none());
        assert_eq!(c.payload.0, vec![64]);
        assert!(c.results_file.is_none());

        // The group entry point defaults to consumer_group, the supervisor
        // entry point to supervisor — each is what its harness measured
        // before flows were a dimension.
        let group = build_scenarios(&c, Flow::ConsumerGroup, SEQ_SHARDS, None);
        assert!(group.iter().all(|s| s.flow == Flow::ConsumerGroup));
        let sup = build_scenarios(&c, Flow::Supervisor, SEQ_SHARDS, None);
        assert!(sup.iter().all(|s| s.flow == Flow::Supervisor));
    }

    #[test]
    fn default_invocation_runs_scenarios_on_both_entry_points() {
        // Regression: a hard default of `consumer-group` was filtered out as
        // unsupported on the supervisor path, so the unchanged SQS invocation
        // ran zero scenarios.
        let c = cli("moderate", "zero");
        let hcfg = HarnessConfig::<shove::InMemory>::new("any");

        let group = filter_scenarios(
            &hcfg,
            build_scenarios(&c, Flow::ConsumerGroup, SEQ_SHARDS, None),
        );
        assert!(!group.is_empty(), "group default filtered to nothing");

        let sqs = sqs_like();
        let sup = filter_scenarios(
            &sqs,
            build_scenarios(&c, sqs.parallel_flow, SEQ_SHARDS, None),
        );
        assert!(!sup.is_empty(), "supervisor default filtered to nothing");
    }

    #[test]
    fn flow_all_selects_every_variant() {
        let c = cli_args(&["--flow", "all"]);
        assert_eq!(c.flow.expect("--flow was given").0, Flow::ALL.to_vec());
    }

    #[test]
    fn payload_rejects_a_size_outside_the_schema_set() {
        let err = "128"
            .parse::<PayloadArg>()
            .expect_err("128 must be rejected");
        assert!(err.contains("not one of"), "{err}");
    }

    #[test]
    fn payload_all_is_exactly_the_schema_set() {
        assert_eq!("all".parse::<PayloadArg>().expect("all").0, PAYLOAD_SIZES);
    }

    #[test]
    fn consumers_override_replaces_the_tier_list() {
        let c = cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--consumers",
            "1,8,32",
        ]);
        let scenarios = build_scenarios_cg(&c);
        let counts: std::collections::BTreeSet<u16> =
            scenarios.iter().map(|s| s.consumers).collect();
        assert_eq!(counts, [1, 8, 32].into_iter().collect());
    }

    #[test]
    fn consumers_rejects_zero() {
        assert!("0".parse::<ConsumersArg>().is_err());
    }

    // ── Scenario construction ──

    #[test]
    fn every_scenario_carries_a_schema_legal_payload_size() {
        let c = cli_args(&["--flow", "all", "--payload", "all", "--tier", "moderate"]);
        let scenarios = build_scenarios_cg(&c);
        assert!(!scenarios.is_empty());
        for s in &scenarios {
            assert!(
                PAYLOAD_SIZES.contains(&s.payload_bytes),
                "{} carried payload_bytes={}",
                s.flow,
                s.payload_bytes
            );
        }
    }

    #[test]
    fn flow_and_payload_multiply_the_scenario_count() {
        let one = build_scenarios_cg(&cli_args(&["--tier", "moderate", "--handler", "zero"]));
        let many = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "all",
            "--payload",
            "all",
        ]));
        // Every flow multiplies by consumer counts × payloads, except the
        // pinned flows — FIFO always runs the backend's fixed worker
        // topology, and the DLQ drain and both publish flows are one loop —
        // which emit one row per (tier, handler, payload).
        let swept_flows = Flow::ALL.len() - 4;
        let pinned_flows = 4;
        let expected =
            one.len() * swept_flows * PAYLOAD_SIZES.len() + pinned_flows * PAYLOAD_SIZES.len();
        assert_eq!(many.len(), expected);
    }

    #[test]
    fn fifo_scenarios_are_pinned_to_the_shard_count() {
        // The consumer sweep is meaningless for FIFO: every coordinated-group
        // backend runs exactly one worker per shard regardless of the
        // requested count, so sweeping re-measures one topology under many
        // labels. One row per (tier, handler, payload), sized to the real
        // worker count.
        let scenarios = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-fifo",
            "--consumers",
            "1,8,32",
        ]));
        assert_eq!(scenarios.len(), 1);
        let s = &scenarios[0];
        assert_eq!(s.consumers, SEQ_SHARDS);
        // The tier's 5 000 per shard, unfloored: the corpus floor asks
        // `Flow::holds_readiness_barrier`, and FIFO holds none — see
        // `the_fifo_corpus_is_never_raised_by_the_framework_floor`.
        assert_eq!(s.messages, 5_000 * SEQ_SHARDS as u64);
    }

    #[test]
    fn fifo_scenarios_honor_the_backends_actual_worker_count() {
        // Kafka runs one FIFO task over every assigned partition, so its
        // wrapper reports 1 — the row must claim one worker, size one
        // worker's corpus, and get one worker's deadline.
        let scenarios = build_scenarios(
            &cli_args(&[
                "--tier",
                "moderate",
                "--handler",
                "zero",
                "--flow",
                "consume-fifo",
                "--consumers",
                "1,8,32",
            ]),
            Flow::ConsumerGroup,
            1,
            None,
        );
        assert_eq!(scenarios.len(), 1);
        assert_eq!(scenarios[0].consumers, 1);
        // One worker's corpus, unfloored — see the test above.
        assert_eq!(scenarios[0].messages, 5_000);
    }

    #[test]
    fn the_fifo_corpus_override_is_per_worker_like_the_tier() {
        // Kafka's wrapper reports one FIFO worker, and the tier already sizes
        // its corpus for that one worker (see the test above). The override
        // replaces the tier's per-consumer count in the same unit, so it
        // must not silently multiply by the shard count instead.
        let scenarios = build_scenarios(
            &cli_args(&[
                "--tier",
                "moderate",
                "--handler",
                "zero",
                "--flow",
                "consume-fifo",
                "--consumers",
                "8",
                "--fifo-messages",
                "100",
            ]),
            Flow::ConsumerGroup,
            1,
            None,
        );
        assert_eq!(scenarios.len(), 1);
        assert_eq!(scenarios[0].consumers, 1);
        assert_eq!(scenarios[0].messages, 100);
    }

    #[test]
    fn the_fifo_corpus_can_be_deviated_per_worker() {
        // SQS on LocalStack drains a FIFO shard at a few messages per second,
        // so the tier's 5,000 per shard is a ten-hour cell three times over.
        // The knob sizes the FIFO corpus per worker (one per shard here) and
        // leaves every other flow on the tier's count, the same shape as the
        // drain deviation.
        let fifo = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-fifo",
            "--consumers",
            "8",
            "--fifo-messages",
            "100",
        ]));
        assert_eq!(fifo.len(), 1);
        assert_eq!(fifo[0].messages, 100 * SEQ_SHARDS as u64);

        // Compared against the same build without the knob rather than a
        // literal: the parallel corpus is the tier's count raised to the
        // framework floor, and this test is about the knob, not the floor.
        let parallel_args = [
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-parallel",
            "--consumers",
            "8",
        ];
        let baseline: Vec<u64> = build_scenarios_cg(&cli_args(&parallel_args))
            .iter()
            .map(|s| s.messages)
            .collect();
        let mut with_knob = parallel_args.to_vec();
        with_knob.extend(["--fifo-messages", "100"]);
        let deviated: Vec<u64> = build_scenarios_cg(&cli_args(&with_knob))
            .iter()
            .map(|s| s.messages)
            .collect();
        assert_eq!(
            deviated, baseline,
            "--fifo-messages must not resize any other flow"
        );
    }

    #[test]
    fn fifo_scenarios_never_ask_for_concurrent_processing() {
        // FIFO concurrency does not come from this flag. Redis's
        // `register_fifo` refused it first, which is why `--concurrent` in the
        // pinned matrix made every Redis FIFO cell fail at registration while
        // the backends that still discarded it measured theirs. Every
        // consumer-group `register_fifo` refuses it now, so a FIFO scenario
        // must never ask for it -- including the supervisor rows, where no
        // guard would catch the mistake: the flag is simply accepted there,
        // and leaving it false is what clamps prefetch to 1.
        let fifo = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-fifo",
            "--consumers",
            "8",
            "--concurrent",
        ]));
        assert_eq!(fifo.len(), 1);
        assert!(
            !fifo[0].concurrent,
            "a FIFO scenario must not carry --concurrent"
        );

        let parallel = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-parallel",
            "--consumers",
            "8",
            "--concurrent",
        ]));
        assert!(
            parallel.iter().all(|s| s.concurrent),
            "--concurrent still shapes the other flows"
        );
    }

    #[test]
    fn broadcast_expects_one_delivery_per_subscriber() {
        let c = cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "broadcast",
            "--consumers",
            "4",
        ]);
        let s = build_scenarios_cg(&c);
        let s = s.first().expect("one scenario");
        assert_eq!(s.expected_processed(), s.messages * 4);
    }

    #[test]
    fn non_broadcast_flows_expect_one_delivery_per_message() {
        let c = cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consumer-group",
            "--consumers",
            "4",
        ]);
        let s = build_scenarios_cg(&c);
        let s = s.first().expect("one scenario");
        assert_eq!(s.expected_processed(), s.messages);
    }

    // ── await_drain (the purge's bounded waits) ──

    /// The defect the drain replaces: a fixed 10-attempt budget gave up on a
    /// group whose members simply had not finished leaving yet. The drain
    /// must keep polling well past ten rounds as long as the deadline allows.
    #[test]
    fn drain_outlasts_a_fixed_retry_budget() {
        let mut polls = 0u32;
        let result = await_drain(
            || {
                polls += 1;
                // A 16-member group that only finishes leaving on the 30th
                // poll — three times the old 10-attempt budget.
                if polls < 30 {
                    vec!["group g: 16 member(s), state Stable".to_string()]
                } else {
                    Vec::new()
                }
            },
            Duration::from_secs(10),
            Duration::from_millis(1),
        );
        assert_eq!(result, Ok(()));
        assert!(polls >= 30, "drained after only {polls} polls");
    }

    /// The common clean case (nothing pending on the first look) must return
    /// without sleeping a single poll interval — the purge runs at every
    /// scenario boundary, so a mandatory poll-length pause would tax the
    /// whole matrix.
    #[test]
    fn drain_returns_at_once_when_nothing_is_pending() {
        let started = Instant::now();
        let result = await_drain(Vec::new, Duration::from_secs(10), Duration::from_secs(10));
        assert_eq!(result, Ok(()));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "a clean first poll must not pay the poll interval (took {:?})",
            started.elapsed()
        );
    }

    /// At the deadline, every entry from the final round is named — the
    /// lingering group AND a failed observation. Neither may mask the other:
    /// "16 members never left" and "the broker stopped answering" send an
    /// operator down different roads.
    #[test]
    fn drain_deadline_error_names_every_pending_entry() {
        let result = await_drain(
            || {
                vec![
                    "group g-consumer: 16 member(s), state Stable".to_string(),
                    "group g-fifo: membership list failed: timed out".to_string(),
                ]
            },
            Duration::from_millis(5),
            Duration::from_millis(1),
        );
        let err = result.expect_err("a never-draining group must error");
        assert!(
            err.contains("g-consumer") && err.contains("16"),
            "error must name the lingering group and member count: {err}"
        );
        assert!(
            err.contains("g-fifo") && err.contains("timed out"),
            "error must also carry the failed observation: {err}"
        );
    }

    /// Transient observation failures (broker mid-rebalance, metadata
    /// timeout) are pending entries like any other: retried, not fatal.
    #[test]
    fn drain_retries_past_transient_fetch_failures() {
        let mut polls = 0u32;
        let result = await_drain(
            || {
                polls += 1;
                if polls < 3 {
                    vec!["membership list failed: transient timeout".to_string()]
                } else {
                    Vec::new()
                }
            },
            Duration::from_secs(10),
            Duration::from_millis(1),
        );
        assert_eq!(result, Ok(()));
    }

    /// The batch teardown asks its drivers to stop and waits for them —
    /// a driver that honours the token is joined on the graceful path, not
    /// aborted mid-close. The driver double flags the cooperative exit; an
    /// abort would drop the future before it could.
    #[tokio::test]
    async fn batch_teardown_stops_drivers_gracefully() {
        let workers: u16 = 4;
        // A one-second rung rather than a live-published corpus: the offered-load
        // flows measure by method, and a drain this small would be consumed
        // before the barrier could pass.
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: workers,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeBatch,
            payload_bytes: 64,
            batch_options: Some(BatchOptions::default()),
            load: Some(rung),
            drain: None,
        };

        let (batch, _started, clean_exits) = counting_batch_fn();

        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .expect("batch scenario");

        assert_eq!(
            clean_exits.load(Ordering::Relaxed),
            workers as u64,
            "every driver must be joined on the graceful path, not aborted"
        );
    }

    /// A batch consumer that returns before the corpus is gone leaves the
    /// survivors doing the row's work under its name; the drain fails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_driver_that_exits_cleanly_mid_drain_fails_the_drain() {
        // A sleeping handler keeps the drain seconds long, so the early exit
        // below lands well inside it.
        let corpus = 40;
        let scenario = Scenario {
            tier: "moderate",
            messages: corpus,
            consumers: 2,
            handler: HandlerProfile::Slow,
            concurrent: false,
            prefetch: Some(1),
            flow: Flow::ConsumeBatch,
            payload_bytes: 64,
            batch_options: Some(BatchOptions::default()),
            load: None,
            drain: Some(DrainPlan {
                corpus,
                producers: 1,
            }),
        };
        let exits = Arc::new(AtomicU64::new(0));
        let batch: BatchConsumeFn<shove::InMemory> = {
            let exits = exits.clone();
            Box::new(move |client, handler, _opts, stop| {
                let leaves = exits.fetch_add(1, Ordering::Relaxed) == 0;
                Box::pin(async move {
                    // One message in flight per consumer: in-process
                    // concurrency follows the prefetch, and a hundred
                    // sleeping handlers at once would finish the corpus
                    // before the exit below.
                    let consumer = InMemoryConsumer::new(client);
                    let run = consumer.run::<StressTestTopic, _>(
                        OneMessageBatches(handler),
                        (),
                        ConsumerOptions::new()
                            .with_prefetch_count(1)
                            .with_shutdown(stop),
                    );
                    if leaves {
                        tokio::select! {
                            r = run => r.map_err(|e| format!("run: {e}")),
                            _ = tokio::time::sleep(Duration::from_millis(500)) => Ok(()),
                        }
                    } else {
                        run.await.map_err(|e| format!("run: {e}"))
                    }
                })
            })
        };
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        let err = run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .err()
        .expect("a drain with a consumer that left early is not a measurement");
        assert!(err.contains("exited during the drain"), "{err}");
    }

    /// A consumer that dies mid-rung fails the rung with its cause: the
    /// survivors' rate must not be published under the row's worker count.
    #[tokio::test]
    async fn a_batch_driver_that_dies_mid_rung_fails_the_rung() {
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 2,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: 2,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeBatch,
            payload_bytes: 64,
            batch_options: Some(BatchOptions::default()),
            load: Some(rung),
            drain: None,
        };
        // Two workers: one runs, one attaches and then dies half a second
        // into the window.
        let deaths = Arc::new(AtomicU64::new(0));
        let batch: BatchConsumeFn<shove::InMemory> = {
            let deaths = deaths.clone();
            Box::new(move |client, handler, _opts, stop| {
                let dies = deaths.fetch_add(1, Ordering::Relaxed) == 0;
                Box::pin(async move {
                    let consumer = InMemoryConsumer::new(client);
                    let run = consumer.run::<StressTestTopic, _>(
                        OneMessageBatches(handler),
                        (),
                        ConsumerOptions::new().with_shutdown(stop),
                    );
                    if dies {
                        tokio::select! {
                            r = run => r.map_err(|e| format!("run: {e}")),
                            _ = tokio::time::sleep(Duration::from_millis(700)) => {
                                Err("simulated consumer crash".to_string())
                            }
                        }
                    } else {
                        run.await.map_err(|e| format!("run: {e}"))
                    }
                })
            })
        };
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        let err = run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .err()
        .expect("a rung with a dead consumer is not a measurement");
        assert!(
            err.contains("consumer driver failed") && err.contains("simulated consumer crash"),
            "{err}"
        );
    }

    /// A batch driver that honours the scenario stop token through the same
    /// `ConsumerOptions::with_shutdown` mechanism real backends use, returned
    /// with the counters it owns: `started` bumps on entry, `clean_exits`
    /// after its run returns. The short post-run pause is the discriminator:
    /// a teardown that aborts instead of joining kills the future inside the
    /// pause, so the exit never counts — merely firing the token before an
    /// abort cannot fake a graceful join.
    fn counting_batch_fn() -> (
        BatchConsumeFn<shove::InMemory>,
        Arc<AtomicU64>,
        Arc<AtomicU64>,
    ) {
        let started = Arc::new(AtomicU64::new(0));
        let clean_exits = Arc::new(AtomicU64::new(0));
        let (started_in, clean_exits_in) = (started.clone(), clean_exits.clone());
        let batch: BatchConsumeFn<shove::InMemory> =
            Box::new(move |client, handler, _opts, stop| {
                let started = started_in.clone();
                let clean_exits = clean_exits_in.clone();
                Box::pin(async move {
                    started.fetch_add(1, Ordering::Relaxed);
                    let result = InMemoryConsumer::new(client)
                        .run::<StressTestTopic, _>(
                            OneMessageBatches(handler),
                            (),
                            ConsumerOptions::new().with_shutdown(stop),
                        )
                        .await
                        .map_err(|e| format!("run: {e}"));
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    clean_exits.fetch_add(1, Ordering::Relaxed);
                    result
                })
            });
        (batch, started, clean_exits)
    }

    // ── unsupported[] ──

    fn dummy_batch_fn() -> BatchConsumeFn<shove::InMemory> {
        Box::new(|_client, _h, _opts, _stop| Box::pin(async { Ok(()) }))
    }

    /// The SQS wrapper's declarations, restated over InMemory so the
    /// harness's own tests can exercise the supervisor path's selection.
    fn sqs_like() -> HarnessConfig<shove::InMemory> {
        HarnessConfig::<shove::InMemory>::new("sqs")
            .with_supervisor_spelling()
            .unsupported(Flow::ConsumerGroup, "no coordinated groups on this backend")
            .unsupported(Flow::Broadcast, "no broadcast on this backend")
    }

    /// The NatsCore wrapper's shape: a supervisor backend with broadcast,
    /// three declared holes, and no drain rows.
    fn nats_core_like() -> HarnessConfig<shove::InMemory> {
        HarnessConfig::<shove::InMemory>::new("nats-core")
            .with_broadcast()
            .with_batch_consume(dummy_batch_fn())
            .unsupported(Flow::ConsumerGroup, "no coordinated groups on this backend")
            .unsupported(Flow::ConsumeFifo, "sequenced consumption is refused")
            .unsupported(Flow::DlqDrain, "no DLQ backlog to drain")
            .without_drain("the broker keeps nothing for a consumer not yet listening")
    }

    #[test]
    fn the_supervisor_entry_refuses_an_undeclared_capability_hole() {
        // A backend without coordinated groups that does not say why would
        // reach the run loop with a consumer_group scenario and record a
        // failure row: "we tried and it broke", which is false.
        let bare = HarnessConfig::<shove::InMemory>::new("bare");
        let err = undeclared_supervisor_holes(&bare).expect("both holes are undeclared");
        assert!(
            err.contains("consumer_group") && err.contains("broadcast"),
            "{err}"
        );

        // A broadcast driver closes the broadcast hole; the group hole stays.
        let with_broadcast = HarnessConfig::<shove::InMemory>::new("b").with_broadcast();
        let err = undeclared_supervisor_holes(&with_broadcast).expect("group is undeclared");
        assert!(
            err.contains("consumer_group") && !err.contains("broadcast"),
            "{err}"
        );

        assert_eq!(undeclared_supervisor_holes(&sqs_like()), None);
        assert_eq!(undeclared_supervisor_holes(&nats_core_like()), None);
    }

    #[test]
    fn declared_holes_reach_unsupported_with_their_own_reasons() {
        let u = unsupported_flows(&nats_core_like());
        let reason = |flow: Flow| {
            u.iter()
                .find(|x| x.flow == flow.as_str())
                .map(|x| x.reason.as_str())
        };
        assert_eq!(
            reason(Flow::ConsumeFifo),
            Some("sequenced consumption is refused")
        );
        assert_eq!(reason(Flow::DlqDrain), Some("no DLQ backlog to drain"));
        assert!(reason(Flow::ConsumerGroup).is_some());
        // Wired, so not a hole.
        assert_eq!(reason(Flow::ConsumeBatch), None);
        assert_eq!(reason(Flow::Broadcast), None);
    }

    #[test]
    fn supervisor_backend_does_not_claim_fifo_is_unsupported() {
        // SQS really does implement `run_fifo`; listing it would misreport a
        // measured capability as a missing one.
        let u = unsupported_flows(&sqs_like());
        assert!(!u.iter().any(|x| x.flow == "consume_fifo"), "{u:?}");
    }

    #[test]
    fn batch_consume_is_unsupported_without_a_closure_and_supported_with_one() {
        let without = HarnessConfig::<shove::InMemory>::new("redis");
        assert!(
            unsupported_flows(&without)
                .iter()
                .any(|x| x.flow == "consume_batch")
        );

        let with =
            HarnessConfig::<shove::InMemory>::new("kafka").with_batch_consume(dummy_batch_fn());
        assert!(
            !unsupported_flows(&with)
                .iter()
                .any(|x| x.flow == "consume_batch")
        );
    }

    #[test]
    fn a_flow_is_never_both_measured_and_unsupported() {
        let hcfg = HarnessConfig::<shove::InMemory>::new("redis");
        let unsupported = unsupported_flows(&hcfg);
        // The group entry point never dispatches ConsumeBatch without a
        // closure, so a measured row for it cannot coexist with the entry.
        let measured: Vec<String> = vec![
            Flow::ConsumerGroup.as_str().to_string(),
            Flow::Broadcast.as_str().to_string(),
            Flow::DlqDrain.as_str().to_string(),
        ];
        for u in &unsupported {
            assert!(!measured.contains(&u.flow), "{} appears in both", u.flow);
        }
    }

    #[test]
    fn single_loop_flows_report_one_effective_worker() {
        // `run_dlq` drains on one loop whatever the consumer count is, and so
        // do the publish flows and a broadcast subscriber.
        for flow in [
            Flow::DlqDrain,
            Flow::Broadcast,
            Flow::PublishSingle,
            Flow::PublishBatch,
        ] {
            assert_eq!(flow.effective_workers(32), 1, "{flow}");
        }
        // `ConsumeBatch` belongs in this list, not the one above: its driver
        // spawns one `run_batch` loop per scenario consumer, and its row is
        // stamped `consumers: N`. A `1` here would spawn one loop for a
        // topology that is not the one the row describes.
        for flow in [
            Flow::ConsumerGroup,
            Flow::ConsumeParallel,
            Flow::ConsumeBatch,
        ] {
            assert_eq!(flow.effective_workers(32), 32, "{flow}");
        }
    }

    #[test]
    fn fifo_effective_workers_are_capped_at_the_shard_count() {
        // The sequenced topology has SEQ_SHARDS shards; consumers past that
        // cannot make independent progress.
        assert_eq!(Flow::ConsumeFifo.effective_workers(4), 4);
        assert_eq!(Flow::ConsumeFifo.effective_workers(SEQ_SHARDS), SEQ_SHARDS);
        assert_eq!(Flow::ConsumeFifo.effective_workers(32), SEQ_SHARDS);
        assert_eq!(Flow::ConsumeFifo.effective_workers(256), SEQ_SHARDS);
    }

    /// The placeholder metrics every document-shape test pushes through
    /// `push_metrics` — one definition, so a `ScenarioMetrics` field change
    /// is a one-line fixture edit.
    fn dummy_metrics() -> ScenarioMetrics {
        ScenarioMetrics {
            throughput: 1.0,
            latencies: LatencyPercentiles::default(),
            peak_rss_mb: 0.0,
            cpu_pct: 0.0,
            duration_secs: 1.0,
            setup_secs: None,
            load: None,
            drain: None,
        }
    }

    fn scenario_for(flow: Flow, handler: HandlerProfile) -> Scenario {
        Scenario {
            tier: "moderate",
            messages: 100,
            consumers: 4,
            handler,
            concurrent: false,
            prefetch: None,
            flow,
            payload_bytes: 64,
            // Mirrors `build_scenarios`: batch options exist exactly on the
            // flow that has a batch to size, and the offered-load flows are
            // drains unless a rung is asked for.
            batch_options: (flow == Flow::ConsumeBatch).then(BatchOptions::default),
            load: None,
            drain: flow.takes_offered_load().then_some(DrainPlan {
                corpus: 100,
                producers: 1,
            }),
        }
    }

    /// A drain account every identity in [`validate_drain`] accepts: the
    /// window opened at zero, closed at the end target, saw no redelivery.
    fn drain_account(corpus: u64) -> DrainResult {
        DrainResult {
            corpus,
            published: corpus,
            fill_secs: 0.5,
            producers: 1,
            unique_at_start: 0,
            unique_at_end: DrainPlan::end_target(corpus),
            unique_final: corpus,
            deliveries: corpus,
            duplicates: 0,
        }
    }

    /// [`dummy_metrics`] for `scenario`, with the drain account and the rate
    /// it derives when the scenario is a drain, so the row `push_metrics`
    /// writes validates.
    fn metrics_for(
        scenario: &Scenario,
        duration_secs: f64,
        setup_secs: Option<f64>,
    ) -> ScenarioMetrics {
        let drain = scenario.drain.map(|d| drain_account(d.corpus));
        ScenarioMetrics {
            throughput: drain.map_or(1.0, |d| d.window_completions() as f64 / duration_secs),
            latencies: LatencyPercentiles::default(),
            peak_rss_mb: 0.0,
            cpu_pct: 0.0,
            duration_secs,
            setup_secs,
            load: None,
            drain,
        }
    }

    /// A window that can carry a framework claim: setup was separated out, and
    /// the drain left behind ran long enough to be a rate.
    fn drain_bound() -> WindowSplit {
        WindowSplit {
            setup_secs: Some(3.2),
            duration_secs: 30.0,
        }
    }

    #[test]
    fn a_batch_row_with_a_simulated_sleep_is_marked_amortised_not_framework() {
        // `StressBatchHandler::handle_batch` sleeps once per *batch* while the
        // per-message handler sleeps once per message. That is the right model
        // of a batching sink, but it means a slow-handler batch row beats a
        // slow-handler parallel row by roughly the batch size for reasons that
        // are the simulated sleep, not shove. The row has to say so in a field,
        // because the alternative is a reader inferring it from a flow name.
        for handler in [HandlerProfile::Slow, HandlerProfile::Heavy] {
            assert_eq!(
                scenario_for(Flow::ConsumeBatch, handler).handler_cost(drain_bound()),
                HandlerCost::HandlerAmortised,
                "{handler}"
            );
        }
    }

    #[test]
    fn zero_and_fast_are_framework_cost_cells_in_every_barrier_backed_flow() {
        // The cells where the simulated work is negligible are the only ones
        // that measure shove itself, and they are comparable across flows —
        // which is what makes a batch-vs-parallel chart legitimate at all.
        // "Every consume flow" would overstate it: `consume_fifo`, which
        // holds no barrier, is covered by
        // `a_flow_whose_driver_holds_no_barrier_can_never_be_framework`.
        for flow in BARRIER_FLOWS {
            for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
                assert_eq!(
                    scenario_for(flow, handler).handler_cost(drain_bound()),
                    HandlerCost::Framework,
                    "{flow} / {handler}"
                );
            }
        }
    }

    /// Every flow that runs a handler, so a marker gate has to hold for all of
    /// them rather than for the two the defect was found on.
    const CONSUME_FLOWS: [Flow; 7] = [
        Flow::ConsumeBatch,
        Flow::ConsumeParallel,
        Flow::ConsumeFifo,
        Flow::ConsumerGroup,
        Flow::Supervisor,
        Flow::Broadcast,
        Flow::DlqDrain,
    ];

    /// The consume flows whose driver holds the readiness barrier, and so can
    /// record a separated `setup_secs` at all.
    ///
    /// Spelled out here rather than derived from
    /// [`Flow::holds_readiness_barrier`] on purpose: a test that asks the code
    /// under test which flows qualify cannot notice that code changing its
    /// mind. `a_flows_barrier_claim_matches_the_drivers_that_hold_one` pins the
    /// two against each other.
    const BARRIER_FLOWS: [Flow; 6] = [
        Flow::ConsumeBatch,
        Flow::ConsumeParallel,
        Flow::ConsumerGroup,
        Flow::Supervisor,
        Flow::Broadcast,
        Flow::DlqDrain,
    ];

    /// The consume flow that always reports `setup_secs: null`: `consume_fifo`
    /// publishes its corpus inside the measured window, because a sequenced
    /// drain cannot be measured at all — see `Flow::holds_readiness_barrier`.
    const UNSEPARATED_CONSUME_FLOWS: [Flow; 1] = [Flow::ConsumeFifo];

    #[test]
    fn a_flows_barrier_claim_matches_the_drivers_that_hold_one() {
        // The predicate decides whether a row may claim `framework`, so it has
        // to keep naming the flows whose drivers actually hold a barrier. A
        // flow added later lands in neither list and fails here, rather than
        // silently inheriting a claim its driver cannot make.
        for flow in Flow::ALL {
            assert_eq!(
                flow.holds_readiness_barrier(),
                BARRIER_FLOWS.contains(&flow),
                "{flow}: the barrier-backed flows are {BARRIER_FLOWS:?}"
            );
        }
        for flow in CONSUME_FLOWS {
            assert!(
                BARRIER_FLOWS.contains(&flow) != UNSEPARATED_CONSUME_FLOWS.contains(&flow),
                "{flow} must be in exactly one of the two lists"
            );
        }
    }

    #[test]
    fn a_flow_whose_driver_holds_no_barrier_can_never_be_framework() {
        // `setup_secs: Some(_)` is a row's claim that its driver held a
        // readiness barrier and took `start` after it. `consume_fifo` can
        // never make that claim: a sequenced drain is not measurable, so its
        // driver publishes the corpus inside the window and always emits
        // `None`.
        //
        // The derivation used to consult only the recorded `Option`, with no
        // per-flow knowledge of which flows can produce a `Some`. So a row
        // carrying `flow: consume_fifo`, `setup_secs: 0.0` and a 2 s
        // `duration_secs` re-derived to `framework`, and `validate_run` then
        // certified a window no run of that flow could have produced. The
        // marker's first guarantee is that the driver separated setup from
        // drain, and a flow with no barrier never did.
        for flow in UNSEPARATED_CONSUME_FLOWS {
            for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
                for setup_secs in [Some(0.0), Some(4.0)] {
                    assert_eq!(
                        HandlerCost::of(
                            flow,
                            handler,
                            WindowSplit {
                                setup_secs,
                                duration_secs: 2.0,
                            }
                        ),
                        HandlerCost::SetupBound,
                        "{flow} / {handler} / setup {setup_secs:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn the_dlq_drain_can_now_claim_framework() {
        // The other direction of the change, and the point of it: a recorded
        // setup window over a publishable drain is what this flow's driver now
        // produces, so the derivation must stamp `framework` on it rather than
        // the `setup_bound` that was correct while it had no barrier. Without
        // this the barrier would be dead code — the rows would carry the same
        // marker for a different reason.
        for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
            assert_eq!(
                HandlerCost::of(
                    Flow::DlqDrain,
                    handler,
                    WindowSplit {
                        setup_secs: Some(3.2),
                        duration_secs: 2.0,
                    }
                ),
                HandlerCost::Framework,
                "{handler}"
            );
            // And the window floor still binds: a separated setup does not
            // make a 0.05 s drain a rate.
            assert_eq!(
                HandlerCost::of(
                    Flow::DlqDrain,
                    handler,
                    WindowSplit {
                        setup_secs: Some(3.2),
                        duration_secs: 0.05,
                    }
                ),
                HandlerCost::SetupBound,
                "{handler} under the window floor"
            );
            // A driver that recorded nothing still cannot claim it.
            assert_eq!(
                HandlerCost::of(
                    Flow::DlqDrain,
                    handler,
                    WindowSplit {
                        setup_secs: None,
                        duration_secs: 2.0,
                    }
                ),
                HandlerCost::SetupBound,
                "{handler} with no recorded setup"
            );
        }
    }

    #[test]
    fn a_fifo_window_is_never_framework_however_it_is_recorded() {
        // `consume_fifo` did not come along with the DLQ drain, and the reason
        // is worth a test of its own rather than an entry in a list: the flag
        // that admits a flow to `framework` is "the driver held a barrier",
        // but what the marker *asserts* is "the window is a drain". Those
        // coincide on every other consume flow because a barrier is only ever
        // held ahead of a prefilled corpus. On FIFO they would not: the
        // driver publishes its whole corpus inside the timed window, so even
        // a perfect barrier in front of it would leave `duration_secs` as
        // publish-plus-drain and the row would publish `corpus / both` as a
        // consumer rate.
        //
        // So the derivation refuses the marker for every window shape a FIFO
        // row could carry, including one that passes every other gate — a
        // recorded setup over a window far above the floor.
        for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
            for setup_secs in [None, Some(0.0), Some(3.2)] {
                for duration_secs in [0.05, 2.0, 600.0] {
                    assert_eq!(
                        HandlerCost::of(
                            Flow::ConsumeFifo,
                            handler,
                            WindowSplit {
                                setup_secs,
                                duration_secs,
                            }
                        ),
                        HandlerCost::SetupBound,
                        "{handler} / setup {setup_secs:?} / window {duration_secs}"
                    );
                }
            }
        }
    }

    #[test]
    fn the_fifo_corpus_is_never_raised_by_the_framework_floor() {
        // The floor exists to grow a drain long enough for its rate to mean
        // something, and it asks `Flow::holds_readiness_barrier` so it cannot
        // drift from the marker's own gate. FIFO fails that gate, so no corpus
        // can make it `framework` and a floor would only lengthen a cell that
        // publishes no publishable number — twenty minutes for a row chartgen
        // withholds. Pinned because the coupling is one-directional and easy
        // to miss: re-admitting the flow to the barrier set silently re-admits
        // it here.
        for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
            for concurrent in [false, true] {
                for payload_bytes in PAYLOAD_SIZES {
                    assert_eq!(
                        framework_corpus_floor(
                            Flow::ConsumeFifo,
                            handler,
                            concurrent,
                            payload_bytes
                        ),
                        0,
                        "{handler} / concurrent {concurrent} / {payload_bytes} B"
                    );
                }
            }
        }
        // The control: the flow that *did* gain a barrier is floored, so the
        // assertion above is about FIFO and not about a floor that never
        // fires.
        assert!(
            framework_corpus_floor(Flow::DlqDrain, HandlerProfile::Zero, false, 64) > 0,
            "the dlq drain must be floored, or the FIFO assertion proves nothing"
        );
    }

    #[test]
    fn a_negligible_handler_alone_does_not_earn_the_framework_marker() {
        // The defect this gate exists for. `handler_cost` was a pure function
        // of `(flow, handler)`, so `zero`/`fast` meant `framework`
        // unconditionally — and `validate_run` re-derived the same answer, so
        // the row was certified rather than caught. A negligible handler says
        // the number is not the *handler's* cost; it does not say the number is
        // shove's. Without a separated window it is neither.
        for flow in CONSUME_FLOWS {
            for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
                assert_eq!(
                    HandlerCost::of(
                        flow,
                        handler,
                        WindowSplit {
                            setup_secs: None,
                            // Generous on purpose: length cannot rescue a
                            // window whose composition is unknown.
                            duration_secs: 600.0,
                        }
                    ),
                    HandlerCost::SetupBound,
                    "{flow} / {handler}"
                );
            }
        }
    }

    #[test]
    fn the_caf_667_consume_windows_would_no_longer_be_stamped_framework() {
        // The measured (setup, drain) pairs from the Kafka sweep that produced
        // the mislabelled rows, taken as `duration - dispatch_p50` per cell:
        // 5,000 messages through one consumer drained in 0.052 s behind a
        // 3.17 s group join, and 80,000 through sixteen drained in 1.12 s
        // behind 5.52 s. Every one of them was published as `framework`, i.e.
        // as shove's own cost, and the worst understated the real drain rate by
        // 62×.
        // Five of the six fall below the floor even with the barrier in place,
        // because the corpus they drained was too small to occupy one. The
        // sixth — 80,000 messages through sixteen consumers — genuinely drained
        // for 1.122 s and *does* qualify once the setup is out of the window:
        // it was a real ~71,000 msg/s measurement all along, published as
        // 12,045 because the window was six times too long. The gate is not
        // "CAF-667 was worthless", it is "five of these six rows had no
        // measurement in them".
        for (handler, setup, drain, expected) in [
            (HandlerProfile::Zero, 3.17, 0.052, HandlerCost::SetupBound),
            (HandlerProfile::Zero, 6.04, 0.441, HandlerCost::SetupBound),
            (HandlerProfile::Zero, 5.52, 1.122, HandlerCost::Framework),
            (HandlerProfile::Fast, 3.18, 0.048, HandlerCost::SetupBound),
            (HandlerProfile::Fast, 6.13, 0.384, HandlerCost::SetupBound),
            (HandlerProfile::Fast, 5.80, 0.779, HandlerCost::SetupBound),
        ] {
            assert_eq!(
                HandlerCost::of(
                    Flow::ConsumeBatch,
                    handler,
                    WindowSplit {
                        setup_secs: Some(setup),
                        duration_secs: drain,
                    }
                ),
                expected,
                "{handler}: a {drain}s drain behind a {setup}s setup"
            );
        }
    }

    #[test]
    fn framework_needs_both_a_separated_setup_and_a_window_worth_measuring() {
        // The gate is two-sided, and the boundary is the interesting part: a
        // drain exactly at the floor qualifies, one just under it does not.
        // Pinning both directions stops the threshold from being quietly
        // widened into a no-op later.
        let separated = |duration_secs| WindowSplit {
            setup_secs: Some(4.0),
            duration_secs,
        };
        for flow in BARRIER_FLOWS {
            for handler in [HandlerProfile::Zero, HandlerProfile::Fast] {
                assert_eq!(
                    HandlerCost::of(flow, handler, separated(MIN_FRAMEWORK_WINDOW_SECS)),
                    HandlerCost::Framework,
                    "{flow} / {handler} at the floor"
                );
                assert_eq!(
                    HandlerCost::of(
                        flow,
                        handler,
                        separated(MIN_FRAMEWORK_WINDOW_SECS - f64::EPSILON.max(1e-9))
                    ),
                    HandlerCost::SetupBound,
                    "{flow} / {handler} just under the floor"
                );
            }
        }
    }

    #[test]
    fn a_sleeping_handlers_marker_does_not_depend_on_the_window() {
        // `handler_bound` and `handler_amortised` already tell a reader the
        // number is the simulated sleep and not shove, so a setup floor
        // underneath changes nothing they would conclude. Gating these too
        // would relabel rows whose caveat is already stated — and would lose
        // the batch-vs-parallel distinction the markers exist to carry.
        for window in [
            WindowSplit {
                setup_secs: None,
                duration_secs: 0.001,
            },
            WindowSplit {
                setup_secs: Some(600.0),
                duration_secs: 0.001,
            },
        ] {
            assert_eq!(
                HandlerCost::of(Flow::ConsumeBatch, HandlerProfile::Slow, window),
                HandlerCost::HandlerAmortised,
                "{window:?}"
            );
            assert_eq!(
                HandlerCost::of(Flow::ConsumeParallel, HandlerProfile::Heavy, window),
                HandlerCost::HandlerBound,
                "{window:?}"
            );
            // And a publish row consults the window not at all: it builds no
            // consumer, so there is no worker startup for a barrier to exclude.
            assert_eq!(
                HandlerCost::of(Flow::PublishBatch, HandlerProfile::Zero, window),
                HandlerCost::NoHandler,
                "{window:?}"
            );
        }
    }

    #[test]
    fn a_slow_non_batch_row_is_handler_bound_not_amortised() {
        // The distinction a boolean would have lost: a slow parallel row is
        // also dominated by the sleep, but it pays it once per message, so its
        // caveat is not the batch row's caveat.
        for flow in [Flow::ConsumeParallel, Flow::ConsumerGroup, Flow::DlqDrain] {
            assert_eq!(
                scenario_for(flow, HandlerProfile::Slow).handler_cost(drain_bound()),
                HandlerCost::HandlerBound,
                "{flow}"
            );
        }
    }

    #[test]
    fn only_a_batch_mode_flow_can_be_amortised() {
        for flow in Flow::ALL {
            for handler in [
                HandlerProfile::Zero,
                HandlerProfile::Fast,
                HandlerProfile::Slow,
                HandlerProfile::Heavy,
            ] {
                if scenario_for(flow, handler).handler_cost(drain_bound())
                    == HandlerCost::HandlerAmortised
                {
                    assert_eq!(flow.mode(), Mode::Batch, "{flow} is not a batch-mode flow");
                }
            }
        }
    }

    #[test]
    fn publish_flows_report_no_handler_whatever_the_profile() {
        // The publish flows never construct a consumer, so no handler runs and
        // the profile only picks the message count. Deriving the marker from
        // `mode()` alone would label `publish_batch --handler heavy` as
        // amortised work that never executed.
        for flow in [Flow::PublishSingle, Flow::PublishBatch] {
            for handler in [
                HandlerProfile::Zero,
                HandlerProfile::Fast,
                HandlerProfile::Slow,
                HandlerProfile::Heavy,
            ] {
                assert_eq!(
                    scenario_for(flow, handler).handler_cost(drain_bound()),
                    HandlerCost::NoHandler,
                    "{flow} / {handler}"
                );
            }
        }
    }

    #[test]
    fn the_handler_cost_marker_reaches_the_row_and_the_document() {
        let scenario = scenario_for(Flow::ConsumeBatch, HandlerProfile::Heavy);
        let mut rows = Vec::new();
        push_metrics(&mut rows, &scenario, metrics_for(&scenario, 1.0, Some(0.5)));
        assert_eq!(rows[0].handler_cost, HandlerCost::HandlerAmortised.as_str());

        let path = temp_path("handler-cost");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();
        let mut run = sample_run("kafka");
        run.results = rows;
        // Kafka is the one backend that measures this flow, so it cannot also
        // carry the `consume_batch` capability hole the fixture defaults to.
        run.unsupported.clear();
        merge_results_file(&p, run, None).expect("write");
        let doc: BenchResults =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("parse");
        assert_eq!(doc.runs[0].results[0].handler_cost, "handler_amortised");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_v1_document_is_refused_by_version_rather_than_by_a_parse_error() {
        // v1 rows predate `handler_cost`, and the run that produced them is
        // over, so no marker can be recovered for them. They must not be
        // merged with an empty one, and the refusal has to name the version:
        // "missing field handler_cost" would send a reader looking for a bug
        // in this binary rather than at a stale file.
        let path = temp_path("v1-document");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("redis"), None).expect("first write");
        let v1 = std::fs::read_to_string(&path)
            .expect("read")
            .replace(
                &format!("\"schema_version\": {RESULTS_SCHEMA_VERSION}"),
                "\"schema_version\": 1",
            )
            .replace("\"handler_cost\": \"framework\",", "");
        assert!(v1.contains("\"schema_version\": 1"), "fixture did not take");
        assert!(!v1.contains("handler_cost"), "the v1 fixture still has one");
        std::fs::write(&path, &v1).expect("write v1");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        assert!(err.contains("v1"), "{err}");
        assert!(err.contains("move it aside"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), v1);

        let _ = std::fs::remove_file(&path);
    }

    /// Forwards each delivery to the batch handler as a one-message batch, so
    /// a backend without a batch primitive can still drive
    /// [`StressBatchHandler`] over a real queue.
    struct OneMessageBatches(StressBatchHandler);

    impl MessageHandler<StressTestTopic> for OneMessageBatches {
        type Context = ();

        async fn handle(&self, msg: StressTestMsg, meta: MessageMetadata, _: &()) -> Outcome {
            BatchMessageHandler::<StressTestTopic>::handle_batch(&self.0, vec![(msg, meta)], &())
                .await
        }
    }

    #[tokio::test]
    async fn batch_flow_runs_exactly_the_workers_its_row_claims() {
        // Three things have to agree about a `consume_batch` row's worker
        // count: the driver that executes it, `effective_workers`, and the
        // `consumers` field stamped on the row. They previously did not — one
        // loop ran while both of the others said N, so the loop was handed N
        // times the messages and the published row named a topology that
        // never existed. Asserting `effective_workers` alone cannot catch
        // that: only counting the loops that actually start can.
        let workers: u16 = 3;
        // A one-second rung rather than a live-published corpus: the offered-load
        // flows measure by method, and a drain this small would be consumed
        // before the barrier could pass.
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: workers,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeBatch,
            payload_bytes: 64,
            batch_options: Some(BatchOptions::default()),
            load: Some(rung),
            drain: None,
        };

        let (batch, started, _clean_exits) = counting_batch_fn();

        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        let metrics = run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .expect("batch scenario");

        let ran = started.load(Ordering::Relaxed);
        assert_eq!(
            ran, workers as u64,
            "the driver started {ran} batch loops for a {workers}-consumer scenario"
        );
        assert_eq!(
            Flow::ConsumeBatch.effective_workers(workers),
            workers,
            "effective_workers disagrees with the loops the driver runs"
        );

        let mut rows = Vec::new();
        push_metrics(&mut rows, &scenario, metrics);
        assert_eq!(
            rows[0].consumers as u64, ran,
            "the row claims {} workers but {ran} ran",
            rows[0].consumers
        );
    }

    #[tokio::test]
    async fn the_barrier_publishes_through_the_backends_probe_when_one_is_supplied() {
        // Kafka cannot be probed through the generic publisher: librdkafka
        // sticks every null-key record of a concurrently submitted round to
        // one partition, so a round reaches one member rather than a random
        // spread. A backend that supplies a probe gets each round handed to it
        // as the encoded sentinel plus the topic, and the flags stay the
        // confirmation mechanism.
        let flags: Vec<Arc<AtomicU64>> = (0..3).map(|_| Arc::new(AtomicU64::new(0))).collect();
        let seen = Arc::new(std::sync::Mutex::new(Vec::<(&'static str, Vec<u8>)>::new()));
        let delivered = flags.clone();
        let log = seen.clone();
        let probe: ReadinessProbeFn = Box::new(move |topic, payload| {
            let delivered = delivered.clone();
            let log = log.clone();
            Box::pin(async move {
                log.lock().expect("log").push((topic, payload));
                for f in &delivered {
                    f.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            })
        });

        let client = <shove::InMemory as Backend>::connect(InMemoryConfig::default())
            .await
            .expect("connect InMemory");
        let broker = Broker::<shove::InMemory>::from_client(client);
        broker
            .topology()
            .declare::<StressTestTopic>()
            .await
            .expect("declare");
        let publisher = broker.publisher().await.expect("publisher");

        await_worker_readiness::<shove::InMemory, StressTestTopic>(
            &publisher,
            Some(&probe),
            Instant::now(),
            &flags,
            &CancellationToken::new(),
            None,
        )
        .await
        .expect("barrier");

        broker.close().await;
        let seen = seen.lock().expect("log");
        assert_eq!(seen.len(), 1, "one round should have satisfied every flag");
        assert_eq!(seen[0].0, StressTestTopic::topology().queue());
        let sentinel: StressTestMsg =
            <<StressTestTopic as Topic>::Codec as shove::Codec<StressTestMsg>>::decode(&seen[0].1)
                .expect("the probe receives the topic's own encoding");
        assert_eq!(sentinel.id, SENTINEL_ID);
    }

    #[test]
    fn a_fifo_handler_carries_no_attach_flag_so_the_reserved_id_is_corpus() {
        // `consume_fifo` holds no barrier, so nothing hands its handler an
        // attach flag — and `is_sentinel` is gated on carrying one precisely
        // because outside a barrier there is nowhere to record a probe and
        // dropping the message would understate the drain instead of
        // measuring it. The reserved id is therefore ordinary corpus to a
        // FIFO handler, which is the safe direction: a flow that published
        // one would count it, never silently swallow it.
        let bare = StressTestHandler::new(
            Instant::now(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(LatencyRecorder::new()),
            HandlerProfile::Zero,
        );
        assert!(
            !bare.is_sentinel(SENTINEL_ID),
            "no flag: the reserved id is corpus"
        );

        let barriered = bare
            .clone()
            .with_attach_counter(Arc::new(AtomicU64::new(0)));
        assert!(barriered.is_sentinel(SENTINEL_ID));
        assert!(
            !barriered.is_sentinel(SENTINEL_ID - 1),
            "one id is reserved, not a band"
        );
        assert!(!barriered.is_sentinel(0), "corpus ids count up from zero");
    }

    #[tokio::test]
    async fn the_barrier_ends_on_interrupt_with_the_count_it_reached() {
        // The barrier has no clock of its own: it waits for the actual event,
        // and only the run's cancellation ends it early — naming how many
        // workers had attached when it did, because a stalled probe is what
        // the operator will want to chase.
        let flags: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
        let probe: ReadinessProbeFn = Box::new(|_, _| {
            Box::pin(async {
                // A publish that never completes must not survive the
                // run's cancellation.
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            })
        });
        let client = <shove::InMemory as Backend>::connect(InMemoryConfig::default())
            .await
            .expect("connect InMemory");
        let broker = Broker::<shove::InMemory>::from_client(client);
        broker
            .topology()
            .declare::<StressTestTopic>()
            .await
            .expect("declare");
        let publisher = broker.publisher().await.expect("publisher");

        let cancel = CancellationToken::new();
        let trip = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            trip.cancel();
        });
        let started = Instant::now();
        let err = await_worker_readiness::<shove::InMemory, StressTestTopic>(
            &publisher,
            Some(&probe),
            Instant::now(),
            &flags,
            &cancel,
            None,
        )
        .await
        .expect_err("no worker attached");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "cancellation did not end the stalled barrier"
        );
        assert!(err.contains("interrupted"), "{err}");
        assert!(err.contains("0 of 2"), "{err}");
        broker.close().await;
    }

    #[tokio::test]
    async fn the_batch_flows_measured_window_excludes_worker_startup() {
        // The defect, end to end. The batch consumers are spawned and *then*
        // the corpus is published, so before the readiness barrier the measured
        // window contained however long the workers took to come up — a fixed
        // cost, invariant to corpus size, which on Kafka was ~3.2 s at one
        // consumer against drains as short as 0.05 s.
        //
        // The stand-in for that cost here is an explicit delay before each
        // consumer starts polling, which is deterministic where a real
        // rebalance is not. What must hold: the delay lands in `setup_secs`,
        // and `duration_secs` is the drain that happened after it.
        const STARTUP: Duration = Duration::from_millis(700);
        // A one-second rung rather than a live-published corpus: the offered-load
        // flows measure by method, and a drain this small would be consumed
        // before the barrier could pass.
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: 2,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeBatch,
            payload_bytes: 64,
            batch_options: Some(BatchOptions::default()),
            load: Some(rung),
            drain: None,
        };

        let batch: BatchConsumeFn<shove::InMemory> =
            Box::new(move |client, handler, _opts, stop| {
                Box::pin(async move {
                    tokio::time::sleep(STARTUP).await;
                    InMemoryConsumer::new(client)
                        .run::<StressTestTopic, _>(
                            OneMessageBatches(handler),
                            (),
                            ConsumerOptions::new().with_shutdown(stop),
                        )
                        .await
                        .map_err(|e| format!("run: {e}"))
                })
            });

        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        let metrics = run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .expect("batch scenario");

        let setup = metrics
            .setup_secs
            .expect("the barrier must record what it excluded");
        assert!(
            setup >= STARTUP.as_secs_f64(),
            "setup_secs {setup} did not cover the {STARTUP:?} the workers took to start"
        );
        // The window is the rung's own second, not that second plus the
        // startup the workers took.
        let window = rung.window_secs as f64;
        assert!(
            metrics.duration_secs >= window
                && metrics.duration_secs < window + STARTUP.as_secs_f64(),
            "duration_secs {} still contains worker startup; the rung's window is {window}s",
            metrics.duration_secs
        );

        let mut rows = Vec::new();
        push_metrics(&mut rows, &scenario, metrics);
        assert!(
            rows[0].setup_secs.is_some(),
            "setup_secs must reach the row"
        );
    }

    /// Wall-clock burned synchronously per worker inside a driver's spawn loop,
    /// standing in for the per-worker registration a real backend pays there.
    ///
    /// Blocking rather than `tokio::time::sleep`: an awaited sleep would yield,
    /// and the loop's cost is precisely the time the driver spends *not*
    /// yielding between spawning one worker and spawning the next. Nothing else
    /// has to make progress during it — the barrier that does is held after the
    /// loop.
    ///
    /// Sized so the loop's total cannot be mistaken for barrier time.
    /// `await_worker_readiness` polls in 200 ms rounds, so two workers at this
    /// cost are five rounds' worth: a `setup_secs` that covers it is covering
    /// the spawn loop, not an unlucky number of sentinel rounds. Pre-fix these
    /// drivers recorded 0.2 s (supervisor) and 0.4 s (batch) here.
    const PER_WORKER_SPAWN: Duration = Duration::from_millis(500);

    #[tokio::test]
    async fn the_batch_flows_setup_window_covers_its_spawn_loop() {
        // `setup_secs` is documented as "seconds from the first worker being
        // spawned to the readiness barrier being satisfied", and `setup_started`
        // was taken *after* the spawn loop had already run — so the loop's own
        // wall-clock fell into neither field. It preceded `setup_secs` and it
        // preceded the drain `start`, which means the two recorded fields could
        // not be added back up to the interval they describe, and a backend
        // whose per-worker registration is slow reported that cost nowhere.
        let workers: u16 = 2;
        // A one-second rung rather than a live-published corpus: the offered-load
        // flows measure by method, and a drain this small would be consumed
        // before the barrier could pass.
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: workers,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeBatch,
            payload_bytes: 64,
            batch_options: Some(BatchOptions::default()),
            load: Some(rung),
            drain: None,
        };

        let batch: BatchConsumeFn<shove::InMemory> =
            Box::new(move |client, handler, _opts, stop| {
                // Before the future is even constructed, so this is time spent
                // inside the driver's spawn loop and not inside the spawned task.
                std::thread::sleep(PER_WORKER_SPAWN);
                Box::pin(async move {
                    InMemoryConsumer::new(client)
                        .run::<StressTestTopic, _>(
                            OneMessageBatches(handler),
                            (),
                            ConsumerOptions::new().with_shutdown(stop),
                        )
                        .await
                        .map_err(|e| format!("run: {e}"))
                })
            });

        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        let metrics = run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .expect("batch scenario");

        let spawn_loop = PER_WORKER_SPAWN.as_secs_f64() * workers as f64;
        let setup = metrics
            .setup_secs
            .expect("the barrier must record what it excluded");
        assert!(
            setup >= spawn_loop,
            "setup_secs {setup} does not cover the {spawn_loop}s the driver spent \
             spawning {workers} workers"
        );
        // And the spawn loop stayed out of the window, which is the half that
        // was already right: the window is the rung's second, not the second
        // plus the loop.
        assert!(
            metrics.duration_secs < rung.window_secs as f64 + PER_WORKER_SPAWN.as_secs_f64(),
            "duration_secs {} contains worker startup",
            metrics.duration_secs
        );
    }

    #[tokio::test]
    async fn the_supervisor_flows_setup_window_covers_its_spawn_loop() {
        // The same defect in the other flow the issue names, and the reason
        // both are pinned: the two flows are compared against each other, so a
        // cost one of them drops and the other keeps would show up as a
        // difference between backends' throughput. `make_opts` is called once
        // per replica inside the registration loop, which makes it the hook a
        // test can hang a measurable per-worker cost on.
        let replicas: u16 = 2;
        // A one-second rung rather than a live-published corpus: the offered-load
        // flows measure by method, and a drain this small would be consumed
        // before the barrier could pass.
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: replicas,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeParallel,
            payload_bytes: 64,
            batch_options: None,
            load: Some(rung),
            drain: None,
        };

        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        let cancel = CancellationToken::new();
        let make_opts = |prefetch: u16, concurrent: bool| {
            std::thread::sleep(PER_WORKER_SPAWN);
            default_consumer_options::<shove::InMemory>(prefetch, concurrent)
        };
        let metrics = run_scenario_supervisor(&hcfg, &scenario, &cancel, &make_opts, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .expect("supervisor scenario");

        let spawn_loop = PER_WORKER_SPAWN.as_secs_f64() * replicas as f64;
        let setup = metrics
            .setup_secs
            .expect("the barrier must record what it excluded");
        assert!(
            setup >= spawn_loop,
            "setup_secs {setup} does not cover the {spawn_loop}s the driver spent \
             registering {replicas} supervisors"
        );
        assert!(
            metrics.duration_secs < rung.window_secs as f64 + PER_WORKER_SPAWN.as_secs_f64(),
            "duration_secs {} contains worker startup",
            metrics.duration_secs
        );
    }

    #[tokio::test]
    async fn the_supervisor_flow_declares_a_topology_sized_for_its_workers() {
        // `consume_parallel` runs N independent supervisors against one shared
        // group, so it needs at least N partitions — exactly like the batch
        // flow, which had this hook and this flow did not. On Kafka the generic
        // declare takes the default 8, so a 16-consumer scenario left 8 members
        // assigned no partition: they polled, received nothing, and the row
        // counted them anyway. The readiness barrier is what surfaced it —
        // it refused to open a window with half the group unassigned — and this
        // pins the fix so the hook cannot quietly go back to batch-only.
        let asked_for = Arc::new(AtomicU64::new(0));
        let seen = asked_for.clone();
        let consume_topology: ConsumeTopologyFn<shove::InMemory> =
            Box::new(move |client, consumers| {
                let seen = seen.clone();
                Box::pin(async move {
                    seen.store(consumers as u64, Ordering::Relaxed);
                    Broker::<shove::InMemory>::from_client(client)
                        .topology()
                        .declare::<StressTestTopic>()
                        .await
                        .map_err(|e| format!("declare: {e}"))
                })
            });

        // A one-second rung rather than a live-published corpus: the offered-load
        // flows measure by method, and a drain this small would be consumed
        // before the barrier could pass.
        let rung = LoadRung {
            rate_msg_per_sec: 200,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: 3,
            handler: HandlerProfile::Zero,
            concurrent: false,
            prefetch: None,
            flow: Flow::ConsumeParallel,
            payload_bytes: 64,
            batch_options: None,
            load: Some(rung),
            drain: None,
        };
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory")
            .with_consume_topology(consume_topology);
        let cancel = CancellationToken::new();
        run_scenario_supervisor(
            &hcfg,
            &scenario,
            &cancel,
            &default_consumer_options::<shove::InMemory>,
            &|| async {
                <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                    .await
                    .expect("connect InMemory")
            },
        )
        .await
        .expect("supervisor scenario");

        assert_eq!(
            asked_for.load(Ordering::Relaxed),
            scenario.consumers as u64,
            "the sized declare was skipped, or sized for the wrong worker count"
        );
    }

    #[tokio::test]
    async fn dlq_drain_latency_is_measured_from_drain_start_not_a_foreign_epoch() {
        // DLQ'd messages carry `published_at_ns` stamped against the fill
        // phase's epoch. The drain handler's clock shares no base with it, so
        // subtracting produced saturated-to-zero (or garbage) latencies. With
        // `epoch_relative`, latency is elapsed-since-drain-start and a real
        // duration must be visible.
        let epoch = Instant::now();
        let recorder = Arc::new(LatencyRecorder::new());
        let processed = Arc::new(AtomicU64::new(0));
        let handler = StressTestHandler::new(
            epoch,
            processed.clone(),
            recorder.clone(),
            HandlerProfile::Zero,
        )
        .epoch_relative();

        std::thread::sleep(Duration::from_millis(5));
        let msg = StressTestMsg {
            id: 1,
            // A fill-epoch-relative stamp far in this clock's future — the
            // old subtraction saturated it to zero.
            published_at_ns: u64::MAX / 2,
            payload: payload_of(64),
        };
        let meta = DeadMessageMetadata::builder(MessageMetadata::builder().build()).build();
        <StressTestHandler as MessageHandler<StressTestTopic>>::handle_dead(
            &handler,
            msg,
            meta,
            &(),
        )
        .await;

        assert_eq!(processed.load(Ordering::Relaxed), 1);
        let p = recorder.compute_percentiles().await;
        assert!(
            p.e2e_p50 >= 4.0,
            "drain latency must be elapsed-since-drain-start, got {}ms",
            p.e2e_p50
        );
    }

    #[test]
    fn dlq_drain_scenarios_are_pinned_to_one_consumer() {
        // The drain is a single loop whatever the sweep says. Sizing its
        // corpus by the swept count made moderate/heavy/32c need ≥ 1,600 s
        // of handler time against the 600 s deadline ceiling — a scenario
        // that could only ever time out.
        let scenarios = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "heavy",
            "--flow",
            "dlq-drain",
            "--consumers",
            "1,8,32",
        ]));
        assert_eq!(scenarios.len(), 1);
        assert_eq!(scenarios[0].consumers, 1);
        assert_eq!(scenarios[0].messages, 50);
    }

    #[test]
    fn broadcast_publishes_a_constant_per_subscriber_corpus() {
        // Every subscriber processes the whole published stream, so the
        // published corpus is already the per-worker workload; scaling it by
        // the fan-out width made heavy scenarios arithmetically impossible.
        let mk = |c: &str| {
            build_scenarios_cg(&cli_args(&[
                "--tier",
                "moderate",
                "--handler",
                "heavy",
                "--flow",
                "broadcast",
                "--consumers",
                c,
            ]))[0]
        };
        assert_eq!(mk("1").messages, mk("32").messages);
        let s = mk("32");
        assert_eq!(s.messages, 50);
        assert_eq!(s.expected_processed(), 50 * 32);
    }

    // ── Unsupported flows are filtered out, not failed ──

    fn all_flow_scenarios() -> Vec<Scenario> {
        build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "all",
            "--consumers",
            "1",
        ]))
    }

    #[test]
    fn an_unsupported_flow_is_dropped_before_it_can_become_a_failure_row() {
        // A `failures[]` row means "we tried and it broke". A capability hole
        // must never produce one, or a chart reader sees a broken benchmark
        // where there is simply no such primitive.
        let hcfg = HarnessConfig::<shove::InMemory>::new("redis");
        let kept = filter_scenarios(&hcfg, all_flow_scenarios());
        assert!(
            !kept.iter().any(|s| s.flow == Flow::ConsumeBatch),
            "consume_batch survived the filter on a backend with no batch closure"
        );
    }

    #[test]
    fn kafka_keeps_consume_batch_once_a_closure_is_supplied() {
        let hcfg =
            HarnessConfig::<shove::InMemory>::new("kafka").with_batch_consume(dummy_batch_fn());
        let kept = filter_scenarios(&hcfg, all_flow_scenarios());
        assert!(kept.iter().any(|s| s.flow == Flow::ConsumeBatch));
    }

    #[test]
    fn supervisor_path_drops_the_two_capability_holes() {
        let hcfg = sqs_like();
        let kept = filter_scenarios(&hcfg, all_flow_scenarios());
        for hole in [Flow::ConsumerGroup, Flow::Broadcast] {
            assert!(!kept.iter().any(|s| s.flow == hole), "{hole} survived");
        }
        assert!(kept.iter().any(|s| s.flow == Flow::Supervisor));
        assert!(!kept.iter().any(|s| s.flow == Flow::ConsumeParallel));
        assert!(kept.iter().any(|s| s.flow == Flow::ConsumeFifo));
    }

    #[test]
    fn a_nats_core_shaped_backend_runs_its_supported_flows_as_consume_parallel() {
        // Rungs, because this backend's consume flows run no drain.
        let cli = cli_args(&["--flow", "all", "--consumers", "1", "--load-rates", "1000"]);
        let hcfg = nats_core_like();
        let kept = filter_scenarios(
            &hcfg,
            build_scenarios(&cli, hcfg.parallel_flow, SEQ_SHARDS, None),
        );
        for hole in [Flow::ConsumerGroup, Flow::ConsumeFifo, Flow::DlqDrain] {
            assert!(!kept.iter().any(|s| s.flow == hole), "{hole} survived");
        }
        for run in [Flow::ConsumeParallel, Flow::ConsumeBatch, Flow::Broadcast] {
            assert!(kept.iter().any(|s| s.flow == run), "{run} was dropped");
        }
        assert!(!kept.iter().any(|s| s.flow == Flow::Supervisor));
    }

    #[test]
    fn a_drainless_backend_keeps_its_rungs_and_drops_every_drain_row() {
        let cli = cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-parallel,consume-batch,publish-single",
            "--consumers",
            "1,2",
            "--load-rates",
            "1000,5000",
        ]);
        let hcfg = nats_core_like();
        let scenarios = select_scenarios(&cli, &hcfg, hcfg.parallel_flow).expect("must run");
        assert!(
            scenarios.iter().all(|s| s.drain.is_none()),
            "a drain survived"
        );
        // Two rungs per (flow, consumers) cell for the two ladder flows, and
        // the publish flow untouched.
        let rungs = scenarios.iter().filter(|s| s.load.is_some()).count();
        assert_eq!(rungs, 2 * 2 * 2, "{scenarios:?}");
        assert!(scenarios.iter().any(|s| s.flow == Flow::PublishSingle));

        // The same selection on a backend that drains keeps one drain per cell.
        let draining =
            HarnessConfig::<shove::InMemory>::new("redis").with_batch_consume(dummy_batch_fn());
        let drains = select_scenarios(&cli, &draining, Flow::ConsumerGroup)
            .expect("must run")
            .iter()
            .filter(|s| s.drain.is_some())
            .count();
        assert_eq!(drains, 2 * 2);
    }

    #[test]
    fn a_drainless_backend_refuses_a_consume_flow_without_a_ladder() {
        let hcfg = nats_core_like();
        let err = select_scenarios(
            &cli_args(&["--flow", "consume-parallel"]),
            &hcfg,
            hcfg.parallel_flow,
        )
        .expect_err("nothing would run");
        assert!(
            err.contains("--load-rates") && err.contains("consume-parallel"),
            "{err}"
        );

        // A selection with no ladder flow has nothing to lose.
        assert!(
            select_scenarios(
                &cli_args(&["--flow", "publish-single,broadcast"]),
                &hcfg,
                hcfg.parallel_flow
            )
            .is_ok()
        );
    }

    #[test]
    fn the_pinned_drain_flags_are_inert_on_a_drainless_backend_and_named_as_such() {
        let cli = cli_args(&[
            "--flow",
            "consume-parallel",
            "--load-rates",
            "1000",
            "--drain-messages",
            "6000000",
            "--drain-max-bytes",
            "3221225472",
        ]);
        let note = inert_drain_flags_note(&cli, &nats_core_like()).expect("a note");
        assert!(
            note.contains("--drain-messages") && note.contains("--drain-max-bytes"),
            "{note}"
        );
        assert_eq!(inert_drain_flags_note(&cli, &sqs_like()), None);
        let hcfg = nats_core_like();
        assert!(select_scenarios(&cli, &hcfg, hcfg.parallel_flow).is_ok());
    }

    #[test]
    fn group_path_runs_consume_parallel_and_drops_the_sqs_spelling() {
        let hcfg = HarnessConfig::<shove::InMemory>::new("redis");
        let kept = filter_scenarios(&hcfg, all_flow_scenarios());
        assert!(kept.iter().any(|s| s.flow == Flow::ConsumeParallel));
        assert!(!kept.iter().any(|s| s.flow == Flow::Supervisor));
    }

    #[test]
    fn every_dropped_flow_states_a_reason() {
        let hcfg = HarnessConfig::<shove::InMemory>::new("redis");
        for flow in Flow::ALL {
            if let Some(reason) = skip_reason(&hcfg, flow) {
                assert!(
                    reason.len() > 20,
                    "{flow} was dropped with a non-reason: {reason:?}"
                );
            }
        }
    }

    #[test]
    fn no_kept_flow_is_also_listed_as_unsupported() {
        for hcfg in [
            HarnessConfig::<shove::InMemory>::new("b"),
            sqs_like(),
            nats_core_like(),
        ] {
            let unsupported = unsupported_flows(&hcfg);
            let kept = filter_scenarios(&hcfg, all_flow_scenarios());
            for s in &kept {
                assert!(
                    !unsupported.iter().any(|u| u.flow == s.flow.as_str()),
                    "{} is both run and declared unsupported",
                    s.flow
                );
            }
        }
    }

    // ── Provenance ──

    #[test]
    fn shove_version_comes_from_cargo_not_a_constant() {
        assert_eq!(env!("CARGO_PKG_VERSION"), shove_version_for_test());
    }

    fn shove_version_for_test() -> String {
        env!("CARGO_PKG_VERSION").to_string()
    }

    #[test]
    fn generated_at_is_utc_rfc_3339() {
        let ts = generated_at();
        let parsed = chrono::DateTime::parse_from_rfc3339(&ts);
        assert!(parsed.is_ok(), "not RFC 3339: {ts}");
        assert!(ts.ends_with('Z'), "not UTC: {ts}");
    }

    #[test]
    fn detected_hardware_is_populated_from_the_host() {
        let hw = detect_hardware();
        assert!(!hw.label.is_empty());
        assert!(!hw.os.is_empty());
        // available_parallelism is a guaranteed fallback on both supported
        // platforms, so a zero here means detection silently failed.
        assert!(hw.physical_cores > 0, "physical_cores not detected");
        // A bare integer is a core index, never a CPU model. See
        // `cpu_model_never_reports_a_core_index` for how that happened.
        assert!(
            hw.cpu.parse::<u64>().is_err(),
            "cpu reported as a bare number: {}",
            hw.cpu
        );
    }

    #[test]
    fn cpu_model_never_reports_a_core_index() {
        // An aarch64 /proc/cpuinfo carries no `model name`, and its per-core
        // `processor : 0` index line matched the `Processor` key
        // case-insensitively — so a real run published `"cpu": "0"` as the
        // hardware provenance. A model string is never a bare integer.
        let aarch64 = "processor\t: 0\nBogoMIPS\t: 50.00\nCPU part\t: 0xd0c\n";
        assert_eq!(cpu_model(aarch64), None);

        // The legitimate old-ARM spelling still has to survive the guard.
        let armv7 = "Processor\t: ARMv7 Processor rev 3 (v7l)\nprocessor\t: 0\n";
        assert_eq!(
            cpu_model(armv7).as_deref(),
            Some("ARMv7 Processor rev 3 (v7l)")
        );

        let x86 = "processor\t: 0\nmodel name\t: AMD EPYC 7R13\n";
        assert_eq!(cpu_model(x86).as_deref(), Some("AMD EPYC 7R13"));
    }

    #[test]
    fn field_keys_are_a_preference_list_not_a_file_order_scan() {
        // `/proc/cpuinfo` names the fallback spelling on line 1 and the
        // preferred one further down, so a file-order scan returns whichever
        // the caller ranked *last*.
        let content = "Hardware\t: Generic ARM\nmodel name\t: AMD EPYC 7R13\n";
        assert_eq!(
            first_field(content, &["model name", "Hardware"]).as_deref(),
            Some("AMD EPYC 7R13")
        );
    }

    // ── Results document ──

    fn sample_run(backend: &str) -> BackendRun {
        BackendRun {
            backend: backend.to_string(),
            broker: BrokerInfo {
                name: backend.to_string(),
                version: "1.2.3".to_string(),
                deployment: "native single-node".to_string(),
            },
            representative: backend != "sqs",
            results: vec![ScenarioResult {
                flow: Flow::ConsumerGroup.as_str().to_string(),
                mode: Mode::Parallel.as_str().to_string(),
                payload_bytes: 1024,
                tier: "moderate".to_string(),
                messages: 100,
                consumers: 1,
                handler: HandlerProfile::Zero.to_string(),
                handler_cost: HandlerCost::Framework.as_str().to_string(),
                max_batch_size: None,
                max_batch_age_ms: None,
                throughput_msg_per_sec: drain_account(100).window_completions() as f64
                    / drain_bound().duration_secs,
                dispatch_p50_ms: 0.0,
                dispatch_p95_ms: 0.0,
                dispatch_p99_ms: 0.0,
                e2e_p50_ms: 0.0,
                e2e_p95_ms: 0.0,
                e2e_p99_ms: 0.0,
                scaling_efficiency: Some(1.0),
                peak_rss_mb: 0.0,
                cpu_pct: 0.0,
                duration_secs: drain_bound().duration_secs,
                setup_secs: drain_bound().setup_secs,
                load: None,
                method: Some(Method::Drain.as_str().to_string()),
                drain: Some(drain_account(100)),
                comparability: None,
            }],
            failures: vec![],
            unsupported: vec![Unsupported {
                flow: Flow::ConsumeBatch.as_str().to_string(),
                reason: "the stress harness only wires run_batch for Kafka".to_string(),
            }],
            withheld: vec![],
        }
    }

    fn temp_path(name: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("shove-bench-{name}-{}.json", std::process::id()));
        p
    }

    #[test]
    fn results_file_merges_by_backend_and_preserves_the_others() {
        let path = temp_path("merge");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("redis"), None).expect("first write");
        merge_results_file(&p, sample_run("nats"), None).expect("second write");
        // Re-writing redis must replace, not duplicate.
        merge_results_file(&p, sample_run("redis"), None).expect("third write");

        let doc: BenchResults =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("parse");
        let backends: Vec<&str> = doc.runs.iter().map(|r| r.backend.as_str()).collect();
        assert_eq!(backends, vec!["nats", "redis"]);
        assert_eq!(doc.schema_version, RESULTS_SCHEMA_VERSION);
        assert_eq!(doc.shove_version, env!("CARGO_PKG_VERSION"));
        assert!(!doc.rust_version.is_empty());

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_comparability_marker_is_checked_preserved_and_never_inherited() {
        // The one field no measurement writes. What makes a hand-added claim
        // safe in a generated document is *where* it sits, plus two
        // properties of the field itself; each is load-bearing on its own.

        // 1. A marker on a published row is refused outright. This is the
        //    correction: an optional field on a `results[]` row is ignored by
        //    every reader that does not know it — neither this struct nor
        //    chartgen's denies unknown fields — so such a row publishes the
        //    number the marker was added to withhold.
        let mut marked = sample_run("redis");
        marked.results[0].comparability = Some(COMPARABILITY_HOST_CLOCK_FLOOR.to_string());
        let err = validate_run(&marked).unwrap_err();
        assert!(err.contains("withheld[]"), "{err}");

        // 2. Moved to `withheld[]`, the same cell is valid — and the closed
        //    set still binds there, because an unrecognised marker reads as
        //    no marker everywhere downstream.
        let mut marked = sample_run("redis");
        let mut cell = marked.results.remove(0);
        cell.comparability = Some("clocked_down".to_string());
        marked.withheld = vec![cell];
        let err = validate_run(&marked).unwrap_err();
        assert!(err.contains("clocked_down"), "{err}");
        assert!(err.contains(COMPARABILITY_HOST_CLOCK_FLOOR), "{err}");

        marked.withheld[0].comparability = Some(COMPARABILITY_HOST_CLOCK_FLOOR.to_string());
        validate_run(&marked).expect("the closed set's own value is a valid withheld cell");

        // 3. A withheld cell without a cause withholds without saying why.
        let mut causeless = marked.clone();
        causeless.withheld[0].comparability = None;
        let err = validate_run(&causeless).unwrap_err();
        assert!(err.contains("without a comparability marker"), "{err}");

        // 4. Published and withheld at once is a contradiction: the
        //    `results[]` copy charts, so the document would publish exactly
        //    the number the withheld copy disclaims.
        let mut both = marked.clone();
        // Built before the push rather than indexed after it: `v[v.len()-1]`
        // borrows `v` mutably and immutably at once (E0502).
        let mut republished = both.withheld[0].clone();
        republished.comparability = None;
        both.results.push(republished);
        let err = validate_run(&both).unwrap_err();
        assert!(err.contains("both publishes and withholds"), "{err}");

        // 5. Withholding a row withholds what was derived from it. Moving the
        //    one-consumer row out of `results[]` is only half the job: every
        //    surviving row of that family carries `scaling_efficiency`, which
        //    is its throughput over exactly the row that left — so a published
        //    quotient hands the disclaimed number back in derived form.
        let mut derived = marked.clone();
        let mut two_consumers = derived.withheld[0].clone();
        two_consumers.comparability = None;
        // Throughput left alone: the drain account derives it, and a row
        // that disagrees with its own account is refused a rule earlier.
        two_consumers.consumers = 2;
        two_consumers.scaling_efficiency = Some(2.0);
        derived.results.push(two_consumers);
        let err = validate_run(&derived).unwrap_err();
        assert!(err.contains("one-consumer baseline is withheld"), "{err}");

        //    Nulled, the same document is valid.
        let last = derived.results.len() - 1;
        derived.results[last].scaling_efficiency = None;
        validate_run(&derived).expect("a nulled quotient over a withheld baseline is valid");

        //    And the converse, so neither mistake is silent: a null where the
        //    baseline *is* published claims a withholding the document never
        //    declared.
        let mut stray = sample_run("redis");
        stray.results[0].scaling_efficiency = None;
        let err = validate_run(&stray).unwrap_err();
        assert!(err.contains("nothing withholds this one"), "{err}");

        let path = temp_path("comparability");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();
        let read_marker = |backend: &str| -> Option<String> {
            let doc: BenchResults =
                serde_json::from_str(&std::fs::read_to_string(&path).expect("read"))
                    .expect("parse");
            doc.runs
                .iter()
                .find(|r| r.backend == backend)
                .expect("run preserved")
                .withheld
                .first()
                .and_then(|w| w.comparability.clone())
        };

        merge_results_file(&p, marked, None).expect("write the marked run");
        // Preserved through another backend's leg: a refresh of one backend
        // rewrites the whole file, and dropping a withheld cell there would
        // silently re-publish nothing — but it would lose the record of a
        // measurement the document deliberately does not chart.
        merge_results_file(&p, sample_run("nats"), None).expect("merge another backend");
        assert_eq!(
            read_marker("redis").as_deref(),
            Some(COMPARABILITY_HOST_CLOCK_FLOOR)
        );
        assert_eq!(read_marker("nats"), None, "no run writes the marker");

        // Not inherited by a re-measure of the marked backend: the marker is
        // a claim about one number, so a new number earns it again.
        merge_results_file(&p, sample_run("redis"), None).expect("re-measure the marked backend");
        assert_eq!(
            read_marker("redis"),
            None,
            "a re-measured row inherited a marker it never earned"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn merging_into_a_future_schema_version_refuses_instead_of_downgrading() {
        let path = temp_path("schema-version");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("redis"), None).expect("first write");
        // Six backend binaries accumulate into one file. A newer one bumping
        // the version must not have its rows silently rewritten with this
        // binary's header by an older binary that ran afterwards.
        let next = RESULTS_SCHEMA_VERSION + 1;
        let bumped = std::fs::read_to_string(&path).expect("read").replace(
            &format!("\"schema_version\": {RESULTS_SCHEMA_VERSION}"),
            &format!("\"schema_version\": {next}"),
        );
        assert!(
            bumped.contains(&format!("\"schema_version\": {next}")),
            "fixture did not take"
        );
        std::fs::write(&path, &bumped).expect("write bumped");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        assert!(err.contains(&format!("v{next}")), "{err}");

        // The refusal must leave the file untouched, not half-written.
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), bumped);

        let _ = std::fs::remove_file(&path);
    }

    /// A one-row Kafka run carrying `flow` × `handler` as `push_metrics` would
    /// write it. Kafka is the backend that measures `consume_batch`, so it
    /// cannot also carry the capability hole [`sample_run`] defaults to.
    fn batch_run(flow: Flow, handler: HandlerProfile) -> BackendRun {
        let mut run = sample_run("kafka");
        run.unsupported.clear();
        run.results.clear();
        let scenario = scenario_for(flow, handler);
        // A window that supports a framework claim, so a row's marker here is
        // decided by its flow and handler rather than by a too-short drain —
        // that gate has its own tests.
        let metrics = metrics_for(
            &scenario,
            drain_bound().duration_secs,
            recordable_setup(flow),
        );
        push_metrics(&mut run.results, &scenario, metrics);
        run
    }

    /// The `setup_secs` each flow's driver actually emits: the barrier flows a
    /// measured interval, the publish flows zero, the rest `None`.
    fn recordable_setup(flow: Flow) -> Option<f64> {
        if flow.holds_readiness_barrier() {
            drain_bound().setup_secs
        } else if matches!(flow, Flow::PublishSingle | Flow::PublishBatch) {
            Some(0.0)
        } else {
            None
        }
    }

    #[test]
    fn a_setup_interval_its_flow_could_not_have_recorded_is_refused() {
        // `setup_secs` is checked on its own, not only through the marker it
        // feeds: a barrier flow must carry a finite, non-negative interval, the
        // publish flows carry zero, and the flows that hold no barrier carry
        // `None`. A `setup_bound` marker is honest about the number but must
        // not launder a field the flow's driver cannot have written.
        //
        // `dlq_drain` with a negative interval is the shape that flow gained
        // when it gained a barrier: a missing window is now as unproducible
        // for it as a fabricated one used to be. `consume_fifo` runs the
        // other way — it holds no barrier, so any recorded interval is the
        // fabricated one.
        let cases: [(Flow, Option<f64>); 7] = [
            (Flow::ConsumeBatch, None),
            (Flow::ConsumeParallel, Some(-0.5)),
            (Flow::ConsumerGroup, Some(f64::NAN)),
            (Flow::Broadcast, Some(f64::INFINITY)),
            (Flow::ConsumeFifo, Some(0.0)),
            (Flow::DlqDrain, Some(-1.0)),
            (Flow::PublishBatch, Some(1.5)),
        ];
        for (flow, setup_secs) in cases {
            let mut run = batch_run(flow, HandlerProfile::Zero);
            run.results[0].setup_secs = setup_secs;
            run.results[0].handler_cost = HandlerCost::of(
                flow,
                HandlerProfile::Zero,
                WindowSplit {
                    setup_secs,
                    duration_secs: run.results[0].duration_secs,
                },
            )
            .as_str()
            .to_string();
            let err = validate_run(&run)
                .expect_err(&format!("{flow} / setup {setup_secs:?} must be refused"));
            assert!(err.contains("setup_secs"), "{flow}: {err}");
        }
        // And every flow's own recordable value passes.
        for flow in Flow::ALL {
            let run = batch_run(flow, HandlerProfile::Zero);
            validate_run(&run).unwrap_or_else(|e| panic!("{flow}: recordable setup refused: {e}"));
        }
    }

    #[test]
    fn a_framework_claim_its_own_recorded_window_cannot_support_is_refused() {
        // The re-derivation is what makes the marker verifiable rather than
        // merely present, and it now has to consult the window — otherwise a
        // row can record a 0.05 s drain behind an unseparated setup and still
        // be certified as "shove's own cost", which is precisely the state
        // CAF-667's published rows were in.
        // A missing, negative or NaN `setup_secs` is refused as a field in its
        // own right, before any marker is compared — see
        // `a_setup_interval_its_flow_could_not_have_recorded_is_refused`. What
        // is left for the marker check is a well-formed window too short to
        // hold a rate.
        let mut run = batch_run(Flow::ConsumeBatch, HandlerProfile::Zero);
        run.results[0].setup_secs = Some(6.2);
        run.results[0].duration_secs = 0.05;
        // The drain account is re-derived against the window too; keep it
        // consistent so the only claim under test is the marker.
        run.results[0].throughput_msg_per_sec =
            drain_account(100).window_completions() as f64 / 0.05;
        // What the row would have been stamped, pre-fix.
        run.results[0].handler_cost = HandlerCost::Framework.as_str().to_string();

        let err = validate_run(&run).expect_err("a 0.05 s drain is not a rate");
        assert!(err.contains("handler_cost"), "{err}");
        assert!(err.contains("setup_bound"), "{err}");

        // And the honest marker for the same row passes, so the refusal is
        // about the claim and not about the row's shape.
        run.results[0].handler_cost = HandlerCost::SetupBound.as_str().to_string();
        validate_run(&run).unwrap_or_else(|e| panic!("honest marker refused: {e}"));
    }

    #[test]
    fn a_null_setup_window_on_the_late_barrier_flow_is_refused() {
        // The v6 shape of a `dlq_drain` row, which is what the pre-barrier
        // driver wrote: `setup_secs: null` over an unseparated window. Its
        // driver now holds a barrier and records the interval, so `null` is a
        // value no run of it produces any more — and a document mixing the
        // two shapes would put an unseparated window and a drain on one axis
        // under the same flow. `setup_bound` does not launder it: the marker
        // is honest about the *number*, and the refusal is about the field.
        //
        // This refusal is precisely why `RESULTS_SCHEMA_VERSION` had to move.
        // A v6 document reaches the version check in `merge_results_file`
        // first and is refused there with the "move it aside" message,
        // instead of arriving here as five backends' worth of invalid
        // preserved runs.
        for cost in [HandlerCost::SetupBound, HandlerCost::Framework] {
            let mut run = batch_run(Flow::DlqDrain, HandlerProfile::Zero);
            run.results[0].setup_secs = None;
            run.results[0].duration_secs = 2.0;
            run.results[0].handler_cost = cost.as_str().to_string();
            let err = validate_run(&run).expect_err(&format!(
                "dlq_drain/{}: a null setup window must be refused",
                cost.as_str()
            ));
            assert!(err.contains("setup_secs"), "{err}");
        }

        // And the row the barrier-holding driver really writes passes.
        let mut run = batch_run(Flow::DlqDrain, HandlerProfile::Zero);
        run.results[0].setup_secs = Some(3.2);
        run.results[0].duration_secs = 2.0;
        run.results[0].handler_cost = HandlerCost::Framework.as_str().to_string();
        validate_run(&run).unwrap_or_else(|e| panic!("honest row refused: {e}"));
    }

    #[test]
    fn a_deviation_from_the_declared_field_contract_is_declared_in_the_document() {
        // `schema_version` on a results document is a producer interlock —
        // `merge_results_file` refuses anything but this binary's, which is
        // what keeps runs measured under one contract out of runs measured
        // under another. That makes it unavailable as a *description*: a
        // document that departs from its version's field contract, because a
        // cell was withheld by hand after the run, cannot say so by moving the
        // version without releasing the interlock. `document_contract` is the
        // separate, independently versioned declaration that carries it, and
        // this pins that it is derived from the rows rather than trusted, in
        // both directions.

        // The document that deviates: a withheld one-consumer baseline, and
        // the family's surviving row nulling the quotient over it.
        let mut deviating = sample_run("redis");
        let mut baseline = deviating.results.remove(0);
        baseline.comparability = Some(COMPARABILITY_HOST_CLOCK_FLOOR.to_string());
        let mut two_consumers = baseline.clone();
        two_consumers.comparability = None;
        two_consumers.consumers = 2;
        two_consumers.scaling_efficiency = None;
        deviating.results.push(two_consumers);
        deviating.withheld = vec![baseline];
        validate_run(&deviating).expect("a nulled quotient over a withheld baseline is valid");

        assert_eq!(
            schema_deviations_of(std::slice::from_ref(&deviating)),
            vec![DEVIATION_NULLABLE_SCALING_EFFICIENCY],
            "a nulled derivation is the deviation the declaration names"
        );
        assert!(
            schema_deviations_of(std::slice::from_ref(&sample_run("redis"))).is_empty(),
            "a run that nulls nothing must not declare a deviation — a stale key describes a \
             document that no longer exists"
        );

        // The harness writes the declaration it derives, so a document can
        // never acquire the deviation without acquiring the statement of it.
        let path = temp_path("document-contract");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();
        merge_results_file(&p, deviating, None).expect("write the deviating run");
        let raw = std::fs::read_to_string(&path).expect("read back");
        let doc: BenchResults = serde_json::from_str(&raw).expect("parse");
        let contract = doc
            .document_contract
            .as_ref()
            .expect("the harness wrote a nulled derivation without declaring a contract");
        assert_eq!(
            (contract.version, contract.deviations.as_slice()),
            (
                1,
                [DEVIATION_NULLABLE_SCALING_EFFICIENCY.to_string()].as_slice()
            ),
            "the declared contract is not the one DOCUMENT_CONTRACTS names for these rows"
        );
        // Beside the version it qualifies, not appended after the rows: a
        // reader that refuses the file at the first null must find the reason
        // in what it already parsed.
        assert!(
            raw.find("\"document_contract\"") < raw.find("\"generated_at\""),
            "the declaration must sit in the provenance head: {}",
            &raw[..raw.len().min(200)]
        );

        // Stripped, the same file is refused on the way in — and refused for
        // *that*, not for its version. The check runs before the version gate
        // on purpose: a document whose declared version does not describe it
        // is exactly the document the declaration exists for, so a check
        // reached only once the version matches would never see one.
        let stripped = format!(
            "{}{}",
            &raw[..raw
                .find("\"document_contract\"")
                .expect("declared in the head")],
            &raw[raw.find("\"generated_at\"").expect("provenance follows it")..]
        );
        assert!(
            !stripped.contains("document_contract"),
            "the fixture did not take"
        );
        let stale_version = stripped.replace(
            &format!("\"schema_version\": {RESULTS_SCHEMA_VERSION}"),
            "\"schema_version\": 6",
        );
        assert!(
            stale_version.contains("\"schema_version\": 6"),
            "the fixture did not take"
        );
        for (what, content) in [("current", &stripped), ("stale", &stale_version)] {
            std::fs::write(&path, content).expect("write");
            let err = merge_results_file(&p, sample_run("kafka"), None)
                .expect_err("an undeclared deviation must be refused");
            assert!(
                err.contains("the rows exhibit"),
                "{what}: refused for the wrong reason: {err}"
            );
        }

        // And the two ways the declaration itself can be wrong.
        let misspelt = raw.replace("nullable_scaling_efficiency", "nullable_scaling_efficency");
        std::fs::write(&path, &misspelt).expect("write");
        let err = merge_results_file(&p, sample_run("kafka"), None)
            .expect_err("a misspelt deviation must be refused, not ignored");
        assert!(err.contains("nullable_scaling_efficency"), "{err}");

        let orphaned = raw.replace(
            "\"scaling_efficiency\": null",
            "\"scaling_efficiency\": 2.0",
        );
        assert!(
            orphaned.contains("\"document_contract\"") && !orphaned.contains(": null,\n"),
            "the fixture did not take"
        );
        std::fs::write(&path, &orphaned).expect("write");
        let err = merge_results_file(&p, sample_run("kafka"), None)
            .expect_err("a declaration no row exhibits must be refused");
        assert!(err.contains("no row exhibits it"), "{err}");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_document_contract_this_harness_does_not_know_is_refused_at_the_declaration() {
        // What makes the declaration a *contract* and not a list of names.
        //
        // A reader meeting a file produced under a later contract has to be
        // able to refuse it whole. An unordered set of departure names cannot
        // offer that — it can only surface names the reader happens not to
        // recognise, and a contract that re-types a field it already names
        // surfaces nothing. A version can, and this pins both places the
        // harness raises it: before the sweep, where the cost of finding out
        // late is hours of broker time, and in the merge, which is the
        // authority.
        let path = temp_path("unknown-document-contract");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        let mut deviating = sample_run("redis");
        let mut baseline = deviating.results.remove(0);
        baseline.comparability = Some(COMPARABILITY_HOST_CLOCK_FLOOR.to_string());
        let mut two_consumers = baseline.clone();
        two_consumers.comparability = None;
        two_consumers.consumers = 2;
        two_consumers.scaling_efficiency = None;
        deviating.results.push(two_consumers);
        deviating.withheld = vec![baseline];
        merge_results_file(&p, deviating, None).expect("write the deviating run");
        let raw = std::fs::read_to_string(&path).expect("read back");

        // A contract from the future. Nothing else about the file changes —
        // it still declares this binary's `schema_version`, so the version
        // gate that catches an old document is not what refuses this one.
        let future = raw.replace("\"version\": 1", "\"version\": 2");
        assert!(
            future.contains("\"version\": 2") && !future.contains("\"version\": 1"),
            "the fixture did not take"
        );
        std::fs::write(&path, &future).expect("write");
        assert!(
            !DOCUMENT_CONTRACTS.iter().any(|(v, _)| *v == 2),
            "contract 2 now exists — this test's premise needs revisiting"
        );

        let before_sweep =
            refused_results_file_version(&p).expect("an unknown contract must fast-fail");
        assert!(
            before_sweep.contains("document_contract.version 2"),
            "the fast-fail must name the contract, not the schema version: {before_sweep}"
        );
        let err = merge_results_file(&p, sample_run("kafka"), None)
            .expect_err("an unknown contract must be refused by the merge too");
        assert!(
            err.contains("document_contract.version 2"),
            "the merge must refuse for the contract: {err}"
        );

        // This fixture leaves every field v1-compatible, so it says nothing
        // about *when* the declaration is read;
        // `an_unknown_contract_is_refused_before_its_fields_are_read` carries
        // the re-typing case that does.

        // And the half that keeps the two statements from drifting: a known
        // version whose expansion beside it says something else. Neither half
        // can be taken as the truth, so the document is refused rather than
        // read under whichever one the reader happens to consult.
        let disagreeing = raw.replace(
            &format!("\"{DEVIATION_NULLABLE_SCALING_EFFICIENCY}\"\n    ]"),
            "]",
        );
        assert!(
            disagreeing.contains("\"version\": 1") && disagreeing.contains("\"deviations\": [\n"),
            "the fixture did not take"
        );
        std::fs::write(&path, &disagreeing).expect("write");
        let err = merge_results_file(&p, sample_run("kafka"), None)
            .expect_err("a version and an expansion that disagree must be refused");
        assert!(
            err.contains("document_contract.version 1 names"),
            "the refusal must name the contract the expansion contradicts: {err}"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn an_unknown_contract_is_refused_before_its_fields_are_read() {
        // The case the version exists for, and the only one in which it earns
        // its keep: a later contract that *re-types a field this vocabulary
        // already names*. `nullable_scaling_efficiency` still describes it, so
        // a reader offered only the departure names sees nothing new; the
        // shape on the wire is one this binary cannot parse.
        //
        // A refusal derived from a typed parse of the whole file therefore
        // never reaches such a document — the parse fails first, and the
        // failure is a serde data error naming a field, not a refusal naming
        // the contract. That is not a version gate, it is a version gate that
        // happens to be reachable only for the documents that did not need
        // one. Both raises must come off the declaration alone.
        let path = temp_path("unparseable-future-contract");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        let mut deviating = sample_run("redis");
        let mut baseline = deviating.results.remove(0);
        baseline.comparability = Some(COMPARABILITY_HOST_CLOCK_FLOOR.to_string());
        let mut two_consumers = baseline.clone();
        two_consumers.comparability = None;
        two_consumers.consumers = 2;
        two_consumers.scaling_efficiency = None;
        deviating.results.push(two_consumers);
        deviating.withheld = vec![baseline];
        merge_results_file(&p, deviating, None).expect("write the deviating run");
        let raw = std::fs::read_to_string(&path).expect("read back");

        // Contract 2 as it would really arrive: the version moves *and* the
        // field it re-types moves with it, from `null` to a string.
        let future = raw.replace("\"version\": 1", "\"version\": 2").replace(
            "\"scaling_efficiency\": null",
            "\"scaling_efficiency\": \"withheld\"",
        );
        assert!(
            !DOCUMENT_CONTRACTS.iter().any(|(v, _)| *v == 2),
            "contract 2 now exists — this test's premise needs revisiting"
        );
        assert!(
            future.contains("\"version\": 2")
                && future.contains("\"scaling_efficiency\": \"withheld\""),
            "the fixture did not take"
        );
        assert!(
            serde_json::from_str::<BenchResults>(&future).is_err(),
            "the premise of this test is that the body no longer parses under this binary's \
             field contract — if it does, the fixture is not a re-typing"
        );
        std::fs::write(&path, &future).expect("write");

        // Before the sweep: hours of broker time ride on this, and a `None`
        // here spends them on a merge that was doomed at the declaration.
        let before_sweep = refused_results_file_version(&p)
            .expect("an unknown contract must fast-fail even when the body is unparseable");
        assert!(
            before_sweep.contains("document_contract.version 2"),
            "the fast-fail must name the contract, not the field serde tripped on: {before_sweep}"
        );

        // And in the merge, which is the authority: the refusal is the
        // contract's, not a generic data error that leaves the reader to guess
        // whether the file is corrupt or merely newer.
        let err = merge_results_file(&p, sample_run("kafka"), None)
            .expect_err("an unknown contract must be refused by the merge too");
        assert!(
            err.contains("document_contract.version 2"),
            "the merge must refuse at the declaration, not at the field: {err}"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_deviation_set_names_one_contract_so_the_producer_can_select_it() {
        // What makes a *derived* declaration safe to version.
        //
        // The merge never carries an input document's declaration forward; it
        // re-derives it from the departures the merged rows exhibit, which is
        // what keeps a declaration from outliving the rows it describes. That
        // only holds together if a deviation set picks out one version. Were
        // two versions to name the same set, the producer could not tell them
        // apart: taking the first would keep writing version 1 after a
        // version 2 that redefines that departure landed, and taking the last
        // would re-sign preserved version 1 rows as version 2 without
        // converting them. Both hand an old reader bytes under a contract they
        // do not conform to, which is the one thing the declaration exists to
        // prevent.
        //
        // So the table is one-to-one, and the evolution path for a departure
        // whose meaning or representation changes is a new name — which makes
        // the set that selects it a different set, and is refused twice over
        // by an old reader (at the contract version, and at the name).
        let mut seen: BTreeSet<BTreeSet<&str>> = BTreeSet::new();
        for (version, names) in DOCUMENT_CONTRACTS {
            let set: BTreeSet<&str> = names.iter().copied().collect();
            assert_eq!(
                set.len(),
                names.len(),
                "contract {version} names a deviation twice"
            );
            assert!(
                seen.insert(set),
                "contract {version} names a deviation set an earlier contract already names — \
                 a redefined departure gets a new SCHEMA_DEVIATIONS name, not a second version \
                 over the same vocabulary"
            );
        }

        // And the refusal that says so, rather than a silent tie-break, if one
        // ever does. Exercised against a table of its own: the invariant above
        // is what keeps the real one from reaching it.
        let ambiguous: &[(u32, &[&str])] = &[
            (1, &[DEVIATION_NULLABLE_SCALING_EFFICIENCY]),
            (2, &[DEVIATION_NULLABLE_SCALING_EFFICIENCY]),
        ];
        let exhibited: BTreeSet<&str> = [DEVIATION_NULLABLE_SCALING_EFFICIENCY].into();
        let err = contract_naming(ambiguous, &exhibited)
            .expect_err("two contracts over one vocabulary must be refused, not ordered");
        assert!(
            err.contains("contracts 1 and 2 both name"),
            "the refusal must name both versions: {err}"
        );

        // The unambiguous halves either side of it still resolve: the set the
        // table names, and a set it does not.
        assert_eq!(
            contract_naming(DOCUMENT_CONTRACTS, &exhibited)
                .expect("the real table names this set once")
                .map(|c| c.version),
            Some(1)
        );
        let unnamed: BTreeSet<&str> = ["a_departure_no_contract_names"].into();
        assert!(
            contract_naming(DOCUMENT_CONTRACTS, &unnamed)
                .expect_err("a set no contract names is a gap in the table")
                .contains("no document contract names"),
        );
        assert!(
            contract_naming(DOCUMENT_CONTRACTS, &BTreeSet::new())
                .expect("no deviations")
                .is_none(),
            "a document that deviates from nothing declares no contract"
        );
    }

    #[test]
    fn the_committed_document_is_one_this_producer_would_write() {
        // The committed document is a hand-annotated v7 artifact: the harness
        // wrote every row, and two Redis cells were then moved to `withheld[]`
        // with their six derived scaling values nulled and the departure
        // declared in `document_contract`. A hand edit is only safe if the
        // producer that guards every merge would still take the result, so
        // this holds the real artifact to that producer: its version gates,
        // every run's row rules, and the declaration against the rows.
        //
        // Any of them failing means the next single-backend refresh would be
        // refused at the merge after hours of broker time, or would carry a
        // preserved run that no longer satisfies the contract it is merged
        // under.
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("benches/results/bench-results.json");
        let raw = std::fs::read_to_string(&path).expect("the committed results document reads");
        let doc: BenchResults =
            serde_json::from_str(&raw).expect("the committed document parses as a results file");
        assert_eq!(
            doc.schema_version, RESULTS_SCHEMA_VERSION,
            "the committed document was produced under another schema version"
        );
        assert_eq!(
            refused_results_file_version(&path.to_string_lossy()),
            None,
            "the sweep's fast-fail refuses the committed document"
        );
        assert_eq!(
            doc.runs
                .iter()
                .map(|r| r.backend.as_str())
                .collect::<Vec<_>>(),
            [
                "inmemory",
                "kafka",
                "nats",
                "nats-core",
                "rabbitmq",
                "redis",
                "sqs"
            ],
            "the document publishes all seven backends"
        );
        for run in &doc.runs {
            validate_run(run).unwrap_or_else(|e| {
                panic!(
                    "{}: the harness refuses the committed run: {e}",
                    run.backend
                )
            });
        }
        validate_document_contract(&doc.runs, doc.document_contract.as_ref())
            .expect("the declared document contract matches the rows");
        assert_eq!(
            document_contract_for(&doc.runs)
                .expect("the rows name a known contract")
                .map(|c| c.version),
            doc.document_contract.as_ref().map(|c| c.version),
            "the harness would derive a different declaration from these rows"
        );
    }

    #[test]
    fn a_fifo_row_is_refused_a_setup_window_and_a_framework_marker_together() {
        // `consume_fifo` did not gain a barrier, so its v6 row shape is still
        // the only one it writes: `setup_secs: null` over a window that
        // contains its own corpus publish, marked `setup_bound`. Both halves
        // are guarded, because either one alone would publish the window as a
        // consumer rate.
        let honest = |mut run: BackendRun| {
            run.results[0].setup_secs = None;
            run.results[0].duration_secs = 2.0;
            run.results[0].handler_cost = HandlerCost::SetupBound.as_str().to_string();
            run
        };
        let run = honest(batch_run(Flow::ConsumeFifo, HandlerProfile::Zero));
        validate_run(&run).unwrap_or_else(|e| panic!("the honest fifo row was refused: {e}"));

        // A recorded interval is a claim its driver never makes.
        let mut run = honest(batch_run(Flow::ConsumeFifo, HandlerProfile::Zero));
        run.results[0].setup_secs = Some(3.2);
        let err = validate_run(&run).expect_err("a fifo row carrying a setup window");
        assert!(err.contains("setup_secs"), "{err}");

        // And the marker cannot be talked up on its own either, with or
        // without a setup window under it. That promotion is the one that
        // would actually mislead a reader: a `framework` fifo row reaches
        // chartgen's absolute axis, and its window is publish-plus-drain.
        for setup_secs in [None, Some(3.2)] {
            let mut run = honest(batch_run(Flow::ConsumeFifo, HandlerProfile::Zero));
            run.results[0].setup_secs = setup_secs;
            run.results[0].handler_cost = HandlerCost::Framework.as_str().to_string();
            let err = validate_run(&run)
                .expect_err(&format!("a framework fifo row / setup {setup_secs:?}"));
            assert!(
                err.contains("handler_cost") || err.contains("setup_secs"),
                "{err}"
            );
        }
    }

    #[test]
    fn a_handler_cost_that_contradicts_its_row_is_refused_on_the_way_in() {
        // `handler_cost` is a claim about what the throughput number measures,
        // and it is fully determined by the row's own `flow` and `handler`. A
        // row that claims otherwise is not a shape error serde can catch — it
        // is exactly the mislabelling the field was added to prevent, so it
        // belongs with the other document invariants rather than being taken
        // on trust.
        let mut run = batch_run(Flow::ConsumeBatch, HandlerProfile::Heavy);
        assert_eq!(run.results[0].handler_cost, "handler_amortised");
        run.results[0].handler_cost = HandlerCost::Framework.as_str().to_string();

        let path = temp_path("cost-contradiction");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        let err = merge_results_file(&p, run, None).expect_err("must refuse");
        assert!(err.contains("handler_cost"), "{err}");
        assert!(err.contains("framework"), "{err}");
        assert!(err.contains("handler_amortised"), "{err}");
        assert!(
            !path.exists(),
            "a refused merge must not leave a document behind"
        );
    }

    #[test]
    fn a_missing_or_unknown_handler_cost_is_refused_rather_than_defaulted() {
        // `#[serde(default)]` exists so a v1 document reaches the version
        // check instead of dying on a missing field. It must not become a
        // silent accept of a v2 row with no marker: an empty marker and a
        // typo'd one are both "this row does not say what it measures".
        for bad in ["", "framework_cost", "FRAMEWORK"] {
            let mut run = batch_run(Flow::ConsumerGroup, HandlerProfile::Zero);
            run.results[0].handler_cost = bad.to_string();

            let path = temp_path("cost-unknown");
            let _ = std::fs::remove_file(&path);
            let p = path.to_string_lossy().to_string();

            let err = match merge_results_file(&p, run, None) {
                Ok(()) => panic!("must refuse handler_cost {bad:?}"),
                Err(e) => e,
            };
            assert!(err.contains("handler_cost"), "{bad:?}: {err}");
        }
    }

    #[test]
    fn a_preserved_row_with_a_false_handler_cost_is_not_re_signed() {
        // The merge path is where this bites: six backend binaries accumulate
        // into one file, so a row a stale or buggy producer wrote is read back
        // and re-signed into the merged document. A v2 header is not evidence
        // that the rows under it are honest.
        let path = temp_path("cost-preserved");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(
            &p,
            batch_run(Flow::ConsumeBatch, HandlerProfile::Heavy),
            None,
        )
        .expect("first write");
        let falsified = std::fs::read_to_string(&path).expect("read").replace(
            "\"handler_cost\": \"handler_amortised\"",
            "\"handler_cost\": \"framework\"",
        );
        assert!(falsified.contains("\"framework\""), "fixture did not take");
        std::fs::write(&path, &falsified).expect("write falsified");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        assert!(err.contains("handler_cost"), "{err}");
        assert!(err.contains("refusing to rewrite"), "{err}");
        // The refusal must leave the file untouched, not half-written.
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), falsified);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_preserved_row_that_carries_no_marker_at_all_is_refused_by_the_row() {
        // The other half of the preserved path, and the one the version check
        // cannot reach: the header still says the current version, so nothing
        // upstream objects,
        // and `#[serde(default)]` turns the absent key into an empty marker
        // rather than a parse error. Only the row check stands between that
        // and a re-signed document. Asserted through a real file rather than
        // an in-memory row, because the empty string is produced by
        // deserialization here, not by a caller.
        let path = temp_path("cost-preserved-absent");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(
            &p,
            batch_run(Flow::ConsumeBatch, HandlerProfile::Heavy),
            None,
        )
        .expect("first write");
        let stripped = std::fs::read_to_string(&path)
            .expect("read")
            .replace("\"handler_cost\": \"handler_amortised\",", "");
        assert!(!stripped.contains("handler_cost"), "fixture did not take");
        assert!(
            stripped.contains(&format!("\"schema_version\": {RESULTS_SCHEMA_VERSION}")),
            "the fixture must stay a current-version document"
        );
        std::fs::write(&path, &stripped).expect("write stripped");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        // Refused for the marker it lacks, naming the one its own flow and
        // handler derive — not for its version, which is correct.
        assert!(err.contains("handler_cost"), "{err}");
        assert!(err.contains("handler_amortised"), "{err}");
        assert!(err.contains("refusing to rewrite"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), stripped);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn an_unknown_handler_label_is_refused() {
        // The cost check reads the row's handler back, so an unparseable
        // handler label must be a refusal rather than a check that quietly
        // does not run.
        let mut run = batch_run(Flow::ConsumerGroup, HandlerProfile::Zero);
        run.results[0].handler = "brisk (7ms)".to_string();

        let path = temp_path("handler-unknown");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        let err = merge_results_file(&p, run, None).expect_err("must refuse");
        assert!(err.contains("brisk (7ms)"), "{err}");
    }

    #[test]
    fn every_pair_the_harness_writes_survives_its_own_validation() {
        // The guard above only helps if it agrees with the writer. Every row
        // `push_metrics` can emit must pass, or a real run would refuse to
        // record itself.
        for flow in Flow::ALL {
            for handler in HandlerProfile::ALL {
                let run = batch_run(flow, handler);
                validate_run(&run)
                    .unwrap_or_else(|e| panic!("{} x {handler} must validate: {e}", flow.as_str()));
            }
        }
    }

    #[test]
    fn results_file_carries_representative_false_for_sqs() {
        let path = temp_path("representative");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("sqs"), None).expect("write");
        let doc: BenchResults =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("parse");
        let sqs = doc
            .runs
            .iter()
            .find(|r| r.backend == "sqs")
            .expect("sqs run");
        assert!(!sqs.representative);
        assert!(!sqs.unsupported.is_empty());
        assert!(!sqs.unsupported[0].reason.is_empty());

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn hardware_label_override_reaches_the_document() {
        let path = temp_path("label");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("kafka"), Some("MacBook Pro M4 Max")).expect("write");
        let doc: BenchResults =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("parse");
        assert_eq!(doc.hardware.label, "MacBook Pro M4 Max");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn every_emitted_row_has_the_three_new_dimensions() {
        let path = temp_path("dimensions");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("inmemory"), None).expect("write");
        let raw: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("parse");
        let row = &raw["runs"][0]["results"][0];
        for field in ["flow", "mode", "payload_bytes"] {
            assert!(!row[field].is_null(), "row is missing {field}: {row}");
        }
        let known: Vec<&str> = Flow::ALL.iter().map(|f| f.as_str()).collect();
        assert!(known.contains(&row["flow"].as_str().expect("flow is a string")));
        let bytes = row["payload_bytes"]
            .as_u64()
            .expect("payload_bytes is a number") as usize;
        assert!(PAYLOAD_SIZES.contains(&bytes));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn failed_rows_carry_flow_mode_and_payload_metadata() {
        // Failures are per-scenario records in the versioned document too, so
        // they need the same three dimensions as measured rows.
        let mut failures = Vec::new();
        let scenario = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-fifo",
        ]))[0];
        push_failure(&mut failures, &scenario, "boom".to_string());
        let v = serde_json::to_value(&failures[0]).expect("serialize");
        assert_eq!(v["flow"], "consume_fifo");
        assert_eq!(v["mode"], "fifo");
        assert_eq!(v["payload_bytes"], 64);
        assert_eq!(v["error"], "boom");
    }

    #[test]
    fn merging_from_a_different_environment_refuses_instead_of_relabelling() {
        let path = temp_path("provenance");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("redis"), None).expect("first write");
        // Simulate a document produced by a different toolchain: merging into
        // it would re-attribute the redis run to this host's provenance.
        let tampered = std::fs::read_to_string(&path)
            .expect("read")
            .replace(&rust_version(), "rustc 0.0.0 (someone-elses-box)");
        std::fs::write(&path, &tampered).expect("write tampered");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        assert!(err.contains("different environment"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), tampered);

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_sentinel_never_counts_toward_the_measurement() {
        // Broadcast readiness sentinels run through the same handler as the
        // corpus; with a heavy profile a mid-flight sentinel used to survive
        // the warmup window and inflate the measured counter and
        // percentiles. The sentinel path must bump only the attach flag.
        let epoch = Instant::now();
        let recorder = Arc::new(LatencyRecorder::new());
        let processed = Arc::new(AtomicU64::new(0));
        let attach = Arc::new(AtomicU64::new(0));
        let handler = StressTestHandler::new(
            epoch,
            processed.clone(),
            recorder.clone(),
            HandlerProfile::Heavy,
        )
        .with_attach_counter(attach.clone());

        let sentinel = StressTestMsg {
            id: SENTINEL_ID,
            published_at_ns: 0,
            payload: String::new(),
        };
        let meta = MessageMetadata::builder().build();
        let outcome = <StressTestHandler as MessageHandler<StressBroadcastTopic>>::handle(
            &handler,
            sentinel,
            meta,
            &(),
        )
        .await;
        assert!(matches!(outcome, Outcome::Ack));
        assert_eq!(attach.load(Ordering::Relaxed), 1);
        assert_eq!(processed.load(Ordering::Relaxed), 0);
        let p = recorder.compute_percentiles().await;
        assert_eq!(p.e2e_p50, 0.0, "sentinel must record no latency");
    }

    #[tokio::test]
    async fn the_batch_handler_does_not_count_readiness_sentinels_either() {
        // The batch flow's readiness barrier publishes its sentinels through
        // the same topic as the corpus, so `handle_batch` sees them. Without
        // the same filter `handle` has, every sentinel is counted as a
        // processed message and recorded as a latency sample — which both
        // inflates the drain count and lets the barrier's own warmup traffic
        // satisfy the completion target.
        let epoch = Instant::now();
        let recorder = Arc::new(LatencyRecorder::new());
        let processed = Arc::new(AtomicU64::new(0));
        let attach = Arc::new(AtomicU64::new(0));
        let handler = StressBatchHandler::new(
            StressTestHandler::new(
                epoch,
                processed.clone(),
                recorder.clone(),
                HandlerProfile::Zero,
            )
            .with_attach_counter(attach.clone()),
        );

        let batch = vec![
            (
                StressTestMsg {
                    id: SENTINEL_ID,
                    published_at_ns: 0,
                    payload: String::new(),
                },
                MessageMetadata::builder().build(),
            ),
            (
                StressTestMsg {
                    id: 0,
                    published_at_ns: 0,
                    payload: String::new(),
                },
                MessageMetadata::builder().build(),
            ),
        ];
        let outcome = <StressBatchHandler as BatchMessageHandler<StressTestTopic>>::handle_batch(
            &handler,
            batch,
            &(),
        )
        .await;
        assert!(matches!(outcome, Outcome::Ack));
        assert_eq!(
            processed.load(Ordering::Relaxed),
            1,
            "the sentinel leaked into the measured count"
        );
        assert_eq!(attach.load(Ordering::Relaxed), 1, "attach flag not bumped");
    }

    #[tokio::test]
    async fn a_sentinel_only_batch_does_no_simulated_work() {
        // Oversupplied sentinels from the last readiness round arrive after
        // the barrier releases, inside the measured window. A batch holding
        // nothing but sentinels must not pay the handler's simulated sleep,
        // or the barrier's own traffic is charged to the drain. `heavy`
        // sleeps at least a second, so a fast return is unambiguous.
        let epoch = Instant::now();
        let attach = Arc::new(AtomicU64::new(0));
        let handler = StressBatchHandler::new(
            StressTestHandler::new(
                epoch,
                Arc::new(AtomicU64::new(0)),
                Arc::new(LatencyRecorder::new()),
                HandlerProfile::Heavy,
            )
            .with_attach_counter(attach.clone()),
        );
        let batch = vec![(
            StressTestMsg {
                id: SENTINEL_ID,
                published_at_ns: 0,
                payload: String::new(),
            },
            MessageMetadata::builder().build(),
        )];
        let started = Instant::now();
        let outcome = <StressBatchHandler as BatchMessageHandler<StressTestTopic>>::handle_batch(
            &handler,
            batch,
            &(),
        )
        .await;
        assert!(matches!(outcome, Outcome::Ack));
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "a sentinel-only batch paid the simulated work"
        );
        assert_eq!(attach.load(Ordering::Relaxed), 1, "attach flag not bumped");
    }

    #[test]
    fn publish_flows_are_pinned_to_one_worker() {
        // One sequential publisher loop runs regardless of the sweep; a row
        // labeled 32c would describe a topology that never existed.
        let scenarios = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "publish-single,publish-batch",
            "--consumers",
            "1,8,32",
        ]));
        assert_eq!(scenarios.len(), 2);
        for s in &scenarios {
            assert_eq!(s.consumers, 1, "{}", s.flow);
            assert_eq!(s.messages, 5_000, "{}", s.flow);
        }
    }

    #[test]
    fn merging_refuses_to_resign_an_invalid_v1_document() {
        let path = temp_path("invalid-v1");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("redis"), None).expect("first write");
        // Shape-valid, semantically illegal: a payload size outside the
        // schema set must not be re-signed under a fresh current-version
        // header.
        let tampered = std::fs::read_to_string(&path)
            .expect("read")
            .replace("\"payload_bytes\": 1024", "\"payload_bytes\": 128");
        std::fs::write(&path, &tampered).expect("write tampered");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        assert!(err.contains("payload_bytes 128"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), tampered);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_hardware_label_survives_merges_that_do_not_override_it() {
        let path = temp_path("label-survives");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(&p, sample_run("kafka"), Some("bench host A")).expect("first write");
        merge_results_file(&p, sample_run("nats"), None).expect("second write");
        let doc: BenchResults =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("parse");
        assert_eq!(doc.hardware.label, "bench host A");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn physical_cores_count_unique_socket_core_pairs() {
        // Dual-socket, 2 cores each: `cpu cores` says 2, the host has 4.
        let dual = "processor\t: 0\nphysical id\t: 0\ncore id\t: 0\ncpu cores\t: 2\n\
                    processor\t: 1\nphysical id\t: 0\ncore id\t: 1\ncpu cores\t: 2\n\
                    processor\t: 2\nphysical id\t: 1\ncore id\t: 0\ncpu cores\t: 2\n\
                    processor\t: 3\nphysical id\t: 1\ncore id\t: 1\ncpu cores\t: 2\n";
        assert_eq!(physical_core_count(dual), Some(4));

        // Hyperthreads share a (physical id, core id) pair and must not
        // double-count.
        let ht = "processor\t: 0\nphysical id\t: 0\ncore id\t: 0\n\
                  processor\t: 1\nphysical id\t: 0\ncore id\t: 0\n";
        assert_eq!(physical_core_count(ht), Some(1));

        // aarch64 exposes neither id — the caller falls back.
        let arm = "processor\t: 0\nBogoMIPS\t: 50.00\n";
        assert_eq!(physical_core_count(arm), None);
    }

    #[test]
    fn a_corrupt_results_file_is_an_error_not_a_silent_overwrite() {
        let path = temp_path("corrupt");
        std::fs::write(&path, "{not json").expect("seed");
        let p = path.to_string_lossy().to_string();
        let err = merge_results_file(&p, sample_run("redis"), None)
            .expect_err("corrupt file must not be silently replaced");
        assert!(err.contains("results document"), "{err}");
        let _ = std::fs::remove_file(&path);
    }

    // ── Regression guard for the stdout contract ──

    #[test]
    fn stdout_json_report_keeps_its_pre_existing_shape() {
        // The `--output json` consumers see `Report`, not `BenchResults`.
        // Its top-level keys must stay exactly these three.
        let report = Report {
            backend: "inmemory".to_string(),
            results: sample_run("inmemory").results,
            failures: vec![],
        };
        let v = serde_json::to_value(&report).expect("serialize");
        let obj = v.as_object().expect("object");
        let mut keys: Vec<&str> = obj.keys().map(|k| k.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["backend", "failures", "results"]);
    }

    #[test]
    fn scenario_result_keeps_every_pre_existing_field() {
        let v = serde_json::to_value(&sample_run("inmemory").results[0]).expect("serialize");
        let obj = v.as_object().expect("object");
        for field in [
            "tier",
            "messages",
            "consumers",
            "handler",
            "throughput_msg_per_sec",
            "dispatch_p50_ms",
            "dispatch_p95_ms",
            "dispatch_p99_ms",
            "e2e_p50_ms",
            "e2e_p95_ms",
            "e2e_p99_ms",
            "scaling_efficiency",
            "peak_rss_mb",
            "cpu_pct",
            "duration_secs",
        ] {
            assert!(obj.contains_key(field), "lost pre-existing field {field}");
        }
        // 15 pre-existing + the 3 flow/mode/payload dimensions + the
        // handler-cost marker + the setup/drain split + the v6 method and
        // drain account. The v3 batch keys are absent here — this is a
        // `consumer_group` row, where absent means elided, not null.
        assert_eq!(obj.len(), 22, "{:?}", obj.keys().collect::<Vec<_>>());
        assert!(obj.contains_key("handler_cost"));
        assert_eq!(obj["method"], "drain");
        assert!(obj.contains_key("drain"));
        // Serialized even when `None`, as an explicit `null`: a reader has to
        // be able to tell "this driver did not separate setup from drain" from
        // "this document predates the field", and an omitted key conflates
        // them.
        assert!(obj.contains_key("setup_secs"));

        // The same row shape on the one flow that has a batch carries exactly
        // the two extra keys.
        let batch =
            serde_json::to_value(&batch_run(Flow::ConsumeBatch, HandlerProfile::Zero).results[0])
                .expect("serialize");
        let batch = batch.as_object().expect("object");
        assert_eq!(batch.len(), 24);
        assert!(batch.contains_key("max_batch_size"));
        assert!(batch.contains_key("max_batch_age_ms"));
    }

    #[test]
    fn scaling_is_computed_within_a_flow_and_payload_family() {
        let mut rows = vec![
            ScenarioResult {
                consumers: 1,
                throughput_msg_per_sec: 100.0,
                ..sample_run("x").results[0].clone()
            },
            ScenarioResult {
                consumers: 4,
                throughput_msg_per_sec: 400.0,
                ..sample_run("x").results[0].clone()
            },
            // Same tier/handler/messages but a different payload: must not
            // become the baseline for the rows above.
            ScenarioResult {
                consumers: 1,
                payload_bytes: 65536,
                throughput_msg_per_sec: 10.0,
                ..sample_run("x").results[0].clone()
            },
        ];
        compute_scaling(&mut rows);
        assert_eq!(rows[0].scaling_efficiency, Some(1.0));
        assert_eq!(rows[1].scaling_efficiency, Some(4.0));
        assert_eq!(rows[2].scaling_efficiency, Some(1.0));
    }

    // ── batch options: CLI → scenario → driver → row → validation ──

    fn nz_batch(size: usize, age_ms: u64) -> BatchOptions {
        BatchOptions {
            max_batch_size: NonZeroUsize::new(size).expect("non-zero size"),
            max_batch_age_ms: NonZeroU64::new(age_ms).expect("non-zero age"),
        }
    }

    #[test]
    fn the_batch_flags_reach_the_batch_scenarios_and_only_them() {
        let scenarios = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-batch,consumer-group",
            "--consumers",
            "4",
            "--batch-max-size",
            "50",
            // Deliberately NOT the 250 default: a flag value equal to the
            // default cannot distinguish "threaded through" from "parsed and
            // dropped", which is the defect this test exists to catch.
            "--batch-max-age-ms",
            "99",
        ]));
        let (batch, rest): (Vec<_>, Vec<_>) = scenarios
            .into_iter()
            .partition(|s| s.flow == Flow::ConsumeBatch);
        assert!(!batch.is_empty(), "no consume_batch scenario was built");
        assert!(!rest.is_empty(), "no non-batch scenario was built");
        for s in &batch {
            assert_eq!(s.batch_options, Some(nz_batch(50, 99)), "{}", s.flow);
        }
        for s in &rest {
            assert_eq!(s.batch_options, None, "{} has no batch to size", s.flow);
        }
    }

    #[test]
    fn an_unflagged_batch_scenario_carries_the_defaults_the_harness_always_ran() {
        let scenarios = build_scenarios_cg(&cli_args(&[
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--flow",
            "consume-batch",
            "--consumers",
            "4",
        ]));
        assert!(!scenarios.is_empty());
        for s in &scenarios {
            assert_eq!(s.batch_options, Some(nz_batch(500, 250)));
        }
    }

    #[tokio::test]
    async fn the_driver_hands_the_scenarios_options_to_the_closure_unchanged() {
        // The seam the ticket is about: `run_all_scenarios` parses the CLI
        // internally, so the closure can only see the knobs if the driver
        // hands them over. Capture what arrives rather than trusting the
        // plumbing.
        let configured = nz_batch(50, 125);
        // A rung rather than a drain: a corpus this small is consumed before
        // the barrier can pass, which the drain path refuses by design.
        let rung = LoadRung {
            rate_msg_per_sec: 500,
            window_secs: 1,
            producers: 1,
        };
        let scenario = Scenario {
            batch_options: Some(configured),
            messages: rung.nominal_messages(),
            consumers: 1,
            load: Some(rung),
            drain: None,
            ..scenario_for(Flow::ConsumeBatch, HandlerProfile::Zero)
        };

        let received: Arc<Mutex<Vec<BatchOptions>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = received.clone();
        let batch: BatchConsumeFn<shove::InMemory> =
            Box::new(move |client, handler, opts, stop| {
                let sink = sink.clone();
                Box::pin(async move {
                    sink.lock().await.push(opts);
                    InMemoryConsumer::new(client)
                        .run::<StressTestTopic, _>(
                            OneMessageBatches(handler),
                            (),
                            ConsumerOptions::new().with_shutdown(stop),
                        )
                        .await
                        .map_err(|e| format!("run: {e}"))
                })
            });

        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(batch);
        let cancel = CancellationToken::new();
        run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await
        .expect("batch scenario");

        let received = received.lock().await;
        assert!(!received.is_empty(), "the closure never ran");
        for got in received.iter() {
            assert_eq!(*got, configured, "the closure received foreign options");
        }
    }

    #[tokio::test]
    async fn a_batch_scenario_without_options_is_refused_by_the_driver() {
        // No silent default on the driver path: a hand-built scenario that
        // lost its options is a bug to surface, not absorb — defaulting here
        // would stamp a row with values the run never used.
        let scenario = Scenario {
            batch_options: None,
            ..scenario_for(Flow::ConsumeBatch, HandlerProfile::Zero)
        };
        let hcfg =
            HarnessConfig::<shove::InMemory>::new("inmemory").with_batch_consume(dummy_batch_fn());
        let cancel = CancellationToken::new();
        let outcome = run_scenario_batch(&hcfg, &scenario, &cancel, &|| async {
            <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                .await
                .expect("connect InMemory")
        })
        .await;
        let err = match outcome {
            Ok(_) => panic!("must refuse a batch scenario with no options"),
            Err(e) => e,
        };
        assert!(err.contains("batch options"), "{err}");
    }

    #[test]
    fn batch_rows_record_their_options_and_other_rows_omit_the_keys() {
        let mut rows = Vec::new();
        let mut batch_scenario = scenario_for(Flow::ConsumeBatch, HandlerProfile::Zero);
        batch_scenario.batch_options = Some(nz_batch(50, 250));
        push_metrics(&mut rows, &batch_scenario, dummy_metrics());
        push_metrics(
            &mut rows,
            &scenario_for(Flow::ConsumerGroup, HandlerProfile::Zero),
            dummy_metrics(),
        );
        assert_eq!(rows[0].max_batch_size, Some(50));
        assert_eq!(rows[0].max_batch_age_ms, Some(250));
        assert_eq!(rows[1].max_batch_size, None);
        assert_eq!(rows[1].max_batch_age_ms, None);

        // Absent means absent from the document too — a consumer must never
        // see `"max_batch_size": null` on a flow that has no batch.
        let batch_json = serde_json::to_string(&rows[0]).expect("serialize");
        let group_json = serde_json::to_string(&rows[1]).expect("serialize");
        assert!(batch_json.contains("\"max_batch_size\":50"), "{batch_json}");
        assert!(
            batch_json.contains("\"max_batch_age_ms\":250"),
            "{batch_json}"
        );
        assert!(!group_json.contains("max_batch_size"), "{group_json}");
        assert!(!group_json.contains("max_batch_age_ms"), "{group_json}");
    }

    #[test]
    fn a_batch_row_missing_its_options_is_refused() {
        // Both halves and each half alone: a row that does not say what batch
        // it ran is the 50-vs-500 indistinguishability this schema version
        // exists to close.
        let shapes: [(Option<usize>, Option<u64>); 3] =
            [(None, None), (Some(50), None), (None, Some(250))];
        for (size, age) in shapes {
            let mut run = batch_run(Flow::ConsumeBatch, HandlerProfile::Zero);
            run.results[0].max_batch_size = size;
            run.results[0].max_batch_age_ms = age;

            let path = temp_path("batch-options-missing");
            let _ = std::fs::remove_file(&path);
            let p = path.to_string_lossy().to_string();

            let err = match merge_results_file(&p, run, None) {
                Ok(()) => panic!("must refuse a consume_batch row with {size:?}/{age:?}"),
                Err(e) => e,
            };
            assert!(err.contains("consume_batch"), "{err}");
            assert!(
                err.contains("max_batch_size") || err.contains("max_batch_age_ms"),
                "{err}"
            );
            assert!(!path.exists(), "a refused merge must not leave a document");
        }
    }

    #[test]
    fn a_non_batch_row_carrying_batch_options_is_refused() {
        // The other direction of the same contradiction: stamping batch knobs
        // on a flow that has no batch claims a topology that never ran.
        let mut run = batch_run(Flow::ConsumerGroup, HandlerProfile::Zero);
        run.results[0].max_batch_size = Some(500);
        run.results[0].max_batch_age_ms = Some(250);

        let path = temp_path("batch-options-foreign");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        let err = merge_results_file(&p, run, None).expect_err("must refuse");
        assert!(err.contains("consumer_group"), "{err}");
        assert!(err.contains("max_batch_size"), "{err}");
        assert!(!path.exists(), "a refused merge must not leave a document");
    }

    #[test]
    fn a_zero_batch_option_is_refused() {
        // shove's own builders assert `> 0`, so a zero row describes a run
        // that cannot exist. Only a hand-edited document can produce one; it
        // must not be re-signed.
        for (size, age) in [
            (Some(0usize), Some(250u64)),
            (Some(50), Some(0)),
            // Half-present zero: still the zero refusal, not "missing" — the
            // option is present-and-illegal, and the message must say so.
            (Some(0), None),
        ] {
            let mut run = batch_run(Flow::ConsumeBatch, HandlerProfile::Zero);
            run.results[0].max_batch_size = size;
            run.results[0].max_batch_age_ms = age;

            let path = temp_path("batch-options-zero");
            let _ = std::fs::remove_file(&path);
            let p = path.to_string_lossy().to_string();

            let err = match merge_results_file(&p, run, None) {
                Ok(()) => panic!("must refuse a zero batch option ({size:?}/{age:?})"),
                Err(e) => e,
            };
            assert!(err.contains("zero"), "{err}");
        }
    }

    #[test]
    fn a_v2_document_is_refused_by_version_rather_than_by_a_parse_error() {
        // A faithful v2 document: `handler_cost` present (v2's addition), no
        // batch-option keys (v3's). Its rows cannot be given batch options
        // after the fact — the runs are over — so the refusal must name the
        // version, exactly as the v1 path does for `handler_cost`.
        // No "v2" in the temp-file name: every merge error embeds the path,
        // so a name carrying the token would satisfy the version assert below
        // even when a different gate produced the refusal.
        let path = temp_path("old-schema-document");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        merge_results_file(
            &p,
            batch_run(Flow::ConsumeBatch, HandlerProfile::Zero),
            None,
        )
        .expect("first write");
        let v2 = std::fs::read_to_string(&path)
            .expect("read")
            .replace(
                &format!("\"schema_version\": {RESULTS_SCHEMA_VERSION}"),
                "\"schema_version\": 2",
            )
            .replace("\"max_batch_size\": 500,\n", "")
            .replace("\"max_batch_age_ms\": 250,\n", "");
        // A v2 doc both says 2 and carries no batch keys; anything less is
        // testing a mongrel document no producer ever wrote — so every strip
        // is asserted to have taken, like the sibling v1 fixture's.
        assert!(v2.contains("\"schema_version\": 2"), "fixture did not take");
        assert!(
            !v2.contains("max_batch_size") && !v2.contains("max_batch_age_ms"),
            "the v2 fixture still carries v3's batch keys"
        );
        assert!(
            v2.contains("handler_cost"),
            "fixture stripped v2's own field"
        );
        std::fs::write(&path, &v2).expect("write v2");

        let err = merge_results_file(&p, sample_run("nats"), None).expect_err("must refuse");
        assert!(err.contains("is a v2 results document"), "{err}");
        assert!(err.contains("move it aside"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).expect("re-read"), v2);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn batch_flags_on_a_selection_without_the_batch_flow_are_refused() {
        // `--batch-max-size 50` with `--flow consumer-group` is the
        // parsed-and-dropped defect at invocation level: nothing the
        // invocation could ever run reads the knob, and the caller can always
        // fix it (select the flow or drop the flag), so it refuses outright.
        let cli = cli_args(&["--flow", "consumer-group", "--batch-max-size", "50"]);
        let selected = selected_flows(&cli, Flow::ConsumerGroup);
        let reason = refused_batch_flags(&cli, &selected).expect("must refuse a dead batch flag");
        assert!(reason.contains("--batch-max-size"), "{reason}");
        assert!(reason.contains("consume-batch"), "{reason}");

        // The age flag alone is refused the same way, and the entry point's
        // default flow (no --flow at all) never includes consume-batch.
        let cli = cli_args(&["--batch-max-age-ms", "99"]);
        let selected = selected_flows(&cli, Flow::ConsumerGroup);
        assert!(refused_batch_flags(&cli, &selected).is_some());

        // With the flow selected the flags are live; without flags there is
        // nothing to drop.
        let cli = cli_args(&["--flow", "consume-batch", "--batch-max-size", "50"]);
        let selected = selected_flows(&cli, Flow::ConsumerGroup);
        assert_eq!(refused_batch_flags(&cli, &selected), None);
        let cli = cli_args(&["--flow", "consumer-group"]);
        let selected = selected_flows(&cli, Flow::ConsumerGroup);
        assert_eq!(refused_batch_flags(&cli, &selected), None);
    }

    #[test]
    fn batch_flags_on_a_backend_without_the_flow_are_inert_not_fatal() {
        // The capability half: consume-batch was selected and the flags are
        // meaningful, but this backend supplies no batch closure, so the flow
        // is filtered out (with its own announcement). One flag set must be
        // able to drive the documented six-binary sweep, so the run continues
        // — with a note, never silently — instead of dying five times out of
        // six.
        let cli = cli_args(&[
            "--flow",
            "consume-batch,consumer-group",
            "--batch-max-size",
            "50",
        ]);
        let selected = selected_flows(&cli, Flow::ConsumerGroup);
        // No refusal: the selection includes the flow.
        assert_eq!(refused_batch_flags(&cli, &selected), None);

        // A backend with no batch closure drops the flow — note, not None.
        // The note consumes `skip_reason`'s verdict, so it names the actual
        // cause instead of reconstructing one from the filtered list.
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        let scenarios =
            select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).expect("must not refuse");
        assert!(
            !scenarios.iter().any(|s| s.flow == Flow::ConsumeBatch),
            "the closure-less backend kept a batch scenario"
        );
        let skip = skip_reason(&hcfg, Flow::ConsumeBatch);
        let note = inert_batch_flags_note(&cli, &selected, skip.as_deref())
            .expect("must note the inert flag");
        assert!(note.contains("--batch-max-size"), "{note}");
        assert!(note.contains("unsupported"), "{note}");

        // A backend that has the closure runs the flow — no skip, no note.
        let hcfg =
            HarnessConfig::<shove::InMemory>::new("kafka").with_batch_consume(dummy_batch_fn());
        let scenarios =
            select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).expect("must not refuse");
        assert!(scenarios.iter().any(|s| s.flow == Flow::ConsumeBatch));
        let skip = skip_reason(&hcfg, Flow::ConsumeBatch);
        assert_eq!(skip, None, "a batch-capable backend must not skip the flow");
        assert_eq!(
            inert_batch_flags_note(&cli, &selected, skip.as_deref()),
            None
        );

        // No flags → nothing to note, whatever the filter did. `selected` is
        // re-derived from `bare` — reusing the flagged CLI's list would test
        // a (cli, selection) pair no caller can produce.
        let bare = cli_args(&["--flow", "consume-batch,consumer-group"]);
        let bare_selected = selected_flows(&bare, Flow::ConsumerGroup);
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        select_scenarios(&bare, &hcfg, Flow::ConsumerGroup).expect("must not refuse");
        let skip = skip_reason(&hcfg, Flow::ConsumeBatch);
        assert_eq!(
            inert_batch_flags_note(&bare, &bare_selected, skip.as_deref()),
            None
        );
    }

    #[test]
    fn the_backends_batch_size_cap_reaches_the_row_that_records_it() {
        // The whole point of capping at construction rather than inside the
        // wrapper's closure: `run_scenario_batch` hands the driver
        // `scenario.batch_options` and `push_result` stamps the row from the
        // same field, so a capped scenario cannot run one size while claiming
        // another. Asserted on the scenario, which is that single field.
        let cli = cli_args(&[
            "--flow",
            "consume-batch",
            "--batch-max-size",
            "500",
            "--batch-max-age-ms",
            "125",
        ]);
        let cap = NonZeroUsize::new(10).expect("non-zero");

        let capped = build_scenarios(&cli, Flow::Supervisor, SEQ_SHARDS, Some(cap));
        let batch: Vec<_> = capped
            .iter()
            .filter(|s| s.flow == Flow::ConsumeBatch)
            .collect();
        assert!(!batch.is_empty(), "no consume-batch scenario was built");
        for s in &batch {
            let opts = s.batch_options.expect("a batch scenario carries options");
            assert_eq!(opts.max_batch_size, cap);
            // Only the size is capped — the age is a client-side flush timer
            // with no broker limit behind it, so clamping it would be the
            // harness inventing a constraint.
            assert_eq!(opts.max_batch_age_ms.get(), 125);
        }

        // No cap → the requested size, unchanged. Without this the assertion
        // above would also pass on a harness that capped every backend to 10.
        let uncapped = build_scenarios(&cli, Flow::Supervisor, SEQ_SHARDS, None);
        let opts = uncapped
            .iter()
            .find(|s| s.flow == Flow::ConsumeBatch)
            .and_then(|s| s.batch_options)
            .expect("a batch scenario carries options");
        assert_eq!(opts.max_batch_size.get(), 500);

        // A request already under the cap is left alone rather than raised to
        // it: the cap is a ceiling, not a size.
        let small = cli_args(&["--flow", "consume-batch", "--batch-max-size", "4"]);
        let opts = build_scenarios(&small, Flow::Supervisor, SEQ_SHARDS, Some(cap))
            .iter()
            .find(|s| s.flow == Flow::ConsumeBatch)
            .and_then(|s| s.batch_options)
            .expect("a batch scenario carries options");
        assert_eq!(opts.max_batch_size.get(), 4);
    }

    #[test]
    fn a_capped_batch_size_is_announced_only_when_the_flow_will_run() {
        let cap = NonZeroUsize::new(10).expect("non-zero");
        let cli = cli_args(&["--flow", "consume-batch", "--batch-max-size", "500"]);
        let selected = selected_flows(&cli, Flow::Supervisor);

        // Capped, flow runs → the operator is told both numbers, so a row
        // reading 10 under a `--batch-max-size 500` invocation is explained
        // where it happens rather than in a results file read later.
        let note = clamped_batch_size_note(&cli, &selected, Some(cap), None)
            .expect("a bitten cap must be announced");
        assert!(note.contains("10"), "{note}");
        assert!(note.contains("500"), "{note}");

        // Uncapped backend, or a cap the request never reaches → nothing to
        // say. The clamp is silent precisely when it changed nothing.
        assert_eq!(clamped_batch_size_note(&cli, &selected, None, None), None);
        let big = NonZeroUsize::new(5_000).expect("non-zero");
        assert_eq!(
            clamped_batch_size_note(&cli, &selected, Some(big), None),
            None
        );

        // Flow dropped on this backend → the note would describe a row that
        // is never written; `inert_batch_flags_note` already covers that case.
        assert_eq!(
            clamped_batch_size_note(&cli, &selected, Some(cap), Some("unsupported: no closure")),
            None
        );

        // Flow not selected at all.
        let other = cli_args(&["--flow", "consumer-group"]);
        let other_selected = selected_flows(&other, Flow::ConsumerGroup);
        assert_eq!(
            clamped_batch_size_note(&other, &other_selected, Some(cap), None),
            None
        );

        // An unflagged invocation is capped too — shove's cross-backend
        // default exceeds SQS's 10 — so the note fires with no flag passed.
        let bare = cli_args(&["--flow", "consume-batch"]);
        let bare_selected = selected_flows(&bare, Flow::Supervisor);
        let note = clamped_batch_size_note(&bare, &bare_selected, Some(cap), None)
            .expect("the default size is above the cap, so it is clamped too");
        assert!(
            note.contains(&BatchOptions::default().max_batch_size.to_string()),
            "{note}"
        );
    }

    #[test]
    fn select_scenarios_refuses_a_dead_batch_flag_on_both_entry_paths() {
        // The refusal lives inside the one selection step every entry point
        // calls, so a runner cannot wire the flows in while forgetting the
        // guard. Both the group and supervisor paths go through it.
        let cli = cli_args(&["--flow", "consumer-group", "--batch-max-size", "50"]);
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        let err =
            select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).expect_err("group path must refuse");
        assert!(err.contains("--batch-max-size"), "{err}");

        let cli = cli_args(&["--flow", "supervisor", "--batch-max-age-ms", "99"]);
        let hcfg = sqs_like();
        let err = select_scenarios(&cli, &hcfg, Flow::Supervisor)
            .expect_err("supervisor path must refuse");
        assert!(err.contains("--batch-max-age-ms"), "{err}");
    }

    #[test]
    fn a_stale_results_file_is_refused_before_the_sweep_runs() {
        // The merge would refuse a prior-version document anyway — but only
        // after every scenario has executed. The preflight raises the same
        // verdict before the first scenario, so the operator loses seconds,
        // not a sweep.
        let path = temp_path("preflight-old-schema");
        let _ = std::fs::remove_file(&path);
        let p = path.to_string_lossy().to_string();

        // Absent file: nothing to refuse.
        assert_eq!(refused_results_file_version(&p), None);

        // Current-version file: fine.
        merge_results_file(&p, sample_run("redis"), None).expect("write");
        assert_eq!(refused_results_file_version(&p), None);

        // Prior-version file: refused by version, naming it.
        let v2 = std::fs::read_to_string(&path).expect("read").replace(
            &format!("\"schema_version\": {RESULTS_SCHEMA_VERSION}"),
            "\"schema_version\": 2",
        );
        assert!(v2.contains("\"schema_version\": 2"), "fixture did not take");
        std::fs::write(&path, &v2).expect("write v2");
        let reason = refused_results_file_version(&p).expect("must refuse");
        assert!(reason.contains("is a v2 results document"), "{reason}");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_batch_age_above_the_deadline_ceiling_is_refused_at_parse_time() {
        // The fold deliberately raises a batch deadline past the clamp, so an
        // unbounded age would let a units mistake (120000000 intending 120 s)
        // give every batch scenario a ~33-hour deadline. The bound lives in
        // the value parser — like `--consumers 0` or an out-of-set
        // `--payload` — so no `Cli` value can exist that the deadline fold
        // must be trusted not to honour. At the ceiling the value is legal;
        // one past it is a usage error naming the unit.
        assert!(
            Cli::try_parse_from(["stress", "--batch-max-age-ms", "600000"]).is_ok(),
            "the ceiling itself must be a legal value"
        );
        let err = match Cli::try_parse_from(["stress", "--batch-max-age-ms", "600001"]) {
            Ok(_) => panic!("must refuse an age past the ceiling"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("--batch-max-age-ms"), "{err}");
        assert!(err.contains("milliseconds"), "{err}");
        // Zero stays refused too — the parser owns the whole value contract.
        assert!(Cli::try_parse_from(["stress", "--batch-max-age-ms", "0"]).is_err());
    }

    // ── Offered load ──

    #[test]
    fn load_rates_parse_sorted_deduplicated_and_refuse_zero() {
        let RatesArg(rates) = "25000, 5000,5000,100000".parse().expect("valid ladder");
        assert_eq!(
            rates,
            vec![5_000, 25_000, 100_000],
            "ascending and deduplicated"
        );
        assert!(
            "0,5000".parse::<RatesArg>().is_err(),
            "a zero rate publishes nothing"
        );
        assert!("abc".parse::<RatesArg>().is_err());
        assert!(
            ",".parse::<RatesArg>().is_err(),
            "an empty ladder has no rungs"
        );
    }

    #[test]
    fn load_flags_are_refused_where_nothing_reads_them() {
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        // The dependents without the ladder they shape.
        let cli = cli_args(&["--load-window-secs", "5"]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("--load-window-secs"), "{err}");
        // `--load-producers` also sizes a drain's fill, so it is read wherever
        // an offered-load flow is selected — and refused where none is.
        let cli = cli_args(&["--load-producers", "2"]);
        let scenarios = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup)
            .expect("the fill reads --load-producers");
        assert!(
            scenarios
                .iter()
                .filter_map(|s| s.drain)
                .all(|d| d.producers == 2),
            "{scenarios:?}"
        );
        let cli = cli_args(&["--flow", "publish-batch", "--load-producers", "2"]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("--load-producers"), "{err}");
        // The ladder with no flow that runs a paced producer.
        let cli = cli_args(&[
            "--flow",
            "publish-batch,consume-fifo",
            "--load-rates",
            "5000",
        ]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("--load-rates"), "{err}");
        // And accepted where a load flow is selected.
        let cli = cli_args(&["--flow", "consumer-group", "--load-rates", "5000"]);
        assert!(select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).is_ok());
        // Zero is refused at parse time for both dependents.
        assert!(Cli::try_parse_from(["stress", "--load-window-secs", "0"]).is_err());
        assert!(Cli::try_parse_from(["stress", "--load-producers", "0"]).is_err());
    }

    #[test]
    fn the_ladder_expands_to_one_rung_per_rate_on_load_flows_only() {
        let cli = cli_args(&[
            "--flow",
            "consumer-group,consume-fifo,publish-batch",
            "--load-rates",
            "5000,1000",
            "--load-window-secs",
            "3",
            "--load-producers",
            "2",
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--consumers",
            "1",
            "--payload",
            "64",
        ]);
        let scenarios = build_scenarios_cg(&cli);
        let cell: Vec<&Scenario> = scenarios
            .iter()
            .filter(|s| s.flow == Flow::ConsumerGroup)
            .collect();
        assert_eq!(
            cell.len(),
            3,
            "the cell's drain, then one scenario per rate: {scenarios:?}"
        );
        assert!(
            cell[0].drain.is_some() && cell[0].load.is_none(),
            "the drain leads the cell: {:?}",
            cell[0]
        );
        assert_eq!(
            cell[0].drain.map(|d| d.producers),
            Some(2),
            "the fill shares the ladder's producer count"
        );
        let rungs = &cell[1..];
        assert_eq!(
            rungs[0].load,
            Some(LoadRung {
                rate_msg_per_sec: 1_000,
                window_secs: 3,
                producers: 2,
            }),
            "rungs climb in ascending order"
        );
        assert_eq!(rungs[0].messages, 3_000, "a rung's corpus is rate × window");
        assert!(rungs[0].drain.is_none(), "a rung is not also a drain");
        assert_eq!(rungs[1].load.map(|l| l.rate_msg_per_sec), Some(5_000));
        for s in scenarios.iter().filter(|s| s.flow != Flow::ConsumerGroup) {
            assert!(
                s.load.is_none() && s.drain.is_none(),
                "{} takes no offered load and keeps its corpus",
                s.flow
            );
        }
        // Without the flag the flow is a single drain sized by the tier.
        let cli = cli_args(&[
            "--flow",
            "consumer-group",
            "--consumers",
            "1",
            "--tier",
            "moderate",
        ]);
        let plain = build_scenarios_cg(&cli);
        assert!(!plain.is_empty());
        for s in &plain {
            assert!(s.load.is_none(), "{s:?}");
            assert_eq!(
                s.drain.map(|d| d.corpus),
                Some(s.messages),
                "the drain's corpus is the tier's: {s:?}"
            );
            assert_eq!(s.method(), Some(Method::Drain));
        }
    }

    #[test]
    fn load_verdicts_follow_the_producer_floor_and_lag_ratio() {
        // Producer held the rate, consumers kept up.
        assert_eq!(
            load_verdicts(10_000, 9_900.0, 99_000, 4_000, 4_000),
            (false, true)
        );
        // Consumers left more than 5 % behind: not sustained.
        assert_eq!(
            load_verdicts(10_000, 9_900.0, 99_000, 6_000, 6_000),
            (false, false)
        );
        // Consumers caught up by the end but fell more than 5 % behind
        // mid-window: the backlog's residency is in the percentiles, so not
        // sustained either.
        assert_eq!(
            load_verdicts(10_000, 9_900.0, 99_000, 0, 30_000),
            (false, false)
        );
        // Producer under 95 % of the rate with the consumers keeping up:
        // producer-bound, and not sustained — the consumers were not offered
        // the rate.
        assert_eq!(load_verdicts(10_000, 9_000.0, 90_000, 0, 0), (true, false));
        // Producer under the rate *and* the consumers behind it: neither. The
        // consumers were offered more than they processed, so their rate is a
        // ceiling and the row must not be withheld as the producer's fault.
        assert_eq!(
            load_verdicts(10_000, 9_000.0, 90_000, 30_000, 30_000),
            (false, false)
        );
        // Exactly the floor is not under it.
        assert_eq!(load_verdicts(10_000, 9_500.0, 95_000, 0, 0), (false, true));
    }

    fn sustained_load(offered: u64, published: u64) -> LoadResult {
        LoadResult {
            offered_msg_per_sec: offered,
            window_secs: 10,
            producers: 4,
            published,
            published_at_window_end: published,
            processed_at_window_end: published,
            achieved_publish_msg_per_sec: published as f64 / 10.0,
            lag_at_window_end: 0,
            peak_lag: 12,
            drain_secs: 0.01,
            producer_bound: false,

            backlog_capped: false,
            sustained: true,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn await_completion_fails_once_the_count_stops_moving() {
        // A count that reaches its target returns; one that stands still for
        // the stall window fails with where it stopped, so a cell whose
        // fan-out was lost server-side (the NATS 64 KiB broadcast on
        // 2026-09-10) is recorded instead of idling until someone kills the
        // pass. Paused time: the stall window elapses without waiting it out.
        let processed = AtomicU64::new(0);
        let cancel = CancellationToken::new();
        let done = await_completion(&processed, 0, &cancel).await;
        assert_eq!(done, Ok(()), "a met target returns at once");

        let processed = AtomicU64::new(3);
        let err = await_completion(&processed, 10, &cancel)
            .await
            .expect_err("a count that never moves must fail");
        assert!(
            err.contains("completion stalled: 3 of 10"),
            "the failure names where it stopped: {err}"
        );

        // A count that keeps moving inside the window is not a stall, however
        // slow: advance it every half-window until it lands.
        let processed = Arc::new(AtomicU64::new(0));
        let ticker = {
            let processed = Arc::clone(&processed);
            tokio::spawn(async move {
                for _ in 0..4 {
                    tokio::time::sleep(DRAIN_STALL / 2).await;
                    processed.fetch_add(1, Ordering::Relaxed);
                }
            })
        };
        let done = await_completion(&processed, 4, &cancel).await;
        assert_eq!(done, Ok(()), "steady progress is not a stall");
        ticker.await.expect("ticker");
    }

    #[test]
    fn validate_run_refuses_a_rung_that_processed_nothing() {
        // The 2026-09-10 NATS pass: the 64 KiB rung at 25 000/s with eight
        // batch workers hit the backlog cap at 1.5 s, before any 32 MB batch
        // had flushed, and the harness stamped a row with a rate of zero that
        // chartgen then refused. The document refuses it too, so a harness
        // that let one through again could not merge it.
        let mut run = sample_run("kafka");
        let mut load = sustained_load(25_000, 15_132);
        load.processed_at_window_end = 0;
        load.lag_at_window_end = 15_132;
        load.peak_lag = 15_132;
        load.achieved_publish_msg_per_sec = 15_132.0 / 1.5;
        load.backlog_capped = true;
        load.sustained = false;
        run.results[0].load = Some(load);
        run.results[0].method = Some(Method::OfferedLoad.as_str().to_string());
        run.results[0].drain = None;
        run.results[0].messages = 15_132;
        run.results[0].duration_secs = 1.5;
        run.results[0].throughput_msg_per_sec = 0.0;
        let err = validate_run(&run).unwrap_err();
        assert!(err.contains("processed nothing"), "{err}");
    }

    #[test]
    fn validate_run_holds_a_load_account_to_its_own_numbers() {
        let mut run = sample_run("kafka");
        run.results[0].load = Some(sustained_load(10_000, 100_000));
        run.results[0].method = Some(Method::OfferedLoad.as_str().to_string());
        run.results[0].drain = None;
        run.results[0].messages = 100_000;
        run.results[0].duration_secs = 10.0;
        run.results[0].throughput_msg_per_sec = 10_000.0;
        validate_run(&run).expect("a consistent account on a consumer_group row is valid");

        // `messages` must be what the producer published.
        let mut wrong = run.clone();
        wrong.results[0].messages = 99_999;
        assert!(validate_run(&wrong).unwrap_err().contains("messages"));

        // A verdict the numbers refute.
        let mut wrong = run.clone();
        wrong.results[0].load.as_mut().unwrap().sustained = false;
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("sustained=false"), "{err}");

        let mut wrong = run.clone();
        wrong.results[0].load.as_mut().unwrap().producer_bound = true;
        assert!(validate_run(&wrong).is_err());

        // A lag that is not published minus processed.
        let mut wrong = run.clone();
        wrong.results[0].load.as_mut().unwrap().lag_at_window_end = 1;
        assert!(validate_run(&wrong).unwrap_err().contains("lag"));

        // A flow whose driver runs no paced producer: refused at the method,
        // before the account is even read.
        let mut wrong = run.clone();
        wrong.results[0].flow = Flow::DlqDrain.as_str().to_string();
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("method"), "{err}");

        // The same flow's drain row is valid without a load account.
        let plain = sample_run("kafka");
        validate_run(&plain).expect("a drain row carries no load account");
    }

    #[test]
    fn a_load_account_round_trips_through_the_document() {
        let mut run = sample_run("kafka");
        run.results[0].load = Some(sustained_load(10_000, 100_000));
        run.results[0].method = Some(Method::OfferedLoad.as_str().to_string());
        run.results[0].drain = None;
        run.results[0].messages = 100_000;
        run.results[0].duration_secs = 10.0;
        run.results[0].throughput_msg_per_sec = 10_000.0;
        let json = serde_json::to_string(&run).expect("serialise");
        assert!(json.contains("\"offered_msg_per_sec\":10000"), "{json}");
        let back: BackendRun = serde_json::from_str(&json).expect("deserialise");
        assert_eq!(back.results[0].load, run.results[0].load);
        // A corpus row does not carry an empty account.
        let plain = serde_json::to_string(&sample_run("kafka")).expect("serialise");
        assert!(!plain.contains("\"load\""), "{plain}");
    }

    #[test]
    fn scaling_is_computed_rung_against_the_same_rung() {
        let base = sample_run("x").results[0].clone();
        let rung = |consumers: u16, offered: u64, throughput: f64| ScenarioResult {
            consumers,
            throughput_msg_per_sec: throughput,
            load: Some(sustained_load(offered, offered * 10)),
            messages: offered * 10,
            ..base.clone()
        };
        let mut rows = vec![
            rung(1, 5_000, 5_000.0),
            rung(1, 50_000, 50_000.0),
            rung(4, 50_000, 50_000.0),
        ];
        compute_scaling(&mut rows);
        // The 4-consumer 50k rung is compared with the 1-consumer 50k rung,
        // not with the 5k rung that happens to share flow, payload and tier.
        assert_eq!(rows[2].scaling_efficiency, Some(1.0));
    }

    #[test]
    fn the_ladder_gate_stops_a_cell_after_an_unsustained_rung() {
        let rung = |rate: u64, consumers: u16| Scenario {
            load: Some(LoadRung {
                rate_msg_per_sec: rate,
                window_secs: 1,
                producers: 1,
            }),
            consumers,
            ..scenario_for(Flow::ConsumerGroup, HandlerProfile::Zero)
        };
        let mut gate = LadderGate::default();
        let mut metrics = dummy_metrics();
        metrics.load = Some(LoadResult {
            sustained: false,
            ..sustained_load(5_000, 5_000)
        });
        assert!(!gate.skips(&rung(5_000, 1)));
        gate.observe(&rung(5_000, 1), &Ok(metrics));
        assert!(
            gate.skips(&rung(10_000, 1)),
            "the next rung of the same cell"
        );
        assert!(
            !gate.skips(&rung(10_000, 4)),
            "a different consumer count is another cell"
        );
        assert!(
            !gate.skips(&scenario_for(Flow::ConsumerGroup, HandlerProfile::Zero)),
            "a corpus scenario is never gated"
        );
        // A failed rung stops the cell too.
        let mut gate = LadderGate::default();
        gate.observe(&rung(5_000, 4), &Err("publish_batch: boom".to_string()));
        assert!(gate.skips(&rung(10_000, 4)));
        // A sustained rung lets the ladder climb.
        let mut gate = LadderGate::default();
        let mut ok = dummy_metrics();
        ok.load = Some(sustained_load(5_000, 5_000));
        gate.observe(&rung(5_000, 2), &Ok(ok));
        assert!(!gate.skips(&rung(10_000, 2)));
    }

    /// The whole rung, end to end on the in-process backend: the paced
    /// producer holds a rate a no-op consumer trivially sustains, so the row
    /// must say so — with the producer's count as its corpus and the
    /// consumers' in-window rate as its throughput.
    #[tokio::test]
    async fn an_offered_load_rung_reports_what_the_producer_and_consumers_did() {
        let rung = LoadRung {
            rate_msg_per_sec: 2_000,
            window_secs: 1,
            producers: 2,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: 1,
            handler: HandlerProfile::Zero,
            concurrent: true,
            prefetch: None,
            flow: Flow::ConsumerGroup,
            payload_bytes: 64,
            batch_options: None,
            load: Some(rung),
            drain: None,
        };
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        let cancel = CancellationToken::new();
        let metrics = run_scenario_group(
            &hcfg,
            &scenario,
            &cancel,
            &|consumers, prefetch, _concurrent| {
                InMemoryConsumerGroupConfig::new(consumers..=consumers)
                    .with_prefetch_count(prefetch)
            },
            &|| async {
                <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                    .await
                    .expect("connect InMemory")
            },
        )
        .await
        .expect("rung");

        let load = metrics.load.expect("a rung stamps its account");
        assert!(!load.producer_bound, "{load:?}");
        assert!(load.sustained, "{load:?}");
        // The credit pacer lands on the rate to within one chunk per
        // producer: the window closes mid-chunk at worst.
        assert!(
            (1_900..=2_000 + 2 * hcfg.publish_chunk_size as u64).contains(&load.published),
            "{load:?}"
        );
        assert!(load.published >= load.published_at_window_end);
        assert_eq!(
            load.lag_at_window_end,
            load.published_at_window_end - load.processed_at_window_end
        );
        assert!(metrics.duration_secs >= 1.0, "{}", metrics.duration_secs);
        assert!(
            (metrics.throughput - load.processed_at_window_end as f64 / metrics.duration_secs)
                .abs()
                < 1.0,
            "throughput is the in-window processing rate"
        );
        assert!(
            metrics.setup_secs.is_some(),
            "the barrier still separates setup"
        );
        let mut results = Vec::new();
        push_metrics(&mut results, &scenario, metrics);
        assert_eq!(results[0].messages, load.published);
        assert_eq!(results[0].handler_cost, HandlerCost::Framework.as_str());
    }

    /// The producer-client hook: one client is obtained per paced producer,
    /// each is closed after the rung, and the rung still measures — here the
    /// hook hands out clones of the driver's own in-process client, since a
    /// fresh InMemory client would be a second, empty broker.
    #[tokio::test]
    async fn a_rung_whose_backlog_reaches_the_byte_cap_is_stopped_early() {
        // An unsustained rung's backlog is the broker's problem, not the
        // consumers': at 64 KiB and 25 000/s the producer offers 1.6 GB/s to
        // a container in an 8 GB VM, and Redis stopped answering under it
        // (2026-09-08), taking the rest of the pass down with it. The byte
        // cap that keeps a drain corpus resident keeps a rung's backlog
        // resident too: once lag x payload passes it the producers stop, the
        // rung is not sustained, and the ladder skips the rungs above.
        let rung = LoadRung {
            rate_msg_per_sec: 20_000,
            window_secs: 20,
            producers: 2,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: 1,
            handler: HandlerProfile::Slow,
            concurrent: true,
            prefetch: None,
            flow: Flow::ConsumerGroup,
            payload_bytes: 64,
            batch_options: None,
            load: Some(rung),
            drain: None,
        };
        // A sleeping handler so one consumer cannot keep up with 20 000/s
        // even with a hundred in flight; the cap, not the handler, is under
        // test. 4 000 messages of backlog at 64 B fire the cap about 0.2 s
        // in, late enough for the first 50 ms sleeps to have returned (a
        // window nothing completed inside is a failed rung, not a capped
        // row), and the in-process queue holds far more, so the cap fires
        // before anything else does. Small publish chunks so the drain after
        // the stop is seconds of sleeping handler, not minutes.
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory")
            .with_load_backlog_cap_bytes(64 * 4_000)
            .with_publish_chunk_size(20);
        let cancel = CancellationToken::new();
        let started = Instant::now();
        let metrics = run_scenario_group(
            &hcfg,
            &scenario,
            &cancel,
            &|consumers, prefetch, _concurrent| {
                InMemoryConsumerGroupConfig::new(consumers..=consumers)
                    .with_prefetch_count(prefetch)
            },
            &|| async {
                let capacity = NonZeroUsize::new(100_000).expect("non-zero");
                <shove::InMemory as Backend>::connect(
                    InMemoryConfig::default().with_default_capacity(capacity),
                )
                .await
                .expect("connect InMemory")
            },
        )
        .await
        .expect("a capped rung is a measurement, not an error");
        let load = metrics.load.expect("a rung stamps its account");
        assert!(!load.sustained, "{load:?}");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the rung must stop when the backlog reaches the cap, not run out its {}s window \
             (took {:?})",
            rung.window_secs,
            started.elapsed()
        );
        assert!(
            load.peak_lag >= 4_000,
            "the cap fires at 4 000 messages of backlog: {load:?}"
        );
        assert!(
            load.processed_at_window_end > 0,
            "the window closed after the first handlers returned, so the row has a rate: {load:?}"
        );
        assert!(
            load.backlog_capped,
            "the account says the cap stopped it: {load:?}"
        );
        assert!(
            load.peak_lag <= load.published_at_window_end,
            "a stop mid-chunk must not record a lag above what was published: {load:?}"
        );
        // A capped rung is a measurement, so its row must survive the
        // document's own validation, which otherwise refuses a window shorter
        // than the rung's nominal one and re-derives the verdicts.
        let mut run = sample_run("inmemory");
        run.unsupported.clear();
        run.results.clear();
        push_metrics(&mut run.results, &scenario, metrics);
        validate_run(&run).expect("a capped rung's row is a valid, recordable measurement");
    }

    #[test]
    fn the_backlog_cap_has_its_own_flag_and_a_lower_default_than_the_drain_cap() {
        // The two caps bound different things: a drain corpus sits on an idle
        // broker, a rung's backlog piles onto one that is also serving the
        // consumers. Redis survived a 3.2 GB drain corpus and died under a
        // 3.2 GB backlog minutes later, so the backlog cap is its own knob
        // with a default a third of the drain cap's.
        let cli = cli_args(&["--load-backlog-max-bytes", "1024"]);
        assert_eq!(cli.load_backlog_max_bytes, Some(1024));
        assert!(Cli::try_parse_from(["stress", "--load-backlog-max-bytes", "0"]).is_err());
        assert_eq!(
            HarnessConfig::<shove::InMemory>::new("inmemory").load_backlog_cap_bytes,
            DEFAULT_LOAD_BACKLOG_MAX_BYTES
        );
    }

    #[tokio::test]
    async fn connect_with_retries_survives_a_broker_that_answers_on_the_third_try() {
        // A stress binary's per-scenario connect used to `expect` on the
        // first failure, so a broker that was momentarily unreachable after
        // a heavy cell ended the whole pass (Redis, 2026-09-08). Transient
        // means retry; only a broker that stays down is a fail-fast.
        let attempts = Arc::new(AtomicU64::new(0));
        let a = attempts.clone();
        let client: u32 =
            connect_with_retries("test broker", 5, Duration::from_millis(1), move || {
                let a = a.clone();
                async move {
                    let n = a.fetch_add(1, Ordering::Relaxed) + 1;
                    if n < 3 {
                        Err(format!("attempt {n} refused"))
                    } else {
                        Ok(42u32)
                    }
                }
            })
            .await;
        assert_eq!(client, 42);
        assert_eq!(attempts.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn each_paced_producer_gets_its_own_client_and_every_client_is_closed() {
        let shared = <shove::InMemory as Backend>::connect(InMemoryConfig::default())
            .await
            .expect("connect InMemory");
        let obtained = Arc::new(AtomicU64::new(0));
        let hook_client = shared.clone();
        let hook_count = obtained.clone();
        let producer_client: ProducerClientFn<shove::InMemory> = Box::new(move || {
            hook_count.fetch_add(1, Ordering::Relaxed);
            let client = hook_client.clone();
            Box::pin(async move { Ok(client) })
        });
        let rung = LoadRung {
            rate_msg_per_sec: 2_000,
            window_secs: 1,
            producers: 3,
        };
        let scenario = Scenario {
            tier: "moderate",
            messages: rung.nominal_messages(),
            consumers: 1,
            handler: HandlerProfile::Zero,
            concurrent: true,
            prefetch: None,
            flow: Flow::ConsumerGroup,
            payload_bytes: 64,
            batch_options: None,
            load: Some(rung),
            drain: None,
        };
        let hcfg =
            HarnessConfig::<shove::InMemory>::new("inmemory").with_producer_client(producer_client);
        let cancel = CancellationToken::new();
        let connect_client = shared.clone();
        let metrics = run_scenario_group(
            &hcfg,
            &scenario,
            &cancel,
            &|consumers, prefetch, _concurrent| {
                InMemoryConsumerGroupConfig::new(consumers..=consumers)
                    .with_prefetch_count(prefetch)
            },
            &|| {
                let client = connect_client.clone();
                async move { client }
            },
        )
        .await
        .expect("rung");
        assert_eq!(
            obtained.load(Ordering::Relaxed),
            3,
            "one client per paced producer"
        );
        let load = metrics.load.expect("a rung stamps its account");
        assert!(load.sustained, "{load:?}");
        assert!(
            (1_900..=2_000 + 3 * hcfg.publish_chunk_size as u64).contains(&load.published),
            "three producers still pace the rung's total: {load:?}"
        );
    }

    // ── Drain ──

    #[test]
    fn drain_flags_are_refused_where_nothing_reads_them() {
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        // The cap without the corpus it caps.
        let cli = cli_args(&["--drain-max-bytes", "1024"]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("--drain-max-bytes"), "{err}");
        // A corpus with no flow that drains one.
        let cli = cli_args(&["--flow", "publish-batch", "--drain-messages", "1000"]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("--drain-messages"), "{err}");
        // A cap that admits no message at a selected payload is refused, not
        // clamped.
        let cli = cli_args(&[
            "--drain-messages",
            "1000",
            "--drain-max-bytes",
            "32",
            "--payload",
            "64",
        ]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("64 B"), "{err}");
        // And accepted where a consume flow is selected.
        let cli = cli_args(&["--drain-messages", "1000"]);
        assert!(select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).is_ok());
        // Zero is refused at parse time for both.
        assert!(Cli::try_parse_from(["stress", "--drain-messages", "0"]).is_err());
        assert!(Cli::try_parse_from(["stress", "--drain-max-bytes", "0"]).is_err());
    }

    #[test]
    fn a_drain_corpus_the_queue_cannot_hold_is_refused_before_the_sweep() {
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory").with_prefill_capacity(500);
        let cli = cli_args(&["--flow", "consumer-group", "--drain-messages", "1000"]);
        let err = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("holds at most 500"), "{err}");
        let cli = cli_args(&["--flow", "consumer-group", "--drain-messages", "500"]);
        assert!(select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).is_ok());
    }

    /// The SQS stress binary's shape against the AWS Emulator: a queue that
    /// holds at most 1 000 messages and 64 KiB here, scaled down for speed.
    fn queue_limited() -> HarnessConfig<shove::InMemory> {
        HarnessConfig::<shove::InMemory>::new("sqs").with_queue_limits(1_000, 64 * 1024)
    }

    #[test]
    fn the_encoded_size_estimate_matches_an_encoded_message() {
        for payload in [64, 1024, 65536] {
            let encoded = serde_json::to_vec(&StressTestMsg {
                id: u64::MAX,
                published_at_ns: u64::MAX,
                payload: payload_of(payload),
            })
            .expect("encode");
            assert_eq!(encoded_len(payload), encoded.len() as u64);
        }
    }

    #[test]
    fn a_drain_corpus_over_the_queues_message_limit_is_refused() {
        let cli = cli_args(&[
            "--flow",
            "consumer-group",
            "--payload",
            "64",
            "--drain-messages",
            "1001",
        ]);
        let err = select_scenarios(&cli, &queue_limited(), Flow::ConsumerGroup).unwrap_err();
        assert!(
            err.contains("1001") && err.contains("1000 messages"),
            "{err}"
        );
    }

    #[test]
    fn a_drain_corpus_over_the_queues_byte_limit_is_refused() {
        // 900 messages fit the count, but not 64 KiB once each is encoded.
        let cli = cli_args(&[
            "--flow",
            "consumer-group",
            "--payload",
            "64",
            "--drain-messages",
            "900",
        ]);
        let err = select_scenarios(&cli, &queue_limited(), Flow::ConsumerGroup).unwrap_err();
        assert!(err.contains("65536 B"), "{err}");
        let fits = QueueLimits {
            messages: 1_000,
            bytes: 64 * 1024,
        }
        .capacity(64);
        let cli = cli_args(&[
            "--flow",
            "consumer-group",
            "--payload",
            "64",
            "--drain-messages",
            &fits.to_string(),
        ]);
        assert!(select_scenarios(&cli, &queue_limited(), Flow::ConsumerGroup).is_ok());
    }

    #[test]
    fn a_dlq_drain_corpus_is_capped_to_what_the_queue_holds() {
        // The DLQ corpus is the harness's own floor (150 000 at 64 B), far
        // past what a limited queue holds; filling it would never finish.
        let cli = cli_args(&[
            "--flow",
            "dlq-drain",
            "--payload",
            "64",
            "--tier",
            "moderate",
            "--handler",
            "zero",
        ]);
        let scenarios =
            select_scenarios(&cli, &queue_limited(), Flow::ConsumerGroup).expect("runs");
        let limits = QueueLimits {
            messages: 1_000,
            bytes: 64 * 1024,
        };
        assert!(!scenarios.is_empty());
        for s in &scenarios {
            assert_eq!(s.flow, Flow::DlqDrain);
            assert_eq!(s.messages, limits.capacity(64), "{s:?}");
        }
    }

    #[test]
    fn a_fifo_corpus_is_capped_per_shard_queue() {
        // FIFO publishes its corpus over one queue per worker, so each shard
        // queue must hold its share. The tier's corpus is the harness's own
        // and is fitted; an operator's --fifo-messages past it is refused.
        let limits = QueueLimits {
            messages: 1_000,
            bytes: 64 * 1024,
        };
        let base = [
            "--flow",
            "consume-fifo",
            "--payload",
            "64",
            "--tier",
            "moderate",
            "--handler",
            "zero",
        ];
        let scenarios = select_scenarios(&cli_args(&base), &queue_limited(), Flow::ConsumerGroup)
            .expect("runs");
        assert_eq!(scenarios.len(), 1);
        let s = &scenarios[0];
        assert_eq!(
            s.messages,
            limits.capacity(64) * u64::from(s.consumers),
            "{s:?}"
        );

        let mut over = base.to_vec();
        over.extend(["--fifo-messages", "100000"]);
        let err = select_scenarios(&cli_args(&over), &queue_limited(), Flow::ConsumerGroup)
            .expect_err("an operator corpus past the limits is refused");
        assert!(err.contains("--fifo-messages"), "{err}");

        let fits = limits.capacity(64).to_string();
        let mut within = base.to_vec();
        within.extend(["--fifo-messages", fits.as_str()]);
        assert!(
            select_scenarios(&cli_args(&within), &queue_limited(), Flow::ConsumerGroup).is_ok()
        );
    }

    #[test]
    fn a_publish_corpus_is_capped_to_what_its_subscribed_queue_holds() {
        // The publish cells fill the topic's queue with no consumer reading it.
        let cli = cli_args(&[
            "--flow",
            "publish-single,publish-batch",
            "--payload",
            "64",
            "--tier",
            "moderate",
            "--handler",
            "zero",
        ]);
        let limits = QueueLimits {
            messages: 1_000,
            bytes: 64 * 1024,
        };
        let scenarios =
            select_scenarios(&cli, &queue_limited(), Flow::ConsumerGroup).expect("runs");
        assert_eq!(scenarios.len(), 2);
        for s in &scenarios {
            assert_eq!(s.messages, limits.capacity(64), "{s:?}");
        }
    }

    #[test]
    fn drains_above_the_payload_limit_are_dropped_and_every_other_cell_kept() {
        let hcfg = queue_limited()
            .without_backlog_cells_above(1024, "too few messages fit a 64 KiB drain");
        let cli = cli_args(&[
            "--flow",
            "consumer-group",
            "--payload",
            "64,65536",
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--consumers",
            "1",
            "--drain-messages",
            "100",
            "--load-rates",
            "100",
        ]);
        let scenarios = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup).expect("runs");
        let drains: Vec<usize> = scenarios
            .iter()
            .filter(|s| s.drain.is_some())
            .map(|s| s.payload_bytes)
            .collect();
        assert_eq!(drains, [64]);
        let rungs: Vec<usize> = scenarios
            .iter()
            .filter(|s| s.load.is_some())
            .map(|s| s.payload_bytes)
            .collect();
        // A rung's backlog sits in the same queue: at 64 KiB it reaches the
        // limit before the first completion, so it is dropped too.
        assert_eq!(rungs, [64]);
        // The DLQ drain fills one queue before draining it, so it goes too;
        // cells that hold no backlog run at every payload.
        let cli = cli_args(&[
            "--flow",
            "dlq-drain,publish-single,consume-fifo",
            "--payload",
            "64,65536",
            "--tier",
            "moderate",
            "--handler",
            "zero",
        ]);
        let kept: Vec<(Flow, usize)> = select_scenarios(&cli, &hcfg, Flow::ConsumerGroup)
            .expect("runs")
            .iter()
            .map(|s| (s.flow, s.payload_bytes))
            .collect();
        assert!(kept.contains(&(Flow::DlqDrain, 64)), "{kept:?}");
        assert!(!kept.contains(&(Flow::DlqDrain, 65536)), "{kept:?}");
        // A publish cell fills its subscribed queue with no consumer, so it
        // holds a backlog too; FIFO spreads its corpus over a queue per shard.
        assert!(kept.contains(&(Flow::PublishSingle, 64)), "{kept:?}");
        assert!(!kept.contains(&(Flow::PublishSingle, 65536)), "{kept:?}");
        assert!(kept.contains(&(Flow::ConsumeFifo, 65536)), "{kept:?}");
    }

    #[test]
    fn a_queue_limited_backlog_cap_fires_on_the_message_count() {
        let limits = QueueLimits {
            messages: 1_000,
            bytes: 1024 * 1024,
        };
        let cap = HarnessConfig::<shove::InMemory>::new("sqs")
            .with_queue_limits(limits.messages, limits.bytes)
            .backlog_cap();
        // 1 000 encoded 64 B messages fit 1 MiB; the count binds.
        assert!(!cap.reached(1_000, 64));
        assert!(cap.reached(1_001, 64));
        // At 1 KiB the queue's bytes bind before its count.
        let at_1k = limits.capacity(1024);
        assert!(at_1k < 1_000, "{at_1k}");
        assert!(!cap.reached(at_1k, 1024));
        assert!(cap.reached(at_1k + 1, 1024));
        // Without queue limits only the payload byte cap applies, as before.
        let plain =
            HarnessConfig::<shove::InMemory>::new("inmemory").with_load_backlog_cap_bytes(6_400);
        assert!(!plain.backlog_cap().reached(100, 64));
        assert!(plain.backlog_cap().reached(101, 64));
    }

    #[test]
    fn the_byte_cap_sizes_the_drain_corpus_per_payload() {
        let cli = cli_args(&[
            "--flow",
            "consumer-group",
            "--tier",
            "moderate",
            "--handler",
            "zero",
            "--consumers",
            "1",
            "--payload",
            "64,1024",
            "--drain-messages",
            "5000",
            "--drain-max-bytes",
            "64000",
        ]);
        let corpora: Vec<(usize, u64)> = build_scenarios_cg(&cli)
            .iter()
            .filter_map(|s| s.drain.map(|d| (s.payload_bytes, d.corpus)))
            .collect();
        assert_eq!(corpora, vec![(64, 1_000), (1_024, 62)]);
        assert_eq!(DrainPlan::capped_corpus(5_000, 64_000, 0), 0);
    }

    #[test]
    fn a_drain_tracker_counts_unique_completions_exactly_and_faults_on_foreign_ids() {
        // 70 is not a multiple of 64, so the last word is a partial one.
        let tracker = DrainTracker::new(70).expect("bitmap");
        assert_eq!(tracker.end_target(), 63);
        for id in 0..62 {
            tracker.record(id);
        }
        assert_eq!(tracker.unique(), 62);
        assert!(tracker.closed_at().is_none(), "the window is still open");
        tracker.record(5);
        assert_eq!(tracker.unique(), 62, "a redelivery is not a completion");
        tracker.record(62);
        assert_eq!(tracker.unique(), 63);
        assert!(
            tracker.closed_at().is_some(),
            "crossing the end target closes the window"
        );
        for id in 63..70 {
            tracker.record(id);
        }
        assert_eq!(tracker.unique(), 70);
        assert!(tracker.fault().is_none());
        tracker.record(70);
        assert_eq!(
            tracker.fault(),
            Some(70),
            "an id outside the corpus is a fault"
        );
        assert_eq!(tracker.unique(), 70);
    }

    #[test]
    fn validate_run_holds_a_drain_account_to_its_own_numbers() {
        let run = sample_run("kafka");
        validate_run(&run).expect("a consistent drain row is valid");
        fn d(run: &mut BackendRun) -> &mut DrainResult {
            run.results[0].drain.as_mut().expect("drain account")
        }

        let mut wrong = run.clone();
        wrong.results[0].messages = 99;
        assert!(validate_run(&wrong).unwrap_err().contains("messages"));

        let mut wrong = run.clone();
        d(&mut wrong).published = 99;
        assert!(
            validate_run(&wrong)
                .unwrap_err()
                .contains("did not publish")
        );

        let mut wrong = run.clone();
        d(&mut wrong).unique_final = 99;
        assert!(
            validate_run(&wrong)
                .unwrap_err()
                .contains("did not complete")
        );

        let mut wrong = run.clone();
        d(&mut wrong).unique_at_end = 80;
        assert!(validate_run(&wrong).unwrap_err().contains("end target"));

        let mut wrong = run.clone();
        d(&mut wrong).unique_at_start = 50;
        assert!(
            validate_run(&wrong)
                .unwrap_err()
                .contains("already consumed")
        );

        let mut wrong = run.clone();
        d(&mut wrong).deliveries = 105;
        assert!(validate_run(&wrong).unwrap_err().contains("duplicates"));

        let mut wrong = run.clone();
        d(&mut wrong).fill_secs = 0.0;
        assert!(validate_run(&wrong).unwrap_err().contains("fill time"));

        let mut wrong = run.clone();
        wrong.results[0].throughput_msg_per_sec *= 1.05;
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("derives a rate"), "{err}");

        // The method and the account must agree.
        let mut wrong = run.clone();
        wrong.results[0].method = Some(Method::OfferedLoad.as_str().to_string());
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("disagrees"), "{err}");
        let mut wrong = run.clone();
        wrong.results[0].method = None;
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("no method"), "{err}");
        let mut wrong = run.clone();
        wrong.results[0].method = Some("guesswork".to_string());
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("unknown method"), "{err}");

        // A flow measured one way only carries neither.
        let mut wrong = run.clone();
        wrong.results[0].flow = Flow::Broadcast.as_str().to_string();
        let err = validate_run(&wrong).unwrap_err();
        assert!(err.contains("only the offered-load flows"), "{err}");
    }

    #[test]
    fn a_failure_records_the_method_it_was_attempting() {
        let mut failures = Vec::new();
        push_failure(
            &mut failures,
            &scenario_for(Flow::ConsumerGroup, HandlerProfile::Zero),
            "boom".to_string(),
        );
        push_failure(
            &mut failures,
            &Scenario {
                load: Some(LoadRung {
                    rate_msg_per_sec: 5_000,
                    window_secs: 10,
                    producers: 4,
                }),
                drain: None,
                ..scenario_for(Flow::ConsumeParallel, HandlerProfile::Zero)
            },
            "boom".to_string(),
        );
        push_failure(
            &mut failures,
            &scenario_for(Flow::PublishBatch, HandlerProfile::Zero),
            "boom".to_string(),
        );
        assert_eq!(failures[0].method.as_deref(), Some("drain"));
        assert_eq!(failures[1].method.as_deref(), Some("offered_load"));
        assert_eq!(failures[2].method, None);
        let mut run = sample_run("kafka");
        run.failures = failures;
        validate_run(&run).expect("failures with their methods are valid");
        run.failures[0].method = None;
        let err = validate_run(&run).unwrap_err();
        assert!(
            err.contains("failure") && err.contains("no method"),
            "{err}"
        );
    }

    /// The whole drain, end to end on the in-process backend: the corpus is
    /// in the queue before the group exists, the window opens at the barrier
    /// with part of the corpus already consumed, closes at the end target,
    /// and the row's counts add up. A sleeping handler keeps the drain
    /// slower than the barrier's cadence, so the window is a real slice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_drain_measures_the_slice_between_the_barrier_and_the_end_target() {
        let corpus = 400;
        let scenario = Scenario {
            messages: corpus,
            consumers: 1,
            concurrent: false,
            // One message in flight at a time: in-process concurrency follows
            // the prefetch, and a hundred sleeping handlers at once would
            // empty the corpus before the barrier's next check.
            prefetch: Some(1),
            drain: Some(DrainPlan {
                corpus,
                producers: 2,
            }),
            ..scenario_for(Flow::ConsumerGroup, HandlerProfile::Fast)
        };
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory");
        let cancel = CancellationToken::new();
        let metrics = run_scenario_group(
            &hcfg,
            &scenario,
            &cancel,
            &|consumers, prefetch, _concurrent| {
                InMemoryConsumerGroupConfig::new(consumers..=consumers)
                    .with_prefetch_count(prefetch)
            },
            &|| async {
                <shove::InMemory as Backend>::connect(InMemoryConfig::default())
                    .await
                    .expect("connect InMemory")
            },
        )
        .await
        .expect("drain");

        let d = metrics.drain.expect("a drain stamps its account");
        assert_eq!(d.corpus, corpus);
        assert_eq!(d.published, corpus, "the fill published the whole corpus");
        assert_eq!(d.producers, 2);
        assert!(d.fill_secs > 0.0);
        assert_eq!(d.unique_final, corpus);
        assert_eq!(d.unique_at_end, DrainPlan::end_target(corpus));
        assert!(
            d.unique_at_start < DrainPlan::max_start(corpus),
            "the barrier passed before half the corpus was gone: {d:?}"
        );
        assert_eq!(d.deliveries, corpus, "in-process delivery is exactly once");
        assert_eq!(d.duplicates, 0);
        assert!(metrics.load.is_none());
        assert_eq!(
            metrics.latencies.dispatch_p99, 0.0,
            "a drain records no percentiles: they would be backlog residency, and recording \
             them is harness work inside the window"
        );
        assert!(metrics.duration_secs > 0.0);
        assert!(
            (metrics.throughput - d.window_completions() as f64 / metrics.duration_secs).abs()
                < 1e-6,
            "throughput is the window's completions over the window"
        );
        assert!(metrics.setup_secs.is_some(), "the barrier separates setup");

        let mut results = Vec::new();
        push_metrics(&mut results, &scenario, metrics);
        assert_eq!(results[0].messages, corpus);
        assert_eq!(results[0].method.as_deref(), Some("drain"));
        let mut run = sample_run("inmemory");
        run.results = results;
        validate_run(&run).expect("the row the driver wrote validates");
    }

    /// A corpus the group empties before the barrier passes is not measured:
    /// the diagnostic names the count and the remedy. The readiness probe holds
    /// the barrier until the queue is drained, so the condition is forced
    /// instead of raced against a no-op consumer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_drain_mostly_consumed_before_the_barrier_is_refused() {
        let corpus = 200;
        let scenario = Scenario {
            messages: corpus,
            consumers: 1,
            drain: Some(DrainPlan {
                corpus,
                producers: 1,
            }),
            ..scenario_for(Flow::ConsumerGroup, HandlerProfile::Zero)
        };
        let client = <shove::InMemory as Backend>::connect(InMemoryConfig::default())
            .await
            .expect("connect InMemory");
        let probed = client.clone();
        let hold_until_drained: ReadinessProbeFn = Box::new(move |queue, _sentinel| {
            let stats = BrokerStatsProvider::new(probed.clone());
            Box::pin(async move {
                tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        let queue_stats = stats
                            .get_queue_stats(queue)
                            .await
                            .map_err(|e| format!("queue stats: {e}"))?;
                        if queue_stats.messages_ready == 0 && queue_stats.messages_in_flight == 0 {
                            return Ok(());
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .map_err(|_| "the group did not drain the queue within 30s".to_string())?
            })
        });
        let hcfg = HarnessConfig::<shove::InMemory>::new("inmemory")
            .with_readiness_probe(hold_until_drained);
        let cancel = CancellationToken::new();
        let err = run_scenario_group(
            &hcfg,
            &scenario,
            &cancel,
            &|consumers, prefetch, _concurrent| {
                InMemoryConsumerGroupConfig::new(consumers..=consumers)
                    .with_prefetch_count(prefetch)
            },
            &|| {
                let client = client.clone();
                async move { client }
            },
        )
        .await
        .err()
        .expect("a drain emptied during the barrier is not a measurement");
        assert!(
            err.contains("200 of 200 messages were already consumed"),
            "{err}"
        );
        assert!(err.contains("--drain-messages"), "{err}");
    }

    // ── Container lifetime ──────────────────────────────────────────────

    /// The reaper registry is process-global, so the in-process tests that
    /// mutate it hold this for their whole body: under a threaded `cargo test`
    /// one test's `reap_at_exit()` would otherwise run another's reaper.
    static REAPER_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn serialize_reaper_test() -> std::sync::MutexGuard<'static, ()> {
        REAPER_TESTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn counting_reaper(hits: &Arc<std::sync::atomic::AtomicUsize>) -> Reaper {
        let hits = hits.clone();
        Box::new(move || {
            hits.fetch_add(1, Ordering::SeqCst);
        })
    }

    #[test]
    fn a_dropped_guard_reaps_exactly_once_and_the_exit_hook_does_not_repeat_it() {
        let _serial = serialize_reaper_test();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let guard = ReapOnce::new(counting_reaper(&hits));
        assert_eq!(hits.load(Ordering::SeqCst), 0, "nothing reaps before drop");
        drop(guard);
        assert_eq!(hits.load(Ordering::SeqCst), 1, "drop reaps");
        reap_at_exit();
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "the exit hook must find the slot already emptied by drop"
        );
    }

    #[test]
    fn the_exit_hook_reaps_a_guard_that_was_never_dropped() {
        let _serial = serialize_reaper_test();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let guard = ReapOnce::new(counting_reaper(&hits));
        std::mem::forget(guard);
        reap_at_exit();
        assert_eq!(hits.load(Ordering::SeqCst), 1, "the exit hook reaps");
        reap_at_exit();
        assert_eq!(hits.load(Ordering::SeqCst), 1, "and only once");
    }

    /// Child half of [`process_exit_runs_the_reaper`]: only does anything when
    /// the parent set the marker path, so the test runner sees it as a no-op.
    #[test]
    fn process_exit_reaper_child() {
        let Ok(marker) = std::env::var("SHOVE_REAPER_MARKER") else {
            return;
        };
        let _guard = ReapOnce::new(Box::new(move || {
            std::fs::write(&marker, b"reaped").expect("write marker");
        }));
        // The refusal paths the guard exists for: `process::exit` never runs
        // destructors, so only the atexit hook can reach the reaper.
        std::process::exit(2);
    }

    /// Run one test of this binary in a child process, with `env` set. The
    /// process-global side effects under test (an `atexit` hook firing, a
    /// signal handler staying installed) must not leak into the parent.
    fn run_child_test(name: &str, env: (&str, &std::ffi::OsStr)) -> std::process::ExitStatus {
        let child_name = format!(
            "{}::{name}",
            module_path!()
                .split_once("::")
                .map(|(_, rest)| rest)
                .unwrap_or(module_path!())
        );
        std::process::Command::new(std::env::current_exe().expect("current exe"))
            .args(["--exact", &child_name, "--nocapture"])
            .env(env.0, env.1)
            .status()
            .expect("spawn child test")
    }

    #[test]
    fn process_exit_runs_the_reaper() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let marker = std::env::temp_dir().join(format!(
            "shove-reaper-marker-{}-{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&marker);
        let status = run_child_test(
            "process_exit_reaper_child",
            ("SHOVE_REAPER_MARKER", marker.as_os_str()),
        );
        let reaped = marker.exists();
        let _ = std::fs::remove_file(&marker);
        assert!(reaped, "the atexit hook did not run the reaper before exit");
        // libtest maps a non-zero child exit to a test failure, which is the
        // parent's confirmation that the child really left through `exit(2)`
        // rather than returning normally.
        assert!(
            !status.success(),
            "child must have exited through process::exit"
        );
    }

    /// Child half of [`the_ctrlc_watcher_is_live_on_return_and_shares_one_token`].
    /// The handler must be live the moment `spawn_ctrlc_watcher` returns: a
    /// SIGINT raised right after it, with no await in between, has to be
    /// caught (an uninstalled handler would take the default action and kill
    /// this process) and has to cancel the one shared token.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn ctrlc_watcher_child() {
        if std::env::var_os("SHOVE_CTRLC_CHILD").is_none() {
            return;
        }
        let first = spawn_ctrlc_watcher();
        let second = spawn_ctrlc_watcher();
        assert!(!second.is_cancelled());
        // SAFETY: `raise` is async-signal-safe and only targets this process.
        assert_eq!(unsafe { libc::raise(libc::SIGINT) }, 0);
        tokio::time::timeout(Duration::from_secs(5), first.cancelled())
            .await
            .expect("the watcher must cancel the token after SIGINT");
        assert!(
            second.is_cancelled(),
            "an early caller and the run must share one token"
        );
    }

    /// In a child process: the installed handler outlives the test, and a
    /// threaded `cargo test` run must keep its own SIGINT disposition.
    #[cfg(unix)]
    #[test]
    fn the_ctrlc_watcher_is_live_on_return_and_shares_one_token() {
        let status = run_child_test("ctrlc_watcher_child", ("SHOVE_CTRLC_CHILD", "1".as_ref()));
        assert!(
            status.success(),
            "child failed or was killed by SIGINT: {status}"
        );
    }

    /// A cold Kafka producer stalls its first publish about 0.5 s on the
    /// producer-id wait. The publish driver warms its publisher before the
    /// window opens, so no call inside the window pays that stall.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn the_publish_window_opens_on_a_warmed_kafka_publisher() {
        use shove::kafka::{KafkaClient, KafkaConfig};
        use testcontainers::runners::AsyncRunner;
        use testcontainers_modules::kafka::apache::{self, Kafka as KafkaContainer};

        let container = KafkaContainer::default()
            .start()
            .await
            .expect("start Kafka container");
        let port = container
            .get_host_port_ipv4(apache::KAFKA_PORT)
            .await
            .expect("get Kafka port");
        let config = KafkaConfig::new(format!("127.0.0.1:{port}"));

        let mut scenario = scenario_for(Flow::PublishBatch, HandlerProfile::Zero);
        scenario.messages = 5;
        let hcfg = HarnessConfig::<shove::Kafka>::new("kafka").with_publish_chunk_size(1);
        let metrics = run_scenario_publish(&hcfg, &scenario, &|| async {
            KafkaClient::connect_with_retry(&config, 10)
                .await
                .expect("connect Kafka")
        })
        .await
        .expect("publish scenario");

        let slowest_ms = metrics.latencies.dispatch_p99;
        assert!(
            slowest_ms < 250.0,
            "a publish_batch call inside the window took {slowest_ms} ms"
        );
    }
}
